//! Incremental-backup repository catalog primitives (RFC 022).
//!
//! The catalog is intentionally append-only. A frame is length-delimited and
//! checksummed, so recovery can discard only a torn final write while treating
//! complete semantic corruption as an error.

#![allow(dead_code)] // Wired to repository publication in the next RFC 022 slice.

use std::{
    collections::HashSet,
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

#[cfg(target_os = "linux")]
use std::{
    ffi::{CStr, CString},
    future::Future,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::ffi::OsStrExt,
    },
    pin::Pin,
    sync::{Arc, atomic::AtomicBool},
    task::{Context as TaskContext, Poll},
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use crc32fast::Hasher;
use parking_lot::{Mutex, ReentrantMutex};
use rand::{RngCore, rngs::OsRng};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const MAX_CATALOG_FRAME_BYTES: usize = 1024 * 1024;
const CATALOG_FRAME_HEADER_BYTES: usize = 12;
const MAX_CATALOG_BYTES: usize = 64 * 1024 * 1024;
const MAX_CATALOG_RECORDS: usize = 1_000_000;
const CATALOG_FORMAT_VERSION: u8 = 1;
const MAX_BACKUP_METADATA_BYTES: usize = 1024 * 1024;
const MAX_REPOSITORY_OBJECT_BYTES: u64 = 128 * 1024 * 1024;
const REPOSITORY_ID_FILE: &str = "REPOSITORY_ID";
const REPOSITORY_ID_TEMP_FILE: &str = "REPOSITORY_ID.tmp";
const PITR_PURGE_TXN_FILE: &str = "PITR_PURGE_TXN";
const PITR_PURGE_TXN_MAGIC: &[u8; 8] = b"TKVPTRTX";

#[cfg(test)]
static PITR_RESTORE_PUBLICATION_TEST_MODE: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashSet<String>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashSet::new()));

/// Names one publication: the directory it publishes into, plus the staging and
/// target names it moves between.
///
/// The fields are joined with NUL, which can appear in neither a path the kernel
/// reports nor either name: `publish_pitr_restore_staging` builds a `CString`
/// from both, so an interior NUL would have failed the rename regardless.
#[cfg(test)]
fn pitr_restore_publication_key(parent: &OwnedFd, staging: &str, target: &str) -> String {
    let directory = std::fs::read_link(format!("/proc/self/fd/{}", parent.as_raw_fd()))
        .expect("read the path of the restore root");

    format!("{}\u{0}{staging}\u{0}{target}", directory.to_string_lossy())
}

/// Arms the injected publication outcome for one restore.
///
/// Keyed rather than held in a single slot: the tests in this binary run in
/// parallel, and any other restore reaching `publish_pitr_restore_staging`
/// would otherwise consume the armed mode - failing its own assertions while
/// the test that armed it silently published for real. An armed key that never
/// matches injects nothing and says nothing, so the arming test and the
/// publication both derive the key here rather than each spelling it out.
#[cfg(test)]
fn arm_pitr_restore_publication(parent: &OwnedFd, staging: &str, target: &str) {
    PITR_RESTORE_PUBLICATION_TEST_MODE
        .lock()
        .unwrap()
        .insert(pitr_restore_publication_key(parent, staging, target));
}

#[cfg(test)]
static PITR_PURGE_CLEANUP_FAILURE: std::sync::Mutex<Option<PathBuf>> = std::sync::Mutex::new(None);

#[cfg(test)]
static PITR_PURGE_PUBLICATION_FAILURE: std::sync::Mutex<Option<PathBuf>> =
    std::sync::Mutex::new(None);

/// The purge consumers match the armed path against the path the kernel reports
/// for the purge root's descriptor (`/proc/self/fd`), which is resolved in full.
/// Anything else never matches, and a match that never happens is silent: the
/// injection is dropped and the purge runs for real while the arming test fails
/// for reasons of its own.
///
/// The callers pass an absolute tempdir path, which the kernel reports unchanged,
/// so this is a no-op for them - `open_directory_no_follow` rejects symlinked
/// components, so no purge root can be reached through one. It holds the arming
/// side to the shape the consumers compare against, which a relative path (say)
/// would not.
#[cfg(test)]
fn resolved_repository_path(repository: &Path) -> PathBuf {
    repository
        .canonicalize()
        .unwrap_or_else(|_| repository.to_path_buf())
}

#[cfg(test)]
pub(crate) fn set_pitr_purge_cleanup_failure(repository: &Path) {
    *PITR_PURGE_CLEANUP_FAILURE.lock().unwrap() = Some(resolved_repository_path(repository));
}

#[cfg(test)]
pub(crate) fn set_pitr_purge_publication_failure(repository: &Path) {
    *PITR_PURGE_PUBLICATION_FAILURE.lock().unwrap() = Some(resolved_repository_path(repository));
}

#[cfg(target_os = "linux")]
enum PitrRestorePublication {
    Durable,
    PublishedButNotDurable(std::io::Error),
    Unknown {
        rename_error: std::io::Error,
        revalidation_error: anyhow::Error,
    },
}
pub type BackupId = u64;
static OBJECT_TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);
#[cfg(all(test, target_os = "linux", feature = "chaos-testing"))]
static BACKUP_FAILPOINT_TEST_LOCK: ReentrantMutex<()> = ReentrantMutex::new(());

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RepositoryObjectKind {
    Sst,
    Vlog,
}

pub(crate) fn derived_object_name(
    kind: RepositoryObjectKind,
    file_id: u64,
    checksum: [u8; 32],
) -> String {
    let prefix = match kind {
        RepositoryObjectKind::Sst => "sst",
        RepositoryObjectKind::Vlog => "vlog",
    };
    let digest = checksum
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();

    format!("{prefix}-{file_id}-{digest}")
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BackupMetadata {
    version: u8,
    backup_id: BackupId,
    created_at_secs: u64,
    parent_backup_id: Option<u64>,
    #[serde(default, skip_serializing_if = "is_zero")]
    new_object_bytes: u64,
    engine_manifest_len: u64,
    engine_manifest_checksum: [u8; 32],
    #[serde(default)]
    objects: Option<Vec<BackupObjectRef>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    compatibility: Option<RestoreCompatibility>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pitr_base: Option<crate::pitr::base::PitrBaseMetadata>,
    body: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RestoreCompatibility {
    manifest_format_version: u32,
    value_separation_enabled: bool,
    vlog_format_version: Option<u16>,
    ttl_records_present: bool,
    serializable_at_capture: bool,
}

fn pitr_compatibility_digest(compatibility: &RestoreCompatibility) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"TOYKV-PITR-COMPATIBILITY-V1");
    digest.update(compatibility.manifest_format_version.to_be_bytes());
    digest.update([u8::from(compatibility.value_separation_enabled)]);
    digest.update(compatibility.vlog_format_version.unwrap_or(0).to_be_bytes());
    digest.update([u8::from(compatibility.ttl_records_present)]);
    digest.update([u8::from(compatibility.serializable_at_capture)]);

    digest.finalize().into()
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

fn is_zero_digest(value: &[u8; 32]) -> bool {
    *value == [0; 32]
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupInfo {
    pub backup_id: BackupId,
    pub created_at_secs: u64,
    pub parent_backup_id: Option<u64>,
    pub logical_bytes: u64,
    pub file_count: u64,
    pub new_object_bytes: u64,
}

#[derive(Clone, Debug)]
pub struct BackupOptions {
    pub repository: PathBuf,
    pub use_hard_links: bool,
}

#[derive(Debug)]
pub enum BackupOutcome {
    Committed(BackupInfo),
    CancelledBeforeCommit,
    CommittedAfterCancellation(BackupInfo),
    RepositoryPublishedButNotDurable {
        repository: PathBuf,
        error: std::io::Error,
    },
    CommitPublishedButNotDurable {
        info: BackupInfo,
        error: std::io::Error,
    },
    CommitPublicationUnknown {
        info: BackupInfo,
        fsync_error: std::io::Error,
        revalidation_error: anyhow::Error,
    },
}

/// RFC 022 typed result for synchronous backup creation.
#[derive(Debug)]
pub enum CreateBackupOutcome {
    Committed(BackupInfo),
    RepositoryPublishedButNotDurable {
        repository: PathBuf,
        error: std::io::Error,
    },
    CommitPublishedButNotDurable {
        info: BackupInfo,
        error: std::io::Error,
    },
    CommitPublicationUnknown {
        info: BackupInfo,
        fsync_error: std::io::Error,
        revalidation_error: anyhow::Error,
    },
}

#[cfg(target_os = "linux")]
/// Eagerly dispatched backup operation that can be awaited or cancelled.
#[derive(Debug)]
pub struct BackupTask {
    handle: Option<tokio::task::JoinHandle<Result<BackupOutcome>>>,
    ready: Option<Result<BackupOutcome>>,
    control: Arc<BackupTaskControl>,
}

#[cfg(target_os = "linux")]
#[derive(Clone)]
/// Thread-safe cancellation request handle for an eagerly dispatched backup.
pub struct BackupCancellationHandle {
    control: Arc<BackupTaskControl>,
}

#[cfg(target_os = "linux")]
#[derive(Debug)]
struct BackupTaskControl {
    cancelled: AtomicBool,
    commit_decided: Mutex<bool>,
    #[cfg(test)]
    barrier_token: u64,
}

#[cfg(test)]
mod commit_decision_test_hook {
    use parking_lot::{Condvar, Mutex};
    use std::sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering},
    };

    #[allow(clippy::type_complexity)]
    static STATE: OnceLock<(Mutex<(Option<(u64, u64)>, bool, bool)>, Condvar)> = OnceLock::new();
    static NEXT_TOKEN: AtomicU64 = AtomicU64::new(1);
    #[allow(clippy::type_complexity)]
    static POST_STATE: OnceLock<(Mutex<(Option<(u64, u64)>, bool, bool)>, Condvar)> =
        OnceLock::new();

    pub fn next_token() -> u64 {
        NEXT_TOKEN.fetch_add(1, Ordering::Relaxed)
    }

    pub fn arm(token: u64, id: u64) {
        let (lock, _) = STATE.get_or_init(|| (Mutex::new((None, false, false)), Condvar::new()));
        let mut state = lock.lock();
        assert!(state.0.is_none(), "commit decision barrier already armed");
        *state = (Some((token, id)), false, false);
    }

    pub fn wait_until_entered(token: u64, id: u64) {
        let (lock, condvar) = STATE.get().unwrap();
        let mut state = lock.lock();

        while state.0 != Some((token, id)) || !state.1 {
            condvar.wait(&mut state);
        }
    }

    pub fn release(token: u64, id: u64) {
        let (lock, condvar) = STATE.get().unwrap();
        let mut state = lock.lock();
        assert_eq!(state.0, Some((token, id)));
        state.2 = true;
        condvar.notify_all();
    }

    pub fn wait_if_armed(token: u64, id: u64) {
        let Some((lock, condvar)) = STATE.get() else {
            return;
        };
        let mut state = lock.lock();

        if state.0 == Some((token, id)) && !state.1 && !state.2 {
            state.1 = true;
            condvar.notify_all();
            while !state.2 {
                condvar.wait(&mut state);
            }
            *state = (None, false, false);
        }
    }

    pub fn arm_after(token: u64, id: u64) {
        let (lock, _) =
            POST_STATE.get_or_init(|| (Mutex::new((None, false, false)), Condvar::new()));
        let mut state = lock.lock();
        assert!(state.0.is_none());
        *state = (Some((token, id)), false, false);
    }

    pub fn wait_after(token: u64, id: u64) {
        let (lock, condvar) = POST_STATE.get().unwrap();
        let mut state = lock.lock();

        while state.0 != Some((token, id)) || !state.1 {
            condvar.wait(&mut state);
        }
    }

    pub fn release_after(token: u64, id: u64) {
        let (lock, condvar) = POST_STATE.get().unwrap();
        let mut state = lock.lock();
        assert_eq!(state.0, Some((token, id)));
        state.2 = true;
        condvar.notify_all();
    }

    pub fn wait_if_armed_after(token: u64, id: u64) {
        let Some((lock, condvar)) = POST_STATE.get() else {
            return;
        };
        let mut state = lock.lock();

        if state.0 == Some((token, id)) && !state.1 && !state.2 {
            state.1 = true;
            condvar.notify_all();
            while !state.2 {
                condvar.wait(&mut state);
            }
            *state = (None, false, false);
        }
    }
}

#[cfg(test)]
mod restore_unlock_test_hook {
    use parking_lot::{Condvar, Mutex, MutexGuard};
    use std::sync::OnceLock;

    static STATE: OnceLock<(Mutex<(bool, bool)>, Condvar)> = OnceLock::new();
    static TEST_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    static EXPECTED_TARGET: OnceLock<Mutex<Option<String>>> = OnceLock::new();

    pub fn lock() -> MutexGuard<'static, ()> {
        TEST_LOCK.get_or_init(|| Mutex::new(())).lock()
    }

    pub fn arm(target_name: &str) {
        *EXPECTED_TARGET.get_or_init(|| Mutex::new(None)).lock() = Some(target_name.to_owned());
        *STATE
            .get_or_init(|| (Mutex::new((false, false)), Condvar::new()))
            .0
            .lock() = (false, false);
    }

    pub fn pause(target_name: &str) {
        let expected = EXPECTED_TARGET.get_or_init(|| Mutex::new(None)).lock();
        if expected.as_deref() != Some(target_name) {
            return;
        }
        let (lock, condvar) = STATE.get_or_init(|| (Mutex::new((false, false)), Condvar::new()));
        let mut state = lock.lock();
        state.0 = true;
        condvar.notify_all();

        while !state.1 {
            condvar.wait(&mut state);
        }
    }

    pub fn wait() {
        let (lock, condvar) = STATE.get_or_init(|| (Mutex::new((false, false)), Condvar::new()));
        let mut state = lock.lock();

        while !state.0 {
            condvar.wait(&mut state);
        }
    }

    pub fn release() {
        let (lock, condvar) = STATE.get_or_init(|| (Mutex::new((false, false)), Condvar::new()));
        lock.lock().1 = true;
        condvar.notify_all();
    }
}

#[cfg(target_os = "linux")]
impl BackupTask {
    fn ready(error: anyhow::Error) -> Self {
        Self {
            handle: None,
            ready: Some(Err(error)),
            control: Arc::new(BackupTaskControl {
                cancelled: AtomicBool::new(false),
                commit_decided: Mutex::new(true),
                #[cfg(test)]
                barrier_token: commit_decision_test_hook::next_token(),
            }),
        }
    }

    pub fn cancellation_handle(&self) -> BackupCancellationHandle {
        BackupCancellationHandle {
            control: Arc::clone(&self.control),
        }
    }

    /// Requests cancellation. The worker may still complete a commit if it
    /// has already passed the commit decision point.
    pub fn cancel(&self) {
        self.cancellation_handle().cancel();
    }
}

#[cfg(target_os = "linux")]
impl BackupCancellationHandle {
    /// Requests cancellation and records it even if the commit decision has
    /// already been sealed, allowing the task to report the commit race.
    pub fn cancel(&self) {
        let _decision = self.control.commit_decided.lock();
        self.control.cancelled.store(true, Ordering::Release);
    }
}

#[cfg(target_os = "linux")]
impl Future for BackupTask {
    type Output = Result<BackupOutcome>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        if let Some(result) = self.ready.take() {
            return Poll::Ready(result);
        }

        match Pin::new(
            self.handle
                .as_mut()
                .expect("backup task has no result source"),
        )
        .poll(cx)
        {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(result)) => Poll::Ready(result),
            Poll::Ready(Err(error)) => Poll::Ready(Err(anyhow!("backup task failed: {error}"))),
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for BackupTask {
    fn drop(&mut self) {
        self.cancel();
    }
}

#[derive(Debug)]
pub(crate) struct RepositoryPublicationError {
    pub id: u64,
    pub source: anyhow::Error,
}

impl std::fmt::Display for RepositoryPublicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "repository publication failed for {}: {}",
            self.id, self.source
        )
    }
}

impl std::error::Error for RepositoryPublicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

#[derive(Debug)]
pub(crate) struct RepositoryBootstrapPublicationError {
    pub(crate) source: anyhow::Error,
}

impl std::fmt::Display for RepositoryBootstrapPublicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "backup repository bootstrap publication failed: {}",
            self.source
        )
    }
}

impl std::error::Error for RepositoryBootstrapPublicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CommitFailureKind {
    BeforeCommitRecord,
    CommitPublishedButNotDurable,
    CommitDurabilityUnknown,
}

#[derive(Debug)]
pub(crate) struct CommitPublicationError {
    pub id: u64,
    pub info: Option<BackupInfo>,
    pub kind: CommitFailureKind,
    pub source: anyhow::Error,
    pub revalidation_error: Option<anyhow::Error>,
}

impl std::fmt::Display for CommitPublicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "commit publication {:?}: {}", self.kind, self.source)
    }
}

impl std::error::Error for CommitPublicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

/// Result of publishing a restored database directory.
#[derive(Debug)]
pub enum RestoreOutcome {
    Restored,
    PublishedButNotDurable {
        target: PathBuf,
        error: std::io::Error,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackupObjectRef {
    kind: RepositoryObjectKind,
    source_path: String,
    object_name: String,
    file_id: u64,
    file_size: u64,
    file_checksum: [u8; 32],
}

#[cfg(target_os = "linux")]
fn public_pitr_base_interval(
    base: &crate::pitr::base::PitrBaseMetadata,
    backup_id: u64,
) -> Result<crate::pitr::api::RecoveryInterval> {
    let boundary = crate::pitr::api::RecoveryChainAnchor::from_persisted(base.boundary_anchor);
    let base_recorded_at = crate::pitr::RecordedAt {
        secs: base.base_recorded_at.secs,
        nanos: base.base_recorded_at.nanos,
    }
    .as_system_time()?;
    let base_time_anchor = match base.time_anchor {
        crate::pitr::base::PitrBaseTimeAnchor::Indexed {
            segment_id,
            commit_ts,
            recorded_at,
            entry_digest,
        } => crate::pitr::api::BaseTimeAnchor::Indexed {
            segment_id,
            commit_ts,
            recorded_at: crate::pitr::RecordedAt {
                secs: recorded_at.secs,
                nanos: recorded_at.nanos,
            }
            .as_system_time()?,
            entry_digest,
        },
        crate::pitr::base::PitrBaseTimeAnchor::Observed {
            commit_ts,
            observed_at,
        } => crate::pitr::api::BaseTimeAnchor::ObservedBoundary {
            commit_ts,
            observed_at: crate::pitr::RecordedAt {
                secs: observed_at.secs,
                nanos: observed_at.nanos,
            }
            .as_system_time()?,
        },
    };

    Ok(crate::pitr::api::RecoveryInterval {
        repository_id: base.repository_id,
        timeline_id: base.timeline_id,
        archive_epoch_id: base.archive_epoch_id,
        base_backup_id: backup_id,
        boundary,
        commit_bounds: base
            .included_commit_ts
            .map(|commit_ts| commit_ts..=commit_ts),
        recorded_time_bounds: Some(base_recorded_at..=base_recorded_at),
        base_time_anchor,
    })
}

#[cfg(target_os = "linux")]
fn recover_pitr_purge_transaction(root: &OwnedFd) -> Result<()> {
    let descriptor = match openat_no_follow(root, PITR_PURGE_TXN_FILE, libc::O_RDONLY, 0) {
        Ok(fd) => fd,
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
        {
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    let mut descriptor = File::from(descriptor);
    let mut bytes = Vec::new();
    descriptor.read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() >= PITR_PURGE_TXN_MAGIC.len() + 8 + 32 + 32 + 8 + 8,
        "PITR purge transaction descriptor is truncated"
    );
    ensure!(
        &bytes[..PITR_PURGE_TXN_MAGIC.len()] == PITR_PURGE_TXN_MAGIC,
        "PITR purge transaction descriptor magic is invalid"
    );
    let backup_high_water_offset = PITR_PURGE_TXN_MAGIC.len();
    let backup_digest_offset = backup_high_water_offset + 8;
    let pitr_digest_offset = backup_digest_offset + 32;
    let backup_len_offset = pitr_digest_offset + 32;
    let pitr_len_offset = backup_len_offset + 8;
    let backup_offset = pitr_len_offset + 8;
    let backup_high_water = u64::from_be_bytes(
        bytes[backup_high_water_offset..backup_digest_offset]
            .try_into()
            .unwrap(),
    );
    let backup_digest = &bytes[backup_digest_offset..pitr_digest_offset];
    let backup_len = usize::try_from(u64::from_be_bytes(
        bytes[backup_len_offset..pitr_len_offset]
            .try_into()
            .unwrap(),
    ))?;
    let pitr_len = usize::try_from(u64::from_be_bytes(
        bytes[pitr_len_offset..backup_offset].try_into().unwrap(),
    ))?;
    let pitr_digest = &bytes[backup_digest_offset + 32..backup_digest_offset + 64];
    ensure!(
        bytes.len()
            == backup_offset
                .saturating_add(backup_len)
                .saturating_add(pitr_len),
        "PITR purge transaction descriptor length mismatch"
    );
    let backup_successor = &bytes[backup_offset..backup_offset + backup_len];
    let successor = &bytes[backup_offset + backup_len..];
    ensure!(
        !backup_successor.is_empty()
            && Sha256::digest(backup_successor).as_slice() == backup_digest
            && !successor.is_empty()
            && Sha256::digest(successor).as_slice() == pitr_digest,
        "PITR purge transaction successor checksum mismatch"
    );
    replay_catalog(&read_catalog_records(backup_successor)?)?;
    crate::pitr::catalog::replay_catalog(successor)?;
    let backup_catalog_replay = replay_catalog(&read_catalog_records(backup_successor)?)?;
    ensure!(
        backup_catalog_replay.last_sequence == backup_high_water,
        "PITR purge backup high-water mismatch"
    );
    let backup_temp_name = CString::new("BACKUP_CATALOG_LOG.recover.tmp")?;
    let backup_target_name = CString::new("BACKUP_CATALOG_LOG")?;
    // SAFETY: root is an open directory descriptor and both names are live C strings.
    let backup_fd = unsafe {
        libc::openat(
            root.as_raw_fd(),
            backup_temp_name.as_ptr(),
            libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC | libc::O_NOFOLLOW,
            0o600,
        )
    };
    ensure!(backup_fd >= 0, std::io::Error::last_os_error());
    // SAFETY: successful openat returned a new descriptor whose ownership transfers to this File.
    let mut backup_temp = unsafe { File::from_raw_fd(backup_fd) };
    backup_temp.write_all(backup_successor)?;
    backup_temp.sync_all()?;
    ensure!(
        // SAFETY: root is open and both renameat names remain valid for the duration of the call.
        unsafe {
            libc::renameat(
                root.as_raw_fd(),
                backup_temp_name.as_ptr(),
                root.as_raw_fd(),
                backup_target_name.as_ptr(),
            )
        } == 0,
        std::io::Error::last_os_error()
    );
    let temp_name = CString::new("PITR_CATALOG_LOG.recover.tmp")?;
    let target_name = CString::new("PITR_CATALOG_LOG")?;
    // SAFETY: root is an open directory descriptor and temp_name is a live C string.
    let fd = unsafe {
        libc::openat(
            root.as_raw_fd(),
            temp_name.as_ptr(),
            libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC | libc::O_NOFOLLOW,
            0o600,
        )
    };
    ensure!(fd >= 0, std::io::Error::last_os_error());
    // SAFETY: successful openat returned a new descriptor whose ownership transfers to this File.
    let mut temp = unsafe { File::from_raw_fd(fd) };
    temp.write_all(successor)?;
    temp.sync_all()?;
    ensure!(
        // SAFETY: root is open and both renameat names remain valid for the duration of the call.
        unsafe {
            libc::renameat(
                root.as_raw_fd(),
                temp_name.as_ptr(),
                root.as_raw_fd(),
                target_name.as_ptr(),
            )
        } == 0,
        std::io::Error::last_os_error()
    );
    #[cfg(test)]
    {
        let actual = std::fs::read_link(format!("/proc/self/fd/{}", root.as_raw_fd()))?;
        let mut configured = PITR_PURGE_PUBLICATION_FAILURE.lock().unwrap();
        if configured.as_ref().is_some_and(|path| path == &actual) {
            configured.take();
            return Err(std::io::Error::other("injected paired-catalog fsync failure").into());
        }
    }
    fsync_fd(root)?;
    let descriptor_name = CString::new(PITR_PURGE_TXN_FILE)?;
    // SAFETY: root is an open directory descriptor and descriptor_name is a live C string.
    let result = unsafe { libc::unlinkat(root.as_raw_fd(), descriptor_name.as_ptr(), 0) };
    ensure!(
        result == 0 || std::io::Error::last_os_error().kind() == std::io::ErrorKind::NotFound,
        "failed to remove recovered PITR purge descriptor"
    );

    fsync_fd(root)
}

#[cfg(target_os = "linux")]
fn revalidate_pitr_purge_successors(
    root: &OwnedFd,
    backup_successor: &[u8],
    pitr_successor: &[u8],
) -> Result<(bool, bool)> {
    let read = |name: &str| -> Result<Option<Vec<u8>>> {
        match openat_no_follow(root, name, libc::O_RDONLY, 0) {
            Ok(fd) => {
                let mut bytes = Vec::new();
                File::from(fd).read_to_end(&mut bytes)?;

                Ok(Some(bytes))
            }
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    };

    Ok((
        read("BACKUP_CATALOG_LOG")?.is_some_and(|bytes| bytes == backup_successor),
        read("PITR_CATALOG_LOG")?.is_some_and(|bytes| bytes == pitr_successor),
    ))
}

#[cfg(target_os = "linux")]
pub struct BackupRepository {
    root: OwnedFd,
    _lock: RepositoryLock,
    replay: CatalogReplay,
    usable: Arc<AtomicBool>,
    stale_after_restore: AtomicBool,
    operation_lock: ReentrantMutex<()>,
    pending_prepare: bool,
    pending_prepare_digest: Option<[u8; 32]>,
    pending_backup_metadata_checksum: Option<[u8; 32]>,
    pending_parent_backup_id: Option<Option<u64>>,
}

#[cfg(target_os = "linux")]
impl BackupRepository {
    pub(crate) fn ensure_pitr_repository_identity(&self) -> Result<[u8; 16]> {
        let _operation_guard = self.operation_lock.lock();
        self.ensure_mutation_allowed()?;
        if let Some(identity) = read_repository_identity(&self.root, REPOSITORY_ID_FILE)? {
            match read_repository_identity(&self.root, REPOSITORY_ID_TEMP_FILE) {
                Ok(Some(temporary)) => ensure!(
                    temporary == identity,
                    "repository identity temporary file disagrees with installed identity"
                ),
                Ok(None) => {}
                Err(_) => cleanup_repository_identity_temp(&self.root)?,
            }
            cleanup_repository_identity_temp(&self.root)?;
            return Ok(identity);
        }
        match read_repository_identity(&self.root, REPOSITORY_ID_TEMP_FILE) {
            Ok(Some(identity)) => {
                install_repository_identity(&self.root)?;
                return Ok(identity);
            }
            Ok(None) => {}
            Err(_) => cleanup_repository_identity_temp(&self.root)?,
        }

        let mut identity = [0; 16];
        for _ in 0..32 {
            OsRng
                .try_fill_bytes(&mut identity)
                .map_err(|error| anyhow!("repository identity entropy unavailable: {error}"))?;
            if identity != [0; 16] {
                break;
            }
        }
        ensure!(
            identity != [0; 16],
            "repository identity generation exhausted"
        );
        let fd = openat_no_follow(
            &self.root,
            REPOSITORY_ID_TEMP_FILE,
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
            0o600,
        )?;
        let mut file = File::from(fd);
        file.write_all(&identity)?;
        file.sync_all()?;
        install_repository_identity(&self.root)?;

        Ok(identity)
    }

    fn ensure_usable(&self) -> Result<()> {
        ensure!(
            self.usable.load(Ordering::Acquire),
            "backup repository is invalidated; reopen it before retrying"
        );

        Ok(())
    }

    fn ensure_mutation_allowed(&self) -> Result<()> {
        ensure!(
            !self.stale_after_restore.load(Ordering::Acquire),
            "backup repository handle is stale after restore; reopen it before mutation"
        );

        self.ensure_usable()
    }

    fn discard_pending_backup(&mut self, id: u64) -> Result<()> {
        self.ensure_mutation_allowed()?;
        let backups =
            openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        remove_backup_directory(&backups, id)?;
        fsync_fd(&backups)?;
        let catalog_fd = openat_no_follow(&self.root, "BACKUP_CATALOG_LOG", libc::O_WRONLY, 0)?;
        let catalog = File::from(catalog_fd);
        catalog.set_len(self.replay.retained_offset)?;
        catalog.sync_all()?;
        fsync_fd(&self.root)?;
        self.replay.last_sequence = self.replay.last_sequence.saturating_sub(1);
        self.pending_prepare = false;
        self.pending_prepare_digest = None;
        self.pending_backup_metadata_checksum = None;
        self.pending_parent_backup_id = None;

        Ok(())
    }

    fn revalidate_commit_visibility(&self, id: u64) -> Result<Option<bool>> {
        let catalog_fd = openat_no_follow(&self.root, "BACKUP_CATALOG_LOG", libc::O_RDONLY, 0)?;
        let mut catalog = File::from(catalog_fd);
        let frames = read_catalog_records(&mut catalog)?;
        let replay = replay_catalog(&frames)?;

        if replay.committed_backup_ids.contains(&id) {
            Ok(Some(true))
        } else if replay.abandoned_backup_id == Some(id) || replay.backup_id_high_watermark < id {
            Ok(Some(false))
        } else {
            Ok(None)
        }
    }

    /// Reloads catalog state for read-only operations after a restore briefly
    /// releases the repository lock.
    fn load_replay(&self) -> Result<CatalogReplay> {
        self.ensure_usable()?;
        let catalog_fd = openat_no_follow(&self.root, "BACKUP_CATALOG_LOG", libc::O_RDONLY, 0)?;
        let mut catalog = File::from(catalog_fd);

        replay_catalog(&read_catalog_records(&mut catalog)?)
    }

    fn classify_commit_failure(
        &self,
        id: u64,
        source: anyhow::Error,
    ) -> (CommitFailureKind, anyhow::Error, Option<anyhow::Error>) {
        match self.revalidate_commit_visibility(id) {
            Ok(Some(true)) => (
                CommitFailureKind::CommitPublishedButNotDurable,
                source,
                None,
            ),
            Ok(Some(false)) => (CommitFailureKind::BeforeCommitRecord, source, None),
            Ok(None) => (
                CommitFailureKind::CommitDurabilityUnknown,
                source,
                Some(anyhow!("catalog revalidation was inconclusive")),
            ),
            Err(revalidation) => (
                CommitFailureKind::CommitDurabilityUnknown,
                source,
                Some(revalidation),
            ),
        }
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let root = open_directory_no_follow(path.as_ref())?;

        Self::open_root(root)
    }

    fn open_at(parent: &OwnedFd, name: &str) -> Result<Self> {
        let root = openat_no_follow(parent, name, libc::O_RDONLY | libc::O_DIRECTORY, 0)?;

        Self::open_root(root)
    }

    fn open_root(root: OwnedFd) -> Result<Self> {
        let lock = RepositoryLock::acquire(&root, true)?;
        let files = openat_no_follow(&root, "objects", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let backups = openat_no_follow(&root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        cleanup_stale_catalog_temps(&root)?;
        recover_pitr_purge_transaction(&root)?;
        recover_catalog_successor(&root)?;
        fsync_fd(&files)?;
        fsync_fd(&backups)?;
        let catalog_fd = openat_no_follow(&root, "BACKUP_CATALOG_LOG", libc::O_RDWR, 0)?;
        ensure_regular_file(catalog_fd.as_raw_fd())?;
        let mut catalog = File::from(catalog_fd);
        let frames = read_catalog_records(&mut catalog)?;
        let replay = replay_catalog(&frames)?;
        let require_snapshot_metadata = matches!(
            frames.frames.first().map(|frame| &frame.record),
            Some(BackupCatalogRecord::CatalogSnapshot {
                base_catalog_digest,
                ..
            }) if *base_catalog_digest != [0; 32]
        );
        if let Some(id) = replay.abandoned_backup_id {
            remove_backup_orphan(&backups, id)?;
            fsync_fd(&backups)?;
        }
        remove_uncommitted_backup_orphans(&backups, &replay.committed_backup_ids)?;
        validate_replay_backups(&root, &replay, require_snapshot_metadata)?;

        if frames.torn_tail || replay.retained_offset < frames.last_complete_offset {
            catalog.set_len(replay.retained_offset)?;
            catalog.sync_all()?;
            fsync_fd(&root)?;
        }

        Ok(Self {
            root,
            _lock: lock,
            replay,
            usable: Arc::new(AtomicBool::new(true)),
            stale_after_restore: AtomicBool::new(false),
            operation_lock: ReentrantMutex::new(()),
            pending_prepare: false,
            pending_prepare_digest: None,
            pending_backup_metadata_checksum: None,
            pending_parent_backup_id: None,
        })
    }

    pub(crate) fn backup_id_high_watermark(&self) -> u64 {
        self.replay.backup_id_high_watermark
    }

    /// Returns committed backup identifiers in ascending order.
    pub fn list_ids(&self) -> Result<Vec<u64>> {
        let _operation_guard = self.operation_lock.lock();
        let replay = self.load_replay()?;
        let backups =
            openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;

        for committed in &replay.committed_backups {
            let backup = openat_no_follow(
                &backups,
                &committed.backup_id.to_string(),
                libc::O_RDONLY | libc::O_DIRECTORY,
                0,
            )?;
            let backup_bytes = read_backup_metadata(&backup, "BACKUP_METADATA")?;
            let checksum: [u8; 32] = Sha256::digest(&backup_bytes).into();
            ensure!(
                checksum == committed.backup_metadata_checksum,
                "backup metadata checksum mismatch"
            );
            let snapshot_bytes = read_backup_metadata(&backup, "ENGINE_MANIFEST")?;
            let envelope: BackupMetadata =
                serde_json::from_slice(&backup_bytes).context("invalid backup envelope")?;
            ensure!(
                matches!(envelope.version, 1..=4),
                "unsupported backup envelope version"
            );
            ensure!(
                envelope.backup_id == committed.backup_id,
                "backup envelope id mismatch"
            );
            ensure!(
                envelope.parent_backup_id == committed.parent_backup_id,
                "backup envelope parent mismatch"
            );
            validate_backup_objects(&envelope)?;
            if envelope.version >= 2 {
                ensure!(
                    backup_bytes == serde_json::to_vec(&envelope)?,
                    "backup envelope is not canonically encoded"
                );
                validate_backup_object_metadata_on_disk(&self.root, &envelope)?;
            }
            ensure!(
                envelope.engine_manifest_len == snapshot_bytes.len() as u64,
                "backup engine manifest length mismatch"
            );
            let engine_manifest_checksum: [u8; 32] = Sha256::digest(&snapshot_bytes).into();
            ensure!(
                envelope.engine_manifest_checksum == engine_manifest_checksum,
                "backup engine manifest checksum mismatch"
            );
        }

        Ok(replay.committed_backup_ids)
    }

    pub fn list_info(&self) -> Result<Vec<BackupInfo>> {
        let _operation_guard = self.operation_lock.lock();
        let replay = self.load_replay()?;
        let backups =
            openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let mut result = Vec::with_capacity(replay.committed_backups.len());

        for committed in &replay.committed_backups {
            let backup = openat_no_follow(
                &backups,
                &committed.backup_id.to_string(),
                libc::O_RDONLY | libc::O_DIRECTORY,
                0,
            )?;
            let bytes = read_backup_metadata(&backup, "BACKUP_METADATA")?;
            let checksum: [u8; 32] = Sha256::digest(&bytes).into();
            ensure!(
                checksum == committed.backup_metadata_checksum,
                "backup metadata checksum mismatch"
            );
            let envelope: BackupMetadata = serde_json::from_slice(&bytes)?;
            ensure!(
                envelope.backup_id == committed.backup_id,
                "backup envelope id mismatch"
            );
            ensure!(
                envelope.parent_backup_id == committed.parent_backup_id,
                "backup envelope parent mismatch"
            );
            ensure!(
                matches!(envelope.version, 1..=4),
                "unsupported backup envelope version"
            );
            validate_backup_objects(&envelope)?;
            if envelope.version >= 2 {
                ensure!(
                    bytes == serde_json::to_vec(&envelope)?,
                    "backup envelope is not canonically encoded"
                );
            }
            let snapshot = read_backup_metadata(&backup, "ENGINE_MANIFEST")?;
            ensure!(
                envelope.engine_manifest_len == snapshot.len() as u64,
                "backup engine manifest length mismatch"
            );
            let engine_manifest_checksum: [u8; 32] = Sha256::digest(&snapshot).into();
            ensure!(
                envelope.engine_manifest_checksum == engine_manifest_checksum,
                "backup engine manifest checksum mismatch"
            );
            validate_backup_object_metadata_on_disk(&self.root, &envelope)?;
            let objects = envelope.objects.as_ref().map_or(&[][..], Vec::as_slice);
            let logical_bytes = objects.iter().try_fold(0_u64, |total, object| {
                total
                    .checked_add(object.file_size)
                    .ok_or_else(|| anyhow!("backup logical byte count overflow"))
            })?;
            result.push(BackupInfo {
                backup_id: envelope.backup_id,
                created_at_secs: envelope.created_at_secs,
                parent_backup_id: envelope.parent_backup_id,
                logical_bytes,
                file_count: objects.len() as u64,
                new_object_bytes: envelope.new_object_bytes,
            });
        }

        Ok(result)
    }

    /// Returns metadata for every committed backup in ascending ID order.
    pub fn list(&self) -> Result<Vec<BackupInfo>> {
        self.list_info()
    }

    /// Returns metadata for one committed backup.
    pub fn info(&self, id: u64) -> Result<BackupInfo> {
        self.list_info()?
            .into_iter()
            .find(|info| info.backup_id == id)
            .ok_or_else(|| anyhow!("backup {id} is not committed"))
    }

    /// Returns metadata for the newest committed backup, if any.
    pub fn latest_info(&self) -> Result<Option<BackupInfo>> {
        Ok(self
            .list_info()?
            .into_iter()
            .max_by_key(|info| info.backup_id))
    }

    /// Returns the newest committed backup identifier, if any.
    /// Returns the newest committed backup, preserving catalog I/O and
    /// replay-validation errors for callers that need to distinguish failure
    /// from an empty repository.
    pub fn latest_id_result(&self) -> Result<Option<u64>> {
        let _operation_guard = self.operation_lock.lock();

        Ok(self.load_replay()?.committed_backup_ids.last().copied())
    }

    /// Best-effort legacy accessor. Prefer [`Self::latest_id_result`] when
    /// catalog errors must remain distinguishable from an empty repository.
    pub fn latest_id(&self) -> Option<u64> {
        self.latest_id_result().ok().flatten()
    }

    /// Returns the newest `retain` committed backup IDs in ascending order.
    pub fn retained_backup_ids(&self, retain: usize) -> Result<Vec<u64>> {
        let _operation_guard = self.operation_lock.lock();
        ensure!(retain > 0, "retention count must be greater than zero");
        let replay = self.load_replay()?;
        let keep_from = replay.committed_backup_ids.len().saturating_sub(retain);

        Ok(replay.committed_backup_ids[keep_from..].to_vec())
    }

    /// Returns sorted repository object names referenced by retained backups.
    pub fn retained_object_names(&self, retain: usize) -> Result<Vec<String>> {
        self.retained_object_names_for(&self.retained_backup_ids(retain)?)
    }

    /// Returns sorted repository object names referenced by the given backups.
    ///
    /// The ids are the ones retention actually keeps, which is not the same set a
    /// newest-N count yields: PITR retention also keeps every non-PITR backup, so
    /// a count-based reclaim takes the objects of a backup that survives.
    pub fn retained_object_names_for(&self, ids: &[u64]) -> Result<Vec<String>> {
        let _operation_guard = self.operation_lock.lock();
        let backups =
            openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let mut names = HashSet::new();
        for id in ids {
            self.verify(*id)?;
            let backup = openat_no_follow(
                &backups,
                &id.to_string(),
                libc::O_RDONLY | libc::O_DIRECTORY,
                0,
            )?;
            let bytes = read_backup_metadata(&backup, "BACKUP_METADATA")?;
            let envelope: BackupMetadata = serde_json::from_slice(&bytes)?;
            validate_backup_objects(&envelope)?;
            let objects = envelope
                .objects
                .ok_or_else(|| anyhow!("retention requires a backup object map"))?;
            names.extend(objects.into_iter().map(|object| object.object_name));
        }
        let mut names = names.into_iter().collect::<Vec<_>>();
        names.sort_unstable();

        Ok(names)
    }

    /// Returns sorted immutable objects currently unreferenced by retained backups.
    pub fn unreferenced_object_names(&self, retain: usize) -> Result<Vec<String>> {
        self.unreferenced_object_names_for(&self.retained_backup_ids(retain)?)
    }

    /// Returns sorted immutable objects unreferenced by the given backups.
    pub fn unreferenced_object_names_for(&self, ids: &[u64]) -> Result<Vec<String>> {
        let _operation_guard = self.operation_lock.lock();
        let retained = self
            .retained_object_names_for(ids)?
            .into_iter()
            .collect::<HashSet<_>>();
        let files = openat_no_follow(&self.root, "objects", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let path = PathBuf::from(format!("/proc/self/fd/{}", files.as_raw_fd()));
        let mut result = Vec::new();
        for entry in std::fs::read_dir(path)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry
                .file_name()
                .to_str()
                .ok_or_else(|| anyhow!("repository object name is not UTF-8"))?
                .to_owned();
            if name.starts_with('.') && name.contains(".tmp-") {
                continue;
            }
            ensure_repository_object_name(&name)?;
            let candidate = openat_no_follow(&files, &name, libc::O_RDONLY, 0)?;
            ensure_regular_file(candidate.as_raw_fd())?;
            if !retained.contains(&name) {
                result.push(name);
            }
        }
        result.sort_unstable();

        Ok(result)
    }

    /// Computes a retention plan without modifying the repository.
    pub fn plan_purge(&self, retain: usize) -> Result<(Vec<u64>, Vec<String>)> {
        let _operation_guard = self.operation_lock.lock();

        Ok((
            self.retained_backup_ids(retain)?,
            self.unreferenced_object_names(retain)?,
        ))
    }

    /// Opens every immutable object before restore staging can release the
    /// repository lock. Open descriptors pin the source inodes across purge.
    fn pin_backup_objects(&self, envelope: &BackupMetadata) -> Result<Vec<File>> {
        let files = openat_no_follow(&self.root, "objects", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;

        envelope
            .objects
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|object| {
                let file = File::from(openat_no_follow(
                    &files,
                    &object.object_name,
                    libc::O_RDONLY,
                    0,
                )?);
                ensure_regular_file(file.as_raw_fd())?;
                ensure!(
                    file.metadata()?.len() == object.file_size,
                    "repository object size mismatch"
                );

                Ok(file)
            })
            .collect()
    }

    /// Materializes every object referenced by a validated backup.
    fn materialize_backup_objects(
        &self,
        envelope: &BackupMetadata,
        target_dir: &OwnedFd,
        pinned_objects: &mut [File],
    ) -> Result<()> {
        validate_backup_objects(envelope)?;
        let vlog_dir = if envelope.objects.as_ref().is_some_and(|objects| {
            objects
                .iter()
                .any(|object| object.kind == RepositoryObjectKind::Vlog)
        }) {
            Some(mkdirat_exclusive(target_dir, "vlog", 0o700)?)
        } else {
            None
        };

        for (object, pinned) in envelope
            .objects
            .as_deref()
            .unwrap_or_default()
            .iter()
            .zip(pinned_objects)
        {
            let destination = match object.kind {
                RepositoryObjectKind::Sst => target_dir,
                RepositoryObjectKind::Vlog => vlog_dir
                    .as_ref()
                    .ok_or_else(|| anyhow!("vLog restore directory was not created"))?,
            };
            let (size, checksum) = copy_immutable_object_from_file(
                pinned.try_clone()?,
                destination,
                &object.source_path,
                object.file_size,
                object.file_checksum,
            )?;
            ensure!(
                size == object.file_size && checksum == object.file_checksum,
                "restored object identity mismatch"
            );
        }

        Ok(())
    }

    /// Writes a validated captured manifest into a restore staging directory.
    fn write_restore_manifest(target_dir: &OwnedFd, snapshot: &[u8]) -> Result<()> {
        let _: crate::manifest::ManifestRecord =
            serde_json::from_slice(snapshot).context("invalid restore manifest snapshot")?;

        for (name, bytes) in [("ENGINE_MANIFEST", snapshot), ("MANIFEST", &[][..])] {
            let mut file = File::from(openat_no_follow(
                target_dir,
                name,
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
                0o600,
            )?);
            file.write_all(bytes)?;
            file.sync_all()?;
        }

        fsync_fd(target_dir)
    }

    /// Atomically publishes a completed restore staging directory.
    fn publish_restore_staging(
        parent: &OwnedFd,
        staging: &str,
        target: &str,
    ) -> Result<Option<std::io::Error>> {
        ensure!(
            !staging.is_empty()
                && !target.is_empty()
                && staging != "."
                && staging != ".."
                && target != "."
                && target != ".."
                && !staging.contains('/')
                && !target.contains('/'),
            "restore publish names must be basenames"
        );
        let from = CString::new(staging)?;
        let to = CString::new(target)?;
        // SAFETY: parent is trusted and both names are generated/validated basenames.
        let result = unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                parent.as_raw_fd(),
                from.as_ptr(),
                parent.as_raw_fd(),
                to.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };

        if result != 0 {
            return Err(std::io::Error::last_os_error().into());
        }

        match fsync_fd(parent) {
            Ok(()) => Ok(None),
            Err(error) => match error.downcast::<std::io::Error>() {
                Ok(error) => Ok(Some(error)),
                Err(error) => Err(error),
            },
        }
    }

    #[cfg(target_os = "linux")]
    fn publish_pitr_restore_staging(
        parent: &OwnedFd,
        staging: &str,
        target: &str,
    ) -> Result<PitrRestorePublication> {
        #[cfg(test)]
        if PITR_RESTORE_PUBLICATION_TEST_MODE
            .lock()
            .unwrap()
            .remove(&pitr_restore_publication_key(parent, staging, target))
        {
            return Ok(PitrRestorePublication::Unknown {
                rename_error: std::io::Error::other("injected PITR restore rename failure"),
                revalidation_error: anyhow!("injected PITR restore revalidation failure"),
            });
        }
        let from = CString::new(staging)?;
        let to = CString::new(target)?;
        // SAFETY: parent is open and both NUL-terminated names remain valid for the syscall.
        let result = unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                parent.as_raw_fd(),
                from.as_ptr(),
                parent.as_raw_fd(),
                to.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };

        if result != 0 {
            let rename_error = std::io::Error::last_os_error();
            // `RENAME_NOREPLACE` refuses to replace, so `EEXIST` means the target
            // was already there and nothing was moved - the presence it explains
            // is someone else's, not this rename's. Reading that as a publication
            // would report a restore that never happened. Any other errno leaves
            // the rename's fate unknown, and only then does the target's presence
            // say it landed.
            if rename_error.kind() == std::io::ErrorKind::AlreadyExists {
                return Err(rename_error.into());
            }
            return match openat_no_follow(parent, target, libc::O_RDONLY | libc::O_DIRECTORY, 0) {
                Ok(_) => Ok(PitrRestorePublication::PublishedButNotDurable(rename_error)),
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
                {
                    Err(rename_error.into())
                }
                Err(revalidation_error) => Ok(PitrRestorePublication::Unknown {
                    rename_error,
                    revalidation_error,
                }),
            };
        }

        match fsync_fd(parent) {
            Ok(()) => Ok(PitrRestorePublication::Durable),
            Err(error) => Ok(PitrRestorePublication::PublishedButNotDurable(match error
                .downcast::<std::io::Error>(
            ) {
                Ok(error) => error,
                Err(error) => std::io::Error::other(error),
            })),
        }
    }

    /// Validates that a restore destination is an absent directory entry in a
    /// trusted parent, without following symlinks.
    pub fn validate_restore_target(target: impl AsRef<Path>) -> Result<()> {
        let target = target.as_ref();
        let parent = target.parent().unwrap_or_else(|| Path::new("."));
        let name = target
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| anyhow!("restore target must have a UTF-8 basename"))?;
        let parent_fd = open_directory_no_follow(parent)?;

        ensure_restore_target_absent(&parent_fd, name)
    }

    /// Restores one committed backup into an absent target directory.
    pub fn restore(
        &self,
        id: u64,
        target: impl AsRef<Path>,
        options: crate::lsm_storage::LsmStorageOptions,
    ) -> Result<RestoreOutcome> {
        let _operation_guard = self.operation_lock.lock();
        self.ensure_mutation_allowed()?;
        let replay = self.load_replay()?;
        ensure!(
            replay.committed_backup_ids.contains(&id),
            "backup {id} is not committed"
        );
        let target = target.as_ref();
        let parent = target.parent().unwrap_or_else(|| Path::new("."));
        let target_name = target
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| anyhow!("restore target must have a UTF-8 basename"))?;
        let parent_fd = open_directory_no_follow(parent)?;
        ensure_restore_target_absent(&parent_fd, target_name)?;
        let backups =
            openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let backup_dir = openat_no_follow(
            &backups,
            &id.to_string(),
            libc::O_RDONLY | libc::O_DIRECTORY,
            0,
        )?;
        let backup_bytes = read_backup_metadata(&backup_dir, "BACKUP_METADATA")?;
        let committed = replay
            .committed_backups
            .iter()
            .find(|entry| entry.backup_id == id)
            .ok_or_else(|| anyhow!("backup {id} is not committed"))?;
        let backup_metadata_checksum: [u8; 32] = Sha256::digest(&backup_bytes).into();
        ensure!(
            backup_metadata_checksum == committed.backup_metadata_checksum,
            "backup metadata checksum mismatch"
        );
        let envelope: BackupMetadata = serde_json::from_slice(&backup_bytes)?;
        validate_restore_options(&envelope, &options)?;
        ensure!(envelope.backup_id == id, "backup envelope id mismatch");
        ensure!(
            envelope.parent_backup_id == committed.parent_backup_id,
            "backup envelope parent mismatch"
        );
        ensure!(
            matches!(envelope.version, 1..=4),
            "unsupported backup envelope version"
        );
        if envelope.version >= 2 {
            ensure!(
                backup_bytes == serde_json::to_vec(&envelope)?,
                "backup envelope is not canonically encoded"
            );
        }
        validate_backup_objects(&envelope)?;
        ensure!(
            envelope.objects.is_some(),
            "restore requires a backup object map"
        );
        validate_backup_object_metadata_on_disk(&self.root, &envelope)?;
        let snapshot = read_backup_metadata(&backup_dir, "ENGINE_MANIFEST")?;
        ensure!(
            envelope.engine_manifest_len == snapshot.len() as u64,
            "backup engine manifest length mismatch"
        );
        let engine_manifest_checksum: [u8; 32] = Sha256::digest(&snapshot).into();
        ensure!(
            envelope.engine_manifest_checksum == engine_manifest_checksum,
            "backup engine manifest checksum mismatch"
        );
        validate_restore_snapshot_objects(&envelope, &snapshot)?;
        let (staging_name, staging_fd) = Self::create_restore_staging(&parent_fd, target_name)?;
        let mut cleanup = RestoreStagingCleanup {
            parent: &parent_fd,
            name: staging_name.clone(),
        };
        let mut pinned_objects = self.pin_backup_objects(&envelope)?;
        self.stale_after_restore.store(true, Ordering::Release);
        self._lock.unlock()?;
        let relock_guard = RepositoryRelockGuard::new(&self._lock, &self.usable);
        #[cfg(test)]
        restore_unlock_test_hook::pause(target_name);
        #[cfg(feature = "chaos-testing")]
        crate::chaos::failpoint::fail_point!("backup.restore.after_unlock");
        let result = (|| {
            self.materialize_backup_objects(&envelope, &staging_fd, &mut pinned_objects)?;
            Self::write_restore_manifest(&staging_fd, &snapshot)?;
            let durability_error =
                Self::publish_restore_staging(&parent_fd, &staging_name, target_name)?;
            cleanup.disarm();

            Ok(match durability_error {
                Some(error) => RestoreOutcome::PublishedButNotDurable {
                    target: target.to_path_buf(),
                    error,
                },
                None => RestoreOutcome::Restored,
            })
        })();
        let relock = relock_guard.reacquire();

        match relock {
            Ok(()) => result,
            Err(error) => {
                Err(error.context("failed to reacquire backup repository lock after restore"))
            }
        }
    }

    /// Creates a unique sibling staging directory for a restore operation.
    fn create_restore_staging(parent: &OwnedFd, target_name: &str) -> Result<(String, OwnedFd)> {
        ensure!(
            !target_name.is_empty(),
            "restore target name must not be empty"
        );

        for _ in 0..32 {
            let sequence = OBJECT_TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
            let name = format!(".{target_name}.restore-{}-{sequence}", std::process::id());
            match mkdirat_exclusive(parent, &name, 0o700) {
                Ok(fd) => return Ok((name, fd)),
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::AlreadyExists) => {
                }
                Err(error) => return Err(error),
            }
        }

        bail!("failed to allocate unique restore staging directory")
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn publish_object(
        &self,
        source_dir: &OwnedFd,
        source_name: &str,
        kind: RepositoryObjectKind,
        file_id: u64,
        file_size: u64,
        file_checksum: [u8; 32],
        use_hard_links: bool,
    ) -> Result<bool> {
        self.ensure_mutation_allowed()?;
        let _operation_guard = self.operation_lock.lock();
        self.ensure_mutation_allowed()?;
        let files = openat_no_follow(&self.root, "objects", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let object_name = derived_object_name(kind, file_id, file_checksum);

        copy_or_reuse_object(
            source_dir,
            source_name,
            &files,
            &object_name,
            file_size,
            file_checksum,
            use_hard_links,
        )
    }

    pub(crate) fn publish_capture_objects(
        &self,
        storage: &crate::lsm_storage::LsmStorageInner,
        capture: &crate::checkpoint::CheckpointCapture<'_>,
        use_hard_links: bool,
        cancelled: Option<&AtomicBool>,
    ) -> Result<(Vec<BackupObjectRef>, u64, u64, Vec<String>)> {
        self.ensure_mutation_allowed()?;
        let _operation_guard = self.operation_lock.lock();
        self.ensure_mutation_allowed()?;
        ensure!(
            capture.immutable_file_metadata.len() == capture.sst_ids.len() + capture.vlog_ids.len(),
            "capture immutable metadata is incomplete"
        );
        let mut identities = HashSet::new();
        for identity in &capture.immutable_file_metadata {
            ensure!(
                identities.insert(identity.identity()),
                "capture immutable metadata contains duplicates"
            );
            ensure!(
                match identity.kind {
                    crate::manifest::ImmutableFileKind::Sst => {
                        identity.file_id <= usize::MAX as u64
                            && capture.sst_ids.contains(&(identity.file_id as usize))
                    }
                    crate::manifest::ImmutableFileKind::Vlog => {
                        identity.file_id <= u32::MAX as u64
                            && capture.vlog_ids.contains(&(identity.file_id as u32))
                    }
                },
                "capture immutable metadata does not match pinned file IDs"
            );
        }
        let source_root = open_directory_no_follow(storage.db_path())?;
        let vlog_root = storage
            .vlog
            .as_ref()
            .map(|vlog| open_directory_no_follow(&vlog.path))
            .transpose()?;
        let mut reused = 0_u64;
        let mut published = 0_u64;
        let mut objects = Vec::with_capacity(capture.immutable_file_metadata.len());
        let mut new_objects = Vec::new();
        for identity in &capture.immutable_file_metadata {
            if cancelled.is_some_and(|cancelled| cancelled.load(Ordering::Acquire)) {
                if let Err(cleanup_error) = self.remove_objects(&new_objects) {
                    return Err(anyhow!("backup cancelled before object publication")
                        .context(format!("object cleanup failed: {cleanup_error}")));
                }
                bail!("backup cancelled before object publication");
            }
            let (directory, name) = match identity.kind {
                crate::manifest::ImmutableFileKind::Sst => {
                    (&source_root, format!("{:05}.sst", identity.file_id))
                }
                crate::manifest::ImmutableFileKind::Vlog => (
                    vlog_root
                        .as_ref()
                        .ok_or_else(|| anyhow!("vLog identity without a vLog source"))?,
                    format!("{}.vlog", identity.file_id),
                ),
            };
            let kind = match identity.kind {
                crate::manifest::ImmutableFileKind::Sst => RepositoryObjectKind::Sst,
                crate::manifest::ImmutableFileKind::Vlog => RepositoryObjectKind::Vlog,
            };
            let object_name = derived_object_name(kind, identity.file_id, identity.file_checksum);
            let reused_object = match self.publish_object(
                directory,
                &name,
                kind,
                identity.file_id,
                identity.file_size,
                identity.file_checksum,
                use_hard_links,
            ) {
                Ok(reused) => reused,
                Err(error) => {
                    if let Err(cleanup_error) = self.remove_objects(&new_objects) {
                        return Err(error.context(format!(
                            "failed to reclaim attempt-owned objects after publication error: {cleanup_error}"
                        )));
                    }
                    return Err(error);
                }
            };
            if reused_object {
                let Some(total) = reused.checked_add(identity.file_size) else {
                    if let Err(cleanup_error) = self.remove_objects(&new_objects) {
                        return Err(anyhow!("reused byte count overflow")
                            .context(format!("object cleanup failed: {cleanup_error}")));
                    }
                    bail!("reused byte count overflow");
                };
                reused = total;
            } else {
                new_objects.push(object_name.clone());
                let Some(total) = published.checked_add(identity.file_size) else {
                    if let Err(cleanup_error) = self.remove_objects(&new_objects) {
                        return Err(anyhow!("published byte count overflow")
                            .context(format!("object cleanup failed: {cleanup_error}")));
                    }
                    bail!("published byte count overflow");
                };
                published = total;
            }
            objects.push(BackupObjectRef {
                kind,
                source_path: name,
                object_name,
                file_id: identity.file_id,
                file_size: identity.file_size,
                file_checksum: identity.file_checksum,
            });
        }
        if cancelled.is_some_and(|cancelled| cancelled.load(Ordering::Acquire)) {
            if let Err(cleanup_error) = self.remove_objects(&new_objects) {
                return Err(anyhow!("backup cancelled after object publication")
                    .context(format!("object cleanup failed: {cleanup_error}")));
            }
            bail!("backup cancelled after object publication");
        }
        objects.sort_by(|left, right| left.object_name.cmp(&right.object_name));

        Ok((objects, published, reused, new_objects))
    }

    fn remove_objects(&self, names: &[String]) -> Result<()> {
        self.ensure_mutation_allowed()?;
        let _operation_guard = self.operation_lock.lock();
        self.ensure_mutation_allowed()?;
        if names.is_empty() {
            return Ok(());
        }
        let files = openat_no_follow(&self.root, "objects", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let mut first_error = None;

        for name in names {
            if let Err(error) = ensure_repository_object_name(name)
                .and_then(|_| validate_object_before_reclaim(&files, name))
            {
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound)
                {
                    continue;
                }
                first_error.get_or_insert(error);
                continue;
            }
            let name = CString::new(name.as_str())?;
            // SAFETY: files is an open directory descriptor and name is a live C string.
            let result = unsafe { libc::unlinkat(files.as_raw_fd(), name.as_ptr(), 0) };
            if result != 0 && std::io::Error::last_os_error().kind() != std::io::ErrorKind::NotFound
            {
                first_error.get_or_insert(anyhow!("failed to remove cancelled backup object"));
            }
        }
        if let Err(error) = fsync_fd(&files) {
            first_error.get_or_insert(error);
        }

        first_error.map_or(Ok(()), Err)
    }

    pub fn verify(&self, id: u64) -> Result<()> {
        let _operation_guard = self.operation_lock.lock();
        let replay = self.load_replay()?;
        let backups =
            openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let committed = replay
            .committed_backups
            .iter()
            .find(|entry| entry.backup_id == id)
            .ok_or_else(|| anyhow!("backup {id} is not committed"))?;
        let backup = openat_no_follow(
            &backups,
            &id.to_string(),
            libc::O_RDONLY | libc::O_DIRECTORY,
            0,
        )?;
        let backup_bytes = read_backup_metadata(&backup, "BACKUP_METADATA")?;
        let checksum: [u8; 32] = Sha256::digest(&backup_bytes).into();
        ensure!(
            checksum == committed.backup_metadata_checksum,
            "backup metadata checksum mismatch"
        );
        let snapshot_bytes = read_backup_metadata(&backup, "ENGINE_MANIFEST")?;
        let envelope: BackupMetadata = serde_json::from_slice(&backup_bytes)?;
        ensure!(
            envelope.backup_id == id
                && envelope.parent_backup_id == committed.parent_backup_id
                && matches!(envelope.version, 1..=4),
            "backup envelope identity mismatch"
        );
        if envelope.version >= 2 {
            ensure!(
                backup_bytes == serde_json::to_vec(&envelope)?,
                "backup envelope is not canonically encoded"
            );
        }
        validate_backup_objects(&envelope)?;
        validate_backup_objects_on_disk(&self.root, &envelope)?;
        ensure!(
            envelope.engine_manifest_len == snapshot_bytes.len() as u64,
            "backup engine manifest length mismatch"
        );
        let engine_manifest_checksum: [u8; 32] = Sha256::digest(&snapshot_bytes).into();
        ensure!(
            envelope.engine_manifest_checksum == engine_manifest_checksum,
            "backup engine manifest checksum mismatch"
        );

        if envelope.version >= 2 {
            validate_restore_snapshot_objects(&envelope, &snapshot_bytes)?;
        }

        Ok(())
    }

    /// Verifies every committed backup and all referenced immutable objects.
    pub fn verify_all(&self) -> Result<()> {
        let _operation_guard = self.operation_lock.lock();
        let replay = self.load_replay()?;

        for id in &replay.committed_backup_ids {
            self.verify(*id)
                .with_context(|| format!("backup {id} failed verification"))?;
        }

        Ok(())
    }

    /// Verifies the durable PITR catalog and its repository WAL/seal objects.
    #[cfg(target_os = "linux")]
    pub fn verify_pitr(
        &self,
        options: crate::pitr::api::VerifyPitrOptions,
    ) -> Result<crate::pitr::api::VerifyPitrReport> {
        options.validate()?;
        let _operation_guard = self.operation_lock.lock();
        self.ensure_usable()?;
        let catalog_fd = openat_no_follow(&self.root, "PITR_CATALOG_LOG", libc::O_RDONLY, 0)?;
        let mut catalog_file = File::from(catalog_fd);
        let mut catalog_bytes = Vec::new();
        catalog_file.read_to_end(&mut catalog_bytes)?;
        let replay = crate::pitr::catalog::replay_catalog(&catalog_bytes)?;
        let deep = matches!(
            options.depth,
            crate::pitr::api::VerifyPitrDepth::Deep { .. }
        );
        let catalog_digest =
            pitr_repository_view_digest(replay.prefix_digest, &self.load_replay()?);
        let query_digest = crate::pitr::api::verification_query_digest(options)?;
        let catalog_high_water = replay.sequence;
        let start = match options.cursor {
            None => 0,
            Some(cursor) => {
                ensure!(
                    cursor.catalog_digest == catalog_digest
                        && cursor.catalog_high_water == catalog_high_water
                        && cursor.query_digest == query_digest,
                    "PITR verification cursor does not match the current catalog or query"
                );
                usize::try_from(cursor.interval_index)
                    .map_err(|_| anyhow!("PITR verification cursor is too large"))?
            }
        };
        #[derive(Clone, Copy)]
        enum VerifySegment<'a> {
            Legacy(&'a crate::pitr::catalog::SegmentMetadata),
            V9(&'a crate::pitr::catalog::ArchiveSegmentMetadata),
        }
        let mut segments = Vec::new();
        for record in &replay.records {
            match record {
                crate::pitr::catalog::PitrCatalogRecord::CommitSegment { metadata } => {
                    if options.selector.is_none_or(|selector| {
                        metadata.key.timeline_id.0 == selector.timeline_id
                            && selector
                                .archive_epoch_id
                                .is_none_or(|epoch| metadata.key.archive_epoch_id.0 == epoch)
                    }) {
                        segments.push(VerifySegment::Legacy(metadata));
                    }
                }
                crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 { metadata } => {
                    if options.selector.is_none_or(|selector| {
                        metadata.key.timeline_id.0 == selector.timeline_id
                            && selector
                                .archive_epoch_id
                                .is_none_or(|epoch| metadata.key.archive_epoch_id.0 == epoch)
                    }) {
                        segments.push(VerifySegment::V9(metadata.as_ref()));
                    }
                }
                crate::pitr::catalog::PitrCatalogRecord::RetentionSnapshot(snapshot) => {
                    for metadata in &snapshot.segments {
                        if options.selector.is_none_or(|selector| {
                            metadata.key.timeline_id.0 == selector.timeline_id
                                && selector
                                    .archive_epoch_id
                                    .is_none_or(|epoch| metadata.key.archive_epoch_id.0 == epoch)
                        }) {
                            segments.push(VerifySegment::Legacy(metadata));
                        }
                    }
                    for metadata in &snapshot.v9_segments {
                        if options.selector.is_none_or(|selector| {
                            metadata.key.timeline_id.0 == selector.timeline_id
                                && selector
                                    .archive_epoch_id
                                    .is_none_or(|epoch| metadata.key.archive_epoch_id.0 == epoch)
                        }) {
                            segments.push(VerifySegment::V9(metadata));
                        }
                    }
                }
                crate::pitr::catalog::PitrCatalogRecord::CoverageBreak(_)
                | crate::pitr::catalog::PitrCatalogRecord::CoverageBreakV9(_) => {}
            }
        }
        ensure!(
            start <= segments.len(),
            "PITR verification cursor is past the catalog"
        );
        let end = start
            .saturating_add(options.page_size.get())
            .min(segments.len());
        // Reports can extend bases only through verified segments. Loading
        // every seal/index before verification would bypass structured corruption
        // reporting and inspect objects beyond the current page.
        let intervals_through = |verified_end: usize| {
            let mut legacy = Vec::new();
            let mut v9 = Vec::new();
            for seg in &segments[..verified_end] {
                match seg {
                    VerifySegment::Legacy(m) => legacy.push(*m),
                    VerifySegment::V9(m) => v9.push(*m),
                }
            }
            self.load_pitr_base_intervals_for_segments_with_v9(options.selector, &legacy, &v9)
        };
        let wal_dir = openat_no_follow(&self.root, "wal", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let mut last_verified_commit_ts = None;
        for (page_index, segment) in segments[start..end].iter().enumerate() {
            let verified_end = start + page_index;
            let (seg_id, seg_last_commit_ts) = match *segment {
                VerifySegment::Legacy(metadata) => {
                    let sealed_frontier_format = matches!(
                        metadata.wal_format_version,
                        crate::wal::format::WAL_FORMAT_VERSION_V7
                            | crate::wal::format::WAL_FORMAT_VERSION_V8
                    );
                    let wal_name = crate::pitr::archive::archive_object_name(
                        metadata.key.timeline_id,
                        metadata.key.archive_epoch_id,
                        metadata.key.segment_id,
                        crate::pitr::archive::ArchiveObjectKind::Wal,
                        metadata.wal_digest,
                    );
                    let seal_name = crate::pitr::archive::archive_object_name(
                        metadata.key.timeline_id,
                        metadata.key.archive_epoch_id,
                        metadata.key.segment_id,
                        crate::pitr::archive::ArchiveObjectKind::Seal,
                        metadata.seal_digest,
                    );
                    let mut sealed_wal_bytes = None;
                    let mut sealed_seal_bytes = None;
                    for (name, expected_bytes, expected_digest, digest, kind, object_kind) in [
                        (
                            wal_name,
                            Some(metadata.wal_bytes),
                            metadata.wal_digest,
                            crate::pitr::archive::SourceObjectDigest::for_wal_format(
                                metadata.wal_format_version,
                            )?,
                            crate::pitr::api::SegmentFailureKind::Missing,
                            crate::pitr::archive::ArchiveObjectKind::Wal,
                        ),
                        (
                            seal_name,
                            None,
                            metadata.seal_digest,
                            crate::pitr::archive::SourceObjectDigest::WholeObject,
                            crate::pitr::api::SegmentFailureKind::Missing,
                            crate::pitr::archive::ArchiveObjectKind::Seal,
                        ),
                    ] {
                        let fd = match openat_no_follow(&wal_dir, &name, libc::O_RDONLY, 0) {
                            Ok(fd) => fd,
                            Err(_) => {
                                return Ok(crate::pitr::api::VerifyPitrReport {
                                    verified_intervals: intervals_through(verified_end)?,
                                    next_cursor: None,
                                    first_failure: Some(crate::pitr::api::SegmentFailureLocator {
                                        expected_segment_id: Some(metadata.key.segment_id.0),
                                        decoded_anchor: None,
                                        catalog_sequence: None,
                                        kind,
                                    }),
                                    last_verified_commit_ts,
                                });
                            }
                        };
                        let mut file = File::from(fd);
                        let mut bytes = Vec::new();
                        file.read_to_end(&mut bytes)?;
                        if expected_bytes.is_some_and(|size| size != bytes.len() as u64)
                            || !digest
                                .digest(&bytes)
                                .is_ok_and(|actual| actual.as_slice() == expected_digest)
                        {
                            return Ok(crate::pitr::api::VerifyPitrReport {
                                verified_intervals: intervals_through(verified_end)?,
                                next_cursor: None,
                                first_failure: Some(crate::pitr::api::SegmentFailureLocator {
                                    expected_segment_id: Some(metadata.key.segment_id.0),
                                    decoded_anchor: None,
                                    catalog_sequence: None,
                                    kind: crate::pitr::api::SegmentFailureKind::Corrupt,
                                }),
                                last_verified_commit_ts,
                            });
                        }
                        if deep
                            && !sealed_frontier_format
                            && object_kind == crate::pitr::archive::ArchiveObjectKind::Wal
                        {
                            crate::pitr::restore::decode_restore_wal_batches_for_segment(
                                &bytes,
                                metadata,
                                crate::pitr::LIVE_WAL_V5_LIMITS,
                            )?;
                        }
                        if deep && sealed_frontier_format {
                            match object_kind {
                                crate::pitr::archive::ArchiveObjectKind::Wal => {
                                    sealed_wal_bytes = Some(bytes);
                                }
                                crate::pitr::archive::ArchiveObjectKind::Seal => {
                                    sealed_seal_bytes = Some(bytes);
                                }
                                crate::pitr::archive::ArchiveObjectKind::Index => {
                                    unreachable!("legacy verification does not load V9 index")
                                }
                            }
                        }
                    }
                    if deep && sealed_frontier_format {
                        let wal_bytes = sealed_wal_bytes
                            .as_deref()
                            .context("deep PITR verification did not load the sealed WAL object")?;
                        let seal_bytes = sealed_seal_bytes
                            .as_deref()
                            .context("deep PITR verification did not load the seal object")?;
                        let verification = match metadata.wal_format_version {
                            crate::wal::format::WAL_FORMAT_VERSION_V7 => {
                                crate::pitr::archive::verify_v7_archive_objects(
                                    metadata, wal_bytes, seal_bytes,
                                )
                            }
                            crate::wal::format::WAL_FORMAT_VERSION_V8 => {
                                crate::pitr::archive::verify_v8_archive_objects(
                                    metadata, wal_bytes, seal_bytes,
                                )
                            }
                            _ => unreachable!("sealed frontier format was checked above"),
                        };
                        if verification.is_err() {
                            return Ok(crate::pitr::api::VerifyPitrReport {
                                verified_intervals: intervals_through(verified_end)?,
                                next_cursor: None,
                                first_failure: Some(crate::pitr::api::SegmentFailureLocator {
                                    expected_segment_id: Some(metadata.key.segment_id.0),
                                    decoded_anchor: None,
                                    catalog_sequence: None,
                                    kind: crate::pitr::api::SegmentFailureKind::Corrupt,
                                }),
                                last_verified_commit_ts,
                            });
                        }
                    }
                    (metadata.key.segment_id.0, metadata.last_commit_ts)
                }
                VerifySegment::V9(metadata) => {
                    let wal_name = crate::pitr::archive::archive_object_name(
                        metadata.key.timeline_id,
                        metadata.key.archive_epoch_id,
                        metadata.key.segment_id,
                        crate::pitr::archive::ArchiveObjectKind::Wal,
                        metadata.wal_digest,
                    );
                    let index_name = crate::pitr::archive::archive_object_name(
                        metadata.key.timeline_id,
                        metadata.key.archive_epoch_id,
                        metadata.key.segment_id,
                        crate::pitr::archive::ArchiveObjectKind::Index,
                        metadata.index_digest,
                    );
                    let expected_index_len = (|| -> Result<u64> {
                        let batch_count = usize::try_from(metadata.batch_count)?;
                        let body_len =
                            batch_count
                                .checked_mul(crate::pitr::seal::V8_ENTRY_BYTES)
                                .ok_or_else(|| anyhow!("v9 PITR index body size overflows"))?;
                        let total = crate::pitr::v9_archive::V9_INDEX_HEADER_BYTES
                            .checked_add(body_len)
                            .ok_or_else(|| anyhow!("v9 PITR index expected size overflows"))?;
                        Ok(u64::try_from(total)?)
                    })()?;
                    let mut v9_wal_bytes = None;
                    let mut v9_index_bytes = None;
                    for (name, expected_bytes, expected_digest, object_kind) in [
                        (
                            wal_name,
                            metadata.wal_bytes,
                            metadata.wal_digest,
                            crate::pitr::archive::ArchiveObjectKind::Wal,
                        ),
                        (
                            index_name,
                            expected_index_len,
                            metadata.index_digest,
                            crate::pitr::archive::ArchiveObjectKind::Index,
                        ),
                    ] {
                        let fd = match openat_no_follow(&wal_dir, &name, libc::O_RDONLY, 0) {
                            Ok(fd) => fd,
                            Err(_) => {
                                return Ok(crate::pitr::api::VerifyPitrReport {
                                    verified_intervals: intervals_through(verified_end)?,
                                    next_cursor: None,
                                    first_failure: Some(crate::pitr::api::SegmentFailureLocator {
                                        expected_segment_id: Some(metadata.key.segment_id.0),
                                        decoded_anchor: None,
                                        catalog_sequence: None,
                                        kind: crate::pitr::api::SegmentFailureKind::Missing,
                                    }),
                                    last_verified_commit_ts,
                                });
                            }
                        };
                        let file = File::from(fd);
                        let actual_len = file.metadata()?.len();
                        if actual_len != expected_bytes {
                            return Ok(crate::pitr::api::VerifyPitrReport {
                                verified_intervals: intervals_through(verified_end)?,
                                next_cursor: None,
                                first_failure: Some(crate::pitr::api::SegmentFailureLocator {
                                    expected_segment_id: Some(metadata.key.segment_id.0),
                                    decoded_anchor: None,
                                    catalog_sequence: None,
                                    kind: crate::pitr::api::SegmentFailureKind::Corrupt,
                                }),
                                last_verified_commit_ts,
                            });
                        }
                        let mut bytes = Vec::new();
                        file.take(expected_bytes.saturating_add(1))
                            .read_to_end(&mut bytes)?;
                        if bytes.len() as u64 != expected_bytes
                            || Sha256::digest(&bytes).as_slice() != expected_digest
                        {
                            return Ok(crate::pitr::api::VerifyPitrReport {
                                verified_intervals: intervals_through(verified_end)?,
                                next_cursor: None,
                                first_failure: Some(crate::pitr::api::SegmentFailureLocator {
                                    expected_segment_id: Some(metadata.key.segment_id.0),
                                    decoded_anchor: None,
                                    catalog_sequence: None,
                                    kind: crate::pitr::api::SegmentFailureKind::Corrupt,
                                }),
                                last_verified_commit_ts,
                            });
                        }
                        if deep {
                            match object_kind {
                                crate::pitr::archive::ArchiveObjectKind::Wal => {
                                    v9_wal_bytes = Some(bytes);
                                }
                                crate::pitr::archive::ArchiveObjectKind::Index => {
                                    v9_index_bytes = Some(bytes);
                                }
                                crate::pitr::archive::ArchiveObjectKind::Seal => {
                                    unreachable!("V9 verification does not load seal sidecars")
                                }
                            }
                        }
                    }
                    if deep {
                        let wal_bytes = v9_wal_bytes
                            .as_deref()
                            .context("deep V9 PITR verification did not load WAL object")?;
                        let index_bytes = v9_index_bytes
                            .as_deref()
                            .context("deep V9 PITR verification did not load .v9idx object")?;
                        if crate::pitr::v9_archive::verify_v9_archive_objects(
                            metadata,
                            wal_bytes,
                            index_bytes,
                        )
                        .is_err()
                        {
                            return Ok(crate::pitr::api::VerifyPitrReport {
                                verified_intervals: intervals_through(verified_end)?,
                                next_cursor: None,
                                first_failure: Some(crate::pitr::api::SegmentFailureLocator {
                                    expected_segment_id: Some(metadata.key.segment_id.0),
                                    decoded_anchor: None,
                                    catalog_sequence: None,
                                    kind: crate::pitr::api::SegmentFailureKind::Corrupt,
                                }),
                                last_verified_commit_ts,
                            });
                        }
                    }
                    (metadata.key.segment_id.0, metadata.last_commit_ts)
                }
            };
            let _ = seg_id;
            last_verified_commit_ts = seg_last_commit_ts.or(last_verified_commit_ts);
        }
        let next_cursor = (end < segments.len()).then_some(crate::pitr::api::VerifyPitrCursor {
            catalog_digest,
            catalog_high_water,
            query_digest,
            interval_index: u64::try_from(end)
                .map_err(|_| anyhow!("PITR verification index overflow"))?,
        });

        Ok(crate::pitr::api::VerifyPitrReport {
            verified_intervals: intervals_through(end)?,
            next_cursor,
            first_failure: None,
            last_verified_commit_ts,
        })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn pitr_status_page(
        &self,
        options: crate::pitr::api::PitrStatusOptions,
    ) -> Result<crate::pitr::api::RecoveryIntervalPage> {
        options.validate()?;
        let _operation_guard = self.operation_lock.lock();
        self.ensure_usable()?;
        let catalog_bytes =
            match openat_no_follow(&self.root, "PITR_CATALOG_LOG", libc::O_RDONLY, 0) {
                Ok(fd) => {
                    let mut file = File::from(fd);
                    let mut bytes = Vec::new();
                    file.read_to_end(&mut bytes)?;
                    bytes
                }
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
                {
                    Vec::new()
                }
                Err(error) => return Err(error),
            };
        let replay = crate::pitr::catalog::replay_catalog(&catalog_bytes)?;
        let intervals = self.load_pitr_base_intervals(None)?;
        let catalog_digest =
            pitr_repository_view_digest(replay.prefix_digest, &self.load_replay()?);

        crate::pitr::api::page_recovery_intervals(
            &intervals,
            options,
            catalog_digest,
            replay.sequence,
        )
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn pitr_storage_accounting(&self) -> Result<(u64, u64)> {
        let _operation_guard = self.operation_lock.lock();
        self.ensure_usable()?;
        let catalog_bytes =
            match openat_no_follow(&self.root, "PITR_CATALOG_LOG", libc::O_RDONLY, 0) {
                Ok(fd) => {
                    let mut bytes = Vec::new();
                    File::from(fd).read_to_end(&mut bytes)?;
                    bytes
                }
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
                {
                    Vec::new()
                }
                Err(error) => return Err(error),
            };
        let replay = crate::pitr::catalog::replay_catalog(&catalog_bytes)?;
        let mut referenced = HashSet::new();
        for record in replay.records {
            let (segments, v9_segments) = match record {
                crate::pitr::catalog::PitrCatalogRecord::CommitSegment { metadata } => {
                    (vec![metadata], Vec::new())
                }
                crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 { metadata } => {
                    (Vec::new(), vec![*metadata])
                }
                crate::pitr::catalog::PitrCatalogRecord::RetentionSnapshot(snapshot) => {
                    (snapshot.segments, snapshot.v9_segments)
                }
                crate::pitr::catalog::PitrCatalogRecord::CoverageBreak(_)
                | crate::pitr::catalog::PitrCatalogRecord::CoverageBreakV9(_) => {
                    (Vec::new(), Vec::new())
                }
            };
            for metadata in segments {
                referenced.insert(crate::pitr::archive::archive_object_name(
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Wal,
                    metadata.wal_digest,
                ));
                referenced.insert(crate::pitr::archive::archive_object_name(
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Seal,
                    metadata.seal_digest,
                ));
            }
            for metadata in v9_segments {
                referenced.insert(crate::pitr::archive::archive_object_name(
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Wal,
                    metadata.wal_digest,
                ));
                referenced.insert(crate::pitr::archive::archive_object_name(
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Index,
                    metadata.index_digest,
                ));
            }
        }
        let wal_dir =
            match openat_no_follow(&self.root, "wal", libc::O_RDONLY | libc::O_DIRECTORY, 0) {
                Ok(directory) => directory,
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
                {
                    return Ok((0, 0));
                }
                Err(error) => return Err(error),
            };
        let mut staging = 0_u64;
        let mut orphan = 0_u64;

        for entry in std::fs::read_dir(format!("/proc/self/fd/{}", wal_dir.as_raw_fd()))? {
            let entry = entry?;
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Ok(file) = openat_no_follow(&wal_dir, &name, libc::O_RDONLY, 0) else {
                continue;
            };
            let bytes = File::from(file).metadata()?.len();
            if name.starts_with('.') && name.contains(".tmp-") {
                staging = staging.saturating_add(bytes);
            } else if (name.ends_with(".wal")
                || name.ends_with(".seal")
                || name.ends_with(".v9idx"))
                && !referenced.contains(&name)
            {
                orphan = orphan.saturating_add(bytes);
            }
        }

        Ok((staging, orphan))
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn has_pitr_base(
        &self,
        timeline_id: [u8; 16],
        archive_epoch_id: [u8; 16],
    ) -> Result<bool> {
        let _operation_guard = self.operation_lock.lock();
        self.ensure_usable()?;

        Ok(!self
            .load_pitr_base_intervals(Some(crate::pitr::api::RecoverySelector {
                timeline_id,
                archive_epoch_id: Some(archive_epoch_id),
                base_backup_id: None,
            }))?
            .is_empty())
    }

    #[cfg(target_os = "linux")]
    fn load_pitr_base_intervals(
        &self,
        selector: Option<crate::pitr::api::RecoverySelector>,
    ) -> Result<Vec<crate::pitr::api::RecoveryInterval>> {
        let catalog_bytes =
            match openat_no_follow(&self.root, "PITR_CATALOG_LOG", libc::O_RDONLY, 0) {
                Ok(fd) => {
                    let mut file = File::from(fd);
                    let mut bytes = Vec::new();
                    file.read_to_end(&mut bytes)?;
                    bytes
                }
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
                {
                    Vec::new()
                }
                Err(error) => return Err(error),
            };
        let catalog = crate::pitr::catalog::replay_catalog(&catalog_bytes)?;
        let mut segments = Vec::new();
        let mut v9_segments = Vec::new();
        for record in &catalog.records {
            match record {
                crate::pitr::catalog::PitrCatalogRecord::CommitSegment { metadata } => {
                    segments.push(metadata);
                }
                crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 { metadata } => {
                    v9_segments.push(metadata.as_ref());
                }
                crate::pitr::catalog::PitrCatalogRecord::RetentionSnapshot(snapshot) => {
                    segments.extend(&snapshot.segments);
                    v9_segments.extend(&snapshot.v9_segments);
                }
                crate::pitr::catalog::PitrCatalogRecord::CoverageBreak(_)
                | crate::pitr::catalog::PitrCatalogRecord::CoverageBreakV9(_) => {}
            }
        }

        self.load_pitr_base_intervals_for_segments_with_v9(selector, &segments, &v9_segments)
    }

    #[cfg(target_os = "linux")]
    fn load_pitr_base_intervals_for_segments(
        &self,
        selector: Option<crate::pitr::api::RecoverySelector>,
        segments: &[&crate::pitr::catalog::SegmentMetadata],
    ) -> Result<Vec<crate::pitr::api::RecoveryInterval>> {
        self.load_pitr_base_intervals_for_segments_with_v9(selector, segments, &[])
    }

    #[cfg(target_os = "linux")]
    fn load_pitr_base_intervals_for_segments_with_v9(
        &self,
        selector: Option<crate::pitr::api::RecoverySelector>,
        segments: &[&crate::pitr::catalog::SegmentMetadata],
        v9_segments: &[&crate::pitr::catalog::ArchiveSegmentMetadata],
    ) -> Result<Vec<crate::pitr::api::RecoveryInterval>> {
        let replay = self.load_replay()?;
        let backups =
            openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let mut intervals: Vec<(
            crate::pitr::base::PitrBaseMetadata,
            crate::pitr::api::RecoveryInterval,
        )> = Vec::new();
        for committed in replay.committed_backups {
            if selector.is_some_and(|selector| {
                selector
                    .base_backup_id
                    .is_some_and(|base_backup_id| base_backup_id != committed.backup_id)
            }) {
                continue;
            }
            let backup_dir = openat_no_follow(
                &backups,
                &committed.backup_id.to_string(),
                libc::O_RDONLY | libc::O_DIRECTORY,
                0,
            )?;
            let metadata: BackupMetadata =
                serde_json::from_slice(&read_backup_metadata(&backup_dir, "BACKUP_METADATA")?)?;
            let Some(base) = metadata.pitr_base else {
                continue;
            };
            if selector.is_some_and(|selector| {
                selector.timeline_id != base.timeline_id
                    || selector
                        .archive_epoch_id
                        .is_some_and(|epoch| epoch != base.archive_epoch_id)
            }) {
                continue;
            }
            let interval = public_pitr_base_interval(&base, committed.backup_id)?;
            intervals.push((base, interval));
        }
        let mut segments = segments.to_vec();
        segments.sort_by_key(|metadata| metadata.key.segment_id.0);
        segments.dedup_by_key(|metadata| metadata.key);
        let mut v9_segments = v9_segments.to_vec();
        v9_segments.sort_by_key(|metadata| metadata.key.segment_id.0);
        v9_segments.dedup_by_key(|metadata| metadata.key);
        let wal_dir =
            match openat_no_follow(&self.root, "wal", libc::O_RDONLY | libc::O_DIRECTORY, 0) {
                Ok(wal_dir) => Some(wal_dir),
                Err(error)
                    if segments.is_empty()
                        && v9_segments.is_empty()
                        && error
                            .downcast_ref::<std::io::Error>()
                            .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
                {
                    None
                }
                Err(error) => return Err(error),
            };
        let read_seal_time_bounds = |metadata: &crate::pitr::catalog::SegmentMetadata| -> Result<(
            Option<crate::pitr::RecordedAt>,
            Option<crate::pitr::RecordedAt>,
        )> {
            let seal_name = crate::pitr::archive::archive_object_name(
                metadata.key.timeline_id,
                metadata.key.archive_epoch_id,
                metadata.key.segment_id,
                crate::pitr::archive::ArchiveObjectKind::Seal,
                metadata.seal_digest,
            );
            let seal_fd = openat_no_follow(
                wal_dir
                    .as_ref()
                    .ok_or_else(|| anyhow!("PITR WAL object directory is missing"))?,
                &seal_name,
                libc::O_RDONLY,
                0,
            )?;
            let (_, seal_bytes) =
                crate::pitr::seal::read_seal_file(File::from(seal_fd), Some(metadata.wal_bytes))?;
            match metadata.wal_format_version {
                crate::wal::format::WAL_FORMAT_VERSION_V7 => {
                    let seal = crate::pitr::archive::decode_v7_archive_seal(metadata, &seal_bytes)?;
                    Ok((
                        seal.entries.first().map(|entry| entry.recorded_at),
                        seal.entries.last().map(|entry| entry.recorded_at),
                    ))
                }
                crate::wal::format::WAL_FORMAT_VERSION_V8 => {
                    let seal = crate::pitr::archive::decode_v8_archive_seal(metadata, &seal_bytes)?;
                    Ok((
                        seal.entries.first().map(|entry| entry.recorded_at),
                        seal.entries.last().map(|entry| entry.recorded_at),
                    ))
                }
                _ => {
                    let seal = crate::pitr::seal::V5Seal::decode(&seal_bytes)?;
                    Ok((
                        seal.entries.first().map(|entry| entry.recorded_at),
                        seal.entries.last().map(|entry| entry.recorded_at),
                    ))
                }
            }
        };
        let read_v9_index_time_bounds =
            |metadata: &crate::pitr::catalog::ArchiveSegmentMetadata| -> Result<(
                Option<crate::pitr::RecordedAt>,
                Option<crate::pitr::RecordedAt>,
            )> {
                let batch_count = usize::try_from(metadata.batch_count)
                    .map_err(|_| anyhow!("v9 PITR index batch count overflows usize"))?;
                let body_len = batch_count
                    .checked_mul(crate::pitr::seal::V8_ENTRY_BYTES)
                    .ok_or_else(|| anyhow!("v9 PITR index body size overflows"))?;
                let expected_len = crate::pitr::v9_archive::V9_INDEX_HEADER_BYTES
                    .checked_add(body_len)
                    .ok_or_else(|| anyhow!("v9 PITR index expected size overflows"))?;
                let expected_len_u64 = u64::try_from(expected_len)?;

                let index_name = crate::pitr::archive::archive_object_name(
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Index,
                    metadata.index_digest,
                );
                let index_fd = openat_no_follow(
                    wal_dir
                        .as_ref()
                        .ok_or_else(|| anyhow!("PITR WAL object directory is missing"))?,
                    &index_name,
                    libc::O_RDONLY,
                    0,
                )?;
                let file = File::from(index_fd);
                let actual_len = file.metadata()?.len();
                ensure!(
                    actual_len == expected_len_u64,
                    "v9 PITR index size mismatch: expected {expected_len_u64} bytes, found {actual_len}"
                );
                let mut index_bytes = Vec::new();
                index_bytes.try_reserve_exact(expected_len)?;
                file.take(expected_len_u64.saturating_add(1))
                    .read_to_end(&mut index_bytes)?;
                ensure!(
                    index_bytes.len() == expected_len,
                    "v9 PITR index size changed while reading: expected {expected_len} bytes, read {}",
                    index_bytes.len()
                );
                let index =
                    crate::pitr::v9_archive::decode_v9_archive_index(metadata, &index_bytes)?;
                Ok((
                    index.entries.first().map(|entry| entry.recorded_at),
                    index.entries.last().map(|entry| entry.recorded_at),
                ))
            };
        let mut out = Vec::with_capacity(intervals.len());
        for (base, mut interval) in intervals {
            let mut commit_start = interval
                .commit_bounds
                .as_ref()
                .map(|bounds| *bounds.start());
            let mut commit_end = interval.commit_bounds.as_ref().map(|bounds| *bounds.end());
            let mut recorded_start = interval
                .recorded_time_bounds
                .as_ref()
                .map(|bounds| *bounds.start());
            let mut recorded_end = interval
                .recorded_time_bounds
                .as_ref()
                .map(|bounds| *bounds.end());
            if base.lane_count() >= 2 {
                enum IntervalSeg<'a> {
                    V8(&'a crate::pitr::catalog::SegmentMetadata),
                    V9(&'a crate::pitr::catalog::ArchiveSegmentMetadata),
                }
                let lane_count = base.lane_count();
                let lane_boundaries = base.resolved_lane_boundaries();
                let mut lane_chains = Vec::with_capacity(usize::from(lane_count));
                for lane_id in 0..lane_count {
                    let lb = lane_boundaries[&lane_id];
                    let mut predecessor = lb.boundary_anchor.to_archive_chain_anchor();
                    let mut chain = Vec::new();
                    loop {
                        let legacy_pred = match predecessor {
                            crate::pitr::ArchiveChainAnchor::Genesis { archive_epoch_id } => {
                                Some(crate::pitr::ChainAnchor::Genesis { archive_epoch_id })
                            }
                            crate::pitr::ArchiveChainAnchor::LegacySegment(anchor) => {
                                Some(crate::pitr::ChainAnchor::Segment(anchor))
                            }
                            crate::pitr::ArchiveChainAnchor::LogicalSegmentV9(_) => None,
                        };
                        if let Some(lp) = legacy_pred
                            && let Some(&metadata) = segments.iter().find(|metadata| {
                                metadata.key.repository_id == interval.repository_id
                                    && metadata.key.timeline_id.0 == interval.timeline_id
                                    && metadata.key.archive_epoch_id.0 == interval.archive_epoch_id
                                    && metadata.lane_count() == lane_count
                                    && metadata.lane_id() == lane_id
                                    && metadata.predecessor == lp
                            })
                        {
                            predecessor =
                                crate::pitr::ArchiveChainAnchor::LegacySegment(metadata.anchor);
                            chain.push(IntervalSeg::V8(metadata));
                            continue;
                        }
                        if let Some(&metadata) = v9_segments.iter().find(|metadata| {
                            metadata.key.repository_id == interval.repository_id
                                && metadata.key.timeline_id.0 == interval.timeline_id
                                && metadata.key.archive_epoch_id.0 == interval.archive_epoch_id
                                && metadata.lane_count == lane_count
                                && metadata.lane_id == lane_id
                                && metadata.predecessor == predecessor
                        }) {
                            predecessor =
                                crate::pitr::ArchiveChainAnchor::LogicalSegmentV9(metadata.anchor);
                            chain.push(IntervalSeg::V9(metadata));
                            continue;
                        }
                        break;
                    }
                    lane_chains.push(chain);
                }
                let min_complete_gen = lane_chains.iter().map(Vec::len).min().unwrap_or(0);
                for chain in &lane_chains {
                    for seg in chain.iter().take(min_complete_gen) {
                        let (first_ts, last_ts, (first_recorded_at, last_recorded_at)) = match seg {
                            IntervalSeg::V8(metadata) => (
                                metadata.first_commit_ts,
                                metadata.last_commit_ts,
                                read_seal_time_bounds(metadata)?,
                            ),
                            IntervalSeg::V9(metadata) => (
                                metadata.first_commit_ts,
                                metadata.last_commit_ts,
                                read_v9_index_time_bounds(metadata)?,
                            ),
                        };
                        if let Some(first) = first_ts {
                            commit_start = Some(commit_start.map_or(first, |old| old.min(first)));
                        }
                        if let Some(last) = last_ts {
                            commit_end = Some(commit_end.map_or(last, |old| old.max(last)));
                        }
                        if let Some(first) = first_recorded_at {
                            let first = first.as_system_time()?;
                            recorded_start =
                                Some(recorded_start.map_or(first, |old| old.min(first)));
                        }
                        if let Some(last) = last_recorded_at {
                            let last = last.as_system_time()?;
                            recorded_end = Some(recorded_end.map_or(last, |old| old.max(last)));
                        }
                    }
                }
            } else {
                let mut predecessor = interval.boundary.to_archive_chain_anchor();
                loop {
                    let legacy_pred = match predecessor {
                        crate::pitr::ArchiveChainAnchor::Genesis { archive_epoch_id } => {
                            Some(crate::pitr::ChainAnchor::Genesis { archive_epoch_id })
                        }
                        crate::pitr::ArchiveChainAnchor::LegacySegment(anchor) => {
                            Some(crate::pitr::ChainAnchor::Segment(anchor))
                        }
                        crate::pitr::ArchiveChainAnchor::LogicalSegmentV9(_) => None,
                    };
                    if let Some(lp) = legacy_pred
                        && let Some(metadata) = segments.iter().find(|metadata| {
                            metadata.key.repository_id == interval.repository_id
                                && metadata.key.timeline_id.0 == interval.timeline_id
                                && metadata.key.archive_epoch_id.0 == interval.archive_epoch_id
                                && metadata.predecessor == lp
                        })
                    {
                        if let Some(first) = metadata.first_commit_ts {
                            commit_start = Some(commit_start.map_or(first, |old| old.min(first)));
                        }
                        if let Some(last) = metadata.last_commit_ts {
                            commit_end = Some(commit_end.map_or(last, |old| old.max(last)));
                        }
                        let (first_recorded_at, last_recorded_at) =
                            read_seal_time_bounds(metadata)?;
                        if let Some(first) = first_recorded_at {
                            let first = first.as_system_time()?;
                            recorded_start =
                                Some(recorded_start.map_or(first, |old| old.min(first)));
                        }
                        if let Some(last) = last_recorded_at {
                            let last = last.as_system_time()?;
                            recorded_end = Some(recorded_end.map_or(last, |old| old.max(last)));
                        }
                        predecessor =
                            crate::pitr::ArchiveChainAnchor::LegacySegment(metadata.anchor);
                        continue;
                    }
                    if let Some(&metadata) = v9_segments.iter().find(|metadata| {
                        metadata.key.repository_id == interval.repository_id
                            && metadata.key.timeline_id.0 == interval.timeline_id
                            && metadata.key.archive_epoch_id.0 == interval.archive_epoch_id
                            && metadata.lane_count <= 1
                            && metadata.lane_id == 0
                            && metadata.predecessor == predecessor
                    }) {
                        if let Some(first) = metadata.first_commit_ts {
                            commit_start = Some(commit_start.map_or(first, |old| old.min(first)));
                        }
                        if let Some(last) = metadata.last_commit_ts {
                            commit_end = Some(commit_end.map_or(last, |old| old.max(last)));
                        }
                        let (first_recorded_at, last_recorded_at) =
                            read_v9_index_time_bounds(metadata)?;
                        if let Some(first) = first_recorded_at {
                            let first = first.as_system_time()?;
                            recorded_start =
                                Some(recorded_start.map_or(first, |old| old.min(first)));
                        }
                        if let Some(last) = last_recorded_at {
                            let last = last.as_system_time()?;
                            recorded_end = Some(recorded_end.map_or(last, |old| old.max(last)));
                        }
                        predecessor =
                            crate::pitr::ArchiveChainAnchor::LogicalSegmentV9(metadata.anchor);
                        continue;
                    }
                    break;
                }
            }
            interval.commit_bounds = commit_start.zip(commit_end).map(|(start, end)| start..=end);
            interval.recorded_time_bounds = recorded_start
                .zip(recorded_end)
                .map(|(start, end)| start..=end);
            out.push(interval);
        }
        out.sort_by_key(|interval| interval.base_backup_id);

        Ok(out)
    }

    #[cfg(target_os = "linux")]
    fn build_backup_retention_successor(
        &self,
        policy: crate::pitr::api::PitrRetentionPolicy,
        cutoff: std::time::SystemTime,
        retained_timelines: &HashSet<[u8; 16]>,
    ) -> Result<(Vec<u8>, u64, Vec<u64>)> {
        let replay = self.load_replay()?;
        let backups =
            openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let mut non_pitr_ids = Vec::new();
        let mut pitr_bases = Vec::new();
        for committed in &replay.committed_backups {
            let backup_dir = openat_no_follow(
                &backups,
                &committed.backup_id.to_string(),
                libc::O_RDONLY | libc::O_DIRECTORY,
                0,
            )?;
            let metadata: BackupMetadata =
                serde_json::from_slice(&read_backup_metadata(&backup_dir, "BACKUP_METADATA")?)?;
            if let Some(base) = metadata.pitr_base {
                if !retained_timelines.contains(&base.timeline_id) {
                    continue;
                }
                let recorded = crate::pitr::RecordedAt {
                    secs: base.base_recorded_at.secs,
                    nanos: base.base_recorded_at.nanos,
                }
                .as_system_time()?;
                pitr_bases.push((
                    committed.backup_id,
                    base.timeline_id,
                    base.archive_epoch_id,
                    recorded,
                ));
            } else {
                non_pitr_ids.push(committed.backup_id);
            }
        }
        let mut retained_ids = non_pitr_ids;
        let mut newest = pitr_bases.clone();
        newest.sort_by_key(|(_, _, _, recorded)| *recorded);
        let keep_from = newest
            .len()
            .saturating_sub(policy.retain_base_backups.get());
        let newest_ids = newest[keep_from..]
            .iter()
            .map(|(id, _, _, _)| *id)
            .collect::<HashSet<_>>();
        let selected_chains = pitr_bases
            .iter()
            .filter(|(_, _, _, recorded)| *recorded >= cutoff)
            .map(|(_, timeline, epoch, _)| (*timeline, *epoch))
            .collect::<HashSet<_>>();
        for (id, timeline, epoch, recorded) in &pitr_bases {
            if newest_ids.contains(id) || *recorded >= cutoff {
                retained_ids.push(*id);
            }
            if selected_chains.contains(&(*timeline, *epoch)) {
                let chain = pitr_bases
                    .iter()
                    .filter(|(_, candidate_timeline, candidate_epoch, _)| {
                        candidate_timeline == timeline && candidate_epoch == epoch
                    })
                    .collect::<Vec<_>>();
                let anchor = chain
                    .iter()
                    .filter(|(_, _, _, candidate_time)| *candidate_time <= cutoff)
                    .max_by_key(|(_, _, _, candidate_time)| *candidate_time)
                    .or_else(|| {
                        chain
                            .iter()
                            .filter(|(_, _, _, candidate_time)| *candidate_time > cutoff)
                            .min_by_key(|(_, _, _, candidate_time)| *candidate_time)
                    });
                if let Some((anchor_id, ..)) = anchor {
                    retained_ids.push(*anchor_id);
                }
            }
        }
        retained_ids.sort_unstable();
        retained_ids.dedup();
        if retained_ids.is_empty() {
            retained_ids = replay.committed_backup_ids.clone();
        }
        let catalog_fd = openat_no_follow(&self.root, "BACKUP_CATALOG_LOG", libc::O_RDONLY, 0)?;
        let mut catalog_file = File::from(catalog_fd);
        let mut catalog_bytes = Vec::new();
        catalog_file.read_to_end(&mut catalog_bytes)?;
        let frames = read_catalog_records(catalog_bytes.as_slice())?;
        let replay = replay_catalog(&frames)?;
        let retained_set = retained_ids.iter().copied().collect::<HashSet<_>>();
        let committed_backups = replay
            .committed_backups
            .iter()
            .filter(|backup| retained_set.contains(&backup.backup_id))
            .map(|backup| catalog_backup_snapshot(&backups, backup))
            .collect::<Result<Vec<_>>>()?;
        let base_digest: [u8; 32] = Sha256::digest(&catalog_bytes).into();
        let sequence = replay
            .last_sequence
            .checked_add(1)
            .ok_or_else(|| anyhow!("backup catalog sequence space exhausted"))?;
        let record = BackupCatalogRecord::CatalogSnapshot {
            sequence,
            base_catalog_digest: base_digest,
            backup_id_high_watermark: replay.backup_id_high_watermark,
            committed_backups,
        };
        let mut successor = Vec::new();
        append_catalog_record(&mut successor, &record)?;

        Ok((successor, sequence, retained_ids))
    }

    /// Durably compacts the PITR catalog while conservatively retaining every
    /// currently advertised segment. Object deletion is intentionally deferred
    /// until backup-aware retention selection is available.
    #[cfg(target_os = "linux")]
    pub fn purge_pitr(
        &self,
        policy: crate::pitr::api::PitrRetentionPolicy,
    ) -> Result<crate::pitr::api::PitrPurgeOutcome> {
        policy.validate()?;
        let _operation_guard = self.operation_lock.lock();
        self.ensure_mutation_allowed()?;
        let catalog_fd = openat_no_follow(&self.root, "PITR_CATALOG_LOG", libc::O_RDONLY, 0)?;
        let mut catalog_file = File::from(catalog_fd);
        let mut catalog_bytes = Vec::new();
        catalog_file.read_to_end(&mut catalog_bytes)?;
        let replay = crate::pitr::catalog::replay_catalog(&catalog_bytes)?;
        let candidate_cutoff = std::time::SystemTime::now()
            .checked_sub(policy.minimum_window)
            .ok_or_else(|| anyhow!("PITR retention cutoff underflow"))?;
        let mut previous_cutoff = None;
        for record in &replay.records {
            if let crate::pitr::catalog::PitrCatalogRecord::RetentionSnapshot(snapshot) = record
                && let Some(recorded) = snapshot.retention_cutoff
            {
                let recorded_at = crate::pitr::RecordedAt {
                    secs: recorded.secs,
                    nanos: recorded.nanos,
                }
                .as_system_time()?;
                previous_cutoff = Some(
                    previous_cutoff.map_or(recorded_at, |previous: std::time::SystemTime| {
                        previous.max(recorded_at)
                    }),
                );
            }
        }
        let cutoff =
            previous_cutoff.map_or(candidate_cutoff, |previous| previous.max(candidate_cutoff));
        let intervals = self.load_pitr_base_intervals(None)?;
        let mut timeline_high_water =
            std::collections::HashMap::<[u8; 16], std::time::SystemTime>::new();
        let mut retained_timelines = intervals
            .iter()
            .filter_map(|interval| {
                let end = interval
                    .recorded_time_bounds
                    .as_ref()
                    .map(|bounds| *bounds.end())?;
                timeline_high_water
                    .entry(interval.timeline_id)
                    .and_modify(|known| *known = (*known).max(end))
                    .or_insert(end);

                (end >= cutoff).then_some(interval.timeline_id)
            })
            .collect::<HashSet<_>>();
        let mut newest_timelines = timeline_high_water.into_iter().collect::<Vec<_>>();
        newest_timelines.sort_by_key(|(_, recorded_at)| *recorded_at);
        retained_timelines.extend(
            newest_timelines
                .into_iter()
                .rev()
                .take(policy.retain_timelines.get())
                .map(|(timeline_id, _)| timeline_id),
        );
        let mut repository_id = None;
        let mut segments = Vec::new();
        let mut breaks = Vec::new();
        let mut v9_segments = Vec::new();
        let mut v9_breaks = Vec::new();
        for record in &replay.records {
            match record {
                crate::pitr::catalog::PitrCatalogRecord::CommitSegment { metadata } => {
                    repository_id = Some(metadata.key.repository_id);
                    segments.push(metadata.clone());
                }
                crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 { metadata } => {
                    repository_id = Some(metadata.key.repository_id);
                    v9_segments.push((**metadata).clone());
                }
                crate::pitr::catalog::PitrCatalogRecord::CoverageBreak(break_record) => {
                    repository_id = Some(break_record.repository_id);
                    breaks.push(break_record.clone());
                }
                crate::pitr::catalog::PitrCatalogRecord::CoverageBreakV9(break_record) => {
                    repository_id = Some(break_record.repository_id);
                    v9_breaks.push(break_record.clone());
                }
                crate::pitr::catalog::PitrCatalogRecord::RetentionSnapshot(snapshot) => {
                    repository_id = Some(snapshot.repository_id);
                    segments.extend(snapshot.segments.iter().cloned());
                    breaks.extend(snapshot.breaks.iter().cloned());
                    v9_segments.extend(snapshot.v9_segments.iter().cloned());
                    v9_breaks.extend(snapshot.v9_breaks.iter().cloned());
                }
            }
        }
        let repository_id = repository_id.ok_or_else(|| anyhow!("PITR catalog is empty"))?;
        segments.sort_by_key(|metadata| {
            (
                metadata.key.timeline_id.0,
                metadata.key.archive_epoch_id.0,
                metadata.key.segment_id.0,
            )
        });
        segments.dedup_by_key(|metadata| metadata.key);
        v9_segments.sort_by_key(|metadata| {
            (
                metadata.key.timeline_id.0,
                metadata.key.archive_epoch_id.0,
                metadata.lane_id,
                metadata.key.segment_id.0,
            )
        });
        v9_segments.dedup_by_key(|metadata| metadata.key);
        let all_segments = segments.clone();
        let all_v9_segments = v9_segments.clone();
        breaks.sort_by_key(|break_record| {
            (
                break_record.timeline_id.0,
                break_record.archive_epoch_id.0,
                break_record.first_uncovered_commit_ts,
            )
        });
        breaks.dedup();
        v9_breaks.sort_by_key(|break_record| {
            (
                break_record.timeline_id.0,
                break_record.archive_epoch_id.0,
                break_record.lane_id,
                break_record.first_uncovered_commit_ts,
            )
        });
        v9_breaks.dedup();
        if retained_timelines.is_empty() {
            retained_timelines.extend(segments.iter().map(|metadata| metadata.key.timeline_id.0));
            retained_timelines.extend(
                v9_segments
                    .iter()
                    .map(|metadata| metadata.key.timeline_id.0),
            );
        }
        segments.retain(|metadata| retained_timelines.contains(&metadata.key.timeline_id.0));
        v9_segments.retain(|metadata| retained_timelines.contains(&metadata.key.timeline_id.0));
        breaks.retain(|record| retained_timelines.contains(&record.timeline_id.0));
        v9_breaks.retain(|record| retained_timelines.contains(&record.timeline_id.0));
        let (backup_successor, backup_catalog_high_water, retained_ids) =
            self.build_backup_retention_successor(policy, cutoff, &retained_timelines)?;
        let retained_ids_set = retained_ids.iter().copied().collect::<HashSet<_>>();
        let mut retained_lane_boundaries = std::collections::HashMap::<
            (crate::pitr::TimelineId, crate::pitr::ArchiveEpochId, u8),
            (u8, u64, crate::pitr::ArchiveChainAnchor),
        >::new();
        let mut retained_base_min_commit_ts: Option<u64> = None;
        let backups_dir_for_meta =
            openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        for &backup_id in &retained_ids_set {
            let backup_dir = openat_no_follow(
                &backups_dir_for_meta,
                &backup_id.to_string(),
                libc::O_RDONLY | libc::O_DIRECTORY,
                0,
            )?;
            let envelope: BackupMetadata =
                serde_json::from_slice(&read_backup_metadata(&backup_dir, "BACKUP_METADATA")?)?;
            let Some(base) = envelope.pitr_base else {
                continue;
            };
            if let Some(ts) = base.included_commit_ts {
                retained_base_min_commit_ts =
                    Some(retained_base_min_commit_ts.map_or(ts, |old| old.min(ts)));
            }
            let timeline_id = crate::pitr::TimelineId(base.timeline_id);
            let archive_epoch_id = crate::pitr::ArchiveEpochId(base.archive_epoch_id);
            let lane_count = base.lane_count();
            for (lane_id, lb) in base.resolved_lane_boundaries() {
                let anchor = lb.boundary_anchor.to_archive_chain_anchor();
                retained_lane_boundaries
                    .entry((timeline_id, archive_epoch_id, lane_id))
                    .and_modify(|known| {
                        if lb.boundary_segment_id < known.1 {
                            *known = (lane_count, lb.boundary_segment_id, anchor);
                        }
                    })
                    .or_insert((lane_count, lb.boundary_segment_id, anchor));
            }
        }
        let mut retained_segments = Vec::new();
        let mut retained_v9_segments = Vec::new();
        let mut head_only_segment_keys = std::collections::HashSet::new();
        let mut chain_starts = Vec::new();
        let mut v9_chain_starts = Vec::new();
        let mut retained_lane_heads = std::collections::HashMap::<
            (crate::pitr::TimelineId, crate::pitr::ArchiveEpochId, u8),
            crate::pitr::ArchiveChainAnchor,
        >::new();
        let mut sorted_boundaries: Vec<_> = retained_lane_boundaries.iter().collect();
        sorted_boundaries.sort_by_key(|((t, e, l), _)| (t.0, e.0, *l));
        for (&(timeline_id, archive_epoch_id, lane_id), &(lane_count, _, boundary)) in
            sorted_boundaries
        {
            let mut legacy_chain = segments
                .iter()
                .filter(|metadata| {
                    metadata.key.timeline_id == timeline_id
                        && metadata.key.archive_epoch_id == archive_epoch_id
                        && metadata.lane_id() == lane_id
                })
                .collect::<Vec<_>>();
            legacy_chain.sort_by_key(|metadata| metadata.key.segment_id.0);
            let mut v9_chain = v9_segments
                .iter()
                .filter(|metadata| {
                    metadata.key.timeline_id == timeline_id
                        && metadata.key.archive_epoch_id == archive_epoch_id
                        && metadata.lane_id == lane_id
                })
                .collect::<Vec<_>>();
            v9_chain.sort_by_key(|metadata| metadata.key.segment_id.0);
            let mut expected = boundary;
            let mut first_emitted_is_v9: Option<bool> = None;
            let mut legacy_idx = 0_usize;
            let mut v9_idx = 0_usize;
            loop {
                let legacy_next = match expected {
                    crate::pitr::ArchiveChainAnchor::Genesis {
                        archive_epoch_id: ep,
                    } => Some(crate::pitr::ChainAnchor::Genesis {
                        archive_epoch_id: ep,
                    }),
                    crate::pitr::ArchiveChainAnchor::LegacySegment(anchor) => {
                        Some(crate::pitr::ChainAnchor::Segment(anchor))
                    }
                    crate::pitr::ArchiveChainAnchor::LogicalSegmentV9(_) => None,
                };
                if let Some(lp) = legacy_next
                    && let Some(pos) = legacy_chain[legacy_idx..]
                        .iter()
                        .position(|m| m.predecessor == lp)
                {
                    let metadata = legacy_chain[legacy_idx + pos];
                    legacy_idx += pos + 1;
                    if first_emitted_is_v9.is_none() {
                        first_emitted_is_v9 = Some(false);
                    }
                    expected = crate::pitr::ArchiveChainAnchor::LegacySegment(metadata.anchor);
                    retained_segments.push(metadata.clone());
                    continue;
                }
                if let Some(pos) = v9_chain[v9_idx..]
                    .iter()
                    .position(|m| m.predecessor == expected)
                {
                    let metadata = v9_chain[v9_idx + pos];
                    v9_idx += pos + 1;
                    if first_emitted_is_v9.is_none() {
                        first_emitted_is_v9 = Some(true);
                    }
                    expected = crate::pitr::ArchiveChainAnchor::LogicalSegmentV9(metadata.anchor);
                    retained_v9_segments.push(metadata.clone());
                    continue;
                }
                break;
            }
            if let Some(is_v9_first) = first_emitted_is_v9 {
                if !matches!(boundary, crate::pitr::ArchiveChainAnchor::Genesis { .. }) {
                    if !is_v9_first
                        && lane_count <= 1
                        && lane_id == 0
                        && let Some(legacy_boundary) = match boundary {
                            crate::pitr::ArchiveChainAnchor::Genesis { archive_epoch_id } => {
                                Some(crate::pitr::ChainAnchor::Genesis { archive_epoch_id })
                            }
                            crate::pitr::ArchiveChainAnchor::LegacySegment(anchor) => {
                                Some(crate::pitr::ChainAnchor::Segment(anchor))
                            }
                            crate::pitr::ArchiveChainAnchor::LogicalSegmentV9(_) => None,
                        }
                    {
                        chain_starts.push(crate::pitr::catalog::RetainedChainStart {
                            timeline_id,
                            archive_epoch_id,
                            predecessor: legacy_boundary,
                        });
                    } else {
                        v9_chain_starts.push(crate::pitr::catalog::RetainedChainStartV9 {
                            timeline_id,
                            archive_epoch_id,
                            lane_id,
                            predecessor: boundary,
                        });
                    }
                }
                retained_lane_heads.insert((timeline_id, archive_epoch_id, lane_id), expected);
            } else if !matches!(boundary, crate::pitr::ArchiveChainAnchor::Genesis { .. }) {
                // No archived successor exists past `boundary` yet; retain the
                // lane's head segment so future commits can still chain onto
                // this epoch without failing catalog predecessor validation.
                enum HeadSeg<'a> {
                    Legacy(&'a crate::pitr::catalog::SegmentMetadata),
                    V9(&'a crate::pitr::catalog::ArchiveSegmentMetadata),
                }
                let head = v9_chain
                    .iter()
                    .copied()
                    .find(|m| {
                        crate::pitr::ArchiveChainAnchor::LogicalSegmentV9(m.anchor) == boundary
                    })
                    .map(HeadSeg::V9)
                    .or_else(|| {
                        legacy_chain
                            .iter()
                            .copied()
                            .find(|m| {
                                crate::pitr::ArchiveChainAnchor::LegacySegment(m.anchor) == boundary
                            })
                            .map(HeadSeg::Legacy)
                    })
                    .or_else(|| match (legacy_chain.last(), v9_chain.last()) {
                        (Some(&l), Some(&v)) => {
                            if v.key.segment_id.0 >= l.key.segment_id.0 {
                                Some(HeadSeg::V9(v))
                            } else {
                                Some(HeadSeg::Legacy(l))
                            }
                        }
                        (None, Some(&v)) => Some(HeadSeg::V9(v)),
                        (Some(&l), None) => Some(HeadSeg::Legacy(l)),
                        (None, None) => None,
                    });
                if let Some(head) = head {
                    match head {
                        HeadSeg::Legacy(metadata) => {
                            if !matches!(
                                metadata.predecessor,
                                crate::pitr::ChainAnchor::Genesis { .. }
                            ) {
                                if lane_count <= 1 && lane_id == 0 {
                                    chain_starts.push(crate::pitr::catalog::RetainedChainStart {
                                        timeline_id,
                                        archive_epoch_id,
                                        predecessor: metadata.predecessor,
                                    });
                                } else {
                                    v9_chain_starts.push(
                                        crate::pitr::catalog::RetainedChainStartV9 {
                                            timeline_id,
                                            archive_epoch_id,
                                            lane_id,
                                            predecessor: crate::pitr::ArchiveChainAnchor::from(
                                                metadata.predecessor,
                                            ),
                                        },
                                    );
                                }
                            }
                            retained_lane_heads.insert(
                                (timeline_id, archive_epoch_id, lane_id),
                                crate::pitr::ArchiveChainAnchor::LegacySegment(metadata.anchor),
                            );
                            head_only_segment_keys.insert(metadata.key);
                            retained_segments.push(metadata.clone());
                        }
                        HeadSeg::V9(metadata) => {
                            if !matches!(
                                metadata.predecessor,
                                crate::pitr::ArchiveChainAnchor::Genesis { .. }
                            ) {
                                v9_chain_starts.push(crate::pitr::catalog::RetainedChainStartV9 {
                                    timeline_id,
                                    archive_epoch_id,
                                    lane_id,
                                    predecessor: metadata.predecessor,
                                });
                            }
                            retained_lane_heads.insert(
                                (timeline_id, archive_epoch_id, lane_id),
                                crate::pitr::ArchiveChainAnchor::LogicalSegmentV9(metadata.anchor),
                            );
                            head_only_segment_keys.insert(metadata.key);
                            retained_v9_segments.push(metadata.clone());
                        }
                    }
                }
            }
        }
        segments = retained_segments;
        segments.sort_by_key(|metadata| {
            (
                metadata.key.timeline_id.0,
                metadata.key.archive_epoch_id.0,
                metadata.key.segment_id.0,
            )
        });
        v9_segments = retained_v9_segments;
        v9_segments.sort_by_key(|metadata| {
            (
                metadata.key.timeline_id.0,
                metadata.key.archive_epoch_id.0,
                metadata.key.segment_id.0,
            )
        });
        breaks.retain(|record| {
            retained_lane_heads.get(&(record.timeline_id, record.archive_epoch_id, 0))
                == Some(&crate::pitr::ArchiveChainAnchor::from(record.after))
        });
        v9_breaks.retain(|record| {
            retained_lane_heads.get(&(record.timeline_id, record.archive_epoch_id, record.lane_id))
                == Some(&record.after)
        });
        chain_starts.sort_by(|left, right| {
            (left.timeline_id.0, left.archive_epoch_id.0)
                .cmp(&(right.timeline_id.0, right.archive_epoch_id.0))
        });
        v9_chain_starts.sort_by(|left, right| {
            (left.timeline_id.0, left.archive_epoch_id.0, left.lane_id).cmp(&(
                right.timeline_id.0,
                right.archive_epoch_id.0,
                right.lane_id,
            ))
        });
        let backup_catalog_digest: [u8; 32] = Sha256::digest(&backup_successor).into();
        // The object set has to follow the backups this purge actually keeps, not
        // a plain newest-N count: PITR retention also keeps every non-PITR backup,
        // and reclaiming the objects of one that survives leaves the repository
        // unable to open or restore it.
        let unreferenced_backup_objects = self.unreferenced_object_names_for(&retained_ids)?;
        let cutoff = crate::pitr::RecordedAt::from_system_time(cutoff)?;
        let oldest_advertised_commit_ts = segments
            .iter()
            .filter(|metadata| !head_only_segment_keys.contains(&metadata.key))
            .filter_map(|metadata| metadata.first_commit_ts)
            .chain(
                v9_segments
                    .iter()
                    .filter(|metadata| !head_only_segment_keys.contains(&metadata.key))
                    .filter_map(|metadata| metadata.first_commit_ts),
            )
            .chain(retained_base_min_commit_ts)
            .min();
        let retained_interval_count = segments
            .iter()
            .map(|metadata| (metadata.key.timeline_id.0, metadata.key.archive_epoch_id.0))
            .chain(
                v9_segments
                    .iter()
                    .map(|metadata| (metadata.key.timeline_id.0, metadata.key.archive_epoch_id.0)),
            )
            .collect::<std::collections::HashSet<_>>()
            .len() as u64;
        let snapshot = crate::pitr::catalog::RetentionSnapshot {
            repository_id,
            replaced_prefix_high_water: replay.sequence,
            replaced_prefix_digest: replay.prefix_digest,
            chain_starts,
            segments: segments.clone(),
            breaks,
            retention_cutoff: Some(cutoff),
            oldest_advertised_commit_ts,
            backup_catalog_high_water,
            backup_catalog_digest,
            v9_chain_starts,
            v9_segments: v9_segments.clone(),
            v9_breaks,
        };
        let successor = crate::pitr::catalog::encode_catalog(&[
            crate::pitr::catalog::PitrCatalogRecord::RetentionSnapshot(snapshot),
        ])?;
        let retained_segment_keys = segments
            .iter()
            .map(|metadata| metadata.key)
            .collect::<HashSet<_>>();
        let retained_v9_keys = v9_segments
            .iter()
            .map(|metadata| metadata.key)
            .collect::<HashSet<_>>();
        let removed_segments = all_segments
            .iter()
            .filter(|metadata| !retained_segment_keys.contains(&metadata.key))
            .cloned()
            .collect::<Vec<_>>();
        let removed_v9_segments = all_v9_segments
            .iter()
            .filter(|metadata| !retained_v9_keys.contains(&metadata.key))
            .cloned()
            .collect::<Vec<_>>();
        let planned_reclaim_segments = (removed_segments.len() + removed_v9_segments.len()) as u64;
        let planning_wal_dir =
            openat_no_follow(&self.root, "wal", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let mut planned_reclaim_bytes = 0_u64;
        for metadata in &removed_segments {
            for name in [
                crate::pitr::archive::archive_object_name(
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Wal,
                    metadata.wal_digest,
                ),
                crate::pitr::archive::archive_object_name(
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Seal,
                    metadata.seal_digest,
                ),
            ] {
                if let Ok(file) = openat_no_follow(&planning_wal_dir, &name, libc::O_RDONLY, 0) {
                    planned_reclaim_bytes =
                        planned_reclaim_bytes.saturating_add(File::from(file).metadata()?.len());
                }
            }
        }
        for metadata in &removed_v9_segments {
            for name in [
                crate::pitr::archive::archive_object_name(
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Wal,
                    metadata.wal_digest,
                ),
                crate::pitr::archive::archive_object_name(
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Index,
                    metadata.index_digest,
                ),
            ] {
                if let Ok(file) = openat_no_follow(&planning_wal_dir, &name, libc::O_RDONLY, 0) {
                    planned_reclaim_bytes =
                        planned_reclaim_bytes.saturating_add(File::from(file).metadata()?.len());
                }
            }
        }
        let descriptor_name = CString::new(PITR_PURGE_TXN_FILE)?;
        // SAFETY: root is open and descriptor_name is a live C string.
        let descriptor_fd = unsafe {
            libc::openat(
                self.root.as_raw_fd(),
                descriptor_name.as_ptr(),
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW,
                0o600,
            )
        };
        ensure!(descriptor_fd >= 0, std::io::Error::last_os_error());
        // SAFETY: successful openat returned a new descriptor whose ownership transfers to this
        // File.
        let mut descriptor = unsafe { File::from_raw_fd(descriptor_fd) };
        descriptor.write_all(PITR_PURGE_TXN_MAGIC)?;
        descriptor.write_all(&backup_catalog_high_water.to_be_bytes())?;
        descriptor.write_all(&backup_catalog_digest)?;
        descriptor.write_all(&Sha256::digest(&successor))?;
        descriptor.write_all(&(u64::try_from(backup_successor.len())?).to_be_bytes())?;
        descriptor.write_all(&(u64::try_from(successor.len())?).to_be_bytes())?;
        descriptor.write_all(&backup_successor)?;
        descriptor.write_all(&successor)?;
        descriptor.sync_all()?;
        fsync_fd(&self.root)?;
        let unpublished_info = crate::pitr::api::PitrPurgeInfo {
            retained_interval_count,
            planned_reclaim_segments,
            planned_reclaim_bytes,
            deleted_segments: None,
            deleted_bytes: None,
            oldest_recoverable_commit_ts: oldest_advertised_commit_ts,
        };
        if let Err(error) = recover_pitr_purge_transaction(&self.root) {
            let fsync_error = into_io_error(error);
            return match revalidate_pitr_purge_successors(&self.root, &backup_successor, &successor)
            {
                Ok((true, true)) => Ok(
                    crate::pitr::api::PitrPurgeOutcome::CatalogsPublishedButNotDurable {
                        info: unpublished_info,
                        error: fsync_error,
                    },
                ),
                Ok((false, false)) => Err(fsync_error.into()),
                Ok(visibility) => Ok(crate::pitr::api::PitrPurgeOutcome::PublicationUnknown {
                    info: unpublished_info,
                    fsync_error,
                    revalidation_error: anyhow!(
                        "paired PITR purge publication is mixed: backup={}, pitr={}",
                        visibility.0,
                        visibility.1
                    ),
                }),
                Err(revalidation_error) => {
                    Ok(crate::pitr::api::PitrPurgeOutcome::PublicationUnknown {
                        info: unpublished_info,
                        fsync_error,
                        revalidation_error,
                    })
                }
            };
        }
        #[cfg(test)]
        if std::env::var_os("PITR_PROCESS_KILL_BEFORE_PURGE_CLEANUP").is_some() {
            // SAFETY: this is an isolated child-process crash test after the
            // paired catalog transaction is durable and before cleanup starts.
            unsafe { libc::_exit(137) }
        }
        let mut deleted_bytes = 0_u64;
        let mut reclaim_object_owner = std::collections::HashMap::new();
        for metadata in &removed_segments {
            reclaim_object_owner.insert(
                crate::pitr::archive::archive_object_name(
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Wal,
                    metadata.wal_digest,
                ),
                metadata.key,
            );
            reclaim_object_owner.insert(
                crate::pitr::archive::archive_object_name(
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Seal,
                    metadata.seal_digest,
                ),
                metadata.key,
            );
        }
        for metadata in &removed_v9_segments {
            reclaim_object_owner.insert(
                crate::pitr::archive::archive_object_name(
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Wal,
                    metadata.wal_digest,
                ),
                metadata.key,
            );
            reclaim_object_owner.insert(
                crate::pitr::archive::archive_object_name(
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Index,
                    metadata.index_digest,
                ),
                metadata.key,
            );
        }
        let mut deleted_segment_parts =
            std::collections::HashMap::<crate::pitr::catalog::SegmentKey, u8>::new();
        let cleanup_result = (|| -> Result<u64> {
            #[cfg(test)]
            {
                let actual =
                    std::fs::read_link(format!("/proc/self/fd/{}", self.root.as_raw_fd()))?;
                let mut configured = PITR_PURGE_CLEANUP_FAILURE.lock().unwrap();
                if configured.as_ref().is_some_and(|path| path == &actual) {
                    configured.take();
                    anyhow::bail!("injected PITR purge cleanup failure");
                }
            }
            let retained_set = retained_ids.iter().copied().collect::<HashSet<_>>();
            let backups_dir =
                openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
            let backup_listing =
                std::fs::read_dir(format!("/proc/self/fd/{}", backups_dir.as_raw_fd()))?;
            for entry in backup_listing {
                let entry = entry?;
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                let Ok(id) = name.parse::<u64>() else {
                    continue;
                };
                if retained_set.contains(&id) {
                    continue;
                }
                remove_backup_directory(&backups_dir, id)?;
            }
            fsync_fd(&backups_dir)?;
            let objects_dir =
                openat_no_follow(&self.root, "objects", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
            for name in unreferenced_backup_objects {
                validate_object_before_reclaim(&objects_dir, &name)?;
                let name_c = CString::new(name.as_str())?;
                // SAFETY: objects_dir is an open directory descriptor and name_c is a live C
                // string.
                let result = unsafe { libc::unlinkat(objects_dir.as_raw_fd(), name_c.as_ptr(), 0) };
                ensure!(
                    result == 0
                        || std::io::Error::last_os_error().kind() == std::io::ErrorKind::NotFound,
                    "failed to remove unreferenced backup object"
                );
            }
            fsync_fd(&objects_dir)?;
            let wal_dir =
                openat_no_follow(&self.root, "wal", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
            let retained_objects = segments
                .iter()
                .flat_map(|metadata| {
                    [
                        crate::pitr::archive::archive_object_name(
                            metadata.key.timeline_id,
                            metadata.key.archive_epoch_id,
                            metadata.key.segment_id,
                            crate::pitr::archive::ArchiveObjectKind::Wal,
                            metadata.wal_digest,
                        ),
                        crate::pitr::archive::archive_object_name(
                            metadata.key.timeline_id,
                            metadata.key.archive_epoch_id,
                            metadata.key.segment_id,
                            crate::pitr::archive::ArchiveObjectKind::Seal,
                            metadata.seal_digest,
                        ),
                    ]
                })
                .chain(v9_segments.iter().flat_map(|metadata| {
                    [
                        crate::pitr::archive::archive_object_name(
                            metadata.key.timeline_id,
                            metadata.key.archive_epoch_id,
                            metadata.key.segment_id,
                            crate::pitr::archive::ArchiveObjectKind::Wal,
                            metadata.wal_digest,
                        ),
                        crate::pitr::archive::archive_object_name(
                            metadata.key.timeline_id,
                            metadata.key.archive_epoch_id,
                            metadata.key.segment_id,
                            crate::pitr::archive::ArchiveObjectKind::Index,
                            metadata.index_digest,
                        ),
                    ]
                }))
                .collect::<std::collections::HashSet<_>>();
            let wal_listing = std::fs::read_dir(format!("/proc/self/fd/{}", wal_dir.as_raw_fd()))?;
            for entry in wal_listing {
                let entry = entry?;
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                if retained_objects.contains(&name)
                    || !(name.ends_with(".wal")
                        || name.ends_with(".seal")
                        || name.ends_with(".v9idx"))
                {
                    continue;
                }
                let file = match openat_no_follow(&wal_dir, &name, libc::O_RDONLY, 0) {
                    Ok(file) => file,
                    Err(error)
                        if error
                            .downcast_ref::<std::io::Error>()
                            .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
                    {
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                let size = std::fs::File::from(file).metadata()?.len();
                let name_c = CString::new(name.as_str())?;
                // SAFETY: wal_dir is an open directory descriptor and name_c is a live C string.
                let result = unsafe { libc::unlinkat(wal_dir.as_raw_fd(), name_c.as_ptr(), 0) };
                if result == 0 {
                    deleted_bytes = deleted_bytes.saturating_add(size);
                    if let Some(owner) = reclaim_object_owner.get(&name) {
                        *deleted_segment_parts.entry(*owner).or_default() += 1;
                    }
                } else if std::io::Error::last_os_error().kind() != std::io::ErrorKind::NotFound {
                    return Err(std::io::Error::last_os_error().into());
                }
            }
            fsync_fd(&wal_dir)?;
            let deleted_legacy = removed_segments
                .iter()
                .filter(|metadata| {
                    [
                        crate::pitr::archive::archive_object_name(
                            metadata.key.timeline_id,
                            metadata.key.archive_epoch_id,
                            metadata.key.segment_id,
                            crate::pitr::archive::ArchiveObjectKind::Wal,
                            metadata.wal_digest,
                        ),
                        crate::pitr::archive::archive_object_name(
                            metadata.key.timeline_id,
                            metadata.key.archive_epoch_id,
                            metadata.key.segment_id,
                            crate::pitr::archive::ArchiveObjectKind::Seal,
                            metadata.seal_digest,
                        ),
                    ]
                    .iter()
                    .all(|name| {
                        openat_no_follow(&wal_dir, name, libc::O_RDONLY, 0)
                            .err()
                            .and_then(|error| error.downcast::<std::io::Error>().ok())
                            .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound)
                    })
                })
                .count() as u64;
            let deleted_v9 = removed_v9_segments
                .iter()
                .filter(|metadata| {
                    [
                        crate::pitr::archive::archive_object_name(
                            metadata.key.timeline_id,
                            metadata.key.archive_epoch_id,
                            metadata.key.segment_id,
                            crate::pitr::archive::ArchiveObjectKind::Wal,
                            metadata.wal_digest,
                        ),
                        crate::pitr::archive::archive_object_name(
                            metadata.key.timeline_id,
                            metadata.key.archive_epoch_id,
                            metadata.key.segment_id,
                            crate::pitr::archive::ArchiveObjectKind::Index,
                            metadata.index_digest,
                        ),
                    ]
                    .iter()
                    .all(|name| {
                        openat_no_follow(&wal_dir, name, libc::O_RDONLY, 0)
                            .err()
                            .and_then(|error| error.downcast::<std::io::Error>().ok())
                            .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound)
                    })
                })
                .count() as u64;

            Ok(deleted_legacy.saturating_add(deleted_v9))
        })();
        // The post-cleanup count is the authoritative one for a purge that ran to
        // completion: a segment whose WAL or seal was already gone - one an earlier
        // crash interrupted - is deleted either way, and counting only this run's
        // successful `unlinkat` calls would under-report it, which is what made the
        // two disagree. A purge whose cleanup failed never computed that count, so
        // it reports what the ledger saw, which is the honest "nothing was
        // reclaimed" for a cleanup that stopped early.
        let ledger_segments = deleted_segment_parts
            .values()
            .filter(|parts| **parts == 2)
            .count() as u64;
        let info = |deleted_segments: u64| crate::pitr::api::PitrPurgeInfo {
            retained_interval_count,
            planned_reclaim_segments,
            planned_reclaim_bytes,
            deleted_segments: Some(deleted_segments),
            deleted_bytes: Some(deleted_bytes),
            oldest_recoverable_commit_ts: oldest_advertised_commit_ts,
        };

        match cleanup_result {
            Ok(deleted_segments) => Ok(crate::pitr::api::PitrPurgeOutcome::Purged(info(
                deleted_segments,
            ))),
            Err(error) => Ok(
                crate::pitr::api::PitrPurgeOutcome::CatalogsDurableCleanupIncomplete {
                    info: info(ledger_segments),
                    error: into_io_error(error),
                },
            ),
        }
    }

    /// Restores the newest usable retained PITR base and replays its WAL chain.
    #[cfg(target_os = "linux")]
    pub fn restore_to(
        &self,
        target: crate::pitr::api::RecoveryTarget,
        destination: impl AsRef<Path>,
        options: crate::pitr::api::PitrRestoreOptions,
    ) -> Result<crate::pitr::api::RestoreToOutcome> {
        self.restore_to_with_cancellation(target, destination, options, None)
    }

    #[cfg(target_os = "linux")]
    fn restore_to_with_cancellation(
        &self,
        target: crate::pitr::api::RecoveryTarget,
        destination: impl AsRef<Path>,
        options: crate::pitr::api::PitrRestoreOptions,
        cancellation: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<crate::pitr::api::RestoreToOutcome> {
        check_pitr_cancellation(cancellation)?;
        target.validate()?;
        options.validate()?;
        self.ensure_mutation_allowed()?;
        let replay = self.load_replay()?;
        let base_backup_id = match options.selector.base_backup_id {
            Some(base_backup_id) => base_backup_id,
            None => {
                let Some(base_backup_id) =
                    self.select_pitr_base_backup(&replay, target, options.selector)?
                else {
                    return Ok(crate::pitr::api::RestoreToOutcome::NoRecoverablePoint);
                };
                base_backup_id
            }
        };
        let committed = replay
            .committed_backups
            .iter()
            .find(|backup| backup.backup_id == base_backup_id)
            .ok_or_else(|| anyhow!("selected PITR base backup is not committed"))?;
        let backups =
            openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let backup_dir = openat_no_follow(
            &backups,
            &base_backup_id.to_string(),
            libc::O_RDONLY | libc::O_DIRECTORY,
            0,
        )?;
        let backup_bytes = read_backup_metadata(&backup_dir, "BACKUP_METADATA")?;
        ensure!(
            Sha256::digest(&backup_bytes).as_slice() == committed.backup_metadata_checksum,
            "selected PITR base metadata checksum mismatch"
        );
        let envelope: BackupMetadata = serde_json::from_slice(&backup_bytes)?;
        ensure!(
            envelope.backup_id == base_backup_id,
            "selected PITR base ID mismatch"
        );
        let base = envelope
            .pitr_base
            .ok_or_else(|| anyhow!("selected backup has no PITR base metadata"))?;
        ensure!(
            base.timeline_id == options.selector.timeline_id,
            "selected base timeline does not match restore selector"
        );
        if let crate::pitr::api::RecoveryTarget::CommitTs(target_commit_ts) = target {
            ensure!(target_commit_ts != 0, "PITR restore commit target is zero");
        }
        let boundary = crate::pitr::api::RecoveryChainAnchor::from_persisted(base.boundary_anchor);
        let recorded_at = crate::pitr::RecordedAt {
            secs: base.base_recorded_at.secs,
            nanos: base.base_recorded_at.nanos,
        }
        .as_system_time()?;
        let base_time_anchor = match base.time_anchor {
            crate::pitr::base::PitrBaseTimeAnchor::Indexed {
                segment_id,
                commit_ts,
                recorded_at,
                entry_digest,
            } => crate::pitr::api::BaseTimeAnchor::Indexed {
                segment_id,
                commit_ts,
                recorded_at: crate::pitr::RecordedAt {
                    secs: recorded_at.secs,
                    nanos: recorded_at.nanos,
                }
                .as_system_time()?,
                entry_digest,
            },
            crate::pitr::base::PitrBaseTimeAnchor::Observed {
                commit_ts,
                observed_at,
            } => crate::pitr::api::BaseTimeAnchor::ObservedBoundary {
                commit_ts,
                observed_at: crate::pitr::RecordedAt {
                    secs: observed_at.secs,
                    nanos: observed_at.nanos,
                }
                .as_system_time()?,
            },
        };
        let selected_interval = crate::pitr::api::RecoveryInterval {
            repository_id: base.repository_id,
            timeline_id: base.timeline_id,
            archive_epoch_id: base.archive_epoch_id,
            base_backup_id,
            boundary,
            commit_bounds: base
                .included_commit_ts
                .map(|commit_ts| commit_ts..=commit_ts),
            recorded_time_bounds: Some(recorded_at..=recorded_at),
            base_time_anchor,
        };
        if !matches!(target, crate::pitr::api::RecoveryTarget::CommitTs(commit_ts) if base.included_commit_ts == Some(commit_ts))
        {
            return self.restore_pitr_wal(
                base_backup_id,
                base,
                target,
                destination,
                options.storage,
                selected_interval,
                cancellation,
            );
        }
        let info = crate::pitr::api::RestoreToInfo {
            requested_target: target,
            resolved_commit_ts: base.included_commit_ts,
            last_applied_commit_ts: base.included_commit_ts,
            selected_interval,
            replayed_segments: 0,
            replayed_batches: 0,
            replayed_bytes: 0,
        };
        check_pitr_cancellation(cancellation)?;

        match self.restore(base_backup_id, destination, options.storage)? {
            RestoreOutcome::Restored => Ok(crate::pitr::api::RestoreToOutcome::Restored(info)),
            RestoreOutcome::PublishedButNotDurable { error, .. } => {
                Ok(crate::pitr::api::RestoreToOutcome::PublishedButNotDurable { info, error })
            }
        }
    }

    /// Eagerly dispatches PITR restore to Tokio's blocking pool.
    #[cfg(target_os = "linux")]
    pub fn restore_to_async(
        self: Arc<Self>,
        target: crate::pitr::api::RecoveryTarget,
        destination: impl AsRef<Path> + Send + 'static,
        options: crate::pitr::api::PitrRestoreOptions,
    ) -> crate::pitr::api::PitrTask<crate::pitr::api::RestoreToOutcome> {
        let destination = destination.as_ref().to_path_buf();

        crate::pitr::api::PitrTask::spawn_cancellable(move |cancellation| {
            self.restore_to_with_cancellation(
                target,
                destination,
                options,
                Some(cancellation.control()),
            )
        })
    }

    #[cfg(target_os = "linux")]
    fn select_pitr_base_backup(
        &self,
        replay: &CatalogReplay,
        target: crate::pitr::api::RecoveryTarget,
        selector: crate::pitr::api::RecoverySelector,
    ) -> Result<Option<u64>> {
        let backups =
            openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let mut selected = None;

        for committed in &replay.committed_backups {
            let backup_dir = openat_no_follow(
                &backups,
                &committed.backup_id.to_string(),
                libc::O_RDONLY | libc::O_DIRECTORY,
                0,
            )?;
            let bytes = read_backup_metadata(&backup_dir, "BACKUP_METADATA")?;
            ensure!(
                Sha256::digest(&bytes).as_slice() == committed.backup_metadata_checksum,
                "PITR base candidate metadata checksum mismatch"
            );
            let envelope: BackupMetadata = serde_json::from_slice(&bytes)?;
            let Some(base) = envelope.pitr_base else {
                continue;
            };
            if base.timeline_id != selector.timeline_id
                || selector
                    .archive_epoch_id
                    .is_some_and(|epoch| epoch != base.archive_epoch_id)
            {
                continue;
            }
            let eligible = match target {
                crate::pitr::api::RecoveryTarget::Latest => true,
                crate::pitr::api::RecoveryTarget::CommitTs(commit_ts) => base
                    .included_commit_ts
                    .is_none_or(|base_ts| base_ts <= commit_ts),
                crate::pitr::api::RecoveryTarget::AtOrBeforeSystemTime(time) => {
                    crate::pitr::RecordedAt {
                        secs: base.base_recorded_at.secs,
                        nanos: base.base_recorded_at.nanos,
                    }
                    .as_system_time()?
                        <= time
                }
            };
            if eligible {
                let key = (base.included_commit_ts.unwrap_or(0), committed.backup_id);
                if selected.is_none_or(|(selected_key, _)| key > selected_key) {
                    selected = Some((key, committed.backup_id));
                }
            }
        }

        Ok(selected.map(|(_, backup_id)| backup_id))
    }

    #[cfg(target_os = "linux")]
    #[allow(clippy::too_many_arguments)]
    fn restore_pitr_wal(
        &self,
        base_backup_id: u64,
        base: crate::pitr::base::PitrBaseMetadata,
        requested_target: crate::pitr::api::RecoveryTarget,
        destination: impl AsRef<Path>,
        storage: crate::lsm_storage::LsmStorageOptions,
        selected_interval: crate::pitr::api::RecoveryInterval,
        cancellation: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<crate::pitr::api::RestoreToOutcome> {
        check_pitr_cancellation(cancellation)?;
        let catalog_fd = match openat_no_follow(&self.root, "PITR_CATALOG_LOG", libc::O_RDONLY, 0) {
            Ok(fd) => fd,
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
            {
                let info = crate::pitr::api::RestoreToInfo {
                    requested_target,
                    resolved_commit_ts: base.included_commit_ts,
                    last_applied_commit_ts: base.included_commit_ts,
                    selected_interval,
                    replayed_segments: 0,
                    replayed_batches: 0,
                    replayed_bytes: 0,
                };
                return match self.restore(base_backup_id, destination, storage)? {
                    RestoreOutcome::Restored => {
                        Ok(crate::pitr::api::RestoreToOutcome::Restored(info))
                    }
                    RestoreOutcome::PublishedButNotDurable { error, .. } => {
                        Ok(crate::pitr::api::RestoreToOutcome::PublishedButNotDurable {
                            info,
                            error,
                        })
                    }
                };
            }
            Err(error) => return Err(error),
        };
        let mut catalog_file = File::from(catalog_fd);
        let mut catalog_bytes = Vec::new();
        catalog_file.read_to_end(&mut catalog_bytes)?;
        let replay = crate::pitr::catalog::replay_catalog(&catalog_bytes)?;
        let mut segments = Vec::new();
        for record in replay.records {
            match record {
                crate::pitr::catalog::PitrCatalogRecord::CommitSegment { metadata } => {
                    if metadata.key.repository_id == base.repository_id
                        && metadata.key.timeline_id.0 == base.timeline_id
                        && metadata.key.archive_epoch_id.0 == base.archive_epoch_id
                    {
                        segments.push(crate::pitr::restore::RestoreSegmentMetadata::Legacy(
                            Box::new(metadata),
                        ));
                    }
                }
                crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 { metadata } => {
                    if metadata.key.repository_id == base.repository_id
                        && metadata.key.timeline_id.0 == base.timeline_id
                        && metadata.key.archive_epoch_id.0 == base.archive_epoch_id
                    {
                        segments.push(crate::pitr::restore::RestoreSegmentMetadata::V9(metadata));
                    }
                }
                crate::pitr::catalog::PitrCatalogRecord::RetentionSnapshot(snapshot) => {
                    segments.extend(snapshot.segments.into_iter().filter_map(|metadata| {
                        (metadata.key.repository_id == base.repository_id
                            && metadata.key.timeline_id.0 == base.timeline_id
                            && metadata.key.archive_epoch_id.0 == base.archive_epoch_id)
                            .then_some(crate::pitr::restore::RestoreSegmentMetadata::Legacy(
                                Box::new(metadata),
                            ))
                    }));
                    segments.extend(snapshot.v9_segments.into_iter().filter_map(|metadata| {
                        (metadata.key.repository_id == base.repository_id
                            && metadata.key.timeline_id.0 == base.timeline_id
                            && metadata.key.archive_epoch_id.0 == base.archive_epoch_id)
                            .then_some(crate::pitr::restore::RestoreSegmentMetadata::V9(Box::new(
                                metadata,
                            )))
                    }));
                }
                crate::pitr::catalog::PitrCatalogRecord::CoverageBreak(_)
                | crate::pitr::catalog::PitrCatalogRecord::CoverageBreakV9(_) => {}
            }
        }
        segments.sort_by_key(|metadata| metadata.key().segment_id.0);
        segments.dedup_by_key(|metadata| metadata.key());
        let wal_dir = openat_no_follow(&self.root, "wal", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let read_v9_index_bounded =
            |metadata: &crate::pitr::catalog::ArchiveSegmentMetadata| -> Result<Vec<u8>> {
                let batch_count = usize::try_from(metadata.batch_count)
                    .map_err(|_| anyhow!("v9 PITR index batch count overflows usize"))?;
                let body_len = batch_count
                    .checked_mul(crate::pitr::seal::V8_ENTRY_BYTES)
                    .ok_or_else(|| anyhow!("v9 PITR index body size overflows"))?;
                let expected_len = crate::pitr::v9_archive::V9_INDEX_HEADER_BYTES
                    .checked_add(body_len)
                    .ok_or_else(|| anyhow!("v9 PITR index expected size overflows"))?;
                let expected_len_u64 = u64::try_from(expected_len)?;
                let index_name = crate::pitr::archive::archive_object_name(
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Index,
                    metadata.index_digest,
                );
                let index_fd = openat_no_follow(&wal_dir, &index_name, libc::O_RDONLY, 0)?;
                let file = File::from(index_fd);
                let actual_len = file.metadata()?.len();
                ensure!(
                    actual_len == expected_len_u64,
                    "v9 PITR index size mismatch: expected {expected_len_u64} bytes, found {actual_len}"
                );
                let mut index_bytes = Vec::new();
                index_bytes.try_reserve_exact(expected_len)?;
                file.take(expected_len_u64.saturating_add(1))
                    .read_to_end(&mut index_bytes)?;
                ensure!(
                    index_bytes.len() == expected_len,
                    "v9 PITR index size changed while reading"
                );
                Ok(index_bytes)
            };
        let read_batches = |metadata: &crate::pitr::restore::RestoreSegmentMetadata| -> Result<Vec<crate::pitr::WalBatch>> {
            match metadata {
                crate::pitr::restore::RestoreSegmentMetadata::Legacy(metadata) => {
                    let name = crate::pitr::archive::archive_object_name(
                        metadata.key.timeline_id,
                        metadata.key.archive_epoch_id,
                        metadata.key.segment_id,
                        crate::pitr::archive::ArchiveObjectKind::Wal,
                        metadata.wal_digest,
                    );
                    let fd = openat_no_follow(&wal_dir, &name, libc::O_RDONLY, 0)?;
                    let mut file = File::from(fd);
                    let mut wal = Vec::new();
                    file.read_to_end(&mut wal)?;
                    let digest_policy = crate::pitr::archive::SourceObjectDigest::for_wal_format(
                        metadata.wal_format_version,
                    )?;
                    ensure!(
                        digest_policy.digest(&wal)?.as_slice() == metadata.wal_digest,
                        "PITR restore WAL digest mismatch"
                    );
                    let seal_name = crate::pitr::archive::archive_object_name(
                        metadata.key.timeline_id,
                        metadata.key.archive_epoch_id,
                        metadata.key.segment_id,
                        crate::pitr::archive::ArchiveObjectKind::Seal,
                        metadata.seal_digest,
                    );
                    let seal_fd = openat_no_follow(&wal_dir, &seal_name, libc::O_RDONLY, 0)?;
                    let (_, seal) = crate::pitr::seal::read_seal_file(
                        File::from(seal_fd),
                        Some(metadata.wal_bytes),
                    )?;
                    ensure!(
                        Sha256::digest(&seal).as_slice() == metadata.seal_digest,
                        "PITR restore seal digest mismatch"
                    );

                    crate::pitr::restore::decode_restore_segment_batches(
                        &wal,
                        &seal,
                        metadata,
                        crate::pitr::LIVE_WAL_V5_LIMITS,
                    )
                }
                crate::pitr::restore::RestoreSegmentMetadata::V9(metadata) => {
                    let name = crate::pitr::archive::archive_object_name(
                        metadata.key.timeline_id,
                        metadata.key.archive_epoch_id,
                        metadata.key.segment_id,
                        crate::pitr::archive::ArchiveObjectKind::Wal,
                        metadata.wal_digest,
                    );
                    let fd = openat_no_follow(&wal_dir, &name, libc::O_RDONLY, 0)?;
                    let file = File::from(fd);
                    let actual_len = file.metadata()?.len();
                    ensure!(
                        actual_len == metadata.wal_bytes,
                        "PITR restore V9 WAL size mismatch"
                    );
                    let mut wal = Vec::new();
                    wal.try_reserve_exact(usize::try_from(metadata.wal_bytes)?)?;
                    file.take(metadata.wal_bytes.saturating_add(1))
                        .read_to_end(&mut wal)?;
                    let index_bytes = read_v9_index_bounded(metadata)?;

                    crate::pitr::v9_archive::decode_v9_archive_batches(
                        metadata,
                        &wal,
                        &index_bytes,
                        crate::pitr::LIVE_WAL_V5_LIMITS,
                    )
                }
            }
        };
        let read_seal_entries = |metadata: &crate::pitr::restore::RestoreSegmentMetadata| -> Result<
            Vec<(u64, crate::pitr::RecordedAt)>,
        > {
            match metadata {
                crate::pitr::restore::RestoreSegmentMetadata::Legacy(metadata) => {
                    let seal_name = crate::pitr::archive::archive_object_name(
                        metadata.key.timeline_id,
                        metadata.key.archive_epoch_id,
                        metadata.key.segment_id,
                        crate::pitr::archive::ArchiveObjectKind::Seal,
                        metadata.seal_digest,
                    );
                    let seal_fd = openat_no_follow(&wal_dir, &seal_name, libc::O_RDONLY, 0)?;
                    let (_, seal_bytes) = crate::pitr::seal::read_seal_file(
                        File::from(seal_fd),
                        Some(metadata.wal_bytes),
                    )?;
                    ensure!(
                        Sha256::digest(&seal_bytes).as_slice() == metadata.seal_digest,
                        "PITR restore seal digest mismatch"
                    );
                    match metadata.wal_format_version {
                        crate::wal::format::WAL_FORMAT_VERSION_V7 => {
                            let seal =
                                crate::pitr::archive::decode_v7_archive_seal(metadata, &seal_bytes)?;
                            Ok(seal
                                .entries
                                .into_iter()
                                .map(|entry| (entry.commit_ts, entry.recorded_at))
                                .collect())
                        }
                        crate::wal::format::WAL_FORMAT_VERSION_V8 => {
                            let seal =
                                crate::pitr::archive::decode_v8_archive_seal(metadata, &seal_bytes)?;
                            Ok(seal
                                .entries
                                .into_iter()
                                .map(|entry| (entry.commit_ts, entry.recorded_at))
                                .collect())
                        }
                        _ => {
                            let seal = crate::pitr::seal::V5Seal::decode(&seal_bytes)?;
                            ensure!(
                                seal.entries.len() as u64 == metadata.batch_count
                                    && seal.entries.first().map(|entry| entry.commit_ts)
                                        == metadata.first_commit_ts
                                    && seal.entries.last().map(|entry| entry.commit_ts)
                                        == metadata.last_commit_ts,
                                "v5 archive seal commit range mismatch"
                            );
                            Ok(seal
                                .entries
                                .into_iter()
                                .map(|entry| (entry.commit_ts, entry.recorded_at))
                                .collect())
                        }
                    }
                }
                crate::pitr::restore::RestoreSegmentMetadata::V9(metadata) => {
                    let index_bytes = read_v9_index_bounded(metadata)?;
                    let index =
                        crate::pitr::v9_archive::decode_v9_archive_index(metadata, &index_bytes)?;
                    Ok(index
                        .entries
                        .into_iter()
                        .map(|entry| (entry.commit_ts, entry.recorded_at))
                        .collect())
                }
            }
        };
        let lane_chains =
            crate::pitr::restore::partition_post_base_lane_segments_with_v9(&base, &segments)?;
        let safe_max_commit_ts =
            crate::pitr::restore::multi_lane_safe_covered_commit_ts_with_v9(&base, &lane_chains);
        let target = match requested_target {
            crate::pitr::api::RecoveryTarget::Latest => match safe_max_commit_ts {
                Some(ts) if base.included_commit_ts != Some(ts) => {
                    crate::pitr::restore::PitrRestoreTarget::CommitTs(ts)
                }
                _ => crate::pitr::restore::PitrRestoreTarget::Base,
            },
            crate::pitr::api::RecoveryTarget::CommitTs(commit_ts) => {
                crate::pitr::restore::PitrRestoreTarget::CommitTs(commit_ts)
            }
            crate::pitr::api::RecoveryTarget::AtOrBeforeSystemTime(time) => {
                let base_time = crate::pitr::RecordedAt {
                    secs: base.base_recorded_at.secs,
                    nanos: base.base_recorded_at.nanos,
                }
                .as_system_time()?;
                let mut resolved = base.included_commit_ts.filter(|_| base_time <= time);
                let complete_gen_count = lane_chains.values().map(Vec::len).min().unwrap_or(0);
                // Scan coordinated generations in order using only seal indices.
                // Each seal enforces non-decreasing `recorded_at`, and coordinated
                // rotation drains all lanes with a globally non-decreasing clock,
                // so once any entry exceeds `time` no later generation can match.
                for gen_idx in 0..complete_gen_count {
                    let mut gen_exceeded_target = false;
                    for chain in lane_chains.values() {
                        check_pitr_cancellation(cancellation)?;
                        let metadata = &chain[gen_idx];
                        for (commit_ts, recorded_at) in read_seal_entries(metadata)? {
                            check_pitr_cancellation(cancellation)?;
                            if recorded_at.as_system_time()? <= time {
                                resolved =
                                    Some(resolved.map_or(commit_ts, |old| old.max(commit_ts)));
                            } else {
                                gen_exceeded_target = true;
                                break;
                            }
                        }
                    }
                    if gen_exceeded_target {
                        break;
                    }
                }
                crate::pitr::restore::PitrRestoreTarget::CommitTs(
                    resolved
                        .ok_or_else(|| anyhow!("PITR wall-clock target has no covered commit"))?,
                )
            }
        };
        if target == crate::pitr::restore::PitrRestoreTarget::Base {
            let info = crate::pitr::api::RestoreToInfo {
                requested_target,
                resolved_commit_ts: base.included_commit_ts,
                last_applied_commit_ts: base.included_commit_ts,
                selected_interval,
                replayed_segments: 0,
                replayed_batches: 0,
                replayed_bytes: 0,
            };
            return match self.restore(base_backup_id, destination, storage)? {
                RestoreOutcome::Restored => Ok(crate::pitr::api::RestoreToOutcome::Restored(info)),
                RestoreOutcome::PublishedButNotDurable { error, .. } => {
                    Ok(crate::pitr::api::RestoreToOutcome::PublishedButNotDurable { info, error })
                }
            };
        }
        let plan = crate::pitr::restore::plan_exact_restore_with_v9(&base, segments, target)?;
        let destination = destination.as_ref();
        let parent = destination.parent().unwrap_or_else(|| Path::new("."));
        let target_name = destination
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| anyhow!("restore target must have a UTF-8 basename"))?;
        let parent_fd = open_directory_no_follow(parent)?;
        ensure_restore_target_absent(&parent_fd, target_name)?;
        let temp_name = format!(".{target_name}.pitr-{}", std::process::id());
        let temp_path = parent.join(&temp_name);
        ensure!(
            !temp_path.exists(),
            "PITR restore staging path already exists"
        );
        self.restore(base_backup_id, &temp_path, storage.clone())?;
        // That call published this staging - it is the one that creates it - and
        // every exit from here to the publication decision below discards it: a
        // cancellation between replay units, a failed batch, a failed close. The
        // name is derived from this process's id, so leaving it behind makes a
        // retry trip the guard just above.
        //
        // Armed only after that call returns, never before. The guard removes the
        // staging unconditionally, so arming it earlier lets a concurrent restore
        // to the same destination in this process delete the winner's staging: the
        // loser's `self.restore` fails with "restore target already exists" once
        // the winner has published, and the loser would then take the winner's
        // staging down with it.
        //
        // The cost is one path an earlier arming covered: if `self.restore` fails
        // after publishing - its repository lock reacquire - this leaves the
        // staging behind, and a later restore to the same destination trips the
        // guard above until it is removed by hand. The two errors are not
        // distinguishable except by their text - "restore target already exists"
        // against a failed lock reacquire - with nothing structural saying whether
        // this call published, so the choice is between leaking on a lock failure
        // and deleting a peer's staging on a race; this takes the leak. Telling
        // them apart needs the staging's identity handed back by `self.restore`,
        // which its signature does not carry.
        //
        // Disarmed before `publish_pitr_restore_staging`, whose own outcomes decide
        // the staging's fate from there: a hard failure discards it, while
        // `PublishedButNotDurable` and `Unknown` deliberately keep it.
        let mut staging_cleanup = RestoreStagingCleanup {
            parent: &parent_fd,
            name: temp_name.clone(),
        };
        let engine = crate::lsm_storage::KvEngine::open(&temp_path, storage)?;
        let mut replayed_batches = 0_u64;
        let mut replayed_bytes = 0_u64;
        let mut last_commit_ts = base.included_commit_ts;
        let target_commit_ts = match target {
            crate::pitr::restore::PitrRestoreTarget::CommitTs(commit_ts) => commit_ts,
            crate::pitr::restore::PitrRestoreTarget::Base => unreachable!(),
        };
        if base.lane_count() >= 2 {
            for metadata in &plan.proof_metadata {
                check_pitr_cancellation(cancellation)?;
                for batch in read_batches(metadata)? {
                    check_pitr_cancellation(cancellation)?;
                    ensure!(
                        batch.commit_ts > target_commit_ts,
                        "PITR restore proof segment {} contains commit_ts {} <= target {}",
                        metadata.key().segment_id.0,
                        batch.commit_ts,
                        target_commit_ts
                    );
                }
            }
            let min_replay_ts = base.included_commit_ts.unwrap_or(0);
            for gen_segments in &plan.segment_generations {
                let mut gen_batches = Vec::new();
                let mut gen_replayed_bytes = 0_u64;
                for metadata in gen_segments {
                    check_pitr_cancellation(cancellation)?;
                    let batches = read_batches(metadata)?;
                    let mut prev_ts: Option<u64> = None;
                    let mut seg_contributed = false;
                    for batch in batches {
                        check_pitr_cancellation(cancellation)?;
                        ensure!(
                            prev_ts.is_none_or(|prev| batch.commit_ts > prev),
                            "PITR restore segment {} batches are not strictly ordered",
                            metadata.key().segment_id.0
                        );
                        prev_ts = Some(batch.commit_ts);
                        if batch.commit_ts > target_commit_ts || batch.commit_ts <= min_replay_ts {
                            continue;
                        }
                        seg_contributed = true;
                        gen_batches.push(batch);
                    }
                    if seg_contributed {
                        gen_replayed_bytes =
                            gen_replayed_bytes.saturating_add(metadata.wal_bytes());
                    }
                }
                gen_batches.sort_by_key(|batch| batch.commit_ts);
                for batch in gen_batches {
                    check_pitr_cancellation(cancellation)?;
                    ensure!(
                        last_commit_ts.is_none_or(|last| batch.commit_ts > last),
                        "PITR restore batches across lanes are not strictly ordered at commit_ts {}",
                        batch.commit_ts
                    );
                    engine.apply_pitr_restore_batch_exact(&batch)?;
                    replayed_batches = replayed_batches.saturating_add(1);
                    last_commit_ts = Some(batch.commit_ts);
                }
                replayed_bytes = replayed_bytes.saturating_add(gen_replayed_bytes);
            }
        } else {
            for metadata in plan
                .segment_metadata
                .iter()
                .chain(plan.proof_metadata.iter())
            {
                check_pitr_cancellation(cancellation)?;
                let batches = read_batches(metadata)?;
                let mut applied_any = false;
                for batch in batches {
                    check_pitr_cancellation(cancellation)?;
                    if batch.commit_ts > target_commit_ts {
                        continue;
                    }
                    engine.apply_pitr_restore_batch_exact(&batch)?;
                    applied_any = true;
                    replayed_batches = replayed_batches.saturating_add(1);
                    last_commit_ts = Some(batch.commit_ts);
                }
                if applied_any {
                    replayed_bytes = replayed_bytes.saturating_add(metadata.wal_bytes());
                }
            }
        }
        // Cancellation is no longer observed once finalization begins: the
        // staged destination may already contain durable replay state.
        engine.close()?;
        let mut destination_timeline_id = [0_u8; 16];
        OsRng.try_fill_bytes(&mut destination_timeline_id)?;
        ensure!(
            destination_timeline_id != [0; 16],
            "PITR restore destination timeline identity is empty"
        );
        let recovery_info = crate::pitr::restore::PitrRecoveryInfo {
            source_repository_id: base.repository_id,
            source_timeline_id: base.timeline_id,
            source_archive_epoch_id: base.archive_epoch_id,
            destination_timeline_id,
            target,
            last_commit_ts,
            applied_batches: replayed_batches,
        };
        let manifest_path = temp_path.join("ENGINE_MANIFEST");
        let manifest_bytes = std::fs::read(&manifest_path)?;
        let mut manifest: crate::manifest::ManifestRecord =
            serde_json::from_slice(&manifest_bytes)?;
        match &mut manifest {
            crate::manifest::ManifestRecord::Snapshot { pitr_state, .. } => {
                *pitr_state = Some(crate::pitr::manifest::PitrState {
                    database_timeline_id: Some(destination_timeline_id),
                    ..Default::default()
                });
            }
            _ => bail!("PITR restore manifest is not a snapshot"),
        }
        let sanitized_manifest = serde_json::to_vec(&manifest)?;
        std::fs::write(&manifest_path, sanitized_manifest)?;
        std::fs::File::open(&manifest_path)?.sync_all()?;
        let recovery_bytes = serde_json::to_vec(&recovery_info)?;
        let recovery_path = temp_path.join("RECOVERY_INFO");
        std::fs::write(&recovery_path, recovery_bytes)?;
        std::fs::File::open(&recovery_path)?.sync_all()?;
        std::fs::File::open(&temp_path)?.sync_all()?;
        // The staging is complete and the publication below owns what happens to
        // it; see the guard armed where the staging was created.
        staging_cleanup.disarm();
        let publication =
            match Self::publish_pitr_restore_staging(&parent_fd, &temp_name, target_name) {
                Ok(publication) => publication,
                Err(error) => {
                    // The rename did not happen - every `Err` out of
                    // `publish_pitr_restore_staging` precedes a successful
                    // `renameat2` - so the staging this call built is still here and
                    // holds the only copy. It is discarded anyway: this is a hard
                    // failure the caller has to redo the restore for, and the name
                    // is derived from this process's id, so a retry would reuse it
                    // and trip the "staging path already exists" guard above - the
                    // one failure a caller cannot act on.
                    //
                    // The `Ok` arms deliberately keep it. `PublishedButNotDurable`
                    // and `Unknown` both report a rename that did not happen, but
                    // they leave the publication's fate to the caller, who may need
                    // the staging to finish or inspect the restore - deleting the
                    // only copy of a database on an outcome described as uncertain
                    // would be the worse failure. `pitr_restore_unknown_publication_
                    // retains_staging_identity` pins exactly that.
                    let _ = std::fs::remove_dir_all(&temp_path);
                    return Err(error);
                }
            };
        let info = crate::pitr::api::RestoreToInfo {
            requested_target,
            resolved_commit_ts: last_commit_ts,
            last_applied_commit_ts: last_commit_ts,
            selected_interval,
            replayed_segments: plan.segment_metadata.len() as u64,
            replayed_batches,
            replayed_bytes,
        };

        match publication {
            PitrRestorePublication::Durable => {
                Ok(crate::pitr::api::RestoreToOutcome::Restored(info))
            }
            PitrRestorePublication::PublishedButNotDurable(error) => {
                Ok(crate::pitr::api::RestoreToOutcome::PublishedButNotDurable { info, error })
            }
            PitrRestorePublication::Unknown {
                rename_error,
                revalidation_error,
            } => Ok(crate::pitr::api::RestoreToOutcome::PublicationUnknown {
                info,
                rename_error,
                revalidation_error,
            }),
        }
    }

    /// Reserves the next backup ID durably while the repository's exclusive
    /// lock is held. Abandoned reservations are intentionally never reused.
    pub(crate) fn allocate_backup_id(&mut self) -> Result<u64> {
        self.ensure_mutation_allowed()?;
        self.replay = self.load_replay()?;
        ensure!(
            !self.pending_prepare,
            "backup repository has an uncommitted backup"
        );
        let id = self
            .replay
            .backup_id_high_watermark
            .checked_add(1)
            .ok_or_else(|| anyhow!("backup catalog id space is exhausted"))?;
        let sequence = self
            .replay
            .last_sequence
            .checked_add(1)
            .ok_or_else(|| anyhow!("backup catalog sequence space is exhausted"))?;
        let catalog_fd = match openat_no_follow(&self.root, "BACKUP_CATALOG_LOG", libc::O_WRONLY, 0)
        {
            Ok(fd) => fd,
            Err(error) => {
                self.usable.store(false, Ordering::Release);
                return Err(error);
            }
        };
        let mut catalog = File::from(catalog_fd);
        if let Err(error) = catalog.seek(SeekFrom::End(0)) {
            self.usable.store(false, Ordering::Release);
            return Err(error.into());
        }
        if let Err(error) = append_catalog_record(
            &mut catalog,
            &BackupCatalogRecord::BackupIdHighWatermark {
                sequence,
                backup_id: id,
            },
        ) {
            self.usable.store(false, Ordering::Release);
            return Err(error);
        }
        if let Err(error) = catalog.sync_all() {
            self.usable.store(false, Ordering::Release);
            return Err(error.into());
        }
        if let Err(error) = fsync_fd(&self.root) {
            self.usable.store(false, Ordering::Release);
            return Err(error);
        }
        self.replay.backup_id_high_watermark = id;
        self.replay.last_sequence = sequence;

        Ok(id)
    }

    pub(crate) fn prepare_backup(
        &mut self,
        id: u64,
        parent_backup_id: Option<u64>,
        backup_metadata_checksum: [u8; 32],
    ) -> Result<[u8; 32]> {
        self.ensure_mutation_allowed()?;
        ensure!(
            !self.pending_prepare,
            "backup repository already has a pending PrepareBackup"
        );
        ensure!(
            id == self.replay.backup_id_high_watermark,
            "backup id is not the current reservation"
        );
        ensure!(
            parent_backup_id == self.replay.committed_backup_ids.last().copied(),
            "backup parent does not match the latest committed backup"
        );
        let record = BackupCatalogRecord::PrepareBackup {
            sequence: self
                .replay
                .last_sequence
                .checked_add(1)
                .ok_or_else(|| anyhow!("backup catalog sequence space is exhausted"))?,
            backup_id: id,
            parent_backup_id,
            backup_metadata_checksum,
        };
        let payload = encode_catalog_payload(&record)?;
        let mut catalog = File::from(openat_no_follow(
            &self.root,
            "BACKUP_CATALOG_LOG",
            libc::O_WRONLY,
            0,
        )?);
        if let Err(error) = catalog.seek(SeekFrom::End(0)) {
            self.usable.store(false, Ordering::Release);
            return Err(error.into());
        }
        if let Err(error) = append_catalog_record(&mut catalog, &record) {
            self.usable.store(false, Ordering::Release);
            return Err(error);
        }
        if let Err(error) = catalog.sync_all() {
            self.usable.store(false, Ordering::Release);
            return Err(error.into());
        }
        self.replay.last_sequence = record_sequence(&record);
        self.pending_prepare = true;
        let digest = prepare_payload_digest(&payload);
        self.pending_prepare_digest = Some(digest);
        self.pending_backup_metadata_checksum = Some(backup_metadata_checksum);
        self.pending_parent_backup_id = Some(parent_backup_id);

        Ok(digest)
    }

    pub(crate) fn commit_backup(
        &mut self,
        id: u64,
        prepare_digest: [u8; 32],
        info: Option<BackupInfo>,
    ) -> Result<()> {
        self.ensure_mutation_allowed()?;
        ensure!(
            self.pending_prepare,
            "backup repository has no pending backup"
        );
        ensure!(
            self.pending_prepare_digest == Some(prepare_digest),
            "commit digest does not match pending PrepareBackup"
        );
        let backup_metadata_checksum = self
            .pending_backup_metadata_checksum
            .ok_or_else(|| anyhow!("pending PrepareBackup is missing backup checksum"))?;
        let parent_backup_id = self
            .pending_parent_backup_id
            .ok_or_else(|| anyhow!("pending PrepareBackup is missing parent ID"))?;
        ensure!(
            id == self.replay.backup_id_high_watermark,
            "commit id is not the pending backup"
        );
        let record = BackupCatalogRecord::CommitBackup {
            sequence: self
                .replay
                .last_sequence
                .checked_add(1)
                .ok_or_else(|| anyhow!("backup catalog sequence space is exhausted"))?,
            backup_id: id,
            prepare_sequence: self.replay.last_sequence,
            prepare_digest,
        };
        let mut catalog = File::from(openat_no_follow(
            &self.root,
            "BACKUP_CATALOG_LOG",
            libc::O_WRONLY,
            0,
        )?);
        if let Err(error) = catalog.seek(SeekFrom::End(0)) {
            self.usable.store(false, Ordering::Release);
            return Err(anyhow::Error::new(CommitPublicationError {
                id,
                info: info.clone(),
                kind: CommitFailureKind::BeforeCommitRecord,
                source: error.into(),
                revalidation_error: None,
            }));
        }
        if let Err(error) = append_catalog_record(&mut catalog, &record) {
            self.usable.store(false, Ordering::Release);
            let (kind, source, revalidation_error) = match self.revalidate_commit_visibility(id) {
                Ok(Some(true)) => (CommitFailureKind::CommitPublishedButNotDurable, error, None),
                Ok(Some(false)) => (CommitFailureKind::BeforeCommitRecord, error, None),
                Ok(None) => (
                    CommitFailureKind::CommitDurabilityUnknown,
                    error,
                    Some(anyhow!("catalog revalidation was inconclusive")),
                ),
                Err(revalidation) => (
                    CommitFailureKind::CommitDurabilityUnknown,
                    error,
                    Some(revalidation),
                ),
            };
            return Err(anyhow::Error::new(CommitPublicationError {
                id,
                info: info.clone(),
                kind,
                source,
                revalidation_error,
            }));
        }
        if let Err(error) = catalog.sync_all() {
            self.usable.store(false, Ordering::Release);
            let (kind, source, revalidation_error) = match self.revalidate_commit_visibility(id) {
                Ok(Some(true)) => (
                    CommitFailureKind::CommitPublishedButNotDurable,
                    error.into(),
                    None,
                ),
                Ok(Some(false)) => (CommitFailureKind::BeforeCommitRecord, error.into(), None),
                Ok(None) => (
                    CommitFailureKind::CommitDurabilityUnknown,
                    error.into(),
                    Some(anyhow!("catalog revalidation was inconclusive")),
                ),
                Err(revalidation) => (
                    CommitFailureKind::CommitDurabilityUnknown,
                    error.into(),
                    Some(revalidation),
                ),
            };
            return Err(anyhow::Error::new(CommitPublicationError {
                id,
                info: info.clone(),
                kind,
                source,
                revalidation_error,
            }));
        }
        if let Err(error) = fsync_fd(&self.root) {
            self.usable.store(false, Ordering::Release);
            let (kind, source, revalidation_error) = match self.revalidate_commit_visibility(id) {
                Ok(Some(true)) => (CommitFailureKind::CommitPublishedButNotDurable, error, None),
                Ok(Some(false)) => (CommitFailureKind::BeforeCommitRecord, error, None),
                Ok(None) => (
                    CommitFailureKind::CommitDurabilityUnknown,
                    error,
                    Some(anyhow!("catalog revalidation was inconclusive")),
                ),
                Err(revalidation) => (
                    CommitFailureKind::CommitDurabilityUnknown,
                    error,
                    Some(revalidation),
                ),
            };
            return Err(anyhow::Error::new(CommitPublicationError {
                id,
                info,
                kind,
                source,
                revalidation_error,
            }));
        }
        self.replay.last_sequence = record_sequence(&record);
        self.replay.committed_backup_ids.push(id);
        self.replay.committed_backups.push(CommittedBackup {
            backup_id: id,
            parent_backup_id,
            backup_metadata_checksum,
            snapshot_metadata: None,
        });
        self.pending_prepare = false;
        self.pending_prepare_digest = None;
        self.pending_backup_metadata_checksum = None;
        self.pending_parent_backup_id = None;

        Ok(())
    }

    pub(crate) fn publish_retention(&mut self, retained_backup_ids: &[u64]) -> Result<()> {
        self.ensure_mutation_allowed()?;
        ensure!(
            !retained_backup_ids.is_empty(),
            "retention set must not be empty"
        );
        ensure!(
            !self.pending_prepare,
            "backup repository has an uncommitted backup"
        );
        ensure!(
            retained_backup_ids.windows(2).all(|ids| ids[0] < ids[1]) && {
                let committed = self
                    .replay
                    .committed_backup_ids
                    .iter()
                    .copied()
                    .collect::<HashSet<_>>();
                retained_backup_ids.iter().all(|id| committed.contains(id))
            },
            "retention set is invalid"
        );
        let record = BackupCatalogRecord::RetainBackups {
            sequence: self
                .replay
                .last_sequence
                .checked_add(1)
                .ok_or_else(|| anyhow!("backup catalog sequence space is exhausted"))?,
            retained_backup_ids: retained_backup_ids.to_vec(),
        };
        let catalog_fd = openat_no_follow(&self.root, "BACKUP_CATALOG_LOG", libc::O_WRONLY, 0)?;
        let mut catalog = File::from(catalog_fd);
        if let Err(error) = catalog.seek(SeekFrom::End(0)) {
            self.usable.store(false, Ordering::Release);
            return Err(error.into());
        }
        if let Err(error) = append_catalog_record(&mut catalog, &record) {
            self.usable.store(false, Ordering::Release);
            return Err(error);
        }
        if let Err(error) = catalog.sync_all() {
            self.usable.store(false, Ordering::Release);
            return Err(error.into());
        }
        if let Err(error) = fsync_fd(&self.root) {
            self.usable.store(false, Ordering::Release);
            return Err(error);
        }
        self.replay.last_sequence = record_sequence(&record);
        let retained_set = retained_backup_ids.iter().copied().collect::<HashSet<_>>();
        self.replay
            .committed_backup_ids
            .retain(|id| retained_set.contains(id));
        self.replay
            .committed_backups
            .retain(|backup| retained_set.contains(&backup.backup_id));

        Ok(())
    }

    pub(crate) fn compact_catalog(&mut self) -> Result<()> {
        self.ensure_mutation_allowed()?;
        self.replay = self.load_replay()?;
        ensure!(
            !self.pending_prepare,
            "backup repository has an uncommitted backup"
        );
        let catalog_fd = openat_no_follow(&self.root, "BACKUP_CATALOG_LOG", libc::O_RDONLY, 0)?;
        let mut catalog = File::from(catalog_fd);
        let mut catalog_bytes = Vec::new();
        catalog.read_to_end(&mut catalog_bytes)?;
        let frames = read_catalog_records(catalog_bytes.as_slice())?;
        let base_catalog_digest: [u8; 32] =
            Sha256::digest(&catalog_bytes[..frames.last_complete_offset as usize]).into();
        let backups =
            openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let mut committed_backups = Vec::with_capacity(self.replay.committed_backups.len());
        for backup in &self.replay.committed_backups {
            committed_backups.push(catalog_backup_snapshot(&backups, backup)?);
        }
        let snapshot = BackupCatalogRecord::CatalogSnapshot {
            sequence: self
                .replay
                .last_sequence
                .checked_add(1)
                .ok_or_else(|| anyhow!("backup catalog sequence space is exhausted"))?,
            base_catalog_digest,
            backup_id_high_watermark: self.replay.backup_id_high_watermark,
            committed_backups,
        };
        let temp_name = "BACKUP_CATALOG_LOG.purge.tmp".to_owned();
        let temp_fd = openat_no_follow(
            &self.root,
            &temp_name,
            libc::O_RDWR | libc::O_CREAT | libc::O_EXCL,
            0o600,
        )?;
        let mut cleanup = TempObjectCleanup {
            directory: &self.root,
            name: temp_name.clone(),
        };
        let mut temp = File::from(temp_fd);
        append_catalog_record(&mut temp, &snapshot)?;
        temp.sync_all()?;
        temp.seek(SeekFrom::Start(0))?;
        let successor_frames = read_catalog_records(&mut temp)?;
        ensure!(
            successor_frames.frames.len() == 1 && !successor_frames.torn_tail,
            "backup catalog successor must contain one complete snapshot"
        );
        let successor_replay = replay_catalog(&successor_frames)?;
        validate_replay_backups(&self.root, &successor_replay, true)?;
        cleanup.disarm();
        #[cfg(feature = "chaos-testing")]
        {
            crate::chaos::failpoint::fail_point!("backup.compact.after_temp_sync");
        }
        let from = CString::new(temp_name.as_str())?;
        let to = CString::new("BACKUP_CATALOG_LOG")?;
        // SAFETY: root is trusted and both names are fixed/generated basenames.
        let result = unsafe {
            libc::renameat(
                self.root.as_raw_fd(),
                from.as_ptr(),
                self.root.as_raw_fd(),
                to.as_ptr(),
            )
        };
        if result != 0 {
            self.usable.store(false, Ordering::Release);
            return Err(std::io::Error::last_os_error().into());
        }
        #[cfg(feature = "chaos-testing")]
        {
            crate::chaos::failpoint::fail_point!("backup.compact.after_manifest_replace");
        }
        if let Err(error) = fsync_fd(&self.root) {
            self.usable.store(false, Ordering::Release);
            return Err(error);
        }
        self.replay.last_sequence = record_sequence(&snapshot);
        self.replay.retained_offset = 0;

        Ok(())
    }

    /// Compacts the append-only backup catalog into a single snapshot record.
    pub fn compact(&mut self) -> Result<()> {
        let usable = Arc::clone(&self.usable);
        let mut unwind_guard = UnwindInvalidationGuard::new(&usable);
        let result = self.compact_catalog();
        unwind_guard.disarm();

        result
    }

    pub fn purge(&self, retain: usize) -> Result<()> {
        let _operation_guard = self.operation_lock.lock();
        self.ensure_mutation_allowed()?;
        if openat_no_follow(&self.root, "PITR_CATALOG_LOG", libc::O_RDONLY, 0).is_ok() {
            bail!("PITR retention requires purge_pitr; backup-only purge is disabled");
        }
        let mut unwind_guard = UnwindInvalidationGuard::new(&self.usable);
        let mut working = BackupRepository {
            root: self.root.try_clone()?,
            _lock: self._lock.duplicate()?,
            replay: self.load_replay()?,
            usable: Arc::clone(&self.usable),
            stale_after_restore: AtomicBool::new(false),
            operation_lock: ReentrantMutex::new(()),
            pending_prepare: false,
            pending_prepare_digest: None,
            pending_backup_metadata_checksum: None,
            pending_parent_backup_id: None,
        };
        let result = working.purge_inner(retain);
        unwind_guard.disarm();

        result
    }

    fn purge_inner(&mut self, retain: usize) -> Result<()> {
        self.ensure_mutation_allowed()?;
        let retained = self.retained_backup_ids(retain)?;
        let unreferenced = self.unreferenced_object_names(retain)?;
        let replay = self.load_replay()?;
        let removed_backups = replay
            .committed_backup_ids
            .iter()
            .copied()
            .filter(|id| !retained.contains(id))
            .collect::<Vec<_>>();
        if !removed_backups.is_empty() {
            self.publish_retention(&retained)?;
            self.compact_catalog()?;
            #[cfg(feature = "chaos-testing")]
            crate::chaos::failpoint::fail_point!("backup.purge.after_snapshot");
        }
        let backups =
            match openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0) {
                Ok(fd) => fd,
                Err(error) => {
                    self.usable.store(false, Ordering::Release);
                    return Err(error);
                }
            };
        for id in removed_backups {
            if let Err(error) = remove_backup_directory(&backups, id) {
                self.usable.store(false, Ordering::Release);
                return Err(error);
            }
        }
        if let Err(error) = fsync_fd(&backups) {
            self.usable.store(false, Ordering::Release);
            return Err(error);
        }
        #[cfg(feature = "chaos-testing")]
        crate::chaos::failpoint::fail_point!("backup.purge.after_backup_reclaim");
        let files =
            match openat_no_follow(&self.root, "objects", libc::O_RDONLY | libc::O_DIRECTORY, 0) {
                Ok(fd) => fd,
                Err(error) => {
                    self.usable.store(false, Ordering::Release);
                    return Err(error);
                }
            };
        for name in unreferenced {
            if let Err(error) = validate_object_before_reclaim(&files, &name) {
                self.usable.store(false, Ordering::Release);
                return Err(error);
            }
            let name = CString::new(name)?;
            // SAFETY: files is trusted and names came from validated entries.
            let result = unsafe { libc::unlinkat(files.as_raw_fd(), name.as_ptr(), 0) };
            if result != 0 {
                let error = std::io::Error::last_os_error();
                if error.kind() != std::io::ErrorKind::NotFound {
                    self.usable.store(false, Ordering::Release);
                    return Err(error.into());
                }
            }
        }
        #[cfg(feature = "chaos-testing")]
        crate::chaos::failpoint::fail_point!("backup.purge.after_object_reclaim");
        if let Err(error) = fsync_fd(&files) {
            self.usable.store(false, Ordering::Release);
            return Err(error);
        }
        #[cfg(feature = "chaos-testing")]
        crate::chaos::failpoint::fail_point!("backup.purge.after_object_fsync");
        fn sync_root_after_purge(root: &OwnedFd) -> Result<()> {
            #[cfg(feature = "chaos-testing")]
            crate::chaos::failpoint::fail_point!("backup.purge.before_root_fsync", |_| {
                Err(anyhow!("injected backup purge root fsync failure"))
            });

            fsync_fd(root)
        }

        if let Err(error) = sync_root_after_purge(&self.root) {
            self.usable.store(false, Ordering::Release);
            return Err(error);
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_backup(
        &self,
        id: u64,
        parent_backup_id: Option<u64>,
        backup: &[u8],
        snapshot: &[u8],
        objects: &[BackupObjectRef],
        new_object_bytes: u64,
        compatibility: Option<RestoreCompatibility>,
        pitr_base: Option<crate::pitr::base::PitrBaseMetadata>,
    ) -> Result<(String, Vec<u8>)> {
        self.ensure_mutation_allowed()?;
        let backups =
            openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let name = id.to_string();
        let attempt = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let staging = format!(".{name}.staging-{}-{attempt}", std::process::id());
        let staging_fd = mkdirat_exclusive(&backups, &staging, 0o700)?;
        let mut cleanup = StagingCleanup {
            root: &self.root,
            name: staging.clone(),
        };
        let engine_manifest_checksum: [u8; 32] = Sha256::digest(snapshot).into();
        let backup = serde_json::to_vec(&BackupMetadata {
            version: if compatibility.is_some() { 4 } else { 3 },
            backup_id: id,
            created_at_secs: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs(),
            parent_backup_id,
            new_object_bytes,
            engine_manifest_len: snapshot.len() as u64,
            engine_manifest_checksum,
            objects: Some(objects.to_vec()),
            compatibility,
            pitr_base,
            body: backup.to_vec(),
        })?;
        ensure!(
            backup.len() <= MAX_BACKUP_METADATA_BYTES,
            "backup metadata exceeds limit"
        );
        let envelope: BackupMetadata = serde_json::from_slice(&backup)?;
        validate_backup_objects(&envelope)?;
        for (file_name, bytes) in [
            ("BACKUP_METADATA", backup.as_slice()),
            ("ENGINE_MANIFEST", snapshot),
        ] {
            let mut file = File::from(openat_no_follow(
                &staging_fd,
                file_name,
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
                0o600,
            )?);
            file.write_all(bytes)?;
            file.sync_all()?;
        }
        fsync_fd(&staging_fd)?;
        cleanup.disarm();

        Ok((staging, backup))
    }

    fn publish_staged_backup(&mut self, id: u64, staging: &str) -> Result<()> {
        self.ensure_mutation_allowed()?;
        let backups =
            openat_no_follow(&self.root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        let name = id.to_string();
        let from = CString::new(staging)?;
        let to = CString::new(name)?;
        // SAFETY: descriptors and names are valid; RENAME_NOREPLACE prevents overwrite.
        let result = unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                backups.as_raw_fd(),
                from.as_ptr(),
                backups.as_raw_fd(),
                to.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        ensure!(
            result == 0,
            "failed to publish backup: {}",
            std::io::Error::last_os_error()
        );

        if let Err(error) = fsync_fd(&backups).and_then(|_| fsync_fd(&self.root)) {
            self.usable.store(false, Ordering::Release);
            return Err(anyhow::Error::new(RepositoryPublicationError {
                id,
                source: error,
            }));
        }

        Ok(())
    }

    /// Publishes one metadata-only backup in the required durable order.
    pub(crate) fn create_backup(&mut self, backup: &[u8], snapshot: &[u8]) -> Result<u64> {
        self.create_backup_with_objects(backup, snapshot, &[], 0, None, None, &[], None, None, None)
    }

    pub(crate) fn create_backup_with_pitr_base(
        &mut self,
        backup: &[u8],
        snapshot: &[u8],
        mut pitr_base: crate::pitr::base::PitrBaseMetadata,
        compatibility: RestoreCompatibility,
    ) -> Result<u64> {
        pitr_base.compatibility_digest = pitr_compatibility_digest(&compatibility);
        pitr_base.validate()?;

        self.create_backup_with_objects(
            backup,
            snapshot,
            &[],
            0,
            Some(compatibility),
            Some(pitr_base),
            &[],
            None,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    #[allow(unused_variables)]
    fn create_backup_with_objects(
        &mut self,
        backup: &[u8],
        snapshot: &[u8],
        objects: &[BackupObjectRef],
        new_object_bytes: u64,
        compatibility: Option<RestoreCompatibility>,
        pitr_base: Option<crate::pitr::base::PitrBaseMetadata>,
        new_objects: &[String],
        cancelled: Option<&AtomicBool>,
        decision: Option<&Mutex<bool>>,
        decision_token: Option<u64>,
    ) -> Result<u64> {
        self.ensure_mutation_allowed()?;
        if let Some(pitr_base) = &pitr_base {
            ensure!(
                pitr_base.repository_id == self.ensure_pitr_repository_identity()?,
                "PITR base repository identity does not match the backup repository"
            );
        }
        let id = self.allocate_backup_id()?;
        let parent_backup_id = self.replay.committed_backup_ids.last().copied();
        let (staging, backup_bytes) = self.stage_backup(
            id,
            parent_backup_id,
            backup,
            snapshot,
            objects,
            new_object_bytes,
            compatibility,
            pitr_base,
        )?;
        let backup_metadata_checksum: [u8; 32] = Sha256::digest(&backup_bytes).into();
        let envelope: BackupMetadata = match serde_json::from_slice(&backup_bytes) {
            Ok(envelope) => envelope,
            Err(error) => {
                let objects_result = self.remove_objects(new_objects);
                let mut primary = anyhow!(error);
                if let Err(cleanup_error) = cleanup_staging_backup(&self.root, &staging) {
                    primary = primary.context(format!("staging cleanup failed: {cleanup_error}"));
                }
                if let Err(cleanup_error) = objects_result {
                    primary = primary.context(format!("object cleanup failed: {cleanup_error}"));
                }
                return Err(primary);
            }
        };
        let logical_bytes = match objects.iter().try_fold(0_u64, |total, object| {
            total
                .checked_add(object.file_size)
                .ok_or_else(|| anyhow!("backup logical byte count overflow"))
        }) {
            Ok(bytes) => bytes,
            Err(error) => {
                let objects_result = self.remove_objects(new_objects);
                let mut primary = error;
                if let Err(cleanup_error) = cleanup_staging_backup(&self.root, &staging) {
                    primary = primary.context(format!("staging cleanup failed: {cleanup_error}"));
                }
                if let Err(cleanup_error) = objects_result {
                    primary = primary.context(format!("object cleanup failed: {cleanup_error}"));
                }
                return Err(primary);
            }
        };
        let info = BackupInfo {
            backup_id: id,
            created_at_secs: envelope.created_at_secs,
            parent_backup_id,
            logical_bytes,
            file_count: objects.len() as u64,
            new_object_bytes,
        };
        if cancelled.is_some_and(|cancelled| cancelled.load(Ordering::Acquire)) {
            let staging_result = cleanup_staging_backup(&self.root, &staging);
            let objects_result = self.remove_objects(new_objects);
            let mut primary = anyhow!("backup cancelled before PrepareBackup");
            if let Err(cleanup_error) = staging_result {
                primary = primary.context(format!("staging cleanup failed: {cleanup_error}"));
            }
            if let Err(cleanup_error) = objects_result {
                primary = primary.context(format!("object cleanup failed: {cleanup_error}"));
            }
            return Err(primary);
        }
        let prepare_digest =
            match self.prepare_backup(id, parent_backup_id, backup_metadata_checksum) {
                Ok(digest) => digest,
                Err(error) => {
                    let staging_result = cleanup_staging_backup(&self.root, &staging);
                    let objects_result = self.remove_objects(new_objects);
                    let mut primary = error;
                    if let Err(cleanup_error) = staging_result {
                        primary =
                            primary.context(format!("staging cleanup failed: {cleanup_error}"));
                    }
                    if let Err(cleanup_error) = objects_result {
                        primary =
                            primary.context(format!("object cleanup failed: {cleanup_error}"));
                    }
                    return Err(primary);
                }
            };
        if let Err(error) = self.publish_staged_backup(id, &staging) {
            if error.downcast_ref::<RepositoryPublicationError>().is_some() {
                let rollback_result = self.discard_pending_backup(id);
                let objects_result = self.remove_objects(new_objects);
                let mut primary = error;
                if let Err(cleanup_error) = rollback_result {
                    primary = primary.context(format!(
                        "failed to clean renamed backup after publication failure: {cleanup_error}"
                    ));
                }
                if let Err(cleanup_error) = objects_result {
                    primary = primary.context(format!(
                        "failed to reclaim attempt-owned objects after publication failure: {cleanup_error}"
                    ));
                }
                return Err(primary);
            } else {
                let staging_result = cleanup_staging_backup(&self.root, &staging);
                let rollback_result = self.discard_pending_backup(id);
                let objects_result = self.remove_objects(new_objects);
                let mut primary = error;
                if let Err(cleanup_error) = staging_result {
                    primary = primary.context(format!("staging cleanup failed: {cleanup_error}"));
                }
                if let Err(cleanup_error) = rollback_result {
                    primary = primary.context(format!("pending rollback failed: {cleanup_error}"));
                }
                if let Err(cleanup_error) = objects_result {
                    primary = primary.context(format!("object cleanup failed: {cleanup_error}"));
                }
                return Err(primary);
            }
        }
        if cancelled.is_some_and(|cancelled| cancelled.load(Ordering::Acquire)) {
            let rollback_result = self.discard_pending_backup(id);
            let objects_result = self.remove_objects(new_objects);
            let mut primary = anyhow!("backup cancelled before CommitBackup");
            if let Err(cleanup_error) = rollback_result {
                primary = primary.context(format!("pending rollback failed: {cleanup_error}"));
            }
            if let Err(cleanup_error) = objects_result {
                primary = primary.context(format!("object cleanup failed: {cleanup_error}"));
            }
            return Err(primary);
        }
        #[cfg(test)]
        commit_decision_test_hook::wait_if_armed(decision_token.unwrap_or_default(), id);
        if let Some(decision) = decision {
            let mut decided = decision.lock();
            if cancelled.is_some_and(|cancelled| cancelled.load(Ordering::Acquire)) {
                drop(decided);
                let rollback_result = self.discard_pending_backup(id);
                let objects_result = self.remove_objects(new_objects);
                let mut primary = anyhow!("backup cancelled before CommitBackup");
                if let Err(error) = rollback_result {
                    primary = primary.context(format!("pending rollback failed: {error}"));
                }
                if let Err(error) = objects_result {
                    primary = primary.context(format!("object cleanup failed: {error}"));
                }
                return Err(primary);
            }
            *decided = true;
        }
        #[cfg(test)]
        commit_decision_test_hook::wait_if_armed_after(decision_token.unwrap_or_default(), id);
        self.commit_backup(id, prepare_digest, Some(info))?;

        Ok(id)
    }
}

#[cfg(target_os = "linux")]
fn cleanup_stale_catalog_temps(root: &OwnedFd) -> Result<()> {
    let path = PathBuf::from(format!("/proc/self/fd/{}", root.as_raw_fd()));
    let mut removed = false;

    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        let Some(suffix) = name.strip_prefix(".BACKUP_CATALOG_LOG.compact-") else {
            continue;
        };
        let Some((pid, sequence)) = suffix.split_once('-') else {
            continue;
        };
        let (Ok(pid), Ok(sequence)) = (pid.parse::<u64>(), sequence.parse::<u64>()) else {
            continue;
        };
        if pid == 0 || name != format!(".BACKUP_CATALOG_LOG.compact-{pid}-{sequence}") {
            continue;
        }
        let Ok(file) = openat_no_follow(root, name, libc::O_RDONLY, 0) else {
            continue;
        };
        if ensure_regular_file(file.as_raw_fd()).is_err() {
            continue;
        }
        let name = CString::new(name)?;
        // SAFETY: root is trusted and the name was validated as a generated temp basename.
        let result = unsafe { libc::unlinkat(root.as_raw_fd(), name.as_ptr(), 0) };
        if result != 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::NotFound {
                return Err(error.into());
            }
        } else {
            removed = true;
        }
    }
    if removed {
        fsync_fd(root)?;
    }

    Ok(())
}

#[cfg(target_os = "linux")]
fn recover_catalog_successor(root: &OwnedFd) -> Result<()> {
    let successor = match openat_no_follow(root, "BACKUP_CATALOG_LOG.purge.tmp", libc::O_RDONLY, 0)
    {
        Ok(file) => file,
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
        {
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    ensure_regular_file(successor.as_raw_fd())?;
    let mut successor = File::from(successor);
    let successor_frames = read_catalog_records(&mut successor)?;
    if successor_frames.frames.is_empty() || successor_frames.torn_tail {
        let name = CString::new("BACKUP_CATALOG_LOG.purge.tmp")?;
        // SAFETY: root is trusted and the name is a fixed basename.
        let result = unsafe { libc::unlinkat(root.as_raw_fd(), name.as_ptr(), 0) };
        ensure!(
            result == 0 || std::io::Error::last_os_error().kind() == std::io::ErrorKind::NotFound,
            "failed to discard incomplete backup purge successor: {}",
            std::io::Error::last_os_error()
        );
        return fsync_fd(root);
    }
    ensure!(
        successor_frames.frames.len() == 1 && !successor_frames.torn_tail,
        "backup purge successor must contain one complete snapshot"
    );
    let BackupCatalogRecord::CatalogSnapshot {
        sequence,
        base_catalog_digest,
        ..
    } = &successor_frames.frames[0].record
    else {
        bail!("backup purge successor is not a catalog snapshot");
    };
    let primary = openat_no_follow(root, "BACKUP_CATALOG_LOG", libc::O_RDONLY, 0)?;
    let mut primary = File::from(primary);
    let mut primary_bytes = Vec::new();
    primary.read_to_end(&mut primary_bytes)?;
    let primary_frames = read_catalog_records(primary_bytes.as_slice())?;
    let primary_replay = replay_catalog(&primary_frames)?;
    let successor_replay = replay_catalog(&successor_frames)?;
    let primary_digest: [u8; 32] =
        Sha256::digest(&primary_bytes[..primary_frames.last_complete_offset as usize]).into();
    ensure!(
        *base_catalog_digest == primary_digest,
        "backup purge successor base catalog digest mismatch"
    );
    ensure!(
        *sequence
            == primary_frames
                .frames
                .last()
                .map_or(0, |frame| record_sequence(&frame.record))
                .checked_add(1)
                .ok_or_else(|| anyhow!("backup catalog sequence space is exhausted"))?,
        "backup purge successor sequence is invalid"
    );
    ensure!(
        successor_replay.backup_id_high_watermark == primary_replay.backup_id_high_watermark
            && successor_replay.committed_backup_ids == primary_replay.committed_backup_ids,
        "backup purge successor retained backup set mismatch"
    );
    validate_replay_backups(root, &successor_replay, true)?;
    let from = CString::new("BACKUP_CATALOG_LOG.purge.tmp")?;
    let to = CString::new("BACKUP_CATALOG_LOG")?;
    // SAFETY: root is trusted and both names are fixed basenames.
    let result = unsafe {
        libc::renameat(
            root.as_raw_fd(),
            from.as_ptr(),
            root.as_raw_fd(),
            to.as_ptr(),
        )
    };
    ensure!(
        result == 0,
        "failed to install backup purge successor: {}",
        std::io::Error::last_os_error()
    );

    fsync_fd(root)
}

#[cfg(target_os = "linux")]
fn validate_replay_backups(
    root: &OwnedFd,
    replay: &CatalogReplay,
    require_snapshot_metadata: bool,
) -> Result<()> {
    let backups = openat_no_follow(root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;

    for committed in &replay.committed_backups {
        let backup = openat_no_follow(
            &backups,
            &committed.backup_id.to_string(),
            libc::O_RDONLY | libc::O_DIRECTORY,
            0,
        )?;
        let backup_bytes = read_backup_metadata(&backup, "BACKUP_METADATA")?;
        let checksum: [u8; 32] = Sha256::digest(&backup_bytes).into();
        ensure!(
            checksum == committed.backup_metadata_checksum,
            "backup metadata checksum mismatch"
        );
        let envelope: BackupMetadata =
            serde_json::from_slice(&backup_bytes).context("invalid backup envelope")?;
        ensure!(
            matches!(envelope.version, 1..=4),
            "unsupported backup envelope version"
        );
        ensure!(
            envelope.backup_id == committed.backup_id,
            "backup envelope id mismatch"
        );
        ensure!(
            envelope.parent_backup_id == committed.parent_backup_id,
            "backup envelope parent mismatch"
        );
        validate_backup_objects(&envelope)?;
        if envelope.version >= 2 {
            ensure!(
                backup_bytes == serde_json::to_vec(&envelope)?,
                "backup envelope is not canonically encoded"
            );
            validate_backup_object_metadata_on_disk(root, &envelope)?;
        }
        let snapshot_bytes = read_backup_metadata(&backup, "ENGINE_MANIFEST")?;
        ensure!(
            envelope.engine_manifest_len == snapshot_bytes.len() as u64,
            "backup engine manifest length mismatch"
        );
        let engine_manifest_checksum: [u8; 32] = Sha256::digest(&snapshot_bytes).into();
        ensure!(
            envelope.engine_manifest_checksum == engine_manifest_checksum,
            "backup engine manifest checksum mismatch"
        );
        if envelope.version >= 2 {
            validate_restore_snapshot_objects(&envelope, &snapshot_bytes)?;
        }
        if let Some(metadata) = &committed.snapshot_metadata {
            let fields_present = metadata.engine_manifest_len.is_some()
                && metadata.engine_manifest_checksum.is_some()
                && metadata.created_at_secs.is_some()
                && metadata.logical_bytes.is_some()
                && metadata.new_object_bytes.is_some()
                && metadata.file_count.is_some();
            let fields_absent = metadata.engine_manifest_len.is_none()
                && metadata.engine_manifest_checksum.is_none()
                && metadata.created_at_secs.is_none()
                && metadata.logical_bytes.is_none()
                && metadata.new_object_bytes.is_none()
                && metadata.file_count.is_none();
            ensure!(
                fields_present || fields_absent,
                "partial catalog snapshot metadata"
            );
            ensure!(
                !require_snapshot_metadata || fields_present,
                "backup purge successor is missing backup metadata"
            );
            if fields_present {
                let objects = envelope.objects.as_deref().unwrap_or_default();
                let logical_bytes = objects.iter().try_fold(0_u64, |total, object| {
                    total
                        .checked_add(object.file_size)
                        .ok_or_else(|| anyhow!("backup logical byte count overflow"))
                })?;
                ensure!(
                    metadata.engine_manifest_len == Some(snapshot_bytes.len() as u64)
                        && metadata.engine_manifest_checksum == Some(engine_manifest_checksum)
                        && metadata.created_at_secs == Some(envelope.created_at_secs)
                        && metadata.logical_bytes == Some(logical_bytes)
                        && metadata.new_object_bytes == Some(envelope.new_object_bytes)
                        && metadata.file_count == Some(objects.len() as u64),
                    "catalog snapshot backup metadata mismatch"
                );
            }
        }
    }

    Ok(())
}

#[cfg(target_os = "linux")]
fn validate_object_before_reclaim(files: &OwnedFd, name: &str) -> Result<()> {
    let file = File::from(openat_no_follow(files, name, libc::O_RDONLY, 0)?);
    ensure_regular_file(file.as_raw_fd())?;
    let mut file = file;
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    let checksum: [u8; 32] = hasher.finalize().into();
    let expected = name.rsplit('-').next().unwrap_or_default();
    let actual = checksum
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    ensure!(
        actual == expected,
        "repository object changed before reclaim"
    );

    Ok(())
}

fn ensure_repository_object_name(name: &str) -> Result<()> {
    let mut parts = name.split('-');
    let prefix = parts.next().unwrap_or_default();
    let id = parts.next().unwrap_or_default();
    let digest = parts.next().unwrap_or_default();
    ensure!(
        matches!(prefix, "sst" | "vlog")
            && id.parse::<u64>().is_ok()
            && (id == "0" || !id.starts_with('0'))
            && digest.len() == 64
            && digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
            && parts.next().is_none(),
        "unexpected repository object name"
    );

    Ok(())
}

#[cfg(target_os = "linux")]
struct RestoreStagingCleanup<'a> {
    parent: &'a OwnedFd,
    name: String,
}

#[cfg(target_os = "linux")]
fn ensure_restore_target_absent(parent: &OwnedFd, name: &str) -> Result<()> {
    match openat_no_follow(parent, name, libc::O_RDONLY | libc::O_DIRECTORY, 0) {
        Ok(_) => bail!("restore target already exists"),
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
        {
            Ok(())
        }
        Err(error) => Err(error),
    }
}

#[cfg(target_os = "linux")]
impl RestoreStagingCleanup<'_> {
    fn disarm(&mut self) {
        self.name.clear();
    }
}

#[cfg(target_os = "linux")]
impl Drop for RestoreStagingCleanup<'_> {
    fn drop(&mut self) {
        if self.name.is_empty() {
            return;
        }

        if let Ok(name) = CString::new(self.name.as_str()) {
            if let Ok(staging) = openat_no_follow(
                self.parent,
                self.name.as_str(),
                libc::O_RDONLY | libc::O_DIRECTORY,
                0,
            ) {
                remove_restore_staging_contents(&staging);
            }
            // SAFETY: parent is trusted and name is generated by this module.
            unsafe {
                libc::unlinkat(self.parent.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR);
            }
            let _ = fsync_fd(self.parent);
        }
    }
}

#[cfg(target_os = "linux")]
fn remove_restore_staging_contents(directory: &OwnedFd) {
    // SAFETY: directory is valid; the duplicate is consumed by fdopendir.
    let duplicate = unsafe { libc::dup(directory.as_raw_fd()) };
    if duplicate < 0 {
        return;
    }
    // SAFETY: duplicate is uniquely owned and valid; closed by closedir.
    let stream = unsafe { libc::fdopendir(duplicate) };
    if stream.is_null() {
        // SAFETY: fdopendir did not take ownership on failure.
        unsafe { libc::close(duplicate) };
        return;
    }
    loop {
        // SAFETY: stream remains valid until closedir.
        let entry = unsafe { libc::readdir(stream) };
        if entry.is_null() {
            break;
        }
        // SAFETY: d_name is NUL-terminated for this directory entry.
        let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) };
        let bytes = name.to_bytes();
        if bytes == b"." || bytes == b".." {
            continue;
        }
        let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
        // SAFETY: directory and name are valid; stat is writable storage.
        let result = unsafe {
            libc::fstatat(
                directory.as_raw_fd(),
                name.as_ptr(),
                stat.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        };
        if result != 0 {
            continue;
        }
        // SAFETY: fstatat initialized stat on success.
        let stat = unsafe { stat.assume_init() };
        if (stat.st_mode & libc::S_IFMT) == libc::S_IFDIR {
            // SAFETY: directory and name are valid; no-follow prevents traversal.
            let child = unsafe {
                libc::openat(
                    directory.as_raw_fd(),
                    name.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if child >= 0 {
                // SAFETY: child is uniquely owned after successful openat.
                let child = unsafe { OwnedFd::from_raw_fd(child) };
                remove_restore_staging_contents(&child);
            }
            // SAFETY: directory and name are valid; removal does not follow symlinks.
            unsafe { libc::unlinkat(directory.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR) };
        } else {
            // SAFETY: directory and name are valid; removal does not follow symlinks.
            unsafe { libc::unlinkat(directory.as_raw_fd(), name.as_ptr(), 0) };
        }
    }
    // SAFETY: fdopendir owns stream and its descriptor.
    unsafe { libc::closedir(stream) };
}

#[cfg(target_os = "linux")]
fn backup_outcome_from_error(repository: PathBuf, error: anyhow::Error) -> Result<BackupOutcome> {
    let error = match error.downcast::<RepositoryPublicationError>() {
        Ok(publication) => {
            return Ok(BackupOutcome::RepositoryPublishedButNotDurable {
                repository,
                error: into_io_error(publication.source),
            });
        }
        Err(error) => error,
    };
    let error = match error.downcast::<RepositoryBootstrapPublicationError>() {
        Ok(publication) => {
            return Ok(BackupOutcome::RepositoryPublishedButNotDurable {
                repository,
                error: into_io_error(publication.source),
            });
        }
        Err(error) => error,
    };

    match error.downcast::<CommitPublicationError>() {
        Ok(publication) if publication.kind == CommitFailureKind::CommitDurabilityUnknown => {
            let info = publication
                .info
                .ok_or_else(|| anyhow!("commit publication metadata is unavailable"))?;

            Ok(BackupOutcome::CommitPublicationUnknown {
                info,
                fsync_error: into_io_error(publication.source),
                revalidation_error: publication.revalidation_error.ok_or_else(|| {
                    anyhow!("commit publication was unknown without a revalidation error")
                })?,
            })
        }
        Ok(publication) if publication.kind == CommitFailureKind::CommitPublishedButNotDurable => {
            let info = publication
                .info
                .ok_or_else(|| anyhow!("commit publication metadata is unavailable"))?;

            Ok(BackupOutcome::CommitPublishedButNotDurable {
                info,
                error: into_io_error(publication.source),
            })
        }
        Ok(publication) => Err(publication.source),
        Err(error) => Err(error),
    }
}

/// Preserves a concrete I/O error for the RFC outcome contract. Internal
/// publication errors may add context, but the public durability outcome must
/// retain the original error kind and OS error whenever the source was I/O.
fn into_io_error(error: anyhow::Error) -> std::io::Error {
    match error.downcast::<std::io::Error>() {
        Ok(error) => error,
        Err(error) => std::io::Error::other(error),
    }
}

fn sync_outcome(outcome: BackupOutcome) -> Result<CreateBackupOutcome> {
    match outcome {
        BackupOutcome::Committed(info) => Ok(CreateBackupOutcome::Committed(info)),
        BackupOutcome::RepositoryPublishedButNotDurable { repository, error } => {
            Ok(CreateBackupOutcome::RepositoryPublishedButNotDurable { repository, error })
        }
        BackupOutcome::CommitPublishedButNotDurable { info, error } => {
            Ok(CreateBackupOutcome::CommitPublishedButNotDurable { info, error })
        }
        BackupOutcome::CommitPublicationUnknown {
            info,
            fsync_error,
            revalidation_error,
        } => Ok(CreateBackupOutcome::CommitPublicationUnknown {
            info,
            fsync_error,
            revalidation_error,
        }),
        BackupOutcome::CancelledBeforeCommit | BackupOutcome::CommittedAfterCancellation(_) => {
            Err(anyhow!("cancellation is not valid for synchronous backup"))
        }
    }
}

#[cfg(target_os = "linux")]
fn ensure_backup_without_engine_owner_can_use_generic_path(
    pitr_mode: crate::pitr::manifest::PitrMode,
) -> Result<()> {
    ensure!(
        pitr_mode != crate::pitr::manifest::PitrMode::Enabled,
        "enabled PITR backup boundary capture requires the retained KvEngine owner"
    );

    Ok(())
}

#[cfg(target_os = "linux")]
impl crate::lsm_storage::KvEngine {
    #[allow(dead_code)]
    pub(crate) fn create_pitr_base_backup(
        &self,
        options: BackupOptions,
        pitr_base: crate::pitr::base::PitrBaseMetadata,
    ) -> Result<BackupInfo> {
        let _lifecycle_guard = self.inner.lifecycle.admit_write()?;

        self.create_pitr_base_backup_admitted(options, pitr_base, None, None, None)
    }

    /// Publishes a PITR base while the caller holds lifecycle admission.
    #[allow(dead_code)]
    pub(crate) fn create_pitr_base_backup_admitted(
        &self,
        options: BackupOptions,
        pitr_base: crate::pitr::base::PitrBaseMetadata,
        cancelled: Option<&AtomicBool>,
        decision: Option<&Mutex<bool>>,
        decision_token: Option<u64>,
    ) -> Result<BackupInfo> {
        self.inner.create_backup_inner_with_cancellation(
            options,
            cancelled,
            decision,
            decision_token,
            Some(pitr_base),
        )
    }

    #[allow(dead_code)]
    pub(crate) fn create_pitr_base_backup_from_capture(
        &self,
        options: BackupOptions,
        capture: &crate::pitr::base::PitrBaseCaptureCoordinator,
    ) -> Result<BackupInfo> {
        let metadata = capture
            .metadata()
            .cloned()
            .ok_or_else(|| anyhow!("PITR base capture has no published metadata"))?;

        self.create_pitr_base_backup(options, metadata)
    }

    #[deprecated(note = "use create_backup")]
    pub fn create_backup_info(&self, options: BackupOptions) -> Result<BackupInfo> {
        if let Some(info) = self.create_pitr_base_for_backup(&options)? {
            return Ok(info);
        }
        let _lifecycle_guard = self.inner.lifecycle.admit_write()?;

        self.inner.create_backup_inner(options)
    }

    /// Eagerly dispatches a backup task onto the engine's blocking executor.
    ///
    /// The caller must be inside a Tokio runtime. Dropping or cancelling the
    /// returned task requests cancellation; a worker that has already passed
    /// the commit decision may still publish a backup.
    pub fn create_backup_task(&self, options: BackupOptions) -> Result<BackupTask> {
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|error| anyhow!("backup task requires a Tokio runtime: {error}"))?;
        let guard = self.inner.lifecycle.admit_write()?;
        let inner = self.inner.clone();
        let repository = options.repository.clone();
        let control = Arc::new(BackupTaskControl {
            cancelled: AtomicBool::new(false),
            commit_decided: Mutex::new(false),
            #[cfg(test)]
            barrier_token: commit_decision_test_hook::next_token(),
        });
        let task_control = Arc::clone(&control);
        let handle = runtime.spawn(async move {
            if task_control.cancelled.load(Ordering::Acquire) {
                drop(guard);
                return Ok(BackupOutcome::CancelledBeforeCommit);
            }
            let worker_inner = inner.clone();
            let worker_control = Arc::clone(&task_control);
            let result = inner
                .blocking
                .run_result_cancelable(&task_control.cancelled, move || {
                    let _guard = guard;
                    let engine = worker_inner
                        .weak_engine
                        .get()
                        .and_then(std::sync::Weak::upgrade);
                    if let Some(engine) = engine {
                        if let Some(info) = engine.create_pitr_base_for_backup_admitted(
                            &options,
                            Some(&worker_control.cancelled),
                            Some(&worker_control.commit_decided),
                            #[cfg(test)]
                            Some(worker_control.barrier_token),
                            #[cfg(not(test))]
                            None,
                        )? {
                            return Ok(info);
                        }
                    } else {
                        ensure_backup_without_engine_owner_can_use_generic_path(
                            worker_inner.pitr_state.lock().mode,
                        )?;
                    }

                    worker_inner.create_backup_inner_with_cancellation(
                        options,
                        Some(&worker_control.cancelled),
                        Some(&worker_control.commit_decided),
                        #[cfg(test)]
                        Some(worker_control.barrier_token),
                        #[cfg(not(test))]
                        None,
                        None,
                    )
                })
                .await;
            match result {
                Ok(None) => Ok(BackupOutcome::CancelledBeforeCommit),
                Ok(Some(info)) if task_control.cancelled.load(Ordering::Acquire) => {
                    Ok(BackupOutcome::CommittedAfterCancellation(info))
                }
                Ok(Some(info)) => Ok(BackupOutcome::Committed(info)),
                Err(error)
                    if task_control.cancelled.load(Ordering::Acquire)
                        && !*task_control.commit_decided.lock()
                        // Cleanup failures add context to the cancellation;
                        // callers must receive those errors and retry cleanup.
                        && error.chain().count() == 1
                        && error.to_string().contains("cancelled") =>
                {
                    Ok(BackupOutcome::CancelledBeforeCommit)
                }
                Err(error) => backup_outcome_from_error(repository, error),
            }
        });

        Ok(BackupTask {
            handle: Some(handle),
            ready: None,
            control,
        })
    }

    pub fn create_backup(&self, options: BackupOptions) -> Result<CreateBackupOutcome> {
        sync_outcome(self.create_backup_with_outcome(options)?)
    }

    pub fn create_backup_with_outcome(&self, options: BackupOptions) -> Result<BackupOutcome> {
        let repository = options.repository.clone();
        match self.create_pitr_base_for_backup(&options) {
            Ok(Some(info)) => return Ok(BackupOutcome::Committed(info)),
            Ok(None) => {}
            Err(error) => return backup_outcome_from_error(repository.clone(), error),
        }
        let _guard = self.inner.lifecycle.admit_write()?;

        match self.inner.create_backup_inner(options) {
            Ok(info) => Ok(BackupOutcome::Committed(info)),
            Err(error) => backup_outcome_from_error(repository, error),
        }
    }

    /// RFC 022-named typed synchronous backup entry point.
    pub fn create_backup_outcome(&self, options: BackupOptions) -> Result<CreateBackupOutcome> {
        self.create_backup(options)
    }

    pub fn create_backup_async(&self, options: BackupOptions) -> BackupTask {
        match self.create_backup_task(options) {
            Ok(task) => task,
            Err(error) => BackupTask::ready(error),
        }
    }

    #[deprecated(note = "use create_backup_async")]
    pub async fn create_backup_async_info(&self, options: BackupOptions) -> Result<BackupInfo> {
        let lifecycle_guard = self.inner.lifecycle.admit_write()?;
        let inner = self.inner.clone();

        self.inner
            .blocking
            .run_result(move || {
                let _lifecycle_guard = lifecycle_guard;
                let engine = inner.weak_engine.get().and_then(std::sync::Weak::upgrade);
                if let Some(engine) = engine {
                    if let Some(info) =
                        engine.create_pitr_base_for_backup_admitted(&options, None, None, None)?
                    {
                        return Ok(info);
                    }
                } else {
                    ensure_backup_without_engine_owner_can_use_generic_path(
                        inner.pitr_state.lock().mode,
                    )?;
                }

                inner.create_backup_inner(options)
            })
            .await
    }

    pub async fn create_backup_async_with_outcome(
        &self,
        options: BackupOptions,
    ) -> Result<BackupOutcome> {
        let guard = self.inner.lifecycle.admit_write()?;
        let inner = self.inner.clone();
        let repository = options.repository.clone();

        self.inner
            .blocking
            .run_result(move || {
                let _guard = guard;
                let engine = inner.weak_engine.get().and_then(std::sync::Weak::upgrade);
                if let Some(engine) = engine {
                    match engine.create_pitr_base_for_backup_admitted(&options, None, None, None) {
                        Ok(Some(info)) => return Ok(BackupOutcome::Committed(info)),
                        Ok(None) => {}
                        Err(error) => {
                            return backup_outcome_from_error(repository.clone(), error);
                        }
                    }
                } else {
                    ensure_backup_without_engine_owner_can_use_generic_path(
                        inner.pitr_state.lock().mode,
                    )?;
                }

                match inner.create_backup_inner(options) {
                    Ok(info) => Ok(BackupOutcome::Committed(info)),
                    Err(error) => backup_outcome_from_error(repository, error),
                }
            })
            .await
    }

    /// RFC 022-named typed asynchronous backup entry point.
    pub async fn create_backup_async_outcome(
        &self,
        options: BackupOptions,
    ) -> Result<CreateBackupOutcome> {
        self.create_backup_async_with_outcome(options)
            .await
            .and_then(sync_outcome)
    }
}

impl crate::lsm_storage::LsmStorageInner {
    fn create_backup_inner(&self, options: BackupOptions) -> Result<BackupInfo> {
        self.create_backup_inner_with_cancellation(options, None, None, None, None)
    }

    fn create_backup_inner_with_cancellation(
        &self,
        options: BackupOptions,
        cancelled: Option<&AtomicBool>,
        decision: Option<&Mutex<bool>>,
        decision_token: Option<u64>,
        mut pitr_base: Option<crate::pitr::base::PitrBaseMetadata>,
    ) -> Result<BackupInfo> {
        self.ensure_manifest_v7()?;
        if let Some(base) = pitr_base.as_ref() {
            base.validate()?;
            let state = self.pitr_state.lock().clone();
            ensure!(
                state.mode == crate::pitr::manifest::PitrMode::Enabled,
                "PITR base publication requires an enabled engine state"
            );
            ensure!(
                state.repository_id == Some(base.repository_id)
                    && state.timeline_id == Some(base.timeline_id)
                    && state.archive_epoch_id == Some(base.archive_epoch_id),
                "PITR base metadata identity does not match the engine state"
            );
            ensure!(
                state.wal_lane_count == base.lane_count(),
                "PITR base lane count does not match the engine state"
            );
            ensure!(
                base.boundary_segment_id < state.next_segment_id,
                "PITR base boundary is beyond the engine publication frontier"
            );
            if let Some(anchor) = state.predecessor_anchor {
                ensure!(
                    base.boundary_anchor == anchor,
                    "PITR base boundary anchor does not match the engine state"
                );
            }
            if base.lane_count() >= 2 {
                for (&lane_id, &lb) in &base.lane_boundaries {
                    ensure!(
                        lb.boundary_segment_id < state.next_segment_id,
                        "PITR base lane {lane_id} boundary is beyond the engine publication frontier"
                    );
                    ensure!(
                        state.lane_predecessor_anchors.get(&lane_id).copied()
                            == Some(lb.boundary_anchor),
                        "PITR base lane {lane_id} boundary anchor does not match the engine state"
                    );
                }
            }
            if let Some(included) = base.included_commit_ts {
                // The epoch's `last_commit_anchor` only advances on seal
                // transitions, so commits that are not indexed in the current
                // epoch (legacy, disabled-period, or WAL-disabled writes)
                // legitimately sit above it - that is exactly the
                // `ObservedBoundary` case in RFC 023 section 8. The bound that
                // actually matters is the live publication frontier.
                let frontier = self
                    .mvcc
                    .as_ref()
                    .ok_or_else(|| anyhow!("PITR base publication requires MVCC"))?
                    .latest_commit_ts();
                ensure!(
                    included <= frontier,
                    "PITR base commit high-water is beyond the engine publication frontier"
                );
            }
            let value_separation_enabled = self
                .options
                .value_separation
                .as_ref()
                .is_some_and(|options| options.enabled);
            let expected_compatibility = crate::pitr::base::pitr_base_compatibility_digest(
                self.options.serializable,
                value_separation_enabled,
            );
            ensure!(
                base.compatibility_digest == expected_compatibility,
                "PITR base compatibility does not match the engine"
            );
        }
        let capture = match pitr_base.as_ref() {
            Some(base) => self.prepare_pitr_base_checkpoint_capture(base)?,
            None => self.prepare_checkpoint_capture()?,
        };
        let BackupOptions {
            repository: repository_path,
            use_hard_links,
        } = options;
        let parent = repository_path.parent().unwrap_or_else(|| Path::new("."));
        let name = repository_path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| anyhow!("backup repository path must have a UTF-8 basename"))?;
        let parent_fd = open_directory_no_follow(parent)?;
        let mut repository = match BackupRepository::open_at(&parent_fd, name) {
            Ok(repository) => repository,
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
            {
                match bootstrap_repository(&parent_fd, name) {
                    Ok(()) => BackupRepository::open_at(&parent_fd, name)?,
                    Err(error)
                        if error.downcast_ref::<std::io::Error>().is_some_and(|error| {
                            error.kind() == std::io::ErrorKind::AlreadyExists
                        }) =>
                    {
                        BackupRepository::open_at(&parent_fd, name)?
                    }
                    Err(error) => return Err(error),
                }
            }
            Err(error) => return Err(error),
        };
        if let Some(base) = pitr_base.as_ref() {
            ensure!(
                base.repository_id == repository.ensure_pitr_repository_identity()?,
                "PITR base repository identity does not match the backup repository"
            );
        }
        let (objects, new_object_bytes, _, new_objects) =
            repository.publish_capture_objects(self, &capture, use_hard_links, cancelled)?;
        let snapshot = serde_json::to_vec(&capture.snapshot_record)?;
        let value_separation_enabled = self
            .options
            .value_separation
            .as_ref()
            .is_some_and(|options| options.enabled);
        let compatibility = RestoreCompatibility {
            manifest_format_version: crate::manifest::MANIFEST_FORMAT_VERSION,
            value_separation_enabled,
            vlog_format_version: value_separation_enabled
                .then_some(crate::vlog::VLOG_FORMAT_VERSION),
            ttl_records_present: capture.has_ttl_entries,
            serializable_at_capture: self.options.serializable,
        };
        if let Some(base) = &mut pitr_base {
            base.compatibility_digest = pitr_compatibility_digest(&compatibility);
            base.validate()?;
        }
        let id = repository.create_backup_with_objects(
            &snapshot,
            &snapshot,
            &objects,
            new_object_bytes,
            Some(compatibility),
            pitr_base,
            &new_objects,
            cancelled,
            decision,
            decision_token,
        )?;

        repository
            .list_info()?
            .into_iter()
            .find(|info| info.backup_id == id)
            .ok_or_else(|| anyhow!("committed backup is missing from catalog"))
    }
}

#[cfg(target_os = "linux")]
fn cleanup_staging_backup(root: &OwnedFd, staging: &str) -> Result<()> {
    let backups = openat_no_follow(root, "backups", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
    let backup = openat_no_follow(&backups, staging, libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
    let mut first_error = None;
    for name in ["BACKUP_METADATA", "ENGINE_MANIFEST"] {
        let name = CString::new(name).unwrap();
        // SAFETY: backup is a trusted descriptor and name is fixed.
        let result = unsafe { libc::unlinkat(backup.as_raw_fd(), name.as_ptr(), 0) };
        if result != 0 && std::io::Error::last_os_error().kind() != std::io::ErrorKind::NotFound {
            first_error.get_or_insert(anyhow!("failed to remove staged metadata"));
        }
    }
    let name = CString::new(staging).unwrap();
    // SAFETY: backups is trusted and staging is a generated basename.
    let result = unsafe { libc::unlinkat(backups.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR) };

    if result != 0 && std::io::Error::last_os_error().kind() != std::io::ErrorKind::NotFound {
        first_error.get_or_insert(anyhow!("failed to remove staging directory"));
    }
    if let Err(error) = fsync_fd(&backups) {
        first_error.get_or_insert(error);
    }

    first_error.map_or(Ok(()), Err)
}

#[cfg(target_os = "linux")]
fn remove_backup_directory(backups: &OwnedFd, id: u64) -> Result<()> {
    let backup = match openat_no_follow(
        backups,
        &id.to_string(),
        libc::O_RDONLY | libc::O_DIRECTORY,
        0,
    ) {
        Ok(fd) => fd,
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
        {
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    for name in ["BACKUP_METADATA", "ENGINE_MANIFEST"] {
        let name = CString::new(name)?;
        // SAFETY: backup is trusted and names are fixed metadata files.
        let result = unsafe { libc::unlinkat(backup.as_raw_fd(), name.as_ptr(), 0) };
        if result != 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::NotFound {
                return Err(error.into());
            }
        }
    }
    let name = CString::new(id.to_string())?;
    // SAFETY: backups is trusted and the ID-derived name is a basename.
    let result = unsafe { libc::unlinkat(backups.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR) };

    if result != 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::NotFound {
            return Err(error.into());
        }
    }

    Ok(())
}

#[cfg(target_os = "linux")]
fn remove_uncommitted_backup_orphans(
    backups: &OwnedFd,
    committed_backup_ids: &[u64],
) -> Result<()> {
    let path = PathBuf::from(format!("/proc/self/fd/{}", backups.as_raw_fd()));
    let mut removed = false;

    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        let Ok(id) = name.parse::<u64>() else {
            continue;
        };
        if !committed_backup_ids.contains(&id) {
            remove_backup_directory(backups, id)?;
            removed = true;
        }
    }
    if removed {
        fsync_fd(backups)?;
    }

    Ok(())
}

#[cfg(target_os = "linux")]
struct StagingCleanup<'a> {
    root: &'a OwnedFd,
    name: String,
}

#[cfg(target_os = "linux")]
impl StagingCleanup<'_> {
    fn disarm(&mut self) {
        self.name.clear();
    }
}

#[cfg(target_os = "linux")]
impl Drop for StagingCleanup<'_> {
    fn drop(&mut self) {
        if !self.name.is_empty()
            && let Err(error) = cleanup_staging_backup(self.root, &self.name)
        {
            log::warn!("failed to clean staged backup during drop: {error}");
        }
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn ensure_regular_file(fd: std::os::fd::RawFd) -> Result<()> {
    let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: fd is valid and stat points to writable storage of the expected type.
    let result = unsafe { libc::fstat(fd, stat.as_mut_ptr()) };
    ensure!(
        result == 0,
        "failed to stat backup metadata: {}",
        std::io::Error::last_os_error()
    );
    // SAFETY: fstat initialized stat on success.
    let stat = unsafe { stat.assume_init() };
    ensure!(
        (stat.st_mode & libc::S_IFMT) == libc::S_IFREG,
        "backup metadata must be a regular file"
    );

    Ok(())
}

fn validate_backup_objects(envelope: &BackupMetadata) -> Result<()> {
    if let Some(pitr_base) = &envelope.pitr_base {
        ensure!(
            envelope.version >= 4,
            "PITR base metadata requires a v4 backup envelope"
        );
        pitr_base.validate()?;
    }
    if envelope.version < 4 {
        ensure!(
            envelope.compatibility.is_none(),
            "legacy backup envelope must not contain restore compatibility"
        );
    }
    if envelope.version >= 4 {
        let compatibility = envelope
            .compatibility
            .as_ref()
            .ok_or_else(|| anyhow!("v4 backup envelope is missing restore compatibility"))?;
        ensure!(
            (3..=crate::manifest::MANIFEST_FORMAT_VERSION)
                .contains(&compatibility.manifest_format_version),
            "unsupported backup manifest format version"
        );
        ensure!(
            compatibility.vlog_format_version
                == compatibility
                    .value_separation_enabled
                    .then_some(crate::vlog::VLOG_FORMAT_VERSION),
            "invalid backup vLog compatibility metadata"
        );
        if let Some(base) = &envelope.pitr_base {
            ensure!(
                base.compatibility_digest == pitr_compatibility_digest(compatibility),
                "PITR base compatibility digest mismatch"
            );
        }
    }
    if envelope.version < 2 {
        ensure!(
            envelope.objects.is_none(),
            "v1 backup envelope must not contain an object map"
        );
        return Ok(());
    }
    let objects = envelope
        .objects
        .as_ref()
        .ok_or_else(|| anyhow!("v2 backup envelope is missing object map"))?;
    if envelope.version >= 4
        && objects
            .iter()
            .any(|object| object.kind == RepositoryObjectKind::Vlog)
    {
        ensure!(
            envelope
                .compatibility
                .as_ref()
                .is_some_and(|compatibility| compatibility.value_separation_enabled),
            "backup contains vLog objects but compatibility disables value separation"
        );
    }
    let mut names = HashSet::new();
    let mut identities = HashSet::new();
    let mut previous_name: Option<&str> = None;

    for object in objects {
        ensure!(
            !object.source_path.is_empty() && !object.source_path.starts_with('/'),
            "invalid backup source path"
        );
        ensure!(
            !object
                .source_path
                .split('/')
                .any(|part| part.is_empty() || part == "." || part == ".."),
            "invalid backup source path"
        );
        ensure!(
            object.object_name
                == derived_object_name(object.kind, object.file_id, object.file_checksum),
            "backup object name is not derived from identity"
        );
        ensure!(
            previous_name.is_none_or(|previous| previous < object.object_name.as_str()),
            "backup objects are not in canonical order"
        );
        ensure!(
            names.insert(object.object_name.clone()),
            "duplicate backup object name"
        );
        ensure!(
            identities.insert((object.kind, object.file_id)),
            "duplicate backup object identity"
        );
        ensure!(
            object.file_size <= MAX_REPOSITORY_OBJECT_BYTES,
            "backup object exceeds size limit"
        );
        previous_name = Some(&object.object_name);
    }

    Ok(())
}

fn validate_restore_options(
    envelope: &BackupMetadata,
    options: &crate::lsm_storage::LsmStorageOptions,
) -> Result<()> {
    let value_separation_enabled = options
        .value_separation
        .as_ref()
        .is_some_and(|options| options.enabled);
    let Some(compatibility) = &envelope.compatibility else {
        let has_vlog_objects = envelope
            .objects
            .as_deref()
            .unwrap_or_default()
            .iter()
            .any(|object| object.kind == RepositoryObjectKind::Vlog);
        ensure!(
            !has_vlog_objects || value_separation_enabled,
            "legacy restore with vLog objects requires value separation"
        );
        return Ok(());
    };
    ensure!(
        (3..=crate::manifest::MANIFEST_FORMAT_VERSION)
            .contains(&compatibility.manifest_format_version),
        "restore manifest format is incompatible"
    );
    ensure!(
        compatibility.value_separation_enabled == value_separation_enabled,
        "restore value-separation setting is incompatible"
    );
    ensure!(
        compatibility.vlog_format_version
            == value_separation_enabled.then_some(crate::vlog::VLOG_FORMAT_VERSION),
        "restore vLog format is incompatible"
    );

    Ok(())
}

fn validate_restore_snapshot_objects(envelope: &BackupMetadata, snapshot: &[u8]) -> Result<()> {
    let record: crate::manifest::ManifestRecord =
        serde_json::from_slice(snapshot).context("invalid restore manifest snapshot")?;
    let crate::manifest::ManifestRecord::Snapshot {
        immutable_file_metadata,
        format_version,
        ..
    } = record
    else {
        bail!("restore manifest must be a snapshot record");
    };
    ensure!(
        (3..=crate::manifest::MANIFEST_FORMAT_VERSION).contains(&format_version),
        "restore manifest snapshot format is unsupported"
    );
    if let Some(compatibility) = &envelope.compatibility {
        ensure!(
            compatibility.manifest_format_version == format_version,
            "backup compatibility does not match manifest snapshot format"
        );
    }
    let objects = envelope
        .objects
        .as_ref()
        .ok_or_else(|| anyhow!("restore requires a backup object map"))?;
    let expected: HashSet<_> = objects
        .iter()
        .map(|object| {
            (
                match object.kind {
                    RepositoryObjectKind::Sst => crate::manifest::ImmutableFileKind::Sst,
                    RepositoryObjectKind::Vlog => crate::manifest::ImmutableFileKind::Vlog,
                },
                object.file_id,
                object.file_size,
                object.file_checksum,
            )
        })
        .collect();
    let actual: HashSet<_> = immutable_file_metadata
        .iter()
        .map(|metadata| {
            (
                metadata.kind,
                metadata.file_id,
                metadata.file_size,
                metadata.file_checksum,
            )
        })
        .collect();
    ensure!(
        expected.len() == objects.len(),
        "restore backup object map contains duplicate identities"
    );
    ensure!(
        actual.len() == immutable_file_metadata.len(),
        "restore manifest contains duplicate immutable object identities"
    );
    ensure!(
        expected.len() == actual.len() && expected == actual,
        "restore manifest object identities do not match backup"
    );

    Ok(())
}

#[cfg(target_os = "linux")]
fn validate_backup_objects_on_disk(root: &OwnedFd, envelope: &BackupMetadata) -> Result<()> {
    let Some(objects) = envelope.objects.as_ref() else {
        return Ok(());
    };
    let files = openat_no_follow(root, "objects", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;

    for object in objects {
        let file = File::from(openat_no_follow(
            &files,
            &object.object_name,
            libc::O_RDONLY,
            0,
        )?);
        ensure_regular_file(file.as_raw_fd())?;
        ensure!(
            file.metadata()?.len() == object.file_size,
            "repository object size mismatch"
        );
        let mut file = file;
        let mut hasher = Sha256::new();
        let mut buffer = [0_u8; 64 * 1024];
        loop {
            let read = file.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
        }
        let checksum: [u8; 32] = hasher.finalize().into();
        ensure!(
            checksum == object.file_checksum,
            "repository object checksum mismatch"
        );
    }

    Ok(())
}

#[cfg(target_os = "linux")]
fn validate_backup_object_metadata_on_disk(
    root: &OwnedFd,
    envelope: &BackupMetadata,
) -> Result<()> {
    let Some(objects) = envelope.objects.as_ref() else {
        return Ok(());
    };
    let files = openat_no_follow(root, "objects", libc::O_RDONLY | libc::O_DIRECTORY, 0)?;

    for object in objects {
        let file = File::from(openat_no_follow(
            &files,
            &object.object_name,
            libc::O_RDONLY,
            0,
        )?);
        ensure_regular_file(file.as_raw_fd())?;
        ensure!(
            file.metadata()?.len() == object.file_size,
            "repository object size mismatch"
        );
    }

    Ok(())
}

#[cfg(target_os = "linux")]
fn read_backup_metadata(backup: &OwnedFd, name: &str) -> Result<Vec<u8>> {
    let fd = openat_no_follow(backup, name, libc::O_RDONLY, 0)?;
    ensure_regular_file(fd.as_raw_fd())?;
    let mut bytes = Vec::new();
    File::from(fd)
        .take((MAX_BACKUP_METADATA_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() <= MAX_BACKUP_METADATA_BYTES,
        "backup metadata {name} exceeds limit"
    );

    Ok(bytes)
}

fn record_sequence(record: &BackupCatalogRecord) -> u64 {
    match record {
        BackupCatalogRecord::BackupIdHighWatermark { sequence, .. }
        | BackupCatalogRecord::PrepareBackup { sequence, .. }
        | BackupCatalogRecord::CommitBackup { sequence, .. }
        | BackupCatalogRecord::RetainBackups { sequence, .. }
        | BackupCatalogRecord::CatalogSnapshot { sequence, .. } => *sequence,
    }
}

#[cfg(target_os = "linux")]
fn catalog_backup_snapshot(
    backups: &OwnedFd,
    committed: &CommittedBackup,
) -> Result<CatalogBackupSnapshot> {
    let backup = openat_no_follow(
        backups,
        &committed.backup_id.to_string(),
        libc::O_RDONLY | libc::O_DIRECTORY,
        0,
    )?;
    let backup_bytes = read_backup_metadata(&backup, "BACKUP_METADATA")?;
    let envelope: BackupMetadata = serde_json::from_slice(&backup_bytes)?;
    let snapshot = read_backup_metadata(&backup, "ENGINE_MANIFEST")?;
    let objects = envelope.objects.as_deref().unwrap_or_default();
    let logical_bytes = objects.iter().try_fold(0_u64, |total, object| {
        total
            .checked_add(object.file_size)
            .ok_or_else(|| anyhow!("backup logical byte count overflow"))
    })?;

    Ok(CatalogBackupSnapshot {
        backup_id: committed.backup_id,
        parent_backup_id: committed.parent_backup_id,
        backup_metadata_checksum: committed.backup_metadata_checksum,
        engine_manifest_len: Some(snapshot.len() as u64),
        engine_manifest_checksum: Some(Sha256::digest(&snapshot).into()),
        created_at_secs: Some(envelope.created_at_secs),
        logical_bytes: Some(logical_bytes),
        new_object_bytes: Some(envelope.new_object_bytes),
        file_count: Some(objects.len() as u64),
    })
}
pub(crate) struct CatalogFrames {
    pub(crate) frames: Vec<CatalogFrame>,
    pub(crate) last_complete_offset: u64,
    pub(crate) torn_tail: bool,
}

pub(crate) struct CatalogFrame {
    pub(crate) record: BackupCatalogRecord,
    /// Exact validated bytes from the catalog, used for CommitBackup/PrepareBackup binding.
    pub(crate) payload: Vec<u8>,
    pub(crate) start_offset: u64,
}

pub(crate) struct CatalogReplay {
    pub(crate) committed_backup_ids: Vec<u64>,
    pub(crate) committed_backups: Vec<CommittedBackup>,
    pub(crate) backup_id_high_watermark: u64,
    pub(crate) retained_offset: u64,
    pub(crate) last_sequence: u64,
    pub(crate) abandoned_backup_id: Option<u64>,
}

fn pitr_repository_view_digest(
    pitr_catalog_digest: [u8; 32],
    backup_catalog: &CatalogReplay,
) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"TOYKV-PITR-REPOSITORY-VIEW-V1");
    digest.update(pitr_catalog_digest);
    digest.update(backup_catalog.last_sequence.to_be_bytes());
    digest.update(backup_catalog.backup_id_high_watermark.to_be_bytes());

    for backup in &backup_catalog.committed_backups {
        digest.update(backup.backup_id.to_be_bytes());
        digest.update(backup.backup_metadata_checksum);
    }

    digest.finalize().into()
}

/// Build the backup-specific captured file view without extending the
/// checkpoint lock's critical section with hashing I/O.
impl crate::lsm_storage::LsmStorageInner {
    pub(crate) fn prepare_checkpoint_capture(
        &self,
    ) -> Result<crate::checkpoint::CheckpointCapture<'_>> {
        self.hash_checkpoint_capture(self.capture_checkpoint_state()?)
    }

    fn prepare_pitr_base_checkpoint_capture(
        &self,
        base: &crate::pitr::base::PitrBaseMetadata,
    ) -> Result<crate::checkpoint::CheckpointCapture<'_>> {
        let mut capture = self.capture_checkpoint_state_after_pitr_boundary(base)?;
        // A PITR base backup contains the flushed state at its boundary, not
        // the source engine's empty Active WAL successor or repository. Keep
        // the base metadata in BACKUP_METADATA, but make the restored engine
        // manifest self-contained just like a standalone checkpoint.
        if let crate::manifest::ManifestRecord::Snapshot { pitr_state, .. } =
            &mut capture.snapshot_record
        {
            *pitr_state = Some(crate::pitr::manifest::PitrState::default());
        }

        self.hash_checkpoint_capture(capture)
    }

    fn hash_checkpoint_capture<'a>(
        &'a self,
        mut capture: crate::checkpoint::CheckpointCapture<'a>,
    ) -> Result<crate::checkpoint::CheckpointCapture<'a>> {
        let metadata = self.hash_immutable_file_metadata(&capture.sst_ids, &capture.vlog_ids)?;
        if let crate::manifest::ManifestRecord::Snapshot {
            immutable_file_metadata,
            ..
        } = &mut capture.snapshot_record
        {
            *immutable_file_metadata = metadata.clone();
        }
        capture.immutable_file_metadata = metadata;

        Ok(capture)
    }
}

pub(crate) struct CommittedBackup {
    pub(crate) backup_id: u64,
    pub(crate) parent_backup_id: Option<u64>,
    pub(crate) backup_metadata_checksum: [u8; 32],
    pub(crate) snapshot_metadata: Option<CatalogBackupSnapshot>,
}

#[cfg(target_os = "linux")]
pub(crate) struct RepositoryLock {
    _fd: OwnedFd,
}

#[cfg(target_os = "linux")]
impl RepositoryLock {
    fn duplicate(&self) -> Result<Self> {
        Ok(Self {
            _fd: self._fd.try_clone()?,
        })
    }

    pub(crate) fn acquire(parent: &OwnedFd, exclusive: bool) -> Result<Self> {
        let fd = openat_no_follow(parent, "LOCK", libc::O_RDWR, 0)?;
        ensure_regular_file(fd.as_raw_fd())?;
        let operation = if exclusive {
            libc::LOCK_EX
        } else {
            libc::LOCK_SH
        };
        let result = loop {
            // SAFETY: fd is a valid open descriptor and flock does not retain
            // any borrowed pointers.
            let result = unsafe { libc::flock(fd.as_raw_fd(), operation) };
            if result == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
                break result;
            }
        };
        ensure!(result == 0, "failed to acquire backup repository lock");

        Ok(Self { _fd: fd })
    }

    fn unlock(&self) -> Result<()> {
        // SAFETY: the descriptor remains open and owned by this lock.
        let result = unsafe { libc::flock(self._fd.as_raw_fd(), libc::LOCK_UN) };
        ensure!(result == 0, "failed to release backup repository lock");

        Ok(())
    }

    fn reacquire(&self) -> Result<()> {
        let result = loop {
            // SAFETY: the descriptor remains valid for the lifetime of self.
            let result = unsafe { libc::flock(self._fd.as_raw_fd(), libc::LOCK_EX) };
            if result == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
                break result;
            }
        };
        ensure!(result == 0, "failed to reacquire backup repository lock");

        Ok(())
    }
}

#[cfg(target_os = "linux")]
struct RepositoryRelockGuard<'a> {
    lock: &'a RepositoryLock,
    usable: &'a AtomicBool,
    armed: bool,
}

#[cfg(target_os = "linux")]
struct UnwindInvalidationGuard<'a> {
    usable: &'a AtomicBool,
    armed: bool,
}

#[cfg(target_os = "linux")]
impl<'a> UnwindInvalidationGuard<'a> {
    fn new(usable: &'a AtomicBool) -> Self {
        Self {
            usable,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

#[cfg(target_os = "linux")]
impl Drop for UnwindInvalidationGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.usable.store(false, Ordering::Release);
        }
    }
}

#[cfg(target_os = "linux")]
impl<'a> RepositoryRelockGuard<'a> {
    fn new(lock: &'a RepositoryLock, usable: &'a AtomicBool) -> Self {
        Self {
            lock,
            usable,
            armed: true,
        }
    }

    fn reacquire(mut self) -> Result<()> {
        let result = self.lock.reacquire();
        self.armed = false;

        if result.is_err() {
            self.usable.store(false, Ordering::Release);
        }

        result
    }
}

#[cfg(target_os = "linux")]
impl Drop for RepositoryRelockGuard<'_> {
    fn drop(&mut self) {
        if self.armed && self.lock.reacquire().is_err() {
            self.usable.store(false, Ordering::Release);
        }
    }
}

/// Open a repository directory without permitting a symlink at the final
/// component. Callers keep the descriptor and use `openat_no_follow` for all
/// children, so a later path replacement cannot redirect the operation.
#[cfg(target_os = "linux")]
pub(crate) fn open_directory_no_follow(path: &std::path::Path) -> Result<OwnedFd> {
    let start = if path.is_absolute() { "/" } else { "." };
    let start = CString::new(start).unwrap();
    // SAFETY: start is a static NUL-terminated path and the successful fd is
    // immediately transferred to OwnedFd.
    let fd = unsafe {
        libc::open(
            start.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    ensure!(
        fd >= 0,
        "failed to open trusted repository path root: {}",
        std::io::Error::last_os_error()
    );
    // SAFETY: `fd` is valid after the successful `open` above and ownership is
    // transferred exactly once into `OwnedFd`.
    let mut current = unsafe { OwnedFd::from_raw_fd(fd) };

    for component in path.components() {
        let std::path::Component::Normal(component) = component else {
            ensure!(
                matches!(
                    component,
                    std::path::Component::RootDir | std::path::Component::CurDir
                ),
                "repository path must not contain .. components"
            );
            continue;
        };
        let name = CString::new(component.as_bytes())?;
        // SAFETY: current is a live directory descriptor and name is a raw
        // Unix component encoded as a NUL-terminated C string.
        let fd = unsafe {
            libc::openat(
                current.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(std::io::Error::last_os_error())
                .context("failed to open no-follow repository path component");
        }
        // SAFETY: `fd` is valid after the successful openat above.
        current = unsafe { OwnedFd::from_raw_fd(fd) };
    }

    Ok(current)
}

#[cfg(target_os = "linux")]
fn read_repository_identity(root: &OwnedFd, name: &str) -> Result<Option<[u8; 16]>> {
    let name = CString::new(name)?;
    // SAFETY: root is a live directory descriptor and name is NUL-terminated.
    let fd = unsafe {
        libc::openat(
            root.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK,
            0,
        )
    };
    if fd < 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() == std::io::ErrorKind::NotFound {
            return Ok(None);
        }
        return Err(error).context("failed to open repository identity");
    }
    // SAFETY: fd is owned after successful openat.
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    ensure_regular_file(fd.as_raw_fd())?;
    let mut bytes = Vec::new();
    File::from(fd).take(17).read_to_end(&mut bytes)?;
    ensure!(bytes.len() == 16, "repository identity has invalid length");
    let identity: [u8; 16] = bytes.try_into().unwrap();
    ensure!(identity != [0; 16], "repository identity is empty");

    Ok(Some(identity))
}

#[cfg(target_os = "linux")]
fn install_repository_identity(root: &OwnedFd) -> Result<()> {
    let source = CString::new(REPOSITORY_ID_TEMP_FILE)?;
    let target = CString::new(REPOSITORY_ID_FILE)?;
    // SAFETY: root is a live directory descriptor and both names are fixed basenames.
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            root.as_raw_fd(),
            source.as_ptr(),
            root.as_raw_fd(),
            target.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };

    if result != 0 {
        return Err(std::io::Error::last_os_error())
            .context("failed to install repository identity");
    }

    fsync_fd(root)
}

#[cfg(target_os = "linux")]
fn cleanup_repository_identity_temp(root: &OwnedFd) -> Result<()> {
    let name = CString::new(REPOSITORY_ID_TEMP_FILE)?;
    // SAFETY: root is a live directory descriptor and name is a fixed basename.
    let result = unsafe { libc::unlinkat(root.as_raw_fd(), name.as_ptr(), 0) };

    if result != 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::NotFound {
            return Err(error).context("failed to remove repository identity temporary file");
        }
        return Ok(());
    }

    fsync_fd(root)
}

#[cfg(target_os = "linux")]
pub(crate) fn openat_no_follow(
    parent: &OwnedFd,
    name: &str,
    flags: i32,
    mode: u32,
) -> Result<OwnedFd> {
    ensure!(
        !name.is_empty() && name != "." && name != ".." && !name.contains('/'),
        "repository component must be a single basename"
    );
    let name =
        CString::new(name).map_err(|_| anyhow!("repository component contains an interior NUL"))?;
    // SAFETY: parent is a live directory descriptor and name is NUL-terminated.
    let fd = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            name.as_ptr(),
            flags | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK,
            mode,
        )
    };

    if fd < 0 {
        return Err(std::io::Error::last_os_error())
            .context("failed to open repository component without following symlinks");
    }

    // SAFETY: fd is valid because openat returned non-negative.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

#[cfg(target_os = "linux")]
pub(crate) fn mkdirat_no_follow(parent: &OwnedFd, name: &str, mode: u32) -> Result<OwnedFd> {
    ensure!(
        !name.is_empty() && name != "." && name != ".." && !name.contains('/'),
        "repository component must be a single basename"
    );
    let name =
        CString::new(name).map_err(|_| anyhow!("repository component contains an interior NUL"))?;
    // SAFETY: parent is a live directory descriptor and name is NUL-terminated.
    let result = unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), mode) };

    if result != 0 {
        let error = std::io::Error::last_os_error();
        ensure!(
            error.kind() == std::io::ErrorKind::AlreadyExists,
            "failed to create repository directory: {error}"
        );
    }

    openat_no_follow(
        parent,
        name.to_str().unwrap(),
        libc::O_RDONLY | libc::O_DIRECTORY,
        0,
    )
}

#[cfg(target_os = "linux")]
pub(crate) fn fsync_fd(fd: &OwnedFd) -> Result<()> {
    // SAFETY: fd is a valid descriptor owned by the caller.
    let result = loop {
        // SAFETY: fd remains a live descriptor for the duration of this fsync call.
        let result = unsafe { libc::fsync(fd.as_raw_fd()) };
        if result == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            break result;
        }
    };

    if result != 0 {
        return Err(std::io::Error::last_os_error().into());
    }

    Ok(())
}

#[cfg(target_os = "linux")]
pub(crate) fn copy_immutable_object(
    source_dir: &OwnedFd,
    source_name: &str,
    target_dir: &OwnedFd,
    target_name: &str,
    expected_size: u64,
    expected_checksum: [u8; 32],
) -> Result<(u64, [u8; 32])> {
    let source = File::from(openat_no_follow(
        source_dir,
        source_name,
        libc::O_RDONLY,
        0,
    )?);

    copy_immutable_object_from_file(
        source,
        target_dir,
        target_name,
        expected_size,
        expected_checksum,
    )
}

#[cfg(target_os = "linux")]
fn copy_immutable_object_from_file(
    source: File,
    target_dir: &OwnedFd,
    target_name: &str,
    expected_size: u64,
    expected_checksum: [u8; 32],
) -> Result<(u64, [u8; 32])> {
    ensure!(
        !target_name.is_empty()
            && target_name != "."
            && target_name != ".."
            && !target_name.contains('/'),
        "repository object name must be a single basename"
    );
    ensure_regular_file(source.as_raw_fd())?;
    let source_size = source.metadata()?.len();
    let temp_name = format!(
        ".{target_name}.tmp-{}-{}",
        std::process::id(),
        OBJECT_TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    );
    let mut target = File::from(openat_no_follow(
        target_dir,
        &temp_name,
        libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
        0o600,
    )?);
    let mut cleanup = TempObjectCleanup {
        directory: target_dir,
        name: temp_name.clone(),
    };
    let mut source = source;
    let mut hasher = Sha256::new();
    let mut bytes = 0_u64;
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = source.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        let next_bytes = bytes
            .checked_add(read as u64)
            .ok_or_else(|| anyhow!("immutable object size overflow"))?;
        ensure!(
            next_bytes <= MAX_REPOSITORY_OBJECT_BYTES,
            "repository object exceeds size limit"
        );
        target.write_all(&buffer[..read])?;
        hasher.update(&buffer[..read]);
        bytes = next_bytes;
    }
    target.sync_all()?;
    ensure!(
        bytes == source_size,
        "immutable source changed while copying"
    );
    ensure!(
        bytes == expected_size,
        "copied object size does not match captured identity"
    );
    let copied_checksum: [u8; 32] = hasher.clone().finalize().into();
    ensure!(
        copied_checksum == expected_checksum,
        "immutable source checksum mismatch"
    );
    let from = CString::new(temp_name)?;
    let to = CString::new(target_name)?;
    // SAFETY: both descriptors are trusted directories and names are single
    // components; no-replace prevents overwriting a prior immutable object.
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            target_dir.as_raw_fd(),
            from.as_ptr(),
            target_dir.as_raw_fd(),
            to.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    ensure!(
        result == 0,
        "failed to publish repository object: {}",
        std::io::Error::last_os_error()
    );
    if let Err(error) = fsync_fd(target_dir) {
        let final_name = CString::new(target_name)?;
        // SAFETY: target_dir is trusted, target_name is validated, and this
        // entry was created by the immediately preceding no-replace rename.
        unsafe {
            libc::unlinkat(target_dir.as_raw_fd(), final_name.as_ptr(), 0);
        }
        let _ = fsync_fd(target_dir);
        return Err(error);
    }
    cleanup.disarm();

    Ok((bytes, hasher.finalize().into()))
}

#[cfg(target_os = "linux")]
pub(crate) fn reuse_matching_object(
    target_dir: &OwnedFd,
    target_name: &str,
    expected_size: u64,
    expected_checksum: [u8; 32],
) -> Result<bool> {
    ensure!(
        expected_size <= MAX_REPOSITORY_OBJECT_BYTES,
        "repository object exceeds size limit"
    );
    let file = File::from(openat_no_follow(
        target_dir,
        target_name,
        libc::O_RDONLY,
        0,
    )?);
    ensure_regular_file(file.as_raw_fd())?;
    ensure!(
        file.metadata()?.len() == expected_size,
        "repository object size mismatch"
    );
    let mut file = file;
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    ensure!(
        hasher.finalize().as_slice() == expected_checksum,
        "repository object checksum mismatch"
    );
    fsync_fd(target_dir)?;

    Ok(true)
}

#[cfg(target_os = "linux")]
pub(crate) fn copy_or_reuse_object(
    source_dir: &OwnedFd,
    source_name: &str,
    target_dir: &OwnedFd,
    target_name: &str,
    expected_size: u64,
    expected_checksum: [u8; 32],
    use_hard_links: bool,
) -> Result<bool> {
    match reuse_matching_object(target_dir, target_name, expected_size, expected_checksum) {
        Ok(reused) => Ok(reused),
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
        {
            if use_hard_links {
                match hard_link_immutable_object(
                    source_dir,
                    source_name,
                    target_dir,
                    target_name,
                    expected_size,
                    expected_checksum,
                ) {
                    Ok(()) => return Ok(false),
                    Err(error)
                        if error.downcast_ref::<std::io::Error>().is_some_and(|error| {
                            matches!(
                                error.raw_os_error(),
                                Some(
                                    libc::EXDEV
                                        | libc::EPERM
                                        | libc::EACCES
                                        | libc::EINVAL
                                        | libc::ENOTSUP,
                                )
                            )
                        }) => {}
                    Err(error) => return Err(error),
                }
            }
            let (size, checksum) = copy_immutable_object(
                source_dir,
                source_name,
                target_dir,
                target_name,
                expected_size,
                expected_checksum,
            )?;
            ensure!(
                size == expected_size && checksum == expected_checksum,
                "copied repository object identity mismatch"
            );

            Ok(false)
        }
        Err(error) => Err(error),
    }
}

#[cfg(target_os = "linux")]
fn hard_link_immutable_object(
    source_dir: &OwnedFd,
    source_name: &str,
    target_dir: &OwnedFd,
    target_name: &str,
    expected_size: u64,
    expected_checksum: [u8; 32],
) -> Result<()> {
    let source_path = CString::new(source_name)?;
    // SAFETY: source_dir is trusted and source_name is a validated basename.
    let link_fd = unsafe {
        libc::openat(
            source_dir.as_raw_fd(),
            source_path.as_ptr(),
            libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            0,
        )
    };
    if link_fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: link_fd was returned by openat and is uniquely owned here.
    let link_fd = unsafe { OwnedFd::from_raw_fd(link_fd) };
    ensure_regular_file(link_fd.as_raw_fd())?;
    let proc_path = format!("/proc/self/fd/{}", link_fd.as_raw_fd());
    let source = File::open(proc_path)?;
    ensure!(
        source.metadata()?.len() == expected_size,
        "immutable source size mismatch"
    );
    let mut source_for_hash = source;
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = source_for_hash.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    let checksum: [u8; 32] = hasher.finalize().into();
    ensure!(
        checksum == expected_checksum,
        "immutable source checksum mismatch"
    );
    ensure!(
        expected_size <= MAX_REPOSITORY_OBJECT_BYTES,
        "repository object exceeds size limit"
    );
    let temp_name = format!(
        ".{target_name}.tmp-{}-{}",
        std::process::id(),
        OBJECT_TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    );
    let temp_c = CString::new(temp_name.as_str())?;
    let empty_source = CString::new("")?;
    // SAFETY: both descriptors are trusted directories and names are validated basenames.
    let result = unsafe {
        libc::linkat(
            link_fd.as_raw_fd(),
            empty_source.as_ptr(),
            target_dir.as_raw_fd(),
            temp_c.as_ptr(),
            libc::AT_EMPTY_PATH,
        )
    };
    if result != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let mut cleanup = TempObjectCleanup {
        directory: target_dir,
        name: temp_name.clone(),
    };
    let linked = File::from(openat_no_follow(target_dir, &temp_name, libc::O_RDONLY, 0)?);
    ensure_regular_file(linked.as_raw_fd())?;
    ensure!(
        linked.metadata()?.len() == expected_size,
        "hard-linked object size mismatch"
    );
    let from = CString::new(temp_name)?;
    let to = CString::new(target_name)?;
    // SAFETY: trusted directory descriptors and validated names; no-replace avoids overwrite.
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            target_dir.as_raw_fd(),
            from.as_ptr(),
            target_dir.as_raw_fd(),
            to.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    ensure!(
        result == 0,
        "failed to publish hard-linked object: {}",
        std::io::Error::last_os_error()
    );
    if let Err(error) = fsync_fd(target_dir) {
        let final_name = CString::new(target_name)?;
        // SAFETY: target_dir is trusted and target_name is validated; this
        // entry was created by the immediately preceding no-replace rename.
        unsafe {
            libc::unlinkat(target_dir.as_raw_fd(), final_name.as_ptr(), 0);
        }
        let _ = fsync_fd(target_dir);
        return Err(error);
    }
    cleanup.disarm();

    Ok(())
}

#[cfg(target_os = "linux")]
struct TempObjectCleanup<'a> {
    directory: &'a OwnedFd,
    name: String,
}

#[cfg(target_os = "linux")]
impl TempObjectCleanup<'_> {
    fn disarm(&mut self) {
        self.name.clear();
    }
}

#[cfg(target_os = "linux")]
impl Drop for TempObjectCleanup<'_> {
    fn drop(&mut self) {
        if self.name.is_empty() {
            return;
        }

        if let Ok(name) = CString::new(self.name.as_str()) {
            // SAFETY: directory is trusted and name is the exact generated
            // temporary basename.
            unsafe {
                libc::unlinkat(self.directory.as_raw_fd(), name.as_ptr(), 0);
            }
            let _ = fsync_fd(self.directory);
        }
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn bootstrap_repository(parent: &OwnedFd, name: &str) -> Result<()> {
    ensure!(
        !name.is_empty() && name != "." && name != ".." && !name.contains('/'),
        "repository name must be a basename"
    );
    let init_name = format!(".{name}.incremental-backup.init.lock");
    let init_fd = openat_no_follow(parent, &init_name, libc::O_RDWR | libc::O_CREAT, 0o600)?;
    ensure_regular_file(init_fd.as_raw_fd())?;
    let lock_result = loop {
        // SAFETY: init_fd is a valid regular-file descriptor.
        let result = unsafe { libc::flock(init_fd.as_raw_fd(), libc::LOCK_EX) };
        if result == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            break result;
        }
    };
    ensure!(
        lock_result == 0,
        "failed to acquire backup initialization lock: {}",
        std::io::Error::last_os_error()
    );
    fsync_fd(&init_fd)?;
    fsync_fd(parent)?;
    let attempt = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let staging = format!(
        ".{name}.incremental-backup-{}-{attempt}.staging",
        std::process::id()
    );
    let staging_fd = mkdirat_exclusive(parent, &staging, 0o700)?;
    let mut cleanup = BootstrapStagingCleanup {
        parent,
        name: staging.clone(),
    };
    let files_fd = mkdirat_no_follow(&staging_fd, "objects", 0o700)?;
    let backups_fd = mkdirat_no_follow(&staging_fd, "backups", 0o700)?;
    fsync_fd(&files_fd)?;
    fsync_fd(&backups_fd)?;
    let lock = openat_no_follow(
        &staging_fd,
        "LOCK",
        libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
        0o600,
    )?;
    fsync_fd(&lock)?;
    let catalog = openat_no_follow(
        &staging_fd,
        "BACKUP_CATALOG_LOG",
        libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
        0o600,
    )?;
    fsync_fd(&catalog)?;
    let mut repository_id = [0; 16];
    OsRng
        .try_fill_bytes(&mut repository_id)
        .map_err(|error| anyhow!("repository identity entropy unavailable: {error}"))?;
    ensure!(repository_id != [0; 16], "repository identity is empty");
    let identity = openat_no_follow(
        &staging_fd,
        REPOSITORY_ID_FILE,
        libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
        0o600,
    )?;
    let mut identity = File::from(identity);
    identity.write_all(&repository_id)?;
    identity.sync_all()?;
    fsync_fd(&staging_fd)?;
    let source = CString::new(staging.as_str())?;
    let target = CString::new(name)?;
    // SAFETY: both descriptors are valid directories and both names are
    // validated single path components.
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            parent.as_raw_fd(),
            source.as_ptr(),
            parent.as_raw_fd(),
            target.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if result != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    cleanup.disarm();

    fsync_fd(parent)
        .map_err(|source| anyhow::Error::new(RepositoryBootstrapPublicationError { source }))
}

#[cfg(target_os = "linux")]
struct BootstrapStagingCleanup<'a> {
    parent: &'a OwnedFd,
    name: String,
}

#[cfg(target_os = "linux")]
impl BootstrapStagingCleanup<'_> {
    fn disarm(&mut self) {
        self.name.clear();
    }
}

#[cfg(target_os = "linux")]
impl Drop for BootstrapStagingCleanup<'_> {
    fn drop(&mut self) {
        if self.name.is_empty() {
            return;
        }
        let Ok(staging) = openat_no_follow(
            self.parent,
            &self.name,
            libc::O_RDONLY | libc::O_DIRECTORY,
            0,
        ) else {
            return;
        };
        for name in ["LOCK", "BACKUP_CATALOG_LOG", REPOSITORY_ID_FILE] {
            let name = CString::new(name).unwrap();
            // SAFETY: staging is an open directory descriptor and name is a live C string.
            unsafe {
                libc::unlinkat(staging.as_raw_fd(), name.as_ptr(), 0);
            }
        }
        for name in ["objects", "backups"] {
            let name = CString::new(name).unwrap();
            // SAFETY: staging is an open directory descriptor and name is a live C string.
            unsafe {
                libc::unlinkat(staging.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR);
            }
        }
        let name = CString::new(self.name.as_str()).unwrap();

        // SAFETY: parent is an open directory descriptor and name is a live C string.
        unsafe {
            libc::unlinkat(self.parent.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR);
        }
    }
}

#[cfg(target_os = "linux")]
fn mkdirat_exclusive(parent: &OwnedFd, name: &str, mode: u32) -> Result<OwnedFd> {
    let name = CString::new(name)?;
    // SAFETY: parent is a valid directory descriptor and name is NUL-terminated.
    let result = unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), mode) };

    if result != 0 {
        return Err(std::io::Error::last_os_error().into());
    }

    openat_no_follow(
        parent,
        name.to_str()?,
        libc::O_RDONLY | libc::O_DIRECTORY,
        0,
    )
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireRecord {
    version: u8,
    record: BackupCatalogRecord,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum BackupCatalogRecord {
    BackupIdHighWatermark {
        sequence: u64,
        backup_id: u64,
    },
    PrepareBackup {
        sequence: u64,
        backup_id: u64,
        parent_backup_id: Option<u64>,
        backup_metadata_checksum: [u8; 32],
    },
    CommitBackup {
        sequence: u64,
        backup_id: u64,
        prepare_sequence: u64,
        prepare_digest: [u8; 32],
    },
    RetainBackups {
        sequence: u64,
        retained_backup_ids: Vec<u64>,
    },
    CatalogSnapshot {
        sequence: u64,
        #[serde(default, skip_serializing_if = "is_zero_digest")]
        base_catalog_digest: [u8; 32],
        backup_id_high_watermark: u64,
        committed_backups: Vec<CatalogBackupSnapshot>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CatalogBackupSnapshot {
    pub(crate) backup_id: u64,
    pub(crate) parent_backup_id: Option<u64>,
    pub(crate) backup_metadata_checksum: [u8; 32],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) engine_manifest_len: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) engine_manifest_checksum: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) created_at_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) logical_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) new_object_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) file_count: Option<u64>,
}

pub(crate) fn append_catalog_record(
    file: &mut impl Write,
    record: &BackupCatalogRecord,
) -> Result<()> {
    let payload = encode_catalog_payload(record)?;
    ensure!(
        payload.len() <= MAX_CATALOG_FRAME_BYTES,
        "backup catalog record exceeds frame limit"
    );
    let length =
        u32::try_from(payload.len()).map_err(|_| anyhow!("backup catalog record too large"))?;
    let checksum = crc32(&payload);
    let mut header = [0_u8; CATALOG_FRAME_HEADER_BYTES];
    header[..4].copy_from_slice(&length.to_le_bytes());
    header[4..8].copy_from_slice(&checksum.to_le_bytes());
    let header_checksum = crc32(&header[..8]);
    header[8..].copy_from_slice(&header_checksum.to_le_bytes());
    file.write_all(&header)?;
    file.write_all(&payload)?;

    Ok(())
}

fn encode_catalog_payload(record: &BackupCatalogRecord) -> Result<Vec<u8>> {
    serde_json::to_vec(&WireRecord {
        version: CATALOG_FORMAT_VERSION,
        record: record.clone(),
    })
    .context("failed to encode backup catalog record")
}

pub(crate) fn prepare_payload_digest(payload: &[u8]) -> [u8; 32] {
    Sha256::digest(payload).into()
}

/// Reads bounded, valid complete frames. A torn tail retains the exact byte
/// offset to which a lock-holding recovery path may truncate.
pub(crate) fn read_catalog_records(mut file: impl Read) -> Result<CatalogFrames> {
    let mut bytes = Vec::new();
    file.by_ref()
        .take((MAX_CATALOG_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() <= MAX_CATALOG_BYTES,
        "backup catalog exceeds size limit"
    );
    let mut frames = Vec::new();
    let mut offset = 0usize;

    while offset < bytes.len() {
        if bytes.len() - offset < CATALOG_FRAME_HEADER_BYTES {
            return Ok(CatalogFrames {
                frames,
                last_complete_offset: offset as u64,
                torn_tail: true,
            });
        }
        let header = &bytes[offset..offset + CATALOG_FRAME_HEADER_BYTES];
        ensure!(
            crc32(&header[..8]) == u32::from_le_bytes(header[8..].try_into().unwrap()),
            "backup catalog frame header checksum mismatch"
        );
        let length = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        ensure!(
            length <= MAX_CATALOG_FRAME_BYTES,
            "backup catalog frame exceeds limit"
        );
        ensure!(
            frames.len() < MAX_CATALOG_RECORDS,
            "backup catalog has too many records"
        );
        let expected_checksum = u32::from_le_bytes(header[4..8].try_into().unwrap());
        let end = offset
            .checked_add(CATALOG_FRAME_HEADER_BYTES + length)
            .ok_or_else(|| anyhow!("backup catalog frame overflow"))?;
        if end > bytes.len() {
            return Ok(CatalogFrames {
                frames,
                last_complete_offset: offset as u64,
                torn_tail: true,
            });
        }
        let payload = &bytes[offset + CATALOG_FRAME_HEADER_BYTES..end];
        ensure!(
            crc32(payload) == expected_checksum,
            "backup catalog frame checksum mismatch"
        );
        let wire: WireRecord =
            serde_json::from_slice(payload).context("invalid backup catalog record")?;
        ensure!(
            wire.version == CATALOG_FORMAT_VERSION,
            "unsupported backup catalog format version"
        );
        ensure!(
            payload == encode_catalog_payload(&wire.record)?,
            "backup catalog record is not canonically encoded"
        );
        frames.push(CatalogFrame {
            record: wire.record,
            payload: payload.to_vec(),
            start_offset: offset as u64,
        });
        offset = end;
    }

    Ok(CatalogFrames {
        frames,
        last_complete_offset: offset as u64,
        torn_tail: false,
    })
}

pub(crate) fn replay_catalog(frames: &CatalogFrames) -> Result<CatalogReplay> {
    let mut backup_id_high_watermark = 0_u64;
    let mut committed_backup_ids = Vec::new();
    let mut committed_backups = Vec::new();
    let mut seen_ids = HashSet::new();
    let mut pending: Option<(&CatalogFrame, Option<&CatalogFrame>)> = None;
    let mut previous_sequence = 0_u64;

    for (index, frame) in frames.frames.iter().enumerate() {
        let sequence = match &frame.record {
            BackupCatalogRecord::BackupIdHighWatermark { sequence, .. }
            | BackupCatalogRecord::PrepareBackup { sequence, .. }
            | BackupCatalogRecord::CommitBackup { sequence, .. }
            | BackupCatalogRecord::RetainBackups { sequence, .. }
            | BackupCatalogRecord::CatalogSnapshot { sequence, .. } => sequence,
        };
        let expected_sequence = if index == 0 {
            match &frame.record {
                BackupCatalogRecord::CatalogSnapshot { .. } => *sequence,
                _ => 1,
            }
        } else {
            previous_sequence
                .checked_add(1)
                .ok_or_else(|| anyhow!("backup catalog sequence space is exhausted"))?
        };
        ensure!(
            *sequence == expected_sequence,
            "backup catalog sequence is not strictly monotonic"
        );
        previous_sequence = *sequence;
        match &frame.record {
            BackupCatalogRecord::BackupIdHighWatermark { backup_id, .. } => {
                ensure!(
                    !matches!(pending, Some((_, Some(_)))),
                    "backup catalog transaction is incomplete"
                );
                let next_id = backup_id_high_watermark
                    .checked_add(1)
                    .ok_or_else(|| anyhow!("backup catalog id space is exhausted"))?;
                ensure!(
                    *backup_id == next_id,
                    "backup catalog high-water allocation is invalid"
                );
                backup_id_high_watermark = *backup_id;
                pending = Some((frame, None));
            }
            BackupCatalogRecord::PrepareBackup {
                backup_id,
                parent_backup_id,
                ..
            } => {
                let Some((high_water, None)) = pending else {
                    bail!("backup PrepareBackup is not adjacent to BackupIdHighWatermark")
                };
                let BackupCatalogRecord::BackupIdHighWatermark {
                    backup_id: allocated_backup_id,
                    ..
                } = high_water.record
                else {
                    unreachable!()
                };
                ensure!(
                    *backup_id == allocated_backup_id,
                    "backup PrepareBackup id does not match BackupIdHighWatermark"
                );
                ensure!(
                    *parent_backup_id == committed_backup_ids.last().copied(),
                    "backup PrepareBackup parent is invalid"
                );
                pending = Some((high_water, Some(frame)));
            }
            BackupCatalogRecord::CommitBackup {
                backup_id,
                prepare_sequence,
                prepare_digest,
                ..
            } => {
                let Some((_, Some(prepare))) = pending else {
                    bail!("backup CommitBackup has no adjacent PrepareBackup")
                };
                let BackupCatalogRecord::PrepareBackup {
                    sequence,
                    backup_id: prepare_backup_id,
                    parent_backup_id,
                    backup_metadata_checksum,
                    ..
                } = prepare.record
                else {
                    unreachable!()
                };
                ensure!(
                    *backup_id == prepare_backup_id && *prepare_sequence == sequence,
                    "backup CommitBackup does not bind PrepareBackup"
                );
                ensure!(
                    *prepare_digest == prepare_payload_digest(&prepare.payload),
                    "backup CommitBackup digest mismatch"
                );
                ensure!(
                    seen_ids.insert(*backup_id),
                    "backup catalog reuses a backup id"
                );
                committed_backup_ids.push(*backup_id);
                committed_backups.push(CommittedBackup {
                    backup_id: *backup_id,
                    parent_backup_id,
                    backup_metadata_checksum,
                    snapshot_metadata: None,
                });
                pending = None;
            }
            BackupCatalogRecord::RetainBackups {
                retained_backup_ids,
                ..
            } => {
                ensure!(
                    !retained_backup_ids.is_empty(),
                    "backup retention set must not be empty"
                );
                let retained_set = retained_backup_ids.iter().copied().collect::<HashSet<_>>();
                let committed_set = committed_backup_ids.iter().copied().collect::<HashSet<_>>();
                let mut previous = None;
                for retained_id in retained_backup_ids {
                    ensure!(
                        previous.is_none_or(|previous| previous < *retained_id),
                        "backup retention IDs are not strictly ordered"
                    );
                    ensure!(
                        committed_set.contains(retained_id),
                        "backup retention references an uncommitted backup"
                    );
                    previous = Some(*retained_id);
                }
                ensure!(
                    pending.is_none(),
                    "backup retention interrupts a transaction"
                );
                committed_backup_ids.retain(|id| retained_set.contains(id));
                committed_backups.retain(|backup| retained_set.contains(&backup.backup_id));
            }
            BackupCatalogRecord::CatalogSnapshot {
                backup_id_high_watermark: snapshot_high_water,
                committed_backups: snapshot_backups,
                ..
            } => {
                ensure!(
                    index == 0 && *sequence > 0,
                    "backup catalog snapshot must be a nonzero replay base"
                );
                ensure!(
                    pending.is_none(),
                    "backup snapshot interrupts a transaction"
                );
                ensure!(
                    *snapshot_high_water >= backup_id_high_watermark,
                    "backup snapshot high-water regresses"
                );
                let mut previous_id = None;
                for backup in snapshot_backups {
                    ensure!(
                        backup.backup_id > 0,
                        "backup snapshot contains an invalid backup ID"
                    );
                    ensure!(
                        backup.backup_id <= *snapshot_high_water,
                        "backup snapshot backup exceeds high-water"
                    );
                    ensure!(
                        previous_id.is_none_or(|previous| previous < backup.backup_id),
                        "backup snapshot backups are not strictly ordered"
                    );
                    ensure!(
                        backup
                            .parent_backup_id
                            .is_none_or(|parent| parent < backup.backup_id),
                        "backup snapshot parent chain is invalid"
                    );
                    previous_id = Some(backup.backup_id);
                }
                backup_id_high_watermark = *snapshot_high_water;
                committed_backup_ids = snapshot_backups
                    .iter()
                    .map(|backup| backup.backup_id)
                    .collect();
                committed_backups = snapshot_backups
                    .iter()
                    .map(|backup| CommittedBackup {
                        backup_id: backup.backup_id,
                        parent_backup_id: backup.parent_backup_id,
                        backup_metadata_checksum: backup.backup_metadata_checksum,
                        snapshot_metadata: Some(backup.clone()),
                    })
                    .collect();
            }
        }
    }
    let abandoned_backup_id = pending
        .as_ref()
        .and_then(|(_, prepare)| prepare.as_ref())
        .and_then(|frame| match &frame.record {
            BackupCatalogRecord::PrepareBackup { backup_id, .. } => Some(backup_id),
            _ => None,
        })
        .copied();
    let (retained_offset, retained_sequence) = match pending {
        Some((high_water, Some(_))) => {
            let BackupCatalogRecord::BackupIdHighWatermark { sequence, .. } = high_water.record
            else {
                unreachable!()
            };
            (high_water.start_offset + frame_len(high_water)?, sequence)
        }
        _ => (frames.last_complete_offset, previous_sequence),
    };

    Ok(CatalogReplay {
        committed_backup_ids,
        committed_backups,
        backup_id_high_watermark,
        retained_offset,
        last_sequence: retained_sequence,
        abandoned_backup_id,
    })
}

#[cfg(target_os = "linux")]
fn remove_backup_orphan(backups: &OwnedFd, id: u64) -> Result<()> {
    let backup = match openat_no_follow(
        backups,
        &id.to_string(),
        libc::O_RDONLY | libc::O_DIRECTORY,
        0,
    ) {
        Ok(fd) => fd,
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
        {
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    for name in ["BACKUP_METADATA", "ENGINE_MANIFEST"] {
        let name = CString::new(name).unwrap();
        // SAFETY: descriptor and basename are validated, and unlinkat removes
        // only the named regular child.
        let result = unsafe { libc::unlinkat(backup.as_raw_fd(), name.as_ptr(), 0) };
        ensure!(
            result == 0 || std::io::Error::last_os_error().kind() == std::io::ErrorKind::NotFound,
            "failed to remove orphan metadata"
        );
    }
    let name = CString::new(id.to_string()).unwrap();
    // SAFETY: backups is a trusted directory descriptor and name is a basename.
    let result = unsafe { libc::unlinkat(backups.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR) };
    ensure!(
        result == 0 || std::io::Error::last_os_error().kind() == std::io::ErrorKind::NotFound,
        "failed to remove orphan backup"
    );

    Ok(())
}

fn frame_len(frame: &CatalogFrame) -> Result<u64> {
    Ok(u64::try_from(
        CATALOG_FRAME_HEADER_BYTES + frame.payload.len(),
    )?)
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut hasher = Hasher::new();
    hasher.update(bytes);

    hasher.finalize()
}

#[cfg(target_os = "linux")]
impl BackupRepository {
    /// Eagerly dispatches PITR verification to Tokio's blocking pool.
    ///
    /// Cancellation is pre-start only: `PitrTask::spawn` reads the request before
    /// entering the operation and never again, so a `cancel()` that arrives once
    /// verification is running does not stop it and does not turn its report into a
    /// partial one. `verify_pitr` takes no cancellation token, so nothing inside it
    /// can observe a request, and it holds `operation_lock` while it runs.
    pub fn verify_pitr_async(
        self: Arc<Self>,
        options: crate::pitr::api::VerifyPitrOptions,
    ) -> crate::pitr::api::PitrTask<crate::pitr::api::VerifyPitrReport> {
        crate::pitr::api::PitrTask::spawn(move || self.verify_pitr(options))
    }

    /// Eagerly dispatches PITR retention cleanup to Tokio's blocking pool.
    ///
    /// Cancellation is pre-start only: `PitrTask::spawn` reads the request before
    /// entering the operation and never again. A `cancel()` that arrives after the
    /// task starts cannot stop it, and in particular cannot stop it before its
    /// paired catalog transaction becomes durable - so the returned
    /// `PitrPurgeOutcome`, not the cancellation, is the report of what happened.
    /// `purge_pitr` takes no cancellation token; it serializes with the
    /// repository's other operations through `operation_lock`, and its outcome
    /// already reports cleanup that stopped part way.
    pub fn purge_pitr_async(
        self: Arc<Self>,
        policy: crate::pitr::api::PitrRetentionPolicy,
    ) -> crate::pitr::api::PitrTask<crate::pitr::api::PitrPurgeOutcome> {
        crate::pitr::api::PitrTask::spawn(move || self.purge_pitr(policy))
    }
}

#[cfg(target_os = "linux")]
fn check_pitr_cancellation(cancellation: Option<&std::sync::atomic::AtomicBool>) -> Result<()> {
    if cancellation.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire)) {
        anyhow::bail!("PITR restore cancelled before finalization")
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn backup_without_engine_owner_only_requires_boundary_for_enabled_pitr() {
        for mode in [
            crate::pitr::manifest::PitrMode::Disabled,
            crate::pitr::manifest::PitrMode::Enabling,
            crate::pitr::manifest::PitrMode::PublicationUncertain,
            crate::pitr::manifest::PitrMode::ReconciliationRequired,
        ] {
            assert!(
                ensure_backup_without_engine_owner_can_use_generic_path(mode).is_ok(),
                "mode {mode:?} should retain the generic backup path"
            );
        }

        let error = ensure_backup_without_engine_owner_can_use_generic_path(
            crate::pitr::manifest::PitrMode::Enabled,
        )
        .unwrap_err();
        assert!(error.to_string().contains("retained KvEngine owner"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn purge_hooks_arm_with_the_path_the_purge_root_reports() {
        let dir = tempfile::tempdir().unwrap();
        let repository = dir.path().join("repository");
        std::fs::create_dir(&repository).unwrap();
        let through_symlink = dir.path().join("through-symlink");
        std::os::unix::fs::symlink(&repository, &through_symlink).unwrap();
        let kernel_path = std::fs::canonicalize(&repository).unwrap();
        assert_ne!(
            kernel_path, through_symlink,
            "the setup must not be a no-op"
        );

        // Arm through the setters and read the slot back, so this pins what the
        // purge consumers actually compare against. Arming with the symlink path
        // would leave an entry that can never match, and the injection would go
        // missing at purge time without a word.
        set_pitr_purge_cleanup_failure(&through_symlink);
        set_pitr_purge_publication_failure(&through_symlink);
        assert_eq!(
            PITR_PURGE_CLEANUP_FAILURE.lock().unwrap().clone(),
            Some(kernel_path.clone())
        );
        assert_eq!(
            PITR_PURGE_PUBLICATION_FAILURE.lock().unwrap().clone(),
            Some(kernel_path)
        );

        // The slots are process-global; leave nothing for another test to match.
        PITR_PURGE_CLEANUP_FAILURE.lock().unwrap().take();
        PITR_PURGE_PUBLICATION_FAILURE.lock().unwrap().take();
    }

    fn committed(outcome: CreateBackupOutcome) -> BackupInfo {
        let CreateBackupOutcome::Committed(info) = outcome else {
            panic!("expected committed backup outcome");
        };

        info
    }

    fn committed_async(outcome: BackupOutcome) -> BackupInfo {
        let BackupOutcome::Committed(info) = outcome else {
            panic!("expected committed backup outcome");
        };

        info
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pitr_restore_cancellation_is_checked_between_replay_units() {
        let cancelled = std::sync::atomic::AtomicBool::new(true);
        let error = check_pitr_cancellation(Some(&cancelled)).unwrap_err();
        assert!(error.to_string().contains("cancelled"));
    }

    #[cfg(target_os = "linux")]
    static COMMIT_DECISION_TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

    #[cfg(target_os = "linux")]
    #[test]
    fn pitr_repository_identity_is_durable_and_stable() {
        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        let repository_path = dir.path().join("repository");
        let repository = BackupRepository::open(&repository_path).unwrap();
        let identity = repository.ensure_pitr_repository_identity().unwrap();
        assert_ne!(identity, [0; 16]);
        assert_eq!(
            std::fs::read(repository_path.join(REPOSITORY_ID_FILE)).unwrap(),
            identity
        );
        drop(repository);
        let reopened = BackupRepository::open(&repository_path).unwrap();
        assert_eq!(
            reopened.ensure_pitr_repository_identity().unwrap(),
            identity
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn backup_persists_pitr_base_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        let repository_path = dir.path().join("repository");
        let mut repository = BackupRepository::open(&repository_path).unwrap();
        let base = crate::pitr::base::PitrBaseMetadata {
            repository_id: repository.ensure_pitr_repository_identity().unwrap(),
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            included_commit_ts: None,
            boundary_segment_id: 1,
            boundary_anchor: crate::pitr::manifest::PersistedChainAnchor::Genesis {
                archive_epoch_id: [3; 16],
            },
            lane_boundaries: std::collections::BTreeMap::new(),
            base_recorded_at: crate::pitr::manifest::PersistedRecordedAt { secs: 1, nanos: 0 },
            time_anchor: crate::pitr::base::PitrBaseTimeAnchor::Observed {
                commit_ts: None,
                observed_at: crate::pitr::manifest::PersistedRecordedAt { secs: 1, nanos: 0 },
            },
            wal_replay_version: crate::pitr::base::PITR_BASE_WAL_REPLAY_VERSION,
            compatibility_digest: [4; 32],
        };
        let compatibility = RestoreCompatibility {
            manifest_format_version: crate::manifest::MANIFEST_FORMAT_VERSION,
            value_separation_enabled: false,
            vlog_format_version: None,
            ttl_records_present: false,
            serializable_at_capture: false,
        };
        let id = repository
            .create_backup_with_pitr_base(
                b"backup",
                b"snapshot",
                base.clone(),
                compatibility.clone(),
            )
            .unwrap();
        let bytes = std::fs::read(
            repository_path
                .join("backups")
                .join(id.to_string())
                .join("BACKUP_METADATA"),
        )
        .unwrap();
        let metadata: BackupMetadata = serde_json::from_slice(&bytes).unwrap();
        let mut expected_base = base;
        expected_base.compatibility_digest = pitr_compatibility_digest(&compatibility);
        assert_eq!(metadata.pitr_base, Some(expected_base));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pitr_base_intervals_include_v7_seal_recorded_time_bounds() {
        use crate::pitr::catalog::{PitrCatalogRecord, SegmentKey, SegmentMetadata};
        use crate::pitr::manifest::{ActiveBoundary, ImmutableBoundary};
        use crate::pitr::seal::{V7Seal, V7SealEntry};
        use crate::pitr::{ArchiveEpochId, ChainAnchor, RecordedAt, SegmentId, TimelineId};
        use crate::wal::v7::codec::WalV7Header;

        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        let repository_path = dir.path().join("repository");
        let mut repository = BackupRepository::open(&repository_path).unwrap();
        let repository_id = repository.ensure_pitr_repository_identity().unwrap();
        let timeline_id = TimelineId([2; 16]);
        let archive_epoch_id = ArchiveEpochId([3; 16]);
        let predecessor = ChainAnchor::Genesis { archive_epoch_id };
        let segment_id = SegmentId(1);
        let header = WalV7Header {
            timeline_id,
            archive_epoch_id,
            segment_id,
            predecessor,
            incarnation: [5; 16],
        };
        let wal_digest = [6; 32];
        let boundary = ImmutableBoundary {
            active: ActiveBoundary {
                timeline_id: timeline_id.0,
                archive_epoch_id: archive_epoch_id.0,
                segment_id: segment_id.0,
                incarnation: header.incarnation,
                wal_format: crate::pitr::manifest::PitrWalFormat::V7,
                ticket_end: 1,
                durable_end: 3 * 4096,
                last_commit_ts: 20,
                prefix_digest: [7; 32],
                wal_header_flags: 0,
                lane_id: 0,
                lane_count: 0,
            },
            sealed_end: 4 * 4096,
            terminal_frontier_digest: [8; 32],
            wal_digest,
        };
        let seal_bytes = V7Seal {
            header,
            boundary,
            entries: vec![V7SealEntry {
                ticket: 0,
                first_data_offset: 2 * 4096,
                commit_ts: 20,
                recorded_at: RecordedAt { secs: 10, nanos: 0 },
            }],
        }
        .encode()
        .unwrap();
        let seal_digest = Sha256::digest(&seal_bytes).into();
        let metadata = SegmentMetadata {
            key: SegmentKey {
                repository_id,
                timeline_id,
                archive_epoch_id,
                segment_id,
            },
            wal_format_version: crate::wal::format::WAL_FORMAT_VERSION_V7,
            seal_format_version: 2,
            immutable_boundary: Some(Box::new(boundary)),
            anchor: crate::pitr::SegmentAnchor {
                segment_id,
                wal_digest,
                seal_digest,
            },
            predecessor,
            first_commit_ts: Some(20),
            last_commit_ts: Some(20),
            batch_count: 1,
            logical_bytes: 100,
            wal_bytes: boundary.sealed_end,
            wal_digest,
            seal_digest,
            source_identity: [9; 32],
        };

        let base_recorded_at = crate::pitr::manifest::PersistedRecordedAt { secs: 1, nanos: 0 };
        let base = crate::pitr::base::PitrBaseMetadata {
            repository_id,
            timeline_id: timeline_id.0,
            archive_epoch_id: archive_epoch_id.0,
            included_commit_ts: None,
            boundary_segment_id: segment_id.0,
            boundary_anchor: crate::pitr::manifest::PersistedChainAnchor::Genesis {
                archive_epoch_id: archive_epoch_id.0,
            },
            lane_boundaries: std::collections::BTreeMap::new(),
            base_recorded_at,
            time_anchor: crate::pitr::base::PitrBaseTimeAnchor::Observed {
                commit_ts: None,
                observed_at: base_recorded_at,
            },
            wal_replay_version: crate::pitr::base::PITR_BASE_WAL_REPLAY_VERSION,
            compatibility_digest: [10; 32],
        };
        let compatibility = RestoreCompatibility {
            manifest_format_version: crate::manifest::MANIFEST_FORMAT_VERSION,
            value_separation_enabled: false,
            vlog_format_version: None,
            ttl_records_present: false,
            serializable_at_capture: false,
        };
        repository
            .create_backup_with_pitr_base(b"backup", b"snapshot", base, compatibility)
            .unwrap();

        let seal_name = crate::pitr::archive::archive_object_name(
            timeline_id,
            archive_epoch_id,
            segment_id,
            crate::pitr::archive::ArchiveObjectKind::Seal,
            seal_digest,
        );
        std::fs::create_dir(repository_path.join("wal")).unwrap();
        std::fs::write(repository_path.join("wal").join(&seal_name), &seal_bytes).unwrap();
        let catalog =
            crate::pitr::catalog::encode_catalog(&[PitrCatalogRecord::CommitSegment { metadata }])
                .unwrap();
        std::fs::write(repository_path.join("PITR_CATALOG_LOG"), catalog).unwrap();

        let intervals = repository
            .load_pitr_base_intervals(Some(crate::pitr::api::RecoverySelector {
                timeline_id: timeline_id.0,
                archive_epoch_id: Some(archive_epoch_id.0),
                base_backup_id: None,
            }))
            .unwrap();
        assert_eq!(intervals.len(), 1);
        assert_eq!(intervals[0].commit_bounds, Some(20..=20));
        assert_eq!(
            intervals[0].recorded_time_bounds,
            Some(
                std::time::UNIX_EPOCH + std::time::Duration::from_secs(1)
                    ..=std::time::UNIX_EPOCH + std::time::Duration::from_secs(10)
            )
        );

        // Keep codec validation valid so rejection proves that the catalog
        // digest is enforced, rather than just detecting a malformed seal.
        let mut altered_seal = V7Seal::decode(&seal_bytes, boundary.sealed_end).unwrap();
        altered_seal.entries[0].recorded_at.secs = 11;
        let altered_seal_bytes = altered_seal.encode().unwrap();
        assert_eq!(altered_seal_bytes.len(), seal_bytes.len());
        std::fs::write(
            repository_path.join("wal").join(seal_name),
            altered_seal_bytes,
        )
        .unwrap();
        let error = repository
            .load_pitr_base_intervals(Some(crate::pitr::api::RecoverySelector {
                timeline_id: timeline_id.0,
                archive_epoch_id: Some(archive_epoch_id.0),
                base_backup_id: None,
            }))
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("v7 archive seal digest mismatch")
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn engine_rejects_captured_pitr_base_from_unrelated_state() {
        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        let repository_id = BackupRepository::open(dir.path().join("repository"))
            .unwrap()
            .ensure_pitr_repository_identity()
            .unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let mut capture = crate::pitr::base::PitrBaseCaptureCoordinator::default();
        let state = crate::pitr::manifest::PitrState {
            mode: crate::pitr::manifest::PitrMode::Enabled,
            database_timeline_id: Some([2; 16]),
            repository_id: Some(repository_id),
            timeline_id: Some([2; 16]),
            archive_epoch_id: Some([3; 16]),
            config: Some(crate::pitr::manifest::PersistedPitrConfig {
                archive_interval_ms: 1000,
                max_segment_bytes: 4096,
                max_unarchived_bytes: 8192,
                max_source_spool_bytes: 16384,
            }),
            active_segment_id: Some(9),
            next_segment_id: 10,
            epoch_genesis_anchor: Some(crate::pitr::manifest::PersistedChainAnchor::Genesis {
                archive_epoch_id: [3; 16],
            }),
            predecessor_anchor: Some(crate::pitr::manifest::PersistedChainAnchor::Genesis {
                archive_epoch_id: [3; 16],
            }),
            ..Default::default()
        };
        capture.bind_manifest_state(state).unwrap();
        capture.stop_admission(9).unwrap();
        let metadata = crate::pitr::base::PitrBaseMetadata {
            repository_id,
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            included_commit_ts: None,
            boundary_segment_id: 9,
            boundary_anchor: crate::pitr::manifest::PersistedChainAnchor::Genesis {
                archive_epoch_id: [3; 16],
            },
            lane_boundaries: std::collections::BTreeMap::new(),
            base_recorded_at: crate::pitr::manifest::PersistedRecordedAt { secs: 1, nanos: 0 },
            time_anchor: crate::pitr::base::PitrBaseTimeAnchor::Observed {
                commit_ts: None,
                observed_at: crate::pitr::manifest::PersistedRecordedAt { secs: 1, nanos: 0 },
            },
            wal_replay_version: crate::pitr::base::PITR_BASE_WAL_REPLAY_VERSION,
            compatibility_digest: [6; 32],
        };
        capture.capture(metadata).unwrap();
        let error = engine
            .create_pitr_base_backup_from_capture(
                BackupOptions {
                    repository: dir.path().join("repository"),
                    use_hard_links: false,
                },
                &capture,
            )
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("PITR base publication requires an enabled engine state")
        );
        engine.close().unwrap();
        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert!(matches!(
            repository
                .restore_to(
                    crate::pitr::api::RecoveryTarget::Latest,
                    dir.path().join("no-point"),
                    crate::pitr::api::PitrRestoreOptions {
                        selector: crate::pitr::api::RecoverySelector {
                            timeline_id: [9; 16],
                            archive_epoch_id: None,
                            base_backup_id: None,
                        },
                        implementations: crate::pitr::api::ImplementationRegistry,
                        executor_threads: std::num::NonZeroUsize::new(1).unwrap(),
                        cache_capacity: 4096,
                        storage: crate::lsm_storage::LsmStorageOptions::default_for_test(),
                    },
                )
                .unwrap(),
            crate::pitr::api::RestoreToOutcome::NoRecoverablePoint
        ));
        assert!(!dir.path().join("no-point").exists());
        let restore = repository
            .restore_to(
                crate::pitr::api::RecoveryTarget::Latest,
                dir.path().join("restored"),
                crate::pitr::api::PitrRestoreOptions {
                    selector: crate::pitr::api::RecoverySelector {
                        timeline_id: [2; 16],
                        archive_epoch_id: Some([3; 16]),
                        base_backup_id: None,
                    },
                    implementations: crate::pitr::api::ImplementationRegistry,
                    executor_threads: std::num::NonZeroUsize::new(1).unwrap(),
                    cache_capacity: 4096,
                    storage: crate::lsm_storage::LsmStorageOptions::default_for_test(),
                },
            )
            .unwrap();
        // The rejected publication must not leave a recoverable base behind.
        assert!(matches!(
            restore,
            crate::pitr::api::RestoreToOutcome::NoRecoverablePoint
        ));
        assert!(!dir.path().join("restored").exists());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn engine_rejects_pitr_base_with_mismatched_repository_identity() {
        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        let repository = dir.path().join("repository");
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions {
                enable_wal: true,
                ..crate::lsm_storage::LsmStorageOptions::default_for_test()
            },
        )
        .unwrap();
        engine
            .enable_pitr(crate::pitr::api::PitrOptions {
                repository: repository.clone(),
                config: crate::pitr::api::PersistedPitrConfig {
                    archive_interval: std::time::Duration::from_secs(1),
                    max_segment_bytes: 16 * 1024,
                    max_unarchived_bytes: 16 * 1024,
                    max_source_spool_bytes: 2 * 1024 * 1024,
                },
                runtime: crate::pitr::api::PitrRuntimeOptions::default(),
            })
            .unwrap();
        // The engine is enabled here, so the only thing wrong with this capture is that its
        // repository identity belongs to a different repository than the engine's enabled state.
        let mut capture = crate::pitr::base::PitrBaseCaptureCoordinator::default();
        capture
            .bind_manifest_state(crate::pitr::manifest::PitrState {
                mode: crate::pitr::manifest::PitrMode::Enabled,
                database_timeline_id: Some([2; 16]),
                repository_id: Some([9; 16]),
                timeline_id: Some([2; 16]),
                archive_epoch_id: Some([3; 16]),
                config: Some(crate::pitr::manifest::PersistedPitrConfig {
                    archive_interval_ms: 1000,
                    max_segment_bytes: 16 * 1024,
                    max_unarchived_bytes: 16 * 1024,
                    max_source_spool_bytes: 2 * 1024 * 1024,
                }),
                active_segment_id: Some(9),
                next_segment_id: 10,
                epoch_genesis_anchor: Some(crate::pitr::manifest::PersistedChainAnchor::Genesis {
                    archive_epoch_id: [3; 16],
                }),
                predecessor_anchor: Some(crate::pitr::manifest::PersistedChainAnchor::Genesis {
                    archive_epoch_id: [3; 16],
                }),
                ..Default::default()
            })
            .unwrap();
        capture.stop_admission(9).unwrap();
        capture
            .capture(crate::pitr::base::PitrBaseMetadata {
                repository_id: [9; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                included_commit_ts: None,
                boundary_segment_id: 9,
                boundary_anchor: crate::pitr::manifest::PersistedChainAnchor::Genesis {
                    archive_epoch_id: [3; 16],
                },
                lane_boundaries: std::collections::BTreeMap::new(),
                base_recorded_at: crate::pitr::manifest::PersistedRecordedAt { secs: 1, nanos: 0 },
                time_anchor: crate::pitr::base::PitrBaseTimeAnchor::Observed {
                    commit_ts: None,
                    observed_at: crate::pitr::manifest::PersistedRecordedAt { secs: 1, nanos: 0 },
                },
                wal_replay_version: crate::pitr::base::PITR_BASE_WAL_REPLAY_VERSION,
                compatibility_digest: [6; 32],
            })
            .unwrap();
        let error = engine
            .create_pitr_base_backup_from_capture(
                BackupOptions {
                    repository: repository.clone(),
                    use_hard_links: false,
                },
                &capture,
            )
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("PITR base metadata identity does not match the engine state"),
            "unexpected error: {error}"
        );
        engine.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pitr_restore_unknown_publication_retains_staging_identity() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("staging")).unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        arm_pitr_restore_publication(&parent, "staging", "destination");
        let outcome =
            BackupRepository::publish_pitr_restore_staging(&parent, "staging", "destination")
                .unwrap();
        assert!(matches!(outcome, PitrRestorePublication::Unknown { .. }));
        assert!(dir.path().join("staging").is_dir());
        assert!(!dir.path().join("destination").exists());
    }

    /// A `renameat2(RENAME_NOREPLACE)` that fails with `EEXIST` moved nothing, so the
    /// target it finds is somebody else's - the publication has to be reported as a
    /// failure rather than inferred from that presence. Reading it as a publication
    /// is what the arm this pins exists to prevent.
    ///
    /// It exercises the real syscall rather than the injected test mode, so it never
    /// arms `arm_pitr_restore_publication` and never takes that early return.
    #[cfg(target_os = "linux")]
    #[test]
    fn pitr_restore_reports_an_existing_target_as_a_failed_publication() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("staging")).unwrap();
        std::fs::create_dir(dir.path().join("destination")).unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        let error =
            match BackupRepository::publish_pitr_restore_staging(&parent, "staging", "destination")
            {
                Ok(_) => panic!("an existing target has to fail the publication, not report one"),
                Err(error) => error,
            };
        assert_eq!(
            error
                .downcast_ref::<std::io::Error>()
                .expect("the publication failure is an io error")
                .kind(),
            std::io::ErrorKind::AlreadyExists,
            "an existing target has to be reported as the failed rename it is"
        );
        // Nothing moved: the staging is intact and the destination is the one that
        // was already there, not a rename of the staging.
        assert!(dir.path().join("staging").is_dir());
        assert!(dir.path().join("destination").is_dir());
    }

    /// A cancel that lands while a restore is in flight must not leave the staging
    /// directory behind.
    ///
    /// The staging name carries this process's id, so the caller's retry - the
    /// second half of this test, and the only thing a cancelled caller can do next -
    /// would otherwise fail its own "PITR restore staging path already exists"
    /// guard: a failure it cannot act on, caused by a request it made itself.
    ///
    /// The worker is paused inside the base restore, after that call releases the
    /// repository lock. That is the window this needs: the staging is about to
    /// exist and the replay loop, the only place cancellation is observed, has not
    /// started. Cancelling there and then releasing reaches the loop's first check.
    #[cfg(target_os = "linux")]
    #[test]
    fn pitr_restore_cancellation_discards_the_staging_directory() {
        // The hook's state is process-global, so this serializes with the other
        // tests that arm it.
        let _test_lock = restore_unlock_test_hook::lock();
        let dir = tempfile::tempdir().unwrap();
        let repository_path = dir.path().join("repository");
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions {
                enable_wal: true,
                ..crate::lsm_storage::LsmStorageOptions::default_for_test()
            },
        )
        .unwrap();
        engine
            .enable_pitr(crate::pitr::api::PitrOptions {
                repository: repository_path.clone(),
                config: crate::pitr::api::PersistedPitrConfig {
                    archive_interval: std::time::Duration::from_secs(3600),
                    max_segment_bytes: 1024 * 1024,
                    max_unarchived_bytes: 2 * 1024 * 1024,
                    max_source_spool_bytes: 8 * 1024 * 1024,
                },
                runtime: crate::pitr::api::PitrRuntimeOptions::default(),
            })
            .unwrap();
        let mut target_commit_ts = None;
        for (key, value) in [
            (&b"cancel-a"[..], &b"one"[..]),
            (&b"cancel-b"[..], &b"two"[..]),
        ] {
            engine.put(key, value).unwrap();
            let crate::pitr::api::RecoveryPointOutcome::Durable(point) =
                engine.create_recovery_point().unwrap()
            else {
                panic!("expected a durable PITR recovery point");
            };
            target_commit_ts = point.commit_ts;
        }
        let target_commit_ts = target_commit_ts.expect("a recovery point names a commit");
        let status = engine
            .pitr_status(crate::pitr::api::PitrStatusOptions {
                cursor: None,
                page_size: crate::pitr::api::MAX_STATUS_PAGE_SIZE,
            })
            .unwrap();
        assert!(
            !status.recoverable_intervals.is_empty(),
            "the setup must advertise an interval for the restore to select"
        );
        let selector = crate::pitr::api::RecoverySelector {
            timeline_id: status.recoverable_intervals[0].timeline_id,
            archive_epoch_id: Some(status.recoverable_intervals[0].archive_epoch_id),
            base_backup_id: None,
        };
        engine.close().unwrap();

        let repository = BackupRepository::open(&repository_path).unwrap();
        let destination = dir.path().join("restored");
        // The inner restore is called with the staging path as its target, so that
        // is the name the hook pauses on.
        let staging_name = format!(".restored.pitr-{}", std::process::id());
        let staging_path = dir.path().join(&staging_name);
        let options = crate::pitr::api::PitrRestoreOptions {
            selector,
            implementations: crate::pitr::api::ImplementationRegistry,
            executor_threads: std::num::NonZeroUsize::new(1).unwrap(),
            cache_capacity: 4096,
            storage: crate::lsm_storage::LsmStorageOptions::default_for_test(),
        };
        restore_unlock_test_hook::arm(&staging_name);
        let cancelled = AtomicBool::new(false);
        let error = std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                repository.restore_to_with_cancellation(
                    crate::pitr::api::RecoveryTarget::CommitTs(target_commit_ts),
                    &destination,
                    options.clone(),
                    Some(&cancelled),
                )
            });
            restore_unlock_test_hook::wait();
            cancelled.store(true, Ordering::Release);
            restore_unlock_test_hook::release();

            worker.join().unwrap().unwrap_err()
        });
        assert!(
            error.to_string().contains("cancelled"),
            "unexpected error: {error}"
        );
        assert!(
            !staging_path.exists(),
            "a cancelled restore left its staging directory behind"
        );
        assert!(!destination.exists(), "a cancelled restore published");
        // What the cancelled caller does next. The staging name is derived from the
        // process id, so a leftover directory is exactly what this would trip on.
        // The handle is reopened first, as it is after any restore.
        drop(repository);
        let repository = BackupRepository::open(&repository_path).unwrap();
        let outcome = repository
            .restore_to(
                crate::pitr::api::RecoveryTarget::CommitTs(target_commit_ts),
                &destination,
                options,
            )
            .unwrap();
        assert!(matches!(
            outcome,
            crate::pitr::api::RestoreToOutcome::Restored(_)
        ));
        assert!(destination.is_dir(), "the retry must publish the restore");
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn catalog_round_trip_and_torn_tail() {
        let first = BackupCatalogRecord::BackupIdHighWatermark {
            sequence: 1,
            backup_id: 1,
        };
        let second = BackupCatalogRecord::PrepareBackup {
            sequence: 2,
            backup_id: 1,
            parent_backup_id: None,
            backup_metadata_checksum: [7; 32],
        };
        let mut bytes = Vec::new();
        append_catalog_record(&mut bytes, &first).unwrap();
        append_catalog_record(&mut bytes, &second).unwrap();
        let frames = read_catalog_records(bytes.as_slice()).unwrap();
        assert_eq!(
            frames
                .frames
                .iter()
                .map(|frame| &frame.record)
                .collect::<Vec<_>>(),
            vec![&first, &second]
        );
        assert!(!frames.torn_tail);
        assert_eq!(frames.last_complete_offset as usize, bytes.len());

        bytes.pop();
        let frames = read_catalog_records(bytes.as_slice()).unwrap();
        assert_eq!(
            frames
                .frames
                .iter()
                .map(|frame| &frame.record)
                .collect::<Vec<_>>(),
            vec![&first]
        );
        assert!(frames.torn_tail);
    }

    #[test]
    fn catalog_rejects_checksum_mismatch() {
        let mut bytes = Vec::new();
        append_catalog_record(
            &mut bytes,
            &BackupCatalogRecord::BackupIdHighWatermark {
                sequence: 1,
                backup_id: 1,
            },
        )
        .unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        assert!(read_catalog_records(bytes.as_slice()).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn catalog_snapshot_opens_restores_and_recompacts() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"value").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        let backup_metadata_checksum =
            repository.replay.committed_backups[0].backup_metadata_checksum;
        drop(repository);
        let checksum_json = serde_json::to_string(&backup_metadata_checksum).unwrap();
        let payload = format!(
            r#"{{"version":1,"record":{{"type":"catalog_snapshot","sequence":4,"backup_id_high_watermark":1,"committed_backups":[{{"backup_id":1,"parent_backup_id":null,"backup_metadata_checksum":{checksum_json}}}]}}}}"#
        )
        .into_bytes();
        assert!(
            !payload
                .windows(19)
                .any(|window| window == b"base_catalog_digest")
        );
        assert!(
            !payload
                .windows(21)
                .any(|window| window == b"engine_manifest_len")
        );
        let mut frame = vec![0_u8; CATALOG_FRAME_HEADER_BYTES];
        frame[..4].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        frame[4..8].copy_from_slice(&crc32(&payload).to_le_bytes());
        let header_checksum = crc32(&frame[..8]);
        frame[8..].copy_from_slice(&header_checksum.to_le_bytes());
        frame.extend_from_slice(&payload);
        std::fs::write(dir.path().join("repository/BACKUP_CATALOG_LOG"), frame).unwrap();

        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert_eq!(repository.list_ids().unwrap(), vec![1]);
        assert!(matches!(
            repository
                .restore(
                    1,
                    dir.path().join("restored-legacy-catalog"),
                    crate::lsm_storage::LsmStorageOptions::default_for_test(),
                )
                .unwrap(),
            RestoreOutcome::Restored
        ));
        drop(repository);

        let mut repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        repository.compact().unwrap();
        drop(repository);
        assert_eq!(
            BackupRepository::open(dir.path().join("repository"))
                .unwrap()
                .list_ids()
                .unwrap(),
            vec![1]
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn modern_catalog_snapshot_rejects_missing_backup_metadata() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"value").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let mut repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        repository.compact().unwrap();
        drop(repository);
        let catalog_path = dir.path().join("repository/BACKUP_CATALOG_LOG");
        let bytes = std::fs::read(&catalog_path).unwrap();
        let frames = read_catalog_records(bytes.as_slice()).unwrap();
        let mut record = frames.frames.into_iter().next().unwrap().record;
        let BackupCatalogRecord::CatalogSnapshot {
            base_catalog_digest,
            committed_backups,
            ..
        } = &mut record
        else {
            panic!("compacted catalog did not contain a snapshot");
        };
        assert_ne!(*base_catalog_digest, [0; 32]);
        let backup = &mut committed_backups[0];
        backup.engine_manifest_len = None;
        backup.engine_manifest_checksum = None;
        backup.created_at_secs = None;
        backup.logical_bytes = None;
        backup.new_object_bytes = None;
        backup.file_count = None;
        let mut catalog = std::fs::File::create(catalog_path).unwrap();
        append_catalog_record(&mut catalog, &record).unwrap();
        catalog.sync_all().unwrap();

        assert!(BackupRepository::open(dir.path().join("repository")).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn compact_rejects_corrupt_retained_snapshot_before_replacing_primary() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"value").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let mut repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        let catalog_path = dir.path().join("repository/BACKUP_CATALOG_LOG");
        let primary_before = std::fs::read(&catalog_path).unwrap();
        let snapshot_path = dir.path().join("repository/backups/1/ENGINE_MANIFEST");
        let snapshot_before = std::fs::read(&snapshot_path).unwrap();
        let mut corrupt_snapshot = snapshot_before.clone();
        corrupt_snapshot[0] ^= 1;
        std::fs::write(&snapshot_path, corrupt_snapshot).unwrap();

        assert!(repository.compact().is_err());
        assert_eq!(std::fs::read(&catalog_path).unwrap(), primary_before);
        assert!(
            !dir.path()
                .join("repository/BACKUP_CATALOG_LOG.purge.tmp")
                .exists()
        );
        std::fs::write(snapshot_path, snapshot_before).unwrap();
        drop(repository);

        assert_eq!(
            BackupRepository::open(dir.path().join("repository"))
                .unwrap()
                .list_ids()
                .unwrap(),
            vec![1]
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn backup_v1_opens_and_recompacts() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"value").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let backup_path = dir.path().join("repository/backups/1/BACKUP_METADATA");
        let snapshot_path = dir.path().join("repository/backups/1/ENGINE_MANIFEST");
        let snapshot = std::fs::read(snapshot_path).unwrap();
        let engine_manifest_checksum: [u8; 32] = Sha256::digest(&snapshot).into();
        let checksum_json = serde_json::to_string(&engine_manifest_checksum).unwrap();
        let backup = format!(
            r#"{{"version":1,"backup_id":1,"created_at_secs":7,"parent_backup_id":null,"engine_manifest_len":{},"engine_manifest_checksum":{checksum_json},"body":[]}}"#,
            snapshot.len()
        )
        .into_bytes();
        std::fs::write(backup_path, &backup).unwrap();
        let backup_metadata_checksum: [u8; 32] = Sha256::digest(&backup).into();
        let record = BackupCatalogRecord::CatalogSnapshot {
            sequence: 4,
            base_catalog_digest: [0; 32],
            backup_id_high_watermark: 1,
            committed_backups: vec![CatalogBackupSnapshot {
                backup_id: 1,
                parent_backup_id: None,
                backup_metadata_checksum,
                engine_manifest_len: None,
                engine_manifest_checksum: None,
                created_at_secs: None,
                logical_bytes: None,
                new_object_bytes: None,
                file_count: None,
            }],
        };
        let mut catalog =
            std::fs::File::create(dir.path().join("repository/BACKUP_CATALOG_LOG")).unwrap();
        append_catalog_record(&mut catalog, &record).unwrap();
        catalog.sync_all().unwrap();

        let mut repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert_eq!(repository.list_ids().unwrap(), vec![1]);
        assert!(
            repository
                .restore(
                    1,
                    dir.path().join("legacy-v1-restore"),
                    crate::lsm_storage::LsmStorageOptions::default_for_test(),
                )
                .is_err()
        );
        repository.compact().unwrap();
        drop(repository);
        assert_eq!(
            BackupRepository::open(dir.path().join("repository"))
                .unwrap()
                .list_ids()
                .unwrap(),
            vec![1]
        );
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn compact_catalog_temp_sync_failpoint_recovers() {
        use crate::chaos::failpoint::{self, FailScenario};
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let scenario = FailScenario::setup();
        failpoint::cfg("backup.compact.after_temp_sync", "panic").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        let mut repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            repository.compact().unwrap();
        }));
        assert!(result.is_err());
        failpoint::cfg("backup.compact.after_temp_sync", "off").unwrap();
        let error = repository.compact().unwrap_err();
        assert!(error.to_string().contains("invalidated"));
        drop(repository);
        let reopened = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert!(reopened.list().unwrap().is_empty());
        scenario.teardown();
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn compact_catalog_after_replace_failpoint_reopens() {
        use crate::chaos::failpoint::{self, FailScenario};
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let scenario = FailScenario::setup();
        failpoint::cfg("backup.compact.after_manifest_replace", "panic").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        let mut repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            repository.compact().unwrap();
        }));
        assert!(result.is_err());
        failpoint::cfg("backup.compact.after_manifest_replace", "off").unwrap();
        drop(repository);
        let reopened = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert!(reopened.list().unwrap().is_empty());
        scenario.teardown();
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn failpoint_compact_catalog_corrupt_successor_fails_reopen() {
        use crate::chaos::failpoint::{self, FailScenario};
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        let mut repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        failpoint::cfg("backup.compact.after_temp_sync", "panic").unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            repository.compact().unwrap();
        }));
        assert!(result.is_err());
        failpoint::cfg("backup.compact.after_temp_sync", "off").unwrap();
        let error = repository.purge(1).unwrap_err();
        assert!(error.to_string().contains("invalidated"));
        drop(repository);
        std::fs::write(
            dir.path().join("repository/BACKUP_CATALOG_LOG.purge.tmp"),
            b"corrupt-successor",
        )
        .unwrap();
        assert!(BackupRepository::open(dir.path().join("repository")).is_err());
        scenario.teardown();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn purge_successor_discards_empty_or_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        let repository_path = dir.path().join("repository");
        let successor_path = repository_path.join("BACKUP_CATALOG_LOG.purge.tmp");
        std::fs::File::create(&successor_path).unwrap();
        assert!(BackupRepository::open(&repository_path).is_ok());
        assert!(!successor_path.exists());

        std::fs::write(&successor_path, [0_u8]).unwrap();
        assert!(BackupRepository::open(&repository_path).is_ok());
        assert!(!successor_path.exists());
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn failpoint_purge_successor_with_invalid_or_missing_metadata_preserves_primary() {
        use crate::chaos::failpoint::{self, FailScenario};
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"one").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.put(b"key", b"two").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        failpoint::cfg("backup.compact.after_temp_sync", "panic").unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            repository.purge(1).unwrap();
        }));
        assert!(result.is_err());
        failpoint::cfg("backup.compact.after_temp_sync", "off").unwrap();
        let error = repository.purge(1).unwrap_err();
        assert!(error.to_string().contains("invalidated"));
        drop(repository);

        let primary_path = dir.path().join("repository/BACKUP_CATALOG_LOG");
        let primary_before = std::fs::read(&primary_path).unwrap();
        let successor_path = dir.path().join("repository/BACKUP_CATALOG_LOG.purge.tmp");
        let successor_bytes = std::fs::read(&successor_path).unwrap();
        let frames = read_catalog_records(successor_bytes.as_slice()).unwrap();
        let mut record = frames.frames.into_iter().next().unwrap().record;
        let BackupCatalogRecord::CatalogSnapshot {
            committed_backups, ..
        } = &mut record
        else {
            panic!("purge successor is not a snapshot");
        };
        committed_backups[0].engine_manifest_checksum = Some([9; 32]);
        let mut successor = std::fs::File::create(&successor_path).unwrap();
        append_catalog_record(&mut successor, &record).unwrap();
        successor.sync_all().unwrap();

        assert!(BackupRepository::open(dir.path().join("repository")).is_err());
        assert_eq!(std::fs::read(primary_path).unwrap(), primary_before);
        assert!(dir.path().join("repository/backups/2").exists());

        let BackupCatalogRecord::CatalogSnapshot {
            committed_backups, ..
        } = &mut record
        else {
            unreachable!();
        };
        let backup = &mut committed_backups[0];
        backup.engine_manifest_len = None;
        backup.engine_manifest_checksum = None;
        backup.created_at_secs = None;
        backup.logical_bytes = None;
        backup.new_object_bytes = None;
        backup.file_count = None;
        let mut successor = std::fs::File::create(&successor_path).unwrap();
        append_catalog_record(&mut successor, &record).unwrap();
        successor.sync_all().unwrap();
        assert!(BackupRepository::open(dir.path().join("repository")).is_err());
        assert_eq!(
            std::fs::read(dir.path().join("repository/BACKUP_CATALOG_LOG")).unwrap(),
            primary_before
        );
        assert!(dir.path().join("repository/backups/2").exists());
        scenario.teardown();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn purge_successor_rejects_wrong_base_digest() {
        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        drop(repository);
        let successor_path = dir.path().join("repository/BACKUP_CATALOG_LOG.purge.tmp");
        let mut successor = std::fs::File::create(successor_path).unwrap();
        append_catalog_record(
            &mut successor,
            &BackupCatalogRecord::CatalogSnapshot {
                sequence: 1,
                base_catalog_digest: [9; 32],
                backup_id_high_watermark: 0,
                committed_backups: Vec::new(),
            },
        )
        .unwrap();
        successor.sync_all().unwrap();
        assert!(BackupRepository::open(dir.path().join("repository")).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn purge_successor_rejects_noncontiguous_sequence() {
        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        drop(repository);
        let primary = std::fs::read(dir.path().join("repository/BACKUP_CATALOG_LOG")).unwrap();
        let frames = read_catalog_records(primary.as_slice()).unwrap();
        let base_catalog_digest: [u8; 32] = Sha256::digest(&primary).into();
        let mut successor =
            std::fs::File::create(dir.path().join("repository/BACKUP_CATALOG_LOG.purge.tmp"))
                .unwrap();
        append_catalog_record(
            &mut successor,
            &BackupCatalogRecord::CatalogSnapshot {
                sequence: frames
                    .frames
                    .last()
                    .map_or(0, |frame| record_sequence(&frame.record))
                    + 2,
                base_catalog_digest,
                backup_id_high_watermark: 0,
                committed_backups: Vec::new(),
            },
        )
        .unwrap();
        successor.sync_all().unwrap();
        assert!(BackupRepository::open(dir.path().join("repository")).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn purge_then_create_on_same_handle_refreshes_replay() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        let snapshot = serde_json::to_vec(&crate::manifest::ManifestRecord::Snapshot {
            l0_sstables: Vec::new(),
            levels: Vec::new(),
            range_only_ssts: Vec::new(),
            next_sst_id: 0,
            vlog_references: Vec::new(),
            imm_memtable_ids: Vec::new(),
            pitr_memtable_segments: Vec::new(),
            active_compaction_filters: Vec::new(),
            next_compaction_filter_id: 0,
            format_version: crate::manifest::MANIFEST_FORMAT_VERSION,
            immutable_file_metadata: Vec::new(),
            pitr_state: None,
        })
        .unwrap();
        let mut repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert_eq!(repository.create_backup(&snapshot, &snapshot).unwrap(), 1);
        repository.purge(1).unwrap();
        assert_eq!(repository.create_backup(&snapshot, &snapshot).unwrap(), 2);
        assert_eq!(repository.list_ids().unwrap(), vec![1, 2]);
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn purge_catalog_compaction_failpoints_preserve_recoverable_backups() {
        use crate::chaos::failpoint::{self, FailScenario};
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let scenario = FailScenario::setup();

        let create_repository = |root: &Path| {
            let engine = crate::lsm_storage::KvEngine::open(
                root.join("db"),
                crate::lsm_storage::LsmStorageOptions::default_for_test(),
            )
            .unwrap();
            engine.put(b"key", b"one").unwrap();
            engine
                .create_backup(BackupOptions {
                    repository: root.join("repository"),
                    use_hard_links: false,
                })
                .unwrap();
            engine.put(b"key", b"two").unwrap();
            engine
                .create_backup(BackupOptions {
                    repository: root.join("repository"),
                    use_hard_links: false,
                })
                .unwrap();
            engine.close().unwrap();
        };

        let before_replace = tempfile::tempdir().unwrap();
        create_repository(before_replace.path());
        let repository = BackupRepository::open(before_replace.path().join("repository")).unwrap();
        failpoint::cfg("backup.compact.after_temp_sync", "panic").unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            repository.purge(1).unwrap();
        }));
        assert!(result.is_err());
        failpoint::cfg("backup.compact.after_temp_sync", "off").unwrap();
        let error = repository.purge(1).unwrap_err();
        assert!(error.to_string().contains("invalidated"));
        drop(repository);
        assert_eq!(
            BackupRepository::open(before_replace.path().join("repository"))
                .unwrap()
                .list_ids()
                .unwrap(),
            vec![2]
        );
        assert!(!before_replace.path().join("repository/backups/1").exists());

        let after_replace = tempfile::tempdir().unwrap();
        create_repository(after_replace.path());
        let repository = BackupRepository::open(after_replace.path().join("repository")).unwrap();
        failpoint::cfg("backup.compact.after_manifest_replace", "panic").unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            repository.purge(1).unwrap();
        }));
        assert!(result.is_err());
        failpoint::cfg("backup.compact.after_manifest_replace", "off").unwrap();
        let error = repository.purge(1).unwrap_err();
        assert!(error.to_string().contains("invalidated"));
        drop(repository);
        assert_eq!(
            BackupRepository::open(after_replace.path().join("repository"))
                .unwrap()
                .list_ids()
                .unwrap(),
            vec![2]
        );
        scenario.teardown();
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn purge_snapshot_failpoint_reopens_with_retained_backup() {
        use crate::chaos::failpoint::{self, FailScenario};
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"one").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.put(b"key", b"two").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();
        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        failpoint::cfg("backup.purge.after_snapshot", "panic").unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            repository.purge(1).unwrap();
        }));
        assert!(result.is_err());
        failpoint::cfg("backup.purge.after_snapshot", "off").unwrap();
        drop(repository);
        let reopened = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert_eq!(reopened.list_ids().unwrap(), vec![2]);
        scenario.teardown();
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn purge_backup_reclaim_failpoint_reopens_with_retained_backup() {
        use crate::chaos::failpoint::{self, FailScenario};
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"one").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.put(b"key", b"two").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();
        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        failpoint::cfg("backup.purge.after_backup_reclaim", "panic").unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            repository.purge(1).unwrap()
        }));
        assert!(result.is_err());
        failpoint::cfg("backup.purge.after_backup_reclaim", "off").unwrap();
        drop(repository);
        let reopened = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert_eq!(reopened.list_ids().unwrap(), vec![2]);
        scenario.teardown();
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn purge_object_reclaim_failpoint_reopens_with_retained_backup() {
        use crate::chaos::failpoint::{self, FailScenario};
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"one").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.put(b"key", b"two").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();
        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        failpoint::cfg("backup.purge.after_object_reclaim", "panic").unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            repository.purge(1).unwrap()
        }));
        assert!(result.is_err());
        failpoint::cfg("backup.purge.after_object_reclaim", "off").unwrap();
        drop(repository);
        let reopened = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert_eq!(reopened.list_ids().unwrap(), vec![2]);
        scenario.teardown();
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn purge_object_fsync_failpoint_reopens_with_retained_backup() {
        use crate::chaos::failpoint::{self, FailScenario};
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let options = crate::lsm_storage::LsmStorageOptions::default_for_test();
        let engine = crate::lsm_storage::KvEngine::open(dir.path().join("db"), options).unwrap();
        engine.put(b"key", b"one").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.put(b"key", b"two").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();
        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        failpoint::cfg("backup.purge.after_object_fsync", "panic").unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            repository.purge(1).unwrap()
        }));
        assert!(result.is_err());
        failpoint::cfg("backup.purge.after_object_fsync", "off").unwrap();
        drop(repository);
        let reopened = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert_eq!(reopened.list_ids().unwrap(), vec![2]);
        scenario.teardown();
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn failpoint_purge_io_failure_invalidates_same_handle() {
        use crate::chaos::failpoint::{self, FailScenario};
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"one").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.put(b"key", b"two").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        failpoint::cfg("backup.purge.before_root_fsync", "return").unwrap();
        let error = repository.purge(1).unwrap_err();
        assert!(error.to_string().contains("injected backup purge"));
        failpoint::cfg("backup.purge.before_root_fsync", "off").unwrap();
        let error = repository.purge(1).unwrap_err();
        assert!(error.to_string().contains("invalidated"));
        drop(repository);

        let reopened = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert_eq!(reopened.list_ids().unwrap(), vec![2]);
        scenario.teardown();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn purge_snapshot_reopen_preserves_next_backup_id() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let options = crate::lsm_storage::LsmStorageOptions::default_for_test();
        let engine =
            crate::lsm_storage::KvEngine::open(dir.path().join("db"), options.clone()).unwrap();
        engine.put(b"key", b"one").unwrap();
        let backup = |engine: &crate::lsm_storage::KvEngine| {
            engine.create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
        };
        backup(&engine).unwrap();
        engine.put(b"key", b"two").unwrap();
        backup(&engine).unwrap();
        engine.close().unwrap();

        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        repository.purge(1).unwrap();
        drop(repository);
        assert_eq!(
            BackupRepository::open(dir.path().join("repository"))
                .unwrap()
                .list_ids()
                .unwrap(),
            vec![2]
        );

        let reopened = crate::lsm_storage::KvEngine::open(dir.path().join("db"), options).unwrap();
        let third = committed(
            reopened
                .create_backup(BackupOptions {
                    repository: dir.path().join("repository"),
                    use_hard_links: false,
                })
                .unwrap(),
        );
        assert_eq!(third.backup_id, 3);
        reopened.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn purge_is_idempotent_when_retaining_all_backups() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"one").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.put(b"key", b"two").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        let manifest_len_before =
            std::fs::metadata(dir.path().join("repository/BACKUP_CATALOG_LOG"))
                .unwrap()
                .len();
        repository.purge(10).unwrap();
        assert_eq!(repository.list_ids().unwrap(), vec![1, 2]);
        assert_eq!(
            std::fs::metadata(dir.path().join("repository/BACKUP_CATALOG_LOG"))
                .unwrap()
                .len(),
            manifest_len_before
        );
        repository.purge(10).unwrap();
        assert_eq!(repository.list_ids().unwrap(), vec![1, 2]);
        repository.purge(1).unwrap();
        repository.purge(1).unwrap();
        assert_eq!(repository.list_ids().unwrap(), vec![2]);
    }

    #[test]
    fn catalog_rejects_corrupt_header_and_noncanonical_payload() {
        let record = BackupCatalogRecord::BackupIdHighWatermark {
            sequence: 1,
            backup_id: 1,
        };
        let mut bytes = Vec::new();
        append_catalog_record(&mut bytes, &record).unwrap();
        bytes[0] ^= 1;
        assert!(read_catalog_records(bytes.as_slice()).is_err());

        let noncanonical =
            br#"{"version":1, "record":{"type":"high_water","sequence":1,"backup_id":1}}"#;
        let mut framed = Vec::new();
        let mut header = [0_u8; CATALOG_FRAME_HEADER_BYTES];
        header[..4].copy_from_slice(&(noncanonical.len() as u32).to_le_bytes());
        header[4..8].copy_from_slice(&crc32(noncanonical).to_le_bytes());
        let header_checksum = crc32(&header[..8]);
        header[8..].copy_from_slice(&header_checksum.to_le_bytes());
        framed.extend_from_slice(&header);
        framed.extend_from_slice(noncanonical);
        assert!(read_catalog_records(framed.as_slice()).is_err());
    }

    #[test]
    fn prepare_digest_uses_exact_persisted_payload() {
        let prepare = BackupCatalogRecord::PrepareBackup {
            sequence: 2,
            backup_id: 1,
            parent_backup_id: None,
            backup_metadata_checksum: [9; 32],
        };
        let mut bytes = Vec::new();
        append_catalog_record(&mut bytes, &prepare).unwrap();
        let frames = read_catalog_records(bytes.as_slice()).unwrap();
        let frame = &frames.frames[0];
        assert_eq!(frame.record, prepare);
        let expected: [u8; 32] = Sha256::digest(&frame.payload).into();
        assert_eq!(prepare_payload_digest(&frame.payload), expected);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn no_follow_open_rejects_symlink_components() {
        assert!(open_directory_no_follow(Path::new(".")).is_ok());
        let dir = tempfile::tempdir().unwrap();
        assert!(BackupRepository::validate_restore_target(dir.path().join("new")).is_ok());
        std::fs::create_dir(dir.path().join("existing")).unwrap();
        assert!(BackupRepository::validate_restore_target(dir.path().join("existing")).is_err());
        let real = dir.path().join("real");
        std::fs::create_dir(&real).unwrap();
        std::os::unix::fs::symlink(&real, dir.path().join("target-link")).unwrap();
        assert!(BackupRepository::validate_restore_target(dir.path().join("target-link")).is_err());
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert!(open_directory_no_follow(&link).is_err());

        let parent = open_directory_no_follow(&real).unwrap();
        std::fs::write(real.join("file"), b"ok").unwrap();
        assert!(openat_no_follow(&parent, "file", libc::O_RDONLY, 0).is_ok());
        let (staging_name, _staging_fd) =
            BackupRepository::create_restore_staging(&parent, "restore-target").unwrap();
        assert!(real.join(&staging_name).is_dir());
        let cleanup = RestoreStagingCleanup {
            parent: &parent,
            name: staging_name.clone(),
        };
        drop(cleanup);
        assert!(!real.join(staging_name).exists());
        let collision_sequence = OBJECT_TEMP_SEQUENCE.load(Ordering::Relaxed);
        let collision_name = format!(
            ".restore-target.restore-{}-{collision_sequence}",
            std::process::id()
        );
        std::fs::create_dir(real.join(&collision_name)).unwrap();
        let (retry_name, _retry_fd) =
            BackupRepository::create_restore_staging(&parent, "restore-target").unwrap();
        assert_ne!(retry_name, collision_name);
        std::fs::remove_dir(real.join(collision_name)).unwrap();
        std::fs::remove_dir(real.join(retry_name)).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn bootstrap_publishes_fsynced_repository_layout() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        std::fs::write(
            dir.path().join(format!(
                "repository/.BACKUP_CATALOG_LOG.compact-{}-0",
                std::process::id()
            )),
            b"stale",
        )
        .unwrap();
        let lookalike = ".BACKUP_CATALOG_LOG.compact-0001-0002";
        std::fs::write(dir.path().join("repository").join(lookalike), b"unrelated").unwrap();
        let canonical_dir = format!(".BACKUP_CATALOG_LOG.compact-{}-1", std::process::id());
        std::fs::create_dir(dir.path().join("repository").join(&canonical_dir)).unwrap();
        let canonical_link = format!(".BACKUP_CATALOG_LOG.compact-{}-2", std::process::id());
        std::os::unix::fs::symlink(
            "BACKUP_CATALOG_LOG",
            dir.path().join("repository").join(&canonical_link),
        )
        .unwrap();
        use std::os::unix::ffi::OsStringExt;
        let unrelated = std::ffi::OsString::from_vec(vec![0xff, b'-', b'x']);
        std::fs::write(dir.path().join("repository").join(&unrelated), b"unrelated").unwrap();
        let repository =
            openat_no_follow(&parent, "repository", libc::O_RDONLY | libc::O_DIRECTORY, 0).unwrap();
        assert!(
            openat_no_follow(
                &repository,
                "objects",
                libc::O_RDONLY | libc::O_DIRECTORY,
                0
            )
            .is_ok()
        );
        assert!(
            openat_no_follow(
                &repository,
                "backups",
                libc::O_RDONLY | libc::O_DIRECTORY,
                0
            )
            .is_ok()
        );
        assert!(openat_no_follow(&repository, "BACKUP_CATALOG_LOG", libc::O_RDONLY, 0).is_ok());
        let mut opened = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert!(
            !dir.path()
                .join(format!(
                    "repository/.BACKUP_CATALOG_LOG.compact-{}-0",
                    std::process::id()
                ))
                .exists()
        );
        assert!(dir.path().join("repository").join(unrelated).exists());
        assert!(dir.path().join("repository").join(lookalike).exists());
        assert!(dir.path().join("repository").join(canonical_dir).is_dir());
        assert!(dir.path().join("repository").join(canonical_link).exists());
        assert!(opened.latest_info().unwrap().is_none());
        assert_eq!(opened.latest_id(), None);
        opened.compact().unwrap();
        assert!(opened.list().unwrap().is_empty());
        std::fs::write(dir.path().join("source-object"), b"stable-object").unwrap();
        let object_checksum: [u8; 32] = Sha256::digest(b"stable-object").into();
        assert!(
            !opened
                .publish_object(
                    &parent,
                    "source-object",
                    RepositoryObjectKind::Sst,
                    9,
                    13,
                    object_checksum,
                    false
                )
                .unwrap()
        );
        assert!(
            opened
                .publish_object(
                    &parent,
                    "source-object",
                    RepositoryObjectKind::Sst,
                    9,
                    13,
                    object_checksum,
                    false
                )
                .unwrap()
        );
        let id = opened.allocate_backup_id().unwrap();
        let snapshot = serde_json::to_vec(&crate::manifest::ManifestRecord::Snapshot {
            l0_sstables: Vec::new(),
            levels: Vec::new(),
            range_only_ssts: Vec::new(),
            next_sst_id: 0,
            vlog_references: Vec::new(),
            imm_memtable_ids: Vec::new(),
            pitr_memtable_segments: Vec::new(),
            active_compaction_filters: Vec::new(),
            next_compaction_filter_id: 0,
            format_version: crate::manifest::MANIFEST_FORMAT_VERSION,
            immutable_file_metadata: Vec::new(),
            pitr_state: None,
        })
        .unwrap();
        let (staging, backup_bytes) = opened
            .stage_backup(
                id,
                None,
                br#"{"backup_id":1}"#,
                &snapshot,
                &[],
                0,
                None,
                None,
            )
            .unwrap();
        let backup_metadata_checksum: [u8; 32] = Sha256::digest(&backup_bytes).into();
        let digest = opened
            .prepare_backup(id, None, backup_metadata_checksum)
            .unwrap();
        opened.publish_staged_backup(id, &staging).unwrap();
        opened.commit_backup(id, digest, None).unwrap();
        drop(opened);
        let reopened = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert_eq!(reopened.backup_id_high_watermark(), 1);
        assert_eq!(reopened.list_ids().unwrap(), vec![1]);
        let infos = reopened.list_info().unwrap();
        assert_eq!(infos.len(), 1);
        assert_eq!(infos[0].backup_id, 1);
        assert_eq!(reopened.list().unwrap(), infos.clone());
        assert_eq!(reopened.info(1).unwrap().backup_id, 1);
        assert_eq!(reopened.latest_info().unwrap().unwrap().backup_id, 1);
        assert_eq!(reopened.latest_id_result().unwrap(), Some(1));
        assert_eq!(reopened.latest_id(), Some(1));
        assert!(reopened.retained_backup_ids(0).is_err());
        assert_eq!(reopened.retained_backup_ids(1).unwrap(), vec![1]);
        assert_eq!(reopened.retained_backup_ids(10).unwrap(), vec![1]);
        assert!(reopened.retained_object_names(1).unwrap().is_empty());
        let orphan_name = derived_object_name(RepositoryObjectKind::Sst, 9, object_checksum);
        assert_eq!(
            reopened.unreferenced_object_names(1).unwrap(),
            vec![orphan_name.clone()]
        );
        assert_eq!(
            reopened.plan_purge(1).unwrap(),
            (vec![1], vec![orphan_name])
        );
        assert_eq!(infos[0].parent_backup_id, None);
        assert_eq!(infos[0].file_count, 0);
        reopened.verify(1).unwrap();
        reopened.verify_all().unwrap();
        assert!(reopened.verify(2).is_err());
        drop(reopened);
        let mut compacted = BackupRepository::open(dir.path().join("repository")).unwrap();
        compacted.compact_catalog().unwrap();
        drop(compacted);
        let reopened = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert_eq!(reopened.list_ids().unwrap(), vec![1]);
        std::fs::OpenOptions::new()
            .write(true)
            .open(dir.path().join("repository/backups/1/ENGINE_MANIFEST"))
            .unwrap()
            .set_len(0)
            .unwrap();
        assert!(reopened.verify_all().is_err());
        drop(reopened);
        let published = dir.path().join("repository").join("backups").join("1");
        assert_eq!(
            std::fs::read(published.join("BACKUP_METADATA")).unwrap(),
            backup_bytes
        );
        let reopened = BackupRepository::open(dir.path().join("repository"));
        assert!(reopened.is_err());
        std::fs::write(published.join("BACKUP_METADATA"), br#"{"backup_id":2}"#).unwrap();
        assert!(BackupRepository::open(dir.path().join("repository")).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reopen_removes_uncommitted_backup_orphan() {
        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        std::fs::create_dir(dir.path().join("repository/backups/99")).unwrap();
        std::fs::write(
            dir.path().join("repository/backups/99/BACKUP_METADATA"),
            b"orphan",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("repository/backups/99/ENGINE_MANIFEST"),
            b"orphan",
        )
        .unwrap();
        let _opened = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert!(!dir.path().join("repository/backups/99").exists());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn failed_object_publication_removes_temporary_file() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("source"), b"bytes").unwrap();
        std::fs::write(dir.path().join("object"), b"existing").unwrap();
        let source_dir = open_directory_no_follow(dir.path()).unwrap();
        let target_dir = open_directory_no_follow(dir.path()).unwrap();
        let checksum: [u8; 32] = Sha256::digest(b"bytes").into();
        assert!(
            copy_immutable_object(&source_dir, "source", &target_dir, "object", 5, checksum)
                .is_err()
        );
        assert!(!std::fs::read_dir(dir.path()).unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".object.tmp-")
        }));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn matching_repository_object_can_be_reused() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("source"), b"stable-object").unwrap();
        let directory = open_directory_no_follow(dir.path()).unwrap();
        let checksum: [u8; 32] = Sha256::digest(b"stable-object").into();
        assert!(
            !copy_or_reuse_object(
                &directory, "source", &directory, "object", 13, checksum, true
            )
            .unwrap()
        );
        use std::os::unix::fs::MetadataExt;
        assert_eq!(
            std::fs::metadata(dir.path().join("source")).unwrap().ino(),
            std::fs::metadata(dir.path().join("object")).unwrap().ino()
        );
        assert!(
            copy_or_reuse_object(
                &directory, "source", &directory, "object", 13, checksum, false
            )
            .unwrap()
        );
        assert!(reuse_matching_object(&directory, "object", 12, checksum).is_err());
        assert!(reuse_matching_object(&directory, "object", 13, [0; 32]).is_err());
    }

    #[test]
    fn derived_object_names_are_stable_and_typed() {
        let name = derived_object_name(RepositoryObjectKind::Sst, 7, [0xab; 32]);
        assert_eq!(name, format!("sst-7-{}", "ab".repeat(32)));
        assert!(derived_object_name(RepositoryObjectKind::Vlog, 7, [0; 32]).starts_with("vlog-7-"));
    }

    #[test]
    fn gc_compaction_v2_round_trips_metadata() {
        let metadata = crate::manifest::ImmutableFileMetadata {
            kind: crate::manifest::ImmutableFileKind::Vlog,
            file_id: 7,
            file_size: 11,
            file_checksum: [0xcd; 32],
        };
        let record = crate::manifest::ManifestRecord::GcCompactionV2(3, 7, 2, metadata.clone());
        let encoded = serde_json::to_vec(&record).unwrap();
        let decoded: crate::manifest::ManifestRecord = serde_json::from_slice(&encoded).unwrap();
        let crate::manifest::ManifestRecord::GcCompactionV2(_, _, _, decoded_metadata) = decoded
        else {
            panic!("unexpected manifest record variant");
        };
        assert!(decoded_metadata.matches(&metadata));
    }

    #[test]
    fn vlog_retire_record_round_trips() {
        let record = crate::manifest::ManifestRecord::VlogRetire(42);
        let encoded = serde_json::to_vec(&record).unwrap();
        let decoded: crate::manifest::ManifestRecord = serde_json::from_slice(&encoded).unwrap();
        assert!(matches!(
            decoded,
            crate::manifest::ManifestRecord::VlogRetire(42)
        ));
    }

    #[test]
    fn backup_object_validation_rejects_unsafe_identity() {
        let checksum = [1; 32];
        let valid = BackupMetadata {
            version: 2,
            backup_id: 1,
            created_at_secs: 1,
            parent_backup_id: None,
            new_object_bytes: 0,
            engine_manifest_len: 0,
            engine_manifest_checksum: [0; 32],
            objects: Some(vec![BackupObjectRef {
                kind: RepositoryObjectKind::Sst,
                source_path: "00001.sst".into(),
                object_name: derived_object_name(RepositoryObjectKind::Sst, 1, checksum),
                file_id: 1,
                file_size: 1,
                file_checksum: checksum,
            }]),
            compatibility: None,
            pitr_base: None,
            body: Vec::new(),
        };
        assert!(validate_backup_objects(&valid).is_ok());
        let mut invalid = valid;
        invalid.objects.as_mut().unwrap()[0].source_path = "../escape".into();
        assert!(validate_backup_objects(&invalid).is_err());

        invalid.version = 4;
        invalid.compatibility = Some(RestoreCompatibility {
            manifest_format_version: crate::manifest::MANIFEST_FORMAT_VERSION,
            value_separation_enabled: false,
            vlog_format_version: None,
            ttl_records_present: false,
            serializable_at_capture: false,
        });
        let object = &mut invalid.objects.as_mut().unwrap()[0];
        object.kind = RepositoryObjectKind::Vlog;
        object.source_path = "vlog/1.vlog".into();
        object.object_name = derived_object_name(RepositoryObjectKind::Vlog, 1, checksum);
        assert!(validate_backup_objects(&invalid).is_err());

        invalid.version = 3;
        invalid.compatibility = None;
        assert!(validate_backup_objects(&invalid).is_ok());
        let disabled = crate::lsm_storage::LsmStorageOptions::default_for_test();
        assert!(validate_restore_options(&invalid, &disabled).is_err());
        let mut enabled = disabled;
        enabled.value_separation = Some(crate::vlog::ValueSeparationOptions {
            enabled: true,
            ..Default::default()
        });
        assert!(validate_restore_options(&invalid, &enabled).is_ok());
    }

    #[test]
    fn backup_metadata_without_accounting_field_remains_canonical() {
        let metadata = br#"{"version":2,"backup_id":7,"created_at_secs":9,"parent_backup_id":null,"engine_manifest_len":0,"engine_manifest_checksum":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"objects":null,"body":[]}"#;
        let envelope: BackupMetadata = serde_json::from_slice(metadata).unwrap();
        assert_eq!(envelope.new_object_bytes, 0);
        assert_eq!(serde_json::to_vec(&envelope).unwrap(), metadata);
    }

    #[test]
    fn restore_snapshot_validation_rejects_unsupported_and_mismatched_formats() {
        let snapshot = |format_version| {
            serde_json::to_vec(&crate::manifest::ManifestRecord::Snapshot {
                l0_sstables: Vec::new(),
                levels: Vec::new(),
                range_only_ssts: Vec::new(),
                next_sst_id: 0,
                vlog_references: Vec::new(),
                imm_memtable_ids: Vec::new(),
                pitr_memtable_segments: Vec::new(),
                active_compaction_filters: Vec::new(),
                next_compaction_filter_id: 0,
                format_version,
                immutable_file_metadata: Vec::new(),
                pitr_state: None,
            })
            .unwrap()
        };
        let mut envelope = BackupMetadata {
            version: 3,
            backup_id: 1,
            created_at_secs: 1,
            parent_backup_id: None,
            new_object_bytes: 0,
            engine_manifest_len: 0,
            engine_manifest_checksum: [0; 32],
            objects: Some(Vec::new()),
            compatibility: None,
            pitr_base: None,
            body: Vec::new(),
        };
        assert!(validate_restore_snapshot_objects(&envelope, &snapshot(2)).is_err());

        envelope.version = 4;
        envelope.compatibility = Some(RestoreCompatibility {
            manifest_format_version: crate::manifest::MANIFEST_FORMAT_VERSION,
            value_separation_enabled: false,
            vlog_format_version: None,
            ttl_records_present: false,
            serializable_at_capture: false,
        });
        assert!(validate_restore_snapshot_objects(&envelope, &snapshot(5)).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn backup_object_validation_checks_repository_bytes() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("objects")).unwrap();
        let checksum: [u8; 32] = Sha256::digest(b"object").into();
        let name = derived_object_name(RepositoryObjectKind::Sst, 3, checksum);
        std::fs::write(dir.path().join("objects").join(&name), b"object").unwrap();
        let root = open_directory_no_follow(dir.path()).unwrap();
        let envelope = BackupMetadata {
            version: 2,
            backup_id: 1,
            created_at_secs: 1,
            parent_backup_id: None,
            new_object_bytes: 0,
            engine_manifest_len: 0,
            engine_manifest_checksum: [0; 32],
            objects: Some(vec![BackupObjectRef {
                kind: RepositoryObjectKind::Sst,
                source_path: "00003.sst".into(),
                object_name: name,
                file_id: 3,
                file_size: 6,
                file_checksum: checksum,
            }]),
            compatibility: None,
            pitr_base: None,
            body: Vec::new(),
        };
        validate_backup_objects_on_disk(&root, &envelope).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn engine_create_backup_publishes_captured_backup() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"value").unwrap();
        let info = committed(
            engine
                .create_backup(BackupOptions {
                    repository: dir.path().join("repository"),
                    use_hard_links: false,
                })
                .unwrap(),
        );
        assert_eq!(info.backup_id, 1);
        assert_eq!(info.parent_backup_id, None);
        assert_eq!(info.file_count, 1);
        assert!(info.logical_bytes > 0);
        let snapshot_bytes =
            std::fs::read(dir.path().join("repository/backups/1/ENGINE_MANIFEST")).unwrap();
        let snapshot: crate::manifest::ManifestRecord =
            serde_json::from_slice(&snapshot_bytes).unwrap();
        let crate::manifest::ManifestRecord::Snapshot {
            immutable_file_metadata,
            ..
        } = snapshot
        else {
            panic!("backup snapshot is not a manifest snapshot");
        };
        assert_eq!(immutable_file_metadata.len(), info.file_count as usize);
        let second = committed(
            engine
                .create_backup(BackupOptions {
                    repository: dir.path().join("repository"),
                    use_hard_links: false,
                })
                .unwrap(),
        );
        assert_eq!(second.backup_id, 2);
        assert_eq!(second.parent_backup_id, Some(1));
        assert_eq!(second.new_object_bytes, 0);
        let mut repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        repository.purge(1).unwrap();
        assert_eq!(repository.list_ids().unwrap(), vec![2]);
        let catalog = std::fs::read(dir.path().join("repository/BACKUP_CATALOG_LOG")).unwrap();
        let frames = read_catalog_records(catalog.as_slice()).unwrap();
        let BackupCatalogRecord::CatalogSnapshot {
            base_catalog_digest,
            committed_backups,
            ..
        } = &frames.frames[0].record
        else {
            panic!("purge did not install a catalog snapshot");
        };
        assert_ne!(*base_catalog_digest, [0; 32]);
        assert_eq!(committed_backups.len(), 1);
        assert!(committed_backups[0].engine_manifest_len.unwrap() > 0);
        assert!(committed_backups[0].file_count.unwrap() > 0);
        repository.compact().unwrap();
        assert_eq!(repository.list_ids().unwrap(), vec![2]);
        assert!(!dir.path().join("repository/backups/1").exists());
        repository.purge(1).unwrap();
        assert_eq!(repository.list_ids().unwrap(), vec![2]);
        drop(repository);
        engine.close().unwrap();
        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        let outcome = repository
            .restore(
                2,
                dir.path().join("restored"),
                crate::lsm_storage::LsmStorageOptions::default_for_test(),
            )
            .unwrap();
        assert!(matches!(outcome, RestoreOutcome::Restored));
        let restored = crate::lsm_storage::KvEngine::open(
            dir.path().join("restored"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        assert_eq!(
            restored.get(b"key").unwrap(),
            Some(bytes::Bytes::from_static(b"value"))
        );
        restored.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn backup_capture_pins_ttl_compatibility_state() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"value").unwrap();
        let capture = engine.inner.prepare_checkpoint_capture().unwrap();
        assert!(!capture.has_ttl_entries);
        engine
            .put_with_ttl(b"later", b"ttl", std::time::Duration::from_secs(60))
            .unwrap();
        assert!(!capture.has_ttl_entries);
        drop(capture);
        engine.close().unwrap();
    }

    #[cfg(all(target_os = "linux", feature = "chaos-testing"))]
    #[test]
    fn failpoint_restore_releases_repository_lock_while_materializing() {
        use crate::chaos::failpoint::FailScenario;
        use std::{sync::mpsc, time::Duration};

        let _test_lock = restore_unlock_test_hook::lock();
        let _failpoint_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"value").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.put(b"key", b"new-value").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        let target = dir.path().join("restored-lock-handoff");
        let restored_path = target.clone();
        restore_unlock_test_hook::arm("restored-lock-handoff");
        let restore = std::thread::spawn(move || {
            repository.restore(
                1,
                target,
                crate::lsm_storage::LsmStorageOptions::default_for_test(),
            )
        });
        restore_unlock_test_hook::wait();
        let (opened_tx, opened_rx) = mpsc::channel();
        let repository_path = dir.path().join("repository");
        std::thread::spawn(move || {
            let opened = BackupRepository::open(repository_path)
                .and_then(|repository| repository.purge(1))
                .is_ok();
            opened_tx.send(opened).unwrap();
        });
        assert!(opened_rx.recv_timeout(Duration::from_secs(1)).unwrap());
        restore_unlock_test_hook::release();
        assert!(matches!(
            restore.join().unwrap().unwrap(),
            RestoreOutcome::Restored
        ));
        let restored = crate::lsm_storage::KvEngine::open(
            restored_path,
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        assert_eq!(
            restored.get(b"key").unwrap(),
            Some(bytes::Bytes::from_static(b"value"))
        );
        restored.close().unwrap();
        scenario.teardown();
    }

    #[cfg(all(target_os = "linux", feature = "chaos-testing"))]
    #[test]
    fn failpoint_restore_invalidates_same_handle_before_unlock() {
        use crate::chaos::failpoint::FailScenario;
        use std::{sync::mpsc, time::Duration};

        let _test_lock = restore_unlock_test_hook::lock();
        let _failpoint_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"value").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();
        std::fs::write(dir.path().join("source"), b"source").unwrap();

        let repository =
            std::sync::Arc::new(BackupRepository::open(dir.path().join("repository")).unwrap());
        let restore_repository = std::sync::Arc::clone(&repository);
        let restore_target = dir.path().join("restored-same-handle-race");
        restore_unlock_test_hook::arm("restored-same-handle-race");
        let restore = std::thread::spawn(move || {
            restore_repository.restore(
                1,
                restore_target,
                crate::lsm_storage::LsmStorageOptions::default_for_test(),
            )
        });
        restore_unlock_test_hook::wait();
        let (result_tx, result_rx) = mpsc::channel();
        let mutation_repository = std::sync::Arc::clone(&repository);
        let source_dir = dir.path().to_path_buf();
        std::thread::spawn(move || {
            let source = open_directory_no_follow(&source_dir).unwrap();
            let checksum: [u8; 32] = Sha256::digest(b"source").into();
            result_tx
                .send(mutation_repository.publish_object(
                    &source,
                    "source",
                    RepositoryObjectKind::Sst,
                    99,
                    6,
                    checksum,
                    false,
                ))
                .unwrap();
        });
        let error = result_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("stale after restore"));
        restore_unlock_test_hook::release();
        assert!(matches!(
            restore.join().unwrap().unwrap(),
            RestoreOutcome::Restored
        ));
        scenario.teardown();
    }

    #[cfg(all(target_os = "linux", feature = "chaos-testing"))]
    #[test]
    fn failpoint_restore_serializes_same_handle_purge_through_relock() {
        use crate::chaos::failpoint::FailScenario;
        use std::{sync::mpsc, time::Duration};

        let _test_lock = restore_unlock_test_hook::lock();
        let _failpoint_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"value").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let repository =
            std::sync::Arc::new(BackupRepository::open(dir.path().join("repository")).unwrap());
        let restore_repository = std::sync::Arc::clone(&repository);
        let restore_target = dir.path().join("restore-serializes-purge");
        restore_unlock_test_hook::arm("restore-serializes-purge");
        let restore = std::thread::spawn(move || {
            restore_repository.restore(
                1,
                restore_target,
                crate::lsm_storage::LsmStorageOptions::default_for_test(),
            )
        });
        restore_unlock_test_hook::wait();

        let (purge_tx, purge_rx) = mpsc::channel();
        let purge_repository = std::sync::Arc::clone(&repository);
        let purge = std::thread::spawn(move || {
            purge_tx.send(purge_repository.purge(1)).unwrap();
        });
        let (second_restore_tx, second_restore_rx) = mpsc::channel();
        let second_restore_repository = std::sync::Arc::clone(&repository);
        let second_restore_target = dir.path().join("second-concurrent-restore");
        let second_restore = std::thread::spawn(move || {
            second_restore_tx
                .send(second_restore_repository.restore(
                    1,
                    second_restore_target,
                    crate::lsm_storage::LsmStorageOptions::default_for_test(),
                ))
                .unwrap();
        });
        let (list_tx, list_rx) = mpsc::channel();
        let list_repository = std::sync::Arc::clone(&repository);
        let list = std::thread::spawn(move || {
            list_tx.send(list_repository.list_ids()).unwrap();
        });
        let (verify_tx, verify_rx) = mpsc::channel();
        let verify_repository = std::sync::Arc::clone(&repository);
        let verify = std::thread::spawn(move || {
            verify_tx.send(verify_repository.verify(1)).unwrap();
        });
        assert!(matches!(
            purge_rx.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        assert!(matches!(
            second_restore_rx.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        assert!(matches!(
            list_rx.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        assert!(matches!(
            verify_rx.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));

        restore_unlock_test_hook::release();
        assert!(matches!(
            restore.join().unwrap().unwrap(),
            RestoreOutcome::Restored
        ));
        let error = purge_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("stale after restore"));
        let error = second_restore_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("stale after restore"));
        assert_eq!(
            list_rx
                .recv_timeout(Duration::from_secs(1))
                .unwrap()
                .unwrap(),
            vec![1]
        );
        verify_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap();
        purge.join().unwrap();
        second_restore.join().unwrap();
        list.join().unwrap();
        verify.join().unwrap();
        scenario.teardown();
    }

    #[cfg(all(target_os = "linux", feature = "chaos-testing"))]
    #[test]
    fn failpoint_restore_panic_after_unlock_reacquires_repository_lock() {
        use crate::chaos::failpoint::{self, FailScenario};
        use std::{sync::mpsc, time::Duration};

        let _restore_lock = restore_unlock_test_hook::lock();
        let _failpoint_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let scenario = FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"value").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let repository =
            std::sync::Arc::new(BackupRepository::open(dir.path().join("repository")).unwrap());
        let restore_repository = std::sync::Arc::clone(&repository);
        let restore_target = dir.path().join("restore-panic-relock");
        restore_unlock_test_hook::arm("restore-panic-relock");
        failpoint::cfg("backup.restore.after_unlock", "panic").unwrap();
        let restore = std::thread::spawn(move || {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                restore_repository.restore(
                    1,
                    restore_target,
                    crate::lsm_storage::LsmStorageOptions::default_for_test(),
                )
            }))
        });
        restore_unlock_test_hook::wait();
        restore_unlock_test_hook::release();
        assert!(restore.join().unwrap().is_err());
        failpoint::cfg("backup.restore.after_unlock", "off").unwrap();

        assert_eq!(repository.list_ids().unwrap(), vec![1]);
        let (opened_tx, opened_rx) = mpsc::channel();
        let repository_path = dir.path().join("repository");
        let opener = std::thread::spawn(move || {
            let opened = BackupRepository::open(repository_path).is_ok();
            opened_tx.send(opened).unwrap();
        });
        assert!(matches!(
            opened_rx.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        drop(repository);
        assert!(opened_rx.recv_timeout(Duration::from_secs(1)).unwrap());
        opener.join().unwrap();
        scenario.teardown();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn restore_invalidates_repository_handle_for_mutation() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"value").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        repository
            .restore(
                1,
                dir.path().join("restored"),
                crate::lsm_storage::LsmStorageOptions::default_for_test(),
            )
            .unwrap();
        assert!(repository.purge(1).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn engine_create_backup_with_outcome_reports_commit() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let outcome = engine
            .create_backup_with_outcome(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        assert!(matches!(outcome, BackupOutcome::Committed(_)));
        engine.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn engine_create_backup_rfc_named_outcome_reports_commit() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let outcome = engine
            .create_backup_outcome(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        assert!(matches!(outcome, CreateBackupOutcome::Committed(_)));
        engine.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn bootstrap_publication_error_reports_repository_without_backup() {
        let repository = PathBuf::from("repository");
        let outcome = backup_outcome_from_error(
            repository.clone(),
            anyhow::Error::new(RepositoryBootstrapPublicationError {
                source: std::io::Error::from_raw_os_error(libc::EIO).into(),
            }),
        )
        .unwrap();
        let BackupOutcome::RepositoryPublishedButNotDurable {
            repository: reported,
            error,
        } = outcome
        else {
            panic!("expected repository durability outcome");
        };
        assert_eq!(reported, repository);
        assert_eq!(
            error.kind(),
            std::io::Error::from_raw_os_error(libc::EIO).kind()
        );
        assert_eq!(error.raw_os_error(), Some(libc::EIO));

        let outcome = sync_outcome(BackupOutcome::RepositoryPublishedButNotDurable {
            repository: repository.clone(),
            error: std::io::Error::from_raw_os_error(libc::ENOSPC),
        })
        .unwrap();
        let CreateBackupOutcome::RepositoryPublishedButNotDurable {
            repository: reported,
            error,
        } = outcome
        else {
            panic!("expected synchronous repository durability outcome");
        };
        assert_eq!(reported, repository);
        assert_eq!(error.kind(), std::io::ErrorKind::StorageFull);
        assert_eq!(error.raw_os_error(), Some(libc::ENOSPC));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn commit_publication_outcomes_preserve_backup_info() {
        let info = BackupInfo {
            backup_id: 7,
            created_at_secs: 11,
            parent_backup_id: Some(6),
            logical_bytes: 13,
            file_count: 2,
            new_object_bytes: 5,
        };
        let outcome = backup_outcome_from_error(
            PathBuf::from("repository"),
            anyhow::Error::new(CommitPublicationError {
                id: info.backup_id,
                info: Some(info.clone()),
                kind: CommitFailureKind::CommitPublishedButNotDurable,
                source: std::io::Error::from_raw_os_error(libc::EIO).into(),
                revalidation_error: None,
            }),
        )
        .unwrap();
        let BackupOutcome::CommitPublishedButNotDurable {
            info: reported,
            error,
        } = outcome
        else {
            panic!("expected asynchronous commit durability outcome");
        };
        assert_eq!(reported, info);
        assert_eq!(
            error.kind(),
            std::io::Error::from_raw_os_error(libc::EIO).kind()
        );
        assert_eq!(error.raw_os_error(), Some(libc::EIO));

        let outcome = sync_outcome(BackupOutcome::CommitPublishedButNotDurable {
            info: info.clone(),
            error: std::io::Error::from_raw_os_error(libc::ENOSPC),
        })
        .unwrap();
        let CreateBackupOutcome::CommitPublishedButNotDurable {
            info: reported,
            error,
        } = outcome
        else {
            panic!("expected synchronous commit durability outcome");
        };
        assert_eq!(reported, info);
        assert_eq!(error.kind(), std::io::ErrorKind::StorageFull);
        assert_eq!(error.raw_os_error(), Some(libc::ENOSPC));

        let outcome = backup_outcome_from_error(
            PathBuf::from("repository"),
            anyhow::Error::new(CommitPublicationError {
                id: info.backup_id,
                info: Some(info.clone()),
                kind: CommitFailureKind::CommitDurabilityUnknown,
                source: anyhow!("catalog fsync failed"),
                revalidation_error: Some(anyhow!("catalog replay was inconclusive")),
            }),
        )
        .unwrap();
        assert!(matches!(
            outcome,
            BackupOutcome::CommitPublicationUnknown {
                info: reported,
                ..
            } if reported == info
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn attempt_object_cleanup_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        std::fs::write(dir.path().join("source-object"), b"stable-object").unwrap();
        let checksum: [u8; 32] = Sha256::digest(b"stable-object").into();
        let created = repository
            .publish_object(
                &parent,
                "source-object",
                RepositoryObjectKind::Sst,
                1,
                13,
                checksum,
                false,
            )
            .unwrap();
        assert!(!created);
        let name = derived_object_name(RepositoryObjectKind::Sst, 1, checksum);
        repository
            .remove_objects(std::slice::from_ref(&name))
            .unwrap();
        repository
            .remove_objects(std::slice::from_ref(&name))
            .unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn staging_cleanup_reports_missing_backup() {
        let dir = tempfile::tempdir().unwrap();
        let parent = open_directory_no_follow(dir.path()).unwrap();
        bootstrap_repository(&parent, "repository").unwrap();
        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        let error = cleanup_staging_backup(&repository.root, "missing-staging").unwrap_err();
        assert!(error.to_string().contains("failed to open"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn restore_wal_backup_reopens_with_compatible_options() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let options = crate::lsm_storage::LsmStorageOptions {
            enable_wal: true,
            ..crate::lsm_storage::LsmStorageOptions::default_for_test()
        };
        let engine =
            crate::lsm_storage::KvEngine::open(dir.path().join("db"), options.clone()).unwrap();
        engine.put(b"wal-key", b"wal-value").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        repository
            .restore(1, dir.path().join("restored"), options.clone())
            .unwrap();
        let restored =
            crate::lsm_storage::KvEngine::open(dir.path().join("restored"), options).unwrap();
        assert_eq!(
            restored.get(b"wal-key").unwrap(),
            Some(bytes::Bytes::from_static(b"wal-value"))
        );
        restored.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn restore_vlog_backup_reopens_with_compatible_options() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let options = crate::lsm_storage::LsmStorageOptions {
            value_separation: Some(crate::vlog::ValueSeparationOptions {
                enabled: true,
                min_value_size: 16,
                ..crate::vlog::ValueSeparationOptions::default()
            }),
            ..crate::lsm_storage::LsmStorageOptions::default_for_test()
        };
        let engine =
            crate::lsm_storage::KvEngine::open(dir.path().join("db"), options.clone()).unwrap();
        let value = b"value-large-enough-for-vlog";
        engine.put(b"vlog-key", value).unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        repository
            .restore(1, dir.path().join("restored"), options.clone())
            .unwrap();
        let restored =
            crate::lsm_storage::KvEngine::open(dir.path().join("restored"), options).unwrap();
        assert_eq!(
            restored.get(b"vlog-key").unwrap(),
            Some(bytes::Bytes::from_static(value))
        );
        restored.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn restore_rejects_incompatible_value_separation_before_publication() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let options = crate::lsm_storage::LsmStorageOptions::default_for_test();
        let engine = crate::lsm_storage::KvEngine::open(dir.path().join("db"), options).unwrap();
        engine.put(b"key", b"value").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let mut incompatible = crate::lsm_storage::LsmStorageOptions::default_for_test();
        incompatible.value_separation = Some(crate::vlog::ValueSeparationOptions {
            enabled: true,
            ..Default::default()
        });
        let target = dir.path().join("restored");
        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        assert!(repository.restore(1, &target, incompatible).is_err());
        assert!(!target.exists());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn restore_range_tombstone_backup_reopens_with_tombstone() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let options = crate::lsm_storage::LsmStorageOptions::default_for_test();
        let engine =
            crate::lsm_storage::KvEngine::open(dir.path().join("db"), options.clone()).unwrap();
        engine.put(b"k1", b"v1").unwrap();
        engine.put(b"k2", b"v2").unwrap();
        engine.put(b"k3", b"v3").unwrap();
        engine.delete_range(b"k2", b"k3").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        repository
            .restore(1, dir.path().join("restored"), options.clone())
            .unwrap();
        let restored =
            crate::lsm_storage::KvEngine::open(dir.path().join("restored"), options).unwrap();
        assert_eq!(
            restored.get(b"k1").unwrap(),
            Some(bytes::Bytes::from_static(b"v1"))
        );
        assert_eq!(restored.get(b"k2").unwrap(), None);
        assert_eq!(
            restored.get(b"k3").unwrap(),
            Some(bytes::Bytes::from_static(b"v3"))
        );
        restored.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn restore_ttl_backup_reopens_with_live_ttl_entry() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let options = crate::lsm_storage::LsmStorageOptions::default_for_test();
        let engine =
            crate::lsm_storage::KvEngine::open(dir.path().join("db"), options.clone()).unwrap();
        engine
            .put_with_ttl(b"ttl-key", b"ttl-value", std::time::Duration::from_secs(60))
            .unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        repository
            .restore(1, dir.path().join("restored"), options.clone())
            .unwrap();
        let restored =
            crate::lsm_storage::KvEngine::open(dir.path().join("restored"), options).unwrap();
        assert_eq!(
            restored.get(b"ttl-key").unwrap(),
            Some(bytes::Bytes::from_static(b"ttl-value"))
        );
        restored.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn restore_serializable_backup_reopens_with_compatible_options() {
        #[cfg(feature = "chaos-testing")]
        let _test_lock = BACKUP_FAILPOINT_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let options = crate::lsm_storage::LsmStorageOptions {
            serializable: true,
            ..crate::lsm_storage::LsmStorageOptions::default_for_test()
        };
        let engine =
            crate::lsm_storage::KvEngine::open(dir.path().join("db"), options.clone()).unwrap();
        let txn = engine.new_txn().unwrap();
        txn.put(b"txn-key", b"txn-value").unwrap();
        txn.commit().unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let repository = BackupRepository::open(dir.path().join("repository")).unwrap();
        repository
            .restore(1, dir.path().join("restored"), options.clone())
            .unwrap();
        let restored =
            crate::lsm_storage::KvEngine::open(dir.path().join("restored"), options).unwrap();
        assert_eq!(
            restored.get(b"txn-key").unwrap(),
            Some(bytes::Bytes::from_static(b"txn-value"))
        );
        restored.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn engine_create_backup_async_with_outcome_reports_commit() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let outcome = crate::block_on(engine.create_backup_async_with_outcome(BackupOptions {
            repository: dir.path().join("repository"),
            use_hard_links: false,
        }))
        .unwrap();
        assert!(matches!(outcome, BackupOutcome::Committed(_)));
        engine.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn engine_create_backup_async_rfc_named_outcome_reports_commit() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let outcome = crate::block_on(engine.create_backup_async_outcome(BackupOptions {
            repository: dir.path().join("repository"),
            use_hard_links: false,
        }))
        .unwrap();
        assert!(matches!(outcome, CreateBackupOutcome::Committed(_)));
        engine.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn engine_create_backup_task_eagerly_dispatches() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let outcome = crate::block_on(async {
            let task = engine
                .create_backup_task(BackupOptions {
                    repository: dir.path().join("repository"),
                    use_hard_links: false,
                })
                .unwrap();
            task.await
        })
        .unwrap();
        assert!(matches!(outcome, BackupOutcome::Committed(_)));
        engine.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn engine_create_backup_task_cancel_is_terminal() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let outcome = crate::block_on(async {
            let task = engine
                .create_backup_task(BackupOptions {
                    repository: dir.path().join("repository"),
                    use_hard_links: false,
                })
                .unwrap();
            task.cancel();
            task.await
        })
        .unwrap();
        assert!(matches!(
            outcome,
            BackupOutcome::CancelledBeforeCommit | BackupOutcome::CommittedAfterCancellation(_)
        ));
        engine.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn backup_task_is_send() {
        fn assert_send<T: Send>() {}
        assert_send::<BackupTask>();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn backup_task_without_runtime_returns_error() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let error = engine
            .create_backup_task(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap_err();
        assert!(error.to_string().contains("requires a Tokio runtime"));
        engine.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn backup_cancellation_handle_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<BackupCancellationHandle>();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn backup_cancellation_handle_can_cancel_from_another_thread() {
        let _test_lock = COMMIT_DECISION_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let outcome = crate::block_on(async {
            let task = engine
                .create_backup_task(BackupOptions {
                    repository: dir.path().join("repository"),
                    use_hard_links: false,
                })
                .unwrap();
            let token = task.control.barrier_token;
            commit_decision_test_hook::arm(token, 1);
            let cancellation = task.cancellation_handle();
            let join = tokio::spawn(task);
            let entered = tokio::task::spawn_blocking(move || {
                commit_decision_test_hook::wait_until_entered(token, 1)
            });
            entered.await.unwrap();
            std::thread::spawn(move || cancellation.cancel())
                .join()
                .unwrap();
            commit_decision_test_hook::release(token, 1);
            join.await.unwrap()
        })
        .unwrap();
        assert!(matches!(outcome, BackupOutcome::CancelledBeforeCommit));
        engine.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cancellation_before_commit_decision_is_deterministic() {
        let _test_lock = COMMIT_DECISION_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let outcome = crate::block_on(async {
            let task = engine
                .create_backup_task(BackupOptions {
                    repository: dir.path().join("repository"),
                    use_hard_links: false,
                })
                .unwrap();
            let token = task.control.barrier_token;
            commit_decision_test_hook::arm(token, 1);
            let cancellation = task.cancellation_handle();
            let join = tokio::spawn(task);
            let entered = tokio::task::spawn_blocking(move || {
                commit_decision_test_hook::wait_until_entered(token, 1)
            });
            entered.await.unwrap();
            cancellation.cancel();
            commit_decision_test_hook::release(token, 1);
            join.await.unwrap()
        })
        .unwrap();
        assert!(matches!(outcome, BackupOutcome::CancelledBeforeCommit));
        engine.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cancellation_before_commit_preserves_pending_cleanup_error() {
        let _test_lock = COMMIT_DECISION_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let repository_path = dir.path().join("repository");
        let blocker_path = repository_path.join("backups/1/block-cleanup");
        let result = crate::block_on(async {
            let task = engine
                .create_backup_task(BackupOptions {
                    repository: repository_path.clone(),
                    use_hard_links: false,
                })
                .unwrap();
            let token = task.control.barrier_token;
            commit_decision_test_hook::arm(token, 1);
            let cancellation = task.cancellation_handle();
            let join = tokio::spawn(task);
            tokio::task::spawn_blocking(move || {
                commit_decision_test_hook::wait_until_entered(token, 1)
            })
            .await
            .unwrap();
            // The backup directory is published before the commit decision.
            // An unexpected child makes rollback fail with ENOTEMPTY.
            std::fs::write(&blocker_path, b"preserve cleanup failure").unwrap();
            cancellation.cancel();
            commit_decision_test_hook::release(token, 1);
            join.await.unwrap()
        });
        engine.close().unwrap();

        let error = result.expect_err("cancellation must report incomplete rollback");
        let detail = format!("{error:#}");
        assert!(detail.contains("pending rollback failed"), "{detail}");
        assert!(detail.contains("backup cancelled"), "{detail}");
        assert!(blocker_path.exists());
        std::fs::remove_file(blocker_path).unwrap();
        let repository = BackupRepository::open(&repository_path).unwrap();
        assert!(repository.list_info().unwrap().is_empty());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cancellation_after_commit_decision_is_deterministic() {
        let _test_lock = COMMIT_DECISION_TEST_LOCK.lock();
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let outcome = crate::block_on(async {
            let task = engine
                .create_backup_task(BackupOptions {
                    repository: dir.path().join("repository"),
                    use_hard_links: false,
                })
                .unwrap();
            let token = task.control.barrier_token;
            commit_decision_test_hook::arm_after(token, 1);
            let cancellation = task.cancellation_handle();
            let join = tokio::spawn(task);
            let entered = tokio::task::spawn_blocking(move || {
                commit_decision_test_hook::wait_after(token, 1)
            });
            entered.await.unwrap();
            cancellation.cancel();
            commit_decision_test_hook::release_after(token, 1);
            join.await.unwrap()
        })
        .unwrap();
        assert!(matches!(
            outcome,
            BackupOutcome::CommittedAfterCancellation(_)
        ));
        engine.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn engine_create_backup_async_publishes_backup() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"async-key", b"async-value").unwrap();
        let info = committed_async(
            crate::block_on(async {
                let task = engine.create_backup_async(BackupOptions {
                    repository: dir.path().join("repository"),
                    use_hard_links: false,
                });
                task.await
            })
            .unwrap(),
        );
        assert_eq!(info.backup_id, 1);
        engine.close().unwrap();
    }

    #[test]
    fn replay_allows_next_high_water_after_abandoned_reservation() {
        let first = BackupCatalogRecord::BackupIdHighWatermark {
            sequence: 1,
            backup_id: 1,
        };
        let second = BackupCatalogRecord::BackupIdHighWatermark {
            sequence: 2,
            backup_id: 2,
        };
        let first_payload = encode_catalog_payload(&first).unwrap();
        let second_payload = encode_catalog_payload(&second).unwrap();
        let frames = CatalogFrames {
            frames: vec![
                CatalogFrame {
                    record: first,
                    payload: first_payload,
                    start_offset: 0,
                },
                CatalogFrame {
                    record: second,
                    payload: second_payload,
                    start_offset: 1,
                },
            ],
            last_complete_offset: 2,
            torn_tail: false,
        };
        let replay = replay_catalog(&frames).unwrap();
        assert_eq!(replay.backup_id_high_watermark, 2);
    }

    #[test]
    fn replay_snapshot_preserves_high_water_and_backups() {
        let record = BackupCatalogRecord::CatalogSnapshot {
            sequence: 1,
            base_catalog_digest: [0; 32],
            backup_id_high_watermark: 10,
            committed_backups: vec![CatalogBackupSnapshot {
                backup_id: 5,
                parent_backup_id: None,
                backup_metadata_checksum: [7; 32],
                engine_manifest_len: None,
                engine_manifest_checksum: None,
                created_at_secs: None,
                logical_bytes: None,
                new_object_bytes: None,
                file_count: None,
            }],
        };
        let payload = encode_catalog_payload(&record).unwrap();
        let frames = CatalogFrames {
            frames: vec![CatalogFrame {
                record,
                payload,
                start_offset: 0,
            }],
            last_complete_offset: 1,
            torn_tail: false,
        };
        let replay = replay_catalog(&frames).unwrap();
        assert_eq!(replay.backup_id_high_watermark, 10);
        assert_eq!(replay.committed_backup_ids, vec![5]);
        assert_eq!(
            replay.committed_backups[0].backup_metadata_checksum,
            [7; 32]
        );
    }

    #[test]
    fn replay_rejects_snapshot_after_catalog_records() {
        let high_water = BackupCatalogRecord::BackupIdHighWatermark {
            sequence: 1,
            backup_id: 1,
        };
        let prepare = BackupCatalogRecord::PrepareBackup {
            sequence: 2,
            backup_id: 1,
            parent_backup_id: None,
            backup_metadata_checksum: [7; 32],
        };
        let commit = BackupCatalogRecord::CommitBackup {
            sequence: 3,
            backup_id: 1,
            prepare_sequence: 2,
            prepare_digest: prepare_payload_digest(&encode_catalog_payload(&prepare).unwrap()),
        };
        let snapshot = BackupCatalogRecord::CatalogSnapshot {
            sequence: 4,
            base_catalog_digest: [0; 32],
            backup_id_high_watermark: 1,
            committed_backups: vec![CatalogBackupSnapshot {
                backup_id: 1,
                parent_backup_id: None,
                backup_metadata_checksum: [7; 32],
                engine_manifest_len: None,
                engine_manifest_checksum: None,
                created_at_secs: None,
                logical_bytes: None,
                new_object_bytes: None,
                file_count: None,
            }],
        };
        let mut bytes = Vec::new();
        for record in [&high_water, &prepare, &commit, &snapshot] {
            append_catalog_record(&mut bytes, record).unwrap();
        }
        let frames = read_catalog_records(bytes.as_slice()).unwrap();
        assert!(replay_catalog(&frames).is_err());
    }

    #[test]
    fn replay_rejects_second_or_zero_sequence_snapshot() {
        let snapshot = |sequence| BackupCatalogRecord::CatalogSnapshot {
            sequence,
            base_catalog_digest: [0; 32],
            backup_id_high_watermark: 0,
            committed_backups: Vec::new(),
        };
        let mut bytes = Vec::new();
        append_catalog_record(&mut bytes, &snapshot(7)).unwrap();
        append_catalog_record(&mut bytes, &snapshot(8)).unwrap();
        let frames = read_catalog_records(bytes.as_slice()).unwrap();
        assert!(replay_catalog(&frames).is_err());

        let record = snapshot(0);
        let frames = CatalogFrames {
            frames: vec![CatalogFrame {
                payload: encode_catalog_payload(&record).unwrap(),
                record,
                start_offset: 0,
            }],
            last_complete_offset: 1,
            torn_tail: false,
        };
        assert!(replay_catalog(&frames).is_err());
    }

    #[test]
    fn replay_rejects_snapshot_with_low_high_water() {
        let first = BackupCatalogRecord::CatalogSnapshot {
            sequence: 1,
            base_catalog_digest: [0; 32],
            backup_id_high_watermark: 5,
            committed_backups: vec![CatalogBackupSnapshot {
                backup_id: 5,
                parent_backup_id: None,
                backup_metadata_checksum: [7; 32],
                engine_manifest_len: None,
                engine_manifest_checksum: None,
                created_at_secs: None,
                logical_bytes: None,
                new_object_bytes: None,
                file_count: None,
            }],
        };
        let second = BackupCatalogRecord::CatalogSnapshot {
            sequence: 2,
            base_catalog_digest: [0; 32],
            backup_id_high_watermark: 4,
            committed_backups: Vec::new(),
        };
        let first_payload = encode_catalog_payload(&first).unwrap();
        let second_payload = encode_catalog_payload(&second).unwrap();
        let frames = CatalogFrames {
            frames: vec![
                CatalogFrame {
                    record: first,
                    payload: first_payload,
                    start_offset: 0,
                },
                CatalogFrame {
                    record: second,
                    payload: second_payload,
                    start_offset: 1,
                },
            ],
            last_complete_offset: 2,
            torn_tail: false,
        };
        assert!(replay_catalog(&frames).is_err());
    }

    #[test]
    fn replay_rejects_snapshot_with_duplicate_backups() {
        let backup = CatalogBackupSnapshot {
            backup_id: 5,
            parent_backup_id: None,
            backup_metadata_checksum: [7; 32],
            engine_manifest_len: None,
            engine_manifest_checksum: None,
            created_at_secs: None,
            logical_bytes: None,
            new_object_bytes: None,
            file_count: None,
        };
        let record = BackupCatalogRecord::CatalogSnapshot {
            sequence: 1,
            base_catalog_digest: [0; 32],
            backup_id_high_watermark: 5,
            committed_backups: vec![backup.clone(), backup],
        };
        let payload = encode_catalog_payload(&record).unwrap();
        let frames = CatalogFrames {
            frames: vec![CatalogFrame {
                record,
                payload,
                start_offset: 0,
            }],
            last_complete_offset: 1,
            torn_tail: false,
        };
        assert!(replay_catalog(&frames).is_err());
    }

    #[test]
    fn replay_rejects_snapshot_with_invalid_parent_chain() {
        let record = BackupCatalogRecord::CatalogSnapshot {
            sequence: 1,
            base_catalog_digest: [0; 32],
            backup_id_high_watermark: 5,
            committed_backups: vec![CatalogBackupSnapshot {
                backup_id: 5,
                parent_backup_id: Some(5),
                backup_metadata_checksum: [7; 32],
                engine_manifest_len: None,
                engine_manifest_checksum: None,
                created_at_secs: None,
                logical_bytes: None,
                new_object_bytes: None,
                file_count: None,
            }],
        };
        let payload = encode_catalog_payload(&record).unwrap();
        let frames = CatalogFrames {
            frames: vec![CatalogFrame {
                record,
                payload,
                start_offset: 0,
            }],
            last_complete_offset: 1,
            torn_tail: false,
        };
        assert!(replay_catalog(&frames).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reopen_rejects_missing_retained_backup_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"value").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();
        std::fs::remove_file(dir.path().join("repository/backups/1/ENGINE_MANIFEST")).unwrap();
        assert!(BackupRepository::open(dir.path().join("repository")).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reopen_rejects_missing_retained_object() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"value").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();
        let object = std::fs::read_dir(dir.path().join("repository/objects"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        std::fs::remove_file(object).unwrap();
        assert!(BackupRepository::open(dir.path().join("repository")).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reopen_rejects_corrupt_retained_object() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"key", b"value").unwrap();
        engine
            .create_backup(BackupOptions {
                repository: dir.path().join("repository"),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();
        let object = std::fs::read_dir(dir.path().join("repository/objects"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        std::fs::write(object, b"corrupt").unwrap();
        assert!(BackupRepository::open(dir.path().join("repository")).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v9_retention_snapshot_is_supported_by_backup_paths() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path().join("db"),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"k", b"v").unwrap();
        let repo_path = dir.path().join("repository");
        engine
            .create_backup(BackupOptions {
                repository: repo_path.clone(),
                use_hard_links: false,
            })
            .unwrap();
        engine.close().unwrap();

        let repo_id = [0x10; 16];
        let timeline = crate::pitr::TimelineId([0x11; 16]);
        let epoch = crate::pitr::ArchiveEpochId([0x12; 16]);
        let incarnation = [0x13; 16];
        let predecessor = crate::pitr::ArchiveChainAnchor::Genesis {
            archive_epoch_id: epoch,
        };
        let header = crate::wal::v9::WalV9Header {
            timeline_id: timeline,
            archive_epoch_id: epoch,
            segment_id: crate::pitr::SegmentId(1),
            predecessor,
            incarnation,
            flags: 0,
            lane_id: 0,
            lane_count: 0,
        };
        let logical_anchor = crate::wal::v9::LogicalSegmentAnchor {
            segment_id: 1,
            incarnation,
            ticket_end: 0,
            durable_end: 4096,
            last_commit_ts: 0,
            prefix_digest: header.initial_prefix_digest().unwrap(),
            terminal_frontier_digest: [0x22; 32],
        };
        let anchor = header.segment_anchor_v9(&logical_anchor).unwrap();
        let v9_seg = crate::pitr::catalog::ArchiveSegmentMetadata {
            key: crate::pitr::catalog::SegmentKey {
                repository_id: repo_id,
                timeline_id: timeline,
                archive_epoch_id: epoch,
                segment_id: crate::pitr::SegmentId(1),
            },
            wal_header_flags: 0,
            lane_id: 0,
            lane_count: 0,
            logical_anchor,
            anchor,
            predecessor,
            wal_digest: [0x33; 32],
            index_digest: [0x44; 32],
            wal_bytes: logical_anchor.sealed_end().unwrap(),
            batch_count: 0,
            logical_bytes: 0,
            first_commit_ts: None,
            last_commit_ts: None,
            source_identity: [0x55; 32],
        };
        let snapshot = crate::pitr::catalog::RetentionSnapshot {
            repository_id: repo_id,
            replaced_prefix_high_water: 1,
            replaced_prefix_digest: [0x66; 32],
            chain_starts: Vec::new(),
            segments: Vec::new(),
            breaks: Vec::new(),
            retention_cutoff: None,
            oldest_advertised_commit_ts: None,
            backup_catalog_high_water: 0,
            backup_catalog_digest: [0; 32],
            v9_chain_starts: Vec::new(),
            v9_segments: vec![v9_seg],
            v9_breaks: Vec::new(),
        };
        let encoded = crate::pitr::catalog::encode_catalog(&[
            crate::pitr::catalog::PitrCatalogRecord::RetentionSnapshot(snapshot),
        ])
        .unwrap();
        std::fs::write(repo_path.join("PITR_CATALOG_LOG"), encoded).unwrap();
        std::fs::create_dir_all(repo_path.join("wal")).unwrap();

        let repo = BackupRepository::open(&repo_path).unwrap();
        let report = repo
            .verify_pitr(crate::pitr::api::VerifyPitrOptions {
                depth: crate::pitr::api::VerifyPitrDepth::Shallow,
                selector: None,
                cursor: None,
                page_size: std::num::NonZeroUsize::new(10).unwrap(),
            })
            .unwrap();
        assert_eq!(
            report
                .first_failure
                .map(|f| (f.expected_segment_id, f.kind)),
            Some((Some(1), crate::pitr::api::SegmentFailureKind::Missing))
        );
        assert_eq!(repo.pitr_storage_accounting().unwrap(), (0, 0));
        assert!(repo.load_pitr_base_intervals(None).unwrap().is_empty());
        let purge_outcome = repo
            .purge_pitr(crate::pitr::api::PitrRetentionPolicy {
                minimum_window: std::time::Duration::from_secs(60),
                retain_timelines: std::num::NonZeroUsize::new(1).unwrap(),
                retain_base_backups: std::num::NonZeroUsize::new(1).unwrap(),
            })
            .unwrap();
        assert!(matches!(
            purge_outcome,
            crate::pitr::api::PitrPurgeOutcome::Purged(_)
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v9_multi_lane_verify_pitr_shallow_and_deep_detects_missing_and_corrupt_objects()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = dir.path().join("db");
        let repo_path = dir.path().join("repo");
        let opts = crate::lsm_storage::LsmStorageOptions {
            enable_wal: true,
            pitr_repository: Some(repo_path.clone()),
            pitr_writer_format: crate::PitrWriterFormat::V9,
            wal_v8_lane_count: 2,
            ..crate::lsm_storage::LsmStorageOptions::default_for_test()
        };
        let engine = match crate::wal::v8::multi_lane::with_test_wal_v8_worker_count(2, || {
            crate::lsm_storage::KvEngine::open_with_wal_io_mode(
                &db,
                opts,
                crate::wal::WalIoMode::Parallel,
            )
        }) {
            Ok(e) => e,
            Err(e) if crate::tests::harness::is_io_uring_unavailable_error(&e) => return Ok(()),
            Err(e) => return Err(e),
        };
        crate::wal::v8::multi_lane::with_test_wal_v8_worker_count(2, || {
            engine.enable_pitr(crate::pitr::api::PitrOptions {
                repository: repo_path.clone(),
                config: crate::pitr::api::PersistedPitrConfig {
                    archive_interval: std::time::Duration::from_secs(3600),
                    max_segment_bytes: 512 * 1024,
                    max_unarchived_bytes: 16 * 1024 * 1024,
                    max_source_spool_bytes: 16 * 1024 * 1024,
                },
                runtime: crate::pitr::api::PitrRuntimeOptions::default(),
            })
        })?;
        for i in 0..8_u32 {
            engine.put(
                format!("v9-ver-{i:04}").as_bytes(),
                format!("val-{i:04}").as_bytes(),
            )?;
        }
        assert!(matches!(
            engine.create_recovery_point()?,
            crate::pitr::api::RecoveryPointOutcome::Durable(_)
        ));
        for i in 8..16_u32 {
            engine.put(
                format!("v9-ver-{i:04}").as_bytes(),
                format!("val-{i:04}").as_bytes(),
            )?;
        }
        assert!(matches!(
            engine.create_recovery_point()?,
            crate::pitr::api::RecoveryPointOutcome::Durable(_)
        ));
        engine.close()?;
        drop(engine);

        let repo = BackupRepository::open(&repo_path)?;
        // Paginated deep verification succeeds across all V9 segments.
        let mut cursor = None;
        let mut pages = 0_usize;
        loop {
            let report = repo.verify_pitr(crate::pitr::api::VerifyPitrOptions {
                depth: crate::pitr::api::VerifyPitrDepth::Deep {
                    sampled_targets: std::num::NonZeroUsize::new(1).unwrap(),
                },
                selector: None,
                cursor,
                page_size: std::num::NonZeroUsize::new(1).unwrap(),
            })?;
            assert!(
                report.first_failure.is_none(),
                "unexpected failure in deep verify: {:?}",
                report.first_failure
            );
            pages += 1;
            cursor = report.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        assert!(pages >= 4, "expected at least 4 V9 segments verified");

        let replay = crate::pitr::catalog::replay_catalog(&std::fs::read(
            repo_path.join("PITR_CATALOG_LOG"),
        )?)?;
        let first_v9 = replay
            .records
            .iter()
            .find_map(|r| match r {
                crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 { metadata } => {
                    Some(metadata.as_ref().clone())
                }
                _ => None,
            })
            .expect("expected CommitSegmentV9 record");
        let idx_path = repo_path
            .join("wal")
            .join(crate::pitr::archive::archive_object_name(
                first_v9.key.timeline_id,
                first_v9.key.archive_epoch_id,
                first_v9.key.segment_id,
                crate::pitr::archive::ArchiveObjectKind::Index,
                first_v9.index_digest,
            ));
        let orig_idx = std::fs::read(&idx_path)?;
        let mut bad_idx = orig_idx.clone();
        let last = bad_idx.len() - 1;
        bad_idx[last] ^= 0xff;
        std::fs::write(&idx_path, bad_idx)?;
        let corrupt_report = repo.verify_pitr(crate::pitr::api::VerifyPitrOptions {
            depth: crate::pitr::api::VerifyPitrDepth::Deep {
                sampled_targets: std::num::NonZeroUsize::new(1).unwrap(),
            },
            selector: None,
            cursor: None,
            page_size: std::num::NonZeroUsize::new(16).unwrap(),
        })?;
        assert_eq!(
            corrupt_report
                .first_failure
                .map(|f| (f.expected_segment_id, f.kind)),
            Some((
                Some(first_v9.key.segment_id.0),
                crate::pitr::api::SegmentFailureKind::Corrupt
            ))
        );

        std::fs::remove_file(&idx_path)?;
        let missing_report = repo.verify_pitr(crate::pitr::api::VerifyPitrOptions {
            depth: crate::pitr::api::VerifyPitrDepth::Shallow,
            selector: None,
            cursor: None,
            page_size: std::num::NonZeroUsize::new(16).unwrap(),
        })?;
        assert_eq!(
            missing_report
                .first_failure
                .map(|f| (f.expected_segment_id, f.kind)),
            Some((
                Some(first_v9.key.segment_id.0),
                crate::pitr::api::SegmentFailureKind::Missing
            ))
        );
        std::fs::write(&idx_path, orig_idx)?;

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v9_multi_lane_restore_latest_commit_ts_and_system_time_with_future_gen_isolation()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = dir.path().join("db");
        let repo_path = dir.path().join("repo");
        let opts = crate::lsm_storage::LsmStorageOptions {
            enable_wal: true,
            pitr_repository: Some(repo_path.clone()),
            pitr_writer_format: crate::PitrWriterFormat::V9,
            wal_v8_lane_count: 2,
            ..crate::lsm_storage::LsmStorageOptions::default_for_test()
        };
        let engine = match crate::wal::v8::multi_lane::with_test_wal_v8_worker_count(2, || {
            crate::lsm_storage::KvEngine::open_with_wal_io_mode(
                &db,
                opts,
                crate::wal::WalIoMode::Parallel,
            )
        }) {
            Ok(e) => e,
            Err(e) if crate::tests::harness::is_io_uring_unavailable_error(&e) => return Ok(()),
            Err(e) => return Err(e),
        };
        crate::wal::v8::multi_lane::with_test_wal_v8_worker_count(2, || {
            engine.enable_pitr(crate::pitr::api::PitrOptions {
                repository: repo_path.clone(),
                config: crate::pitr::api::PersistedPitrConfig {
                    archive_interval: std::time::Duration::from_secs(3600),
                    max_segment_bytes: 512 * 1024,
                    max_unarchived_bytes: 16 * 1024 * 1024,
                    max_source_spool_bytes: 16 * 1024 * 1024,
                },
                runtime: crate::pitr::api::PitrRuntimeOptions::default(),
            })
        })?;
        // Base key present before G0.
        engine.put(b"base-k", b"base-v")?;
        let base_rp = match engine.create_recovery_point()? {
            crate::pitr::api::RecoveryPointOutcome::Durable(p) => p,
            other => anyhow::bail!("expected durable base rp, got {other:?}"),
        };
        let selector = {
            let replay = crate::pitr::catalog::replay_catalog(&std::fs::read(
                repo_path.join("PITR_CATALOG_LOG"),
            )?)?;
            replay
                .records
                .iter()
                .find_map(|r| match r {
                    crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 { metadata } => {
                        Some(crate::pitr::api::RecoverySelector {
                            timeline_id: metadata.key.timeline_id.0,
                            archive_epoch_id: Some(metadata.key.archive_epoch_id.0),
                            base_backup_id: None,
                        })
                    }
                    _ => None,
                })
                .expect("expected CommitSegmentV9 record")
        };
        // G0 writes.
        for i in 0..6_u32 {
            engine.put(
                format!("g0-{i:02}").as_bytes(),
                format!("v0-{i:02}").as_bytes(),
            )?;
        }
        let g0_rp = match engine.create_recovery_point()? {
            crate::pitr::api::RecoveryPointOutcome::Durable(p) => p,
            other => anyhow::bail!("expected durable g0 rp, got {other:?}"),
        };
        std::thread::sleep(std::time::Duration::from_millis(25));
        let between_g0_g1 = std::time::SystemTime::now();
        std::thread::sleep(std::time::Duration::from_millis(25));
        // G1 writes + overwrite + DelRange.
        engine.put(b"g0-00", b"g0-00-overwritten")?;
        engine.write_batch(&[crate::lsm_storage::WriteBatchRecord::DelRange(
            b"g0-02", b"g0-04",
        )])?;
        engine.put(b"g1-only", b"v1")?;
        let _g1_rp = match engine.create_recovery_point()? {
            crate::pitr::api::RecoveryPointOutcome::Durable(p) => p,
            other => anyhow::bail!("expected durable g1 rp, got {other:?}"),
        };
        // G2 writes.
        engine.put(b"g2-only", b"v2")?;
        let _g2_rp = match engine.create_recovery_point()? {
            crate::pitr::api::RecoveryPointOutcome::Durable(p) => p,
            other => anyhow::bail!("expected durable g2 rp, got {other:?}"),
        };
        engine.close()?;
        drop(engine);

        let repo = BackupRepository::open(&repo_path)?;
        // Full Latest restore before corruption.
        let latest_dir = dir.path().join("restored-latest");
        let latest_out = repo.restore_to(
            crate::pitr::api::RecoveryTarget::Latest,
            &latest_dir,
            crate::pitr::api::PitrRestoreOptions {
                selector,
                implementations: crate::pitr::api::ImplementationRegistry,
                executor_threads: std::num::NonZeroUsize::new(1).unwrap(),
                cache_capacity: 4096,
                storage: crate::lsm_storage::LsmStorageOptions::default_for_test(),
            },
        )?;
        assert!(matches!(
            latest_out,
            crate::pitr::api::RestoreToOutcome::Restored(_)
        ));
        let latest_db = crate::lsm_storage::KvEngine::open(
            &latest_dir,
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )?;
        assert_eq!(
            latest_db.get(b"base-k")?.as_deref(),
            Some(b"base-v".as_slice())
        );
        assert_eq!(
            latest_db.get(b"g0-00")?.as_deref(),
            Some(b"g0-00-overwritten".as_slice())
        );
        assert_eq!(latest_db.get(b"g0-02")?, None);
        assert_eq!(latest_db.get(b"g0-03")?, None);
        assert_eq!(
            latest_db.get(b"g0-04")?.as_deref(),
            Some(b"v0-04".as_slice())
        );
        assert_eq!(
            latest_db.get(b"g1-only")?.as_deref(),
            Some(b"v1".as_slice())
        );
        assert_eq!(
            latest_db.get(b"g2-only")?.as_deref(),
            Some(b"v2".as_slice())
        );
        latest_db.close()?;

        // Corrupt the newest generation (G2) .wal & .v9idx; CommitTs and
        // AtOrBeforeSystemTime targeting G0 must still succeed without reading G2.
        let replay = crate::pitr::catalog::replay_catalog(&std::fs::read(
            repo_path.join("PITR_CATALOG_LOG"),
        )?)?;
        let max_seg_id = replay
            .records
            .iter()
            .filter_map(|r| match r {
                crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 { metadata } => {
                    Some(metadata.key.segment_id.0)
                }
                _ => None,
            })
            .max()
            .expect("v9 segments");
        for r in &replay.records {
            if let crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 { metadata } = r
                && metadata.key.segment_id.0 >= max_seg_id.saturating_sub(1)
            {
                let wal_p = repo_path
                    .join("wal")
                    .join(crate::pitr::archive::archive_object_name(
                        metadata.key.timeline_id,
                        metadata.key.archive_epoch_id,
                        metadata.key.segment_id,
                        crate::pitr::archive::ArchiveObjectKind::Wal,
                        metadata.wal_digest,
                    ));
                let idx_p = repo_path
                    .join("wal")
                    .join(crate::pitr::archive::archive_object_name(
                        metadata.key.timeline_id,
                        metadata.key.archive_epoch_id,
                        metadata.key.segment_id,
                        crate::pitr::archive::ArchiveObjectKind::Index,
                        metadata.index_digest,
                    ));
                std::fs::write(wal_p, b"corrupt-g2-wal")?;
                std::fs::write(idx_p, b"corrupt-g2-idx")?;
            }
        }
        let g0_ts = g0_rp.commit_ts.expect("g0 commit_ts");
        let _ = base_rp;
        drop(repo);
        let repo = BackupRepository::open(&repo_path)?;
        let ts_dir = dir.path().join("restored-g0-ts");
        let ts_out = repo.restore_to(
            crate::pitr::api::RecoveryTarget::CommitTs(g0_ts),
            &ts_dir,
            crate::pitr::api::PitrRestoreOptions {
                selector,
                implementations: crate::pitr::api::ImplementationRegistry,
                executor_threads: std::num::NonZeroUsize::new(1).unwrap(),
                cache_capacity: 4096,
                storage: crate::lsm_storage::LsmStorageOptions::default_for_test(),
            },
        )?;
        assert!(matches!(
            ts_out,
            crate::pitr::api::RestoreToOutcome::Restored(_)
        ));
        let ts_db = crate::lsm_storage::KvEngine::open(
            &ts_dir,
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )?;
        assert_eq!(ts_db.get(b"g0-00")?.as_deref(), Some(b"v0-00".as_slice()));
        assert_eq!(ts_db.get(b"g0-02")?.as_deref(), Some(b"v0-02".as_slice()));
        assert_eq!(ts_db.get(b"g1-only")?, None);
        assert_eq!(ts_db.get(b"g2-only")?, None);
        ts_db.close()?;

        drop(repo);
        let repo = BackupRepository::open(&repo_path)?;
        let time_dir = dir.path().join("restored-g0-time");
        let time_out = repo.restore_to(
            crate::pitr::api::RecoveryTarget::AtOrBeforeSystemTime(between_g0_g1),
            &time_dir,
            crate::pitr::api::PitrRestoreOptions {
                selector,
                implementations: crate::pitr::api::ImplementationRegistry,
                executor_threads: std::num::NonZeroUsize::new(1).unwrap(),
                cache_capacity: 4096,
                storage: crate::lsm_storage::LsmStorageOptions::default_for_test(),
            },
        )?;
        assert!(matches!(
            time_out,
            crate::pitr::api::RestoreToOutcome::Restored(_)
        ));
        let time_db = crate::lsm_storage::KvEngine::open(
            &time_dir,
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )?;
        assert_eq!(time_db.get(b"g0-00")?.as_deref(), Some(b"v0-00".as_slice()));
        assert_eq!(time_db.get(b"g1-only")?, None);
        assert_eq!(time_db.get(b"g2-only")?, None);
        time_db.close()?;

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v9_multi_lane_purge_pitr_compacts_catalog_v3_and_reclaims_v9_objects() -> anyhow::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let db = dir.path().join("db");
        let repo_path = dir.path().join("repo");
        let opts = crate::lsm_storage::LsmStorageOptions {
            enable_wal: true,
            pitr_repository: Some(repo_path.clone()),
            pitr_writer_format: crate::PitrWriterFormat::V9,
            wal_v8_lane_count: 2,
            ..crate::lsm_storage::LsmStorageOptions::default_for_test()
        };
        let engine = match crate::wal::v8::multi_lane::with_test_wal_v8_worker_count(2, || {
            crate::lsm_storage::KvEngine::open_with_wal_io_mode(
                &db,
                opts,
                crate::wal::WalIoMode::Parallel,
            )
        }) {
            Ok(e) => e,
            Err(e) if crate::tests::harness::is_io_uring_unavailable_error(&e) => return Ok(()),
            Err(e) => return Err(e),
        };
        crate::wal::v8::multi_lane::with_test_wal_v8_worker_count(2, || {
            engine.enable_pitr(crate::pitr::api::PitrOptions {
                repository: repo_path.clone(),
                config: crate::pitr::api::PersistedPitrConfig {
                    archive_interval: std::time::Duration::from_secs(3600),
                    max_segment_bytes: 512 * 1024,
                    max_unarchived_bytes: 16 * 1024 * 1024,
                    max_source_spool_bytes: 16 * 1024 * 1024,
                },
                runtime: crate::pitr::api::PitrRuntimeOptions::default(),
            })
        })?;
        // Base 1 + G0.
        engine.put(b"p0", b"v0")?;
        assert!(matches!(
            engine.create_recovery_point()?,
            crate::pitr::api::RecoveryPointOutcome::Durable(_)
        ));
        let selector = {
            let replay = crate::pitr::catalog::replay_catalog(&std::fs::read(
                repo_path.join("PITR_CATALOG_LOG"),
            )?)?;
            replay
                .records
                .iter()
                .find_map(|r| match r {
                    crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 { metadata } => {
                        Some(crate::pitr::api::RecoverySelector {
                            timeline_id: metadata.key.timeline_id.0,
                            archive_epoch_id: Some(metadata.key.archive_epoch_id.0),
                            base_backup_id: None,
                        })
                    }
                    _ => None,
                })
                .expect("expected CommitSegmentV9 record")
        };
        engine.put(b"p1", b"v1")?;
        assert!(matches!(
            engine.create_recovery_point()?,
            crate::pitr::api::RecoveryPointOutcome::Durable(_)
        ));
        // Base 2 after G1 (so purging to keep 1 base drops Base 1 + G0/G1 segments).
        std::thread::sleep(std::time::Duration::from_millis(20));
        let base2 = engine.create_backup(BackupOptions {
            repository: repo_path.clone(),
            use_hard_links: false,
        })?;
        assert!(
            matches!(base2, crate::backup::CreateBackupOutcome::Committed(_)),
            "expected Base 2 committed, got {base2:?}"
        );
        let pre_purge_replay = crate::pitr::catalog::replay_catalog(&std::fs::read(
            repo_path.join("PITR_CATALOG_LOG"),
        )?)?;
        let g0_g1_objects: Vec<std::path::PathBuf> = pre_purge_replay
            .records
            .iter()
            .filter_map(|r| match r {
                crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 { metadata } => {
                    let wal_path =
                        repo_path
                            .join("wal")
                            .join(crate::pitr::archive::archive_object_name(
                                metadata.key.timeline_id,
                                metadata.key.archive_epoch_id,
                                metadata.key.segment_id,
                                crate::pitr::archive::ArchiveObjectKind::Wal,
                                metadata.wal_digest,
                            ));
                    let idx_path =
                        repo_path
                            .join("wal")
                            .join(crate::pitr::archive::archive_object_name(
                                metadata.key.timeline_id,
                                metadata.key.archive_epoch_id,
                                metadata.key.segment_id,
                                crate::pitr::archive::ArchiveObjectKind::Index,
                                metadata.index_digest,
                            ));
                    Some([wal_path, idx_path])
                }
                _ => None,
            })
            .flatten()
            .collect();
        assert!(
            g0_g1_objects.len() >= 8,
            "expected at least 8 G0/G1 .wal/.v9idx objects before G2, got {}",
            g0_g1_objects.len()
        );
        engine.put(b"p2", b"v2")?;
        assert!(matches!(
            engine.create_recovery_point()?,
            crate::pitr::api::RecoveryPointOutcome::Durable(_)
        ));
        engine.close()?;
        drop(engine);

        let repo = BackupRepository::open(&repo_path)?;
        let purge = repo.purge_pitr(crate::pitr::api::PitrRetentionPolicy {
            minimum_window: std::time::Duration::from_secs(0),
            retain_timelines: std::num::NonZeroUsize::new(1).unwrap(),
            retain_base_backups: std::num::NonZeroUsize::new(1).unwrap(),
        })?;
        let crate::pitr::api::PitrPurgeOutcome::Purged(purge_info) = purge else {
            anyhow::bail!("expected Purged, got {purge:?}");
        };
        assert!(
            purge_info.deleted_segments.unwrap_or(0) >= 4,
            "expected at least 4 purged V9 segments (G0+G1 across 2 lanes), got {purge_info:?}"
        );
        for path in &g0_g1_objects {
            assert!(
                !path.exists(),
                "purged V9 object must be unlinked: {}",
                path.display()
            );
        }
        let replay = crate::pitr::catalog::replay_catalog(&std::fs::read(
            repo_path.join("PITR_CATALOG_LOG"),
        )?)?;
        assert!(
            replay.records.iter().any(|r| matches!(
                r,
                crate::pitr::catalog::PitrCatalogRecord::RetentionSnapshot(s)
                    if !s.v9_chain_starts.is_empty() && !s.v9_segments.is_empty()
            )),
            "compacted catalog must retain both v9_chain_starts and v9_segments in RetentionSnapshot"
        );
        assert_eq!(repo.pitr_storage_accounting()?, (0, 0));
        let verify = repo.verify_pitr(crate::pitr::api::VerifyPitrOptions {
            depth: crate::pitr::api::VerifyPitrDepth::Deep {
                sampled_targets: std::num::NonZeroUsize::new(1).unwrap(),
            },
            selector: Some(selector),
            cursor: None,
            page_size: std::num::NonZeroUsize::new(32).unwrap(),
        })?;
        assert!(
            verify.first_failure.is_none(),
            "deep verify after purge failed: {:?}",
            verify.first_failure
        );
        let restored = dir.path().join("restored-after-purge");
        let out = repo.restore_to(
            crate::pitr::api::RecoveryTarget::Latest,
            &restored,
            crate::pitr::api::PitrRestoreOptions {
                selector,
                implementations: crate::pitr::api::ImplementationRegistry,
                executor_threads: std::num::NonZeroUsize::new(1).unwrap(),
                cache_capacity: 4096,
                storage: crate::lsm_storage::LsmStorageOptions::default_for_test(),
            },
        )?;
        assert!(matches!(
            out,
            crate::pitr::api::RestoreToOutcome::Restored(_)
        ));
        let rdb = crate::lsm_storage::KvEngine::open(
            &restored,
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )?;
        assert_eq!(rdb.get(b"p0")?.as_deref(), Some(b"v0".as_slice()));
        assert_eq!(rdb.get(b"p1")?.as_deref(), Some(b"v1".as_slice()));
        assert_eq!(rdb.get(b"p2")?.as_deref(), Some(b"v2".as_slice()));
        rdb.close()?;

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_to_v9_mixed_chain_verify_restore_and_purge_end_to_end() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = dir.path().join("db");
        let repo_path = dir.path().join("repo");
        let opts = crate::lsm_storage::LsmStorageOptions {
            enable_wal: true,
            pitr_repository: Some(repo_path.clone()),
            pitr_writer_format: crate::PitrWriterFormat::V8,
            wal_v8_lane_count: 2,
            ..crate::lsm_storage::LsmStorageOptions::default_for_test()
        };
        let engine = match crate::wal::v8::multi_lane::with_test_wal_v8_worker_count(2, || {
            crate::lsm_storage::KvEngine::open_with_wal_io_mode(
                &db,
                opts,
                crate::wal::WalIoMode::Parallel,
            )
        }) {
            Ok(e) => e,
            Err(e) if crate::tests::harness::is_io_uring_unavailable_error(&e) => return Ok(()),
            Err(e) => return Err(e),
        };
        crate::wal::v8::multi_lane::with_test_wal_v8_worker_count(2, || {
            engine.enable_pitr(crate::pitr::api::PitrOptions {
                repository: repo_path.clone(),
                config: crate::pitr::api::PersistedPitrConfig {
                    archive_interval: std::time::Duration::from_secs(3600),
                    max_segment_bytes: 512 * 1024,
                    max_unarchived_bytes: 16 * 1024 * 1024,
                    max_source_spool_bytes: 16 * 1024 * 1024,
                },
                runtime: crate::pitr::api::PitrRuntimeOptions::default(),
            })
        })?;
        engine.put(b"v8-k0", b"v8-orig")?;
        engine.put(b"v8-k1", b"v8-keep")?;
        let v8_rp = match engine.create_recovery_point()? {
            crate::pitr::api::RecoveryPointOutcome::Durable(p) => p,
            other => anyhow::bail!("expected durable V8 recovery point, got {other:?}"),
        };
        let v8_rp_ts = v8_rp.commit_ts.expect("v8 recovery point commit_ts");
        engine.close()?;
        drop(engine);

        // Read committed V8 G0 records so we can chain real V9 G1 segments onto them.
        let catalog_path = repo_path.join("PITR_CATALOG_LOG");
        let existing_replay = crate::pitr::catalog::replay_catalog(&std::fs::read(&catalog_path)?)?;
        let mut v8_by_lane: std::collections::BTreeMap<u8, crate::pitr::catalog::SegmentMetadata> =
            std::collections::BTreeMap::new();
        for rec in &existing_replay.records {
            if let crate::pitr::catalog::PitrCatalogRecord::CommitSegment { metadata } = rec {
                let lane_id = metadata.lane_id();
                v8_by_lane.insert(lane_id, metadata.clone());
            }
        }
        assert_eq!(v8_by_lane.len(), 2, "expected 2 committed V8 G0 lanes");
        let v8_l0 = &v8_by_lane[&0];
        let v8_l1 = &v8_by_lane[&1];
        let repo_id = v8_l0.key.repository_id;
        let timeline_id = v8_l0.key.timeline_id;
        let epoch_id = v8_l0.key.archive_epoch_id;
        let selector = crate::pitr::api::RecoverySelector {
            timeline_id: timeline_id.0,
            archive_epoch_id: Some(epoch_id.0),
            base_backup_id: None,
        };
        let max_v8_seg = v8_l0.key.segment_id.0.max(v8_l1.key.segment_id.0);
        let max_v8_ts = v8_l0
            .last_commit_ts
            .unwrap_or(0)
            .max(v8_l1.last_commit_ts.unwrap_or(0))
            .max(v8_rp_ts);
        let max_v8_secs = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs(),
        )?;

        // Helper to build a chained V9 segment carrying the given logical entries.
        let build_chained_v9 = |v8_pred: &crate::pitr::catalog::SegmentMetadata,
                                lane_id: u8,
                                seg_id: u64,
                                entries: Vec<(u64, i64, Vec<crate::pitr::WalEntry>)>|
         -> anyhow::Result<(
            crate::pitr::catalog::ArchiveSegmentMetadata,
            Vec<u8>,
            Vec<u8>,
        )> {
            let header = crate::wal::v9::WalV9Header {
                timeline_id,
                archive_epoch_id: epoch_id,
                segment_id: crate::pitr::SegmentId(seg_id),
                predecessor: crate::pitr::ArchiveChainAnchor::LegacySegment(v8_pred.anchor),
                incarnation: [0x90 + lane_id; 16],
                flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                lane_id,
                lane_count: 2,
            };
            let header_bytes = header.encode()?;
            let phys_digest = header.physical_digest()?;
            let init_prefix = header.initial_prefix_digest()?;
            let gen0 =
                crate::wal::v8::codec::encode_generation_zero_frontier(phys_digest, init_prefix)?;
            let mut last_frontier = crate::wal::v8::codec::WalV8Frontier::decode_body(
                crate::wal::v8::codec::decode_frame_structural_ref(
                    &gen0,
                    crate::wal::v9::WAL_V9_HEADER_LEN as u64,
                    &phys_digest,
                    &init_prefix,
                )?
                .body,
            )?;
            let last_frontier_offset = crate::wal::v9::WAL_V9_HEADER_LEN as u64;
            let last_frontier_digest = crate::wal::v8::codec::frame_record_digest(&gen0)?;
            let mut prefix_digest = init_prefix;
            let mut last_commit_ts = 0_u64;
            let mut ticket = 0_u64;
            let mut wal = Vec::new();
            wal.extend_from_slice(&header_bytes);
            wal.extend_from_slice(&gen0);

            for (commit_ts, secs, batch_entries) in entries {
                let batch = crate::pitr::WalBatch {
                    commit_ts,
                    recorded_at: crate::pitr::RecordedAt { secs, nanos: 0 },
                    entries: batch_entries,
                };
                let v5_enc = crate::pitr::encode_v5_batch(&batch, crate::pitr::LIVE_WAL_V5_LIMITS)?;
                let data_len = usize::try_from(u32::from_be_bytes(v5_enc[24..28].try_into()?))?;
                let entry_bytes = &v5_enc[crate::pitr::WAL_V5_BATCH_HEADER_LEN
                    ..crate::pitr::WAL_V5_BATCH_HEADER_LEN + data_len];
                let lh = crate::wal::v8::codec::WalV8LogicalBatchHeader {
                    segment_ticket: ticket,
                    commit_ts,
                    recorded_at_secs: secs,
                    recorded_at_nanos: 0,
                    entry_count: u32::try_from(batch.entries.len())?,
                };
                let mut raw = Vec::with_capacity(
                    crate::wal::v8::codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN + entry_bytes.len(),
                );
                raw.extend_from_slice(&lh.encode(entry_bytes, crate::pitr::LIVE_WAL_V5_LIMITS)?);
                raw.extend_from_slice(entry_bytes);
                let entry_digest = crate::wal::v8::digest::entry_digest_one_shot(entry_bytes)?;
                let hdr_arr: &[u8; crate::wal::v8::codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN] =
                    raw[..crate::wal::v8::codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN].try_into()?;
                let bd = crate::wal::v8::digest::batch_digest(hdr_arr, &entry_digest);
                prefix_digest = crate::wal::v8::digest::advance_prefix(
                    &prefix_digest,
                    ticket,
                    raw.len() as u64,
                    &bd,
                );
                last_commit_ts = commit_ts;

                let chunks: Vec<&[u8]> = raw
                    .chunks(crate::wal::v8::codec::WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY)
                    .collect();
                let frag_count = u32::try_from(chunks.len())?;
                let start_offset = wal.len() as u64;
                for (idx, chunk) in chunks.into_iter().enumerate() {
                    let mut frame = [0_u8; crate::wal::v8::codec::WAL_V8_FRAME_LEN];
                    crate::wal::v8::codec::encode_data_fragment_frame_into::<true>(
                        phys_digest,
                        init_prefix,
                        start_offset
                            + (idx as u64) * crate::wal::v8::codec::WAL_V8_FRAME_LEN as u64,
                        crate::wal::v8::codec::WalV8DataFragmentHeader {
                            segment_ticket: ticket,
                            fragment_index: u32::try_from(idx)?,
                            fragment_count: frag_count,
                            batch_bytes: u64::try_from(raw.len())?,
                        },
                        chunk,
                        &mut frame,
                    )?;
                    wal.extend_from_slice(&frame);
                }
                ticket += 1;
            }

            let durable_end = wal.len() as u64;
            let f_offset = wal.len() as u64;
            let next_frontier = crate::wal::v8::codec::WalV8Frontier {
                generation: last_frontier.generation + 1,
                ticket_end: ticket,
                durable_end,
                last_commit_ts,
                prefix_digest,
                previous_frontier_offset: last_frontier_offset,
                previous_frontier_digest: last_frontier_digest,
            };
            let f_bytes = crate::wal::v8::codec::encode_frontier_successor(
                next_frontier,
                last_frontier,
                last_frontier_offset,
                &last_frontier_digest,
                f_offset,
                phys_digest,
                init_prefix,
            )?;
            let terminal_frontier_digest = crate::wal::v8::codec::frame_record_digest(&f_bytes)?;
            last_frontier = next_frontier;
            let _ = last_frontier;
            wal.extend_from_slice(&f_bytes);
            let sealed_end = wal.len() as u64;
            let logical_anchor = crate::wal::v9::LogicalSegmentAnchor {
                segment_id: seg_id,
                incarnation: header.incarnation,
                ticket_end: ticket,
                durable_end,
                last_commit_ts,
                prefix_digest,
                terminal_frontier_digest,
            };
            let boundary = crate::pitr::manifest::LogicalFrozenBoundary {
                active: crate::pitr::manifest::ActiveBoundary {
                    timeline_id: timeline_id.0,
                    archive_epoch_id: epoch_id.0,
                    segment_id: seg_id,
                    incarnation: header.incarnation,
                    ticket_end: ticket,
                    durable_end,
                    last_commit_ts,
                    prefix_digest,
                    wal_format: crate::pitr::manifest::PitrWalFormat::V9,
                    wal_header_flags: header.flags,
                    lane_id,
                    lane_count: 2,
                },
                sealed_end,
                terminal_frontier_digest,
                logical_anchor_digest: header.logical_anchor_digest(&logical_anchor)?,
            };
            let mut verifier = crate::pitr::v9_archive::V9StreamingVerifier::new(
                repo_id,
                wal[..crate::wal::v9::WAL_V9_HEADER_LEN].try_into()?,
                wal[crate::wal::v9::WAL_V9_HEADER_LEN..2 * crate::wal::v9::WAL_V9_FRAME_LEN]
                    .try_into()?,
                header,
                boundary,
                crate::pitr::LIVE_WAL_V5_LIMITS,
                1,
            )?;
            if wal.len() > 2 * crate::wal::v9::WAL_V9_FRAME_LEN {
                verifier.feed_chunk(&wal[2 * crate::wal::v9::WAL_V9_FRAME_LEN..])?;
            }
            let out = verifier.finish()?;
            Ok((out.metadata, wal, out.index_bytes))
        };

        let (v9_l0_meta, v9_l0_wal, v9_l0_idx) = build_chained_v9(
            v8_l0,
            0,
            max_v8_seg + 1,
            vec![(
                max_v8_ts + 1,
                max_v8_secs + 10,
                vec![crate::pitr::WalEntry::Put {
                    key: b"v8-k0".to_vec(),
                    value: b"v9-updated".to_vec(),
                }],
            )],
        )?;
        let (v9_l1_meta, v9_l1_wal, v9_l1_idx) = build_chained_v9(
            v8_l1,
            1,
            max_v8_seg + 2,
            vec![(
                max_v8_ts + 2,
                max_v8_secs + 20,
                vec![crate::pitr::WalEntry::Put {
                    key: b"v9-k0".to_vec(),
                    value: b"v9-val".to_vec(),
                }],
            )],
        )?;
        for (meta, wal_bytes, idx_bytes) in [
            (&v9_l0_meta, &v9_l0_wal, &v9_l0_idx),
            (&v9_l1_meta, &v9_l1_wal, &v9_l1_idx),
        ] {
            let wal_dest = repo_path
                .join("wal")
                .join(crate::pitr::archive::archive_object_name(
                    meta.key.timeline_id,
                    meta.key.archive_epoch_id,
                    meta.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Wal,
                    meta.wal_digest,
                ));
            let idx_dest = repo_path
                .join("wal")
                .join(crate::pitr::archive::archive_object_name(
                    meta.key.timeline_id,
                    meta.key.archive_epoch_id,
                    meta.key.segment_id,
                    crate::pitr::archive::ArchiveObjectKind::Index,
                    meta.index_digest,
                ));
            std::fs::write(&wal_dest, wal_bytes)?;
            std::fs::write(&idx_dest, idx_bytes)?;
        }
        let mut records = existing_replay.records;
        records.push(crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 {
            metadata: Box::new(v9_l0_meta.clone()),
        });
        records.push(crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 {
            metadata: Box::new(v9_l1_meta.clone()),
        });
        std::fs::write(
            &catalog_path,
            crate::pitr::catalog::encode_catalog(&records)?,
        )?;

        let repo = BackupRepository::open(&repo_path)?;
        let shallow = repo.verify_pitr(crate::pitr::api::VerifyPitrOptions {
            depth: crate::pitr::api::VerifyPitrDepth::Shallow,
            selector: Some(selector),
            cursor: None,
            page_size: std::num::NonZeroUsize::new(32).unwrap(),
        })?;
        assert!(
            shallow.first_failure.is_none(),
            "shallow verify failed: {:?}",
            shallow.first_failure
        );
        let deep = repo.verify_pitr(crate::pitr::api::VerifyPitrOptions {
            depth: crate::pitr::api::VerifyPitrDepth::Deep {
                sampled_targets: std::num::NonZeroUsize::new(1).unwrap(),
            },
            selector: Some(selector),
            cursor: None,
            page_size: std::num::NonZeroUsize::new(32).unwrap(),
        })?;
        assert!(
            deep.first_failure.is_none(),
            "deep verify failed: {:?}",
            deep.first_failure
        );
        assert_eq!(repo.pitr_storage_accounting()?, (0, 0));

        // Restore at V8 recovery point commit_ts: sees only V8 state.
        let v8_dir = dir.path().join("restored-v8-ts");
        let v8_out = repo.restore_to(
            crate::pitr::api::RecoveryTarget::CommitTs(v8_rp_ts),
            &v8_dir,
            crate::pitr::api::PitrRestoreOptions {
                selector,
                implementations: crate::pitr::api::ImplementationRegistry,
                executor_threads: std::num::NonZeroUsize::new(1).unwrap(),
                cache_capacity: 4096,
                storage: crate::lsm_storage::LsmStorageOptions::default_for_test(),
            },
        )?;
        assert!(matches!(
            v8_out,
            crate::pitr::api::RestoreToOutcome::Restored(_)
        ));
        let v8_db = crate::lsm_storage::KvEngine::open(
            &v8_dir,
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )?;
        assert_eq!(v8_db.get(b"v8-k0")?.as_deref(), Some(b"v8-orig".as_slice()));
        assert_eq!(v8_db.get(b"v8-k1")?.as_deref(), Some(b"v8-keep".as_slice()));
        assert_eq!(v8_db.get(b"v9-k0")?, None);
        v8_db.close()?;

        // Restore Latest across mixed V8 G0 + V9 G1: sees V9 overwrite & new key.
        drop(repo);
        let repo = BackupRepository::open(&repo_path)?;
        let latest_dir = dir.path().join("restored-mixed-latest");
        let latest_out = repo.restore_to(
            crate::pitr::api::RecoveryTarget::Latest,
            &latest_dir,
            crate::pitr::api::PitrRestoreOptions {
                selector,
                implementations: crate::pitr::api::ImplementationRegistry,
                executor_threads: std::num::NonZeroUsize::new(1).unwrap(),
                cache_capacity: 4096,
                storage: crate::lsm_storage::LsmStorageOptions::default_for_test(),
            },
        )?;
        assert!(matches!(
            latest_out,
            crate::pitr::api::RestoreToOutcome::Restored(_)
        ));
        let latest_db = crate::lsm_storage::KvEngine::open(
            &latest_dir,
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )?;
        assert_eq!(
            latest_db.get(b"v8-k0")?.as_deref(),
            Some(b"v9-updated".as_slice())
        );
        assert_eq!(
            latest_db.get(b"v8-k1")?.as_deref(),
            Some(b"v8-keep".as_slice())
        );
        assert_eq!(
            latest_db.get(b"v9-k0")?.as_deref(),
            Some(b"v9-val".as_slice())
        );
        latest_db.close()?;

        // Corrupt V9 G1 WAL: deep verify flags Corrupt, while V8 CommitTs restore still succeeds.
        let v9_l0_wal_path = repo_path
            .join("wal")
            .join(crate::pitr::archive::archive_object_name(
                v9_l0_meta.key.timeline_id,
                v9_l0_meta.key.archive_epoch_id,
                v9_l0_meta.key.segment_id,
                crate::pitr::archive::ArchiveObjectKind::Wal,
                v9_l0_meta.wal_digest,
            ));
        std::fs::write(&v9_l0_wal_path, b"corrupt-v9-g1-wal")?;
        drop(repo);
        let repo = BackupRepository::open(&repo_path)?;
        let corrupt_verify = repo.verify_pitr(crate::pitr::api::VerifyPitrOptions {
            depth: crate::pitr::api::VerifyPitrDepth::Deep {
                sampled_targets: std::num::NonZeroUsize::new(1).unwrap(),
            },
            selector: Some(selector),
            cursor: None,
            page_size: std::num::NonZeroUsize::new(32).unwrap(),
        })?;
        assert_eq!(
            corrupt_verify
                .first_failure
                .map(|f| (f.expected_segment_id, f.kind)),
            Some((
                Some(v9_l0_meta.key.segment_id.0),
                crate::pitr::api::SegmentFailureKind::Corrupt
            ))
        );
        let iso_dir = dir.path().join("restored-v8-isolated");
        let iso_out = repo.restore_to(
            crate::pitr::api::RecoveryTarget::CommitTs(v8_rp_ts),
            &iso_dir,
            crate::pitr::api::PitrRestoreOptions {
                selector,
                implementations: crate::pitr::api::ImplementationRegistry,
                executor_threads: std::num::NonZeroUsize::new(1).unwrap(),
                cache_capacity: 4096,
                storage: crate::lsm_storage::LsmStorageOptions::default_for_test(),
            },
        )?;
        assert!(matches!(
            iso_out,
            crate::pitr::api::RestoreToOutcome::Restored(_)
        ));
        let iso_db = crate::lsm_storage::KvEngine::open(
            &iso_dir,
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )?;
        assert_eq!(
            iso_db.get(b"v8-k0")?.as_deref(),
            Some(b"v8-orig".as_slice())
        );
        assert_eq!(iso_db.get(b"v9-k0")?, None);
        iso_db.close()?;

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v9_multi_lane_purge_pitr_retains_three_generations_in_canonical_segment_key_order()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = dir.path().join("db");
        let repo_path = dir.path().join("repo");
        let opts = crate::lsm_storage::LsmStorageOptions {
            enable_wal: true,
            pitr_repository: Some(repo_path.clone()),
            pitr_writer_format: crate::PitrWriterFormat::V9,
            wal_v8_lane_count: 2,
            ..crate::lsm_storage::LsmStorageOptions::default_for_test()
        };
        let engine = match crate::wal::v8::multi_lane::with_test_wal_v8_worker_count(2, || {
            crate::lsm_storage::KvEngine::open_with_wal_io_mode(
                &db,
                opts,
                crate::wal::WalIoMode::Parallel,
            )
        }) {
            Ok(e) => e,
            Err(e) if crate::tests::harness::is_io_uring_unavailable_error(&e) => return Ok(()),
            Err(e) => return Err(e),
        };
        crate::wal::v8::multi_lane::with_test_wal_v8_worker_count(2, || {
            engine.enable_pitr(crate::pitr::api::PitrOptions {
                repository: repo_path.clone(),
                config: crate::pitr::api::PersistedPitrConfig {
                    archive_interval: std::time::Duration::from_secs(3600),
                    max_segment_bytes: 512 * 1024,
                    max_unarchived_bytes: 16 * 1024 * 1024,
                    max_source_spool_bytes: 16 * 1024 * 1024,
                },
                runtime: crate::pitr::api::PitrRuntimeOptions::default(),
            })
        })?;
        // Base 1 + G0.
        engine.put(b"g0-k", b"g0-v")?;
        assert!(matches!(
            engine.create_recovery_point()?,
            crate::pitr::api::RecoveryPointOutcome::Durable(_)
        ));
        let selector = {
            let replay = crate::pitr::catalog::replay_catalog(&std::fs::read(
                repo_path.join("PITR_CATALOG_LOG"),
            )?)?;
            replay
                .records
                .iter()
                .find_map(|r| match r {
                    crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 { metadata } => {
                        Some(crate::pitr::api::RecoverySelector {
                            timeline_id: metadata.key.timeline_id.0,
                            archive_epoch_id: Some(metadata.key.archive_epoch_id.0),
                            base_backup_id: None,
                        })
                    }
                    _ => None,
                })
                .expect("expected CommitSegmentV9 record")
        };
        // Base 2, followed by 3 consecutive generations (G1, G2, G3 -> 6 retained V9 segments).
        std::thread::sleep(std::time::Duration::from_millis(20));
        let base2 = engine.create_backup(BackupOptions {
            repository: repo_path.clone(),
            use_hard_links: false,
        })?;
        assert!(matches!(
            base2,
            crate::backup::CreateBackupOutcome::Committed(_)
        ));
        for g in 1..=3_u32 {
            engine.put(
                format!("gen-{g}-a").as_bytes(),
                format!("val-{g}-a").as_bytes(),
            )?;
            engine.put(
                format!("gen-{g}-b").as_bytes(),
                format!("val-{g}-b").as_bytes(),
            )?;
            assert!(matches!(
                engine.create_recovery_point()?,
                crate::pitr::api::RecoveryPointOutcome::Durable(_)
            ));
        }
        engine.close()?;
        drop(engine);

        let repo = BackupRepository::open(&repo_path)?;
        let purge = repo.purge_pitr(crate::pitr::api::PitrRetentionPolicy {
            minimum_window: std::time::Duration::from_secs(0),
            retain_timelines: std::num::NonZeroUsize::new(1).unwrap(),
            retain_base_backups: std::num::NonZeroUsize::new(1).unwrap(),
        })?;
        assert!(
            matches!(purge, crate::pitr::api::PitrPurgeOutcome::Purged(_)),
            "expected Purged, got {purge:?}"
        );
        let replay = crate::pitr::catalog::replay_catalog(&std::fs::read(
            repo_path.join("PITR_CATALOG_LOG"),
        )?)?;
        let snap = replay
            .records
            .iter()
            .find_map(|r| match r {
                crate::pitr::catalog::PitrCatalogRecord::RetentionSnapshot(s) => Some(s),
                _ => None,
            })
            .expect("expected RetentionSnapshot");
        assert_eq!(
            snap.v9_segments.len(),
            6,
            "expected 3 generations x 2 lanes = 6 retained V9 segments"
        );
        assert!(
            snap.v9_segments
                .windows(2)
                .all(|w| w[0].key.segment_id < w[1].key.segment_id),
            "retained V9 segments must be in strict ascending segment_id order"
        );
        let verify = repo.verify_pitr(crate::pitr::api::VerifyPitrOptions {
            depth: crate::pitr::api::VerifyPitrDepth::Deep {
                sampled_targets: std::num::NonZeroUsize::new(1).unwrap(),
            },
            selector: Some(selector),
            cursor: None,
            page_size: std::num::NonZeroUsize::new(32).unwrap(),
        })?;
        assert!(
            verify.first_failure.is_none(),
            "deep verify after 3-gen purge failed: {:?}",
            verify.first_failure
        );
        let restored = dir.path().join("restored-3gen");
        let out = repo.restore_to(
            crate::pitr::api::RecoveryTarget::Latest,
            &restored,
            crate::pitr::api::PitrRestoreOptions {
                selector,
                implementations: crate::pitr::api::ImplementationRegistry,
                executor_threads: std::num::NonZeroUsize::new(1).unwrap(),
                cache_capacity: 4096,
                storage: crate::lsm_storage::LsmStorageOptions::default_for_test(),
            },
        )?;
        assert!(matches!(
            out,
            crate::pitr::api::RestoreToOutcome::Restored(_)
        ));
        let rdb = crate::lsm_storage::KvEngine::open(
            &restored,
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )?;
        assert_eq!(rdb.get(b"g0-k")?.as_deref(), Some(b"g0-v".as_slice()));
        for g in 1..=3_u32 {
            assert_eq!(
                rdb.get(format!("gen-{g}-a").as_bytes())?.as_deref(),
                Some(format!("val-{g}-a").as_bytes())
            );
            assert_eq!(
                rdb.get(format!("gen-{g}-b").as_bytes())?.as_deref(),
                Some(format!("val-{g}-b").as_bytes())
            );
        }
        rdb.close()?;

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v9_multi_lane_purge_pitr_after_base_with_zero_successor_generations_preserves_chain_head_for_next_write()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = dir.path().join("db");
        let repo_path = dir.path().join("repo");
        let opts = crate::lsm_storage::LsmStorageOptions {
            enable_wal: true,
            pitr_repository: Some(repo_path.clone()),
            pitr_writer_format: crate::PitrWriterFormat::V9,
            wal_v8_lane_count: 2,
            ..crate::lsm_storage::LsmStorageOptions::default_for_test()
        };
        let engine = match crate::wal::v8::multi_lane::with_test_wal_v8_worker_count(2, || {
            crate::lsm_storage::KvEngine::open_with_wal_io_mode(
                &db,
                opts,
                crate::wal::WalIoMode::Parallel,
            )
        }) {
            Ok(e) => e,
            Err(e) if crate::tests::harness::is_io_uring_unavailable_error(&e) => return Ok(()),
            Err(e) => return Err(e),
        };
        crate::wal::v8::multi_lane::with_test_wal_v8_worker_count(2, || {
            engine.enable_pitr(crate::pitr::api::PitrOptions {
                repository: repo_path.clone(),
                config: crate::pitr::api::PersistedPitrConfig {
                    archive_interval: std::time::Duration::from_secs(3600),
                    max_segment_bytes: 512 * 1024,
                    max_unarchived_bytes: 16 * 1024 * 1024,
                    max_source_spool_bytes: 16 * 1024 * 1024,
                },
                runtime: crate::pitr::api::PitrRuntimeOptions::default(),
            })
        })?;
        // Base 1 + G0 + G1.
        engine.put(b"z-g0", b"v0")?;
        assert!(matches!(
            engine.create_recovery_point()?,
            crate::pitr::api::RecoveryPointOutcome::Durable(_)
        ));
        let selector = {
            let replay = crate::pitr::catalog::replay_catalog(&std::fs::read(
                repo_path.join("PITR_CATALOG_LOG"),
            )?)?;
            replay
                .records
                .iter()
                .find_map(|r| match r {
                    crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 { metadata } => {
                        Some(crate::pitr::api::RecoverySelector {
                            timeline_id: metadata.key.timeline_id.0,
                            archive_epoch_id: Some(metadata.key.archive_epoch_id.0),
                            base_backup_id: None,
                        })
                    }
                    _ => None,
                })
                .expect("expected CommitSegmentV9 record")
        };
        let g0_replay = crate::pitr::catalog::replay_catalog(&std::fs::read(
            repo_path.join("PITR_CATALOG_LOG"),
        )?)?;
        let g0_objects: Vec<std::path::PathBuf> = g0_replay
            .records
            .iter()
            .filter_map(|r| match r {
                crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 { metadata } => Some([
                    repo_path
                        .join("wal")
                        .join(crate::pitr::archive::archive_object_name(
                            metadata.key.timeline_id,
                            metadata.key.archive_epoch_id,
                            metadata.key.segment_id,
                            crate::pitr::archive::ArchiveObjectKind::Wal,
                            metadata.wal_digest,
                        )),
                    repo_path
                        .join("wal")
                        .join(crate::pitr::archive::archive_object_name(
                            metadata.key.timeline_id,
                            metadata.key.archive_epoch_id,
                            metadata.key.segment_id,
                            crate::pitr::archive::ArchiveObjectKind::Index,
                            metadata.index_digest,
                        )),
                ]),
                _ => None,
            })
            .flatten()
            .collect();
        // Write multiple distinct batches in G1 so g1_first_ts < base2_ts.
        engine.put(b"z-g1-a", b"v1a")?;
        engine.put(b"z-g1-b", b"v1b")?;
        engine.put(b"z-g1", b"v1")?;
        let g1_rp = match engine.create_recovery_point()? {
            crate::pitr::api::RecoveryPointOutcome::Durable(p) => p,
            other => anyhow::bail!("expected durable G1 recovery point, got {other:?}"),
        };
        let base2_ts = g1_rp.commit_ts.expect("g1 commit_ts");
        let g1_first_ts = crate::pitr::catalog::replay_catalog(&std::fs::read(
            repo_path.join("PITR_CATALOG_LOG"),
        )?)?
        .records
        .iter()
        .filter_map(|r| match r {
            crate::pitr::catalog::PitrCatalogRecord::CommitSegmentV9 { metadata }
                if metadata.key.segment_id.0 >= 2 =>
            {
                metadata.first_commit_ts
            }
            _ => None,
        })
        .min()
        .expect("g1 first_commit_ts");
        assert!(
            base2_ts > g1_first_ts,
            "expected multi-batch G1 with base2_ts ({base2_ts}) > g1_first_ts ({g1_first_ts})"
        );
        // Base 2 with ZERO archived generations after it.
        std::thread::sleep(std::time::Duration::from_millis(20));
        let base2 = engine.create_backup(BackupOptions {
            repository: repo_path.clone(),
            use_hard_links: false,
        })?;
        assert!(matches!(
            base2,
            crate::backup::CreateBackupOutcome::Committed(_)
        ));
        engine.close()?;
        drop(engine);

        let repo = BackupRepository::open(&repo_path)?;
        let purge = repo.purge_pitr(crate::pitr::api::PitrRetentionPolicy {
            minimum_window: std::time::Duration::from_secs(0),
            retain_timelines: std::num::NonZeroUsize::new(1).unwrap(),
            retain_base_backups: std::num::NonZeroUsize::new(1).unwrap(),
        })?;
        let crate::pitr::api::PitrPurgeOutcome::Purged(purge_info) = purge else {
            anyhow::bail!("expected Purged, got {purge:?}");
        };
        assert_eq!(
            purge_info.oldest_recoverable_commit_ts,
            Some(base2_ts),
            "oldest_recoverable_commit_ts must equal retained Base 2 lower bound (excluding head-only G1 first_commit_ts)"
        );
        // Restoring at base2_ts succeeds from Base 2; restoring at g1_first_ts (< base2_ts) returns
        // NoRecoverablePoint.
        let base2_restore_dir = dir.path().join("restored-base2-exact");
        let base2_out = repo.restore_to(
            crate::pitr::api::RecoveryTarget::CommitTs(base2_ts),
            &base2_restore_dir,
            crate::pitr::api::PitrRestoreOptions {
                selector,
                implementations: crate::pitr::api::ImplementationRegistry,
                executor_threads: std::num::NonZeroUsize::new(1).unwrap(),
                cache_capacity: 4096,
                storage: crate::lsm_storage::LsmStorageOptions::default_for_test(),
            },
        )?;
        assert!(matches!(
            base2_out,
            crate::pitr::api::RestoreToOutcome::Restored(_)
        ));
        drop(repo);
        let repo = BackupRepository::open(&repo_path)?;
        let too_old_dir = dir.path().join("restored-before-base2");
        let too_old_out = repo.restore_to(
            crate::pitr::api::RecoveryTarget::CommitTs(g1_first_ts),
            &too_old_dir,
            crate::pitr::api::PitrRestoreOptions {
                selector,
                implementations: crate::pitr::api::ImplementationRegistry,
                executor_threads: std::num::NonZeroUsize::new(1).unwrap(),
                cache_capacity: 4096,
                storage: crate::lsm_storage::LsmStorageOptions::default_for_test(),
            },
        )?;
        assert!(
            matches!(
                too_old_out,
                crate::pitr::api::RestoreToOutcome::NoRecoverablePoint
            ),
            "restoring pre-base commit_ts must return NoRecoverablePoint, got {too_old_out:?}"
        );
        for p in &g0_objects {
            assert!(!p.exists(), "G0 object should be purged: {}", p.display());
        }
        let after_purge_replay = crate::pitr::catalog::replay_catalog(&std::fs::read(
            repo_path.join("PITR_CATALOG_LOG"),
        )?)?;
        let snap = after_purge_replay
            .records
            .iter()
            .find_map(|r| match r {
                crate::pitr::catalog::PitrCatalogRecord::RetentionSnapshot(s) => Some(s),
                _ => None,
            })
            .expect("expected RetentionSnapshot");
        assert_eq!(
            snap.v9_segments.len(),
            2,
            "both lanes must retain their G1 head segment when Base 2 has zero successors"
        );
        drop(repo);

        // Reopen engine, write new data (G2), and verify it chains cleanly onto the retained epoch.
        let reopen_opts = crate::lsm_storage::LsmStorageOptions {
            enable_wal: true,
            pitr_repository: Some(repo_path.clone()),
            pitr_writer_format: crate::PitrWriterFormat::V9,
            wal_v8_lane_count: 2,
            ..crate::lsm_storage::LsmStorageOptions::default_for_test()
        };
        let reopened = crate::wal::v8::multi_lane::with_test_wal_v8_worker_count(2, || {
            crate::lsm_storage::KvEngine::open_with_wal_io_mode(
                &db,
                reopen_opts,
                crate::wal::WalIoMode::Parallel,
            )
        })?;
        reopened.put(b"z-g2", b"v2")?;
        assert!(matches!(
            reopened.create_recovery_point()?,
            crate::pitr::api::RecoveryPointOutcome::Durable(_)
        ));
        reopened.close()?;
        drop(reopened);

        let repo2 = BackupRepository::open(&repo_path)?;
        let verify = repo2.verify_pitr(crate::pitr::api::VerifyPitrOptions {
            depth: crate::pitr::api::VerifyPitrDepth::Deep {
                sampled_targets: std::num::NonZeroUsize::new(1).unwrap(),
            },
            selector: Some(selector),
            cursor: None,
            page_size: std::num::NonZeroUsize::new(32).unwrap(),
        })?;
        assert!(
            verify.first_failure.is_none(),
            "deep verify after post-zero-gen-purge write failed: {:?}",
            verify.first_failure
        );
        let restored = dir.path().join("restored-zero-gen");
        let out = repo2.restore_to(
            crate::pitr::api::RecoveryTarget::Latest,
            &restored,
            crate::pitr::api::PitrRestoreOptions {
                selector,
                implementations: crate::pitr::api::ImplementationRegistry,
                executor_threads: std::num::NonZeroUsize::new(1).unwrap(),
                cache_capacity: 4096,
                storage: crate::lsm_storage::LsmStorageOptions::default_for_test(),
            },
        )?;
        assert!(matches!(
            out,
            crate::pitr::api::RestoreToOutcome::Restored(_)
        ));
        let rdb = crate::lsm_storage::KvEngine::open(
            &restored,
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )?;
        assert_eq!(rdb.get(b"z-g0")?.as_deref(), Some(b"v0".as_slice()));
        assert_eq!(rdb.get(b"z-g1")?.as_deref(), Some(b"v1".as_slice()));
        assert_eq!(rdb.get(b"z-g2")?.as_deref(), Some(b"v2".as_slice()));
        rdb.close()?;

        Ok(())
    }
}
