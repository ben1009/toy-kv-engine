//! PITR archive-object publication and durable catalog support.
//!
//! This module validates the object/catalog transaction boundary without
//! touching the repository filesystem or enabling live PITR archival.
#![allow(dead_code)]

use sha2::{Digest, Sha256};

#[cfg(target_os = "linux")]
use std::{
    ffi::CString,
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    os::fd::{AsRawFd, FromRawFd},
    os::unix::ffi::OsStrExt,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use crate::pitr::catalog::{PitrCatalogRecord, SegmentMetadata, encode_catalog, replay_catalog};
use crate::pitr::{ArchiveEpochId, SegmentId, TimelineId};

#[cfg(target_os = "linux")]
static STAGE_SEQUENCE: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum ArchiveObjectKind {
    Wal,
    Seal,
    Index,
}

pub(crate) fn archive_object_name(
    timeline_id: TimelineId,
    archive_epoch_id: ArchiveEpochId,
    segment_id: SegmentId,
    kind: ArchiveObjectKind,
    digest: [u8; 32],
) -> String {
    let timeline = hex(timeline_id.0);
    let epoch = hex(archive_epoch_id.0);
    let digest = hex(digest);
    let suffix = match kind {
        ArchiveObjectKind::Wal => "wal",
        ArchiveObjectKind::Seal => "seal",
        ArchiveObjectKind::Index => "v9idx",
    };

    format!("{timeline}-{epoch}-{:016x}-{digest}.{suffix}", segment_id.0)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PreparedArchiveObjects {
    wal_name: String,
    seal_name: String,
    wal_bytes: u64,
    seal_bytes: u64,
    segment_metadata: SegmentMetadata,
    /// The rule the segment's `wal_digest` follows. Carried from the metadata the
    /// objects were prepared from so publishing re-checks the WAL under the same
    /// rule the catalog recorded.
    wal_digest_policy: SourceObjectDigest,
}

/// How a source object's bytes are digested. v5/v6 WALs use their recorded
/// coverage rule, embedded-frontier WALs use the frozen image's whole-object
/// digest, and seal sidecars are always hashed whole.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SourceObjectDigest {
    WholeObject,
    Wal(crate::pitr::WalDigestRule),
}

impl SourceObjectDigest {
    /// Select the digest policy recorded by a segment's WAL format.
    pub(crate) fn for_wal_format(version: u16) -> anyhow::Result<Self> {
        if matches!(
            version,
            crate::wal::format::WAL_FORMAT_VERSION_V7
                | crate::wal::format::WAL_FORMAT_VERSION_V8
                | crate::wal::format::WAL_FORMAT_VERSION_V9
        ) {
            Ok(Self::WholeObject)
        } else {
            Ok(Self::Wal(crate::pitr::wal_digest_rule(version)?))
        }
    }

    /// Digest `bytes` the way this object's name was derived.
    pub(crate) fn digest(self, bytes: &[u8]) -> anyhow::Result<[u8; 32]> {
        match self {
            Self::WholeObject => Ok(sha2::Sha256::digest(bytes).into()),
            Self::Wal(rule) => crate::pitr::seal::wal_digest(bytes, rule),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ArchivePublicationOutcome {
    Committed { sequence: u64 },
    AlreadyCommitted { sequence: u64 },
}

#[derive(Clone, Debug, Default)]
pub(crate) struct PitrArchiveCatalog {
    bytes: Vec<u8>,
}

#[cfg(target_os = "linux")]
#[derive(Debug)]
pub(crate) struct ArchiveObjectStager {
    root: File,
    wal_dir: File,
    wal_path: PathBuf,
}

#[cfg(target_os = "linux")]
impl Drop for ArchiveObjectStager {
    fn drop(&mut self) {
        self.sweep_abandoned_staging();
    }
}

#[cfg(target_os = "linux")]
const REPOSITORY_LOCK_FILE: &str = "LOCK";

#[cfg(target_os = "linux")]
pub(crate) struct ArchiveLockGuard {
    lock: File,
}

#[cfg(target_os = "linux")]
impl Drop for ArchiveLockGuard {
    fn drop(&mut self) {
        // SAFETY: self.lock owns a live descriptor; flock does not retain pointers after returning.
        let _ = unsafe { libc::flock(self.lock.as_raw_fd(), libc::LOCK_UN) };
    }
}

#[cfg(target_os = "linux")]
impl ArchiveObjectStager {
    /// Open and exclusively lock the repository `LOCK` file.
    ///
    /// Every acquisition opens a fresh descriptor on purpose. `flock` locks belong to the open file
    /// description, so duplicating an already opened descriptor (`try_clone`, `dup`, `fork`) shares
    /// a single lock instead of serializing the callers: two threads would both "acquire" it, and
    /// either thread's `LOCK_UN` would release it while the other still assumed it held the lock.
    fn acquire_repository_lock(root: &File) -> anyhow::Result<File> {
        let name = CString::new(REPOSITORY_LOCK_FILE)?;
        // SAFETY: root is open and name is a live NUL-terminated string.
        let fd = unsafe {
            libc::openat(
                root.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDWR | libc::O_CREAT | libc::O_CLOEXEC | libc::O_NOFOLLOW,
                0o600,
            )
        };
        anyhow::ensure!(fd >= 0, std::io::Error::last_os_error());
        // SAFETY: successful openat returned a new descriptor whose ownership transfers to this
        // File.
        let lock = unsafe { File::from_raw_fd(fd) };
        crate::backup::ensure_regular_file(lock.as_raw_fd())?;
        let result = loop {
            // SAFETY: `lock` owns a valid descriptor and `flock` does not retain any pointers.
            let result = unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) };
            if result == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
                break result;
            }
        };
        anyhow::ensure!(
            result == 0,
            "failed to acquire PITR archive repository lock"
        );

        Ok(lock)
    }

    /// Takes the repository lock only if it is free, reporting a busy repository
    /// as `None` instead of waiting for it.
    ///
    /// `flock` conflicts on distinct descriptors, and the same LOCK file is held
    /// for the whole lifetime of a `BackupRepository` as well as for the duration
    /// of a peer's publication - both of which can run for minutes. A caller that
    /// would otherwise block on that must use this.
    fn try_acquire_repository_lock(root: &File) -> anyhow::Result<Option<File>> {
        let name = CString::new(REPOSITORY_LOCK_FILE)?;
        // SAFETY: root is open and name is a live NUL-terminated string.
        let fd = unsafe {
            libc::openat(
                root.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDWR | libc::O_CREAT | libc::O_CLOEXEC | libc::O_NOFOLLOW,
                0o600,
            )
        };
        anyhow::ensure!(fd >= 0, std::io::Error::last_os_error());
        // SAFETY: successful openat returned a new descriptor whose ownership transfers to this
        // File.
        let lock = unsafe { File::from_raw_fd(fd) };
        crate::backup::ensure_regular_file(lock.as_raw_fd())?;
        let result = loop {
            // SAFETY: `lock` owns a valid descriptor and `flock` does not retain any pointers.
            let result = unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
            if result == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
                break result;
            }
        };
        if result == 0 {
            return Ok(Some(lock));
        }
        let error = std::io::Error::last_os_error();

        if error.raw_os_error() == Some(libc::EWOULDBLOCK) {
            return Ok(None);
        }

        Err(error.into())
    }

    pub(crate) fn new(root: impl AsRef<Path>) -> anyhow::Result<Self> {
        let root = root.as_ref().to_path_buf();
        let root_fd = open_dir(&root)?;
        let wal_name = CString::new("wal")?;
        // SAFETY: root_fd is an open directory descriptor and wal_name is a live C string.
        let created = unsafe { libc::mkdirat(root_fd.as_raw_fd(), wal_name.as_ptr(), 0o700) } == 0;
        if !created {
            let error = std::io::Error::last_os_error();
            anyhow::ensure!(error.kind() == std::io::ErrorKind::AlreadyExists, error);
        }
        let wal_fd = open_dir_at(&root_fd, "wal")?;
        let wal_path = root.join("wal");
        // Sweep only while nothing else can be publishing. Another holder of this
        // LOCK - a backup, or a peer's enable - can hold it for minutes, and this
        // call must not wait on that: attaching PITR is not allowed to block
        // behind somebody else's publication. Skipping costs only disk, because
        // the same names are swept on the next construction.
        let mut removed_staging = false;

        if let Some(_lock) = Self::try_acquire_repository_lock(&root_fd)? {
            for entry in std::fs::read_dir(&wal_path)? {
                let entry = entry?;
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue };
                if is_archive_temp_name(name) {
                    // Only regular files are ours to remove. A directory matching
                    // the staging shape makes `unlinkat` fail with EISDIR, and this
                    // loop reports that as an error: PITR could not be attached
                    // until someone removed the entry by hand.
                    if !entry.file_type()?.is_file() {
                        continue;
                    }
                    let name = CString::new(name)?;
                    // SAFETY: wal_fd is an open directory descriptor and name is a live C string.
                    let result = unsafe { libc::unlinkat(wal_fd.as_raw_fd(), name.as_ptr(), 0) };
                    if result != 0
                        && std::io::Error::last_os_error().kind() != std::io::ErrorKind::NotFound
                    {
                        return Err(std::io::Error::last_os_error().into());
                    }
                    removed_staging = true;
                }
            }
        }
        if removed_staging {
            sync_fd(&wal_fd)?;
        }
        if created {
            sync_fd(&root_fd)?;
        }

        Ok(Self {
            root: root_fd,
            wal_dir: wal_fd,
            wal_path,
        })
    }

    pub(crate) fn staging_bytes(&self) -> u64 {
        Self::staging_bytes_at(&self.wal_path)
    }

    pub(crate) fn staging_bytes_at(wal_path: &Path) -> u64 {
        std::fs::read_dir(wal_path)
            .ok()
            .into_iter()
            .flatten()
            .filter_map(|entry| entry.ok())
            .filter(|entry| entry.file_name().to_str().is_some_and(is_archive_temp_name))
            .filter_map(|entry| entry.metadata().ok().map(|metadata| metadata.len()))
            .sum()
    }

    pub(crate) fn lock_exclusive(&self) -> anyhow::Result<ArchiveLockGuard> {
        Ok(ArchiveLockGuard {
            lock: Self::acquire_repository_lock(&self.root)?,
        })
    }

    /// Takes the repository lock only if it is free. Lets a caller that must not
    /// block tell an idle repository from one with a publication in flight.
    pub(crate) fn try_lock_exclusive(&self) -> anyhow::Result<Option<ArchiveLockGuard>> {
        Ok(Self::try_acquire_repository_lock(&self.root)?.map(|lock| ArchiveLockGuard { lock }))
    }

    /// Removes staging files this repository left behind, if nothing can be
    /// publishing right now.
    ///
    /// Staging names carry no owner - a concurrent stager for the same repository
    /// writes names of the same shape - so sweeping without the repository lock
    /// could unlink a live transaction's temp file. Skipping instead costs only
    /// disk: `new` sweeps the same names on the next construction, and engine open
    /// sweeps them too.
    fn sweep_abandoned_staging(&self) {
        let Ok(Some(_lock)) = self.try_lock_exclusive() else {
            return;
        };
        let Ok(entries) = std::fs::read_dir(&self.wal_path) else {
            return;
        };

        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if !is_archive_temp_name(name) {
                continue;
            }
            let Ok(name) = CString::new(name) else {
                continue;
            };
            // SAFETY: `wal_dir` owns a valid descriptor for the directory the entry
            // came from, and `unlinkat` does not retain the pointer.
            unsafe { libc::unlinkat(self.wal_dir.as_raw_fd(), name.as_ptr(), 0) };
        }
    }

    pub(crate) fn publish(
        &self,
        prepared: &PreparedArchiveObjects,
        wal: &[u8],
        seal: &[u8],
    ) -> anyhow::Result<()> {
        self.publish_with_priority(prepared, wal, seal, None)
    }

    pub(crate) fn publish_with_priority(
        &self,
        prepared: &PreparedArchiveObjects,
        wal: &[u8],
        seal: &[u8],
        priority: Option<&parking_lot::Mutex<crate::pitr::api::ArchiveIoPriority>>,
    ) -> anyhow::Result<()> {
        let _lock = self.lock_exclusive()?;

        self.publish_with_priority_unlocked(prepared, wal, seal, priority)
    }

    pub(crate) fn publish_with_priority_unlocked(
        &self,
        prepared: &PreparedArchiveObjects,
        wal: &[u8],
        seal: &[u8],
        priority: Option<&parking_lot::Mutex<crate::pitr::api::ArchiveIoPriority>>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            prepared.wal_bytes == wal.len() as u64,
            "prepared WAL length mismatch"
        );
        anyhow::ensure!(
            prepared.seal_bytes == seal.len() as u64,
            "prepared seal length mismatch"
        );
        anyhow::ensure!(
            prepared.wal_digest_policy.digest(wal)?.as_slice()
                == prepared.segment_metadata.wal_digest,
            "prepared WAL digest mismatch"
        );
        anyhow::ensure!(
            Sha256::digest(seal).as_slice() == prepared.segment_metadata.seal_digest,
            "prepared seal digest mismatch"
        );
        let mut before_chunk = |_: u64| {
            if priority.is_some_and(|priority| {
                *priority.lock() == crate::pitr::api::ArchiveIoPriority::Background
            }) {
                std::thread::yield_now();
            }

            Ok(())
        };
        publish_one_chunked(
            &self.wal_dir,
            &prepared.wal_name,
            wal,
            64 * 1024,
            priority,
            &mut before_chunk,
        )?;
        publish_one_chunked(
            &self.wal_dir,
            &prepared.seal_name,
            seal,
            64 * 1024,
            priority,
            &mut before_chunk,
        )?;
        sync_fd(&self.wal_dir)?;

        Ok(())
    }

    /// Publishes prepared archive objects in throttled chunks.
    ///
    /// The caller is expected to hold the repository lock so chunk scheduling and
    /// catalog publication stay serialized with other archive operations.
    pub(crate) fn publish_chunked(
        &self,
        prepared: &PreparedArchiveObjects,
        wal: &[u8],
        seal: &[u8],
        chunk_bytes: usize,
        priority: Option<&parking_lot::Mutex<crate::pitr::api::ArchiveIoPriority>>,
        before_chunk: impl FnMut(u64) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            prepared.wal_digest_policy.digest(wal)?.as_slice()
                == prepared.segment_metadata.wal_digest
                && SourceObjectDigest::WholeObject.digest(seal)?.as_slice()
                    == prepared.segment_metadata.seal_digest,
            "prepared archive object digest mismatch"
        );
        self.publish_chunked_preverified(prepared, wal, seal, chunk_bytes, priority, before_chunk)
    }

    /// Same as [`Self::publish_chunked`], for callers that already verified the
    /// exact `wal` and `seal` byte slices against `prepared.segment_metadata`
    /// in the same call.
    pub(crate) fn publish_chunked_preverified(
        &self,
        prepared: &PreparedArchiveObjects,
        wal: &[u8],
        seal: &[u8],
        chunk_bytes: usize,
        priority: Option<&parking_lot::Mutex<crate::pitr::api::ArchiveIoPriority>>,
        mut before_chunk: impl FnMut(u64) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(chunk_bytes > 0, "archive chunk size is zero");
        anyhow::ensure!(
            prepared.wal_bytes == wal.len() as u64 && prepared.seal_bytes == seal.len() as u64,
            "prepared archive object length mismatch"
        );
        publish_one_chunked(
            &self.wal_dir,
            &prepared.wal_name,
            wal,
            chunk_bytes,
            priority,
            &mut before_chunk,
        )?;
        publish_one_chunked(
            &self.wal_dir,
            &prepared.seal_name,
            seal,
            chunk_bytes,
            priority,
            &mut before_chunk,
        )?;
        sync_fd(&self.wal_dir)?;

        Ok(())
    }

    /// Streams a verified live V8 WAL file directly from `wal_path` to the
    /// archive staging file using a fixed buffer (at most 4 MiB) and periodic
    /// `sync_file_range(SYNC_FILE_RANGE_WRITE)` hints, verifying its exact
    /// length and SHA-256 digest before `sync_all()` + `renameat2`.
    ///
    /// When the final WAL object already exists, `before_existing_wal_chunk` is
    /// invoked before each verified read slice so callers can enforce
    /// cancellation and charge read-only tokens instead of copy (read+write) tokens.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn publish_streaming_wal_and_seal(
        &self,
        prepared: &PreparedArchiveObjects,
        wal_path: &Path,
        seal: &[u8],
        wal_chunk_bytes: usize,
        seal_chunk_bytes: usize,
        priority: Option<&parking_lot::Mutex<crate::pitr::api::ArchiveIoPriority>>,
        transfer_mode: crate::pitr::api::ArchiveTransferMode,
        mut before_wal_chunk: impl FnMut(u64) -> anyhow::Result<()>,
        mut before_existing_wal_chunk: impl FnMut(u64) -> anyhow::Result<()>,
        mut before_seal_chunk: impl FnMut(u64) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            wal_chunk_bytes > 0 && seal_chunk_bytes > 0,
            "archive chunk size is zero"
        );
        anyhow::ensure!(
            matches!(prepared.wal_digest_policy, SourceObjectDigest::WholeObject),
            "streaming archive publication requires whole-object SHA-256 WAL digest"
        );
        anyhow::ensure!(
            prepared.seal_bytes == seal.len() as u64,
            "prepared archive seal length mismatch"
        );
        publish_one_streaming_file(
            &self.wal_dir,
            &prepared.wal_name,
            wal_path,
            prepared.wal_bytes,
            prepared.segment_metadata.wal_digest,
            wal_chunk_bytes,
            priority,
            transfer_mode,
            &mut before_wal_chunk,
            &mut before_existing_wal_chunk,
        )?;
        publish_one_chunked(
            &self.wal_dir,
            &prepared.seal_name,
            seal,
            seal_chunk_bytes,
            priority,
            &mut before_seal_chunk,
        )?;
        sync_fd(&self.wal_dir)?;

        Ok(())
    }

    pub(crate) fn clone_staging_dir(&self) -> anyhow::Result<File> {
        Ok(self.wal_dir.try_clone()?)
    }

    pub(crate) fn create_staging_temp(
        directory: &File,
        stem: &str,
    ) -> anyhow::Result<(CString, File)> {
        create_temp(directory, stem)
    }

    pub(crate) fn link_staging_temp_from_source(
        directory: &File,
        stem: &str,
        source_path: &Path,
    ) -> anyhow::Result<Option<CString>> {
        link_temp_from_source(directory, stem, source_path)
    }

    pub(crate) fn open_staging_temp_readonly(
        directory: &File,
        temp_name: &CString,
    ) -> anyhow::Result<File> {
        open_existing(directory, temp_name)
    }

    pub(crate) fn try_ficlone_staging_temp(
        directory: &File,
        stem: &str,
        source_path: &Path,
        expected_dev: u64,
        expected_ino: u64,
        expected_bytes: u64,
    ) -> anyhow::Result<Option<(CString, File)>> {
        let source = open_verified_source_regular_file(source_path, expected_bytes)?;
        let source_meta = source.metadata()?;
        anyhow::ensure!(
            source_meta.dev() == expected_dev && source_meta.ino() == expected_ino,
            "PITR source object identity changed before FICLONE"
        );
        if source_meta.dev() != directory.metadata()?.dev() {
            return Ok(None);
        }
        let (temp_name, temp) = create_temp(directory, stem)?;
        // SAFETY: both descriptors are open regular files valid for the duration of ioctl.
        let clone_rc = unsafe {
            libc::ioctl(
                temp.as_raw_fd(),
                LINUX_FICLONE_IOCTL as _,
                source.as_raw_fd(),
            )
        };
        if clone_rc != 0 {
            let error = std::io::Error::last_os_error();
            drop(temp);
            // SAFETY: directory is open and temp_name is a live C string.
            let _ = unsafe { libc::unlinkat(directory.as_raw_fd(), temp_name.as_ptr(), 0) };
            if is_zero_copy_fallback_errno(&error) {
                return Ok(None);
            }
            return Err(error.into());
        }

        Ok(Some((temp_name, temp)))
    }

    pub(crate) fn hint_async_writeback(fd: std::os::unix::io::RawFd, offset: u64, nbytes: u64) {
        hint_archive_async_writeback(fd, offset, nbytes);
    }

    pub(crate) fn cleanup_staging_temp(directory: &File, temp_name: &CString) {
        // SAFETY: directory is open and temp_name is a live C string.
        let _ = unsafe { libc::unlinkat(directory.as_raw_fd(), temp_name.as_ptr(), 0) };
    }

    /// Publish an already-verified and `sync_all()`-ed V9 WAL staging file
    /// together with its canonical `.v9idx` index object. Returns `true` when
    /// `staged_wal_temp` was consumed by `renameat2(RENAME_NOREPLACE)`, or
    /// `false` when a matching final WAL object already existed (caller must
    /// unlink the staging temp file).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn publish_staged_v9_wal_and_index(
        &self,
        metadata: &crate::pitr::catalog::ArchiveSegmentMetadata,
        staged_wal_temp: &CString,
        index_bytes: &[u8],
        chunk_bytes: usize,
        priority: Option<&parking_lot::Mutex<crate::pitr::api::ArchiveIoPriority>>,
        mut before_index_chunk: impl FnMut(u64) -> anyhow::Result<()>,
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(chunk_bytes > 0, "archive chunk size is zero");
        let wal_name = archive_object_name(
            metadata.key.timeline_id,
            metadata.key.archive_epoch_id,
            metadata.key.segment_id,
            ArchiveObjectKind::Wal,
            metadata.wal_digest,
        );
        let index_name = archive_object_name(
            metadata.key.timeline_id,
            metadata.key.archive_epoch_id,
            metadata.key.segment_id,
            ArchiveObjectKind::Index,
            metadata.index_digest,
        );
        let final_wal_name = CString::new(wal_name)?;
        let temp_consumed = rename_temp_noreplace(
            &self.wal_dir,
            staged_wal_temp,
            &final_wal_name,
            metadata.wal_bytes,
            metadata.wal_digest,
            chunk_bytes,
            priority,
        )?;
        publish_one_chunked(
            &self.wal_dir,
            &index_name,
            index_bytes,
            chunk_bytes,
            priority,
            &mut before_index_chunk,
        )?;
        sync_fd(&self.wal_dir)?;

        Ok(temp_consumed)
    }

    pub(crate) fn read(&self, name: &str, expected_bytes: Option<u64>) -> anyhow::Result<Vec<u8>> {
        anyhow::ensure!(
            !name.is_empty()
                && !name.contains('/')
                && !name.contains('\\')
                && name != "."
                && name != "..",
            "archive object name is not a single component"
        );
        let name = CString::new(name)?;
        let file = open_existing(&self.wal_dir, &name)?;
        let mut bytes = Vec::new();
        let limit = expected_bytes
            .map(|bytes| bytes.saturating_add(1))
            .unwrap_or(u64::MAX);
        (&file).take(limit).read_to_end(&mut bytes)?;

        if let Some(expected_bytes) = expected_bytes {
            anyhow::ensure!(
                bytes.len() as u64 == expected_bytes,
                "archive object length exceeds expected size"
            );
        }

        Ok(bytes)
    }
}

#[cfg(target_os = "linux")]
const ARCHIVE_STREAM_BUFFER_BYTES: usize = 4 * 1024 * 1024;
#[cfg(target_os = "linux")]
const ARCHIVE_SYNC_FILE_RANGE_CHUNK_BYTES: u64 = 16 * 1024 * 1024;
#[cfg(target_os = "linux")]
const LINUX_FICLONE_IOCTL: libc::c_ulong = 0x4004_9409;

#[cfg(target_os = "linux")]
fn is_zero_copy_fallback_errno(error: &std::io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(
            libc::EXDEV
                | libc::EOPNOTSUPP
                | libc::EINVAL
                | libc::EPERM
                | libc::EACCES
                | libc::ENOSYS
                | libc::EISDIR
                | libc::EMLINK
        )
    )
}

#[cfg(target_os = "linux")]
fn open_verified_source_regular_file(
    source_path: &Path,
    expected_bytes: u64,
) -> anyhow::Result<File> {
    let source_cstr = CString::new(source_path.as_os_str().as_bytes())?;
    // SAFETY: source_cstr is a valid NUL-terminated path and AT_FDCWD is valid.
    let fd = unsafe {
        libc::openat(
            libc::AT_FDCWD,
            source_cstr.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    anyhow::ensure!(fd >= 0, std::io::Error::last_os_error());
    // SAFETY: openat succeeded, transferring descriptor ownership to `source`.
    let source = unsafe { File::from_raw_fd(fd) };
    crate::backup::ensure_regular_file(source.as_raw_fd())?;
    let actual_bytes = source.metadata()?.len();
    anyhow::ensure!(
        actual_bytes == expected_bytes,
        "PITR source object length does not match segment metadata"
    );

    Ok(source)
}

#[cfg(target_os = "linux")]
#[allow(clippy::too_many_arguments)]
fn rename_temp_noreplace(
    directory: &File,
    temp_name: &CString,
    final_name: &CString,
    expected_bytes: u64,
    expected_digest: [u8; 32],
    chunk_bytes: usize,
    priority: Option<&parking_lot::Mutex<crate::pitr::api::ArchiveIoPriority>>,
) -> anyhow::Result<bool> {
    // SAFETY: directory is open and both NUL-terminated names remain valid for the syscall.
    let rename = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            directory.as_raw_fd(),
            temp_name.as_ptr(),
            directory.as_raw_fd(),
            final_name.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if rename != 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::AlreadyExists {
            return Err(error.into());
        }
        let existing = open_existing(directory, final_name)?;
        let mut no_charge = |_| Ok(());
        verify_existing_streaming_object(
            &existing,
            expected_bytes,
            expected_digest,
            chunk_bytes,
            priority,
            &mut no_charge,
            "concurrent archive object identity mismatch",
        )?;
        return Ok(false);
    }

    #[cfg(test)]
    if std::env::var_os("PITR_PROCESS_KILL_AFTER_OBJECT_RENAME").is_some() {
        // SAFETY: isolated child-process crash test at object publication boundary.
        unsafe { libc::_exit(137) }
    }

    Ok(true)
}

#[cfg(target_os = "linux")]
fn cleanup_unconsumed_temp(
    directory: &File,
    temp_name: &CString,
    result: &anyhow::Result<()>,
) -> anyhow::Result<()> {
    // SAFETY: directory is open and temp_name is a live C string.
    let unlink = unsafe { libc::unlinkat(directory.as_raw_fd(), temp_name.as_ptr(), 0) };
    if result.is_ok() {
        if unlink != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        sync_fd(directory)?;
    } else {
        let _ = sync_fd(directory);
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[allow(clippy::too_many_arguments)]
fn try_publish_via_ficlone(
    directory: &File,
    name: &str,
    final_name: &CString,
    source_path: &Path,
    expected_bytes: u64,
    expected_digest: [u8; 32],
    chunk_bytes: usize,
    priority: Option<&parking_lot::Mutex<crate::pitr::api::ArchiveIoPriority>>,
    before_existing_chunk: &mut impl FnMut(u64) -> anyhow::Result<()>,
) -> anyhow::Result<bool> {
    let source = open_verified_source_regular_file(source_path, expected_bytes)?;
    if source.metadata()?.dev() != directory.metadata()?.dev() {
        return Ok(false);
    }

    let (temp_name, mut temp) = create_temp(directory, name)?;
    // SAFETY: both descriptors are open regular files valid for the duration of ioctl.
    let clone_rc = unsafe {
        libc::ioctl(
            temp.as_raw_fd(),
            LINUX_FICLONE_IOCTL as _,
            source.as_raw_fd(),
        )
    };
    if clone_rc != 0 {
        let error = std::io::Error::last_os_error();
        drop(temp);
        // SAFETY: directory is open and temp_name is a live C string.
        let _ = unsafe { libc::unlinkat(directory.as_raw_fd(), temp_name.as_ptr(), 0) };
        if is_zero_copy_fallback_errno(&error) {
            return Ok(false);
        }
        return Err(error.into());
    }

    let mut temp_consumed = false;
    let result = (|| -> anyhow::Result<()> {
        temp.seek(SeekFrom::Start(0))?;
        verify_existing_streaming_object(
            &temp,
            expected_bytes,
            expected_digest,
            chunk_bytes,
            priority,
            before_existing_chunk,
            "PITR source object digest does not match segment metadata",
        )?;
        temp.sync_all()?;
        temp_consumed = rename_temp_noreplace(
            directory,
            &temp_name,
            final_name,
            expected_bytes,
            expected_digest,
            chunk_bytes,
            priority,
        )?;
        Ok(())
    })();

    drop(temp);
    if !temp_consumed {
        cleanup_unconsumed_temp(directory, &temp_name, &result)?;
    }
    result?;
    Ok(true)
}

#[cfg(target_os = "linux")]
fn link_temp_from_source(
    directory: &File,
    name: &str,
    source_path: &Path,
) -> anyhow::Result<Option<CString>> {
    let source_cstr = CString::new(source_path.as_os_str().as_bytes())?;
    for _ in 0..64 {
        let sequence = STAGE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let temp_name = CString::new(format!(".{name}.tmp-{}-{sequence}", std::process::id()))?;
        // SAFETY: AT_FDCWD, directory, and both NUL-terminated C strings remain valid for linkat.
        let linked = unsafe {
            libc::linkat(
                libc::AT_FDCWD,
                source_cstr.as_ptr(),
                directory.as_raw_fd(),
                temp_name.as_ptr(),
                0,
            )
        };
        if linked == 0 {
            return Ok(Some(temp_name));
        }
        let error = std::io::Error::last_os_error();
        if error.kind() == std::io::ErrorKind::AlreadyExists {
            continue;
        }
        if is_zero_copy_fallback_errno(&error) {
            return Ok(None);
        }
        return Err(error.into());
    }

    anyhow::bail!("failed to allocate unique hard-link archive staging name")
}

#[cfg(target_os = "linux")]
#[allow(clippy::too_many_arguments)]
fn try_publish_via_hard_link(
    directory: &File,
    name: &str,
    final_name: &CString,
    source_path: &Path,
    expected_bytes: u64,
    expected_digest: [u8; 32],
    chunk_bytes: usize,
    priority: Option<&parking_lot::Mutex<crate::pitr::api::ArchiveIoPriority>>,
    before_existing_chunk: &mut impl FnMut(u64) -> anyhow::Result<()>,
) -> anyhow::Result<bool> {
    let Some(temp_name) = link_temp_from_source(directory, name, source_path)? else {
        return Ok(false);
    };

    let mut temp_consumed = false;
    let result = (|| -> anyhow::Result<()> {
        let temp = open_existing(directory, &temp_name)?;
        verify_existing_streaming_object(
            &temp,
            expected_bytes,
            expected_digest,
            chunk_bytes,
            priority,
            before_existing_chunk,
            "PITR source object digest does not match segment metadata",
        )?;
        temp.sync_all()?;
        drop(temp);
        temp_consumed = rename_temp_noreplace(
            directory,
            &temp_name,
            final_name,
            expected_bytes,
            expected_digest,
            chunk_bytes,
            priority,
        )?;
        Ok(())
    })();

    if !temp_consumed {
        cleanup_unconsumed_temp(directory, &temp_name, &result)?;
    }
    result?;
    Ok(true)
}

#[cfg(target_os = "linux")]
#[inline]
fn hint_archive_async_writeback(fd: std::os::unix::io::RawFd, offset: u64, nbytes: u64) {
    if nbytes == 0 {
        return;
    }
    let (Ok(offset), Ok(nbytes)) = (
        libc::off64_t::try_from(offset),
        libc::off64_t::try_from(nbytes),
    ) else {
        return;
    };
    // Advisory writeback hint; `sync_all()` remains the durability barrier.
    // SAFETY: `fd` is owned by the caller's live `File` handle for the syscall.
    let _ = unsafe { libc::sync_file_range(fd, offset, nbytes, libc::SYNC_FILE_RANGE_WRITE) };
}

#[cfg(target_os = "linux")]
fn verify_existing_streaming_object(
    file: &File,
    expected_bytes: u64,
    expected_digest: [u8; 32],
    chunk_bytes: usize,
    priority: Option<&parking_lot::Mutex<crate::pitr::api::ArchiveIoPriority>>,
    before_chunk: &mut impl FnMut(u64) -> anyhow::Result<()>,
    context: &str,
) -> anyhow::Result<()> {
    let actual_bytes = file.metadata()?.len();
    anyhow::ensure!(actual_bytes == expected_bytes, "{context}");

    let mut hasher = Sha256::new();
    let buf_len = usize::try_from(
        expected_bytes
            .min((chunk_bytes as u64).max(1))
            .min(ARCHIVE_STREAM_BUFFER_BYTES as u64),
    )
    .unwrap_or(ARCHIVE_STREAM_BUFFER_BYTES);
    let mut buffer = vec![0_u8; buf_len];
    let mut reader = file;
    let mut remaining = expected_bytes;

    while remaining > 0 {
        let amount = remaining.min(buf_len as u64);
        before_chunk(amount)?;
        if priority.is_some_and(|priority| {
            *priority.lock() == crate::pitr::api::ArchiveIoPriority::Background
        }) {
            std::thread::yield_now();
        }
        let slice = &mut buffer[..amount as usize];
        reader.read_exact(slice)?;
        hasher.update(&*slice);
        remaining -= amount;
    }

    let mut trailing = [0_u8; 1];
    anyhow::ensure!(reader.read(&mut trailing)? == 0, "{context}");
    let actual_digest: [u8; 32] = hasher.finalize().into();
    anyhow::ensure!(actual_digest == expected_digest, "{context}");

    Ok(())
}

#[cfg(target_os = "linux")]
#[allow(clippy::too_many_arguments)]
fn publish_one_streaming_file(
    directory: &File,
    name: &str,
    source_path: &Path,
    expected_bytes: u64,
    expected_digest: [u8; 32],
    chunk_bytes: usize,
    priority: Option<&parking_lot::Mutex<crate::pitr::api::ArchiveIoPriority>>,
    transfer_mode: crate::pitr::api::ArchiveTransferMode,
    before_chunk: &mut impl FnMut(u64) -> anyhow::Result<()>,
    before_existing_chunk: &mut impl FnMut(u64) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let final_name = CString::new(name)?;
    if let Ok(existing) = open_existing(directory, &final_name) {
        verify_existing_streaming_object(
            &existing,
            expected_bytes,
            expected_digest,
            chunk_bytes,
            priority,
            before_existing_chunk,
            "existing archive object identity mismatch",
        )?;

        return Ok(());
    }

    if expected_bytes > 0 && !matches!(transfer_mode, crate::pitr::api::ArchiveTransferMode::Copy) {
        if try_publish_via_ficlone(
            directory,
            name,
            &final_name,
            source_path,
            expected_bytes,
            expected_digest,
            chunk_bytes,
            priority,
            before_existing_chunk,
        )? {
            return Ok(());
        }
        if matches!(
            transfer_mode,
            crate::pitr::api::ArchiveTransferMode::HardLink
        ) && try_publish_via_hard_link(
            directory,
            name,
            &final_name,
            source_path,
            expected_bytes,
            expected_digest,
            chunk_bytes,
            priority,
            before_existing_chunk,
        )? {
            return Ok(());
        }
    }

    let mut source = open_verified_source_regular_file(source_path, expected_bytes)?;

    let buf_len = usize::try_from(
        expected_bytes
            .min(chunk_bytes as u64)
            .min(ARCHIVE_STREAM_BUFFER_BYTES as u64),
    )
    .unwrap_or(ARCHIVE_STREAM_BUFFER_BYTES);
    let mut buffer = vec![0_u8; buf_len];
    let mut hasher = Sha256::new();
    let mut remaining = expected_bytes;
    let mut written = 0_u64;
    let mut synced_range_offset = 0_u64;
    let mut staging: Option<(CString, File)> = None;
    let mut temp_consumed = false;

    let result = (|| -> anyhow::Result<()> {
        if remaining == 0 {
            staging = Some(create_temp(directory, name)?);
        }
        while remaining > 0 {
            let amount = remaining.min(buf_len as u64);
            before_chunk(amount)?;
            if staging.is_none() {
                staging = Some(create_temp(directory, name)?);
            }
            if priority.is_some_and(|priority| {
                *priority.lock() == crate::pitr::api::ArchiveIoPriority::Background
            }) {
                std::thread::yield_now();
            }
            let slice = &mut buffer[..amount as usize];
            source.read_exact(slice)?;
            hasher.update(&*slice);
            let (_, temp) = staging
                .as_mut()
                .expect("staging file created before streaming write");
            temp.write_all(slice)?;
            remaining -= amount;
            written = written.saturating_add(amount);
            let pending = written.saturating_sub(synced_range_offset);
            if pending >= ARCHIVE_SYNC_FILE_RANGE_CHUNK_BYTES {
                hint_archive_async_writeback(temp.as_raw_fd(), synced_range_offset, pending);
                synced_range_offset = written;
            }
        }
        let mut trailing = [0_u8; 1];
        anyhow::ensure!(
            source.read(&mut trailing)? == 0,
            "PITR source object grew while streaming archive"
        );
        let actual_digest: [u8; 32] = hasher.finalize().into();
        anyhow::ensure!(
            actual_digest == expected_digest,
            "PITR source object digest does not match segment metadata"
        );

        let (temp_name, temp) = staging
            .as_ref()
            .expect("staging file created before sync and rename");
        temp.sync_all()?;
        temp_consumed = rename_temp_noreplace(
            directory,
            temp_name,
            &final_name,
            expected_bytes,
            expected_digest,
            chunk_bytes,
            priority,
        )?;

        Ok(())
    })();

    if let Some((temp_name, temp)) = staging {
        drop(temp);
        if !temp_consumed {
            cleanup_unconsumed_temp(directory, &temp_name, &result)?;
        }
    }

    result
}

#[cfg(target_os = "linux")]
fn publish_one_chunked(
    directory: &File,
    name: &str,
    bytes: &[u8],
    chunk_bytes: usize,
    priority: Option<&parking_lot::Mutex<crate::pitr::api::ArchiveIoPriority>>,
    before_chunk: &mut impl FnMut(u64) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let final_name = CString::new(name)?;
    if let Ok(existing) = open_existing(directory, &final_name) {
        let existing_bytes =
            read_bounded_file(&existing, (bytes.len() as u64).saturating_add(1), priority)?;
        anyhow::ensure!(
            existing_bytes == bytes,
            "existing archive object identity mismatch"
        );
        for chunk in bytes.chunks(chunk_bytes) {
            before_chunk(chunk.len() as u64)?;
        }
        return Ok(());
    }
    let (temp_name, mut temp) = create_temp(directory, name)?;
    let mut temp_consumed = false;
    let result = (|| -> anyhow::Result<()> {
        for chunk in bytes.chunks(chunk_bytes) {
            before_chunk(chunk.len() as u64)?;
            temp.write_all(chunk)?;
        }
        temp.sync_all()?;
        // SAFETY: directory is open and both NUL-terminated names remain valid for the syscall.
        let rename = unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                directory.as_raw_fd(),
                temp_name.as_ptr(),
                directory.as_raw_fd(),
                final_name.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        if rename != 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::AlreadyExists {
                return Err(error.into());
            }
            let existing = open_existing(directory, &final_name)?;
            let existing_bytes =
                read_bounded_file(&existing, (bytes.len() as u64).saturating_add(1), priority)?;
            anyhow::ensure!(
                existing_bytes == bytes,
                "concurrent archive object identity mismatch"
            );
        } else {
            temp_consumed = true;
            #[cfg(test)]
            if std::env::var_os("PITR_PROCESS_KILL_AFTER_OBJECT_RENAME").is_some() {
                // SAFETY: this is an isolated child-process crash test at the
                // object-publication boundary.
                unsafe { libc::_exit(137) }
            }
        }

        Ok(())
    })();
    drop(temp);

    if !temp_consumed {
        // SAFETY: directory is open and temp_name is a live C string.
        let unlink = unsafe { libc::unlinkat(directory.as_raw_fd(), temp_name.as_ptr(), 0) };
        if unlink != 0 && result.is_ok() {
            return Err(std::io::Error::last_os_error().into());
        }
        sync_fd(directory)?;
    }

    result
}

#[cfg(target_os = "linux")]
fn read_bounded_file(
    file: &File,
    limit: u64,
    priority: Option<&parking_lot::Mutex<crate::pitr::api::ArchiveIoPriority>>,
) -> anyhow::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut buffer = [0_u8; 64 * 1024];
    let mut reader = file.take(limit);

    loop {
        if priority.is_some_and(|priority| {
            *priority.lock() == crate::pitr::api::ArchiveIoPriority::Background
        }) {
            std::thread::yield_now();
        }
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        bytes.extend_from_slice(&buffer[..read]);
    }

    Ok(bytes)
}

#[cfg(target_os = "linux")]
fn write_chunked(
    file: &mut File,
    bytes: &[u8],
    priority: Option<&parking_lot::Mutex<crate::pitr::api::ArchiveIoPriority>>,
) -> anyhow::Result<()> {
    for chunk in bytes.chunks(64 * 1024) {
        if priority.is_some_and(|priority| {
            *priority.lock() == crate::pitr::api::ArchiveIoPriority::Background
        }) {
            std::thread::yield_now();
        }
        file.write_all(chunk)?;
    }

    Ok(())
}

#[cfg(target_os = "linux")]
fn create_temp(directory: &File, name: &str) -> anyhow::Result<(CString, File)> {
    for _ in 0..64 {
        let sequence = STAGE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let temp_name = CString::new(format!(".{name}.tmp-{}-{sequence}", std::process::id()))?;
        // SAFETY: directory is open and temp_name is a live C string.
        let fd = unsafe {
            libc::openat(
                directory.as_raw_fd(),
                temp_name.as_ptr(),
                libc::O_RDWR | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW,
                0o600,
            )
        };
        if fd >= 0 {
            // SAFETY: openat succeeded, so fd is a new descriptor transferred to this File.
            return Ok((temp_name, unsafe { File::from_raw_fd(fd) }));
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::AlreadyExists {
            return Err(error.into());
        }
    }

    anyhow::bail!("failed to allocate unique archive staging name")
}

#[cfg(target_os = "linux")]
fn is_archive_temp_name(name: &str) -> bool {
    let Some(name) = name.strip_prefix('.') else {
        return false;
    };
    let Some((object, suffix)) = name.split_once(".tmp-") else {
        return false;
    };
    let Some((stem, extension)) = object.rsplit_once('.') else {
        return false;
    };
    let fields = stem.split('-').collect::<Vec<_>>();
    if fields.len() != 4
        || (extension != "wal" && extension != "seal" && extension != "v9idx")
        || fields[0].len() != 32
        || fields[1].len() != 32
        || fields[2].len() != 16
        || fields[3].len() != 64
        || fields.iter().any(|field| {
            !field
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        })
    {
        return false;
    }
    let mut suffix = suffix.split('-');

    (object.ends_with(".wal") || object.ends_with(".seal") || object.ends_with(".v9idx"))
        && suffix
            .next()
            .is_some_and(|pid| !pid.is_empty() && pid.bytes().all(|byte| byte.is_ascii_digit()))
        && suffix.next().is_some_and(|sequence| {
            !sequence.is_empty() && sequence.bytes().all(|byte| byte.is_ascii_digit())
        })
        && suffix.next().is_none()
}

#[cfg(target_os = "linux")]
fn open_existing(directory: &File, name: &CString) -> anyhow::Result<File> {
    // SAFETY: directory is open and name is a live NUL-terminated string.
    let fd = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK,
        )
    };
    anyhow::ensure!(fd >= 0, std::io::Error::last_os_error());
    // SAFETY: openat succeeded, so fd is a new descriptor transferred to this File.
    let file = unsafe { File::from_raw_fd(fd) };
    // SAFETY: libc::stat is a plain C struct whose fields are valid when zero-initialized.
    let mut stat = unsafe { std::mem::zeroed::<libc::stat>() };
    anyhow::ensure!(
        // SAFETY: file owns a live descriptor and stat points to an initialized writable
        // libc::stat.
        unsafe { libc::fstat(file.as_raw_fd(), &mut stat) } == 0,
        std::io::Error::last_os_error()
    );
    anyhow::ensure!(
        stat.st_mode & libc::S_IFMT == libc::S_IFREG,
        "archive object is not a regular file"
    );

    Ok(file)
}

#[cfg(target_os = "linux")]
fn open_dir(path: &Path) -> anyhow::Result<File> {
    // SAFETY: the temporary CString remains alive through open and the path bytes are
    // NUL-terminated.
    let fd = unsafe {
        libc::open(
            CString::new(path.as_os_str().as_bytes())?.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW,
        )
    };
    anyhow::ensure!(fd >= 0, std::io::Error::last_os_error());

    // SAFETY: open succeeded, so fd is a new descriptor transferred to this File.
    Ok(unsafe { File::from_raw_fd(fd) })
}

#[cfg(target_os = "linux")]
fn open_dir_at(parent: &File, name: &str) -> anyhow::Result<File> {
    let name = CString::new(name)?;
    // SAFETY: parent is open and name is a live NUL-terminated string.
    let fd = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW,
        )
    };
    anyhow::ensure!(fd >= 0, std::io::Error::last_os_error());

    // SAFETY: openat succeeded, so fd is a new descriptor transferred to this File.
    Ok(unsafe { File::from_raw_fd(fd) })
}

#[cfg(target_os = "linux")]
fn sync_fd(file: &File) -> anyhow::Result<()> {
    anyhow::ensure!(
        // SAFETY: file owns a live descriptor and fsync retains no pointers after returning.
        unsafe { libc::fsync(file.as_raw_fd()) } == 0,
        std::io::Error::last_os_error()
    );

    Ok(())
}

impl PitrArchiveCatalog {
    pub(crate) fn open(bytes: Vec<u8>) -> anyhow::Result<Self> {
        replay_catalog(&bytes)?;

        Ok(Self { bytes })
    }

    pub(crate) fn prepare_objects(
        &self,
        metadata: &SegmentMetadata,
        wal: &[u8],
        seal: &[u8],
    ) -> anyhow::Result<PreparedArchiveObjects> {
        let wal_digest_policy = SourceObjectDigest::for_wal_format(metadata.wal_format_version)?;
        anyhow::ensure!(
            wal_digest_policy.digest(wal)?.as_slice() == metadata.wal_digest,
            "archived WAL digest mismatch"
        );
        anyhow::ensure!(
            Sha256::digest(seal).as_slice() == metadata.seal_digest,
            "archived seal digest mismatch"
        );
        self.prepare_objects_from_verified_sources(metadata, wal, seal, false)
    }

    /// Prepare archive objects from `wal` and `seal` slices whose SHA-256
    /// digests were already verified against `metadata` in the same call.
    ///
    /// When `skip_v8_wal_verify` is `true`, the V8 seal sidecar is still
    /// decoded and bound to `metadata` (digest, boundary, header identity,
    /// commit range), without re-scanning the entire WAL image to rebuild the
    /// seal a second time.
    pub(crate) fn prepare_objects_from_verified_sources(
        &self,
        metadata: &SegmentMetadata,
        wal: &[u8],
        seal: &[u8],
        skip_v8_wal_verify: bool,
    ) -> anyhow::Result<PreparedArchiveObjects> {
        metadata.validate()?;
        anyhow::ensure!(!seal.is_empty(), "archived seal must be nonempty");
        anyhow::ensure!(
            metadata.wal_bytes == wal.len() as u64,
            "archived WAL length mismatch"
        );
        let wal_digest_policy = SourceObjectDigest::for_wal_format(metadata.wal_format_version)?;
        match metadata.wal_format_version {
            crate::wal::format::WAL_FORMAT_VERSION_V7 => {
                verify_v7_archive_objects(metadata, wal, seal)?;
            }
            crate::wal::format::WAL_FORMAT_VERSION_V8 => {
                if skip_v8_wal_verify {
                    decode_v8_archive_seal(metadata, seal)?;
                } else {
                    verify_v8_archive_objects(metadata, wal, seal)?;
                }
            }
            _ => {}
        }

        Ok(PreparedArchiveObjects {
            wal_name: archive_object_name(
                metadata.key.timeline_id,
                metadata.key.archive_epoch_id,
                metadata.key.segment_id,
                ArchiveObjectKind::Wal,
                metadata.wal_digest,
            ),
            seal_name: archive_object_name(
                metadata.key.timeline_id,
                metadata.key.archive_epoch_id,
                metadata.key.segment_id,
                ArchiveObjectKind::Seal,
                metadata.seal_digest,
            ),
            wal_bytes: wal.len() as u64,
            seal_bytes: seal.len() as u64,
            segment_metadata: metadata.clone(),
            wal_digest_policy,
        })
    }

    /// Prepare archive object descriptors for a verified live V8 segment whose
    /// WAL will be streamed directly from disk (with exact length and SHA-256
    /// verification during copy) instead of buffered in memory.
    pub(crate) fn prepare_v8_streaming_objects(
        &self,
        metadata: &SegmentMetadata,
        seal: &[u8],
    ) -> anyhow::Result<PreparedArchiveObjects> {
        metadata.validate()?;
        anyhow::ensure!(
            metadata.wal_format_version == crate::wal::format::WAL_FORMAT_VERSION_V8,
            "streaming V8 archive requires WAL format V8"
        );
        anyhow::ensure!(!seal.is_empty(), "archived seal must be nonempty");
        decode_v8_archive_seal(metadata, seal)?;

        Ok(PreparedArchiveObjects {
            wal_name: archive_object_name(
                metadata.key.timeline_id,
                metadata.key.archive_epoch_id,
                metadata.key.segment_id,
                ArchiveObjectKind::Wal,
                metadata.wal_digest,
            ),
            seal_name: archive_object_name(
                metadata.key.timeline_id,
                metadata.key.archive_epoch_id,
                metadata.key.segment_id,
                ArchiveObjectKind::Seal,
                metadata.seal_digest,
            ),
            wal_bytes: metadata.wal_bytes,
            seal_bytes: seal.len() as u64,
            segment_metadata: metadata.clone(),
            wal_digest_policy: SourceObjectDigest::WholeObject,
        })
    }

    pub(crate) fn commit_segment(
        &mut self,
        metadata: SegmentMetadata,
        prepared: &PreparedArchiveObjects,
    ) -> anyhow::Result<ArchivePublicationOutcome> {
        let expected_wal_name = archive_object_name(
            metadata.key.timeline_id,
            metadata.key.archive_epoch_id,
            metadata.key.segment_id,
            ArchiveObjectKind::Wal,
            metadata.wal_digest,
        );
        let expected_seal_name = archive_object_name(
            metadata.key.timeline_id,
            metadata.key.archive_epoch_id,
            metadata.key.segment_id,
            ArchiveObjectKind::Seal,
            metadata.seal_digest,
        );
        anyhow::ensure!(
            prepared.wal_name == expected_wal_name,
            "prepared WAL identity does not match segment"
        );
        anyhow::ensure!(
            prepared.seal_name == expected_seal_name,
            "prepared seal identity does not match segment"
        );
        anyhow::ensure!(
            prepared.wal_bytes == metadata.wal_bytes,
            "prepared WAL length does not match segment"
        );
        anyhow::ensure!(prepared.seal_bytes > 0, "prepared seal must be nonempty");
        anyhow::ensure!(
            prepared.segment_metadata == metadata,
            "prepared segment metadata does not match segment"
        );
        let replay = replay_catalog(&self.bytes)?;
        anyhow::ensure!(
            replay.retained_offset == self.bytes.len(),
            "catalog has an unreconciled incomplete terminal frame"
        );
        for (index, record) in replay.records.iter().enumerate() {
            if let PitrCatalogRecord::CommitSegment { metadata: existing } = record
                && existing.key == metadata.key
            {
                anyhow::ensure!(
                    existing == &metadata,
                    "archived segment metadata conflicts with catalog"
                );
                let first_sequence = replay_first_sequence(&replay.records)?;
                return Ok(ArchivePublicationOutcome::AlreadyCommitted {
                    sequence: first_sequence
                        .checked_add(index as u64)
                        .ok_or_else(|| anyhow::anyhow!("catalog sequence exhausted"))?,
                });
            }
        }
        let mut records = replay.records;
        records.push(PitrCatalogRecord::CommitSegment { metadata });
        self.bytes = encode_catalog(&records)?;
        let first_sequence = replay_first_sequence(&records)?;

        Ok(ArchivePublicationOutcome::Committed {
            sequence: first_sequence
                .checked_add(records.len() as u64 - 1)
                .ok_or_else(|| anyhow::anyhow!("catalog sequence exhausted"))?,
        })
    }

    pub(crate) fn commit_segment_v9(
        &mut self,
        metadata: crate::pitr::catalog::ArchiveSegmentMetadata,
    ) -> anyhow::Result<ArchivePublicationOutcome> {
        metadata.validate()?;
        let replay = replay_catalog(&self.bytes)?;
        anyhow::ensure!(
            replay.retained_offset == self.bytes.len(),
            "catalog has an unreconciled incomplete terminal frame"
        );
        match crate::pitr::catalog::reconcile_v9_segment_commit(&replay, &metadata)? {
            crate::pitr::catalog::V9CommitReconciliation::AlreadyCommitted => {
                let first_sequence = replay_first_sequence(&replay.records)?;
                let index = replay
                    .records
                    .iter()
                    .position(|record| match record {
                        PitrCatalogRecord::CommitSegmentV9 { metadata: existing } => {
                            existing.key == metadata.key
                        }
                        PitrCatalogRecord::RetentionSnapshot(snapshot) => {
                            snapshot.v9_segments.iter().any(|m| m.key == metadata.key)
                        }
                        _ => false,
                    })
                    .ok_or_else(|| {
                        anyhow::anyhow!("reconciled V9 catalog entry disappeared during commit")
                    })?;
                Ok(ArchivePublicationOutcome::AlreadyCommitted {
                    sequence: first_sequence
                        .checked_add(index as u64)
                        .ok_or_else(|| anyhow::anyhow!("catalog sequence exhausted"))?,
                })
            }
            crate::pitr::catalog::V9CommitReconciliation::NotPresent => {
                let mut records = replay.records;
                records.push(PitrCatalogRecord::CommitSegmentV9 {
                    metadata: Box::new(metadata),
                });
                self.bytes = encode_catalog(&records)?;
                let first_sequence = replay_first_sequence(&records)?;
                Ok(ArchivePublicationOutcome::Committed {
                    sequence: first_sequence
                        .checked_add(records.len() as u64 - 1)
                        .ok_or_else(|| anyhow::anyhow!("catalog sequence exhausted"))?,
                })
            }
        }
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

pub(crate) fn verify_v7_archive_objects(
    metadata: &SegmentMetadata,
    wal: &[u8],
    seal_bytes: &[u8],
) -> anyhow::Result<()> {
    let seal = decode_v7_archive_seal(metadata, seal_bytes)?;
    seal.verify_wal(wal)?;

    Ok(())
}

pub(crate) fn verify_v8_archive_objects(
    metadata: &SegmentMetadata,
    wal: &[u8],
    seal_bytes: &[u8],
) -> anyhow::Result<()> {
    let seal = decode_v8_archive_seal(metadata, seal_bytes)?;
    seal.verify_wal(wal)?;

    Ok(())
}

/// Decode and bind a v8 seal sidecar to its catalog descriptor.
///
/// Archive preparation additionally verifies the exact frozen WAL image before
/// publishing or accepting the object pair.
pub(crate) fn decode_v8_archive_seal(
    metadata: &SegmentMetadata,
    seal_bytes: &[u8],
) -> anyhow::Result<crate::pitr::seal::V8Seal> {
    metadata.validate()?;
    anyhow::ensure!(
        metadata.wal_format_version == crate::wal::format::WAL_FORMAT_VERSION_V8,
        "segment is not a v8 WAL"
    );
    anyhow::ensure!(
        Sha256::digest(seal_bytes).as_slice() == metadata.seal_digest,
        "v8 archive seal digest mismatch"
    );
    let boundary = metadata
        .immutable_boundary
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("v8 archive descriptor has no immutable boundary"))?;
    let seal = crate::pitr::seal::V8Seal::decode(seal_bytes, metadata.wal_bytes)?;
    anyhow::ensure!(
        seal.boundary == *boundary,
        "v8 archive seal boundary mismatch"
    );
    anyhow::ensure!(
        seal.header.timeline_id == metadata.key.timeline_id
            && seal.header.archive_epoch_id == metadata.key.archive_epoch_id
            && seal.header.segment_id == metadata.key.segment_id
            && seal.header.predecessor == metadata.predecessor
            && seal.header.flags == boundary.active.wal_header_flags
            && seal.header.lane_id == boundary.active.lane_id
            && seal.header.lane_count == boundary.active.lane_count,
        "v8 archive seal identity mismatch"
    );
    anyhow::ensure!(
        seal.entries.len() as u64 == metadata.batch_count
            && seal.entries.first().map(|entry| entry.commit_ts) == metadata.first_commit_ts
            && seal.entries.last().map(|entry| entry.commit_ts) == metadata.last_commit_ts,
        "v8 archive seal commit range mismatch"
    );

    Ok(seal)
}

/// Validate a frozen v8 archive pair and decode its ticket-ordered replay
/// batches. The terminal FRONTIER and every batch are checked in the same
/// recovery pass that rebuilds the seal index.
pub(crate) fn decode_v8_archive_batches(
    metadata: &SegmentMetadata,
    wal: &[u8],
    seal_bytes: &[u8],
    limits: crate::pitr::WalV5Limits,
) -> anyhow::Result<Vec<crate::pitr::WalBatch>> {
    let seal = decode_v8_archive_seal(metadata, seal_bytes)?;
    let wal_len = u64::try_from(wal.len())?;
    anyhow::ensure!(
        wal_len == seal.boundary.sealed_end,
        "v8 archive WAL length differs from its immutable seal"
    );

    seal.decode_wal_batches(wal, limits)
}

/// Validate a frozen v7 archive pair and decode its ticket-ordered batches.
pub(crate) fn decode_v7_archive_batches(
    metadata: &SegmentMetadata,
    wal: &[u8],
    seal_bytes: &[u8],
    limits: crate::pitr::WalV5Limits,
) -> anyhow::Result<Vec<crate::pitr::WalBatch>> {
    let seal = decode_v7_archive_seal(metadata, seal_bytes)?;

    seal.decode_wal_batches(wal, limits)
}

/// Decode and bind a v7 seal sidecar to its catalog descriptor.
///
/// Repository metadata consumers can use this when they need the seal index
/// without loading the whole WAL image. Archive preparation additionally calls
/// `verify_wal` before publishing or accepting the frozen object pair.
pub(crate) fn decode_v7_archive_seal(
    metadata: &SegmentMetadata,
    seal_bytes: &[u8],
) -> anyhow::Result<crate::pitr::seal::V7Seal> {
    metadata.validate()?;
    anyhow::ensure!(
        metadata.wal_format_version == crate::wal::format::WAL_FORMAT_VERSION_V7,
        "segment is not a v7 WAL"
    );
    anyhow::ensure!(
        Sha256::digest(seal_bytes).as_slice() == metadata.seal_digest,
        "v7 archive seal digest mismatch"
    );
    let boundary = metadata
        .immutable_boundary
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("v7 archive descriptor has no immutable boundary"))?;
    let seal = crate::pitr::seal::V7Seal::decode(seal_bytes, metadata.wal_bytes)?;
    anyhow::ensure!(
        seal.boundary == *boundary,
        "v7 archive seal boundary mismatch"
    );
    anyhow::ensure!(
        seal.header.timeline_id == metadata.key.timeline_id
            && seal.header.archive_epoch_id == metadata.key.archive_epoch_id
            && seal.header.segment_id == metadata.key.segment_id
            && seal.header.predecessor == metadata.predecessor,
        "v7 archive seal identity mismatch"
    );
    anyhow::ensure!(
        seal.entries.len() as u64 == metadata.batch_count
            && seal.entries.first().map(|entry| entry.commit_ts) == metadata.first_commit_ts
            && seal.entries.last().map(|entry| entry.commit_ts) == metadata.last_commit_ts,
        "v7 archive seal commit range mismatch"
    );

    Ok(seal)
}

fn replay_first_sequence(records: &[PitrCatalogRecord]) -> anyhow::Result<u64> {
    match records.first() {
        Some(PitrCatalogRecord::RetentionSnapshot(snapshot)) => snapshot
            .replaced_prefix_high_water
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("catalog sequence exhausted")),
        _ => Ok(1),
    }
}

fn hex<const N: usize>(bytes: [u8; N]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pitr::{
        ArchiveEpochId, ChainAnchor, RecordedAt, SegmentAnchor, SegmentId, TimelineId, WalBatch,
        WalEntry,
    };

    /// The segment's identity, shared by its WAL header and its metadata.
    fn header() -> crate::pitr::WalV5Header {
        crate::tests::harness::pitr_segment_header(
            TimelineId([2; 16]),
            ArchiveEpochId([3; 16]),
            SegmentId(1),
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
            crate::pitr::WAL_V5_VERSION,
        )
    }

    /// A real v5 WAL, not a stand-in: the digest rules are defined over the
    /// encoding, so a payload that is not a WAL cannot be verified under one.
    fn wal_bytes() -> Vec<u8> {
        crate::tests::harness::pitr_segment_wal_bytes(header())
    }

    fn metadata() -> SegmentMetadata {
        let wal_digest =
            crate::tests::harness::pitr_wal_digest(&wal_bytes(), crate::pitr::WAL_V5_VERSION);
        let seal_digest = Sha256::digest(b"seal").into();

        SegmentMetadata {
            key: crate::pitr::catalog::SegmentKey {
                repository_id: [1; 16],
                timeline_id: TimelineId([2; 16]),
                archive_epoch_id: ArchiveEpochId([3; 16]),
                segment_id: SegmentId(1),
            },
            wal_format_version: crate::pitr::WAL_V5_VERSION,
            seal_format_version: 1,
            immutable_boundary: None,
            anchor: SegmentAnchor {
                segment_id: SegmentId(1),
                wal_digest,
                seal_digest,
            },
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
            first_commit_ts: Some(1),
            last_commit_ts: Some(1),
            batch_count: 1,
            logical_bytes: wal_bytes().len() as u64,
            wal_bytes: wal_bytes().len() as u64,
            wal_digest,
            seal_digest,
            source_identity: [4; 32],
        }
    }

    fn v8_archive_objects() -> (SegmentMetadata, Vec<u8>, Vec<u8>) {
        use crate::wal::v8::codec::{
            WalV8Header, encode_generation_zero_frontier, frame_record_digest,
        };

        let key = crate::pitr::catalog::SegmentKey {
            repository_id: [1; 16],
            timeline_id: TimelineId([2; 16]),
            archive_epoch_id: ArchiveEpochId([3; 16]),
            segment_id: SegmentId(8),
        };
        let predecessor = ChainAnchor::Genesis {
            archive_epoch_id: key.archive_epoch_id,
        };
        let header = WalV8Header {
            timeline_id: key.timeline_id,
            archive_epoch_id: key.archive_epoch_id,
            segment_id: key.segment_id,
            predecessor,
            incarnation: [5; 16],
            flags: 0,
            lane_id: 0,
            lane_count: 0,
        };
        let header_bytes = header.encode().unwrap();
        let physical_header_digest = header.physical_digest().unwrap();
        let prefix_digest = header.initial_prefix_digest().unwrap();
        let generation_zero =
            encode_generation_zero_frontier(physical_header_digest, prefix_digest).unwrap();
        let mut wal = header_bytes.to_vec();
        wal.extend_from_slice(&generation_zero);
        let wal_digest = Sha256::digest(&wal).into();
        let seal = crate::pitr::seal::V8Seal {
            header,
            boundary: crate::pitr::manifest::ImmutableBoundary {
                active: crate::pitr::manifest::ActiveBoundary {
                    timeline_id: key.timeline_id.0,
                    archive_epoch_id: key.archive_epoch_id.0,
                    segment_id: key.segment_id.0,
                    incarnation: header.incarnation,
                    wal_format: crate::pitr::manifest::PitrWalFormat::V8,
                    ticket_end: 0,
                    durable_end: crate::wal::v8::WAL_V8_HEADER_LEN as u64,
                    last_commit_ts: 0,
                    prefix_digest,
                    wal_header_flags: 0,
                    lane_id: 0,
                    lane_count: 0,
                },
                sealed_end: wal.len() as u64,
                terminal_frontier_digest: frame_record_digest(&generation_zero).unwrap(),
                wal_digest,
            },
            entries: Vec::new(),
        };
        let seal_bytes = seal.encode().unwrap();
        let seal_digest = Sha256::digest(&seal_bytes).into();
        let mut source_identity = Sha256::new();
        source_identity.update(wal_digest);
        source_identity.update(seal_digest);
        let boundary = crate::pitr::manifest::ImmutableBoundary { ..seal.boundary };

        let metadata = SegmentMetadata {
            key,
            wal_format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
            seal_format_version: 3,
            immutable_boundary: Some(Box::new(boundary)),
            anchor: SegmentAnchor {
                segment_id: key.segment_id,
                wal_digest,
                seal_digest,
            },
            predecessor,
            first_commit_ts: None,
            last_commit_ts: None,
            batch_count: 0,
            logical_bytes: wal.len() as u64,
            wal_bytes: wal.len() as u64,
            wal_digest,
            seal_digest,
            source_identity: source_identity.finalize().into(),
        };

        (metadata, wal, seal_bytes)
    }

    fn v8_archive_objects_with_one_batch() -> (SegmentMetadata, Vec<u8>, Vec<u8>, WalBatch) {
        v8_archive_objects_with_one_batch_after(ChainAnchor::Genesis {
            archive_epoch_id: ArchiveEpochId([3; 16]),
        })
    }

    fn v8_archive_objects_with_one_batch_after(
        predecessor: ChainAnchor,
    ) -> (SegmentMetadata, Vec<u8>, Vec<u8>, WalBatch) {
        use crate::wal::v8::{
            codec::{
                WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY, WAL_V8_FRAME_LEN, WalV8DataFragmentHeader,
                WalV8Frontier, WalV8Header, data_fragment_count, encode_frontier_successor,
                encode_generation_zero_frontier, frame_record_digest,
            },
            digest::{self, WalV8EntryHasher},
        };

        let key = crate::pitr::catalog::SegmentKey {
            repository_id: [1; 16],
            timeline_id: TimelineId([2; 16]),
            archive_epoch_id: ArchiveEpochId([3; 16]),
            segment_id: SegmentId(9),
        };
        let header = WalV8Header {
            timeline_id: key.timeline_id,
            archive_epoch_id: key.archive_epoch_id,
            segment_id: key.segment_id,
            predecessor,
            incarnation: [6; 16],
            flags: 0,
            lane_id: 0,
            lane_count: 0,
        };
        let header_bytes = header.encode().unwrap();
        let physical_header_digest = header.physical_digest().unwrap();
        let initial_prefix_digest = header.initial_prefix_digest().unwrap();
        let generation_zero =
            encode_generation_zero_frontier(physical_header_digest, initial_prefix_digest).unwrap();
        let generation_zero_digest = frame_record_digest(&generation_zero).unwrap();
        let mut wal = header_bytes.to_vec();
        wal.extend_from_slice(&generation_zero);

        let batch = WalBatch {
            commit_ts: 17,
            recorded_at: RecordedAt { secs: 42, nanos: 7 },
            entries: vec![WalEntry::Put {
                key: b"archive-key".to_vec(),
                value: b"archive-value".to_vec(),
            }],
        };
        let legacy_batch =
            crate::pitr::encode_v5_batch(&batch, crate::pitr::LIVE_WAL_V5_LIMITS).unwrap();
        let entry_len =
            usize::try_from(u32::from_be_bytes(legacy_batch[24..28].try_into().unwrap())).unwrap();
        let entry_start = crate::pitr::WAL_V5_BATCH_HEADER_LEN;
        let entries = &legacy_batch[entry_start..entry_start + entry_len];
        let logical_header = crate::wal::v8::codec::WalV8LogicalBatchHeader {
            segment_ticket: 0,
            commit_ts: batch.commit_ts,
            recorded_at_secs: batch.recorded_at.secs,
            recorded_at_nanos: batch.recorded_at.nanos,
            entry_count: u32::try_from(batch.entries.len()).unwrap(),
        }
        .encode(entries, crate::pitr::LIVE_WAL_V5_LIMITS)
        .unwrap();
        let mut logical_batch = logical_header.to_vec();
        logical_batch.extend_from_slice(entries);
        let mut entry_hasher = WalV8EntryHasher::new(u64::try_from(entries.len()).unwrap());
        entry_hasher.update(entries).unwrap();
        let entry_digest = entry_hasher.finish().unwrap();
        let batch_digest = digest::batch_digest(&logical_header, &entry_digest);
        let prefix_digest = digest::advance_prefix(
            &initial_prefix_digest,
            0,
            u64::try_from(logical_batch.len()).unwrap(),
            &batch_digest,
        );

        let data_offset = u64::try_from(wal.len()).unwrap();
        let fragment_count = data_fragment_count(u64::try_from(logical_batch.len()).unwrap())
            .expect("test batch has a valid fragment count");
        for (fragment_index, payload) in logical_batch
            .chunks(WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY)
            .enumerate()
        {
            let frame_offset =
                data_offset + u64::try_from(fragment_index).unwrap() * WAL_V8_FRAME_LEN as u64;
            let fragment = WalV8DataFragmentHeader {
                segment_ticket: 0,
                fragment_index: u32::try_from(fragment_index).unwrap(),
                fragment_count,
                batch_bytes: u64::try_from(logical_batch.len()).unwrap(),
            };
            let body = fragment.encode_body(payload).unwrap();
            let frame = crate::wal::v8::codec::encode_data_frame(
                physical_header_digest,
                initial_prefix_digest,
                frame_offset,
                &body,
            )
            .unwrap();
            wal.extend_from_slice(&frame);
        }
        let frontier_offset = u64::try_from(wal.len()).unwrap();
        let frontier = WalV8Frontier {
            generation: 1,
            ticket_end: 1,
            durable_end: frontier_offset,
            last_commit_ts: batch.commit_ts,
            prefix_digest,
            previous_frontier_offset: crate::wal::v8::WAL_V8_HEADER_LEN as u64,
            previous_frontier_digest: generation_zero_digest,
        };
        let generation_zero_frontier = WalV8Frontier {
            generation: 0,
            ticket_end: 0,
            durable_end: crate::wal::v8::WAL_V8_HEADER_LEN as u64,
            last_commit_ts: 0,
            prefix_digest: initial_prefix_digest,
            previous_frontier_offset: 0,
            previous_frontier_digest: [0; 32],
        };
        let terminal_frontier = encode_frontier_successor(
            frontier,
            generation_zero_frontier,
            crate::wal::v8::WAL_V8_HEADER_LEN as u64,
            &generation_zero_digest,
            frontier_offset,
            physical_header_digest,
            initial_prefix_digest,
        )
        .unwrap();
        let terminal_frontier_digest = frame_record_digest(&terminal_frontier).unwrap();
        wal.extend_from_slice(&terminal_frontier);
        let wal_digest: [u8; 32] = Sha256::digest(&wal).into();
        let boundary = crate::pitr::manifest::ImmutableBoundary {
            active: crate::pitr::manifest::ActiveBoundary {
                timeline_id: key.timeline_id.0,
                archive_epoch_id: key.archive_epoch_id.0,
                segment_id: key.segment_id.0,
                incarnation: header.incarnation,
                wal_format: crate::pitr::manifest::PitrWalFormat::V8,
                ticket_end: 1,
                durable_end: frontier_offset,
                last_commit_ts: batch.commit_ts,
                prefix_digest,
                wal_header_flags: 0,
                lane_id: 0,
                lane_count: 0,
            },
            sealed_end: u64::try_from(wal.len()).unwrap(),
            terminal_frontier_digest,
            wal_digest,
        };
        let seal = crate::pitr::seal::V8Seal {
            header,
            boundary,
            entries: vec![crate::pitr::seal::V8SealEntry {
                ticket: 0,
                first_data_offset: data_offset,
                packed_record_index: None,
                commit_ts: batch.commit_ts,
                recorded_at: batch.recorded_at,
            }],
        };
        let seal_bytes = seal.encode().unwrap();
        let seal_digest = Sha256::digest(&seal_bytes).into();
        let mut source_identity = Sha256::new();
        source_identity.update(wal_digest);
        source_identity.update(seal_digest);
        let metadata = SegmentMetadata {
            key,
            wal_format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
            seal_format_version: 3,
            immutable_boundary: Some(Box::new(boundary)),
            anchor: SegmentAnchor {
                segment_id: key.segment_id,
                wal_digest,
                seal_digest,
            },
            predecessor,
            first_commit_ts: Some(batch.commit_ts),
            last_commit_ts: Some(batch.commit_ts),
            batch_count: 1,
            logical_bytes: u64::try_from(logical_batch.len()).unwrap(),
            wal_bytes: u64::try_from(wal.len()).unwrap(),
            wal_digest,
            seal_digest,
            source_identity: source_identity.finalize().into(),
        };

        (metadata, wal, seal_bytes, batch)
    }

    fn v7_archive_objects() -> (SegmentMetadata, Vec<u8>, Vec<u8>) {
        v7_archive_objects_with_batches(
            SegmentId(4),
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
            &[],
        )
    }

    fn v7_archive_objects_with_batches(
        segment_id: SegmentId,
        predecessor: ChainAnchor,
        batches: &[crate::pitr::WalBatch],
    ) -> (SegmentMetadata, Vec<u8>, Vec<u8>) {
        use crate::wal::v7::codec::{
            WAL_V7_FRAME_LEN, WAL_V7_HEADER_LEN, WalV7Frontier, WalV7Header, data_fragment_count,
            encode_data_frames_into, encode_frontier_successor, encode_generation_zero_frontier,
            encode_logical_batch, frame_record_digest,
        };

        let key = crate::pitr::catalog::SegmentKey {
            repository_id: [1; 16],
            timeline_id: TimelineId([2; 16]),
            archive_epoch_id: ArchiveEpochId([3; 16]),
            segment_id,
        };
        let header = WalV7Header {
            timeline_id: key.timeline_id,
            archive_epoch_id: key.archive_epoch_id,
            segment_id: key.segment_id,
            predecessor,
            incarnation: [5; 16],
        };
        let header_digest = header.digest().unwrap();
        let header_bytes = header.encode().unwrap();
        let generation_zero = encode_generation_zero_frontier(header_digest).unwrap();
        let mut wal = header_bytes.to_vec();
        wal.extend_from_slice(&generation_zero);
        let mut previous = WalV7Frontier {
            generation: 0,
            ticket_end: 0,
            durable_end: WAL_V7_HEADER_LEN as u64,
            last_commit_ts: 0,
            prefix_digest: header_digest,
            previous_frontier_offset: 0,
            previous_frontier_digest: [0; 32],
        };
        let mut previous_offset = WAL_V7_HEADER_LEN as u64;
        let mut previous_digest = frame_record_digest(&generation_zero).unwrap();
        let mut prefix = Sha256::new();
        prefix.update(header_bytes);
        let mut logical_bytes = 0;
        for (ticket, batch) in batches.iter().enumerate() {
            let ticket = ticket as u64;
            let logical =
                encode_logical_batch(ticket, batch, crate::pitr::LIVE_WAL_V5_LIMITS).unwrap();
            logical_bytes += logical.len() as u64;
            let frame_bytes =
                data_fragment_count(logical.len() as u64).unwrap() as usize * WAL_V7_FRAME_LEN;
            let first_data_offset = wal.len() as u64;
            let mut frames = vec![0; frame_bytes];
            assert_eq!(
                encode_data_frames_into(
                    header_digest,
                    first_data_offset,
                    ticket,
                    &logical,
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                    &mut frames,
                )
                .unwrap(),
                frame_bytes
            );
            wal.extend_from_slice(&frames);
            prefix.update(logical);
            let offset = wal.len() as u64;
            let frontier = WalV7Frontier {
                generation: ticket + 1,
                ticket_end: ticket + 1,
                durable_end: offset,
                last_commit_ts: batch.commit_ts,
                prefix_digest: prefix.clone().finalize().into(),
                previous_frontier_offset: previous_offset,
                previous_frontier_digest: previous_digest,
            };
            let frame = encode_frontier_successor(
                frontier,
                previous,
                previous_offset,
                &previous_digest,
                offset,
                header_digest,
            )
            .unwrap();
            wal.extend_from_slice(&frame);
            previous = frontier;
            previous_offset = offset;
            previous_digest = frame_record_digest(&frame).unwrap();
        }
        let active = crate::pitr::manifest::ActiveBoundary {
            timeline_id: key.timeline_id.0,
            archive_epoch_id: key.archive_epoch_id.0,
            segment_id: key.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V7,
            ticket_end: batches.len() as u64,
            durable_end: previous_offset,
            last_commit_ts: batches.last().map_or(0, |batch| batch.commit_ts),
            prefix_digest: prefix.finalize().into(),
            wal_header_flags: 0,
            lane_id: 0,
            lane_count: 0,
        };
        let (seal, seal_bytes) =
            crate::pitr::seal::build_v7_seal(&wal, active, predecessor).unwrap();
        let wal_digest = seal.boundary.wal_digest;
        let seal_digest = Sha256::digest(&seal_bytes).into();
        let metadata = SegmentMetadata {
            key,
            wal_format_version: crate::wal::format::WAL_FORMAT_VERSION_V7,
            seal_format_version: 2,
            immutable_boundary: Some(Box::new(seal.boundary)),
            anchor: SegmentAnchor {
                segment_id: key.segment_id,
                wal_digest,
                seal_digest,
            },
            predecessor,
            first_commit_ts: batches.first().map(|batch| batch.commit_ts),
            last_commit_ts: batches.last().map(|batch| batch.commit_ts),
            batch_count: batches.len() as u64,
            logical_bytes,
            wal_bytes: wal.len() as u64,
            wal_digest,
            seal_digest,
            source_identity: [6; 32],
        };

        (metadata, wal, seal_bytes)
    }

    /// Construction must not wait on a repository lock somebody else holds. A
    /// live `BackupRepository` keeps that LOCK for its whole lifetime and a peer
    /// publication holds it for the length of a transfer, so blocking here would
    /// stall `enable_pitr`/`resume_pitr` behind either of them with no timeout.
    #[cfg(target_os = "linux")]
    #[test]
    fn stager_construction_skips_the_sweep_under_a_held_repository_lock() {
        let dir = tempfile::tempdir().unwrap();
        let lock_path = dir.path().join(REPOSITORY_LOCK_FILE);
        let held = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .unwrap();
        // SAFETY: `held` owns a valid descriptor for the LOCK file.
        assert_eq!(
            // SAFETY: held owns a live descriptor and flock retains no pointers after returning.
            unsafe { libc::flock(held.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
            0
        );

        let wal_dir = dir.path().join("wal");
        std::fs::create_dir_all(&wal_dir).unwrap();
        let staged = wal_dir.join(format!(
            ".{}-{}-{}-{}.wal.tmp-1-2",
            "0".repeat(32),
            "1".repeat(32),
            "2".repeat(16),
            "3".repeat(64)
        ));
        assert!(is_archive_temp_name(
            staged.file_name().unwrap().to_str().unwrap()
        ));
        std::fs::write(&staged, b"staged").unwrap();

        // Returns rather than blocking, and leaves the entry for a later sweep.
        let stager = ArchiveObjectStager::new(dir.path()).unwrap();
        assert!(
            staged.exists(),
            "the sweep must be skipped while another holder owns the repository lock"
        );
        drop(stager);
        assert!(
            staged.exists(),
            "dropping the stager must not sweep under a held lock either"
        );
    }

    #[test]
    fn prepares_identity_bound_objects_and_commits_once() {
        let mut catalog = PitrArchiveCatalog::default();
        let metadata = metadata();
        let prepared = catalog
            .prepare_objects(&metadata, &wal_bytes(), b"seal")
            .unwrap();
        assert!(prepared.wal_name.ends_with(".wal"));
        assert!(prepared.seal_name.ends_with(".seal"));
        assert!(matches!(
            catalog.commit_segment(metadata.clone(), &prepared).unwrap(),
            ArchivePublicationOutcome::Committed { sequence: 1 }
        ));
        assert!(matches!(
            catalog.commit_segment(metadata, &prepared).unwrap(),
            ArchivePublicationOutcome::AlreadyCommitted { sequence: 1 }
        ));
    }

    #[test]
    fn rejects_object_identity_mismatch() {
        let catalog = PitrArchiveCatalog::default();
        assert!(
            catalog
                .prepare_objects(&metadata(), b"wrong", b"seal")
                .is_err()
        );
    }

    #[test]
    fn prepares_v7_objects_after_verifying_the_seal_against_the_frozen_image() {
        let (metadata, wal, seal) = v7_archive_objects();
        let prepared = PitrArchiveCatalog::default()
            .prepare_objects(&metadata, &wal, &seal)
            .unwrap();

        assert_eq!(prepared.wal_digest_policy, SourceObjectDigest::WholeObject);
        assert_eq!(
            SourceObjectDigest::for_wal_format(metadata.wal_format_version)
                .unwrap()
                .digest(&wal)
                .unwrap(),
            metadata.wal_digest
        );
    }

    #[test]
    fn prepares_v8_objects_after_verifying_the_seal_against_the_frozen_image() {
        let (metadata, wal, seal) = v8_archive_objects();

        let digest_policy =
            SourceObjectDigest::for_wal_format(crate::wal::format::WAL_FORMAT_VERSION_V8).unwrap();
        assert_eq!(digest_policy, SourceObjectDigest::WholeObject);
        assert_eq!(digest_policy.digest(&wal).unwrap(), metadata.wal_digest);
        let prepared = PitrArchiveCatalog::default()
            .prepare_objects(&metadata, &wal, &seal)
            .unwrap();
        assert_eq!(prepared.wal_digest_policy, SourceObjectDigest::WholeObject);

        let mut corrupt_wal = wal.clone();
        corrupt_wal[crate::wal::v8::WAL_V8_HEADER_LEN + 80] ^= 1;
        let mut corrupt_seal =
            crate::pitr::seal::V8Seal::decode(&seal, metadata.wal_bytes).unwrap();
        corrupt_seal.boundary.terminal_frontier_digest =
            Sha256::digest(&corrupt_wal[crate::wal::v8::WAL_V8_HEADER_LEN..]).into();
        corrupt_seal.boundary.wal_digest = Sha256::digest(&corrupt_wal).into();
        let corrupt_boundary = corrupt_seal.boundary;
        let corrupt_seal = corrupt_seal.encode().unwrap();
        let mut corrupt_metadata = metadata;
        let wal_digest: [u8; 32] = Sha256::digest(&corrupt_wal).into();
        let seal_digest: [u8; 32] = Sha256::digest(&corrupt_seal).into();
        let mut source_identity = Sha256::new();
        source_identity.update(wal_digest);
        source_identity.update(seal_digest);
        corrupt_metadata.wal_digest = wal_digest;
        corrupt_metadata.anchor.wal_digest = wal_digest;
        corrupt_metadata.seal_digest = seal_digest;
        corrupt_metadata.anchor.seal_digest = seal_digest;
        corrupt_metadata.immutable_boundary = Some(Box::new(corrupt_boundary));
        corrupt_metadata.source_identity = source_identity.finalize().into();
        assert!(
            PitrArchiveCatalog::default()
                .prepare_objects(&corrupt_metadata, &corrupt_wal, &corrupt_seal)
                .is_err()
        );
    }

    #[test]
    fn restores_ticket_ordered_batches_from_a_strictly_verified_v8_archive() {
        let (metadata, wal, seal, expected_batch) = v8_archive_objects_with_one_batch();

        let batches = crate::pitr::restore::decode_restore_segment_batches(
            &wal,
            &seal,
            &metadata,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )
        .unwrap();

        assert_eq!(batches, vec![expected_batch]);
    }

    #[test]
    fn exact_restore_replays_a_v7_to_v8_chain() {
        use crate::pitr::{
            WalBatch, WalEntry,
            base::{PITR_BASE_WAL_REPLAY_VERSION, PitrBaseMetadata, PitrBaseTimeAnchor},
            manifest::{PersistedChainAnchor, PersistedRecordedAt},
            restore::{
                ExactRestoreExecutor, PitrRestoreTarget, plan_exact_restore,
                required_source_objects,
            },
        };

        let archive_epoch_id = ArchiveEpochId([3; 16]);
        let first_batch = WalBatch {
            commit_ts: 10,
            recorded_at: crate::pitr::RecordedAt { secs: 10, nanos: 0 },
            entries: vec![WalEntry::Put {
                key: b"v7-key".to_vec(),
                value: b"from-v7".to_vec(),
            }],
        };
        let (first, first_wal, first_seal) = v7_archive_objects_with_batches(
            SegmentId(8),
            ChainAnchor::Genesis { archive_epoch_id },
            &[first_batch],
        );
        let (second, second_wal, second_seal, second_batch) =
            v8_archive_objects_with_one_batch_after(ChainAnchor::Segment(first.anchor));
        let base_time = PersistedRecordedAt { secs: 1, nanos: 0 };
        let base = PitrBaseMetadata {
            repository_id: first.key.repository_id,
            timeline_id: first.key.timeline_id.0,
            archive_epoch_id: first.key.archive_epoch_id.0,
            included_commit_ts: Some(7),
            boundary_segment_id: first.key.segment_id.0,
            boundary_anchor: PersistedChainAnchor::Genesis {
                archive_epoch_id: archive_epoch_id.0,
            },
            lane_boundaries: std::collections::BTreeMap::new(),
            base_recorded_at: base_time,
            time_anchor: PitrBaseTimeAnchor::Observed {
                commit_ts: Some(7),
                observed_at: base_time,
            },
            wal_replay_version: PITR_BASE_WAL_REPLAY_VERSION,
            compatibility_digest: [7; 32],
        };
        let segments = vec![first.clone(), second.clone()];
        let plan = plan_exact_restore(
            &base,
            segments.clone(),
            PitrRestoreTarget::CommitTs(second_batch.commit_ts),
        )
        .unwrap();
        assert_eq!(
            plan.segments,
            vec![first.key.segment_id, second.key.segment_id]
        );
        let expected = required_source_objects(&base, &segments, &plan).unwrap();
        let loaded = expected
            .iter()
            .cloned()
            .map(|object| {
                let bytes = match (object.segment_id, object.kind) {
                    (SegmentId(8), ArchiveObjectKind::Wal) => first_wal.clone(),
                    (SegmentId(8), ArchiveObjectKind::Seal) => first_seal.clone(),
                    (SegmentId(9), ArchiveObjectKind::Wal) => second_wal.clone(),
                    (SegmentId(9), ArchiveObjectKind::Seal) => second_seal.clone(),
                    _ => unreachable!("unexpected mixed-version restore source"),
                };

                (object, bytes)
            })
            .collect::<Vec<_>>();

        let mut executor = ExactRestoreExecutor::new_with_sources(plan, Some(expected));
        let info = executor
            .run_exact_restore_with_segments(|| Ok(()), &loaded, crate::pitr::LIVE_WAL_V5_LIMITS)
            .unwrap();
        assert_eq!(info.last_commit_ts, Some(second_batch.commit_ts));
        assert_eq!(info.applied_batches, 2);
        assert_eq!(executor.get(b"v7-key"), Some(b"from-v7".as_slice()));
        assert_eq!(
            executor.get(b"archive-key"),
            Some(b"archive-value".as_slice())
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn exact_restore_replays_persisted_v7_to_v8_archive_chain() {
        use crate::pitr::{
            base::{PITR_BASE_WAL_REPLAY_VERSION, PitrBaseMetadata, PitrBaseTimeAnchor},
            catalog::PitrCatalogRecord,
            manifest::{PersistedChainAnchor, PersistedRecordedAt},
            restore::{
                ExactRestoreExecutor, PitrRestoreTarget, plan_exact_restore,
                required_source_objects,
            },
        };

        let root = tempfile::tempdir().unwrap();
        let archive_epoch_id = ArchiveEpochId([3; 16]);
        let first_batch = crate::pitr::WalBatch {
            commit_ts: 10,
            recorded_at: crate::pitr::RecordedAt { secs: 10, nanos: 0 },
            entries: vec![crate::pitr::WalEntry::Put {
                key: b"persisted-v7-key".to_vec(),
                value: b"from-persisted-v7".to_vec(),
            }],
        };
        let (first, first_wal, first_seal) = v7_archive_objects_with_batches(
            SegmentId(8),
            ChainAnchor::Genesis { archive_epoch_id },
            &[first_batch],
        );
        let (second, second_wal, second_seal, second_batch) =
            v8_archive_objects_with_one_batch_after(ChainAnchor::Segment(first.anchor));

        let limiter_options = crate::pitr::limiter::ArchiveLimiterOptions {
            bytes_per_second: None,
            burst_bytes: std::num::NonZeroU64::new(1024 * 1024).unwrap(),
        };
        let now = std::time::Instant::now();
        let mut archiver =
            crate::pitr::archiver::PitrArchiver::new(root.path(), limiter_options, now).unwrap();
        for (sequence, (metadata, wal, seal)) in [
            (&first, &first_wal, &first_seal),
            (&second, &second_wal, &second_seal),
        ]
        .into_iter()
        .enumerate()
        {
            assert!(matches!(
                archiver
                    .archive_segment(
                        metadata.clone(),
                        wal,
                        seal,
                        std::time::Instant::now(),
                    )
                    .unwrap(),
                crate::pitr::archiver::ArchiveTransactionOutcome::Committed {
                    sequence: committed
                } if committed == sequence as u64 + 1
            ));
        }
        drop(archiver);

        // Reopen from the persisted catalog, then plan from its committed metadata.
        let reopened =
            crate::pitr::archiver::PitrArchiver::new(root.path(), limiter_options, now).unwrap();
        let persisted_catalog = std::fs::read(root.path().join("PITR_CATALOG_LOG")).unwrap();
        assert_eq!(reopened.catalog_bytes(), persisted_catalog);
        assert_eq!(reopened.committed_segment_ids().unwrap(), [8, 9].into());
        let catalog = crate::pitr::catalog::replay_catalog(&persisted_catalog).unwrap();
        let mut segments = catalog
            .records
            .into_iter()
            .filter_map(|record| match record {
                PitrCatalogRecord::CommitSegment { metadata } => Some(metadata),
                _ => None,
            })
            .collect::<Vec<_>>();
        segments.sort_by_key(|metadata| metadata.key.segment_id);
        assert_eq!(segments, vec![first.clone(), second.clone()]);
        drop(reopened);

        let first_metadata = &segments[0];
        let base_time = PersistedRecordedAt { secs: 1, nanos: 0 };
        let base = PitrBaseMetadata {
            repository_id: first_metadata.key.repository_id,
            timeline_id: first_metadata.key.timeline_id.0,
            archive_epoch_id: first_metadata.key.archive_epoch_id.0,
            included_commit_ts: Some(7),
            boundary_segment_id: first_metadata.key.segment_id.0,
            boundary_anchor: PersistedChainAnchor::Genesis {
                archive_epoch_id: archive_epoch_id.0,
            },
            lane_boundaries: std::collections::BTreeMap::new(),
            base_recorded_at: base_time,
            time_anchor: PitrBaseTimeAnchor::Observed {
                commit_ts: Some(7),
                observed_at: base_time,
            },
            wal_replay_version: PITR_BASE_WAL_REPLAY_VERSION,
            compatibility_digest: [7; 32],
        };
        let plan = plan_exact_restore(
            &base,
            segments.clone(),
            PitrRestoreTarget::CommitTs(second_batch.commit_ts),
        )
        .unwrap();
        assert_eq!(
            plan.segments,
            vec![first_metadata.key.segment_id, segments[1].key.segment_id]
        );

        let expected = required_source_objects(&base, &segments, &plan).unwrap();
        let stager = ArchiveObjectStager::new(root.path()).unwrap();
        let loaded =
            crate::pitr::restore::load_verified_archive_objects(&stager, &expected).unwrap();
        assert_eq!(loaded.len(), 4);

        let mut executor = ExactRestoreExecutor::new_with_sources(plan, Some(expected));
        let info = executor
            .run_exact_restore_with_segments(|| Ok(()), &loaded, crate::pitr::LIVE_WAL_V5_LIMITS)
            .unwrap();
        assert_eq!(info.last_commit_ts, Some(second_batch.commit_ts));
        assert_eq!(info.applied_batches, 2);
        assert_eq!(
            executor.get(b"persisted-v7-key"),
            Some(b"from-persisted-v7".as_slice())
        );
        assert_eq!(
            executor.get(b"archive-key"),
            Some(b"archive-value".as_slice())
        );
    }

    #[test]
    fn rejects_a_v7_seal_that_disagrees_with_the_catalog_boundary() {
        let (mut metadata, wal, seal_bytes) = v7_archive_objects();
        let mut seal = crate::pitr::seal::V7Seal::decode(&seal_bytes, metadata.wal_bytes).unwrap();
        seal.boundary.terminal_frontier_digest[0] ^= 1;
        let seal_bytes = seal.encode().unwrap();
        metadata.seal_digest = Sha256::digest(&seal_bytes).into();
        metadata.anchor.seal_digest = metadata.seal_digest;

        assert!(
            PitrArchiveCatalog::default()
                .prepare_objects(&metadata, &wal, &seal_bytes)
                .is_err()
        );
    }

    #[test]
    fn commit_rejects_v7_metadata_changed_after_object_verification() {
        let (mut metadata, wal, seal) = v7_archive_objects();
        let prepared = PitrArchiveCatalog::default()
            .prepare_objects(&metadata, &wal, &seal)
            .unwrap();
        metadata
            .immutable_boundary
            .as_mut()
            .unwrap()
            .terminal_frontier_digest[0] ^= 1;

        assert!(
            PitrArchiveCatalog::default()
                .commit_segment(metadata, &prepared)
                .is_err()
        );
    }

    #[test]
    fn rejects_a_corrupt_v7_image_even_when_its_new_digest_is_cataloged() {
        let (mut metadata, mut wal, seal_bytes) = v7_archive_objects();
        wal[0] ^= 1;
        let mut seal = crate::pitr::seal::V7Seal::decode(&seal_bytes, metadata.wal_bytes).unwrap();
        seal.boundary.wal_digest = Sha256::digest(&wal).into();
        let seal_bytes = seal.encode().unwrap();
        metadata.wal_digest = seal.boundary.wal_digest;
        metadata.anchor.wal_digest = metadata.wal_digest;
        metadata.immutable_boundary = Some(Box::new(seal.boundary));
        metadata.seal_digest = Sha256::digest(&seal_bytes).into();
        metadata.anchor.seal_digest = metadata.seal_digest;

        assert!(
            PitrArchiveCatalog::default()
                .prepare_objects(&metadata, &wal, &seal_bytes)
                .is_err()
        );
    }

    #[test]
    fn restore_decodes_v7_batches_from_the_verified_sealed_image() {
        use crate::wal::v7::codec::WAL_V7_DATA_FRAGMENT_PAYLOAD_CAPACITY;

        let batches = vec![
            crate::pitr::WalBatch {
                commit_ts: 10,
                recorded_at: crate::pitr::RecordedAt { secs: 10, nanos: 1 },
                entries: vec![
                    crate::pitr::WalEntry::Put {
                        key: b"large".to_vec(),
                        value: vec![0x5a; 2 * WAL_V7_DATA_FRAGMENT_PAYLOAD_CAPACITY],
                    },
                    crate::pitr::WalEntry::PointDelete {
                        key: b"deleted".to_vec(),
                    },
                ],
            },
            crate::pitr::WalBatch {
                commit_ts: 12,
                recorded_at: crate::pitr::RecordedAt { secs: 12, nanos: 2 },
                entries: vec![crate::pitr::WalEntry::RangeDelete {
                    start: b"a".to_vec(),
                    end: b"z".to_vec(),
                }],
            },
        ];
        let (metadata, wal, seal) = v7_archive_objects_with_batches(
            SegmentId(4),
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
            &batches,
        );

        let decoded = crate::pitr::restore::decode_restore_segment_batches(
            &wal,
            &seal,
            &metadata,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )
        .unwrap();
        assert_eq!(decoded, batches);
        assert!(
            crate::pitr::restore::decode_restore_wal_batches_for_segment(
                &wal,
                &metadata,
                crate::pitr::LIVE_WAL_V5_LIMITS,
            )
            .is_err()
        );

        let mut corrupt_wal = wal;
        corrupt_wal[0] ^= 1;
        assert!(
            crate::pitr::restore::decode_restore_segment_batches(
                &corrupt_wal,
                &seal,
                &metadata,
                crate::pitr::LIVE_WAL_V5_LIMITS,
            )
            .is_err()
        );
    }

    #[test]
    fn exact_restore_replays_v7_segments_and_validates_gap_proofs() {
        use crate::pitr::{
            WalBatch, WalEntry,
            base::{PITR_BASE_WAL_REPLAY_VERSION, PitrBaseMetadata, PitrBaseTimeAnchor},
            manifest::{PersistedChainAnchor, PersistedRecordedAt},
            restore::{
                ExactRestoreExecutor, ExactRestoreState, PitrRestoreTarget, plan_exact_restore,
                required_source_objects,
            },
        };

        let value = vec![0x5a; 2 * crate::wal::v7::codec::WAL_V7_DATA_FRAGMENT_PAYLOAD_CAPACITY];
        let batches = [
            WalBatch {
                commit_ts: 10,
                recorded_at: crate::pitr::RecordedAt { secs: 10, nanos: 0 },
                entries: vec![
                    WalEntry::Put {
                        key: b"zz-large".to_vec(),
                        value: value.clone(),
                    },
                    WalEntry::Put {
                        key: b"gone".to_vec(),
                        value: b"point".to_vec(),
                    },
                    WalEntry::Put {
                        key: b"range".to_vec(),
                        value: b"range".to_vec(),
                    },
                ],
            },
            WalBatch {
                commit_ts: 12,
                recorded_at: crate::pitr::RecordedAt { secs: 12, nanos: 0 },
                entries: vec![
                    WalEntry::PointDelete {
                        key: b"gone".to_vec(),
                    },
                    WalEntry::RangeDelete {
                        start: b"a".to_vec(),
                        end: b"z".to_vec(),
                    },
                ],
            },
        ];
        let (metadata, wal, seal) = v7_archive_objects_with_batches(
            SegmentId(4),
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
            &batches,
        );
        let (proof_metadata, proof_wal, proof_seal) = v7_archive_objects_with_batches(
            SegmentId(5),
            ChainAnchor::Segment(metadata.anchor),
            &[WalBatch {
                commit_ts: 20,
                recorded_at: crate::pitr::RecordedAt { secs: 20, nanos: 0 },
                entries: vec![WalEntry::Put {
                    key: b"proof".to_vec(),
                    value: b"must not replay".to_vec(),
                }],
            }],
        );
        let base_time = PersistedRecordedAt { secs: 1, nanos: 0 };
        let base = PitrBaseMetadata {
            repository_id: metadata.key.repository_id,
            timeline_id: metadata.key.timeline_id.0,
            archive_epoch_id: metadata.key.archive_epoch_id.0,
            included_commit_ts: Some(7),
            boundary_segment_id: metadata.key.segment_id.0,
            boundary_anchor: PersistedChainAnchor::Genesis {
                archive_epoch_id: metadata.key.archive_epoch_id.0,
            },
            lane_boundaries: std::collections::BTreeMap::new(),
            base_recorded_at: base_time,
            time_anchor: PitrBaseTimeAnchor::Observed {
                commit_ts: Some(7),
                observed_at: base_time,
            },
            wal_replay_version: PITR_BASE_WAL_REPLAY_VERSION,
            compatibility_digest: [7; 32],
        };
        let segments = [metadata, proof_metadata];
        let plan =
            plan_exact_restore(&base, segments.to_vec(), PitrRestoreTarget::CommitTs(15)).unwrap();
        assert_eq!(plan.segments, vec![SegmentId(4)]);
        assert_eq!(plan.proof_segments, vec![SegmentId(5)]);
        let expected = required_source_objects(&base, &segments, &plan).unwrap();
        let loaded = expected
            .iter()
            .cloned()
            .map(|object| {
                let bytes = match (object.segment_id.0, object.kind) {
                    (4, ArchiveObjectKind::Wal) => wal.clone(),
                    (4, ArchiveObjectKind::Seal) => seal.clone(),
                    (5, ArchiveObjectKind::Wal) => proof_wal.clone(),
                    (5, ArchiveObjectKind::Seal) => proof_seal.clone(),
                    _ => unreachable!("unexpected restore source"),
                };

                (object, bytes)
            })
            .collect::<Vec<_>>();

        let mut executor =
            ExactRestoreExecutor::new_with_sources(plan.clone(), Some(expected.clone()));
        let info = executor
            .run_exact_restore_with_segments(|| Ok(()), &loaded, crate::pitr::LIVE_WAL_V5_LIMITS)
            .unwrap();
        assert_eq!(info.last_commit_ts, Some(12));
        assert_eq!(info.applied_batches, 2);
        assert_eq!(executor.get(b"zz-large"), Some(value.as_slice()));
        for key in [b"gone".as_slice(), b"range".as_slice(), b"proof".as_slice()] {
            assert!(executor.get(key).is_none());
        }

        let mut missing_seal = loaded.clone();
        missing_seal.retain(|(object, _)| {
            object.segment_id != SegmentId(5) || object.kind != ArchiveObjectKind::Seal
        });
        let mut rejected =
            ExactRestoreExecutor::new_with_sources(plan.clone(), Some(expected.clone()));
        assert!(
            rejected
                .run_exact_restore_with_segments(
                    || Ok(()),
                    &missing_seal,
                    crate::pitr::LIVE_WAL_V5_LIMITS
                )
                .is_err()
        );
        assert_eq!(rejected.state(), ExactRestoreState::Planned);
        assert_eq!(rejected.applied_batches(), 0);

        let mut corrupt_proof = loaded;
        let (_, proof) = corrupt_proof
            .iter_mut()
            .find(|(object, _)| {
                object.segment_id == SegmentId(5) && object.kind == ArchiveObjectKind::Wal
            })
            .unwrap();
        proof[2 * crate::wal::v7::codec::WAL_V7_FRAME_LEN + 100] ^= 1;
        let mut rejected = ExactRestoreExecutor::new_with_sources(plan, Some(expected));
        assert!(
            rejected
                .run_exact_restore_with_segments(
                    || Ok(()),
                    &corrupt_proof,
                    crate::pitr::LIVE_WAL_V5_LIMITS
                )
                .is_err()
        );
        assert_eq!(rejected.state(), ExactRestoreState::Planned);
        assert_eq!(rejected.applied_batches(), 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn repository_verification_checks_v7_objects_at_shallow_and_deep_depths() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("objects")).unwrap();
        std::fs::create_dir(root.path().join("backups")).unwrap();
        std::fs::write(root.path().join("BACKUP_CATALOG_LOG"), []).unwrap();
        let (metadata, wal, seal) = v7_archive_objects();
        let mut catalog = PitrArchiveCatalog::default();
        let prepared = catalog.prepare_objects(&metadata, &wal, &seal).unwrap();
        let stager = ArchiveObjectStager::new(root.path()).unwrap();
        stager.publish(&prepared, &wal, &seal).unwrap();
        catalog.commit_segment(metadata, &prepared).unwrap();
        std::fs::write(root.path().join("PITR_CATALOG_LOG"), catalog.bytes()).unwrap();
        drop(stager);
        let repository = crate::backup::BackupRepository::open(root.path()).unwrap();
        let options = crate::pitr::api::VerifyPitrOptions {
            depth: crate::pitr::api::VerifyPitrDepth::Shallow,
            selector: None,
            cursor: None,
            page_size: crate::pitr::api::MAX_VERIFY_PAGE_SIZE,
        };

        let report = repository.verify_pitr(options).unwrap();
        assert!(report.first_failure.is_none());
        assert!(report.verified_intervals.is_empty());

        let deep_options = crate::pitr::api::VerifyPitrOptions {
            depth: crate::pitr::api::VerifyPitrDepth::Deep {
                sampled_targets: std::num::NonZeroUsize::new(1).unwrap(),
            },
            ..options
        };
        let report = repository.verify_pitr(deep_options).unwrap();
        assert!(report.first_failure.is_none());
        assert!(report.verified_intervals.is_empty());

        let mut corrupt_wal = wal;
        corrupt_wal[0] ^= 1;
        std::fs::write(
            root.path().join("wal").join(&prepared.wal_name),
            corrupt_wal,
        )
        .unwrap();
        let report = repository.verify_pitr(options).unwrap();
        assert_eq!(
            report.first_failure.unwrap().kind,
            crate::pitr::api::SegmentFailureKind::Corrupt
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn repository_verification_checks_v8_objects_at_shallow_and_deep_depths() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("objects")).unwrap();
        std::fs::create_dir(root.path().join("backups")).unwrap();
        std::fs::write(root.path().join("BACKUP_CATALOG_LOG"), []).unwrap();
        let (metadata, wal, seal, batch) = v8_archive_objects_with_one_batch();
        let mut catalog = PitrArchiveCatalog::default();
        let prepared = catalog.prepare_objects(&metadata, &wal, &seal).unwrap();
        let stager = ArchiveObjectStager::new(root.path()).unwrap();
        stager.publish(&prepared, &wal, &seal).unwrap();
        catalog.commit_segment(metadata, &prepared).unwrap();
        std::fs::write(root.path().join("PITR_CATALOG_LOG"), catalog.bytes()).unwrap();
        drop(stager);
        let repository = crate::backup::BackupRepository::open(root.path()).unwrap();
        let shallow_options = crate::pitr::api::VerifyPitrOptions {
            depth: crate::pitr::api::VerifyPitrDepth::Shallow,
            selector: None,
            cursor: None,
            page_size: crate::pitr::api::MAX_VERIFY_PAGE_SIZE,
        };

        let shallow = repository.verify_pitr(shallow_options).unwrap();
        assert!(shallow.first_failure.is_none());

        let deep = repository
            .verify_pitr(crate::pitr::api::VerifyPitrOptions {
                depth: crate::pitr::api::VerifyPitrDepth::Deep {
                    sampled_targets: std::num::NonZeroUsize::new(1).unwrap(),
                },
                ..shallow_options
            })
            .unwrap();
        assert!(deep.first_failure.is_none());
        assert_eq!(deep.last_verified_commit_ts, Some(batch.commit_ts));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn archiver_publishes_and_reopens_a_strictly_verified_v8_source() {
        let root = tempfile::tempdir().unwrap();
        let (metadata, wal, seal, _) = v8_archive_objects_with_one_batch();
        let wal_path = root.path().join("source.wal");
        let seal_path = root.path().join("source.seal");
        std::fs::write(&wal_path, &wal).unwrap();
        std::fs::write(&seal_path, &seal).unwrap();

        let now = std::time::Instant::now();
        let mut archiver = crate::pitr::archiver::PitrArchiver::new(
            root.path(),
            crate::pitr::limiter::ArchiveLimiterOptions {
                bytes_per_second: None,
                burst_bytes: std::num::NonZeroU64::new(1024 * 1024).unwrap(),
            },
            now,
        )
        .unwrap();
        assert!(matches!(
            archiver
                .archive_segment_from_paths(
                    metadata.clone(),
                    &wal_path,
                    &seal_path,
                    std::time::Instant::now(),
                )
                .unwrap(),
            crate::pitr::archiver::ArchiveTransactionOutcome::Committed { sequence: 1 }
        ));
        assert!(
            archiver
                .committed_segment_ids()
                .unwrap()
                .contains(&metadata.key.segment_id.0)
        );
        drop(archiver);

        let reopened = crate::pitr::archiver::PitrArchiver::new(
            root.path(),
            crate::pitr::limiter::ArchiveLimiterOptions {
                bytes_per_second: None,
                burst_bytes: std::num::NonZeroU64::new(1024 * 1024).unwrap(),
            },
            std::time::Instant::now(),
        )
        .unwrap();
        assert!(
            reopened
                .committed_segment_ids()
                .unwrap()
                .contains(&metadata.key.segment_id.0)
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn deep_repository_verification_rejects_rehashed_v8_payload_corruption() {
        use crate::wal::v8::{
            WAL_V8_HEADER_LEN,
            codec::{WAL_V8_FRAME_LEN, WalV8Header, decode_frame_structural, encode_data_frame},
        };

        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("wal")).unwrap();
        std::fs::create_dir(root.path().join("objects")).unwrap();
        std::fs::create_dir(root.path().join("backups")).unwrap();
        std::fs::write(root.path().join("BACKUP_CATALOG_LOG"), []).unwrap();
        std::fs::write(root.path().join("LOCK"), []).unwrap();
        let (mut metadata, mut wal, seal_bytes, _) = v8_archive_objects_with_one_batch();

        let header = WalV8Header::decode(&wal[..WAL_V8_HEADER_LEN]).unwrap();
        let physical_header_digest = header.physical_digest().unwrap();
        let initial_prefix_digest = header.initial_prefix_digest().unwrap();
        let data_offset = WAL_V8_HEADER_LEN + WAL_V8_FRAME_LEN;
        let decoded = decode_frame_structural(
            &wal[data_offset..data_offset + WAL_V8_FRAME_LEN],
            u64::try_from(data_offset).unwrap(),
            &physical_header_digest,
            &initial_prefix_digest,
        )
        .unwrap();
        let mut body = decoded.body;
        *body.last_mut().unwrap() ^= 1;
        let logical_header_start = crate::wal::v8::codec::WAL_V8_DATA_FRAGMENT_HEADER_LEN;
        let logical_header_end =
            logical_header_start + crate::wal::v8::codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN;
        let entry_stream_crc = crc32fast::hash(&body[logical_header_end..]);
        body[logical_header_start + 36..logical_header_start + 40]
            .copy_from_slice(&entry_stream_crc.to_be_bytes());
        let logical_header_crc =
            crc32fast::hash(&body[logical_header_start..logical_header_start + 40]);
        body[logical_header_start + 40..logical_header_start + 44]
            .copy_from_slice(&logical_header_crc.to_be_bytes());
        let corrupt_frame = encode_data_frame(
            physical_header_digest,
            initial_prefix_digest,
            u64::try_from(data_offset).unwrap(),
            &body,
        )
        .unwrap();
        wal[data_offset..data_offset + WAL_V8_FRAME_LEN].copy_from_slice(&corrupt_frame);

        let mut seal = crate::pitr::seal::V8Seal::decode(&seal_bytes, metadata.wal_bytes).unwrap();
        seal.boundary.wal_digest = Sha256::digest(&wal).into();
        let seal_bytes = seal.encode().unwrap();
        metadata.wal_digest = seal.boundary.wal_digest;
        metadata.anchor.wal_digest = metadata.wal_digest;
        metadata.immutable_boundary = Some(Box::new(seal.boundary));
        metadata.seal_digest = Sha256::digest(&seal_bytes).into();
        metadata.anchor.seal_digest = metadata.seal_digest;
        let mut source_identity = Sha256::new();
        source_identity.update(metadata.wal_digest);
        source_identity.update(metadata.seal_digest);
        metadata.source_identity = source_identity.finalize().into();

        for (kind, bytes, digest) in [
            (ArchiveObjectKind::Wal, wal.as_slice(), metadata.wal_digest),
            (
                ArchiveObjectKind::Seal,
                seal_bytes.as_slice(),
                metadata.seal_digest,
            ),
        ] {
            let name = archive_object_name(
                metadata.key.timeline_id,
                metadata.key.archive_epoch_id,
                metadata.key.segment_id,
                kind,
                digest,
            );
            std::fs::write(root.path().join("wal").join(name), bytes).unwrap();
        }
        let catalog = encode_catalog(&[PitrCatalogRecord::CommitSegment { metadata }]).unwrap();
        std::fs::write(root.path().join("PITR_CATALOG_LOG"), catalog).unwrap();
        let repository = crate::backup::BackupRepository::open(root.path()).unwrap();
        let shallow = crate::pitr::api::VerifyPitrOptions {
            depth: crate::pitr::api::VerifyPitrDepth::Shallow,
            selector: None,
            cursor: None,
            page_size: crate::pitr::api::MAX_VERIFY_PAGE_SIZE,
        };
        assert!(
            repository
                .verify_pitr(shallow)
                .unwrap()
                .first_failure
                .is_none()
        );

        let deep = repository
            .verify_pitr(crate::pitr::api::VerifyPitrOptions {
                depth: crate::pitr::api::VerifyPitrDepth::Deep {
                    sampled_targets: std::num::NonZeroUsize::new(1).unwrap(),
                },
                ..shallow
            })
            .unwrap();
        let failure = deep.first_failure.unwrap();
        assert_eq!(failure.kind, crate::pitr::api::SegmentFailureKind::Corrupt);
        assert_eq!(failure.expected_segment_id, Some(9));
        assert_eq!(deep.last_verified_commit_ts, None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn deep_repository_verification_reports_rehashed_v7_structural_corruption() {
        assert_deep_v7_corruption_reports(false);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn deep_repository_verification_reports_v7_corruption_with_a_base() {
        assert_deep_v7_corruption_reports(true);
    }

    #[cfg(target_os = "linux")]
    fn assert_deep_v7_corruption_reports(with_base: bool) {
        use crate::wal::v7::codec::{WAL_V7_DATA_FRAGMENT_PAYLOAD_CAPACITY, WAL_V7_FRAME_LEN};

        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("objects")).unwrap();
        std::fs::create_dir(root.path().join("backups")).unwrap();
        std::fs::write(root.path().join("BACKUP_CATALOG_LOG"), []).unwrap();
        let first_batch = crate::pitr::WalBatch {
            commit_ts: 10,
            recorded_at: crate::pitr::RecordedAt { secs: 10, nanos: 0 },
            entries: vec![crate::pitr::WalEntry::Put {
                key: b"first".to_vec(),
                value: b"value".to_vec(),
            }],
        };
        let (mut first, first_wal, first_seal) = v7_archive_objects_with_batches(
            SegmentId(4),
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
            &[first_batch],
        );
        let second_batch = crate::pitr::WalBatch {
            commit_ts: 20,
            recorded_at: crate::pitr::RecordedAt { secs: 20, nanos: 0 },
            entries: vec![crate::pitr::WalEntry::Put {
                key: b"second".to_vec(),
                value: vec![0x5a; 2 * WAL_V7_DATA_FRAGMENT_PAYLOAD_CAPACITY],
            }],
        };
        let (mut second, wal, seal_bytes) = v7_archive_objects_with_batches(
            SegmentId(5),
            ChainAnchor::Segment(first.anchor),
            &[second_batch],
        );
        let stager = ArchiveObjectStager::new(root.path()).unwrap();
        let mut catalog = PitrArchiveCatalog::default();
        for (metadata, wal, seal) in [
            (&first, &first_wal, &first_seal),
            (&second, &wal, &seal_bytes),
        ] {
            let prepared = catalog.prepare_objects(metadata, wal, seal).unwrap();
            stager.publish(&prepared, wal, seal).unwrap();
            catalog.commit_segment(metadata.clone(), &prepared).unwrap();
        }
        std::fs::write(root.path().join("PITR_CATALOG_LOG"), catalog.bytes()).unwrap();
        drop(stager);
        let mut repository = crate::backup::BackupRepository::open(root.path()).unwrap();
        if with_base {
            let repository_id = repository.ensure_pitr_repository_identity().unwrap();
            first.key.repository_id = repository_id;
            second.key.repository_id = repository_id;
            let catalog = encode_catalog(&[
                PitrCatalogRecord::CommitSegment {
                    metadata: first.clone(),
                },
                PitrCatalogRecord::CommitSegment {
                    metadata: second.clone(),
                },
            ])
            .unwrap();
            std::fs::write(root.path().join("PITR_CATALOG_LOG"), catalog).unwrap();
            let base_recorded_at = crate::pitr::manifest::PersistedRecordedAt { secs: 1, nanos: 0 };
            let base = crate::pitr::base::PitrBaseMetadata {
                repository_id,
                timeline_id: first.key.timeline_id.0,
                archive_epoch_id: first.key.archive_epoch_id.0,
                included_commit_ts: None,
                boundary_segment_id: first.key.segment_id.0,
                boundary_anchor: crate::pitr::manifest::PersistedChainAnchor::Genesis {
                    archive_epoch_id: first.key.archive_epoch_id.0,
                },
                lane_boundaries: std::collections::BTreeMap::new(),
                base_recorded_at,
                time_anchor: crate::pitr::base::PitrBaseTimeAnchor::Observed {
                    commit_ts: None,
                    observed_at: base_recorded_at,
                },
                wal_replay_version: crate::pitr::base::PITR_BASE_WAL_REPLAY_VERSION,
                compatibility_digest: [1; 32],
            };
            let compatibility = serde_json::from_value(serde_json::json!({
                "manifest_format_version": crate::manifest::MANIFEST_FORMAT_VERSION,
                "value_separation_enabled": false,
                "vlog_format_version": null,
                "ttl_records_present": false,
                "serializable_at_capture": false,
            }))
            .unwrap();
            repository
                .create_backup_with_pitr_base(b"backup", b"snapshot", base, compatibility)
                .unwrap();
        }
        let deep_options = crate::pitr::api::VerifyPitrOptions {
            depth: crate::pitr::api::VerifyPitrDepth::Deep {
                sampled_targets: std::num::NonZeroUsize::new(1).unwrap(),
            },
            selector: None,
            cursor: None,
            page_size: crate::pitr::api::MAX_VERIFY_PAGE_SIZE,
        };
        let report = repository.verify_pitr(deep_options).unwrap();
        assert!(report.first_failure.is_none());
        assert_eq!(report.last_verified_commit_ts, Some(20));
        if with_base {
            assert_eq!(report.verified_intervals.len(), 1);
            assert_eq!(report.verified_intervals[0].commit_bounds, Some(10..=20));
        }
        let shallow_options = crate::pitr::api::VerifyPitrOptions {
            depth: crate::pitr::api::VerifyPitrDepth::Shallow,
            ..deep_options
        };

        for (kind, offset) in [
            (ArchiveObjectKind::Wal, 2 * WAL_V7_FRAME_LEN + 100),
            (ArchiveObjectKind::Wal, wal.len() - WAL_V7_FRAME_LEN + 100),
            (ArchiveObjectKind::Seal, 0),
        ] {
            let mut corrupt_wal = wal.clone();
            if kind == ArchiveObjectKind::Wal {
                corrupt_wal[offset] ^= 1;
            }
            let mut seal =
                crate::pitr::seal::V7Seal::decode(&seal_bytes, second.wal_bytes).unwrap();
            seal.boundary.wal_digest = Sha256::digest(&corrupt_wal).into();
            let mut corrupt_seal = seal.encode().unwrap();
            if kind == ArchiveObjectKind::Seal {
                corrupt_seal[offset] ^= 1;
            }
            // Keep every outer object/catalog digest consistent so Shallow
            // accepts the objects and Deep must validate their structure.
            let mut metadata = second.clone();
            metadata.wal_digest = seal.boundary.wal_digest;
            metadata.anchor.wal_digest = metadata.wal_digest;
            metadata.immutable_boundary = Some(Box::new(seal.boundary));
            metadata.seal_digest = Sha256::digest(&corrupt_seal).into();
            metadata.anchor.seal_digest = metadata.seal_digest;
            for (object_kind, bytes, digest) in [
                (ArchiveObjectKind::Wal, &corrupt_wal, metadata.wal_digest),
                (ArchiveObjectKind::Seal, &corrupt_seal, metadata.seal_digest),
            ] {
                let name = archive_object_name(
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.key.segment_id,
                    object_kind,
                    digest,
                );
                std::fs::write(root.path().join("wal").join(name), bytes).unwrap();
            }
            let catalog = encode_catalog(&[
                PitrCatalogRecord::CommitSegment {
                    metadata: first.clone(),
                },
                PitrCatalogRecord::CommitSegment { metadata },
            ])
            .unwrap();
            std::fs::write(root.path().join("PITR_CATALOG_LOG"), catalog).unwrap();

            if !with_base || kind != ArchiveObjectKind::Seal {
                let shallow = repository.verify_pitr(shallow_options).unwrap();
                assert!(shallow.first_failure.is_none());
                assert_eq!(shallow.last_verified_commit_ts, Some(20));
            }
            let deep = repository.verify_pitr(deep_options).unwrap();
            let failure = deep.first_failure.unwrap();
            assert_eq!(failure.kind, crate::pitr::api::SegmentFailureKind::Corrupt);
            assert_eq!(failure.expected_segment_id, Some(5));
            assert_eq!(deep.last_verified_commit_ts, Some(10));
            assert!(deep.next_cursor.is_none());
            if with_base {
                assert_eq!(deep.verified_intervals.len(), 1);
                assert_eq!(deep.verified_intervals[0].commit_bounds, Some(10..=10));
            }

            // Page one must not derive intervals using the corrupt later seal.
            let paged_options = crate::pitr::api::VerifyPitrOptions {
                page_size: std::num::NonZeroUsize::new(1).unwrap(),
                ..deep_options
            };
            let page = repository.verify_pitr(paged_options).unwrap();
            assert!(page.first_failure.is_none());
            assert_eq!(page.last_verified_commit_ts, Some(10));
            if with_base {
                assert_eq!(page.verified_intervals.len(), 1);
                assert_eq!(page.verified_intervals[0].commit_bounds, Some(10..=10));
            }
            let cursor = page.next_cursor.unwrap();
            let page = repository
                .verify_pitr(crate::pitr::api::VerifyPitrOptions {
                    cursor: Some(cursor),
                    ..paged_options
                })
                .unwrap();
            let failure = page.first_failure.unwrap();
            assert_eq!(failure.kind, crate::pitr::api::SegmentFailureKind::Corrupt);
            assert_eq!(failure.expected_segment_id, Some(5));
            // This watermark describes successful checks within this page.
            assert_eq!(page.last_verified_commit_ts, None);
            assert!(page.next_cursor.is_none());
            if with_base {
                assert_eq!(page.verified_intervals.len(), 1);
                assert_eq!(page.verified_intervals[0].commit_bounds, Some(10..=10));
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reclaims_stale_archive_staging_files_on_open() {
        let root = std::env::temp_dir().join(format!("toy-kv-pitr-stale-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir(&root).unwrap();
        let stager = ArchiveObjectStager::new(&root).unwrap();
        drop(stager);
        let stale = root
            .join("wal")
            .join(".aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-0000000000000001-cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc.wal.tmp-123-1");
        std::fs::write(&stale, b"stale").unwrap();
        let stager = ArchiveObjectStager::new(&root).unwrap();
        // Asserted while the stager is still alive: the drop-time sweep reclaims
        // these too, so checking after the drop would pass even without the
        // open-time sweep this test is named for.
        assert!(!stale.exists());
        drop(stager);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn repository_lock_serializes_threads_that_share_one_stager() {
        let root = std::env::temp_dir().join(format!("toy-kv-pitr-lock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir(&root).unwrap();
        let stager = std::sync::Arc::new(ArchiveObjectStager::new(&root).unwrap());
        let concurrent = std::sync::Arc::new(AtomicU64::new(0));
        let peak = std::sync::Arc::new(AtomicU64::new(0));
        std::thread::scope(|scope| {
            for _ in 0..3 {
                let stager = std::sync::Arc::clone(&stager);
                let concurrent = std::sync::Arc::clone(&concurrent);
                let peak = std::sync::Arc::clone(&peak);
                scope.spawn(move || {
                    let _guard = stager.lock_exclusive().unwrap();
                    let holders = concurrent.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(holders, Ordering::SeqCst);
                    std::thread::sleep(std::time::Duration::from_millis(100));
                    concurrent.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });
        assert_eq!(
            peak.load(Ordering::SeqCst),
            1,
            "the repository lock must serialize concurrent archive transactions"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn publishes_and_reuses_no_replace_objects() {
        let root = std::env::temp_dir().join(format!("toy-kv-pitr-stage-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir(&root).unwrap();
        let stager = ArchiveObjectStager::new(&root).unwrap();
        let metadata = metadata();
        let catalog = PitrArchiveCatalog::default();
        let prepared = catalog
            .prepare_objects(&metadata, &wal_bytes(), b"seal")
            .unwrap();
        stager.publish(&prepared, &wal_bytes(), b"seal").unwrap();
        stager.publish(&prepared, &wal_bytes(), b"seal").unwrap();
        assert_eq!(
            stager
                .read(&prepared.wal_name, Some(wal_bytes().len() as u64))
                .unwrap(),
            wal_bytes()
        );
        assert_eq!(stager.read(&prepared.seal_name, None).unwrap(), b"seal");
        assert!(root.join("wal").join(&prepared.wal_name).is_file());
        assert!(root.join("wal").join(&prepared.seal_name).is_file());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn rejects_existing_fifo_without_blocking() {
        let root = std::env::temp_dir().join(format!("toy-kv-pitr-fifo-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir(&root).unwrap();
        let stager = ArchiveObjectStager::new(&root).unwrap();
        let metadata = metadata();
        let catalog = PitrArchiveCatalog::default();
        let prepared = catalog
            .prepare_objects(&metadata, &wal_bytes(), b"seal")
            .unwrap();
        let fifo = root.join("wal").join(&prepared.wal_name);
        let fifo = CString::new(fifo.as_os_str().as_bytes()).unwrap();
        // SAFETY: fifo is a live NUL-terminated path string for the duration of mkfifo.
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
        assert!(stager.publish(&prepared, &wal_bytes(), b"seal").is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn duplicate_commit_reports_wire_sequence_after_snapshot_replacement() {
        let snapshot =
            PitrCatalogRecord::RetentionSnapshot(crate::pitr::catalog::RetentionSnapshot {
                repository_id: [1; 16],
                replaced_prefix_high_water: 10,
                replaced_prefix_digest: [5; 32],
                chain_starts: Vec::new(),
                segments: Vec::new(),
                breaks: Vec::new(),
                retention_cutoff: None,
                oldest_advertised_commit_ts: None,
                backup_catalog_high_water: 0,
                backup_catalog_digest: [0; 32],
                v9_chain_starts: Vec::new(),
                v9_segments: Vec::new(),
                v9_breaks: Vec::new(),
            });
        let bytes = crate::pitr::catalog::encode_catalog(&[snapshot]).unwrap();
        let mut catalog = PitrArchiveCatalog::open(bytes).unwrap();
        let metadata = metadata();
        let prepared = catalog
            .prepare_objects(&metadata, &wal_bytes(), b"seal")
            .unwrap();
        assert!(matches!(
            catalog.commit_segment(metadata.clone(), &prepared).unwrap(),
            ArchivePublicationOutcome::Committed { sequence: 12 }
        ));
        assert!(matches!(
            catalog.commit_segment(metadata, &prepared).unwrap(),
            ArchivePublicationOutcome::AlreadyCommitted { sequence: 12 }
        ));
    }

    #[test]
    fn commit_refuses_to_discard_an_incomplete_catalog_tail() {
        let first = metadata();
        let mut second = first.clone();
        second.key.segment_id = SegmentId(2);
        second.anchor.segment_id = SegmentId(2);
        second.predecessor = ChainAnchor::Segment(first.anchor);
        second.first_commit_ts = Some(2);
        second.last_commit_ts = Some(2);
        let complete = crate::pitr::catalog::encode_catalog(&[
            PitrCatalogRecord::CommitSegment { metadata: first },
            PitrCatalogRecord::CommitSegment {
                metadata: second.clone(),
            },
        ])
        .unwrap();
        let torn = complete[..complete.len() - 2].to_vec();
        let mut catalog = PitrArchiveCatalog::open(torn.clone()).unwrap();
        let prepared = catalog
            .prepare_objects(&second, &wal_bytes(), b"seal")
            .unwrap();
        assert!(catalog.commit_segment(second, &prepared).is_err());
        assert_eq!(catalog.bytes(), torn);
    }

    fn encode_v8_archive_test_record(
        ticket: u64,
        commit_ts: u64,
        key: &[u8],
        value: &[u8],
    ) -> (Vec<u8>, WalBatch, crate::wal::v8::digest::WalV8Digest) {
        use crate::wal::v8::{
            codec::WalV8LogicalBatchHeader,
            digest::{self, WalV8EntryHasher},
        };

        let batch = WalBatch {
            commit_ts,
            recorded_at: RecordedAt {
                secs: i64::try_from(100 + commit_ts).unwrap(),
                nanos: 7,
            },
            entries: vec![WalEntry::Put {
                key: key.to_vec(),
                value: value.to_vec(),
            }],
        };
        let legacy_batch =
            crate::pitr::encode_v5_batch(&batch, crate::pitr::LIVE_WAL_V5_LIMITS).unwrap();
        let entry_len =
            usize::try_from(u32::from_be_bytes(legacy_batch[24..28].try_into().unwrap())).unwrap();
        let entry_start = crate::pitr::WAL_V5_BATCH_HEADER_LEN;
        let entries = &legacy_batch[entry_start..entry_start + entry_len];
        let logical_header = WalV8LogicalBatchHeader {
            segment_ticket: ticket,
            commit_ts: batch.commit_ts,
            recorded_at_secs: batch.recorded_at.secs,
            recorded_at_nanos: batch.recorded_at.nanos,
            entry_count: u32::try_from(batch.entries.len()).unwrap(),
        }
        .encode(entries, crate::pitr::LIVE_WAL_V5_LIMITS)
        .unwrap();
        let mut logical_batch = logical_header.to_vec();
        logical_batch.extend_from_slice(entries);
        let mut entry_hasher = WalV8EntryHasher::new(u64::try_from(entries.len()).unwrap());
        entry_hasher.update(entries).unwrap();
        let entry_digest = entry_hasher.finish().unwrap();
        let batch_digest = digest::batch_digest(&logical_header, &entry_digest);

        (logical_batch, batch, batch_digest)
    }

    #[test]
    fn minimal_one_packed_frame_two_tickets_seal_catalog_archive_restore_round_trip() {
        use crate::wal::v8::{
            WAL_V8_HEADER_LEN,
            codec::{
                WAL_V8_FRAME_LEN, WAL_V8_HEADER_FLAG_PACKED_DATA, WalV8Frontier, WalV8Header,
                decode_frame_structural, encode_frontier_successor,
                encode_generation_zero_frontier, encode_packed_data_frame, frame_record_digest,
            },
            digest,
        };

        let key = crate::pitr::catalog::SegmentKey {
            repository_id: [0x21; 16],
            timeline_id: TimelineId([0x22; 16]),
            archive_epoch_id: ArchiveEpochId([0x23; 16]),
            segment_id: SegmentId(1),
        };
        let predecessor = ChainAnchor::Genesis {
            archive_epoch_id: key.archive_epoch_id,
        };
        let header = WalV8Header {
            timeline_id: key.timeline_id,
            archive_epoch_id: key.archive_epoch_id,
            segment_id: key.segment_id,
            predecessor,
            incarnation: [0x24; 16],
            flags: WAL_V8_HEADER_FLAG_PACKED_DATA,
            lane_id: 0,
            lane_count: 0,
        };
        let header_len = WAL_V8_HEADER_LEN as u64;
        let frame_len = WAL_V8_FRAME_LEN as u64;
        let phys = header.physical_digest().unwrap();
        let p0 = header.initial_prefix_digest().unwrap();
        let f0_bytes = encode_generation_zero_frontier(phys, p0).unwrap();
        let f0 = WalV8Frontier::decode_body(
            &decode_frame_structural(&f0_bytes, header_len, &phys, &p0)
                .unwrap()
                .body,
        )
        .unwrap();
        let f0_digest = frame_record_digest(&f0_bytes).unwrap();

        let (r0, b0, d0) = encode_v8_archive_test_record(0, 10, b"k0", b"v0");
        let (r1, b1, d1) = encode_v8_archive_test_record(1, 20, b"k1", b"v1");
        let p1 = digest::advance_prefix(&p0, 0, u64::try_from(r0.len()).unwrap(), &d0);
        let p2 = digest::advance_prefix(&p1, 1, u64::try_from(r1.len()).unwrap(), &d1);

        let packed_off = header_len + frame_len;
        let packed_frame = encode_packed_data_frame(phys, p0, packed_off, 0, &[&r0, &r1]).unwrap();
        let f1_off = packed_off + frame_len;
        let f1 = WalV8Frontier {
            generation: 1,
            ticket_end: 2,
            durable_end: f1_off,
            last_commit_ts: 20,
            prefix_digest: p2,
            previous_frontier_offset: header_len,
            previous_frontier_digest: f0_digest,
        };
        let f1_bytes =
            encode_frontier_successor(f1, f0, header_len, &f0_digest, f1_off, phys, p0).unwrap();

        let mut wal = Vec::new();
        wal.extend_from_slice(&header.encode().unwrap());
        wal.extend_from_slice(&f0_bytes);
        wal.extend_from_slice(&packed_frame);
        wal.extend_from_slice(&f1_bytes);
        let sealed_end = u64::try_from(wal.len()).unwrap();
        assert_eq!(sealed_end, 16 * 1024);

        let active = crate::pitr::manifest::ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: header.flags,
            ticket_end: 2,
            durable_end: f1_off,
            last_commit_ts: 20,
            prefix_digest: p2,
            lane_id: 0,
            lane_count: 0,
        };
        let (seal, seal_bytes) = crate::pitr::seal::build_v8_seal_from_reader(
            &mut std::io::Cursor::new(&wal),
            sealed_end,
            active,
            predecessor,
        )
        .unwrap();
        let seal_digest: [u8; 32] = Sha256::digest(&seal_bytes).into();
        let metadata = SegmentMetadata {
            key,
            wal_format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
            seal_format_version: 3,
            immutable_boundary: Some(Box::new(seal.boundary)),
            anchor: SegmentAnchor {
                segment_id: key.segment_id,
                wal_digest: seal.boundary.wal_digest,
                seal_digest,
            },
            predecessor,
            first_commit_ts: Some(10),
            last_commit_ts: Some(20),
            batch_count: 2,
            logical_bytes: u64::try_from(r0.len() + r1.len()).unwrap(),
            wal_bytes: sealed_end,
            wal_digest: seal.boundary.wal_digest,
            seal_digest,
            source_identity: [0x25; 32],
        };
        metadata.validate().unwrap();

        // Publish through PitrArchiveCatalog and replay from catalog bytes.
        let mut catalog = PitrArchiveCatalog::open(Vec::new()).unwrap();
        let prepared = catalog
            .prepare_objects(&metadata, &wal, &seal_bytes)
            .unwrap();
        assert!(matches!(
            catalog.commit_segment(metadata.clone(), &prepared).unwrap(),
            ArchivePublicationOutcome::Committed { sequence: 1 }
        ));
        let replayed = crate::pitr::catalog::replay_catalog(catalog.bytes()).unwrap();
        let restored_metadata = match &replayed.records[0] {
            crate::pitr::catalog::PitrCatalogRecord::CommitSegment { metadata } => metadata.clone(),
            other => panic!("expected CommitSegment, got {other:?}"),
        };
        assert_eq!(restored_metadata, metadata);

        // Restore and verify both packed tickets.
        verify_v8_archive_objects(&restored_metadata, &wal, &seal_bytes).unwrap();
        let batches = crate::pitr::restore::decode_restore_segment_batches(
            &wal,
            &seal_bytes,
            &restored_metadata,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )
        .unwrap();
        assert_eq!(batches, vec![b0, b1]);

        // RetentionSnapshot also round-trips packed metadata cleanly.
        let snapshot = crate::pitr::catalog::PitrCatalogRecord::RetentionSnapshot(
            crate::pitr::catalog::RetentionSnapshot {
                repository_id: key.repository_id,
                replaced_prefix_high_water: 1,
                replaced_prefix_digest: [0x26; 32],
                chain_starts: Vec::new(),
                segments: vec![metadata.clone()],
                breaks: Vec::new(),
                retention_cutoff: None,
                oldest_advertised_commit_ts: Some(10),
                backup_catalog_high_water: 0,
                backup_catalog_digest: [0; 32],
                v9_chain_starts: Vec::new(),
                v9_segments: Vec::new(),
                v9_breaks: Vec::new(),
            },
        );
        let snap_bytes = crate::pitr::catalog::encode_catalog(&[snapshot]).unwrap();
        let snap_replay = crate::pitr::catalog::replay_catalog(&snap_bytes).unwrap();
        match &snap_replay.records[0] {
            crate::pitr::catalog::PitrCatalogRecord::RetentionSnapshot(s) => {
                assert_eq!(s.segments, vec![metadata.clone()]);
            }
            other => panic!("expected RetentionSnapshot, got {other:?}"),
        }

        // Tampering wal_header_flags to 0 must fail closed.
        let mut tampered = metadata;
        tampered
            .immutable_boundary
            .as_deref_mut()
            .unwrap()
            .active
            .wal_header_flags = 0;
        assert!(decode_v8_archive_seal(&tampered, &seal_bytes).is_err());
    }

    #[test]
    fn mixed_data_and_packed_data_v8_archive_and_restore_round_trip() {
        use crate::wal::v8::{
            WAL_V8_HEADER_LEN,
            codec::{
                WAL_V8_FRAME_LEN, WAL_V8_HEADER_FLAG_PACKED_DATA, WalV8DataFragmentHeader,
                WalV8Frontier, WalV8Header, decode_frame_structural,
                encode_data_fragment_frame_into, encode_frontier_successor,
                encode_generation_zero_frontier, encode_packed_data_frame, frame_record_digest,
            },
            digest,
        };

        let key = crate::pitr::catalog::SegmentKey {
            repository_id: [0x31; 16],
            timeline_id: TimelineId([0x32; 16]),
            archive_epoch_id: ArchiveEpochId([0x33; 16]),
            segment_id: SegmentId(2),
        };
        let predecessor = ChainAnchor::Genesis {
            archive_epoch_id: key.archive_epoch_id,
        };
        let header = WalV8Header {
            timeline_id: key.timeline_id,
            archive_epoch_id: key.archive_epoch_id,
            segment_id: key.segment_id,
            predecessor,
            incarnation: [0x34; 16],
            flags: WAL_V8_HEADER_FLAG_PACKED_DATA,
            lane_id: 0,
            lane_count: 0,
        };
        let header_len = WAL_V8_HEADER_LEN as u64;
        let frame_len = WAL_V8_FRAME_LEN as u64;
        let phys = header.physical_digest().unwrap();
        let p0 = header.initial_prefix_digest().unwrap();
        let f0_bytes = encode_generation_zero_frontier(phys, p0).unwrap();
        let f0 = WalV8Frontier::decode_body(
            &decode_frame_structural(&f0_bytes, header_len, &phys, &p0)
                .unwrap()
                .body,
        )
        .unwrap();
        let f0_digest = frame_record_digest(&f0_bytes).unwrap();

        let (r0, b0, d0) = encode_v8_archive_test_record(0, 100, b"plain-0", b"pv0");
        let (r1, b1, d1) = encode_v8_archive_test_record(1, 101, b"pack-1", b"pk1");
        let (r2, b2, d2) = encode_v8_archive_test_record(2, 102, b"pack-2", b"pk2");
        let p1 = digest::advance_prefix(&p0, 0, u64::try_from(r0.len()).unwrap(), &d0);
        let p2 = digest::advance_prefix(&p1, 1, u64::try_from(r1.len()).unwrap(), &d1);
        let p3 = digest::advance_prefix(&p2, 2, u64::try_from(r2.len()).unwrap(), &d2);

        let data_off = header_len + frame_len;
        let mut data_frame = vec![0_u8; WAL_V8_FRAME_LEN];
        encode_data_fragment_frame_into::<true>(
            phys,
            p0,
            data_off,
            WalV8DataFragmentHeader {
                segment_ticket: 0,
                fragment_index: 0,
                fragment_count: 1,
                batch_bytes: u64::try_from(r0.len()).unwrap(),
            },
            &r0,
            &mut data_frame,
        )
        .unwrap();
        let packed_off = data_off + frame_len;
        let packed_frame = encode_packed_data_frame(phys, p0, packed_off, 1, &[&r1, &r2]).unwrap();
        let f1_off = packed_off + frame_len;
        let f1 = WalV8Frontier {
            generation: 1,
            ticket_end: 3,
            durable_end: f1_off,
            last_commit_ts: 102,
            prefix_digest: p3,
            previous_frontier_offset: header_len,
            previous_frontier_digest: f0_digest,
        };
        let f1_bytes =
            encode_frontier_successor(f1, f0, header_len, &f0_digest, f1_off, phys, p0).unwrap();

        let mut wal = Vec::new();
        wal.extend_from_slice(&header.encode().unwrap());
        wal.extend_from_slice(&f0_bytes);
        wal.extend_from_slice(&data_frame);
        wal.extend_from_slice(&packed_frame);
        wal.extend_from_slice(&f1_bytes);
        let sealed_end = u64::try_from(wal.len()).unwrap();

        let active = crate::pitr::manifest::ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: header.flags,
            ticket_end: 3,
            durable_end: f1_off,
            last_commit_ts: 102,
            prefix_digest: p3,
            lane_id: 0,
            lane_count: 0,
        };
        let (seal, seal_bytes) = crate::pitr::seal::build_v8_seal_from_reader(
            &mut std::io::Cursor::new(&wal),
            sealed_end,
            active,
            predecessor,
        )
        .unwrap();
        let seal_digest: [u8; 32] = Sha256::digest(&seal_bytes).into();
        let metadata = SegmentMetadata {
            key,
            wal_format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
            seal_format_version: 3,
            immutable_boundary: Some(Box::new(seal.boundary)),
            anchor: SegmentAnchor {
                segment_id: key.segment_id,
                wal_digest: seal.boundary.wal_digest,
                seal_digest,
            },
            predecessor,
            first_commit_ts: Some(100),
            last_commit_ts: Some(102),
            batch_count: 3,
            logical_bytes: u64::try_from(r0.len() + r1.len() + r2.len()).unwrap(),
            wal_bytes: sealed_end,
            wal_digest: seal.boundary.wal_digest,
            seal_digest,
            source_identity: [0x35; 32],
        };

        let mut catalog = PitrArchiveCatalog::open(Vec::new()).unwrap();
        let prepared = catalog
            .prepare_objects(&metadata, &wal, &seal_bytes)
            .unwrap();
        assert!(matches!(
            catalog.commit_segment(metadata.clone(), &prepared).unwrap(),
            ArchivePublicationOutcome::Committed { sequence: 1 }
        ));
        let replayed = crate::pitr::catalog::replay_catalog(catalog.bytes()).unwrap();
        let restored_metadata = match &replayed.records[0] {
            crate::pitr::catalog::PitrCatalogRecord::CommitSegment { metadata } => metadata.clone(),
            other => panic!("expected CommitSegment, got {other:?}"),
        };
        let batches = crate::pitr::restore::decode_restore_segment_batches(
            &wal,
            &seal_bytes,
            &restored_metadata,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )
        .unwrap();
        assert_eq!(batches, vec![b0, b1, b2]);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn exact_restore_stops_at_pitr_target_inside_packed_data_page() {
        use crate::pitr::{
            base::{PITR_BASE_WAL_REPLAY_VERSION, PitrBaseMetadata, PitrBaseTimeAnchor},
            catalog::PitrCatalogRecord,
            manifest::{PersistedChainAnchor, PersistedRecordedAt},
            restore::{
                ExactRestoreExecutor, PitrRestoreTarget, plan_exact_restore,
                required_source_objects, verify_source_object,
            },
        };
        use crate::wal::v8::{
            WAL_V8_HEADER_LEN,
            codec::{
                WAL_V8_FRAME_LEN, WAL_V8_HEADER_FLAG_PACKED_DATA, WalV8Frontier, WalV8Header,
                decode_frame_structural, encode_frontier_successor,
                encode_generation_zero_frontier, encode_packed_data_frame, frame_record_digest,
            },
            digest,
        };

        let root = tempfile::tempdir().unwrap();
        let key = crate::pitr::catalog::SegmentKey {
            repository_id: [0x41; 16],
            timeline_id: TimelineId([0x42; 16]),
            archive_epoch_id: ArchiveEpochId([0x43; 16]),
            segment_id: SegmentId(1),
        };
        let predecessor = ChainAnchor::Genesis {
            archive_epoch_id: key.archive_epoch_id,
        };
        let header = WalV8Header {
            timeline_id: key.timeline_id,
            archive_epoch_id: key.archive_epoch_id,
            segment_id: key.segment_id,
            predecessor,
            incarnation: [0x44; 16],
            flags: WAL_V8_HEADER_FLAG_PACKED_DATA,
            lane_id: 0,
            lane_count: 0,
        };
        let header_len = WAL_V8_HEADER_LEN as u64;
        let frame_len = WAL_V8_FRAME_LEN as u64;
        let phys = header.physical_digest().unwrap();
        let p0 = header.initial_prefix_digest().unwrap();
        let f0_bytes = encode_generation_zero_frontier(phys, p0).unwrap();
        let f0 = WalV8Frontier::decode_body(
            &decode_frame_structural(&f0_bytes, header_len, &phys, &p0)
                .unwrap()
                .body,
        )
        .unwrap();
        let f0_digest = frame_record_digest(&f0_bytes).unwrap();

        let (r0, _, d0) = encode_v8_archive_test_record(0, 10, b"k0", b"v0");
        let (r1, _, d1) = encode_v8_archive_test_record(1, 20, b"k1", b"v1");
        let p1 = digest::advance_prefix(&p0, 0, u64::try_from(r0.len()).unwrap(), &d0);
        let p2 = digest::advance_prefix(&p1, 1, u64::try_from(r1.len()).unwrap(), &d1);

        let packed_off = header_len + frame_len;
        let packed_frame = encode_packed_data_frame(phys, p0, packed_off, 0, &[&r0, &r1]).unwrap();
        let f1_off = packed_off + frame_len;
        let f1 = WalV8Frontier {
            generation: 1,
            ticket_end: 2,
            durable_end: f1_off,
            last_commit_ts: 20,
            prefix_digest: p2,
            previous_frontier_offset: header_len,
            previous_frontier_digest: f0_digest,
        };
        let f1_bytes =
            encode_frontier_successor(f1, f0, header_len, &f0_digest, f1_off, phys, p0).unwrap();

        let mut wal = Vec::new();
        wal.extend_from_slice(&header.encode().unwrap());
        wal.extend_from_slice(&f0_bytes);
        wal.extend_from_slice(&packed_frame);
        wal.extend_from_slice(&f1_bytes);
        let sealed_end = u64::try_from(wal.len()).unwrap();
        assert_eq!(sealed_end, 16 * 1024);

        let active = crate::pitr::manifest::ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: header.flags,
            ticket_end: 2,
            durable_end: f1_off,
            last_commit_ts: 20,
            prefix_digest: p2,
            lane_id: 0,
            lane_count: 0,
        };
        let (seal, seal_bytes) = crate::pitr::seal::build_v8_seal_from_reader(
            &mut std::io::Cursor::new(&wal),
            sealed_end,
            active,
            predecessor,
        )
        .unwrap();
        let seal_digest: [u8; 32] = Sha256::digest(&seal_bytes).into();
        let metadata = SegmentMetadata {
            key,
            wal_format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
            seal_format_version: 3,
            immutable_boundary: Some(Box::new(seal.boundary)),
            anchor: SegmentAnchor {
                segment_id: key.segment_id,
                wal_digest: seal.boundary.wal_digest,
                seal_digest,
            },
            predecessor,
            first_commit_ts: Some(10),
            last_commit_ts: Some(20),
            batch_count: 2,
            logical_bytes: u64::try_from(r0.len() + r1.len()).unwrap(),
            wal_bytes: sealed_end,
            wal_digest: seal.boundary.wal_digest,
            seal_digest,
            source_identity: [0x45; 32],
        };

        let limiter_options = crate::pitr::limiter::ArchiveLimiterOptions {
            bytes_per_second: None,
            burst_bytes: std::num::NonZeroU64::new(1024 * 1024).unwrap(),
        };
        let mut archiver = crate::pitr::archiver::PitrArchiver::new(
            root.path(),
            limiter_options,
            std::time::Instant::now(),
        )
        .unwrap();
        assert!(matches!(
            archiver
                .archive_segment(
                    metadata.clone(),
                    &wal,
                    &seal_bytes,
                    std::time::Instant::now(),
                )
                .unwrap(),
            crate::pitr::archiver::ArchiveTransactionOutcome::Committed { sequence: 1 }
        ));
        drop(archiver);

        let persisted_catalog = std::fs::read(root.path().join("PITR_CATALOG_LOG")).unwrap();
        let catalog = crate::pitr::catalog::replay_catalog(&persisted_catalog).unwrap();
        let segments = catalog
            .records
            .into_iter()
            .filter_map(|record| match record {
                PitrCatalogRecord::CommitSegment { metadata } => Some(metadata),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(segments, vec![metadata]);

        let base_time = PersistedRecordedAt { secs: 1, nanos: 0 };
        let base = PitrBaseMetadata {
            repository_id: key.repository_id,
            timeline_id: key.timeline_id.0,
            archive_epoch_id: key.archive_epoch_id.0,
            included_commit_ts: Some(5),
            boundary_segment_id: key.segment_id.0,
            boundary_anchor: PersistedChainAnchor::Genesis {
                archive_epoch_id: key.archive_epoch_id.0,
            },
            lane_boundaries: std::collections::BTreeMap::new(),
            base_recorded_at: base_time,
            time_anchor: PitrBaseTimeAnchor::Observed {
                commit_ts: Some(5),
                observed_at: base_time,
            },
            wal_replay_version: PITR_BASE_WAL_REPLAY_VERSION,
            compatibility_digest: [7; 32],
        };
        let plan =
            plan_exact_restore(&base, segments.clone(), PitrRestoreTarget::CommitTs(10)).unwrap();
        let expected = required_source_objects(&base, &segments, &plan).unwrap();
        let seal_object = expected
            .iter()
            .find(|obj| obj.kind == ArchiveObjectKind::Seal)
            .unwrap();
        let expected_seal_len = crate::pitr::seal::V8Seal::encoded_len_for_entry_count(2).unwrap();
        assert_eq!(seal_object.bytes, Some(expected_seal_len));
        assert_eq!(expected_seal_len, u64::try_from(seal_bytes.len()).unwrap());
        let mut oversized = seal_bytes.clone();
        oversized.push(0);
        let size_err = verify_source_object(seal_object, &oversized)
            .unwrap_err()
            .to_string();
        assert!(size_err.contains("length mismatch"), "{size_err}");

        let stager = ArchiveObjectStager::new(root.path()).unwrap();
        let loaded =
            crate::pitr::restore::load_verified_archive_objects(&stager, &expected).unwrap();
        let mut executor = ExactRestoreExecutor::new_with_sources(plan, Some(expected));
        let info = executor
            .run_exact_restore_with_segments(|| Ok(()), &loaded, crate::pitr::LIVE_WAL_V5_LIMITS)
            .unwrap();
        assert_eq!(info.last_commit_ts, Some(10));
        assert_eq!(info.applied_batches, 1);
        assert_eq!(executor.get(b"k0"), Some(b"v0".as_slice()));
        assert_eq!(executor.get(b"k1"), None);
    }
}
