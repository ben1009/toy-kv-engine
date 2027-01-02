pub mod snapshot;
pub mod txn;
mod watermark;

use std::{
    collections::{BTreeMap, BTreeSet, HashSet, VecDeque},
    sync::Arc,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};

use bytes::Bytes;

use crossbeam_skiplist::SkipMap;
use ouroboros::self_referencing;
use parking_lot::{Condvar, Mutex, RwLock};

use self::{txn::Transaction, watermark::Watermark};
use crate::{
    key::{KeySlice, encode_internal_key, encode_internal_key_to_buf, encoded_internal_key_len},
    lsm_storage::LsmStorageInner,
    mem_table::MemTable,
};

pub(crate) const TOMBSTONE_VALUE: &[u8] = &[crate::vlog::KvKind::Tombstone as u8];
static NEXT_MVCC_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);
/// Spin budget before a publication waiter parks under low contention.
const PUBLICATION_SPIN_LIMIT: u32 = 256;
const CONTENDED_PUBLICATION_SPIN_LIMIT: u32 = 256;
const PUBLICATION_CONTENTION_THRESHOLD: u64 = 32;
const PUBLICATION_DISTANCE_THRESHOLD: u64 = 16;

/// How long the commit barrier waits before rechecking a drain, so that a
/// signal missed by the lock-free publication path costs a bounded delay
/// rather than a hang.
const DRAIN_RECHECK: std::time::Duration = std::time::Duration::from_millis(1);
pub(crate) const DEFAULT_V8_NATIVE_PREP_PERMITS: usize = 4;
const MAX_V8_NATIVE_PREP_PERMITS: usize = 64;
const WAL_V8_NATIVE_PREP_PERMITS_ENV: &str = "TOYKV_WAL_V8_NATIVE_PREP_PERMITS";
#[cfg(feature = "bench")]
const BENCH_V8_NATIVE_PREP_PERMITS_ENV: &str = "TOYKV_BENCH_V8_NATIVE_PREP_PERMITS";
type WalPublish = (u64, Vec<u8>, Vec<u8>, Option<u64>);

#[cfg(test)]
thread_local! {
    static V8_NATIVE_PREP_PERMITS_TEST_OVERRIDE: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) struct V8NativePrepPermitsTestGuard {
    previous: Option<usize>,
}

#[cfg(test)]
impl V8NativePrepPermitsTestGuard {
    pub(crate) fn set(permits: usize) -> Self {
        let clamped = permits.clamp(1, MAX_V8_NATIVE_PREP_PERMITS);
        let previous =
            V8_NATIVE_PREP_PERMITS_TEST_OVERRIDE.with(|cell| cell.replace(Some(clamped)));

        Self { previous }
    }
}

#[cfg(test)]
impl Drop for V8NativePrepPermitsTestGuard {
    fn drop(&mut self) {
        V8_NATIVE_PREP_PERMITS_TEST_OVERRIDE.with(|cell| cell.set(self.previous));
    }
}

fn parse_v8_native_prep_permits(
    value: Option<&std::ffi::OsStr>,
    env_name: &str,
) -> anyhow::Result<Option<usize>> {
    let Some(raw) = value else {
        return Ok(None);
    };
    let text = raw
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("{env_name} must be valid UTF-8"))?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    match trimmed.parse::<usize>() {
        Ok(permits) if (1..=MAX_V8_NATIVE_PREP_PERMITS).contains(&permits) => Ok(Some(permits)),
        Ok(other) => anyhow::bail!(
            "unsupported {env_name}={other}; expected an integer in 1..={MAX_V8_NATIVE_PREP_PERMITS}"
        ),
        Err(err) => anyhow::bail!(
            "invalid {env_name}={text:?}; expected an integer in 1..={MAX_V8_NATIVE_PREP_PERMITS}: {err}"
        ),
    }
}

fn resolve_v8_native_prep_permits(
    prod_value: Option<&std::ffi::OsStr>,
    #[cfg(feature = "bench")] bench_value: Option<&std::ffi::OsStr>,
) -> anyhow::Result<usize> {
    #[cfg(test)]
    if let Some(permits) = V8_NATIVE_PREP_PERMITS_TEST_OVERRIDE.with(std::cell::Cell::get) {
        return Ok(permits.clamp(1, MAX_V8_NATIVE_PREP_PERMITS));
    }
    if let Some(permits) = parse_v8_native_prep_permits(prod_value, WAL_V8_NATIVE_PREP_PERMITS_ENV)?
    {
        return Ok(permits);
    }
    #[cfg(feature = "bench")]
    if let Some(permits) =
        parse_v8_native_prep_permits(bench_value, BENCH_V8_NATIVE_PREP_PERMITS_ENV)?
    {
        return Ok(permits);
    }

    Ok(DEFAULT_V8_NATIVE_PREP_PERMITS)
}

pub(crate) fn v8_native_preparation_permits_from_env() -> anyhow::Result<usize> {
    resolve_v8_native_prep_permits(
        std::env::var_os(WAL_V8_NATIVE_PREP_PERMITS_ENV).as_deref(),
        #[cfg(feature = "bench")]
        std::env::var_os(BENCH_V8_NATIVE_PREP_PERMITS_ENV).as_deref(),
    )
}

/// Enables V8 native Direct Tokio point writes when unset or empty (`""`)
/// (previously `false` by default). Set to `"0"` or `"false"` to fall back
/// to the Blocking Pool path.
const WAL_V8_NATIVE_DIRECT_TOKIO_POINT_ENV: &str = "TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT";
const WAL_V8_NATIVE_BATCH_SEQUENCER_ENV: &str = "TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER";
const WAL_V8_NATIVE_BATCH_SEQUENCER_MAX_ENV: &str = "TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER_MAX";
pub(crate) const DEFAULT_V8_NATIVE_BATCH_SEQUENCER_MAX: usize = 16;
const MAX_V8_NATIVE_BATCH_SEQUENCER_MAX: usize = 64;

#[cfg(test)]
thread_local! {
    static V8_NATIVE_DIRECT_TOKIO_POINT_TEST_OVERRIDE: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };
    static V8_NATIVE_BATCH_SEQUENCER_TEST_OVERRIDE: std::cell::Cell<Option<(bool, usize)>> =
        const { std::cell::Cell::new(None) };
    #[cfg(feature = "bench")]
    static SEQ_DIAG_OUTER_ONLY_TEST_OVERRIDE: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(all(test, feature = "bench"))]
pub(crate) fn set_seq_diag_outer_only_for_test(override_value: Option<bool>) -> Option<bool> {
    SEQ_DIAG_OUTER_ONLY_TEST_OVERRIDE.with(|cell| cell.replace(override_value))
}

#[cfg(test)]
pub(crate) struct V8NativeBatchSequencerTestGuard {
    previous: Option<(bool, usize)>,
}

#[cfg(test)]
impl V8NativeBatchSequencerTestGuard {
    pub(crate) fn set(enabled: bool, max_batch: usize) -> Self {
        let previous = V8_NATIVE_BATCH_SEQUENCER_TEST_OVERRIDE
            .with(|cell| cell.replace(Some((enabled, max_batch))));
        Self { previous }
    }
}

#[cfg(test)]
impl Drop for V8NativeBatchSequencerTestGuard {
    fn drop(&mut self) {
        V8_NATIVE_BATCH_SEQUENCER_TEST_OVERRIDE.with(|cell| cell.set(self.previous));
    }
}

#[cfg(test)]
pub(crate) struct V8NativeDirectTokioPointTestGuard {
    previous: Option<bool>,
}

#[cfg(test)]
impl V8NativeDirectTokioPointTestGuard {
    pub(crate) fn set(enabled: bool) -> Self {
        let previous =
            V8_NATIVE_DIRECT_TOKIO_POINT_TEST_OVERRIDE.with(|cell| cell.replace(Some(enabled)));
        Self { previous }
    }
}

#[cfg(test)]
impl Drop for V8NativeDirectTokioPointTestGuard {
    fn drop(&mut self) {
        V8_NATIVE_DIRECT_TOKIO_POINT_TEST_OVERRIDE.with(|cell| cell.set(self.previous));
    }
}

fn parse_v8_native_bool_env(
    value: Option<&std::ffi::OsStr>,
    env_name: &str,
    default: bool,
) -> anyhow::Result<bool> {
    let Some(raw) = value else {
        return Ok(default);
    };
    let text = raw
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("{env_name} must be valid UTF-8"))?;
    match text.trim().to_ascii_lowercase().as_str() {
        "" => Ok(default),
        "0" | "false" => Ok(false),
        "1" | "true" => Ok(true),
        _ => anyhow::bail!("invalid {env_name}={text:?}; expected 0/1 or false/true"),
    }
}

fn resolve_v8_native_direct_tokio_point(value: Option<&std::ffi::OsStr>) -> anyhow::Result<bool> {
    #[cfg(test)]
    if let Some(enabled) = V8_NATIVE_DIRECT_TOKIO_POINT_TEST_OVERRIDE.with(std::cell::Cell::get) {
        return Ok(enabled);
    }
    parse_v8_native_bool_env(value, WAL_V8_NATIVE_DIRECT_TOKIO_POINT_ENV, true)
}

pub(crate) fn v8_native_direct_tokio_point_from_env() -> anyhow::Result<bool> {
    resolve_v8_native_direct_tokio_point(
        std::env::var_os(WAL_V8_NATIVE_DIRECT_TOKIO_POINT_ENV).as_deref(),
    )
}

fn resolve_v8_native_batch_sequencer(value: Option<&std::ffi::OsStr>) -> anyhow::Result<bool> {
    #[cfg(test)]
    if let Some((enabled, _)) = V8_NATIVE_BATCH_SEQUENCER_TEST_OVERRIDE.with(std::cell::Cell::get) {
        return Ok(enabled);
    }
    parse_v8_native_bool_env(value, WAL_V8_NATIVE_BATCH_SEQUENCER_ENV, false)
}

pub(crate) fn v8_native_batch_sequencer_from_env() -> anyhow::Result<bool> {
    resolve_v8_native_batch_sequencer(
        std::env::var_os(WAL_V8_NATIVE_BATCH_SEQUENCER_ENV).as_deref(),
    )
}

fn resolve_v8_native_batch_sequencer_max(value: Option<&std::ffi::OsStr>) -> anyhow::Result<usize> {
    #[cfg(test)]
    if let Some((_, max_batch)) = V8_NATIVE_BATCH_SEQUENCER_TEST_OVERRIDE.with(std::cell::Cell::get)
    {
        anyhow::ensure!(
            (1..=MAX_V8_NATIVE_BATCH_SEQUENCER_MAX).contains(&max_batch),
            "invalid test batch sequencer max={max_batch}"
        );
        return Ok(max_batch);
    }
    let Some(raw) = value else {
        return Ok(DEFAULT_V8_NATIVE_BATCH_SEQUENCER_MAX);
    };
    let text = raw.to_str().ok_or_else(|| {
        anyhow::anyhow!("{WAL_V8_NATIVE_BATCH_SEQUENCER_MAX_ENV} must be valid UTF-8")
    })?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(DEFAULT_V8_NATIVE_BATCH_SEQUENCER_MAX);
    }
    let parsed: usize = trimmed.parse().map_err(|err| {
        anyhow::anyhow!("invalid {WAL_V8_NATIVE_BATCH_SEQUENCER_MAX_ENV}={trimmed:?}: {err}")
    })?;
    anyhow::ensure!(
        (1..=MAX_V8_NATIVE_BATCH_SEQUENCER_MAX).contains(&parsed),
        "{WAL_V8_NATIVE_BATCH_SEQUENCER_MAX_ENV}={parsed} must be in 1..={MAX_V8_NATIVE_BATCH_SEQUENCER_MAX}"
    );
    Ok(parsed)
}

pub(crate) fn v8_native_batch_sequencer_max_from_env() -> anyhow::Result<usize> {
    resolve_v8_native_batch_sequencer_max(
        std::env::var_os(WAL_V8_NATIVE_BATCH_SEQUENCER_MAX_ENV).as_deref(),
    )
}

struct PreparedV8PointPut<'a> {
    point_scratch: crate::wal::v8::leader::WalV8PointAdmissionScratch<'a>,
    point_buffer_preallocated: bool,
}

struct AdmittedV8PointPut<'mvcc, 'mem> {
    commit_ts: u64,
    ticket: Option<u64>,
    frame_job: Option<crate::wal::v8::leader::WalV8FrameJob<'mem>>,
    _unwind_guard: VersionedCommitUnwindGuard<'mvcc>,
}

enum VersionedWalFrameJob<'a> {
    V7(Box<crate::wal::WalV7FrameJob>),
    V8(Box<crate::wal::v8::leader::WalV8FrameJob<'a>>),
}

#[cfg(feature = "bench")]
struct WalCpuPhaseTimer {
    started: Option<(std::time::Instant, u64)>,
}

#[cfg(feature = "bench")]
impl WalCpuPhaseTimer {
    fn start(enabled: bool) -> Self {
        Self {
            started: enabled.then(|| {
                (
                    std::time::Instant::now(),
                    crate::wal::v8::digest::thread_cpu_time_ns(),
                )
            }),
        }
    }

    fn finish(self) -> (u64, u64) {
        let Some((wall_started, cpu_started)) = self.started else {
            return (0, 0);
        };
        (
            wall_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(cpu_started),
        )
    }
}

/// A caught versioned-WAL panic cannot leave an outstanding reservation without closing
/// admission. The synchronous append may already have written or synced its
/// batch, so conservatively require recovery even if the panic preceded I/O.
struct VersionedCommitUnwindGuard<'a> {
    extent_pending: bool,
    mvcc: &'a LsmMvccInner,
    commit_ts: u64,
    enabled: bool,
}

impl Drop for VersionedCommitUnwindGuard<'_> {
    fn drop(&mut self) {
        if self.extent_pending {
            self.mvcc.poison_commit_ts(self.commit_ts);
            return;
        }
        if self.enabled && std::thread::panicking() {
            self.mvcc.poison_commit_ts(self.commit_ts);
        }
    }
}

/// Cancels or poisons an admitted multi-lane async commit if the caller future
/// is dropped before publication completes.
#[allow(dead_code)]
struct MultiLaneAsyncCommitGuard<'a> {
    mvcc: &'a LsmMvccInner,
    commit_ts: u64,
    active: bool,
}

impl Drop for MultiLaneAsyncCommitGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.mvcc.cancel_admitted_commit(self.commit_ts);
        }
    }
}

pub(crate) struct CommittedTxnData {
    pub(crate) write_set: HashSet<Bytes>,
    // Stored for watermark/GC purposes; currently only write_set is read during
    // conflict detection. Suppress dead_code until GC consumes these fields.
    #[allow(dead_code)]
    pub(crate) read_ts: u64,
    #[allow(dead_code)]
    pub(crate) commit_ts: u64,
}

#[self_referencing]
pub(crate) struct DeferredBatchPublish {
    entries: Vec<(Bytes, Bytes)>,
    #[borrows(entries)]
    #[not_covariant]
    refs: Vec<(KeySlice<'this>, &'this [u8])>,
}

impl DeferredBatchPublish {
    pub(crate) fn from_entries(entries: Vec<(Bytes, Bytes)>) -> Self {
        DeferredBatchPublishBuilder {
            entries,
            refs_builder: |entries| {
                entries
                    .iter()
                    .map(|(k, v)| (KeySlice::from_slice(k.as_ref()), v.as_ref()))
                    .collect()
            },
        }
        .build()
    }

    pub(crate) fn from_entries_without_refs(entries: Vec<(Bytes, Bytes)>) -> Self {
        DeferredBatchPublishBuilder {
            entries,
            refs_builder: |_| Vec::new(),
        }
        .build()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.borrow_entries().is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.borrow_entries().len()
    }

    pub(crate) fn is_delete_only(&self) -> bool {
        self.borrow_entries()
            .iter()
            .all(|(_, value)| value.as_ref() == TOMBSTONE_VALUE)
    }

    pub(crate) fn has_borrowed_refs(&self) -> bool {
        self.with_refs(|refs| !refs.is_empty()) || self.borrow_entries().is_empty()
    }

    pub(crate) fn with_borrowed_refs<R>(&self, f: impl FnOnce(&[(KeySlice<'_>, &[u8])]) -> R) -> R {
        self.with_refs(|refs| f(refs.as_slice()))
    }

    pub(crate) fn into_entries(self) -> Vec<(Bytes, Bytes)> {
        self.into_heads().entries
    }
}

#[cfg(test)]
type V8PointStage1Hook = Arc<dyn Fn() + Send + Sync>;
#[cfg(test)]
type V8PointStage3Hook = Arc<dyn Fn(u64) + Send + Sync>;
#[cfg(test)]
type V8PointStage3ErrorHook = Arc<dyn Fn(u64) -> Option<String> + Send + Sync>;

#[cfg(test)]
type PendingExtentHook = Box<dyn FnOnce() -> anyhow::Result<()> + Send>;

struct OwnedPreassignedCommitGuard {
    mvcc: Arc<LsmMvccInner>,
    memtable: Arc<MemTable>,
    commit_ts: u64,
    armed: bool,
}

impl OwnedPreassignedCommitGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for OwnedPreassignedCommitGuard {
    fn drop(&mut self) {
        if self.armed {
            self.mvcc
                .record_wal_append_failure(&self.memtable, self.commit_ts);
        }
    }
}

struct PreassignedV8PointAdmission {
    commit_ts: u64,
    assignment: crate::wal::v8::prepare::WalV8BatchAssignment,
    wal_guard: crate::wal::v8::parallel::WalV8ParallelAdmissionGuard,
    mvcc_guard: OwnedPreassignedCommitGuard,
}

enum DirectTokioSequencerReply {
    Admitted(
        Result<
            PreassignedV8PointAdmission,
            (
                anyhow::Error,
                Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
            ),
        >,
    ),
    BecomeLeader {
        credit: crate::wal::v8::parallel::WalV8AsyncResourceCredit,
        leader_guard: DirectTokioSequencerLeaderGuard,
    },
}

struct DirectTokioSequencerWaiter {
    memtable: Arc<MemTable>,
    logical_batch_bytes: usize,
    #[cfg(feature = "bench")]
    operation_count: u32,
    fragment_count: u32,
    frame_buffer_bytes: usize,
    credit: Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
    reply_tx: tokio::sync::oneshot::Sender<DirectTokioSequencerReply>,
}

#[derive(Default)]
struct DirectTokioSequencerQueue {
    active: bool,
    waiters: VecDeque<DirectTokioSequencerWaiter>,
}

#[derive(Default)]
struct DirectTokioPointSequencer {
    queue: Mutex<DirectTokioSequencerQueue>,
    #[cfg(test)]
    max_batch_size: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    before_follower_await: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    #[cfg(test)]
    after_leader_drain: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

struct DirectTokioSequencerLeaderGuard {
    sequencer: Arc<DirectTokioPointSequencer>,
    #[cfg(feature = "bench")]
    write_profile: Option<Arc<crate::mem_table::WriteProfile>>,
    active: bool,
}

impl Drop for DirectTokioSequencerLeaderGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut q = self.sequencer.queue.lock();
        while let Some(mut next) = q.waiters.pop_front() {
            if next.reply_tx.is_closed() {
                continue;
            }
            if let Some(credit) = next.credit.take() {
                let handed = DirectTokioSequencerLeaderGuard {
                    sequencer: Arc::clone(&self.sequencer),
                    #[cfg(feature = "bench")]
                    write_profile: self.write_profile.clone(),
                    active: true,
                };
                match next.reply_tx.send(DirectTokioSequencerReply::BecomeLeader {
                    credit,
                    leader_guard: handed,
                }) {
                    Ok(()) => {
                        #[cfg(feature = "bench")]
                        if let Some(profile) = self.write_profile.as_ref() {
                            profile
                                .direct_tokio_sequencer_leader_handoff_count
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        q.active = true;
                        return;
                    }
                    Err(DirectTokioSequencerReply::BecomeLeader {
                        mut leader_guard, ..
                    }) => {
                        // Disarm before dropping while `self.sequencer.queue` is locked.
                        leader_guard.active = false;
                    }
                    Err(DirectTokioSequencerReply::Admitted(_)) => {}
                }
            }
        }
        q.active = false;
    }
}

#[cfg(any(
    target_arch = "x86_64",
    target_arch = "aarch64",
    target_arch = "powerpc64"
))]
pub(crate) const MVCC_CACHE_LINE_PAD: usize = 128;
#[cfg(not(any(
    target_arch = "x86_64",
    target_arch = "aarch64",
    target_arch = "powerpc64"
)))]
pub(crate) const MVCC_CACHE_LINE_PAD: usize = 64;

/// Cache-line padding wrapper matching `crossbeam_utils::CachePadded` alignment
/// (128 B on `x86_64`/`aarch64`/`powerpc64` to avoid adjacent-line prefetcher
/// false sharing, 64 B elsewhere) without adding a crate dependency.
#[cfg_attr(
    any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "powerpc64"
    ),
    repr(align(128))
)]
#[cfg_attr(
    not(any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "powerpc64"
    )),
    repr(align(64))
)]
#[derive(Debug, Default)]
pub(crate) struct CachePadded<T>(T);

impl<T> CachePadded<T> {
    pub(crate) const fn new(value: T) -> Self {
        Self(value)
    }
}

impl<T> std::ops::Deref for CachePadded<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> std::ops::DerefMut for CachePadded<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

const _: () = assert!(std::mem::align_of::<CachePadded<u8>>() == MVCC_CACHE_LINE_PAD);

pub(crate) struct LsmMvccInner {
    instance_id: u64,
    pub(crate) write_lock: CachePadded<crate::wal::mutex_diagnostics::SequencerLock>,
    /// Fairly serialize native preparation without holding the sequencer lock
    /// across buffer backpressure. Release before durability or publication so
    /// multiple admitted groups remain in flight.
    native_preparation: Arc<tokio::sync::Semaphore>,
    /// Bounded parallel preparation permits for V8 native async Point Put.
    /// Held only across Stage 1 (prepare) and Stage 2 (ordered admission),
    /// then released before Stage 3 (encoding/DATA submission) and durability.
    v8_native_preparation: Arc<tokio::sync::Semaphore>,
    v8_native_preparation_permits: usize,
    v8_direct_tokio_sequencer: Arc<DirectTokioPointSequencer>,
    #[cfg(test)]
    pub(crate) v8_direct_tokio_pending_extent_hook: Mutex<Option<PendingExtentHook>>,
    #[cfg(test)]
    fail_next_pitr_recorded_at: std::sync::atomic::AtomicUsize,
    pub(crate) commit_lock: Mutex<()>,
    pub(crate) reader_lock: RwLock<()>,
    pub(crate) current_ts: CachePadded<AtomicU64>,
    next_commit_ts: CachePadded<AtomicU64>,
    #[allow(dead_code)]
    recorded_at_high_water_ns: CachePadded<AtomicU64>,
    #[allow(dead_code)]
    recorded_at_high_water: Mutex<Option<crate::pitr::RecordedAt>>,
    publication: CachePadded<Mutex<PublicationState>>,
    publication_condvar: Condvar,
    /// Mirror of `publication.{admission_open, poisoned_at}`, so the write path
    /// can reject a reservation without taking the publication lock.
    ///
    /// A writer reads this before and after allocating a commit timestamp; the
    /// barrier stores it (sequentially consistent, both sides) before it reads
    /// `next_commit_ts` for its drain target. That pairing is what makes the
    /// drain exact: if a writer's second read still sees the gate open, its
    /// allocation is ordered before the barrier's target read and the barrier
    /// waits for it; otherwise the writer undoes the allocation.
    commit_gate: CachePadded<AtomicBool>,
    /// Mirror of `publication.next_to_publish`, stored under the publication
    /// lock and read by waiters without it. See `await_publication`.
    frontier: CachePadded<AtomicU64>,
    /// Live commit reservations. A ready timestamp may already be visible
    /// while its original publisher is still returning; that reservation stays
    /// counted until the publisher completes. Barriers conservatively wait
    /// for every earlier attempt to finish publication or retire.
    in_flight: CachePadded<AtomicU64>,
    /// Opt-in, bounded diagnostics for synchronous MVCC publication. These
    /// are kept on the sequencer so the benchmark samples the real lock and
    /// wait paths without changing the production API.
    #[cfg(feature = "bench")]
    publication_diagnostics: PublicationDiagnostics,
    pub(crate) watermark: Watermark,
    pub(crate) committed_txns: Arc<Mutex<BTreeMap<u64, CommittedTxnData>>>,
    #[cfg(test)]
    pub(crate) v8_point_stage1_hook: Mutex<Option<V8PointStage1Hook>>,
    #[cfg(test)]
    pub(crate) v8_point_stage3_hook: Mutex<Option<V8PointStage3Hook>>,
    #[cfg(test)]
    pub(crate) v8_point_stage3_error_hook: Mutex<Option<V8PointStage3ErrorHook>>,
}

struct PublicationState {
    admission_open: bool,
    fence_generation: u64,
    next_to_publish: u64,
    retired: BTreeSet<u64>,
    /// Memtable publication is complete, but an earlier reservation still
    /// prevents these timestamps from joining the visible prefix.
    ready: BTreeSet<u64>,
    poisoned_at: Option<u64>,
    /// How many barrier drain callers are waiting on `publication_condvar`.
    /// Publishers only signal `publication_condvar` when this is nonzero, so
    /// the common path pays no condvar wakeup.
    waiters: usize,
    /// Synchronous publishers whose spin budget exhausted, keyed by their
    /// assigned `commit_ts` so frontier advancement / poison only notifies the
    /// covered publishers.
    parked_publishers: BTreeMap<u64, Arc<PublicationSignal>>,
    /// Asynchronous publishers waiting for their `commit_ts` to become visible
    /// (or poisoned), keyed by `commit_ts` for targeted wakeup outside
    /// `self.publication`.
    parked_async_publishers: BTreeMap<u64, std::task::Waker>,
    /// Exact counters for asynchronous MVCC publication in benchmark builds.
    #[cfg(feature = "bench")]
    async_counters: AsyncMvccPublicationCounters,
}

#[derive(Default)]
struct PublicationSignal {
    notified: Mutex<bool>,
    changed: Condvar,
}

impl PublicationSignal {
    fn notify(&self) {
        *self.notified.lock() = true;
        self.changed.notify_one();
    }

    /// Returns whether the condition variable wait timed out.
    fn wait_timed_out(&self) -> bool {
        let mut notified = self.notified.lock();
        let timed_out = !*notified
            && self
                .changed
                .wait_for(&mut notified, DRAIN_RECHECK)
                .timed_out();
        *notified = false;
        timed_out
    }
}

enum SyncPublicationWakeups {
    None,
    One(Arc<PublicationSignal>),
    Many(Vec<Arc<PublicationSignal>>),
}

struct PublicationWakeups {
    sync: SyncPublicationWakeups,
    async_wakers: smallvec::SmallVec<[std::task::Waker; 16]>,
}

impl PublicationWakeups {
    fn none() -> Self {
        Self {
            sync: SyncPublicationWakeups::None,
            async_wakers: smallvec::SmallVec::new(),
        }
    }

    fn push(&mut self, thread: Arc<PublicationSignal>) {
        match std::mem::replace(&mut self.sync, SyncPublicationWakeups::None) {
            SyncPublicationWakeups::None => self.sync = SyncPublicationWakeups::One(thread),
            SyncPublicationWakeups::One(first) => {
                self.sync = SyncPublicationWakeups::Many(vec![first, thread]);
            }
            SyncPublicationWakeups::Many(mut list) => {
                list.push(thread);
                self.sync = SyncPublicationWakeups::Many(list);
            }
        }
    }

    fn push_async(&mut self, waker: std::task::Waker) {
        self.async_wakers.push(waker);
    }

    fn notify_all(self) {
        match self.sync {
            SyncPublicationWakeups::None => {}
            SyncPublicationWakeups::One(thread) => thread.notify(),
            SyncPublicationWakeups::Many(list) => {
                for thread in list {
                    thread.notify();
                }
            }
        }
        for waker in self.async_wakers {
            waker.wake();
        }
    }
}

pub(crate) struct PublishCommitTsFuture<'a> {
    mvcc: &'a LsmMvccInner,
    commit_ts: u64,
    registered: bool,
    completed: bool,
}

impl Drop for PublishCommitTsFuture<'_> {
    fn drop(&mut self) {
        if self.registered && !self.completed {
            let removed = {
                let mut publication = self.mvcc.publication.lock();
                publication.parked_async_publishers.remove(&self.commit_ts)
            };
            drop(removed);
        }
    }
}

impl std::future::Future for PublishCommitTsFuture<'_> {
    type Output = anyhow::Result<()>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        debug_assert!(
            !this.completed,
            "PublishCommitTsFuture polled after completion"
        );
        let (_publication_lock_timer, mut publication) = crate::wal::mutex_diagnostics::lock(
            &*this.mvcc.publication,
            crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
        );
        #[cfg(feature = "bench")]
        {
            publication.async_counters.lock_acquisitions = publication
                .async_counters
                .lock_acquisitions
                .saturating_add(1);
        }
        if !this.registered {
            #[cfg(feature = "bench")]
            {
                publication.async_counters.calls =
                    publication.async_counters.calls.saturating_add(1);
            }
            if publication
                .poisoned_at
                .is_some_and(|poison| this.commit_ts >= poison)
            {
                this.completed = true;
                return std::task::Poll::Ready(Err(anyhow::anyhow!(
                    "commit sequencer requires recovery after unknown WAL durability"
                )));
            }
            if this.commit_ts < publication.next_to_publish {
                #[cfg(feature = "bench")]
                {
                    publication.async_counters.fast_path_already_published = publication
                        .async_counters
                        .fast_path_already_published
                        .saturating_add(1);
                }
                this.mvcc.finish_publication_locked(&publication);
                this.completed = true;
                return std::task::Poll::Ready(Ok(()));
            }
            if this.commit_ts == publication.next_to_publish {
                this.mvcc
                    .current_ts
                    .store(this.commit_ts, Ordering::Release);
                publication.next_to_publish = this.commit_ts.saturating_add(1);
            } else {
                let inserted = publication.ready.insert(this.commit_ts);
                debug_assert!(inserted, "commit publication is registered once");
            }
            let wake_threads = this.mvcc.advance_ready_publications(&mut publication);
            if publication.next_to_publish > this.commit_ts {
                #[cfg(feature = "bench")]
                {
                    publication.async_counters.fast_path_in_order = publication
                        .async_counters
                        .fast_path_in_order
                        .saturating_add(1);
                }
                this.mvcc.finish_publication_locked(&publication);
                this.completed = true;
                drop(publication);
                drop(_publication_lock_timer);
                wake_threads.notify_all();
                return std::task::Poll::Ready(Ok(()));
            }
            let replaced = publication
                .parked_async_publishers
                .insert(this.commit_ts, cx.waker().clone());
            debug_assert!(replaced.is_none(), "async commit waiter registered once");
            this.registered = true;
            #[cfg(feature = "bench")]
            {
                publication.async_counters.slow_path_entries = publication
                    .async_counters
                    .slow_path_entries
                    .saturating_add(1);
                publication.async_counters.notification_waits = publication
                    .async_counters
                    .notification_waits
                    .saturating_add(1);
            }
            drop(publication);
            drop(_publication_lock_timer);
            drop(replaced);
            wake_threads.notify_all();
            return std::task::Poll::Pending;
        }

        // Subsequent poll after targeted wakeup (or spurious runtime re-poll).
        #[cfg(feature = "bench")]
        {
            publication.async_counters.repeat_lock_acquisitions = publication
                .async_counters
                .repeat_lock_acquisitions
                .saturating_add(1);
        }
        if publication.next_to_publish > this.commit_ts {
            debug_assert!(
                !publication
                    .parked_async_publishers
                    .contains_key(&this.commit_ts),
                "frontier advancement must remove covered async waiter"
            );
            this.mvcc.finish_publication_locked(&publication);
            this.completed = true;
            return std::task::Poll::Ready(Ok(()));
        }
        if publication
            .poisoned_at
            .is_some_and(|poison| this.commit_ts >= poison)
        {
            debug_assert!(
                !publication
                    .parked_async_publishers
                    .contains_key(&this.commit_ts),
                "poisoning must remove affected async waiter"
            );
            this.completed = true;
            return std::task::Poll::Ready(Err(anyhow::anyhow!(
                "commit sequencer requires recovery after unknown WAL durability"
            )));
        }
        let mut replaced_waker = None;
        match publication.parked_async_publishers.entry(this.commit_ts) {
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                if !entry.get().will_wake(cx.waker()) {
                    replaced_waker = Some(entry.insert(cx.waker().clone()));
                }
            }
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(cx.waker().clone());
            }
        }
        #[cfg(feature = "bench")]
        {
            publication.async_counters.spurious_wakeups = publication
                .async_counters
                .spurious_wakeups
                .saturating_add(1);
            publication.async_counters.notification_waits = publication
                .async_counters
                .notification_waits
                .saturating_add(1);
        }
        drop(publication);
        drop(_publication_lock_timer);
        drop(replaced_waker);
        std::task::Poll::Pending
    }
}

/// Ownership outcome of waiting in [`LsmMvccInner::await_publication`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublicationWaitOutcome {
    /// The spin loop observed `frontier > commit_ts`; the caller still owns
    /// `in_flight` retirement.
    SpinCompleted,
    /// The waiter exhausted spinning, waited under `self.publication`, and
    /// retired `in_flight` before releasing the lock.
    RetiredUnderLock,
}

#[cfg(feature = "bench")]
const MAX_PUBLICATION_DIAGNOSTIC_SAMPLES: usize = 16_384;

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
/// Publication path taken by a sampled commit timestamp.
pub enum MvccPublicationPath {
    #[default]
    Unclassified,
    Poisoned,
    AlreadyPublished,
    InOrder,
    OutOfOrder,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
/// Reason a sampled publication stopped spinning for its predecessor.
pub enum MvccPublicationSpinExit {
    #[default]
    NotRequired,
    FrontierAdvanced,
    BudgetExhausted,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
/// Per-call synchronous MVCC publication measurements for benchmark diagnosis.
pub struct MvccPublicationObservation {
    pub sample_sequence: u64,
    pub commit_ts: u64,
    pub next_to_publish_at_entry: u64,
    pub distance_at_entry: i64,
    pub next_to_publish_at_decision: u64,
    pub distance_at_decision: i64,
    pub path: MvccPublicationPath,
    pub frontier_timestamps_advanced: u64,
    pub waited_for_predecessor: bool,
    pub publication_lock_acquisitions: u64,
    pub publication_lock_wait_wall_ns: u64,
    pub publication_lock_wait_cpu_ns: u64,
    pub spin_limit: u32,
    pub spin_iterations: u32,
    pub spin_exit: MvccPublicationSpinExit,
    /// Counts waits on a publication-owned condition variable, independent of thread park tokens.
    pub condvar_wait_calls: u64,
    pub condvar_returns: u64,
    pub condvar_frontier_advanced_returns: u64,
    pub condvar_timeout_returns: u64,
    pub condvar_wait_wall_ns: u64,
    pub condvar_wait_cpu_ns: u64,
    pub total_wall_ns: u64,
    pub total_thread_cpu_ns: u64,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
/// Exact counters for asynchronous MVCC publication (`publish_commit_ts_async`).
pub struct AsyncMvccPublicationCounters {
    pub calls: u64,
    pub fast_path_already_published: u64,
    pub fast_path_in_order: u64,
    pub slow_path_entries: u64,
    pub lock_acquisitions: u64,
    pub repeat_lock_acquisitions: u64,
    pub notification_waits: u64,
    /// Counts ineffective logical notifications observed upon re-checking under
    /// `self.publication` (not OS thread wakeups).
    pub spurious_wakeups: u64,
}

#[cfg(feature = "bench")]
impl AsyncMvccPublicationCounters {
    /// Returns the element-wise saturating delta between two snapshots.
    #[must_use]
    pub fn saturating_sub(self, earlier: Self) -> Self {
        Self {
            calls: self.calls.saturating_sub(earlier.calls),
            fast_path_already_published: self
                .fast_path_already_published
                .saturating_sub(earlier.fast_path_already_published),
            fast_path_in_order: self
                .fast_path_in_order
                .saturating_sub(earlier.fast_path_in_order),
            slow_path_entries: self
                .slow_path_entries
                .saturating_sub(earlier.slow_path_entries),
            lock_acquisitions: self
                .lock_acquisitions
                .saturating_sub(earlier.lock_acquisitions),
            repeat_lock_acquisitions: self
                .repeat_lock_acquisitions
                .saturating_sub(earlier.repeat_lock_acquisitions),
            notification_waits: self
                .notification_waits
                .saturating_sub(earlier.notification_waits),
            spurious_wakeups: self
                .spurious_wakeups
                .saturating_sub(earlier.spurious_wakeups),
        }
    }
}

#[cfg(feature = "bench")]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
/// Bounded sample set and accounting for MVCC publication diagnostics.
pub struct MvccPublicationDiagnosticsSnapshot {
    pub sample_every: u64,
    pub selected_samples: u64,
    pub dropped_samples: u64,
    pub samples: Vec<MvccPublicationObservation>,
    pub async_counters: AsyncMvccPublicationCounters,
}

#[cfg(feature = "bench")]
#[derive(Default)]
struct PublicationDiagnostics {
    sample_every: AtomicU64,
    selected_samples: AtomicU64,
    dropped_samples: AtomicU64,
    samples: Mutex<Vec<MvccPublicationObservation>>,
}

#[cfg(feature = "bench")]
#[derive(Default)]
struct MvccPublicationSampleBuilder {
    observation: MvccPublicationObservation,
    started_at: Option<std::time::Instant>,
    thread_cpu_started_ns: u64,
}

#[cfg(feature = "bench")]
impl MvccPublicationSampleBuilder {
    fn new(sample_sequence: u64, commit_ts: u64, next_to_publish_at_entry: u64) -> Self {
        Self {
            observation: MvccPublicationObservation {
                sample_sequence,
                commit_ts,
                next_to_publish_at_entry,
                distance_at_entry: timestamp_distance(commit_ts, next_to_publish_at_entry),
                ..MvccPublicationObservation::default()
            },
            started_at: Some(std::time::Instant::now()),
            thread_cpu_started_ns: crate::wal::v8::digest::thread_cpu_time_ns(),
        }
    }

    fn finish(mut self) -> MvccPublicationObservation {
        if let Some(started_at) = self.started_at.take() {
            self.observation.total_wall_ns = duration_ns(started_at.elapsed());
        }
        self.observation.total_thread_cpu_ns =
            crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(self.thread_cpu_started_ns);

        self.observation
    }
}

#[cfg(feature = "bench")]
impl PublicationDiagnostics {
    fn configure(&self, sample_every: u64) {
        self.sample_every.store(0, Ordering::Release);
        self.selected_samples.store(0, Ordering::Relaxed);
        self.dropped_samples.store(0, Ordering::Relaxed);
        self.samples.lock().clear();
        self.sample_every.store(sample_every, Ordering::Release);
    }

    fn start_sample(
        &self,
        commit_ts: u64,
        read_frontier: impl FnOnce() -> u64,
    ) -> Option<MvccPublicationSampleBuilder> {
        let sample_every = self.sample_every.load(Ordering::Relaxed);
        if sample_every == 0 || !commit_ts.is_multiple_of(sample_every) {
            return None;
        }

        let sample_sequence = self.selected_samples.fetch_add(1, Ordering::Relaxed);
        let next_to_publish_at_entry = read_frontier();

        Some(MvccPublicationSampleBuilder::new(
            sample_sequence,
            commit_ts,
            next_to_publish_at_entry,
        ))
    }

    fn record(&self, observation: MvccPublicationObservation) {
        let mut samples = self.samples.lock();
        if samples.len() < MAX_PUBLICATION_DIAGNOSTIC_SAMPLES {
            samples.push(observation);
        } else {
            self.dropped_samples.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn snapshot(&self) -> MvccPublicationDiagnosticsSnapshot {
        MvccPublicationDiagnosticsSnapshot {
            sample_every: self.sample_every.load(Ordering::Relaxed),
            selected_samples: self.selected_samples.load(Ordering::Relaxed),
            dropped_samples: self.dropped_samples.load(Ordering::Relaxed),
            samples: self.samples.lock().clone(),
            async_counters: AsyncMvccPublicationCounters::default(),
        }
    }
}

#[cfg(feature = "bench")]
fn timestamp_distance(commit_ts: u64, next_to_publish: u64) -> i64 {
    if commit_ts >= next_to_publish {
        commit_ts
            .saturating_sub(next_to_publish)
            .min(i64::MAX as u64) as i64
    } else {
        -(next_to_publish
            .saturating_sub(commit_ts)
            .min(i64::MAX as u64) as i64)
    }
}

#[cfg(feature = "bench")]
fn duration_ns(duration: std::time::Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}

/// Explicit entry kind for [`LsmMvccInner::write_batch_wal_only`].
///
/// Replaces the previous `bool` (`is_tombstone`) + byte-sniffing heuristic
/// so callers unambiguously tell the write path whether a value is raw,
/// already kind-prefixed, or a tombstone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BatchEntryKind {
    Delete,
    PutRaw,
    PutPrefixed,
}

impl LsmMvccInner {
    pub(crate) async fn native_preparation_permit(
        &self,
    ) -> anyhow::Result<tokio::sync::OwnedSemaphorePermit> {
        Ok(Arc::clone(&self.native_preparation).acquire_owned().await?)
    }

    pub(crate) async fn v8_native_preparation_permit(
        &self,
    ) -> anyhow::Result<tokio::sync::OwnedSemaphorePermit> {
        Ok(Arc::clone(&self.v8_native_preparation)
            .acquire_owned()
            .await?)
    }

    pub(crate) fn v8_native_preparation_permits(&self) -> usize {
        self.v8_native_preparation_permits
    }

    #[cfg(test)]
    pub(crate) fn v8_native_preparation_available_permits(&self) -> usize {
        self.v8_native_preparation.available_permits()
    }

    pub(crate) fn instance_id(&self) -> u64 {
        self.instance_id
    }

    #[allow(dead_code)]
    pub(crate) fn stop_commit_admission_and_capture(&self) -> anyhow::Result<Option<u64>> {
        self.stop_commit_admission(false)
            .map(|(_, current)| current)
    }

    /// Drain a sync without replacing an existing owner's admission fence.
    #[cfg(target_os = "linux")]
    pub(crate) fn stop_commit_admission_for_sync(&self) -> anyhow::Result<bool> {
        self.stop_commit_admission(true)
            .map(|(was_open, _)| was_open)
    }

    fn stop_commit_admission(
        &self,
        preserve_closed_fence: bool,
    ) -> anyhow::Result<(bool, Option<u64>)> {
        let mut publication = self.publication.lock();
        anyhow::ensure!(
            publication.poisoned_at.is_none(),
            "commit publication barrier requires recovery"
        );
        let was_open = publication.admission_open;
        if was_open || !preserve_closed_fence {
            publication.fence_generation = publication
                .fence_generation
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("commit admission fence generation exhausted"))?;
        }
        publication.admission_open = false;
        // Before reading the drain target: a writer that still sees the gate
        // open must have allocated below it. See `commit_gate`.
        self.commit_gate.store(true, Ordering::SeqCst);
        publication.waiters += 1;
        // Timed rather than indefinite: a writer that completes on the
        // lock-free publication path decrements `in_flight` without taking
        // this lock, so its signal can be missed. Rechecking after each
        // timeout is what makes that safe; the timeout only bounds how much
        // delay a missed signal can add, and the drain is normally immediate.
        while self.in_flight.load(Ordering::SeqCst) != 0 && publication.poisoned_at.is_none() {
            self.publication_condvar
                .wait_for(&mut publication, DRAIN_RECHECK);
        }
        publication.waiters -= 1;
        if publication.poisoned_at.is_some() {
            publication.admission_open = true;
            // The gate stays closed: a poisoned sequencer refuses writes until
            // the database is reopened, whether or not the barrier was armed.
            self.publication_condvar.notify_all();
            anyhow::bail!("commit publication barrier requires recovery");
        }
        // Every commit admitted so far has now published or been retired, so
        // ordered publication can start from a frontier consistent with the
        // timestamps that already went out: everything below it is visible, and
        // the retired holes above it are skipped.
        publication.next_to_publish = publication
            .next_to_publish
            .max(self.current_ts.load(Ordering::Acquire).saturating_add(1));
        loop {
            let next = publication.next_to_publish;
            if !publication.retired.remove(&next) {
                break;
            }
            publication.next_to_publish = next.saturating_add(1);
        }
        self.publish_frontier(&publication);
        let current = self.current_ts.load(Ordering::Acquire);

        Ok((was_open, (current != 0).then_some(current)))
    }

    #[allow(dead_code)]
    pub(crate) fn resume_commit_admission(&self) {
        let mut publication = self.publication.lock();
        publication.admission_open = true;
        // Only reopen the lock-free path while the sequencer is healthy; a
        // poisoned one must keep refusing writes until it is reopened.
        if publication.poisoned_at.is_none() {
            self.commit_gate.store(false, Ordering::SeqCst);
        }
        self.publication_condvar.notify_all();
    }

    pub(crate) fn closed_admission_generation(&self) -> Option<u64> {
        let publication = self.publication.lock();

        (!publication.admission_open).then_some(publication.fence_generation)
    }

    pub(crate) fn resume_commit_admission_if_generation(&self, generation: u64) -> bool {
        let mut publication = self.publication.lock();
        if publication.admission_open
            || publication.fence_generation != generation
            || publication.poisoned_at.is_some()
        {
            return false;
        }
        publication.admission_open = true;
        self.commit_gate.store(false, Ordering::SeqCst);
        self.publication_condvar.notify_all();

        true
    }

    pub(crate) fn wait_for_commit_admission_open(&self, timeout: std::time::Duration) {
        let deadline = std::time::Instant::now() + timeout;
        let mut publication = self.publication.lock();
        while !publication.admission_open && publication.poisoned_at.is_none() {
            let Some(remaining) = deadline.checked_duration_since(std::time::Instant::now()) else {
                break;
            };
            if remaining.is_zero() {
                break;
            }
            if self
                .publication_condvar
                .wait_for(&mut publication, remaining)
                .timed_out()
            {
                break;
            }
        }
    }

    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn commit_admission_is_open(&self) -> bool {
        self.publication.lock().admission_open
    }

    fn encode_internal_key_bytes(user_key: &[u8], ts: u64, shared: bool) -> Bytes {
        if shared {
            let mut buf = Vec::with_capacity(encoded_internal_key_len(user_key.len()) + 1);
            encode_internal_key_to_buf(&mut buf, user_key, ts);
            Bytes::from(buf)
        } else {
            Bytes::from(encode_internal_key(user_key, ts))
        }
    }

    #[cfg(test)]
    pub fn new(initial_ts: u64) -> Self {
        let permits =
            v8_native_preparation_permits_from_env().unwrap_or(DEFAULT_V8_NATIVE_PREP_PERMITS);
        Self::new_with_v8_native_prep_permits(initial_ts, permits)
    }

    #[cfg(test)]
    pub(crate) fn try_new(initial_ts: u64) -> anyhow::Result<Self> {
        let permits = v8_native_preparation_permits_from_env()?;
        Ok(Self::new_with_v8_native_prep_permits(initial_ts, permits))
    }

    pub(crate) fn new_with_v8_native_prep_permits(
        initial_ts: u64,
        v8_native_preparation_permits: usize,
    ) -> Self {
        let instance_id = NEXT_MVCC_INSTANCE_ID.fetch_add(1, Ordering::Relaxed);
        assert!(instance_id != 0, "MVCC instance identity exhausted");

        Self {
            instance_id,
            write_lock: CachePadded::new(crate::wal::mutex_diagnostics::SequencerLock::new()),
            native_preparation: Arc::new(tokio::sync::Semaphore::new(1)),
            v8_native_preparation: Arc::new(tokio::sync::Semaphore::new(
                v8_native_preparation_permits,
            )),
            v8_native_preparation_permits,
            v8_direct_tokio_sequencer: Arc::new(DirectTokioPointSequencer::default()),
            #[cfg(test)]
            v8_direct_tokio_pending_extent_hook: Mutex::new(None),
            #[cfg(test)]
            fail_next_pitr_recorded_at: std::sync::atomic::AtomicUsize::new(0),
            commit_lock: Mutex::new(()),
            reader_lock: RwLock::new(()),
            current_ts: CachePadded::new(AtomicU64::new(initial_ts)),
            next_commit_ts: CachePadded::new(AtomicU64::new(initial_ts.saturating_add(1))),
            recorded_at_high_water_ns: CachePadded::new(AtomicU64::new(0)),
            recorded_at_high_water: Mutex::new(None),
            publication: CachePadded::new(Mutex::new(PublicationState {
                admission_open: true,
                fence_generation: 0,
                next_to_publish: initial_ts.saturating_add(1),
                retired: BTreeSet::new(),
                ready: BTreeSet::new(),
                poisoned_at: None,
                waiters: 0,
                parked_publishers: BTreeMap::new(),
                parked_async_publishers: BTreeMap::new(),
                #[cfg(feature = "bench")]
                async_counters: AsyncMvccPublicationCounters::default(),
            })),
            commit_gate: CachePadded::new(AtomicBool::new(false)),
            frontier: CachePadded::new(AtomicU64::new(initial_ts.saturating_add(1))),
            in_flight: CachePadded::new(AtomicU64::new(0)),
            publication_condvar: Condvar::new(),
            #[cfg(feature = "bench")]
            publication_diagnostics: PublicationDiagnostics::default(),
            watermark: Watermark::new(),
            committed_txns: Arc::new(Mutex::new(BTreeMap::new())),
            #[cfg(test)]
            v8_point_stage1_hook: Mutex::new(None),
            #[cfg(test)]
            v8_point_stage3_hook: Mutex::new(None),
            #[cfg(test)]
            v8_point_stage3_error_hook: Mutex::new(None),
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_benchmark_publication_sample_every(&self, sample_every: u64) {
        self.publication.lock().async_counters = AsyncMvccPublicationCounters::default();
        self.publication_diagnostics.configure(sample_every);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn benchmark_async_publication_counters(&self) -> AsyncMvccPublicationCounters {
        self.publication.lock().async_counters
    }

    #[cfg(feature = "bench")]
    pub(crate) fn benchmark_publication_diagnostics(&self) -> MvccPublicationDiagnosticsSnapshot {
        let mut snapshot = self.publication_diagnostics.snapshot();
        snapshot.async_counters = self.benchmark_async_publication_counters();
        snapshot
    }

    #[allow(dead_code)]
    pub fn latest_commit_ts(&self) -> u64 {
        self.current_ts.load(Ordering::Acquire)
    }

    #[allow(dead_code)]
    pub fn update_commit_ts(&self, ts: u64) -> bool {
        let mut publication = self.publication.lock();
        // No live reservations: every commit admitted so far has published or
        // been retired, so a new high-water mark cannot skip one. This is
        // advisory: a reservation between its allocation and its count is not
        // visible here. No production caller races it - both callers run on an
        // engine with no concurrent writers (a freshly opened restore staging
        // engine) or in tests.
        if self.in_flight.load(Ordering::SeqCst) != 0 {
            return false;
        }
        self.current_ts.fetch_max(ts, Ordering::Release);
        self.next_commit_ts
            .fetch_max(ts.saturating_add(1), Ordering::Release);
        publication.next_to_publish = publication.next_to_publish.max(ts.saturating_add(1));
        publication.retired.retain(|retired| *retired > ts);
        self.publish_frontier(&publication);

        if publication.waiters > 0 {
            self.publication_condvar.notify_all();
        }

        true
    }

    /// Allocate the next commit timestamp.
    ///
    /// This is the hottest part of the write path: it runs once per operation,
    /// with `write_lock` held, so it allocates with a single atomic increment
    /// and checks the admission gate twice rather than serializing on the
    /// publication lock. See `commit_gate` for why the double check is what
    /// keeps the barrier's drain exact.
    pub(crate) fn reserve_commit_ts(&self) -> anyhow::Result<u64> {
        if self.commit_gate.load(Ordering::SeqCst) {
            return Err(self.commit_gate_error());
        }
        let next = self.next_commit_ts.fetch_add(1, Ordering::SeqCst);
        if next == u64::MAX || next == 0 {
            // Exhausted. Saturate so no further allocation can wrap into a low
            // timestamp - zero is only reachable through that wrap, since a
            // fresh instance allocates from one upwards - and take no
            // reservation for a commit that will never publish: a reservation
            // leaked here would leave every later barrier drain waiting.
            self.next_commit_ts.store(u64::MAX, Ordering::SeqCst);
            anyhow::bail!("commit timestamp exhausted");
        }
        // Counted before the second gate check, so a barrier that sees the gate
        // open below cannot also see zero in flight and drain past this commit.
        self.in_flight.fetch_add(1, Ordering::SeqCst);

        if self.commit_gate.load(Ordering::SeqCst) {
            // Admission closed, or the sequencer was poisoned, between the two
            // checks. Retire the allocation so the barrier's drain is not left
            // waiting for a timestamp this call will never publish.
            self.retire_commit_ts(next);
            return Err(self.commit_gate_error());
        }

        Ok(next)
    }

    pub(crate) fn reserve_commit_ts_batch(&self, count: usize) -> anyhow::Result<u64> {
        let count_u64 = u64::try_from(count)?;
        if count_u64 == 0 {
            return Ok(0);
        }
        if count_u64 == 1 {
            return self.reserve_commit_ts();
        }
        if self.commit_gate.load(Ordering::SeqCst) {
            return Err(self.commit_gate_error());
        }
        let base = loop {
            let current = self.next_commit_ts.load(Ordering::SeqCst);
            if current == 0 || current == u64::MAX || current.checked_add(count_u64).is_none() {
                self.next_commit_ts.store(u64::MAX, Ordering::SeqCst);
                anyhow::bail!("commit timestamp exhausted");
            }
            let next = current + count_u64;
            if self
                .next_commit_ts
                .compare_exchange_weak(current, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                break current;
            }
        };
        self.in_flight.fetch_add(count_u64, Ordering::SeqCst);
        if self.commit_gate.load(Ordering::SeqCst) {
            for offset in 0..count_u64 {
                self.retire_commit_ts(base + offset);
            }
            return Err(self.commit_gate_error());
        }
        Ok(base)
    }

    /// Republish the frontier where waiters can read it without the lock.
    fn publish_frontier(&self, publication: &PublicationState) {
        self.frontier
            .store(publication.next_to_publish, Ordering::Release);
    }

    /// Finish retiring an in-flight publication under `self.publication`.
    fn finish_publication_locked(&self, publication: &PublicationState) {
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        // The barrier still drains callers whose ready timestamps were made
        // visible by another publisher but whose calls have not yet finished.
        if publication.waiters > 0 && !publication.admission_open {
            self.publication_condvar.notify_all();
        }
    }

    /// Wait until `commit_ts` and every earlier commit have published or retired.
    ///
    /// Spin briefly on the mirrored frontier before parking. The caller has
    /// already registered its completed work, so a predecessor can publish it
    /// without another handoff to this thread. A missing predecessor cannot
    /// cause unbounded spinning; prefix advancement or poison wakes parked
    /// callers, which always recheck the predicate under the publication lock.
    fn await_publication(
        &self,
        commit_ts: u64,
        #[cfg(feature = "bench")] mut sample: Option<&mut MvccPublicationSampleBuilder>,
    ) -> anyhow::Result<PublicationWaitOutcome> {
        // Ready work can advance while this caller is parked. Under contention
        // or far behind a missing predecessor, leave CPU time for publishers
        // and WAL workers. Counts and distance are only scheduling hints; the
        // frontier and locked predicate still decide completion.
        let in_flight = self.in_flight.load(Ordering::Relaxed);
        let spin_limit = if in_flight > PUBLICATION_CONTENTION_THRESHOLD
            || (in_flight > PUBLICATION_DISTANCE_THRESHOLD
                && commit_ts.saturating_sub(self.frontier.load(Ordering::Acquire))
                    >= PUBLICATION_DISTANCE_THRESHOLD)
        {
            CONTENDED_PUBLICATION_SPIN_LIMIT
        } else {
            PUBLICATION_SPIN_LIMIT
        };
        #[cfg(feature = "bench")]
        if let Some(sample) = sample.as_deref_mut() {
            sample.observation.spin_limit = spin_limit;
        }
        for _spin_iteration in 0..spin_limit {
            if self.frontier.load(Ordering::Acquire) > commit_ts {
                #[cfg(feature = "bench")]
                if let Some(sample) = sample.as_deref_mut() {
                    sample.observation.spin_iterations = _spin_iteration + 1;
                    sample.observation.spin_exit = MvccPublicationSpinExit::FrontierAdvanced;
                }

                return Ok(PublicationWaitOutcome::SpinCompleted);
            }
            std::hint::spin_loop();
        }
        #[cfg(feature = "bench")]
        if let Some(sample) = sample.as_deref_mut() {
            sample.observation.spin_iterations = spin_limit;
            sample.observation.spin_exit = MvccPublicationSpinExit::BudgetExhausted;
        }
        #[cfg(feature = "bench")]
        let lock_wait_started = sample.as_ref().map(|_| std::time::Instant::now());
        #[cfg(feature = "bench")]
        let lock_wait_cpu_started = sample
            .as_ref()
            .map(|_| crate::wal::v8::digest::thread_cpu_time_ns());
        let (mut publication_lock_timer, mut publication) = crate::wal::mutex_diagnostics::lock(
            &*self.publication,
            crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
        );
        #[cfg(feature = "bench")]
        if let Some(sample) = sample.as_deref_mut() {
            sample.observation.publication_lock_acquisitions += 1;
            if let Some(started) = lock_wait_started {
                sample.observation.publication_lock_wait_wall_ns = sample
                    .observation
                    .publication_lock_wait_wall_ns
                    .saturating_add(duration_ns(started.elapsed()));
            }
            if let Some(started) = lock_wait_cpu_started {
                sample.observation.publication_lock_wait_cpu_ns = sample
                    .observation
                    .publication_lock_wait_cpu_ns
                    .saturating_add(
                        crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(started),
                    );
            }
        }
        let mut signal = None;
        while publication.next_to_publish <= commit_ts {
            if publication
                .poisoned_at
                .is_some_and(|poisoned| commit_ts >= poisoned)
            {
                publication.parked_publishers.remove(&commit_ts);
                anyhow::bail!("commit sequencer requires recovery after unknown WAL durability");
            }
            let signal = signal.get_or_insert_with(|| Arc::new(PublicationSignal::default()));
            publication
                .parked_publishers
                .entry(commit_ts)
                .or_insert_with(|| Arc::clone(signal));
            #[cfg(feature = "bench")]
            let frontier_before_wait = publication.next_to_publish;
            #[cfg(feature = "bench")]
            let condvar_wait_started = sample.as_ref().map(|_| std::time::Instant::now());
            #[cfg(feature = "bench")]
            let condvar_wait_cpu_started = sample
                .as_ref()
                .map(|_| crate::wal::v8::digest::thread_cpu_time_ns());
            #[cfg(feature = "bench")]
            if let Some(sample) = sample.as_deref_mut() {
                sample.observation.condvar_wait_calls += 1;
            }
            drop(publication);
            drop(publication_lock_timer);
            let _timed_out = signal.wait_timed_out();
            #[cfg(feature = "bench")]
            if let Some(sample) = sample.as_deref_mut() {
                if let Some(started) = condvar_wait_started {
                    sample.observation.condvar_wait_wall_ns = sample
                        .observation
                        .condvar_wait_wall_ns
                        .saturating_add(duration_ns(started.elapsed()));
                }
                if let Some(started) = condvar_wait_cpu_started {
                    sample.observation.condvar_wait_cpu_ns =
                        sample.observation.condvar_wait_cpu_ns.saturating_add(
                            crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(started),
                        );
                }
            }
            #[cfg(feature = "bench")]
            let lock_wait_started = sample.as_ref().map(|_| std::time::Instant::now());
            #[cfg(feature = "bench")]
            let lock_wait_cpu_started = sample
                .as_ref()
                .map(|_| crate::wal::v8::digest::thread_cpu_time_ns());
            let (timer, guard) = crate::wal::mutex_diagnostics::lock(
                &*self.publication,
                crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
            );
            publication_lock_timer = timer;
            publication = guard;
            #[cfg(feature = "bench")]
            if let Some(sample) = sample.as_deref_mut() {
                sample.observation.publication_lock_acquisitions += 1;
                if let Some(started) = lock_wait_started {
                    sample.observation.publication_lock_wait_wall_ns = sample
                        .observation
                        .publication_lock_wait_wall_ns
                        .saturating_add(duration_ns(started.elapsed()));
                }
                if let Some(started) = lock_wait_cpu_started {
                    sample.observation.publication_lock_wait_cpu_ns = sample
                        .observation
                        .publication_lock_wait_cpu_ns
                        .saturating_add(
                            crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(started),
                        );
                }
                sample.observation.condvar_returns += 1;
                sample.observation.condvar_timeout_returns += u64::from(_timed_out);
                if publication.next_to_publish > frontier_before_wait {
                    sample.observation.condvar_frontier_advanced_returns += 1;
                }
            }
        }
        publication.parked_publishers.remove(&commit_ts);
        self.finish_publication_locked(&publication);

        Ok(PublicationWaitOutcome::RetiredUnderLock)
    }

    /// The error a writer deserves when the gate is closed. Read under the
    /// publication lock so the message names the state that actually closed it.
    fn commit_gate_error(&self) -> anyhow::Error {
        let publication = self.publication.lock();

        if publication.poisoned_at.is_some() {
            anyhow::anyhow!("commit sequencer requires recovery after unknown WAL durability")
        } else {
            anyhow::anyhow!("commit admission is stopped at a PITR barrier")
        }
    }

    fn recorded_at_to_fast_ns(recorded_at: crate::pitr::RecordedAt) -> Option<u64> {
        let secs = u64::try_from(recorded_at.secs).ok()?;
        let ns = secs
            .checked_mul(1_000_000_000)?
            .checked_add(u64::from(recorded_at.nanos))?;
        // Encode as `ns + 1` so `0` remains uninitialized, `1` represents
        // `UNIX_EPOCH` (`0 ns`) on the fast path, and `u64::MAX` remains the
        // mutex fallback sentinel.
        let encoded = ns.checked_add(1)?;
        (encoded < u64::MAX).then_some(encoded)
    }

    fn fast_ns_to_recorded_at(encoded: u64) -> crate::pitr::RecordedAt {
        let ns = encoded
            .checked_sub(1)
            .expect("encoded fast ns must be non-zero");
        crate::pitr::RecordedAt {
            secs: i64::try_from(ns / 1_000_000_000).expect("fast ns secs fit in i64"),
            nanos: (ns % 1_000_000_000) as u32,
        }
    }

    #[allow(dead_code)]
    pub(crate) fn next_pitr_recorded_at(
        &self,
        now: std::time::SystemTime,
    ) -> anyhow::Result<crate::pitr::RecordedAt> {
        let sampled = crate::pitr::RecordedAt::from_system_time(now)?;
        self.next_pitr_recorded_at_sampled(sampled)
    }

    #[allow(dead_code)]
    pub(crate) fn next_pitr_recorded_at_sampled(
        &self,
        sampled: crate::pitr::RecordedAt,
    ) -> anyhow::Result<crate::pitr::RecordedAt> {
        #[cfg(test)]
        if self
            .fail_next_pitr_recorded_at
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            anyhow::bail!("injected pitr recorded_at failure");
        }
        if let Some(ns) = Self::recorded_at_to_fast_ns(sampled) {
            let current = self.recorded_at_high_water_ns.load(Ordering::Acquire);
            if current != u64::MAX {
                if ns <= current {
                    return Ok(Self::fast_ns_to_recorded_at(current));
                }
                let prev = self
                    .recorded_at_high_water_ns
                    .fetch_max(ns, Ordering::AcqRel);
                if prev != u64::MAX {
                    return Ok(Self::fast_ns_to_recorded_at(prev.max(ns)));
                }
            }
        }
        let mut high_water = self.recorded_at_high_water.lock();
        let prev_ns = self
            .recorded_at_high_water_ns
            .swap(u64::MAX, Ordering::AcqRel);
        if prev_ns != 0 && prev_ns != u64::MAX {
            let prev_recorded = Self::fast_ns_to_recorded_at(prev_ns);
            *high_water = Some(high_water.map_or(prev_recorded, |p| p.max(prev_recorded)));
        }
        let recorded_at = high_water.map_or(sampled, |previous| previous.max(sampled));
        *high_water = Some(recorded_at);

        Ok(recorded_at)
    }

    pub(crate) fn seed_pitr_recorded_at(&self, recorded_at: Option<crate::pitr::RecordedAt>) {
        let Some(recorded_at) = recorded_at else {
            return;
        };
        if let Some(ns) = Self::recorded_at_to_fast_ns(recorded_at) {
            let current = self.recorded_at_high_water_ns.load(Ordering::Acquire);
            if current != u64::MAX {
                if ns <= current {
                    return;
                }
                let prev = self
                    .recorded_at_high_water_ns
                    .fetch_max(ns, Ordering::AcqRel);
                if prev != u64::MAX {
                    return;
                }
            }
        }
        let mut high_water = self.recorded_at_high_water.lock();
        let prev_ns = self
            .recorded_at_high_water_ns
            .swap(u64::MAX, Ordering::AcqRel);
        if prev_ns != 0 && prev_ns != u64::MAX {
            let prev_recorded = Self::fast_ns_to_recorded_at(prev_ns);
            *high_water = Some(high_water.map_or(prev_recorded, |p| p.max(prev_recorded)));
        }
        *high_water = Some(high_water.map_or(recorded_at, |previous| previous.max(recorded_at)));
    }

    /// Advance visibility only across completed work, never across a missing
    /// timestamp or the poison boundary. Retired timestamps carry no data.
    fn advance_ready_publications(&self, publication: &mut PublicationState) -> PublicationWakeups {
        let previous_frontier = self.frontier.load(Ordering::Relaxed);
        let mut published = None;
        loop {
            let next = publication.next_to_publish;
            if publication.poisoned_at.is_some_and(|poison| next >= poison) {
                break;
            }
            if publication.retired.remove(&next) {
                publication.next_to_publish = next.saturating_add(1);
            } else if publication.ready.remove(&next) {
                published = Some(next);
                publication.next_to_publish = next.saturating_add(1);
            } else {
                break;
            }
        }
        if let Some(timestamp) = published {
            self.current_ts.store(timestamp, Ordering::Release);
        }
        self.publish_frontier(publication);
        let mut wake_threads = PublicationWakeups::none();
        if publication.next_to_publish != previous_frontier {
            while publication
                .parked_publishers
                .first_key_value()
                .is_some_and(|(&ts, _)| ts < publication.next_to_publish)
            {
                if let Some((_, thread)) = publication.parked_publishers.pop_first() {
                    wake_threads.push(thread);
                }
            }
            while publication
                .parked_async_publishers
                .first_key_value()
                .is_some_and(|(&ts, _)| ts < publication.next_to_publish)
            {
                if let Some((_, waker)) = publication.parked_async_publishers.pop_first() {
                    wake_threads.push_async(waker);
                }
            }
            if publication.waiters > 0 {
                self.publication_condvar.notify_all();
            }
        }
        wake_threads
    }

    fn guard_versioned_commit_unwind(
        &self,
        memtable: &MemTable,
        commit_ts: u64,
    ) -> VersionedCommitUnwindGuard<'_> {
        VersionedCommitUnwindGuard {
            extent_pending: false,
            mvcc: self,
            commit_ts,
            enabled: memtable.uses_v7_wal() || memtable.uses_v8_wal(),
        }
    }

    fn finish_v7_frame_job(
        &self,
        memtable: &MemTable,
        commit_ts: u64,
        frame_job: crate::wal::WalV7FrameJob,
    ) -> anyhow::Result<()> {
        if let Err(error) = frame_job.finish() {
            self.record_wal_append_failure(memtable, commit_ts);
            return Err(error);
        }

        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn in_flight_count_for_test(&self) -> u64 {
        self.in_flight.load(Ordering::SeqCst)
    }

    fn finish_v8_frame_job(
        &self,
        memtable: &MemTable,
        commit_ts: u64,
        frame_job: crate::wal::v8::leader::WalV8FrameJob<'_>,
        cpu_attribution_sampled: bool,
    ) -> anyhow::Result<Option<crate::wal::v8::leader::WalV8ProducerCpuPhases>> {
        #[cfg(test)]
        {
            let hook = self.v8_point_stage3_error_hook.lock().clone();
            if let Some(err_msg) = hook.and_then(|hook| hook(commit_ts)) {
                self.record_wal_append_failure(memtable, commit_ts);
                drop(frame_job);
                return Err(anyhow::anyhow!(err_msg));
            }
        }
        match memtable.finish_v8_frame_job(frame_job, cpu_attribution_sampled) {
            Ok(phases) => Ok(phases),
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                Err(error)
            }
        }
    }

    fn finish_versioned_frame_job(
        &self,
        memtable: &MemTable,
        commit_ts: u64,
        frame_job: VersionedWalFrameJob<'_>,
    ) -> anyhow::Result<()> {
        match frame_job {
            VersionedWalFrameJob::V7(job) => self.finish_v7_frame_job(memtable, commit_ts, *job),
            VersionedWalFrameJob::V8(job) => {
                self.finish_v8_frame_job(memtable, commit_ts, *job, false)?;
                Ok(())
            }
        }
    }

    /// A versioned producer failure after admission can leave a recoverable batch,
    /// just like a failed ticket barrier; only a pre-admission rejection can
    /// retire a data-free gap.
    fn record_wal_append_failure(&self, memtable: &MemTable, commit_ts: u64) {
        if memtable.versioned_wal_requires_recovery() {
            self.poison_commit_ts(commit_ts);
        } else {
            self.retire_commit_ts(commit_ts);
        }
    }

    /// Record the PITR timestamp for an admitted commit, retiring the commit if
    /// timestamp conversion fails before any WAL append has been attempted.
    fn pitr_recorded_at_for_commit(
        &self,
        commit_ts: u64,
    ) -> anyhow::Result<crate::pitr::RecordedAt> {
        match self.next_pitr_recorded_at(std::time::SystemTime::now()) {
            Ok(recorded_at) => Ok(recorded_at),
            Err(error) => {
                self.retire_commit_ts(commit_ts);
                Err(error)
            }
        }
    }

    pub(crate) fn retire_commit_ts(&self, commit_ts: u64) {
        let mut publication = self.publication.lock();
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        if publication
            .poisoned_at
            .is_some_and(|poison| commit_ts >= poison)
            || commit_ts < publication.next_to_publish
        {
            return;
        }
        publication.retired.insert(commit_ts);
        let wake_threads = self.advance_ready_publications(&mut publication);
        drop(publication);
        wake_threads.notify_all();
    }

    fn poison_publication_locked(
        &self,
        publication: &mut PublicationState,
        commit_ts: u64,
    ) -> PublicationWakeups {
        let poisoned = publication
            .poisoned_at
            .map_or(commit_ts, |existing| existing.min(commit_ts));
        publication.poisoned_at = Some(poisoned);
        // Writes must fail closed from here on, including the ones that would
        // otherwise take the lock-free reservation path.
        self.commit_gate.store(true, Ordering::SeqCst);
        let mut wake_threads = PublicationWakeups::none();
        while publication
            .parked_publishers
            .last_key_value()
            .is_some_and(|(&ts, _)| ts >= poisoned)
        {
            if let Some((_, thread)) = publication.parked_publishers.pop_last() {
                wake_threads.push(thread);
            }
        }
        while publication
            .parked_async_publishers
            .last_key_value()
            .is_some_and(|(&ts, _)| ts >= poisoned)
        {
            if let Some((_, waker)) = publication.parked_async_publishers.pop_last() {
                wake_threads.push_async(waker);
            }
        }
        self.publication_condvar.notify_all();
        wake_threads
    }

    pub(crate) fn poison_commit_ts(&self, commit_ts: u64) {
        let mut publication = self.publication.lock();
        let wake_threads = self.poison_publication_locked(&mut publication, commit_ts);
        drop(publication);
        wake_threads.notify_all();
    }

    pub(crate) fn publish_commit_ts_async(&self, commit_ts: u64) -> PublishCommitTsFuture<'_> {
        PublishCommitTsFuture {
            mvcc: self,
            commit_ts,
            registered: false,
            completed: false,
        }
    }

    /// Cancellation can race a predecessor making this ready commit visible.
    /// Preserve that prefix and retire only the caller's remaining reservation.
    /// Otherwise its admitted WAL outcome is unknown and requires recovery.
    pub(crate) fn cancel_admitted_commit(&self, commit_ts: u64) {
        let mut publication = self.publication.lock();
        let wake_threads = if commit_ts < publication.next_to_publish {
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            self.publication_condvar.notify_all();
            PublicationWakeups::none()
        } else {
            self.poison_publication_locked(&mut publication, commit_ts)
        };
        drop(publication);
        wake_threads.notify_all();
    }

    pub(crate) fn ensure_publication_healthy(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.publication.lock().poisoned_at.is_none(),
            "commit sequencer requires recovery after unknown WAL durability"
        );

        Ok(())
    }

    pub(crate) fn publish_commit_ts(&self, commit_ts: u64) -> anyhow::Result<()> {
        #[cfg(feature = "bench")]
        if let Some(mut sample) = self
            .publication_diagnostics
            .start_sample(commit_ts, || self.frontier.load(Ordering::Acquire))
        {
            let result = self.publish_commit_ts_impl(commit_ts, Some(&mut sample));
            self.publication_diagnostics.record(sample.finish());

            return result;
        }

        #[cfg(feature = "bench")]
        return self.publish_commit_ts_impl(commit_ts, None);

        #[cfg(not(feature = "bench"))]
        self.publish_commit_ts_impl(commit_ts)
    }

    fn publish_commit_ts_impl(
        &self,
        commit_ts: u64,
        #[cfg(feature = "bench")] mut sample: Option<&mut MvccPublicationSampleBuilder>,
    ) -> anyhow::Result<()> {
        let mut reacquired_publication_lock_timer = None;
        #[cfg(feature = "bench")]
        let lock_wait_started = sample.as_ref().map(|_| std::time::Instant::now());
        #[cfg(feature = "bench")]
        let lock_wait_cpu_started = sample
            .as_ref()
            .map(|_| crate::wal::v8::digest::thread_cpu_time_ns());
        let (publication_lock_timer, mut publication) = crate::wal::mutex_diagnostics::lock(
            &*self.publication,
            crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
        );
        #[cfg(feature = "bench")]
        if let Some(sample) = sample.as_deref_mut() {
            sample.observation.publication_lock_acquisitions += 1;
            if let Some(started) = lock_wait_started {
                sample.observation.publication_lock_wait_wall_ns = sample
                    .observation
                    .publication_lock_wait_wall_ns
                    .saturating_add(duration_ns(started.elapsed()));
            }
            if let Some(started) = lock_wait_cpu_started {
                sample.observation.publication_lock_wait_cpu_ns = sample
                    .observation
                    .publication_lock_wait_cpu_ns
                    .saturating_add(
                        crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(started),
                    );
            }
            sample.observation.next_to_publish_at_decision = publication.next_to_publish;
            sample.observation.distance_at_decision =
                timestamp_distance(commit_ts, publication.next_to_publish);
        }
        if publication
            .poisoned_at
            .is_some_and(|poisoned| commit_ts >= poisoned)
        {
            #[cfg(feature = "bench")]
            if let Some(sample) = sample.as_deref_mut() {
                sample.observation.path = MvccPublicationPath::Poisoned;
            }

            // Failed reservations remain in flight until recovery.
            anyhow::bail!("commit sequencer requires recovery after unknown WAL durability");
        }
        if commit_ts < publication.next_to_publish {
            #[cfg(feature = "bench")]
            if let Some(sample) = sample.as_deref_mut() {
                sample.observation.path = MvccPublicationPath::AlreadyPublished;
            }
            self.in_flight.fetch_sub(1, Ordering::SeqCst);

            return Ok(());
        }
        #[cfg(feature = "bench")]
        if let Some(sample) = sample.as_deref_mut() {
            sample.observation.path = if commit_ts == publication.next_to_publish {
                MvccPublicationPath::InOrder
            } else {
                MvccPublicationPath::OutOfOrder
            };
        }
        #[cfg(feature = "bench")]
        let frontier_before_advance = publication.next_to_publish;
        if commit_ts == publication.next_to_publish {
            // Preserve the allocation-free in-order path.
            self.current_ts.store(commit_ts, Ordering::Release);
            publication.next_to_publish = commit_ts.saturating_add(1);
        } else {
            // Memtable publication is complete. An earlier publisher may now
            // advance this timestamp without waiting for this thread to run.
            let inserted = publication.ready.insert(commit_ts);
            debug_assert!(inserted, "commit publication is registered once");
        }
        let wake_threads = self.advance_ready_publications(&mut publication);
        #[cfg(feature = "bench")]
        if let Some(sample) = sample.as_deref_mut() {
            sample.observation.frontier_timestamps_advanced = publication
                .next_to_publish
                .saturating_sub(frontier_before_advance);
        }
        if publication.next_to_publish <= commit_ts {
            #[cfg(feature = "bench")]
            if let Some(sample) = sample.as_deref_mut() {
                sample.observation.waited_for_predecessor = true;
            }
            drop(publication);
            drop(publication_lock_timer);
            wake_threads.notify_all();
            #[cfg(feature = "bench")]
            let outcome = self.await_publication(commit_ts, sample.as_deref_mut())?;
            #[cfg(not(feature = "bench"))]
            let outcome = self.await_publication(commit_ts)?;
            if outcome == PublicationWaitOutcome::RetiredUnderLock {
                return Ok(());
            }
            #[cfg(feature = "bench")]
            let lock_wait_started = sample.as_ref().map(|_| std::time::Instant::now());
            #[cfg(feature = "bench")]
            let lock_wait_cpu_started = sample
                .as_ref()
                .map(|_| crate::wal::v8::digest::thread_cpu_time_ns());
            let (timer, guard) = crate::wal::mutex_diagnostics::lock(
                &*self.publication,
                crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
            );
            reacquired_publication_lock_timer = Some(timer);
            publication = guard;
            #[cfg(feature = "bench")]
            if let Some(sample) = sample {
                sample.observation.publication_lock_acquisitions += 1;
                if let Some(started) = lock_wait_started {
                    sample.observation.publication_lock_wait_wall_ns = sample
                        .observation
                        .publication_lock_wait_wall_ns
                        .saturating_add(duration_ns(started.elapsed()));
                }
                if let Some(started) = lock_wait_cpu_started {
                    sample.observation.publication_lock_wait_cpu_ns = sample
                        .observation
                        .publication_lock_wait_cpu_ns
                        .saturating_add(
                            crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(started),
                        );
                }
            }
            self.finish_publication_locked(&publication);
            drop(publication);
            drop(reacquired_publication_lock_timer);

            return Ok(());
        }
        self.finish_publication_locked(&publication);
        drop(publication);
        drop(reacquired_publication_lock_timer);
        wake_threads.notify_all();

        Ok(())
    }

    /// All ts (strictly) below this ts can be garbage collected.
    /// Acquires the write lock on `reader_lock` to ensure no reader is
    /// mid-registration (between reading `current_ts` and calling `add_reader`),
    /// which could cause premature GC of versions still in use.
    pub fn watermark(&self) -> u64 {
        let _guard = self.reader_lock.write();

        self.watermark
            .watermark()
            .unwrap_or(self.current_ts.load(Ordering::Acquire))
    }

    /// Physical deletion by compaction filters is only safe when no active
    /// readers remain. Readers reload the current LSM state on each access, so
    /// even readers with read_ts > cutoff_ts could observe disappearing keys if
    /// deletion were published while they are active. This check is
    /// intentionally stronger than `watermark > cutoff_ts` — it requires zero
    /// active readers regardless of their read timestamp.
    /// Acquires the write lock to ensure no reader is mid-registration.
    pub(crate) fn can_publish_filter_deletion(&self) -> bool {
        let _guard = self.reader_lock.write();

        self.watermark.watermark().is_none()
    }

    /// Acquire an exclusive reader-registration barrier for publishing a
    /// physical-deletion state transition.
    ///
    /// Returns `Some(guard)` only when there are currently no active readers.
    /// Holding the returned guard prevents new readers from registering until
    /// the caller finishes publishing the new state and reclaiming old files.
    pub(crate) fn begin_filter_deletion_barrier(
        &self,
    ) -> Option<parking_lot::lock_api::RwLockWriteGuard<'_, parking_lot::RawRwLock, ()>> {
        let guard = self.reader_lock.write();

        if self.watermark.watermark().is_none() {
            Some(guard)
        } else {
            drop(guard);
            None
        }
    }

    /// Write to WAL only (no skiplist insert). Returns `(commit_ts, encoded_key,
    /// prefixed_value, wal_ticket)`. The caller must subsequently call
    /// [`MemTable::commit_wal_ticket`] then [`MemTable::publish_raw_batch`] to
    /// make the data visible to readers.
    ///
    /// This ensures data is not visible until the WAL sync succeeds.
    #[cfg(any(test, not(feature = "bench")))]
    #[allow(dead_code)]
    pub fn write_wal_only(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
    ) -> Result<WalPublish, anyhow::Error> {
        self.write_wal_only_inner(user_key, value, memtable, None)
    }

    pub(crate) fn write_wal_only_with_guard(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<WalPublish, anyhow::Error> {
        self.write_wal_only_inner(user_key, value, memtable, guard)
    }

    fn write_wal_only_inner(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<WalPublish, anyhow::Error> {
        anyhow::ensure!(
            !(value.len() == 1 && value[0] == crate::vlog::KvKind::Tombstone as u8),
            "value must not be the tombstone marker byte (0x02)"
        );
        if memtable.uses_v8_wal() && memtable.uses_parallel_wal() {
            return self.write_v8_parallel_wal_only(user_key, value, memtable, guard);
        }
        if memtable.uses_v7_wal() && memtable.uses_parallel_wal() {
            return self.write_v7_parallel_wal_only(user_key, value, memtable);
        }
        let _write_lock_guard = self.write_lock.lock();
        let commit_ts = self.reserve_commit_ts()?;
        #[cfg(feature = "bench")]
        memtable
            .write_profile()
            .record_commit_order_timestamp_reserved(commit_ts);
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let encoded_key = encode_internal_key(user_key, commit_ts);
        let mut prefixed = Vec::with_capacity(1 + value.len());
        prefixed.push(crate::vlog::KvKind::Inline as u8);
        prefixed.extend_from_slice(value);
        let ticket = match if memtable.uses_pitr_batch_wal() {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            memtable.write_pitr_wal_batch_only(
                &crate::pitr::WalBatch {
                    commit_ts,
                    recorded_at,
                    entries: vec![crate::pitr::WalEntry::Put {
                        key: user_key.to_vec(),
                        value: prefixed.clone(),
                    }],
                },
                crate::pitr::LIVE_WAL_V5_LIMITS,
            )
        } else {
            memtable.write_wal_batch_only(&[(
                crate::key::KeySlice::from_slice(&encoded_key),
                prefixed.as_slice(),
            )])
        } {
            Ok(ticket) => ticket,
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                return Err(error);
            }
        };
        #[cfg(feature = "bench")]
        if let Some(ticket) = ticket {
            memtable
                .write_profile()
                .record_commit_order_ticket_admitted(commit_ts, ticket);
        }
        // Do NOT advance current_ts here — readers would see the timestamp
        // before the data is published to the skiplist. The caller must
        // advance current_ts after commit_wal_ticket + publish_raw_batch succeed.

        Ok((commit_ts, encoded_key, prefixed, ticket))
    }

    fn prepare_v8_point_put<'a>(
        &self,
        user_key: &'a [u8],
        prefixed: &'a [u8],
        memtable: &MemTable,
        #[cfg(feature = "bench")] cpu_attribution: &mut Option<
            crate::mem_table::WalCpuAttributionSample<'_>,
        >,
    ) -> Result<PreparedV8PointPut<'a>, anyhow::Error> {
        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let prepared_result = memtable.prepare_v8_pitr_wal_point_put(
            user_key,
            prefixed,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        );
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.preflight_wall_ns = wall_ns;
            sample.observation.preflight_cpu_ns = cpu_ns;
        }
        let prepared = prepared_result?;

        let mut point_scratch = crate::wal::v8::leader::WalV8PointAdmissionScratch::new(prepared);
        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let point_buffer_preallocated =
            memtable.try_preallocate_prepared_v8_point_buffer_only(&mut point_scratch);
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.point_buffer_preallocation_wall_ns = wall_ns;
            sample.observation.point_buffer_preallocation_cpu_ns = cpu_ns;
        }
        #[cfg(test)]
        {
            let hook = self.v8_point_stage1_hook.lock().clone();
            if let Some(hook) = hook {
                hook();
            }
        }

        Ok(PreparedV8PointPut {
            point_scratch,
            point_buffer_preallocated,
        })
    }

    #[cfg(feature = "bench")]
    fn seq_diag_outer_only_enabled() -> bool {
        #[cfg(test)]
        if let Some(enabled) = SEQ_DIAG_OUTER_ONLY_TEST_OVERRIDE.with(std::cell::Cell::get) {
            return enabled;
        }
        static OUTER_ONLY: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *OUTER_ONLY.get_or_init(|| {
            matches!(
                std::env::var("TOYKV_BENCH_V8_SEQ_DIAG_OUTER_ONLY").as_deref(),
                Ok("1" | "true")
            )
        })
    }

    fn admit_v8_point_put<'mvcc, 'mem>(
        &'mvcc self,
        prepared: PreparedV8PointPut<'mem>,
        memtable: &'mem MemTable,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
        #[cfg(feature = "bench")] cpu_attribution: &mut Option<
            crate::mem_table::WalCpuAttributionSample<'_>,
        >,
    ) -> Result<AdmittedV8PointPut<'mvcc, 'mem>, anyhow::Error> {
        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let write_lock_guard = self.write_lock.lock();
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.sequencer_wait_wall_ns = wall_ns;
            sample.observation.sequencer_wait_cpu_ns = cpu_ns;
        }
        let result = self.admit_v8_point_put_locked(
            prepared,
            memtable,
            guard,
            #[cfg(feature = "bench")]
            cpu_attribution,
        );
        drop(write_lock_guard);
        result
    }

    fn admit_v8_point_put_locked<'mvcc, 'mem>(
        &'mvcc self,
        prepared: PreparedV8PointPut<'mem>,
        memtable: &'mem MemTable,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
        #[cfg(feature = "bench")] cpu_attribution: &mut Option<
            crate::mem_table::WalCpuAttributionSample<'_>,
        >,
    ) -> Result<AdmittedV8PointPut<'mvcc, 'mem>, anyhow::Error> {
        let PreparedV8PointPut {
            point_scratch,
            point_buffer_preallocated,
        } = prepared;

        #[cfg(feature = "bench")]
        let outer_only = Self::seq_diag_outer_only_enabled();
        #[cfg(feature = "bench")]
        let hold_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());

        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(!outer_only && cpu_attribution.is_some());
        #[cfg(feature = "bench")]
        let reserve_ts_timer = WalCpuPhaseTimer::start(!outer_only && cpu_attribution.is_some());
        let commit_ts = self.reserve_commit_ts()?;
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            sample.observation.commit_ts = Some(commit_ts);
            if !outer_only {
                let (wall_ns, cpu_ns) = reserve_ts_timer.finish();
                sample.observation.commit_setup_reserve_ts_wall_ns = wall_ns;
                sample.observation.commit_setup_reserve_ts_cpu_ns = cpu_ns;
            }
        }
        #[cfg(feature = "bench")]
        memtable
            .write_profile()
            .record_commit_order_timestamp_reserved(commit_ts);
        let unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        #[cfg(feature = "bench")]
        let recorded_at_timer = WalCpuPhaseTimer::start(!outer_only && cpu_attribution.is_some());
        let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
        #[cfg(feature = "bench")]
        if !outer_only && let Some(sample) = cpu_attribution.as_mut() {
            let (ra_wall_ns, ra_cpu_ns) = recorded_at_timer.finish();
            sample.observation.commit_setup_recorded_at_wall_ns = ra_wall_ns;
            sample.observation.commit_setup_recorded_at_cpu_ns = ra_cpu_ns;
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.commit_setup_wall_ns = wall_ns;
            sample.observation.commit_setup_cpu_ns = cpu_ns;
        }

        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(!outer_only && cpu_attribution.is_some());
        #[cfg(feature = "bench")]
        let substage_scope = if !outer_only && cpu_attribution.is_some() {
            Some(crate::mem_table::AdmissionSubstageScope::enter())
        } else {
            None
        };
        let admission_result = if point_scratch.has_prepared_resources()
            || point_buffer_preallocated
            || point_scratch.has_async_credit()
        {
            memtable.admit_prepared_v8_point_pitr_wal_batch_only_with_guard(
                point_scratch,
                commit_ts,
                recorded_at,
                guard,
            )
        } else {
            let prepared = point_scratch.into_prepared();
            memtable.admit_prepared_v8_pitr_wal_batch_only_with_guard(
                prepared,
                commit_ts,
                recorded_at,
                guard,
            )
        };
        #[cfg(feature = "bench")]
        if !outer_only && let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.admission_wall_ns = wall_ns;
            sample.observation.admission_cpu_ns = cpu_ns;
            if let Some(scope) = substage_scope {
                let sub = scope.finish();
                sample.observation.admit_reserve_resources_wall_ns = sub.reserve_resources_wall_ns;
                sample.observation.admit_reserve_resources_cpu_ns = sub.reserve_resources_cpu_ns;
                sample.observation.admit_data_buffer_acquire_wall_ns =
                    sub.data_buffer_acquire_wall_ns;
                sample.observation.admit_data_buffer_acquire_cpu_ns =
                    sub.data_buffer_acquire_cpu_ns;
                sample
                    .observation
                    .admit_coordinator_enter_and_alloc_lock_wall_ns =
                    sub.coordinator_enter_and_alloc_lock_wall_ns;
                sample
                    .observation
                    .admit_coordinator_enter_and_alloc_lock_cpu_ns =
                    sub.coordinator_enter_and_alloc_lock_cpu_ns;
                sample.observation.admit_deferred_alloc_wall_ns = sub.deferred_alloc_wall_ns;
                sample.observation.admit_deferred_alloc_cpu_ns = sub.deferred_alloc_cpu_ns;
                sample.observation.admit_register_callback_wall_ns = sub.register_callback_wall_ns;
                sample.observation.admit_register_callback_cpu_ns = sub.register_callback_cpu_ns;
                sample.observation.admit_ticket_publish_and_signal_wall_ns =
                    sub.ticket_publish_and_signal_wall_ns;
                sample.observation.admit_ticket_publish_and_signal_cpu_ns =
                    sub.ticket_publish_and_signal_cpu_ns;
                sample.observation.admit_state_drop_wall_ns = sub.state_drop_wall_ns;
                sample.observation.admit_state_drop_cpu_ns = sub.state_drop_cpu_ns;
                sample.observation.admit_ticket_resources_wall_ns = sub.ticket_resources_wall_ns;
                sample.observation.admit_ticket_resources_cpu_ns = sub.ticket_resources_cpu_ns;
                sample.observation.admit_frame_job_construct_wall_ns =
                    sub.frame_job_construct_wall_ns;
                sample.observation.admit_frame_job_construct_cpu_ns =
                    sub.frame_job_construct_cpu_ns;
                sample.observation.admit_wal_finish_wall_ns = sub.wal_finish_wall_ns;
                sample.observation.admit_wal_finish_cpu_ns = sub.wal_finish_cpu_ns;
            }
        }
        let (ticket, frame_job) = match admission_result {
            Ok((ticket, frame_job)) => (ticket, frame_job),
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                return Err(error);
            }
        };
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            sample.observation.ticket = ticket;
        }
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = hold_timer.finish();
            sample.observation.sequencer_hold_wall_ns = wall_ns;
            sample.observation.sequencer_hold_cpu_ns = cpu_ns;
        }

        Ok(AdmittedV8PointPut {
            commit_ts,
            ticket,
            frame_job,
            _unwind_guard: unwind_guard,
        })
    }

    fn finish_v8_point_put_submission(
        &self,
        user_key: &[u8],
        admitted: AdmittedV8PointPut<'_, '_>,
        memtable: &MemTable,
        #[cfg(feature = "bench")] cpu_attribution: &mut Option<
            crate::mem_table::WalCpuAttributionSample<'_>,
        >,
    ) -> Result<(u64, Vec<u8>, Option<u64>), anyhow::Error> {
        let AdmittedV8PointPut {
            commit_ts,
            ticket,
            frame_job,
            _unwind_guard,
        } = admitted;
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            if sample.observation.commit_ts.is_none() {
                sample.observation.admitted_by_combiner_delegate = true;
            }
            sample.observation.commit_ts = Some(commit_ts);
            sample.observation.ticket = ticket;
        }
        #[cfg(test)]
        {
            let hook = self.v8_point_stage3_hook.lock().clone();
            if let Some(hook) = hook {
                hook(commit_ts);
            }
        }
        let encoded_key = encode_internal_key(user_key, commit_ts);
        if let Some(frame_job) = frame_job {
            #[cfg(feature = "bench")]
            let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
            #[cfg(feature = "bench")]
            let finish_result =
                self.finish_v8_frame_job(memtable, commit_ts, frame_job, cpu_attribution.is_some());
            #[cfg(not(feature = "bench"))]
            let finish_result = self.finish_v8_frame_job(memtable, commit_ts, frame_job, false);
            #[cfg(feature = "bench")]
            if let Some(sample) = cpu_attribution.as_mut() {
                let (wall_ns, cpu_ns) = phase_timer.finish();
                sample.observation.frame_finish_wall_ns = wall_ns;
                sample.observation.frame_finish_cpu_ns = cpu_ns;
            }
            #[cfg(feature = "bench")]
            let phases = finish_result?;
            #[cfg(not(feature = "bench"))]
            let _ = finish_result?;
            #[cfg(feature = "bench")]
            if let (Some(sample), Some(phases)) = (cpu_attribution.as_mut(), phases) {
                sample.observation.v8_logical_encode_wall_ns = phases.logical_encode_wall_ns;
                sample.observation.v8_logical_encode_cpu_ns = phases.logical_encode_cpu_ns;
                sample.observation.v8_digest_ready_wall_ns = phases.digest_ready_wall_ns;
                sample.observation.v8_digest_ready_cpu_ns = phases.digest_ready_cpu_ns;
                sample.observation.v8_frame_encode_wall_ns = phases.frame_encode_wall_ns;
                sample.observation.v8_frame_encode_cpu_ns = phases.frame_encode_cpu_ns;
                sample.observation.v8_frames_ready_submit_wall_ns =
                    phases.frames_ready_submit_wall_ns;
                sample.observation.v8_frames_ready_submit_cpu_ns =
                    phases.frames_ready_submit_cpu_ns;
            }
        }

        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            sample.mark_completed();
        }

        Ok((commit_ts, encoded_key, ticket))
    }

    #[cfg(test)]
    pub(crate) fn v8_direct_tokio_sequencer_state(&self) -> (bool, usize) {
        let q = self.v8_direct_tokio_sequencer.queue.lock();
        (q.active, q.waiters.len())
    }

    #[cfg(test)]
    pub(crate) fn v8_direct_tokio_sequencer_max_batch_size(&self) -> usize {
        self.v8_direct_tokio_sequencer
            .max_batch_size
            .load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn set_v8_direct_tokio_before_follower_await(
        &self,
        rx: tokio::sync::oneshot::Receiver<()>,
    ) {
        *self.v8_direct_tokio_sequencer.before_follower_await.lock() = Some(rx);
    }

    #[cfg(test)]
    pub(crate) fn set_v8_direct_tokio_after_leader_drain(
        &self,
        tx: tokio::sync::oneshot::Sender<()>,
    ) {
        *self.v8_direct_tokio_sequencer.after_leader_drain.lock() = Some(tx);
    }

    #[cfg(test)]
    pub(crate) fn set_fail_next_pitr_recorded_at(&self, count: usize) {
        self.fail_next_pitr_recorded_at
            .store(count, Ordering::SeqCst);
    }

    pub(crate) fn build_deferred_point_publish(
        encoded_key: Vec<u8>,
        prefixed: Vec<u8>,
        shared_publish_bytes: bool,
    ) -> DeferredBatchPublish {
        Self::build_deferred_point_publish_bytes(
            encoded_key,
            bytes::Bytes::from(prefixed),
            shared_publish_bytes,
        )
    }

    pub(crate) fn build_deferred_point_publish_bytes(
        encoded_key: Vec<u8>,
        prefixed: bytes::Bytes,
        shared_publish_bytes: bool,
    ) -> DeferredBatchPublish {
        let entry = (bytes::Bytes::from(encoded_key), prefixed);
        if shared_publish_bytes {
            DeferredBatchPublish::from_entries_without_refs(vec![entry])
        } else {
            DeferredBatchPublish::from_entries(vec![entry])
        }
    }

    pub(crate) fn write_v8_parallel_wal_only_staged(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
        on_admitted: impl FnOnce(u64),
    ) -> Result<WalPublish, anyhow::Error> {
        self.write_v8_parallel_wal_only_staged_with_credit(
            user_key,
            value,
            memtable,
            guard,
            None,
            on_admitted,
        )
    }

    fn acquire_v8_credit_before_prepare(
        memtable: &MemTable,
        batch: &crate::pitr::WalBatch,
        existing_credit: Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
    ) -> Result<Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>, anyhow::Error> {
        if existing_credit.is_some() {
            return Ok(existing_credit);
        }
        if !memtable.uses_v8_wal() || !memtable.uses_parallel_wal() {
            return Ok(None);
        }
        let reserved_bytes =
            crate::wal::v8::prepare::PreparedWalV8Batch::<()>::wal_batch_upper_bound_reserved_bytes(
                batch,
            )?;
        memtable.acquire_v8_resource_credit_blocking(reserved_bytes)
    }

    pub(crate) fn write_v8_parallel_wal_only_staged_with_credit(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
        async_credit: Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
        on_admitted: impl FnOnce(u64),
    ) -> Result<WalPublish, anyhow::Error> {
        #[cfg(feature = "bench")]
        let profile = memtable.write_profile();
        #[cfg(feature = "bench")]
        let mut cpu_attribution = profile.begin_wal_cpu_attribution_sample(8, 1);
        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let mut prefixed = Vec::with_capacity(1 + value.len());
        prefixed.push(crate::vlog::KvKind::Inline as u8);
        prefixed.extend_from_slice(value);
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.input_build_wall_ns = wall_ns;
            sample.observation.input_build_cpu_ns = cpu_ns;
        }

        let mut prepared = self.prepare_v8_point_put(
            user_key,
            &prefixed,
            memtable,
            #[cfg(feature = "bench")]
            &mut cpu_attribution,
        )?;
        let async_credit = match async_credit {
            Some(credit) => Some(credit),
            None => {
                let reserved_bytes = u64::try_from(
                    prepared.point_scratch.prepared_logical_batch_bytes()
                        + prepared.point_scratch.prepared_frame_buffer_bytes(),
                )?;
                memtable.acquire_v8_resource_credit_blocking(reserved_bytes)?
            }
        };
        prepared.point_scratch = prepared.point_scratch.with_async_credit(async_credit);
        memtable.prepare_v8_point_admission_resources(&mut prepared.point_scratch)?;
        let admitted = self.admit_v8_point_put(
            prepared,
            memtable,
            guard,
            #[cfg(feature = "bench")]
            &mut cpu_attribution,
        )?;
        on_admitted(admitted.commit_ts);

        let (commit_ts, encoded_key, ticket) = self.finish_v8_point_put_submission(
            user_key,
            admitted,
            memtable,
            #[cfg(feature = "bench")]
            &mut cpu_attribution,
        )?;
        Ok((commit_ts, encoded_key, prefixed, ticket))
    }

    async fn admit_v8_point_put_batched<'mvcc, 'mem>(
        &'mvcc self,
        storage: &crate::lsm_storage::LsmStorageInner,
        mut prepared: PreparedV8PointPut<'mem>,
        memtable: &'mem Arc<MemTable>,
        max_batch: usize,
    ) -> anyhow::Result<AdmittedV8PointPut<'mvcc, 'mem>> {
        enum SequencerRole {
            Leader(DirectTokioSequencerLeaderGuard),
            Follower {
                reply_rx: tokio::sync::oneshot::Receiver<DirectTokioSequencerReply>,
                #[cfg(test)]
                before_await: Option<tokio::sync::oneshot::Receiver<()>>,
                #[cfg(feature = "bench")]
                queue_wait_started: std::time::Instant,
            },
        }

        let role = {
            let mut q = self.v8_direct_tokio_sequencer.queue.lock();
            if !q.active {
                q.active = true;
                SequencerRole::Leader(DirectTokioSequencerLeaderGuard {
                    sequencer: Arc::clone(&self.v8_direct_tokio_sequencer),
                    #[cfg(feature = "bench")]
                    write_profile: Some(Arc::clone(&storage.write_profile)),
                    active: true,
                })
            } else {
                let credit = prepared.point_scratch.take_async_credit();
                let plan = prepared
                    .point_scratch
                    .admission_plan(1, crate::pitr::RecordedAt { secs: 0, nanos: 0 })?;
                #[cfg(feature = "bench")]
                let queue_wait_started = std::time::Instant::now();
                let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
                q.waiters.push_back(DirectTokioSequencerWaiter {
                    memtable: Arc::clone(memtable),
                    logical_batch_bytes: plan.logical_batch_bytes,
                    #[cfg(feature = "bench")]
                    operation_count: plan.operation_count,
                    fragment_count: plan.fragment_count,
                    frame_buffer_bytes: plan.frame_buffer_bytes,
                    credit,
                    reply_tx,
                });
                #[cfg(test)]
                let before_await = self
                    .v8_direct_tokio_sequencer
                    .before_follower_await
                    .lock()
                    .take();
                SequencerRole::Follower {
                    reply_rx,
                    #[cfg(test)]
                    before_await,
                    #[cfg(feature = "bench")]
                    queue_wait_started,
                }
            }
        };

        let leader_guard = match role {
            SequencerRole::Leader(guard) => guard,
            SequencerRole::Follower {
                reply_rx,
                #[cfg(test)]
                before_await,
                #[cfg(feature = "bench")]
                queue_wait_started,
            } => {
                #[cfg(test)]
                if let Some(gate_rx) = before_await {
                    let _ = gate_rx.await;
                }
                let reply = reply_rx.await;
                #[cfg(feature = "bench")]
                storage
                    .write_profile
                    .direct_tokio_sequencer_queue_wait_ns
                    .fetch_add(
                        queue_wait_started.elapsed().as_nanos() as u64,
                        Ordering::Relaxed,
                    );
                match reply {
                    Ok(DirectTokioSequencerReply::Admitted(Ok(pre))) => {
                        let PreassignedV8PointAdmission {
                            commit_ts,
                            assignment,
                            wal_guard,
                            mut mvcc_guard,
                        } = pre;
                        let (ticket, frame_job) = memtable
                            .finish_preassigned_v8_point_pitr_wal_batch(
                                prepared.point_scratch,
                                assignment,
                                wal_guard,
                            )?;
                        let unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
                        mvcc_guard.disarm();
                        return Ok(AdmittedV8PointPut {
                            commit_ts,
                            ticket,
                            frame_job,
                            _unwind_guard: unwind_guard,
                        });
                    }
                    Ok(DirectTokioSequencerReply::Admitted(Err((err, returned_credit)))) => {
                        prepared.point_scratch =
                            prepared.point_scratch.with_async_credit(returned_credit);
                        return Err(err);
                    }
                    Ok(DirectTokioSequencerReply::BecomeLeader {
                        credit,
                        leader_guard,
                    }) => {
                        prepared.point_scratch =
                            prepared.point_scratch.with_async_credit(Some(credit));
                        leader_guard
                    }
                    Err(_) => {
                        anyhow::bail!("direct tokio point sequencer closed unexpectedly");
                    }
                }
            }
        };

        self.run_direct_tokio_point_sequencer_leader(
            storage,
            prepared,
            memtable,
            max_batch,
            leader_guard,
        )
    }

    fn run_direct_tokio_point_sequencer_leader<'mvcc, 'mem>(
        &'mvcc self,
        storage: &crate::lsm_storage::LsmStorageInner,
        mut prepared: PreparedV8PointPut<'mem>,
        memtable: &'mem Arc<MemTable>,
        max_batch: usize,
        _leader_guard: DirectTokioSequencerLeaderGuard,
    ) -> anyhow::Result<AdmittedV8PointPut<'mvcc, 'mem>> {
        let mut drained = Vec::new();
        if max_batch > 1 {
            let mut q = self.v8_direct_tokio_sequencer.queue.lock();
            while drained.len() + 1 < max_batch {
                let Some(front) = q.waiters.front() else {
                    break;
                };
                if front.reply_tx.is_closed() {
                    let _ = q.waiters.pop_front();
                    continue;
                }
                if !Arc::ptr_eq(&front.memtable, memtable) {
                    break;
                }
                if let Some(waiter) = q.waiters.pop_front() {
                    drained.push(waiter);
                }
            }
        }

        let batch_len = 1 + drained.len();
        #[cfg(test)]
        self.v8_direct_tokio_sequencer
            .max_batch_size
            .fetch_max(batch_len, Ordering::SeqCst);
        #[cfg(test)]
        if let Some(tx) = self
            .v8_direct_tokio_sequencer
            .after_leader_drain
            .lock()
            .take()
        {
            let _ = tx.send(());
        }
        #[cfg(feature = "bench")]
        let seq_wait_started = std::time::Instant::now();
        let (base_ts, recorded_at, outcomes) = {
            let _write_lock_guard = self.write_lock.lock();
            #[cfg(feature = "bench")]
            let seq_hold_started = std::time::Instant::now();
            #[cfg(feature = "bench")]
            storage
                .write_profile
                .direct_tokio_sequencer_wait_ns
                .fetch_add(
                    seq_wait_started.elapsed().as_nanos() as u64,
                    Ordering::Relaxed,
                );

            let base_ts = match self.reserve_commit_ts_batch(batch_len) {
                Ok(base_ts) => base_ts,
                Err(err) => {
                    drop(_write_lock_guard);
                    for mut waiter in drained {
                        let credit = waiter.credit.take();
                        let _ = waiter
                            .reply_tx
                            .send(DirectTokioSequencerReply::Admitted(Err((
                                anyhow::anyhow!("{err}"),
                                credit,
                            ))));
                    }
                    return Err(err);
                }
            };
            #[cfg(feature = "bench")]
            for offset in 0..batch_len {
                memtable
                    .write_profile()
                    .record_commit_order_timestamp_reserved(base_ts + offset as u64);
            }
            let recorded_at = match self.next_pitr_recorded_at(std::time::SystemTime::now()) {
                Ok(recorded_at) => recorded_at,
                Err(err) => {
                    for offset in 0..batch_len {
                        self.retire_commit_ts(base_ts + u64::try_from(offset)?);
                    }
                    drop(_write_lock_guard);
                    for mut waiter in drained {
                        let credit = waiter.credit.take();
                        let _ = waiter
                            .reply_tx
                            .send(DirectTokioSequencerReply::Admitted(Err((
                                anyhow::anyhow!("{err}"),
                                credit,
                            ))));
                    }
                    return Err(err);
                }
            };

            let leader_plan = match prepared.point_scratch.admission_plan(base_ts, recorded_at) {
                Ok(plan) => plan,
                Err(err) => {
                    for offset in 0..batch_len {
                        self.retire_commit_ts(base_ts + u64::try_from(offset)?);
                    }
                    drop(_write_lock_guard);
                    for mut waiter in drained {
                        let credit = waiter.credit.take();
                        let _ = waiter
                            .reply_tx
                            .send(DirectTokioSequencerReply::Admitted(Err((
                                anyhow::anyhow!("{err}"),
                                credit,
                            ))));
                    }
                    return Err(err);
                }
            };

            let mut leader_credit = prepared.point_scratch.take_async_credit();
            let mut items = Vec::with_capacity(batch_len);
            items.push(crate::wal::v8::parallel::WalV8PointBatchAdmissionItem {
                plan: leader_plan,
                credit: leader_credit
                    .as_mut()
                    .expect("direct tokio point write requires pre-acquired credit"),
            });
            for (idx, waiter) in drained.iter_mut().enumerate() {
                let commit_ts = base_ts + u64::try_from(idx + 1)?;
                let plan = crate::wal::v8::prepare::WalV8AdmissionPlan {
                    commit_ts,
                    recorded_at,
                    write_class: crate::wal::v8::prepare::WalV8WriteClass::Point,
                    logical_batch_bytes: waiter.logical_batch_bytes,
                    #[cfg(feature = "bench")]
                    operation_count: waiter.operation_count,
                    fragment_count: waiter.fragment_count,
                    frame_buffer_bytes: waiter.frame_buffer_bytes,
                    holds_preparation_bytes: false,
                };
                items.push(crate::wal::v8::parallel::WalV8PointBatchAdmissionItem {
                    plan,
                    credit: waiter
                        .credit
                        .as_mut()
                        .expect("queued direct tokio point waiter requires credit"),
                });
            }

            let outcomes = memtable.admit_v8_point_batch_assignments(&mut items);
            #[cfg(feature = "bench")]
            storage
                .write_profile
                .direct_tokio_sequencer_hold_ns
                .fetch_add(
                    seq_hold_started.elapsed().as_nanos() as u64,
                    Ordering::Relaxed,
                );
            drop(items);
            prepared.point_scratch = prepared.point_scratch.with_async_credit(leader_credit);

            (base_ts, recorded_at, outcomes)
        };
        let _ = recorded_at;

        let mut outcomes = match outcomes {
            Ok(outcomes) => outcomes,
            Err(err) => {
                for offset in 0..batch_len {
                    self.record_wal_append_failure(memtable, base_ts + u64::try_from(offset)?);
                }
                for mut waiter in drained {
                    let credit = waiter.credit.take();
                    let _ = waiter
                        .reply_tx
                        .send(DirectTokioSequencerReply::Admitted(Err((
                            anyhow::anyhow!("{err}"),
                            credit,
                        ))));
                }
                return Err(err);
            }
        };

        #[cfg(feature = "bench")]
        {
            let admitted_count = outcomes.iter().filter(|outcome| outcome.is_ok()).count();
            if admitted_count > 0 {
                storage
                    .write_profile
                    .direct_tokio_sequencer_batch_count
                    .fetch_add(1, Ordering::Relaxed);
                storage
                    .write_profile
                    .direct_tokio_sequencer_batch_items_total
                    .fetch_add(admitted_count as u64, Ordering::Relaxed);
                storage
                    .write_profile
                    .direct_tokio_sequencer_batch_size_max
                    .fetch_max(admitted_count as u64, Ordering::Relaxed);
                if admitted_count == 1 {
                    storage
                        .write_profile
                        .direct_tokio_sequencer_singleton_batch_count
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        let mvcc_arc = storage
            .mvcc
            .as_ref()
            .expect("v8 direct tokio point write requires mvcc");
        let mut iter = outcomes.drain(..);
        let leader_outcome = iter
            .next()
            .expect("batch admission outcomes must include leader");
        for (idx, (mut waiter, outcome)) in drained.into_iter().zip(iter).enumerate() {
            let commit_ts = base_ts + u64::try_from(idx + 1)?;
            match outcome {
                Ok((assignment, wal_guard)) => {
                    let pre = PreassignedV8PointAdmission {
                        commit_ts,
                        assignment,
                        wal_guard,
                        mvcc_guard: OwnedPreassignedCommitGuard {
                            mvcc: Arc::clone(mvcc_arc),
                            memtable: Arc::clone(memtable),
                            commit_ts,
                            armed: true,
                        },
                    };
                    if let Err(reply) = waiter
                        .reply_tx
                        .send(DirectTokioSequencerReply::Admitted(Ok(pre)))
                    {
                        // Dropping `reply` drops `wal_guard` first (poisoning WAL),
                        // then `mvcc_guard` (calling `record_wal_append_failure`).
                        drop(reply);
                    }
                }
                Err(err) => {
                    self.record_wal_append_failure(memtable, commit_ts);
                    let credit = waiter.credit.take();
                    let _ = waiter
                        .reply_tx
                        .send(DirectTokioSequencerReply::Admitted(Err((err, credit))));
                }
            }
        }

        match leader_outcome {
            Ok((assignment, wal_guard)) => {
                let mut mvcc_guard = OwnedPreassignedCommitGuard {
                    mvcc: Arc::clone(mvcc_arc),
                    memtable: Arc::clone(memtable),
                    commit_ts: base_ts,
                    armed: true,
                };
                let (ticket, frame_job) = memtable.finish_preassigned_v8_point_pitr_wal_batch(
                    prepared.point_scratch,
                    assignment,
                    wal_guard,
                )?;
                let unwind_guard = self.guard_versioned_commit_unwind(memtable, base_ts);
                mvcc_guard.disarm();
                Ok(AdmittedV8PointPut {
                    commit_ts: base_ts,
                    ticket,
                    frame_job,
                    _unwind_guard: unwind_guard,
                })
            }
            Err(err) => {
                self.record_wal_append_failure(memtable, base_ts);
                Err(err)
            }
        }
    }

    /// Execute a V8 Native Async point put directly on the Tokio task using the
    /// original synchronous `Mutex` sequencer, offloading only slow tail
    /// reclamation and pending extent preparation to `BlockingExecutor::run_wal_io`.
    ///
    /// `input.1` must already be prefixed with [`crate::vlog::KvKind::Inline`].
    pub(crate) async fn write_v8_point_direct_tokio(
        &self,
        storage: &crate::lsm_storage::LsmStorageInner,
        memtable: &Arc<MemTable>,
        input: (&[u8], &[u8]),
        credit: crate::wal::v8::parallel::WalV8AsyncResourceCredit,
        admission: &mut crate::lsm_storage::native_write::NativeAdmission,
        on_admitted: impl FnOnce(),
    ) -> anyhow::Result<
        Option<(
            (u64, Vec<u8>, Option<u64>),
            crate::lsm_storage::write_gate::MemtableLease,
        )>,
    > {
        let (key, prefixed) = input;
        debug_assert!(
            prefixed.first() == Some(&(crate::vlog::KvKind::Inline as u8)),
            "write_v8_point_direct_tokio expects inline-prefixed value bytes"
        );
        let Some(lease) = storage.active_memtable_lock.try_read_lease() else {
            drop(credit);
            return Ok(None);
        };
        if !Arc::ptr_eq(memtable, &storage.state.load().memtable) {
            drop(credit);
            drop(lease);
            return Ok(None);
        }
        #[cfg(feature = "bench")]
        let prep_started = std::time::Instant::now();
        let mut prepared = self.prepare_v8_point_put(
            key,
            prefixed,
            memtable,
            #[cfg(feature = "bench")]
            &mut None,
        )?;
        prepared.point_scratch = prepared.point_scratch.with_async_credit(Some(credit));
        let lease =
            if let Some(reclaim) = memtable.prepare_native_point(&mut prepared.point_scratch)? {
                #[cfg(feature = "bench")]
                storage
                    .write_profile
                    .direct_tokio_reclaim_dispatches
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let io_admission = admission.share();
                let (resources, lease) = storage
                    .blocking
                    .run_wal_io(move || {
                        let _admission = io_admission;
                        (reclaim(), lease)
                    })
                    .await?;
                let (resources, credit) = resources?;
                prepared.point_scratch = prepared.point_scratch.with_async_credit(Some(credit));
                prepared.point_scratch.restore_resources(resources);
                lease
            } else {
                lease
            };
        #[cfg(feature = "bench")]
        storage.write_profile.direct_tokio_prep_ns.fetch_add(
            prep_started.elapsed().as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
        #[cfg(feature = "bench")]
        let mut pending_completion: Option<
            crate::mem_table::WalCpuAttributionPendingCompletion,
        > = None;
        let mut admitted = if storage.v8_native_batch_sequencer {
            self.admit_v8_point_put_batched(
                storage,
                prepared,
                memtable,
                storage.v8_native_batch_sequencer_max,
            )
            .await?
        } else {
            #[cfg(feature = "bench")]
            let write_profile = memtable.write_profile();
            #[cfg(feature = "bench")]
            let mut cpu_attribution = write_profile.begin_wal_cpu_attribution_sample(8, 1);
            #[cfg(feature = "bench")]
            let seq_wait_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
            #[cfg(feature = "bench")]
            let seq_wait_started = std::time::Instant::now();
            let write_lock_guard = self.write_lock.lock();
            #[cfg(feature = "bench")]
            let seq_hold_started = std::time::Instant::now();
            #[cfg(feature = "bench")]
            {
                let wait_elapsed = seq_wait_started.elapsed().as_nanos() as u64;
                storage
                    .write_profile
                    .direct_tokio_sequencer_wait_ns
                    .fetch_add(wait_elapsed, std::sync::atomic::Ordering::Relaxed);
                if let Some(sample) = cpu_attribution.as_mut() {
                    let (wall_ns, cpu_ns) = seq_wait_timer.finish();
                    sample.observation.sequencer_wait_wall_ns = wall_ns;
                    sample.observation.sequencer_wait_cpu_ns = cpu_ns;
                }
            }
            let admitted = self.admit_v8_point_put_locked(
                prepared,
                memtable,
                None,
                #[cfg(feature = "bench")]
                &mut cpu_attribution,
            )?;
            drop(write_lock_guard);
            #[cfg(feature = "bench")]
            {
                storage
                    .write_profile
                    .direct_tokio_sequencer_hold_ns
                    .fetch_add(
                        seq_hold_started.elapsed().as_nanos() as u64,
                        std::sync::atomic::Ordering::Relaxed,
                    );
                // Commit attribution sample after releasing write_lock and strictly
                // before any `.await` so neither the sample mutex nor Tokio thread
                // migration perturbs sequencer hold time or CLOCK_THREAD_CPUTIME_ID.
                // Mark `completed` only after `finish_v8_point_put_submission` succeeds.
                if let Some(sample) = cpu_attribution.take() {
                    pending_completion = sample.finish_before_await();
                }
            }
            admitted
        };
        on_admitted();
        #[cfg(test)]
        let pending_extent = self
            .v8_direct_tokio_pending_extent_hook
            .lock()
            .take()
            .map(crate::wal::v8::leader::PendingExtent::from_hook)
            .or_else(|| {
                admitted
                    .frame_job
                    .as_ref()
                    .and_then(|job| job.pending_extent())
            });
        #[cfg(not(test))]
        let pending_extent = admitted
            .frame_job
            .as_ref()
            .and_then(|job| job.pending_extent());
        let mut lease = lease;
        if let Some(pending) = pending_extent {
            #[cfg(feature = "bench")]
            let extent_wait_started = std::time::Instant::now();
            // From here until preparation completes or the worker returns,
            // cancellation or I/O failure must poison the assigned timestamp.
            admitted._unwind_guard.extent_pending = true;
            #[cfg(feature = "bench")]
            let mut coalesced = false;
            loop {
                if pending.is_ready() {
                    #[cfg(feature = "bench")]
                    if coalesced {
                        storage
                            .write_profile
                            .direct_tokio_extent_coalesced_waits
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    break;
                }
                let extent_notified = pending.notified_owned();
                let slot_notified = storage.blocking.wal_io_released_notified();
                if let Some(slot) = storage.blocking.try_acquire_wal_io_slot()? {
                    if pending.is_ready() {
                        drop(slot);
                        #[cfg(feature = "bench")]
                        if coalesced {
                            storage
                                .write_profile
                                .direct_tokio_extent_coalesced_waits
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                        break;
                    }
                    #[cfg(feature = "bench")]
                    storage
                        .write_profile
                        .direct_tokio_extent_miss_dispatches
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let work = pending.into_work();
                    let io_admission = admission.share();
                    let (result, returned_lease) = storage
                        .blocking
                        .run_wal_io_with_slot(slot, move || {
                            let _admission = io_admission;
                            (work(), lease)
                        })
                        .await?;
                    result?;
                    lease = returned_lease;
                    break;
                }
                #[cfg(feature = "bench")]
                {
                    coalesced = true;
                }
                match extent_notified {
                    Some(extent_notified) => {
                        tokio::select! {
                            _ = extent_notified => {}
                            _ = slot_notified => {}
                        }
                    }
                    None => {
                        slot_notified.await;
                    }
                }
            }
            admitted._unwind_guard.extent_pending = false;
            #[cfg(feature = "bench")]
            storage.write_profile.direct_tokio_extent_wait_ns.fetch_add(
                extent_wait_started.elapsed().as_nanos() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
        }
        #[cfg(feature = "bench")]
        let submit_started = std::time::Instant::now();
        let published = self.finish_v8_point_put_submission(
            key,
            admitted,
            memtable,
            #[cfg(feature = "bench")]
            &mut None,
        )?;
        #[cfg(feature = "bench")]
        if let Some(token) = pending_completion {
            memtable
                .write_profile()
                .mark_wal_cpu_attribution_completed(token);
        }
        #[cfg(feature = "bench")]
        {
            static DIRECT_TOKIO_SUBMIT_EPOCH: std::sync::OnceLock<std::time::Instant> =
                std::sync::OnceLock::new();
            let o = std::sync::atomic::Ordering::Relaxed;
            storage
                .write_profile
                .direct_tokio_point_count
                .fetch_add(1, o);
            storage
                .write_profile
                .direct_tokio_data_submit_ns
                .fetch_add(submit_started.elapsed().as_nanos() as u64, o);
            let now_ns = (DIRECT_TOKIO_SUBMIT_EPOCH
                .get_or_init(std::time::Instant::now)
                .elapsed()
                .as_nanos() as u64)
                .saturating_add(1);
            let last_slot = &storage.write_profile.direct_tokio_last_submit_epoch_ns;
            let mut prev = last_slot.load(o);
            while now_ns > prev {
                match last_slot.compare_exchange_weak(prev, now_ns, o, o) {
                    Ok(_) => {
                        if prev > 0 {
                            storage
                                .write_profile
                                .direct_tokio_producer_submit_completion_gap_ns
                                .fetch_add(now_ns - prev, o);
                        }
                        break;
                    }
                    Err(observed) => prev = observed,
                }
            }
        }
        Ok(Some((published, lease)))
    }

    /// Multi-lane point and batch writers take the selected lane before the
    /// sequencer. The sequencer orders recorded_at and commit_ts across lanes.
    /// The lane stays locked until ticket assignment or admission failure, so
    /// later writers on that lane cannot overtake a timestamp reservation.
    /// The MVCC in-flight count covers the gap through publication or retirement.
    ///
    /// Credit is acquired off-lock; if the selected lane stops being routable
    /// before sequencer entry, credit is dropped and the write retries on a
    /// healthy lane without allocating a `commit_ts`. Any poisoned lane fails
    /// closed immediately.
    #[allow(dead_code)]
    pub(crate) fn write_v8_multi_lane_point_blocking(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
    ) -> anyhow::Result<u64> {
        self.write_v8_multi_lane_point_blocking_inner(user_key, value, memtable, |_| {}, |_| {})
    }

    fn write_v8_multi_lane_point_blocking_inner(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
        mut on_before_write_lock: impl FnMut(u8),
        after_reservation: impl FnOnce(u8),
    ) -> anyhow::Result<u64> {
        use crate::wal::v8::{
            leader::WalV8PointAdmissionScratch, multi_lane::LaneSelectionError,
            prepare::PreparedWalV8Batch,
        };

        let multi_lane = memtable
            .v8_multi_lane()
            .ok_or_else(|| anyhow::anyhow!("memtable does not use a multi-lane V8 WAL"))?;
        let mut prefixed = Vec::with_capacity(1 + value.len());
        prefixed.push(crate::vlog::KvKind::Inline as u8);
        prefixed.extend_from_slice(value);
        let reserved_bytes =
            PreparedWalV8Batch::<()>::point_put_reserved_bytes(user_key.len(), value.len())?;
        let max_retries = usize::from(multi_lane.lane_count()).saturating_mul(4);

        for _ in 0..max_retries {
            let (lane_id, owner, mut credit) =
                multi_lane.acquire_lane_credit_blocking(reserved_bytes)?;
            let prepared = owner.preflight_point_put(
                user_key,
                &prefixed,
                crate::pitr::LIVE_WAL_V5_LIMITS,
                Some(&mut credit),
            )?;
            let mut scratch =
                WalV8PointAdmissionScratch::new(prepared).with_async_credit(Some(credit));
            if let Some(reclaim) = owner.prepare_native_point(&mut scratch)? {
                let (resources, credit) = reclaim()?;
                scratch = scratch.with_async_credit(Some(credit));
                scratch.restore_resources(resources);
            }

            on_before_write_lock(lane_id);
            let sampled_recorded_at =
                crate::pitr::RecordedAt::from_system_time(std::time::SystemTime::now())?;
            let mut prechecked = owner.precheck_deferred_point_admission(&scratch)?;
            let lane_guard = multi_lane.lock_admission(lane_id)?;
            let write_lock_guard = self.write_lock.lock();
            match multi_lane.check_lane_routable(lane_id) {
                Ok(()) => {}
                Err(LaneSelectionError::LanePoisoned) => {
                    drop(write_lock_guard);
                    drop(scratch);
                    return Err(LaneSelectionError::LanePoisoned.into());
                }
                Err(LaneSelectionError::AllLanesUnavailable | LaneSelectionError::NoLanes) => {
                    drop(write_lock_guard);
                    drop(scratch);
                    // Fail fast when no routable lane remains.
                    let _ = multi_lane.select_lane()?;
                    continue;
                }
            }

            let recorded_at = self.next_pitr_recorded_at_sampled(sampled_recorded_at)?;
            let commit_ts = self.reserve_commit_ts()?;
            let mut unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
            drop(write_lock_guard);
            after_reservation(lane_id);
            let admitted = if let Some(prechecked_plan) = prechecked.take() {
                match owner.admit_prechecked_deferred_point_locked(
                    &mut scratch,
                    &prechecked_plan,
                    commit_ts,
                    recorded_at,
                ) {
                    Ok((assignment, admission_guard)) => {
                        let ticket = assignment.segment_ticket;
                        unwind_guard.extent_pending = true;
                        drop(lane_guard);
                        (
                            ticket,
                            Some((scratch, prechecked_plan, assignment, admission_guard)),
                            None,
                        )
                    }
                    Err(error) => {
                        if owner.is_poisoned() {
                            self.poison_commit_ts(commit_ts);
                        } else {
                            self.retire_commit_ts(commit_ts);
                        }
                        return Err(error);
                    }
                }
            } else {
                match owner.admit_prepared_point_batch(scratch, commit_ts, recorded_at) {
                    Ok(job) => {
                        let ticket = job.assignment().segment_ticket;
                        unwind_guard.extent_pending = true;
                        drop(lane_guard);
                        (ticket, None, Some(job))
                    }
                    Err(error) => {
                        if owner.is_poisoned() {
                            self.poison_commit_ts(commit_ts);
                        } else {
                            self.retire_commit_ts(commit_ts);
                        }
                        return Err(error);
                    }
                }
            };
            let (ticket, deferred, full_job) = admitted;
            let frame_job = match (deferred, full_job) {
                (Some((scratch, prechecked_plan, assignment, admission_guard)), None) => {
                    match owner.finish_prechecked_deferred_point(
                        scratch,
                        prechecked_plan,
                        assignment,
                        admission_guard,
                    ) {
                        Ok(job) => job,
                        Err(error) => {
                            unwind_guard.extent_pending = false;
                            self.poison_commit_ts(commit_ts);
                            return Err(error);
                        }
                    }
                }
                (None, Some(job)) => job,
                _ => unreachable!("exactly one admitted point representation is populated"),
            };

            if let Err(error) = frame_job.finish() {
                unwind_guard.extent_pending = false;
                self.poison_commit_ts(commit_ts);
                return Err(error);
            }
            if let Err(error) = owner.wait_durable(ticket) {
                unwind_guard.extent_pending = false;
                self.poison_commit_ts(commit_ts);
                return Err(error);
            }
            let encoded_key = encode_internal_key(user_key, commit_ts);
            if let Err(error) = memtable.publish_raw_batch(&[(
                crate::key::KeySlice::from_slice(&encoded_key),
                prefixed.as_slice(),
            )]) {
                unwind_guard.extent_pending = false;
                self.poison_commit_ts(commit_ts);
                return Err(error);
            }
            unwind_guard.extent_pending = false;
            self.publish_commit_ts(commit_ts)?;

            return Ok(commit_ts);
        }

        Err(crate::wal::v8::multi_lane::LaneSelectionError::AllLanesUnavailable.into())
    }

    /// Async counterpart to [`Self::write_v8_multi_lane_point_blocking`].
    ///
    /// `prefixed_value` must start with [`crate::vlog::KvKind::Inline`].
    #[allow(dead_code)]
    pub(crate) async fn write_v8_multi_lane_point_async(
        &self,
        user_key: &[u8],
        prefixed_value: bytes::Bytes,
        memtable: &MemTable,
    ) -> anyhow::Result<u64> {
        self.write_v8_multi_lane_point_async_with_hook(user_key, prefixed_value, memtable, |_| {})
            .await
    }

    async fn write_v8_multi_lane_point_async_with_hook<F>(
        &self,
        user_key: &[u8],
        prefixed_value: bytes::Bytes,
        memtable: &MemTable,
        mut on_before_write_lock: F,
    ) -> anyhow::Result<u64>
    where
        F: FnMut(u8),
    {
        use crate::wal::v8::{
            leader::WalV8PointAdmissionScratch, multi_lane::LaneSelectionError,
            prepare::PreparedWalV8Batch,
        };

        anyhow::ensure!(
            prefixed_value.first() == Some(&(crate::vlog::KvKind::Inline as u8)),
            "write_v8_multi_lane_point_async expects inline-prefixed value bytes"
        );
        let multi_lane = memtable
            .v8_multi_lane()
            .ok_or_else(|| anyhow::anyhow!("memtable does not use a multi-lane V8 WAL"))?;
        let reserved_bytes = PreparedWalV8Batch::<()>::point_put_reserved_bytes(
            user_key.len(),
            prefixed_value.len() - 1,
        )?;
        let max_retries = usize::from(multi_lane.lane_count()).saturating_mul(4);

        for _ in 0..max_retries {
            let (lane_id, owner, mut credit) =
                multi_lane.acquire_lane_credit_async(reserved_bytes).await?;
            let preparation = self.v8_native_preparation_permit().await?;
            let prepared = owner.preflight_point_put(
                user_key,
                &prefixed_value,
                crate::pitr::LIVE_WAL_V5_LIMITS,
                Some(&mut credit),
            )?;
            let mut scratch =
                WalV8PointAdmissionScratch::new(prepared).with_async_credit(Some(credit));
            if let Some(reclaim) = owner.prepare_native_point(&mut scratch)? {
                let (resources, credit) =
                    tokio::task::spawn_blocking(reclaim)
                        .await
                        .map_err(|error| {
                            anyhow::anyhow!("multi-lane WAL tail reclamation task failed: {error}")
                        })??;
                scratch = scratch.with_async_credit(Some(credit));
                scratch.restore_resources(resources);
            }
            on_before_write_lock(lane_id);
            let sampled_recorded_at =
                crate::pitr::RecordedAt::from_system_time(std::time::SystemTime::now())?;
            let mut prechecked = owner.precheck_deferred_point_admission(&scratch)?;

            let (commit_ts, ticket, mut cancel_guard) = {
                #[cfg(feature = "bench")]
                let write_profile = memtable.write_profile();
                #[cfg(feature = "bench")]
                let mut cpu_attribution = write_profile.begin_wal_cpu_attribution_sample(8, 1);
                #[cfg(feature = "bench")]
                let lane_wait_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
                let lane_guard = multi_lane.lock_admission(lane_id)?;
                #[cfg(feature = "bench")]
                if let Some(sample) = cpu_attribution.as_mut() {
                    let (wall_ns, cpu_ns) = lane_wait_timer.finish();
                    sample.observation.lane_admission_wait_wall_ns = wall_ns;
                    sample.observation.lane_admission_wait_cpu_ns = cpu_ns;
                }
                #[cfg(feature = "bench")]
                let seq_wait_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
                let write_lock_guard = self.write_lock.lock();
                #[cfg(feature = "bench")]
                if let Some(sample) = cpu_attribution.as_mut() {
                    let (wall_ns, cpu_ns) = seq_wait_timer.finish();
                    sample.observation.sequencer_wait_wall_ns = wall_ns;
                    sample.observation.sequencer_wait_cpu_ns = cpu_ns;
                }
                #[cfg(feature = "bench")]
                let outer_only = Self::seq_diag_outer_only_enabled();
                #[cfg(feature = "bench")]
                let hold_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
                #[cfg(feature = "bench")]
                let setup_timer = WalCpuPhaseTimer::start(!outer_only && cpu_attribution.is_some());
                #[cfg(feature = "bench")]
                let check_routable_timer =
                    WalCpuPhaseTimer::start(!outer_only && cpu_attribution.is_some());
                match multi_lane.check_lane_routable(lane_id) {
                    Ok(()) =>
                    {
                        #[cfg(feature = "bench")]
                        if !outer_only && let Some(sample) = cpu_attribution.as_mut() {
                            let (wall_ns, cpu_ns) = check_routable_timer.finish();
                            sample.observation.commit_setup_check_routable_wall_ns = wall_ns;
                            sample.observation.commit_setup_check_routable_cpu_ns = cpu_ns;
                        }
                    }
                    Err(LaneSelectionError::LanePoisoned) => {
                        #[cfg(feature = "bench")]
                        if let Some(sample) = cpu_attribution.as_mut() {
                            if !outer_only {
                                let (cr_wall_ns, cr_cpu_ns) = check_routable_timer.finish();
                                sample.observation.commit_setup_check_routable_wall_ns = cr_wall_ns;
                                sample.observation.commit_setup_check_routable_cpu_ns = cr_cpu_ns;
                                let (su_wall_ns, su_cpu_ns) = setup_timer.finish();
                                sample.observation.commit_setup_wall_ns = su_wall_ns;
                                sample.observation.commit_setup_cpu_ns = su_cpu_ns;
                            }
                            let (h_wall_ns, h_cpu_ns) = hold_timer.finish();
                            sample.observation.sequencer_hold_wall_ns = h_wall_ns;
                            sample.observation.sequencer_hold_cpu_ns = h_cpu_ns;
                        }
                        drop(write_lock_guard);
                        drop(scratch);
                        drop(preparation);
                        return Err(LaneSelectionError::LanePoisoned.into());
                    }
                    Err(LaneSelectionError::AllLanesUnavailable | LaneSelectionError::NoLanes) => {
                        #[cfg(feature = "bench")]
                        if let Some(sample) = cpu_attribution.as_mut() {
                            if !outer_only {
                                let (cr_wall_ns, cr_cpu_ns) = check_routable_timer.finish();
                                sample.observation.commit_setup_check_routable_wall_ns = cr_wall_ns;
                                sample.observation.commit_setup_check_routable_cpu_ns = cr_cpu_ns;
                                let (su_wall_ns, su_cpu_ns) = setup_timer.finish();
                                sample.observation.commit_setup_wall_ns = su_wall_ns;
                                sample.observation.commit_setup_cpu_ns = su_cpu_ns;
                            }
                            let (h_wall_ns, h_cpu_ns) = hold_timer.finish();
                            sample.observation.sequencer_hold_wall_ns = h_wall_ns;
                            sample.observation.sequencer_hold_cpu_ns = h_cpu_ns;
                        }
                        drop(write_lock_guard);
                        drop(scratch);
                        drop(preparation);
                        let _ = multi_lane.select_lane()?;
                        continue;
                    }
                }

                #[cfg(feature = "bench")]
                let recorded_at_timer =
                    WalCpuPhaseTimer::start(!outer_only && cpu_attribution.is_some());
                let recorded_at_result = self.next_pitr_recorded_at_sampled(sampled_recorded_at);
                #[cfg(feature = "bench")]
                if !outer_only && let Some(sample) = cpu_attribution.as_mut() {
                    let (wall_ns, cpu_ns) = recorded_at_timer.finish();
                    sample.observation.commit_setup_recorded_at_wall_ns = wall_ns;
                    sample.observation.commit_setup_recorded_at_cpu_ns = cpu_ns;
                }
                let recorded_at = match recorded_at_result {
                    Ok(ts) => ts,
                    Err(error) => {
                        #[cfg(feature = "bench")]
                        if let Some(sample) = cpu_attribution.as_mut() {
                            if !outer_only {
                                let (su_wall_ns, su_cpu_ns) = setup_timer.finish();
                                sample.observation.commit_setup_wall_ns = su_wall_ns;
                                sample.observation.commit_setup_cpu_ns = su_cpu_ns;
                            }
                            let (h_wall_ns, h_cpu_ns) = hold_timer.finish();
                            sample.observation.sequencer_hold_wall_ns = h_wall_ns;
                            sample.observation.sequencer_hold_cpu_ns = h_cpu_ns;
                        }
                        drop(write_lock_guard);
                        drop(scratch);
                        drop(preparation);
                        return Err(error);
                    }
                };

                #[cfg(feature = "bench")]
                let reserve_ts_timer =
                    WalCpuPhaseTimer::start(!outer_only && cpu_attribution.is_some());
                let commit_ts_result = self.reserve_commit_ts();
                #[cfg(feature = "bench")]
                if !outer_only && let Some(sample) = cpu_attribution.as_mut() {
                    let (rt_wall_ns, rt_cpu_ns) = reserve_ts_timer.finish();
                    sample.observation.commit_setup_reserve_ts_wall_ns = rt_wall_ns;
                    sample.observation.commit_setup_reserve_ts_cpu_ns = rt_cpu_ns;
                    let (su_wall_ns, su_cpu_ns) = setup_timer.finish();
                    sample.observation.commit_setup_wall_ns = su_wall_ns;
                    sample.observation.commit_setup_cpu_ns = su_cpu_ns;
                }
                let commit_ts = match commit_ts_result {
                    Ok(ts) => ts,
                    Err(error) => {
                        #[cfg(feature = "bench")]
                        if let Some(sample) = cpu_attribution.as_mut() {
                            let (h_wall_ns, h_cpu_ns) = hold_timer.finish();
                            sample.observation.sequencer_hold_wall_ns = h_wall_ns;
                            sample.observation.sequencer_hold_cpu_ns = h_cpu_ns;
                        }
                        drop(write_lock_guard);
                        drop(scratch);
                        drop(preparation);
                        return Err(error);
                    }
                };
                #[cfg(feature = "bench")]
                if let Some(sample) = cpu_attribution.as_mut() {
                    sample.observation.commit_ts = Some(commit_ts);
                }

                let mut cancel_guard = MultiLaneAsyncCommitGuard {
                    mvcc: self,
                    commit_ts,
                    active: true,
                };
                #[cfg(feature = "bench")]
                if let Some(sample) = cpu_attribution.as_mut() {
                    let (h_wall_ns, h_cpu_ns) = hold_timer.finish();
                    sample.observation.sequencer_hold_wall_ns = h_wall_ns;
                    sample.observation.sequencer_hold_cpu_ns = h_cpu_ns;
                }
                drop(write_lock_guard);
                #[cfg(feature = "bench")]
                let admission_timer =
                    WalCpuPhaseTimer::start(!outer_only && cpu_attribution.is_some());
                #[cfg(feature = "bench")]
                let substage_scope = if !outer_only && cpu_attribution.is_some() {
                    Some(crate::mem_table::AdmissionSubstageScope::enter())
                } else {
                    None
                };
                enum AdmittedMultiLanePoint<'a> {
                    Prechecked {
                        scratch: WalV8PointAdmissionScratch<'a>,
                        prechecked: crate::wal::v8::leader::WalV8PrecheckedPointAdmission,
                        assignment: crate::wal::v8::prepare::WalV8BatchAssignment,
                        admission_guard: crate::wal::v8::parallel::WalV8ParallelAdmissionGuard,
                    },
                    Full(crate::wal::v8::leader::WalV8FrameJob<'a>),
                }

                let admitted_result = if let Some(prechecked_plan) = prechecked.take() {
                    owner
                        .admit_prechecked_deferred_point_locked(
                            &mut scratch,
                            &prechecked_plan,
                            commit_ts,
                            recorded_at,
                        )
                        .map(
                            |(assignment, admission_guard)| AdmittedMultiLanePoint::Prechecked {
                                scratch,
                                prechecked: prechecked_plan,
                                assignment,
                                admission_guard,
                            },
                        )
                } else {
                    owner
                        .admit_prepared_point_batch(scratch, commit_ts, recorded_at)
                        .map(AdmittedMultiLanePoint::Full)
                };
                #[cfg(feature = "bench")]
                if !outer_only && let Some(sample) = cpu_attribution.as_mut() {
                    let (wall_ns, cpu_ns) = admission_timer.finish();
                    sample.observation.admission_wall_ns = wall_ns;
                    sample.observation.admission_cpu_ns = cpu_ns;
                    if let Some(scope) = substage_scope {
                        let sub = scope.finish();
                        sample.observation.admit_reserve_resources_wall_ns =
                            sub.reserve_resources_wall_ns;
                        sample.observation.admit_reserve_resources_cpu_ns =
                            sub.reserve_resources_cpu_ns;
                        sample.observation.admit_data_buffer_acquire_wall_ns =
                            sub.data_buffer_acquire_wall_ns;
                        sample.observation.admit_data_buffer_acquire_cpu_ns =
                            sub.data_buffer_acquire_cpu_ns;
                        sample
                            .observation
                            .admit_coordinator_enter_and_alloc_lock_wall_ns =
                            sub.coordinator_enter_and_alloc_lock_wall_ns;
                        sample
                            .observation
                            .admit_coordinator_enter_and_alloc_lock_cpu_ns =
                            sub.coordinator_enter_and_alloc_lock_cpu_ns;
                        sample.observation.admit_deferred_alloc_wall_ns =
                            sub.deferred_alloc_wall_ns;
                        sample.observation.admit_deferred_alloc_cpu_ns = sub.deferred_alloc_cpu_ns;
                        sample.observation.admit_register_callback_wall_ns =
                            sub.register_callback_wall_ns;
                        sample.observation.admit_register_callback_cpu_ns =
                            sub.register_callback_cpu_ns;
                        sample.observation.admit_ticket_publish_and_signal_wall_ns =
                            sub.ticket_publish_and_signal_wall_ns;
                        sample.observation.admit_ticket_publish_and_signal_cpu_ns =
                            sub.ticket_publish_and_signal_cpu_ns;
                        sample.observation.admit_state_drop_wall_ns = sub.state_drop_wall_ns;
                        sample.observation.admit_state_drop_cpu_ns = sub.state_drop_cpu_ns;
                        sample.observation.admit_ticket_resources_wall_ns =
                            sub.ticket_resources_wall_ns;
                        sample.observation.admit_ticket_resources_cpu_ns =
                            sub.ticket_resources_cpu_ns;
                        sample.observation.admit_frame_job_construct_wall_ns =
                            sub.frame_job_construct_wall_ns;
                        sample.observation.admit_frame_job_construct_cpu_ns =
                            sub.frame_job_construct_cpu_ns;
                        sample.observation.admit_wal_finish_wall_ns = sub.wal_finish_wall_ns;
                        sample.observation.admit_wal_finish_cpu_ns = sub.wal_finish_cpu_ns;
                    }
                }
                let admitted = match admitted_result {
                    Ok(admitted) => admitted,
                    Err(error) => {
                        cancel_guard.active = false;
                        if owner.is_poisoned() {
                            self.poison_commit_ts(commit_ts);
                        } else {
                            self.retire_commit_ts(commit_ts);
                        }
                        drop(lane_guard);
                        drop(preparation);
                        return Err(error);
                    }
                };
                let ticket = match &admitted {
                    AdmittedMultiLanePoint::Prechecked { assignment, .. } => {
                        assignment.segment_ticket
                    }
                    AdmittedMultiLanePoint::Full(job) => job.assignment().segment_ticket,
                };
                drop(lane_guard);
                #[cfg(feature = "bench")]
                if let Some(sample) = cpu_attribution.as_mut() {
                    sample.observation.ticket = Some(ticket);
                }
                // Release the global preparation permit immediately after
                // admission, matching single-lane write_v8_point_direct_tokio.
                drop(preparation);

                let frame_job = match admitted {
                    AdmittedMultiLanePoint::Prechecked {
                        scratch,
                        prechecked,
                        assignment,
                        admission_guard,
                    } => {
                        match owner.finish_prechecked_deferred_point(
                            scratch,
                            prechecked,
                            assignment,
                            admission_guard,
                        ) {
                            Ok(job) => job,
                            Err(error) => {
                                cancel_guard.active = false;
                                self.poison_commit_ts(commit_ts);
                                return Err(error);
                            }
                        }
                    }
                    AdmittedMultiLanePoint::Full(job) => job,
                };

                #[cfg(feature = "bench")]
                let frame_finish_timer =
                    WalCpuPhaseTimer::start(!outer_only && cpu_attribution.is_some());
                let finish_result = frame_job.finish();
                #[cfg(feature = "bench")]
                if !outer_only && let Some(sample) = cpu_attribution.as_mut() {
                    let (wall_ns, cpu_ns) = frame_finish_timer.finish();
                    sample.observation.frame_finish_wall_ns = wall_ns;
                    sample.observation.frame_finish_cpu_ns = cpu_ns;
                }
                if let Err(error) = finish_result {
                    cancel_guard.active = false;
                    self.poison_commit_ts(commit_ts);
                    return Err(error);
                }
                #[cfg(feature = "bench")]
                if let Some(mut sample) = cpu_attribution.take() {
                    sample.mark_completed();
                    drop(sample);
                }

                (commit_ts, ticket, cancel_guard)
            };

            if let Err(error) = owner.wait_durable_async(ticket).await {
                cancel_guard.active = false;
                self.poison_commit_ts(commit_ts);
                return Err(error);
            }
            // The durable ticket ends the retry path. Move both buffers into the map.
            let encoded_key = Self::encode_internal_key_bytes(user_key, commit_ts, true);
            if let Err(error) = memtable.publish_raw_batch_owned([(encoded_key, prefixed_value)]) {
                cancel_guard.active = false;
                self.poison_commit_ts(commit_ts);
                return Err(error);
            }
            #[cfg(feature = "bench")]
            let publish_ts_probe = memtable
                .write_profile()
                .begin_stage_probe_async(crate::mem_table::ProducerStageProbe::MvccPublishCommitTs);
            let publish_result = self.publish_commit_ts_async(commit_ts).await;
            #[cfg(feature = "bench")]
            if let Some(token) = publish_ts_probe {
                memtable.write_profile().finish_stage_probe_async(token);
            }
            cancel_guard.active = false;
            publish_result?;

            return Ok(commit_ts);
        }

        Err(crate::wal::v8::multi_lane::LaneSelectionError::AllLanesUnavailable.into())
    }

    /// Write an atomic multi-entry `WalBatch` to a single lane of a multi-lane
    /// V8 WAL, preserving RFC 041 Invariant #2 (never split across lanes).
    #[allow(dead_code)]
    pub(crate) fn write_v8_multi_lane_batch_blocking(
        &self,
        entries: Vec<crate::pitr::WalEntry>,
        memtable: &MemTable,
    ) -> anyhow::Result<u64> {
        use crate::wal::v8::{
            multi_lane::LaneSelectionError,
            prepare::{PreparedWalV8Batch, WalV8WriteClass},
        };

        anyhow::ensure!(
            !entries.is_empty(),
            "multi-lane WAL batch must not be empty"
        );
        let multi_lane = memtable
            .v8_multi_lane()
            .ok_or_else(|| anyhow::anyhow!("memtable does not use a multi-lane V8 WAL"))?;
        let batch = crate::pitr::WalBatch {
            commit_ts: 1,
            recorded_at: crate::pitr::RecordedAt { secs: 0, nanos: 0 },
            entries,
        };
        let reserved_bytes =
            PreparedWalV8Batch::<()>::wal_batch_upper_bound_reserved_bytes(&batch)?;
        let max_retries = usize::from(multi_lane.lane_count()).saturating_mul(4);

        for _ in 0..max_retries {
            let (lane_id, owner, mut credit) =
                multi_lane.acquire_lane_credit_blocking(reserved_bytes)?;
            let prepared = owner.preflight_batch_with_write_class_and_credit(
                &batch,
                crate::pitr::LIVE_WAL_V5_LIMITS,
                WalV8WriteClass::Batch,
                Some(&mut credit),
            )?;

            let sampled_recorded_at =
                crate::pitr::RecordedAt::from_system_time(std::time::SystemTime::now())?;
            let lane_guard = multi_lane.lock_admission(lane_id)?;
            let write_lock_guard = self.write_lock.lock();
            match multi_lane.check_lane_routable(lane_id) {
                Ok(()) => {}
                Err(LaneSelectionError::LanePoisoned) => {
                    drop(write_lock_guard);
                    drop(prepared);
                    drop(credit);
                    return Err(LaneSelectionError::LanePoisoned.into());
                }
                Err(LaneSelectionError::AllLanesUnavailable | LaneSelectionError::NoLanes) => {
                    drop(write_lock_guard);
                    drop(prepared);
                    drop(credit);
                    let _ = multi_lane.select_lane()?;
                    continue;
                }
            }

            let recorded_at = self.next_pitr_recorded_at_sampled(sampled_recorded_at)?;
            let commit_ts = self.reserve_commit_ts()?;
            let mut unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
            drop(write_lock_guard);
            let frame_job = match owner.admit_prepared_batch_with_guard_and_credit(
                prepared,
                commit_ts,
                recorded_at,
                Some(&mut credit),
                None,
            ) {
                Ok(job) => job,
                Err(error) => {
                    if owner.is_poisoned() {
                        self.poison_commit_ts(commit_ts);
                    } else {
                        self.retire_commit_ts(commit_ts);
                    }
                    return Err(error);
                }
            };
            let ticket = frame_job.assignment().segment_ticket;
            unwind_guard.extent_pending = true;
            drop(lane_guard);

            if let Err(error) = frame_job.finish() {
                unwind_guard.extent_pending = false;
                self.poison_commit_ts(commit_ts);
                return Err(error);
            }
            if let Err(error) = owner.wait_durable(ticket) {
                unwind_guard.extent_pending = false;
                self.poison_commit_ts(commit_ts);
                return Err(error);
            }

            let mut point_encoded = Vec::new();
            let mut range_items = Vec::new();
            let tombstone_byte = [crate::vlog::KvKind::Tombstone as u8];
            for entry in &batch.entries {
                match entry {
                    crate::pitr::WalEntry::Put { key, value } => {
                        point_encoded.push((encode_internal_key(key, commit_ts), value.as_slice()));
                    }
                    crate::pitr::WalEntry::PointDelete { key } => {
                        point_encoded.push((
                            encode_internal_key(key, commit_ts),
                            tombstone_byte.as_slice(),
                        ));
                    }
                    crate::pitr::WalEntry::RangeDelete { start, end } => {
                        range_items.push((start.as_slice(), end.as_slice()));
                    }
                }
            }
            if !point_encoded.is_empty() {
                let slice_items: Vec<_> = point_encoded
                    .iter()
                    .map(|(k, v)| (crate::key::KeySlice::from_slice(k), *v))
                    .collect();
                if let Err(error) = memtable.publish_raw_batch(&slice_items) {
                    unwind_guard.extent_pending = false;
                    self.poison_commit_ts(commit_ts);
                    return Err(error);
                }
            }
            if !range_items.is_empty()
                && let Err(error) = memtable.publish_range_tombstones(&range_items, commit_ts, 0)
            {
                unwind_guard.extent_pending = false;
                self.poison_commit_ts(commit_ts);
                return Err(error);
            }
            unwind_guard.extent_pending = false;
            self.publish_commit_ts(commit_ts)?;

            return Ok(commit_ts);
        }

        Err(crate::wal::v8::multi_lane::LaneSelectionError::AllLanesUnavailable.into())
    }

    fn write_v8_parallel_wal_only(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<WalPublish, anyhow::Error> {
        self.write_v8_parallel_wal_only_staged(user_key, value, memtable, guard, |_| {})
    }

    /// Prepare owned v7 bytes and buffer reservations before taking the MVCC
    /// sequencer. Ticket assignment and admission remain timestamp ordered.
    fn write_v7_parallel_wal_only(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
    ) -> Result<WalPublish, anyhow::Error> {
        #[cfg(feature = "bench")]
        let profile = memtable.write_profile();
        #[cfg(feature = "bench")]
        let mut cpu_attribution = profile.begin_wal_cpu_attribution_sample(7, 1);
        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let recorded_at = self.next_pitr_recorded_at(std::time::SystemTime::now())?;
        let mut prefixed = Vec::with_capacity(1 + value.len());
        prefixed.push(crate::vlog::KvKind::Inline as u8);
        prefixed.extend_from_slice(value);
        let batch = crate::pitr::WalBatch {
            commit_ts: 1,
            recorded_at,
            entries: vec![crate::pitr::WalEntry::Put {
                key: user_key.to_vec(),
                value: prefixed.clone(),
            }],
        };
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.input_build_wall_ns = wall_ns;
            sample.observation.input_build_cpu_ns = cpu_ns;
        }

        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let prepared_result =
            memtable.prepare_v7_pitr_wal_batch(&batch, crate::pitr::LIVE_WAL_V5_LIMITS);
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.preflight_wall_ns = wall_ns;
            sample.observation.preflight_cpu_ns = cpu_ns;
        }
        let prepared = prepared_result?;
        drop(batch);

        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let _write_lock_guard = self.write_lock.lock();
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.sequencer_wait_wall_ns = wall_ns;
            sample.observation.sequencer_wait_cpu_ns = cpu_ns;
        }

        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let commit_ts = self.reserve_commit_ts()?;
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            sample.observation.commit_ts = Some(commit_ts);
        }
        #[cfg(feature = "bench")]
        memtable
            .write_profile()
            .record_commit_order_timestamp_reserved(commit_ts);
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let encoded_key = encode_internal_key(user_key, commit_ts);
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.commit_setup_wall_ns = wall_ns;
            sample.observation.commit_setup_cpu_ns = cpu_ns;
        }

        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let admission_result =
            memtable.admit_prepared_v7_pitr_wal_batch_only(prepared, commit_ts, recorded_at);
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.admission_wall_ns = wall_ns;
            sample.observation.admission_cpu_ns = cpu_ns;
        }
        let (ticket, frame_job) = match admission_result {
            Ok(ticket) => ticket,
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                return Err(error);
            }
        };
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            sample.observation.ticket = ticket;
        }
        if let Some(frame_job) = frame_job {
            drop(_write_lock_guard);
            #[cfg(feature = "bench")]
            let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
            let finish_result = self.finish_v7_frame_job(memtable, commit_ts, frame_job);
            #[cfg(feature = "bench")]
            if let Some(sample) = cpu_attribution.as_mut() {
                let (wall_ns, cpu_ns) = phase_timer.finish();
                sample.observation.frame_finish_wall_ns = wall_ns;
                sample.observation.frame_finish_cpu_ns = cpu_ns;
            }
            finish_result?;
        }

        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            sample.mark_completed();
        }

        Ok((commit_ts, encoded_key, prefixed, ticket))
    }

    /// Write a tombstone to WAL only. Returns `(commit_ts, encoded_key, tombstone_value,
    /// wal_ticket)`. The caller must subsequently call [`MemTable::commit_wal_ticket`] then
    /// [`MemTable::publish_raw_batch`].
    #[allow(dead_code)]
    pub fn write_tombstone_wal_only(
        &self,
        user_key: &[u8],
        memtable: &MemTable,
    ) -> Result<WalPublish, anyhow::Error> {
        self.write_tombstone_wal_only_with_guard(user_key, memtable, None)
    }

    pub(crate) fn write_tombstone_wal_only_with_guard(
        &self,
        user_key: &[u8],
        memtable: &MemTable,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<WalPublish, anyhow::Error> {
        let v8_batch = memtable.uses_v8_wal().then(|| crate::pitr::WalBatch {
            commit_ts: 1,
            recorded_at: crate::pitr::RecordedAt { secs: 0, nanos: 0 },
            entries: vec![crate::pitr::WalEntry::PointDelete {
                key: user_key.to_vec(),
            }],
        });
        let mut v8_credit = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| Self::acquire_v8_credit_before_prepare(memtable, batch, None))
            .transpose()?
            .flatten();
        let prepared_v8 = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| {
                memtable.prepare_v8_pitr_wal_batch_with_write_class(
                    batch,
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                    crate::wal::v8::prepare::WalV8WriteClass::Point,
                )
            })
            .transpose()?;
        let v8_resources = prepared_v8
            .as_ref()
            .map(|prepared| memtable.prepare_v8_admission_resources(prepared))
            .transpose()?;
        let _write_lock_guard = self.write_lock.lock();
        let commit_ts = self.reserve_commit_ts()?;
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let encoded_key = encode_internal_key(user_key, commit_ts);
        let tombstone_val = vec![crate::vlog::KvKind::Tombstone as u8];
        let (ticket, frame_job) = match if let Some(prepared) = prepared_v8 {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            memtable
                .admit_prepared_v8_pitr_wal_batch_only_with_guard_credit_and_resources(
                    prepared,
                    commit_ts,
                    recorded_at,
                    v8_credit.as_mut(),
                    v8_resources,
                    execution_guard,
                )
                .map(|(ticket, frame_job)| {
                    (
                        ticket,
                        frame_job.map(|job| VersionedWalFrameJob::V8(Box::new(job))),
                    )
                })
        } else if memtable.uses_pitr_batch_wal() {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            memtable
                .admit_pitr_wal_batch_only(
                    &crate::pitr::WalBatch {
                        commit_ts,
                        recorded_at,
                        entries: vec![crate::pitr::WalEntry::PointDelete {
                            key: user_key.to_vec(),
                        }],
                    },
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                )
                .map(|(ticket, frame_job)| {
                    (
                        ticket,
                        frame_job.map(|job| VersionedWalFrameJob::V7(Box::new(job))),
                    )
                })
        } else {
            memtable
                .write_wal_batch_only(&[(
                    crate::key::KeySlice::from_slice(&encoded_key),
                    tombstone_val.as_slice(),
                )])
                .map(|ticket| (ticket, None))
        } {
            Ok(ticket) => ticket,
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                return Err(error);
            }
        };
        if let Some(frame_job) = frame_job {
            drop(_write_lock_guard);
            self.finish_versioned_frame_job(memtable, commit_ts, frame_job)?;
        }
        // Do NOT advance current_ts here — see write_wal_only comment.

        Ok((commit_ts, encoded_key, tombstone_val, ticket))
    }

    /// Write a TTL-prefixed key-value pair to WAL only.
    /// Returns `(commit_ts, encoded_key, ttl_prefixed_value, wal_ticket)`.
    /// The caller must subsequently call [`MemTable::commit_wal_ticket`] then
    /// [`MemTable::publish_raw_batch`].
    #[allow(dead_code)]
    pub fn write_ttl_wal_only(
        &self,
        user_key: &[u8],
        value: &[u8],
        ttl: std::time::Duration,
        memtable: &MemTable,
    ) -> Result<WalPublish, anyhow::Error> {
        self.write_ttl_wal_only_with_guard(user_key, value, ttl, memtable, None)
    }

    pub(crate) fn write_ttl_wal_only_with_guard(
        &self,
        user_key: &[u8],
        value: &[u8],
        ttl: std::time::Duration,
        memtable: &MemTable,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<WalPublish, anyhow::Error> {
        anyhow::ensure!(
            !(value.len() == 1 && value[0] == crate::vlog::KvKind::Tombstone as u8),
            "value must not be the tombstone marker byte (0x02)"
        );
        let expire_at = crate::vlog::compute_expire_at(ttl);
        let prefixed =
            crate::vlog::encode_ttl_value(crate::vlog::KvKind::TtlInline, expire_at, value);
        let v8_batch = memtable.uses_v8_wal().then(|| crate::pitr::WalBatch {
            commit_ts: 1,
            recorded_at: crate::pitr::RecordedAt { secs: 0, nanos: 0 },
            entries: vec![crate::pitr::WalEntry::Put {
                key: user_key.to_vec(),
                value: prefixed.clone(),
            }],
        });
        let mut v8_credit = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| Self::acquire_v8_credit_before_prepare(memtable, batch, None))
            .transpose()?
            .flatten();
        let prepared_v8 = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| {
                memtable.prepare_v8_pitr_wal_batch_with_write_class(
                    batch,
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                    crate::wal::v8::prepare::WalV8WriteClass::Point,
                )
            })
            .transpose()?;
        let v8_resources = prepared_v8
            .as_ref()
            .map(|prepared| memtable.prepare_v8_admission_resources(prepared))
            .transpose()?;
        let _write_lock_guard = self.write_lock.lock();
        let commit_ts = self.reserve_commit_ts()?;
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let encoded_key = encode_internal_key(user_key, commit_ts);
        let (ticket, frame_job) = match if let Some(prepared) = prepared_v8 {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            memtable
                .admit_prepared_v8_pitr_wal_batch_only_with_guard_credit_and_resources(
                    prepared,
                    commit_ts,
                    recorded_at,
                    v8_credit.as_mut(),
                    v8_resources,
                    execution_guard,
                )
                .map(|(ticket, frame_job)| {
                    (
                        ticket,
                        frame_job.map(|job| VersionedWalFrameJob::V8(Box::new(job))),
                    )
                })
        } else if memtable.uses_pitr_batch_wal() {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            memtable
                .admit_pitr_wal_batch_only(
                    &crate::pitr::WalBatch {
                        commit_ts,
                        recorded_at,
                        entries: vec![crate::pitr::WalEntry::Put {
                            key: user_key.to_vec(),
                            value: prefixed.clone(),
                        }],
                    },
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                )
                .map(|(ticket, frame_job)| {
                    (
                        ticket,
                        frame_job.map(|job| VersionedWalFrameJob::V7(Box::new(job))),
                    )
                })
        } else {
            memtable
                .write_wal_batch_only(&[(
                    crate::key::KeySlice::from_slice(&encoded_key),
                    prefixed.as_slice(),
                )])
                .map(|ticket| (ticket, None))
        } {
            Ok(ticket) => ticket,
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                return Err(error);
            }
        };
        if let Some(frame_job) = frame_job {
            drop(_write_lock_guard);
            self.finish_versioned_frame_job(memtable, commit_ts, frame_job)?;
        }

        Ok((commit_ts, encoded_key, prefixed, ticket))
    }

    /// Write a batch of range tombstones to WAL buffer only (no skiplist
    /// insert, no sync). Returns `(commit_ts, wal_ticket)`.
    ///
    /// The caller must subsequently call [`MemTable::commit_wal_ticket`] then
    /// [`MemTable::publish_range_tombstones`] to make tombstones visible.
    #[allow(dead_code)]
    pub fn write_range_batch_wal_only(
        &self,
        entries: &[(&[u8], &[u8])],
        memtable: &MemTable,
    ) -> Result<(u64, Option<u64>), anyhow::Error> {
        self.write_range_batch_wal_only_with_guard(entries, memtable, None)
    }

    pub(crate) fn write_range_batch_wal_only_with_guard(
        &self,
        entries: &[(&[u8], &[u8])],
        memtable: &MemTable,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(u64, Option<u64>), anyhow::Error> {
        self.write_range_batch_wal_only_with_v8_guard_and_credit(
            entries,
            memtable,
            None,
            execution_guard,
        )
    }

    pub(crate) fn write_range_batch_wal_only_with_v8_guard_and_credit(
        &self,
        entries: &[(&[u8], &[u8])],
        memtable: &MemTable,
        v8_credit: Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(u64, Option<u64>), anyhow::Error> {
        if entries.is_empty() {
            return Ok((0, None));
        }
        anyhow::ensure!(
            entries.len() <= u32::MAX as usize,
            "range tombstone batch too large: {} entries",
            entries.len()
        );
        let v8_batch = if memtable.uses_v8_wal() {
            let mut wal_entries = Vec::with_capacity(entries.len());
            for (start, end) in entries {
                wal_entries.push(crate::pitr::WalEntry::RangeDelete {
                    start: (*start).to_vec(),
                    end: (*end).to_vec(),
                });
            }
            Some(crate::pitr::WalBatch {
                commit_ts: 1,
                recorded_at: crate::pitr::RecordedAt { secs: 0, nanos: 0 },
                entries: wal_entries,
            })
        } else {
            None
        };
        let mut v8_credit = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| Self::acquire_v8_credit_before_prepare(memtable, batch, v8_credit))
            .transpose()?
            .flatten();
        let prepared_v8 = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| {
                memtable.prepare_v8_pitr_wal_batch_with_credit(
                    batch,
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                    v8_credit.as_mut(),
                )
            })
            .transpose()?;
        let v8_resources = prepared_v8
            .as_ref()
            .map(|prepared| memtable.prepare_v8_admission_resources(prepared))
            .transpose()?;
        let _write_lock_guard = self.write_lock.lock();
        let commit_ts = self.reserve_commit_ts()?;
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let (ticket, frame_job) = match if let Some(prepared) = prepared_v8 {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            memtable
                .admit_prepared_v8_pitr_wal_batch_only_with_guard_credit_and_resources(
                    prepared,
                    commit_ts,
                    recorded_at,
                    v8_credit.as_mut(),
                    v8_resources,
                    execution_guard,
                )
                .map(|(ticket, frame_job)| {
                    (
                        ticket,
                        frame_job.map(|job| VersionedWalFrameJob::V8(Box::new(job))),
                    )
                })
        } else if memtable.uses_pitr_batch_wal() {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            let mut wal_entries = Vec::with_capacity(entries.len());
            for (start, end) in entries {
                wal_entries.push(crate::pitr::WalEntry::RangeDelete {
                    start: (*start).to_vec(),
                    end: (*end).to_vec(),
                });
            }
            memtable
                .admit_pitr_wal_batch_only(
                    &crate::pitr::WalBatch {
                        commit_ts,
                        recorded_at,
                        entries: wal_entries,
                    },
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                )
                .map(|(ticket, frame_job)| {
                    (
                        ticket,
                        frame_job.map(|job| VersionedWalFrameJob::V7(Box::new(job))),
                    )
                })
        } else {
            memtable
                .put_range_tombstone_batch_wal_only(entries, commit_ts, 0)
                .map(|ticket| (ticket, None))
        } {
            Ok(ticket) => ticket,
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                return Err(error);
            }
        };
        if let Some(frame_job) = frame_job {
            drop(_write_lock_guard);
            self.finish_versioned_frame_job(memtable, commit_ts, frame_job)?;
        }
        // Do NOT advance current_ts here — see write_wal_only comment.

        Ok((commit_ts, ticket))
    }

    /// Prepare a v7 Parallel range-delete batch before contending for the
    /// ordered MVCC writer lock. `None` asks the async caller to yield and
    /// retry; no timestamp or WAL ticket has been reserved in that case.
    pub(crate) fn write_range_batch_wal_only_native(
        &self,
        entries: &[(bytes::Bytes, bytes::Bytes)],
        memtable: &MemTable,
    ) -> Result<Option<(u64, Option<u64>)>, anyhow::Error> {
        if entries.is_empty() {
            return Ok(Some((0, None)));
        }
        anyhow::ensure!(
            entries.len() <= u32::MAX as usize,
            "range tombstone batch too large: {} entries",
            entries.len()
        );
        anyhow::ensure!(
            memtable.uses_v7_wal() && memtable.uses_parallel_wal(),
            "native range preparation requires v7 Parallel WAL"
        );

        let recorded_at = self.next_pitr_recorded_at(std::time::SystemTime::now())?;
        let mut wal_entries = Vec::with_capacity(entries.len());
        for (start, end) in entries {
            wal_entries.push(crate::pitr::WalEntry::RangeDelete {
                start: start.to_vec(),
                end: end.to_vec(),
            });
        }
        let batch = crate::pitr::WalBatch {
            // The prepared encoder substitutes the ordered timestamp on append.
            commit_ts: 1,
            recorded_at,
            entries: wal_entries,
        };
        let prepared =
            memtable.prepare_v7_pitr_wal_batch(&batch, crate::pitr::LIVE_WAL_V5_LIMITS)?;

        let Some(_write_guard) = self.write_lock.try_lock() else {
            return Ok(None);
        };
        let commit_ts = self.reserve_commit_ts()?;
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let (ticket, frame_job) = match memtable.admit_prepared_v7_pitr_wal_batch_only(
            prepared,
            commit_ts,
            recorded_at,
        ) {
            Ok(ticket) => ticket,
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                return Err(error);
            }
        };
        if let Some(frame_job) = frame_job {
            drop(_write_guard);
            self.finish_v7_frame_job(memtable, commit_ts, frame_job)?;
        }

        Ok(Some((commit_ts, ticket)))
    }

    /// Write a batch to the WAL buffer only — no skiplist insert, no sync.
    ///
    /// Each entry carries a [`BatchEntryKind`] so the caller unambiguously
    /// specifies whether the value is raw, already kind-prefixed, or a tombstone
    /// — no byte-sniffing.
    ///
    /// Returns `(commit_ts, publish_data, wal_ticket)` where `publish_data` owns the
    /// encoded key-value pairs needed by `MemTable::publish_raw_batch` after
    /// the caller confirms WAL sync via `commit_wal_ticket`.
    ///
    /// The caller must subsequently:
    /// 1. Call `memtable.commit_wal_ticket(ticket)` to durably sync this write's WAL ticket.
    /// 2. Call `memtable.publish_raw_batch(&publish_data)` to insert into the skiplist + bloom
    ///    filter.
    /// 3. Store `commit_ts` into `current_ts`.
    ///
    /// This split prevents ghost entries: data is not visible to readers until
    /// the WAL sync succeeds.
    #[cfg_attr(not(test), allow(dead_code))]
    #[allow(clippy::type_complexity)]
    pub(crate) fn write_batch_wal_only(
        &self,
        entries: &[(bytes::Bytes, bytes::Bytes, BatchEntryKind)],
        memtable: &MemTable,
        shared_publish_bytes: bool,
    ) -> Result<(u64, DeferredBatchPublish, Option<u64>), anyhow::Error> {
        self.write_batch_wal_only_inner(
            entries,
            memtable,
            shared_publish_bytes,
            false,
            None,
            None,
            None,
            None,
        )
    }

    #[allow(clippy::type_complexity)]
    pub(crate) fn write_batch_wal_only_with_v8_guard(
        &self,
        entries: &[(bytes::Bytes, bytes::Bytes, BatchEntryKind)],
        memtable: &MemTable,
        shared_publish_bytes: bool,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(u64, DeferredBatchPublish, Option<u64>), anyhow::Error> {
        self.write_batch_wal_only_with_v8_guard_and_credit(
            entries,
            memtable,
            shared_publish_bytes,
            None,
            execution_guard,
        )
    }

    #[allow(clippy::type_complexity)]
    pub(crate) fn write_batch_wal_only_with_v8_guard_and_credit(
        &self,
        entries: &[(bytes::Bytes, bytes::Bytes, BatchEntryKind)],
        memtable: &MemTable,
        shared_publish_bytes: bool,
        v8_credit: Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(u64, DeferredBatchPublish, Option<u64>), anyhow::Error> {
        self.write_batch_wal_only_inner(
            entries,
            memtable,
            shared_publish_bytes,
            false,
            None,
            None,
            v8_credit,
            execution_guard,
        )
    }

    /// Native async point writes prepare v7 batches while holding the bounded
    /// preparation permit, before waiting for the ordered MVCC sequencer.
    #[allow(clippy::type_complexity)]
    pub(crate) fn write_batch_wal_only_native(
        &self,
        entries: &[(bytes::Bytes, bytes::Bytes, BatchEntryKind)],
        memtable: &MemTable,
        shared_publish_bytes: bool,
    ) -> Result<(u64, DeferredBatchPublish, Option<u64>), anyhow::Error> {
        self.write_batch_wal_only_inner(
            entries,
            memtable,
            shared_publish_bytes,
            true,
            None,
            None,
            None,
            None,
        )
    }

    /// Buffer preparation precedes timestamp allocation. Encoding/admission stay
    /// under the same short sequencer operation as synchronous writers.
    #[allow(clippy::type_complexity)]
    pub(crate) fn write_batch_wal_only_prepared(
        &self,
        entries: &[(Bytes, Bytes, BatchEntryKind)],
        memtable: &MemTable,
        shared_publish_bytes: bool,
        buffer: crate::wal::EncodedWalBuffer,
    ) -> anyhow::Result<Option<(u64, DeferredBatchPublish, Option<u64>)>> {
        anyhow::ensure!(
            memtable.uses_parallel_wal(),
            "native admission requires a parallel v4 WAL"
        );
        // A synchronous producer may hold write_lock while waiting for buffer
        // budget. Never block that lock with prepared memory: release it and
        // retry before consuming a timestamp. The async caller yields between
        // attempts, so another owner can allocate/admit and make progress.
        let Some(guard) = self.write_lock.try_lock() else {
            return Ok(None);
        };

        self.write_batch_wal_only_inner(
            entries,
            memtable,
            shared_publish_bytes,
            false,
            Some(buffer),
            Some(guard),
            None,
            None,
        )
        .map(Some)
    }

    /// The exact v4 entry size, before assigning a timestamp. Internal key length
    /// does not depend on the timestamp's value.
    pub(crate) fn point_batch_wal_size(
        entries: &[(Bytes, Bytes, BatchEntryKind)],
    ) -> anyhow::Result<usize> {
        u32::try_from(entries.len())
            .map_err(|_| anyhow::anyhow!("batch entry count exceeds u32::MAX"))?;

        entries
            .iter()
            .try_fold(0usize, |total, (key, value, kind)| {
                let key_len = encoded_internal_key_len(key.len());
                let value_len = match kind {
                    BatchEntryKind::Delete => 1,
                    BatchEntryKind::PutRaw => value
                        .len()
                        .checked_add(1)
                        .ok_or_else(|| anyhow::anyhow!("value size overflow"))?,
                    BatchEntryKind::PutPrefixed => value.len(),
                };
                anyhow::ensure!(
                    key_len <= u16::MAX as usize,
                    "WAL batch key too large: {key_len} bytes"
                );
                anyhow::ensure!(
                    value_len <= u16::MAX as usize,
                    "WAL batch value too large: {value_len} bytes"
                );

                total
                    .checked_add(5 + key_len + value_len)
                    .ok_or_else(|| anyhow::anyhow!("batch size overflow"))
            })
    }

    #[allow(clippy::too_many_arguments)]
    fn write_batch_wal_only_inner(
        &self,
        entries: &[(Bytes, Bytes, BatchEntryKind)],
        memtable: &MemTable,
        shared_publish_bytes: bool,
        prepare_v7_before_lock: bool,
        prepared: Option<crate::wal::EncodedWalBuffer>,
        write_guard: Option<crate::wal::mutex_diagnostics::SequencerLockGuard<'_>>,
        v8_credit: Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> anyhow::Result<(u64, DeferredBatchPublish, Option<u64>)> {
        if entries.is_empty() {
            return Ok((0, DeferredBatchPublish::from_entries(Vec::new()), None));
        }

        let v7_sampled_recorded_at =
            if prepare_v7_before_lock && memtable.uses_v7_wal() && memtable.uses_parallel_wal() {
                Some(self.next_pitr_recorded_at(std::time::SystemTime::now())?)
            } else {
                None
            };
        let prepare_v8 = memtable.uses_v8_wal() && memtable.uses_parallel_wal();
        let preparation_batch = if v7_sampled_recorded_at.is_some() || prepare_v8 {
            Some(crate::pitr::WalBatch {
                // Canonical entry preparation does not depend on these
                // sequencer-owned values. V7 substitutes its pre-sampled time;
                // v8 substitutes both values after entering the sequencer.
                commit_ts: 1,
                recorded_at: v7_sampled_recorded_at
                    .unwrap_or(crate::pitr::RecordedAt { secs: 0, nanos: 0 }),
                entries: entries
                    .iter()
                    .map(|(key, value, kind)| match kind {
                        BatchEntryKind::Delete => {
                            crate::pitr::WalEntry::PointDelete { key: key.to_vec() }
                        }
                        BatchEntryKind::PutPrefixed => crate::pitr::WalEntry::Put {
                            key: key.to_vec(),
                            value: value.to_vec(),
                        },
                        BatchEntryKind::PutRaw => {
                            let mut prefixed = Vec::with_capacity(1 + value.len());
                            prefixed.push(crate::vlog::KvKind::Inline as u8);
                            prefixed.extend_from_slice(value);
                            crate::pitr::WalEntry::Put {
                                key: key.to_vec(),
                                value: prefixed,
                            }
                        }
                    })
                    .collect(),
            })
        } else {
            None
        };
        let prepared_v7 = match (v7_sampled_recorded_at, preparation_batch.as_ref()) {
            (Some(_), Some(batch)) => {
                Some(memtable.prepare_v7_pitr_wal_batch(batch, crate::pitr::LIVE_WAL_V5_LIMITS)?)
            }
            _ => None,
        };
        let mut v8_credit = match (
            prepare_v8 && write_guard.is_none(),
            preparation_batch.as_ref(),
        ) {
            (true, Some(batch)) => {
                Self::acquire_v8_credit_before_prepare(memtable, batch, v8_credit)?
            }
            _ => v8_credit,
        };
        let prepared_v8 = match (prepare_v8, preparation_batch.as_ref()) {
            (true, Some(batch)) => Some(memtable.prepare_v8_pitr_wal_batch_with_credit(
                batch,
                crate::pitr::LIVE_WAL_V5_LIMITS,
                v8_credit.as_mut(),
            )?),
            _ => None,
        };
        let v8_resources = match (write_guard.is_none(), prepared_v8.as_ref()) {
            (true, Some(prepared)) => Some(memtable.prepare_v8_admission_resources(prepared)?),
            _ => None,
        };

        let _write_lock_guard = write_guard.unwrap_or_else(|| self.write_lock.lock());
        let commit_ts = self.reserve_commit_ts()?;
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let build_publish_data = || -> Vec<(Bytes, Bytes)> {
            entries
                .iter()
                .map(|(key, value, kind)| match kind {
                    BatchEntryKind::Delete => (
                        Self::encode_internal_key_bytes(key, commit_ts, shared_publish_bytes),
                        Bytes::from_static(TOMBSTONE_VALUE),
                    ),
                    BatchEntryKind::PutPrefixed => (
                        Self::encode_internal_key_bytes(key, commit_ts, shared_publish_bytes),
                        value.clone(),
                    ),
                    BatchEntryKind::PutRaw => {
                        let mut p =
                            Vec::with_capacity(1 + value.len() + usize::from(shared_publish_bytes));
                        p.push(crate::vlog::KvKind::Inline as u8);
                        p.extend_from_slice(value.as_ref());
                        (
                            Self::encode_internal_key_bytes(key, commit_ts, shared_publish_bytes),
                            Bytes::from(p),
                        )
                    }
                })
                .collect()
        };
        if memtable.uses_pitr_batch_wal() {
            let ticket_result = if let Some(prepared) = prepared_v8 {
                let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
                memtable
                    .admit_prepared_v8_pitr_wal_batch_only_with_guard_credit_and_resources(
                        prepared,
                        commit_ts,
                        recorded_at,
                        v8_credit.as_mut(),
                        v8_resources,
                        execution_guard,
                    )
                    .map(|(ticket, frame_job)| {
                        (
                            ticket,
                            frame_job.map(|job| VersionedWalFrameJob::V8(Box::new(job))),
                        )
                    })
            } else if let Some(prepared) = prepared_v7 {
                let recorded_at = v7_sampled_recorded_at
                    .expect("prepared v7 batch has a preflighted recorded time");
                memtable
                    .admit_prepared_v7_pitr_wal_batch_only(prepared, commit_ts, recorded_at)
                    .map(|(ticket, frame_job)| {
                        (
                            ticket,
                            frame_job.map(|job| VersionedWalFrameJob::V7(Box::new(job))),
                        )
                    })
            } else {
                let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
                let wal_entries = entries
                    .iter()
                    .map(|(key, value, kind)| match kind {
                        BatchEntryKind::Delete => {
                            crate::pitr::WalEntry::PointDelete { key: key.to_vec() }
                        }
                        BatchEntryKind::PutPrefixed | BatchEntryKind::PutRaw => {
                            let value = match kind {
                                BatchEntryKind::PutPrefixed => value.to_vec(),
                                BatchEntryKind::PutRaw => {
                                    let mut prefixed = Vec::with_capacity(1 + value.len());
                                    prefixed.push(crate::vlog::KvKind::Inline as u8);
                                    prefixed.extend_from_slice(value);
                                    prefixed
                                }
                                BatchEntryKind::Delete => unreachable!(),
                            };
                            crate::pitr::WalEntry::Put {
                                key: key.to_vec(),
                                value,
                            }
                        }
                    })
                    .collect();
                memtable
                    .admit_pitr_wal_batch_only(
                        &crate::pitr::WalBatch {
                            commit_ts,
                            recorded_at,
                            entries: wal_entries,
                        },
                        crate::pitr::LIVE_WAL_V5_LIMITS,
                    )
                    .map(|(ticket, frame_job)| {
                        (
                            ticket,
                            frame_job.map(|job| VersionedWalFrameJob::V7(Box::new(job))),
                        )
                    })
            };
            let (ticket, frame_job) = match ticket_result {
                Ok(ticket) => ticket,
                Err(error) => {
                    self.record_wal_append_failure(memtable, commit_ts);
                    return Err(error);
                }
            };
            #[cfg(all(test, feature = "chaos-testing"))]
            let small_v7_ticket = if frame_job.is_none() && memtable.uses_v7_wal() {
                ticket
            } else {
                None
            };
            if let Some(frame_job) = frame_job {
                drop(_write_lock_guard);
                self.finish_versioned_frame_job(memtable, commit_ts, frame_job)?;
            }
            #[cfg(all(test, feature = "chaos-testing"))]
            if let Some(ticket) = small_v7_ticket {
                crate::chaos::failpoint::after_parallel_wal_small_admission(ticket);
            }
            let publish_data = build_publish_data();
            let publish_data = if shared_publish_bytes {
                DeferredBatchPublish::from_entries_without_refs(publish_data)
            } else {
                DeferredBatchPublish::from_entries(publish_data)
            };
            return Ok((commit_ts, publish_data, ticket));
        }
        // Write to WAL buffer only — do NOT publish to skiplist yet.
        let publish_data = build_publish_data();
        let (publish_data, ticket) = if let Some(buffer) = prepared {
            let ticket = match memtable.write_wal_prepared_batch_only(&publish_data, buffer) {
                Ok(ticket) => ticket,
                Err(error) => {
                    self.retire_commit_ts(commit_ts);
                    return Err(error);
                }
            };
            let data = if shared_publish_bytes {
                DeferredBatchPublish::from_entries_without_refs(publish_data)
            } else {
                DeferredBatchPublish::from_entries(publish_data)
            };
            (data, ticket)
        } else if shared_publish_bytes {
            let ticket = match memtable.write_wal_owned_batch_only(&publish_data) {
                Ok(ticket) => ticket,
                Err(error) => {
                    self.retire_commit_ts(commit_ts);
                    return Err(error);
                }
            };
            (
                DeferredBatchPublish::from_entries_without_refs(publish_data),
                ticket,
            )
        } else {
            let publish_data = DeferredBatchPublish::from_entries(publish_data);
            let ticket = match publish_data.with_refs(|refs| memtable.write_wal_batch_only(refs)) {
                Ok(ticket) => ticket,
                Err(error) => {
                    self.retire_commit_ts(commit_ts);
                    return Err(error);
                }
            };
            (publish_data, ticket)
        };
        // Do NOT advance current_ts here — see write_wal_only comment.

        Ok((commit_ts, publish_data, ticket))
    }

    /// Write a delete-only point batch to the WAL buffer only — no skiplist
    /// insert, no sync.
    ///
    /// This is specialized for large public `write_batch` deletes: callers pass
    /// only raw user keys, avoiding per-entry empty value buffers and kind
    /// tuples before MVCC assigns one commit timestamp to the whole batch.
    ///
    /// Returns `(commit_ts, publish_data, wal_ticket)`. The caller must
    /// subsequently call `memtable.commit_wal_ticket(ticket)`, then publish
    /// `publish_data`, then advance `current_ts`, in that order. Do NOT advance
    /// `current_ts` here: readers must not observe the timestamp before WAL
    /// sync succeeds and the tombstones are visible in the skiplist.
    #[allow(dead_code)]
    pub(crate) fn write_delete_batch_wal_only(
        &self,
        keys: &[bytes::Bytes],
        memtable: &MemTable,
        shared_publish_bytes: bool,
    ) -> Result<(u64, DeferredBatchPublish, Option<u64>), anyhow::Error> {
        self.write_delete_batch_wal_only_with_v8_guard(keys, memtable, shared_publish_bytes, None)
    }

    pub(crate) fn write_delete_batch_wal_only_with_v8_guard(
        &self,
        keys: &[bytes::Bytes],
        memtable: &MemTable,
        shared_publish_bytes: bool,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(u64, DeferredBatchPublish, Option<u64>), anyhow::Error> {
        if keys.is_empty() {
            return Ok((0, DeferredBatchPublish::from_entries(Vec::new()), None));
        }
        let v8_batch = memtable.uses_v8_wal().then(|| crate::pitr::WalBatch {
            commit_ts: 1,
            recorded_at: crate::pitr::RecordedAt { secs: 0, nanos: 0 },
            entries: keys
                .iter()
                .map(|key| crate::pitr::WalEntry::PointDelete { key: key.to_vec() })
                .collect(),
        });
        let mut v8_credit = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| Self::acquire_v8_credit_before_prepare(memtable, batch, None))
            .transpose()?
            .flatten();
        let prepared_v8 = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| {
                memtable.prepare_v8_pitr_wal_batch_with_credit(
                    batch,
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                    v8_credit.as_mut(),
                )
            })
            .transpose()?;
        let v8_resources = prepared_v8
            .as_ref()
            .map(|prepared| memtable.prepare_v8_admission_resources(prepared))
            .transpose()?;
        let _write_lock_guard = self.write_lock.lock();
        let commit_ts = self.reserve_commit_ts()?;
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let build_publish_data = || -> Vec<(Bytes, Bytes)> {
            keys.iter()
                .map(|key| {
                    (
                        Self::encode_internal_key_bytes(key, commit_ts, shared_publish_bytes),
                        Bytes::from_static(TOMBSTONE_VALUE),
                    )
                })
                .collect()
        };
        if memtable.uses_pitr_batch_wal() {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            let ticket_result = if let Some(prepared) = prepared_v8 {
                memtable
                    .admit_prepared_v8_pitr_wal_batch_only_with_guard_credit_and_resources(
                        prepared,
                        commit_ts,
                        recorded_at,
                        v8_credit.as_mut(),
                        v8_resources,
                        execution_guard,
                    )
                    .map(|(ticket, frame_job)| {
                        (
                            ticket,
                            frame_job.map(|job| VersionedWalFrameJob::V8(Box::new(job))),
                        )
                    })
            } else {
                memtable
                    .admit_pitr_wal_batch_only(
                        &crate::pitr::WalBatch {
                            commit_ts,
                            recorded_at,
                            entries: keys
                                .iter()
                                .map(|key| crate::pitr::WalEntry::PointDelete { key: key.to_vec() })
                                .collect(),
                        },
                        crate::pitr::LIVE_WAL_V5_LIMITS,
                    )
                    .map(|(ticket, frame_job)| {
                        (
                            ticket,
                            frame_job.map(|job| VersionedWalFrameJob::V7(Box::new(job))),
                        )
                    })
            };
            let (ticket, frame_job) = match ticket_result {
                Ok(ticket) => ticket,
                Err(error) => {
                    self.record_wal_append_failure(memtable, commit_ts);
                    return Err(error);
                }
            };
            if let Some(frame_job) = frame_job {
                drop(_write_lock_guard);
                self.finish_versioned_frame_job(memtable, commit_ts, frame_job)?;
            }
            let publish_data = build_publish_data();
            let publish_data = if shared_publish_bytes {
                DeferredBatchPublish::from_entries_without_refs(publish_data)
            } else {
                DeferredBatchPublish::from_entries(publish_data)
            };
            return Ok((commit_ts, publish_data, ticket));
        }
        let publish_data = build_publish_data();
        let (publish_data, ticket) = if shared_publish_bytes {
            let ticket = match memtable.write_wal_owned_batch_only(&publish_data) {
                Ok(ticket) => ticket,
                Err(error) => {
                    self.retire_commit_ts(commit_ts);
                    return Err(error);
                }
            };
            (
                DeferredBatchPublish::from_entries_without_refs(publish_data),
                ticket,
            )
        } else {
            let publish_data = DeferredBatchPublish::from_entries(publish_data);
            let ticket = match publish_data.with_refs(|refs| memtable.write_wal_batch_only(refs)) {
                Ok(ticket) => ticket,
                Err(error) => {
                    self.retire_commit_ts(commit_ts);
                    return Err(error);
                }
            };
            (publish_data, ticket)
        };

        Ok((commit_ts, publish_data, ticket))
    }

    /// Get a read timestamp (the latest committed ts).
    /// This does NOT add a reader to the watermark — use `new_read_guard()` instead.
    #[allow(dead_code)]
    pub(crate) fn read_ts(&self) -> u64 {
        self.current_ts.load(Ordering::Acquire)
    }

    /// Advance the reader-visible timestamp to `ts` (monotonically).
    ///
    /// Uses `fetch_max` so concurrent writers that finish out of order
    /// cannot regress `current_ts`. Called AFTER WAL sync + publish
    /// succeed, so readers never see a timestamp whose data is not yet
    /// visible in the skiplist.
    #[allow(dead_code)]
    pub(crate) fn advance_ts(&self, ts: u64) -> bool {
        let mut publication = self.publication.lock();
        // No live reservations: every commit admitted so far has published or
        // been retired, so a new high-water mark cannot skip one. This is
        // advisory: a reservation between its allocation and its count is not
        // visible here. No production caller races it - both callers run on an
        // engine with no concurrent writers (a freshly opened restore staging
        // engine) or in tests.
        if self.in_flight.load(Ordering::SeqCst) != 0 {
            return false;
        }
        self.current_ts.fetch_max(ts, Ordering::Release);
        self.next_commit_ts
            .fetch_max(ts.saturating_add(1), Ordering::Release);
        publication.next_to_publish = publication.next_to_publish.max(ts.saturating_add(1));
        publication.retired.retain(|retired| *retired > ts);
        self.publish_frontier(&publication);

        if publication.waiters > 0 {
            self.publication_condvar.notify_all();
        }

        true
    }

    pub fn new_txn(
        self: &Arc<Self>,
        inner: Arc<LsmStorageInner>,
        serializable: bool,
    ) -> Arc<Transaction> {
        let blocking = inner.blocking.clone();
        let read_guard = self.new_read_guard();
        let read_ts = read_guard.read_ts();
        let occ_sets = if serializable {
            (
                Some(Arc::new(Mutex::new(HashSet::new()))),
                Some(Arc::new(Mutex::new(HashSet::new()))),
            )
        } else {
            (None, None)
        };

        #[allow(clippy::arc_with_non_send_sync)]
        Arc::new(Transaction {
            read_ts,
            read_guard: Arc::new(Mutex::new(Some(Arc::new(read_guard)))),
            inner,
            local_storage: Arc::new(SkipMap::new()),
            committed: Arc::new(AtomicBool::new(false)),
            operation_lock: Arc::new(Mutex::new(())),
            read_set: occ_sets.0,
            write_set: occ_sets.1,
            lifecycle_guard: Arc::new(Mutex::new(None)),
            blocking,
            _not_sync: std::marker::PhantomData,
        })
    }

    /// Create a transaction with a pre-acquired lifecycle admission guard.
    pub fn new_txn_with_guard(
        self: &Arc<Self>,
        inner: Arc<LsmStorageInner>,
        serializable: bool,
        guard: crate::lsm_storage::AdmissionGuard,
    ) -> Arc<Transaction> {
        let txn = self.new_txn(inner, serializable);
        *txn.lifecycle_guard.lock() = Some(guard);

        txn
    }

    /// Create a `ReadGuard` that atomically reads the latest commit timestamp
    /// and registers it in the watermark. The guard unregisters on drop.
    pub(crate) fn new_read_guard(self: &Arc<Self>) -> ReadGuard {
        ReadGuard::new_latest(Arc::clone(self))
    }

    /// Record a committed write set in `committed_txns` for serializable OCC.
    /// Prunes entries below watermark to prevent unbounded memory growth.
    pub(crate) fn record_committed_txn(
        &self,
        commit_ts: u64,
        write_set: std::collections::HashSet<bytes::Bytes>,
        read_ts: u64,
    ) {
        let watermark = self.watermark();
        let mut committed = self.committed_txns.lock();
        if let Some(cutoff) = watermark.checked_add(1) {
            *committed = committed.split_off(&cutoff);
        } else {
            committed.clear();
        }
        committed.insert(
            commit_ts,
            CommittedTxnData {
                write_set,
                read_ts,
                commit_ts,
            },
        );
    }
}

/// RAII guard that registers a read timestamp in the MVCC watermark.
///
/// While the guard is alive, compaction will not GC versions at or above
/// `read_ts`. On drop, the timestamp is unregistered and the watermark
/// advances if this was the oldest reader.
pub(crate) struct ReadGuard {
    read_ts: u64,
    mvcc: Arc<LsmMvccInner>,
}

impl ReadGuard {
    /// Read the latest commit timestamp and register it in the watermark
    /// atomically. Acquires the read lock on `reader_lock` so that concurrent
    /// readers can register simultaneously (shared lock), while `watermark()`
    /// and `can_publish_filter_deletion()` acquire the write lock to ensure no
    /// reader is mid-registration during compaction/GC decisions.
    pub(crate) fn new_latest(mvcc: Arc<LsmMvccInner>) -> Self {
        let read_ts = {
            let _guard = mvcc.reader_lock.read();
            let ts = mvcc.current_ts.load(Ordering::Acquire);
            mvcc.watermark.add_reader(ts);
            ts
        };

        Self { read_ts, mvcc }
    }

    pub(crate) fn read_ts(&self) -> u64 {
        self.read_ts
    }
}

impl Drop for ReadGuard {
    fn drop(&mut self) {
        self.mvcc.watermark.remove_reader(self.read_ts);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::sync::{Barrier, mpsc};

    /// Test helper: write a key-value pair using WAL-only + publish + advance_ts.
    /// Mimics the old `write()` for test convenience.
    fn test_write(
        mvcc: &LsmMvccInner,
        key: &[u8],
        val: &[u8],
        memtable: &crate::mem_table::MemTable,
    ) -> anyhow::Result<u64> {
        let (commit_ts, encoded_key, prefixed, ticket) = mvcc.write_wal_only(key, val, memtable)?;
        memtable.commit_wal_ticket(ticket)?;
        memtable.publish_raw_batch(&[(
            crate::key::KeySlice::from_slice(&encoded_key),
            prefixed.as_slice(),
        )])?;
        mvcc.publish_commit_ts(commit_ts)?;

        Ok(commit_ts)
    }

    #[test]
    fn test_mvcc_inner_new() {
        let mvcc = LsmMvccInner::new(0);
        assert_eq!(mvcc.latest_commit_ts(), 0);
        assert_eq!(mvcc.read_ts(), 0);
        assert_eq!(mvcc.watermark(), 0); // no readers → returns latest_commit_ts
    }

    #[test]
    fn test_mvcc_inner_write() {
        let mvcc = LsmMvccInner::new(0);
        let memtable = crate::mem_table::MemTable::create(0, false);
        test_write(&mvcc, b"key1", b"val1", &memtable).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 1);
        test_write(&mvcc, b"key1", b"val2", &memtable).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 2);
        // Both versions should be in the memtable (use versioned lookup
        // which matches the bloom filter's decoded-user-key hashing)
        // Verify memtable is not empty
        assert!(
            !memtable.is_empty(),
            "memtable should have entries after write"
        );
        let v2 = memtable.get_versioned(b"key1", 2);
        assert!(
            v2.is_some(),
            "ts=2 version should exist, commit_ts={}",
            mvcc.latest_commit_ts()
        );
        assert_eq!(v2.unwrap().as_ref(), b"val2");
    }

    #[test]
    fn test_mvcc_inner_update_commit_ts() {
        let mvcc = LsmMvccInner::new(0);
        assert!(mvcc.update_commit_ts(100));
        assert_eq!(mvcc.latest_commit_ts(), 100);
        assert_eq!(mvcc.read_ts(), 100);
    }

    #[test]
    fn test_advance_ts_never_regresses() {
        let mvcc = LsmMvccInner::new(0);
        // Simulate concurrent writers finishing out of order:
        // Writer B (ts=7) finishes before Writer A (ts=6).
        assert!(mvcc.advance_ts(7));
        assert!(mvcc.advance_ts(6)); // must NOT regress
        assert_eq!(mvcc.latest_commit_ts(), 7);
        assert_eq!(mvcc.read_ts(), 7);

        // Same for update_commit_ts
        assert!(mvcc.update_commit_ts(5)); // must NOT regress
        assert_eq!(mvcc.latest_commit_ts(), 7);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 8);
    }

    #[test]
    fn commit_reservations_are_unique_under_concurrency() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        let barrier = Arc::new(Barrier::new(8));
        let mut workers = Vec::new();
        for _ in 0..8 {
            let mvcc = Arc::clone(&mvcc);
            let barrier = Arc::clone(&barrier);
            workers.push(std::thread::spawn(move || {
                barrier.wait();

                mvcc.reserve_commit_ts().unwrap()
            }));
        }
        let mut timestamps: Vec<_> = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect();
        timestamps.sort_unstable();
        assert_eq!(timestamps, (1..=8).collect::<Vec<_>>());
    }

    #[test]
    fn pitr_recorded_at_clamps_wall_clock_rollback() {
        let mvcc = LsmMvccInner::new(0);
        let later = std::time::UNIX_EPOCH + std::time::Duration::from_secs(10);
        let earlier = std::time::UNIX_EPOCH + std::time::Duration::from_secs(5);
        let high_water = mvcc.next_pitr_recorded_at(later).unwrap();
        assert_eq!(mvcc.next_pitr_recorded_at(earlier).unwrap(), high_water);
        assert_eq!(
            mvcc.next_pitr_recorded_at(later + std::time::Duration::from_nanos(1))
                .unwrap(),
            crate::pitr::RecordedAt { secs: 10, nanos: 1 }
        );
    }

    #[test]
    fn next_pitr_recorded_at_concurrent_monotonic_and_overflow_fallback() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        std::thread::scope(|scope| {
            for t in 0..4u64 {
                let mvcc = Arc::clone(&mvcc);
                scope.spawn(move || {
                    let mut prev = crate::pitr::RecordedAt { secs: 0, nanos: 0 };
                    for step in 1..=64u64 {
                        let ts = std::time::UNIX_EPOCH
                            + std::time::Duration::from_secs(100 + step)
                            + std::time::Duration::from_nanos(t);
                        let next = mvcc.next_pitr_recorded_at(ts).unwrap();
                        assert!(next >= prev);
                        prev = next;
                    }
                });
            }
        });
        assert_eq!(
            mvcc.next_pitr_recorded_at(std::time::UNIX_EPOCH).unwrap(),
            crate::pitr::RecordedAt {
                secs: 164,
                nanos: 3
            }
        );

        let overflow = std::time::UNIX_EPOCH + std::time::Duration::from_secs(u64::MAX / 1_000);
        let high = mvcc.next_pitr_recorded_at(overflow).unwrap();
        assert_eq!(
            mvcc.next_pitr_recorded_at(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1))
                .unwrap(),
            high
        );
    }

    #[test]
    fn publication_frontier_waits_for_earlier_timestamp() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 2);
        let (finished_tx, finished_rx) = mpsc::channel();
        let follower = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || {
                mvcc.publish_commit_ts(2).unwrap();
                finished_tx.send(()).unwrap();
            })
        };
        assert!(
            finished_rx
                .recv_timeout(std::time::Duration::from_millis(20))
                .is_err()
        );
        mvcc.publish_commit_ts(1).unwrap();
        finished_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .unwrap();
        follower.join().unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 2);
    }

    #[test]
    fn barrier_drains_a_commit_published_without_ordering() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        // A commit taken on the unordered path and not yet published.
        let commit_ts = mvcc.reserve_commit_ts().unwrap();
        let capture = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.stop_commit_admission_and_capture())
        };
        // The barrier closes admission before it drains, so a new write is
        // refused while the in-flight one is still outstanding.
        while mvcc.commit_admission_is_open() {
            std::hint::spin_loop();
        }
        assert!(mvcc.reserve_commit_ts().is_err());
        // The in-flight commit still completes, and the captured boundary is
        // its timestamp: the barrier drained it rather than racing past it.
        mvcc.publish_commit_ts(commit_ts).unwrap();
        assert_eq!(capture.join().unwrap().unwrap(), Some(commit_ts));
        // Publication is ordered from here on.
        mvcc.resume_commit_admission();
        let next = mvcc.reserve_commit_ts().unwrap();
        assert_eq!(next, commit_ts + 1);
        mvcc.publish_commit_ts(next).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), next);
    }

    #[test]
    fn step2a_await_publication_spin_success_retires_via_caller() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        let ts1 = mvcc.reserve_commit_ts().unwrap();
        let ts2 = mvcc.reserve_commit_ts().unwrap();
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 2);

        // Publish ts2 first so it registers in ready, then immediately publish ts1.
        // We also test await_publication directly when frontier is already past commit_ts
        // to deterministically exercise PublicationWaitOutcome::SpinCompleted.
        mvcc.publish_commit_ts(ts1).unwrap();
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 1);

        // Simulate a caller whose spin loop observes frontier > ts2.
        {
            let mut publication = mvcc.publication.lock();
            publication.ready.insert(ts2);
            mvcc.advance_ready_publications(&mut publication);
        }
        #[cfg(feature = "bench")]
        let outcome = mvcc.await_publication(ts2, None).unwrap();
        #[cfg(not(feature = "bench"))]
        let outcome = mvcc.await_publication(ts2).unwrap();
        assert_eq!(outcome, PublicationWaitOutcome::SpinCompleted);
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 1);
        {
            let publication = mvcc.publication.lock();
            mvcc.finish_publication_locked(&publication);
        }
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn step2a_await_publication_condvar_wait_retires_once_without_double_retire() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        let ts1 = mvcc.reserve_commit_ts().unwrap();
        let ts2 = mvcc.reserve_commit_ts().unwrap();
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 2);

        let waiter = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.publish_commit_ts(ts2))
        };
        wait_for_ready(&mvcc, 1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !mvcc.publication.lock().parked_publishers.contains_key(&ts2) {
            assert!(std::time::Instant::now() < deadline, "waiter did not park");
            std::thread::yield_now();
        }

        mvcc.publish_commit_ts(ts1).unwrap();
        waiter.join().unwrap().unwrap();
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 0);
        assert_eq!(mvcc.latest_commit_ts(), ts2);
    }

    #[test]
    fn step2a_poison_during_condvar_wait_does_not_retire_failed_reservation() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        let ts1 = mvcc.reserve_commit_ts().unwrap();
        let ts2 = mvcc.reserve_commit_ts().unwrap();
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 2);

        let waiter = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.publish_commit_ts(ts2))
        };
        wait_for_ready(&mvcc, 1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !mvcc.publication.lock().parked_publishers.contains_key(&ts2) {
            assert!(std::time::Instant::now() < deadline, "waiter did not park");
            std::thread::yield_now();
        }

        mvcc.poison_commit_ts(ts1);
        assert!(waiter.join().unwrap().is_err());
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn step2a_barrier_closed_last_waiter_retires_and_wakes_barrier() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        let ts1 = mvcc.reserve_commit_ts().unwrap();
        let ts2 = mvcc.reserve_commit_ts().unwrap();

        let waiter = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.publish_commit_ts(ts2))
        };
        wait_for_ready(&mvcc, 1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !mvcc.publication.lock().parked_publishers.contains_key(&ts2) {
            assert!(std::time::Instant::now() < deadline, "waiter did not park");
            std::thread::yield_now();
        }

        let barrier = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.stop_commit_admission_and_capture())
        };
        while mvcc.commit_admission_is_open() {
            std::hint::spin_loop();
        }

        mvcc.publish_commit_ts(ts1).unwrap();
        waiter.join().unwrap().unwrap();
        assert_eq!(barrier.join().unwrap().unwrap(), Some(ts2));
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn publication_signal_retains_notification_sent_before_wait() {
        let signal = PublicationSignal::default();
        signal.notify();
        assert!(!signal.wait_timed_out());
        assert!(signal.wait_timed_out());
    }

    #[test]
    fn publication_signal_preserves_caller_park_token() {
        std::thread::spawn(|| {
            let signal = PublicationSignal::default();
            std::thread::current().unpark();
            signal.wait_timed_out();
            let started = std::time::Instant::now();
            std::thread::park_timeout(std::time::Duration::from_secs(2));
            assert!(started.elapsed() < std::time::Duration::from_secs(1));
        })
        .join()
        .unwrap();
    }

    #[test]
    fn cancel_admitted_commit_wakes_parked_synchronous_publisher() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        let ts1 = mvcc.reserve_commit_ts().unwrap();
        let ts2 = mvcc.reserve_commit_ts().unwrap();

        let waiter = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.publish_commit_ts(ts2))
        };
        wait_for_ready(&mvcc, 1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !mvcc.publication.lock().parked_publishers.contains_key(&ts2) {
            assert!(std::time::Instant::now() < deadline, "waiter did not park");
            std::thread::yield_now();
        }

        mvcc.cancel_admitted_commit(ts1);
        assert!(waiter.join().unwrap().is_err());
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn parked_publisher_handles_spurious_unpark_and_cross_instance_isolation() {
        let mvcc_a = Arc::new(LsmMvccInner::new(0));
        let mvcc_b = Arc::new(LsmMvccInner::new(0));
        let ts1 = mvcc_a.reserve_commit_ts().unwrap();
        let ts2 = mvcc_a.reserve_commit_ts().unwrap();

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let waiter = {
            let mvcc_a = Arc::clone(&mvcc_a);
            std::thread::spawn(move || {
                // Pre-arm this thread's park token before entering await_publication.
                std::thread::current().unpark();
                let res = mvcc_a.publish_commit_ts(ts2);
                let started = std::time::Instant::now();
                std::thread::park_timeout(std::time::Duration::from_secs(2));
                assert!(started.elapsed() < std::time::Duration::from_secs(1));
                let _ = done_tx.send(res);
            })
        };

        wait_for_ready(&mvcc_a, 1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !mvcc_a
            .publication
            .lock()
            .parked_publishers
            .contains_key(&ts2)
        {
            assert!(std::time::Instant::now() < deadline, "waiter did not park");
            std::thread::yield_now();
        }

        // A prearmed caller token and activity on independent mvcc_b must not
        // prematurely complete ts2 on mvcc_a.
        let b1 = mvcc_b.reserve_commit_ts().unwrap();
        mvcc_b.publish_commit_ts(b1).unwrap();
        assert!(
            done_rx
                .recv_timeout(std::time::Duration::from_millis(20))
                .is_err()
        );

        mvcc_a.publish_commit_ts(ts1).unwrap();
        done_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .unwrap()
            .unwrap();
        waiter.join().unwrap();
        assert_eq!(mvcc_a.in_flight.load(Ordering::SeqCst), 0);
        assert_eq!(mvcc_a.latest_commit_ts(), ts2);
    }

    fn wait_for_ready(mvcc: &LsmMvccInner, count: usize) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);

        while mvcc.publication.lock().ready.len() != count {
            assert!(
                std::time::Instant::now() < deadline,
                "publishers did not become ready"
            );
            std::thread::yield_now();
        }
    }

    #[test]
    fn ready_publications_advance_together_after_a_retired_gap() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        for timestamp in 1..=4 {
            assert_eq!(mvcc.reserve_commit_ts().unwrap(), timestamp);
        }
        let followers: Vec<_> = (3..=4)
            .map(|timestamp| {
                let mvcc = Arc::clone(&mvcc);

                std::thread::spawn(move || mvcc.publish_commit_ts(timestamp).unwrap())
            })
            .collect();
        wait_for_ready(&mvcc, 2);
        assert_eq!(mvcc.latest_commit_ts(), 0);
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 4);
        mvcc.publish_commit_ts(1).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 1);
        mvcc.retire_commit_ts(2);
        assert_eq!(mvcc.latest_commit_ts(), 4);
        for follower in followers {
            follower.join().unwrap();
        }
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 0);
        assert_eq!(mvcc.stop_commit_admission_and_capture().unwrap(), Some(4));
    }

    #[test]
    fn ready_publications_stop_at_poison_and_preserve_the_earlier_prefix() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        for _ in 0..4 {
            mvcc.reserve_commit_ts().unwrap();
        }
        let earlier = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.publish_commit_ts(2))
        };
        let later = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.publish_commit_ts(4))
        };
        wait_for_ready(&mvcc, 2);
        mvcc.poison_commit_ts(3);
        // Retirement before the poison boundary must still release the ready prefix.
        mvcc.retire_commit_ts(1);
        earlier.join().unwrap().unwrap();
        assert!(later.join().unwrap().is_err());
        assert_eq!(mvcc.latest_commit_ts(), 2);
        assert_eq!(mvcc.frontier.load(Ordering::Acquire), 3);
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 2);
        assert!(mvcc.stop_commit_admission_and_capture().is_err());
    }

    #[test]
    fn ready_publication_barrier_waits_for_the_missing_head() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        for _ in 0..64 {
            mvcc.reserve_commit_ts().unwrap();
        }
        let followers: Vec<_> = (2..=64)
            .map(|timestamp| {
                let mvcc = Arc::clone(&mvcc);

                std::thread::spawn(move || mvcc.publish_commit_ts(timestamp).unwrap())
            })
            .collect();
        wait_for_ready(&mvcc, 63);
        let (captured_tx, captured_rx) = mpsc::channel();
        let barrier = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || {
                captured_tx
                    .send(mvcc.stop_commit_admission_and_capture())
                    .unwrap();
            })
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while mvcc.commit_admission_is_open() {
            assert!(std::time::Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert!(captured_rx.try_recv().is_err());
        assert_eq!(mvcc.latest_commit_ts(), 0);
        mvcc.publish_commit_ts(1).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 64);
        assert_eq!(
            captured_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap()
                .unwrap(),
            Some(64)
        );
        for follower in followers {
            follower.join().unwrap();
        }
        barrier.join().unwrap();
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn retired_timestamp_unblocks_the_next_publication() {
        let mvcc = LsmMvccInner::new(0);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 2);
        mvcc.retire_commit_ts(1);
        mvcc.publish_commit_ts(2).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 2);
    }

    #[test]
    fn recovery_timestamp_update_waits_for_live_reservations() {
        let mvcc = LsmMvccInner::new(0);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
        assert!(!mvcc.update_commit_ts(100));
        assert_eq!(mvcc.latest_commit_ts(), 0);
        mvcc.retire_commit_ts(1);
        assert!(mvcc.update_commit_ts(100));
        assert_eq!(mvcc.latest_commit_ts(), 100);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 101);
    }

    #[test]
    fn unknown_wal_durability_poisons_commit_sequencer() {
        let mvcc = LsmMvccInner::new(0);
        let commit_ts = mvcc.reserve_commit_ts().unwrap();
        mvcc.poison_commit_ts(commit_ts);
        assert!(mvcc.reserve_commit_ts().is_err());
        assert!(mvcc.publish_commit_ts(commit_ts).is_err());
        assert_eq!(mvcc.latest_commit_ts(), 0);
        assert!(!mvcc.update_commit_ts(100));
    }

    #[test]
    fn commit_timestamp_exhaustion_is_reported() {
        let mvcc = LsmMvccInner::new(u64::MAX);
        assert!(mvcc.reserve_commit_ts().is_err());
        assert_eq!(mvcc.latest_commit_ts(), u64::MAX);
    }

    // --- ReadGuard tests ---

    #[test]
    fn test_read_guard_registers_in_watermark() {
        let mvcc = Arc::new(LsmMvccInner::new(50));
        let memtable = crate::mem_table::MemTable::create(0, false);
        test_write(&mvcc, b"k", b"v", &memtable).unwrap(); // ts=51

        // Create guard at ts=51 while latest is still 51
        let guard = mvcc.new_read_guard();
        assert_eq!(guard.read_ts(), 51);
        // Watermark should be 51 (registered reader), not 51 (latest fallback)
        // Both happen to be 51 here, but the reader IS registered
        assert_eq!(mvcc.watermark.watermark(), Some(51));
    }

    #[test]
    fn test_read_guard_drop_unregisters() {
        let mvcc = Arc::new(LsmMvccInner::new(50));
        let memtable = crate::mem_table::MemTable::create(0, false);

        {
            let _guard = mvcc.new_read_guard(); // read_ts=50
            test_write(&mvcc, b"k", b"v1", &memtable).unwrap(); // ts=51
            test_write(&mvcc, b"k", b"v2", &memtable).unwrap(); // ts=52
            // Guard is still alive at ts=50, so watermark is 50
            assert_eq!(mvcc.watermark(), 50);
        }
        // After guard drops, no readers → watermark falls back to latest (52)
        assert_eq!(mvcc.watermark(), 52);
    }

    #[test]
    fn test_read_guard_multiple_readers() {
        let mvcc = Arc::new(LsmMvccInner::new(50));
        // Write to advance the timestamp
        let memtable = crate::mem_table::MemTable::create(0, false);
        test_write(&mvcc, b"k", b"v1", &memtable).unwrap(); // ts=51
        test_write(&mvcc, b"k", b"v2", &memtable).unwrap(); // ts=52

        let guard_old = ReadGuard::new_latest(Arc::clone(&mvcc)); // read_ts=52
        test_write(&mvcc, b"k", b"v3", &memtable).unwrap(); // ts=53
        let guard_new = ReadGuard::new_latest(Arc::clone(&mvcc)); // read_ts=53

        // Watermark should be the oldest reader (52)
        assert_eq!(mvcc.watermark(), 52);

        drop(guard_old);
        // Now the only reader is at 53
        assert_eq!(mvcc.watermark(), 53);

        drop(guard_new);
        // No readers → falls back to latest_commit_ts (53)
        assert_eq!(mvcc.watermark(), 53);
    }

    #[test]
    fn test_read_guard_duplicate_ts() {
        let mvcc = Arc::new(LsmMvccInner::new(10));
        let guard1 = ReadGuard::new_latest(Arc::clone(&mvcc));
        let guard2 = ReadGuard::new_latest(Arc::clone(&mvcc));

        // Both guards have the same read_ts=10, refcount=2
        assert_eq!(guard1.read_ts(), 10);
        assert_eq!(guard2.read_ts(), 10);
        assert_eq!(mvcc.watermark(), 10);

        drop(guard1);
        // Still one reader at ts=10
        assert_eq!(mvcc.watermark(), 10);

        drop(guard2);
        // No readers → falls back to latest_commit_ts
        assert_eq!(mvcc.watermark(), 10);
    }

    #[test]
    fn test_read_guard_watermark_pins_after_write() {
        let mvcc = Arc::new(LsmMvccInner::new(100));
        let guard = mvcc.new_read_guard(); // read_ts=100
        assert_eq!(guard.read_ts(), 100);

        // Advance the timestamp — watermark should stay pinned at 100
        let memtable = crate::mem_table::MemTable::create(0, false);
        test_write(&mvcc, b"k", b"v1", &memtable).unwrap(); // ts=101
        test_write(&mvcc, b"k", b"v2", &memtable).unwrap(); // ts=102
        assert_eq!(mvcc.watermark(), 100);

        // After dropping the guard, watermark advances to latest
        drop(guard);
        assert_eq!(mvcc.watermark(), 102);
    }

    #[test]
    fn test_can_publish_filter_deletion_requires_no_active_readers() {
        let mvcc = Arc::new(LsmMvccInner::new(7));
        assert!(mvcc.can_publish_filter_deletion());

        let guard = mvcc.new_read_guard();
        assert!(!mvcc.can_publish_filter_deletion());
        drop(guard);

        assert!(mvcc.can_publish_filter_deletion());
    }

    #[test]
    fn test_txn_put_get_local() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path(),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let txn = engine.new_txn().unwrap();
        txn.put(b"name", b"alice").unwrap();
        assert_eq!(
            txn.get(b"name").unwrap(),
            Some(Bytes::from_static(b"alice"))
        );
        // Not committed yet — engine shouldn't see it.
        assert_eq!(engine.get(b"name").unwrap(), None);
    }

    #[test]
    fn test_txn_delete_local() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path(),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let txn = engine.new_txn().unwrap();
        txn.put(b"k", b"v").unwrap();
        assert_eq!(txn.get(b"k").unwrap(), Some(Bytes::from_static(b"v")));
        txn.delete(b"k").unwrap();
        assert_eq!(txn.get(b"k").unwrap(), None);
    }

    #[test]
    fn test_txn_commit_visible() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path(),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let txn = engine.new_txn().unwrap();
        txn.put(b"k", b"v").unwrap();
        txn.commit().unwrap();
        // After commit, engine should see the value.
        assert_eq!(engine.get(b"k").unwrap(), Some(Bytes::from_static(b"v")));
    }

    #[test]
    fn test_txn_double_commit_fails() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path(),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let txn = engine.new_txn().unwrap();
        txn.put(b"k", b"v").unwrap();
        txn.commit().unwrap();
        assert!(txn.commit().is_err());
    }

    #[test]
    fn test_txn_snapshot_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path(),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        // Write initial value.
        engine.put(b"k", b"v1").unwrap();
        // Start txn — should see v1 at its snapshot.
        let txn = engine.new_txn().unwrap();
        assert_eq!(txn.get(b"k").unwrap(), Some(Bytes::from_static(b"v1")));
        // Write a new value outside the txn.
        engine.put(b"k", b"v2").unwrap();
        // Txn should still see v1 (snapshot isolation).
        assert_eq!(txn.get(b"k").unwrap(), Some(Bytes::from_static(b"v1")));
    }

    #[test]
    fn test_txn_local_writes_shadow_engine() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path(),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"k", b"engine_val").unwrap();
        let txn = engine.new_txn().unwrap();
        txn.put(b"k", b"txn_val").unwrap();
        // Local write should shadow engine value.
        assert_eq!(txn.get(b"k").unwrap(), Some(Bytes::from_static(b"txn_val")));
    }

    // --- OCC (Optimistic Concurrency Control) tests ---

    fn serializable_opts() -> crate::lsm_storage::LsmStorageOptions {
        crate::lsm_storage::LsmStorageOptions {
            serializable: true,
            ..crate::lsm_storage::LsmStorageOptions::default_for_test()
        }
    }

    #[test]
    fn test_occ_read_write_conflict() {
        // txn reads k, writes other; non-txn writes k after txn's read_ts -> conflict
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        engine.put(b"k", b"v0").unwrap();
        let txn = engine.new_txn().unwrap();
        // Read k — records k in read_set.
        assert_eq!(txn.get(b"k").unwrap(), Some(Bytes::from_static(b"v0")));
        // Write something else so write_set is non-empty (triggers OCC check).
        txn.put(b"other", b"v").unwrap();
        // Non-transactional write to k after txn's read_ts.
        engine.put(b"k", b"v1").unwrap();
        // Commit should fail: committed_txn {"k"} ∩ read_set {"k"} ≠ ∅.
        assert!(txn.commit().is_err());
    }

    #[test]
    fn test_occ_no_conflict_different_keys() {
        // txn reads k1, non-txn writes k2, txn commits -> ok
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        engine.put(b"k1", b"v0").unwrap();
        engine.put(b"k2", b"v0").unwrap();
        let txn = engine.new_txn().unwrap();
        assert_eq!(txn.get(b"k1").unwrap(), Some(Bytes::from_static(b"v0")));
        engine.put(b"k2", b"v1").unwrap();
        assert!(txn.commit().is_ok());
    }

    #[test]
    fn test_occ_no_conflict_before_read_ts() {
        // txn reads k, non-txn writes k before txn's read_ts, txn commits -> ok
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        engine.put(b"k", b"v0").unwrap();
        // write happens before txn starts
        engine.put(b"k", b"v1").unwrap();
        let txn = engine.new_txn().unwrap();
        assert_eq!(txn.get(b"k").unwrap(), Some(Bytes::from_static(b"v1")));
        // No writes after txn's read_ts — no conflict.
        assert!(txn.commit().is_ok());
    }

    #[test]
    fn test_occ_negative_read_recorded() {
        // get returns None, txn writes something else, non-txn inserts key -> conflict
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        let txn = engine.new_txn().unwrap();
        // Key doesn't exist — still recorded in read_set.
        assert_eq!(txn.get(b"new_key").unwrap(), None);
        // Write something else so write_set is non-empty (triggers OCC check).
        txn.put(b"other", b"v").unwrap();
        // Non-transactional insert after txn's read_ts.
        engine.put(b"new_key", b"val").unwrap();
        // Should conflict: committed_txn {"new_key"} ∩ read_set {"new_key", "other"} ≠ ∅.
        assert!(txn.commit().is_err());
    }

    #[test]
    fn test_occ_negative_read_tombstoned_key() {
        // Reading a tombstoned key (deleted) records a negative read.
        // If another writer inserts that key after read_ts, commit aborts.
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();

        // Write then delete — key is tombstoned.
        engine.put(b"dead_key", b"v1").unwrap();
        engine.delete(b"dead_key").unwrap();

        // Start txn — get returns None (tombstoned), still recorded in read_set.
        let txn = engine.new_txn().unwrap();
        assert_eq!(txn.get(b"dead_key").unwrap(), None);
        // Write something else so write_set is non-empty.
        txn.put(b"other", b"v").unwrap();

        // Non-transactional insert after txn's read_ts.
        engine.put(b"dead_key", b"resurrected").unwrap();

        // Should conflict: committed_txn {"dead_key"} ∩ read_set {"dead_key", "other"} ≠ ∅.
        assert!(txn.commit().is_err());
    }

    #[test]
    fn test_occ_scan_rejected_for_serializable() {
        // scan() is not supported for serializable transactions until
        // phantom/range predicate tracking is implemented.
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        engine.put(b"a", b"1").unwrap();
        let txn = engine.new_txn().unwrap();
        assert!(
            txn.scan(
                std::ops::Bound::Included(b"a".as_slice()),
                std::ops::Bound::Included(b"z".as_slice()),
            )
            .is_err()
        );
    }

    #[test]
    fn test_occ_mutation_after_commit() {
        // put/delete after commit -> error
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        let txn = engine.new_txn().unwrap();
        txn.put(b"k", b"v").unwrap();
        txn.commit().unwrap();
        assert!(txn.put(b"k2", b"v2").is_err());
        assert!(txn.delete(b"k").is_err());
        assert!(txn.get(b"k").is_err());
    }

    #[test]
    fn test_occ_read_only_commits() {
        // read-only txn skips conflict detection
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        engine.put(b"k", b"v").unwrap();
        let txn = engine.new_txn().unwrap();
        txn.get(b"k").unwrap();
        // No writes in txn — commit should succeed even with concurrent writes.
        engine.put(b"k", b"v2").unwrap();
        assert!(txn.commit().is_ok());
    }

    #[test]
    fn test_occ_two_txns_write_same_key() {
        // txn1 and txn2 both read k, both write k; txn1 commits first, txn2 conflicts.
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        engine.put(b"k", b"v0").unwrap();
        let txn1 = engine.new_txn().unwrap();
        let txn2 = engine.new_txn().unwrap();
        txn1.get(b"k").unwrap();
        txn2.get(b"k").unwrap();
        txn1.put(b"k", b"v1").unwrap();
        txn2.put(b"k", b"v2").unwrap();
        assert!(txn1.commit().is_ok());
        // txn2's read_set {"k"} intersects txn1's committed write_set {"k"}.
        assert!(txn2.commit().is_err());
    }

    #[test]
    fn test_occ_read_then_conflicting_txn_write() {
        // txn1 reads k; txn2 writes k and commits; txn1 writes k and tries to commit.
        // Conflict: txn2's write_set {"k"} intersects txn1's read_set {"k"}.
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        engine.put(b"k", b"v0").unwrap();
        let txn1 = engine.new_txn().unwrap();
        let txn2 = engine.new_txn().unwrap();
        txn1.get(b"k").unwrap();
        txn2.put(b"k", b"v2").unwrap();
        assert!(txn2.commit().is_ok());
        txn1.put(b"k", b"v1").unwrap();
        assert!(txn1.commit().is_err());
    }
}

#[cfg(test)]
mod native_async_tests {
    use super::*;
    use std::{
        future::{Future, poll_fn},
        task::Poll,
    };

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_publication_waits_for_the_contiguous_prefix() {
        for retire in [false, true] {
            let mvcc = LsmMvccInner::new(0);
            assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
            assert_eq!(mvcc.reserve_commit_ts().unwrap(), 2);
            let publish = mvcc.publish_commit_ts_async(2);
            tokio::pin!(publish);
            poll_fn(|cx| {
                assert!(publish.as_mut().poll(cx).is_pending());

                Poll::Ready(())
            })
            .await;
            assert_eq!(mvcc.latest_commit_ts(), 0);
            if retire {
                mvcc.retire_commit_ts(1);
            } else {
                mvcc.publish_commit_ts(1).unwrap();
            }
            publish.await.unwrap();
            assert_eq!(mvcc.latest_commit_ts(), 2);
            assert_eq!(mvcc.in_flight.load(Ordering::Acquire), 0);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_publication_poison_wakes_later_waiters_and_preserves_predecessors() {
        let mvcc = LsmMvccInner::new(0);
        mvcc.reserve_commit_ts().unwrap();
        mvcc.reserve_commit_ts().unwrap();
        let publish = mvcc.publish_commit_ts_async(2);
        tokio::pin!(publish);
        poll_fn(|cx| {
            assert!(publish.as_mut().poll(cx).is_pending());

            Poll::Ready(())
        })
        .await;
        mvcc.poison_commit_ts(2);
        mvcc.publish_commit_ts(1).unwrap();
        assert!(publish.await.is_err());
        assert_eq!(mvcc.latest_commit_ts(), 1);
        assert_eq!(mvcc.in_flight.load(Ordering::Acquire), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_publication_in_order_fast_path_uses_single_lock_and_completes_synchronously()
     {
        let mvcc = LsmMvccInner::new(0);
        #[cfg(feature = "bench")]
        mvcc.set_benchmark_publication_sample_every(1);

        for expected_ts in 1..=3 {
            assert_eq!(mvcc.reserve_commit_ts().unwrap(), expected_ts);
            let before = crate::wal::mutex_diagnostics::test_thread_acquisition_count(
                crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
            );
            let publish = mvcc.publish_commit_ts_async(expected_ts);
            tokio::pin!(publish);
            poll_fn(|cx| {
                match publish.as_mut().poll(cx) {
                    Poll::Ready(Ok(())) => {}
                    other => {
                        panic!("expected immediate completion for ts={expected_ts}, got {other:?}")
                    }
                }
                Poll::Ready(())
            })
            .await;
            let after = crate::wal::mutex_diagnostics::test_thread_acquisition_count(
                crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
            );
            assert_eq!(after - before, 1);
            assert_eq!(mvcc.latest_commit_ts(), expected_ts);
        }

        assert_eq!(mvcc.in_flight.load(Ordering::Acquire), 0);
        #[cfg(feature = "bench")]
        {
            let counters = mvcc.benchmark_publication_diagnostics().async_counters;
            assert_eq!(
                counters,
                AsyncMvccPublicationCounters {
                    calls: 3,
                    fast_path_already_published: 0,
                    fast_path_in_order: 3,
                    slow_path_entries: 0,
                    lock_acquisitions: 3,
                    repeat_lock_acquisitions: 0,
                    notification_waits: 0,
                    spurious_wakeups: 0,
                }
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_publication_out_of_order_counts_spurious_wakeups() {
        let mvcc = LsmMvccInner::new(0);
        #[cfg(feature = "bench")]
        mvcc.set_benchmark_publication_sample_every(1);

        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 2);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 3);

        let publish_3 = mvcc.publish_commit_ts_async(3);
        tokio::pin!(publish_3);
        poll_fn(|cx| {
            assert!(publish_3.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;

        mvcc.publish_commit_ts_async(1).await.unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 1);
        poll_fn(|cx| {
            assert!(publish_3.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;

        mvcc.publish_commit_ts_async(2).await.unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 3);
        poll_fn(|cx| {
            match publish_3.as_mut().poll(cx) {
                Poll::Ready(Ok(())) => {}
                other => panic!("expected ts=3 completion after ts=2, got {other:?}"),
            }
            Poll::Ready(())
        })
        .await;

        assert_eq!(mvcc.in_flight.load(Ordering::Acquire), 0);
        #[cfg(feature = "bench")]
        {
            let counters = mvcc.benchmark_publication_diagnostics().async_counters;
            assert_eq!(
                counters,
                AsyncMvccPublicationCounters {
                    calls: 3,
                    fast_path_already_published: 0,
                    fast_path_in_order: 2,
                    slow_path_entries: 1,
                    lock_acquisitions: 5,
                    repeat_lock_acquisitions: 2,
                    notification_waits: 2,
                    spurious_wakeups: 1,
                }
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_publication_slow_path_registration_uses_single_lock_without_lost_wakeup()
    {
        let mvcc = LsmMvccInner::new(0);
        #[cfg(feature = "bench")]
        mvcc.set_benchmark_publication_sample_every(1);

        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 2);

        let before_register = crate::wal::mutex_diagnostics::test_thread_acquisition_count(
            crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
        );
        let publish_2 = mvcc.publish_commit_ts_async(2);
        tokio::pin!(publish_2);
        poll_fn(|cx| {
            assert!(publish_2.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        let after_register = crate::wal::mutex_diagnostics::test_thread_acquisition_count(
            crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
        );
        assert_eq!(after_register - before_register, 1);

        mvcc.publish_commit_ts_async(1).await.unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 2);

        let before_wake = crate::wal::mutex_diagnostics::test_thread_acquisition_count(
            crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
        );
        poll_fn(|cx| {
            match publish_2.as_mut().poll(cx) {
                Poll::Ready(Ok(())) => {}
                other => panic!("expected ts=2 completion after ts=1, got {other:?}"),
            }
            Poll::Ready(())
        })
        .await;
        let after_wake = crate::wal::mutex_diagnostics::test_thread_acquisition_count(
            crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
        );
        assert_eq!(after_wake - before_wake, 1);
        assert_eq!(mvcc.in_flight.load(Ordering::Acquire), 0);

        #[cfg(feature = "bench")]
        {
            let counters = mvcc.benchmark_publication_diagnostics().async_counters;
            assert_eq!(
                counters,
                AsyncMvccPublicationCounters {
                    calls: 2,
                    fast_path_already_published: 0,
                    fast_path_in_order: 1,
                    slow_path_entries: 1,
                    lock_acquisitions: 3,
                    repeat_lock_acquisitions: 1,
                    notification_waits: 1,
                    spurious_wakeups: 0,
                }
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_publication_slow_path_poison_and_cancellation_after_first_lock_register()
    {
        // Case 1: predecessor publishes before cancel_admitted_commit runs for
        // a dropped slow-path future; cancellation retires in_flight cleanly
        // without poisoning the sequencer.
        {
            let mvcc = LsmMvccInner::new(0);
            assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
            assert_eq!(mvcc.reserve_commit_ts().unwrap(), 2);

            let before = crate::wal::mutex_diagnostics::test_thread_acquisition_count(
                crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
            );
            {
                let publish_2 = mvcc.publish_commit_ts_async(2);
                tokio::pin!(publish_2);
                poll_fn(|cx| {
                    assert!(publish_2.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
            }
            let after = crate::wal::mutex_diagnostics::test_thread_acquisition_count(
                crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
            );
            assert_eq!(after - before, 1);

            mvcc.publish_commit_ts(1).unwrap();
            assert_eq!(mvcc.latest_commit_ts(), 2);
            mvcc.cancel_admitted_commit(2);
            assert_eq!(mvcc.in_flight.load(Ordering::Acquire), 0);
            mvcc.ensure_publication_healthy().unwrap();
        }

        // Case 2: cancel_admitted_commit runs before predecessor publishes; it
        // poisons at ts=2 and wakes parked ts=3 to Err without an extra lock.
        {
            let mvcc = LsmMvccInner::new(0);
            assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
            assert_eq!(mvcc.reserve_commit_ts().unwrap(), 2);
            assert_eq!(mvcc.reserve_commit_ts().unwrap(), 3);

            {
                let publish_2 = mvcc.publish_commit_ts_async(2);
                tokio::pin!(publish_2);
                poll_fn(|cx| {
                    assert!(publish_2.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
            }

            let before_3 = crate::wal::mutex_diagnostics::test_thread_acquisition_count(
                crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
            );
            let publish_3 = mvcc.publish_commit_ts_async(3);
            tokio::pin!(publish_3);
            poll_fn(|cx| {
                assert!(publish_3.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            let after_register_3 = crate::wal::mutex_diagnostics::test_thread_acquisition_count(
                crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
            );
            assert_eq!(after_register_3 - before_3, 1);

            mvcc.cancel_admitted_commit(2);
            poll_fn(|cx| {
                match publish_3.as_mut().poll(cx) {
                    Poll::Ready(Err(_)) => {}
                    other => panic!("expected Err for poisoned ts=3, got {other:?}"),
                }
                Poll::Ready(())
            })
            .await;
            let after_wake_3 = crate::wal::mutex_diagnostics::test_thread_acquisition_count(
                crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
            );
            assert_eq!(after_wake_3 - after_register_3, 1);

            mvcc.publish_commit_ts(1).unwrap();
            assert_eq!(mvcc.latest_commit_ts(), 1);
            assert!(mvcc.ensure_publication_healthy().is_err());
        }
    }

    struct TrackingWaker {
        mvcc: Arc<LsmMvccInner>,
        wakes: std::sync::atomic::AtomicUsize,
    }

    impl TrackingWaker {
        fn new(mvcc: &Arc<LsmMvccInner>) -> (std::task::Waker, Arc<Self>) {
            let state = Arc::new(Self {
                mvcc: Arc::clone(mvcc),
                wakes: std::sync::atomic::AtomicUsize::new(0),
            });
            (std::task::Waker::from(Arc::clone(&state)), state)
        }

        fn count(&self) -> usize {
            self.wakes.load(Ordering::SeqCst)
        }
    }

    impl std::task::Wake for TrackingWaker {
        fn wake(self: Arc<Self>) {
            assert!(
                self.mvcc.publication.try_lock().is_some(),
                "async Waker::wake() must execute outside self.publication"
            );
            self.wakes.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            assert!(
                self.mvcc.publication.try_lock().is_some(),
                "async Waker::wake_by_ref() must execute outside self.publication"
            );
            self.wakes.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn native_async_publication_targeted_wakeup_isolates_uncovered_waiters_and_wakes_outside_lock()
    {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        #[cfg(feature = "bench")]
        mvcc.set_benchmark_publication_sample_every(1);

        for expected in 1..=5 {
            assert_eq!(mvcc.reserve_commit_ts().unwrap(), expected);
        }

        let (waker_3, state_3) = TrackingWaker::new(&mvcc);
        let (waker_5, state_5) = TrackingWaker::new(&mvcc);
        let mut cx_3 = std::task::Context::from_waker(&waker_3);
        let mut cx_5 = std::task::Context::from_waker(&waker_5);

        let mut publish_3 = mvcc.publish_commit_ts_async(3);
        let mut publish_5 = mvcc.publish_commit_ts_async(5);
        assert!(
            std::pin::Pin::new(&mut publish_3)
                .poll(&mut cx_3)
                .is_pending()
        );
        assert!(
            std::pin::Pin::new(&mut publish_5)
                .poll(&mut cx_5)
                .is_pending()
        );

        // Publishing ts=1 advances frontier to 2: neither ts=3 nor ts=5 is covered.
        mvcc.publish_commit_ts(1).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 1);
        assert_eq!(state_3.count(), 0);
        assert_eq!(state_5.count(), 0);

        // Publishing ts=2 advances frontier past ts=3 (to 4): ONLY ts=3 wakes (outside lock).
        mvcc.publish_commit_ts(2).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 3);
        assert_eq!(state_3.count(), 1);
        assert_eq!(state_5.count(), 0);

        match std::pin::Pin::new(&mut publish_3).poll(&mut cx_3) {
            Poll::Ready(Ok(())) => {}
            other => panic!("expected ts=3 completion, got {other:?}"),
        }
        assert_eq!(state_5.count(), 0);

        #[cfg(feature = "bench")]
        {
            let counters = mvcc.benchmark_publication_diagnostics().async_counters;
            assert_eq!(
                counters,
                AsyncMvccPublicationCounters {
                    calls: 2,
                    fast_path_already_published: 0,
                    fast_path_in_order: 0,
                    slow_path_entries: 2,
                    lock_acquisitions: 3,
                    repeat_lock_acquisitions: 1,
                    notification_waits: 2,
                    spurious_wakeups: 0,
                }
            );
        }

        // Publishing ts=4 advances frontier past ts=5 (to 6): ts=5 wakes once outside lock.
        mvcc.publish_commit_ts(4).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 5);
        assert_eq!(state_5.count(), 1);

        match std::pin::Pin::new(&mut publish_5).poll(&mut cx_5) {
            Poll::Ready(Ok(())) => {}
            other => panic!("expected ts=5 completion, got {other:?}"),
        }
        assert_eq!(mvcc.in_flight.load(Ordering::Acquire), 0);
    }

    #[test]
    fn native_async_publication_spurious_repoll_replaces_waker_and_drop_cleans_up_waiter() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        #[cfg(feature = "bench")]
        mvcc.set_benchmark_publication_sample_every(1);

        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 2);

        let (waker_a, state_a) = TrackingWaker::new(&mvcc);
        let (waker_b, state_b) = TrackingWaker::new(&mvcc);
        let mut cx_a = std::task::Context::from_waker(&waker_a);
        let mut cx_b = std::task::Context::from_waker(&waker_b);

        let mut publish_2 = mvcc.publish_commit_ts_async(2);
        assert!(
            std::pin::Pin::new(&mut publish_2)
                .poll(&mut cx_a)
                .is_pending()
        );
        // Simulate a spurious runtime re-poll with a new waker.
        assert!(
            std::pin::Pin::new(&mut publish_2)
                .poll(&mut cx_b)
                .is_pending()
        );

        #[cfg(feature = "bench")]
        assert_eq!(
            mvcc.benchmark_publication_diagnostics()
                .async_counters
                .spurious_wakeups,
            1
        );

        mvcc.publish_commit_ts(1).unwrap();
        assert_eq!(state_a.count(), 0);
        assert_eq!(state_b.count(), 1);
        match std::pin::Pin::new(&mut publish_2).poll(&mut cx_b) {
            Poll::Ready(Ok(())) => {}
            other => panic!("expected ts=2 completion, got {other:?}"),
        }
        assert_eq!(mvcc.in_flight.load(Ordering::Acquire), 0);

        // Subcase 2: dropping a parked future removes its waiter entry so it is never woken.
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 3);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 4);
        let (waker_c, state_c) = TrackingWaker::new(&mvcc);
        let mut cx_c = std::task::Context::from_waker(&waker_c);
        {
            let mut publish_4 = mvcc.publish_commit_ts_async(4);
            assert!(
                std::pin::Pin::new(&mut publish_4)
                    .poll(&mut cx_c)
                    .is_pending()
            );
            assert!(
                mvcc.publication
                    .lock()
                    .parked_async_publishers
                    .contains_key(&4)
            );
        }
        assert!(
            !mvcc
                .publication
                .lock()
                .parked_async_publishers
                .contains_key(&4)
        );
        mvcc.publish_commit_ts(3).unwrap();
        assert_eq!(state_c.count(), 0);
        assert_eq!(mvcc.latest_commit_ts(), 4);
    }

    #[test]
    fn native_async_publication_poison_wakes_only_covered_async_waiters_outside_lock() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        for expected in 1..=4 {
            assert_eq!(mvcc.reserve_commit_ts().unwrap(), expected);
        }

        let (waker_2, state_2) = TrackingWaker::new(&mvcc);
        let (waker_4, state_4) = TrackingWaker::new(&mvcc);
        let mut cx_2 = std::task::Context::from_waker(&waker_2);
        let mut cx_4 = std::task::Context::from_waker(&waker_4);

        let mut publish_2 = mvcc.publish_commit_ts_async(2);
        let mut publish_4 = mvcc.publish_commit_ts_async(4);
        assert!(
            std::pin::Pin::new(&mut publish_2)
                .poll(&mut cx_2)
                .is_pending()
        );
        assert!(
            std::pin::Pin::new(&mut publish_4)
                .poll(&mut cx_4)
                .is_pending()
        );

        // Poison at ts=3 (via cancel_admitted_commit): ts=4 wakes outside lock; ts=2 stays parked.
        mvcc.cancel_admitted_commit(3);
        assert_eq!(state_2.count(), 0);
        assert_eq!(state_4.count(), 1);
        match std::pin::Pin::new(&mut publish_4).poll(&mut cx_4) {
            Poll::Ready(Err(_)) => {}
            other => panic!("expected Err for poisoned ts=4, got {other:?}"),
        }

        // Publishing ts=1 advances the healthy prefix through ts=2 and wakes ts=2 outside lock.
        mvcc.publish_commit_ts(1).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 2);
        assert_eq!(state_2.count(), 1);
        match std::pin::Pin::new(&mut publish_2).poll(&mut cx_2) {
            Poll::Ready(Ok(())) => {}
            other => panic!("expected Ok for healthy ts=2, got {other:?}"),
        }
    }

    struct DropCheckingWaker {
        mvcc: Arc<LsmMvccInner>,
        drops: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl DropCheckingWaker {
        fn waker(
            mvcc: &Arc<LsmMvccInner>,
        ) -> (std::task::Waker, Arc<std::sync::atomic::AtomicUsize>) {
            let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let state = Arc::new(Self {
                mvcc: Arc::clone(mvcc),
                drops: Arc::clone(&drops),
            });
            (std::task::Waker::from(state), drops)
        }
    }

    impl std::task::Wake for DropCheckingWaker {
        fn wake(self: Arc<Self>) {
            assert!(
                self.mvcc.publication.try_lock().is_some(),
                "async Waker::wake() must execute outside self.publication"
            );
        }

        fn wake_by_ref(self: &Arc<Self>) {
            assert!(
                self.mvcc.publication.try_lock().is_some(),
                "async Waker::wake_by_ref() must execute outside self.publication"
            );
        }
    }

    impl Drop for DropCheckingWaker {
        fn drop(&mut self) {
            assert!(
                self.mvcc.publication.try_lock().is_some(),
                "async Waker::drop() must execute outside self.publication"
            );
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn native_async_publication_waker_drop_runs_outside_publication_lock() {
        // Subcase 1: future cancellation drops removed Waker outside self.publication.
        let mvcc_cancel = Arc::new(LsmMvccInner::new(0));
        assert_eq!(mvcc_cancel.reserve_commit_ts().unwrap(), 1);
        assert_eq!(mvcc_cancel.reserve_commit_ts().unwrap(), 2);

        let (waker_cancel, drops_cancel) = DropCheckingWaker::waker(&mvcc_cancel);
        {
            let mut publish_2 = mvcc_cancel.publish_commit_ts_async(2);
            {
                let mut cx = std::task::Context::from_waker(&waker_cancel);
                assert!(
                    std::pin::Pin::new(&mut publish_2)
                        .poll(&mut cx)
                        .is_pending()
                );
            }
            drop(waker_cancel);
            assert_eq!(drops_cancel.load(Ordering::SeqCst), 0);
        }
        assert_eq!(drops_cancel.load(Ordering::SeqCst), 1);

        // Subcase 2: spurious re-poll replaces Waker and drops old Waker outside self.publication.
        let mvcc_replace = Arc::new(LsmMvccInner::new(0));
        assert_eq!(mvcc_replace.reserve_commit_ts().unwrap(), 1);
        assert_eq!(mvcc_replace.reserve_commit_ts().unwrap(), 2);

        let (waker_a, drops_a) = DropCheckingWaker::waker(&mvcc_replace);
        let (waker_b, drops_b) = DropCheckingWaker::waker(&mvcc_replace);
        let mut publish_2 = mvcc_replace.publish_commit_ts_async(2);
        {
            let mut cx_a = std::task::Context::from_waker(&waker_a);
            assert!(
                std::pin::Pin::new(&mut publish_2)
                    .poll(&mut cx_a)
                    .is_pending()
            );
        }
        drop(waker_a);
        assert_eq!(drops_a.load(Ordering::SeqCst), 0);

        {
            let mut cx_b = std::task::Context::from_waker(&waker_b);
            assert!(
                std::pin::Pin::new(&mut publish_2)
                    .poll(&mut cx_b)
                    .is_pending()
            );
        }
        assert_eq!(drops_a.load(Ordering::SeqCst), 1);
        drop(waker_b);
        assert_eq!(drops_b.load(Ordering::SeqCst), 0);

        mvcc_replace.publish_commit_ts(1).unwrap();
        assert_eq!(drops_b.load(Ordering::SeqCst), 1);

        let noop = std::task::Waker::noop();
        let mut cx_done = std::task::Context::from_waker(noop);
        match std::pin::Pin::new(&mut publish_2).poll(&mut cx_done) {
            Poll::Ready(Ok(())) => {}
            other => panic!("expected ts=2 completion, got {other:?}"),
        }
        assert_eq!(mvcc_replace.in_flight.load(Ordering::Acquire), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_publication_fast_path_wakes_closed_admission_barrier() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);

        let mvcc_barrier = Arc::clone(&mvcc);
        let barrier = std::thread::spawn(move || mvcc_barrier.stop_commit_admission_and_capture());

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while mvcc.publication.lock().waiters == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "barrier did not enter wait state"
            );
            std::thread::yield_now();
        }
        assert!(!mvcc.commit_admission_is_open());

        mvcc.publish_commit_ts_async(1).await.unwrap();
        let captured = barrier.join().unwrap().unwrap();
        assert_eq!(captured, Some(1));
        assert_eq!(mvcc.publication.lock().waiters, 0);
        assert_eq!(mvcc.in_flight.load(Ordering::Acquire), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_publication_already_published_fast_path_wakes_barrier_and_counts() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        #[cfg(feature = "bench")]
        mvcc.set_benchmark_publication_sample_every(1);

        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
        // Simulate a predecessor having already advanced the frontier while
        // commit_ts=1 still holds its in-flight reservation.
        mvcc.current_ts.store(1, Ordering::Release);
        mvcc.publication.lock().next_to_publish = 2;

        let mvcc_barrier = Arc::clone(&mvcc);
        let barrier = std::thread::spawn(move || mvcc_barrier.stop_commit_admission_and_capture());

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while mvcc.publication.lock().waiters == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "barrier did not enter wait state"
            );
            std::thread::yield_now();
        }
        assert!(!mvcc.commit_admission_is_open());

        let before = crate::wal::mutex_diagnostics::test_thread_acquisition_count(
            crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
        );
        mvcc.publish_commit_ts_async(1).await.unwrap();
        let after = crate::wal::mutex_diagnostics::test_thread_acquisition_count(
            crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
        );
        let captured = barrier.join().unwrap().unwrap();
        assert_eq!(after - before, 1);
        assert_eq!(captured, Some(1));
        assert_eq!(mvcc.publication.lock().waiters, 0);
        assert_eq!(mvcc.in_flight.load(Ordering::Acquire), 0);
        #[cfg(feature = "bench")]
        {
            let counters = mvcc.benchmark_publication_diagnostics().async_counters;
            assert_eq!(
                counters,
                AsyncMvccPublicationCounters {
                    calls: 1,
                    fast_path_already_published: 1,
                    fast_path_in_order: 0,
                    slow_path_entries: 0,
                    lock_acquisitions: 1,
                    repeat_lock_acquisitions: 0,
                    notification_waits: 0,
                    spurious_wakeups: 0,
                }
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_publication_fast_paths_deterministically_signal_publication_condvar() {
        for already_published in [false, true] {
            let mvcc = Arc::new(LsmMvccInner::new(0));
            assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
            if already_published {
                mvcc.current_ts.store(1, Ordering::Release);
                mvcc.publication.lock().next_to_publish = 2;
            }

            let (armed_tx, armed_rx) = std::sync::mpsc::channel();
            let mvcc_waiter = Arc::clone(&mvcc);
            let waiter = std::thread::spawn(move || {
                let mut publication = mvcc_waiter.publication.lock();
                publication.admission_open = false;
                publication.waiters += 1;
                armed_tx.send(()).unwrap();
                let result = mvcc_waiter
                    .publication_condvar
                    .wait_for(&mut publication, std::time::Duration::from_secs(5));
                publication.waiters -= 1;
                publication.admission_open = true;
                result.timed_out()
            });

            armed_rx.recv().unwrap();
            mvcc.publish_commit_ts_async(1).await.unwrap();
            let timed_out = waiter.join().unwrap();
            assert!(
                !timed_out,
                "expected direct publication_condvar notify for already_published={already_published}"
            );
            assert_eq!(mvcc.publication.lock().waiters, 0);
            assert_eq!(mvcc.in_flight.load(Ordering::Acquire), 0);
        }
    }

    #[cfg(feature = "bench")]
    #[test]
    fn async_mvcc_publication_counters_saturating_sub_computes_exact_delta() {
        let earlier = AsyncMvccPublicationCounters {
            calls: 10,
            fast_path_already_published: 2,
            fast_path_in_order: 6,
            slow_path_entries: 2,
            lock_acquisitions: 18,
            repeat_lock_acquisitions: 8,
            notification_waits: 5,
            spurious_wakeups: 4,
        };
        let later = AsyncMvccPublicationCounters {
            calls: 25,
            fast_path_already_published: 3,
            fast_path_in_order: 15,
            slow_path_entries: 7,
            lock_acquisitions: 40,
            repeat_lock_acquisitions: 15,
            notification_waits: 11,
            spurious_wakeups: 3,
        };
        assert_eq!(
            later.saturating_sub(earlier),
            AsyncMvccPublicationCounters {
                calls: 15,
                fast_path_already_published: 1,
                fast_path_in_order: 9,
                slow_path_entries: 5,
                lock_acquisitions: 22,
                repeat_lock_acquisitions: 7,
                notification_waits: 6,
                spurious_wakeups: 0,
            }
        );
    }
}

#[cfg(test)]
mod async_cancellation_tests {
    use super::*;
    use std::{
        future::{Future, poll_fn},
        task::Poll,
    };

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_cancel_after_predecessor_publishes_preserves_visible_commit() {
        let mvcc = LsmMvccInner::new(0);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 2);
        let mut later = Box::pin(mvcc.publish_commit_ts_async(2));
        poll_fn(|cx| {
            assert!(later.as_mut().poll(cx).is_pending());

            Poll::Ready(())
        })
        .await;
        mvcc.publish_commit_ts(1).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 2);
        drop(later);
        mvcc.cancel_admitted_commit(2);
        mvcc.ensure_publication_healthy().unwrap();
        assert_eq!(mvcc.in_flight.load(Ordering::Acquire), 0);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 3);
        mvcc.publish_commit_ts_async(3).await.unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 3);
    }
}

#[cfg(test)]
mod v8_native_async_tests {
    use crate::PitrWriterFormat;
    use crate::lsm_storage::{KvEngine, LsmStorageOptions};
    use crate::mvcc::{
        DEFAULT_V8_NATIVE_PREP_PERMITS, LsmMvccInner, V8NativePrepPermitsTestGuard,
        resolve_v8_native_prep_permits,
    };
    use crate::tests::harness::is_io_uring_unavailable_error;
    use crate::wal::WalIoMode;
    use crate::wal::v8::leader::{
        WalV8WorkerCoalesceMode, WalV8WorkerCoordinatorRetryMode, WalV8WorkerDurabilityStateMode,
        with_v8_max_inflight_tickets_for_test, with_v8_native_async_for_test,
    };
    use std::sync::Arc;

    fn open_v8_native_async_engine(
        dir: &std::path::Path,
        enable_pitr: bool,
    ) -> Option<Arc<KvEngine>> {
        let mut options = LsmStorageOptions::default_for_test();
        options.enable_wal = true;
        options.pitr_writer_format = PitrWriterFormat::V8;
        let engine = with_v8_native_async_for_test(|| {
            let engine = match KvEngine::open_with_wal_io_mode(dir, options, WalIoMode::Parallel) {
                Ok(engine) => engine,
                Err(error)
                    if std::env::var_os("TOYKV_REQUIRE_IO_URING").is_none()
                        && is_io_uring_unavailable_error(&error) =>
                {
                    return Ok(None);
                }
                Err(error) => return Err(error),
            };
            if enable_pitr {
                engine.enable_pitr(crate::pitr::api::PitrOptions {
                    repository: dir.join("pitr-repo"),
                    config: crate::pitr::api::PersistedPitrConfig {
                        archive_interval: std::time::Duration::from_secs(60),
                        max_segment_bytes: 16 * 1024 * 1024,
                        max_unarchived_bytes: 64 * 1024 * 1024,
                        max_source_spool_bytes: 128 * 1024 * 1024,
                    },
                    runtime: crate::pitr::api::PitrRuntimeOptions::default(),
                })?;
            }
            Ok(Some(engine))
        })
        .unwrap()?;

        let expected_native_async = Some((
            true,
            false,
            WalV8WorkerDurabilityStateMode::WorkerLocal,
            WalV8WorkerCoalesceMode::Short,
            WalV8WorkerCoordinatorRetryMode::EventDriven,
            5_u64,
        ));
        assert_eq!(
            engine
                .inner
                .state
                .load()
                .memtable
                .v8_durability_config_for_test(),
            expected_native_async
        );
        Some(engine)
    }

    #[test]
    fn v8_native_async_128_inflight_tickets_write_and_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = with_v8_max_inflight_tickets_for_test(128, || {
            open_v8_native_async_engine(dir.path(), true)
        }) else {
            return;
        };

        assert_eq!(engine.v8_max_inflight_tickets(), Some(128));

        const THREADS: usize = 64;
        const PER_THREAD: usize = 8;
        let barrier = Arc::new(std::sync::Barrier::new(THREADS));
        std::thread::scope(|s| {
            for t in 0..THREADS {
                let engine = Arc::clone(&engine);
                let barrier = Arc::clone(&barrier);
                s.spawn(move || {
                    barrier.wait();
                    for i in 0..PER_THREAD {
                        let key = format!("m3d-{t:02}-{i:04}");
                        let val = vec![b'a' + ((t % 26) as u8); 1024];
                        engine.put(key.as_bytes(), &val).unwrap();
                    }
                });
            }
        });

        #[cfg(feature = "bench")]
        {
            let diag = engine
                .benchmark_wal_io_diagnostics()
                .expect("v8 diagnostics available");
            assert_eq!(diag.max_inflight_tickets, 128);
            assert!(diag.max_inflight_tickets_observed > 0);
        }

        engine.close().unwrap();
        let Some(reopened) = with_v8_max_inflight_tickets_for_test(128, || {
            open_v8_native_async_engine(dir.path(), false)
        }) else {
            return;
        };
        assert_eq!(reopened.v8_max_inflight_tickets(), Some(128));
        for t in 0..THREADS {
            let expected = vec![b'a' + ((t % 26) as u8); 1024];
            for i in 0..PER_THREAD {
                let key = format!("m3d-{t:02}-{i:04}");
                assert_eq!(
                    reopened.get(key.as_bytes()).unwrap().unwrap().as_ref(),
                    expected.as_slice()
                );
            }
        }
    }

    #[test]
    fn parse_v8_native_prep_permits_accepts_default_and_valid_range_and_rejects_invalid() {
        assert_eq!(DEFAULT_V8_NATIVE_PREP_PERMITS, 4);
        assert_eq!(
            resolve_v8_native_prep_permits(
                None,
                #[cfg(feature = "bench")]
                None,
            )
            .unwrap(),
            DEFAULT_V8_NATIVE_PREP_PERMITS
        );
        assert_eq!(
            resolve_v8_native_prep_permits(
                Some(std::ffi::OsStr::new("")),
                #[cfg(feature = "bench")]
                None,
            )
            .unwrap(),
            DEFAULT_V8_NATIVE_PREP_PERMITS
        );
        assert_eq!(
            resolve_v8_native_prep_permits(
                Some(std::ffi::OsStr::new("  ")),
                #[cfg(feature = "bench")]
                None,
            )
            .unwrap(),
            DEFAULT_V8_NATIVE_PREP_PERMITS
        );
        for (raw, expected) in [("1", 1), ("4", 4), (" 16 ", 16), ("64", 64)] {
            assert_eq!(
                resolve_v8_native_prep_permits(
                    Some(std::ffi::OsStr::new(raw)),
                    #[cfg(feature = "bench")]
                    None,
                )
                .unwrap(),
                expected
            );
        }
        for invalid in ["0", "65", "-1", "abc"] {
            assert!(
                resolve_v8_native_prep_permits(
                    Some(std::ffi::OsStr::new(invalid)),
                    #[cfg(feature = "bench")]
                    None,
                )
                .is_err(),
                "expected {invalid:?} to fail validation"
            );
        }
        #[cfg(feature = "bench")]
        {
            assert_eq!(
                resolve_v8_native_prep_permits(
                    Some(std::ffi::OsStr::new("16")),
                    Some(std::ffi::OsStr::new("8")),
                )
                .unwrap(),
                16
            );
            assert_eq!(
                resolve_v8_native_prep_permits(None, Some(std::ffi::OsStr::new("8"))).unwrap(),
                8
            );
            assert!(
                resolve_v8_native_prep_permits(
                    Some(std::ffi::OsStr::new("0")),
                    Some(std::ffi::OsStr::new("8")),
                )
                .is_err()
            );
            assert!(
                resolve_v8_native_prep_permits(None, Some(std::ffi::OsStr::new("65"))).is_err()
            );
            assert_eq!(
                resolve_v8_native_prep_permits(None, None).unwrap(),
                DEFAULT_V8_NATIVE_PREP_PERMITS
            );
        }
    }

    #[test]
    fn v8_native_prep_permits_enforces_limit_and_releases_on_drop() {
        let _guard = V8NativePrepPermitsTestGuard::set(16);
        let mvcc = LsmMvccInner::try_new(0).unwrap();
        assert_eq!(mvcc.v8_native_preparation_permits(), 16);
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 16);

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut held = Vec::with_capacity(16);
            for _ in 0..16 {
                held.push(mvcc.v8_native_preparation_permit().await.unwrap());
            }
            assert_eq!(mvcc.v8_native_preparation_available_permits(), 0);
            assert!(
                tokio::time::timeout(
                    std::time::Duration::from_millis(10),
                    mvcc.v8_native_preparation_permit(),
                )
                .await
                .is_err(),
                "17th permit acquisition must block when all 16 permits are held"
            );
            drop(held);
            assert_eq!(mvcc.v8_native_preparation_available_permits(), 16);
        });
    }

    #[test]
    fn concurrent_next_pitr_recorded_at_is_monotonic_across_fallback_transition() {
        let mvcc = std::sync::Arc::new(LsmMvccInner::try_new(0).unwrap());
        let pre_transition_ts =
            std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_800_000_000);
        let seeded = mvcc.next_pitr_recorded_at(pre_transition_ts).unwrap();
        assert_eq!(seeded.secs, 1_800_000_000);

        // Overflow timestamp (> u64::MAX ns, ~584.9 years after UNIX_EPOCH) forces
        // the Atomic -> Mutex transition.
        let overflow_ts = std::time::UNIX_EPOCH + std::time::Duration::from_secs(20_000_000_000);
        let start = std::sync::Arc::new(std::sync::Barrier::new(5));

        let mut handles = Vec::new();
        for tid in 0..4u64 {
            let mvcc = std::sync::Arc::clone(&mvcc);
            let start = std::sync::Arc::clone(&start);
            handles.push(std::thread::spawn(move || {
                start.wait();
                let mut prev = crate::pitr::RecordedAt { secs: 0, nanos: 0 };
                for iter in 0..200u64 {
                    let ts = std::time::UNIX_EPOCH
                        + std::time::Duration::from_secs(1_700_000_000 + tid * 1000 + iter);
                    let got = mvcc.next_pitr_recorded_at(ts).unwrap();
                    assert!(
                        got >= seeded,
                        "observed regression below initial high-water mark: {got:?} < {seeded:?}"
                    );
                    assert!(
                        got >= prev,
                        "observed per-thread monotonicity regression: {got:?} < {prev:?}"
                    );
                    prev = got;
                }
            }));
        }

        {
            let mvcc = std::sync::Arc::clone(&mvcc);
            let start = std::sync::Arc::clone(&start);
            handles.push(std::thread::spawn(move || {
                start.wait();
                std::thread::yield_now();
                let high = mvcc.next_pitr_recorded_at(overflow_ts).unwrap();
                assert_eq!(high.secs, 20_000_000_000);
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        let after = mvcc
            .next_pitr_recorded_at(
                std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000),
            )
            .unwrap();
        assert_eq!(after.secs, 20_000_000_000);
    }

    #[test]
    fn unix_epoch_recorded_at_keeps_lockfree_fast_path() {
        let mvcc = LsmMvccInner::try_new(0).unwrap();
        let epoch = crate::pitr::RecordedAt { secs: 0, nanos: 0 };
        mvcc.seed_pitr_recorded_at(Some(epoch));
        assert_ne!(
            mvcc.recorded_at_high_water_ns
                .load(std::sync::atomic::Ordering::Acquire),
            u64::MAX
        );
        let got_epoch = mvcc.next_pitr_recorded_at(std::time::UNIX_EPOCH).unwrap();
        assert_eq!(got_epoch, epoch);
        assert_ne!(
            mvcc.recorded_at_high_water_ns
                .load(std::sync::atomic::Ordering::Acquire),
            u64::MAX
        );

        let later = mvcc
            .next_pitr_recorded_at(std::time::UNIX_EPOCH + std::time::Duration::from_secs(42))
            .unwrap();
        assert_eq!(later.secs, 42);
        assert_eq!(later.nanos, 0);
        assert_ne!(
            mvcc.recorded_at_high_water_ns
                .load(std::sync::atomic::Ordering::Acquire),
            u64::MAX
        );

        let clamped = mvcc.next_pitr_recorded_at(std::time::UNIX_EPOCH).unwrap();
        assert_eq!(clamped, later);
    }

    #[test]
    fn next_pitr_recorded_at_sampled_fast_path_clamps_without_regression_and_handles_fallback() {
        let mvcc = LsmMvccInner::try_new(0).unwrap();
        let epoch = crate::pitr::RecordedAt { secs: 0, nanos: 0 };
        assert_eq!(mvcc.next_pitr_recorded_at_sampled(epoch).unwrap(), epoch);
        assert_ne!(
            mvcc.recorded_at_high_water_ns
                .load(std::sync::atomic::Ordering::Acquire),
            u64::MAX
        );

        let first = crate::pitr::RecordedAt {
            secs: 1_800_000_000,
            nanos: 123,
        };
        assert_eq!(mvcc.next_pitr_recorded_at_sampled(first).unwrap(), first);

        // Earlier and equal timestamps return the current high-water mark on the
        // read-before-fetch_max fast path without switching to the mutex fallback.
        let earlier = crate::pitr::RecordedAt {
            secs: 1_799_999_999,
            nanos: 999,
        };
        assert_eq!(mvcc.next_pitr_recorded_at_sampled(earlier).unwrap(), first);
        assert_eq!(mvcc.next_pitr_recorded_at_sampled(first).unwrap(), first);
        assert_ne!(
            mvcc.recorded_at_high_water_ns
                .load(std::sync::atomic::Ordering::Acquire),
            u64::MAX
        );

        let later = crate::pitr::RecordedAt {
            secs: 1_800_000_000,
            nanos: 456,
        };
        assert_eq!(mvcc.next_pitr_recorded_at_sampled(later).unwrap(), later);

        // seed_pitr_recorded_at with a smaller value does not disturb the fast path.
        mvcc.seed_pitr_recorded_at(Some(earlier));
        assert_eq!(mvcc.next_pitr_recorded_at_sampled(epoch).unwrap(), later);

        // Overflow (> u64::MAX ns) transitions to the mutex fallback cleanly.
        let overflow = crate::pitr::RecordedAt {
            secs: 20_000_000_000,
            nanos: 789,
        };
        assert_eq!(
            mvcc.next_pitr_recorded_at_sampled(overflow).unwrap(),
            overflow
        );
        assert_eq!(
            mvcc.recorded_at_high_water_ns
                .load(std::sync::atomic::Ordering::Acquire),
            u64::MAX
        );
        assert_eq!(mvcc.next_pitr_recorded_at_sampled(later).unwrap(), overflow);
    }

    #[test]
    fn parse_v8_native_direct_tokio_point_accepts_default_booleans_and_rejects_invalid() {
        use super::resolve_v8_native_direct_tokio_point;
        assert!(resolve_v8_native_direct_tokio_point(None).unwrap());
        assert!(resolve_v8_native_direct_tokio_point(Some(std::ffi::OsStr::new(""))).unwrap());
        assert!(!resolve_v8_native_direct_tokio_point(Some(std::ffi::OsStr::new("0"))).unwrap());
        assert!(
            !resolve_v8_native_direct_tokio_point(Some(std::ffi::OsStr::new("false"))).unwrap()
        );
        assert!(resolve_v8_native_direct_tokio_point(Some(std::ffi::OsStr::new("1"))).unwrap());
        assert!(resolve_v8_native_direct_tokio_point(Some(std::ffi::OsStr::new("true"))).unwrap());
        assert!(resolve_v8_native_direct_tokio_point(Some(std::ffi::OsStr::new("TRUE"))).unwrap());
        assert!(resolve_v8_native_direct_tokio_point(Some(std::ffi::OsStr::new("yes"))).is_err());
        assert!(resolve_v8_native_direct_tokio_point(Some(std::ffi::OsStr::new("2"))).is_err());
    }

    #[test]
    fn parse_v8_native_batch_sequencer_and_max_validate_inputs() {
        use super::{
            DEFAULT_V8_NATIVE_BATCH_SEQUENCER_MAX, resolve_v8_native_batch_sequencer,
            resolve_v8_native_batch_sequencer_max,
        };
        assert!(!resolve_v8_native_batch_sequencer(None).unwrap());
        assert!(!resolve_v8_native_batch_sequencer(Some(std::ffi::OsStr::new("0"))).unwrap());
        assert!(resolve_v8_native_batch_sequencer(Some(std::ffi::OsStr::new("1"))).unwrap());
        assert!(resolve_v8_native_batch_sequencer(Some(std::ffi::OsStr::new("true"))).unwrap());
        assert!(resolve_v8_native_batch_sequencer(Some(std::ffi::OsStr::new("invalid"))).is_err());

        assert_eq!(
            resolve_v8_native_batch_sequencer_max(None).unwrap(),
            DEFAULT_V8_NATIVE_BATCH_SEQUENCER_MAX
        );
        assert_eq!(
            resolve_v8_native_batch_sequencer_max(Some(std::ffi::OsStr::new(""))).unwrap(),
            DEFAULT_V8_NATIVE_BATCH_SEQUENCER_MAX
        );
        assert_eq!(
            resolve_v8_native_batch_sequencer_max(Some(std::ffi::OsStr::new("1"))).unwrap(),
            1
        );
        assert_eq!(
            resolve_v8_native_batch_sequencer_max(Some(std::ffi::OsStr::new("64"))).unwrap(),
            64
        );
        assert!(resolve_v8_native_batch_sequencer_max(Some(std::ffi::OsStr::new("0"))).is_err());
        assert!(resolve_v8_native_batch_sequencer_max(Some(std::ffi::OsStr::new("65"))).is_err());
        assert!(resolve_v8_native_batch_sequencer_max(Some(std::ffi::OsStr::new("abc"))).is_err());
    }

    #[test]
    fn reserve_commit_ts_batch_advances_monotonically_and_rejects_exhaustion() {
        let mvcc = super::LsmMvccInner::new(10);
        let base = mvcc.reserve_commit_ts_batch(4).unwrap();
        assert_eq!(base, 11);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 15);
        for ts in 11..=15 {
            mvcc.retire_commit_ts(ts);
        }
        assert_eq!(mvcc.in_flight.load(std::sync::atomic::Ordering::SeqCst), 0);

        mvcc.next_commit_ts
            .store(u64::MAX - 2, std::sync::atomic::Ordering::SeqCst);
        assert!(mvcc.reserve_commit_ts_batch(4).is_err());
        assert_eq!(mvcc.in_flight.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    type TestMultiLaneMeta = Vec<(std::path::PathBuf, crate::wal::v8::codec::WalV8Header)>;

    fn open_test_multi_lane_memtable(
        dir: &std::path::Path,
        lane_count: u8,
    ) -> anyhow::Result<(
        std::sync::Arc<crate::mem_table::MemTable>,
        TestMultiLaneMeta,
    )> {
        use std::fs::OpenOptions;
        use std::sync::Arc;

        use crate::pitr::{ArchiveEpochId, ChainAnchor, LIVE_WAL_V5_LIMITS, SegmentId, TimelineId};
        use crate::wal::v8::{
            codec::{WAL_V8_HEADER_FLAG_MULTI_LANE, WalV8Header},
            install::{create_empty_active_image, recover_and_install_active},
            leader::{WalV8LeaderWriter, WalV8ParallelOwner},
            multi_lane::MultiLaneV8Wal,
        };

        const MAX_WAL_SIZE: u64 = 16 * 1024 * 1024;
        let mut owners = Vec::with_capacity(usize::from(lane_count));
        let mut lane_meta = Vec::with_capacity(usize::from(lane_count));
        for lane_id in 0..lane_count {
            let segment_id = u64::from(lane_id) + 1;
            let filename = format!("pitr-l{lane_id:02}-{segment_id:020}.wal");
            let path = dir.join(filename);
            let header = WalV8Header {
                timeline_id: TimelineId([2; 16]),
                archive_epoch_id: ArchiveEpochId([3; 16]),
                segment_id: SegmentId(segment_id),
                predecessor: ChainAnchor::Genesis {
                    archive_epoch_id: ArchiveEpochId([3; 16]),
                },
                incarnation: [lane_id.wrapping_add(1); 16],
                flags: WAL_V8_HEADER_FLAG_MULTI_LANE,
                lane_id,
                lane_count,
            };
            let boundary = create_empty_active_image(&path, header)?;
            let installed = recover_and_install_active(
                &path,
                &[boundary],
                header.predecessor,
                LIVE_WAL_V5_LIMITS,
                MAX_WAL_SIZE,
            )?;
            let write_file = OpenOptions::new().read(true).write(true).open(&path)?;
            let sync_file = OpenOptions::new().read(true).write(true).open(&path)?;
            let leader = WalV8LeaderWriter::new(write_file, sync_file, &installed, MAX_WAL_SIZE)?;
            let parallel = leader.into_parallel()?;
            let enable_segment_driver = !parallel.worker_durability_enabled();
            let owner = Arc::new(WalV8ParallelOwner::with_driver_mode(
                parallel,
                enable_segment_driver,
            )?);
            owners.push(owner);
            lane_meta.push((path, header));
        }
        let multi = MultiLaneV8Wal::new(owners)?;
        let memtable = Arc::new(crate::mem_table::MemTable::with_v8_multi_lane_wal(
            1, true, multi,
        )?);

        Ok((memtable, lane_meta))
    }

    #[test]
    fn multi_lane_concurrent_blocking_writes_preserve_per_lane_monotonic_ts_and_visibility()
    -> anyhow::Result<()> {
        use std::collections::BTreeSet;
        use std::sync::Arc;

        use crate::pitr::LIVE_WAL_V5_LIMITS;
        use crate::wal::v8::install::{
            recover_and_install_active, replay_installed_active_batches,
        };

        let dir = tempfile::tempdir()?;
        let (memtable, lane_meta) = open_test_multi_lane_memtable(dir.path(), 2)?;
        let mvcc = Arc::new(super::LsmMvccInner::new(0));

        let threads = 8usize;
        let per_thread = 30usize;
        let total = threads * per_thread;
        let mut handles = Vec::with_capacity(threads);
        for t in 0..threads {
            let mvcc = Arc::clone(&mvcc);
            let memtable = Arc::clone(&memtable);
            handles.push(std::thread::spawn(move || {
                let mut committed = Vec::with_capacity(per_thread);
                for i in 0..per_thread {
                    let key = format!("k-{t:02}-{i:03}");
                    let val = format!("v-{t:02}-{i:03}");
                    let ts = mvcc
                        .write_v8_multi_lane_point_blocking(
                            key.as_bytes(),
                            val.as_bytes(),
                            &memtable,
                        )
                        .unwrap();
                    committed.push(ts);
                }
                committed
            }));
        }
        let mut all_ts = BTreeSet::new();
        for handle in handles {
            for ts in handle.join().unwrap() {
                assert!(all_ts.insert(ts), "duplicate commit_ts {ts}");
            }
        }
        assert_eq!(all_ts.len(), total);
        assert_eq!(mvcc.latest_commit_ts(), total as u64);

        // Every key is visible in the shared MemTable.
        for t in 0..threads {
            for i in 0..per_thread {
                let key = format!("k-{t:02}-{i:03}");
                let expected = format!("v-{t:02}-{i:03}");
                let found = memtable.get_versioned_raw(key.as_bytes(), mvcc.latest_commit_ts());
                assert!(
                    found.is_some_and(|raw| raw[1..] == *expected.as_bytes()),
                    "missing or mismatched key {key}"
                );
            }
        }

        // Check both lanes received tickets and verify strict per-lane commit_ts monotonicity.
        let multi = memtable.v8_multi_lane().unwrap();
        let boundaries = multi.active_boundaries()?;
        assert!(boundaries[&0].ticket_end > 0 && boundaries[&1].ticket_end > 0);
        multi.sync_all()?;
        multi.close_all()?;

        let mut recovered_ts = BTreeSet::new();
        for (path, header) in &lane_meta {
            let empty = crate::pitr::manifest::ActiveBoundary {
                timeline_id: header.timeline_id.0,
                archive_epoch_id: header.archive_epoch_id.0,
                segment_id: header.segment_id.0,
                incarnation: header.incarnation,
                wal_format: crate::pitr::manifest::PitrWalFormat::V8,
                wal_header_flags: header.flags,
                lane_id: header.lane_id,
                lane_count: header.lane_count,
                ticket_end: 0,
                durable_end: 4096,
                last_commit_ts: 0,
                prefix_digest: header.initial_prefix_digest()?,
            };
            let installed = recover_and_install_active(
                path,
                &[empty],
                header.predecessor,
                LIVE_WAL_V5_LIMITS,
                16 * 1024 * 1024,
            )?;
            let mut prev = 0_u64;
            replay_installed_active_batches(path, &installed, LIVE_WAL_V5_LIMITS, |batch| {
                assert!(
                    batch.commit_ts > prev,
                    "lane {} commit_ts not strictly increasing: {} <= {prev}",
                    header.lane_id,
                    batch.commit_ts
                );
                prev = batch.commit_ts;
                assert!(
                    recovered_ts.insert(batch.commit_ts),
                    "commit_ts {} duplicated across lanes",
                    batch.commit_ts
                );
                Ok(())
            })?;
        }
        assert_eq!(recovered_ts.len(), total);

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn multi_lane_async_point_retains_value_storage() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let (memtable, _) = open_test_multi_lane_memtable(dir.path(), 2)?;
        let mvcc = super::LsmMvccInner::new(0);
        let value = bytes::Bytes::from(vec![crate::vlog::KvKind::Inline as u8, 42]);
        let ts = mvcc
            .write_v8_multi_lane_point_async(b"a\0b", value.clone(), &memtable)
            .await?;
        let stored = memtable.get_versioned_raw(b"a\0b", ts).unwrap();
        assert_eq!(stored, value);
        assert_eq!(stored.as_ptr(), value.as_ptr());
        memtable.v8_multi_lane().unwrap().close_all()?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn multi_lane_concurrent_async_writes_publish_contiguously_across_lanes()
    -> anyhow::Result<()> {
        use std::sync::Arc;

        let dir = tempfile::tempdir()?;
        let (memtable, _) = open_test_multi_lane_memtable(dir.path(), 2)?;
        let mvcc = Arc::new(super::LsmMvccInner::new(0));

        let tasks = 16usize;
        let per_task = 10usize;
        let mut set = tokio::task::JoinSet::new();
        for t in 0..tasks {
            let mvcc = Arc::clone(&mvcc);
            let memtable = Arc::clone(&memtable);
            set.spawn(async move {
                for i in 0..per_task {
                    let key = format!("ak-{t:02}-{i:02}");
                    let mut prefixed = Vec::with_capacity(1 + 16);
                    prefixed.push(crate::vlog::KvKind::Inline as u8);
                    prefixed.extend_from_slice(format!("av-{t:02}-{i:02}").as_bytes());
                    mvcc.write_v8_multi_lane_point_async(
                        key.as_bytes(),
                        bytes::Bytes::from(prefixed),
                        &memtable,
                    )
                    .await
                    .unwrap();
                }
            });
        }
        while let Some(res) = set.join_next().await {
            res.unwrap();
        }
        assert_eq!(mvcc.latest_commit_ts(), (tasks * per_task) as u64);
        for t in 0..tasks {
            for i in 0..per_task {
                let key = format!("ak-{t:02}-{i:02}");
                let expected = format!("av-{t:02}-{i:02}");
                let found = memtable.get_versioned_raw(key.as_bytes(), mvcc.latest_commit_ts());
                assert!(found.is_some_and(|raw| raw[1..] == *expected.as_bytes()));
            }
        }
        memtable.v8_multi_lane().unwrap().close_all()?;

        Ok(())
    }

    #[test]
    fn multi_lane_same_lane_cannot_overtake_reserved_timestamp() -> anyhow::Result<()> {
        use crate::pitr::LIVE_WAL_V5_LIMITS;
        use crate::wal::v8::{
            install::{recover_and_install_active, replay_installed_active_batches},
            multi_lane::LaneAvailability,
        };
        use std::{
            sync::{Arc, atomic::Ordering, mpsc},
            time::{Duration, Instant},
        };
        let dir = tempfile::tempdir()?;
        let (mt, lanes) = open_test_multi_lane_memtable(dir.path(), 2)?;
        let mvcc = Arc::new(super::LsmMvccInner::new(0));
        let multi = mt.v8_multi_lane().unwrap();
        let initial = multi.active_boundaries()?;
        multi.set_lane_availability(1, LaneAvailability::Rotating)?;
        let (paused, reserved) = mpsc::channel();
        let (resume, go) = mpsc::channel();
        let limit = Duration::from_secs(5);
        let first = {
            let mvcc = mvcc.clone();
            let mt = mt.clone();
            std::thread::spawn(move || {
                mvcc.write_v8_multi_lane_point_blocking_inner(
                    b"first",
                    b"one",
                    &mt,
                    |_| {},
                    |lane| {
                        paused.send(lane).unwrap();
                        go.recv_timeout(limit).unwrap();
                    },
                )
            })
        };
        assert_eq!(reserved.recv_timeout(limit)?, 0);
        let second = {
            let mvcc = mvcc.clone();
            let mt = mt.clone();
            std::thread::spawn(move || {
                mvcc.write_v8_multi_lane_point_blocking(b"second", b"two", &mt)
            })
        };
        let deadline = Instant::now() + limit;
        while multi.admission_contentions(0)? == 0 {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert_eq!(mvcc.next_commit_ts.load(Ordering::SeqCst), 2);
        assert_eq!(multi.lane(0)?.next_ticket(), 0);
        resume.send(())?;
        assert_eq!(first.join().unwrap()?, 1);
        assert_eq!(second.join().unwrap()?, 2);
        multi.sync_all()?;
        let boundaries = multi.active_boundaries()?;
        assert_eq!(boundaries[&0].ticket_end, 2);
        assert_eq!(boundaries[&1].ticket_end, 0);
        multi.close_all()?;
        let (path, header) = &lanes[0];
        let installed = recover_and_install_active(
            path,
            std::slice::from_ref(&initial[&0]),
            header.predecessor,
            LIVE_WAL_V5_LIMITS,
            16 * 1024 * 1024,
        )?;
        let mut replay = Vec::new();
        replay_installed_active_batches(path, &installed, LIVE_WAL_V5_LIMITS, |batch| {
            replay.push((batch.commit_ts, batch.recorded_at));
            Ok(())
        })?;
        assert_eq!(replay.len(), 2);
        assert_eq!((replay[0].0, replay[1].0), (1, 2));
        assert!(replay[0].1 <= replay[1].1);
        Ok(())
    }

    #[tokio::test]
    async fn multi_lane_reserved_gap_allows_other_lane_but_blocks_visibility_and_drain()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let (mt, _) = open_test_multi_lane_memtable(dir.path(), 2)?;
        let mvcc = std::sync::Arc::new(super::LsmMvccInner::new(0));
        exercise_reserved_gap(mt.clone(), mvcc, || Ok(())).await?;
        mt.v8_multi_lane().unwrap().close_all()
    }

    #[tokio::test]
    async fn multi_lane_crash_recovers_durable_successor_across_unadmitted_gap()
    -> anyhow::Result<()> {
        use crate::lsm_storage::{KvEngine, LsmStorageOptions};
        let dir = tempfile::tempdir()?;
        let db = dir.path().join("db");
        let crash_db = dir.path().join("crash_db");
        let repo = dir.path().join("repo");

        let opts = LsmStorageOptions {
            enable_wal: true,
            pitr_repository: Some(repo.clone()),
            pitr_writer_format: crate::PitrWriterFormat::V8,
            wal_v8_lane_count: 2,
            ..LsmStorageOptions::default_for_test()
        };
        let engine = match KvEngine::open_with_wal_io_mode(
            &db,
            opts.clone(),
            crate::wal::WalIoMode::Parallel,
        ) {
            Ok(engine) => engine,
            Err(error)
                if std::env::var_os("TOYKV_REQUIRE_IO_URING").is_none()
                    && crate::tests::harness::is_io_uring_unavailable_error(&error) =>
            {
                eprintln!(
                    "skipping multi-lane unclean-crash test (io_uring unavailable): {error:#}"
                );
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        engine.enable_pitr(crate::pitr::api::PitrOptions {
            repository: repo,
            config: crate::pitr::api::PersistedPitrConfig {
                archive_interval: std::time::Duration::from_secs(3600),
                max_segment_bytes: 4 * 1024 * 1024,
                max_unarchived_bytes: 16 * 1024 * 1024,
                max_source_spool_bytes: 32 * 1024 * 1024,
            },
            runtime: crate::pitr::api::PitrRuntimeOptions::default(),
        })?;

        engine.put(b"acked", b"kept")?;
        let mvcc = engine.inner.mvcc.as_ref().unwrap().clone();
        let base = mvcc.latest_commit_ts();
        let mt = engine.inner.state.load().memtable.clone();
        exercise_reserved_gap(mt, mvcc, || {
            // Capture the files while the earlier reservation has no ticket and
            // the later write has reached the ordered publication queue.
            std::fs::create_dir_all(&crash_db)?;
            for entry in std::fs::read_dir(&db)? {
                let entry = entry?;
                let name = entry.file_name();
                if name == ".wal-v7-open.lock" {
                    continue;
                }
                let src = entry.path();
                let dst = crash_db.join(&name);
                if src.is_file() {
                    std::fs::copy(&src, &dst)?;
                } else if src.is_dir() {
                    std::fs::create_dir_all(&dst)?;
                }
            }

            Ok(())
        })
        .await?;
        engine.close()?;
        let reopened =
            KvEngine::open_with_wal_io_mode(&crash_db, opts, crate::wal::WalIoMode::Parallel)?;
        let recovered = reopened.inner.mvcc.as_ref().unwrap();
        assert_eq!(reopened.get(b"acked")?.as_deref(), Some(b"kept".as_slice()));
        assert!(reopened.get(b"first")?.is_none());
        assert_eq!(reopened.get(b"second")?.as_deref(), Some([2u8].as_slice()));
        assert_eq!(recovered.latest_commit_ts(), base + 2);
        reopened.put_async(b"next", b"new").await?;
        assert!(recovered.latest_commit_ts() > base + 2);
        reopened.close()?;
        Ok(())
    }

    async fn exercise_reserved_gap(
        mt: std::sync::Arc<crate::mem_table::MemTable>,
        mvcc: std::sync::Arc<super::LsmMvccInner>,
        snapshot: impl FnOnce() -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let base = mvcc.latest_commit_ts();
        use crate::wal::v8::multi_lane::{LaneAvailability, LaneSelector};
        use std::sync::{atomic::Ordering, mpsc};
        use std::time::Duration;

        let multi = mt.v8_multi_lane().unwrap();
        // The current-thread runtime keeps the second writer on its preferred lane.
        let second = (LaneSelector.preferred_lane() % 2) as u8;
        multi.set_lane_availability(second, LaneAvailability::Rotating)?;
        let (paused, reserved) = mpsc::channel();
        let (resume, go) = mpsc::channel();
        let limit = Duration::from_secs(5);
        let first = {
            let mvcc = mvcc.clone();
            let mt = mt.clone();
            std::thread::spawn(move || {
                mvcc.write_v8_multi_lane_point_blocking_inner(
                    b"first",
                    b"one",
                    &mt,
                    |_| {},
                    |lane| {
                        paused.send(lane).unwrap();
                        go.recv_timeout(limit).unwrap();
                    },
                )
            })
        };
        let paused_lane = reserved.recv_timeout(limit)?;
        assert_eq!(paused_lane, 1 - second);
        assert!(multi.admission_locked(paused_lane)?);
        assert!(!multi.admission_locked(second)?);
        multi.set_lane_availability(second, LaneAvailability::Active)?;
        let mut later = std::pin::pin!(mvcc.write_v8_multi_lane_point_async(
            b"second",
            bytes::Bytes::from(vec![crate::vlog::KvKind::Inline as u8, 2]),
            &mt
        ));
        tokio::time::timeout(limit, async {
            loop {
                tokio::select! {
                    result = &mut later => panic!("premature completion {result:?}"),
                    () = tokio::task::yield_now() => {}
                }
                if mvcc.publication.lock().ready.contains(&(base + 2)) {
                    break;
                }
            }
        })
        .await?;
        assert_eq!(mvcc.latest_commit_ts(), base);
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 2);
        snapshot()?;
        let drain = {
            let mvcc = mvcc.clone();
            std::thread::spawn(move || mvcc.stop_commit_admission_and_capture())
        };
        tokio::time::timeout(limit, async {
            while !mvcc.commit_gate.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        assert!(!drain.is_finished());
        resume.send(())?;
        assert_eq!(tokio::time::timeout(limit, later).await??, base + 2);
        assert!(!multi.admission_locked(paused_lane)?);
        assert_eq!(first.join().unwrap()?, base + 1);
        assert_eq!(drain.join().unwrap()?, Some(base + 2));
        assert_eq!(mvcc.latest_commit_ts(), base + 2);
        mvcc.resume_commit_admission();
        Ok(())
    }

    #[test]
    fn multi_lane_reroutes_safely_when_lane_becomes_rotating_during_admission() -> anyhow::Result<()>
    {
        use std::sync::atomic::Ordering;

        use crate::wal::v8::multi_lane::LaneAvailability;

        let dir = tempfile::tempdir()?;
        let (memtable, _) = open_test_multi_lane_memtable(dir.path(), 2)?;
        let mvcc = super::LsmMvccInner::new(0);
        let multi = memtable.v8_multi_lane().unwrap();
        let initial_credits = [
            multi.lane(0)?.available_credit_tickets(),
            multi.lane(1)?.available_credit_tickets(),
        ];

        // Deterministically flip the selected lane to Rotating after credit
        // acquisition and prepare_native_point, immediately before write_lock,
        // so the re-check under write_lock must reroute the write.
        let mut attempts = Vec::new();
        let mut flipped_lane = None;
        let ts1 = mvcc.write_v8_multi_lane_point_blocking_inner(
            b"r1",
            b"v1",
            &memtable,
            |lane_id| {
                attempts.push(lane_id);
                if flipped_lane.is_none() {
                    flipped_lane = Some(lane_id);
                    multi
                        .set_lane_availability(lane_id, LaneAvailability::Rotating)
                        .unwrap();
                    assert_eq!(mvcc.next_commit_ts.load(Ordering::SeqCst), 1);
                }
            },
            |_| {},
        )?;
        let chosen = flipped_lane.expect("hook must observe first lane");
        let other = 1 - chosen;
        assert_eq!(attempts, vec![chosen, other]);
        assert_eq!(ts1, 1);
        assert_eq!(mvcc.next_commit_ts.load(Ordering::SeqCst), 2);
        assert_eq!(
            multi.lane(chosen)?.available_credit_tickets(),
            initial_credits[usize::from(chosen)],
            "credit on rotated lane must be released on retry"
        );

        let ts2 = mvcc.write_v8_multi_lane_point_blocking(b"r2", b"v2", &memtable)?;
        assert_eq!((ts1, ts2), (1, 2));
        assert_eq!(mvcc.latest_commit_ts(), 2);

        multi.sync_all()?;
        let boundaries = multi.active_boundaries()?;
        assert_eq!(boundaries[&chosen].ticket_end, 0);
        assert_eq!(boundaries[&other].ticket_end, 2);

        multi.close_all()?;

        Ok(())
    }

    #[test]
    fn multi_lane_atomic_batch_commits_on_single_lane() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let (memtable, _) = open_test_multi_lane_memtable(dir.path(), 2)?;
        let mvcc = super::LsmMvccInner::new(0);

        let ts = mvcc.write_v8_multi_lane_batch_blocking(
            vec![
                crate::pitr::WalEntry::Put {
                    key: b"b1".to_vec(),
                    value: vec![crate::vlog::KvKind::Inline as u8, b'1'],
                },
                crate::pitr::WalEntry::Put {
                    key: b"b2".to_vec(),
                    value: vec![crate::vlog::KvKind::Inline as u8, b'2'],
                },
                crate::pitr::WalEntry::PointDelete {
                    key: b"b3".to_vec(),
                },
                crate::pitr::WalEntry::RangeDelete {
                    start: b"m0".to_vec(),
                    end: b"m9".to_vec(),
                },
            ],
            &memtable,
        )?;
        assert_eq!(ts, 1);
        assert_eq!(mvcc.latest_commit_ts(), 1);

        assert_eq!(
            memtable.get_versioned_raw(b"b1", ts),
            Some(bytes::Bytes::from_static(&[
                crate::vlog::KvKind::Inline as u8,
                b'1'
            ]))
        );
        assert_eq!(
            memtable.get_versioned_raw(b"b2", ts),
            Some(bytes::Bytes::from_static(&[
                crate::vlog::KvKind::Inline as u8,
                b'2'
            ]))
        );
        assert_eq!(
            memtable.get_versioned_raw(b"b3", ts),
            Some(bytes::Bytes::from_static(&[
                crate::vlog::KvKind::Tombstone as u8
            ]))
        );
        assert_eq!(
            memtable.range_tombstones().newest_covering_ts(b"m5", ts),
            Some(ts)
        );
        assert!(
            memtable
                .range_tombstones()
                .newest_covering_ts(b"m9", ts)
                .is_none()
        );

        let multi = memtable.v8_multi_lane().unwrap();
        multi.sync_all()?;
        let boundaries = multi.active_boundaries()?;
        let total_tickets = boundaries[&0].ticket_end + boundaries[&1].ticket_end;
        assert_eq!(
            total_tickets, 1,
            "atomic batch must land on exactly one lane"
        );

        multi.close_all()?;

        Ok(())
    }

    #[test]
    fn multi_lane_unavailable_or_closed_rejects_writes_without_allocating_commit_ts()
    -> anyhow::Result<()> {
        use crate::wal::v8::multi_lane::LaneAvailability;

        let dir = tempfile::tempdir()?;
        let (memtable, _) = open_test_multi_lane_memtable(dir.path(), 2)?;
        let mvcc = super::LsmMvccInner::new(0);
        let multi = memtable.v8_multi_lane().unwrap();

        multi.set_lane_availability(0, LaneAvailability::Rotating)?;
        multi.set_lane_availability(1, LaneAvailability::Rotating)?;
        assert!(
            mvcc.write_v8_multi_lane_point_blocking(b"blocked", b"v", &memtable)
                .is_err()
        );
        assert_eq!(mvcc.latest_commit_ts(), 0);
        assert_eq!(mvcc.in_flight_count_for_test(), 0);
        assert_eq!(
            mvcc.next_commit_ts
                .load(std::sync::atomic::Ordering::SeqCst),
            1
        );

        multi.close_all()?;
        assert!(
            mvcc.write_v8_multi_lane_point_blocking(b"closed", b"v", &memtable)
                .is_err()
        );
        assert_eq!(mvcc.latest_commit_ts(), 0);
        assert_eq!(mvcc.in_flight_count_for_test(), 0);
        assert_eq!(
            mvcc.next_commit_ts
                .load(std::sync::atomic::Ordering::SeqCst),
            1
        );

        Ok(())
    }

    #[test]
    fn multi_lane_async_commit_guard_cancels_on_drop_and_not_when_disarmed() -> anyhow::Result<()> {
        let mvcc = super::LsmMvccInner::new(0);
        let ts1 = mvcc.reserve_commit_ts()?;
        let ts2 = mvcc.reserve_commit_ts()?;
        {
            let _guard = super::MultiLaneAsyncCommitGuard {
                mvcc: &mvcc,
                commit_ts: ts1,
                active: true,
            };
        }
        assert!(mvcc.ensure_publication_healthy().is_err());
        assert!(mvcc.publish_commit_ts(ts2).is_err());

        let healthy = super::LsmMvccInner::new(0);
        let ts = healthy.reserve_commit_ts()?;
        let mut guard = super::MultiLaneAsyncCommitGuard {
            mvcc: &healthy,
            commit_ts: ts,
            active: true,
        };
        healthy.publish_commit_ts(ts)?;
        guard.active = false;
        drop(guard);
        assert!(healthy.ensure_publication_healthy().is_ok());
        assert_eq!(healthy.latest_commit_ts(), 1);

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 6)]
    async fn multi_lane_async_preparation_semaphore_caps_concurrency_and_reclaims_permits()
    -> anyhow::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Condvar, Mutex};
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir()?;
        let (memtable, _) = open_test_multi_lane_memtable(dir.path(), 2)?;
        let mvcc = Arc::new(super::LsmMvccInner::new_with_v8_native_prep_permits(0, 2));
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 2);

        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new((Mutex::new(false), Condvar::new()));

        let mut set = tokio::task::JoinSet::new();
        for i in 0..6usize {
            let mvcc = Arc::clone(&mvcc);
            let memtable = Arc::clone(&memtable);
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            let entered = Arc::clone(&entered);
            let gate = Arc::clone(&gate);
            set.spawn(async move {
                let key = format!("prep-{i:02}");
                let mut prefixed = Vec::with_capacity(1 + 8);
                prefixed.push(crate::vlog::KvKind::Inline as u8);
                prefixed.extend_from_slice(format!("val-{i:02}").as_bytes());
                let res = mvcc
                    .write_v8_multi_lane_point_async_with_hook(
                        key.as_bytes(),
                        bytes::Bytes::from(prefixed),
                        &memtable,
                        |_| {
                            let idx = entered.fetch_add(1, Ordering::SeqCst);
                            let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                            peak.fetch_max(cur, Ordering::SeqCst);
                            if idx < 2 {
                                let (lock, cvar) = &*gate;
                                let mut released = lock.lock().unwrap();
                                let deadline = Instant::now() + Duration::from_secs(5);
                                while !*released {
                                    let wait = deadline
                                        .checked_duration_since(Instant::now())
                                        .expect("prep semaphore gate timed out");
                                    let (next, _) = cvar.wait_timeout(released, wait).unwrap();
                                    released = next;
                                }
                            }
                            active.fetch_sub(1, Ordering::SeqCst);
                        },
                    )
                    .await;
                res.unwrap();
            });
        }

        // Wait until the first 2 tasks enter preparation and consume both permits.
        let deadline = Instant::now() + Duration::from_secs(5);
        while entered.load(Ordering::SeqCst) < 2 {
            assert!(Instant::now() < deadline, "timed out waiting for 2 tasks");
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(active.load(Ordering::SeqCst), 2);
        assert_eq!(peak.load(Ordering::SeqCst), 2);
        assert_eq!(entered.load(Ordering::SeqCst), 2);
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 0);

        {
            let (lock, cvar) = &*gate;
            *lock.lock().unwrap() = true;
            cvar.notify_all();
        }
        while let Some(res) = set.join_next().await {
            res.unwrap();
        }
        assert_eq!(peak.load(Ordering::SeqCst), 2);
        assert_eq!(active.load(Ordering::SeqCst), 0);
        assert_eq!(mvcc.latest_commit_ts(), 6);
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 2);

        memtable.v8_multi_lane().unwrap().close_all()?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn multi_lane_async_preparation_permit_reclaimed_on_cancel_reroute_and_error()
    -> anyhow::Result<()> {
        use std::future::Future as _;
        use std::task::{Context, Poll, Waker};

        use crate::wal::v8::multi_lane::LaneAvailability;

        let dir = tempfile::tempdir()?;
        let (memtable, _) = open_test_multi_lane_memtable(dir.path(), 2)?;
        let mvcc = super::LsmMvccInner::new_with_v8_native_prep_permits(0, 2);
        let multi = memtable.v8_multi_lane().unwrap();
        let make_val = |s: &[u8]| {
            let mut v = Vec::with_capacity(1 + s.len());
            v.push(crate::vlog::KvKind::Inline as u8);
            v.extend_from_slice(s);
            bytes::Bytes::from(v)
        };

        // 1. Cancellation while waiting for the global preparation permit.
        let p1 = mvcc.v8_native_preparation_permit().await?;
        let p2 = mvcc.v8_native_preparation_permit().await?;
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 0);
        {
            let mut fut = std::pin::pin!(mvcc.write_v8_multi_lane_point_async(
                b"cancelled",
                make_val(b"cv"),
                &memtable,
            ));
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        }
        drop(p1);
        drop(p2);
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 2);
        let ts_after_cancel = mvcc
            .write_v8_multi_lane_point_async(b"ok-after-cancel", make_val(b"ok"), &memtable)
            .await?;
        assert_eq!(ts_after_cancel, 1);
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 2);

        // 2. Reroute drops the preparation permit before retrying the other lane.
        let mut attempts = Vec::new();
        let mut flipped_lane = None;
        let ts_rerouted = mvcc
            .write_v8_multi_lane_point_async_with_hook(
                b"reroute",
                make_val(b"rv"),
                &memtable,
                |lane_id| {
                    assert_eq!(mvcc.v8_native_preparation_available_permits(), 1);
                    attempts.push(lane_id);
                    if flipped_lane.is_none() {
                        flipped_lane = Some(lane_id);
                        multi
                            .set_lane_availability(lane_id, LaneAvailability::Rotating)
                            .unwrap();
                    }
                },
            )
            .await?;
        let chosen = flipped_lane.expect("hook must observe first lane");
        assert_eq!(attempts, vec![chosen, 1 - chosen]);
        assert_eq!(ts_rerouted, 2);
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 2);

        // 3. Error after acquiring permit releases the permit cleanly.
        multi.set_lane_availability(chosen, LaneAvailability::Active)?;
        let err = mvcc
            .write_v8_multi_lane_point_async_with_hook(
                b"error-case",
                make_val(b"ev"),
                &memtable,
                |_| {
                    assert_eq!(mvcc.v8_native_preparation_available_permits(), 1);
                    multi
                        .set_lane_availability(0, LaneAvailability::Rotating)
                        .unwrap();
                    multi
                        .set_lane_availability(1, LaneAvailability::Rotating)
                        .unwrap();
                },
            )
            .await;
        assert!(err.is_err());
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 2);

        multi.close_all()?;
        Ok(())
    }

    #[test]
    fn mvcc_hot_fields_are_cache_line_isolated() {
        let mvcc = super::LsmMvccInner::new(0);
        let pad = super::MVCC_CACHE_LINE_PAD;

        let hot_fields: [(&str, usize, usize); 8] = [
            (
                "write_lock",
                std::mem::offset_of!(super::LsmMvccInner, write_lock),
                std::mem::size_of_val(&mvcc.write_lock),
            ),
            (
                "current_ts",
                std::mem::offset_of!(super::LsmMvccInner, current_ts),
                std::mem::size_of_val(&mvcc.current_ts),
            ),
            (
                "next_commit_ts",
                std::mem::offset_of!(super::LsmMvccInner, next_commit_ts),
                std::mem::size_of_val(&mvcc.next_commit_ts),
            ),
            (
                "recorded_at_high_water_ns",
                std::mem::offset_of!(super::LsmMvccInner, recorded_at_high_water_ns),
                std::mem::size_of_val(&mvcc.recorded_at_high_water_ns),
            ),
            (
                "publication",
                std::mem::offset_of!(super::LsmMvccInner, publication),
                std::mem::size_of_val(&mvcc.publication),
            ),
            (
                "commit_gate",
                std::mem::offset_of!(super::LsmMvccInner, commit_gate),
                std::mem::size_of_val(&mvcc.commit_gate),
            ),
            (
                "frontier",
                std::mem::offset_of!(super::LsmMvccInner, frontier),
                std::mem::size_of_val(&mvcc.frontier),
            ),
            (
                "in_flight",
                std::mem::offset_of!(super::LsmMvccInner, in_flight),
                std::mem::size_of_val(&mvcc.in_flight),
            ),
        ];

        for &(name, offset, size) in &hot_fields {
            assert!(size > 0, "{name} must be non-empty");
            assert_eq!(
                offset % pad,
                0,
                "{name} offset {offset} must be aligned to {pad} bytes"
            );
        }

        let ranges_disjoint = |(offset_a, size_a): (usize, usize),
                               (offset_b, size_b): (usize, usize)| {
            let start_a = offset_a / pad;
            let end_a = (offset_a + size_a - 1) / pad;
            let start_b = offset_b / pad;
            let end_b = (offset_b + size_b - 1) / pad;
            end_a < start_b || end_b < start_a
        };

        for i in 0..hot_fields.len() {
            let (name_a, offset_a, size_a) = hot_fields[i];
            for &(name_b, offset_b, size_b) in &hot_fields[i + 1..] {
                assert!(
                    ranges_disjoint((offset_a, size_a), (offset_b, size_b)),
                    "hot fields {name_a} ([{offset_a}, {})) and {name_b} ([{offset_b}, {})) share a {pad}-byte cache-line group",
                    offset_a + size_a,
                    offset_b + size_b
                );
            }
        }

        let v8_prep = (
            std::mem::offset_of!(super::LsmMvccInner, v8_native_preparation),
            std::mem::size_of_val(&mvcc.v8_native_preparation),
        );
        for &(name, offset, size) in &hot_fields {
            assert!(
                ranges_disjoint((offset, size), v8_prep),
                "read-mostly v8_native_preparation shares a {pad}-byte cache-line group with {name}"
            );
        }
    }
}
