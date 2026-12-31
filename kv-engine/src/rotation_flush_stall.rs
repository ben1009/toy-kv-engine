//! Bench-only attribution counters for PITR barrier, V8 WAL rotation/seal,
//! archive, and memtable flush stalls.
//!
//! Uses a single mutex-guarded state so `reset`, `freeze_window`, `start_phase`,
//! `Drop`, and `snapshot` are linearizable and every phase (including spans
//! still in progress at `window_start` or `window_end`) is clipped to the exact
//! `[window_start, window_end]` intersection.

use std::{
    cell::RefCell,
    marker::PhantomData,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use parking_lot::Mutex;

static NEXT_PROFILE_ID: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static ROTATION_SCOPE_STACK: RefCell<Vec<(u64, u64)>> = const { RefCell::new(Vec::new()) };
}

const MAX_ROTATION_EVENTS: usize = 256;
const MAX_LOCK_EVENTS: usize = 256;
const LOCK_EVENT_MIN_NS: u64 = 1_000_000;

/// Identifier for a tracked coordination mutex.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum TrackedLockId {
    PitrBarrier = 0,
    State = 1,
}

impl TrackedLockId {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PitrBarrier => "pitr_barrier_lock",
            Self::State => "state_lock",
        }
    }

    #[inline]
    pub const fn other(self) -> Self {
        match self {
            Self::PitrBarrier => Self::State,
            Self::State => Self::PitrBarrier,
        }
    }
}

/// Identifier for a production call site acquiring a tracked lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum LockHolderId {
    RotateMultiLane = 0,
    RotateSingleLaneAsync = 1,
    SealRotateMultiLane = 2,
    SealRotateV8Single = 3,
    SealRotateV7Single = 4,
    BgArchiveCommit = 5,
    BgArchiveStatePersist = 6,
    ReconcileSourceSpoolWait = 7,
    ReconcileDurableObligations = 8,
    MaintenanceBackground = 9,
    MaintenanceInner = 10,
    FlushPhase1Select = 11,
    FlushPhase3Publish = 12,
    FlushPostPublishSnapshot = 13,
    ForceFlush = 14,
    TryFreezeMemtable = 15,
    CompactionPublish = 16,
    ForceFullCompactionPublish = 17,
    TtlWholesaleDrop = 18,
    VlogGc = 19,
    ManifestPersistPitrLifecycle = 20,
    ManifestPersistActiveBoundary = 21,
    CreateRecoveryPoint = 22,
    CheckpointBoundary = 23,
    SyncActiveWal = 24,
    ResumeOrEnablePitr = 25,
    CloseOrDisablePitr = 26,
    Other = 27,
}

const NUM_LOCK_HOLDERS: usize = 28;

impl LockHolderId {
    pub const ALL: [Self; NUM_LOCK_HOLDERS] = [
        Self::RotateMultiLane,
        Self::RotateSingleLaneAsync,
        Self::SealRotateMultiLane,
        Self::SealRotateV8Single,
        Self::SealRotateV7Single,
        Self::BgArchiveCommit,
        Self::BgArchiveStatePersist,
        Self::ReconcileSourceSpoolWait,
        Self::ReconcileDurableObligations,
        Self::MaintenanceBackground,
        Self::MaintenanceInner,
        Self::FlushPhase1Select,
        Self::FlushPhase3Publish,
        Self::FlushPostPublishSnapshot,
        Self::ForceFlush,
        Self::TryFreezeMemtable,
        Self::CompactionPublish,
        Self::ForceFullCompactionPublish,
        Self::TtlWholesaleDrop,
        Self::VlogGc,
        Self::ManifestPersistPitrLifecycle,
        Self::ManifestPersistActiveBoundary,
        Self::CreateRecoveryPoint,
        Self::CheckpointBoundary,
        Self::SyncActiveWal,
        Self::ResumeOrEnablePitr,
        Self::CloseOrDisablePitr,
        Self::Other,
    ];

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RotateMultiLane => "rotate_multi_lane",
            Self::RotateSingleLaneAsync => "rotate_single_lane_async",
            Self::SealRotateMultiLane => "seal_rotate_multi_lane",
            Self::SealRotateV8Single => "seal_rotate_v8_single",
            Self::SealRotateV7Single => "seal_rotate_v7_single",
            Self::BgArchiveCommit => "bg_archive_commit",
            Self::BgArchiveStatePersist => "bg_archive_state_persist",
            Self::ReconcileSourceSpoolWait => "reconcile_source_spool_wait",
            Self::ReconcileDurableObligations => "reconcile_durable_obligations",
            Self::MaintenanceBackground => "maintenance_background",
            Self::MaintenanceInner => "maintenance_inner",
            Self::FlushPhase1Select => "flush_phase1_select",
            Self::FlushPhase3Publish => "flush_phase3_publish",
            Self::FlushPostPublishSnapshot => "flush_post_publish_snapshot",
            Self::ForceFlush => "force_flush",
            Self::TryFreezeMemtable => "try_freeze_memtable",
            Self::CompactionPublish => "compaction_publish",
            Self::ForceFullCompactionPublish => "force_full_compaction_publish",
            Self::TtlWholesaleDrop => "ttl_wholesale_drop",
            Self::VlogGc => "vlog_gc",
            Self::ManifestPersistPitrLifecycle => "manifest_persist_pitr_lifecycle",
            Self::ManifestPersistActiveBoundary => "manifest_persist_active_boundary",
            Self::CreateRecoveryPoint => "create_recovery_point",
            Self::CheckpointBoundary => "checkpoint_boundary",
            Self::SyncActiveWal => "sync_active_wal",
            Self::ResumeOrEnablePitr => "resume_or_enable_pitr",
            Self::CloseOrDisablePitr => "close_or_disable_pitr",
            Self::Other => "other",
        }
    }

    #[inline]
    pub const fn category(self) -> &'static str {
        match self {
            Self::RotateMultiLane
            | Self::RotateSingleLaneAsync
            | Self::SealRotateMultiLane
            | Self::SealRotateV8Single
            | Self::SealRotateV7Single => "rotation",
            Self::BgArchiveCommit | Self::BgArchiveStatePersist => "archive",
            Self::ReconcileSourceSpoolWait
            | Self::ReconcileDurableObligations
            | Self::MaintenanceBackground
            | Self::MaintenanceInner => "reconcile",
            Self::FlushPhase1Select
            | Self::FlushPhase3Publish
            | Self::FlushPostPublishSnapshot
            | Self::ForceFlush
            | Self::TryFreezeMemtable => "flush",
            Self::CompactionPublish
            | Self::ForceFullCompactionPublish
            | Self::TtlWholesaleDrop
            | Self::VlogGc => "compaction",
            Self::ManifestPersistPitrLifecycle | Self::ManifestPersistActiveBoundary => "manifest",
            Self::CreateRecoveryPoint
            | Self::CheckpointBoundary
            | Self::SyncActiveWal
            | Self::ResumeOrEnablePitr
            | Self::CloseOrDisablePitr
            | Self::Other => "lifecycle",
        }
    }
}

/// Aggregated wait, hold, and synchronous-archive metrics for one `(lock, holder)` pair.
///
/// `sync_archive_count` and `sync_archive_max_ns` use per-segment granularity
/// (each call to `record_sync_archive_under_barrier` counts as one segment).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LockHolderStatSnapshot {
    pub lock: &'static str,
    pub holder: &'static str,
    pub category: &'static str,
    pub wait_count: u64,
    pub wait_total_ns: u64,
    pub wait_max_ns: u64,
    pub hold_count: u64,
    pub hold_total_ns: u64,
    pub hold_max_ns: u64,
    pub sync_archive_count: u64,
    pub sync_archive_total_ns: u64,
    pub sync_archive_max_ns: u64,
}

/// Individual notable lock acquisition event for cross-lock stall timeline analysis.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LockEventSnapshot {
    pub lock: &'static str,
    pub holder: &'static str,
    pub category: &'static str,
    pub rotation_id: Option<u64>,
    pub wait_started_offset_ns: u64,
    pub acquired_offset_ns: u64,
    pub wait_ns: u64,
    pub hold_ns: u64,
    pub blocking_holder: Option<&'static str>,
    pub other_lock_holder: Option<&'static str>,
    pub sync_archive_ns: u64,
    pub sync_archive_segments: u32,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct LockHolderAccum {
    wait_count: u64,
    wait_total_ns: u64,
    wait_max_ns: u64,
    hold_count: u64,
    hold_total_ns: u64,
    hold_max_ns: u64,
    sync_archive_count: u64,
    sync_archive_total_ns: u64,
    sync_archive_max_ns: u64,
}

impl LockHolderAccum {
    #[inline]
    fn add_wait(&mut self, elapsed: Duration) {
        let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.wait_count = self.wait_count.saturating_add(1);
        self.wait_total_ns = self.wait_total_ns.saturating_add(ns);
        self.wait_max_ns = self.wait_max_ns.max(ns);
    }

    #[inline]
    fn add_hold(&mut self, elapsed: Duration) {
        let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.hold_count = self.hold_count.saturating_add(1);
        self.hold_total_ns = self.hold_total_ns.saturating_add(ns);
        self.hold_max_ns = self.hold_max_ns.max(ns);
    }

    #[inline]
    fn add_sync_archive(&mut self, total_ns: u64, max_ns: u64, segments: u64) {
        self.sync_archive_count = self.sync_archive_count.saturating_add(segments);
        self.sync_archive_total_ns = self.sync_archive_total_ns.saturating_add(total_ns);
        self.sync_archive_max_ns = self.sync_archive_max_ns.max(max_ns);
    }

    #[inline]
    fn is_nonzero(&self) -> bool {
        self.wait_count > 0 || self.hold_count > 0 || self.sync_archive_count > 0
    }
}

#[derive(Clone, Copy, Debug)]
struct ActiveLockHold {
    token: u64,
    lock: TrackedLockId,
    holder: LockHolderId,
    rotation_id: Option<u64>,
    wait_started: Instant,
    acquired: Instant,
    blocking_holder: Option<LockHolderId>,
    other_lock_holder: Option<LockHolderId>,
    sync_archive_ns: u64,
    sync_archive_max_ns: u64,
    sync_archive_segments: u32,
}

#[derive(Clone, Copy, Debug)]
struct PendingLockWait {
    token: u64,
    lock: TrackedLockId,
    holder: LockHolderId,
    wait_started: Instant,
}

struct PendingWaitGuard<'a> {
    profile: &'a RotationFlushStallProfile,
    token: u64,
    armed: bool,
}

impl Drop for PendingWaitGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        if self.armed {
            let mut state = self.profile.state.lock();
            if let Some(idx) = state
                .pending_waits
                .iter()
                .position(|p| p.token == self.token)
            {
                state.pending_waits.swap_remove(idx);
            }
        }
    }
}

/// RAII guard attributing a lock acquisition's hold duration on drop.
///
/// Always bind BEFORE the underlying `parking_lot::MutexGuard` so Rust drops
/// the mutex guard first and ends the measured hold strictly after unlock:
/// `let (_trace, guard) = profile.lock_tracked(...);`.
pub struct LockHoldGuard<'a> {
    profile: &'a RotationFlushStallProfile,
    token: u64,
    wait_ns: u64,
}

impl LockHoldGuard<'_> {
    #[inline]
    pub const fn wait_ns(&self) -> u64 {
        self.wait_ns
    }
}

impl Drop for LockHoldGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.profile.finish_lock_token(self.token);
    }
}

/// RAII guard associating nested lock acquisitions on the current thread with
/// the active rotation segment ID for a specific [`RotationFlushStallProfile`].
pub struct RotationScopeGuard<'a> {
    profile_id: u64,
    segment_id: u64,
    _marker: PhantomData<(&'a RotationFlushStallProfile, *const ())>,
}

impl Drop for RotationScopeGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        ROTATION_SCOPE_STACK.with(|stack| {
            let mut stack = stack.borrow_mut();
            if let Some(idx) = stack
                .iter()
                .rposition(|&(pid, seg)| pid == self.profile_id && seg == self.segment_id)
            {
                stack.remove(idx);
            }
        });
    }
}

/// Point-in-time snapshot of a single stall phase.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StallPhaseSnapshot {
    pub count: u64,
    pub total_ns: u64,
    pub max_ns: u64,
}

impl StallPhaseSnapshot {
    #[inline]
    fn add_duration(&mut self, elapsed: Duration) {
        let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.count = self.count.saturating_add(1);
        self.total_ns = self.total_ns.saturating_add(ns);
        self.max_ns = self.max_ns.max(ns);
    }
}

/// Per-rotation timeline record tying a V8 segment rotation to its phase durations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RotationEventSnapshot {
    pub segment_id: u64,
    pub successor_segment_id: u64,
    pub lane_count: u8,
    pub started_offset_ns: u64,
    pub admission_stopped_ns: u64,
    pub seal_wait_state_lock_ns: u64,
    pub seal_prepare_ns: u64,
    pub seal_read_and_hash_ns: u64,
    pub seal_stage_sidecar_ns: u64,
    pub seal_truncate_sync_wal_ns: u64,
    pub seal_publish_sidecar_ns: u64,
    pub seal_persist_manifest_ns: u64,
    pub seal_create_successor_wal_ns: u64,
    pub seal_start_successor_workers_ns: u64,
    pub install_successor_ns: u64,
    pub seal_total_ns: u64,
    pub archive_ns: u64,
    pub incremental_seal_hit: bool,
    pub incremental_seal_background_scanned_bytes: u64,
    pub incremental_seal_rotation_tail_bytes: u64,
    pub incremental_seal_quota_pause_count: u64,
    pub incremental_seal_fallback_reason: &'static str,
    pub archive_async_enqueued: bool,
    pub archive_queue_depth_at_enqueue: u64,
    pub archive_backpressure_wait_ns: u64,
    pub pitr_barrier_lock_wait_ns: u64,
}

/// RAII guard that removes an active span on drop and folds its clipped
/// duration into the owning [`RotationFlushStallProfile`].
pub struct PhaseSpanGuard<'a> {
    profile: &'a RotationFlushStallProfile,
    token: u64,
}

impl Drop for PhaseSpanGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.profile.finish_token(self.token);
    }
}

#[inline]
fn clip_interval(
    started: Instant,
    ended: Instant,
    window_start: Option<Instant>,
    window_end: Option<Instant>,
) -> Option<Duration> {
    let eff_start = window_start.map_or(started, |ws| started.max(ws));
    let eff_end = window_end.map_or(ended, |we| ended.min(we));
    if eff_end > eff_start {
        Some(eff_end.duration_since(eff_start))
    } else {
        None
    }
}

/// Identifier for one tracked rotation/flush/PITR stall phase.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum StallPhaseId {
    PitrBarrierLockWait = 0,
    PitrAdmissionStopped = 1,
    PitrStopAdmissionCapture = 2,
    PitrReconcileBeforeSeal = 3,
    V8SealSyncWal = 4,
    V8SealPersistActiveBoundary = 5,
    V8SealWaitSegmentsLock = 6,
    V8SealWaitStateLock = 7,
    V8SealWaitActiveMemtableLock = 8,
    V8SealPrepare = 9,
    V8SealPersistStarted = 10,
    V8SealInstallSidecar = 11,
    V8SealPersistSealed = 12,
    V8SealInstallSuccessor = 13,
    V8SealTotal = 14,
    PitrArchiveTotal = 15,
    FlushWaitStateLock = 16,
    FlushBuildSst = 17,
    FlushManifestAndPublish = 18,
    FlushTotal = 19,
    FlushWaitFlushLock = 20,
    FlushHashSst = 21,
    FlushDropMemtable = 22,
    FlushPitrReclaim = 23,
    ArchiveReadSource = 24,
    ArchiveVerifyObjects = 25,
    ArchiveStageAndSync = 26,
    FlushEncodeSst = 27,
    FlushSyncSst = 28,
    FlushBuildTrailer = 29,
    FlushBackfillCache = 30,
    V8SealReadAndHash = 31,
    V8SealStageSidecar = 32,
    V8SealTruncateSyncWal = 33,
    V8SealPublishSidecar = 34,
    V8SealCreateSuccessorWal = 35,
    V8SealStartSuccessorWorkers = 36,
    V8SealPersistNewMemtable = 37,
    PitrSyncArchiveUnderBarrier = 38,
    PitrArchiveLockWait = 39,
}

const NUM_STALL_PHASES: usize = 40;

#[derive(Debug)]
struct StallProfileState {
    window_start: Option<Instant>,
    window_end: Option<Instant>,
    next_token: u64,
    active_spans: Vec<(u64, StallPhaseId, Instant)>,
    admission_stopped_token: Option<u64>,
    stats: [StallPhaseSnapshot; NUM_STALL_PHASES],
    rotation_events: Vec<RotationEventSnapshot>,
    lock_stats: [[LockHolderAccum; NUM_LOCK_HOLDERS]; 2],
    active_locks: Vec<ActiveLockHold>,
    pending_waits: Vec<PendingLockWait>,
    current_holder: [Option<(u64, LockHolderId)>; 2],
    lock_events: Vec<LockEventSnapshot>,
}

impl Default for StallProfileState {
    fn default() -> Self {
        Self {
            window_start: None,
            window_end: None,
            next_token: 0,
            active_spans: Vec::new(),
            admission_stopped_token: None,
            stats: [StallPhaseSnapshot::default(); NUM_STALL_PHASES],
            rotation_events: Vec::new(),
            lock_stats: [[LockHolderAccum::default(); NUM_LOCK_HOLDERS]; 2],
            active_locks: Vec::new(),
            pending_waits: Vec::new(),
            current_holder: [None; 2],
            lock_events: Vec::new(),
        }
    }
}

/// Point-in-time snapshot of all rotation/flush/PITR stall phases.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RotationFlushStallSnapshot {
    pub pitr_barrier_lock_wait: StallPhaseSnapshot,
    pub pitr_admission_stopped: StallPhaseSnapshot,
    pub pitr_stop_admission_capture: StallPhaseSnapshot,
    pub pitr_reconcile_before_seal: StallPhaseSnapshot,
    pub v8_seal_sync_wal: StallPhaseSnapshot,
    pub v8_seal_persist_active_boundary: StallPhaseSnapshot,
    pub v8_seal_wait_segments_lock: StallPhaseSnapshot,
    pub v8_seal_wait_state_lock: StallPhaseSnapshot,
    pub v8_seal_wait_active_memtable_lock: StallPhaseSnapshot,
    pub v8_seal_prepare: StallPhaseSnapshot,
    pub v8_seal_read_and_hash: StallPhaseSnapshot,
    pub v8_seal_stage_sidecar: StallPhaseSnapshot,
    pub v8_seal_persist_started: StallPhaseSnapshot,
    pub v8_seal_install_sidecar: StallPhaseSnapshot,
    pub v8_seal_truncate_sync_wal: StallPhaseSnapshot,
    pub v8_seal_publish_sidecar: StallPhaseSnapshot,
    pub v8_seal_persist_sealed: StallPhaseSnapshot,
    pub v8_seal_install_successor: StallPhaseSnapshot,
    pub v8_seal_create_successor_wal: StallPhaseSnapshot,
    pub v8_seal_start_successor_workers: StallPhaseSnapshot,
    pub v8_seal_persist_new_memtable: StallPhaseSnapshot,
    pub v8_seal_total: StallPhaseSnapshot,
    pub pitr_archive_total: StallPhaseSnapshot,
    pub flush_wait_state_lock: StallPhaseSnapshot,
    pub flush_wait_flush_lock: StallPhaseSnapshot,
    pub flush_build_sst: StallPhaseSnapshot,
    pub flush_manifest_and_publish: StallPhaseSnapshot,
    pub flush_total: StallPhaseSnapshot,
    pub flush_hash_sst: StallPhaseSnapshot,
    pub flush_encode_sst: StallPhaseSnapshot,
    pub flush_sync_sst: StallPhaseSnapshot,
    pub flush_build_trailer: StallPhaseSnapshot,
    pub flush_backfill_cache: StallPhaseSnapshot,
    pub flush_drop_memtable: StallPhaseSnapshot,
    pub flush_pitr_reclaim: StallPhaseSnapshot,
    pub archive_read_source: StallPhaseSnapshot,
    pub archive_verify_objects: StallPhaseSnapshot,
    pub archive_stage_and_sync: StallPhaseSnapshot,
    pub pitr_sync_archive_under_barrier: StallPhaseSnapshot,
    pub pitr_archive_lock_wait: StallPhaseSnapshot,
    pub admission_stopped_in_progress_ns: u64,
    pub rotation_events: Vec<RotationEventSnapshot>,
    pub lock_holder_stats: Vec<LockHolderStatSnapshot>,
    pub lock_events: Vec<LockEventSnapshot>,
}

/// Bench-only profile collecting wall-time breakdowns across PITR barrier,
/// V8 WAL rotation/seal, archive, and memtable flush paths.
#[derive(Debug)]
pub struct RotationFlushStallProfile {
    id: u64,
    state: Mutex<StallProfileState>,
}

impl Default for RotationFlushStallProfile {
    fn default() -> Self {
        Self {
            id: NEXT_PROFILE_ID.fetch_add(1, Ordering::Relaxed),
            state: Mutex::new(StallProfileState::default()),
        }
    }
}

impl RotationFlushStallProfile {
    /// Start tracking an active span for `phase`; the clipped duration is
    /// recorded when the returned guard is dropped (and folded as in-progress
    /// if `snapshot()` is called before drop).
    #[inline]
    pub fn start_phase(&self, phase: StallPhaseId) -> PhaseSpanGuard<'_> {
        let now = Instant::now();
        let mut state = self.state.lock();
        let token = state.next_token;
        state.next_token = state.next_token.wrapping_add(1);
        state.active_spans.push((token, phase, now));
        PhaseSpanGuard {
            profile: self,
            token,
        }
    }

    #[inline]
    fn finish_token(&self, token: u64) -> Option<Duration> {
        let now = Instant::now();
        let mut state = self.state.lock();
        let idx = state
            .active_spans
            .iter()
            .position(|(t, _, _)| *t == token)?;
        let (_, phase, started) = state.active_spans.swap_remove(idx);
        let clipped = clip_interval(started, now, state.window_start, state.window_end);
        if let Some(elapsed) = clipped {
            state.stats[phase as usize].add_duration(elapsed);
        }
        clipped
    }

    /// Fold an accumulated sub-phase duration (for example, lock-free streaming
    /// SHA-256 hashing folded once at SST finish) into `phase`, clipped to the
    /// active measurement window.
    #[inline]
    pub fn record_phase_duration(&self, phase: StallPhaseId, elapsed: Duration) {
        let now = Instant::now();
        let started = now.checked_sub(elapsed).unwrap_or(now);
        let mut state = self.state.lock();
        if let Some(clipped) = clip_interval(started, now, state.window_start, state.window_end) {
            state.stats[phase as usize].add_duration(clipped);
        }
    }

    /// Mark the moment commit admission stopped.
    #[inline]
    pub fn begin_admission_stopped(&self) {
        let now = Instant::now();
        let mut state = self.state.lock();
        if let Some(old_token) = state.admission_stopped_token.take()
            && let Some(idx) = state
                .active_spans
                .iter()
                .position(|(t, _, _)| *t == old_token)
        {
            let (_, phase, started) = state.active_spans.swap_remove(idx);
            if let Some(elapsed) = clip_interval(started, now, state.window_start, state.window_end)
            {
                state.stats[phase as usize].add_duration(elapsed);
            }
        }
        let token = state.next_token;
        state.next_token = state.next_token.wrapping_add(1);
        state
            .active_spans
            .push((token, StallPhaseId::PitrAdmissionStopped, now));
        state.admission_stopped_token = Some(token);
    }

    /// Record elapsed time since commit admission stopped (if armed),
    /// clipped to `[window_start, window_end]`.
    #[inline]
    pub fn end_admission_stopped(&self) {
        let now = Instant::now();
        let mut state = self.state.lock();
        let Some(token) = state.admission_stopped_token.take() else {
            return;
        };
        let Some(idx) = state.active_spans.iter().position(|(t, _, _)| *t == token) else {
            return;
        };
        let (_, phase, started) = state.active_spans.swap_remove(idx);
        if let Some(elapsed) = clip_interval(started, now, state.window_start, state.window_end) {
            state.stats[phase as usize].add_duration(elapsed);
            let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
            if let Some(last) = state.rotation_events.last_mut()
                && last.admission_stopped_ns == 0
            {
                last.admission_stopped_ns = ns;
            }
        }
    }

    /// Append a per-rotation timeline event (bounded at `MAX_ROTATION_EVENTS`).
    pub fn record_rotation_event(&self, mut event: RotationEventSnapshot, started: Instant) {
        let now = Instant::now();
        let mut state = self.state.lock();
        if clip_interval(started, now, state.window_start, state.window_end).is_none() {
            return;
        }
        event.started_offset_ns = state.window_start.map_or(0, |ws| {
            u64::try_from(started.saturating_duration_since(ws).as_nanos()).unwrap_or(u64::MAX)
        });
        if state.rotation_events.len() < MAX_ROTATION_EVENTS {
            state.rotation_events.push(event);
        }
    }

    /// Attach archive duration to the matching rotation event (if recorded),
    /// clipped to `[window_start, window_end]`.
    pub fn record_rotation_archive(&self, segment_id: u64, started: Instant) {
        let now = Instant::now();
        let mut state = self.state.lock();
        let Some(elapsed) = clip_interval(started, now, state.window_start, state.window_end)
        else {
            return;
        };
        let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        if let Some(ev) = state.rotation_events.iter_mut().rev().find(|e| {
            let lanes = u64::from(e.lane_count.max(1));
            segment_id >= e.segment_id && segment_id < e.segment_id.saturating_add(lanes)
        }) {
            ev.archive_ns = ev.archive_ns.saturating_add(ns);
        }
    }

    /// Annotate the latest rotation event for `segment_id` with asynchronous
    /// archive enqueue metadata.
    pub fn annotate_last_rotation_archive_enqueue(
        &self,
        segment_id: u64,
        enqueued: bool,
        queue_depth: u64,
        backpressure_wait_ns: u64,
    ) {
        let mut state = self.state.lock();
        if let Some(ev) = state.rotation_events.iter_mut().rev().find(|e| {
            let lanes = u64::from(e.lane_count.max(1));
            segment_id >= e.segment_id && segment_id < e.segment_id.saturating_add(lanes)
        }) {
            ev.archive_async_enqueued = enqueued;
            ev.archive_queue_depth_at_enqueue = queue_depth;
            ev.archive_backpressure_wait_ns = backpressure_wait_ns;
        }
    }

    /// Start attributing nested lock acquisitions on the current thread to
    /// `segment_id` for this profile until the returned guard drops.
    #[inline]
    pub fn enter_rotation_scope(&self, segment_id: u64) -> RotationScopeGuard<'_> {
        ROTATION_SCOPE_STACK.with(|stack| {
            stack.borrow_mut().push((self.id, segment_id));
        });
        RotationScopeGuard {
            profile_id: self.id,
            segment_id,
            _marker: PhantomData,
        }
    }

    #[inline]
    fn current_thread_rotation_id(&self) -> Option<u64> {
        ROTATION_SCOPE_STACK.with(|stack| {
            stack
                .borrow()
                .iter()
                .rev()
                .find(|&&(pid, _)| pid == self.id)
                .map(|&(_, seg)| seg)
        })
    }

    /// Acquire `mutex` while attributing wait time, hold time, holder identity,
    /// blocking holder, and the opposite lock's holder to this profile.
    ///
    /// Always destructure as `let (_trace, guard) = profile.lock_tracked(...)`
    /// so `guard` drops (unlocking `mutex`) before `_trace` finishes the hold.
    #[inline]
    pub fn lock_tracked<'a, T>(
        &'a self,
        mutex: &'a Mutex<T>,
        lock_id: TrackedLockId,
        holder: LockHolderId,
        rotation_id: Option<u64>,
    ) -> (LockHoldGuard<'a>, parking_lot::MutexGuard<'a, T>) {
        self.lock_tracked_inner(
            mutex,
            lock_id,
            holder,
            rotation_id,
            #[cfg(test)]
            None,
        )
    }

    #[cfg(test)]
    fn lock_tracked_with_contended_hook<'a, T>(
        &'a self,
        mutex: &'a Mutex<T>,
        lock_id: TrackedLockId,
        holder: LockHolderId,
        rotation_id: Option<u64>,
        on_contended: &dyn Fn(),
    ) -> (LockHoldGuard<'a>, parking_lot::MutexGuard<'a, T>) {
        self.lock_tracked_inner(mutex, lock_id, holder, rotation_id, Some(on_contended))
    }

    /// Returns the measured wait time (in nanoseconds) of the current holder of
    /// `pitr_barrier_lock`, or `0` if none is active.
    #[inline]
    pub fn current_pitr_barrier_wait_ns(&self) -> u64 {
        let state = self.state.lock();
        let Some((token, _)) = state.current_holder[TrackedLockId::PitrBarrier as usize] else {
            return 0;
        };
        state
            .active_locks
            .iter()
            .find(|h| h.token == token)
            .map_or(0, |active| {
                u64::try_from(
                    active
                        .acquired
                        .saturating_duration_since(active.wait_started)
                        .as_nanos(),
                )
                .unwrap_or(u64::MAX)
            })
    }

    #[inline]
    fn lock_tracked_inner<'a, T>(
        &'a self,
        mutex: &'a Mutex<T>,
        lock_id: TrackedLockId,
        holder: LockHolderId,
        rotation_id: Option<u64>,
        #[cfg(test)] on_contended: Option<&dyn Fn()>,
    ) -> (LockHoldGuard<'a>, parking_lot::MutexGuard<'a, T>) {
        let eff_rotation_id = rotation_id.or_else(|| self.current_thread_rotation_id());
        if let Some(guard) = mutex.try_lock() {
            let now = Instant::now();
            let mut state = self.state.lock();
            let token = state.next_token;
            state.next_token = state.next_token.wrapping_add(1);
            let other_lock_holder = state.current_holder[lock_id.other() as usize].map(|(_, h)| h);
            state.current_holder[lock_id as usize] = Some((token, holder));
            state.active_locks.push(ActiveLockHold {
                token,
                lock: lock_id,
                holder,
                rotation_id: eff_rotation_id,
                wait_started: now,
                acquired: now,
                blocking_holder: None,
                other_lock_holder,
                sync_archive_ns: 0,
                sync_archive_max_ns: 0,
                sync_archive_segments: 0,
            });
            return (
                LockHoldGuard {
                    profile: self,
                    token,
                    wait_ns: 0,
                },
                guard,
            );
        }

        let wait_started = Instant::now();
        let (wait_token, blocking_holder, other_lock_holder) = {
            let mut state = self.state.lock();
            let wait_token = state.next_token;
            state.next_token = state.next_token.wrapping_add(1);
            let blocking_holder = state.current_holder[lock_id as usize].map(|(_, h)| h);
            let other_lock_holder = state.current_holder[lock_id.other() as usize].map(|(_, h)| h);
            state.pending_waits.push(PendingLockWait {
                token: wait_token,
                lock: lock_id,
                holder,
                wait_started,
            });
            (wait_token, blocking_holder, other_lock_holder)
        };
        let mut pending_guard = PendingWaitGuard {
            profile: self,
            token: wait_token,
            armed: true,
        };
        #[cfg(test)]
        if let Some(hook) = on_contended {
            hook();
        }
        let guard = mutex.lock();
        let acquired = Instant::now();
        let wait_ns = u64::try_from(acquired.saturating_duration_since(wait_started).as_nanos())
            .unwrap_or(u64::MAX);
        let mut state = self.state.lock();
        if let Some(idx) = state
            .pending_waits
            .iter()
            .position(|p| p.token == wait_token)
        {
            state.pending_waits.swap_remove(idx);
        }
        pending_guard.armed = false;
        let token = state.next_token;
        state.next_token = state.next_token.wrapping_add(1);
        state.current_holder[lock_id as usize] = Some((token, holder));
        state.active_locks.push(ActiveLockHold {
            token,
            lock: lock_id,
            holder,
            rotation_id: eff_rotation_id,
            wait_started,
            acquired,
            blocking_holder,
            other_lock_holder,
            sync_archive_ns: 0,
            sync_archive_max_ns: 0,
            sync_archive_segments: 0,
        });
        (
            LockHoldGuard {
                profile: self,
                token,
                wait_ns,
            },
            guard,
        )
    }

    #[inline]
    fn record_lock_event(events: &mut Vec<LockEventSnapshot>, event: LockEventSnapshot) {
        if events.len() < MAX_LOCK_EVENTS {
            events.push(event);
            return;
        }
        let new_score = event.wait_ns.max(event.hold_ns);
        if let Some((min_idx, min_score)) = events
            .iter()
            .enumerate()
            .map(|(idx, e)| (idx, e.wait_ns.max(e.hold_ns)))
            .min_by_key(|&(_, score)| score)
            && new_score > min_score
        {
            events[min_idx] = event;
        }
    }

    #[inline]
    fn finish_lock_token(&self, token: u64) {
        let released = Instant::now();
        let mut state = self.state.lock();
        let Some(idx) = state.active_locks.iter().position(|h| h.token == token) else {
            return;
        };
        let active = state.active_locks.swap_remove(idx);
        let lock_idx = active.lock as usize;
        if state.current_holder[lock_idx].is_some_and(|(t, _)| t == token) {
            state.current_holder[lock_idx] = None;
        }
        let clipped_wait = clip_interval(
            active.wait_started,
            active.acquired,
            state.window_start,
            state.window_end,
        );
        let clipped_hold = clip_interval(
            active.acquired,
            released,
            state.window_start,
            state.window_end,
        );
        let acc = &mut state.lock_stats[lock_idx][active.holder as usize];
        let mut wait_ns = 0_u64;
        let mut hold_ns = 0_u64;
        if let Some(w) = clipped_wait {
            acc.add_wait(w);
            wait_ns = u64::try_from(w.as_nanos()).unwrap_or(u64::MAX);
        }
        if let Some(h) = clipped_hold {
            acc.add_hold(h);
            hold_ns = u64::try_from(h.as_nanos()).unwrap_or(u64::MAX);
        }
        if active.sync_archive_segments > 0 {
            acc.add_sync_archive(
                active.sync_archive_ns,
                active.sync_archive_max_ns,
                u64::from(active.sync_archive_segments),
            );
        }
        if (clipped_wait.is_some() || clipped_hold.is_some() || active.sync_archive_segments > 0)
            && (wait_ns >= LOCK_EVENT_MIN_NS
                || hold_ns >= LOCK_EVENT_MIN_NS
                || active.sync_archive_ns > 0)
        {
            let wait_started_offset_ns = state.window_start.map_or(0, |ws| {
                u64::try_from(active.wait_started.saturating_duration_since(ws).as_nanos())
                    .unwrap_or(u64::MAX)
            });
            let acquired_offset_ns = state.window_start.map_or(0, |ws| {
                u64::try_from(active.acquired.saturating_duration_since(ws).as_nanos())
                    .unwrap_or(u64::MAX)
            });
            Self::record_lock_event(
                &mut state.lock_events,
                LockEventSnapshot {
                    lock: active.lock.as_str(),
                    holder: active.holder.as_str(),
                    category: active.holder.category(),
                    rotation_id: active.rotation_id,
                    wait_started_offset_ns,
                    acquired_offset_ns,
                    wait_ns,
                    hold_ns,
                    blocking_holder: active.blocking_holder.map(LockHolderId::as_str),
                    other_lock_holder: active.other_lock_holder.map(LockHolderId::as_str),
                    sync_archive_ns: active.sync_archive_ns,
                    sync_archive_segments: active.sync_archive_segments,
                },
            );
        }
    }

    /// Record synchronous archive I/O executed while `pitr_barrier_lock` is held.
    #[inline]
    pub fn record_sync_archive_under_barrier(&self, started: Instant, elapsed: Duration) {
        let ended = started.checked_add(elapsed).unwrap_or_else(Instant::now);
        let mut state = self.state.lock();
        let Some(clipped) = clip_interval(started, ended, state.window_start, state.window_end)
        else {
            return;
        };
        state.stats[StallPhaseId::PitrSyncArchiveUnderBarrier as usize].add_duration(clipped);
        let ns = u64::try_from(clipped.as_nanos()).unwrap_or(u64::MAX);
        if let Some((token, _)) = state.current_holder[TrackedLockId::PitrBarrier as usize]
            && let Some(active) = state.active_locks.iter_mut().find(|h| h.token == token)
        {
            active.sync_archive_ns = active.sync_archive_ns.saturating_add(ns);
            active.sync_archive_max_ns = active.sync_archive_max_ns.max(ns);
            active.sync_archive_segments = active.sync_archive_segments.saturating_add(1);
        } else {
            state.lock_stats[TrackedLockId::PitrBarrier as usize][LockHolderId::Other as usize]
                .add_sync_archive(ns, ns, 1);
        }
    }

    /// Reset accumulated stats and open a fresh measurement window starting at `window_start`.
    /// Preserves `active_spans` (including any in-progress admission stop),
    /// `active_locks`, and `pending_waits` so spans straddling warmup -> measure are clipped
    /// instead of dropped.
    pub fn reset_at(&self, window_start: Instant) {
        let mut state = self.state.lock();
        state.stats = [StallPhaseSnapshot::default(); NUM_STALL_PHASES];
        state.rotation_events.clear();
        state.lock_stats = [[LockHolderAccum::default(); NUM_LOCK_HOLDERS]; 2];
        state.lock_events.clear();
        for active in &mut state.active_locks {
            active.sync_archive_ns = 0;
            active.sync_archive_max_ns = 0;
            active.sync_archive_segments = 0;
        }
        state.window_start = Some(window_start);
        state.window_end = None;
    }

    /// Reset accumulated stats and open a fresh measurement window starting now.
    pub fn reset(&self) {
        self.reset_at(Instant::now());
    }

    /// Freeze the upper bound of the measurement window at `window_end` (O(1), non-blocking).
    pub fn freeze_window_at(&self, window_end: Instant) {
        let mut state = self.state.lock();
        if state.window_end.is_none() {
            state.window_end = Some(window_end);
        }
    }

    /// Freeze the upper bound of the measurement window at `now` (O(1), non-blocking).
    pub fn freeze_window(&self) {
        self.freeze_window_at(Instant::now());
    }

    /// Snapshot every phase counter, folding ALL still-active spans clipped to
    /// `[window_start, window_end.unwrap_or(now)]` without mutating state.
    pub fn snapshot(&self) -> RotationFlushStallSnapshot {
        let now = Instant::now();
        let state = self.state.lock();
        let mut stats = state.stats;
        let effective_end = state.window_end.unwrap_or(now);
        let mut admission_stopped_in_progress_ns = 0_u64;
        for &(token, phase, started) in &state.active_spans {
            if let Some(elapsed) =
                clip_interval(started, effective_end, state.window_start, state.window_end)
            {
                stats[phase as usize].add_duration(elapsed);
                if state.admission_stopped_token == Some(token) {
                    admission_stopped_in_progress_ns =
                        u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
                }
            }
        }
        let mut lock_stats = state.lock_stats;
        for active in &state.active_locks {
            let acc = &mut lock_stats[active.lock as usize][active.holder as usize];
            if let Some(w) = clip_interval(
                active.wait_started,
                active.acquired.min(effective_end),
                state.window_start,
                state.window_end,
            ) {
                acc.add_wait(w);
            }
            if let Some(h) = clip_interval(
                active.acquired,
                effective_end,
                state.window_start,
                state.window_end,
            ) {
                acc.add_hold(h);
            }
            if active.sync_archive_segments > 0 {
                acc.add_sync_archive(
                    active.sync_archive_ns,
                    active.sync_archive_max_ns,
                    u64::from(active.sync_archive_segments),
                );
            }
        }
        for pending in &state.pending_waits {
            if let Some(w) = clip_interval(
                pending.wait_started,
                effective_end,
                state.window_start,
                state.window_end,
            ) {
                lock_stats[pending.lock as usize][pending.holder as usize].add_wait(w);
            }
        }
        let mut lock_holder_stats = Vec::new();
        for lock_id in [TrackedLockId::PitrBarrier, TrackedLockId::State] {
            for holder in LockHolderId::ALL {
                let acc = lock_stats[lock_id as usize][holder as usize];
                if acc.is_nonzero() {
                    lock_holder_stats.push(LockHolderStatSnapshot {
                        lock: lock_id.as_str(),
                        holder: holder.as_str(),
                        category: holder.category(),
                        wait_count: acc.wait_count,
                        wait_total_ns: acc.wait_total_ns,
                        wait_max_ns: acc.wait_max_ns,
                        hold_count: acc.hold_count,
                        hold_total_ns: acc.hold_total_ns,
                        hold_max_ns: acc.hold_max_ns,
                        sync_archive_count: acc.sync_archive_count,
                        sync_archive_total_ns: acc.sync_archive_total_ns,
                        sync_archive_max_ns: acc.sync_archive_max_ns,
                    });
                }
            }
        }
        RotationFlushStallSnapshot {
            pitr_barrier_lock_wait: stats[StallPhaseId::PitrBarrierLockWait as usize],
            pitr_admission_stopped: stats[StallPhaseId::PitrAdmissionStopped as usize],
            pitr_stop_admission_capture: stats[StallPhaseId::PitrStopAdmissionCapture as usize],
            pitr_reconcile_before_seal: stats[StallPhaseId::PitrReconcileBeforeSeal as usize],
            v8_seal_sync_wal: stats[StallPhaseId::V8SealSyncWal as usize],
            v8_seal_persist_active_boundary: stats
                [StallPhaseId::V8SealPersistActiveBoundary as usize],
            v8_seal_wait_segments_lock: stats[StallPhaseId::V8SealWaitSegmentsLock as usize],
            v8_seal_wait_state_lock: stats[StallPhaseId::V8SealWaitStateLock as usize],
            v8_seal_wait_active_memtable_lock: stats
                [StallPhaseId::V8SealWaitActiveMemtableLock as usize],
            v8_seal_prepare: stats[StallPhaseId::V8SealPrepare as usize],
            v8_seal_read_and_hash: stats[StallPhaseId::V8SealReadAndHash as usize],
            v8_seal_stage_sidecar: stats[StallPhaseId::V8SealStageSidecar as usize],
            v8_seal_persist_started: stats[StallPhaseId::V8SealPersistStarted as usize],
            v8_seal_install_sidecar: stats[StallPhaseId::V8SealInstallSidecar as usize],
            v8_seal_truncate_sync_wal: stats[StallPhaseId::V8SealTruncateSyncWal as usize],
            v8_seal_publish_sidecar: stats[StallPhaseId::V8SealPublishSidecar as usize],
            v8_seal_persist_sealed: stats[StallPhaseId::V8SealPersistSealed as usize],
            v8_seal_install_successor: stats[StallPhaseId::V8SealInstallSuccessor as usize],
            v8_seal_create_successor_wal: stats[StallPhaseId::V8SealCreateSuccessorWal as usize],
            v8_seal_start_successor_workers: stats
                [StallPhaseId::V8SealStartSuccessorWorkers as usize],
            v8_seal_persist_new_memtable: stats[StallPhaseId::V8SealPersistNewMemtable as usize],
            v8_seal_total: stats[StallPhaseId::V8SealTotal as usize],
            pitr_archive_total: stats[StallPhaseId::PitrArchiveTotal as usize],
            flush_wait_state_lock: stats[StallPhaseId::FlushWaitStateLock as usize],
            flush_wait_flush_lock: stats[StallPhaseId::FlushWaitFlushLock as usize],
            flush_build_sst: stats[StallPhaseId::FlushBuildSst as usize],
            flush_manifest_and_publish: stats[StallPhaseId::FlushManifestAndPublish as usize],
            flush_total: stats[StallPhaseId::FlushTotal as usize],
            flush_hash_sst: stats[StallPhaseId::FlushHashSst as usize],
            flush_encode_sst: stats[StallPhaseId::FlushEncodeSst as usize],
            flush_sync_sst: stats[StallPhaseId::FlushSyncSst as usize],
            flush_build_trailer: stats[StallPhaseId::FlushBuildTrailer as usize],
            flush_backfill_cache: stats[StallPhaseId::FlushBackfillCache as usize],
            flush_drop_memtable: stats[StallPhaseId::FlushDropMemtable as usize],
            flush_pitr_reclaim: stats[StallPhaseId::FlushPitrReclaim as usize],
            archive_read_source: stats[StallPhaseId::ArchiveReadSource as usize],
            archive_verify_objects: stats[StallPhaseId::ArchiveVerifyObjects as usize],
            archive_stage_and_sync: stats[StallPhaseId::ArchiveStageAndSync as usize],
            pitr_sync_archive_under_barrier: stats
                [StallPhaseId::PitrSyncArchiveUnderBarrier as usize],
            pitr_archive_lock_wait: stats[StallPhaseId::PitrArchiveLockWait as usize],
            admission_stopped_in_progress_ns,
            rotation_events: state.rotation_events.clone(),
            lock_holder_stats,
            lock_events: state.lock_events.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn in_progress_spans_are_clipped_to_window_start_and_end() {
        let profile = RotationFlushStallProfile::default();
        profile.begin_admission_stopped();
        let _seal_prepare = profile.start_phase(StallPhaseId::V8SealPrepare);
        let _flush_build = profile.start_phase(StallPhaseId::FlushBuildSst);
        let _archive = profile.start_phase(StallPhaseId::PitrArchiveTotal);
        std::thread::sleep(Duration::from_millis(20));

        // Reset opens window_start without clearing any active spans.
        profile.reset();
        std::thread::sleep(Duration::from_millis(25));
        profile.freeze_window();
        std::thread::sleep(Duration::from_millis(25));

        let snap = profile.snapshot();
        for (name, stat) in [
            ("admission", snap.pitr_admission_stopped),
            ("seal_prepare", snap.v8_seal_prepare),
            ("flush_build", snap.flush_build_sst),
            ("archive", snap.pitr_archive_total),
        ] {
            assert_eq!(stat.count, 1, "{name} should be counted once");
            assert!(
                stat.total_ns >= 10_000_000 && stat.total_ns <= 45_000_000,
                "{name} expected clipped to ~25ms window, got {}ns",
                stat.total_ns
            );
        }
        assert!(snap.admission_stopped_in_progress_ns > 0);

        // Dropping/ending after freeze_window keeps the exact frozen duration.
        drop((_seal_prepare, _flush_build, _archive));
        profile.end_admission_stopped();
        let after = profile.snapshot();
        assert_eq!(after.pitr_admission_stopped, snap.pitr_admission_stopped);
        assert_eq!(after.v8_seal_prepare, snap.v8_seal_prepare);
        assert_eq!(after.flush_build_sst, snap.flush_build_sst);
        assert_eq!(after.pitr_archive_total, snap.pitr_archive_total);
        assert_eq!(after.admission_stopped_in_progress_ns, 0);
    }

    #[test]
    fn spans_outside_window_contribute_zero() {
        let profile = RotationFlushStallProfile::default();
        {
            let _before = profile.start_phase(StallPhaseId::V8SealPrepare);
            std::thread::sleep(Duration::from_millis(5));
        }
        profile.reset();
        std::thread::sleep(Duration::from_millis(5));
        profile.freeze_window();
        {
            let _after = profile.start_phase(StallPhaseId::FlushTotal);
            std::thread::sleep(Duration::from_millis(5));
        }

        let snap = profile.snapshot();
        assert_eq!(snap.v8_seal_prepare.count, 0);
        assert_eq!(snap.v8_seal_prepare.total_ns, 0);
        assert_eq!(snap.flush_total.count, 0);
        assert_eq!(snap.flush_total.total_ns, 0);
    }

    #[test]
    fn multi_lane_rotation_archive_accumulates_across_generation_lanes() {
        let profile = RotationFlushStallProfile::default();
        profile.reset();
        let started = Instant::now();

        profile.record_rotation_event(
            RotationEventSnapshot {
                segment_id: 0,
                successor_segment_id: 4,
                lane_count: 4,
                ..RotationEventSnapshot::default()
            },
            started,
        );
        profile.record_rotation_event(
            RotationEventSnapshot {
                segment_id: 4,
                successor_segment_id: 8,
                lane_count: 4,
                ..RotationEventSnapshot::default()
            },
            started,
        );
        profile.record_rotation_event(
            RotationEventSnapshot {
                segment_id: 10,
                successor_segment_id: 11,
                lane_count: 1,
                ..RotationEventSnapshot::default()
            },
            started,
        );

        let t0 = Instant::now();
        std::thread::sleep(Duration::from_millis(1));
        for seg_id in 4..8 {
            profile.record_rotation_archive(seg_id, t0);
        }
        profile.annotate_last_rotation_archive_enqueue(4, true, 4, 123);
        profile.record_rotation_archive(10, t0);
        profile.record_rotation_archive(11, t0);

        let snap = profile.snapshot();
        assert_eq!(snap.rotation_events.len(), 3);
        assert_eq!(snap.rotation_events[0].archive_ns, 0);
        assert!(!snap.rotation_events[0].archive_async_enqueued);
        assert!(snap.rotation_events[1].archive_ns > 0);
        assert!(snap.rotation_events[1].archive_async_enqueued);
        assert_eq!(snap.rotation_events[1].archive_queue_depth_at_enqueue, 4);
        assert_eq!(snap.rotation_events[1].archive_backpressure_wait_ns, 123);
        assert!(snap.rotation_events[2].archive_ns > 0);
        assert!(!snap.rotation_events[2].archive_async_enqueued);
    }

    #[test]
    fn new_v8_seal_subphases_record_and_clip_to_window() {
        let profile = RotationFlushStallProfile::default();
        let phases = [
            StallPhaseId::V8SealReadAndHash,
            StallPhaseId::V8SealStageSidecar,
            StallPhaseId::V8SealTruncateSyncWal,
            StallPhaseId::V8SealPublishSidecar,
            StallPhaseId::V8SealCreateSuccessorWal,
            StallPhaseId::V8SealStartSuccessorWorkers,
            StallPhaseId::V8SealPersistNewMemtable,
        ];
        let guards: Vec<_> = phases.iter().map(|&p| profile.start_phase(p)).collect();
        std::thread::sleep(Duration::from_millis(10));
        profile.reset();
        std::thread::sleep(Duration::from_millis(15));
        profile.freeze_window();
        drop(guards);

        let snap = profile.snapshot();
        for (name, stat) in [
            ("read_and_hash", snap.v8_seal_read_and_hash),
            ("stage_sidecar", snap.v8_seal_stage_sidecar),
            ("truncate_sync_wal", snap.v8_seal_truncate_sync_wal),
            ("publish_sidecar", snap.v8_seal_publish_sidecar),
            ("create_successor_wal", snap.v8_seal_create_successor_wal),
            (
                "start_successor_workers",
                snap.v8_seal_start_successor_workers,
            ),
            ("persist_new_memtable", snap.v8_seal_persist_new_memtable),
        ] {
            assert_eq!(stat.count, 1, "{name} should be counted once");
            assert!(stat.total_ns > 0, "{name} total_ns should be > 0");
            assert!(stat.max_ns > 0, "{name} max_ns should be > 0");
        }
    }

    #[test]
    fn lock_attribution_records_wait_hold_cascade_and_sync_archive() {
        let profile = std::sync::Arc::new(RotationFlushStallProfile::default());
        let pitr_barrier = std::sync::Arc::new(Mutex::new(()));
        let state_lock = std::sync::Arc::new(Mutex::new(()));
        profile.reset();

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();

        let p_holder = std::sync::Arc::clone(&profile);
        let b_holder = std::sync::Arc::clone(&pitr_barrier);
        let s_holder = std::sync::Arc::clone(&state_lock);
        let holder_thread = std::thread::spawn(move || {
            let (_b_trace, _b_guard) = p_holder.lock_tracked(
                &b_holder,
                TrackedLockId::PitrBarrier,
                LockHolderId::ReconcileSourceSpoolWait,
                None,
            );
            let _rot_scope = p_holder.enter_rotation_scope(42);
            let (_s_trace, _s_guard) = p_holder.lock_tracked(
                &s_holder,
                TrackedLockId::State,
                LockHolderId::ReconcileDurableObligations,
                None,
            );
            let t0 = Instant::now();
            std::thread::sleep(Duration::from_millis(5));
            p_holder.record_sync_archive_under_barrier(t0, t0.elapsed());
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            drop(_s_guard);
            drop(_s_trace);
            drop(_b_guard);
            drop(_b_trace);
        });

        entered_rx.recv().unwrap();
        let (contended_tx, contended_rx) = std::sync::mpsc::channel();
        let p_waiter = std::sync::Arc::clone(&profile);
        let b_waiter = std::sync::Arc::clone(&pitr_barrier);
        let waiter_thread = std::thread::spawn(move || {
            let (trace, guard) = p_waiter.lock_tracked_with_contended_hook(
                &b_waiter,
                TrackedLockId::PitrBarrier,
                LockHolderId::RotateMultiLane,
                Some(44),
                &|| {
                    contended_tx.send(()).unwrap();
                },
            );
            assert!(trace.wait_ns() >= 5_000_000);
            drop(guard);
            drop(trace);
        });
        contended_rx.recv().unwrap();
        std::thread::sleep(Duration::from_millis(15));
        release_tx.send(()).unwrap();

        holder_thread.join().unwrap();
        waiter_thread.join().unwrap();

        let snap = profile.snapshot();
        assert_eq!(snap.pitr_sync_archive_under_barrier.count, 1);
        assert!(snap.pitr_sync_archive_under_barrier.total_ns > 0);

        let reconcile = snap
            .lock_holder_stats
            .iter()
            .find(|s| s.lock == "pitr_barrier_lock" && s.holder == "reconcile_source_spool_wait")
            .expect("reconcile holder stat");
        assert_eq!(reconcile.sync_archive_count, 1);
        assert!(reconcile.sync_archive_total_ns > 0);
        assert!(reconcile.hold_total_ns >= 15_000_000);

        let state_stat = snap
            .lock_holder_stats
            .iter()
            .find(|s| s.lock == "state_lock" && s.holder == "reconcile_durable_obligations")
            .expect("state holder stat");
        assert_eq!(state_stat.hold_count, 1);

        let waiter_ev = snap
            .lock_events
            .iter()
            .find(|e| e.holder == "rotate_multi_lane")
            .expect("waiter lock event");
        assert_eq!(
            waiter_ev.blocking_holder,
            Some("reconcile_source_spool_wait")
        );
        assert_eq!(
            waiter_ev.other_lock_holder,
            Some("reconcile_durable_obligations")
        );
        assert_eq!(waiter_ev.rotation_id, Some(44));
        assert!(waiter_ev.wait_ns >= 5_000_000);

        profile.reset();
        assert_eq!(profile.snapshot(), RotationFlushStallSnapshot::default());
    }

    #[test]
    fn lock_events_evict_smallest_to_preserve_worst_stalls() {
        let mut events = Vec::new();
        for i in 0..(MAX_LOCK_EVENTS + 5) {
            let ns = (i as u64 + 1) * 1_000_000;
            RotationFlushStallProfile::record_lock_event(
                &mut events,
                LockEventSnapshot {
                    lock: "pitr_barrier_lock",
                    holder: "rotate_multi_lane",
                    category: "rotation",
                    wait_ns: ns,
                    ..LockEventSnapshot::default()
                },
            );
        }
        assert_eq!(events.len(), MAX_LOCK_EVENTS);
        let min_ns = events.iter().map(|e| e.wait_ns).min().unwrap();
        let max_ns = events.iter().map(|e| e.wait_ns).max().unwrap();
        assert_eq!(min_ns, 6_000_000);
        assert_eq!(max_ns, (MAX_LOCK_EVENTS as u64 + 5) * 1_000_000);
    }

    #[test]
    fn rotation_scope_is_thread_local_and_profile_isolated() {
        let profile_a = std::sync::Arc::new(RotationFlushStallProfile::default());
        let profile_b = std::sync::Arc::new(RotationFlushStallProfile::default());
        let lock_a = std::sync::Arc::new(Mutex::new(()));
        let lock_b = Mutex::new(());
        profile_a.reset();
        profile_b.reset();

        let outer = profile_a.enter_rotation_scope(77);

        // Same thread, same profile -> inherits Some(77).
        {
            let (_trace, _guard) = profile_a.lock_tracked(
                &lock_a,
                TrackedLockId::State,
                LockHolderId::SealRotateMultiLane,
                None,
            );
            std::thread::sleep(Duration::from_millis(2));
        }

        // Same thread, different profile -> isolated (None).
        {
            let (_trace, _guard) = profile_b.lock_tracked(
                &lock_b,
                TrackedLockId::State,
                LockHolderId::FlushPhase1Select,
                None,
            );
            std::thread::sleep(Duration::from_millis(2));
        }

        // Different thread while outer scope is still active -> must NOT inherit Some(77).
        let p_other = std::sync::Arc::clone(&profile_a);
        let l_other = std::sync::Arc::clone(&lock_a);
        std::thread::spawn(move || {
            let (_trace, _guard) = p_other.lock_tracked(
                &l_other,
                TrackedLockId::State,
                LockHolderId::FlushPhase3Publish,
                None,
            );
            std::thread::sleep(Duration::from_millis(2));
        })
        .join()
        .unwrap();

        // Nested scope overrides to Some(88), popping restores Some(77).
        {
            let _inner = profile_a.enter_rotation_scope(88);
            let (_trace, _guard) = profile_a.lock_tracked(
                &lock_a,
                TrackedLockId::State,
                LockHolderId::CompactionPublish,
                None,
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        {
            let (_trace, _guard) = profile_a.lock_tracked(
                &lock_a,
                TrackedLockId::State,
                LockHolderId::ForceFlush,
                None,
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        drop(outer);

        // After dropping outer scope -> None.
        {
            let (_trace, _guard) = profile_a.lock_tracked(
                &lock_a,
                TrackedLockId::State,
                LockHolderId::TryFreezeMemtable,
                None,
            );
            std::thread::sleep(Duration::from_millis(2));
        }

        let snap_a = profile_a.snapshot();
        let rot_of = |holder: &str| {
            snap_a
                .lock_events
                .iter()
                .find(|e| e.holder == holder)
                .unwrap_or_else(|| {
                    panic!("missing lock event for {holder}: {:?}", snap_a.lock_events)
                })
                .rotation_id
        };
        assert_eq!(rot_of("seal_rotate_multi_lane"), Some(77));
        assert_eq!(rot_of("flush_phase3_publish"), None);
        assert_eq!(rot_of("compaction_publish"), Some(88));
        assert_eq!(rot_of("force_flush"), Some(77));
        assert_eq!(rot_of("try_freeze_memtable"), None);

        let snap_b = profile_b.snapshot();
        let ev_b = snap_b
            .lock_events
            .iter()
            .find(|e| e.holder == "flush_phase1_select")
            .expect("missing profile_b event");
        assert_eq!(ev_b.rotation_id, None);
    }

    #[test]
    fn pending_lock_wait_is_visible_in_snapshot_before_release() {
        let profile = std::sync::Arc::new(RotationFlushStallProfile::default());
        let pitr_barrier = std::sync::Arc::new(Mutex::new(()));
        profile.reset();

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (contended_tx, contended_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();

        let p_holder = std::sync::Arc::clone(&profile);
        let b_holder = std::sync::Arc::clone(&pitr_barrier);
        let holder = std::thread::spawn(move || {
            let (_trace, _guard) = p_holder.lock_tracked(
                &b_holder,
                TrackedLockId::PitrBarrier,
                LockHolderId::ReconcileSourceSpoolWait,
                None,
            );
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });

        entered_rx.recv().unwrap();
        let p_waiter = std::sync::Arc::clone(&profile);
        let b_waiter = std::sync::Arc::clone(&pitr_barrier);
        let waiter = std::thread::spawn(move || {
            let (_trace, _guard) = p_waiter.lock_tracked_with_contended_hook(
                &b_waiter,
                TrackedLockId::PitrBarrier,
                LockHolderId::RotateMultiLane,
                Some(9),
                &|| {
                    contended_tx.send(()).unwrap();
                },
            );
        });

        contended_rx.recv().unwrap();
        std::thread::sleep(Duration::from_millis(5));
        let mid_snap = profile.snapshot();
        let pending = mid_snap
            .lock_holder_stats
            .iter()
            .find(|s| s.lock == "pitr_barrier_lock" && s.holder == "rotate_multi_lane")
            .expect("pending waiter should be visible before release");
        assert_eq!(pending.wait_count, 1);
        assert!(pending.wait_total_ns > 0);
        assert_eq!(pending.hold_count, 0);

        release_tx.send(()).unwrap();
        holder.join().unwrap();
        waiter.join().unwrap();
    }

    #[test]
    fn sync_archive_max_uses_per_segment_granularity_across_multiple_archives() {
        let profile = RotationFlushStallProfile::default();
        let pitr_barrier = Mutex::new(());
        profile.reset();

        {
            let (_trace, _guard) = profile.lock_tracked(
                &pitr_barrier,
                TrackedLockId::PitrBarrier,
                LockHolderId::ReconcileSourceSpoolWait,
                None,
            );
            let t0 = Instant::now();
            profile.record_sync_archive_under_barrier(t0, Duration::from_millis(2));
            profile.record_sync_archive_under_barrier(t0, Duration::from_millis(5));
        }

        let snap = profile.snapshot();
        let stat = snap
            .lock_holder_stats
            .iter()
            .find(|s| s.lock == "pitr_barrier_lock" && s.holder == "reconcile_source_spool_wait")
            .expect("reconcile holder stat");
        assert_eq!(stat.sync_archive_count, 2);
        assert_eq!(
            stat.sync_archive_max_ns,
            snap.pitr_sync_archive_under_barrier.max_ns
        );
        assert!(stat.sync_archive_max_ns < stat.sync_archive_total_ns);
    }
}
