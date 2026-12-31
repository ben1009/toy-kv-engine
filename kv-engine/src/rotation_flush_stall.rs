//! Bench-only attribution counters for PITR barrier, V8 WAL rotation/seal,
//! archive, and memtable flush stalls.
//!
//! Uses a single mutex-guarded state so `reset`, `freeze_window`, `start_phase`,
//! `Drop`, and `snapshot` are linearizable and every phase (including spans
//! still in progress at `window_start` or `window_end`) is clipped to the exact
//! `[window_start, window_end]` intersection.

use std::time::{Duration, Instant};

use parking_lot::Mutex;

const MAX_ROTATION_EVENTS: usize = 256;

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
}

const NUM_STALL_PHASES: usize = 38;

#[derive(Debug)]
struct StallProfileState {
    window_start: Option<Instant>,
    window_end: Option<Instant>,
    next_token: u64,
    active_spans: Vec<(u64, StallPhaseId, Instant)>,
    admission_stopped_token: Option<u64>,
    stats: [StallPhaseSnapshot; NUM_STALL_PHASES],
    rotation_events: Vec<RotationEventSnapshot>,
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
    pub admission_stopped_in_progress_ns: u64,
    pub rotation_events: Vec<RotationEventSnapshot>,
}

/// Bench-only profile collecting wall-time breakdowns across PITR barrier,
/// V8 WAL rotation/seal, archive, and memtable flush paths.
#[derive(Debug, Default)]
pub struct RotationFlushStallProfile {
    state: Mutex<StallProfileState>,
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

    /// Reset accumulated stats and open a fresh measurement window starting at `window_start`.
    /// Preserves `active_spans` (including any in-progress admission stop) so
    /// spans straddling warmup -> measure are clipped instead of dropped.
    pub fn reset_at(&self, window_start: Instant) {
        let mut state = self.state.lock();
        state.stats = [StallPhaseSnapshot::default(); NUM_STALL_PHASES];
        state.rotation_events.clear();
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
            admission_stopped_in_progress_ns,
            rotation_events: state.rotation_events.clone(),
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
}
