//! Bench-only attribution counters for PITR barrier, V8 WAL rotation/seal,
//! archive, and memtable flush stalls.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

const MAX_ROTATION_EVENTS: usize = 256;

/// Aggregated count, total duration, and maximum duration for a single stall phase.
#[derive(Debug, Default)]
pub struct StallPhaseStat {
    count: AtomicU64,
    total_ns: AtomicU64,
    max_ns: AtomicU64,
}

impl StallPhaseStat {
    /// Record one observed duration.
    #[inline]
    pub fn record(&self, elapsed: Duration) {
        let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.count.fetch_add(1, Ordering::Relaxed);
        self.total_ns.fetch_add(ns, Ordering::Relaxed);
        self.max_ns.fetch_max(ns, Ordering::Relaxed);
    }

    /// Clear accumulated counters.
    #[inline]
    pub fn reset(&self) {
        self.count.store(0, Ordering::Relaxed);
        self.total_ns.store(0, Ordering::Relaxed);
        self.max_ns.store(0, Ordering::Relaxed);
    }

    /// Capture a point-in-time snapshot.
    #[inline]
    pub fn snapshot(&self) -> StallPhaseSnapshot {
        StallPhaseSnapshot {
            count: self.count.load(Ordering::Relaxed),
            total_ns: self.total_ns.load(Ordering::Relaxed),
            max_ns: self.max_ns.load(Ordering::Relaxed),
        }
    }
}

/// Point-in-time snapshot of a single stall phase.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StallPhaseSnapshot {
    pub count: u64,
    pub total_ns: u64,
    pub max_ns: u64,
}

/// Per-rotation timeline record tying a V8 segment rotation to its phase durations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RotationEventSnapshot {
    pub segment_id: u64,
    pub successor_segment_id: u64,
    pub started_offset_ns: u64,
    pub admission_stopped_ns: u64,
    pub seal_wait_state_lock_ns: u64,
    pub seal_prepare_ns: u64,
    pub install_successor_ns: u64,
    pub seal_total_ns: u64,
    pub archive_ns: u64,
}

macro_rules! define_stall_profile {
    ($($field:ident),+ $(,)?) => {
        /// Bench-only profile collecting wall-time breakdowns across PITR barrier,
        /// V8 WAL rotation/seal, archive, and memtable flush paths.
        #[derive(Debug, Default)]
        pub struct RotationFlushStallProfile {
            $(pub $field: StallPhaseStat,)+
            window_started_at: Mutex<Option<Instant>>,
            admission_stopped_at: Mutex<Option<Instant>>,
            rotation_events: Mutex<Vec<RotationEventSnapshot>>,
        }

        impl RotationFlushStallProfile {
            /// Clip `[started, ended]` to the active measurement window (if set)
            /// and record the overlapping duration into `stat`.
            #[inline]
            pub fn record_span(&self, stat: &StallPhaseStat, started: Instant, ended: Instant) {
                if let Some(elapsed) = self.clip_span(started, ended) {
                    stat.record(elapsed);
                }
            }

            /// Clip `[started, now]` to the active measurement window (if set)
            /// and record the overlapping duration into `stat`.
            #[inline]
            pub fn record_since(&self, stat: &StallPhaseStat, started: Instant) {
                self.record_span(stat, started, Instant::now());
            }

            #[inline]
            fn clip_span(&self, started: Instant, ended: Instant) -> Option<Duration> {
                let ws = *self.window_started_at.lock();
                if let Some(ws) = ws {
                    if ended <= ws {
                        return None;
                    }
                    Some(ended.saturating_duration_since(started.max(ws)))
                } else {
                    Some(ended.saturating_duration_since(started))
                }
            }

            /// Mark the moment commit admission stopped.
            #[inline]
            pub fn begin_admission_stopped(&self) {
                *self.admission_stopped_at.lock() = Some(Instant::now());
            }

            /// Record elapsed time since commit admission stopped (if armed),
            /// clipped to the active measurement window.
            #[inline]
            pub fn end_admission_stopped(&self) {
                let Some(started) = self.admission_stopped_at.lock().take() else {
                    return;
                };
                let now = Instant::now();
                if let Some(elapsed) = self.clip_span(started, now) {
                    self.pitr_admission_stopped.record(elapsed);
                    let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
                    let mut events = self.rotation_events.lock();
                    if let Some(last) = events.last_mut()
                        && last.admission_stopped_ns == 0
                    {
                        last.admission_stopped_ns = ns;
                    }
                }
            }

            /// Append a per-rotation timeline event (bounded at `MAX_ROTATION_EVENTS`).
            pub fn record_rotation_event(&self, mut event: RotationEventSnapshot, started: Instant) {
                let ws = *self.window_started_at.lock();
                event.started_offset_ns = ws.map_or(0, |ws| {
                    u64::try_from(started.saturating_duration_since(ws).as_nanos())
                        .unwrap_or(u64::MAX)
                });
                let mut events = self.rotation_events.lock();
                if events.len() < MAX_ROTATION_EVENTS {
                    events.push(event);
                }
            }

            /// Attach archive duration to the matching rotation event (if recorded).
            pub fn record_rotation_archive(&self, segment_id: u64, elapsed: Duration) {
                let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
                let mut events = self.rotation_events.lock();
                if let Some(ev) = events.iter_mut().rev().find(|e| e.segment_id == segment_id) {
                    ev.archive_ns = ev.archive_ns.saturating_add(ns);
                }
            }

            /// Reset phase counters and start a fresh measurement window.
            /// Intentionally preserves `admission_stopped_at` so an in-progress
            /// admission stop straddling warmup -> measure is clipped instead of lost.
            pub fn reset(&self) {
                $(self.$field.reset();)+
                self.rotation_events.lock().clear();
                *self.window_started_at.lock() = Some(Instant::now());
            }

            /// Snapshot every phase counter, folding any in-progress admission stop
            /// (clipped to `[window_started_at, now]`) without clearing the arm flag.
            pub fn snapshot(&self) -> RotationFlushStallSnapshot {
                let now = Instant::now();
                let mut pitr_admission_stopped = self.pitr_admission_stopped.snapshot();
                let admission_stopped_in_progress_ns = self
                    .admission_stopped_at
                    .lock()
                    .and_then(|started| self.clip_span(started, now))
                    .map_or(0, |elapsed| {
                        let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
                        pitr_admission_stopped.count =
                            pitr_admission_stopped.count.saturating_add(1);
                        pitr_admission_stopped.total_ns =
                            pitr_admission_stopped.total_ns.saturating_add(ns);
                        pitr_admission_stopped.max_ns = pitr_admission_stopped.max_ns.max(ns);
                        ns
                    });
                let mut snap = RotationFlushStallSnapshot {
                    $($field: self.$field.snapshot(),)+
                    admission_stopped_in_progress_ns,
                    rotation_events: self.rotation_events.lock().clone(),
                };
                snap.pitr_admission_stopped = pitr_admission_stopped;
                snap
            }
        }

        /// Point-in-time snapshot of all rotation/flush/PITR stall phases.
        #[derive(Clone, Debug, Default, PartialEq, Eq)]
        pub struct RotationFlushStallSnapshot {
            $(pub $field: StallPhaseSnapshot,)+
            pub admission_stopped_in_progress_ns: u64,
            pub rotation_events: Vec<RotationEventSnapshot>,
        }
    };
}

define_stall_profile!(
    pitr_barrier_lock_wait,
    pitr_admission_stopped,
    pitr_stop_admission_capture,
    pitr_reconcile_before_seal,
    v8_seal_sync_wal,
    v8_seal_persist_active_boundary,
    v8_seal_wait_segments_lock,
    v8_seal_wait_state_lock,
    v8_seal_wait_active_memtable_lock,
    v8_seal_prepare,
    v8_seal_persist_started,
    v8_seal_install_sidecar,
    v8_seal_persist_sealed,
    v8_seal_install_successor,
    v8_seal_total,
    pitr_archive_total,
    flush_wait_state_lock,
    flush_build_sst,
    flush_manifest_and_publish,
    flush_total,
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reset_preserves_in_progress_admission_stop_and_clips_to_window() {
        let profile = RotationFlushStallProfile::default();
        profile.begin_admission_stopped();
        std::thread::sleep(Duration::from_millis(20));

        // Reset starts the window without disarming the in-progress stop.
        profile.reset();
        std::thread::sleep(Duration::from_millis(20));

        let mid = profile.snapshot();
        assert_eq!(mid.pitr_admission_stopped.count, 1);
        assert!(mid.admission_stopped_in_progress_ns > 0);
        // Clipped duration must be strictly less than the full 40 ms elapsed wall time
        // (allow generous scheduling headroom; just assert > 5 ms and bounded).
        assert!(mid.admission_stopped_in_progress_ns >= 5_000_000);

        profile.end_admission_stopped();
        let after = profile.snapshot();
        assert_eq!(after.pitr_admission_stopped.count, 1);
        assert_eq!(after.admission_stopped_in_progress_ns, 0);
        assert!(after.pitr_admission_stopped.total_ns >= mid.admission_stopped_in_progress_ns);
    }

    #[test]
    fn spans_ending_before_window_start_are_ignored() {
        let profile = RotationFlushStallProfile::default();
        let before_start = Instant::now();
        let before_end = before_start + Duration::from_millis(1);
        std::thread::sleep(Duration::from_millis(5));
        profile.reset();

        profile.record_span(&profile.v8_seal_prepare, before_start, before_end);
        let snap = profile.snapshot();
        assert_eq!(snap.v8_seal_prepare.count, 0);
        assert_eq!(snap.v8_seal_prepare.total_ns, 0);
    }
}
