//! Bench-only attribution counters for PITR barrier, V8 WAL rotation/seal,
//! archive, and memtable flush stalls.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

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

macro_rules! define_stall_profile {
    ($($field:ident),+ $(,)?) => {
        /// Bench-only profile collecting wall-time breakdowns across PITR barrier,
        /// V8 WAL rotation/seal, archive, and memtable flush paths.
        #[derive(Debug, Default)]
        pub struct RotationFlushStallProfile {
            $(pub $field: StallPhaseStat,)+
            admission_stopped_at: parking_lot::Mutex<Option<std::time::Instant>>,
        }

        impl RotationFlushStallProfile {
            /// Mark the moment commit admission stopped.
            #[inline]
            pub fn begin_admission_stopped(&self) {
                *self.admission_stopped_at.lock() = Some(std::time::Instant::now());
            }

            /// Record elapsed time since commit admission stopped (if armed).
            #[inline]
            pub fn end_admission_stopped(&self) {
                if let Some(started) = self.admission_stopped_at.lock().take() {
                    self.pitr_admission_stopped.record(started.elapsed());
                }
            }

            /// Reset every phase counter to zero.
            pub fn reset(&self) {
                $(self.$field.reset();)+
                *self.admission_stopped_at.lock() = None;
            }

            /// Snapshot every phase counter.
            pub fn snapshot(&self) -> RotationFlushStallSnapshot {
                RotationFlushStallSnapshot {
                    $($field: self.$field.snapshot(),)+
                }
            }
        }

        /// Point-in-time snapshot of all rotation/flush/PITR stall phases.
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
        pub struct RotationFlushStallSnapshot {
            $(pub $field: StallPhaseSnapshot,)+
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
