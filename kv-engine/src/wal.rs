use std::{
    fs::File,
    io::{BufWriter, Read, Write},
    os::unix::{fs::OpenOptionsExt, io::AsRawFd},
    path::Path,
    sync::Arc,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};

#[cfg(feature = "bench")]
use std::os::unix::fs::MetadataExt;

#[cfg(feature = "bench")]
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use bytes::{Buf, BufMut, Bytes};
use crossbeam_queue::ArrayQueue;
use crossbeam_skiplist::SkipMap;
use parking_lot::{Condvar, Mutex};
use sha2::{Digest, Sha256};

use crate::{key::KeySlice, range_tombstone::RangeTombstone};
use format::{
    WAL_FORMAT_VERSION_V4, WAL_FORMAT_VERSION_V7, WAL_FORMAT_VERSION_V8, WAL_FORMAT_VERSION_V9,
    WAL_HEADER_SIZE, WAL_MVCC_MAGIC, WalFormatDescriptor, WalFraming, WalIoPath,
};
use v7::{allocator::WalV7FrontierCursor, codec::WAL_V7_FRAME_LEN, leader::WalV7LeaderWriter};

#[cfg(test)]
mod parallel;

#[cfg(all(test, feature = "bench"))]
mod io_metadata_tests {
    use std::{
        fs::OpenOptions,
        os::unix::fs::{MetadataExt, OpenOptionsExt},
    };

    use super::WalIoHandleMetadata;

    #[test]
    fn captures_direct_flag_and_inode_from_file_handles() -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("wal");
        let buffered_file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)?;
        let buffered = WalIoHandleMetadata::from_file(&buffered_file)?;

        assert_eq!(buffered.o_direct, Some(false));
        assert_eq!(buffered.device, buffered_file.metadata()?.dev());
        assert_eq!(buffered.inode, buffered_file.metadata()?.ino());

        #[cfg(target_os = "linux")]
        match OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(&path)
        {
            Ok(direct_file) => {
                let direct = WalIoHandleMetadata::from_file(&direct_file)?;

                assert_eq!(direct.o_direct, Some(true));
                assert_eq!(direct.device, buffered.device);
                assert_eq!(direct.inode, buffered.inode);
            }
            Err(error)
                if matches!(
                    error.raw_os_error(),
                    Some(libc::EINVAL | libc::EOPNOTSUPP | libc::ENOSYS)
                ) => {}
            Err(error) => return Err(error.into()),
        }

        Ok(())
    }
}

pub(crate) mod format;
pub mod mutex_diagnostics;
pub(crate) mod v7;
pub(crate) mod v8;
pub(crate) mod v9;
#[cfg(feature = "bench")]
#[doc(hidden)]
pub mod worker_cpu;

// Parallel WAL is the default for ordinary v4 WALs. Legacy and PITR WALs
// keep their existing I/O paths.
#[allow(dead_code)]
#[path = "wal/parallel/worker.rs"]
mod parallel_worker;

#[path = "wal/parallel/runtime.rs"]
mod parallel_runtime;

pub(crate) use parallel_runtime::{WalV7FrameJob, WalV7PreparedBatch};

/// Result of recovering a WAL file, containing both point entries and range tombstones.
pub struct RecoveredWalBatch {
    /// Point key-value entries recovered from the WAL.
    pub points: Vec<(Bytes, Bytes)>,
    /// Point tombstones recovered from the WAL.
    pub point_tombstones: Vec<Bytes>,
    /// Range tombstones recovered from the WAL.
    pub range_tombstones: Vec<RangeTombstone>,
    /// Maximum commit_ts found across all batches.
    pub max_ts: u64,
    /// Maximum recorded-at timestamp found across recovered batches.
    pub(crate) max_recorded_at: Option<crate::pitr::RecordedAt>,
}

/// I/O mode and inode identity for one V8 WAL handle in benchmark output.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[doc(hidden)]
pub struct WalIoHandleMetadata {
    pub o_direct: Option<bool>,
    pub device: u64,
    pub inode: u64,
}

#[cfg(feature = "bench")]
impl WalIoHandleMetadata {
    pub(crate) fn from_file(file: &File) -> Result<Self> {
        #[cfg(target_os = "linux")]
        let o_direct = {
            // SAFETY: `file` keeps its descriptor open for this `fcntl` call.
            let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
            ensure!(
                flags >= 0,
                "failed to query WAL handle flags with F_GETFL: {}",
                std::io::Error::last_os_error()
            );
            Some(flags & libc::O_DIRECT != 0)
        };

        #[cfg(not(target_os = "linux"))]
        let o_direct = None;

        let metadata = file.metadata().context("inspect WAL handle metadata")?;

        Ok(Self {
            o_direct,
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
}

#[cfg(feature = "bench")]
pub use v8::arrival::{ArrivalDiagnostics, ArrivalRow};

/// Per-lane adaptive placement hold gate diagnostics captured for benchmark runs.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
#[doc(hidden)]
pub struct WalV8PlacementGateDiagnostics {
    pub hold_starts: u64,
    pub hold_polls: u64,
    pub hold_starts_without_more_admitted: u64,
    pub hold_wait_ns: u64,
    pub release_threshold_met: u64,
    pub release_deadline_expired: u64,
    pub release_inflight_dropped: u64,
    pub release_outer_blocked: u64,
    pub reject_inflight_below_min: u64,
    pub reject_ready_met: u64,
    pub reject_outer_blocked: u64,
    pub hysteresis_enter_high: u64,
    pub hysteresis_exit_high: u64,
    pub hysteresis_exit_armed: u64,
    pub hysteresis_exit_cancelled: u64,
}

#[cfg(feature = "bench")]
impl WalV8PlacementGateDiagnostics {
    pub(crate) fn saturating_add_assign(&mut self, other: Self) {
        self.hold_starts = self.hold_starts.saturating_add(other.hold_starts);
        self.hold_polls = self.hold_polls.saturating_add(other.hold_polls);
        self.hold_starts_without_more_admitted = self
            .hold_starts_without_more_admitted
            .saturating_add(other.hold_starts_without_more_admitted);
        self.hold_wait_ns = self.hold_wait_ns.saturating_add(other.hold_wait_ns);
        self.release_threshold_met = self
            .release_threshold_met
            .saturating_add(other.release_threshold_met);
        self.release_deadline_expired = self
            .release_deadline_expired
            .saturating_add(other.release_deadline_expired);
        self.release_inflight_dropped = self
            .release_inflight_dropped
            .saturating_add(other.release_inflight_dropped);
        self.release_outer_blocked = self
            .release_outer_blocked
            .saturating_add(other.release_outer_blocked);
        self.reject_inflight_below_min = self
            .reject_inflight_below_min
            .saturating_add(other.reject_inflight_below_min);
        self.reject_ready_met = self.reject_ready_met.saturating_add(other.reject_ready_met);
        self.reject_outer_blocked = self
            .reject_outer_blocked
            .saturating_add(other.reject_outer_blocked);
        self.hysteresis_enter_high = self
            .hysteresis_enter_high
            .saturating_add(other.hysteresis_enter_high);
        self.hysteresis_exit_high = self
            .hysteresis_exit_high
            .saturating_add(other.hysteresis_exit_high);
        self.hysteresis_exit_armed = self
            .hysteresis_exit_armed
            .saturating_add(other.hysteresis_exit_armed);
        self.hysteresis_exit_cancelled = self
            .hysteresis_exit_cancelled
            .saturating_add(other.hysteresis_exit_cancelled);
    }
}

/// V8 WAL handle metadata captured for benchmark diagnostics.
#[cfg(feature = "bench")]
#[derive(Clone, Debug, Eq, PartialEq)]
#[doc(hidden)]
pub struct WalIoDiagnostics {
    pub data: WalIoHandleMetadata,
    pub frontier: WalIoHandleMetadata,
    pub sync: WalIoHandleMetadata,
    pub extent_preparation: Option<WalExtentPreparationDiagnostics>,
    pub sliding_extent_preparation: Option<WalV8SlidingExtentPreparationDiagnostics>,
    /// Whether this opened V8 Parallel writer uses RFC 027's progress ring.
    pub progress_ring_enabled: bool,
    /// Whether the ring uses the validated ready prefix cursor.
    pub progress_cursor_enabled: bool,
    /// Whether Cursor DATA completions bypass the benchmark-only reaper relay.
    pub cursor_direct_completion_enabled: bool,
    /// Whether direct DATA completion waits select on the completion queue
    /// instead of using the capacity-one progress token.
    pub cursor_direct_completion_select_wake_enabled: bool,
    /// Ready-prefix threshold configured for the benchmark-only coalescing experiment.
    /// The setting applies to the writer's coalescing path; benchmark plans decide which
    /// workload arms run with the target enabled.
    pub coalesce_ready_target: Option<usize>,
    /// Number of coalescing cycles ended at the target before the full admitted prefix was ready.
    pub coalesce_ready_target_hits: u64,
    /// Coalescing target policy (`"disabled"`, `"always"`, or `"point_only"`).
    pub coalesce_target_policy: &'static str,
    /// Number of coalescing cycles where the target policy was eligible.
    pub coalesce_target_eligible_cycles: u64,
    /// Number of coalescing cycles where Point-only Target fell back to Dynamic due to outstanding
    /// Batch tickets.
    pub coalesce_target_mixed_fallback_cycles: u64,
    /// Number of coalescing cycles that hit the target before waiting.
    pub coalesce_target_initial_hits: u64,
    /// Number of coalescing cycles that hit the target after waking.
    pub coalesce_target_after_wake_hits: u64,
    /// Whether Cursor DATA submissions use the benchmark-only allocation-free group
    /// representation.
    pub cursor_singleton_submission_enabled: bool,
    // Retired D2/D3 and C1/C2 experiment fields remain in benchmark output so
    // historical result readers can continue to consume the same schema.
    pub admission_cursor_publish_fast_path_enabled: bool,
    /// Whether Point batches attempt the bounded benchmark-only DATA-buffer preallocation.
    pub point_buffer_preallocation_enabled: bool,
    pub independent_ack_waiter_enabled: bool,
    pub dedicated_durability_driver_enabled: bool,
    pub worker_durability_enabled: bool,
    pub worker_coalesce_mode: &'static str,
    pub worker_coordinator_retry_us: u64,
    pub worker_coordinator_retry_mode: &'static str,
    pub worker_durability_state_mode: &'static str,
    pub worker_fsync_mode: &'static str,
    pub worker_fsync_sqe_count: u64,
    pub worker_linked_fsync_sqe_count: u64,
    pub worker_data_buffers_completed: u64,
    pub worker_data_sqes_submitted: u64,
    pub worker_data_cqes_completed: u64,
    pub worker_data_dsync_cqe_count: u64,
    pub worker_frontier_dsync_cqe_count: u64,
    pub worker_durability_completion_count: u64,
    pub worker_data_writev_max_iovecs: usize,
    pub worker_data_writev_coalesce_target: usize,
    pub worker_data_writev_coalesce_max_wait_us: u64,
    pub worker_data_writev_sqe_count: u64,
    pub worker_data_writev_buffers_coalesced: u64,
    pub worker_arrival: ArrivalDiagnostics,
    pub worker_writev_len_hist: [u64; 17],
    pub worker_ready_frames_at_submit_sum: u64,
    pub worker_ready_frames_at_submit_max: u64,
    pub worker_contiguous_ready_frames_sum: u64,
    pub worker_contiguous_ready_frames_max: u64,
    pub worker_admitted_not_ready_tickets_sum: u64,
    pub worker_admitted_not_ready_tickets_max: u64,
    pub worker_admitted_not_ready_nonzero_submits: u64,
    pub worker_submit_reason_max_iovecs: u64,
    pub worker_submit_reason_queue_empty: u64,
    pub worker_submit_reason_offset_gap: u64,
    pub worker_submit_reason_max_bytes: u64,
    pub worker_submit_reason_poisoned: u64,
    pub worker_submit_reason_writev_disabled: u64,
    pub worker_data_sqe_inflight_at_submit_sum: u64,
    pub worker_data_sqe_inflight_at_submit_max: u64,
    pub worker_data_sqe_inflight_zero_submits: u64,
    pub worker_writev_joint_defer_eligible_lt4_submits: u64,
    pub worker_writev_joint_defer_eligible_lt8_submits: u64,
    pub worker_writev_coalesce_decision_eligible_polls: u64,
    pub worker_writev_coalesce_defer_starts: u64,
    pub worker_writev_coalesce_release_target_met: u64,
    pub worker_writev_coalesce_release_deadline_expired: u64,
    pub worker_writev_coalesce_release_inflight_zero: u64,
    pub worker_writev_coalesce_release_no_admitted: u64,
    pub worker_writev_coalesce_release_flush_or_stop: u64,
    pub worker_writev_coalesce_wait_ns: u64,
    /// Number of receive iterations where a durability operation was `Ready` and the drain cap
    /// stopped draining while commands remained queued.
    pub worker_durability_ready_drain_cap_hits: u64,
    /// Total `WorkerCommand::Group` commands drained while a durability operation was `Ready`.
    pub worker_durability_ready_data_groups_drained: u64,
    /// Cumulative `commands.len()` queue-depth snapshots observed when the drain cap triggered.
    /// May include control commands and recount entries deferred across multiple cap hits; this is
    /// not a deduplicated count of DATA groups.
    pub worker_durability_ready_data_groups_deferred: u64,
    pub worker_packed_data_frames: u64,
    pub worker_packed_tickets: u64,
    pub worker_solo_deferred_data_frames: u64,
    pub worker_deferred_hol_blocked_polls: u64,
    pub worker_deferred_hol_blocked_wall_ns: u64,
    pub worker_deferred_extent_pending_stalls: u64,
    pub worker_deferred_extent_pending_wait_ns: u64,
    pub worker_deferred_extent_pending_fast_skips: u64,
    pub worker_deferred_allocator_busy_retries: u64,
    pub worker_cpu: Option<worker_cpu::Snapshot>,
    pub worker_deferred_placement_cpu_ns: u64,
    pub worker_deferred_stamp_cpu_ns: u64,
    pub worker_packed_encode_cpu_ns: u64,
    pub worker_v8_header_flags: u16,
    pub worker_critical_path_enabled: bool,
    pub worker_critical_path_snapshot: Option<Arc<WalWorkerCriticalPathSnapshot>>,
    pub dedicated_durability_diagnostics_enabled: bool,
    pub dedicated_durability_requests: u64,
    pub dedicated_durability_wake_signals: u64,
    pub dedicated_durability_coalesced_wakes: u64,
    pub dedicated_durability_advance_attempts: u64,
    pub caller_durability_driver_election_attempts: u64,
    /// Number of Point DATA-buffer preallocation attempts during the run.
    pub point_buffer_preallocation_attempts: u64,
    /// Number of Point DATA buffers allocated before serialized admission.
    pub point_buffer_preallocation_hits: u64,
    /// Number of attempts that used the regular in-sequencer allocation path.
    pub point_buffer_preallocation_fallbacks: u64,
    pub point_resource_retirement_mode: u8,
    pub point_resource_retirement_detached_prefixes: u64,
    pub point_resource_retirement_detached_tickets: u64,
    pub point_resource_retirement_batched_prefixes: u64,
    /// Outstanding speculative buffer permits for in-process lifecycle tests.
    /// This field is not serialized into benchmark results.
    pub point_buffer_preallocations_in_flight: u64,
    // Retired Stage B fields remain in benchmark output for result-schema
    // compatibility. Current writers report false and zero for this group.
    /// Whether this writer tries speculative Point quota preclaims.
    pub point_resource_preclaim_enabled: bool,
    /// Whether speculative Point quota checks use the cached aggregate charge.
    pub point_resource_preclaim_sum_cache_enabled: bool,
    /// Whether Point quota preclaims run after the independent DATA buffer attempt.
    pub point_resource_preclaim_after_buffer_enabled: bool,
    /// Number of eligible Point requests that tried to preclaim quota.
    pub point_resource_preclaim_attempts: u64,
    /// Number of speculative claims issued by the ledger.
    pub point_resource_preclaim_granted: u64,
    /// Number of claims converted to a formal reservation during admission.
    pub point_resource_preclaim_promoted: u64,
    /// Number of issued claims rejected at promotion and sent through fallback.
    pub point_resource_preclaim_invalidated: u64,
    /// Eligible preclaims declined because the reservation-owner try-lock was busy.
    pub point_resource_preclaim_owner_trylock_busy: u64,
    /// Eligible preclaims declined because the reservation owner was retired.
    pub point_resource_preclaim_owner_retired: u64,
    /// Eligible preclaims declined because the ledger try-lock was busy.
    pub point_resource_preclaim_ledger_trylock_busy: u64,
    /// Eligible preclaims declined because the bounded active-claim set was full.
    pub point_resource_preclaim_max_preclaims: u64,
    /// High-water mark of simultaneous active speculative preclaims.
    pub point_resource_preclaim_max_live: u64,
    /// Preclaims declined by the corresponding quota checks.
    pub point_resource_preclaim_logical_quota_rejected: u64,
    pub point_resource_preclaim_source_spool_quota_rejected: u64,
    pub point_resource_preclaim_buffer_quota_rejected: u64,
    pub point_resource_preclaim_seal_index_quota_rejected: u64,
    pub point_resource_preclaim_recovery_workspace_rejected: u64,
    pub point_resource_preclaim_arithmetic_rejected: u64,
    pub point_resource_preclaim_invalid_charge_rejected: u64,
    /// Eligible admissions that used the ordinary reservation fallback.
    pub point_resource_preclaim_fallbacks: u64,
    /// Issued claims revoked by formal admission before promotion.
    pub point_resource_preclaim_revoked: u64,
    /// Issued claims dropped while still active instead of being promoted or revoked.
    pub point_resource_preclaim_abandoned: u64,
    /// Zero disables CPU timing; positive values select every Nth attempt.
    pub point_resource_preclaim_cpu_sample_every: u64,
    /// Sum of sampled thread CPU time around the preclaim attempt.
    pub point_resource_preclaim_cpu_ns: u64,
    pub point_resource_preclaim_cpu_samples: u64,
    /// Sum of sampled thread CPU time around admission-time promotion.
    pub point_resource_preclaim_promotion_cpu_ns: u64,
    pub point_resource_preclaim_promotion_cpu_samples: u64,
    pub max_inflight_tickets: usize,
    pub ticket_window_full_wait_requests: u64,
    pub ticket_window_full_wait_count: u64,
    pub ticket_window_full_wait_ns: u64,
    pub max_inflight_tickets_observed: usize,
    pub progress_diagnostics: Option<WalV8ProgressDiagnostics>,
}

/// Per-writer progress observations collected with lightweight counters or
/// detailed WAL sync diagnostics.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
#[doc(hidden)]
pub struct WalV8ProgressDiagnostics {
    pub token_attempts: u64,
    pub token_accepts: u64,
    pub owner_scans: u64,
    pub scans_without_ready_progress: u64,
    pub completion_events_drained: u64,
}

/// Summary statistics for one Worker critical-path latency stage.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
#[doc(hidden)]
pub struct WalWorkerStageLatencySummary {
    pub count: u64,
    pub total_ns: u64,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub max_ns: u64,
}

/// Fixed-size log-linear latency histogram (1 ns .. 68.7 s) for Worker-local
/// critical-path attribution without heap allocation on hot paths.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[doc(hidden)]
pub struct WalWorkerLatencyHistogram {
    pub count: u64,
    pub total_ns: u64,
    pub max_ns: u64,
    pub buckets: [u64; Self::BUCKETS],
}

#[cfg(feature = "bench")]
impl Default for WalWorkerLatencyHistogram {
    fn default() -> Self {
        Self {
            count: 0,
            total_ns: 0,
            max_ns: 0,
            buckets: [0; Self::BUCKETS],
        }
    }
}

#[cfg(feature = "bench")]
impl WalWorkerLatencyHistogram {
    pub const BUCKETS: usize = 144;

    #[inline]
    fn bucket_index(ns: u64) -> usize {
        if ns <= 3 {
            return ns as usize;
        }
        let bit = (63 - ns.leading_zeros()) as usize;
        let sub = ((ns >> (bit - 2)) & 0b11) as usize;
        ((bit - 1) * 4 + sub).min(Self::BUCKETS - 1)
    }

    #[inline]
    fn bucket_upper_bound_ns(idx: usize) -> u64 {
        if idx <= 3 {
            return idx as u64;
        }
        let bit = (idx / 4) + 1;
        let sub = (idx % 4) as u64;
        let base = 1u64 << bit;
        let step = 1u64 << (bit - 2);
        base.saturating_add((sub + 1).saturating_mul(step))
            .saturating_sub(1)
    }

    #[inline]
    pub fn record(&mut self, ns: u64) {
        self.count = self.count.saturating_add(1);
        self.total_ns = self.total_ns.saturating_add(ns);
        if ns > self.max_ns {
            self.max_ns = ns;
        }
        let idx = Self::bucket_index(ns);
        self.buckets[idx] = self.buckets[idx].saturating_add(1);
    }

    pub fn delta(&self, before: &Self) -> Self {
        let mut out = Self {
            count: self.count.saturating_sub(before.count),
            total_ns: self.total_ns.saturating_sub(before.total_ns),
            max_ns: 0,
            buckets: [0; Self::BUCKETS],
        };
        let mut max_bucket_ns = 0u64;
        for (i, slot) in out.buckets.iter_mut().enumerate() {
            let diff = self.buckets[i].saturating_sub(before.buckets[i]);
            *slot = diff;
            if diff > 0 {
                max_bucket_ns = Self::bucket_upper_bound_ns(i);
            }
        }
        out.max_ns = if before.count == 0 {
            self.max_ns
        } else {
            max_bucket_ns.min(self.max_ns)
        };
        out
    }

    fn quantile_ns(&self, q_num: u64, q_den: u64) -> u64 {
        if self.count == 0 {
            return 0;
        }
        let target = self.count.saturating_mul(q_num).div_ceil(q_den).max(1);
        let mut seen = 0u64;
        for (idx, &count) in self.buckets.iter().enumerate() {
            if count == 0 {
                continue;
            }
            seen = seen.saturating_add(count);
            if seen >= target {
                let bound = Self::bucket_upper_bound_ns(idx);
                return if self.max_ns > 0 {
                    bound.min(self.max_ns)
                } else {
                    bound
                };
            }
        }
        self.max_ns
    }

    pub fn summarize(&self) -> WalWorkerStageLatencySummary {
        WalWorkerStageLatencySummary {
            count: self.count,
            total_ns: self.total_ns,
            p50_ns: self.quantile_ns(50, 100),
            p95_ns: self.quantile_ns(95, 100),
            p99_ns: self.quantile_ns(99, 100),
            max_ns: self.max_ns,
        }
    }
}

/// Worker-local critical-path snapshot for RFC 033 U3.1b diagnostics.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[doc(hidden)]
pub struct WalWorkerCriticalPathSnapshot {
    pub data_apply_deferred_count: u64,
    pub data_apply_busy_count: u64,
    pub ready_snapshot_busy_count: u64,
    pub frontier_prepare_busy_count: u64,
    pub retry_episode_count: u64,
    pub retry_deadline_hit_count: u64,
    pub coordinator_retry_count: u64,
    pub coordinator_retry_wait_ns: u64,
    pub pending_data_groups_max: u64,
    pub data_cqe_during_fsync_count: u64,
    pub data_cqe_during_active_durability_count: u64,
    /// CQEs already sitting in the `io_uring` CQ ring immediately before synchronous `fdatasync`.
    pub cq_pending_before_fdatasync_count: u64,
    /// CQEs arriving in the `io_uring` CQ ring strictly during synchronous `fdatasync`.
    pub cq_arrived_during_fdatasync_count: u64,
    /// CQEs arriving in the `io_uring` CQ ring strictly during `finish_publish()`.
    pub cq_arrived_during_publish_count: u64,
    pub coalesce_wait_ns: u64,
    pub fsync_submit_syscall_ns: u64,
    pub fsync_submit_return_to_cqe_ns: u64,
    pub fsync_submit_start_to_cqe_ns: u64,
    pub fsync_submit_to_cqe_ns: u64,
    pub publish_lock_wait_ns: u64,
    pub publish_to_durable_ns: u64,
    pub publish_total_ns: u64,
    pub publish_retire_resources_ns: u64,
    pub publish_coordinator_lock_wait_ns: u64,
    /// Includes inner `AllocatorState` lock wait inside Coordinator publish.
    pub publish_coordinator_state_update_ns: u64,
    /// Includes `DurabilityStateGuard::drop` waiter extraction and wakeups.
    pub publish_coordinator_wake_ns: u64,
    pub publish_mark_durable_ns: u64,
    pub publish_retire_guards_ns: u64,
    pub publish_post_guards_ns: u64,
    /// Residual time inside `publish_total` outside the 8 attributed stages
    /// (e.g. post-unlock profiling in `finish_durable_publish_locked`).
    pub publish_unattributed_ns: u64,
    /// Number of publish cycles where `attributed_ns > total_ns` (non-zero indicates timing
    /// overlap).
    pub publish_attribution_overflow_count: u64,
    /// Cumulative nanoseconds by which `attributed_ns` exceeded `total_ns`.
    pub publish_attribution_overflow_ns: u64,
    pub cycle_interval_ns: u64,
    pub ppoll_wake_ring_cqe_count: u64,
    pub ppoll_wake_command_count: u64,
    pub ppoll_wake_both_count: u64,
    pub ppoll_wake_timeout_count: u64,
    pub ppoll_retry_timeout_count: u64,
    pub ppoll_coalesce_timeout_count: u64,
    pub ppoll_wake_immediate_command_count: u64,
    pub ppoll_wake_immediate_deadline_count: u64,
    pub data_cqe_to_apply: WalWorkerLatencyHistogram,
    pub coordinator_retry_wait: WalWorkerLatencyHistogram,
    pub coalesce_wait: WalWorkerLatencyHistogram,
    pub extent_pending_wait: WalWorkerLatencyHistogram,
    pub frontier_enqueue_to_submit: WalWorkerLatencyHistogram,
    pub frontier_submit_to_cqe: WalWorkerLatencyHistogram,
    pub fsync_enqueue_to_submit: WalWorkerLatencyHistogram,
    pub fsync_submit_syscall: WalWorkerLatencyHistogram,
    pub fsync_submit_return_to_cqe: WalWorkerLatencyHistogram,
    pub fsync_submit_start_to_cqe: WalWorkerLatencyHistogram,
    pub sqe_submit: WalWorkerLatencyHistogram,
    pub publish_lock_wait: WalWorkerLatencyHistogram,
    pub publish_to_durable: WalWorkerLatencyHistogram,
    pub publish_total: WalWorkerLatencyHistogram,
    pub publish_retire_resources: WalWorkerLatencyHistogram,
    pub publish_coordinator_lock_wait: WalWorkerLatencyHistogram,
    pub publish_coordinator_state_update: WalWorkerLatencyHistogram,
    pub publish_coordinator_wake: WalWorkerLatencyHistogram,
    pub publish_mark_durable: WalWorkerLatencyHistogram,
    pub publish_retire_guards: WalWorkerLatencyHistogram,
    pub publish_post_guards: WalWorkerLatencyHistogram,
    pub publish_unattributed: WalWorkerLatencyHistogram,
    pub sync_fdatasync_blocking_with_arrived_cqes: WalWorkerLatencyHistogram,
    pub cycle_interval: WalWorkerLatencyHistogram,
    pub worker_ppoll_wait: WalWorkerLatencyHistogram,
}

/// Summarized Worker critical-path diagnostics exported into benchmark JSON.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
#[doc(hidden)]
pub struct WalWorkerCriticalPathSummary {
    pub data_apply_deferred_count: u64,
    pub data_apply_busy_count: u64,
    pub ready_snapshot_busy_count: u64,
    pub frontier_prepare_busy_count: u64,
    pub retry_episode_count: u64,
    pub retry_deadline_hit_count: u64,
    pub coordinator_retry_count: u64,
    pub coordinator_retry_wait_ns: u64,
    pub pending_data_groups_max: u64,
    pub data_cqe_during_fsync_count: u64,
    pub data_cqe_during_active_durability_count: u64,
    /// CQEs already sitting in the `io_uring` CQ ring immediately before synchronous `fdatasync`.
    pub cq_pending_before_fdatasync_count: u64,
    /// CQEs arriving in the `io_uring` CQ ring strictly during synchronous `fdatasync`.
    pub cq_arrived_during_fdatasync_count: u64,
    /// CQEs arriving in the `io_uring` CQ ring strictly during `finish_publish()`.
    pub cq_arrived_during_publish_count: u64,
    pub coalesce_wait_ns: u64,
    pub fsync_submit_syscall_ns: u64,
    pub fsync_submit_return_to_cqe_ns: u64,
    pub fsync_submit_start_to_cqe_ns: u64,
    pub fsync_submit_to_cqe_ns: u64,
    pub publish_lock_wait_ns: u64,
    pub publish_to_durable_ns: u64,
    pub publish_total_ns: u64,
    pub publish_retire_resources_ns: u64,
    pub publish_coordinator_lock_wait_ns: u64,
    /// Includes inner `AllocatorState` lock wait inside Coordinator publish.
    pub publish_coordinator_state_update_ns: u64,
    /// Includes `DurabilityStateGuard::drop` waiter extraction and wakeups.
    pub publish_coordinator_wake_ns: u64,
    pub publish_mark_durable_ns: u64,
    pub publish_retire_guards_ns: u64,
    pub publish_post_guards_ns: u64,
    /// Residual time inside `publish_total` outside the 8 attributed stages
    /// (e.g. post-unlock profiling in `finish_durable_publish_locked`).
    pub publish_unattributed_ns: u64,
    /// Number of publish cycles where `attributed_ns > total_ns` (non-zero indicates timing
    /// overlap).
    pub publish_attribution_overflow_count: u64,
    /// Cumulative nanoseconds by which `attributed_ns` exceeded `total_ns`.
    pub publish_attribution_overflow_ns: u64,
    pub cycle_interval_ns: u64,
    pub ppoll_wake_ring_cqe_count: u64,
    pub ppoll_wake_command_count: u64,
    pub ppoll_wake_both_count: u64,
    pub ppoll_wake_timeout_count: u64,
    pub ppoll_retry_timeout_count: u64,
    pub ppoll_coalesce_timeout_count: u64,
    pub ppoll_wake_immediate_command_count: u64,
    pub ppoll_wake_immediate_deadline_count: u64,
    pub data_cqe_to_apply: WalWorkerStageLatencySummary,
    pub coordinator_retry_wait: WalWorkerStageLatencySummary,
    pub coalesce_wait: WalWorkerStageLatencySummary,
    pub extent_pending_wait: WalWorkerStageLatencySummary,
    pub frontier_enqueue_to_submit: WalWorkerStageLatencySummary,
    pub frontier_submit_to_cqe: WalWorkerStageLatencySummary,
    pub fsync_enqueue_to_submit: WalWorkerStageLatencySummary,
    pub fsync_submit_syscall: WalWorkerStageLatencySummary,
    pub fsync_submit_return_to_cqe: WalWorkerStageLatencySummary,
    pub fsync_submit_start_to_cqe: WalWorkerStageLatencySummary,
    pub sqe_submit: WalWorkerStageLatencySummary,
    pub publish_lock_wait: WalWorkerStageLatencySummary,
    pub publish_to_durable: WalWorkerStageLatencySummary,
    pub publish_total: WalWorkerStageLatencySummary,
    pub publish_retire_resources: WalWorkerStageLatencySummary,
    pub publish_coordinator_lock_wait: WalWorkerStageLatencySummary,
    pub publish_coordinator_state_update: WalWorkerStageLatencySummary,
    pub publish_coordinator_wake: WalWorkerStageLatencySummary,
    pub publish_mark_durable: WalWorkerStageLatencySummary,
    pub publish_retire_guards: WalWorkerStageLatencySummary,
    pub publish_post_guards: WalWorkerStageLatencySummary,
    pub publish_unattributed: WalWorkerStageLatencySummary,
    pub sync_fdatasync_blocking_with_arrived_cqes: WalWorkerStageLatencySummary,
    pub cycle_interval: WalWorkerStageLatencySummary,
    pub worker_ppoll_wait: WalWorkerStageLatencySummary,
}

#[cfg(feature = "bench")]
impl WalWorkerCriticalPathSnapshot {
    pub fn delta(&self, before: &Self) -> Self {
        Self {
            data_apply_deferred_count: self
                .data_apply_deferred_count
                .saturating_sub(before.data_apply_deferred_count),
            data_apply_busy_count: self
                .data_apply_busy_count
                .saturating_sub(before.data_apply_busy_count),
            ready_snapshot_busy_count: self
                .ready_snapshot_busy_count
                .saturating_sub(before.ready_snapshot_busy_count),
            frontier_prepare_busy_count: self
                .frontier_prepare_busy_count
                .saturating_sub(before.frontier_prepare_busy_count),
            retry_episode_count: self
                .retry_episode_count
                .saturating_sub(before.retry_episode_count),
            retry_deadline_hit_count: self
                .retry_deadline_hit_count
                .saturating_sub(before.retry_deadline_hit_count),
            coordinator_retry_count: self
                .coordinator_retry_count
                .saturating_sub(before.coordinator_retry_count),
            coordinator_retry_wait_ns: self
                .coordinator_retry_wait_ns
                .saturating_sub(before.coordinator_retry_wait_ns),
            pending_data_groups_max: self.pending_data_groups_max,
            data_cqe_during_fsync_count: self
                .data_cqe_during_fsync_count
                .saturating_sub(before.data_cqe_during_fsync_count),
            data_cqe_during_active_durability_count: self
                .data_cqe_during_active_durability_count
                .saturating_sub(before.data_cqe_during_active_durability_count),
            cq_pending_before_fdatasync_count: self
                .cq_pending_before_fdatasync_count
                .saturating_sub(before.cq_pending_before_fdatasync_count),
            cq_arrived_during_fdatasync_count: self
                .cq_arrived_during_fdatasync_count
                .saturating_sub(before.cq_arrived_during_fdatasync_count),
            cq_arrived_during_publish_count: self
                .cq_arrived_during_publish_count
                .saturating_sub(before.cq_arrived_during_publish_count),
            coalesce_wait_ns: self
                .coalesce_wait_ns
                .saturating_sub(before.coalesce_wait_ns),
            fsync_submit_syscall_ns: self
                .fsync_submit_syscall_ns
                .saturating_sub(before.fsync_submit_syscall_ns),
            fsync_submit_return_to_cqe_ns: self
                .fsync_submit_return_to_cqe_ns
                .saturating_sub(before.fsync_submit_return_to_cqe_ns),
            fsync_submit_start_to_cqe_ns: self
                .fsync_submit_start_to_cqe_ns
                .saturating_sub(before.fsync_submit_start_to_cqe_ns),
            fsync_submit_to_cqe_ns: self
                .fsync_submit_to_cqe_ns
                .saturating_sub(before.fsync_submit_to_cqe_ns),
            publish_lock_wait_ns: self
                .publish_lock_wait_ns
                .saturating_sub(before.publish_lock_wait_ns),
            publish_to_durable_ns: self
                .publish_to_durable_ns
                .saturating_sub(before.publish_to_durable_ns),
            publish_total_ns: self
                .publish_total_ns
                .saturating_sub(before.publish_total_ns),
            publish_retire_resources_ns: self
                .publish_retire_resources_ns
                .saturating_sub(before.publish_retire_resources_ns),
            publish_coordinator_lock_wait_ns: self
                .publish_coordinator_lock_wait_ns
                .saturating_sub(before.publish_coordinator_lock_wait_ns),
            publish_coordinator_state_update_ns: self
                .publish_coordinator_state_update_ns
                .saturating_sub(before.publish_coordinator_state_update_ns),
            publish_coordinator_wake_ns: self
                .publish_coordinator_wake_ns
                .saturating_sub(before.publish_coordinator_wake_ns),
            publish_mark_durable_ns: self
                .publish_mark_durable_ns
                .saturating_sub(before.publish_mark_durable_ns),
            publish_retire_guards_ns: self
                .publish_retire_guards_ns
                .saturating_sub(before.publish_retire_guards_ns),
            publish_post_guards_ns: self
                .publish_post_guards_ns
                .saturating_sub(before.publish_post_guards_ns),
            publish_unattributed_ns: self
                .publish_unattributed_ns
                .saturating_sub(before.publish_unattributed_ns),
            publish_attribution_overflow_count: self
                .publish_attribution_overflow_count
                .saturating_sub(before.publish_attribution_overflow_count),
            publish_attribution_overflow_ns: self
                .publish_attribution_overflow_ns
                .saturating_sub(before.publish_attribution_overflow_ns),
            cycle_interval_ns: self
                .cycle_interval_ns
                .saturating_sub(before.cycle_interval_ns),
            ppoll_wake_ring_cqe_count: self
                .ppoll_wake_ring_cqe_count
                .saturating_sub(before.ppoll_wake_ring_cqe_count),
            ppoll_wake_command_count: self
                .ppoll_wake_command_count
                .saturating_sub(before.ppoll_wake_command_count),
            ppoll_wake_both_count: self
                .ppoll_wake_both_count
                .saturating_sub(before.ppoll_wake_both_count),
            ppoll_wake_timeout_count: self
                .ppoll_wake_timeout_count
                .saturating_sub(before.ppoll_wake_timeout_count),
            ppoll_retry_timeout_count: self
                .ppoll_retry_timeout_count
                .saturating_sub(before.ppoll_retry_timeout_count),
            ppoll_coalesce_timeout_count: self
                .ppoll_coalesce_timeout_count
                .saturating_sub(before.ppoll_coalesce_timeout_count),
            ppoll_wake_immediate_command_count: self
                .ppoll_wake_immediate_command_count
                .saturating_sub(before.ppoll_wake_immediate_command_count),
            ppoll_wake_immediate_deadline_count: self
                .ppoll_wake_immediate_deadline_count
                .saturating_sub(before.ppoll_wake_immediate_deadline_count),
            data_cqe_to_apply: self.data_cqe_to_apply.delta(&before.data_cqe_to_apply),
            coordinator_retry_wait: self
                .coordinator_retry_wait
                .delta(&before.coordinator_retry_wait),
            coalesce_wait: self.coalesce_wait.delta(&before.coalesce_wait),
            extent_pending_wait: self.extent_pending_wait.delta(&before.extent_pending_wait),
            frontier_enqueue_to_submit: self
                .frontier_enqueue_to_submit
                .delta(&before.frontier_enqueue_to_submit),
            frontier_submit_to_cqe: self
                .frontier_submit_to_cqe
                .delta(&before.frontier_submit_to_cqe),
            fsync_enqueue_to_submit: self
                .fsync_enqueue_to_submit
                .delta(&before.fsync_enqueue_to_submit),
            fsync_submit_syscall: self
                .fsync_submit_syscall
                .delta(&before.fsync_submit_syscall),
            fsync_submit_return_to_cqe: self
                .fsync_submit_return_to_cqe
                .delta(&before.fsync_submit_return_to_cqe),
            fsync_submit_start_to_cqe: self
                .fsync_submit_start_to_cqe
                .delta(&before.fsync_submit_start_to_cqe),
            sqe_submit: self.sqe_submit.delta(&before.sqe_submit),
            publish_lock_wait: self.publish_lock_wait.delta(&before.publish_lock_wait),
            publish_to_durable: self.publish_to_durable.delta(&before.publish_to_durable),
            publish_total: self.publish_total.delta(&before.publish_total),
            publish_retire_resources: self
                .publish_retire_resources
                .delta(&before.publish_retire_resources),
            publish_coordinator_lock_wait: self
                .publish_coordinator_lock_wait
                .delta(&before.publish_coordinator_lock_wait),
            publish_coordinator_state_update: self
                .publish_coordinator_state_update
                .delta(&before.publish_coordinator_state_update),
            publish_coordinator_wake: self
                .publish_coordinator_wake
                .delta(&before.publish_coordinator_wake),
            publish_mark_durable: self
                .publish_mark_durable
                .delta(&before.publish_mark_durable),
            publish_retire_guards: self
                .publish_retire_guards
                .delta(&before.publish_retire_guards),
            publish_post_guards: self.publish_post_guards.delta(&before.publish_post_guards),
            publish_unattributed: self
                .publish_unattributed
                .delta(&before.publish_unattributed),
            sync_fdatasync_blocking_with_arrived_cqes: self
                .sync_fdatasync_blocking_with_arrived_cqes
                .delta(&before.sync_fdatasync_blocking_with_arrived_cqes),
            cycle_interval: self.cycle_interval.delta(&before.cycle_interval),
            worker_ppoll_wait: self.worker_ppoll_wait.delta(&before.worker_ppoll_wait),
        }
    }

    pub fn summarize(&self) -> WalWorkerCriticalPathSummary {
        WalWorkerCriticalPathSummary {
            data_apply_deferred_count: self.data_apply_deferred_count,
            data_apply_busy_count: self.data_apply_busy_count,
            ready_snapshot_busy_count: self.ready_snapshot_busy_count,
            frontier_prepare_busy_count: self.frontier_prepare_busy_count,
            retry_episode_count: self.retry_episode_count,
            retry_deadline_hit_count: self.retry_deadline_hit_count,
            coordinator_retry_count: self.coordinator_retry_count,
            coordinator_retry_wait_ns: self.coordinator_retry_wait_ns,
            pending_data_groups_max: self.pending_data_groups_max,
            data_cqe_during_fsync_count: self.data_cqe_during_fsync_count,
            data_cqe_during_active_durability_count: self.data_cqe_during_active_durability_count,
            cq_pending_before_fdatasync_count: self.cq_pending_before_fdatasync_count,
            cq_arrived_during_fdatasync_count: self.cq_arrived_during_fdatasync_count,
            cq_arrived_during_publish_count: self.cq_arrived_during_publish_count,
            coalesce_wait_ns: self.coalesce_wait_ns,
            fsync_submit_syscall_ns: self.fsync_submit_syscall_ns,
            fsync_submit_return_to_cqe_ns: self.fsync_submit_return_to_cqe_ns,
            fsync_submit_start_to_cqe_ns: self.fsync_submit_start_to_cqe_ns,
            fsync_submit_to_cqe_ns: self.fsync_submit_to_cqe_ns,
            publish_lock_wait_ns: self.publish_lock_wait_ns,
            publish_to_durable_ns: self.publish_to_durable_ns,
            publish_total_ns: self.publish_total_ns,
            publish_retire_resources_ns: self.publish_retire_resources_ns,
            publish_coordinator_lock_wait_ns: self.publish_coordinator_lock_wait_ns,
            publish_coordinator_state_update_ns: self.publish_coordinator_state_update_ns,
            publish_coordinator_wake_ns: self.publish_coordinator_wake_ns,
            publish_mark_durable_ns: self.publish_mark_durable_ns,
            publish_retire_guards_ns: self.publish_retire_guards_ns,
            publish_post_guards_ns: self.publish_post_guards_ns,
            publish_unattributed_ns: self.publish_unattributed_ns,
            publish_attribution_overflow_count: self.publish_attribution_overflow_count,
            publish_attribution_overflow_ns: self.publish_attribution_overflow_ns,
            cycle_interval_ns: self.cycle_interval_ns,
            ppoll_wake_ring_cqe_count: self.ppoll_wake_ring_cqe_count,
            ppoll_wake_command_count: self.ppoll_wake_command_count,
            ppoll_wake_both_count: self.ppoll_wake_both_count,
            ppoll_wake_timeout_count: self.ppoll_wake_timeout_count,
            ppoll_retry_timeout_count: self.ppoll_retry_timeout_count,
            ppoll_coalesce_timeout_count: self.ppoll_coalesce_timeout_count,
            ppoll_wake_immediate_command_count: self.ppoll_wake_immediate_command_count,
            ppoll_wake_immediate_deadline_count: self.ppoll_wake_immediate_deadline_count,
            data_cqe_to_apply: self.data_cqe_to_apply.summarize(),
            coordinator_retry_wait: self.coordinator_retry_wait.summarize(),
            coalesce_wait: self.coalesce_wait.summarize(),
            extent_pending_wait: self.extent_pending_wait.summarize(),
            frontier_enqueue_to_submit: self.frontier_enqueue_to_submit.summarize(),
            frontier_submit_to_cqe: self.frontier_submit_to_cqe.summarize(),
            fsync_enqueue_to_submit: self.fsync_enqueue_to_submit.summarize(),
            fsync_submit_syscall: self.fsync_submit_syscall.summarize(),
            fsync_submit_return_to_cqe: self.fsync_submit_return_to_cqe.summarize(),
            fsync_submit_start_to_cqe: self.fsync_submit_start_to_cqe.summarize(),
            sqe_submit: self.sqe_submit.summarize(),
            publish_lock_wait: self.publish_lock_wait.summarize(),
            publish_to_durable: self.publish_to_durable.summarize(),
            publish_total: self.publish_total.summarize(),
            publish_retire_resources: self.publish_retire_resources.summarize(),
            publish_coordinator_lock_wait: self.publish_coordinator_lock_wait.summarize(),
            publish_coordinator_state_update: self.publish_coordinator_state_update.summarize(),
            publish_coordinator_wake: self.publish_coordinator_wake.summarize(),
            publish_mark_durable: self.publish_mark_durable.summarize(),
            publish_retire_guards: self.publish_retire_guards.summarize(),
            publish_post_guards: self.publish_post_guards.summarize(),
            publish_unattributed: self.publish_unattributed.summarize(),
            sync_fdatasync_blocking_with_arrived_cqes: self
                .sync_fdatasync_blocking_with_arrived_cqes
                .summarize(),
            cycle_interval: self.cycle_interval.summarize(),
            worker_ppoll_wait: self.worker_ppoll_wait.summarize(),
        }
    }
}

/// Benchmark-only V8 WAL extent preparation performed before timed writes.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[doc(hidden)]
pub struct WalExtentPreparationDiagnostics {
    pub mode: WalExtentPreparationMode,
    pub start_offset: u64,
    pub end_offset: u64,
    pub allocated_bytes: u64,
    pub initialized_bytes: u64,
    pub elapsed_ns: u64,
}

/// Runtime measurements for benchmark-only sliding V8 extent preallocation.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[doc(hidden)]
pub struct WalV8SlidingExtentPreparationDiagnostics {
    pub mode: WalExtentPreparationMode,
    pub start_offset: u64,
    pub max_file_size: u64,
    pub window_bytes: u64,
    pub initialization_chunk_bytes: u64,
    pub prepared_end: u64,
    pub allocated_end: u64,
    pub fallocate_calls: u64,
    pub allocated_bytes: u64,
    pub initialization_chunks: u64,
    pub initialized_bytes: u64,
    pub elapsed_ns: u64,
    pub fallocate_elapsed_ns: u64,
    pub initialization_elapsed_ns: u64,
    pub wait_calls: u64,
    pub wait_ns: u64,
    pub lookahead_check_calls: u64,
    pub extent_policy_entries_scanned: u64,
    pub extent_policy_map_max_entries: u64,
    pub lookahead_worker_cpu_ns: u64,
    pub extent_policy_storage: &'static str,
    pub extent_policy_scan_diagnostics_enabled: bool,
}

/// How the benchmark prepared an Active V8 WAL suffix.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[doc(hidden)]
pub enum WalExtentPreparationMode {
    Fallocate,
    Initialize,
    SlidingFallocate,
    SlidingLookaheadFallocate,
    SlidingInitialize,
    SlidingLookahead,
    SlidingPointLookahead,
}

/// Size of a batch header (v2/v3): commit_ts (8) + entry_count (4) + data_crc32 (4) = 16 bytes.
const BATCH_HEADER_SIZE: usize = 16;
/// v4 batch header size: commit_ts(8) + entry_count(4) + data_crc32(4) + data_len(4) = 20 bytes.
const V4_BATCH_HEADER_SIZE: usize = 20;
/// Maximum WAL file size to prevent unbounded allocation during recovery (1 GB).
pub(crate) const MAX_WAL_FILE_SIZE: u64 = 1 << 30;

/// Entry kind tags for WAL v3 typed entries.
#[repr(u8)]
enum WalEntryKind {
    /// A point key-value put.
    Put = 0,
    /// A point tombstone (deletion marker).
    /// Read during WAL recovery but never written — point tombstones are stored
    /// as `Put` entries with a tombstone value byte.
    #[allow(dead_code)]
    PointTombstone = 1,
    /// A range tombstone covering `[start, end)`.
    RangeTombstone = 2,
}

/// Pre-allocated buffer size for the lock-free pool (256 KB).
const BUFFER_POOL_BUF_SIZE: usize = 256 * 1024;
/// Number of buffers pre-allocated in the pool.
const BUFFER_POOL_CAPACITY: usize = 64;

// ── io_uring + O_DIRECT constants ──────────────────────────────────────────

/// Fixed-file index for the WAL fd in the io_uring registered files table.
const WAL_FD_INDEX: u32 = 0;
/// Number of SQE slots in the io_uring ring.
const RING_SIZE: usize = 256;
/// Maximum write SQEs per chunk (all slots for writes; fsync done via fdatasync).
const MAX_WRITES_PER_CHUNK: usize = RING_SIZE;
/// Leader preallocation block size (1 MiB), also used by PITR capacity estimates.
pub(crate) const PREALLOC_BLOCK: u64 = 1 << 20;
/// Briefly spin before a solo leader drains the WAL queue so peer writers can
/// join the same fdatasync.
const GROUP_COMMIT_SOLO_SPINS: usize = 4;
/// Only delay solo leaders for larger batches where one extra peer can amortize
/// a meaningful fdatasync cost.
const GROUP_COMMIT_MIN_SOLO_BYTES: usize = 512 * 1024;

/// Runtime WAL I/O path selector.
///
/// This is exposed only so the benchmark binary can select the path on an
/// individual engine. Parallel is the default for ordinary V4 and PITR V7/V8
/// WALs. Older MVCC V2/V3 and PITR V5/V6 WALs use Leader I/O; legacy unframed
/// WALs use buffered I/O. New PITR epochs default to V8.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WalIoMode {
    /// Existing client-leader submission and sync path.
    Leader,
    /// Ticket-ordered parallel I/O with a worker and contiguous durability publication.
    #[default]
    Parallel,
}

// ── DirectBuf: page-aligned buffer for O_DIRECT I/O ───────────────────────

/// A page-aligned buffer for O_DIRECT I/O.
///
/// `Vec<u8>` cannot be used because its global allocator deallocates with
/// alignment 1, but O_DIRECT requires 4096-byte alignment. Dropping a
/// Vec backed by a 4096-aligned allocation is undefined behavior.
///
/// Buffers can be pooled via [`ArrayQueue`] and recycled across writes. The
/// allocation is freed with `libc::free` when the buffer is dropped.
pub(crate) struct DirectBuf {
    allocation: DirectBufAllocation,
    len: usize,
}

/// Owns an aligned allocation without exposing its uninitialized bytes.
/// Producers can allocate before admission and initialize after releasing the
/// MVCC sequencer. Dropping an unused allocation frees it immediately.
pub(crate) struct DirectBufAllocation {
    ptr: *mut u8,
    cap: usize,
}

// SAFETY: DirectBufAllocation owns its allocation exclusively and exposes no
// borrowed bytes. Moving it between threads preserves that ownership.
unsafe impl Send for DirectBufAllocation {}

impl DirectBufAllocation {
    pub(crate) fn new(size: usize) -> Self {
        // Cap must be 4KB-aligned to prevent io_uring out-of-bounds reads.
        // align_up() rounds write sizes to 4KB; if cap is smaller, io_uring
        // reads past the allocation.
        let cap = DirectBuf::align_up(size.max(4096));
        let mut ptr: *mut libc::c_void = std::ptr::null_mut();
        // SAFETY: ptr is a valid out-pointer, 4096 is a supported alignment, and cap is nonzero.
        let ret = unsafe { libc::posix_memalign(&mut ptr, 4096, cap) };
        // posix_memalign failure is OOM — recovery is impossible at this point.
        assert_eq!(ret, 0, "posix_memalign failed (OOM)");

        Self {
            ptr: ptr as *mut u8,
            cap,
        }
    }

    pub(crate) fn cap(&self) -> usize {
        self.cap
    }

    pub(crate) fn initialize(self) -> DirectBuf {
        // SAFETY: self exclusively owns the allocation of `cap` bytes.
        // Initializing it once lets the buffer expose ordinary `u8` slices;
        // subsequent writes preserve initialization.
        unsafe { std::ptr::write_bytes(self.ptr, 0, self.cap) };

        DirectBuf {
            allocation: self,
            len: 0,
        }
    }
}

impl Drop for DirectBufAllocation {
    fn drop(&mut self) {
        // SAFETY: self uniquely owns the allocation returned by posix_memalign.
        unsafe { libc::free(self.ptr as *mut libc::c_void) };
    }
}

impl DirectBuf {
    pub(crate) fn new(size: usize) -> Self {
        DirectBufAllocation::new(size).initialize()
    }

    /// Round `size` up to the next 4KB boundary (O_DIRECT alignment requirement).
    fn align_up(size: usize) -> usize {
        (size + 4095) & !4095
    }

    fn write_u8_at(&mut self, pos: usize, value: u8) {
        debug_assert!(pos < self.allocation.cap);
        // SAFETY: the allocation is owned by self, and encoder callers keep pos within cap.
        unsafe { *self.allocation.ptr.add(pos) = value };
    }

    fn write_u32_be_at(&mut self, pos: usize, value: u32) {
        self.write_at(pos, &value.to_be_bytes());
    }

    fn write_u64_be_at(&mut self, pos: usize, value: u64) {
        self.write_at(pos, &value.to_be_bytes());
    }

    /// The whole initialized allocation as an immutable slice.
    pub(crate) fn as_slice(&self) -> &[u8] {
        // SAFETY: `initialize` initializes all `cap` bytes, and later writes only
        // replace initialized bytes without invalidating the allocation.
        unsafe { std::slice::from_raw_parts(self.allocation.ptr, self.allocation.cap) }
    }

    /// The whole initialized allocation as a slice, for encoders and I/O
    /// operations that need a mutable byte buffer.
    pub(crate) fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: `initialize` initializes all `cap` bytes, and later writes only
        // replace initialized bytes without invalidating the allocation.
        unsafe { std::slice::from_raw_parts_mut(self.allocation.ptr, self.allocation.cap) }
    }

    pub(crate) fn write_at(&mut self, pos: usize, bytes: &[u8]) {
        debug_assert!(pos + bytes.len() <= self.allocation.cap);

        // SAFETY: self owns the destination range, and internal encoders pass in-bounds
        // positions. Borrowing prevents bytes from aliasing the mutable allocation.
        unsafe {
            std::ptr::copy_nonoverlapping(
                bytes.as_ptr(),
                self.allocation.ptr.add(pos),
                bytes.len(),
            );
        }
    }

    pub(crate) fn zero_range(&mut self, start: usize, end: usize) {
        debug_assert!(start <= end);
        debug_assert!(end <= self.allocation.cap);

        // SAFETY: self owns the allocation and encoder callers pass an ordered in-bounds range.
        unsafe {
            std::ptr::write_bytes(self.allocation.ptr.add(start), 0, end - start);
        }
    }

    pub(crate) fn initialized_slice(&self, start: usize, end: usize) -> &[u8] {
        debug_assert!(start <= end);
        debug_assert!(end <= self.allocation.cap);

        // SAFETY: `initialize` initializes the whole allocation and later writes preserve
        // initialization.
        unsafe { std::slice::from_raw_parts(self.allocation.ptr.add(start), end - start) }
    }

    fn as_ptr(&self) -> *const u8 {
        self.allocation.ptr
    }

    fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn cap(&self) -> usize {
        self.allocation.cap
    }

    pub(crate) fn set_len(&mut self, len: usize) {
        self.len = len;
    }

    fn clear(&mut self) {
        self.len = 0;
    }
}

struct DirectBufCursor<'a> {
    buf: &'a mut DirectBuf,
    pos: usize,
}

impl<'a> DirectBufCursor<'a> {
    fn new(buf: &'a mut DirectBuf, pos: usize) -> Self {
        Self { buf, pos }
    }

    fn position(&self) -> usize {
        self.pos
    }

    fn write_u8(&mut self, value: u8) {
        self.buf.write_u8_at(self.pos, value);
        self.pos += 1;
    }

    fn write_u16_be(&mut self, value: u16) {
        let bytes = value.to_be_bytes();
        self.write(&bytes);
    }

    fn write(&mut self, bytes: &[u8]) {
        self.buf.write_at(self.pos, bytes);
        self.pos += bytes.len();
    }
}

// ── io_uring completion barrier ────────────────────────────────────────────

/// A pending buffer with its assigned ticket for the ticket-based group commit.
struct TicketedBuf {
    ticket: u64,
    buf: DirectBuf,
    /// The seal entry this batch contributes, carried to the commit leader so
    /// the digest is extended only once the group is durable.
    pitr_entry: Option<crate::pitr::seal::SealEntry>,
}

pub(crate) enum EncodedWalBuffer {
    Leader(DirectBuf),
    Parallel(parallel_runtime::ParallelBuffer),
}

impl EncodedWalBuffer {
    fn direct_mut(&mut self) -> &mut DirectBuf {
        match self {
            Self::Leader(buffer) => buffer,
            Self::Parallel(buffer) => buffer.direct_mut(),
        }
    }
}

struct PointBatchLayout<'a> {
    validated: &'a [(u16, u16)],
    entries_size: usize,
    entry_count: u32,
}

struct PitrSealAccumulator {
    header: crate::pitr::WalV5Header,
    hasher: Sha256,
    logical_length: u64,
    entries: Vec<crate::pitr::seal::SealEntry>,
    /// What this segment's digest covers. Fixed when the accumulator is created
    /// from the segment's own version, so a segment resumed after an upgrade keeps
    /// the rule it was written with.
    rule: crate::pitr::WalDigestRule,
}

impl PitrSealAccumulator {
    fn from_prefix(
        header: crate::pitr::WalV5Header,
        prefix: &[u8],
        entries: Vec<crate::pitr::seal::SealEntry>,
        rule: crate::pitr::WalDigestRule,
    ) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(prefix);

        Self {
            header,
            hasher,
            logical_length: prefix.len() as u64,
            entries,
            rule,
        }
    }

    /// Seed from a segment that already has batches on disk. The hasher must be fed
    /// exactly the bytes the rule covers, which for the logical rule is not one
    /// contiguous slice, so the walk is shared with `build_v5_seal`.
    fn from_wal(header: crate::pitr::WalV5Header, wal: &[u8]) -> Result<Self> {
        let rule = crate::pitr::wal_digest_rule(header.wal_format_version)?;
        let mut hasher = Sha256::new();
        let (logical_length, entries) = crate::pitr::seal::walk_v5_segment(&mut hasher, wal, rule)?;

        Ok(Self {
            header,
            hasher,
            logical_length,
            entries,
            rule,
        })
    }

    /// Extend the digest with one batch, returning how many bytes it covered.
    fn append(&mut self, buf: &DirectBuf, entry: crate::pitr::seal::SealEntry) -> usize {
        let bytes = buf.initialized_slice(0, buf.len());
        // The buffer is one encoded batch, so it carries its own logical length in
        // its header; reading it back from the bytes keeps the coverage decision
        // the same expression the file walk uses.
        let logical_len = crate::pitr::encoded_v5_batch_logical_len(bytes)
            .expect("v5 batch buffer carries its own header");
        let hashed = self.rule.batch_slice(bytes, logical_len);
        self.hasher.update(hashed);
        // The *aligned* length: `logical_length` is what the segment is truncated to
        // and what its lengths are reported as, so it must stay a multiple of the
        // alignment even though the digest skips the padding.
        self.logical_length += buf.len() as u64;
        debug_assert!(
            self.logical_length
                .is_multiple_of(crate::pitr::WAL_V5_ALIGNMENT as u64),
            "v5 seal accumulator lost the alignment of the segment's logical length"
        );
        self.entries.push(entry);

        hashed.len()
    }

    fn seal(&self) -> Result<(crate::pitr::seal::V5Seal, Vec<u8>)> {
        let seal = crate::pitr::seal::V5Seal {
            header: self.header,
            wal_digest: self.hasher.clone().finalize().into(),
            logical_length: self.logical_length,
            entries: self.entries.clone(),
        };
        let bytes = seal.encode()?;

        Ok((seal, bytes))
    }
}

trait WalPointEntry {
    fn key(&self) -> &[u8];
    fn value(&self) -> &[u8];
}

impl WalPointEntry for (&[u8], &[u8]) {
    fn key(&self) -> &[u8] {
        self.0
    }

    fn value(&self) -> &[u8] {
        self.1
    }
}

impl WalPointEntry for (KeySlice<'_>, &[u8]) {
    fn key(&self) -> &[u8] {
        self.0.raw_ref()
    }

    fn value(&self) -> &[u8] {
        self.1
    }
}

impl WalPointEntry for (bytes::Bytes, bytes::Bytes) {
    fn key(&self) -> &[u8] {
        self.0.as_ref()
    }

    fn value(&self) -> &[u8] {
        self.1.as_ref()
    }
}

/// Shared completion state for the ticket-based group commit barrier.
///
/// Multiple threads call `submit_and_commit()` concurrently. Each thread
/// receives a monotonic ticket from `put_batch`. Only one thread (the leader)
/// drains `pending` and submits SQEs. Followers wait on the condvar until
/// `durable_ticket >= my_ticket`, then return immediately — no CAS loop.
struct CompletionState {
    mutex: parking_lot::Mutex<CompletionInner>,
    cond: Condvar,
    durable_ticket: AtomicU64,
}

struct CompletionInner {
    /// Error from the most recent leader I/O, if any.
    /// Propagated to all followers whose tickets are covered by the failed batch.
    last_error: Option<Arc<anyhow::Error>>,
}

#[derive(Debug, Default)]
struct WaitForTicketStats {
    condvar_waits: u64,
}

impl CompletionState {
    fn new() -> Self {
        Self::with_durable_ticket(0)
    }

    fn with_durable_ticket(durable_ticket: u64) -> Self {
        Self {
            mutex: parking_lot::Mutex::new(CompletionInner { last_error: None }),
            cond: Condvar::new(),
            durable_ticket: AtomicU64::new(durable_ticket),
        }
    }
}

pub struct Wal {
    /// Buffered file handle for recovery reads and legacy `put()`.
    /// Not used for MVCC batch writes (those go through io_uring + O_DIRECT).
    pub(crate) buffered_file: Arc<Mutex<BufWriter<File>>>,
    /// Whether this WAL uses the MVCC batch format (has file header).
    mvcc_format: bool,
    /// Explicit on-disk WAL format version. Zero denotes the legacy unframed format.
    format_version: u16,
    /// Effective I/O mode. V4/V7/V8 WALs honor the requested mode; older
    /// framed MVCC and V5/V6 PITR WALs use Leader. Unframed WALs use buffered I/O.
    io_mode: WalIoMode,
    /// Dedicated packer/worker/sync coordinator for parallel v4 and recovered
    /// v7 WALs.
    parallel_runtime: Option<parallel_runtime::ParallelWalRuntime>,
    /// Serial v7 writer. Each append performs DATA + FRONTIER + one WAL sync
    /// before returning, so its completion watermark is already durable.
    v7_leader: Option<Mutex<WalV7LeaderWriter>>,
    /// V8 Leader control writer, retained for serialized comparisons.
    v8_leader: Option<Mutex<v8::leader::WalV8LeaderWriter>>,
    /// Concurrent v8 writer for the embedded-frontier Parallel pipeline.
    v8_parallel: Option<v8::leader::WalV8ParallelOwner>,
    /// Multi-lane v8 Parallel WAL container (RFC 041, `L >= 2`).
    v8_multi_lane: Option<Arc<v8::multi_lane::MultiLaneV8Wal>>,
    /// Whether this WAL uses v3 typed entries (kind prefix).
    /// Only meaningful when `mvcc_format` is true. When false, the WAL uses v2
    /// untyped entries. Preserved from recovery so appended records match the
    /// file header.
    is_v3: bool,

    // ── io_uring + O_DIRECT fields ───────────────────────────────────────
    /// O_DIRECT file handle for io_uring writes (None for legacy buffered WALs).
    direct_file: Option<File>,
    /// io_uring ring for MVCC batch writes. `None` for legacy buffered WALs and
    /// after `retire_ring` releases a drained WAL's ring.
    ring: Mutex<Option<io_uring::IoUring>>,
    /// Lock-free pool of page-aligned buffers for O_DIRECT I/O.
    direct_buf_pool: ArrayQueue<DirectBuf>,
    /// Encoded DirectBuf buffers waiting for io_uring submission.
    pending: Mutex<Vec<TicketedBuf>>,
    /// Monotonic ticket counter for the ticket-based group commit.
    /// Each `put_batch` call gets a unique ticket via `fetch_add(1)`.
    next_ticket: AtomicU64,
    /// Atomic file offset allocator.
    alloc_offset: AtomicU64,
    /// Preallocated file size (tracked in memory).
    preallocated_size: AtomicU64,
    /// Shared completion state for the fate-sharing barrier.
    completion_state: CompletionState,
    /// Atomic leader-election flag for submit_and_commit. Replaces a mutex so
    /// threads that are not the leader never block on a lock — they either
    /// become the leader (CAS wins) or wait on the completion condvar.
    submitting: AtomicBool,
    /// When the last group released `submitting`, for the handoff counter.
    #[cfg(feature = "bench")]
    last_release_ns: AtomicU64,
    /// Set to true on I/O error to fail-fast future writes.
    /// Once poisoned, the WAL is unusable — callers must create a new WAL.
    poisoned: AtomicBool,
    /// PITR admission bounds and the ticket-ordered logical end reserved by queued batches.
    pitr_max_segment_bytes: AtomicU64,
    pitr_max_unarchived_bytes: AtomicU64,
    /// File offset where the current PITR segment started appending.
    pitr_segment_start: AtomicU64,
    pitr_reserved_end: Mutex<u64>,
    pitr_rotation_needed: AtomicBool,
    pitr_seal: Option<Mutex<PitrSealAccumulator>>,
    /// Held across a group's seal append, and acquired *inside* the window in
    /// which the commit leader holds `submitting`. That window is exclusive and
    /// ordered by group, so taking this lock there and then releasing
    /// `submitting` before hashing keeps the digest in file order while leaving
    /// the group's commit chain at submit + fdatasync.
    pitr_seal_append: Mutex<()>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WalV7CapacityFailure {
    /// Capacity local to the Active segment can be reclaimed by rotation.
    SegmentRotation,
    /// A shared resource budget is exhausted; rotation alone is not a remedy.
    SharedResourcePressure,
    /// The batch cannot fit any legal fresh v7 segment.
    BatchTooLarge,
}

/// Abstraction over WAL entry recovery actions.
///
/// Implementors decide what to do with each recovered entry (e.g., replay into
/// a skiplist, collect into vectors, or both). This eliminates the massive code
/// duplication between [`Wal::recover`] and [`Wal::recover_with_range_tombstones`].
trait RecoveryHandler {
    /// Handle a recovered point key-value put.
    fn handle_put(&mut self, key: Bytes, value: Bytes) -> Result<()>;
    /// Handle a recovered point tombstone.
    fn handle_point_tombstone(&mut self, key: Bytes) -> Result<()>;
    /// Handle a recovered range tombstone (default: no-op).
    fn handle_range_tombstone(&mut self, _start: Bytes, _end: Bytes, _ts: u64) -> Result<()> {
        Ok(())
    }

    /// Called at the start of each WAL batch so range-tombstone ordinals
    /// restart from 0 (matching live-write behaviour).
    fn reset_range_ordinals(&mut self) {}
    fn observe_recorded_at(&mut self, _recorded_at: crate::pitr::RecordedAt) {}
}

/// Recovery handler that replays entries into a skiplist.
struct SkiplistRecovery<'a> {
    skiplist: &'a SkipMap<Bytes, Bytes>,
}

impl RecoveryHandler for SkiplistRecovery<'_> {
    fn handle_put(&mut self, key: Bytes, value: Bytes) -> Result<()> {
        self.skiplist.insert(key, value);

        Ok(())
    }

    fn handle_point_tombstone(&mut self, key: Bytes) -> Result<()> {
        self.skiplist.insert(
            key,
            Bytes::from_static(&[crate::vlog::KvKind::Tombstone as u8]),
        );

        Ok(())
    }
}

/// Recovery handler that replays into a skiplist AND collects entries for range
/// tombstone support.
struct SkiplistRangeRecovery<'a> {
    skiplist: &'a SkipMap<Bytes, Bytes>,
    points: Vec<(Bytes, Bytes)>,
    point_tombstones: Vec<Bytes>,
    range_ts: Vec<(Bytes, Bytes, u64, u32)>,
    range_tombstone_idx: u32,
    max_recorded_at: Option<crate::pitr::RecordedAt>,
}

impl RecoveryHandler for SkiplistRangeRecovery<'_> {
    fn observe_recorded_at(&mut self, recorded_at: crate::pitr::RecordedAt) {
        self.max_recorded_at = Some(
            self.max_recorded_at
                .map_or(recorded_at, |previous| previous.max(recorded_at)),
        );
    }

    fn handle_put(&mut self, key: Bytes, value: Bytes) -> Result<()> {
        if crate::vlog::KvKind::is_tombstone_value(&value) {
            self.point_tombstones.push(key.clone());
            self.skiplist.insert(key, value);
            return Ok(());
        }

        self.points.push((key.clone(), value.clone()));
        self.skiplist.insert(key, value);

        Ok(())
    }

    fn handle_point_tombstone(&mut self, key: Bytes) -> Result<()> {
        self.point_tombstones.push(key.clone());
        self.skiplist.insert(
            key,
            Bytes::from_static(&[crate::vlog::KvKind::Tombstone as u8]),
        );

        Ok(())
    }

    fn handle_range_tombstone(&mut self, start: Bytes, end: Bytes, ts: u64) -> Result<()> {
        self.range_ts
            .push((start, end, ts, self.range_tombstone_idx));
        self.range_tombstone_idx = self
            .range_tombstone_idx
            .checked_add(1)
            .context("ordinal overflow")?;

        Ok(())
    }

    fn reset_range_ordinals(&mut self) {
        self.range_tombstone_idx = 0;
    }
}

// WAL files are garbage-collected by LsmStorageInner::force_flush_next_imm_memtable
// once the corresponding immutable memtable has been durably flushed to SST.
fn wait_for_v8_parallel_if_needed(
    durable_ticket: &AtomicU64,
    poisoned: &AtomicBool,
    ticket: Option<u64>,
    wait: impl FnOnce() -> Result<()>,
) -> Result<bool> {
    if let Some(ticket) = ticket
        && durable_ticket.load(Ordering::Acquire) > ticket
    {
        return Ok(false);
    }
    ensure!(
        !poisoned.load(Ordering::Acquire),
        "WAL is poisoned due to a previous I/O error"
    );
    wait()?;

    Ok(true)
}

impl Wal {
    // ── io_uring + O_DIRECT helpers ────────────────────────────────────────

    fn allocate_encoded_buffer(&self, alloc_size: usize) -> Result<EncodedWalBuffer> {
        if self.io_mode == WalIoMode::Parallel {
            let runtime = self
                .parallel_runtime
                .as_ref()
                .context("parallel WAL runtime was not initialized")?;
            return Ok(EncodedWalBuffer::Parallel(
                runtime.allocate_buffer(alloc_size)?,
            ));
        }

        let buffer = match self.direct_buf_pool.pop() {
            Some(buffer) if buffer.cap() >= alloc_size => buffer,
            Some(buffer) => {
                let _ = self.direct_buf_pool.push(buffer);
                DirectBuf::new(alloc_size)
            }
            None => DirectBuf::new(alloc_size),
        };

        Ok(EncodedWalBuffer::Leader(buffer))
    }

    fn enqueue_encoded_buffer(&self, buffer: EncodedWalBuffer, aligned_len: usize) -> Result<u64> {
        match buffer {
            EncodedWalBuffer::Leader(buf) => {
                let mut pending = self.pending.lock();
                let ticket = self.next_ticket.fetch_add(1, Ordering::Release);
                pending.push(TicketedBuf {
                    ticket,
                    buf,
                    pitr_entry: None,
                });
                Ok(ticket)
            }
            EncodedWalBuffer::Parallel(buffer) => self
                .parallel_runtime
                .as_ref()
                .expect("parallel WAL buffers have a runtime")
                .admit(buffer, aligned_len),
        }
    }

    /// Create a pre-filled lock-free pool of page-aligned DirectBuf buffers.
    fn new_direct_buf_pool(prefill: bool) -> ArrayQueue<DirectBuf> {
        let pool = ArrayQueue::new(BUFFER_POOL_CAPACITY);

        if prefill {
            for _ in 0..BUFFER_POOL_CAPACITY {
                let _ = pool.push(DirectBuf::new(BUFFER_POOL_BUF_SIZE));
            }
        }

        pool
    }

    /// Initialize io_uring + O_DIRECT for the given WAL file path.
    /// Returns (ring, direct_file, alloc_offset).
    fn try_init_io_uring(path: &Path) -> Result<(io_uring::IoUring, File, u64)> {
        let ring =
            io_uring::IoUring::new(RING_SIZE as u32).context("failed to create io_uring ring")?;
        let (direct_file, alloc_offset) = Self::open_direct_file(path)?;

        let raw_fd = direct_file.as_raw_fd();
        ring.submitter()
            .register_files(&[raw_fd])
            .context("failed to register WAL fd with io_uring")?;

        Ok((ring, direct_file, alloc_offset))
    }

    fn open_direct_file(path: &Path) -> Result<(File, u64)> {
        let direct_file = File::options()
            .read(true)
            .write(true) // NOT append — pwrite controls position
            .custom_flags(libc::O_DIRECT)
            .open(path)
            .context("failed to open O_DIRECT handle")?;
        let alloc_offset = direct_file.metadata()?.len();

        Ok((direct_file, alloc_offset))
    }

    fn try_init_parallel_runtime(
        direct_file: &File,
        alloc_offset: u64,
    ) -> Result<parallel_runtime::ParallelWalRuntime> {
        let worker_file = Arc::new(
            direct_file
                .try_clone()
                .context("failed to clone WAL worker file")?,
        );
        let sync_file = Arc::new(
            direct_file
                .try_clone()
                .context("failed to clone WAL sync file")?,
        );
        let preallocator = Arc::new(
            direct_file
                .try_clone()
                .context("failed to clone WAL preallocator file")?,
        );

        parallel_runtime::ParallelWalRuntime::spawn(
            worker_file,
            sync_file,
            preallocator,
            parallel_runtime::ParallelWalRuntimeStart::v4(alloc_offset)?,
        )
    }

    /// Construct a Wal from a recovered file, setting up io_uring for MVCC WALs.
    ///
    /// For legacy (non-MVCC) WALs, io_uring and O_DIRECT are skipped entirely —
    /// all writes go through the buffered file handle. This ensures recovery
    /// succeeds on systems/kernels where io_uring or O_DIRECT is unavailable.
    fn new_recovered(
        mvcc_format: bool,
        is_v3: bool,
        format_version: u16,
        file_len: u64,
        path: &Path,
        requested_io_mode: WalIoMode,
    ) -> Result<Self> {
        // Re-open a buffered handle for recovery reads and legacy put().
        let buf_file = File::options().read(true).append(true).open(path)?;

        if mvcc_format {
            let descriptor = WalFormatDescriptor::reader(format_version)?;
            let io_path = descriptor.io.resolve(requested_io_mode);
            let io_mode = match io_path {
                WalIoPath::Leader => WalIoMode::Leader,
                WalIoPath::Parallel => WalIoMode::Parallel,
                WalIoPath::Buffered => {
                    anyhow::bail!("MVCC WAL format {} cannot use buffered I/O", format_version)
                }
            };
            // Pad the file to a 4KB boundary if needed. Pre-v4 WALs may have
            // non-aligned file lengths; O_DIRECT requires page-aligned offsets.
            let aligned_len = DirectBuf::align_up(file_len as usize) as u64;
            if aligned_len > file_len {
                let buf_file_pad = File::options().write(true).open(path)?;
                buf_file_pad.set_len(aligned_len)?;
                buf_file_pad.sync_all()?;
                drop(buf_file_pad);
            }

            let (ring, direct_file, alloc_offset, parallel_runtime) =
                if io_mode == WalIoMode::Parallel {
                    let (direct_file, alloc_offset) = Self::open_direct_file(path)?;
                    let runtime = Self::try_init_parallel_runtime(&direct_file, alloc_offset)?;
                    (None, direct_file, alloc_offset, Some(runtime))
                } else {
                    let (ring, direct_file, alloc_offset) = Self::try_init_io_uring(path)?;
                    (Some(ring), direct_file, alloc_offset, None)
                };
            let pitr_seal = if descriptor.is_v5_family() {
                let wal = std::fs::read(path)?;
                let header = crate::pitr::decode_v5_file_header(&wal)?;
                Some(Mutex::new(PitrSealAccumulator::from_wal(header, &wal)?))
            } else {
                None
            };

            Ok(Self {
                buffered_file: Arc::new(Mutex::new(BufWriter::new(buf_file))),
                mvcc_format,
                format_version,
                io_mode,
                parallel_runtime,
                v7_leader: None,
                v8_leader: None,
                v8_parallel: None,
                v8_multi_lane: None,
                is_v3,
                direct_file: Some(direct_file),
                ring: Mutex::new(ring),
                direct_buf_pool: Self::new_direct_buf_pool(io_mode == WalIoMode::Leader),
                pending: Mutex::new(Vec::new()),
                next_ticket: AtomicU64::new(0),
                alloc_offset: AtomicU64::new(alloc_offset),
                preallocated_size: AtomicU64::new(alloc_offset),
                completion_state: CompletionState::new(),
                submitting: AtomicBool::new(false),
                #[cfg(feature = "bench")]
                last_release_ns: AtomicU64::new(0),
                poisoned: AtomicBool::new(false),
                pitr_max_segment_bytes: AtomicU64::new(u64::MAX),
                pitr_max_unarchived_bytes: AtomicU64::new(u64::MAX),
                pitr_segment_start: AtomicU64::new(0),
                pitr_reserved_end: Mutex::new(0),
                pitr_rotation_needed: AtomicBool::new(false),
                pitr_seal,
                pitr_seal_append: Mutex::new(()),
            })
        } else {
            log::info!("WAL: recovered non-MVCC WAL, using buffered I/O only");

            Ok(Self {
                buffered_file: Arc::new(Mutex::new(BufWriter::new(buf_file))),
                mvcc_format,
                format_version: 0,
                io_mode: WalIoMode::Leader,
                parallel_runtime: None,
                v7_leader: None,
                v8_leader: None,
                v8_parallel: None,
                v8_multi_lane: None,
                is_v3,
                direct_file: None,
                ring: Mutex::new(None),
                direct_buf_pool: Self::new_direct_buf_pool(true),
                pending: Mutex::new(Vec::new()),
                next_ticket: AtomicU64::new(0),
                alloc_offset: AtomicU64::new(0),
                preallocated_size: AtomicU64::new(0),
                completion_state: CompletionState::new(),
                submitting: AtomicBool::new(false),
                #[cfg(feature = "bench")]
                last_release_ns: AtomicU64::new(0),
                poisoned: AtomicBool::new(false),
                pitr_max_segment_bytes: AtomicU64::new(u64::MAX),
                pitr_max_unarchived_bytes: AtomicU64::new(u64::MAX),
                pitr_segment_start: AtomicU64::new(0),
                pitr_reserved_end: Mutex::new(0),
                pitr_rotation_needed: AtomicBool::new(false),
                pitr_seal: None,
                pitr_seal_append: Mutex::new(()),
            })
        }
    }

    /// Preallocate WAL space in 1 MiB increments to stay on ext4's shared
    /// overwrite path (parallel DIO requires writes within preallocated extent).
    ///
    /// `needed` is the total aligned bytes about to be written (so the
    /// preallocation covers the full batch, not just the current offset).
    fn maybe_preallocate(&self, needed: u64) -> Result<()> {
        let offset = self.alloc_offset.load(Ordering::Acquire);
        let file_size = self.preallocated_size.load(Ordering::Acquire);
        let required_end = offset + needed;

        if required_end > file_size {
            // Round up to the next PREALLOC_BLOCK boundary.
            let new_size = required_end.div_ceil(PREALLOC_BLOCK) * PREALLOC_BLOCK;
            // SAFETY: only called for MVCC WALs which always have a direct_file.
            let direct_file = self.direct_file.as_ref().unwrap();
            let fd = direct_file.as_raw_fd();
            let alloc_len = new_size - file_size;
            // SAFETY: direct_file owns a live descriptor and fallocate receives only integer
            // offsets.
            let ret = unsafe {
                libc::fallocate(fd, 0, file_size as libc::off_t, alloc_len as libc::off_t)
            };
            if ret != 0 {
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::EOPNOTSUPP)
                    || err.raw_os_error() == Some(libc::ENOSYS)
                {
                    log::warn!(
                        "fallocate not supported, falling back to ftruncate: {}",
                        err
                    );
                    direct_file.set_len(new_size)?;
                } else {
                    anyhow::bail!("fallocate failed: {}", err);
                }
            }
            self.preallocated_size.store(new_size, Ordering::Release);
        }

        Ok(())
    }

    /// Encode a point-entry batch into a DirectBuf with v4 header, zero-pad to
    /// 4KB alignment, and push to the `pending` queue for io_uring submission.
    fn encode_and_push_direct_buf<T: WalPointEntry>(
        &self,
        data: &[T],
        layout: PointBatchLayout<'_>,
        commit_ts: u64,
        profile: Option<&crate::mem_table::WriteProfile>,
        prepared: Option<EncodedWalBuffer>,
    ) -> Result<u64> {
        let PointBatchLayout {
            validated,
            entries_size,
            entry_count,
        } = layout;
        anyhow::ensure!(
            self.is_v4(),
            "v4 WAL encoder selected for format {}",
            self.format_version
        );
        #[cfg(not(feature = "bench"))]
        let _ = profile;

        // Fail fast after I/O error — don't allocate or enqueue into `pending`.
        if self.poisoned.load(Ordering::Acquire) {
            anyhow::bail!("WAL is poisoned due to a previous I/O error");
        }

        #[cfg(feature = "bench")]
        let prepare_start = Instant::now();

        // Reject empty batches with commit_ts=0 — they produce an all-zero v4
        // header indistinguishable from preallocated (fallocate'd) space, which
        // recovery treats as end-of-log, silently truncating later records.
        anyhow::ensure!(
            entry_count > 0 || commit_ts != 0,
            "empty batch with commit_ts=0 would produce all-zero v4 header"
        );

        anyhow::ensure!(
            entries_size <= u32::MAX as usize,
            "batch entries_size exceeds u32::MAX"
        );

        let total_size = entries_size
            .checked_add(V4_BATCH_HEADER_SIZE)
            .context("batch size overflow")?;
        anyhow::ensure!(
            total_size as u64 <= MAX_WAL_FILE_SIZE,
            "batch total_size exceeds maximum WAL file size"
        );
        let alloc_size = DirectBuf::align_up(total_size).max(BUFFER_POOL_BUF_SIZE);

        let mut buf = match prepared {
            Some(buffer) => buffer,
            None => self.allocate_encoded_buffer(alloc_size)?,
        };
        ensure!(
            buf.direct_mut().cap() >= alloc_size,
            "prepared WAL buffer is too small"
        );
        buf.direct_mut().clear();
        #[cfg(feature = "bench")]
        if let Some(profile) = profile {
            profile.record_wal_prepare_ns(prepare_start.elapsed().as_nanos() as u64);
        }

        #[cfg(feature = "bench")]
        let encode_start = Instant::now();
        // Reserve header space (filled later).
        let mut cursor = DirectBufCursor::new(buf.direct_mut(), V4_BATCH_HEADER_SIZE);

        #[cfg(feature = "bench")]
        let entries_start = Instant::now();
        for (entry, (kl, vl)) in data.iter().zip(validated.iter()) {
            let key = entry.key();
            let value = entry.value();
            if self.is_v3 {
                cursor.write_u8(WalEntryKind::Put as u8);
            }
            cursor.write_u16_be(*kl);
            cursor.write(key);
            cursor.write_u16_be(*vl);
            cursor.write(value);
        }
        #[cfg(feature = "bench")]
        let entries_ns = entries_start.elapsed().as_nanos() as u64;

        #[cfg(feature = "bench")]
        let crc_header_start = Instant::now();
        let pos = cursor.position();
        let direct_buffer = buf.direct_mut();
        let crc = crc32fast::hash(direct_buffer.initialized_slice(V4_BATCH_HEADER_SIZE, pos));
        direct_buffer.write_u64_be_at(0, commit_ts);
        direct_buffer.write_u32_be_at(8, entry_count);
        direct_buffer.write_u32_be_at(12, crc);
        direct_buffer.write_u32_be_at(16, entries_size as u32);
        #[cfg(feature = "bench")]
        let crc_header_ns = crc_header_start.elapsed().as_nanos() as u64;

        // Zero-pad to 4KB alignment (O_DIRECT requirement).
        #[cfg(feature = "bench")]
        let finish_start = Instant::now();
        let aligned_len = DirectBuf::align_up(pos);
        direct_buffer.zero_range(pos, aligned_len);
        direct_buffer.set_len(aligned_len);
        #[cfg(feature = "bench")]
        let finish_ns = finish_start.elapsed().as_nanos() as u64;
        #[cfg(feature = "bench")]
        if let Some(profile) = profile {
            profile.record_wal_encode_ns(encode_start.elapsed().as_nanos() as u64);
            profile.record_wal_encode_parts_ns(entries_ns, crc_header_ns, finish_ns);
        }

        #[cfg(feature = "bench")]
        let enqueue_start = Instant::now();
        let ticket = self.enqueue_encoded_buffer(buf, aligned_len)?;

        #[cfg(feature = "bench")]
        if let Some(profile) = profile {
            profile.record_wal_enqueue_ns(enqueue_start.elapsed().as_nanos() as u64);
        }

        #[cfg(feature = "chaos-testing")]
        {
            crate::chaos::failpoint::fail_point!("wal.after_batch_encode");
        }

        Ok(ticket)
    }

    /// Encode a range-tombstone batch into a DirectBuf with v4 header, zero-pad
    /// to 4KB alignment, and push to the `pending` queue.
    fn encode_and_push_direct_buf_range(
        &self,
        tombstones: &[(&[u8], &[u8])],
        commit_ts: u64,
        entry_count: u32,
    ) -> Result<u64> {
        // Fail fast after I/O error — don't allocate or enqueue into `pending`.
        if self.poisoned.load(Ordering::Acquire) {
            anyhow::bail!("WAL is poisoned due to a previous I/O error");
        }

        // Reject empty batches with commit_ts=0 — they produce an all-zero v4
        // header indistinguishable from preallocated (fallocate'd) space, which
        // recovery treats as end-of-log, silently truncating later records.
        anyhow::ensure!(
            !tombstones.is_empty() || commit_ts != 0,
            "empty range batch with commit_ts=0 would produce all-zero v4 header"
        );

        let entries_size: usize = tombstones.iter().map(|(s, e)| 5 + s.len() + e.len()).sum();
        anyhow::ensure!(
            entries_size <= u32::MAX as usize,
            "batch entries_size exceeds u32::MAX"
        );

        let total_size = entries_size
            .checked_add(V4_BATCH_HEADER_SIZE)
            .context("batch size overflow")?;
        anyhow::ensure!(
            total_size as u64 <= MAX_WAL_FILE_SIZE,
            "batch total_size exceeds maximum WAL file size"
        );
        let alloc_size = DirectBuf::align_up(total_size).max(BUFFER_POOL_BUF_SIZE);

        let mut buf = self.allocate_encoded_buffer(alloc_size)?;
        buf.direct_mut().clear();

        let mut cursor = DirectBufCursor::new(buf.direct_mut(), V4_BATCH_HEADER_SIZE);

        for (start, end) in tombstones {
            cursor.write_u8(WalEntryKind::RangeTombstone as u8);
            cursor.write_u16_be(start.len() as u16);
            cursor.write(start);
            cursor.write_u16_be(end.len() as u16);
            cursor.write(end);
        }

        let pos = cursor.position();
        let direct_buffer = buf.direct_mut();
        let crc = crc32fast::hash(direct_buffer.initialized_slice(V4_BATCH_HEADER_SIZE, pos));
        direct_buffer.write_u64_be_at(0, commit_ts);
        direct_buffer.write_u32_be_at(8, entry_count);
        direct_buffer.write_u32_be_at(12, crc);
        direct_buffer.write_u32_be_at(16, entries_size as u32);

        let aligned_len = DirectBuf::align_up(pos);
        direct_buffer.zero_range(pos, aligned_len);
        direct_buffer.set_len(aligned_len);

        let ticket = self.enqueue_encoded_buffer(buf, aligned_len)?;

        #[cfg(feature = "chaos-testing")]
        {
            crate::chaos::failpoint::fail_point!("wal.after_batch_encode");
        }

        Ok(ticket)
    }

    /// Create an ordinary v4 WAL using the default parallel pipeline.
    ///
    /// Creation fails if io_uring or `O_DIRECT` initialization is unavailable.
    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        let descriptor = WalFormatDescriptor::writer(WAL_FORMAT_VERSION_V4)?;
        let io_mode = match descriptor.io.default_path() {
            WalIoPath::Leader => WalIoMode::Leader,
            WalIoPath::Parallel => WalIoMode::Parallel,
            WalIoPath::Buffered => anyhow::bail!("v4 WAL requires direct I/O"),
        };

        Self::create_with_io_mode(path, io_mode)
    }

    pub(crate) fn create_with_io_mode(path: impl AsRef<Path>, io_mode: WalIoMode) -> Result<Self> {
        let descriptor = WalFormatDescriptor::writer(WAL_FORMAT_VERSION_V4)?;
        anyhow::ensure!(
            descriptor.io.supports(io_mode),
            "I/O mode is not supported by WAL format v{}",
            WAL_FORMAT_VERSION_V4
        );
        let f = File::create_new(path.as_ref()).context("failed to create WAL")?;
        let mut w = BufWriter::new(f);
        // Write MVCC WAL header (big-endian to match Buf::get_u32/get_u16).
        w.write_all(&WAL_MVCC_MAGIC.to_be_bytes())?;
        w.write_all(&WAL_FORMAT_VERSION_V4.to_be_bytes())?;
        // Pad header to 4096 bytes with zeros so alloc_offset starts at a 4KB boundary.
        // Use a stack buffer to avoid a heap allocation.
        let header_pad = [0u8; 4096 - WAL_HEADER_SIZE];
        w.write_all(&header_pad)?;
        w.flush()?;
        w.get_ref().sync_all()?;
        drop(w); // close buffered handle before opening O_DIRECT handle

        // Initialize io_uring + O_DIRECT AFTER header is flushed so alloc_offset is correct.
        // If this fails (e.g. old kernel, filesystem rejects O_DIRECT), clean up
        // the WAL file so retries don't fail on create_new.
        let (ring, direct_file, alloc_offset, parallel_runtime) = if io_mode == WalIoMode::Parallel
        {
            let (direct_file, alloc_offset) =
                Self::open_direct_file(path.as_ref()).inspect_err(|_| {
                    let _ = std::fs::remove_file(path.as_ref());
                })?;
            let runtime =
                Self::try_init_parallel_runtime(&direct_file, alloc_offset).inspect_err(|_| {
                    let _ = std::fs::remove_file(path.as_ref());
                })?;
            (None, direct_file, alloc_offset, Some(runtime))
        } else {
            let (ring, direct_file, alloc_offset) = Self::try_init_io_uring(path.as_ref())
                .inspect_err(|_| {
                    let _ = std::fs::remove_file(path.as_ref());
                })?;
            (Some(ring), direct_file, alloc_offset, None)
        };

        // Re-open buffered handle for recovery reads and legacy put().
        let buf_file = File::options()
            .read(true)
            .append(true)
            .open(path.as_ref())
            .inspect_err(|_| {
                let _ = std::fs::remove_file(path.as_ref());
            })?;

        Ok(Self {
            buffered_file: Arc::new(Mutex::new(BufWriter::new(buf_file))),
            mvcc_format: true,
            format_version: WAL_FORMAT_VERSION_V4,
            io_mode,
            parallel_runtime,
            v7_leader: None,
            v8_leader: None,
            v8_parallel: None,
            v8_multi_lane: None,
            is_v3: true,
            direct_file: Some(direct_file),
            ring: Mutex::new(ring),
            direct_buf_pool: Self::new_direct_buf_pool(io_mode == WalIoMode::Leader),
            pending: Mutex::new(Vec::new()),
            next_ticket: AtomicU64::new(0),
            alloc_offset: AtomicU64::new(alloc_offset),
            preallocated_size: AtomicU64::new(alloc_offset),
            completion_state: CompletionState::new(),
            submitting: AtomicBool::new(false),
            #[cfg(feature = "bench")]
            last_release_ns: AtomicU64::new(0),
            poisoned: AtomicBool::new(false),
            pitr_max_segment_bytes: AtomicU64::new(u64::MAX),
            pitr_max_unarchived_bytes: AtomicU64::new(u64::MAX),
            pitr_segment_start: AtomicU64::new(0),
            pitr_reserved_end: Mutex::new(0),
            pitr_rotation_needed: AtomicBool::new(false),
            pitr_seal: None,
            pitr_seal_append: Mutex::new(()),
        })
    }

    #[allow(dead_code)]
    pub(crate) fn create_v5(
        path: impl AsRef<Path>,
        header: crate::pitr::WalV5Header,
    ) -> Result<Self> {
        let descriptor = WalFormatDescriptor::writer(header.wal_format_version)?;
        anyhow::ensure!(
            descriptor.is_v5_family(),
            "WAL format {} is not a v5-family PITR format",
            header.wal_format_version
        );
        anyhow::ensure!(
            descriptor.io.supports(WalIoMode::Leader),
            "PITR WAL format {} does not support Leader I/O",
            header.wal_format_version
        );
        let digest_rule = descriptor
            .pitr_digest_rule()
            .context("PITR WAL format descriptor has no digest rule")?;
        crate::pitr::segment::install_v5_wal_header(path.as_ref(), header)?;
        let header_bytes = crate::pitr::encode_v5_file_header(header)?;
        let (ring, direct_file, alloc_offset) = Self::try_init_io_uring(path.as_ref())?;
        let buf_file = File::options()
            .read(true)
            .append(true)
            .open(path.as_ref())?;

        Ok(Self {
            buffered_file: Arc::new(Mutex::new(BufWriter::new(buf_file))),
            mvcc_format: true,
            format_version: header.wal_format_version,
            io_mode: WalIoMode::Leader,
            parallel_runtime: None,
            v7_leader: None,
            v8_leader: None,
            v8_parallel: None,
            v8_multi_lane: None,
            is_v3: true,
            direct_file: Some(direct_file),
            ring: Mutex::new(Some(ring)),
            direct_buf_pool: Self::new_direct_buf_pool(true),
            pending: Mutex::new(Vec::new()),
            next_ticket: AtomicU64::new(0),
            alloc_offset: AtomicU64::new(alloc_offset),
            preallocated_size: AtomicU64::new(alloc_offset),
            completion_state: CompletionState::new(),
            submitting: AtomicBool::new(false),
            #[cfg(feature = "bench")]
            last_release_ns: AtomicU64::new(0),
            poisoned: AtomicBool::new(false),
            pitr_max_segment_bytes: AtomicU64::new(u64::MAX),
            pitr_max_unarchived_bytes: AtomicU64::new(u64::MAX),
            pitr_segment_start: AtomicU64::new(0),
            pitr_reserved_end: Mutex::new(0),
            pitr_rotation_needed: AtomicBool::new(false),
            pitr_seal_append: Mutex::new(()),
            pitr_seal: Some(Mutex::new(PitrSealAccumulator::from_prefix(
                header,
                &header_bytes,
                Vec::new(),
                digest_rule,
            ))),
        })
    }

    /// Adapt an installed serial v7 writer to the WAL ticket/barrier API.
    ///
    /// The writer owns the authoritative append cursor and has already synced
    /// every ticket it reports. The cloned sync handle is retained only for
    /// the legacy buffered-file field; v7 reads and writes use dedicated paths.
    pub(crate) fn from_v7_leader(writer: WalV7LeaderWriter) -> Result<Self> {
        let seed = writer.runtime_seed()?;
        let buffered_file = writer.try_clone_sync_file()?;

        Ok(Self {
            buffered_file: Arc::new(Mutex::new(BufWriter::new(buffered_file))),
            mvcc_format: true,
            format_version: WAL_FORMAT_VERSION_V7,
            io_mode: WalIoMode::Leader,
            parallel_runtime: None,
            v7_leader: Some(Mutex::new(writer)),
            v8_leader: None,
            v8_parallel: None,
            v8_multi_lane: None,
            is_v3: true,
            direct_file: None,
            ring: Mutex::new(None),
            direct_buf_pool: Self::new_direct_buf_pool(false),
            pending: Mutex::new(Vec::new()),
            next_ticket: AtomicU64::new(seed.next_ticket),
            alloc_offset: AtomicU64::new(seed.append_offset),
            preallocated_size: AtomicU64::new(seed.append_offset),
            completion_state: CompletionState::with_durable_ticket(seed.next_ticket),
            submitting: AtomicBool::new(false),
            #[cfg(feature = "bench")]
            last_release_ns: AtomicU64::new(0),
            poisoned: AtomicBool::new(false),
            pitr_max_segment_bytes: AtomicU64::new(u64::MAX),
            pitr_max_unarchived_bytes: AtomicU64::new(u64::MAX),
            pitr_segment_start: AtomicU64::new(seed.data_start),
            pitr_reserved_end: Mutex::new(seed.append_offset),
            pitr_rotation_needed: AtomicBool::new(false),
            pitr_seal: None,
            pitr_seal_append: Mutex::new(()),
        })
    }

    /// Attach the serial v8 writer after an Active image has been recovered
    /// and installed. High-level LSM recovery uses this adapter to resume
    /// serial appends while the format registry still disables v8 creation.
    #[allow(dead_code)]
    pub(crate) fn from_v8_leader(
        writer: v8::leader::WalV8LeaderWriter,
        installed: &v8::install::WalV8InstalledRecovery,
    ) -> Result<Self> {
        let (_, active_boundary) = writer.active_boundaries()?;
        ensure!(
            active_boundary == installed.active_boundary
                && writer.image_len()? == installed.image_len
                && installed.next_ticket == installed.active_boundary.ticket_end,
            "v8 Leader runtime differs from its installed recovery boundary"
        );
        let buffered_file = writer.try_clone_sync_file()?;
        let next_ticket = installed.next_ticket;
        let append_offset = installed.image_len;
        let data_start = u64::try_from(v8::WAL_V8_HEADER_LEN + v8::codec::WAL_V8_FRAME_LEN)?;

        let format_version = match installed.selection.header.wal_format() {
            crate::pitr::manifest::PitrWalFormat::V9 => WAL_FORMAT_VERSION_V9,
            _ => WAL_FORMAT_VERSION_V8,
        };
        Ok(Self {
            buffered_file: Arc::new(Mutex::new(BufWriter::new(buffered_file))),
            mvcc_format: true,
            format_version,
            io_mode: WalIoMode::Leader,
            parallel_runtime: None,
            v7_leader: None,
            v8_leader: Some(Mutex::new(writer)),
            v8_parallel: None,
            v8_multi_lane: None,
            is_v3: true,
            direct_file: None,
            ring: Mutex::new(None),
            direct_buf_pool: Self::new_direct_buf_pool(false),
            pending: Mutex::new(Vec::new()),
            next_ticket: AtomicU64::new(next_ticket),
            alloc_offset: AtomicU64::new(append_offset),
            preallocated_size: AtomicU64::new(append_offset),
            completion_state: CompletionState::with_durable_ticket(next_ticket),
            submitting: AtomicBool::new(false),
            #[cfg(feature = "bench")]
            last_release_ns: AtomicU64::new(0),
            poisoned: AtomicBool::new(false),
            pitr_max_segment_bytes: AtomicU64::new(u64::MAX),
            pitr_max_unarchived_bytes: AtomicU64::new(u64::MAX),
            pitr_segment_start: AtomicU64::new(data_start),
            pitr_reserved_end: Mutex::new(append_offset),
            pitr_rotation_needed: AtomicBool::new(false),
            pitr_seal: None,
            pitr_seal_append: Mutex::new(()),
        })
    }

    /// Attach a recovered v8 Active image to the concurrent Parallel writer.
    pub(crate) fn from_v8_parallel(
        writer: v8::leader::WalV8ParallelWriter,
        installed: &v8::install::WalV8InstalledRecovery,
    ) -> Result<Self> {
        Self::from_v8_parallel_owner(v8::leader::WalV8ParallelOwner::open(writer)?, installed)
    }

    fn from_v8_parallel_owner(
        writer: v8::leader::WalV8ParallelOwner,
        installed: &v8::install::WalV8InstalledRecovery,
    ) -> Result<Self> {
        let (_, active_boundary) = writer.active_boundaries()?;
        ensure!(
            active_boundary == installed.active_boundary
                && writer.image_len()? == installed.image_len
                && installed.next_ticket == installed.active_boundary.ticket_end,
            "v8 Parallel runtime differs from its installed recovery boundary"
        );
        let buffered_file = writer.try_clone_sync_file()?;
        let next_ticket = installed.next_ticket;
        let append_offset = installed.image_len;
        let data_start = u64::try_from(v8::WAL_V8_HEADER_LEN + v8::codec::WAL_V8_FRAME_LEN)?;

        let format_version = match installed.selection.header.wal_format() {
            crate::pitr::manifest::PitrWalFormat::V9 => WAL_FORMAT_VERSION_V9,
            _ => WAL_FORMAT_VERSION_V8,
        };
        Ok(Self {
            buffered_file: Arc::new(Mutex::new(BufWriter::new(buffered_file))),
            mvcc_format: true,
            format_version,
            io_mode: WalIoMode::Parallel,
            parallel_runtime: None,
            v7_leader: None,
            v8_leader: None,
            v8_parallel: Some(writer),
            v8_multi_lane: None,
            is_v3: true,
            direct_file: None,
            ring: Mutex::new(None),
            direct_buf_pool: Self::new_direct_buf_pool(false),
            pending: Mutex::new(Vec::new()),
            next_ticket: AtomicU64::new(next_ticket),
            alloc_offset: AtomicU64::new(append_offset),
            preallocated_size: AtomicU64::new(append_offset),
            completion_state: CompletionState::with_durable_ticket(next_ticket),
            submitting: AtomicBool::new(false),
            #[cfg(feature = "bench")]
            last_release_ns: AtomicU64::new(0),
            poisoned: AtomicBool::new(false),
            pitr_max_segment_bytes: AtomicU64::new(u64::MAX),
            pitr_max_unarchived_bytes: AtomicU64::new(u64::MAX),
            pitr_segment_start: AtomicU64::new(data_start),
            pitr_reserved_end: Mutex::new(append_offset),
            pitr_rotation_needed: AtomicBool::new(false),
            pitr_seal: None,
            pitr_seal_append: Mutex::new(()),
        })
    }

    /// Wrap a validated multi-lane V8 Parallel WAL container (RFC 041).
    #[allow(dead_code)]
    pub(crate) fn from_v8_multi_lane(multi_lane: v8::multi_lane::MultiLaneV8Wal) -> Result<Self> {
        let lane0 = multi_lane.lane(0)?;
        let buffered_file = lane0.try_clone_sync_file()?;
        let data_start = u64::try_from(v8::WAL_V8_HEADER_LEN + v8::codec::WAL_V8_FRAME_LEN)?;

        let format_version = match multi_lane.wal_format() {
            crate::pitr::manifest::PitrWalFormat::V9 => WAL_FORMAT_VERSION_V9,
            _ => WAL_FORMAT_VERSION_V8,
        };
        Ok(Self {
            buffered_file: Arc::new(Mutex::new(BufWriter::new(buffered_file))),
            mvcc_format: true,
            format_version,
            io_mode: WalIoMode::Parallel,
            parallel_runtime: None,
            v7_leader: None,
            v8_leader: None,
            v8_parallel: None,
            v8_multi_lane: Some(Arc::new(multi_lane)),
            is_v3: true,
            direct_file: None,
            ring: Mutex::new(None),
            direct_buf_pool: Self::new_direct_buf_pool(false),
            pending: Mutex::new(Vec::new()),
            next_ticket: AtomicU64::new(0),
            alloc_offset: AtomicU64::new(data_start),
            preallocated_size: AtomicU64::new(data_start),
            completion_state: CompletionState::new(),
            submitting: AtomicBool::new(false),
            #[cfg(feature = "bench")]
            last_release_ns: AtomicU64::new(0),
            poisoned: AtomicBool::new(false),
            pitr_max_segment_bytes: AtomicU64::new(u64::MAX),
            pitr_max_unarchived_bytes: AtomicU64::new(u64::MAX),
            pitr_segment_start: AtomicU64::new(data_start),
            pitr_reserved_end: Mutex::new(data_start),
            pitr_rotation_needed: AtomicBool::new(false),
            pitr_seal: None,
            pitr_seal_append: Mutex::new(()),
        })
    }

    #[allow(dead_code)]
    pub(crate) fn v8_multi_lane(&self) -> Option<&Arc<v8::multi_lane::MultiLaneV8Wal>> {
        self.v8_multi_lane.as_ref()
    }

    #[allow(dead_code)]
    pub(crate) fn is_v8_multi_lane(&self) -> bool {
        self.v8_multi_lane.is_some()
    }

    /// Attach a recovered v7 Active WAL to a Parallel runtime.
    ///
    /// The runtime validates the installed inode and immutable header and
    /// opens admission only when the image's live reservation owner is attached.
    pub(crate) fn from_v7_parallel(
        path: impl AsRef<Path>,
        seed: v7::install::WalV7RuntimeSeed,
        max_file_size: u64,
        reservation_owner: Option<Arc<v7::admission::WalV7ReservationOwner>>,
    ) -> Result<Self> {
        let path = path.as_ref();
        let next_ticket = seed.next_ticket;
        let append_offset = seed.append_offset;
        let data_start = seed.data_start;
        let (direct_file, alloc_offset) = Self::open_direct_file(path)?;
        ensure!(
            alloc_offset == append_offset,
            "installed v7 WAL length changed before Parallel runtime startup"
        );

        let worker_file = Arc::new(
            direct_file
                .try_clone()
                .context("clone installed v7 WAL worker file")?,
        );
        let sync_file = Arc::new(
            direct_file
                .try_clone()
                .context("clone installed v7 WAL sync file")?,
        );
        let preallocator = Arc::new(
            direct_file
                .try_clone()
                .context("clone installed v7 WAL preallocator file")?,
        );
        let parallel_runtime = parallel_runtime::ParallelWalRuntime::spawn(
            worker_file,
            sync_file,
            preallocator,
            parallel_runtime::ParallelWalRuntimeStart::v7(seed, max_file_size, reservation_owner)?,
        )?;
        let buffered_file = File::options()
            .read(true)
            .append(true)
            .open(path)
            .with_context(|| format!("open installed v7 WAL {}", path.display()))?;

        Ok(Self {
            buffered_file: Arc::new(Mutex::new(BufWriter::new(buffered_file))),
            mvcc_format: true,
            format_version: WAL_FORMAT_VERSION_V7,
            io_mode: WalIoMode::Parallel,
            parallel_runtime: Some(parallel_runtime),
            v7_leader: None,
            v8_leader: None,
            v8_parallel: None,
            v8_multi_lane: None,
            is_v3: true,
            direct_file: Some(direct_file),
            ring: Mutex::new(None),
            direct_buf_pool: Self::new_direct_buf_pool(false),
            pending: Mutex::new(Vec::new()),
            next_ticket: AtomicU64::new(next_ticket),
            alloc_offset: AtomicU64::new(append_offset),
            preallocated_size: AtomicU64::new(append_offset),
            completion_state: CompletionState::with_durable_ticket(next_ticket),
            submitting: AtomicBool::new(false),
            #[cfg(feature = "bench")]
            last_release_ns: AtomicU64::new(0),
            poisoned: AtomicBool::new(false),
            pitr_max_segment_bytes: AtomicU64::new(u64::MAX),
            pitr_max_unarchived_bytes: AtomicU64::new(u64::MAX),
            pitr_segment_start: AtomicU64::new(data_start),
            pitr_reserved_end: Mutex::new(append_offset),
            pitr_rotation_needed: AtomicBool::new(false),
            pitr_seal: None,
            pitr_seal_append: Mutex::new(()),
        })
    }

    pub(crate) fn format_version(&self) -> u16 {
        self.format_version
    }

    pub(crate) fn is_v5(&self) -> bool {
        WalFormatDescriptor::for_version(self.format_version)
            .is_some_and(|format| format.is_v5_family())
    }

    pub(crate) fn is_pitr(&self) -> bool {
        WalFormatDescriptor::for_version(self.format_version).is_some_and(|format| format.is_pitr())
    }

    pub(crate) fn is_v7(&self) -> bool {
        self.format_version == WAL_FORMAT_VERSION_V7
    }

    pub(crate) fn is_v8(&self) -> bool {
        matches!(
            self.format_version,
            WAL_FORMAT_VERSION_V8 | WAL_FORMAT_VERSION_V9
        )
    }

    pub(crate) fn v8_requires_recovery(&self) -> bool {
        if !self.is_v8() {
            return false;
        }
        let leader_poisoned = self
            .v8_leader
            .as_ref()
            .is_some_and(|writer| writer.lock().is_poisoned());
        let parallel_poisoned = self
            .v8_parallel
            .as_ref()
            .is_some_and(|writer| writer.is_poisoned());
        let multi_lane_poisoned = self
            .v8_multi_lane
            .as_ref()
            .is_some_and(|multi| multi.any_poisoned());
        if leader_poisoned || parallel_poisoned || multi_lane_poisoned {
            self.poisoned.store(true, Ordering::Release);
        }

        self.poisoned.load(Ordering::Acquire)
    }

    pub(crate) fn v8_durable_seal_end(&self) -> Option<Arc<AtomicU64>> {
        if !self.is_v8() {
            return None;
        }
        if let Some(writer) = &self.v8_parallel {
            return Some(writer.durable_seal_end());
        }
        self.v8_leader
            .as_ref()
            .map(|leader| leader.lock().durable_seal_end())
    }

    /// Return the recovered v8 writer's current manifest boundaries after its
    /// synchronous commit barrier has completed.
    pub(crate) fn v8_active_boundaries(
        &self,
    ) -> Result<(
        crate::pitr::manifest::ActiveBoundary,
        crate::pitr::manifest::ActiveBoundary,
    )> {
        ensure!(self.is_v8(), "WAL is not v8");
        if let Some(writer) = &self.v8_parallel {
            return writer.active_boundaries();
        }

        self.v8_leader
            .as_ref()
            .context("v8 WAL has no Active writer")?
            .lock()
            .active_boundaries()
    }

    pub(crate) fn v8_image_len(&self) -> Result<u64> {
        ensure!(self.is_v8(), "WAL is not v8");
        if let Some(writer) = &self.v8_parallel {
            return writer.image_len();
        }

        self.v8_leader
            .as_ref()
            .context("v8 WAL has no Active writer")?
            .lock()
            .image_len()
    }

    pub(crate) fn quiesce_v8_extent_preparation(&self) {
        if let Some(writer) = &self.v8_parallel {
            writer.quiesce_extent_preparation();
        }
        if let Some(multi) = &self.v8_multi_lane {
            multi.quiesce_extent_preparation();
        }
    }

    #[cfg(test)]
    pub(crate) fn reclaim_v8_extent_preallocator_tail_for_test(&self) -> Result<()> {
        if let Some(writer) = &self.v8_parallel {
            writer.reclaim_extent_preallocator_tail_for_test()?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn set_v8_lookahead_worker_hook_for_test(
        &self,
        hook: Option<Arc<dyn Fn() + Send + Sync>>,
    ) {
        if let Some(writer) = &self.v8_parallel {
            writer.set_lookahead_worker_hook_for_test(hook);
        }
    }

    #[cfg(test)]
    pub(crate) fn set_v8_lookahead_quiesce_hook_for_test(
        &self,
        hook: Option<Arc<dyn Fn() + Send + Sync>>,
    ) {
        if let Some(writer) = &self.v8_parallel {
            writer.set_lookahead_quiesce_hook_for_test(hook);
        }
    }

    /// Return the writer's latest v7 FRONTIER after its durability barrier
    /// completes. The caller must stop admission before capturing this value.
    pub(crate) fn v7_frontier_cursor(&self) -> Result<WalV7FrontierCursor> {
        ensure!(self.is_v7(), "WAL is not v7");
        if let Some(runtime) = &self.parallel_runtime {
            return runtime.v7_frontier_cursor();
        }
        if let Some(writer) = &self.v7_leader {
            return Ok(writer.lock().runtime_seed()?.frontier_cursor);
        }

        anyhow::bail!("v7 WAL has no writer runtime")
    }

    /// Stop preparation outside the acknowledged prefix before sealing can
    /// truncate that tail. This does not close the writer's DATA runtime.
    /// The caller owns the stopped-admission sealing barrier.
    pub(crate) fn stop_v7_extent_initialization(&self) -> Result<()> {
        ensure!(self.is_v7(), "WAL is not v7");
        if let Some(runtime) = &self.parallel_runtime {
            runtime.stop_v7_extent_initialization()?;
        }

        Ok(())
    }

    /// Whether a failed v7 append can contain recoverable data. Inspect both
    /// flags because cursor-publication errors poison the adapter, while an
    /// unwind can leave only the serial writer poisoned.
    pub(crate) fn v7_requires_recovery(&self) -> bool {
        if !self.is_v7() {
            return false;
        }
        if self
            .parallel_runtime
            .as_ref()
            .is_some_and(parallel_runtime::ParallelWalRuntime::is_poisoned)
        {
            self.poisoned.store(true, Ordering::Release);
        }
        if self.poisoned.load(Ordering::Acquire) {
            return true;
        }
        if self
            .v7_leader
            .as_ref()
            .is_some_and(|writer| writer.lock().is_poisoned())
        {
            self.poisoned.store(true, Ordering::Release);
        }

        self.poisoned.load(Ordering::Acquire)
    }

    pub(crate) fn next_ticket(&self) -> u64 {
        self.next_ticket.load(Ordering::Acquire)
    }

    fn is_v4(&self) -> bool {
        WalFormatDescriptor::for_version(self.format_version).is_some_and(|format| format.is_v4())
    }

    pub(crate) fn is_parallel(&self) -> bool {
        self.parallel_runtime.is_some()
            || self.v8_parallel.is_some()
            || self.v8_multi_lane.is_some()
    }

    #[cfg(test)]
    pub(crate) fn parallel_runtime_is_closed(&self) -> Option<bool> {
        if let Some(multi) = &self.v8_multi_lane {
            return Some(multi.all_lanes_closed());
        }
        self.parallel_runtime
            .as_ref()
            .map(parallel_runtime::ParallelWalRuntime::is_closed)
    }

    #[cfg(test)]
    pub(crate) fn parallel_runtime_admission_is_open(&self) -> bool {
        self.parallel_runtime
            .as_ref()
            .is_some_and(parallel_runtime::ParallelWalRuntime::admission_is_open)
    }

    pub(crate) fn io_mode(&self) -> WalIoMode {
        self.io_mode
    }

    #[cfg(test)]
    pub(crate) fn assigned_ticket_count(&self) -> u64 {
        self.parallel_runtime.as_ref().map_or_else(
            || self.next_ticket.load(Ordering::Acquire),
            |runtime| runtime.assigned_ticket_count(),
        )
    }
}

/// Whether `path` is a v4 WAL with no nonzero record bytes.
///
/// `Wal::create` may leave a truncated header or a preallocated zero-filled
/// file after a crash. Those artifacts are safe to discard when their id is
/// reused; any nonzero payload is treated as data and is never discarded.
pub(crate) fn is_recordless_v4_wal(path: &std::path::Path) -> bool {
    let Ok(metadata) = std::fs::metadata(path) else {
        return false;
    };
    if metadata.len() == 0 {
        return true;
    }
    let Ok(mut file) = std::fs::File::open(path) else {
        return false;
    };
    let mut prefix = [0u8; 6];
    let read = match std::io::Read::read(&mut file, &mut prefix) {
        Ok(read) => read,
        Err(_) => return false,
    };
    if read < 4 {
        return prefix[..read] == WAL_MVCC_MAGIC.to_be_bytes()[..read];
    }
    if prefix[..4] != WAL_MVCC_MAGIC.to_be_bytes() {
        return false;
    }
    if read >= WAL_HEADER_SIZE
        && WalFormatDescriptor::for_version(u16::from_be_bytes([prefix[4], prefix[5]]))
            .is_none_or(|descriptor| !descriptor.is_v4())
    {
        return false;
    }
    let mut buffer = [0u8; 64 * 1024];

    loop {
        match std::io::Read::read(&mut file, &mut buffer) {
            Ok(0) => return true,
            Ok(read) if buffer[..read].iter().all(|byte| *byte == 0) => continue,
            Ok(_) | Err(_) => return false,
        }
    }
}

/// Monotonic nanoseconds since first use, so two threads can compare when they
/// reached points in the commit path.
#[cfg(feature = "bench")]
fn nanos_now() -> u64 {
    static EPOCH: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();

    EPOCH.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

impl Wal {
    pub(crate) fn logical_length(&self) -> u64 {
        if let Some(multi) = &self.v8_multi_lane {
            return multi.total_admitted_length();
        }
        if let Some(writer) = &self.v8_parallel {
            return self
                .alloc_offset
                .load(Ordering::Acquire)
                .max(writer.admitted_length());
        }
        self.parallel_runtime.as_ref().map_or_else(
            || self.alloc_offset.load(Ordering::Acquire),
            |runtime| runtime.logical_length(),
        )
    }

    pub(crate) fn max_lane_logical_length(&self) -> u64 {
        if let Some(multi) = &self.v8_multi_lane {
            return multi.max_lane_admitted_length();
        }
        self.logical_length()
    }

    #[cfg(test)]
    pub(crate) fn set_file_size_limit_for_test(&self, limit: u64) -> Result<()> {
        self.parallel_runtime
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("file size limit applies only to parallel WALs"))?
            .set_file_size_limit(limit)
    }

    #[allow(dead_code)]
    pub(crate) fn batch_count(&self) -> u64 {
        if let Some(multi) = &self.v8_multi_lane {
            return multi.total_admitted_ticket_count();
        }
        self.parallel_runtime.as_ref().map_or_else(
            || self.next_ticket.load(Ordering::Acquire),
            |runtime| runtime.batch_count(),
        )
    }

    pub(crate) fn is_retryable_full_error(error: &anyhow::Error) -> bool {
        error.downcast_ref::<parallel_runtime::WalFull>().is_some()
    }

    pub(crate) fn v7_capacity_failure(error: &anyhow::Error) -> Option<WalV7CapacityFailure> {
        if let Some(error) = error.downcast_ref::<v8::leader::WalV8LeaderCapacityError>() {
            return match error {
                v8::leader::WalV8LeaderCapacityError::RotationRequired => {
                    Some(WalV7CapacityFailure::SegmentRotation)
                }
                v8::leader::WalV8LeaderCapacityError::BatchTooLarge => {
                    Some(WalV7CapacityFailure::BatchTooLarge)
                }
                v8::leader::WalV8LeaderCapacityError::GroupExceedsAdmissionWindow => None,
            };
        }
        if let Some(error) = error.downcast_ref::<v7::leader::WalV7LeaderCapacityError>() {
            return Some(match error {
                v7::leader::WalV7LeaderCapacityError::RotationRequired => {
                    WalV7CapacityFailure::SegmentRotation
                }
                v7::leader::WalV7LeaderCapacityError::BatchTooLarge => {
                    WalV7CapacityFailure::BatchTooLarge
                }
            });
        }

        let error = error.downcast_ref::<v7::admission::WalV7ReservationError>()?;

        Some(match error {
            v7::admission::WalV7ReservationError::LogicalWalLimit
            | v7::admission::WalV7ReservationError::SourceSpoolLimit { .. }
            | v7::admission::WalV7ReservationError::RecoveryWorkspaceLimit
            | v7::admission::WalV7ReservationError::BufferMemoryLimit
            | v7::admission::WalV7ReservationError::SealIndexLimit => {
                WalV7CapacityFailure::SharedResourcePressure
            }
            _ => return None,
        })
    }

    pub(crate) fn is_v7_capacity_retry_error(error: &anyhow::Error) -> bool {
        Self::v7_capacity_failure(error) == Some(WalV7CapacityFailure::SegmentRotation)
    }

    pub(crate) fn v7_source_spool_wait_generation(error: &anyhow::Error) -> Option<u64> {
        match error.downcast_ref::<v7::admission::WalV7ReservationError>()? {
            v7::admission::WalV7ReservationError::SourceSpoolLimit { generation } => {
                Some(*generation)
            }
            _ => None,
        }
    }

    pub(crate) fn set_write_profile(
        &self,
        profile: Arc<crate::mem_table::WriteProfile>,
    ) -> Result<()> {
        #[cfg(feature = "bench")]
        if self
            .v8_parallel
            .as_ref()
            .is_some_and(|writer| writer.progress_ring_enabled())
        {
            profile.validate_v8_progress_ring_compatibility()?;
        }
        #[cfg(feature = "bench")]
        if let Some(multi) = &self.v8_multi_lane {
            for lane_id in 0..multi.lane_count() {
                if multi.lane(lane_id)?.progress_ring_enabled() {
                    profile.validate_v8_progress_ring_compatibility()?;
                    break;
                }
            }
        }

        if let Some(runtime) = &self.parallel_runtime {
            runtime.set_write_profile(Arc::clone(&profile));
        }
        #[cfg(feature = "bench")]
        if let Some(writer) = &self.v7_leader {
            writer.lock().set_write_profile(Arc::clone(&profile));
        }
        #[cfg(feature = "bench")]
        if let Some(writer) = &self.v8_leader {
            writer.lock().set_write_profile(Arc::clone(&profile));
        }

        #[cfg(feature = "bench")]
        if let Some(writer) = &self.v8_parallel {
            writer.set_write_profile(Arc::clone(&profile))?;
        }

        #[cfg(feature = "bench")]
        if let Some(multi) = &self.v8_multi_lane {
            for lane_id in 0..multi.lane_count() {
                multi
                    .lane(lane_id)?
                    .set_write_profile(Arc::clone(&profile))?;
            }
        }

        Ok(())
    }

    #[cfg(feature = "bench")]
    pub(crate) fn benchmark_io_diagnostics(&self) -> Option<WalIoDiagnostics> {
        self.v8_leader
            .as_ref()
            .map(|writer| writer.lock().io_diagnostics())
            .or_else(|| {
                self.v8_parallel
                    .as_ref()
                    .map(|writer| writer.io_diagnostics())
            })
    }

    #[cfg(feature = "bench")]
    pub(crate) fn benchmark_placement_gate_diagnostics(
        &self,
    ) -> Option<WalV8PlacementGateDiagnostics> {
        if let Some(multi) = &self.v8_multi_lane {
            return Some(multi.placement_gate_diagnostics());
        }
        self.v8_parallel
            .as_ref()
            .map(|writer| writer.placement_gate_diagnostics())
    }

    #[cfg(feature = "bench")]
    #[doc(hidden)]
    pub(crate) fn benchmark_adaptive_solo_state(&self) -> Option<(bool, bool)> {
        self.v8_parallel.as_ref()?.benchmark_adaptive_solo_state()
    }

    #[cfg(feature = "bench")]
    #[doc(hidden)]
    pub(crate) fn adaptive_diagnostics(&self) -> Option<serde_json::Value> {
        self.v8_parallel.as_ref()?.adaptive_diagnostics()
    }

    #[cfg(feature = "bench")]
    pub(crate) fn v8_segment_incarnation(&self) -> Option<[u8; 16]> {
        self.v8_parallel
            .as_ref()
            .map(|writer| writer.segment_incarnation())
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_wal_v8_durability_cycle_trace_enabled(&self, enabled: bool) -> Result<()> {
        if let Some(writer) = &self.v8_parallel {
            writer.set_wal_v8_durability_cycle_trace_enabled(enabled)?;
        }
        Ok(())
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_wal_sync_diagnostics_enabled(
        &self,
        profile: &crate::mem_table::WriteProfile,
        enabled: bool,
    ) -> Result<()> {
        if let Some(runtime) = &self.parallel_runtime {
            runtime.set_wal_sync_diagnostics_enabled(profile, enabled)
        } else if let Some(writer) = &self.v8_parallel {
            writer.set_wal_sync_diagnostics_enabled(profile, enabled)
        } else if let Some(writer) = &self.v8_leader {
            writer
                .lock()
                .set_wal_sync_diagnostics_enabled(profile, enabled)
        } else {
            profile.set_wal_sync_diagnostics_enabled(enabled);
            Ok(())
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_wal_hol_diagnostics_enabled(
        &self,
        profile: &crate::mem_table::WriteProfile,
        enabled: bool,
    ) -> Result<()> {
        if let Some(writer) = &self.v8_parallel {
            writer.set_wal_hol_diagnostics_enabled(profile, enabled)
        } else {
            profile.set_wal_hol_diagnostics_enabled(enabled);

            Ok(())
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn v8_progress_ring_enabled(&self) -> bool {
        self.v8_parallel
            .as_ref()
            .is_some_and(|writer| writer.progress_ring_enabled())
    }

    #[cfg(test)]
    pub(crate) fn uses_v8_cursor_direct_completion(&self) -> bool {
        self.v8_parallel
            .as_ref()
            .is_some_and(|writer| writer.uses_cursor_direct_completion())
    }

    pub(crate) fn supports_v8_native_async_point_put(&self) -> bool {
        if let Some(multi) = &self.v8_multi_lane {
            return multi
                .lanes()
                .all(|(_, owner)| owner.supports_native_async_point_put());
        }
        self.v8_parallel
            .as_ref()
            .is_some_and(|writer| writer.supports_native_async_point_put())
    }

    pub(crate) fn acquire_v8_async_resource_credit(
        &self,
        reserved_bytes: u64,
    ) -> Option<v8::parallel::WalV8AsyncResourceCreditFuture> {
        self.v8_parallel
            .as_ref()
            .filter(|writer| writer.supports_native_async_point_put())
            .map(|writer| writer.acquire_async_resource_credit(reserved_bytes))
    }

    pub(crate) fn acquire_v8_resource_credit_blocking(
        &self,
        reserved_bytes: u64,
    ) -> Result<Option<v8::parallel::WalV8AsyncResourceCredit>> {
        if !self.is_v8() {
            return Ok(None);
        }
        let Some(writer) = self.v8_parallel.as_ref() else {
            return Ok(None);
        };
        writer
            .acquire_resource_credit_blocking(reserved_bytes)
            .map(Some)
    }

    pub(crate) fn v8_worker_durability_enabled(&self) -> bool {
        self.v8_parallel
            .as_ref()
            .is_some_and(|writer| writer.worker_durability_enabled())
    }

    #[cfg(test)]
    pub(crate) fn v8_worker_writev_and_drain_cap_for_test(&self) -> Option<(usize, Option<usize>)> {
        self.v8_parallel
            .as_ref()
            .map(|writer| writer.worker_writev_and_drain_cap_for_test())
    }

    #[cfg(test)]
    pub(crate) fn set_v8_before_driver_sync_for_test(&self, hook: Box<dyn FnOnce() + Send>) {
        if let Some(writer) = &self.v8_parallel {
            writer.set_before_driver_sync_for_test(hook);
        }
    }

    #[cfg(test)]
    pub(crate) fn v8_registered_async_durability_waiters_for_test(&self) -> usize {
        self.v8_parallel.as_ref().map_or(0, |writer| {
            writer.registered_async_durability_waiters_for_test()
        })
    }

    pub(crate) fn pitr_rotation_needed(&self) -> bool {
        self.pitr_rotation_needed.load(Ordering::Acquire)
    }

    pub(crate) fn finalize_pitr_seal(&self) -> Result<(crate::pitr::seal::V5Seal, Vec<u8>)> {
        // Serialized against a group's seal append: the append holds this lock
        // for the duration of hashing, so taking it here waits that out.
        let _append_guard = self.pitr_seal_append.lock();

        self.pitr_seal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("WAL has no PITR seal accumulator"))?
            .lock()
            .seal()
    }

    pub(crate) fn configure_pitr_limits(
        &self,
        max_segment_bytes: u64,
        max_unarchived_bytes: u64,
    ) -> Result<()> {
        anyhow::ensure!(
            self.is_v5() && max_segment_bytes >= 4096 && max_unarchived_bytes >= max_segment_bytes,
            "invalid PITR WAL admission limits"
        );
        self.pitr_max_segment_bytes
            .store(max_segment_bytes, Ordering::Release);
        self.pitr_max_unarchived_bytes
            .store(max_unarchived_bytes, Ordering::Release);
        let mut reserved = self.pitr_reserved_end.lock();
        *reserved = (*reserved).max(self.alloc_offset.load(Ordering::Acquire));
        self.pitr_segment_start.store(*reserved, Ordering::Release);
        self.pitr_rotation_needed
            .store(*reserved >= max_segment_bytes, Ordering::Release);

        Ok(())
    }

    #[allow(dead_code)]
    /// Append a PITR batch through its format-specific writer. V5/V6 enqueue
    /// for the Leader barrier; V7/V8 use their DATA/FRONTIER durability protocol.
    ///
    /// `profile` receives the same phase counters the v4 path records, on the
    /// same fields: on the V5/V6 path they time the legacy encoder, batch-budget
    /// checks and enqueue. V7/V8 dispatch before those legacy counters.
    pub(crate) fn put_v5_batch(
        &self,
        batch: &crate::pitr::WalBatch,
        limits: crate::pitr::WalV5Limits,
        profile: Option<&crate::mem_table::WriteProfile>,
    ) -> Result<u64> {
        if self.is_v8() {
            return self.put_v8_leader_batch(batch, limits);
        }
        if self.format_version == WAL_FORMAT_VERSION_V7 {
            return self
                .put_v7_leader_batch(batch, limits)
                .map(|(ticket, _)| ticket);
        }

        anyhow::ensure!(
            crate::pitr::is_v5_family(self.format_version),
            "v5 WAL append selected for format {}",
            self.format_version
        );
        anyhow::ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        #[cfg(not(feature = "bench"))]
        let _ = profile;
        #[cfg(feature = "bench")]
        let encode_start = Instant::now();
        // Size the batch, then encode it straight into the buffer the ring will
        // read: the encoded form used to be built in a Vec and copied here, which
        // is a 4 KiB pass and three allocations per put that the wire format does
        // not need.
        let canonical = crate::pitr::canonical_batch(batch, limits)?;
        let encoded_len = crate::pitr::v5_batch_encoded_len(&canonical, limits)?;
        #[cfg(feature = "bench")]
        if let Some(profile) = profile {
            profile.record_wal_encode_ns(encode_start.elapsed().as_nanos() as u64);
        }
        anyhow::ensure!(
            encoded_len as u64 <= MAX_WAL_FILE_SIZE,
            "v5 batch exceeds maximum WAL file size"
        );
        #[cfg(feature = "bench")]
        let prepare_start = Instant::now();
        let mut buf = match self.direct_buf_pool.pop() {
            Some(buf) if buf.cap() >= encoded_len => buf,
            Some(buf) => {
                let _ = self.direct_buf_pool.push(buf);
                DirectBuf::new(encoded_len)
            }
            None => DirectBuf::new(encoded_len),
        };
        buf.clear();
        let written =
            match crate::pitr::encode_v5_batch_into(&canonical, limits, buf.as_mut_slice()) {
                Ok(written) => written,
                // Return the buffer before propagating: encoding here cannot fail for
                // an input `v5_batch_encoded_len` accepted a moment ago, but a buffer
                // dropped on this path would be a permanent loss from the pool, which
                // the contract at the pool's definition explicitly rules out.
                Err(error) => {
                    let _ = self.direct_buf_pool.push(buf);
                    return Err(error);
                }
            };
        debug_assert_eq!(written, encoded_len);
        buf.set_len(written);
        // The ring writes `align_up(buf.len())` bytes and the seal hashes
        // `[0, buf.len())`, so this length is what decides how much of a pooled
        // buffer can reach the disk - and everything past what the encoder wrote
        // is a previous batch's bytes. Pinning it here means a future change to
        // this line fails in debug builds rather than exposing that tail.
        debug_assert_eq!(buf.len(), encoded_len);
        let aligned_len = written as u64;
        #[cfg(feature = "bench")]
        if let Some(profile) = profile {
            profile.record_wal_prepare_ns(prepare_start.elapsed().as_nanos() as u64);
        }
        // The segment and unarchived budgets are checked like the v4 path's
        // input validation, so they are timed as validation here.
        #[cfg(feature = "bench")]
        let validate_start = Instant::now();
        let mut reserved = self.pitr_reserved_end.lock();
        let next = reserved
            .checked_add(aligned_len)
            .ok_or_else(|| anyhow::anyhow!("PITR logical WAL reservation overflow"))?;
        let max_segment_bytes = self.pitr_max_segment_bytes.load(Ordering::Acquire);
        if next > max_segment_bytes {
            // A segment must always accept its first batch: the padded v5 header
            // alone can already fill a small segment budget. The engine rotates
            // after that batch so later batches land in a fresh segment. A batch
            // that would not fit into a segment of its own is still rejected.
            let first_batch = *reserved <= self.pitr_segment_start.load(Ordering::Acquire)
                && aligned_len <= max_segment_bytes;
            self.pitr_rotation_needed.store(true, Ordering::Release);
            anyhow::ensure!(first_batch, "PITR batch would cross maximum segment bytes");
        }
        anyhow::ensure!(
            next <= self.pitr_max_unarchived_bytes.load(Ordering::Acquire),
            "PITR unarchived WAL limit exceeded"
        );
        #[cfg(feature = "bench")]
        if let Some(profile) = profile {
            profile.record_wal_validate_ns(validate_start.elapsed().as_nanos() as u64);
        }
        #[cfg(feature = "bench")]
        let enqueue_start = Instant::now();
        let mut pending = self.pending.lock();
        let ticket = self.next_ticket.fetch_add(1, Ordering::Release);
        *reserved = next;
        if next == max_segment_bytes {
            self.pitr_rotation_needed.store(true, Ordering::Release);
        }
        pending.push(TicketedBuf {
            ticket,
            buf,
            pitr_entry: Some(crate::pitr::seal::SealEntry {
                commit_ts: batch.commit_ts,
                recorded_at: batch.recorded_at,
            }),
        });

        #[cfg(feature = "bench")]
        if let Some(profile) = profile {
            profile.record_wal_enqueue_ns(enqueue_start.elapsed().as_nanos() as u64);
        }

        Ok(ticket)
    }

    /// Prepare owned v7 PITR entry bytes and charged buffers before entering
    /// the caller's timestamp sequencer and seal-index critical section.
    pub(crate) fn prepare_v7_parallel_batch(
        &self,
        batch: &crate::pitr::WalBatch,
        limits: crate::pitr::WalV5Limits,
    ) -> Result<WalV7PreparedBatch> {
        anyhow::ensure!(
            self.format_version == WAL_FORMAT_VERSION_V7,
            "v7 WAL preparation selected for format {}",
            self.format_version
        );
        anyhow::ensure!(
            self.v7_leader.is_none(),
            "v7 Leader WAL does not support prepared Parallel batches"
        );
        anyhow::ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );

        self.parallel_runtime
            .as_ref()
            .context("v7 WAL has no Parallel runtime")?
            .prepare_v7_batch(batch, limits)
    }

    /// Admit a prepared v7 PITR batch and return its first DATA frame offset
    /// for the seal index. Callers serialize this with their seal-index update.
    #[cfg(test)]
    pub(crate) fn put_v7_prepared_batch_with_index(
        &self,
        prepared: WalV7PreparedBatch,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
    ) -> Result<(u64, u64)> {
        let (ticket, offset, frame_job) =
            self.admit_v7_prepared_batch_with_index(prepared, commit_ts, recorded_at)?;
        if let Some(job) = frame_job
            && let Err(error) = job.finish()
        {
            self.poisoned.store(true, Ordering::Release);
            return Err(error);
        }

        Ok((ticket, offset))
    }

    pub(crate) fn admit_v7_prepared_batch_with_index(
        &self,
        prepared: WalV7PreparedBatch,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
    ) -> Result<(u64, u64, Option<WalV7FrameJob>)> {
        anyhow::ensure!(
            self.format_version == WAL_FORMAT_VERSION_V7,
            "v7 WAL append selected for format {}",
            self.format_version
        );
        anyhow::ensure!(
            self.v7_leader.is_none(),
            "v7 Leader WAL does not support prepared Parallel batches"
        );
        anyhow::ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        let runtime = self
            .parallel_runtime
            .as_ref()
            .context("v7 WAL has no Parallel runtime")?;
        let previous_ticket = self.next_ticket.load(Ordering::Acquire);

        match runtime.put_v7_prepared_batch(prepared, commit_ts, recorded_at) {
            Ok((ticket, first_data_offset, frame_job)) => {
                if ticket != previous_ticket {
                    self.poisoned.store(true, Ordering::Release);
                    anyhow::bail!("v7 Parallel ticket disagrees with the WAL admission cursor");
                }
                let ticket_end = ticket
                    .checked_add(1)
                    .context("v7 Parallel ticket end overflows")?;
                self.next_ticket.store(ticket_end, Ordering::Release);
                let append_offset = runtime.logical_length();
                self.alloc_offset
                    .fetch_max(append_offset, Ordering::Release);
                self.preallocated_size
                    .fetch_max(append_offset, Ordering::Release);
                Ok((ticket, first_data_offset, frame_job))
            }
            Err(error) => {
                if runtime.is_poisoned() {
                    self.poisoned.store(true, Ordering::Release);
                }
                Err(error)
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn put_v7_batch_with_index(
        &self,
        batch: &crate::pitr::WalBatch,
        limits: crate::pitr::WalV5Limits,
    ) -> Result<(u64, u64)> {
        let (ticket, offset, frame_job) = self.admit_v7_batch_with_index(batch, limits)?;
        if let Some(job) = frame_job
            && let Err(error) = job.finish()
        {
            self.poisoned.store(true, Ordering::Release);
            return Err(error);
        }

        Ok((ticket, offset))
    }

    pub(crate) fn admit_v7_batch_with_index(
        &self,
        batch: &crate::pitr::WalBatch,
        limits: crate::pitr::WalV5Limits,
    ) -> Result<(u64, u64, Option<WalV7FrameJob>)> {
        anyhow::ensure!(
            self.format_version == WAL_FORMAT_VERSION_V7,
            "v7 WAL append selected for format {}",
            self.format_version
        );
        if self.v7_leader.is_some() {
            return self
                .put_v7_leader_batch(batch, limits)
                .map(|(ticket, offset)| (ticket, offset, None));
        }

        let runtime = self
            .parallel_runtime
            .as_ref()
            .context("v7 WAL has neither a Leader nor a Parallel writer")?;
        anyhow::ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        let previous_ticket = self.next_ticket.load(Ordering::Acquire);

        match runtime.put_v7_batch(batch, limits) {
            Ok((ticket, first_data_offset, frame_job)) => {
                if ticket != previous_ticket {
                    self.poisoned.store(true, Ordering::Release);
                    anyhow::bail!("v7 Parallel ticket disagrees with the WAL admission cursor");
                }
                let ticket_end = ticket
                    .checked_add(1)
                    .context("v7 Parallel ticket end overflows")?;
                self.next_ticket.store(ticket_end, Ordering::Release);
                let append_offset = runtime.logical_length();
                self.alloc_offset
                    .fetch_max(append_offset, Ordering::Release);
                self.preallocated_size
                    .fetch_max(append_offset, Ordering::Release);
                Ok((ticket, first_data_offset, frame_job))
            }
            Err(error) => {
                if runtime.is_poisoned() {
                    self.poisoned.store(true, Ordering::Release);
                }
                Err(error)
            }
        }
    }

    fn put_v7_leader_batch(
        &self,
        batch: &crate::pitr::WalBatch,
        limits: crate::pitr::WalV5Limits,
    ) -> Result<(u64, u64)> {
        anyhow::ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        let writer = self
            .v7_leader
            .as_ref()
            .context("v7 WAL has no serial Leader writer")?;
        let mut writer = writer.lock();
        anyhow::ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        let previous_ticket_end = self.next_ticket.load(Ordering::Acquire);

        match writer.append_batch(batch, limits) {
            Ok(commit) => {
                let ticket_end = commit
                    .ticket
                    .checked_add(1)
                    .context("v7 WAL ticket end overflows")?;
                let append_offset = commit
                    .frontier
                    .frame_offset
                    .checked_add(WAL_V7_FRAME_LEN as u64)
                    .context("v7 WAL append offset overflows")?;
                if commit.ticket != previous_ticket_end {
                    self.poisoned.store(true, Ordering::Release);
                    anyhow::bail!("v7 Leader ticket disagrees with the WAL completion cursor");
                }
                if let Err(error) = self.publish_v7_durable_cursor(ticket_end, append_offset) {
                    self.poisoned.store(true, Ordering::Release);
                    return Err(error);
                }
                Ok((commit.ticket, commit.first_data_offset))
            }
            Err(error) => {
                if writer.is_poisoned() {
                    self.poisoned.store(true, Ordering::Release);
                } else {
                    // An unpoisoned append error is pre-admission, so the
                    // writer's runtime cursor remains the next valid cursor.
                    // Mirror it before allowing another append.
                    match writer.runtime_seed() {
                        Ok(seed) => {
                            if let Err(publish_error) =
                                self.publish_v7_durable_cursor(seed.next_ticket, seed.append_offset)
                            {
                                self.poisoned.store(true, Ordering::Release);
                                return Err(error.context(format!(
                                    "also failed to publish the v7 WAL cursor: {publish_error:#}"
                                )));
                            }
                        }
                        Err(seed_error) => {
                            self.poisoned.store(true, Ordering::Release);
                            return Err(error.context(format!(
                                "also failed to inspect the v7 WAL cursor: {seed_error:#}"
                            )));
                        }
                    }
                }
                Err(error)
            }
        }
    }

    fn put_v8_leader_batch(
        &self,
        batch: &crate::pitr::WalBatch,
        limits: crate::pitr::WalV5Limits,
    ) -> Result<u64> {
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        if let Some(writer) = &self.v8_parallel {
            let prepared = writer.preflight_batch(batch, limits)?;
            return match writer.append_prepared_batch(prepared, batch.commit_ts, batch.recorded_at)
            {
                Ok((commit, _)) => self.publish_v8_parallel_commit(writer, commit.ticket),
                Err(error) => {
                    self.record_v8_parallel_error(writer, &error);
                    Err(error)
                }
            };
        }
        let writer = self
            .v8_leader
            .as_ref()
            .context("v8 WAL has no recovered Active writer")?;
        let mut writer = writer.lock();
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        let previous_ticket_end = self.next_ticket.load(Ordering::Acquire);

        match writer.append_batch(batch, limits) {
            Ok(commit) => self.publish_v8_leader_commit(previous_ticket_end, commit),
            Err(error) => {
                if writer.is_poisoned() {
                    self.poisoned.store(true, Ordering::Release);
                }
                if error.downcast_ref::<v8::leader::WalV8LeaderCapacityError>()
                    == Some(&v8::leader::WalV8LeaderCapacityError::RotationRequired)
                {
                    self.pitr_rotation_needed.store(true, Ordering::Release);
                }
                Err(error)
            }
        }
    }

    pub(crate) fn preflight_v8_leader_batch_with_write_class<'a>(
        &self,
        batch: &'a crate::pitr::WalBatch,
        limits: crate::pitr::WalV5Limits,
        write_class: v8::prepare::WalV8WriteClass,
    ) -> Result<v8::leader::WalV8PreparedBatch<'a>> {
        self.preflight_v8_leader_batch_with_write_class_and_credit(batch, limits, write_class, None)
    }

    pub(crate) fn preflight_v8_leader_point_put<'a>(
        &self,
        key: &'a [u8],
        value: &'a [u8],
        limits: crate::pitr::WalV5Limits,
    ) -> Result<v8::leader::WalV8PreparedBatch<'a>> {
        ensure!(
            self.is_v8(),
            "v8 point put preflight selected for format {}",
            self.format_version
        );
        self.v8_parallel
            .as_ref()
            .context("v8 point put preflight requires a Parallel v8 WAL")?
            .preflight_point_put(key, value, limits, None)
    }

    pub(crate) fn preflight_v8_leader_batch_with_write_class_and_credit<'a>(
        &self,
        batch: &'a crate::pitr::WalBatch,
        limits: crate::pitr::WalV5Limits,
        write_class: v8::prepare::WalV8WriteClass,
        credit: Option<&mut v8::parallel::WalV8AsyncResourceCredit>,
    ) -> Result<v8::leader::WalV8PreparedBatch<'a>> {
        ensure!(
            self.is_v8(),
            "v8 batch preflight selected for format {}",
            self.format_version
        );
        if let Some(writer) = &self.v8_parallel {
            return writer.preflight_batch_with_write_class_and_credit(
                batch,
                limits,
                write_class,
                credit,
            );
        }

        self.v8_leader
            .as_ref()
            .context("v8 WAL has no recovered Active writer")?
            .lock()
            .preflight_batch_with_write_class(batch, limits, write_class)
    }

    pub(crate) fn try_acquire_v8_execution_guard(
        &self,
        write_class: v8::prepare::WalV8WriteClass,
    ) -> Result<Option<v8::leader::WalV8ExecutionGuardAcquisition<'_>>> {
        let Some(writer) = &self.v8_parallel else {
            return Ok(None);
        };
        writer.try_acquire_execution_guard(write_class).map(Some)
    }

    #[allow(dead_code)]
    pub(crate) fn admit_v8_prepared_parallel_batch<'a>(
        &'a self,
        prepared: v8::leader::WalV8PreparedBatch<'a>,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
    ) -> Result<(u64, v8::leader::WalV8FrameJob<'a>)> {
        self.admit_v8_prepared_parallel_batch_inner(
            prepared,
            commit_ts,
            recorded_at,
            None,
            None,
            None,
        )
    }

    #[allow(dead_code)]
    pub(crate) fn admit_v8_prepared_parallel_batch_with_guard<'a>(
        &'a self,
        prepared: v8::leader::WalV8PreparedBatch<'a>,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
        guard: Option<&mut v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(u64, v8::leader::WalV8FrameJob<'a>)> {
        self.admit_v8_prepared_parallel_batch_inner(
            prepared,
            commit_ts,
            recorded_at,
            None,
            None,
            guard,
        )
    }

    pub(crate) fn prepare_native_point(
        &self,
        scratch: &mut v8::leader::WalV8PointAdmissionScratch<'_>,
    ) -> Result<Option<v8::leader::PointReclaim>> {
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        let writer = self
            .v8_parallel
            .as_ref()
            .context("v8 WAL has no Parallel writer")?;
        writer
            .prepare_native_point(scratch)
            .inspect_err(|e| self.record_v8_parallel_error(writer, e))
    }

    pub(crate) fn prepare_v8_point_admission_resources(
        &self,
        scratch: &mut v8::leader::WalV8PointAdmissionScratch<'_>,
    ) -> Result<()> {
        ensure!(
            self.is_v8(),
            "v8 batch admission selected for format {}",
            self.format_version
        );
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        let writer = self
            .v8_parallel
            .as_ref()
            .context("v8 WAL has no Parallel writer")?;
        if let Err(error) = writer.prepare_point_admission_resources(scratch) {
            self.record_v8_parallel_error(writer, &error);
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn prepare_v8_admission_resources(
        &self,
        prepared: &v8::leader::WalV8PreparedBatch<'_>,
    ) -> Result<v8::leader::WalV8AdmissionResources> {
        ensure!(
            self.is_v8(),
            "v8 batch admission selected for format {}",
            self.format_version
        );
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        let writer = self
            .v8_parallel
            .as_ref()
            .context("v8 WAL has no Parallel writer")?;
        match writer.prepare_admission_resources(prepared) {
            Ok(resources) => Ok(resources),
            Err(error) => {
                self.record_v8_parallel_error(writer, &error);
                Err(error)
            }
        }
    }

    pub(crate) fn admit_v8_prepared_parallel_batch_with_guard_credit_and_resources<'a>(
        &'a self,
        prepared: v8::leader::WalV8PreparedBatch<'a>,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
        async_credit: Option<&mut v8::parallel::WalV8AsyncResourceCredit>,
        prepared_resources: Option<v8::leader::WalV8AdmissionResources>,
        guard: Option<&mut v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(u64, v8::leader::WalV8FrameJob<'a>)> {
        self.admit_v8_prepared_parallel_batch_inner(
            prepared,
            commit_ts,
            recorded_at,
            async_credit,
            prepared_resources,
            guard,
        )
    }

    fn admit_v8_prepared_parallel_batch_inner<'a>(
        &'a self,
        prepared: v8::leader::WalV8PreparedBatch<'a>,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
        async_credit: Option<&mut v8::parallel::WalV8AsyncResourceCredit>,
        prepared_resources: Option<v8::leader::WalV8AdmissionResources>,
        guard: Option<&mut v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(u64, v8::leader::WalV8FrameJob<'a>)> {
        ensure!(
            self.is_v8(),
            "v8 batch admission selected for format {}",
            self.format_version
        );
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        let writer = self
            .v8_parallel
            .as_ref()
            .context("v8 WAL has no Parallel writer")?;
        let job_result = writer.admit_prepared_batch_with_guard_credit_and_resources(
            prepared,
            commit_ts,
            recorded_at,
            async_credit,
            prepared_resources,
            guard,
        );
        let job = match job_result {
            Ok(job) => job,
            Err(error) => {
                self.record_v8_parallel_error(writer, &error);
                return Err(error);
            }
        };
        self.finish_v8_parallel_admission(writer, job)
    }

    pub(crate) fn try_preallocate_v8_point_buffer(
        &self,
        scratch: &mut v8::leader::WalV8PointAdmissionScratch<'_>,
    ) -> bool {
        if let Some(writer) = &self.v8_parallel {
            return writer.try_preallocate_point_buffer(scratch);
        }

        false
    }

    #[cfg(test)]
    pub(crate) fn set_v8_point_buffer_preallocation_for_test(&self, enabled: bool) -> Result<()> {
        self.v8_parallel
            .as_ref()
            .context("v8 WAL has no Parallel writer")?
            .set_point_buffer_preallocation_for_test(enabled);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn v8_point_buffer_preallocation_enabled_for_test(&self) -> bool {
        self.v8_parallel
            .as_ref()
            .is_some_and(|writer| writer.point_buffer_preallocation_enabled_for_test())
    }

    #[cfg(test)]
    pub(crate) fn v8_point_buffer_preallocations_in_flight_for_test(&self) -> usize {
        self.v8_parallel.as_ref().map_or(0, |writer| {
            writer.point_buffer_preallocations_in_flight_for_test()
        })
    }

    #[cfg(test)]
    pub(crate) fn v8_point_buffer_preallocation_hits_for_test(&self) -> u64 {
        self.v8_parallel.as_ref().map_or(0, |writer| {
            writer.point_buffer_preallocation_hits_for_test()
        })
    }

    pub(crate) fn active_v8_data_backend(&self) -> Option<&'static str> {
        self.v8_parallel
            .as_ref()
            .map(|writer| writer.active_data_backend().as_str())
            .or_else(|| {
                self.v8_multi_lane
                    .as_ref()
                    .map(|multi| multi.active_data_backend().as_str())
            })
    }

    pub(crate) fn v8_max_inflight_tickets(&self) -> Option<usize> {
        self.v8_parallel
            .as_ref()
            .map(|writer| writer.max_inflight_tickets())
            .or_else(|| {
                self.v8_multi_lane
                    .as_ref()
                    .map(|multi| multi.max_inflight_tickets())
            })
    }

    pub(crate) fn active_v8_header_flags(&self) -> Option<u16> {
        self.v8_parallel
            .as_ref()
            .map(|writer| writer.header_flags())
            .or_else(|| {
                self.v8_multi_lane
                    .as_ref()
                    .map(|multi| multi.header_flags())
            })
    }

    #[cfg(test)]
    pub(crate) fn v8_parallel_remaining_inflight_tickets(&self) -> Option<usize> {
        self.v8_parallel
            .as_ref()
            .map(|writer| writer.remaining_inflight_tickets())
    }

    #[cfg(test)]
    pub(crate) fn v8_parallel_reserved_credit_tickets(&self) -> Option<usize> {
        self.v8_parallel
            .as_ref()
            .map(|writer| writer.reserved_credit_tickets())
    }

    #[cfg(test)]
    pub(crate) fn v8_parallel_async_credit_waiters_len_for_test(&self) -> Option<usize> {
        self.v8_parallel
            .as_ref()
            .map(|writer| writer.async_credit_waiters_len_for_test())
    }

    #[cfg(test)]
    pub(crate) fn v8_effective_config_for_test(&self) -> Option<v8::leader::WalV8EffectiveConfig> {
        self.v8_parallel
            .as_ref()
            .map(|writer| writer.effective_config())
            .or_else(|| {
                self.v8_multi_lane
                    .as_ref()
                    .map(|multi| multi.effective_config())
            })
    }

    #[cfg(test)]
    pub(crate) fn v8_durability_config_for_test(
        &self,
    ) -> Option<(
        bool,
        bool,
        v8::leader::WalV8WorkerDurabilityStateMode,
        v8::leader::WalV8WorkerCoalesceMode,
        v8::leader::WalV8WorkerCoordinatorRetryMode,
        u64,
    )> {
        self.v8_parallel
            .as_ref()
            .map(|writer| writer.durability_config_for_test())
    }

    #[cfg(test)]
    pub(crate) fn v8_adaptive_lifecycle_for_test(
        &self,
    ) -> Option<v8::leader::WalV8AdaptiveLifecycleKind> {
        self.v8_parallel
            .as_ref()
            .and_then(|writer| writer.adaptive_lifecycle_kind_for_test())
    }

    #[cfg(test)]
    pub(crate) fn try_demote_v8_parallel_to_solo_idle_for_test(&self) -> Result<bool> {
        self.v8_parallel.as_ref().map_or(Ok(false), |writer| {
            writer.try_demote_parallel_to_solo_idle()
        })
    }

    #[cfg(test)]
    pub(crate) fn v8_adaptive_parallel_generation_for_test(&self) -> Option<u64> {
        self.v8_parallel
            .as_ref()
            .and_then(|writer| writer.adaptive_parallel_generation_for_test())
    }

    #[allow(dead_code)]
    pub(crate) fn admit_v8_prepared_parallel_point_batch<'a>(
        &'a self,
        scratch: v8::leader::WalV8PointAdmissionScratch<'a>,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
    ) -> Result<(u64, v8::leader::WalV8FrameJob<'a>)> {
        self.admit_v8_prepared_parallel_point_batch_inner(scratch, commit_ts, recorded_at, None)
    }

    pub(crate) fn admit_v8_point_batch_assignments(
        &self,
        items: &mut [v8::parallel::WalV8PointBatchAdmissionItem<'_>],
    ) -> Result<
        Vec<
            Result<(
                v8::prepare::WalV8BatchAssignment,
                v8::parallel::WalV8ParallelAdmissionGuard,
            )>,
        >,
    > {
        ensure!(
            self.is_v8(),
            "v8 batch admission selected for format {}",
            self.format_version
        );
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        let writer = self
            .v8_parallel
            .as_ref()
            .context("v8 WAL has no Parallel writer")?;
        match writer.admit_point_batch_assignments(items) {
            Ok(outcomes) => {
                for outcome in &outcomes {
                    if let Err(error) = outcome {
                        self.record_v8_parallel_error(writer, error);
                    }
                }
                Ok(outcomes)
            }
            Err(error) => {
                self.record_v8_parallel_error(writer, &error);
                Err(error)
            }
        }
    }

    pub(crate) fn finish_v8_preassigned_point_batch<'a>(
        &'a self,
        scratch: v8::leader::WalV8PointAdmissionScratch<'a>,
        assignment: v8::prepare::WalV8BatchAssignment,
        admission_guard: v8::parallel::WalV8ParallelAdmissionGuard,
    ) -> Result<(u64, v8::leader::WalV8FrameJob<'a>)> {
        ensure!(
            self.is_v8(),
            "v8 batch admission selected for format {}",
            self.format_version
        );
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        let writer = self
            .v8_parallel
            .as_ref()
            .context("v8 WAL has no Parallel writer")?;
        let job = match writer.finish_preassigned_point_batch(scratch, assignment, admission_guard)
        {
            Ok(job) => job,
            Err(error) => {
                self.record_v8_parallel_error(writer, &error);
                return Err(error);
            }
        };
        self.finish_v8_parallel_admission(writer, job)
    }

    pub(crate) fn admit_v8_prepared_parallel_point_batch_with_guard<'a>(
        &'a self,
        scratch: v8::leader::WalV8PointAdmissionScratch<'a>,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
        guard: Option<&mut v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(u64, v8::leader::WalV8FrameJob<'a>)> {
        self.admit_v8_prepared_parallel_point_batch_inner(scratch, commit_ts, recorded_at, guard)
    }

    fn admit_v8_prepared_parallel_point_batch_inner<'a>(
        &'a self,
        scratch: v8::leader::WalV8PointAdmissionScratch<'a>,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
        guard: Option<&mut v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(u64, v8::leader::WalV8FrameJob<'a>)> {
        ensure!(
            self.is_v8(),
            "v8 batch admission selected for format {}",
            self.format_version
        );
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        let writer = self
            .v8_parallel
            .as_ref()
            .context("v8 WAL has no Parallel writer")?;
        let job_result =
            writer.admit_prepared_point_batch_with_guard(scratch, commit_ts, recorded_at, guard);
        let job = match job_result {
            Ok(job) => job,
            Err(error) => {
                self.record_v8_parallel_error(writer, &error);
                return Err(error);
            }
        };
        self.finish_v8_parallel_admission(writer, job)
    }

    fn finish_v8_parallel_admission<'a>(
        &self,
        writer: &v8::leader::WalV8ParallelWriter,
        job: v8::leader::WalV8FrameJob<'a>,
    ) -> Result<(u64, v8::leader::WalV8FrameJob<'a>)> {
        #[cfg(feature = "bench")]
        let wal_finish_timer = crate::mem_table::AdmissionSubstageTimer::start(
            crate::mem_table::AdmissionSubstage::WalFinishAdmission,
        );
        let assignment = job.assignment();
        self.next_ticket
            .fetch_max(writer.admitted_ticket_end(), Ordering::Release);
        if let Some(first_data_offset) = assignment.placed_first_data_offset() {
            let data_end = first_data_offset
                .checked_add(u64::try_from(job.frame_buffer_bytes())?)
                .context("v8 Parallel DATA allocation end overflows after admission")?;
            self.alloc_offset.fetch_max(data_end, Ordering::Release);
            self.preallocated_size
                .fetch_max(data_end, Ordering::Release);
        }
        // `pitr_reserved_end` is V5-only; V7/V8 track physical/logical bounds in
        // their own coordinators and resource ledgers.
        #[cfg(feature = "bench")]
        wal_finish_timer.finish();

        Ok((assignment.segment_ticket, job))
    }

    fn publish_v8_leader_commit(
        &self,
        previous_ticket_end: u64,
        commit: v8::leader::WalV8LeaderCommit,
    ) -> Result<u64> {
        let ticket_end = commit
            .ticket
            .checked_add(1)
            .context("v8 WAL ticket end overflows")?;
        let append_offset = commit
            .frontier_offset
            .checked_add(u64::try_from(v8::codec::WAL_V8_FRAME_LEN)?)
            .context("v8 WAL append offset overflows")?;
        if commit.ticket != previous_ticket_end {
            self.poisoned.store(true, Ordering::Release);
            anyhow::bail!("v8 Leader ticket disagrees with the WAL completion cursor");
        }

        self.alloc_offset.store(append_offset, Ordering::Release);
        self.preallocated_size
            .store(append_offset, Ordering::Release);
        *self.pitr_reserved_end.lock() = append_offset;
        self.completion_state
            .durable_ticket
            .store(ticket_end, Ordering::Release);
        self.next_ticket.store(ticket_end, Ordering::Release);

        Ok(commit.ticket)
    }

    fn publish_v8_parallel_commit(
        &self,
        writer: &v8::leader::WalV8ParallelWriter,
        ticket: u64,
    ) -> Result<u64> {
        let result = (|| {
            let durable_ticket_end = self.refresh_v8_parallel_cursor(writer);
            ensure!(
                ticket < durable_ticket_end,
                "v8 Parallel append returned before its ticket became durable"
            );

            Ok(ticket)
        })();
        if result.is_err() {
            self.poisoned.store(true, Ordering::Release);
        }

        result
    }

    fn refresh_v8_parallel_cursor(&self, writer: &v8::leader::WalV8ParallelWriter) -> u64 {
        // The coordinator publishes this cursor only after the covering sync.
        // A completed caller must not join a later physical FRONTIER cycle
        // merely to rebuild an ActiveBoundary and read the completed image end.
        let (ticket_end, append_offset, admitted_ticket_end) = writer.published_cursor();
        self.alloc_offset
            .fetch_max(append_offset, Ordering::Release);
        self.preallocated_size
            .fetch_max(append_offset, Ordering::Release);
        self.completion_state
            .durable_ticket
            .fetch_max(ticket_end, Ordering::Release);
        self.next_ticket
            .fetch_max(admitted_ticket_end, Ordering::Release);

        ticket_end
    }

    fn record_v8_parallel_error(
        &self,
        writer: &v8::leader::WalV8ParallelWriter,
        error: &anyhow::Error,
    ) {
        if writer.is_poisoned() {
            self.poisoned.store(true, Ordering::Release);
        }

        if error.downcast_ref::<v8::leader::WalV8LeaderCapacityError>()
            == Some(&v8::leader::WalV8LeaderCapacityError::RotationRequired)
        {
            self.pitr_rotation_needed.store(true, Ordering::Release);
        }
    }

    fn publish_v7_durable_cursor(&self, ticket_end: u64, append_offset: u64) -> Result<()> {
        let previous_ticket_end = self.next_ticket.load(Ordering::Acquire);
        let previous_append_offset = self.alloc_offset.load(Ordering::Acquire);
        anyhow::ensure!(
            ticket_end == previous_ticket_end
                || previous_ticket_end.checked_add(1) == Some(ticket_end),
            "v7 Leader completion cursor skipped a ticket"
        );
        anyhow::ensure!(
            append_offset >= previous_append_offset
                && append_offset.is_multiple_of(WAL_V7_FRAME_LEN as u64),
            "v7 Leader append cursor moved backwards or is unaligned"
        );
        anyhow::ensure!(
            (ticket_end == previous_ticket_end) == (append_offset == previous_append_offset),
            "v7 Leader ticket and append cursors advanced inconsistently"
        );

        self.alloc_offset.store(append_offset, Ordering::Release);
        self.preallocated_size
            .store(append_offset, Ordering::Release);
        *self.pitr_reserved_end.lock() = append_offset;
        // A concurrent sync that observes the new ticket count must also see
        // that ticket as durable, so publish the watermark first.
        self.completion_state
            .durable_ticket
            .store(ticket_end, Ordering::Release);
        self.next_ticket.store(ticket_end, Ordering::Release);

        Ok(())
    }

    fn wait_for_v7_leader(
        &self,
        writer: &Mutex<WalV7LeaderWriter>,
        ticket: Option<u64>,
    ) -> Result<()> {
        // Appends hold this admission gate through DATA/FRONTIER sync and
        // cursor publication. Whole-WAL barriers must wait for that work even
        // though next_ticket still describes the previous durable prefix.
        let writer = writer.lock();
        let durable_ticket = self.completion_state.durable_ticket.load(Ordering::Acquire);
        if ticket.is_some_and(|ticket| ticket < durable_ticket) {
            // Recheck under the gate: a ticket can become durable while this
            // caller waits, and a subsequent failure cannot retract it.
            return Ok(());
        }
        if writer.is_poisoned() {
            // An unwind bypasses the append error arm. parking_lot does not
            // poison its mutex, so inspect the writer's persistent poison too.
            self.poisoned.store(true, Ordering::Release);
        }
        anyhow::ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        if let Some(ticket) = ticket {
            anyhow::bail!(
                "submit_and_commit called with unassigned ticket {ticket} (next_ticket={durable_ticket})"
            );
        }

        Ok(())
    }

    fn wait_for_v8_leader(
        &self,
        writer: &Mutex<v8::leader::WalV8LeaderWriter>,
        ticket: Option<u64>,
    ) -> Result<()> {
        // V8 Leader appends return only after their embedded FRONTIER and WAL
        // sync are durable. This mutex makes a whole-WAL barrier wait for an
        // append whose caller has not yet published its ticket.
        let writer = writer.lock();
        let durable_ticket = self.completion_state.durable_ticket.load(Ordering::Acquire);
        if ticket.is_some_and(|ticket| ticket < durable_ticket) {
            return Ok(());
        }
        if writer.is_poisoned() {
            self.poisoned.store(true, Ordering::Release);
        }
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "WAL is poisoned due to a previous I/O error"
        );
        if let Some(ticket) = ticket {
            anyhow::bail!(
                "submit_and_commit called with unassigned ticket {ticket} (next_ticket={durable_ticket})"
            );
        }

        Ok(())
    }

    fn wait_for_v8_parallel(
        &self,
        writer: &v8::leader::WalV8ParallelWriter,
        ticket: Option<u64>,
    ) -> Result<()> {
        self.wait_for_v8_parallel_with_guard(writer, ticket, None)
    }

    fn wait_for_v8_parallel_with_guard(
        &self,
        writer: &v8::leader::WalV8ParallelWriter,
        ticket: Option<u64>,
        guard: Option<&v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<()> {
        let mut validated_ctx = match (ticket, guard) {
            (Some(ticket), Some(guard)) => {
                Some(writer.validate_guard_for_durability(ticket, guard)?)
            }
            _ => None,
        };
        let waited = match wait_for_v8_parallel_if_needed(
            &self.completion_state.durable_ticket,
            &self.poisoned,
            ticket,
            || match (ticket, validated_ctx.take()) {
                (Some(_), Some(ctx)) => ctx.wait(),
                (Some(ticket), None) => writer.wait_durable(ticket),
                (None, _) => writer.sync(),
            },
        ) {
            Ok(waited) => waited,
            Err(error) => {
                self.record_v8_parallel_error(writer, &error);
                return Err(error);
            }
        };
        if waited {
            self.refresh_v8_parallel_cursor(writer);
        }

        Ok(())
    }

    /// Parse an MVCC-format WAL file, delegating each recovered entry to the
    /// given handler. Returns the file (positioned for append) and max_ts.
    fn recover_mvcc<H: RecoveryHandler>(
        f: File,
        mut data: Bytes,
        is_v3: bool,
        wal_version: u16,
        file_len: u64,
        handler: &mut H,
    ) -> Result<(File, u64)> {
        let descriptor = WalFormatDescriptor::reader(wal_version)?;
        if descriptor.is_v5_family() {
            return Self::recover_v5(f, data, file_len, handler);
        }
        anyhow::ensure!(
            !matches!(descriptor.framing, WalFraming::EmbeddedFrontier),
            "WAL v7/v8 recovery requires the dedicated manifest-bound frontier reader"
        );
        let data_len = data.len();
        let mut max_ts: u64 = 0;
        let is_v4 = descriptor.is_v4();
        let batch_hdr_size = Self::wal_batch_header_size(is_v4);

        while data.remaining() >= batch_hdr_size {
            let before_batch = data.clone();
            let commit_ts = data.get_u64();
            let entry_count = data.get_u32() as usize;
            let data_crc32 = data.get_u32();
            // v4: read data_len for alignment-gap skipping.
            let data_len_field = if is_v4 { data.get_u32() as usize } else { 0 };
            handler.reset_range_ordinals();

            if Self::is_zero_v4_batch(is_v4, commit_ts, entry_count, data_crc32, data_len_field) {
                data = before_batch;
                break;
            }

            let entries_start = data.remaining();
            let Some(expected_size) =
                Self::validate_mvcc_batch_entries(&data, entry_count, entries_start, is_v3)
            else {
                data = before_batch;
                break;
            };

            // Validate CRC32 over the entry data.
            let entry_data = &data[..expected_size];
            let computed_crc = crc32fast::hash(entry_data);
            if computed_crc != data_crc32 {
                data = before_batch;
                break;
            }

            // v4: validate data_len matches the actual parsed entry size.
            // The data_len field is not covered by CRC, so a bit-flip could
            // cause recovery to skip incorrectly. Catch the mismatch here.
            if is_v4 && data_len_field != expected_size {
                data = before_batch;
                break;
            }

            Self::replay_mvcc_batch_entries(
                &mut data,
                expected_size,
                entry_count,
                is_v3,
                commit_ts,
                handler,
            )?;
            if commit_ts > max_ts {
                max_ts = commit_ts;
            }

            Self::skip_v4_batch_alignment_gap(
                &mut data,
                is_v4,
                batch_hdr_size,
                data_len_field,
                expected_size,
            );
        }

        Self::truncate_recovered_wal_file(&f, is_v4, data_len, data.remaining(), file_len)?;

        Ok((f, max_ts))
    }

    fn recover_v5<H: RecoveryHandler>(
        f: File,
        data: Bytes,
        file_len: u64,
        handler: &mut H,
    ) -> Result<(File, u64)> {
        let bytes = data.as_ref();
        let (offset, max_ts) = Self::scan_recoverable_v5_batches(bytes, |decoded| {
            handler.observe_recorded_at(decoded.batch.recorded_at);
            handler.reset_range_ordinals();
            for entry in decoded.batch.entries {
                match entry {
                    crate::pitr::WalEntry::Put { key, value } => {
                        let key = crate::key::encode_internal_key(&key, decoded.batch.commit_ts);
                        handler.handle_put(Bytes::from(key), Bytes::from(value))?
                    }
                    crate::pitr::WalEntry::PointDelete { key } => {
                        let key = crate::key::encode_internal_key(&key, decoded.batch.commit_ts);
                        handler.handle_point_tombstone(Bytes::from(key))?
                    }
                    crate::pitr::WalEntry::RangeDelete { start, end } => handler
                        .handle_range_tombstone(
                            Bytes::from(start),
                            Bytes::from(end),
                            decoded.batch.commit_ts,
                        )?,
                }
            }

            Ok(())
        })?;
        let valid_file_len = crate::pitr::WAL_V5_HEADER_LEN + offset;

        if valid_file_len < file_len as usize {
            f.set_len(valid_file_len as u64)?;
            f.sync_all()?;
        }

        Ok((f, max_ts))
    }

    /// Recover and durably truncate a v5-family WAL file, returning its logical
    /// length. This is used when lifecycle recovery needs the active WAL length
    /// but the storage open did not attach that WAL to a memtable.
    pub(crate) fn recover_v5_file_logical_length(
        path: impl AsRef<Path>,
        expected_segment_id: crate::pitr::SegmentId,
        expected_timeline_id: crate::pitr::TimelineId,
        expected_archive_epoch_id: crate::pitr::ArchiveEpochId,
        expected_predecessor: crate::pitr::ChainAnchor,
    ) -> Result<u64> {
        let path = path.as_ref();
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .with_context(|| format!("failed to open PITR WAL {} for recovery", path.display()))?;
        let file_len = file.metadata()?.len();
        ensure!(
            file_len <= MAX_WAL_FILE_SIZE,
            "PITR WAL exceeds maximum file size"
        );
        ensure!(
            file_len >= crate::pitr::WAL_V5_HEADER_LEN as u64,
            "truncated PITR WAL header"
        );
        let mut bytes = Vec::with_capacity(usize::try_from(file_len)?);
        file.read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() as u64 == file_len,
            "PITR WAL length changed during recovery"
        );
        let header = crate::pitr::decode_v5_file_header(&bytes[..crate::pitr::WAL_V5_HEADER_LEN])?;
        Self::validate_v5_active_header(
            &header,
            expected_segment_id,
            expected_timeline_id,
            expected_archive_epoch_id,
            expected_predecessor,
        )?;

        let (valid_data_len, _) = Self::scan_recoverable_v5_batches(
            &bytes[crate::pitr::WAL_V5_HEADER_LEN..],
            |_| Ok(()),
        )?;
        let logical_length = crate::pitr::WAL_V5_HEADER_LEN
            .checked_add(valid_data_len)
            .context("PITR WAL logical length overflow")?;
        if logical_length < bytes.len() {
            file.set_len(logical_length as u64)?;
            file.sync_all()?;
        }

        Ok(logical_length as u64)
    }

    pub(crate) fn validate_v5_active_header(
        header: &crate::pitr::WalV5Header,
        expected_segment_id: crate::pitr::SegmentId,
        expected_timeline_id: crate::pitr::TimelineId,
        expected_archive_epoch_id: crate::pitr::ArchiveEpochId,
        expected_predecessor: crate::pitr::ChainAnchor,
    ) -> Result<()> {
        ensure!(
            header.segment_id == expected_segment_id
                && header.timeline_id == expected_timeline_id
                && header.archive_epoch_id == expected_archive_epoch_id,
            "active PITR WAL identity does not match persisted state"
        );
        ensure!(
            header.predecessor == expected_predecessor,
            "active PITR WAL predecessor does not match persisted state"
        );

        Ok(())
    }

    fn scan_recoverable_v5_batches(
        bytes: &[u8],
        mut recover_batch: impl FnMut(crate::pitr::DecodedBatch) -> Result<()>,
    ) -> Result<(usize, u64)> {
        let mut offset = 0;
        let mut max_ts = 0;
        while offset < bytes.len() {
            if bytes[offset..].iter().all(|byte| *byte == 0) {
                break;
            }
            let decoded = match crate::pitr::decode_v5_batch(
                bytes,
                offset,
                crate::pitr::LIVE_WAL_V5_LIMITS,
            ) {
                Ok(decoded) => decoded,
                Err(error)
                    if error
                        .downcast_ref::<crate::pitr::V5BatchDecodeError>()
                        .is_some() =>
                {
                    if Self::has_valid_v5_batch_after(bytes, offset) {
                        return Err(error);
                    }
                    break;
                }
                Err(error) => return Err(error),
            };
            max_ts = max_ts.max(decoded.batch.commit_ts);
            let logical_end = decoded.logical_end;
            recover_batch(decoded)?;
            offset = logical_end;
        }

        Ok((offset, max_ts))
    }

    fn has_valid_v5_batch_after(bytes: &[u8], offset: usize) -> bool {
        let mut candidate = match offset.checked_add(crate::pitr::WAL_V5_ALIGNMENT) {
            Some(candidate) => candidate,
            None => return false,
        };

        while candidate < bytes.len() {
            if bytes[candidate..].iter().all(|byte| *byte == 0) {
                return false;
            }
            if crate::pitr::decode_v5_batch(bytes, candidate, crate::pitr::LIVE_WAL_V5_LIMITS)
                .is_ok()
            {
                return true;
            }
            candidate = match candidate.checked_add(crate::pitr::WAL_V5_ALIGNMENT) {
                Some(candidate) => candidate,
                None => return false,
            };
        }

        false
    }

    fn wal_batch_header_size(is_v4: bool) -> usize {
        if is_v4 {
            V4_BATCH_HEADER_SIZE
        } else {
            BATCH_HEADER_SIZE
        }
    }

    fn is_zero_v4_batch(
        is_v4: bool,
        commit_ts: u64,
        entry_count: usize,
        data_crc32: u32,
        data_len_field: usize,
    ) -> bool {
        // Reject all-zero pages (preallocated but unwritten). Without this
        // check, fallocate'd zeros pass CRC(empty) and recovery treats the
        // page as a valid empty batch, advancing into unwritten space.
        is_v4 && commit_ts == 0 && entry_count == 0 && data_crc32 == 0 && data_len_field == 0
    }

    fn validate_mvcc_batch_entries(
        data: &Bytes,
        entry_count: usize,
        entries_start: usize,
        is_v3: bool,
    ) -> Option<usize> {
        let min_entry_size = if is_v3 { 3 } else { 4 };
        if entry_count > entries_start / min_entry_size {
            return None;
        }

        let mut expected_size = 0usize;

        for _ in 0..entry_count {
            expected_size = if is_v3 {
                Self::validate_v3_entry_size(data, entries_start, expected_size)?
            } else {
                Self::validate_v2_entry_size(data, entries_start, expected_size)?
            };

            if expected_size > entries_start {
                return None;
            }
        }

        Some(expected_size)
    }

    fn validate_v3_entry_size(
        data: &Bytes,
        entries_start: usize,
        expected_size: usize,
    ) -> Option<usize> {
        if entries_start.checked_sub(expected_size)? < 1 {
            return None;
        }

        let kind = data[expected_size];
        let after_kind = expected_size + 1;

        match kind {
            0 => Self::validate_put_entry_size(data, entries_start, after_kind),
            1 => Self::validate_point_tombstone_entry_size(data, entries_start, after_kind),
            2 => Self::validate_range_tombstone_entry_size(data, entries_start, after_kind),
            _ => None,
        }
    }

    fn validate_v2_entry_size(
        data: &Bytes,
        entries_start: usize,
        expected_size: usize,
    ) -> Option<usize> {
        Self::validate_put_entry_size(data, entries_start, expected_size)
    }

    fn validate_put_entry_size(data: &Bytes, entries_start: usize, pos: usize) -> Option<usize> {
        if entries_start.checked_sub(pos)? < 4 {
            return None;
        }
        let key_size = (&data[pos..pos + 2]).get_u16() as usize;
        if entries_start.checked_sub(pos)? < 4 + key_size {
            return None;
        }
        let val_size = (&data[pos + 2 + key_size..pos + 4 + key_size]).get_u16() as usize;

        if entries_start.checked_sub(pos)? < 4 + key_size + val_size {
            return None;
        }

        Some(pos + 4 + key_size + val_size)
    }

    fn validate_point_tombstone_entry_size(
        data: &Bytes,
        entries_start: usize,
        pos: usize,
    ) -> Option<usize> {
        if entries_start.checked_sub(pos)? < 2 {
            return None;
        }
        let key_size = (&data[pos..pos + 2]).get_u16() as usize;

        if entries_start.checked_sub(pos)? < 2 + key_size {
            return None;
        }

        Some(pos + 2 + key_size)
    }

    fn validate_range_tombstone_entry_size(
        data: &Bytes,
        entries_start: usize,
        pos: usize,
    ) -> Option<usize> {
        if entries_start.checked_sub(pos)? < 4 {
            return None;
        }
        let start_size = (&data[pos..pos + 2]).get_u16() as usize;
        if entries_start.checked_sub(pos)? < 4 + start_size {
            return None;
        }
        let end_size = (&data[pos + 2 + start_size..pos + 4 + start_size]).get_u16() as usize;

        if entries_start.checked_sub(pos)? < 4 + start_size + end_size {
            return None;
        }

        Some(pos + 4 + start_size + end_size)
    }

    fn replay_mvcc_batch_entries<H: RecoveryHandler>(
        data: &mut Bytes,
        expected_size: usize,
        entry_count: usize,
        is_v3: bool,
        commit_ts: u64,
        handler: &mut H,
    ) -> Result<()> {
        let mut entry_buf = data.split_to(expected_size);

        for _ in 0..entry_count {
            if is_v3 {
                Self::replay_v3_entry(&mut entry_buf, commit_ts, handler)?;
            } else {
                Self::replay_v2_entry(&mut entry_buf, handler)?;
            }
        }

        Ok(())
    }

    fn replay_v3_entry<H: RecoveryHandler>(
        entry_buf: &mut Bytes,
        commit_ts: u64,
        handler: &mut H,
    ) -> Result<()> {
        let kind = entry_buf.get_u8();

        match kind {
            0 => Self::replay_put_entry(entry_buf, handler),
            1 => Self::replay_point_tombstone_entry(entry_buf, handler),
            2 => Self::replay_range_tombstone_entry(entry_buf, commit_ts, handler),
            _ => anyhow::bail!("unknown WAL v3 entry kind: {}", kind),
        }
    }

    fn replay_v2_entry<H: RecoveryHandler>(entry_buf: &mut Bytes, handler: &mut H) -> Result<()> {
        Self::replay_put_entry(entry_buf, handler)
    }

    fn replay_put_entry<H: RecoveryHandler>(entry_buf: &mut Bytes, handler: &mut H) -> Result<()> {
        let key_size = entry_buf.get_u16() as usize;
        let key = entry_buf.split_to(key_size);
        let value_size = entry_buf.get_u16() as usize;
        let value = entry_buf.split_to(value_size);

        handler.handle_put(key, value)
    }

    fn replay_point_tombstone_entry<H: RecoveryHandler>(
        entry_buf: &mut Bytes,
        handler: &mut H,
    ) -> Result<()> {
        let key_size = entry_buf.get_u16() as usize;
        let key = entry_buf.split_to(key_size);

        handler.handle_point_tombstone(key)
    }

    fn replay_range_tombstone_entry<H: RecoveryHandler>(
        entry_buf: &mut Bytes,
        commit_ts: u64,
        handler: &mut H,
    ) -> Result<()> {
        let start_size = entry_buf.get_u16() as usize;
        let start = entry_buf.split_to(start_size);
        let end_size = entry_buf.get_u16() as usize;
        let end = entry_buf.split_to(end_size);

        handler.handle_range_tombstone(start, end, commit_ts)
    }

    fn skip_v4_batch_alignment_gap(
        data: &mut Bytes,
        is_v4: bool,
        batch_hdr_size: usize,
        data_len_field: usize,
        expected_size: usize,
    ) {
        if !is_v4 {
            return;
        }

        let total_batch_size = batch_hdr_size + data_len_field;
        let aligned_size = DirectBuf::align_up(total_batch_size);
        let consumed = expected_size + batch_hdr_size;

        if aligned_size > consumed {
            let skip = aligned_size - consumed;
            data.advance(data.remaining().min(skip));
        }
    }

    fn truncate_recovered_wal_file(
        f: &File,
        is_v4: bool,
        data_len: usize,
        remaining_data: usize,
        file_len: u64,
    ) -> Result<()> {
        let scan_start = if is_v4 {
            DirectBuf::align_up(WAL_HEADER_SIZE)
        } else {
            WAL_HEADER_SIZE
        };
        let valid_data = data_len - remaining_data;
        let valid_file = scan_start + valid_data;

        if (valid_file as u64) < file_len {
            f.set_len(valid_file as u64)?;
            f.sync_all()?;
        }

        Ok(())
    }

    /// Parse a legacy-format WAL file, delegating each recovered entry to the
    /// given handler. Returns the file (positioned for append) and max_ts.
    fn recover_legacy_with<H: RecoveryHandler>(
        f: File,
        mut data: Bytes,
        file_len: u64,
        handler: &mut H,
    ) -> Result<(File, u64)> {
        let data_len = data.len();
        let mut max_ts: u64 = 0;

        while data.has_remaining() {
            let before_entry = data.clone();
            if data.remaining() < 4 {
                data = before_entry;
                break;
            }
            let key_size = data.get_u16() as usize;
            // Reject key_size=0 — a v4 WAL with corrupted magic falls back to
            // legacy recovery, but its 4KB zero-padded header produces millions
            // of key_size=0 entries, causing OOM. Empty keys are invalid in
            // legacy WALs.
            if key_size == 0 {
                data = before_entry;
                break;
            }
            if data.remaining() < key_size + 2 {
                data = before_entry;
                break;
            }
            let key = data.split_to(key_size);

            if data.remaining() < 2 {
                data = before_entry;
                break;
            }
            let value_size = data.get_u16() as usize;
            if data.remaining() < value_size {
                data = before_entry;
                break;
            }
            let value = data.split_to(value_size);

            if let Some(ts) = crate::key::extract_ts(&key)
                && ts > max_ts
            {
                max_ts = ts;
            }
            handler.handle_put(key, value)?;
        }

        // Truncate file to the last valid byte.
        let valid_len = data_len - data.remaining();

        if (valid_len as u64) < file_len {
            f.set_len(valid_len as u64)?;
        }

        Ok((f, max_ts))
    }

    /// Open a WAL file, read its contents, and detect the format.
    /// Returns `(file, data, mvcc_format, is_v3, wal_version, file_len)`.
    fn open_and_detect(path: impl AsRef<Path>) -> Result<(File, Bytes, bool, bool, u16, u64)> {
        let mut f = File::options()
            .read(true)
            .append(true)
            .open(path.as_ref())
            .context("failed to recover from WAL")?;
        let file_len = f.metadata()?.len();
        anyhow::ensure!(
            file_len <= MAX_WAL_FILE_SIZE,
            "WAL file too large: {} bytes (max {})",
            file_len,
            MAX_WAL_FILE_SIZE
        );
        let mut buf = Vec::with_capacity(file_len as usize);
        f.read_to_end(&mut buf)?;

        let data = Bytes::from(buf);

        if data.len() >= 4
            && u32::from_be_bytes(data[..4].try_into().unwrap()) == WAL_MVCC_MAGIC
            && data.len() < WAL_HEADER_SIZE
        {
            anyhow::bail!("truncated MVCC WAL header");
        }

        // Detect MVCC format by checking magic number AND version field.
        let (mvcc_format, is_v3, wal_version) = if data.len() >= WAL_HEADER_SIZE {
            let magic = (&data[..4]).get_u32();
            let version = (&data[4..6]).get_u16();
            if magic == WAL_MVCC_MAGIC {
                let descriptor = WalFormatDescriptor::reader(version)?;
                // The version field alone selects the parser, and the parsers
                // disagree about where the header ends: a v5 segment read as v4
                // parses as garbage, and recovery then truncates the file to the
                // part it understood - on disk, and silently. Check the header the
                // version claims before anything downstream can act on it. A v5
                // header carries identity bytes and a CRC there; a v4 header is
                // zero past the version.
                //
                // This closes the case where the damaged version field reads 4. It
                // does not close the class: a v5 segment whose field reads 2 or 3
                // takes the v2/v3 path below, where a record stream legitimately
                // starts at `WAL_HEADER_SIZE` and the same silent truncation
                // applies. Widening it means telling a damaged v5 header apart from
                // a real v2/v3 WAL without trusting the version field, and the two
                // share their magic, so the version field is not enough to decide.
                if data.len() >= crate::pitr::WAL_V5_HEADER_LEN {
                    if descriptor.is_v5_family() {
                        crate::pitr::decode_v5_file_header(&data[..crate::pitr::WAL_V5_HEADER_LEN])
                            .context("WAL claims the v5 format but its header does not validate")?;
                    } else if descriptor.is_v4()
                        && data[WAL_HEADER_SIZE..crate::pitr::WAL_V5_HEADER_LEN]
                            .iter()
                            .any(|byte| *byte != 0)
                    {
                        anyhow::bail!(
                            "WAL claims the v4 format but is not zero past the version field, so \
                             it is not a v4 segment; refusing to recover it as one"
                        );
                    }
                }
                let is_v3 = matches!(
                    descriptor.framing,
                    WalFraming::MvccV3
                        | WalFraming::MvccV4
                        | WalFraming::PitrBatch
                        | WalFraming::EmbeddedFrontier
                );
                (true, is_v3, version)
            } else {
                (false, false, 0)
            }
        } else {
            (false, false, 0)
        };

        Ok((f, data, mvcc_format, is_v3, wal_version, file_len))
    }

    /// Recover a WAL file, replaying entries into the skiplist.
    /// Returns the WAL handle and the maximum `commit_ts` found in any complete batch.
    pub fn recover(
        path: impl AsRef<Path>,
        skiplist: &SkipMap<Bytes, Bytes>,
    ) -> Result<(Self, u64)> {
        let (f, mut data, mvcc_format, is_v3, wal_version, file_len) =
            Self::open_and_detect(&path)?;
        let mut handler = SkiplistRecovery { skiplist };

        let (f, max_ts) = if mvcc_format {
            let descriptor = WalFormatDescriptor::reader(wal_version)?;
            let scan_start = descriptor.data_start;
            // A truncated WAL (crash after header write) may have fewer bytes
            // than the padded header size. Treat as empty rather than panicking.
            // Extend the file to scan_start so O_DIRECT writes start at an
            // aligned offset (otherwise pwrite at unaligned EOF fails EINVAL).
            if data.len() < scan_start {
                anyhow::ensure!(!descriptor.is_pitr(), "truncated PITR WAL header");
                data.advance(data.len());
                f.set_len(scan_start as u64)?;
                f.sync_all()?;
                (f, 0u64)
            } else {
                if descriptor.is_v5_family() {
                    crate::pitr::decode_v5_file_header(&data[..crate::pitr::WAL_V5_HEADER_LEN])?;
                }
                data.advance(scan_start);
                Self::recover_mvcc(f, data, is_v3, wal_version, file_len, &mut handler)?
            }
        } else {
            Self::recover_legacy_with(f, data, file_len, &mut handler)?
        };

        let file_len_after = f.metadata()?.len();

        Ok((
            Self::new_recovered(
                mvcc_format,
                is_v3,
                wal_version,
                file_len_after,
                path.as_ref(),
                WalIoMode::default(),
            )?,
            max_ts,
        ))
    }

    /// Recover a WAL file with full range-tombstone support.
    ///
    /// Returns a [`RecoveredWalBatch`] containing point entries, point tombstones,
    /// range tombstones, and the maximum commit_ts. Point entries and tombstones
    /// are also replayed into the provided skiplist for backward compatibility.
    pub fn recover_with_range_tombstones(
        path: impl AsRef<Path>,
        skiplist: &SkipMap<Bytes, Bytes>,
        range_tombstones: &crate::range_tombstone::RangeTombstoneSet,
    ) -> Result<(Self, RecoveredWalBatch)> {
        Self::recover_with_range_tombstones_and_mode(
            path,
            skiplist,
            range_tombstones,
            WalIoMode::default(),
        )
    }

    pub(crate) fn recover_with_range_tombstones_and_mode(
        path: impl AsRef<Path>,
        skiplist: &SkipMap<Bytes, Bytes>,
        range_tombstones: &crate::range_tombstone::RangeTombstoneSet,
        requested_io_mode: WalIoMode,
    ) -> Result<(Self, RecoveredWalBatch)> {
        let (f, mut data, mvcc_format, is_v3, wal_version, file_len) =
            Self::open_and_detect(&path)?;
        let mut handler = SkiplistRangeRecovery {
            skiplist,
            points: Vec::new(),
            point_tombstones: Vec::new(),
            range_ts: Vec::new(),
            range_tombstone_idx: 0,
            max_recorded_at: None,
        };

        let (f, max_ts) = if mvcc_format {
            let descriptor = WalFormatDescriptor::reader(wal_version)?;
            let scan_start = descriptor.data_start;
            if data.len() < scan_start {
                anyhow::ensure!(!descriptor.is_pitr(), "truncated PITR WAL header");
                data.advance(data.len());
                f.set_len(scan_start as u64)?;
                f.sync_all()?;
                (f, 0u64)
            } else {
                if descriptor.is_v5_family() {
                    crate::pitr::decode_v5_file_header(&data[..crate::pitr::WAL_V5_HEADER_LEN])?;
                }
                data.advance(scan_start);
                Self::recover_mvcc(f, data, is_v3, wal_version, file_len, &mut handler)?
            }
        } else {
            Self::recover_legacy_with(f, data, file_len, &mut handler)?
        };

        // Insert recovered range tombstones into the set and build the batch.
        let mut recovered_range_tombstones = Vec::with_capacity(handler.range_ts.len());
        for (start, end, ts, ordinal) in handler.range_ts {
            recovered_range_tombstones.push(RangeTombstone {
                start: start.clone(),
                end: end.clone(),
                ts,
            });
            range_tombstones.add(RangeTombstone { start, end, ts }, ordinal);
        }

        let file_len_after = f.metadata()?.len();

        Ok((
            Self::new_recovered(
                mvcc_format,
                is_v3,
                wal_version,
                file_len_after,
                path.as_ref(),
                requested_io_mode,
            )?,
            RecoveredWalBatch {
                points: handler.points,
                point_tombstones: handler.point_tombstones,
                range_tombstones: recovered_range_tombstones,
                max_ts,
                max_recorded_at: handler.max_recorded_at,
            },
        ))
    }

    /// Write a single key-value entry.
    /// In MVCC format, wraps the entry in a batch record (commit_ts=0 for
    /// non-timestamped writes). In legacy format, writes the flat format.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        if self.mvcc_format {
            // Wrap in a single-entry batch with commit_ts=0.
            self.put_batch(&[(key, value)], 0)?;
            return Ok(());
        }
        anyhow::ensure!(
            key.len() <= u16::MAX as usize,
            "WAL key too large: {} bytes (max {})",
            key.len(),
            u16::MAX
        );
        anyhow::ensure!(
            value.len() <= u16::MAX as usize,
            "WAL value too large: {} bytes (max {})",
            value.len(),
            u16::MAX
        );
        let mut file = self.buffered_file.lock();
        let mut buf = Vec::with_capacity(key.len() + value.len() + 4);

        buf.put_u16(key.len() as u16);
        buf.put(key);

        buf.put_u16(value.len() as u16);
        buf.put(value);

        file.write_all(&buf).context("failed to write to WAL")
    }

    /// Write a batch of key-value entries as a single atomic WAL record.
    /// The batch includes a `commit_ts`, entry count, CRC32 checksum, and all entries.
    /// On crash during write, recovery will skip the incomplete batch.
    ///
    /// For legacy (non-MVCC) WALs recovered from pre-v2 files, entries are
    /// written in the flat legacy format so the file remains self-consistent.
    pub fn put_batch(&self, data: &[(&[u8], &[u8])], commit_ts: u64) -> Result<u64> {
        self.put_batch_entries(data, commit_ts)
    }

    #[cfg(not(feature = "bench"))]
    pub(crate) fn put_key_batch(
        &self,
        data: &[(KeySlice<'_>, &[u8])],
        commit_ts: u64,
    ) -> Result<u64> {
        self.put_batch_entries_inner(data, commit_ts, None, None)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn put_key_batch_profiled(
        &self,
        data: &[(KeySlice<'_>, &[u8])],
        commit_ts: u64,
        profile: &crate::mem_table::WriteProfile,
    ) -> Result<u64> {
        self.put_batch_entries_inner(data, commit_ts, Some(profile), None)
    }

    #[cfg(not(feature = "bench"))]
    pub(crate) fn put_owned_batch(
        &self,
        data: &[(bytes::Bytes, bytes::Bytes)],
        commit_ts: u64,
    ) -> Result<u64> {
        self.put_batch_entries_inner(data, commit_ts, None, None)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn put_owned_batch_profiled(
        &self,
        data: &[(bytes::Bytes, bytes::Bytes)],
        commit_ts: u64,
        profile: &crate::mem_table::WriteProfile,
    ) -> Result<u64> {
        self.put_batch_entries_inner(data, commit_ts, Some(profile), None)
    }

    /// Prepare resident memory before consuming an MVCC timestamp or WAL ticket.
    pub(crate) async fn prepare_point_buffer_async(
        &self,
        entries_size: usize,
    ) -> Result<EncodedWalBuffer> {
        ensure!(
            entries_size <= u32::MAX as usize,
            "batch entries_size exceeds u32::MAX"
        );
        let total = entries_size
            .checked_add(V4_BATCH_HEADER_SIZE)
            .context("batch size overflow")?;
        ensure!(
            total as u64 <= MAX_WAL_FILE_SIZE,
            "batch total_size exceeds maximum WAL file size"
        );
        let runtime = self
            .parallel_runtime
            .as_ref()
            .context("native admission requires a parallel v4 WAL")?;
        let buffer = runtime.allocate_buffer_async(total).await?;

        Ok(EncodedWalBuffer::Parallel(buffer))
    }

    pub(crate) fn put_owned_prepared_batch(
        &self,
        data: &[(bytes::Bytes, bytes::Bytes)],
        commit_ts: u64,
        buffer: EncodedWalBuffer,
        profile: Option<&crate::mem_table::WriteProfile>,
    ) -> Result<u64> {
        ensure!(
            self.is_parallel(),
            "prepared admission requires a parallel v4 WAL"
        );

        self.put_batch_entries_inner(data, commit_ts, profile, Some(buffer))
    }

    pub(crate) async fn wait_durable_async(&self, ticket: u64) -> Result<()> {
        if let Some(runtime) = &self.parallel_runtime {
            return runtime.wait_durable_async(ticket).await;
        }
        if let Some(writer) = &self.v8_parallel {
            ensure!(
                writer.segment_driver_enabled() || writer.worker_durability_enabled(),
                "native v8 durability waits require the segment or worker durability driver"
            );
            if self.completion_state.durable_ticket.load(Ordering::Acquire) > ticket {
                return Ok(());
            }
            ensure!(
                !self.poisoned.load(Ordering::Acquire),
                "WAL is poisoned due to a previous I/O error"
            );
            if let Err(error) = writer.wait_durable_async(ticket).await {
                self.record_v8_parallel_error(writer, &error);

                return Err(error);
            }
            self.refresh_v8_parallel_cursor(writer);

            return Ok(());
        }
        if let Some(writer) = &self.v8_leader {
            return self.wait_for_v8_leader(writer, Some(ticket));
        }

        anyhow::bail!("native durability waits require a parallel WAL runtime")
    }

    fn put_batch_entries<T: WalPointEntry>(&self, data: &[T], commit_ts: u64) -> Result<u64> {
        self.put_batch_entries_inner(data, commit_ts, None, None)
    }

    fn put_batch_entries_inner<T: WalPointEntry>(
        &self,
        data: &[T],
        commit_ts: u64,
        profile: Option<&crate::mem_table::WriteProfile>,
        prepared: Option<EncodedWalBuffer>,
    ) -> Result<u64> {
        for entry in data {
            let key = entry.key();
            let value = entry.value();
            anyhow::ensure!(
                key.len() <= u16::MAX as usize,
                "WAL batch key too large: {} bytes (max {})",
                key.len(),
                u16::MAX
            );
            anyhow::ensure!(
                value.len() <= u16::MAX as usize,
                "WAL batch value too large: {} bytes (max {})",
                value.len(),
                u16::MAX
            );
        }
        let entry_count =
            u32::try_from(data.len()).context("batch entry count exceeds u32::MAX")?;

        // Legacy format: write directly to the file (no group commit).
        if !self.mvcc_format {
            let mut file = self.buffered_file.lock();
            let capacity = data
                .iter()
                .try_fold(0usize, |acc, entry| {
                    acc.checked_add(4 + entry.key().len() + entry.value().len())
                })
                .context("legacy batch size overflow")?;
            let mut buf = Vec::with_capacity(capacity);
            for entry in data {
                let key = entry.key();
                let value = entry.value();
                buf.put_u16(u16::try_from(key.len()).context("key length exceeds u16::MAX")?);
                buf.put(key);
                buf.put_u16(u16::try_from(value.len()).context("value length exceeds u16::MAX")?);
                buf.put(value);
            }
            file.write_all(&buf).context("failed to write to WAL")?;
            return Ok(0);
        }

        // MVCC format: encode into a DirectBuf with v4 header, push to pending.
        #[cfg(feature = "bench")]
        let validate_start = Instant::now();
        let per_entry_overhead = if self.is_v3 { 5 } else { 4 };
        let mut validated = Vec::with_capacity(data.len());

        let mut entries_size = 0usize;
        for entry in data {
            let key = entry.key();
            let value = entry.value();
            let key_len = u16::try_from(key.len()).context("key length exceeds u16::MAX")?;
            let value_len = u16::try_from(value.len()).context("value length exceeds u16::MAX")?;
            entries_size = entries_size
                .checked_add(per_entry_overhead + key.len() + value.len())
                .context("batch size overflow")?;
            validated.push((key_len, value_len));
        }
        #[cfg(feature = "bench")]
        if let Some(profile) = profile {
            profile.record_wal_validate_ns(validate_start.elapsed().as_nanos() as u64);
        }

        self.encode_and_push_direct_buf(
            data,
            PointBatchLayout {
                validated: &validated,
                entries_size,
                entry_count,
            },
            commit_ts,
            profile,
            prepared,
        )
    }

    /// Write a batch of range tombstones as a single atomic WAL record.
    ///
    /// Each entry is encoded as: `[kind:1=2][start_len:2][start][end_len:2][end]`.
    /// The `commit_ts` is shared across all entries in the batch.
    ///
    /// The encoded buffer is pushed to the pending queue for io_uring submission.
    /// The caller must call [`Self::submit_and_commit`] (or [`Self::sync`]) afterward to
    /// durably flush the data to disk.
    pub fn put_range_tombstone_batch(
        &self,
        tombstones: &[(&[u8], &[u8])],
        commit_ts: u64,
    ) -> Result<u64> {
        anyhow::ensure!(
            self.mvcc_format,
            "range tombstone batches require MVCC WAL format"
        );
        anyhow::ensure!(
            self.is_v3,
            "range tombstone batches require v3 WAL format (found v2)"
        );
        anyhow::ensure!(
            self.is_v4(),
            "legacy range tombstone batches require v4 WAL format (found {})",
            self.format_version
        );
        for (start, end) in tombstones {
            anyhow::ensure!(
                start.len() <= u16::MAX as usize,
                "WAL range tombstone start too large: {} bytes (max {})",
                start.len(),
                u16::MAX
            );
            anyhow::ensure!(
                end.len() <= u16::MAX as usize,
                "WAL range tombstone end too large: {} bytes (max {})",
                end.len(),
                u16::MAX
            );
        }
        let entry_count =
            u32::try_from(tombstones.len()).context("batch entry count exceeds u32::MAX")?;

        self.encode_and_push_direct_buf_range(tombstones, commit_ts, entry_count)
    }

    /// Durably sync the WAL to disk.
    ///
    /// Serial v7/v8 WALs wait for any in-flight append and check writer health.
    /// Other MVCC WALs delegate to `submit_and_commit` (io_uring path).
    /// For legacy WALs: flushes and fsyncs the BufWriter directly.
    pub fn sync(&self) -> Result<()> {
        if let Some(runtime) = &self.parallel_runtime {
            return runtime.sync();
        }
        if let Some(writer) = &self.v7_leader {
            return self.wait_for_v7_leader(writer, None);
        }
        if let Some(multi) = &self.v8_multi_lane {
            let result = multi.sync_all();
            if result.is_err() {
                self.poisoned.store(true, Ordering::Release);
            }
            return result;
        }
        if let Some(writer) = &self.v8_parallel {
            return self.wait_for_v8_parallel(writer, None);
        }
        if let Some(writer) = &self.v8_leader {
            return self.wait_for_v8_leader(writer, None);
        }

        if !self.mvcc_format {
            // Legacy path: flush and fsync the BufWriter directly.
            // submit_and_commit() only handles the io_uring path.
            let mut file = self.buffered_file.lock();
            file.flush().context("failed to flush WAL")?;
            file.get_ref()
                .sync_all()
                .context("failed to sync WAL to disk")?;
            return Ok(());
        }

        let ticket = self.next_ticket.load(Ordering::Acquire);
        if ticket == 0 {
            return Ok(());
        }

        self.submit_and_commit(ticket - 1)
    }

    /// Close the WAL, draining any pending buffers and in-flight io_uring SQEs.
    pub fn close(&self) -> Result<()> {
        if let Some(runtime) = &self.parallel_runtime {
            return runtime.close();
        }
        if let Some(writer) = &self.v7_leader {
            return self.wait_for_v7_leader(writer, None);
        }
        if let Some(multi) = &self.v8_multi_lane {
            let result = multi.close_all();
            if result.is_err() {
                self.poisoned.store(true, Ordering::Release);
            }
            return result;
        }
        if let Some(writer) = &self.v8_parallel {
            writer.close_solo_writer();
            if let Err(error) = writer.close_segment_driver() {
                self.record_v8_parallel_error(writer, &error);
                writer.finish_close_parallel_backend();
                return Err(error);
            }
            let result = self.wait_for_v8_parallel(writer, None);
            writer.finish_close_parallel_backend();
            return result;
        }
        if let Some(writer) = &self.v8_leader {
            return self.wait_for_v8_leader(writer, None);
        }

        // Flush legacy buffered writes before draining io_uring.
        // submit_and_commit() only handles the io_uring path, so buffered
        // data from non-MVCC put() calls would be lost without this flush.
        if !self.mvcc_format {
            let mut file = self.buffered_file.lock();
            file.flush().context("failed to flush WAL on close")?;
            file.get_ref()
                .sync_all()
                .context("failed to sync WAL on close")?;
            return Ok(());
        }

        let ticket = self.next_ticket.load(Ordering::Acquire);
        if ticket > 0 {
            self.submit_and_commit(ticket - 1)?;
        }

        if let Some(ring) = self.ring.lock().as_mut() {
            let cq = ring.completion();
            for cqe in cq {
                if cqe.result() < 0 {
                    log::error!("io_uring: stale CQE with error: {}", cqe.result());
                }
            }
        }

        Ok(())
    }

    // ── submit_and_commit: io_uring completion barrier ─────────────────────

    /// Ticket-based group-commit barrier.
    ///
    /// Each `put_batch` assigns a monotonic ticket. One thread (the leader)
    /// drains all pending buffers and does I/O. Followers wait on the condvar
    /// until `durable_ticket > ticket`. If a follower wakes and its ticket
    /// is still not durable (late arrival after leader drained), it re-enters
    /// the CAS loop to become the leader itself.
    pub fn submit_and_commit(&self, ticket: u64) -> Result<()> {
        self.submit_and_commit_inner(ticket, None)
    }

    pub(crate) fn submit_and_commit_profiled(
        &self,
        ticket: u64,
        profile: &crate::mem_table::WriteProfile,
    ) -> Result<()> {
        self.submit_and_commit_inner(ticket, Some(profile))
    }

    #[cfg(feature = "bench")]
    pub(crate) fn submit_and_commit_profiled_with_publish_timestamp(
        &self,
        ticket: u64,
        profile: &crate::mem_table::WriteProfile,
        guard: Option<&v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<Option<std::time::Instant>> {
        let Some(writer) = &self.v8_parallel else {
            self.submit_and_commit_profiled(ticket, profile)?;

            return Ok(None);
        };
        if !profile.wal_v8_ack_ticket_is_sampled(ticket) {
            self.commit_ticket_with_v8_guard(ticket, guard, Some(profile))?;

            return Ok(None);
        }
        self.wait_for_v8_parallel_with_guard(writer, Some(ticket), guard)?;
        let published_at = writer.take_durable_publish_sample_timestamp(ticket);
        if published_at.is_none() {
            profile.drop_wal_v8_ack_publish_timestamp();
        }

        Ok(published_at)
    }

    pub(crate) fn commit_ticket_with_v8_guard(
        &self,
        ticket: u64,
        guard: Option<&v8::leader::WriteExecutionGuard<'_>>,
        profile: Option<&crate::mem_table::WriteProfile>,
    ) -> Result<()> {
        if let Some(writer) = &self.v8_parallel {
            #[cfg(not(feature = "bench"))]
            let _ = profile;
            return self.wait_for_v8_parallel_with_guard(writer, Some(ticket), guard);
        }
        self.submit_and_commit_inner(ticket, profile)
    }

    fn submit_and_commit_inner(
        &self,
        ticket: u64,
        profile: Option<&crate::mem_table::WriteProfile>,
    ) -> Result<()> {
        if let Some(runtime) = &self.parallel_runtime {
            #[cfg(not(feature = "bench"))]
            let _ = profile;
            return runtime.wait_durable(ticket);
        }

        if !self.mvcc_format {
            return self.flush_legacy_wal();
        }

        // Fast-path: ticket already durable — avoid unnecessary atomic loads
        // and the CAS loop entirely.
        if self.completion_state.durable_ticket.load(Ordering::Acquire) > ticket {
            return Ok(());
        }
        if let Some(writer) = &self.v7_leader {
            return self.wait_for_v7_leader(writer, Some(ticket));
        }
        if let Some(writer) = &self.v8_parallel {
            return self.wait_for_v8_parallel(writer, Some(ticket));
        }
        if let Some(writer) = &self.v8_leader {
            return self.wait_for_v8_leader(writer, Some(ticket));
        }

        let next_ticket = self.next_ticket.load(Ordering::Acquire);
        if next_ticket == 0 {
            return Ok(());
        }
        anyhow::ensure!(
            ticket < next_ticket,
            "submit_and_commit called with unassigned ticket {ticket} (next_ticket={next_ticket})"
        );

        loop {
            if self.completion_state.durable_ticket.load(Ordering::Acquire) > ticket {
                return Ok(());
            }

            // Check poisoned flag — fail fast after I/O error.
            if self.poisoned.load(Ordering::Acquire) {
                anyhow::bail!("WAL is poisoned due to a previous I/O error");
            }

            #[cfg(feature = "chaos-testing")]
            crate::chaos::failpoint::fail_point!("wal.before_leader_cas");

            // Try to become the leader via CAS.
            let is_leader = self
                .submitting
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok();

            if is_leader {
                // A previous leader can publish this ticket and release
                // `submitting` after our loop checks above but before this
                // CAS. Recheck while holding leadership so a stale caller
                // does not drain an already-empty queue and report a false
                // invariant failure.
                if self.completion_state.durable_ticket.load(Ordering::Acquire) > ticket {
                    self.release_leadership_without_submit();
                    return Ok(());
                }

                // A previous leader may also have failed in that window.
                // Preserve its error and wake followers instead of letting a
                // stale leader overwrite it with an empty-drain error.
                if self.poisoned.load(Ordering::Acquire) {
                    let error = self.poisoned_error();
                    self.release_leadership_without_submit();
                    return Err(error);
                }

                self.submit_as_leader(ticket, profile)?;
            } else {
                // Follower path: wait until the leader commits our ticket.
                #[cfg(feature = "bench")]
                let wait_start = Instant::now();
                let wait_stats = self.wait_for_ticket_durability(ticket)?;
                #[cfg(feature = "bench")]
                if let Some(profile) = profile {
                    profile.record_wal_follower_wait_ns(wait_start.elapsed().as_nanos() as u64);
                    let retried_leadership =
                        self.completion_state.durable_ticket.load(Ordering::Acquire) <= ticket;
                    profile.record_wal_follower_wait(wait_stats.condvar_waits, retried_leadership);
                }
                #[cfg(not(feature = "bench"))]
                let _ = wait_stats;
                // Our ticket is durable — return success. Don't check
                // last_error: a subsequent leader's failure should not
                // affect data that was already committed.
            }

            // Re-check: our ticket may have arrived after the leader drained.
            // If durable_ticket still doesn't cover us, loop and try to become
            // the leader ourselves.
            if self.completion_state.durable_ticket.load(Ordering::Acquire) > ticket {
                return Ok(());
            }
        }
    }

    fn flush_legacy_wal(&self) -> Result<()> {
        let mut file = self.buffered_file.lock();
        file.flush().context("failed to flush WAL")?;
        file.get_ref()
            .sync_all()
            .context("failed to sync WAL to disk")?;

        Ok(())
    }

    fn submit_as_leader(
        &self,
        ticket: u64,
        profile: Option<&crate::mem_table::WriteProfile>,
    ) -> Result<()> {
        // The inter-group gap: from the previous group releasing `submitting` to
        // this leader reaching the commit path, wake-up included. The release
        // stamp is taken whether or not a buffer is pending, so this is not the
        // handoff alone - it also covers any interval in which the queue was
        // empty and the next write had not arrived yet. A dedicated submitter is
        // the design that would remove only the handoff part of it.
        #[cfg(feature = "bench")]
        let leader_entered = nanos_now();
        #[cfg(feature = "bench")]
        {
            let released = self.last_release_ns.load(Ordering::Acquire);
            if released > 0
                && leader_entered > released
                && let Some(profile) = profile
            {
                profile.record_wal_group_gap_ns(leader_entered - released);
            }
        }
        self.wait_for_group_commit_peers(ticket);
        let ticketed_bufs = self.drain_pending_ticketed_bufs();
        if ticketed_bufs.is_empty() {
            return self.fail_empty_leader_drain(ticket);
        }

        let max_ticket = ticketed_bufs.last().unwrap().ticket;
        if let Some(profile) = profile {
            let buffers = ticketed_bufs.len() as u64;
            let bytes = ticketed_bufs
                .iter()
                .map(|buf| DirectBuf::align_up(buf.buf.len()) as u64)
                .sum();
            profile.record_wal_commit_group(buffers, bytes);
        }
        #[cfg(feature = "bench")]
        if let Some(profile) = profile {
            profile.record_wal_inflight_groups(1);
        }
        #[cfg(feature = "bench")]
        if let Some(profile) = profile {
            profile.record_wal_leader_prepare_ns(nanos_now().saturating_sub(leader_entered));
        }
        let result = self.submit_sqes_and_poll(ticketed_bufs, max_ticket + 1, profile);

        // Take the seal lock while this group still holds `submitting`: that
        // window is exclusive and ordered by group, so the lock is acquired in
        // file order, and the hashing below can then happen after `submitting`
        // is released - off the chain every other writer waits on.
        let seal_guard = self
            .pitr_seal
            .as_ref()
            .map(|_| self.pitr_seal_append.lock());

        #[cfg(feature = "chaos-testing")]
        {
            crate::chaos::failpoint::fail_point!("wal.after_fsync_before_publish");
        }

        self.publish_submit_result(max_ticket, &result);

        match result {
            Ok(bufs) => {
                if seal_guard.is_some()
                    && let Some(accumulator) = &self.pitr_seal
                {
                    let mut accumulator = accumulator.lock();
                    // Timed *inside* the lock, so this counter is the hashing work
                    // and not the wait to take the seal mutex - at high writer
                    // counts those are very different quantities, and the wait is
                    // the larger one.
                    #[cfg(feature = "bench")]
                    let seal_start = Instant::now();
                    // What the digest rule actually covers, which is what the seal's
                    // cost is proportional to - not the group's aligned byte count.
                    #[cfg(feature = "bench")]
                    let mut seal_hashed_bytes = 0_u64;
                    // Every buffer on a v5 WAL carries a seal entry: only
                    // `put_v5_batch` produces them and the v4 append paths refuse a
                    // v5 format, so this is a shape check, not a filter that can
                    // drop a batch.
                    for ticketed_buf in bufs.iter() {
                        debug_assert!(ticketed_buf.pitr_entry.is_some());
                        if let Some(entry) = ticketed_buf.pitr_entry {
                            let hashed = accumulator.append(&ticketed_buf.buf, entry);
                            #[cfg(feature = "bench")]
                            {
                                seal_hashed_bytes += hashed as u64;
                            }
                            #[cfg(not(feature = "bench"))]
                            let _ = hashed;
                        }
                    }
                    #[cfg(feature = "bench")]
                    if let Some(profile) = profile {
                        profile.record_pitr_seal_append_ns(seal_start.elapsed().as_nanos() as u64);
                        profile.record_pitr_seal_bytes(seal_hashed_bytes);
                    }
                }
                for ticketed_buf in bufs {
                    let buf = ticketed_buf.buf;
                    // Cap: don't return oversized buffers from bulk loads.
                    if buf.cap() <= BUFFER_POOL_BUF_SIZE * 2 {
                        let _ = self.direct_buf_pool.push(buf);
                    }
                }
                drop(seal_guard);

                Ok(())
            }
            Err(error) => {
                drop(seal_guard);
                Err(error)
            }
        }
    }

    fn wait_for_group_commit_peers(&self, ticket: u64) {
        {
            let pending = self.pending.lock();
            if pending.len() != 1 {
                return;
            }
            let buf = pending.last().unwrap();
            if buf.ticket != ticket || buf.buf.len() < GROUP_COMMIT_MIN_SOLO_BYTES {
                return;
            }
        }

        for _ in 0..GROUP_COMMIT_SOLO_SPINS {
            if self.completion_state.durable_ticket.load(Ordering::Acquire) > ticket
                || self.next_ticket.load(Ordering::Acquire) > ticket + 1
            {
                break;
            }
            std::hint::spin_loop();
        }
    }

    fn drain_pending_ticketed_bufs(&self) -> Vec<TicketedBuf> {
        let mut pending = self.pending.lock();

        std::mem::take(&mut *pending)
    }

    fn fail_empty_leader_drain(&self, ticket: u64) -> Result<()> {
        // A leader with no pending buffers while our ticket is still not
        // durable indicates the caller supplied an uncovered ticket or state
        // became inconsistent. Surface it instead of spinning on an empty
        // drain loop.
        let err_msg =
            format!("invariant violation: no pending WAL buffers for undurable ticket {ticket}");
        let mut state = self.completion_state.mutex.lock();
        state.last_error = Some(Arc::new(anyhow::anyhow!("{err_msg}")));
        self.submitting.store(false, Ordering::Release);
        self.completion_state.cond.notify_all();

        Err(anyhow::anyhow!("{err_msg}"))
    }

    fn release_leadership_without_submit(&self) {
        // Serialize the release with waiters' condition-variable checks so a
        // notification cannot be lost between their predicate check and wait.
        let _state = self.completion_state.mutex.lock();
        self.submitting.store(false, Ordering::Release);
        self.completion_state.cond.notify_all();
    }

    fn poisoned_error(&self) -> anyhow::Error {
        let state = self.completion_state.mutex.lock();

        state
            .last_error
            .as_ref()
            .map(|error| anyhow::anyhow!("{error}"))
            .unwrap_or_else(|| anyhow::anyhow!("WAL is poisoned due to a previous I/O error"))
    }

    fn publish_submit_result<T>(&self, max_ticket: u64, result: &Result<T>) {
        if result.is_err() {
            self.poisoned.store(true, Ordering::Release);
        }

        let mut state = self.completion_state.mutex.lock();
        if let Err(e) = result {
            state.last_error = Some(Arc::new(anyhow::anyhow!("{e}")));
        } else {
            state.last_error = None;
            self.completion_state
                .durable_ticket
                .fetch_max(max_ticket + 1, Ordering::Release);
        }
        #[cfg(feature = "bench")]
        self.last_release_ns.store(nanos_now(), Ordering::Release);
        self.submitting.store(false, Ordering::Release);
        self.completion_state.cond.notify_all();
    }

    fn wait_for_ticket_durability(&self, ticket: u64) -> Result<WaitForTicketStats> {
        let mut state = self.completion_state.mutex.lock();

        let mut stats = WaitForTicketStats::default();
        while self.completion_state.durable_ticket.load(Ordering::Acquire) <= ticket {
            if let Some(ref e) = state.last_error {
                return Err(anyhow::anyhow!("{e}"));
            }
            if !self.submitting.load(Ordering::Acquire) {
                break;
            }
            stats.condvar_waits += 1;
            self.completion_state.cond.wait(&mut state);
        }

        Ok(stats)
    }

    /// Release the io_uring ring of a drained WAL.
    ///
    /// The leader path creates one ring per WAL and keeps it until the WAL is
    /// dropped, so a rotation-heavy workload can hold hundreds of rings at
    /// once - about 28 KiB of locked memory each against `RLIMIT_MEMLOCK`,
    /// which a low limit turns into `ENOMEM` at ring creation. A frozen WAL
    /// never submits again: every later `submit_and_commit` takes the durable
    /// fast path before touching the ring, and `sync()` and `close()` tolerate
    /// a missing ring.
    ///
    /// Returns whether a ring was released.
    pub(crate) fn retire_ring(&self) -> bool {
        if !self.mvcc_format {
            return false;
        }
        let drained = self.pending.lock().is_empty()
            && self.completion_state.durable_ticket.load(Ordering::SeqCst)
                >= self.next_ticket.load(Ordering::SeqCst);
        if !drained {
            return false;
        }

        self.ring.lock().take().is_some()
    }

    #[cfg(test)]
    pub(crate) fn has_ring(&self) -> bool {
        self.ring.lock().is_some()
    }

    /// Submit DirectBuf buffers as io_uring SQEs, poll CQEs for completion.
    ///
    /// Handles chunked submission when the batch exceeds ring capacity (64 SQEs).
    /// The entire drained set is one logical commit group.
    fn submit_sqes_and_poll(
        &self,
        bufs: Vec<TicketedBuf>,
        captured_target: u64,
        profile: Option<&crate::mem_table::WriteProfile>,
    ) -> Result<Vec<TicketedBuf>> {
        // Inject before any SQE submission so the drained buffers can be
        // dropped safely while exercising normal leader error publication.
        #[cfg(feature = "chaos-testing")]
        crate::chaos::failpoint::fail_point!("wal.leader_group_io_failure", |_| Err(
            anyhow::anyhow!("injected leader WAL group I/O failure")
        ));

        #[cfg(not(feature = "bench"))]
        let _ = (captured_target, profile);

        // Compute total aligned size first, then preallocate to cover the full batch.
        //
        // This preallocation sits outside the `wal_submit` span, which opens
        // below, and outside the ring guard, which is taken just before the
        // submit loop. The leader's `wal_leader_prepare` span closed before
        // this function was called. It is also not per-group work - it extends
        // the file only when the offset crosses a `PREALLOC_BLOCK` boundary -
        // so nothing else should be read as having absorbed it.
        let total_size: u64 = bufs
            .iter()
            .map(|b| DirectBuf::align_up(b.buf.len()) as u64)
            .sum();
        #[cfg(feature = "bench")]
        let preallocation_start = Instant::now();
        let preallocation_result = self.maybe_preallocate(total_size);
        #[cfg(feature = "bench")]
        if let Some(profile) = profile {
            profile.record_wal_preallocation_ns(preallocation_start.elapsed().as_nanos() as u64);
        }
        preallocation_result?;

        // Allocate file offsets atomically using aligned sizes.
        // NOTE: On write failure, the offset space is consumed but no valid data
        // was written. The resulting zero-filled holes are harmless on recovery
        // (commit_ts=0, entry_count=0 batches are skipped). This is acceptable
        // because write failures are rare and the WAL is poisoned after one.
        let base_offset = self.alloc_offset.fetch_add(total_size, Ordering::AcqRel);
        let mut offset = base_offset;
        let mut global_idx: u64 = 0;

        // Wrap in ManuallyDrop so we can leak on fatal error. If submit_and_wait
        // fails, the kernel may still be reading from the submitted buffers —
        // freeing them would be use-after-free. The WAL is poisoned after any
        // error, so the leak is bounded (one batch max).
        let bufs = std::mem::ManuallyDrop::new(bufs);

        // Collect chunk boundaries as index ranges so we can mutably access bufs
        // on error paths without borrow conflicts.
        let chunk_ranges: Vec<(usize, usize)> = {
            let len = bufs.len();
            (0..len)
                .step_by(MAX_WRITES_PER_CHUNK)
                .map(|start| (start, (start + MAX_WRITES_PER_CHUNK).min(len)))
                .collect()
        };

        #[cfg(feature = "bench")]
        let submit_start = Instant::now();

        // The guard covers the submit loop only: preallocation above and the
        // sync below stay outside it. A retired ring cannot be needed here -
        // a drained WAL takes the durable fast path in `submit_and_commit`.
        #[cfg(feature = "bench")]
        let ring_lock_start = Instant::now();
        let mut ring_guard = self.ring.lock();
        #[cfg(feature = "bench")]
        if let Some(profile) = profile {
            profile.record_wal_ring_lock_ns(ring_lock_start.elapsed().as_nanos() as u64);
        }
        let Some(ring) = ring_guard.as_mut() else {
            anyhow::bail!("WAL submit reached a retired io_uring ring");
        };

        for &(chunk_start, chunk_end) in &chunk_ranges {
            let chunk_len = chunk_end - chunk_start;
            #[cfg(feature = "bench")]
            if let Some(profile) = profile {
                profile.record_wal_outstanding_write_sqes(chunk_len as u64);
            }

            // Submit write SQEs, wait for completion, and poll CQEs under a
            // single lock hold. This prevents close() from draining CQEs in
            // the gap between submit and poll.
            let mut write_err: Option<i32> = None;
            let chunk_start_idx = global_idx;
            {
                #[cfg(feature = "bench")]
                let fill_start = Instant::now();
                for i in 0..chunk_len {
                    let buf = &bufs[chunk_start + i];
                    let aligned_len = DirectBuf::align_up(buf.buf.len());
                    let sqe = io_uring::opcode::Write::new(
                        io_uring::types::Fixed(WAL_FD_INDEX),
                        buf.buf.as_ptr(),
                        aligned_len as u32,
                    )
                    .offset(offset)
                    .build()
                    .user_data(global_idx + i as u64);
                    // SAFETY: the SQE is fully initialized by the builder above.
                    unsafe {
                        ring.submission().push(&sqe)?;
                    }
                    offset += aligned_len as u64;
                }

                #[cfg(feature = "bench")]
                if let Some(profile) = profile {
                    profile.record_wal_sqe_fill_ns(fill_start.elapsed().as_nanos() as u64);
                }

                // Submit all write SQEs in one syscall and wait for completions.
                // Retry on EINTR to prevent spurious failures from signals
                // (profilers, thread suspension, etc.), matching fdatasync below.

                #[cfg(feature = "bench")]
                let enter_start = Instant::now();
                #[cfg(feature = "chaos-testing")]
                {
                    crate::chaos::failpoint::fail_point!("wal.after_submit_before_wait");
                }

                loop {
                    match ring.submit_and_wait(chunk_len) {
                        Ok(_) => break,
                        Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(e) => {
                            let cq = ring.completion();
                            for _cqe in cq {}
                            anyhow::bail!("io_uring submit_and_wait failed: {}", e);
                        }
                    }
                }

                #[cfg(feature = "bench")]
                if let Some(profile) = profile {
                    profile.record_wal_uring_enter_ns(enter_start.elapsed().as_nanos() as u64);
                }
                #[cfg(feature = "bench")]
                let reap_start = Instant::now();
                #[cfg(feature = "bench")]
                let mut reaped: u64 = 0;

                // Poll CQEs — lock is still held, so close() cannot interfere.
                let mut cq = ring.completion();
                for _ in 0..chunk_len {
                    let cqe = cq
                        .next()
                        .ok_or_else(|| anyhow::anyhow!("io_uring: missing write CQE"))?;
                    let user_data = cqe.user_data();
                    let local_idx = user_data.checked_sub(chunk_start_idx);
                    match local_idx {
                        Some(idx) if idx < chunk_len as u64 => {
                            if cqe.result() < 0 {
                                if write_err.is_none() {
                                    write_err = Some(cqe.result());
                                }
                            } else {
                                let written = cqe.result() as usize;
                                let expected =
                                    DirectBuf::align_up(bufs[chunk_start + idx as usize].buf.len());
                                if written < expected && write_err.is_none() {
                                    write_err = Some(-libc::EIO);
                                }
                            }
                        }
                        _ => {
                            log::error!("io_uring: stale CQE with user_data={}", user_data);
                            anyhow::bail!("io_uring: stale CQE with user_data={}", user_data);
                        }
                    }
                    #[cfg(feature = "bench")]
                    {
                        reaped += 1;
                    }
                }
                #[cfg(feature = "bench")]
                if let Some(profile) = profile {
                    profile.record_wal_cqe_reap_ns(reap_start.elapsed().as_nanos() as u64);
                    profile.record_wal_cqe_count(reaped);
                }
                // ring and cq drop here
            }

            if let Some(err) = write_err {
                // All CQEs reaped — kernel is done with buffers, safe to drop.
                drop(std::mem::ManuallyDrop::into_inner(bufs));
                anyhow::bail!("io_uring write error: {}", err);
            }

            global_idx += chunk_len as u64;
        }

        #[cfg(feature = "bench")]
        if let Some(profile) = profile {
            profile.record_wal_submit_ns(submit_start.elapsed().as_nanos() as u64);
        }

        // Single fdatasync after all chunks are written. Uses fdatasync(2)
        // directly instead of IORING_OP_FSYNC — lower per-call overhead since
        // it avoids the io_uring SQE/CQE round-trip for the fsync operation.
        // All write SQEs have been submitted and completed at this point.
        // Retry on EINTR — signal handlers/profilers can interrupt the syscall.
        {
            let direct_file = self.direct_file.as_ref().unwrap();
            let fd = direct_file.as_raw_fd();
            let mut fdatasync_err = None;
            #[cfg(feature = "bench")]
            let fdatasync_start = Instant::now();
            #[cfg(feature = "bench")]
            if let Some(profile) = profile {
                profile.record_wal_sync(1);
            }
            loop {
                // SAFETY: direct_file owns a live descriptor and fdatasync retains no pointers
                // after returning.
                let ret = unsafe { libc::fdatasync(fd) };
                if ret == 0 {
                    break;
                }
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                fdatasync_err = Some(err);
                break;
            }
            #[cfg(feature = "bench")]
            if let Some(profile) = profile {
                let duration_ns = fdatasync_start.elapsed().as_nanos() as u64;
                profile.record_wal_fdatasync_ns(duration_ns);
                if profile.wal_sync_diagnostics_enabled() {
                    profile.record_wal_sync_observation(crate::mem_table::WalSyncObservation {
                        captured_target,
                        written_frontier_start: captured_target,
                        written_frontier_end: captured_target,
                        groups_covered: 1,
                        duration_ns,
                        succeeded: fdatasync_err.is_none(),
                        ..crate::mem_table::WalSyncObservation::default()
                    });
                }
            }
            if let Some(err) = fdatasync_err {
                // All CQEs reaped — kernel is done with buffers, safe to drop.
                drop(std::mem::ManuallyDrop::into_inner(bufs));
                anyhow::bail!("fdatasync failed: {}", err);
            }
        }

        // The seal is deliberately not extended here. The commit leader takes
        // `pitr_seal_append` inside the exclusive `submitting` window and
        // extends the digest only after it publishes the group (see
        // `submit_as_leader`), so the digest stays in file order without any
        // hashing on this path.

        // Hand the buffers back rather than pooling them: the caller extends
        // the seal from them after it releases `submitting`. into_inner is safe
        // here because we only reach this path on success (no SQEs in flight).
        Ok(std::mem::ManuallyDrop::into_inner(bufs))
    }
}

#[cfg(test)]
mod v8_wait_tests {
    use super::*;

    #[test]
    fn already_durable_ticket_succeeds_after_wal_poison() {
        // Arrange
        let durable_ticket = AtomicU64::new(12);
        let poisoned = AtomicBool::new(true);
        let wait_called = AtomicBool::new(false);

        // Act
        let waited = wait_for_v8_parallel_if_needed(&durable_ticket, &poisoned, Some(11), || {
            wait_called.store(true, Ordering::Relaxed);
            anyhow::bail!("the wait closure must not run for a durable ticket")
        })
        .expect("a later poison cannot retract the durable ticket");

        // Assert
        assert!(!waited);
        assert!(!wait_called.load(Ordering::Relaxed));
    }

    #[test]
    fn non_durable_ticket_fails_after_wal_poison_without_waiting() {
        // Arrange
        let durable_ticket = AtomicU64::new(11);
        let poisoned = AtomicBool::new(true);
        let wait_called = AtomicBool::new(false);

        // Act
        let result = wait_for_v8_parallel_if_needed(&durable_ticket, &poisoned, Some(11), || {
            wait_called.store(true, Ordering::Relaxed);
            Ok(())
        });

        // Assert
        assert!(result.is_err());
        assert!(!wait_called.load(Ordering::Relaxed));
    }

    #[test]
    fn non_durable_ticket_waits_when_wal_is_healthy() {
        // Arrange
        let durable_ticket = AtomicU64::new(11);
        let poisoned = AtomicBool::new(false);
        let wait_called = AtomicBool::new(false);

        // Act
        let waited = wait_for_v8_parallel_if_needed(&durable_ticket, &poisoned, Some(11), || {
            wait_called.store(true, Ordering::Relaxed);
            Ok(())
        })
        .expect("a healthy WAL should wait for a non-durable ticket");

        // Assert
        assert!(waited);
        assert!(wait_called.load(Ordering::Relaxed));
    }

    #[test]
    fn missing_ticket_runs_sync_when_wal_is_healthy() {
        // Arrange
        let durable_ticket = AtomicU64::new(0);
        let poisoned = AtomicBool::new(false);
        let sync_called = AtomicBool::new(false);

        // Act
        let waited = wait_for_v8_parallel_if_needed(&durable_ticket, &poisoned, None, || {
            sync_called.store(true, Ordering::Relaxed);
            Ok(())
        })
        .expect("a healthy WAL should run a whole-WAL sync");

        // Assert
        assert!(waited);
        assert!(sync_called.load(Ordering::Relaxed));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_segment_driver_self_close_returns_error_without_blocking_on_undurable_ticket()
    -> Result<()> {
        use std::{
            fs::OpenOptions,
            future::Future,
            pin::Pin,
            sync::{Arc, mpsc},
            task::{Context, Wake, Waker},
            time::Duration,
        };

        use crate::pitr::{
            ArchiveEpochId, ChainAnchor, LIVE_WAL_V5_LIMITS, RecordedAt, SegmentId, TimelineId,
            WalBatch, WalEntry,
        };

        struct CloseOnWake {
            wal: Arc<Wal>,
            result: mpsc::Sender<String>,
        }

        impl Wake for CloseOnWake {
            fn wake(self: Arc<Self>) {
                let error = self
                    .wal
                    .close()
                    .expect_err("driver-thread close must reject self-join");
                let _ = self.result.send(format!("{error:#}"));
            }
        }

        let directory = tempfile::tempdir()?;
        let path = directory.path().join("segment-driver-self-close-v8.wal");
        let archive_epoch_id = ArchiveEpochId([0x22; 16]);
        let header = v8::codec::WalV8Header {
            timeline_id: TimelineId([0x11; 16]),
            archive_epoch_id,
            segment_id: SegmentId(7),
            predecessor: ChainAnchor::Genesis { archive_epoch_id },
            incarnation: [0x44; 16],
            flags: 0,
            lane_id: 0,
            lane_count: 0,
        };
        let boundary = v8::install::create_empty_active_image(&path, header)?;
        let installed = v8::install::recover_and_install_active(
            &path,
            &[boundary],
            header.predecessor,
            LIVE_WAL_V5_LIMITS,
            MAX_WAL_FILE_SIZE,
        )?;
        let leader = v8::leader::WalV8LeaderWriter::new(
            OpenOptions::new().read(true).write(true).open(&path)?,
            OpenOptions::new().read(true).write(true).open(&path)?,
            &installed,
            MAX_WAL_FILE_SIZE,
        )?;
        let worker_file = OpenOptions::new().read(true).write(true).open(&path)?;
        let parallel = leader.into_parallel_with_worker_file_and_progress_mode(
            worker_file,
            v8::parallel::WalV8ProgressMode::Cursor,
        )?;
        let owner = v8::leader::WalV8ParallelOwner::with_driver_mode(parallel, true)?;
        let wal = Arc::new(Wal::from_v8_parallel_owner(owner, &installed)?);
        let writer = wal
            .v8_parallel
            .as_ref()
            .expect("v8 parallel writer is attached");

        let batch = |commit_ts: u64| WalBatch {
            commit_ts,
            entries: vec![WalEntry::Put {
                key: format!("k-{commit_ts}").into_bytes(),
                value: format!("v-{commit_ts}").into_bytes(),
            }],
            recorded_at: RecordedAt {
                secs: i64::try_from(commit_ts).unwrap_or(i64::MAX),
                nanos: 17,
            },
        };
        let first = batch(10);
        let second = batch(20);
        let first_job = writer.admit_prepared_batch(
            writer.preflight_batch(&first, LIVE_WAL_V5_LIMITS)?,
            first.commit_ts,
            first.recorded_at,
        )?;
        let second_job = writer.admit_prepared_batch(
            writer.preflight_batch(&second, LIVE_WAL_V5_LIMITS)?,
            second.commit_ts,
            second.recorded_at,
        )?;

        let (close_tx, close_rx) = mpsc::channel();
        let waker = Waker::from(Arc::new(CloseOnWake {
            wal: Arc::clone(&wal),
            result: close_tx,
        }));
        let mut cx = Context::from_waker(&waker);
        let mut waiter = writer.coordinator_for_test().wait_durable_async(1);
        ensure!(Pin::new(&mut waiter).poll(&mut cx).is_pending());

        first_job.finish()?;
        let close_error = close_rx.recv_timeout(Duration::from_secs(2))?;
        ensure!(
            close_error.contains("cannot join itself"),
            "unexpected self-close error: {close_error}"
        );

        second_job.finish()?;
        wal.close()?;

        Ok(())
    }
}

pub(crate) mod data_submit_cpu;
