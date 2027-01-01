use std::{
    cell::OnceCell,
    fs::File,
    io::{Read, Seek, SeekFrom},
    ops::Bound,
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize},
    },
    time::Instant,
};

#[cfg(feature = "bench")]
use std::sync::atomic::AtomicU8;

#[cfg(target_os = "linux")]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

#[cfg(target_os = "linux")]
use std::fs::OpenOptions;

#[cfg(target_os = "linux")]
use anyhow::ensure;
use anyhow::{Context, Ok, Result};
use bytes::Bytes;
use crossbeam_skiplist::SkipMap;
use ouroboros::self_referencing;
use parking_lot::Mutex;

use crate::{
    iterators::StorageIterator,
    key::{Key, KeySlice, shared_bytes_from_slice},
    range_tombstone::{
        RangeTombstoneFragment, RangeTombstoneIterator, RangeTombstoneKey, RangeTombstoneSet,
        fragment_range,
    },
    table::{SsTableBuilder, bloom::IncrementalBloom},
    vlog::{KvKind, ValueLog, ValuePointer},
    wal::v7::{
        admission::WalV7ReservationOwner, install::WalV7InstalledRecovery,
        leader::WalV7LeaderWriter,
    },
    wal::{Wal, WalIoMode},
};

#[cfg(target_os = "linux")]
use crate::wal::v7::admission::WalV7RetainedResources;

/// Expected number of entries per memtable for bloom filter sizing.
/// At 1KB values and 1MB SST target, ~1000 entries. We size generously.
const BLOOM_EXPECTED_ENTRIES: usize = 4096;
const BLOOM_FALSE_POSITIVE_RATE: f64 = 0.01;

/// Open the worker on the installed image. Some filesystems reject O_DIRECT;
/// in that case the existing buffered handle still supports the same
/// write-completion, FRONTIER, and fdatasync durability ordering.
#[cfg(target_os = "linux")]
fn open_v8_worker_file(
    path: &Path,
    buffered_file: &File,
    installed: &crate::wal::v8::install::WalV8InstalledRecovery,
    open_direct: impl FnOnce(&Path) -> std::io::Result<File>,
) -> Result<File> {
    let worker_file = match open_direct(path) {
        std::result::Result::Ok(file) => file,
        Err(error)
            if matches!(
                error.raw_os_error(),
                Some(libc::EINVAL | libc::EOPNOTSUPP | libc::ENOSYS)
            ) =>
        {
            log::info!(
                "direct I/O is unavailable for v8 WAL {}; using buffered worker I/O: {error}",
                path.display()
            );
            buffered_file
                .try_clone()
                .context("clone installed v8 Active WAL buffered worker handle")?
        }
        Err(error) => {
            return Err(error).with_context(|| {
                format!(
                    "open installed v8 Active WAL for direct I/O: {}",
                    path.display()
                )
            });
        }
    };
    let metadata = worker_file
        .metadata()
        .context("inspect installed v8 Active WAL worker handle")?;
    ensure!(
        metadata.dev() == installed.installed_dev
            && metadata.ino() == installed.installed_ino
            && metadata.len() >= installed.image_len,
        "v8 WAL worker handle does not refer to the installed Active inode"
    );

    Ok(worker_file)
}

#[cfg(feature = "bench")]
#[derive(Debug, Default, Clone, Copy)]
pub struct WalV8FsyncStats {
    pub max_submitted_inflight_fsyncs: u64,
    pub dual_fsync_inflight_ns: u64,
    pub dual_fsync_cycle_count: u64,
    pub completed_wait_predecessor_ns: u64,
    pub fsync_completion_count: u64,
    pub fsync_completion_batch_count: u64,
    pub retired_cycle_count: u64,
}

#[cfg(feature = "bench")]
const WAL_V8_EXTENT_PENDING_MAX_SAMPLES: usize = 8192;

#[cfg(feature = "bench")]
#[derive(Debug)]
struct BoundedAtomicSampleBuffer {
    next_idx: AtomicU64,
    dropped: AtomicU64,
    // Stores `nanos.saturating_add(1)` so `0` unambiguously means "slot not yet written".
    samples: Box<[AtomicU64]>,
}

#[cfg(feature = "bench")]
impl Default for BoundedAtomicSampleBuffer {
    fn default() -> Self {
        Self::new(WAL_V8_EXTENT_PENDING_MAX_SAMPLES)
    }
}

#[cfg(feature = "bench")]
impl BoundedAtomicSampleBuffer {
    fn new(capacity: usize) -> Self {
        let mut samples = Vec::with_capacity(capacity);
        samples.resize_with(capacity, || AtomicU64::new(0));
        Self {
            next_idx: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            samples: samples.into_boxed_slice(),
        }
    }

    fn record(&self, nanos: u64) {
        let cap = self.samples.len() as u64;
        if self.next_idx.load(std::sync::atomic::Ordering::Relaxed) >= cap {
            self.dropped
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return;
        }
        let idx = self
            .next_idx
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if idx < cap {
            self.samples[idx as usize].store(
                nanos.saturating_add(1),
                std::sync::atomic::Ordering::Release,
            );
        } else {
            self.dropped
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn reset(&self) {
        let count = (self.next_idx.swap(0, std::sync::atomic::Ordering::AcqRel) as usize)
            .min(self.samples.len());
        self.dropped.store(0, std::sync::atomic::Ordering::Relaxed);
        for slot in &self.samples[..count] {
            slot.store(0, std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn samples(&self) -> Vec<u64> {
        let count = (self.next_idx.load(std::sync::atomic::Ordering::Acquire) as usize)
            .min(self.samples.len());
        let mut out = Vec::with_capacity(count);
        for slot in &self.samples[..count] {
            let encoded = slot.load(std::sync::atomic::Ordering::Acquire);
            if encoded > 0 {
                out.push(encoded - 1);
            }
        }
        out
    }

    fn dropped(&self) -> u64 {
        self.dropped.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Cumulative wall-clock timing for write-path phases.
/// All durations are in nanoseconds, stored as atomics for lock-free updates.
///
/// Profiling counters are only updated when the `bench` feature is enabled.
/// Without the feature, the struct is still present (for API compatibility)
/// but the hot path has zero profiling overhead.
#[cfg(feature = "bench")]
pub(crate) fn wal_v8_seq_hit_rate_diag_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        matches!(
            std::env::var("TOYKV_BENCH_V8_SEQ_HIT_RATE_DIAG").as_deref(),
            std::result::Result::Ok("1" | "true")
        )
    })
}

#[derive(Debug, Default)]
pub struct WriteProfile {
    /// Time building point-batch entries before the MVCC/WAL phase.
    pub batch_build_ns: AtomicU64,
    /// Time waiting for the native preparation permit before MVCC/WAL admission.
    pub native_preparation_wait_ns: AtomicU64,
    /// Count of native preparation permit waits recorded.
    pub native_preparation_wait_count: AtomicU64,
    /// Time waiting for V8 async resource credit before MVCC/WAL preparation.
    pub native_async_credit_wait_ns: AtomicU64,
    /// Count of V8 async resource credit waits recorded.
    pub native_async_credit_wait_count: AtomicU64,
    pub direct_tokio_point_count: AtomicU64,
    pub direct_tokio_prep_ns: AtomicU64,
    pub direct_tokio_sequencer_wait_ns: AtomicU64,
    pub direct_tokio_sequencer_hold_ns: AtomicU64,
    pub direct_tokio_sequencer_batch_count: AtomicU64,
    pub direct_tokio_sequencer_batch_items_total: AtomicU64,
    pub direct_tokio_sequencer_batch_size_max: AtomicU64,
    pub direct_tokio_sequencer_singleton_batch_count: AtomicU64,
    pub direct_tokio_sequencer_queue_wait_ns: AtomicU64,
    pub direct_tokio_sequencer_leader_handoff_count: AtomicU64,
    pub direct_tokio_data_submit_ns: AtomicU64,
    pub direct_tokio_reclaim_dispatches: AtomicU64,
    pub direct_tokio_extent_miss_dispatches: AtomicU64,
    pub direct_tokio_extent_coalesced_waits: AtomicU64,
    pub direct_tokio_extent_wait_ns: AtomicU64,
    pub direct_tokio_producer_submit_completion_gap_ns: AtomicU64,
    pub direct_tokio_last_submit_epoch_ns: AtomicU64,
    pub wal_v8_point_buf_prealloc_hit_count: AtomicU64,
    pub wal_v8_point_buf_prealloc_permit_exhausted_count: AtomicU64,
    pub wal_v8_point_buf_prealloc_ineligible_count: AtomicU64,
    pub wal_v8_in_lock_data_buf_alloc_count: AtomicU64,
    pub wal_v8_in_lock_data_buf_prealloc_used_count: AtomicU64,
    pub wal_v8_extent_policy_fast_path_hit_count: AtomicU64,
    pub wal_v8_extent_policy_slow_path_lookahead_count: AtomicU64,
    pub wal_v8_extent_policy_slow_path_fallocate_only_count: AtomicU64,
    pub wal_v8_extent_pending_entered_count: AtomicU64,
    pub wal_v8_extent_pending_lock_contended_count: AtomicU64,
    pub wal_v8_extent_pending_background_wait_count: AtomicU64,
    pub wal_v8_extent_pending_wake_count: AtomicU64,
    pub wal_v8_extent_pending_bg_failure_wake_count: AtomicU64,
    pub wal_v8_extent_pending_timer_fallback_count: AtomicU64,
    pub wal_v8_extent_pending_to_ready_ns_total: AtomicU64,
    pub wal_v8_extent_pending_to_ready_samples: AtomicU64,
    pub wal_v8_extent_ready_to_retry_ns_total: AtomicU64,
    pub wal_v8_extent_ready_to_retry_samples: AtomicU64,
    pub wal_v8_extent_lock_wait_to_retry_ns_total: AtomicU64,
    pub wal_v8_extent_lock_wait_to_retry_samples: AtomicU64,
    pub wal_v8_sync_extent_prepare_count: AtomicU64,
    pub wal_v8_sync_extent_prepare_ns: AtomicU64,
    /// Cumulative maximum synchronous extent preparation duration since the last
    /// `WriteProfile::reset()`.
    pub wal_v8_sync_extent_prepare_max_ns: AtomicU64,
    pub wal_v8_credit_transfer_wait_calls: AtomicU64,
    pub wal_v8_credit_transfer_wait_yields: AtomicU64,
    pub wal_v8_credit_transfer_wait_ns: AtomicU64,
    pub wal_v8_detached_slack_wait_calls: AtomicU64,
    pub wal_v8_detached_slack_wait_yields: AtomicU64,
    pub wal_v8_detached_slack_wait_ns: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_extent_bg_pending_to_ready_ns_vec: BoundedAtomicSampleBuffer,
    #[cfg(feature = "bench")]
    wal_v8_extent_bg_ready_to_retry_ns_vec: BoundedAtomicSampleBuffer,
    #[cfg(feature = "bench")]
    wal_v8_extent_lock_wait_to_retry_ns_vec: BoundedAtomicSampleBuffer,
    /// Count of `put_async` calls routed to blocking batch fallback.
    pub async_point_blocking_batch_count: AtomicU64,
    /// Count of `put_async` calls routed to blocking Point Put (`blocking_point`).
    pub async_point_blocking_point_count: AtomicU64,
    /// Count of `put_async` calls routed to native V8 async Point Put.
    pub async_point_native_count: AtomicU64,
    /// Time in MVCC `write_batch_wal_only`, including internal-key encoding and WAL append.
    pub mvcc_wal_only_ns: AtomicU64,
    /// Time in `Wal::put_batch` / `Wal::put_key_batch`.
    pub wal_write_ns: AtomicU64,
    /// Time validating WAL batch entry lengths and computing encoded size.
    pub wal_validate_ns: AtomicU64,
    /// Time preparing WAL direct buffers before byte encoding.
    pub wal_prepare_ns: AtomicU64,
    /// Time encoding WAL batch bytes into an aligned direct buffer.
    pub wal_encode_ns: AtomicU64,
    /// Time writing WAL batch entries into the direct buffer.
    pub wal_encode_entries_ns: AtomicU64,
    /// Time computing WAL batch CRC and writing the header.
    pub wal_encode_crc_header_ns: AtomicU64,
    /// Time padding and finalizing the encoded WAL direct buffer.
    pub wal_encode_finish_ns: AtomicU64,
    /// Time enqueuing encoded WAL buffers for group commit.
    pub wal_enqueue_ns: AtomicU64,
    /// Time in `Wal::sync` (BufWriter flush + `fsync`).
    pub wal_sync_ns: AtomicU64,
    /// Time submitting and waiting for WAL write SQEs.
    pub wal_submit_ns: AtomicU64,
    /// Time blocked acquiring the submission ring's mutex. A queueing cost,
    /// not work: with one commit group in flight it should be near zero, and
    /// it is the first thing a concurrent-submission design would grow.
    pub wal_ring_lock_ns: AtomicU64,
    /// Time building and pushing the group's write SQEs.
    pub wal_sqe_fill_ns: AtomicU64,
    /// Time inside `submit_and_wait`: submission plus the wait for the group's
    /// writes to complete. The wait is the part parallel submissions could
    /// overlap, and the part no faster submit can remove.
    pub wal_uring_enter_ns: AtomicU64,
    /// Time reaping the group's completion events after the wait returns.
    pub wal_cqe_reap_ns: AtomicU64,
    /// Completion events reaped, to check against the buffers submitted.
    pub wal_cqe_count: AtomicU64,
    /// Maximum write groups outstanding at once in the software pipeline.
    pub wal_inflight_groups_max: AtomicU64,
    /// Cross-segment V8 ticket-window wait and occupancy counters (populated under `bench`).
    pub wal_v8_ticket_window_full_wait_requests: AtomicU64,
    pub wal_v8_ticket_window_full_wait_count: AtomicU64,
    pub wal_v8_ticket_window_full_wait_ns: AtomicU64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_grant_batches: AtomicU64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_grants: AtomicU64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_grant_batch_max: AtomicU64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_unclaimed_sum: AtomicU64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_unclaimed_max: AtomicU64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_grant_to_poll_ns: AtomicU64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_grant_polls: AtomicU64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_tickets_sampled_sum: AtomicU64,
    #[cfg(feature = "bench")]
    pub wal_v8_inflight_histogram: [AtomicU64; 11],
    pub wal_v8_inflight_tickets_max: AtomicU64,
    pub wal_v8_inflight_tickets_event_sampled_occupancy_sum: AtomicU64,
    pub wal_v8_inflight_tickets_event_sampled_occupancy_samples: AtomicU64,
    /// Maximum submitted write SQEs whose CQEs had not yet been consumed.
    /// This is a software metric, not the block device queue depth.
    pub wal_outstanding_write_sqes_max: AtomicU64,
    /// Number of fdatasync attempts and total groups covered by those syncs.
    pub wal_sync_count: AtomicU64,
    pub wal_sync_groups_total: AtomicU64,
    /// Number of queued groups for which a worker wake was requested.
    /// Requests may be skipped while the worker is active or coalesced into
    /// one eventfd write, so this is not a count of syscalls or worker wakeups.
    pub wal_worker_eventfd_notifications: AtomicU64,
    /// Number of eventfd write syscalls used to signal queued worker commands.
    pub wal_worker_eventfd_writes: AtomicU64,
    /// CQE drain cycles that queued at least one direct completion.
    #[cfg(feature = "bench")]
    wal_worker_completion_notification_cycles: AtomicU64,
    /// Finished groups per cycle in buckets 0, 1, 2, 3–4, 5–8, and 9+.
    #[cfg(feature = "bench")]
    wal_worker_finished_groups_per_cycle_histogram: [AtomicU64; 6],
    /// Nonempty worker CQE drain cycles.
    #[cfg(feature = "bench")]
    wal_worker_completion_cycles: AtomicU64,
    /// CQEs offered to completion processing in those cycles.
    #[cfg(feature = "bench")]
    wal_worker_completion_cqes: AtomicU64,
    /// Groups finished during CQE drain processing.
    #[cfg(feature = "bench")]
    wal_worker_completion_finished_groups: AtomicU64,
    /// Permits released during CQE drains, each taking the group slots lock once.
    #[cfg(feature = "bench")]
    wal_worker_completion_permit_releases: AtomicU64,
    /// Group submissions that encountered slot backpressure.
    #[cfg(feature = "bench")]
    pub(crate) wal_worker_group_slot_waits: AtomicU64,
    /// Time spent extending WAL preallocation, kept separate from write time.
    pub wal_preallocation_ns: AtomicU64,
    /// Time from the previous group releasing `submitting` to the next leader
    /// entering the commit path, wake-up included.
    ///
    /// This is an inter-group gap, not the handoff on its own: the release stamp
    /// is taken whether or not a buffer is pending, so an interval in which the
    /// queue is empty - the next write's own memtable and encode work, at one
    /// writer - is inside this number too. Only the part of it that is
    /// leader-to-leader is what a dedicated submitter would remove.
    pub wal_group_gap_ns: AtomicU64,
    /// Time from a leader entering the commit path to pushing its first SQE:
    /// draining the pending queue, waiting out the solo-peer spin, and the
    /// group accounting.
    pub wal_leader_prepare_ns: AtomicU64,
    /// Time spent in the WAL fdatasync syscall.
    pub wal_fdatasync_ns: AtomicU64,
    /// Time followers spend waiting for the leader to publish durability.
    pub wal_follower_wait_ns: AtomicU64,
    /// Number of times a follower entered the WAL durability wait path.
    pub wal_follower_wait_calls: AtomicU64,
    /// Number of condvar waits performed by WAL followers.
    pub wal_follower_condvar_waits: AtomicU64,
    /// Number of follower wait attempts that had to retry leadership.
    pub wal_follower_retry_loops: AtomicU64,
    /// Time inserting into the SkipMap + bloom filter.
    pub memtable_insert_ns: AtomicU64,
    /// Time checking value kind metadata while publishing to the memtable.
    pub memtable_publish_ttl_check_ns: AtomicU64,
    /// Time decoding internal keys back to user keys for bloom hashing.
    pub memtable_publish_decode_ns: AtomicU64,
    /// Time hashing and inserting published keys into the memtable bloom filter.
    pub memtable_publish_bloom_ns: AtomicU64,
    /// Time copying/inserting published key-value entries into the SkipMap.
    pub memtable_publish_map_ns: AtomicU64,
    /// Time preparing owned key-value bytes before SkipMap insertion.
    pub memtable_publish_copy_ns: AtomicU64,
    /// Time inside SkipMap insertion after owned bytes are ready.
    pub memtable_publish_skipmap_ns: AtomicU64,
    /// Time updating approximate-size accounting for published entries.
    pub memtable_publish_accounting_ns: AtomicU64,
    /// Time the WAL commit leader spends extending the PITR seal accumulator
    /// after a group's data is durable. This is serialized across writers like
    /// the submit itself, and on the v5 path it hashes every batch's aligned
    /// buffer into the segment digest, so it is the enabled path's largest
    /// unaccounted foreground cost.
    pub pitr_seal_append_ns: AtomicU64,
    /// WAL bytes the seal accumulator actually hashed. The digest rules skip a
    /// batch's alignment padding, so this is what the seal's cost is proportional
    /// to - not the segment's length, which the padding dominates.
    pub pitr_seal_bytes: AtomicU64,
    /// Canonical entry bytes fed to the v8 producer-side BLAKE3 digest.
    pub wal_v8_payload_hash_bytes: AtomicU64,
    /// Time spent in v8 producer-side entry-stream BLAKE3 updates/finalization.
    pub wal_v8_payload_hash_cpu_ns: AtomicU64,
    /// Time hashing each v8 logical batch header and entry digest into its batch digest.
    pub wal_v8_header_batch_hash_cpu_ns: AtomicU64,
    /// Time spent folding fixed-size v8 prefix links in ticket order.
    pub wal_v8_ordered_link_hash_cpu_ns: AtomicU64,
    /// Canonical entry bytes reread by a separate post-encoding cryptographic pass.
    pub wal_v8_post_encode_hash_reread_bytes: AtomicU64,
    /// Tickets included in the sampled v8 digest CPU timings.
    pub wal_v8_cpu_timing_sampled_tickets: AtomicU64,
    /// Point requests encoded directly into their final DATA frame.
    pub wal_v8_point_direct_frame_encoded: AtomicU64,
    /// Durable tickets retired via the consolidated unpinned fast path.
    pub retire_durable_fast_path_count: AtomicU64,
    /// Durable tickets that fell back to pinned retirement due to remaining buffer pins.
    pub retire_durable_pinned_fallback_count: AtomicU64,
    /// Owner batches flushed during durable reservation retirement.
    pub retire_owner_batch_count: AtomicU64,
    /// Histogram of owner batch lengths (`1`, `2..=4`, `5..=8`, `9..=16`, `17..=32`, `33..=64`,
    /// `65..=128`, `129+`).
    pub retire_owner_batch_len_hist: [AtomicU64; 8],
    /// Retire calls whose `extracted` buffer spilled onto the heap (always 0 after R3).
    pub retire_extracted_spills: AtomicU64,
    /// Retire calls whose `batch_ops` buffer spilled onto the heap (always 0 after R3).
    pub retire_batch_ops_spills: AtomicU64,
    /// Number of times the reusable `extracted` retirement scratch Vec grew capacity.
    pub retire_extracted_grows: AtomicU64,
    /// Number of times the reusable `batch_ops` retirement scratch Vec grew capacity.
    pub retire_batch_ops_grows: AtomicU64,
    /// Retire calls whose `items` repack SmallVec spilled (always 0 after R1).
    pub retire_items_spills: AtomicU64,
    /// Owner switches observed while grouping fast-path reservations.
    pub retire_owner_switches: AtomicU64,
    /// Total entries passed to ledger durable retirement.
    pub retire_ledger_entries: AtomicU64,
    /// Cursor single-frame Point tickets that merged digest and frame-ready publication.
    pub merged_digest_frames_ready_count: AtomicU64,
    /// Ordered single-frame DATA tickets submitted directly via the pending-map bypass.
    pub ordered_single_frame_submit_count: AtomicU64,
    /// Ordered single-frame fast-path fallbacks: ticket != next_ticket.
    pub fallback_out_of_order_count: AtomicU64,
    /// Ordered single-frame fast-path fallbacks: pending map non-empty.
    pub fallback_pending_nonempty_count: AtomicU64,
    /// Ordered single-frame fast-path fallbacks: physical file offset gap (FRONTIER gap).
    pub fallback_frontier_gap_count: AtomicU64,
    /// Ordered single-frame fast-path fallbacks: packer active.
    pub fallback_packing_count: AtomicU64,
    /// Ordered single-frame fast-path fallbacks: multi-frame or unaligned buffer.
    pub fallback_multi_frame_count: AtomicU64,
    /// V8 DATA WriteGroup size histogram buckets (tickets per group).
    pub v8_data_group_size_1_count: AtomicU64,
    pub v8_data_group_size_2_count: AtomicU64,
    pub v8_data_group_size_3_4_count: AtomicU64,
    pub v8_data_group_size_5_8_count: AtomicU64,
    pub v8_data_group_size_9_16_count: AtomicU64,
    pub v8_data_group_size_17_plus_count: AtomicU64,
    /// Aggregate time in v8 Leader's synchronous positional DATA write calls.
    /// Parallel mode uses the shared worker's submission/CQE counters instead.
    pub wal_v8_data_write_call_ns: AtomicU64,
    /// DATA submission HOL episodes with ready successors behind a missing head.
    pub wal_v8_data_submit_hol_episodes: AtomicU64,
    /// Wall time spent with ready successors behind a missing head.
    pub wal_v8_data_submit_hol_wait_ns: AtomicU64,
    /// Successor-ticket wait, integrating ready successors over each HOL episode.
    pub wal_v8_data_submit_hol_successor_ticket_wait_ns: AtomicU64,
    /// Maximum ready successors observed behind a missing head.
    pub wal_v8_data_submit_hol_max_successors: AtomicU64,
    /// Digest-ready tickets that waited for their ordered prefix predecessor.
    pub wal_v8_digest_order_hol_tickets: AtomicU64,
    /// Time digest-ready tickets waited for their ordered prefix predecessor.
    pub wal_v8_digest_order_hol_wait_ns: AtomicU64,
    /// DATA-complete tickets held behind an earlier ticket without DATA completion.
    pub wal_v8_data_completion_hol_tickets: AtomicU64,
    /// Time DATA-complete tickets waited behind an earlier ticket without DATA completion.
    pub wal_v8_data_completion_hol_wait_ns: AtomicU64,
    /// Number of WAL commit groups that reached fdatasync.
    pub wal_commit_groups: AtomicU64,
    /// Number of WAL commit groups that only contained one pending buffer.
    pub wal_commit_solo_groups: AtomicU64,
    /// Total pending buffers drained across all WAL commit groups.
    pub wal_commit_buffers: AtomicU64,
    /// Total aligned bytes submitted across all WAL commit groups.
    pub wal_commit_bytes: AtomicU64,
    /// Maximum pending buffers drained by one WAL commit group.
    pub wal_commit_max_buffers: AtomicU64,
    /// Maximum aligned bytes submitted by one WAL commit group.
    pub wal_commit_max_bytes: AtomicU64,
    /// DATA worker-group ticket-count buckets for benchmark reporting.
    pub wal_worker_group_size_one_ticket: AtomicU64,
    pub wal_worker_group_size_two_tickets: AtomicU64,
    pub wal_worker_group_size_three_to_four_tickets: AtomicU64,
    pub wal_worker_group_size_five_to_eight_tickets: AtomicU64,
    pub wal_worker_group_size_nine_or_more_tickets: AtomicU64,
    /// Number of successfully written embedded v7 FRONTIER frames.
    pub wal_frontier_writes: AtomicU64,
    /// Aligned bytes written for embedded v7 FRONTIER frames.
    pub wal_frontier_bytes: AtomicU64,
    /// Time writing embedded v7 FRONTIER frames.
    pub wal_frontier_write_ns: AtomicU64,
    /// Number of bounded completion-receive calls made while coalescing WAL syncs.
    pub wal_sync_coalesce_wait_calls: AtomicU64,
    /// Time blocked waiting for additional admitted groups before a sync.
    pub wal_sync_coalesce_wait_ns: AtomicU64,
    /// Number of write operations profiled.
    pub op_count: AtomicU64,
    /// Per-fdatasync detail for paired WAL pipeline benchmarks.
    #[cfg(feature = "bench")]
    wal_sync_observations: Mutex<Vec<WalSyncObservation>>,
    /// Enables per-SQE synchronization tracking for explicit diagnostic runs.
    #[cfg(feature = "bench")]
    wal_sync_diagnostics_enabled: AtomicBool,
    /// Enables opt-in V8 ordering HOL diagnostics for benchmark runs.
    #[cfg(feature = "bench")]
    wal_hol_diagnostics_enabled: AtomicBool,
    /// Sample one request per N io_uring user_data values for worker completion
    /// handoff timing. Zero disables the timeline without adding timestamps to worker groups.
    #[cfg(feature = "bench")]
    wal_v8_completion_timeline_sample_every: AtomicU64,
    /// Bounded worker-result handoff samples shared by V7 and V8 Parallel.
    #[cfg(feature = "bench")]
    wal_completion_handoff_timeline: Mutex<Vec<WalCompletionHandoffObservation>>,
    #[cfg(feature = "bench")]
    wal_completion_handoff_timeline_dropped_samples: AtomicU64,
    /// Bounded samples spanning DATA submission through durable publication.
    #[cfg(feature = "bench")]
    wal_v8_completion_timeline: Mutex<Vec<WalV8CompletionTimelineObservation>>,
    #[cfg(feature = "bench")]
    wal_v8_completion_timeline_dropped_samples: AtomicU64,
    /// Interval for sampled durability phase diagnostics. Zero disables all
    /// phase and follower timestamps.
    #[cfg(feature = "bench")]
    wal_v8_durability_sample_every: AtomicU64,
    /// Interval for sampled Point ticket CPU attribution. Zero disables all
    /// attribution clocks and observations.
    #[cfg(feature = "bench")]
    wal_cpu_attribution_sample_every: AtomicU64,
    #[cfg(feature = "bench")]
    wal_data_submit_sequence: AtomicU64,
    #[cfg(feature = "bench")]
    wal_data_submit_selected: AtomicU64,
    #[cfg(feature = "bench")]
    wal_data_submit_dropped: AtomicU64,
    #[cfg(feature = "bench")]
    wal_data_submit_samples: Mutex<Vec<(bool, [u64; crate::wal::data_submit_cpu::PHASES])>>,

    #[cfg(feature = "bench")]
    wal_cpu_attribution_generation: AtomicU64,
    #[cfg(feature = "bench")]
    wal_cpu_attribution_sequence: AtomicU64,
    #[cfg(feature = "bench")]
    wal_cpu_attribution_selected_samples: AtomicU64,
    #[cfg(feature = "bench")]
    wal_cpu_attribution_dropped_samples: AtomicU64,
    #[cfg(feature = "bench")]
    wal_cpu_attribution_observations: Mutex<Vec<WalCpuAttributionObservation>>,
    #[cfg(feature = "bench")]
    wal_cpu_thread_generation: AtomicU64,
    #[cfg(feature = "bench")]
    wal_cpu_thread_sample_sequences: [AtomicU64; 3],
    #[cfg(feature = "bench")]
    wal_cpu_thread_observations: Mutex<Vec<WalCpuThreadObservation>>,
    #[cfg(feature = "bench")]
    wal_cpu_thread_dropped_samples: AtomicU64,
    #[cfg(feature = "bench")]
    producer_stage_probe_kind: AtomicU8,
    #[cfg(feature = "bench")]
    producer_stage_probe_sample_every: AtomicU64,
    #[cfg(feature = "bench")]
    producer_stage_probe_generation: AtomicU64,
    #[cfg(feature = "bench")]
    producer_stage_probe_sequence: AtomicU64,
    #[cfg(feature = "bench")]
    producer_stage_probe_selected_samples: AtomicU64,
    #[cfg(feature = "bench")]
    producer_stage_probe_dropped_samples: AtomicU64,
    #[cfg(feature = "bench")]
    producer_stage_probe_samples_ns: Mutex<Vec<u64>>,
    #[cfg(feature = "bench")]
    wal_v8_durability_driver_attempt_count: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_durability_empty_driver_attempt_count: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_durability_advance_attempt_count: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_durability_completed_advance_sequence: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_acquire_stats:
        [AtomicU64; WalV8AcquireCounter::RegistrySpilledRegistrations as usize + 1],
    #[cfg(feature = "bench")]
    wal_v8_durability_phases: Mutex<Vec<WalV8DurabilityPhaseObservation>>,
    #[cfg(feature = "bench")]
    wal_v8_durability_phase_dropped_samples: AtomicU64,
    /// Sampled caller-side ACK stages correlated by V8 ticket.
    #[cfg(feature = "bench")]
    wal_v8_ack_observations: Mutex<Vec<WalV8AckObservation>>,
    #[cfg(feature = "bench")]
    wal_v8_ack_dropped_samples: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_follower_waits: Mutex<Vec<WalV8FollowerWaitObservation>>,
    #[cfg(feature = "bench")]
    wal_v8_follower_wait_dropped_samples: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_publish_notify_all_count: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_publish_notify_skipped_count: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_driver_drop_notify_all_count: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_driver_drop_notify_one_count: AtomicU64,
    /// Remaining reservations in the bounded Point-write ordering trace.
    #[cfg(feature = "bench")]
    commit_order_trace_remaining: AtomicU64,
    #[cfg(feature = "bench")]
    commit_order_trace_accepting: AtomicBool,
    #[cfg(feature = "bench")]
    commit_order_trace_cutoff_commit_ts: AtomicU64,
    #[cfg(feature = "bench")]
    commit_order_trace_limit: AtomicU64,
    #[cfg(feature = "bench")]
    commit_order_trace_dropped_records: AtomicU64,
    #[cfg(feature = "bench")]
    commit_order_trace: Mutex<CommitOrderTraceState>,
    #[cfg(feature = "bench")]
    origin: std::sync::OnceLock<Instant>,
    #[cfg(feature = "bench")]
    wal_v8_durability_cycle_trace_enabled: AtomicBool,
    #[cfg(feature = "bench")]
    wal_v8_client_resume_sample_every: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_durability_cycles: Mutex<Vec<WalV8DurabilityCycleRecord>>,
    #[cfg(feature = "bench")]
    wal_v8_durability_cycles_dropped: AtomicU64,
    #[cfg(feature = "bench")]
    pub(crate) wal_v8_durability_cycle_trace_hook_ns: AtomicU64,
    #[cfg(feature = "bench")]
    pub(crate) wal_v8_durability_cycle_trace_hook_count: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_client_resumes: Mutex<Vec<WalV8ClientRequestRecord>>,
    #[cfg(feature = "bench")]
    wal_v8_client_resumes_dropped: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_client_resumes_total_observed: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_client_resumes_slow_count: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_fsync_cqe_backlog_samples: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_fsync_cqe_ready_tickets_sum: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_fsync_cqe_inflight_data_sqes_sum: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_fsync_cqe_empty_queue_count: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_window_active_ns: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_window_full_ns: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_max_unretired_cycles: AtomicU64,
    #[cfg(feature = "bench")]
    wal_v8_max_inflight_fsyncs: AtomicU64,
    #[cfg(feature = "bench")]
    pub(crate) wal_v8_max_submitted_inflight_fsyncs: AtomicU64,
    #[cfg(feature = "bench")]
    pub(crate) wal_v8_dual_fsync_inflight_ns: AtomicU64,
    #[cfg(feature = "bench")]
    pub(crate) wal_v8_dual_fsync_cycle_count: AtomicU64,
    #[cfg(feature = "bench")]
    pub(crate) wal_v8_completed_wait_predecessor_ns: AtomicU64,
    #[cfg(feature = "bench")]
    pub(crate) wal_v8_fsync_completion_count: AtomicU64,
    #[cfg(feature = "bench")]
    pub(crate) wal_v8_fsync_completion_batch_count: AtomicU64,
    #[cfg(feature = "bench")]
    pub(crate) wal_v8_retired_cycle_count: AtomicU64,
}

/// One logical `fdatasync` call and the WAL progress observed while it ran.
/// Ticket frontiers are exclusive: a target of `N` covers tickets below `N`.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalSyncObservation {
    pub captured_target: u64,
    /// Durable ticket frontier at the moment the next durability target was selected.
    /// Prefix counts below are measured from this exclusive ticket boundary.
    pub decision_ticket_start: Option<u64>,
    /// CLOCK_MONOTONIC timestamp for the sync-selection snapshot.
    pub sync_decision_monotonic_ns: Option<u64>,
    pub written_frontier_start: u64,
    pub written_frontier_end: u64,
    /// Number of unresolved tickets admitted when a v7/v8 parallel durability
    /// group was selected. Other WAL formats leave this at zero.
    pub admitted_ticket_count: u64,
    /// Contiguous admitted prefix with producer frames ready at sync selection,
    /// measured from `decision_ticket_start`. `None` means this path does not
    /// expose the prefix snapshot.
    pub frames_ready_prefix_tickets: Option<u64>,
    /// Contiguous admitted prefix whose DATA I/O had completed at sync
    /// selection, measured from `decision_ticket_start`.
    pub data_complete_prefix_tickets: Option<u64>,
    /// First admitted ticket outside the contiguous DATA-complete prefix at
    /// this decision snapshot. This is the ticket whose completion can extend
    /// the observed DATA prefix.
    pub data_hol_blocker_ticket: Option<u64>,
    pub data_hol_blocker_frames_ready: Option<bool>,
    pub data_hol_blocker_digest_folded: Option<bool>,
    pub data_hol_blocker_data_write_elapsed_ns: Option<u64>,
    /// Contiguous prefix eligible for the selected durability operation,
    /// measured from `decision_ticket_start`.
    pub durability_ready_prefix_tickets: Option<u64>,
    /// Bytes held by v8 preflight reservations that have not finished encoding.
    pub v8_preparation_reserved_bytes: u64,
    /// Whether there is an admitted ticket beyond the selected v7/v8 group.
    pub next_ticket_present: bool,
    /// Whether the first admitted ticket beyond the selected group has a
    /// completed producer frame. For v7 this means it is queued in `pending`;
    /// for v8 it is the ticket's `frames_ready` state.
    pub next_ticket_frames_ready: bool,
    pub next_ticket_digest_folded: bool,
    pub next_ticket_data_complete: bool,
    /// Elapsed time since the next v8 producer began publishing DATA to the
    /// ordered submitter. This is not physical I/O latency; other formats and
    /// tickets not yet queued leave it unset.
    pub next_ticket_data_write_elapsed_ns: Option<u64>,
    pub write_sqes_submitted: u64,
    pub write_cqes_completed: u64,
    pub groups_completed: u64,
    pub groups_covered: u64,
    /// Ticket count represented by this V8 durability frontier.
    pub tickets_covered: Option<u64>,
    /// Time spent writing the V8 FRONTIER frame before fdatasync.
    pub frontier_write_ns: u64,
    /// Time from observing the latest covered DATA completion to FRONTIER write start.
    /// V8 Parallel observes the completion when its Reaper receives the result.
    pub data_completion_to_frontier_start_ns: Option<u64>,
    /// V8 FRONTIER coalescing budget selected when this advance was eligible.
    pub coalescing_budget_us: Option<u64>,
    /// Whether coalescing entered its condition wait for this advance.
    pub coalescing_waited: Option<bool>,
    /// Elapsed time in the coalescing call, including condition-variable overhead.
    pub coalescing_wait_ns: Option<u64>,
    /// Ready and admitted ticket counts on each side of the coalescing call.
    pub ready_tickets_before_coalescing: Option<u64>,
    pub ready_tickets_after_coalescing: Option<u64>,
    pub ready_tickets_gained_during_coalescing: Option<u64>,
    pub admitted_tickets_before_coalescing: Option<u64>,
    pub admitted_tickets_after_coalescing: Option<u64>,
    /// fdatasync duration (retained under its historical name for compatibility).
    pub duration_ns: u64,
    pub succeeded: bool,
}

/// Which V8 durability driver produced a `WalV8DurabilityCycleRecord`.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WalV8DurabilityDriverKind {
    #[default]
    Segment,
    WorkerLocal,
}

/// Slow-wait threshold (500 µs) above which every V8 client wait is recorded in
/// `WalV8ClientRequestRecord`.
#[cfg(feature = "bench")]
pub const WAL_V8_CLIENT_SLOW_WAIT_THRESHOLD_NS: u64 = 500_000;

/// Unified T0–T7 durability-cycle trace record for RFC 035 U1a/U1b.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalV8DurabilityCycleRecord {
    pub driver: WalV8DurabilityDriverKind,
    pub segment_incarnation: [u8; 16],
    pub cycle_id: u64,
    pub ticket_start: u64,
    pub ticket_end: u64,
    pub t0_first_data_cqe_observed_ns: Option<u64>,
    pub t0_last_data_cqe_observed_ns: Option<u64>,
    pub head_ticket_inputs_ready_ns: Option<u64>,
    pub t1_observed_ready_ns: Option<u64>,
    pub t2_group_selected_ns: Option<u64>,
    pub t3_frontier_submitted_ns: Option<u64>,
    pub t4_frontier_cqe_observed_ns: Option<u64>,
    pub t5_fsync_submitted_ns: Option<u64>,
    pub t6_fsync_cqe_observed_ns: Option<u64>,
    pub t7_durable_published_ns: u64,
    pub prev_cycle_published_ns: Option<u64>,
    pub prev_t7_to_t3_ns: Option<u64>,
    pub wait_prev_cycle_from_head_ticket_inputs_ready_ns: Option<u64>,
    pub wait_prev_cycle_observed_ns: u64,
    pub prev_cycle_overlap_from_t0_ns: u64,
    pub wait_coalesce_ns: u64,
    pub wait_coordinator_retry_ns: u64,
    pub extent_prepare_ns: u64,
    pub wait_t1_to_t2_residual_ns: u64,
    pub t1_to_t2_attribution_overflow: bool,
    pub frontier_overlap_ns: u64,
    pub fsync_turn_wait_ns: u64,
    pub pre_sched_unattributed_wait_ns: u64,
}

/// Sampled (or slow-tail) client durability resume record (`T8`) for RFC 035 U1a/U1b.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalV8ClientRequestRecord {
    pub segment_incarnation: [u8; 16],
    pub ticket: u64,
    pub wait_started_ns: u64,
    pub t8_client_resumed_ns: u64,
    pub wait_ns: u64,
}

/// One sampled V8 DATA request and the group/frontier stages that followed it.
/// Durations are nanoseconds. CQE time is when the userspace worker observed
/// the CQE; `worker_tid` plus `request_id` correlates it with io_uring submit
/// and complete tracepoints.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalV8CompletionTimelineObservation {
    pub group_id: u64,
    pub ticket_start: u64,
    pub ticket_end: u64,
    /// Linux TID that submitted this request to its io_uring instance.
    pub worker_tid: Option<u64>,
    pub request_id: u64,
    pub request_start: u64,
    pub request_end: u64,
    pub submit_to_cqe_observed_ns: u64,
    pub cqe_observed_monotonic_ns: Option<u64>,
    pub group_finished_monotonic_ns: Option<u64>,
    pub cqe_observed_to_group_finished_ns: u64,
    pub group_finished_to_result_send_start_ns: u64,
    pub result_send_start_to_reaper_recv_ns: u64,
    pub reaper_recv_to_data_complete_publish_ns: u64,
    pub data_complete_lock_wait_wall_ns: u64,
    pub data_complete_lock_wait_cpu_ns: u64,
    pub data_complete_lock_hold_wall_ns: u64,
    pub data_complete_lock_hold_cpu_ns: u64,
    pub data_complete_prefix_end_before: u64,
    pub data_complete_prefix_end_after: u64,
    pub hol_blocker_ticket: Option<u64>,
    pub hol_blocker_frames_ready: Option<bool>,
    pub hol_blocker_digest_folded: Option<bool>,
    pub hol_blocker_data_write_elapsed_ns: Option<u64>,
    pub reaper_recv_to_prefix_ready_ns: u64,
    pub prefix_ready_to_durable_ns: u64,
}

/// One sampled worker completion handoff, with identical boundaries for V7
/// and V8 Parallel. Durations are nanoseconds; receiver time is captured as
/// the first operation after the completion channel receive returns.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalCompletionHandoffObservation {
    pub group_id: u64,
    pub ticket_start: u64,
    pub ticket_end: u64,
    pub worker_tid: Option<u64>,
    pub request_id: u64,
    pub request_start: u64,
    pub request_end: u64,
    pub sampled_ticket: Option<u64>,
    /// CLOCK_MONOTONIC timestamp when the sampled ticket's frame became ready.
    pub frame_ready_monotonic_ns: Option<u64>,
    /// CLOCK_MONOTONIC timestamps for the sampled request's SQE, CQE, and
    /// DATA-complete publication. These share a clock with sync decisions.
    pub sqe_submitted_monotonic_ns: Option<u64>,
    pub cqe_observed_monotonic_ns: Option<u64>,
    pub data_complete_published_monotonic_ns: Option<u64>,
    pub frame_ready_to_submit_request_ns: Option<u64>,
    pub submit_request_to_worker_queue_ns: Option<u64>,
    pub worker_queue_to_worker_accept_ns: Option<u64>,
    pub worker_accept_to_sqe_submit_ns: Option<u64>,
    pub submit_to_cqe_observed_ns: u64,
    pub cqe_observed_to_group_finished_ns: u64,
    pub group_finished_to_result_send_start_ns: u64,
    pub result_send_start_to_receiver_ns: u64,
    pub receiver_to_data_complete_publish_ns: Option<u64>,
    pub data_complete_prefix_end_before: Option<u64>,
    pub data_complete_prefix_end_after: Option<u64>,
    pub hol_blocker_ticket: Option<u64>,
    pub publication_phases: Option<WalCompletionPublicationPhases>,
}

/// Sampled lock and state-publication phases for one successful DATA group.
/// V7 and V8 use different completion representations, so format-specific
/// operations remain separately named instead of being presented as directly
/// equivalent work.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalCompletionPublicationPhases {
    pub v7_durability_state_lock_wait_wall_ns: Option<u64>,
    pub v7_durability_state_lock_wait_cpu_ns: Option<u64>,
    pub v8_coordinator_state_lock_wait_wall_ns: Option<u64>,
    pub v8_coordinator_state_lock_wait_cpu_ns: Option<u64>,
    /// V7 inserts a completed group into its ordered completion map.
    pub v7_group_registration_wall_ns: Option<u64>,
    pub v7_group_registration_cpu_ns: Option<u64>,
    /// V8 locates the first ticket in its admitted ticket vector.
    pub v8_ticket_lookup_wall_ns: Option<u64>,
    pub v8_ticket_lookup_cpu_ns: Option<u64>,
    pub v8_ticket_lookup_entries_scanned: Option<u64>,
    /// V8 checks the requested range, frame readiness, and duplicate state.
    pub v8_ticket_validation_wall_ns: Option<u64>,
    pub v8_ticket_validation_cpu_ns: Option<u64>,
    /// V8 marks the group's ticket states data-complete.
    pub v8_data_complete_mark_wall_ns: Option<u64>,
    pub v8_data_complete_mark_cpu_ns: Option<u64>,
    /// V7 advances the contiguous written frontier through completed groups.
    pub v7_written_frontier_advance_wall_ns: Option<u64>,
    pub v7_written_frontier_advance_cpu_ns: Option<u64>,
    /// V8's benchmark-only prefix/HOL bookkeeping; this is not a WAL frontier.
    pub v8_prefix_diagnostic_wall_ns: Option<u64>,
    pub v8_prefix_diagnostic_cpu_ns: Option<u64>,
    /// V8 signals its state and durability condition variables after marking.
    pub v8_notification_wall_ns: Option<u64>,
    pub v8_notification_cpu_ns: Option<u64>,
    /// Number of V8 notify calls made (not the number of threads woken).
    pub v8_notification_calls: Option<u64>,
    pub v7_durability_state_lock_hold_wall_ns: Option<u64>,
    pub v7_durability_state_lock_hold_cpu_ns: Option<u64>,
    pub v8_coordinator_state_lock_hold_wall_ns: Option<u64>,
    pub v8_coordinator_state_lock_hold_cpu_ns: Option<u64>,
}

/// One sampled, actual V8 durability advance. Wall and thread CPU durations
/// are both captured so blocked I/O can be distinguished from CPU work.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalV8DurabilityPhaseObservation {
    pub sample_id: u64,
    pub driver_attempt_sequence: u64,
    pub advance_sequence: u64,
    pub ticket_start: u64,
    pub ticket_end: u64,
    pub tickets_covered: u64,
    pub driver_wall_ns: u64,
    pub driver_cpu_ns: u64,
    pub frontier_lock_wait_ns: u64,
    pub coalescing_wall_ns: u64,
    pub coalescing_cpu_ns: u64,
    /// Active wall time from the detailed wait breakdown; `Some(0)` when no
    /// coalescing call was made, and `None` when a call lacks that breakdown.
    pub coalescing_active_wall_ns: Option<u64>,
    /// Active CPU time from the detailed wait breakdown, with the same
    /// availability semantics as `coalescing_active_wall_ns`.
    pub coalescing_active_cpu_ns: Option<u64>,
    /// Whether the legacy state-lock/condvar wait fields below are populated.
    /// Cursor mode uses progress-token timing fields instead.
    pub coalescing_wait_breakdown_available: bool,
    pub coalescing_budget_us: Option<u64>,
    pub coalescing_progress_wait_wall_ns: Option<u64>,
    pub coalescing_progress_wait_cpu_ns: Option<u64>,
    pub coalescing_completion_drain_wall_ns: Option<u64>,
    pub coalescing_completion_drain_cpu_ns: Option<u64>,
    pub coalescing_coordinator_lock_wait_wall_ns: Option<u64>,
    pub coalescing_coordinator_lock_wait_cpu_ns: Option<u64>,
    pub coalescing_coordinator_lock_hold_wall_ns: Option<u64>,
    pub coalescing_coordinator_lock_hold_cpu_ns: Option<u64>,
    pub coalescing_completion_apply_wall_ns: Option<u64>,
    pub coalescing_completion_apply_cpu_ns: Option<u64>,
    pub coalescing_digest_fold_wall_ns: Option<u64>,
    pub coalescing_digest_fold_cpu_ns: Option<u64>,
    pub coalescing_cursor_advance_wall_ns: Option<u64>,
    pub coalescing_cursor_advance_cpu_ns: Option<u64>,
    pub coalescing_iterations: Option<u64>,
    pub coalescing_ready_tickets_gained: Option<u64>,
    pub coalescing_state_lock_wait_wall_ns: u64,
    pub coalescing_state_lock_wait_cpu_ns: u64,
    pub coalescing_condvar_wait_wall_ns: u64,
    pub coalescing_condvar_wait_cpu_ns: u64,
    pub coalescing_condvar_wait_count: u64,
    pub coalescing_condvar_reacquire_count: u64,
    pub coalescing_condvar_non_timeout_returns: u64,
    pub coalescing_condvar_prefix_growth_returns: u64,
    pub coalescing_condvar_generation_changed_returns: u64,
    pub coalescing_condvar_timeout_returns: u64,
    pub coalescing_loop_check_count: u64,
    pub preparation_wall_ns: u64,
    pub preparation_cpu_ns: u64,
    pub frontier_write_wall_ns: u64,
    pub frontier_write_cpu_ns: u64,
    pub fdatasync_wall_ns: u64,
    pub fdatasync_cpu_ns: u64,
    pub resource_retire_before_publish_wall_ns: u64,
    pub resource_retire_before_publish_cpu_ns: u64,
    pub resource_retire_before_publish_lock_wait_wall_ns: u64,
    pub resource_retire_before_publish_lock_wait_cpu_ns: u64,
    pub resource_retire_before_publish_lock_hold_wall_ns: u64,
    pub resource_retire_before_publish_lock_hold_cpu_ns: u64,
    pub resource_retire_before_publish_tickets: u64,
    pub resource_retire_before_publish_collect_cpu_ns: u64,
    pub resource_retire_before_publish_remove_cpu_ns: u64,
    pub resource_retire_before_publish_release_cpu_ns: u64,
    pub resource_retire_before_publish_finish_cpu_ns: u64,
    pub resource_retire_before_publish_batched_point_credits: bool,
    pub resource_retire_before_publish_point_prefix_detached: bool,
    pub resource_retire_after_publish_wall_ns: u64,
    pub resource_retire_after_publish_cpu_ns: u64,
    pub resource_retire_after_publish_lock_wait_wall_ns: u64,
    pub resource_retire_after_publish_lock_wait_cpu_ns: u64,
    pub resource_retire_after_publish_lock_hold_wall_ns: u64,
    pub resource_retire_after_publish_lock_hold_cpu_ns: u64,
    pub resource_retire_after_publish_tickets: u64,
    pub resource_retire_after_publish_collect_cpu_ns: u64,
    pub resource_retire_after_publish_remove_cpu_ns: u64,
    pub resource_retire_after_publish_finish_cpu_ns: u64,
    pub coordinator_publish_lock_wait_ns: u64,
    pub coordinator_publish_lock_wait_cpu_ns: u64,
    pub coordinator_publish_wall_ns: u64,
    pub coordinator_publish_cpu_ns: u64,
    pub notify_all_wall_ns: u64,
    pub followers_waiting_at_publish: u64,
}

/// Sampled V8 Point-write stages after the durable FRONTIER was published.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalV8AckObservation {
    pub ticket: u64,
    pub durable_publish_to_wal_return_ns: u64,
    pub wal_return_to_memtable_start_ns: u64,
    pub memtable_publish_wall_ns: u64,
    pub mvcc_publish_commit_ts_ns: u64,
    pub wal_return_to_put_return_ns: u64,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy)]
pub(crate) enum WalV8AcquireCounter {
    Calls,
    AlreadyDurable,
    ImmediateDriver,
    FollowersEntered,
    WaitReturns,
    Covered,
    Handoffs,
    Rewaits,
    EntrySamples,
    EntryCpuNs,
    TargetedPublishCycles,
    TargetedPublishWakeups,
    HandoffWakeups,
    HandoffCoveredWakeups,
    PoisonWakeups,
    CloseWakeups,
    WaiterAllocations,
    WaiterReuses,
    RegistryOccupancySum,
    RegistrySpilledRegistrations,
}

/// Sampled CPU attribution for one Point WAL ticket. Durations are captured
/// on the producer thread and do not include time spent by other threads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct WalCpuAttributionObservation {
    pub sample_sequence: u64,
    pub wal_version: u8,
    pub commit_ts: Option<u64>,
    pub ticket: Option<u64>,
    /// True when a batch-admission combiner executed sequencer-locked admission on
    /// behalf of this waiter thread; sequencer hold and admission substage timings
    /// are then unmeasured on this producer thread rather than zero-cost.
    pub admitted_by_combiner_delegate: bool,
    pub entry_count: u64,
    pub input_build_wall_ns: u64,
    pub input_build_cpu_ns: u64,
    pub preflight_wall_ns: u64,
    pub preflight_cpu_ns: u64,
    pub point_buffer_preallocation_wall_ns: u64,
    pub point_buffer_preallocation_cpu_ns: u64,
    /// Multi-lane async point admission mutex acquisition, before the global sequencer.
    pub lane_admission_wait_wall_ns: u64,
    pub lane_admission_wait_cpu_ns: u64,
    pub sequencer_wait_wall_ns: u64,
    pub sequencer_wait_cpu_ns: u64,
    pub sequencer_hold_wall_ns: u64,
    pub sequencer_hold_cpu_ns: u64,
    pub commit_setup_wall_ns: u64,
    pub commit_setup_cpu_ns: u64,
    pub commit_setup_check_routable_wall_ns: u64,
    pub commit_setup_check_routable_cpu_ns: u64,
    pub commit_setup_recorded_at_wall_ns: u64,
    pub commit_setup_recorded_at_cpu_ns: u64,
    pub commit_setup_reserve_ts_wall_ns: u64,
    pub commit_setup_reserve_ts_cpu_ns: u64,
    pub admission_wall_ns: u64,
    pub admission_cpu_ns: u64,
    /// Producer admission sub-stages below are populated only for sampled V8 Point admission
    /// operations (`AdmissionSubstageScope`); they have a different denominator from
    /// process-wide `alloc_diagnostics` and all-call-site `mutex_lock_diagnostics`.
    /// Time spent reserving WAL resource ledger/owner quota.
    pub admit_reserve_resources_wall_ns: u64,
    pub admit_reserve_resources_cpu_ns: u64,
    /// Time spent acquiring the preallocated or freshly allocated DATA buffer.
    pub admit_data_buffer_acquire_wall_ns: u64,
    pub admit_data_buffer_acquire_cpu_ns: u64,
    /// Time spent entering coordinator state (including capacity wait/checks) through acquiring
    /// the frontier allocator lock.
    pub admit_coordinator_enter_and_alloc_lock_wall_ns: u64,
    pub admit_coordinator_enter_and_alloc_lock_cpu_ns: u64,
    /// Time spent inside deferred ticket allocation (`admit_deferred_ticket`).
    pub admit_deferred_alloc_wall_ns: u64,
    pub admit_deferred_alloc_cpu_ns: u64,
    /// Time spent inside the admission `register` callback (including extent preparation).
    pub admit_register_callback_wall_ns: u64,
    pub admit_register_callback_cpu_ns: u64,
    /// Time spent initializing the progress ring, pushing `TicketState`, and signaling waiters.
    pub admit_ticket_publish_and_signal_wall_ns: u64,
    pub admit_ticket_publish_and_signal_cpu_ns: u64,
    /// Time spent dropping `DurabilityStateGuard` on admission exit.
    pub admit_state_drop_wall_ns: u64,
    pub admit_state_drop_cpu_ns: u64,
    /// Time spent locking and updating `ticket_resources` when registration is not deferred.
    pub admit_ticket_resources_wall_ns: u64,
    pub admit_ticket_resources_cpu_ns: u64,
    /// Time spent constructing `WalV8FrameJob` (cloning coordinator/io/ticket_resources/profile).
    pub admit_frame_job_construct_wall_ns: u64,
    pub admit_frame_job_construct_cpu_ns: u64,
    /// Time spent in `finish_v8_parallel_admission` (atomic `fetch_max` + `pitr_reserved_end`
    /// lock).
    pub admit_wal_finish_wall_ns: u64,
    pub admit_wal_finish_cpu_ns: u64,
    pub frame_finish_wall_ns: u64,
    pub frame_finish_cpu_ns: u64,
    pub v8_logical_encode_wall_ns: u64,
    pub v8_logical_encode_cpu_ns: u64,
    pub v8_digest_ready_wall_ns: u64,
    pub v8_digest_ready_cpu_ns: u64,
    pub v8_frame_encode_wall_ns: u64,
    pub v8_frame_encode_cpu_ns: u64,
    pub v8_frames_ready_submit_wall_ns: u64,
    pub v8_frames_ready_submit_cpu_ns: u64,
    pub producer_total_wall_ns: u64,
    pub producer_total_cpu_ns: u64,
    pub completed: bool,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub(crate) enum WalCpuThreadRole {
    IoWorkerCompletionProcessing = 0,
    V8CompletionReaper = 1,
    V7DurabilityCoordinator = 2,
}

#[cfg(feature = "bench")]
impl WalCpuThreadRole {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::IoWorkerCompletionProcessing => "io_worker_completion_processing",
            Self::V8CompletionReaper => "v8_completion_reaper",
            Self::V7DurabilityCoordinator => "v7_durability_coordinator",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct WalCpuThreadObservation {
    pub sample_sequence: u64,
    pub role: &'static str,
    pub thread_cpu_ns: u64,
    pub wall_ns: u64,
    pub work_items: u64,
    pub completed: bool,
}

/// Selects a single producer or MemTable publish stage for low-overhead
/// monotonic `Instant::now()` sampling without nested `CLOCK_THREAD_CPUTIME_ID`
/// timers.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ProducerStageProbe {
    FrameFinishTotal = 1,
    FrameLogicalEncode = 2,
    FrameEncodeOrTakeLogical = 3,
    FrameCoordinatorPublish = 4,
    FrameTicketResources = 5,
    FrameIoPublish = 6,
    MemtablePublishTotal = 7,
    MemtableDecodeKey = 8,
    MemtableBloom = 9,
    MemtableCopyBytes = 10,
    MemtableSkiplistInsert = 11,
    MemtableAccounting = 12,
    MvccPublishCommitTs = 13,
}

#[cfg(feature = "bench")]
impl ProducerStageProbe {
    pub const ALL_NAMES: &'static [&'static str] = &[
        "frame_finish_total",
        "frame_logical_encode",
        "frame_encode_or_take_logical",
        "frame_coordinator_publish",
        "frame_ticket_resources",
        "frame_io_publish",
        "memtable_publish_total",
        "memtable_decode_key",
        "memtable_bloom",
        "memtable_copy_bytes",
        "memtable_skiplist_insert",
        "memtable_accounting",
        "mvcc_publish_commit_ts",
    ];

    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "frame_finish_total" => Some(Self::FrameFinishTotal),
            "frame_logical_encode" => Some(Self::FrameLogicalEncode),
            "frame_encode_or_take_logical" => Some(Self::FrameEncodeOrTakeLogical),
            "frame_coordinator_publish" => Some(Self::FrameCoordinatorPublish),
            "frame_ticket_resources" => Some(Self::FrameTicketResources),
            "frame_io_publish" => Some(Self::FrameIoPublish),
            "memtable_publish_total" => Some(Self::MemtablePublishTotal),
            "memtable_decode_key" => Some(Self::MemtableDecodeKey),
            "memtable_bloom" => Some(Self::MemtableBloom),
            "memtable_copy_bytes" => Some(Self::MemtableCopyBytes),
            "memtable_skiplist_insert" => Some(Self::MemtableSkiplistInsert),
            "memtable_accounting" => Some(Self::MemtableAccounting),
            "mvcc_publish_commit_ts" => Some(Self::MvccPublishCommitTs),
            _ => None,
        }
    }

    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::FrameFinishTotal),
            2 => Some(Self::FrameLogicalEncode),
            3 => Some(Self::FrameEncodeOrTakeLogical),
            4 => Some(Self::FrameCoordinatorPublish),
            5 => Some(Self::FrameTicketResources),
            6 => Some(Self::FrameIoPublish),
            7 => Some(Self::MemtablePublishTotal),
            8 => Some(Self::MemtableDecodeKey),
            9 => Some(Self::MemtableBloom),
            10 => Some(Self::MemtableCopyBytes),
            11 => Some(Self::MemtableSkiplistInsert),
            12 => Some(Self::MemtableAccounting),
            13 => Some(Self::MvccPublishCommitTs),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FrameFinishTotal => "frame_finish_total",
            Self::FrameLogicalEncode => "frame_logical_encode",
            Self::FrameEncodeOrTakeLogical => "frame_encode_or_take_logical",
            Self::FrameCoordinatorPublish => "frame_coordinator_publish",
            Self::FrameTicketResources => "frame_ticket_resources",
            Self::FrameIoPublish => "frame_io_publish",
            Self::MemtablePublishTotal => "memtable_publish_total",
            Self::MemtableDecodeKey => "memtable_decode_key",
            Self::MemtableBloom => "memtable_bloom",
            Self::MemtableCopyBytes => "memtable_copy_bytes",
            Self::MemtableSkiplistInsert => "memtable_skiplist_insert",
            Self::MemtableAccounting => "memtable_accounting",
            Self::MvccPublishCommitTs => "mvcc_publish_commit_ts",
        }
    }
}

/// Snapshot of samples collected by [`ProducerStageProbe`].
#[cfg(feature = "bench")]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct ProducerStageProbeSnapshot {
    pub stage: &'static str,
    pub sample_every: u64,
    pub operations_seen: u64,
    pub selected_samples: u64,
    pub dropped_samples: u64,
    pub samples_ns: Vec<u64>,
}

/// RAII monotonic timer for one synchronous single-stage producer probe.
#[cfg(feature = "bench")]
pub(crate) struct ProducerStageProbeGuard<'a> {
    profile: &'a WriteProfile,
    generation: u64,
    started: Instant,
}

#[cfg(feature = "bench")]
impl Drop for ProducerStageProbeGuard<'_> {
    fn drop(&mut self) {
        let elapsed_ns = self.started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        self.profile
            .record_stage_probe_ns(self.generation, elapsed_ns);
    }
}

/// `Copy` token for an `.await`-spanning single-stage monotonic probe so no
/// [`WriteProfile`] reference or `arc_swap::Guard` is held across `.await`.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug)]
pub(crate) struct ProducerStageProbePending {
    generation: u64,
    started: Instant,
}

/// Token allowing an async producer path to mark an already-recorded
/// attribution sample as completed after an `.await` without holding a
/// [`WriteProfile`] guard or thread-CPU timer across the suspension point.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WalCpuAttributionPendingCompletion {
    generation: u64,
    sample_sequence: u64,
    index: usize,
}

/// One sampled producer operation. Dropping the guard records both successful
/// and incomplete samples, so an error cannot silently remove a selected
/// sample from the report.
#[cfg(feature = "bench")]
pub(crate) struct WalCpuAttributionSample<'a> {
    profile: &'a WriteProfile,
    generation: u64,
    recorded: bool,
    pub(crate) observation: WalCpuAttributionObservation,
    #[cfg(feature = "bench")]
    wall_started: Instant,
    #[cfg(feature = "bench")]
    cpu_started: u64,
}

#[cfg(feature = "bench")]
impl WalCpuAttributionSample<'_> {
    pub(crate) fn mark_completed(&mut self) {
        self.observation.completed = true;
    }

    /// Finalizes producer wall/CPU timings and records the sample immediately
    /// before an `.await`, returning a generation-fenced token so post-await
    /// completion can update `completed` without holding the sample guard.
    pub(crate) fn finish_before_await(mut self) -> Option<WalCpuAttributionPendingCompletion> {
        self.observation.producer_total_wall_ns =
            self.wall_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        self.observation.producer_total_cpu_ns =
            crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(self.cpu_started);
        self.recorded = true;
        let index = self
            .profile
            .record_wal_cpu_attribution(self.generation, self.observation)?;
        Some(WalCpuAttributionPendingCompletion {
            generation: self.generation,
            sample_sequence: self.observation.sample_sequence,
            index,
        })
    }
}

#[cfg(feature = "bench")]
impl Drop for WalCpuAttributionSample<'_> {
    fn drop(&mut self) {
        if self.recorded {
            return;
        }
        #[cfg(feature = "bench")]
        {
            self.observation.producer_total_wall_ns =
                self.wall_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            self.observation.producer_total_cpu_ns =
                crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(self.cpu_started);
            let _ = self
                .profile
                .record_wal_cpu_attribution(self.generation, self.observation);
        }
    }
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct AdmissionSubstageAttribution {
    pub reserve_resources_wall_ns: u64,
    pub reserve_resources_cpu_ns: u64,
    pub data_buffer_acquire_wall_ns: u64,
    pub data_buffer_acquire_cpu_ns: u64,
    pub coordinator_enter_and_alloc_lock_wall_ns: u64,
    pub coordinator_enter_and_alloc_lock_cpu_ns: u64,
    pub deferred_alloc_wall_ns: u64,
    pub deferred_alloc_cpu_ns: u64,
    pub register_callback_wall_ns: u64,
    pub register_callback_cpu_ns: u64,
    pub ticket_publish_and_signal_wall_ns: u64,
    pub ticket_publish_and_signal_cpu_ns: u64,
    pub state_drop_wall_ns: u64,
    pub state_drop_cpu_ns: u64,
    pub ticket_resources_wall_ns: u64,
    pub ticket_resources_cpu_ns: u64,
    pub frame_job_construct_wall_ns: u64,
    pub frame_job_construct_cpu_ns: u64,
    pub wal_finish_wall_ns: u64,
    pub wal_finish_cpu_ns: u64,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug)]
pub(crate) enum AdmissionSubstage {
    ReserveResources,
    DataBufferAcquire,
    CoordinatorEnterAndAllocLock,
    DeferredAlloc,
    RegisterCallback,
    TicketPublishAndSignal,
    StateDrop,
    TicketResources,
    FrameJobConstruct,
    WalFinishAdmission,
}

#[cfg(feature = "bench")]
thread_local! {
    static ADMISSION_SUBSTAGE_ATTRIBUTION: std::cell::Cell<Option<AdmissionSubstageAttribution>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(feature = "bench")]
pub(crate) struct AdmissionSubstageScope {
    previous: Option<AdmissionSubstageAttribution>,
    finished: bool,
}

#[cfg(feature = "bench")]
impl AdmissionSubstageScope {
    pub(crate) fn enter() -> Self {
        let previous =
            ADMISSION_SUBSTAGE_ATTRIBUTION.with(|cell| cell.replace(Some(Default::default())));
        Self {
            previous,
            finished: false,
        }
    }

    pub(crate) fn finish(mut self) -> AdmissionSubstageAttribution {
        self.finished = true;
        let previous = self.previous.take();
        ADMISSION_SUBSTAGE_ATTRIBUTION
            .with(|cell| cell.replace(previous))
            .unwrap_or_default()
    }
}

#[cfg(feature = "bench")]
impl Drop for AdmissionSubstageScope {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let previous = self.previous.take();
        ADMISSION_SUBSTAGE_ATTRIBUTION.with(|cell| cell.set(previous));
    }
}

#[cfg(feature = "bench")]
pub(crate) struct AdmissionSubstageTimer {
    stage: AdmissionSubstage,
    started: Option<(Instant, u64)>,
}

#[cfg(feature = "bench")]
impl AdmissionSubstageTimer {
    #[inline]
    pub(crate) fn start(stage: AdmissionSubstage) -> Self {
        let active = ADMISSION_SUBSTAGE_ATTRIBUTION.with(|cell| cell.get().is_some());
        Self {
            stage,
            started: active.then(|| (Instant::now(), crate::wal::v8::digest::thread_cpu_time_ns())),
        }
    }

    #[inline]
    pub(crate) fn finish(self) {
        let Some((wall_started, cpu_started)) = self.started else {
            return;
        };
        let wall_ns = wall_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let cpu_ns = crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(cpu_started);
        ADMISSION_SUBSTAGE_ATTRIBUTION.with(|cell| {
            if let Some(mut stats) = cell.get() {
                match self.stage {
                    AdmissionSubstage::ReserveResources => {
                        stats.reserve_resources_wall_ns =
                            stats.reserve_resources_wall_ns.saturating_add(wall_ns);
                        stats.reserve_resources_cpu_ns =
                            stats.reserve_resources_cpu_ns.saturating_add(cpu_ns);
                    }
                    AdmissionSubstage::DataBufferAcquire => {
                        stats.data_buffer_acquire_wall_ns =
                            stats.data_buffer_acquire_wall_ns.saturating_add(wall_ns);
                        stats.data_buffer_acquire_cpu_ns =
                            stats.data_buffer_acquire_cpu_ns.saturating_add(cpu_ns);
                    }
                    AdmissionSubstage::CoordinatorEnterAndAllocLock => {
                        stats.coordinator_enter_and_alloc_lock_wall_ns = stats
                            .coordinator_enter_and_alloc_lock_wall_ns
                            .saturating_add(wall_ns);
                        stats.coordinator_enter_and_alloc_lock_cpu_ns = stats
                            .coordinator_enter_and_alloc_lock_cpu_ns
                            .saturating_add(cpu_ns);
                    }
                    AdmissionSubstage::DeferredAlloc => {
                        stats.deferred_alloc_wall_ns =
                            stats.deferred_alloc_wall_ns.saturating_add(wall_ns);
                        stats.deferred_alloc_cpu_ns =
                            stats.deferred_alloc_cpu_ns.saturating_add(cpu_ns);
                    }
                    AdmissionSubstage::RegisterCallback => {
                        stats.register_callback_wall_ns =
                            stats.register_callback_wall_ns.saturating_add(wall_ns);
                        stats.register_callback_cpu_ns =
                            stats.register_callback_cpu_ns.saturating_add(cpu_ns);
                    }
                    AdmissionSubstage::TicketPublishAndSignal => {
                        stats.ticket_publish_and_signal_wall_ns = stats
                            .ticket_publish_and_signal_wall_ns
                            .saturating_add(wall_ns);
                        stats.ticket_publish_and_signal_cpu_ns = stats
                            .ticket_publish_and_signal_cpu_ns
                            .saturating_add(cpu_ns);
                    }
                    AdmissionSubstage::StateDrop => {
                        stats.state_drop_wall_ns = stats.state_drop_wall_ns.saturating_add(wall_ns);
                        stats.state_drop_cpu_ns = stats.state_drop_cpu_ns.saturating_add(cpu_ns);
                    }
                    AdmissionSubstage::TicketResources => {
                        stats.ticket_resources_wall_ns =
                            stats.ticket_resources_wall_ns.saturating_add(wall_ns);
                        stats.ticket_resources_cpu_ns =
                            stats.ticket_resources_cpu_ns.saturating_add(cpu_ns);
                    }
                    AdmissionSubstage::FrameJobConstruct => {
                        stats.frame_job_construct_wall_ns =
                            stats.frame_job_construct_wall_ns.saturating_add(wall_ns);
                        stats.frame_job_construct_cpu_ns =
                            stats.frame_job_construct_cpu_ns.saturating_add(cpu_ns);
                    }
                    AdmissionSubstage::WalFinishAdmission => {
                        stats.wal_finish_wall_ns = stats.wal_finish_wall_ns.saturating_add(wall_ns);
                        stats.wal_finish_cpu_ns = stats.wal_finish_cpu_ns.saturating_add(cpu_ns);
                    }
                }
                cell.set(Some(stats));
            }
        });
    }
}

#[cfg(feature = "bench")]
pub(crate) struct WalCpuThreadSample {
    profile: Arc<WriteProfile>,
    generation: u64,
    observation: WalCpuThreadObservation,
    wall_started: Instant,
    cpu_started: u64,
}

#[cfg(feature = "bench")]
impl WalCpuThreadSample {
    pub(crate) fn set_work_items(&mut self, work_items: u64) {
        self.observation.work_items = work_items;
    }

    pub(crate) fn mark_completed(&mut self) {
        self.observation.completed = true;
    }
}

#[cfg(feature = "bench")]
impl Drop for WalCpuThreadSample {
    fn drop(&mut self) {
        self.observation.wall_ns =
            self.wall_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        self.observation.thread_cpu_ns =
            crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(self.cpu_started);
        self.profile
            .record_wal_cpu_thread_observation(self.generation, self.observation);
    }
}

/// One event in a bounded Point-write ordering trace.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CommitOrderTraceEvent {
    /// Recorder order, used only to break equal-timestamp ties.
    pub sequence: u64,
    pub monotonic_ns: u64,
    pub thread_id: u64,
}

/// Cross-stage events associated with one commit timestamp and WAL ticket.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CommitOrderTraceObservation {
    pub commit_ts: u64,
    pub wal_ticket: Option<u64>,
    pub frontier_ticket_end: Option<u64>,
    pub timestamp_reserved: Option<CommitOrderTraceEvent>,
    pub wal_ticket_admitted: Option<CommitOrderTraceEvent>,
    pub durable_frontier_published: Option<CommitOrderTraceEvent>,
    pub wal_return: Option<CommitOrderTraceEvent>,
    pub memtable_publish_complete: Option<CommitOrderTraceEvent>,
    pub mvcc_publication_entry: Option<CommitOrderTraceEvent>,
    pub mvcc_publication_complete: Option<CommitOrderTraceEvent>,
    pub put_return: Option<CommitOrderTraceEvent>,
}

/// Bounded snapshot of cross-stage Point-write ordering events.
#[cfg(feature = "bench")]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CommitOrderTraceSnapshot {
    pub limit: u64,
    pub selected_records: u64,
    pub dropped_records: u64,
    pub dropped_frontier_events: u64,
    pub incomplete_records: u64,
    pub records: Vec<CommitOrderTraceObservation>,
}

#[cfg(feature = "bench")]
#[derive(Debug, Default)]
struct CommitOrderTraceState {
    next_event_sequence: u64,
    records: std::collections::BTreeMap<u64, CommitOrderTraceObservation>,
    ticket_to_commit_ts: std::collections::BTreeMap<u64, u64>,
    durable_frontier_events: Vec<(u64, u64, CommitOrderTraceEvent)>,
    dropped_frontier_events: u64,
}

#[cfg(feature = "bench")]
impl CommitOrderTraceState {
    fn next_event(&mut self, monotonic_ns: u64, thread_id: u64) -> CommitOrderTraceEvent {
        self.next_event_sequence = self.next_event_sequence.saturating_add(1);

        CommitOrderTraceEvent {
            sequence: self.next_event_sequence,
            monotonic_ns,
            thread_id,
        }
    }
}

#[cfg(all(feature = "bench", target_os = "linux"))]
pub(crate) fn benchmark_monotonic_ns() -> u64 {
    let mut timestamp = std::mem::MaybeUninit::<libc::timespec>::uninit();
    // SAFETY: `timestamp` points to writable storage for `clock_gettime`.
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, timestamp.as_mut_ptr()) } != 0 {
        return 0;
    }

    // SAFETY: `clock_gettime` initialized the timestamp after returning zero.
    let timestamp = unsafe { timestamp.assume_init() };
    (timestamp.tv_sec as u64)
        .saturating_mul(1_000_000_000)
        .saturating_add(timestamp.tv_nsec as u64)
}

#[cfg(all(feature = "bench", target_os = "linux"))]
fn benchmark_thread_id() -> u64 {
    // SAFETY: `gettid` takes no pointer arguments and returns the calling thread ID.
    unsafe { libc::syscall(libc::SYS_gettid) as u64 }
}

#[cfg(all(feature = "bench", not(target_os = "linux")))]
pub(crate) fn benchmark_monotonic_ns() -> u64 {
    0
}

#[cfg(all(feature = "bench", not(target_os = "linux")))]
fn benchmark_thread_id() -> u64 {
    0
}

/// Aggregate counters for one opt-in V8 durability sampling run.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalV8DurabilityDiagnosticCounts {
    /// Driver loop iterations entered while sampling was enabled.
    pub driver_attempts: u64,
    /// Driver attempts that found no ready ticket prefix.
    pub empty_driver_attempts: u64,
    /// Non-empty advance cycles started, including cycles that later failed.
    pub advance_attempts: u64,
    /// Advances successfully published as durable.
    pub completed_advances: u64,
    /// Successfully retained phase observations.
    pub sampled_advances: u64,
    /// Selected phase observations not retained due to a failed cycle or sample cap.
    pub dropped_samples: u64,
    /// `durable_published.notify_all()` calls from `publish_durable_frontier_with_metrics` while
    /// sampling was enabled.
    pub waiter_allocations: u64,
    pub waiter_reuses: u64,
    pub registry_occupancy_sum: u64,
    pub registry_spilled_registrations: u64,
    pub targeted_publish_cycles: u64,
    pub targeted_publish_wakeups: u64,
    pub handoff_wakeups: u64,
    pub handoff_covered_wakeups: u64,
    pub poison_wakeups: u64,
    pub close_wakeups: u64,
    pub publish_notify_all_count: u64,
    /// Skipped `publish_durable_frontier_with_metrics` wakeups when no parked follower was covered
    /// while sampling was enabled.
    pub publish_notify_skipped_count: u64,
    /// `durable_published.notify_all()` calls from `WalV8DurabilityDriver::drop` while sampling
    /// was enabled.
    pub driver_drop_notify_all_count: u64,
    /// `durable_published.notify_one()` handoffs from `WalV8DurabilityDriver::drop` while sampling
    /// was enabled.
    pub driver_drop_notify_one_count: u64,
    pub durability_acquire_calls: u64,
    pub already_durable_returns: u64,
    pub immediate_driver_elections: u64,
    pub followers_entered: u64,
    pub follower_wait_returns: u64,
    pub follower_covered_returns: u64,
    pub follower_driver_handoffs: u64,
    pub follower_rewaits: u64,
    pub entry_cpu_samples: u64,
    pub entry_cpu_ns: u64,
}

/// One sampled caller that waited for the current V8 durability driver.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalV8FollowerWaitObservation {
    pub sample_id: u64,
    pub requested_ticket_end: u64,
    pub durable_ticket_end_on_resume: u64,
    pub coordinator_lock_wait_ns: u64,
    pub coordinator_lock_wait_cpu_ns: u64,
    pub total_wait_wall_ns: u64,
    pub total_wait_cpu_ns: u64,
    pub condvar_wait_count: u64,
    pub notify_to_resume_ns: Option<u64>,
    pub followers_woken_by_last_notify: u64,
}

impl WriteProfile {
    /// Hard limit for opt-in commit-order trace records retained by a benchmark run.
    pub const MAX_COMMIT_ORDER_TRACE_RECORDS: u64 = 16_384;

    /// Sample at the same admission and retirement events as the inflight sum.
    /// Histogram buckets cover 0, 1, 2–3, 4–7, …, 256–511 and 512+ tickets.
    #[cfg(feature = "bench")]
    pub(crate) fn record_v8_credit_occupancy(&self, credits: usize, admitted: usize) {
        use std::sync::atomic::Ordering;
        let bucket = (usize::BITS - admitted.leading_zeros()).min(10) as usize;
        self.wal_v8_inflight_histogram[bucket].fetch_add(1, Ordering::Relaxed);
        self.wal_v8_credit_tickets_sampled_sum
            .fetch_add(credits as u64, Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn validate_v8_progress_ring_compatibility(&self) -> Result<()> {
        anyhow::ensure!(
            !self.wal_hol_diagnostics_enabled(),
            "V8 HOL diagnostics are not supported with the progress ring"
        );
        anyhow::ensure!(
            self.wal_v8_completion_timeline_sample_every() == 0,
            "V8 completion timeline diagnostics are not supported with the progress ring"
        );
        Ok(())
    }

    #[cfg(feature = "bench")]
    pub(crate) fn configure_commit_order_trace(&self, limit: u64) {
        self.commit_order_trace_accepting
            .store(false, std::sync::atomic::Ordering::Release);
        let mut trace = self.commit_order_trace.lock();
        trace.next_event_sequence = 0;
        trace.records.clear();
        trace.ticket_to_commit_ts.clear();
        trace.durable_frontier_events.clear();
        trace.dropped_frontier_events = 0;
        self.commit_order_trace_dropped_records
            .store(0, std::sync::atomic::Ordering::Relaxed);
        self.commit_order_trace_cutoff_commit_ts
            .store(0, std::sync::atomic::Ordering::Relaxed);
        self.commit_order_trace_limit
            .store(limit, std::sync::atomic::Ordering::Relaxed);
        self.commit_order_trace_remaining
            .store(limit, std::sync::atomic::Ordering::Relaxed);
        self.commit_order_trace_accepting
            .store(limit > 0, std::sync::atomic::Ordering::Release);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_commit_order_timestamp_reserved(&self, commit_ts: u64) {
        if !self
            .commit_order_trace_accepting
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return;
        }

        let remaining = match self.commit_order_trace_remaining.try_update(
            std::sync::atomic::Ordering::AcqRel,
            std::sync::atomic::Ordering::Acquire,
            |remaining| remaining.checked_sub(1),
        ) {
            std::result::Result::Ok(remaining) => remaining,
            std::result::Result::Err(_) => {
                self.commit_order_trace_accepting
                    .store(false, std::sync::atomic::Ordering::Release);
                return;
            }
        };

        let monotonic_ns = benchmark_monotonic_ns();
        let thread_id = benchmark_thread_id();
        let mut trace = self.commit_order_trace.lock();
        let event = trace.next_event(monotonic_ns, thread_id);
        let observation = CommitOrderTraceObservation {
            commit_ts,
            timestamp_reserved: Some(event),
            ..CommitOrderTraceObservation::default()
        };
        if trace.records.insert(commit_ts, observation).is_some() {
            self.commit_order_trace_dropped_records
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        self.commit_order_trace_cutoff_commit_ts
            .fetch_max(commit_ts, std::sync::atomic::Ordering::Release);
        if remaining == 1 {
            self.commit_order_trace_accepting
                .store(false, std::sync::atomic::Ordering::Release);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_commit_order_ticket_admitted(&self, commit_ts: u64, ticket: u64) {
        if !self.commit_order_trace_contains(commit_ts) {
            return;
        }

        let monotonic_ns = benchmark_monotonic_ns();
        let thread_id = benchmark_thread_id();
        let mut trace = self.commit_order_trace.lock();
        let event = trace.next_event(monotonic_ns, thread_id);
        let durable_event = trace
            .durable_frontier_events
            .iter()
            .find(|(ticket_start, ticket_end, _)| *ticket_start <= ticket && ticket < *ticket_end)
            .map(|(_, ticket_end, durable_event)| (*ticket_end, *durable_event));
        if let Some(observation) = trace.records.get_mut(&commit_ts) {
            observation.wal_ticket = Some(ticket);
            observation.wal_ticket_admitted = Some(event);
            if let Some((ticket_end, durable_event)) = durable_event {
                observation.frontier_ticket_end = Some(ticket_end);
                observation.durable_frontier_published = Some(durable_event);
            }
            trace.ticket_to_commit_ts.insert(ticket, commit_ts);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_commit_order_wal_return(&self, commit_ts: u64, ticket: u64) {
        if !self.commit_order_trace_contains(commit_ts) {
            return;
        }

        let monotonic_ns = benchmark_monotonic_ns();
        let thread_id = benchmark_thread_id();
        let mut trace = self.commit_order_trace.lock();
        let event = trace.next_event(monotonic_ns, thread_id);
        if let Some(observation) = trace.records.get_mut(&commit_ts)
            && observation.wal_ticket == Some(ticket)
        {
            observation.wal_return = Some(event);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_commit_order_memtable_publish_complete(&self, commit_ts: u64) {
        self.record_commit_order_stage(commit_ts, |observation, event| {
            observation.memtable_publish_complete = Some(event);
        });
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_commit_order_mvcc_publication_entry(&self, commit_ts: u64) {
        self.record_commit_order_stage(commit_ts, |observation, event| {
            observation.mvcc_publication_entry = Some(event);
        });
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_commit_order_mvcc_publication_complete(&self, commit_ts: u64) {
        self.record_commit_order_stage(commit_ts, |observation, event| {
            observation.mvcc_publication_complete = Some(event);
        });
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_commit_order_put_return(&self, commit_ts: u64) {
        self.record_commit_order_stage(commit_ts, |observation, event| {
            observation.put_return = Some(event);
        });
    }

    #[cfg(feature = "bench")]
    fn record_commit_order_stage(
        &self,
        commit_ts: u64,
        update: impl FnOnce(&mut CommitOrderTraceObservation, CommitOrderTraceEvent),
    ) {
        if !self.commit_order_trace_contains(commit_ts) {
            return;
        }

        let monotonic_ns = benchmark_monotonic_ns();
        let thread_id = benchmark_thread_id();
        let mut trace = self.commit_order_trace.lock();
        let event = trace.next_event(monotonic_ns, thread_id);
        if let Some(observation) = trace.records.get_mut(&commit_ts) {
            update(observation, event);
        }
    }

    #[cfg(feature = "bench")]
    fn commit_order_trace_contains(&self, commit_ts: u64) -> bool {
        let cutoff = self
            .commit_order_trace_cutoff_commit_ts
            .load(std::sync::atomic::Ordering::Acquire);

        commit_ts > 0
            && commit_ts <= cutoff
            && self
                .commit_order_trace_limit
                .load(std::sync::atomic::Ordering::Relaxed)
                > 0
    }

    /// Record the durable frontier transition before waking WAL waiters.
    #[cfg(feature = "bench")]
    pub(crate) fn record_commit_order_frontier_published(
        &self,
        ticket_start: u64,
        ticket_end: u64,
    ) {
        if ticket_start >= ticket_end
            || self
                .commit_order_trace_limit
                .load(std::sync::atomic::Ordering::Relaxed)
                == 0
        {
            return;
        }

        let monotonic_ns = benchmark_monotonic_ns();
        let thread_id = benchmark_thread_id();
        let mut trace = self.commit_order_trace.lock();
        let has_mapped_ticket = trace
            .ticket_to_commit_ts
            .range(ticket_start..ticket_end)
            .next()
            .is_some();
        let has_unadmitted_record = trace
            .records
            .values()
            .any(|record| record.wal_ticket.is_none());
        if !has_mapped_ticket && !has_unadmitted_record {
            return;
        }

        let event = trace.next_event(monotonic_ns, thread_id);
        if has_unadmitted_record {
            if trace.durable_frontier_events.len() < Self::MAX_COMMIT_ORDER_TRACE_RECORDS as usize {
                trace
                    .durable_frontier_events
                    .push((ticket_start, ticket_end, event));
            } else {
                trace.dropped_frontier_events = trace.dropped_frontier_events.saturating_add(1);
            }
        }
        let CommitOrderTraceState {
            records,
            ticket_to_commit_ts,
            ..
        } = &mut *trace;
        for (_, commit_ts) in ticket_to_commit_ts.range(ticket_start..ticket_end) {
            if let Some(observation) = records.get_mut(commit_ts)
                && observation.durable_frontier_published.is_none()
            {
                observation.frontier_ticket_end = Some(ticket_end);
                observation.durable_frontier_published = Some(event);
            }
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn commit_order_trace_snapshot(&self) -> CommitOrderTraceSnapshot {
        let trace = self.commit_order_trace.lock();
        let records = trace.records.values().copied().collect::<Vec<_>>();
        let incomplete_records = records
            .iter()
            .filter(|observation| {
                observation.timestamp_reserved.is_none()
                    || observation.wal_ticket_admitted.is_none()
                    || observation.durable_frontier_published.is_none()
                    || observation.wal_return.is_none()
                    || observation.memtable_publish_complete.is_none()
                    || observation.mvcc_publication_entry.is_none()
                    || observation.mvcc_publication_complete.is_none()
                    || observation.put_return.is_none()
            })
            .count() as u64;

        CommitOrderTraceSnapshot {
            limit: self
                .commit_order_trace_limit
                .load(std::sync::atomic::Ordering::Relaxed),
            selected_records: records.len() as u64,
            dropped_records: self
                .commit_order_trace_dropped_records
                .load(std::sync::atomic::Ordering::Relaxed),
            dropped_frontier_events: trace.dropped_frontier_events,
            incomplete_records,
            records,
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn reset(&self) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_sync_diagnostics_enabled.store(false, o);
        self.wal_hol_diagnostics_enabled.store(false, o);
        self.wal_v8_completion_timeline_sample_every.store(0, o);
        self.wal_v8_durability_sample_every.store(0, o);
        self.wal_cpu_attribution_sample_every.store(0, o);
        self.set_producer_stage_probe(None, 0);
        self.clear_measurements(0);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn reset_measurements(&self) {
        let commit_order_trace_limit = self
            .commit_order_trace_limit
            .load(std::sync::atomic::Ordering::Relaxed);
        self.clear_measurements(commit_order_trace_limit);
    }

    #[cfg(feature = "bench")]
    fn clear_measurements(&self, commit_order_trace_limit: u64) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_data_submit_sequence.store(0, o);
        self.wal_data_submit_samples.lock().clear();
        self.wal_data_submit_selected.store(0, o);
        self.wal_data_submit_dropped.store(0, o);
        self.batch_build_ns.store(0, o);
        self.native_preparation_wait_ns.store(0, o);
        self.native_preparation_wait_count.store(0, o);
        self.native_async_credit_wait_ns.store(0, o);
        self.native_async_credit_wait_count.store(0, o);
        self.direct_tokio_point_count.store(0, o);
        self.direct_tokio_prep_ns.store(0, o);
        self.direct_tokio_sequencer_wait_ns.store(0, o);
        self.direct_tokio_sequencer_hold_ns.store(0, o);
        self.direct_tokio_sequencer_batch_count.store(0, o);
        self.direct_tokio_sequencer_batch_items_total.store(0, o);
        self.direct_tokio_sequencer_batch_size_max.store(0, o);
        self.direct_tokio_sequencer_singleton_batch_count
            .store(0, o);
        self.direct_tokio_sequencer_queue_wait_ns.store(0, o);
        self.direct_tokio_sequencer_leader_handoff_count.store(0, o);
        self.direct_tokio_data_submit_ns.store(0, o);
        self.direct_tokio_reclaim_dispatches.store(0, o);
        self.direct_tokio_extent_miss_dispatches.store(0, o);
        self.direct_tokio_extent_coalesced_waits.store(0, o);
        self.direct_tokio_extent_wait_ns.store(0, o);
        self.direct_tokio_producer_submit_completion_gap_ns
            .store(0, o);
        self.direct_tokio_last_submit_epoch_ns.store(0, o);
        self.wal_v8_point_buf_prealloc_hit_count.store(0, o);
        self.wal_v8_point_buf_prealloc_permit_exhausted_count
            .store(0, o);
        self.wal_v8_point_buf_prealloc_ineligible_count.store(0, o);
        self.wal_v8_in_lock_data_buf_alloc_count.store(0, o);
        self.wal_v8_in_lock_data_buf_prealloc_used_count.store(0, o);
        self.wal_v8_extent_policy_fast_path_hit_count.store(0, o);
        self.wal_v8_extent_policy_slow_path_lookahead_count
            .store(0, o);
        self.wal_v8_extent_policy_slow_path_fallocate_only_count
            .store(0, o);
        self.wal_v8_extent_pending_entered_count.store(0, o);
        self.wal_v8_extent_pending_lock_contended_count.store(0, o);
        self.wal_v8_extent_pending_background_wait_count.store(0, o);
        self.wal_v8_extent_pending_wake_count.store(0, o);
        self.wal_v8_extent_pending_bg_failure_wake_count.store(0, o);
        self.wal_v8_extent_pending_timer_fallback_count.store(0, o);
        self.wal_v8_extent_pending_to_ready_ns_total.store(0, o);
        self.wal_v8_extent_pending_to_ready_samples.store(0, o);
        self.wal_v8_extent_ready_to_retry_ns_total.store(0, o);
        self.wal_v8_extent_ready_to_retry_samples.store(0, o);
        self.wal_v8_extent_lock_wait_to_retry_ns_total.store(0, o);
        self.wal_v8_extent_lock_wait_to_retry_samples.store(0, o);
        self.wal_v8_sync_extent_prepare_count.store(0, o);
        self.wal_v8_sync_extent_prepare_ns.store(0, o);
        self.wal_v8_sync_extent_prepare_max_ns.store(0, o);
        self.wal_v8_credit_transfer_wait_calls.store(0, o);
        self.wal_v8_credit_transfer_wait_yields.store(0, o);
        self.wal_v8_credit_transfer_wait_ns.store(0, o);
        self.wal_v8_detached_slack_wait_calls.store(0, o);
        self.wal_v8_detached_slack_wait_yields.store(0, o);
        self.wal_v8_detached_slack_wait_ns.store(0, o);
        #[cfg(feature = "bench")]
        {
            self.wal_v8_extent_bg_pending_to_ready_ns_vec.reset();
            self.wal_v8_extent_bg_ready_to_retry_ns_vec.reset();
            self.wal_v8_extent_lock_wait_to_retry_ns_vec.reset();
        }
        self.async_point_blocking_batch_count.store(0, o);
        self.async_point_blocking_point_count.store(0, o);
        self.async_point_native_count.store(0, o);
        self.mvcc_wal_only_ns.store(0, o);
        self.wal_write_ns.store(0, o);
        self.wal_validate_ns.store(0, o);
        self.wal_prepare_ns.store(0, o);
        self.wal_encode_ns.store(0, o);
        self.wal_encode_entries_ns.store(0, o);
        self.wal_encode_crc_header_ns.store(0, o);
        self.wal_encode_finish_ns.store(0, o);
        self.wal_enqueue_ns.store(0, o);
        self.wal_sync_ns.store(0, o);
        self.wal_submit_ns.store(0, o);
        self.wal_ring_lock_ns.store(0, o);
        self.wal_sqe_fill_ns.store(0, o);
        self.wal_uring_enter_ns.store(0, o);
        self.wal_cqe_reap_ns.store(0, o);
        self.wal_cqe_count.store(0, o);
        self.wal_inflight_groups_max.store(0, o);
        self.wal_v8_ticket_window_full_wait_requests.store(0, o);
        self.wal_v8_ticket_window_full_wait_count.store(0, o);
        self.wal_v8_ticket_window_full_wait_ns.store(0, o);
        #[cfg(feature = "bench")]
        self.wal_v8_credit_grant_batches.store(0, o);
        #[cfg(feature = "bench")]
        self.wal_v8_credit_grants.store(0, o);
        #[cfg(feature = "bench")]
        self.wal_v8_credit_grant_batch_max.store(0, o);
        #[cfg(feature = "bench")]
        self.wal_v8_credit_unclaimed_sum.store(0, o);
        #[cfg(feature = "bench")]
        self.wal_v8_credit_unclaimed_max.store(0, o);
        #[cfg(feature = "bench")]
        self.wal_v8_credit_grant_to_poll_ns.store(0, o);
        #[cfg(feature = "bench")]
        self.wal_v8_credit_grant_polls.store(0, o);
        #[cfg(feature = "bench")]
        self.wal_v8_credit_tickets_sampled_sum.store(0, o);
        #[cfg(feature = "bench")]
        for bin in &self.wal_v8_inflight_histogram {
            bin.store(0, o);
        }
        self.wal_v8_inflight_tickets_max.store(0, o);
        self.wal_v8_inflight_tickets_event_sampled_occupancy_sum
            .store(0, o);
        self.wal_v8_inflight_tickets_event_sampled_occupancy_samples
            .store(0, o);
        self.wal_outstanding_write_sqes_max.store(0, o);
        self.wal_sync_count.store(0, o);
        self.wal_sync_groups_total.store(0, o);
        #[cfg(feature = "bench")]
        self.wal_sync_observations.lock().clear();
        #[cfg(feature = "bench")]
        self.wal_v8_completion_timeline.lock().clear();
        #[cfg(feature = "bench")]
        self.wal_v8_completion_timeline_dropped_samples.store(0, o);
        #[cfg(feature = "bench")]
        {
            self.wal_completion_handoff_timeline.lock().clear();
            self.wal_completion_handoff_timeline_dropped_samples
                .store(0, o);
            {
                let mut samples = self.wal_cpu_attribution_observations.lock();
                self.wal_cpu_attribution_generation
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.wal_cpu_attribution_sequence
                    .store(0, std::sync::atomic::Ordering::SeqCst);
                self.wal_cpu_attribution_selected_samples
                    .store(0, std::sync::atomic::Ordering::SeqCst);
                self.wal_cpu_attribution_dropped_samples
                    .store(0, std::sync::atomic::Ordering::SeqCst);
                samples.clear();
                self.wal_cpu_attribution_generation
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            {
                let mut samples = self.wal_cpu_thread_observations.lock();
                self.wal_cpu_thread_generation
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                for sequence in &self.wal_cpu_thread_sample_sequences {
                    sequence.store(0, std::sync::atomic::Ordering::SeqCst);
                }
                self.wal_cpu_thread_dropped_samples
                    .store(0, std::sync::atomic::Ordering::SeqCst);
                samples.clear();
                self.wal_cpu_thread_generation
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            self.clear_producer_stage_probe_measurements();
            self.wal_v8_durability_driver_attempt_count.store(0, o);
            self.wal_v8_durability_empty_driver_attempt_count
                .store(0, o);
            self.wal_v8_durability_advance_attempt_count.store(0, o);
            self.wal_v8_durability_completed_advance_sequence
                .store(0, o);
            for counter in &self.wal_v8_acquire_stats {
                counter.store(0, o);
            }
            self.wal_v8_durability_phases.lock().clear();
            self.wal_v8_durability_phase_dropped_samples.store(0, o);
            self.wal_v8_ack_observations.lock().clear();
            self.wal_v8_ack_dropped_samples.store(0, o);
            self.wal_v8_follower_waits.lock().clear();
            self.wal_v8_follower_wait_dropped_samples.store(0, o);
            self.wal_v8_window_active_ns.store(0, o);
            self.wal_v8_window_full_ns.store(0, o);
            self.wal_v8_max_unretired_cycles.store(0, o);
            self.wal_v8_max_inflight_fsyncs.store(0, o);
            self.wal_v8_max_submitted_inflight_fsyncs.store(0, o);
            self.wal_v8_dual_fsync_inflight_ns.store(0, o);
            self.wal_v8_dual_fsync_cycle_count.store(0, o);
            self.wal_v8_completed_wait_predecessor_ns.store(0, o);
            self.wal_v8_fsync_completion_count.store(0, o);
            self.wal_v8_fsync_completion_batch_count.store(0, o);
            self.wal_v8_retired_cycle_count.store(0, o);
            self.configure_commit_order_trace(commit_order_trace_limit);
        }
        self.wal_worker_completion_notification_cycles.store(0, o);
        for bucket in &self.wal_worker_finished_groups_per_cycle_histogram {
            bucket.store(0, o);
        }
        self.wal_worker_completion_cycles.store(0, o);
        self.wal_worker_completion_cqes.store(0, o);
        self.wal_worker_completion_finished_groups.store(0, o);
        self.wal_worker_completion_permit_releases.store(0, o);
        self.wal_worker_group_slot_waits.store(0, o);
        self.wal_worker_eventfd_notifications.store(0, o);
        self.wal_worker_eventfd_writes.store(0, o);
        self.wal_preallocation_ns.store(0, o);
        self.wal_group_gap_ns.store(0, o);
        self.wal_leader_prepare_ns.store(0, o);
        self.wal_fdatasync_ns.store(0, o);
        self.wal_follower_wait_ns.store(0, o);
        self.wal_follower_wait_calls.store(0, o);
        self.wal_follower_condvar_waits.store(0, o);
        self.wal_follower_retry_loops.store(0, o);
        self.memtable_insert_ns.store(0, o);
        self.memtable_publish_ttl_check_ns.store(0, o);
        self.memtable_publish_decode_ns.store(0, o);
        self.memtable_publish_bloom_ns.store(0, o);
        self.memtable_publish_map_ns.store(0, o);
        self.memtable_publish_copy_ns.store(0, o);
        self.memtable_publish_skipmap_ns.store(0, o);
        self.memtable_publish_accounting_ns.store(0, o);
        self.pitr_seal_append_ns.store(0, o);
        self.pitr_seal_bytes.store(0, o);
        self.wal_v8_payload_hash_bytes.store(0, o);
        self.wal_v8_payload_hash_cpu_ns.store(0, o);
        self.wal_v8_header_batch_hash_cpu_ns.store(0, o);
        self.wal_v8_ordered_link_hash_cpu_ns.store(0, o);
        self.wal_v8_post_encode_hash_reread_bytes.store(0, o);
        self.wal_v8_cpu_timing_sampled_tickets.store(0, o);
        self.wal_v8_point_direct_frame_encoded.store(0, o);
        self.retire_durable_fast_path_count.store(0, o);
        self.retire_durable_pinned_fallback_count.store(0, o);
        self.retire_owner_batch_count.store(0, o);
        for slot in &self.retire_owner_batch_len_hist {
            slot.store(0, o);
        }
        self.retire_extracted_spills.store(0, o);
        self.retire_batch_ops_spills.store(0, o);
        self.retire_extracted_grows.store(0, o);
        self.retire_batch_ops_grows.store(0, o);
        self.retire_items_spills.store(0, o);
        self.retire_owner_switches.store(0, o);
        self.retire_ledger_entries.store(0, o);
        self.merged_digest_frames_ready_count.store(0, o);
        self.ordered_single_frame_submit_count.store(0, o);
        self.fallback_out_of_order_count.store(0, o);
        self.fallback_pending_nonempty_count.store(0, o);
        self.fallback_frontier_gap_count.store(0, o);
        self.fallback_packing_count.store(0, o);
        self.fallback_multi_frame_count.store(0, o);
        self.v8_data_group_size_1_count.store(0, o);
        self.v8_data_group_size_2_count.store(0, o);
        self.v8_data_group_size_3_4_count.store(0, o);
        self.v8_data_group_size_5_8_count.store(0, o);
        self.v8_data_group_size_9_16_count.store(0, o);
        self.v8_data_group_size_17_plus_count.store(0, o);
        self.wal_v8_data_write_call_ns.store(0, o);
        self.wal_v8_data_submit_hol_episodes.store(0, o);
        self.wal_v8_data_submit_hol_wait_ns.store(0, o);
        self.wal_v8_data_submit_hol_successor_ticket_wait_ns
            .store(0, o);
        self.wal_v8_data_submit_hol_max_successors.store(0, o);
        self.wal_v8_digest_order_hol_tickets.store(0, o);
        self.wal_v8_digest_order_hol_wait_ns.store(0, o);
        self.wal_v8_data_completion_hol_tickets.store(0, o);
        self.wal_v8_data_completion_hol_wait_ns.store(0, o);
        self.wal_commit_groups.store(0, o);
        self.wal_commit_solo_groups.store(0, o);
        self.wal_commit_buffers.store(0, o);
        self.wal_commit_bytes.store(0, o);
        self.wal_commit_max_buffers.store(0, o);
        self.wal_commit_max_bytes.store(0, o);
        self.wal_worker_group_size_one_ticket.store(0, o);
        self.wal_worker_group_size_two_tickets.store(0, o);
        self.wal_worker_group_size_three_to_four_tickets.store(0, o);
        self.wal_worker_group_size_five_to_eight_tickets.store(0, o);
        self.wal_worker_group_size_nine_or_more_tickets.store(0, o);
        self.wal_frontier_writes.store(0, o);
        self.wal_frontier_bytes.store(0, o);
        self.wal_frontier_write_ns.store(0, o);
        self.wal_sync_coalesce_wait_calls.store(0, o);
        self.wal_sync_coalesce_wait_ns.store(0, o);
        self.op_count.store(0, o);
    }

    pub fn snapshot(&self) -> WriteProfileSnapshot {
        let o = std::sync::atomic::Ordering::Relaxed;

        WriteProfileSnapshot {
            batch_build_ns: self.batch_build_ns.load(o),
            native_preparation_wait_ns: self.native_preparation_wait_ns.load(o),
            native_preparation_wait_count: self.native_preparation_wait_count.load(o),
            native_async_credit_wait_ns: self.native_async_credit_wait_ns.load(o),
            native_async_credit_wait_count: self.native_async_credit_wait_count.load(o),
            direct_tokio_point_count: self.direct_tokio_point_count.load(o),
            direct_tokio_prep_ns: self.direct_tokio_prep_ns.load(o),
            direct_tokio_sequencer_wait_ns: self.direct_tokio_sequencer_wait_ns.load(o),
            direct_tokio_sequencer_hold_ns: self.direct_tokio_sequencer_hold_ns.load(o),
            direct_tokio_sequencer_batch_count: self.direct_tokio_sequencer_batch_count.load(o),
            direct_tokio_sequencer_batch_items_total: self
                .direct_tokio_sequencer_batch_items_total
                .load(o),
            direct_tokio_sequencer_batch_size_max: self
                .direct_tokio_sequencer_batch_size_max
                .load(o),
            direct_tokio_sequencer_singleton_batch_count: self
                .direct_tokio_sequencer_singleton_batch_count
                .load(o),
            direct_tokio_sequencer_queue_wait_ns: self.direct_tokio_sequencer_queue_wait_ns.load(o),
            direct_tokio_sequencer_leader_handoff_count: self
                .direct_tokio_sequencer_leader_handoff_count
                .load(o),
            direct_tokio_data_submit_ns: self.direct_tokio_data_submit_ns.load(o),
            direct_tokio_reclaim_dispatches: self.direct_tokio_reclaim_dispatches.load(o),
            direct_tokio_extent_miss_dispatches: self.direct_tokio_extent_miss_dispatches.load(o),
            direct_tokio_extent_coalesced_waits: self.direct_tokio_extent_coalesced_waits.load(o),
            direct_tokio_extent_wait_ns: self.direct_tokio_extent_wait_ns.load(o),
            direct_tokio_producer_submit_completion_gap_ns: self
                .direct_tokio_producer_submit_completion_gap_ns
                .load(o),
            wal_v8_point_buf_prealloc_hit_count: self.wal_v8_point_buf_prealloc_hit_count.load(o),
            wal_v8_point_buf_prealloc_permit_exhausted_count: self
                .wal_v8_point_buf_prealloc_permit_exhausted_count
                .load(o),
            wal_v8_point_buf_prealloc_ineligible_count: self
                .wal_v8_point_buf_prealloc_ineligible_count
                .load(o),
            wal_v8_in_lock_data_buf_alloc_count: self.wal_v8_in_lock_data_buf_alloc_count.load(o),
            wal_v8_in_lock_data_buf_prealloc_used_count: self
                .wal_v8_in_lock_data_buf_prealloc_used_count
                .load(o),
            wal_v8_extent_policy_fast_path_hit_count: self
                .wal_v8_extent_policy_fast_path_hit_count
                .load(o),
            wal_v8_extent_policy_slow_path_lookahead_count: self
                .wal_v8_extent_policy_slow_path_lookahead_count
                .load(o),
            wal_v8_extent_policy_slow_path_fallocate_only_count: self
                .wal_v8_extent_policy_slow_path_fallocate_only_count
                .load(o),
            wal_v8_extent_pending_entered_count: self.wal_v8_extent_pending_entered_count.load(o),
            wal_v8_extent_pending_lock_contended_count: self
                .wal_v8_extent_pending_lock_contended_count
                .load(o),
            wal_v8_extent_pending_background_wait_count: self
                .wal_v8_extent_pending_background_wait_count
                .load(o),
            wal_v8_extent_pending_wake_count: self.wal_v8_extent_pending_wake_count.load(o),
            wal_v8_extent_pending_bg_failure_wake_count: self
                .wal_v8_extent_pending_bg_failure_wake_count
                .load(o),
            wal_v8_extent_pending_timer_fallback_count: self
                .wal_v8_extent_pending_timer_fallback_count
                .load(o),
            wal_v8_extent_pending_to_ready_ns_total: self
                .wal_v8_extent_pending_to_ready_ns_total
                .load(o),
            wal_v8_extent_pending_to_ready_samples: self
                .wal_v8_extent_pending_to_ready_samples
                .load(o),
            wal_v8_extent_ready_to_retry_ns_total: self
                .wal_v8_extent_ready_to_retry_ns_total
                .load(o),
            wal_v8_extent_ready_to_retry_samples: self.wal_v8_extent_ready_to_retry_samples.load(o),
            wal_v8_extent_lock_wait_to_retry_ns_total: self
                .wal_v8_extent_lock_wait_to_retry_ns_total
                .load(o),
            wal_v8_extent_lock_wait_to_retry_samples: self
                .wal_v8_extent_lock_wait_to_retry_samples
                .load(o),
            wal_v8_sync_extent_prepare_count: self.wal_v8_sync_extent_prepare_count.load(o),
            wal_v8_sync_extent_prepare_ns: self.wal_v8_sync_extent_prepare_ns.load(o),
            wal_v8_sync_extent_prepare_max_ns: self.wal_v8_sync_extent_prepare_max_ns.load(o),
            wal_v8_credit_transfer_wait_calls: self.wal_v8_credit_transfer_wait_calls.load(o),
            wal_v8_credit_transfer_wait_yields: self.wal_v8_credit_transfer_wait_yields.load(o),
            wal_v8_credit_transfer_wait_ns: self.wal_v8_credit_transfer_wait_ns.load(o),
            wal_v8_detached_slack_wait_calls: self.wal_v8_detached_slack_wait_calls.load(o),
            wal_v8_detached_slack_wait_yields: self.wal_v8_detached_slack_wait_yields.load(o),
            wal_v8_detached_slack_wait_ns: self.wal_v8_detached_slack_wait_ns.load(o),
            async_point_blocking_batch_count: self.async_point_blocking_batch_count.load(o),
            async_point_blocking_point_count: self.async_point_blocking_point_count.load(o),
            async_point_native_count: self.async_point_native_count.load(o),
            mvcc_wal_only_ns: self.mvcc_wal_only_ns.load(o),
            wal_write_ns: self.wal_write_ns.load(o),
            wal_validate_ns: self.wal_validate_ns.load(o),
            wal_prepare_ns: self.wal_prepare_ns.load(o),
            wal_encode_ns: self.wal_encode_ns.load(o),
            wal_encode_entries_ns: self.wal_encode_entries_ns.load(o),
            wal_encode_crc_header_ns: self.wal_encode_crc_header_ns.load(o),
            wal_encode_finish_ns: self.wal_encode_finish_ns.load(o),
            wal_enqueue_ns: self.wal_enqueue_ns.load(o),
            wal_sync_ns: self.wal_sync_ns.load(o),
            wal_submit_ns: self.wal_submit_ns.load(o),
            wal_ring_lock_ns: self.wal_ring_lock_ns.load(o),
            wal_sqe_fill_ns: self.wal_sqe_fill_ns.load(o),
            wal_uring_enter_ns: self.wal_uring_enter_ns.load(o),
            wal_cqe_reap_ns: self.wal_cqe_reap_ns.load(o),
            wal_cqe_count: self.wal_cqe_count.load(o),
            wal_inflight_groups_max: self.wal_inflight_groups_max.load(o),
            wal_v8_ticket_window_full_wait_requests: self
                .wal_v8_ticket_window_full_wait_requests
                .load(o),
            wal_v8_ticket_window_full_wait_count: self.wal_v8_ticket_window_full_wait_count.load(o),
            wal_v8_ticket_window_full_wait_ns: self.wal_v8_ticket_window_full_wait_ns.load(o),
            #[cfg(feature = "bench")]
            wal_v8_credit_grant_batches: self.wal_v8_credit_grant_batches.load(o),
            #[cfg(feature = "bench")]
            wal_v8_credit_grants: self.wal_v8_credit_grants.load(o),
            #[cfg(feature = "bench")]
            wal_v8_credit_grant_batch_max: self.wal_v8_credit_grant_batch_max.load(o),
            #[cfg(feature = "bench")]
            wal_v8_credit_unclaimed_sum: self.wal_v8_credit_unclaimed_sum.load(o),
            #[cfg(feature = "bench")]
            wal_v8_credit_unclaimed_max: self.wal_v8_credit_unclaimed_max.load(o),
            #[cfg(feature = "bench")]
            wal_v8_credit_grant_to_poll_ns: self.wal_v8_credit_grant_to_poll_ns.load(o),
            #[cfg(feature = "bench")]
            wal_v8_credit_grant_polls: self.wal_v8_credit_grant_polls.load(o),
            #[cfg(feature = "bench")]
            wal_v8_credit_tickets_sampled_sum: self.wal_v8_credit_tickets_sampled_sum.load(o),
            #[cfg(feature = "bench")]
            wal_v8_inflight_histogram: std::array::from_fn(|i| {
                self.wal_v8_inflight_histogram[i].load(o)
            }),
            wal_v8_inflight_tickets_max: self.wal_v8_inflight_tickets_max.load(o),
            wal_v8_inflight_tickets_event_sampled_occupancy_sum: self
                .wal_v8_inflight_tickets_event_sampled_occupancy_sum
                .load(o),
            wal_v8_inflight_tickets_event_sampled_occupancy_samples: self
                .wal_v8_inflight_tickets_event_sampled_occupancy_samples
                .load(o),
            wal_outstanding_write_sqes_max: self.wal_outstanding_write_sqes_max.load(o),
            wal_sync_count: self.wal_sync_count.load(o),
            wal_sync_groups_total: self.wal_sync_groups_total.load(o),
            wal_worker_eventfd_notifications: self.wal_worker_eventfd_notifications.load(o),
            wal_worker_eventfd_writes: self.wal_worker_eventfd_writes.load(o),
            wal_preallocation_ns: self.wal_preallocation_ns.load(o),
            wal_group_gap_ns: self.wal_group_gap_ns.load(o),
            wal_leader_prepare_ns: self.wal_leader_prepare_ns.load(o),
            wal_fdatasync_ns: self.wal_fdatasync_ns.load(o),
            wal_follower_wait_ns: self.wal_follower_wait_ns.load(o),
            wal_follower_wait_calls: self.wal_follower_wait_calls.load(o),
            wal_follower_condvar_waits: self.wal_follower_condvar_waits.load(o),
            wal_follower_retry_loops: self.wal_follower_retry_loops.load(o),
            memtable_insert_ns: self.memtable_insert_ns.load(o),
            memtable_publish_ttl_check_ns: self.memtable_publish_ttl_check_ns.load(o),
            memtable_publish_decode_ns: self.memtable_publish_decode_ns.load(o),
            memtable_publish_bloom_ns: self.memtable_publish_bloom_ns.load(o),
            memtable_publish_map_ns: self.memtable_publish_map_ns.load(o),
            memtable_publish_copy_ns: self.memtable_publish_copy_ns.load(o),
            memtable_publish_skipmap_ns: self.memtable_publish_skipmap_ns.load(o),
            memtable_publish_accounting_ns: self.memtable_publish_accounting_ns.load(o),
            pitr_seal_append_ns: self.pitr_seal_append_ns.load(o),
            pitr_seal_bytes: self.pitr_seal_bytes.load(o),
            wal_v8_payload_hash_bytes: self.wal_v8_payload_hash_bytes.load(o),
            wal_v8_payload_hash_cpu_ns: self.wal_v8_payload_hash_cpu_ns.load(o),
            wal_v8_header_batch_hash_cpu_ns: self.wal_v8_header_batch_hash_cpu_ns.load(o),
            wal_v8_ordered_link_hash_cpu_ns: self.wal_v8_ordered_link_hash_cpu_ns.load(o),
            wal_v8_post_encode_hash_reread_bytes: self.wal_v8_post_encode_hash_reread_bytes.load(o),
            wal_v8_cpu_timing_sampled_tickets: self.wal_v8_cpu_timing_sampled_tickets.load(o),
            wal_v8_point_direct_frame_encoded: self.wal_v8_point_direct_frame_encoded.load(o),
            retire_durable_fast_path_count: self.retire_durable_fast_path_count.load(o),
            retire_durable_pinned_fallback_count: self.retire_durable_pinned_fallback_count.load(o),
            retire_owner_batch_count: self.retire_owner_batch_count.load(o),
            retire_owner_batch_len_hist: std::array::from_fn(|i| {
                self.retire_owner_batch_len_hist[i].load(o)
            }),
            retire_extracted_spills: self.retire_extracted_spills.load(o),
            retire_batch_ops_spills: self.retire_batch_ops_spills.load(o),
            retire_extracted_grows: self.retire_extracted_grows.load(o),
            retire_batch_ops_grows: self.retire_batch_ops_grows.load(o),
            retire_items_spills: self.retire_items_spills.load(o),
            retire_owner_switches: self.retire_owner_switches.load(o),
            retire_ledger_entries: self.retire_ledger_entries.load(o),
            merged_digest_frames_ready_count: self.merged_digest_frames_ready_count.load(o),
            ordered_single_frame_submit_count: self.ordered_single_frame_submit_count.load(o),
            fallback_out_of_order_count: self.fallback_out_of_order_count.load(o),
            fallback_pending_nonempty_count: self.fallback_pending_nonempty_count.load(o),
            fallback_frontier_gap_count: self.fallback_frontier_gap_count.load(o),
            fallback_packing_count: self.fallback_packing_count.load(o),
            fallback_multi_frame_count: self.fallback_multi_frame_count.load(o),
            v8_data_group_size_1_count: self.v8_data_group_size_1_count.load(o),
            v8_data_group_size_2_count: self.v8_data_group_size_2_count.load(o),
            v8_data_group_size_3_4_count: self.v8_data_group_size_3_4_count.load(o),
            v8_data_group_size_5_8_count: self.v8_data_group_size_5_8_count.load(o),
            v8_data_group_size_9_16_count: self.v8_data_group_size_9_16_count.load(o),
            v8_data_group_size_17_plus_count: self.v8_data_group_size_17_plus_count.load(o),
            wal_v8_data_write_call_ns: self.wal_v8_data_write_call_ns.load(o),
            wal_v8_data_submit_hol_episodes: self.wal_v8_data_submit_hol_episodes.load(o),
            wal_v8_data_submit_hol_wait_ns: self.wal_v8_data_submit_hol_wait_ns.load(o),
            wal_v8_data_submit_hol_successor_ticket_wait_ns: self
                .wal_v8_data_submit_hol_successor_ticket_wait_ns
                .load(o),
            wal_v8_data_submit_hol_max_successors: self
                .wal_v8_data_submit_hol_max_successors
                .load(o),
            wal_v8_digest_order_hol_tickets: self.wal_v8_digest_order_hol_tickets.load(o),
            wal_v8_digest_order_hol_wait_ns: self.wal_v8_digest_order_hol_wait_ns.load(o),
            wal_v8_data_completion_hol_tickets: self.wal_v8_data_completion_hol_tickets.load(o),
            wal_v8_data_completion_hol_wait_ns: self.wal_v8_data_completion_hol_wait_ns.load(o),
            wal_commit_groups: self.wal_commit_groups.load(o),
            wal_commit_solo_groups: self.wal_commit_solo_groups.load(o),
            wal_commit_buffers: self.wal_commit_buffers.load(o),
            wal_commit_bytes: self.wal_commit_bytes.load(o),
            wal_commit_max_buffers: self.wal_commit_max_buffers.load(o),
            wal_commit_max_bytes: self.wal_commit_max_bytes.load(o),
            wal_worker_group_size_one_ticket: self.wal_worker_group_size_one_ticket.load(o),
            wal_worker_group_size_two_tickets: self.wal_worker_group_size_two_tickets.load(o),
            wal_worker_group_size_three_to_four_tickets: self
                .wal_worker_group_size_three_to_four_tickets
                .load(o),
            wal_worker_group_size_five_to_eight_tickets: self
                .wal_worker_group_size_five_to_eight_tickets
                .load(o),
            wal_worker_group_size_nine_or_more_tickets: self
                .wal_worker_group_size_nine_or_more_tickets
                .load(o),
            wal_worker_group_size_histogram_enabled: self.wal_worker_group_size_histogram_enabled(),
            wal_frontier_writes: self.wal_frontier_writes.load(o),
            wal_frontier_bytes: self.wal_frontier_bytes.load(o),
            wal_frontier_write_ns: self.wal_frontier_write_ns.load(o),
            wal_sync_coalesce_wait_calls: self.wal_sync_coalesce_wait_calls.load(o),
            wal_sync_coalesce_wait_ns: self.wal_sync_coalesce_wait_ns.load(o),
            wal_hol_diagnostics_enabled: {
                #[cfg(feature = "bench")]
                {
                    self.wal_hol_diagnostics_enabled.load(o)
                }
                #[cfg(not(feature = "bench"))]
                {
                    false
                }
            },
            wal_v8_completion_timeline_sample_every: {
                #[cfg(feature = "bench")]
                {
                    match self.wal_v8_completion_timeline_sample_every.load(o) {
                        0 => None,
                        every => Some(every),
                    }
                }
                #[cfg(not(feature = "bench"))]
                {
                    None
                }
            },
            wal_v8_durability_sample_every: {
                #[cfg(feature = "bench")]
                {
                    match self.wal_v8_durability_sample_every.load(o) {
                        0 => None,
                        every => Some(every),
                    }
                }
                #[cfg(not(feature = "bench"))]
                {
                    None
                }
            },
            op_count: self.op_count.load(o),
        }
    }

    pub(crate) fn record_wal_commit_group(&self, buffers: u64, bytes: u64) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_commit_groups.fetch_add(1, o);
        if buffers == 1 {
            self.wal_commit_solo_groups.fetch_add(1, o);
        }
        self.wal_commit_buffers.fetch_add(buffers, o);
        self.wal_commit_bytes.fetch_add(bytes, o);
        self.wal_commit_max_buffers.fetch_max(buffers, o);
        self.wal_commit_max_bytes.fetch_max(bytes, o);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_worker_group(&self, ticket_count: u64) {
        let counter = match ticket_count {
            0 => return,
            1 => &self.wal_worker_group_size_one_ticket,
            2 => &self.wal_worker_group_size_two_tickets,
            3..=4 => &self.wal_worker_group_size_three_to_four_tickets,
            5..=8 => &self.wal_worker_group_size_five_to_eight_tickets,
            _ => &self.wal_worker_group_size_nine_or_more_tickets,
        };
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn wal_worker_group_size_histogram_enabled(&self) -> bool {
        #[cfg(feature = "bench")]
        {
            static ENABLED: OnceLock<bool> = OnceLock::new();
            *ENABLED.get_or_init(|| {
                std::env::var_os("TOYKV_BENCH_WAL_WORKER_GROUP_HISTOGRAM")
                    .and_then(|value| value.into_string().ok())
                    .is_some_and(|value| value == "1")
            })
        }
        #[cfg(not(feature = "bench"))]
        false
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_frontier_write(&self, bytes: u64, nanos: u64) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_frontier_writes.fetch_add(1, o);
        self.wal_frontier_bytes.fetch_add(bytes, o);
        self.wal_frontier_write_ns.fetch_add(nanos, o);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_sync_coalesce_wait(&self, nanos: u64) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_sync_coalesce_wait_calls.fetch_add(1, o);
        self.wal_sync_coalesce_wait_ns.fetch_add(nanos, o);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_data_write_call_ns(&self, nanos: u64) {
        self.wal_v8_data_write_call_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_wal_v8_completion_timeline_sample_every(&self, every: u64) {
        self.wal_v8_completion_timeline_sample_every
            .store(every, std::sync::atomic::Ordering::Release);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_completion_timeline_sample_every(&self) -> u64 {
        self.wal_v8_completion_timeline_sample_every
            .load(std::sync::atomic::Ordering::Acquire)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_completion_timeline(
        &self,
        observation: WalV8CompletionTimelineObservation,
    ) {
        const MAX_SAMPLES: usize = 4096;
        let mut samples = self.wal_v8_completion_timeline.lock();
        if samples.len() < MAX_SAMPLES {
            samples.push(observation);
        } else {
            self.wal_v8_completion_timeline_dropped_samples
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_completion_timeline_observations(
        &self,
    ) -> Vec<WalV8CompletionTimelineObservation> {
        self.wal_v8_completion_timeline.lock().clone()
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_completion_timeline_dropped_samples(&self) -> u64 {
        self.wal_v8_completion_timeline_dropped_samples
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_completion_handoff_timeline(
        &self,
        observation: WalCompletionHandoffObservation,
    ) {
        const MAX_SAMPLES: usize = 4096;
        let mut samples = self.wal_completion_handoff_timeline.lock();
        if samples.len() < MAX_SAMPLES {
            samples.push(observation);
        } else {
            self.wal_completion_handoff_timeline_dropped_samples
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_completion_handoff_timeline_observations(
        &self,
    ) -> Vec<WalCompletionHandoffObservation> {
        self.wal_completion_handoff_timeline.lock().clone()
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_completion_handoff_timeline_dropped_samples(&self) -> u64 {
        self.wal_completion_handoff_timeline_dropped_samples
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_wal_v8_durability_sample_every(&self, every: u64) {
        self.wal_v8_durability_sample_every
            .store(every, std::sync::atomic::Ordering::Release);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn select_wal_data_submit_sample(&self) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        let every = self.wal_cpu_attribution_sample_every();
        if every == 0 {
            return false;
        }
        let selected = self
            .wal_data_submit_sequence
            .fetch_add(1, Relaxed)
            .wrapping_add(1)
            .is_multiple_of(every);
        if selected {
            self.wal_data_submit_selected.fetch_add(1, Relaxed);
        }
        selected
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_data_submit_sample(
        &self,
        ordered: bool,
        cpu_ns: [u64; crate::wal::data_submit_cpu::PHASES],
    ) {
        const MAX_SAMPLES: usize = 4096;
        let mut samples = self.wal_data_submit_samples.lock();
        if samples.len() < MAX_SAMPLES {
            samples.push((ordered, cpu_ns));
        } else {
            self.wal_data_submit_dropped
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_data_submit_sample_counts(&self) -> (u64, u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        (
            self.wal_data_submit_sequence.load(Relaxed),
            self.wal_data_submit_selected.load(Relaxed),
            self.wal_data_submit_dropped.load(Relaxed),
        )
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_data_submit_cpu_samples(
        &self,
    ) -> Vec<(&'static str, std::collections::BTreeMap<&'static str, u64>)> {
        self.wal_data_submit_samples
            .lock()
            .iter()
            .map(|(ordered, values)| {
                (
                    if *ordered {
                        "ordered_single_frame"
                    } else {
                        "pending_fallback"
                    },
                    crate::wal::data_submit_cpu::NAMES
                        .into_iter()
                        .zip(*values)
                        .collect(),
                )
            })
            .collect()
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_wal_cpu_attribution_sample_every(&self, every: u64) {
        self.wal_cpu_attribution_sample_every
            .store(every, std::sync::atomic::Ordering::Release);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_cpu_attribution_sample_every(&self) -> u64 {
        self.wal_cpu_attribution_sample_every
            .load(std::sync::atomic::Ordering::Acquire)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn begin_wal_cpu_attribution_sample(
        &self,
        wal_version: u8,
        entry_count: u64,
    ) -> Option<WalCpuAttributionSample<'_>> {
        let every = self.wal_cpu_attribution_sample_every();
        if every == 0 {
            return None;
        }
        let generation = self
            .wal_cpu_attribution_generation
            .load(std::sync::atomic::Ordering::Acquire);
        if generation & 1 != 0 {
            return None;
        }
        let sequence = self
            .wal_cpu_attribution_sequence
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            .saturating_add(1);
        if !sequence.is_multiple_of(every) {
            return None;
        }
        if self
            .wal_cpu_attribution_generation
            .load(std::sync::atomic::Ordering::SeqCst)
            != generation
        {
            return None;
        }

        Some(WalCpuAttributionSample {
            profile: self,
            generation,
            recorded: false,
            observation: WalCpuAttributionObservation {
                sample_sequence: sequence,
                wal_version,
                entry_count,
                ..WalCpuAttributionObservation::default()
            },
            wall_started: Instant::now(),
            cpu_started: crate::wal::v8::digest::thread_cpu_time_ns(),
        })
    }

    #[cfg(feature = "bench")]
    fn record_wal_cpu_attribution(
        &self,
        generation: u64,
        observation: WalCpuAttributionObservation,
    ) -> Option<usize> {
        const MAX_SAMPLES: usize = 4096;
        let mut samples = self.wal_cpu_attribution_observations.lock();
        if self
            .wal_cpu_attribution_generation
            .load(std::sync::atomic::Ordering::Acquire)
            != generation
        {
            return None;
        }
        self.wal_cpu_attribution_selected_samples
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if samples.len() < MAX_SAMPLES {
            let index = samples.len();
            samples.push(observation);
            Some(index)
        } else {
            self.wal_cpu_attribution_dropped_samples
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            None
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn mark_wal_cpu_attribution_completed(
        &self,
        token: WalCpuAttributionPendingCompletion,
    ) {
        let mut samples = self.wal_cpu_attribution_observations.lock();
        if self
            .wal_cpu_attribution_generation
            .load(std::sync::atomic::Ordering::Acquire)
            != token.generation
        {
            return;
        }
        if let Some(obs) = samples.get_mut(token.index)
            && obs.sample_sequence == token.sample_sequence
        {
            obs.completed = true;
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_cpu_attribution_observations(&self) -> Vec<WalCpuAttributionObservation> {
        self.wal_cpu_attribution_observations.lock().clone()
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_cpu_attribution_counts(&self) -> (u64, u64, u64) {
        (
            self.wal_cpu_attribution_sequence
                .load(std::sync::atomic::Ordering::Relaxed),
            self.wal_cpu_attribution_selected_samples
                .load(std::sync::atomic::Ordering::Relaxed),
            self.wal_cpu_attribution_dropped_samples
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    #[cfg(feature = "bench")]
    pub(crate) fn next_wal_cpu_thread_sample(&self, role: WalCpuThreadRole) -> Option<(u64, u64)> {
        let every = self.wal_cpu_attribution_sample_every();
        if every == 0 {
            return None;
        }
        let generation = self
            .wal_cpu_thread_generation
            .load(std::sync::atomic::Ordering::Acquire);
        if generation & 1 != 0 {
            return None;
        }
        let sequence = self.wal_cpu_thread_sample_sequences[role as usize]
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            .saturating_add(1);
        if !sequence.is_multiple_of(every) {
            return None;
        }
        if self
            .wal_cpu_thread_generation
            .load(std::sync::atomic::Ordering::SeqCst)
            != generation
        {
            return None;
        }
        Some((generation, sequence))
    }

    #[cfg(feature = "bench")]
    pub(crate) fn begin_wal_cpu_thread_sample(
        self: &Arc<Self>,
        role: WalCpuThreadRole,
        work_items: u64,
    ) -> Option<WalCpuThreadSample> {
        let (generation, sample_sequence) = self.next_wal_cpu_thread_sample(role)?;
        Some(WalCpuThreadSample {
            profile: Arc::clone(self),
            generation,
            observation: WalCpuThreadObservation {
                sample_sequence,
                role: role.as_str(),
                work_items,
                ..WalCpuThreadObservation::default()
            },
            wall_started: Instant::now(),
            cpu_started: crate::wal::v8::digest::thread_cpu_time_ns(),
        })
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_cpu_thread_observation(
        &self,
        generation: u64,
        observation: WalCpuThreadObservation,
    ) {
        const MAX_SAMPLES: usize = 16_384;
        let mut samples = self.wal_cpu_thread_observations.lock();
        if self
            .wal_cpu_thread_generation
            .load(std::sync::atomic::Ordering::Acquire)
            != generation
        {
            return;
        }
        if samples.len() < MAX_SAMPLES {
            samples.push(observation);
        } else {
            self.wal_cpu_thread_dropped_samples
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_cpu_thread_observations(&self) -> Vec<WalCpuThreadObservation> {
        self.wal_cpu_thread_observations.lock().clone()
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_cpu_thread_dropped_samples(&self) -> u64 {
        self.wal_cpu_thread_dropped_samples
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(feature = "bench")]
    fn clear_producer_stage_probe_measurements(&self) {
        let mut samples = self.producer_stage_probe_samples_ns.lock();
        self.producer_stage_probe_generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.producer_stage_probe_sequence
            .store(0, std::sync::atomic::Ordering::SeqCst);
        self.producer_stage_probe_selected_samples
            .store(0, std::sync::atomic::Ordering::SeqCst);
        self.producer_stage_probe_dropped_samples
            .store(0, std::sync::atomic::Ordering::SeqCst);
        samples.clear();
        self.producer_stage_probe_generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_producer_stage_probe(
        &self,
        stage: Option<ProducerStageProbe>,
        sample_every: u64,
    ) {
        let (kind, effective_every) = match stage {
            Some(stage) if sample_every > 0 => (stage.as_u8(), sample_every),
            _ => (0, 0),
        };
        let mut samples = self.producer_stage_probe_samples_ns.lock();
        self.producer_stage_probe_generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.producer_stage_probe_kind
            .store(kind, std::sync::atomic::Ordering::SeqCst);
        self.producer_stage_probe_sample_every
            .store(effective_every, std::sync::atomic::Ordering::SeqCst);
        self.producer_stage_probe_sequence
            .store(0, std::sync::atomic::Ordering::SeqCst);
        self.producer_stage_probe_selected_samples
            .store(0, std::sync::atomic::Ordering::SeqCst);
        self.producer_stage_probe_dropped_samples
            .store(0, std::sync::atomic::Ordering::SeqCst);
        samples.clear();
        self.producer_stage_probe_generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(feature = "bench")]
    #[inline]
    fn select_stage_probe(&self, stage: ProducerStageProbe) -> Option<u64> {
        let generation = self
            .producer_stage_probe_generation
            .load(std::sync::atomic::Ordering::Acquire);
        if generation & 1 != 0 {
            return None;
        }
        if self
            .producer_stage_probe_kind
            .load(std::sync::atomic::Ordering::Acquire)
            != stage.as_u8()
        {
            return None;
        }
        let every = self
            .producer_stage_probe_sample_every
            .load(std::sync::atomic::Ordering::Acquire);
        if every == 0 {
            return None;
        }
        if self
            .producer_stage_probe_generation
            .load(std::sync::atomic::Ordering::SeqCst)
            != generation
        {
            return None;
        }
        let sequence = self
            .producer_stage_probe_sequence
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            .saturating_add(1);
        if !sequence.is_multiple_of(every) {
            return None;
        }
        if self
            .producer_stage_probe_generation
            .load(std::sync::atomic::Ordering::SeqCst)
            != generation
        {
            return None;
        }
        Some(generation)
    }

    #[cfg(feature = "bench")]
    #[inline]
    pub(crate) fn begin_stage_probe(
        &self,
        stage: ProducerStageProbe,
    ) -> Option<ProducerStageProbeGuard<'_>> {
        let generation = self.select_stage_probe(stage)?;
        Some(ProducerStageProbeGuard {
            profile: self,
            generation,
            started: Instant::now(),
        })
    }

    #[cfg(feature = "bench")]
    #[inline]
    pub(crate) fn begin_stage_probe_async(
        &self,
        stage: ProducerStageProbe,
    ) -> Option<ProducerStageProbePending> {
        let generation = self.select_stage_probe(stage)?;
        Some(ProducerStageProbePending {
            generation,
            started: Instant::now(),
        })
    }

    #[cfg(feature = "bench")]
    pub(crate) fn finish_stage_probe_async(&self, token: ProducerStageProbePending) {
        let elapsed_ns = token.started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        self.record_stage_probe_ns(token.generation, elapsed_ns);
    }

    #[cfg(feature = "bench")]
    fn record_stage_probe_ns(&self, generation: u64, elapsed_ns: u64) {
        const MAX_SAMPLES: usize = 16_384;
        let mut samples = self.producer_stage_probe_samples_ns.lock();
        if self
            .producer_stage_probe_generation
            .load(std::sync::atomic::Ordering::Acquire)
            != generation
        {
            return;
        }
        self.producer_stage_probe_selected_samples
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if samples.len() < MAX_SAMPLES {
            samples.push(elapsed_ns);
        } else {
            self.producer_stage_probe_dropped_samples
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn producer_stage_probe_snapshot(&self) -> Option<ProducerStageProbeSnapshot> {
        let samples = self.producer_stage_probe_samples_ns.lock();
        let kind = self
            .producer_stage_probe_kind
            .load(std::sync::atomic::Ordering::Acquire);
        let stage = ProducerStageProbe::from_u8(kind)?;
        let sample_every = self
            .producer_stage_probe_sample_every
            .load(std::sync::atomic::Ordering::Acquire);
        if sample_every == 0 {
            return None;
        }
        Some(ProducerStageProbeSnapshot {
            stage: stage.as_str(),
            sample_every,
            operations_seen: self
                .producer_stage_probe_sequence
                .load(std::sync::atomic::Ordering::Relaxed),
            selected_samples: self
                .producer_stage_probe_selected_samples
                .load(std::sync::atomic::Ordering::Relaxed),
            dropped_samples: self
                .producer_stage_probe_dropped_samples
                .load(std::sync::atomic::Ordering::Relaxed),
            samples_ns: samples.clone(),
        })
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_durability_sample_every(&self) -> u64 {
        self.wal_v8_durability_sample_every
            .load(std::sync::atomic::Ordering::Acquire)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_durability_driver_attempt(&self) -> Option<u64> {
        if self.wal_v8_durability_sample_every() == 0 {
            return None;
        }

        Some(
            self.wal_v8_durability_driver_attempt_count
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                .saturating_add(1),
        )
    }

    #[cfg(feature = "bench")]
    pub(crate) fn next_wal_v8_durability_advance_sample_candidate(&self) -> Option<u64> {
        let every = self.wal_v8_durability_sample_every();
        if every == 0 {
            return None;
        }

        let next_advance_sequence = self
            .wal_v8_durability_completed_advance_sequence
            .load(std::sync::atomic::Ordering::Relaxed)
            .saturating_add(1);
        next_advance_sequence
            .is_multiple_of(every)
            .then_some(next_advance_sequence)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_durability_empty_driver_attempt(&self) {
        self.wal_v8_durability_empty_driver_attempt_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_durability_advance_attempt(&self) {
        self.wal_v8_durability_advance_attempt_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn complete_wal_v8_durability_advance(&self) -> u64 {
        self.wal_v8_durability_completed_advance_sequence
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            .saturating_add(1)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_durability_driver_attempt_count(&self) -> u64 {
        self.wal_v8_durability_driver_attempt_count
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_durability_empty_driver_attempt_count(&self) -> u64 {
        self.wal_v8_durability_empty_driver_attempt_count
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_durability_advance_attempt_count(&self) -> u64 {
        self.wal_v8_durability_advance_attempt_count
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_durability_completed_advance_sequence(&self) -> u64 {
        self.wal_v8_durability_completed_advance_sequence
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_durability_phase_sample_count(&self) -> u64 {
        self.wal_v8_durability_phases.lock().len() as u64
    }

    #[cfg(feature = "bench")]
    pub(crate) fn drop_wal_v8_durability_phase_sample(&self) {
        self.wal_v8_durability_phase_dropped_samples
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_acquire(&self, counter: WalV8AcquireCounter, value: u64) -> u64 {
        self.wal_v8_acquire_stats[counter as usize]
            .fetch_add(value, std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_durability_phase(
        &self,
        observation: WalV8DurabilityPhaseObservation,
    ) {
        const MAX_SAMPLES: usize = 4096;
        let mut samples = self.wal_v8_durability_phases.lock();
        if samples.len() < MAX_SAMPLES {
            samples.push(observation);
        } else {
            self.wal_v8_durability_phase_dropped_samples
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_ack_ticket_is_sampled(&self, ticket: u64) -> bool {
        let every = self.wal_v8_durability_sample_every();

        every > 0
            && ticket
                .checked_add(1)
                .is_some_and(|ticket_end| ticket_end.is_multiple_of(every))
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_ack_observation(&self, observation: WalV8AckObservation) {
        const MAX_SAMPLES: usize = 4096;
        let mut samples = self.wal_v8_ack_observations.lock();
        if samples.len() < MAX_SAMPLES {
            samples.push(observation);
        } else {
            self.wal_v8_ack_dropped_samples
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_ack_observations(&self) -> Vec<WalV8AckObservation> {
        self.wal_v8_ack_observations.lock().clone()
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_ack_dropped_samples(&self) -> u64 {
        self.wal_v8_ack_dropped_samples
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn drop_wal_v8_ack_publish_timestamp(&self) {
        self.wal_v8_ack_dropped_samples
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_durability_phase_observations(
        &self,
    ) -> Vec<WalV8DurabilityPhaseObservation> {
        self.wal_v8_durability_phases.lock().clone()
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_durability_phase_dropped_samples(&self) -> u64 {
        self.wal_v8_durability_phase_dropped_samples
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_durability_diagnostic_counts(&self) -> WalV8DurabilityDiagnosticCounts {
        WalV8DurabilityDiagnosticCounts {
            driver_attempts: self.wal_v8_durability_driver_attempt_count(),
            empty_driver_attempts: self.wal_v8_durability_empty_driver_attempt_count(),
            advance_attempts: self.wal_v8_durability_advance_attempt_count(),
            completed_advances: self.wal_v8_durability_completed_advance_sequence(),
            sampled_advances: self.wal_v8_durability_phase_sample_count(),
            dropped_samples: self.wal_v8_durability_phase_dropped_samples(),
            waiter_allocations: self.wal_v8_acquire_stats
                [WalV8AcquireCounter::WaiterAllocations as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            waiter_reuses: self.wal_v8_acquire_stats[WalV8AcquireCounter::WaiterReuses as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            registry_occupancy_sum: self.wal_v8_acquire_stats
                [WalV8AcquireCounter::RegistryOccupancySum as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            registry_spilled_registrations: self.wal_v8_acquire_stats
                [WalV8AcquireCounter::RegistrySpilledRegistrations as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            targeted_publish_cycles: self.wal_v8_acquire_stats
                [WalV8AcquireCounter::TargetedPublishCycles as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            targeted_publish_wakeups: self.wal_v8_acquire_stats
                [WalV8AcquireCounter::TargetedPublishWakeups as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            handoff_covered_wakeups: self.wal_v8_acquire_stats
                [WalV8AcquireCounter::HandoffCoveredWakeups as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            handoff_wakeups: self.wal_v8_acquire_stats
                [WalV8AcquireCounter::HandoffWakeups as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            poison_wakeups: self.wal_v8_acquire_stats[WalV8AcquireCounter::PoisonWakeups as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            close_wakeups: self.wal_v8_acquire_stats[WalV8AcquireCounter::CloseWakeups as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            publish_notify_all_count: self
                .wal_v8_publish_notify_all_count
                .load(std::sync::atomic::Ordering::Relaxed),
            publish_notify_skipped_count: self
                .wal_v8_publish_notify_skipped_count
                .load(std::sync::atomic::Ordering::Relaxed),
            driver_drop_notify_all_count: self
                .wal_v8_driver_drop_notify_all_count
                .load(std::sync::atomic::Ordering::Relaxed),
            durability_acquire_calls: self.wal_v8_acquire_stats
                [WalV8AcquireCounter::Calls as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            already_durable_returns: self.wal_v8_acquire_stats
                [WalV8AcquireCounter::AlreadyDurable as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            immediate_driver_elections: self.wal_v8_acquire_stats
                [WalV8AcquireCounter::ImmediateDriver as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            followers_entered: self.wal_v8_acquire_stats
                [WalV8AcquireCounter::FollowersEntered as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            follower_wait_returns: self.wal_v8_acquire_stats
                [WalV8AcquireCounter::WaitReturns as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            follower_covered_returns: self.wal_v8_acquire_stats
                [WalV8AcquireCounter::Covered as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            follower_driver_handoffs: self.wal_v8_acquire_stats
                [WalV8AcquireCounter::Handoffs as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            follower_rewaits: self.wal_v8_acquire_stats[WalV8AcquireCounter::Rewaits as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            entry_cpu_samples: self.wal_v8_acquire_stats
                [WalV8AcquireCounter::EntrySamples as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            entry_cpu_ns: self.wal_v8_acquire_stats[WalV8AcquireCounter::EntryCpuNs as usize]
                .load(std::sync::atomic::Ordering::Relaxed),
            driver_drop_notify_one_count: self
                .wal_v8_driver_drop_notify_one_count
                .load(std::sync::atomic::Ordering::Relaxed),
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_publish_notify_skipped(&self) {
        self.wal_v8_publish_notify_skipped_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_follower_wait(&self, observation: WalV8FollowerWaitObservation) {
        const MAX_SAMPLES: usize = 4096;
        let mut samples = self.wal_v8_follower_waits.lock();
        if samples.len() < MAX_SAMPLES {
            samples.push(observation);
        } else {
            self.wal_v8_follower_wait_dropped_samples
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_follower_wait_observations(&self) -> Vec<WalV8FollowerWaitObservation> {
        self.wal_v8_follower_waits.lock().clone()
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_follower_wait_dropped_samples(&self) -> u64 {
        self.wal_v8_follower_wait_dropped_samples
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_batch_build_ns(&self, nanos: u64) {
        self.batch_build_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_native_preparation_wait_ns(&self, nanos: u64) {
        self.native_preparation_wait_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
        self.native_preparation_wait_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_native_async_credit_wait_ns(&self, nanos: u64) {
        self.native_async_credit_wait_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
        self.native_async_credit_wait_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_extent_pending_entered(&self, lock_contended: bool) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_v8_extent_pending_entered_count.fetch_add(1, o);
        if lock_contended {
            self.wal_v8_extent_pending_lock_contended_count
                .fetch_add(1, o);
        } else {
            self.wal_v8_extent_pending_background_wait_count
                .fetch_add(1, o);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_extent_pending_wake(&self) {
        self.wal_v8_extent_pending_wake_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_extent_pending_bg_failure_wake(&self) {
        self.wal_v8_extent_pending_bg_failure_wake_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_extent_pending_timer_fallback(&self) {
        self.wal_v8_extent_pending_timer_fallback_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_extent_pending_to_ready_ns(&self, nanos: u64) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_v8_extent_pending_to_ready_ns_total
            .fetch_add(nanos, o);
        self.wal_v8_extent_pending_to_ready_samples.fetch_add(1, o);
        self.wal_v8_extent_bg_pending_to_ready_ns_vec.record(nanos);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_extent_ready_to_retry_ns(&self, nanos: u64) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_v8_extent_ready_to_retry_ns_total
            .fetch_add(nanos, o);
        self.wal_v8_extent_ready_to_retry_samples.fetch_add(1, o);
        self.wal_v8_extent_bg_ready_to_retry_ns_vec.record(nanos);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_extent_lock_wait_to_retry_ns(&self, nanos: u64) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_v8_extent_lock_wait_to_retry_ns_total
            .fetch_add(nanos, o);
        self.wal_v8_extent_lock_wait_to_retry_samples
            .fetch_add(1, o);
        self.wal_v8_extent_lock_wait_to_retry_ns_vec.record(nanos);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_sync_extent_prepare_ns(&self, nanos: u64) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_v8_sync_extent_prepare_count.fetch_add(1, o);
        self.wal_v8_sync_extent_prepare_ns.fetch_add(nanos, o);
        self.wal_v8_sync_extent_prepare_max_ns.fetch_max(nanos, o);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_credit_transfer_wait(&self, yields: u64, nanos: u64) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_v8_credit_transfer_wait_calls.fetch_add(1, o);
        self.wal_v8_credit_transfer_wait_yields.fetch_add(yields, o);
        self.wal_v8_credit_transfer_wait_ns.fetch_add(nanos, o);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_detached_slack_wait(&self, yields: u64, nanos: u64) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_v8_detached_slack_wait_calls.fetch_add(1, o);
        self.wal_v8_detached_slack_wait_yields.fetch_add(yields, o);
        self.wal_v8_detached_slack_wait_ns.fetch_add(nanos, o);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_point_buf_prealloc_hit(&self) {
        self.wal_v8_point_buf_prealloc_hit_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_point_buf_prealloc_permit_exhausted(&self) {
        self.wal_v8_point_buf_prealloc_permit_exhausted_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_point_buf_prealloc_ineligible(&self) {
        self.wal_v8_point_buf_prealloc_ineligible_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_in_lock_data_buf_alloc(&self, used_preallocated: bool) {
        let o = std::sync::atomic::Ordering::Relaxed;
        if used_preallocated {
            self.wal_v8_in_lock_data_buf_prealloc_used_count
                .fetch_add(1, o);
        } else {
            self.wal_v8_in_lock_data_buf_alloc_count.fetch_add(1, o);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_extent_policy_fast_path_hit(&self) {
        self.wal_v8_extent_policy_fast_path_hit_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_extent_policy_slow_path(&self, is_lookahead: bool) {
        let o = std::sync::atomic::Ordering::Relaxed;
        if is_lookahead {
            self.wal_v8_extent_policy_slow_path_lookahead_count
                .fetch_add(1, o);
        } else {
            self.wal_v8_extent_policy_slow_path_fallocate_only_count
                .fetch_add(1, o);
        }
    }

    #[cfg(feature = "bench")]
    pub fn wal_v8_extent_bg_pending_to_ready_samples(&self) -> Vec<u64> {
        self.wal_v8_extent_bg_pending_to_ready_ns_vec.samples()
    }

    #[cfg(feature = "bench")]
    pub fn wal_v8_extent_bg_pending_to_ready_dropped_samples(&self) -> u64 {
        self.wal_v8_extent_bg_pending_to_ready_ns_vec.dropped()
    }

    #[cfg(feature = "bench")]
    pub fn wal_v8_extent_bg_ready_to_retry_samples(&self) -> Vec<u64> {
        self.wal_v8_extent_bg_ready_to_retry_ns_vec.samples()
    }

    #[cfg(feature = "bench")]
    pub fn wal_v8_extent_bg_ready_to_retry_dropped_samples(&self) -> u64 {
        self.wal_v8_extent_bg_ready_to_retry_ns_vec.dropped()
    }

    #[cfg(feature = "bench")]
    pub fn wal_v8_extent_lock_wait_to_retry_samples(&self) -> Vec<u64> {
        self.wal_v8_extent_lock_wait_to_retry_ns_vec.samples()
    }

    #[cfg(feature = "bench")]
    pub fn wal_v8_extent_lock_wait_to_retry_dropped_samples(&self) -> u64 {
        self.wal_v8_extent_lock_wait_to_retry_ns_vec.dropped()
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_async_point_blocking_batch(&self) {
        self.async_point_blocking_batch_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_async_point_blocking_point(&self) {
        self.async_point_blocking_point_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_async_point_native(&self) {
        self.async_point_native_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_mvcc_wal_only_ns(&self, nanos: u64) {
        self.mvcc_wal_only_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_submit_ns(&self, nanos: u64) {
        self.wal_submit_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_ring_lock_ns(&self, nanos: u64) {
        self.wal_ring_lock_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_sqe_fill_ns(&self, nanos: u64) {
        self.wal_sqe_fill_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_uring_enter_ns(&self, nanos: u64) {
        self.wal_uring_enter_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_cqe_reap_ns(&self, nanos: u64) {
        self.wal_cqe_reap_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_group_gap_ns(&self, nanos: u64) {
        self.wal_group_gap_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_leader_prepare_ns(&self, nanos: u64) {
        self.wal_leader_prepare_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_cqe_count(&self, cqes: u64) {
        self.wal_cqe_count
            .fetch_add(cqes, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_inflight_groups(&self, groups: u64) {
        self.wal_inflight_groups_max
            .fetch_max(groups, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_outstanding_write_sqes(&self, sqes: u64) {
        self.wal_outstanding_write_sqes_max
            .fetch_max(sqes, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_sync(&self, groups: u64) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_sync_count.fetch_add(1, o);
        self.wal_sync_groups_total.fetch_add(groups, o);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_sync_observation(&self, observation: WalSyncObservation) {
        self.wal_sync_observations.lock().push(observation);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_wal_sync_diagnostics_enabled(&self, enabled: bool) {
        self.wal_sync_diagnostics_enabled
            .store(enabled, std::sync::atomic::Ordering::Release);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_sync_diagnostics_enabled(&self) -> bool {
        self.wal_sync_diagnostics_enabled
            .load(std::sync::atomic::Ordering::Acquire)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn monotonic_ns(&self, at: Instant) -> u64 {
        let origin = *self.origin.get_or_init(Instant::now);
        at.saturating_duration_since(origin)
            .as_nanos()
            .min(u64::MAX as u128) as u64
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_wal_v8_durability_cycle_trace(
        &self,
        enabled: bool,
        client_sample_every: u64,
    ) {
        if enabled {
            let _ = self.origin.get_or_init(Instant::now);
        }
        self.wal_v8_durability_cycles.lock().clear();
        self.wal_v8_durability_cycles_dropped
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_durability_cycle_trace_hook_ns
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_durability_cycle_trace_hook_count
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_client_resumes.lock().clear();
        self.wal_v8_client_resumes_dropped
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_client_resumes_total_observed
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_client_resumes_slow_count
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_fsync_cqe_backlog_samples
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_fsync_cqe_ready_tickets_sum
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_fsync_cqe_inflight_data_sqes_sum
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_fsync_cqe_empty_queue_count
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_window_active_ns
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_window_full_ns
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_max_unretired_cycles
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_max_inflight_fsyncs
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_max_submitted_inflight_fsyncs
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_dual_fsync_inflight_ns
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_dual_fsync_cycle_count
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_completed_wait_predecessor_ns
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_fsync_completion_count
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_fsync_completion_batch_count
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_retired_cycle_count
            .store(0, std::sync::atomic::Ordering::Release);
        self.wal_v8_client_resume_sample_every
            .store(client_sample_every, std::sync::atomic::Ordering::Release);
        self.wal_v8_durability_cycle_trace_enabled
            .store(enabled, std::sync::atomic::Ordering::Release);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_durability_cycle_trace_enabled(&self) -> bool {
        self.wal_v8_durability_cycle_trace_enabled
            .load(std::sync::atomic::Ordering::Acquire)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_client_resume_sample_every(&self) -> u64 {
        let every = self
            .wal_v8_client_resume_sample_every
            .load(std::sync::atomic::Ordering::Acquire);
        if every == 0 { 16 } else { every }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_durability_cycle(&self, record: WalV8DurabilityCycleRecord) {
        const MAX_RECORDS: usize = 65_536;
        let mut guard = self.wal_v8_durability_cycles.lock();
        if guard.len() >= MAX_RECORDS {
            self.wal_v8_durability_cycles_dropped
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return;
        }
        guard.push(record);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_durability_cycle_trace_hook_ns(&self, ns: u64) {
        self.wal_v8_durability_cycle_trace_hook_ns
            .fetch_add(ns, std::sync::atomic::Ordering::Relaxed);
        self.wal_v8_durability_cycle_trace_hook_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn observe_wal_v8_client_resume(
        &self,
        segment_incarnation: [u8; 16],
        ticket: u64,
        started: Instant,
        finished: Instant,
        wait_ns: u64,
    ) {
        self.wal_v8_client_resumes_total_observed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let is_slow = wait_ns >= WAL_V8_CLIENT_SLOW_WAIT_THRESHOLD_NS;
        if is_slow {
            self.wal_v8_client_resumes_slow_count
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let sample_every = self.wal_v8_client_resume_sample_every();
        if sample_every <= 1 || ticket.is_multiple_of(sample_every) || is_slow {
            self.record_wal_v8_client_resume(WalV8ClientRequestRecord {
                segment_incarnation,
                ticket,
                wait_started_ns: self.monotonic_ns(started),
                t8_client_resumed_ns: self.monotonic_ns(finished),
                wait_ns,
            });
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_client_resume(&self, record: WalV8ClientRequestRecord) {
        const MAX_RECORDS: usize = 65_536;
        let mut guard = self.wal_v8_client_resumes.lock();
        if guard.len() >= MAX_RECORDS {
            self.wal_v8_client_resumes_dropped
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return;
        }
        guard.push(record);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_durability_cycles(&self) -> (Vec<WalV8DurabilityCycleRecord>, u64) {
        (
            self.wal_v8_durability_cycles.lock().clone(),
            self.wal_v8_durability_cycles_dropped
                .load(std::sync::atomic::Ordering::Acquire),
        )
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_client_resumes(&self) -> (Vec<WalV8ClientRequestRecord>, u64) {
        (
            self.wal_v8_client_resumes.lock().clone(),
            self.wal_v8_client_resumes_dropped
                .load(std::sync::atomic::Ordering::Acquire),
        )
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_client_resume_stats(&self) -> (u64, u64, u64) {
        (
            self.wal_v8_client_resumes_total_observed
                .load(std::sync::atomic::Ordering::Acquire),
            self.wal_v8_client_resumes_slow_count
                .load(std::sync::atomic::Ordering::Acquire),
            self.wal_v8_client_resume_sample_every(),
        )
    }

    /// Record post-`FSYNC` CQE-batch backlog state.
    ///
    /// `ready_tickets == 0 && inflight_data_sqes == 0` counts batches with neither a contiguous
    /// ready prefix nor in-flight DATA SQEs; it does not rule out out-of-order completed DATA
    /// blocked behind a predecessor ticket, admitted-but-unsubmitted DATA, or queued worker
    /// commands.
    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_fsync_cqe_backlog(
        &self,
        ready_tickets: u64,
        inflight_data_sqes: u64,
    ) {
        self.wal_v8_fsync_cqe_backlog_samples
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.wal_v8_fsync_cqe_ready_tickets_sum
            .fetch_add(ready_tickets, std::sync::atomic::Ordering::Relaxed);
        self.wal_v8_fsync_cqe_inflight_data_sqes_sum
            .fetch_add(inflight_data_sqes, std::sync::atomic::Ordering::Relaxed);
        if ready_tickets == 0 && inflight_data_sqes == 0 {
            self.wal_v8_fsync_cqe_empty_queue_count
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_fsync_cqe_backlog_stats(&self) -> (u64, u64, u64, u64) {
        (
            self.wal_v8_fsync_cqe_backlog_samples
                .load(std::sync::atomic::Ordering::Acquire),
            self.wal_v8_fsync_cqe_ready_tickets_sum
                .load(std::sync::atomic::Ordering::Acquire),
            self.wal_v8_fsync_cqe_inflight_data_sqes_sum
                .load(std::sync::atomic::Ordering::Acquire),
            self.wal_v8_fsync_cqe_empty_queue_count
                .load(std::sync::atomic::Ordering::Acquire),
        )
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_fsync_stats(&self) -> WalV8FsyncStats {
        WalV8FsyncStats {
            max_submitted_inflight_fsyncs: self
                .wal_v8_max_submitted_inflight_fsyncs
                .load(std::sync::atomic::Ordering::Relaxed),
            dual_fsync_inflight_ns: self
                .wal_v8_dual_fsync_inflight_ns
                .load(std::sync::atomic::Ordering::Relaxed),
            dual_fsync_cycle_count: self
                .wal_v8_dual_fsync_cycle_count
                .load(std::sync::atomic::Ordering::Relaxed),
            completed_wait_predecessor_ns: self
                .wal_v8_completed_wait_predecessor_ns
                .load(std::sync::atomic::Ordering::Relaxed),
            fsync_completion_count: self
                .wal_v8_fsync_completion_count
                .load(std::sync::atomic::Ordering::Relaxed),
            fsync_completion_batch_count: self
                .wal_v8_fsync_completion_batch_count
                .load(std::sync::atomic::Ordering::Relaxed),
            retired_cycle_count: self
                .wal_v8_retired_cycle_count
                .load(std::sync::atomic::Ordering::Relaxed),
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_durability_window_stats(
        &self,
        active_ns: u64,
        full_ns: u64,
        max_unretired_cycles: u64,
        max_inflight_fsyncs: u64,
    ) {
        if active_ns > 0 {
            self.wal_v8_window_active_ns
                .fetch_add(active_ns, std::sync::atomic::Ordering::Relaxed);
        }
        if full_ns > 0 {
            self.wal_v8_window_full_ns
                .fetch_add(full_ns, std::sync::atomic::Ordering::Relaxed);
        }
        self.wal_v8_max_unretired_cycles
            .fetch_max(max_unretired_cycles, std::sync::atomic::Ordering::AcqRel);
        self.wal_v8_max_inflight_fsyncs
            .fetch_max(max_inflight_fsyncs, std::sync::atomic::Ordering::AcqRel);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_v8_durability_window_stats(&self) -> (u64, u64, u64, u64) {
        (
            self.wal_v8_window_active_ns
                .load(std::sync::atomic::Ordering::Acquire),
            self.wal_v8_window_full_ns
                .load(std::sync::atomic::Ordering::Acquire),
            self.wal_v8_max_unretired_cycles
                .load(std::sync::atomic::Ordering::Acquire),
            self.wal_v8_max_inflight_fsyncs
                .load(std::sync::atomic::Ordering::Acquire),
        )
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_wal_hol_diagnostics_enabled(&self, enabled: bool) {
        self.wal_hol_diagnostics_enabled
            .store(enabled, std::sync::atomic::Ordering::Release);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_hol_diagnostics_enabled(&self) -> bool {
        self.wal_hol_diagnostics_enabled
            .load(std::sync::atomic::Ordering::Acquire)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_data_submit_hol(
        &self,
        wait_ns: u64,
        successor_ticket_wait_ns: u64,
        max_successors: u64,
    ) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_v8_data_submit_hol_episodes.fetch_add(1, o);
        self.wal_v8_data_submit_hol_wait_ns.fetch_add(wait_ns, o);
        self.wal_v8_data_submit_hol_successor_ticket_wait_ns
            .fetch_add(successor_ticket_wait_ns, o);
        self.wal_v8_data_submit_hol_max_successors
            .fetch_max(max_successors, o);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_digest_order_hol(&self, wait_ns: u64) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_v8_digest_order_hol_tickets.fetch_add(1, o);
        self.wal_v8_digest_order_hol_wait_ns.fetch_add(wait_ns, o);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_data_completion_hol(&self, wait_ns: u64) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_v8_data_completion_hol_tickets.fetch_add(1, o);
        self.wal_v8_data_completion_hol_wait_ns
            .fetch_add(wait_ns, o);
    }

    #[cfg(feature = "bench")]
    pub fn wal_sync_observations(&self) -> Vec<WalSyncObservation> {
        self.wal_sync_observations.lock().clone()
    }

    #[cfg(feature = "bench")]
    pub(crate) fn wal_worker_completion_snapshot(&self) -> WalWorkerCompletionSnapshot {
        let o = std::sync::atomic::Ordering::Relaxed;
        WalWorkerCompletionSnapshot {
            wal_worker_completion_notification_cycles: self
                .wal_worker_completion_notification_cycles
                .load(o),
            wal_worker_finished_groups_per_cycle_histogram: std::array::from_fn(|i| {
                self.wal_worker_finished_groups_per_cycle_histogram[i].load(o)
            }),
            wal_worker_completion_cycles: self.wal_worker_completion_cycles.load(o),
            wal_worker_completion_cqes: self.wal_worker_completion_cqes.load(o),
            wal_worker_completion_finished_groups: self
                .wal_worker_completion_finished_groups
                .load(o),
            wal_worker_completion_permit_releases: self
                .wal_worker_completion_permit_releases
                .load(o),
            wal_worker_group_slot_waits: self.wal_worker_group_slot_waits.load(o),
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_worker_completion_cycle(
        &self,
        cqes: u64,
        finished: u64,
        released: u64,
        needs_notification: bool,
    ) {
        use std::sync::atomic::Ordering::Relaxed;
        let bucket = match finished {
            0..=2 => finished as usize,
            3..=4 => 3,
            5..=8 => 4,
            _ => 5,
        };
        self.wal_worker_finished_groups_per_cycle_histogram[bucket].fetch_add(1, Relaxed);
        if needs_notification {
            self.wal_worker_completion_notification_cycles
                .fetch_add(1, Relaxed);
        }
        self.wal_worker_completion_cycles.fetch_add(1, Relaxed);
        self.wal_worker_completion_cqes.fetch_add(cqes, Relaxed);
        self.wal_worker_completion_finished_groups
            .fetch_add(finished, Relaxed);
        self.wal_worker_completion_permit_releases
            .fetch_add(released, Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_worker_eventfd_notification(&self) {
        self.wal_worker_eventfd_notifications
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_worker_eventfd_write(&self) {
        self.wal_worker_eventfd_writes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_preallocation_ns(&self, nanos: u64) {
        self.wal_preallocation_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_pitr_seal_append_ns(&self, nanos: u64) {
        self.pitr_seal_append_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_pitr_seal_bytes(&self, bytes: u64) {
        self.pitr_seal_bytes
            .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_digest_metrics(
        &self,
        metrics: crate::wal::v8::digest::WalV8DigestMetrics,
    ) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_v8_payload_hash_bytes
            .fetch_add(metrics.payload_hash_bytes, o);
        self.wal_v8_payload_hash_cpu_ns
            .fetch_add(metrics.payload_hash_cpu_ns, o);
        self.wal_v8_header_batch_hash_cpu_ns
            .fetch_add(metrics.header_batch_hash_cpu_ns, o);
        self.record_wal_v8_ordered_link_hash_cpu_ns(metrics.ordered_link_hash_cpu_ns);
        self.wal_v8_post_encode_hash_reread_bytes
            .fetch_add(metrics.post_encode_hash_reread_bytes, o);
        self.wal_v8_cpu_timing_sampled_tickets
            .fetch_add(metrics.cpu_timing_sampled_tickets, o);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_ordered_link_hash_cpu_ns(&self, nanos: u64) {
        self.wal_v8_ordered_link_hash_cpu_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_v8_point_direct_frame_encoded(&self) {
        self.wal_v8_point_direct_frame_encoded
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_merged_digest_frames_ready(&self) {
        self.merged_digest_frames_ready_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_ordered_single_frame_submit(&self) {
        self.ordered_single_frame_submit_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_ordered_fast_path_fallback_out_of_order(&self) {
        self.fallback_out_of_order_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_ordered_fast_path_fallback_pending_nonempty(&self) {
        self.fallback_pending_nonempty_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_ordered_fast_path_fallback_frontier_gap(&self) {
        self.fallback_frontier_gap_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_ordered_fast_path_fallback_packing(&self) {
        self.fallback_packing_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_ordered_fast_path_fallback_multi_frame(&self) {
        self.fallback_multi_frame_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_data_group_size(&self, tickets: usize) {
        let o = std::sync::atomic::Ordering::Relaxed;
        match tickets {
            0 => {}
            1 => {
                self.v8_data_group_size_1_count.fetch_add(1, o);
            }
            2 => {
                self.v8_data_group_size_2_count.fetch_add(1, o);
            }
            3..=4 => {
                self.v8_data_group_size_3_4_count.fetch_add(1, o);
            }
            5..=8 => {
                self.v8_data_group_size_5_8_count.fetch_add(1, o);
            }
            9..=16 => {
                self.v8_data_group_size_9_16_count.fetch_add(1, o);
            }
            _ => {
                self.v8_data_group_size_17_plus_count.fetch_add(1, o);
            }
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_v8_retire_durable_counts(
        &self,
        counts: crate::wal::v7::admission::WalV7DurableBatchRetirementCounts,
        extracted_spills: u64,
        extracted_grows: u64,
    ) {
        let o = std::sync::atomic::Ordering::Relaxed;
        if counts.consolidated_fast_path > 0 {
            self.retire_durable_fast_path_count
                .fetch_add(counts.consolidated_fast_path, o);
        }
        if counts.pinned_fallback > 0 {
            self.retire_durable_pinned_fallback_count
                .fetch_add(counts.pinned_fallback, o);
        }
        if counts.diag.owner_batch_count > 0 {
            self.retire_owner_batch_count
                .fetch_add(counts.diag.owner_batch_count, o);
        }
        for (i, &count) in counts.diag.owner_batch_len_hist.iter().enumerate() {
            if count > 0 {
                self.retire_owner_batch_len_hist[i].fetch_add(count, o);
            }
        }
        if extracted_spills > 0 {
            self.retire_extracted_spills.fetch_add(extracted_spills, o);
        }
        if counts.diag.batch_ops_spills > 0 {
            self.retire_batch_ops_spills
                .fetch_add(counts.diag.batch_ops_spills, o);
        }
        if extracted_grows > 0 {
            self.retire_extracted_grows.fetch_add(extracted_grows, o);
        }
        if counts.diag.batch_ops_grows > 0 {
            self.retire_batch_ops_grows
                .fetch_add(counts.diag.batch_ops_grows, o);
        }
        if counts.diag.items_spills > 0 {
            self.retire_items_spills
                .fetch_add(counts.diag.items_spills, o);
        }
        if counts.diag.owner_switches > 0 {
            self.retire_owner_switches
                .fetch_add(counts.diag.owner_switches, o);
        }
        if counts.diag.ledger_entries > 0 {
            self.retire_ledger_entries
                .fetch_add(counts.diag.ledger_entries, o);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_validate_ns(&self, nanos: u64) {
        self.wal_validate_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_prepare_ns(&self, nanos: u64) {
        self.wal_prepare_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_encode_ns(&self, nanos: u64) {
        self.wal_encode_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_encode_parts_ns(
        &self,
        entries_ns: u64,
        crc_header_ns: u64,
        finish_ns: u64,
    ) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_encode_entries_ns.fetch_add(entries_ns, o);
        self.wal_encode_crc_header_ns.fetch_add(crc_header_ns, o);
        self.wal_encode_finish_ns.fetch_add(finish_ns, o);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_enqueue_ns(&self, nanos: u64) {
        self.wal_enqueue_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_fdatasync_ns(&self, nanos: u64) {
        self.wal_fdatasync_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_follower_wait_ns(&self, nanos: u64) {
        self.wal_follower_wait_ns
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_wal_follower_wait(&self, condvar_waits: u64, retried_leadership: bool) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.wal_follower_wait_calls.fetch_add(1, o);
        self.wal_follower_condvar_waits.fetch_add(condvar_waits, o);

        if retried_leadership {
            self.wal_follower_retry_loops.fetch_add(1, o);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_memtable_publish_parts(&self, parts: MemtablePublishProfileParts) {
        let o = std::sync::atomic::Ordering::Relaxed;
        self.memtable_publish_ttl_check_ns
            .fetch_add(parts.ttl_check_ns, o);
        self.memtable_publish_decode_ns
            .fetch_add(parts.decode_ns, o);
        self.memtable_publish_bloom_ns.fetch_add(parts.bloom_ns, o);
        self.memtable_publish_map_ns.fetch_add(parts.map_ns, o);
        self.memtable_publish_copy_ns.fetch_add(parts.copy_ns, o);
        self.memtable_publish_skipmap_ns
            .fetch_add(parts.skipmap_ns, o);
        self.memtable_publish_accounting_ns
            .fetch_add(parts.accounting_ns, o);
    }
}

#[cfg(feature = "bench")]
pub(crate) struct MemtablePublishProfileParts {
    pub(crate) ttl_check_ns: u64,
    pub(crate) decode_ns: u64,
    pub(crate) bloom_ns: u64,
    pub(crate) map_ns: u64,
    pub(crate) copy_ns: u64,
    pub(crate) skipmap_ns: u64,
    pub(crate) accounting_ns: u64,
}

/// Worker completion measurements collected when completion cycle diagnostics are enabled.
#[cfg(feature = "bench")]
#[derive(Debug, Clone, Copy, Default)]
#[non_exhaustive]
pub struct WalWorkerCompletionSnapshot {
    pub wal_worker_completion_notification_cycles: u64,
    pub wal_worker_finished_groups_per_cycle_histogram: [u64; 6],
    pub wal_worker_completion_cycles: u64,
    pub wal_worker_completion_cqes: u64,
    pub wal_worker_completion_finished_groups: u64,
    pub wal_worker_completion_permit_releases: u64,
    pub wal_worker_group_slot_waits: u64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct WriteProfileSnapshot {
    pub batch_build_ns: u64,
    pub native_preparation_wait_ns: u64,
    pub native_preparation_wait_count: u64,
    pub native_async_credit_wait_ns: u64,
    pub native_async_credit_wait_count: u64,
    pub direct_tokio_point_count: u64,
    pub direct_tokio_prep_ns: u64,
    pub direct_tokio_sequencer_wait_ns: u64,
    pub direct_tokio_sequencer_hold_ns: u64,
    pub direct_tokio_sequencer_batch_count: u64,
    pub direct_tokio_sequencer_batch_items_total: u64,
    pub direct_tokio_sequencer_batch_size_max: u64,
    pub direct_tokio_sequencer_singleton_batch_count: u64,
    pub direct_tokio_sequencer_queue_wait_ns: u64,
    pub direct_tokio_sequencer_leader_handoff_count: u64,
    pub direct_tokio_data_submit_ns: u64,
    pub direct_tokio_reclaim_dispatches: u64,
    pub direct_tokio_extent_miss_dispatches: u64,
    pub direct_tokio_extent_coalesced_waits: u64,
    pub direct_tokio_extent_wait_ns: u64,
    pub direct_tokio_producer_submit_completion_gap_ns: u64,
    pub wal_v8_point_buf_prealloc_hit_count: u64,
    pub wal_v8_point_buf_prealloc_permit_exhausted_count: u64,
    pub wal_v8_point_buf_prealloc_ineligible_count: u64,
    pub wal_v8_in_lock_data_buf_alloc_count: u64,
    pub wal_v8_in_lock_data_buf_prealloc_used_count: u64,
    pub wal_v8_extent_policy_fast_path_hit_count: u64,
    pub wal_v8_extent_policy_slow_path_lookahead_count: u64,
    pub wal_v8_extent_policy_slow_path_fallocate_only_count: u64,
    pub wal_v8_extent_pending_entered_count: u64,
    pub wal_v8_extent_pending_lock_contended_count: u64,
    pub wal_v8_extent_pending_background_wait_count: u64,
    pub wal_v8_extent_pending_wake_count: u64,
    pub wal_v8_extent_pending_bg_failure_wake_count: u64,
    pub wal_v8_extent_pending_timer_fallback_count: u64,
    pub wal_v8_extent_pending_to_ready_ns_total: u64,
    pub wal_v8_extent_pending_to_ready_samples: u64,
    pub wal_v8_extent_ready_to_retry_ns_total: u64,
    pub wal_v8_extent_ready_to_retry_samples: u64,
    pub wal_v8_extent_lock_wait_to_retry_ns_total: u64,
    pub wal_v8_extent_lock_wait_to_retry_samples: u64,
    pub wal_v8_sync_extent_prepare_count: u64,
    pub wal_v8_sync_extent_prepare_ns: u64,
    /// Cumulative maximum synchronous extent preparation duration since the last
    /// `WriteProfile::reset()`.
    pub wal_v8_sync_extent_prepare_max_ns: u64,
    pub wal_v8_credit_transfer_wait_calls: u64,
    pub wal_v8_credit_transfer_wait_yields: u64,
    pub wal_v8_credit_transfer_wait_ns: u64,
    pub wal_v8_detached_slack_wait_calls: u64,
    pub wal_v8_detached_slack_wait_yields: u64,
    pub wal_v8_detached_slack_wait_ns: u64,
    pub async_point_blocking_batch_count: u64,
    pub async_point_blocking_point_count: u64,
    pub async_point_native_count: u64,
    pub mvcc_wal_only_ns: u64,
    pub wal_write_ns: u64,
    pub wal_validate_ns: u64,
    pub wal_prepare_ns: u64,
    pub wal_encode_ns: u64,
    pub wal_encode_entries_ns: u64,
    pub wal_encode_crc_header_ns: u64,
    pub wal_encode_finish_ns: u64,
    pub wal_enqueue_ns: u64,
    pub wal_sync_ns: u64,
    pub wal_submit_ns: u64,
    pub wal_ring_lock_ns: u64,
    pub wal_sqe_fill_ns: u64,
    pub wal_uring_enter_ns: u64,
    pub wal_cqe_reap_ns: u64,
    pub wal_cqe_count: u64,
    pub wal_inflight_groups_max: u64,
    pub wal_v8_ticket_window_full_wait_requests: u64,
    pub wal_v8_ticket_window_full_wait_count: u64,
    pub wal_v8_ticket_window_full_wait_ns: u64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_grant_batches: u64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_grants: u64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_grant_batch_max: u64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_unclaimed_sum: u64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_unclaimed_max: u64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_grant_to_poll_ns: u64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_grant_polls: u64,
    #[cfg(feature = "bench")]
    pub wal_v8_credit_tickets_sampled_sum: u64,
    #[cfg(feature = "bench")]
    pub wal_v8_inflight_histogram: [u64; 11],
    pub wal_v8_inflight_tickets_max: u64,
    pub wal_v8_inflight_tickets_event_sampled_occupancy_sum: u64,
    pub wal_v8_inflight_tickets_event_sampled_occupancy_samples: u64,
    pub wal_outstanding_write_sqes_max: u64,
    pub wal_sync_count: u64,
    pub wal_sync_groups_total: u64,
    pub wal_worker_eventfd_notifications: u64,
    pub wal_worker_eventfd_writes: u64,
    pub wal_preallocation_ns: u64,
    pub wal_group_gap_ns: u64,
    pub wal_leader_prepare_ns: u64,
    pub wal_fdatasync_ns: u64,
    pub wal_follower_wait_ns: u64,
    pub wal_follower_wait_calls: u64,
    pub wal_follower_condvar_waits: u64,
    pub wal_follower_retry_loops: u64,
    pub memtable_insert_ns: u64,
    pub memtable_publish_ttl_check_ns: u64,
    pub memtable_publish_decode_ns: u64,
    pub memtable_publish_bloom_ns: u64,
    pub memtable_publish_map_ns: u64,
    pub memtable_publish_copy_ns: u64,
    pub memtable_publish_skipmap_ns: u64,
    pub memtable_publish_accounting_ns: u64,
    pub pitr_seal_append_ns: u64,
    pub pitr_seal_bytes: u64,
    pub wal_v8_payload_hash_bytes: u64,
    pub wal_v8_payload_hash_cpu_ns: u64,
    pub wal_v8_header_batch_hash_cpu_ns: u64,
    pub wal_v8_ordered_link_hash_cpu_ns: u64,
    pub wal_v8_post_encode_hash_reread_bytes: u64,
    pub wal_v8_cpu_timing_sampled_tickets: u64,
    pub wal_v8_point_direct_frame_encoded: u64,
    pub retire_durable_fast_path_count: u64,
    pub retire_durable_pinned_fallback_count: u64,
    pub retire_owner_batch_count: u64,
    pub retire_owner_batch_len_hist: [u64; 8],
    pub retire_extracted_spills: u64,
    pub retire_batch_ops_spills: u64,
    pub retire_extracted_grows: u64,
    pub retire_batch_ops_grows: u64,
    pub retire_items_spills: u64,
    pub retire_owner_switches: u64,
    pub retire_ledger_entries: u64,
    pub merged_digest_frames_ready_count: u64,
    pub ordered_single_frame_submit_count: u64,
    pub fallback_out_of_order_count: u64,
    pub fallback_pending_nonempty_count: u64,
    pub fallback_frontier_gap_count: u64,
    pub fallback_packing_count: u64,
    pub fallback_multi_frame_count: u64,
    pub v8_data_group_size_1_count: u64,
    pub v8_data_group_size_2_count: u64,
    pub v8_data_group_size_3_4_count: u64,
    pub v8_data_group_size_5_8_count: u64,
    pub v8_data_group_size_9_16_count: u64,
    pub v8_data_group_size_17_plus_count: u64,
    pub wal_v8_data_write_call_ns: u64,
    pub wal_v8_data_submit_hol_episodes: u64,
    pub wal_v8_data_submit_hol_wait_ns: u64,
    pub wal_v8_data_submit_hol_successor_ticket_wait_ns: u64,
    pub wal_v8_data_submit_hol_max_successors: u64,
    pub wal_v8_digest_order_hol_tickets: u64,
    pub wal_v8_digest_order_hol_wait_ns: u64,
    pub wal_v8_data_completion_hol_tickets: u64,
    pub wal_v8_data_completion_hol_wait_ns: u64,
    pub wal_commit_groups: u64,
    pub wal_commit_solo_groups: u64,
    pub wal_commit_buffers: u64,
    pub wal_commit_bytes: u64,
    pub wal_commit_max_buffers: u64,
    pub wal_commit_max_bytes: u64,
    pub wal_worker_group_size_one_ticket: u64,
    pub wal_worker_group_size_two_tickets: u64,
    pub wal_worker_group_size_three_to_four_tickets: u64,
    pub wal_worker_group_size_five_to_eight_tickets: u64,
    pub wal_worker_group_size_nine_or_more_tickets: u64,
    pub wal_worker_group_size_histogram_enabled: bool,
    pub wal_frontier_writes: u64,
    pub wal_frontier_bytes: u64,
    pub wal_frontier_write_ns: u64,
    pub wal_sync_coalesce_wait_calls: u64,
    pub wal_sync_coalesce_wait_ns: u64,
    pub wal_hol_diagnostics_enabled: bool,
    pub wal_v8_completion_timeline_sample_every: Option<u64>,
    pub wal_v8_durability_sample_every: Option<u64>,
    pub op_count: u64,
}

impl WriteProfileSnapshot {
    pub fn saturating_sub(self, before: Self) -> Self {
        Self {
            batch_build_ns: self.batch_build_ns.saturating_sub(before.batch_build_ns),
            native_preparation_wait_ns: self
                .native_preparation_wait_ns
                .saturating_sub(before.native_preparation_wait_ns),
            native_preparation_wait_count: self
                .native_preparation_wait_count
                .saturating_sub(before.native_preparation_wait_count),
            native_async_credit_wait_ns: self
                .native_async_credit_wait_ns
                .saturating_sub(before.native_async_credit_wait_ns),
            native_async_credit_wait_count: self
                .native_async_credit_wait_count
                .saturating_sub(before.native_async_credit_wait_count),
            direct_tokio_point_count: self
                .direct_tokio_point_count
                .saturating_sub(before.direct_tokio_point_count),
            direct_tokio_prep_ns: self
                .direct_tokio_prep_ns
                .saturating_sub(before.direct_tokio_prep_ns),
            direct_tokio_sequencer_wait_ns: self
                .direct_tokio_sequencer_wait_ns
                .saturating_sub(before.direct_tokio_sequencer_wait_ns),
            direct_tokio_sequencer_hold_ns: self
                .direct_tokio_sequencer_hold_ns
                .saturating_sub(before.direct_tokio_sequencer_hold_ns),
            direct_tokio_sequencer_batch_count: self
                .direct_tokio_sequencer_batch_count
                .saturating_sub(before.direct_tokio_sequencer_batch_count),
            direct_tokio_sequencer_batch_items_total: self
                .direct_tokio_sequencer_batch_items_total
                .saturating_sub(before.direct_tokio_sequencer_batch_items_total),
            direct_tokio_sequencer_batch_size_max: self.direct_tokio_sequencer_batch_size_max,
            direct_tokio_sequencer_singleton_batch_count: self
                .direct_tokio_sequencer_singleton_batch_count
                .saturating_sub(before.direct_tokio_sequencer_singleton_batch_count),
            direct_tokio_sequencer_queue_wait_ns: self
                .direct_tokio_sequencer_queue_wait_ns
                .saturating_sub(before.direct_tokio_sequencer_queue_wait_ns),
            direct_tokio_sequencer_leader_handoff_count: self
                .direct_tokio_sequencer_leader_handoff_count
                .saturating_sub(before.direct_tokio_sequencer_leader_handoff_count),
            direct_tokio_data_submit_ns: self
                .direct_tokio_data_submit_ns
                .saturating_sub(before.direct_tokio_data_submit_ns),
            direct_tokio_reclaim_dispatches: self
                .direct_tokio_reclaim_dispatches
                .saturating_sub(before.direct_tokio_reclaim_dispatches),
            direct_tokio_extent_miss_dispatches: self
                .direct_tokio_extent_miss_dispatches
                .saturating_sub(before.direct_tokio_extent_miss_dispatches),
            direct_tokio_extent_coalesced_waits: self
                .direct_tokio_extent_coalesced_waits
                .saturating_sub(before.direct_tokio_extent_coalesced_waits),
            direct_tokio_extent_wait_ns: self
                .direct_tokio_extent_wait_ns
                .saturating_sub(before.direct_tokio_extent_wait_ns),
            direct_tokio_producer_submit_completion_gap_ns: self
                .direct_tokio_producer_submit_completion_gap_ns
                .saturating_sub(before.direct_tokio_producer_submit_completion_gap_ns),
            wal_v8_point_buf_prealloc_hit_count: self
                .wal_v8_point_buf_prealloc_hit_count
                .saturating_sub(before.wal_v8_point_buf_prealloc_hit_count),
            wal_v8_point_buf_prealloc_permit_exhausted_count: self
                .wal_v8_point_buf_prealloc_permit_exhausted_count
                .saturating_sub(before.wal_v8_point_buf_prealloc_permit_exhausted_count),
            wal_v8_point_buf_prealloc_ineligible_count: self
                .wal_v8_point_buf_prealloc_ineligible_count
                .saturating_sub(before.wal_v8_point_buf_prealloc_ineligible_count),
            wal_v8_in_lock_data_buf_alloc_count: self
                .wal_v8_in_lock_data_buf_alloc_count
                .saturating_sub(before.wal_v8_in_lock_data_buf_alloc_count),
            wal_v8_in_lock_data_buf_prealloc_used_count: self
                .wal_v8_in_lock_data_buf_prealloc_used_count
                .saturating_sub(before.wal_v8_in_lock_data_buf_prealloc_used_count),
            wal_v8_extent_policy_fast_path_hit_count: self
                .wal_v8_extent_policy_fast_path_hit_count
                .saturating_sub(before.wal_v8_extent_policy_fast_path_hit_count),
            wal_v8_extent_policy_slow_path_lookahead_count: self
                .wal_v8_extent_policy_slow_path_lookahead_count
                .saturating_sub(before.wal_v8_extent_policy_slow_path_lookahead_count),
            wal_v8_extent_policy_slow_path_fallocate_only_count: self
                .wal_v8_extent_policy_slow_path_fallocate_only_count
                .saturating_sub(before.wal_v8_extent_policy_slow_path_fallocate_only_count),
            wal_v8_extent_pending_entered_count: self
                .wal_v8_extent_pending_entered_count
                .saturating_sub(before.wal_v8_extent_pending_entered_count),
            wal_v8_extent_pending_lock_contended_count: self
                .wal_v8_extent_pending_lock_contended_count
                .saturating_sub(before.wal_v8_extent_pending_lock_contended_count),
            wal_v8_extent_pending_background_wait_count: self
                .wal_v8_extent_pending_background_wait_count
                .saturating_sub(before.wal_v8_extent_pending_background_wait_count),
            wal_v8_extent_pending_wake_count: self
                .wal_v8_extent_pending_wake_count
                .saturating_sub(before.wal_v8_extent_pending_wake_count),
            wal_v8_extent_pending_bg_failure_wake_count: self
                .wal_v8_extent_pending_bg_failure_wake_count
                .saturating_sub(before.wal_v8_extent_pending_bg_failure_wake_count),
            wal_v8_extent_pending_timer_fallback_count: self
                .wal_v8_extent_pending_timer_fallback_count
                .saturating_sub(before.wal_v8_extent_pending_timer_fallback_count),
            wal_v8_extent_pending_to_ready_ns_total: self
                .wal_v8_extent_pending_to_ready_ns_total
                .saturating_sub(before.wal_v8_extent_pending_to_ready_ns_total),
            wal_v8_extent_pending_to_ready_samples: self
                .wal_v8_extent_pending_to_ready_samples
                .saturating_sub(before.wal_v8_extent_pending_to_ready_samples),
            wal_v8_extent_ready_to_retry_ns_total: self
                .wal_v8_extent_ready_to_retry_ns_total
                .saturating_sub(before.wal_v8_extent_ready_to_retry_ns_total),
            wal_v8_extent_ready_to_retry_samples: self
                .wal_v8_extent_ready_to_retry_samples
                .saturating_sub(before.wal_v8_extent_ready_to_retry_samples),
            wal_v8_extent_lock_wait_to_retry_ns_total: self
                .wal_v8_extent_lock_wait_to_retry_ns_total
                .saturating_sub(before.wal_v8_extent_lock_wait_to_retry_ns_total),
            wal_v8_extent_lock_wait_to_retry_samples: self
                .wal_v8_extent_lock_wait_to_retry_samples
                .saturating_sub(before.wal_v8_extent_lock_wait_to_retry_samples),
            wal_v8_sync_extent_prepare_count: self
                .wal_v8_sync_extent_prepare_count
                .saturating_sub(before.wal_v8_sync_extent_prepare_count),
            wal_v8_sync_extent_prepare_ns: self
                .wal_v8_sync_extent_prepare_ns
                .saturating_sub(before.wal_v8_sync_extent_prepare_ns),
            wal_v8_sync_extent_prepare_max_ns: if self.wal_v8_sync_extent_prepare_count
                <= before.wal_v8_sync_extent_prepare_count
            {
                0
            } else {
                self.wal_v8_sync_extent_prepare_max_ns
            },
            wal_v8_credit_transfer_wait_calls: self
                .wal_v8_credit_transfer_wait_calls
                .saturating_sub(before.wal_v8_credit_transfer_wait_calls),
            wal_v8_credit_transfer_wait_yields: self
                .wal_v8_credit_transfer_wait_yields
                .saturating_sub(before.wal_v8_credit_transfer_wait_yields),
            wal_v8_credit_transfer_wait_ns: self
                .wal_v8_credit_transfer_wait_ns
                .saturating_sub(before.wal_v8_credit_transfer_wait_ns),
            wal_v8_detached_slack_wait_calls: self
                .wal_v8_detached_slack_wait_calls
                .saturating_sub(before.wal_v8_detached_slack_wait_calls),
            wal_v8_detached_slack_wait_yields: self
                .wal_v8_detached_slack_wait_yields
                .saturating_sub(before.wal_v8_detached_slack_wait_yields),
            wal_v8_detached_slack_wait_ns: self
                .wal_v8_detached_slack_wait_ns
                .saturating_sub(before.wal_v8_detached_slack_wait_ns),
            async_point_blocking_batch_count: self
                .async_point_blocking_batch_count
                .saturating_sub(before.async_point_blocking_batch_count),
            async_point_blocking_point_count: self
                .async_point_blocking_point_count
                .saturating_sub(before.async_point_blocking_point_count),
            async_point_native_count: self
                .async_point_native_count
                .saturating_sub(before.async_point_native_count),
            mvcc_wal_only_ns: self
                .mvcc_wal_only_ns
                .saturating_sub(before.mvcc_wal_only_ns),
            wal_write_ns: self.wal_write_ns.saturating_sub(before.wal_write_ns),
            wal_validate_ns: self.wal_validate_ns.saturating_sub(before.wal_validate_ns),
            wal_prepare_ns: self.wal_prepare_ns.saturating_sub(before.wal_prepare_ns),
            wal_encode_ns: self.wal_encode_ns.saturating_sub(before.wal_encode_ns),
            wal_encode_entries_ns: self
                .wal_encode_entries_ns
                .saturating_sub(before.wal_encode_entries_ns),
            wal_encode_crc_header_ns: self
                .wal_encode_crc_header_ns
                .saturating_sub(before.wal_encode_crc_header_ns),
            wal_encode_finish_ns: self
                .wal_encode_finish_ns
                .saturating_sub(before.wal_encode_finish_ns),
            wal_enqueue_ns: self.wal_enqueue_ns.saturating_sub(before.wal_enqueue_ns),
            wal_sync_ns: self.wal_sync_ns.saturating_sub(before.wal_sync_ns),
            wal_submit_ns: self.wal_submit_ns.saturating_sub(before.wal_submit_ns),
            wal_ring_lock_ns: self
                .wal_ring_lock_ns
                .saturating_sub(before.wal_ring_lock_ns),
            wal_sqe_fill_ns: self.wal_sqe_fill_ns.saturating_sub(before.wal_sqe_fill_ns),
            wal_uring_enter_ns: self
                .wal_uring_enter_ns
                .saturating_sub(before.wal_uring_enter_ns),
            wal_cqe_reap_ns: self.wal_cqe_reap_ns.saturating_sub(before.wal_cqe_reap_ns),
            wal_cqe_count: self.wal_cqe_count.saturating_sub(before.wal_cqe_count),
            wal_inflight_groups_max: self.wal_inflight_groups_max,
            wal_v8_ticket_window_full_wait_requests: self
                .wal_v8_ticket_window_full_wait_requests
                .saturating_sub(before.wal_v8_ticket_window_full_wait_requests),
            wal_v8_ticket_window_full_wait_count: self
                .wal_v8_ticket_window_full_wait_count
                .saturating_sub(before.wal_v8_ticket_window_full_wait_count),
            wal_v8_ticket_window_full_wait_ns: self
                .wal_v8_ticket_window_full_wait_ns
                .saturating_sub(before.wal_v8_ticket_window_full_wait_ns),
            #[cfg(feature = "bench")]
            wal_v8_credit_grant_batches: self
                .wal_v8_credit_grant_batches
                .saturating_sub(before.wal_v8_credit_grant_batches),
            #[cfg(feature = "bench")]
            wal_v8_credit_grants: self
                .wal_v8_credit_grants
                .saturating_sub(before.wal_v8_credit_grants),
            #[cfg(feature = "bench")]
            wal_v8_credit_grant_batch_max: self.wal_v8_credit_grant_batch_max,
            #[cfg(feature = "bench")]
            wal_v8_credit_unclaimed_sum: self
                .wal_v8_credit_unclaimed_sum
                .saturating_sub(before.wal_v8_credit_unclaimed_sum),
            #[cfg(feature = "bench")]
            wal_v8_credit_unclaimed_max: self.wal_v8_credit_unclaimed_max,
            #[cfg(feature = "bench")]
            wal_v8_credit_grant_to_poll_ns: self
                .wal_v8_credit_grant_to_poll_ns
                .saturating_sub(before.wal_v8_credit_grant_to_poll_ns),
            #[cfg(feature = "bench")]
            wal_v8_credit_grant_polls: self
                .wal_v8_credit_grant_polls
                .saturating_sub(before.wal_v8_credit_grant_polls),
            #[cfg(feature = "bench")]
            wal_v8_credit_tickets_sampled_sum: self
                .wal_v8_credit_tickets_sampled_sum
                .saturating_sub(before.wal_v8_credit_tickets_sampled_sum),
            #[cfg(feature = "bench")]
            wal_v8_inflight_histogram: std::array::from_fn(|i| {
                self.wal_v8_inflight_histogram[i]
                    .saturating_sub(before.wal_v8_inflight_histogram[i])
            }),
            wal_v8_inflight_tickets_max: self.wal_v8_inflight_tickets_max,
            wal_v8_inflight_tickets_event_sampled_occupancy_sum: self
                .wal_v8_inflight_tickets_event_sampled_occupancy_sum
                .saturating_sub(before.wal_v8_inflight_tickets_event_sampled_occupancy_sum),
            wal_v8_inflight_tickets_event_sampled_occupancy_samples: self
                .wal_v8_inflight_tickets_event_sampled_occupancy_samples
                .saturating_sub(before.wal_v8_inflight_tickets_event_sampled_occupancy_samples),
            wal_outstanding_write_sqes_max: self.wal_outstanding_write_sqes_max,
            wal_sync_count: self.wal_sync_count.saturating_sub(before.wal_sync_count),
            wal_sync_groups_total: self
                .wal_sync_groups_total
                .saturating_sub(before.wal_sync_groups_total),
            wal_worker_eventfd_notifications: self
                .wal_worker_eventfd_notifications
                .saturating_sub(before.wal_worker_eventfd_notifications),
            wal_worker_eventfd_writes: self
                .wal_worker_eventfd_writes
                .saturating_sub(before.wal_worker_eventfd_writes),
            wal_preallocation_ns: self
                .wal_preallocation_ns
                .saturating_sub(before.wal_preallocation_ns),
            wal_group_gap_ns: self
                .wal_group_gap_ns
                .saturating_sub(before.wal_group_gap_ns),
            wal_leader_prepare_ns: self
                .wal_leader_prepare_ns
                .saturating_sub(before.wal_leader_prepare_ns),
            wal_fdatasync_ns: self
                .wal_fdatasync_ns
                .saturating_sub(before.wal_fdatasync_ns),
            wal_follower_wait_ns: self
                .wal_follower_wait_ns
                .saturating_sub(before.wal_follower_wait_ns),
            wal_follower_wait_calls: self
                .wal_follower_wait_calls
                .saturating_sub(before.wal_follower_wait_calls),
            wal_follower_condvar_waits: self
                .wal_follower_condvar_waits
                .saturating_sub(before.wal_follower_condvar_waits),
            wal_follower_retry_loops: self
                .wal_follower_retry_loops
                .saturating_sub(before.wal_follower_retry_loops),
            memtable_insert_ns: self
                .memtable_insert_ns
                .saturating_sub(before.memtable_insert_ns),
            memtable_publish_ttl_check_ns: self
                .memtable_publish_ttl_check_ns
                .saturating_sub(before.memtable_publish_ttl_check_ns),
            memtable_publish_decode_ns: self
                .memtable_publish_decode_ns
                .saturating_sub(before.memtable_publish_decode_ns),
            memtable_publish_bloom_ns: self
                .memtable_publish_bloom_ns
                .saturating_sub(before.memtable_publish_bloom_ns),
            memtable_publish_map_ns: self
                .memtable_publish_map_ns
                .saturating_sub(before.memtable_publish_map_ns),
            memtable_publish_copy_ns: self
                .memtable_publish_copy_ns
                .saturating_sub(before.memtable_publish_copy_ns),
            memtable_publish_skipmap_ns: self
                .memtable_publish_skipmap_ns
                .saturating_sub(before.memtable_publish_skipmap_ns),
            memtable_publish_accounting_ns: self
                .memtable_publish_accounting_ns
                .saturating_sub(before.memtable_publish_accounting_ns),
            pitr_seal_append_ns: self
                .pitr_seal_append_ns
                .saturating_sub(before.pitr_seal_append_ns),
            pitr_seal_bytes: self.pitr_seal_bytes.saturating_sub(before.pitr_seal_bytes),
            wal_v8_payload_hash_bytes: self
                .wal_v8_payload_hash_bytes
                .saturating_sub(before.wal_v8_payload_hash_bytes),
            wal_v8_payload_hash_cpu_ns: self
                .wal_v8_payload_hash_cpu_ns
                .saturating_sub(before.wal_v8_payload_hash_cpu_ns),
            wal_v8_header_batch_hash_cpu_ns: self
                .wal_v8_header_batch_hash_cpu_ns
                .saturating_sub(before.wal_v8_header_batch_hash_cpu_ns),
            wal_v8_ordered_link_hash_cpu_ns: self
                .wal_v8_ordered_link_hash_cpu_ns
                .saturating_sub(before.wal_v8_ordered_link_hash_cpu_ns),
            wal_v8_post_encode_hash_reread_bytes: self
                .wal_v8_post_encode_hash_reread_bytes
                .saturating_sub(before.wal_v8_post_encode_hash_reread_bytes),
            wal_v8_cpu_timing_sampled_tickets: self
                .wal_v8_cpu_timing_sampled_tickets
                .saturating_sub(before.wal_v8_cpu_timing_sampled_tickets),
            wal_v8_point_direct_frame_encoded: self
                .wal_v8_point_direct_frame_encoded
                .saturating_sub(before.wal_v8_point_direct_frame_encoded),
            retire_durable_fast_path_count: self
                .retire_durable_fast_path_count
                .saturating_sub(before.retire_durable_fast_path_count),
            retire_durable_pinned_fallback_count: self
                .retire_durable_pinned_fallback_count
                .saturating_sub(before.retire_durable_pinned_fallback_count),
            retire_owner_batch_count: self
                .retire_owner_batch_count
                .saturating_sub(before.retire_owner_batch_count),
            retire_owner_batch_len_hist: std::array::from_fn(|i| {
                self.retire_owner_batch_len_hist[i]
                    .saturating_sub(before.retire_owner_batch_len_hist[i])
            }),
            retire_extracted_spills: self
                .retire_extracted_spills
                .saturating_sub(before.retire_extracted_spills),
            retire_batch_ops_spills: self
                .retire_batch_ops_spills
                .saturating_sub(before.retire_batch_ops_spills),
            retire_extracted_grows: self
                .retire_extracted_grows
                .saturating_sub(before.retire_extracted_grows),
            retire_batch_ops_grows: self
                .retire_batch_ops_grows
                .saturating_sub(before.retire_batch_ops_grows),
            retire_items_spills: self
                .retire_items_spills
                .saturating_sub(before.retire_items_spills),
            retire_owner_switches: self
                .retire_owner_switches
                .saturating_sub(before.retire_owner_switches),
            retire_ledger_entries: self
                .retire_ledger_entries
                .saturating_sub(before.retire_ledger_entries),
            merged_digest_frames_ready_count: self
                .merged_digest_frames_ready_count
                .saturating_sub(before.merged_digest_frames_ready_count),
            ordered_single_frame_submit_count: self
                .ordered_single_frame_submit_count
                .saturating_sub(before.ordered_single_frame_submit_count),
            fallback_out_of_order_count: self
                .fallback_out_of_order_count
                .saturating_sub(before.fallback_out_of_order_count),
            fallback_pending_nonempty_count: self
                .fallback_pending_nonempty_count
                .saturating_sub(before.fallback_pending_nonempty_count),
            fallback_frontier_gap_count: self
                .fallback_frontier_gap_count
                .saturating_sub(before.fallback_frontier_gap_count),
            fallback_packing_count: self
                .fallback_packing_count
                .saturating_sub(before.fallback_packing_count),
            fallback_multi_frame_count: self
                .fallback_multi_frame_count
                .saturating_sub(before.fallback_multi_frame_count),
            v8_data_group_size_1_count: self
                .v8_data_group_size_1_count
                .saturating_sub(before.v8_data_group_size_1_count),
            v8_data_group_size_2_count: self
                .v8_data_group_size_2_count
                .saturating_sub(before.v8_data_group_size_2_count),
            v8_data_group_size_3_4_count: self
                .v8_data_group_size_3_4_count
                .saturating_sub(before.v8_data_group_size_3_4_count),
            v8_data_group_size_5_8_count: self
                .v8_data_group_size_5_8_count
                .saturating_sub(before.v8_data_group_size_5_8_count),
            v8_data_group_size_9_16_count: self
                .v8_data_group_size_9_16_count
                .saturating_sub(before.v8_data_group_size_9_16_count),
            v8_data_group_size_17_plus_count: self
                .v8_data_group_size_17_plus_count
                .saturating_sub(before.v8_data_group_size_17_plus_count),
            wal_v8_data_write_call_ns: self
                .wal_v8_data_write_call_ns
                .saturating_sub(before.wal_v8_data_write_call_ns),
            wal_v8_data_submit_hol_episodes: self
                .wal_v8_data_submit_hol_episodes
                .saturating_sub(before.wal_v8_data_submit_hol_episodes),
            wal_v8_data_submit_hol_wait_ns: self
                .wal_v8_data_submit_hol_wait_ns
                .saturating_sub(before.wal_v8_data_submit_hol_wait_ns),
            wal_v8_data_submit_hol_successor_ticket_wait_ns: self
                .wal_v8_data_submit_hol_successor_ticket_wait_ns
                .saturating_sub(before.wal_v8_data_submit_hol_successor_ticket_wait_ns),
            wal_v8_data_submit_hol_max_successors: self.wal_v8_data_submit_hol_max_successors,
            wal_v8_digest_order_hol_tickets: self
                .wal_v8_digest_order_hol_tickets
                .saturating_sub(before.wal_v8_digest_order_hol_tickets),
            wal_v8_digest_order_hol_wait_ns: self
                .wal_v8_digest_order_hol_wait_ns
                .saturating_sub(before.wal_v8_digest_order_hol_wait_ns),
            wal_v8_data_completion_hol_tickets: self
                .wal_v8_data_completion_hol_tickets
                .saturating_sub(before.wal_v8_data_completion_hol_tickets),
            wal_v8_data_completion_hol_wait_ns: self
                .wal_v8_data_completion_hol_wait_ns
                .saturating_sub(before.wal_v8_data_completion_hol_wait_ns),
            wal_commit_groups: self
                .wal_commit_groups
                .saturating_sub(before.wal_commit_groups),
            wal_commit_solo_groups: self
                .wal_commit_solo_groups
                .saturating_sub(before.wal_commit_solo_groups),
            wal_commit_buffers: self
                .wal_commit_buffers
                .saturating_sub(before.wal_commit_buffers),
            wal_commit_bytes: self
                .wal_commit_bytes
                .saturating_sub(before.wal_commit_bytes),
            wal_commit_max_buffers: self.wal_commit_max_buffers,
            wal_commit_max_bytes: self.wal_commit_max_bytes,
            wal_worker_group_size_one_ticket: self
                .wal_worker_group_size_one_ticket
                .saturating_sub(before.wal_worker_group_size_one_ticket),
            wal_worker_group_size_two_tickets: self
                .wal_worker_group_size_two_tickets
                .saturating_sub(before.wal_worker_group_size_two_tickets),
            wal_worker_group_size_three_to_four_tickets: self
                .wal_worker_group_size_three_to_four_tickets
                .saturating_sub(before.wal_worker_group_size_three_to_four_tickets),
            wal_worker_group_size_five_to_eight_tickets: self
                .wal_worker_group_size_five_to_eight_tickets
                .saturating_sub(before.wal_worker_group_size_five_to_eight_tickets),
            wal_worker_group_size_nine_or_more_tickets: self
                .wal_worker_group_size_nine_or_more_tickets
                .saturating_sub(before.wal_worker_group_size_nine_or_more_tickets),
            wal_worker_group_size_histogram_enabled: self.wal_worker_group_size_histogram_enabled,
            wal_frontier_writes: self
                .wal_frontier_writes
                .saturating_sub(before.wal_frontier_writes),
            wal_frontier_bytes: self
                .wal_frontier_bytes
                .saturating_sub(before.wal_frontier_bytes),
            wal_frontier_write_ns: self
                .wal_frontier_write_ns
                .saturating_sub(before.wal_frontier_write_ns),
            wal_sync_coalesce_wait_calls: self
                .wal_sync_coalesce_wait_calls
                .saturating_sub(before.wal_sync_coalesce_wait_calls),
            wal_sync_coalesce_wait_ns: self
                .wal_sync_coalesce_wait_ns
                .saturating_sub(before.wal_sync_coalesce_wait_ns),
            wal_hol_diagnostics_enabled: self.wal_hol_diagnostics_enabled,
            wal_v8_completion_timeline_sample_every: self.wal_v8_completion_timeline_sample_every,
            wal_v8_durability_sample_every: self.wal_v8_durability_sample_every,
            op_count: self.op_count.saturating_sub(before.op_count),
        }
    }

    pub fn batch_build_ms(&self) -> f64 {
        self.batch_build_ns as f64 / 1_000_000.0
    }

    pub fn mvcc_wal_only_ms(&self) -> f64 {
        self.mvcc_wal_only_ns as f64 / 1_000_000.0
    }

    pub fn wal_write_ms(&self) -> f64 {
        self.wal_write_ns as f64 / 1_000_000.0
    }

    pub fn wal_ring_lock_ms(&self) -> f64 {
        self.wal_ring_lock_ns as f64 / 1_000_000.0
    }

    pub fn wal_sqe_fill_ms(&self) -> f64 {
        self.wal_sqe_fill_ns as f64 / 1_000_000.0
    }

    pub fn wal_uring_enter_ms(&self) -> f64 {
        self.wal_uring_enter_ns as f64 / 1_000_000.0
    }

    pub fn wal_cqe_reap_ms(&self) -> f64 {
        self.wal_cqe_reap_ns as f64 / 1_000_000.0
    }

    pub fn wal_group_gap_ms(&self) -> f64 {
        self.wal_group_gap_ns as f64 / 1_000_000.0
    }

    pub fn wal_leader_prepare_ms(&self) -> f64 {
        self.wal_leader_prepare_ns as f64 / 1_000_000.0
    }

    pub fn wal_validate_ms(&self) -> f64 {
        self.wal_validate_ns as f64 / 1_000_000.0
    }

    pub fn wal_prepare_ms(&self) -> f64 {
        self.wal_prepare_ns as f64 / 1_000_000.0
    }

    pub fn wal_encode_ms(&self) -> f64 {
        self.wal_encode_ns as f64 / 1_000_000.0
    }

    pub fn wal_encode_entries_ms(&self) -> f64 {
        self.wal_encode_entries_ns as f64 / 1_000_000.0
    }

    pub fn wal_encode_crc_header_ms(&self) -> f64 {
        self.wal_encode_crc_header_ns as f64 / 1_000_000.0
    }

    pub fn wal_encode_finish_ms(&self) -> f64 {
        self.wal_encode_finish_ns as f64 / 1_000_000.0
    }

    pub fn wal_enqueue_ms(&self) -> f64 {
        self.wal_enqueue_ns as f64 / 1_000_000.0
    }

    pub fn wal_sync_ms(&self) -> f64 {
        self.wal_sync_ns as f64 / 1_000_000.0
    }

    pub fn wal_submit_ms(&self) -> f64 {
        self.wal_submit_ns as f64 / 1_000_000.0
    }

    pub fn wal_fdatasync_ms(&self) -> f64 {
        self.wal_fdatasync_ns as f64 / 1_000_000.0
    }

    pub fn wal_follower_wait_ms(&self) -> f64 {
        self.wal_follower_wait_ns as f64 / 1_000_000.0
    }

    pub fn memtable_insert_ms(&self) -> f64 {
        self.memtable_insert_ns as f64 / 1_000_000.0
    }

    pub fn memtable_publish_ttl_check_ms(&self) -> f64 {
        self.memtable_publish_ttl_check_ns as f64 / 1_000_000.0
    }

    pub fn memtable_publish_decode_ms(&self) -> f64 {
        self.memtable_publish_decode_ns as f64 / 1_000_000.0
    }

    pub fn memtable_publish_bloom_ms(&self) -> f64 {
        self.memtable_publish_bloom_ns as f64 / 1_000_000.0
    }

    pub fn memtable_publish_map_ms(&self) -> f64 {
        self.memtable_publish_map_ns as f64 / 1_000_000.0
    }

    pub fn memtable_publish_copy_ms(&self) -> f64 {
        self.memtable_publish_copy_ns as f64 / 1_000_000.0
    }

    pub fn memtable_publish_skipmap_ms(&self) -> f64 {
        self.memtable_publish_skipmap_ns as f64 / 1_000_000.0
    }

    pub fn memtable_publish_accounting_ms(&self) -> f64 {
        self.memtable_publish_accounting_ns as f64 / 1_000_000.0
    }

    pub fn pitr_seal_append_ms(&self) -> f64 {
        self.pitr_seal_append_ns as f64 / 1_000_000.0
    }

    /// Bytes the seal hashed per recorded operation.
    pub fn pitr_seal_bytes_per_op(&self) -> f64 {
        if self.op_count == 0 {
            return 0.0;
        }

        self.pitr_seal_bytes as f64 / self.op_count as f64
    }

    pub fn total_ms(&self) -> f64 {
        self.batch_build_ms()
            + self.mvcc_wal_only_ms().max(self.wal_write_ms())
            + self.wal_sync_ms()
            + self.memtable_insert_ms()
    }

    /// The phase report the profiling harnesses print.
    ///
    /// Lives here so `write-perf` and `pitr-perf` render identical tables - the
    /// PITR-enabled path goes through WAL v5 encoding and seal accounting that
    /// the v4 path does not, and comparing the two phases side by side is the
    /// point of having it in both. Returns `None` when nothing was recorded,
    /// which is what a build without the `bench` feature produces.
    pub fn format_report(&self, label: &str) -> Option<String> {
        if self.op_count == 0 {
            return None;
        }
        let total = self.total_ms();

        Some(format!(
            "\n--- write profile: {label} ({} ops) ---\n  \
             batch_build:  {:>8.2} ms\n  \
             mvcc_wal_only:{:>8.2} ms\n  \
             wal_write:    {:>8.2} ms  ({:>5.1}%)\n  \
             wal_validate: {:>8.2} ms\n  \
             wal_prepare:  {:>8.2} ms\n  \
             wal_encode:   {:>8.2} ms\n  \
             encode_parts: entries={:>7.2} ms  crc_header={:>7.2} ms  finish={:>7.2} ms\n  \
             wal_enqueue:  {:>8.2} ms\n  \
             wal_sync:     {:>8.2} ms  ({:>5.1}%)\n  \
             wal_submit:   {:>8.2} ms\n  \
             submit_parts: ring_lock={:>7.2} ms  sqe_fill={:>7.2} ms  uring_enter={:>7.2} ms  cqe_reap={:>7.2} ms\n  \
             cqe_count:    {:>7}  (clean run: equal to commit buffers)\n  \
             pipeline_peak: groups={} outstanding_write_sqes={} (software depth; not device queue depth)\n  \
             syncs:        count={} groups={} avg_groups={:.2} worker_eventfd_notifications={} writes={}\n  \
             preallocation:{:>8.2} ms\n  \
             group_gap:    {:>8.2} ms  (previous release -> next leader enters; includes idle)\n  \
             leader_prep:  {:>8.2} ms  (enter -> first SQE: drain, peer spin, accounting)\n  \
             fdatasync:    {:>8.2} ms\n  \
             follower_wait:{:>8.2} ms\n  \
             pitr_seal:    {:>8.2} ms  (v5 only: leader hashes its group after fdatasync; subset of wal_sync)\n  \
             seal_bytes:   avg={:>8.1} B/op  total={:>12} B\n  \
             follower_events: calls={:>7}  parks={:>7}  retries={:>7}\n  \
             memtable:     {:>8.2} ms  ({:>5.1}%)\n  \
             publish_parts: ttl={:>7.2} ms  decode={:>7.2} ms  bloom={:>7.2} ms  map={:>7.2} ms\n  \
             publish_map:   copy={:>7.2} ms  skipmap={:>7.2} ms  accounting={:>7.2} ms\n  \
             commit_groups: {:>7}  solo={:>7} ({:>5.1}%)  avg_bufs={:>5.2}  max_bufs={:>3}\n  \
             commit_bytes:  avg={:>8.0} B  max={:>8} B\n  \
            total:        {:>8.2} ms",
            self.op_count,
            self.batch_build_ms(),
            self.mvcc_wal_only_ms(),
            self.wal_write_ms(),
            if total > 0.0 {
                self.wal_write_ms() / total * 100.0
            } else {
                0.0
            },
            self.wal_validate_ms(),
            self.wal_prepare_ms(),
            self.wal_encode_ms(),
            self.wal_encode_entries_ms(),
            self.wal_encode_crc_header_ms(),
            self.wal_encode_finish_ms(),
            self.wal_enqueue_ms(),
            self.wal_sync_ms(),
            self.wal_sync_pct(),
            self.wal_submit_ms(),
            self.wal_ring_lock_ms(),
            self.wal_sqe_fill_ms(),
            self.wal_uring_enter_ms(),
            self.wal_cqe_reap_ms(),
            self.wal_cqe_count,
            self.wal_inflight_groups_max,
            self.wal_outstanding_write_sqes_max,
            self.wal_sync_count,
            self.wal_sync_groups_total,
            if self.wal_sync_count == 0 {
                0.0
            } else {
                self.wal_sync_groups_total as f64 / self.wal_sync_count as f64
            },
            self.wal_worker_eventfd_notifications,
            self.wal_worker_eventfd_writes,
            self.wal_preallocation_ns as f64 / 1_000_000.0,
            self.wal_group_gap_ms(),
            self.wal_leader_prepare_ms(),
            self.wal_fdatasync_ms(),
            self.wal_follower_wait_ms(),
            self.pitr_seal_append_ms(),
            self.pitr_seal_bytes_per_op(),
            self.pitr_seal_bytes,
            self.wal_follower_wait_calls,
            self.wal_follower_condvar_waits,
            self.wal_follower_retry_loops,
            self.memtable_insert_ms(),
            if total > 0.0 {
                self.memtable_insert_ms() / total * 100.0
            } else {
                0.0
            },
            self.memtable_publish_ttl_check_ms(),
            self.memtable_publish_decode_ms(),
            self.memtable_publish_bloom_ms(),
            self.memtable_publish_map_ms(),
            self.memtable_publish_copy_ms(),
            self.memtable_publish_skipmap_ms(),
            self.memtable_publish_accounting_ms(),
            self.wal_commit_groups,
            self.wal_commit_solo_groups,
            self.wal_commit_solo_pct(),
            self.wal_commit_avg_buffers(),
            self.wal_commit_max_buffers,
            self.wal_commit_avg_bytes(),
            self.wal_commit_max_bytes,
            total,
        ))
    }

    pub fn wal_sync_pct(&self) -> f64 {
        let total = self.total_ms();

        if total == 0.0 {
            0.0
        } else {
            self.wal_sync_ms() / total * 100.0
        }
    }

    pub fn wal_commit_avg_buffers(&self) -> f64 {
        if self.wal_commit_groups == 0 {
            0.0
        } else {
            self.wal_commit_buffers as f64 / self.wal_commit_groups as f64
        }
    }

    pub fn wal_commit_avg_bytes(&self) -> f64 {
        if self.wal_commit_groups == 0 {
            0.0
        } else {
            self.wal_commit_bytes as f64 / self.wal_commit_groups as f64
        }
    }

    pub fn wal_commit_solo_pct(&self) -> f64 {
        if self.wal_commit_groups == 0 {
            0.0
        } else {
            self.wal_commit_solo_groups as f64 / self.wal_commit_groups as f64 * 100.0
        }
    }
}

/// Immutable range-tombstone view for frozen memtables.
///
/// After a memtable is frozen, its range-tombstone set becomes read-only.
/// This wrapper adds a lazily-built fragment cache (`OnceLock`) so that all
/// readers of the same immutable memtable share the same fragmented view,
/// avoiding the stale-install race that affects the active memtable.
pub struct ImmutableRangeTombstoneSet {
    /// Raw tombstone entries shared with the frozen memtable.
    raw: Arc<SkipMap<RangeTombstoneKey, Bytes>>,
    /// Lazily-built non-overlapping fragment view.
    fragments: OnceLock<Arc<[RangeTombstoneFragment]>>,
}

impl ImmutableRangeTombstoneSet {
    /// Wrap a `RangeTombstoneSet`'s raw skipmap into an immutable view.
    pub fn from_range_tombstone_set(set: &RangeTombstoneSet) -> Self {
        Self {
            raw: Arc::clone(set.raw()),
            fragments: OnceLock::new(),
        }
    }

    /// Return a reference to the fragmented view, building it lazily on first
    /// access. Returns `&Arc` to avoid cloning on the hot point-lookup path.
    pub fn fragments(&self) -> &Arc<[RangeTombstoneFragment]> {
        self.fragments.get_or_init(|| {
            let frags = fragment_range(&self.raw);

            Arc::from(frags)
        })
    }

    /// Find the newest covering tombstone timestamp for `user_key` at `read_ts`.
    ///
    /// Delegates to [`crate::range_tombstone::find_newest_covering_ts`] to
    /// avoid duplicating the binary-search logic.
    pub fn newest_covering_ts(&self, user_key: &[u8], read_ts: u64) -> Option<u64> {
        let frags = self.fragments();

        crate::range_tombstone::find_newest_covering_ts(frags, user_key, read_ts)
    }

    /// Build a `RangeTombstoneIterator` for scan-path use.
    pub fn iter(&self) -> RangeTombstoneIterator {
        RangeTombstoneIterator::new(self.fragments().clone())
    }
}

/// A basic mem-table based on crossbeam-skiplist.
pub(crate) type MemTableAsyncDropTx =
    std::sync::Weak<crossbeam_channel::Sender<Arc<SkipMap<Bytes, Bytes>>>>;

/// A basic memtable implementation. It will be incrementally extended in other modules.
pub struct MemTable {
    map: Arc<SkipMap<Bytes, Bytes>>,
    wal: Option<Wal>,
    wal_path: Option<PathBuf>,
    pitr_segment_id: OnceLock<Option<u64>>,
    /// True when this memtable's source image is an immutable or active v7
    /// PITR WAL. Sealed recovery retains the source without attaching a writer.
    wal_v7_source: bool,
    /// True when this memtable was replayed from a frozen v8 PITR WAL. V8
    /// sealed sources are read-only and retain their format identity for PITR.
    wal_v8_source: bool,
    /// True when this memtable was replayed from a frozen or freezing v9 PITR
    /// WAL without an active writer attached.
    wal_v9_source: bool,
    /// Owns the recovered v8 image's persistent spool and workspace charges.
    wal_v8_reservation_owner: Option<Arc<crate::wal::v8::resource::WalV8ReservationOwner>>,
    #[cfg(target_os = "linux")]
    v8_incremental_seal: Mutex<Option<crate::pitr::seal::V8IncrementalSealWorker>>,
    #[cfg(target_os = "linux")]
    v8_multi_lane_incremental_seal: Mutex<Option<crate::pitr::seal::MultiLaneV8IncrementalSeal>>,
    /// Standalone V8 `seal_index_bytes` reservations transferred off a rotated
    /// multi-lane runtime so the charge stays live until this frozen MemTable
    /// is flushed and dropped (instead of accumulating until WAL reclamation).
    #[cfg(target_os = "linux")]
    wal_v8_seal_index_reservations: Mutex<Vec<crate::wal::v7::admission::WalV7Reservation>>,
    /// Per-lane read-only sealing reservation owners retained when a multi-lane
    /// V8 active MemTable is recovered in durable `Sealing` or active `Abandoned`
    /// state so `resume_pitr` can validate and transfer each lane's reservations.
    #[cfg(target_os = "linux")]
    wal_v8_sealing_lane_owners: Vec<Arc<crate::wal::v8::resource::WalV8ReservationOwner>>,
    /// Physical length and ticket count of a read-only sealed v8 source.
    wal_v8_sealed_boundary: Option<crate::pitr::manifest::ImmutableBoundary>,
    /// Terminal cursor retained while a durable Sealing source is recovered
    /// read-only. Explicit resume uses it to finish sealing without starting an
    /// append runtime for the frozen source.
    wal_v7_sealing_frontier: Option<crate::wal::v7::allocator::WalV7FrontierCursor>,
    wal_v7_reservation_owner: Option<Arc<WalV7ReservationOwner>>,
    wal_v7_seal_index: Option<Mutex<Vec<u64>>>,
    id: usize,
    approximate_size: Arc<AtomicUsize>,
    /// One-past the highest ticket assigned by WAL writes in this memtable.
    /// Zero means "no WAL writes yet", which avoids ambiguity with ticket 0.
    last_ticket: AtomicU64,
    /// When true, values in the map are kind-prefixed: `[KvKind:1][payload]`.
    vlog_enabled: bool,
    /// Incremental bloom filter for negative lookups. Avoids skiplist epoch pin
    /// overhead when the key is not in this memtable.
    bloom: IncrementalBloom,
    /// Range tombstones stored in this memtable.
    range_tombstones: RangeTombstoneSet,
    /// Whether any value published into this memtable carries TTL metadata.
    has_ttl_entries: AtomicBool,
    /// Immutable range-tombstone view with cached fragments, set after freeze.
    /// Uses `OnceLock` for interior mutability so it can be initialized through
    /// `&self` (the memtable may already be inside an `Arc` when frozen).
    immutable_range_tombstones: OnceLock<ImmutableRangeTombstoneSet>,
    /// Write-path profiling counters. Uses `ArcSwap` so the profile can be
    /// replaced after construction (e.g., to share the engine-level profile).
    write_profile: arc_swap::ArcSwap<WriteProfile>,
    recovered_recorded_at: Option<crate::pitr::RecordedAt>,
    async_drop_tx: OnceLock<MemTableAsyncDropTx>,
}

impl Drop for MemTable {
    fn drop(&mut self) {
        if let Some(tx) = self.async_drop_tx.get().and_then(std::sync::Weak::upgrade) {
            let map = std::mem::replace(&mut self.map, Arc::new(SkipMap::new()));
            if let Err(
                crossbeam_channel::TrySendError::Full(map)
                | crossbeam_channel::TrySendError::Disconnected(map),
            ) = tx.try_send(map)
            {
                drop(map);
            }
        }
    }
}

/// Create a bound of `Bytes` from a bound of `&[u8]`.
pub(crate) fn map_bound(bound: Bound<&[u8]>) -> Bound<Bytes> {
    match bound {
        Bound::Included(x) => Bound::Included(Bytes::copy_from_slice(x)),
        Bound::Excluded(x) => Bound::Excluded(Bytes::copy_from_slice(x)),
        Bound::Unbounded => Bound::Unbounded,
    }
}

impl MemTable {
    /// Register the background drop channel used by [`Drop`] so whichever
    /// thread releases the final `Arc<MemTable>` (flush worker or a foreground
    /// reader holding an old `Arc<LsmStorageState>`) offloads the `SkipMap`
    /// node deallocation off the critical path.
    pub(crate) fn arm_async_map_drop(&self, tx: MemTableAsyncDropTx) {
        let _ = self.async_drop_tx.set(tx);
    }

    /// Create a new mem-table. `id` is the sst_id when flushing this memtable to SST.
    /// When `vlog_enabled` is true, values are stored with a [`KvKind`] prefix byte.
    pub fn create(id: usize, vlog_enabled: bool) -> Self {
        Self {
            map: Arc::new(SkipMap::new()),
            wal: None,
            wal_path: None,
            pitr_segment_id: OnceLock::new(),
            wal_v7_source: false,
            wal_v8_source: false,
            wal_v9_source: false,
            wal_v8_reservation_owner: None,
            #[cfg(target_os = "linux")]
            v8_incremental_seal: Mutex::new(None),
            #[cfg(target_os = "linux")]
            v8_multi_lane_incremental_seal: Mutex::new(None),
            #[cfg(target_os = "linux")]
            wal_v8_seal_index_reservations: Mutex::new(Vec::new()),
            #[cfg(target_os = "linux")]
            wal_v8_sealing_lane_owners: Vec::new(),
            wal_v8_sealed_boundary: None,
            wal_v7_sealing_frontier: None,
            wal_v7_reservation_owner: None,
            wal_v7_seal_index: None,
            id,
            approximate_size: Arc::new(AtomicUsize::new(0)),
            last_ticket: AtomicU64::new(0),
            vlog_enabled,
            bloom: IncrementalBloom::new(BLOOM_EXPECTED_ENTRIES, BLOOM_FALSE_POSITIVE_RATE),
            range_tombstones: RangeTombstoneSet::new(),
            has_ttl_entries: AtomicBool::new(false),
            immutable_range_tombstones: OnceLock::new(),
            write_profile: arc_swap::ArcSwap::new(Arc::new(WriteProfile::default())),
            recovered_recorded_at: None,
            async_drop_tx: OnceLock::new(),
        }
    }

    /// Create a new mem-table with vLog (kind-prefixed values).
    pub fn create_vlog(id: usize) -> Self {
        Self::create(id, true)
    }

    /// Create a new mem-table with the default parallel v4 WAL.
    pub fn create_with_wal(id: usize, vlog_enabled: bool, path: impl AsRef<Path>) -> Result<Self> {
        Self::create_with_wal_and_mode(id, vlog_enabled, path, WalIoMode::default())
    }

    pub(crate) fn create_with_wal_and_mode(
        id: usize,
        vlog_enabled: bool,
        path: impl AsRef<Path>,
        io_mode: WalIoMode,
    ) -> Result<Self> {
        let mut ret = Self::create(id, vlog_enabled);
        let path = path.as_ref().to_path_buf();
        ret.wal = Some(Wal::create_with_io_mode(&path, io_mode)?);
        ret.wal_path = Some(path);

        Ok(ret)
    }

    #[allow(dead_code)]
    pub(crate) fn with_v8_multi_lane_wal(
        id: usize,
        vlog_enabled: bool,
        multi_lane: crate::wal::v8::multi_lane::MultiLaneV8Wal,
    ) -> Result<Self> {
        let mut ret = Self::create(id, vlog_enabled);
        let is_v9 = multi_lane.wal_format() == crate::pitr::manifest::PitrWalFormat::V9;
        ret.wal = Some(Wal::from_v8_multi_lane(multi_lane)?);
        ret.wal_v8_source = true;
        ret.wal_v9_source = is_v9;

        Ok(ret)
    }

    #[allow(dead_code)]
    pub(crate) fn create_with_wal_v5(
        id: usize,
        vlog_enabled: bool,
        path: impl AsRef<Path>,
        header: crate::pitr::WalV5Header,
    ) -> Result<Self> {
        let mut ret = Self::create(id, vlog_enabled);
        let path = path.as_ref().to_path_buf();
        ret.wal = Some(Wal::create_v5(&path, header)?);
        ret.wal_path = Some(path);

        Ok(ret)
    }

    /// Create a fresh v7 Active segment with its canonical header and
    /// generation-zero FRONTIER, then attach the selected writer runtime.
    /// The caller must first persist the manifest obligation authorizing this
    /// segment and its predecessor, and reserve both the installed image and
    /// atomic-install staging extent before the predecessor's Sealing intent.
    #[cfg(target_os = "linux")]
    #[allow(dead_code)] // Connected to the v7 recovery-point successor transition next.
    pub(crate) fn create_with_wal_v7_active(
        id: usize,
        vlog_enabled: bool,
        path: impl AsRef<Path>,
        mut header: crate::wal::v7::codec::WalV7Header,
        max_file_size: u64,
        retained_resources: Arc<WalV7RetainedResources>,
        io_mode: WalIoMode,
    ) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let image_len = u64::try_from(
            crate::wal::v7::codec::WAL_V7_HEADER_LEN + crate::wal::v7::codec::WAL_V7_FRAME_LEN,
        )?;
        anyhow::ensure!(
            image_len <= max_file_size,
            "v7 segment limit cannot hold an empty Active image"
        );
        anyhow::ensure!(
            retained_resources.has_pending_successor(header.segment_id.0)
                || retained_resources.has_segment_reservation(header.segment_id.0),
            "v7 successor capacity was not reserved before its Sealing intent"
        );

        // A prior attempt may have installed and synced the canonical empty
        // image before failing while attaching its writer runtime. Reuse its
        // incarnation after checking the manifest-authorized identity; the
        // installer below then verifies the complete image byte-for-byte.
        if path.try_exists()? {
            let mut file = File::open(&path)
                .with_context(|| format!("open existing v7 successor WAL {}", path.display()))?;
            let mut bytes = [0; crate::wal::v7::codec::WAL_V7_HEADER_LEN];
            file.read_exact(&mut bytes)
                .context("read existing v7 successor WAL header")?;
            let existing = crate::wal::v7::codec::WalV7Header::decode(&bytes)
                .context("decode existing v7 successor WAL header")?;
            anyhow::ensure!(
                existing.timeline_id == header.timeline_id
                    && existing.archive_epoch_id == header.archive_epoch_id
                    && existing.segment_id == header.segment_id
                    && existing.predecessor == header.predecessor,
                "existing v7 successor WAL identity differs from its Sealing obligation"
            );
            header = existing;
        }

        let installed = crate::wal::v7::install::create_empty_active_image(&path, header)?;
        let reservation_owner = Arc::new(WalV7ReservationOwner::new_with_retained_resources(
            Arc::clone(&retained_resources),
            &installed,
        )?);
        let (memtable, recovered_commit_ts) = Self::recover_from_v7_active(
            id,
            vlog_enabled,
            &path,
            installed,
            max_file_size,
            reservation_owner,
            io_mode,
        )?;
        anyhow::ensure!(
            recovered_commit_ts == 0,
            "new empty v7 successor unexpectedly contains committed batches"
        );
        retained_resources.activate_pending_successor(header.segment_id.0)?;

        Ok(memtable)
    }

    /// Create and attach a fresh v8 Active successor after its predecessor's
    /// durable Sealed obligation authorizes the exact header. V8 remains
    /// unavailable through the format registry; this helper is used only by
    /// the explicit PITR recovery transition.
    #[cfg(target_os = "linux")]
    #[allow(
        clippy::too_many_arguments,
        reason = "the owner factory deliberately binds the installed image to caller-owned reservation accounting"
    )]
    pub(crate) fn create_with_wal_v8_active<F>(
        id: usize,
        vlog_enabled: bool,
        path: impl AsRef<Path>,
        header: crate::wal::v8::codec::WalV8Header,
        max_file_size: u64,
        retained_resources: Arc<WalV7RetainedResources>,
        io_mode: WalIoMode,
        wal_v8_config: crate::wal::v8::leader::WalV8RequestedConfig,
        create_owner: F,
    ) -> Result<(Self, Arc<crate::wal::v8::resource::WalV8ReservationOwner>)>
    where
        F: FnOnce(
            &crate::wal::v8::install::WalV8InstalledRecovery,
        ) -> Result<Arc<crate::wal::v8::resource::WalV8ReservationOwner>>,
    {
        use anyhow::ensure;

        let path = path.as_ref().to_path_buf();
        let image_len = u64::try_from(
            crate::wal::v8::WAL_V8_HEADER_LEN + crate::wal::v8::codec::WAL_V8_FRAME_LEN,
        )?;
        ensure!(
            image_len <= max_file_size,
            "v8 segment limit cannot hold an empty Active image"
        );
        ensure!(
            retained_resources.has_pending_successor(header.segment_id.0)
                || retained_resources.has_segment_reservation(header.segment_id.0),
            "v8 successor capacity was not reserved before its Sealing intent"
        );

        // A previous attempt may have durably installed the canonical empty
        // image before it attached the leader. Its complete header must match
        // the manifest-authorized boundary, including incarnation.
        if path.try_exists()? {
            let mut file = File::open(&path)
                .with_context(|| format!("open existing v8 successor WAL {}", path.display()))?;
            let mut bytes = [0; crate::wal::v8::WAL_V8_HEADER_LEN];
            file.read_exact(&mut bytes)
                .context("read existing v8 successor WAL header")?;
            let existing = crate::wal::v8::codec::WalV8Header::decode(&bytes)
                .context("decode existing v8 successor WAL header")?;
            ensure!(
                existing == header,
                "existing v8 successor WAL header differs from its Sealed obligation"
            );
        }

        let empty_boundary = crate::wal::v8::install::create_empty_active_image(&path, header)?;
        let installed = crate::wal::v8::install::recover_and_install_active(
            &path,
            &[empty_boundary],
            header.predecessor,
            crate::pitr::LIVE_WAL_V5_LIMITS,
            max_file_size,
        )?;
        ensure!(
            installed.active_boundary == empty_boundary
                && installed.image_len == image_len
                && installed.next_ticket == 0,
            "installed v8 successor differs from its authorized empty boundary"
        );
        let (memtable, recovered_commit_ts) = Self::recover_from_v8_active_with_owner(
            id,
            vlog_enabled,
            &path,
            installed,
            max_file_size,
            io_mode,
            wal_v8_config,
            create_owner,
        )?;
        ensure!(
            recovered_commit_ts == 0,
            "new empty v8 successor unexpectedly contains committed batches"
        );
        let owner = memtable
            .wal_v8_reservation_owner()
            .ok_or_else(|| anyhow::anyhow!("new v8 PITR successor has no reservation owner"))?;
        let owner_resources = owner.image_owner().retained_resources().ok_or_else(|| {
            anyhow::anyhow!("new v8 PITR successor has no retained resource ledger")
        })?;
        ensure!(
            Arc::ptr_eq(&owner_resources, &retained_resources),
            "new v8 PITR successor uses a different retained resource ledger"
        );
        retained_resources.activate_pending_successor(header.segment_id.0)?;

        Ok((memtable, owner))
    }

    /// Create a new mem-table with WAL and vLog (kind-prefixed values).
    pub fn create_with_wal_vlog(id: usize, path: impl AsRef<Path>) -> Result<Self> {
        Self::create_with_wal(id, true, path)
    }

    /// Create a memtable from WAL. Returns the memtable and the max commit_ts found.
    ///
    /// Uses [`Wal::recover`] which replays point entries into the skiplist but
    /// silently discards range tombstones. For full recovery including range
    /// tombstones, use [`Self::recover_from_wal_with_range_tombstones`].
    pub fn recover_from_wal(
        id: usize,
        vlog_enabled: bool,
        path: impl AsRef<Path>,
    ) -> Result<(Self, u64)> {
        let path = path.as_ref().to_path_buf();
        let mut ret = Self::create(id, vlog_enabled);
        let (wal, max_ts) = Wal::recover(&path, &ret.map)?;
        ret.wal = Some(wal);
        ret.wal_path = Some(path);
        ret.rebuild_bloom();

        Ok((ret, max_ts))
    }

    /// Create a memtable from WAL with vLog (kind-prefixed values). Returns the memtable and max
    /// commit_ts.
    pub fn recover_from_wal_vlog(id: usize, path: impl AsRef<Path>) -> Result<(Self, u64)> {
        Self::recover_from_wal(id, true, path)
    }

    /// Create a memtable from WAL with full range-tombstone recovery.
    ///
    /// Unlike [`Self::recover_from_wal`], this method uses
    /// [`Wal::recover_with_range_tombstones`] to also populate the memtable's
    /// [`RangeTombstoneSet`] from WAL v3 range-tombstone entries.
    pub fn recover_from_wal_with_range_tombstones(
        id: usize,
        vlog_enabled: bool,
        path: impl AsRef<Path>,
    ) -> Result<(Self, u64)> {
        Self::recover_from_wal_with_range_tombstones_and_mode(
            id,
            vlog_enabled,
            path,
            WalIoMode::default(),
        )
    }

    pub(crate) fn recover_from_wal_with_range_tombstones_and_mode(
        id: usize,
        vlog_enabled: bool,
        path: impl AsRef<Path>,
        io_mode: WalIoMode,
    ) -> Result<(Self, u64)> {
        let path = path.as_ref().to_path_buf();
        let mut ret = Self::create(id, vlog_enabled);
        let (wal, batch) = Wal::recover_with_range_tombstones_and_mode(
            &path,
            &ret.map,
            &ret.range_tombstones,
            io_mode,
        )?;
        ret.wal = Some(wal);
        ret.wal_path = Some(path);
        ret.recovered_recorded_at = batch.max_recorded_at;
        ret.rebuild_bloom();

        Ok((ret, batch.max_ts))
    }

    fn apply_recovered_batch(&self, batch: &crate::pitr::WalBatch) -> Result<()> {
        let mut range_ordinal = 0_u32;
        for entry in &batch.entries {
            match entry {
                crate::pitr::WalEntry::Put { key, value } => {
                    let internal_key =
                        Bytes::from(crate::key::encode_internal_key(key, batch.commit_ts));
                    let value = Bytes::copy_from_slice(value);
                    self.approximate_size.fetch_add(
                        internal_key.len() + value.len(),
                        std::sync::atomic::Ordering::Relaxed,
                    );
                    self.map.insert(internal_key, value);
                }
                crate::pitr::WalEntry::PointDelete { key } => {
                    let internal_key =
                        Bytes::from(crate::key::encode_internal_key(key, batch.commit_ts));
                    let value = Bytes::from_static(&[KvKind::Tombstone as u8]);
                    self.approximate_size.fetch_add(
                        internal_key.len() + value.len(),
                        std::sync::atomic::Ordering::Relaxed,
                    );
                    self.map.insert(internal_key, value);
                }
                crate::pitr::WalEntry::RangeDelete { start, end } => {
                    self.range_tombstones.add(
                        crate::range_tombstone::RangeTombstone {
                            start: Bytes::copy_from_slice(start),
                            end: Bytes::copy_from_slice(end),
                            ts: batch.commit_ts,
                        },
                        range_ordinal,
                    );
                    range_ordinal = range_ordinal
                        .checked_add(1)
                        .context("v7 WAL range-tombstone ordinal overflows")?;
                }
            }
        }

        Ok(())
    }

    /// Attach an installed, authority-verified v7 Active WAL to a recovered
    /// memtable and initialize the requested scheduler.
    ///
    /// The caller must recover and durably install the Active image before
    /// calling this method. It must also retain a clone of `reservation_owner`
    /// for the source segment lifecycle until that WAL image is durably
    /// reclaimed. Parallel startup opens admission only after the runtime has
    /// the validated image-bound owner used for DATA and FRONTIER reservations.
    pub(crate) fn recover_from_v7_active(
        id: usize,
        vlog_enabled: bool,
        path: impl AsRef<Path>,
        installed: WalV7InstalledRecovery,
        max_file_size: u64,
        reservation_owner: Arc<WalV7ReservationOwner>,
        io_mode: WalIoMode,
    ) -> Result<(Self, u64)> {
        let path = path.as_ref().to_path_buf();
        let seed = installed.runtime_seed()?;
        reservation_owner.validate_image(seed.installed_dev, seed.installed_ino)?;
        let next_ticket = installed.next_ticket;
        let max_commit_ts = installed.active_boundary.last_commit_ts;
        let recovered_recorded_at = installed.last_recorded_at;

        let mut ret = Self::create(id, vlog_enabled);
        ret.wal_v7_source = true;
        for batch in &installed.batches {
            ret.apply_recovered_batch(batch)?;
        }

        ret.wal = Some(match io_mode {
            WalIoMode::Leader => {
                let write_file = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&path)
                    .with_context(|| format!("open installed v7 Active WAL {}", path.display()))?;
                let sync_file = write_file
                    .try_clone()
                    .context("clone installed v7 Active WAL sync handle")?;
                let writer = WalV7LeaderWriter::new(
                    write_file,
                    sync_file,
                    seed,
                    max_file_size,
                    Arc::clone(&reservation_owner),
                )?;
                Wal::from_v7_leader(writer)?
            }
            WalIoMode::Parallel => Wal::from_v7_parallel(
                &path,
                seed,
                max_file_size,
                Some(Arc::clone(&reservation_owner)),
            )?,
        });
        ret.wal_path = Some(path);
        ret.wal_v7_reservation_owner = Some(reservation_owner);
        ret.wal_v7_seal_index = Some(Mutex::new(installed.seal_index));
        ret.last_ticket
            .store(next_ticket, std::sync::atomic::Ordering::Release);
        ret.recovered_recorded_at = recovered_recorded_at;
        ret.rebuild_bloom();

        Ok((ret, max_commit_ts))
    }

    /// Recover and reopen a normalized Active v8 WAL with the Parallel writer.
    /// The caller must have authority-checked and durably installed the image
    /// before attaching it to a writable memtable.
    #[cfg(all(target_os = "linux", test))]
    pub(crate) fn recover_from_v8_active(
        id: usize,
        vlog_enabled: bool,
        path: impl AsRef<Path>,
        installed: crate::wal::v8::install::WalV8InstalledRecovery,
        max_file_size: u64,
    ) -> Result<(Self, u64)> {
        let wal_v8_config = crate::wal::v8::leader::WalV8RequestedConfig::from_environment()?;
        Self::recover_from_v8_active_inner(
            id,
            vlog_enabled,
            path,
            installed,
            WalIoMode::Parallel,
            wal_v8_config,
            |write, sync, installed| {
                let writer = crate::wal::v8::leader::WalV8LeaderWriter::new(
                    write,
                    sync,
                    installed,
                    max_file_size,
                )?;

                Ok((writer, None))
            },
        )
    }

    /// Replay under the caller's recovery reservation, then attach an
    /// image-bound owner before the recovered WAL can accept writes.
    #[cfg(target_os = "linux")]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn recover_from_v8_active_with_owner<F>(
        id: usize,
        vlog_enabled: bool,
        path: impl AsRef<Path>,
        installed: crate::wal::v8::install::WalV8InstalledRecovery,
        max_file_size: u64,
        io_mode: WalIoMode,
        wal_v8_config: crate::wal::v8::leader::WalV8RequestedConfig,
        create_owner: F,
    ) -> Result<(Self, u64)>
    where
        F: FnOnce(
            &crate::wal::v8::install::WalV8InstalledRecovery,
        ) -> Result<Arc<crate::wal::v8::resource::WalV8ReservationOwner>>,
    {
        Self::recover_from_v8_active_inner(
            id,
            vlog_enabled,
            path,
            installed,
            io_mode,
            wal_v8_config,
            |write, sync, installed| {
                let owner = create_owner(installed)?;
                let resolved_max_inflight = (io_mode == WalIoMode::Parallel)
                    .then(|| wal_v8_config.resolved_max_inflight_tickets());
                let writer = crate::wal::v8::leader::WalV8LeaderWriter::new_with_reservation_owner_and_max_inflight_tickets(
                    write,
                    sync,
                    installed,
                    max_file_size,
                    Arc::clone(&owner),
                    resolved_max_inflight,
                )?;

                Ok((writer, Some(owner)))
            },
        )
    }

    #[cfg(target_os = "linux")]
    fn recover_from_v8_active_inner<F>(
        id: usize,
        vlog_enabled: bool,
        path: impl AsRef<Path>,
        installed: crate::wal::v8::install::WalV8InstalledRecovery,
        io_mode: WalIoMode,
        wal_v8_config: crate::wal::v8::leader::WalV8RequestedConfig,
        create_writer: F,
    ) -> Result<(Self, u64)>
    where
        F: FnOnce(
            File,
            File,
            &crate::wal::v8::install::WalV8InstalledRecovery,
        ) -> Result<(
            crate::wal::v8::leader::WalV8LeaderWriter,
            Option<Arc<crate::wal::v8::resource::WalV8ReservationOwner>>,
        )>,
    {
        let path = path.as_ref().to_path_buf();
        let max_commit_ts = installed.active_boundary.last_commit_ts;
        let recovered_recorded_at = installed.last_recorded_at;
        let mut ret = Self::create(id, vlog_enabled);
        ret.wal_v8_source = true;
        crate::wal::v8::install::replay_installed_active_batches(
            &path,
            &installed,
            crate::pitr::LIVE_WAL_V5_LIMITS,
            |batch| ret.apply_recovered_batch(batch),
        )?;

        let write_file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .with_context(|| format!("open installed v8 Active WAL {}", path.display()))?;
        let sync_file = write_file
            .try_clone()
            .context("clone installed v8 Active WAL sync handle")?;
        let worker_file = if io_mode == WalIoMode::Parallel {
            Some(open_v8_worker_file(
                &path,
                &write_file,
                &installed,
                |path| {
                    #[cfg(test)]
                    if crate::wal::v8::leader::test_o_direct_probe_override_for_path(path)
                        == Some(false)
                    {
                        return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
                    }
                    OpenOptions::new()
                        .read(true)
                        .write(true)
                        .custom_flags(libc::O_DIRECT)
                        .open(path)
                },
            )?)
        } else {
            None
        };
        let (writer, reservation_owner) = create_writer(write_file, sync_file, &installed)?;
        ret.wal_v9_source =
            installed.selection.header.wal_format() == crate::pitr::manifest::PitrWalFormat::V9;
        ret.wal = Some(match io_mode {
            WalIoMode::Leader => Wal::from_v8_leader(writer, &installed)?,
            WalIoMode::Parallel => Wal::from_v8_parallel(
                writer.into_parallel_with_worker_file_and_config(
                    worker_file.context("v8 Parallel WAL has no worker file handle")?,
                    wal_v8_config,
                )?,
                &installed,
            )?,
        });
        ret.wal_v8_reservation_owner = reservation_owner.clone();
        if crate::pitr::seal::v8_incremental_seal_enabled_from_env()
            && let (Some(owner), Some(durable_seal_end)) = (
                reservation_owner,
                ret.wal.as_ref().and_then(Wal::v8_durable_seal_end),
            )
            && let Some(v8_header) = installed.selection.header.as_v8()
            && let std::result::Result::Ok(worker) =
                crate::pitr::seal::V8IncrementalSealWorker::spawn(
                    path.clone(),
                    v8_header.predecessor,
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                    durable_seal_end,
                    owner,
                )
        {
            *ret.v8_incremental_seal.lock() = Some(worker);
        }
        ret.wal_path = Some(path);
        ret.last_ticket
            .store(installed.next_ticket, std::sync::atomic::Ordering::Release);
        ret.recovered_recorded_at = recovered_recorded_at;
        ret.rebuild_bloom();

        Ok((ret, max_commit_ts))
    }

    /// Recover and reopen a set of active multi-lane V8 WAL segments into one
    /// shared `MemTable` backed by [`crate::wal::v8::multi_lane::MultiLaneV8Wal`].
    #[cfg(target_os = "linux")]
    pub(crate) fn recover_from_v8_multi_lane_active<F>(
        id: usize,
        vlog_enabled: bool,
        lanes: Vec<(PathBuf, crate::wal::v8::install::WalV8InstalledRecovery)>,
        max_file_size: u64,
        wal_v8_config: crate::wal::v8::leader::WalV8RequestedConfig,
        worker_count: u8,
        mut create_owner: F,
    ) -> Result<(Self, u64)>
    where
        F: FnMut(
            &Path,
            &crate::wal::v8::install::WalV8InstalledRecovery,
        ) -> Result<Arc<crate::wal::v8::resource::WalV8ReservationOwner>>,
    {
        use std::os::unix::fs::OpenOptionsExt;

        let mut ret = Self::create(id, vlog_enabled);
        ret.wal_v8_source = true;
        let mut max_commit_ts = 0_u64;
        let mut recovered_recorded_at: Option<crate::pitr::RecordedAt> = None;
        let mut owners = Vec::with_capacity(lanes.len());
        let mut lane_inc_meta = Vec::with_capacity(lanes.len());
        let mut lane0_owner: Option<Arc<crate::wal::v8::resource::WalV8ReservationOwner>> = None;
        let mut lane0_path: Option<PathBuf> = None;
        let resolved_max_inflight = wal_v8_config.resolved_max_inflight_tickets();
        let lane_count = u8::try_from(lanes.len()).map_err(|_| {
            anyhow::anyhow!("multi-lane V8 WAL lane count {} exceeds u8", lanes.len())
        })?;
        anyhow::ensure!(
            (1..=lane_count).contains(&worker_count),
            "multi-lane V8 WAL worker count {worker_count} is outside supported range 1..={lane_count}"
        );
        let use_shared_workers = usize::from(worker_count) < lanes.len();
        let mut shared_buckets: Vec<
            Vec<(
                usize,
                crate::wal::v8::leader::WalV8SharedLaneSpec,
                crate::wal::v8::leader::WalV8PendingSharedParallelWriter,
            )>,
        > = if use_shared_workers {
            (0..usize::from(worker_count)).map(|_| Vec::new()).collect()
        } else {
            Vec::new()
        };

        for (lane_pos, (path, installed)) in lanes.into_iter().enumerate() {
            max_commit_ts = max_commit_ts.max(installed.active_boundary.last_commit_ts);
            if let Some(current) = installed.last_recorded_at {
                recovered_recorded_at =
                    Some(recovered_recorded_at.map_or(current, |previous| previous.max(current)));
            }
            crate::wal::v8::install::replay_installed_active_batches(
                &path,
                &installed,
                crate::pitr::LIVE_WAL_V5_LIMITS,
                |batch| {
                    max_commit_ts = max_commit_ts.max(batch.commit_ts);
                    ret.apply_recovered_batch(batch)
                },
            )?;

            let write_file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .with_context(|| {
                    format!("open installed multi-lane v8 Active WAL {}", path.display())
                })?;
            let sync_file = write_file
                .try_clone()
                .context("clone installed multi-lane v8 Active WAL sync handle")?;
            let worker_file = open_v8_worker_file(&path, &write_file, &installed, |path| {
                #[cfg(test)]
                if crate::wal::v8::leader::test_o_direct_probe_override_for_path(path)
                    == Some(false)
                {
                    return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
                }
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .custom_flags(libc::O_DIRECT)
                    .open(path)
            })?;
            let reservation_owner = create_owner(&path, &installed)?;
            let lane_id = installed.selection.header.lane_id();
            if lane_id == 0 {
                lane0_owner = Some(Arc::clone(&reservation_owner));
                lane0_path = Some(path.clone());
            }
            if let Some(v8_header) = installed.selection.header.as_v8() {
                lane_inc_meta.push((
                    lane_id,
                    path.clone(),
                    v8_header.predecessor,
                    Arc::clone(&reservation_owner),
                ));
            }
            let writer = crate::wal::v8::leader::WalV8LeaderWriter::new_with_reservation_owner_and_max_inflight_tickets(
                write_file,
                sync_file,
                &installed,
                max_file_size,
                reservation_owner,
                Some(resolved_max_inflight),
            )?;
            if use_shared_workers {
                let (spec, pending) =
                    writer.prepare_shared_worker_lane(worker_file, wal_v8_config)?;
                let bucket_idx = usize::from(lane_id) % usize::from(worker_count);
                shared_buckets[bucket_idx].push((lane_pos, spec, pending));
            } else {
                let parallel =
                    writer.into_parallel_with_worker_file_and_config(worker_file, wal_v8_config)?;
                let enable_segment_driver = !parallel.worker_durability_enabled();
                let parallel_owner = Arc::new(
                    crate::wal::v8::leader::WalV8ParallelOwner::with_driver_mode(
                        parallel,
                        enable_segment_driver,
                    )?,
                );
                owners.push(parallel_owner);
            }
        }

        if use_shared_workers {
            let mut finished: Vec<Option<Arc<crate::wal::v8::leader::WalV8ParallelOwner>>> =
                (0..usize::from(lane_count)).map(|_| None).collect();
            for bucket in shared_buckets {
                if bucket.is_empty() {
                    continue;
                }
                let mut positions = Vec::with_capacity(bucket.len());
                let mut lane_items = Vec::with_capacity(bucket.len());
                for (pos, spec, pending) in bucket {
                    positions.push(pos);
                    lane_items.push((spec, pending));
                }
                let parallels = crate::wal::v8::leader::spawn_shared_worker_lanes(lane_items)?;
                for (pos, parallel) in positions.into_iter().zip(parallels) {
                    let parallel_owner = Arc::new(
                        crate::wal::v8::leader::WalV8ParallelOwner::with_driver_mode(
                            parallel, false,
                        )?,
                    );
                    finished[pos] = Some(parallel_owner);
                }
            }
            owners = finished
                .into_iter()
                .map(|slot| slot.expect("every multi-lane WAL slot must be initialized"))
                .collect();
        }

        let multi_lane = crate::wal::v8::multi_lane::MultiLaneV8Wal::new(owners)?;
        let is_v9 = multi_lane.wal_format() == crate::pitr::manifest::PitrWalFormat::V9;
        let incremental_seal =
            if !is_v9 && crate::pitr::seal::v8_incremental_seal_enabled_from_env() {
                let mut specs = Vec::with_capacity(lane_inc_meta.len());
                for (lane_id, wal_path, expected_predecessor, reservation_owner) in lane_inc_meta {
                    if let std::result::Result::Ok(lane_owner) = multi_lane.lane(lane_id) {
                        specs.push(crate::pitr::seal::MultiLaneV8IncrementalSealLaneSpec {
                            lane_id,
                            wal_path,
                            expected_predecessor,
                            limits: crate::pitr::LIVE_WAL_V5_LIMITS,
                            durable_seal_end: lane_owner.durable_seal_end(),
                            reservation_owner,
                        });
                    }
                }
                if specs.is_empty() {
                    None
                } else {
                    Some(crate::pitr::seal::MultiLaneV8IncrementalSeal::spawn(specs))
                }
            } else {
                None
            };
        ret.wal = Some(Wal::from_v8_multi_lane(multi_lane)?);
        ret.wal_v9_source = is_v9;
        *ret.v8_multi_lane_incremental_seal.lock() = incremental_seal;
        ret.wal_v8_reservation_owner = lane0_owner;
        ret.wal_path = lane0_path;
        ret.recovered_recorded_at = recovered_recorded_at;
        ret.rebuild_bloom();

        Ok((ret, max_commit_ts))
    }

    #[cfg(test)]
    pub(crate) fn has_v8_incremental_seal_for_test(&self) -> bool {
        self.v8_incremental_seal.lock().is_some()
    }

    #[cfg(test)]
    pub(crate) fn has_v8_multi_lane_incremental_seal_for_test(&self) -> bool {
        self.v8_multi_lane_incremental_seal.lock().is_some()
    }

    /// Replay a frozen multi-lane V9 generation strictly against each lane's
    /// persisted [`crate::pitr::manifest::LogicalFrozenBoundary`] without
    /// requiring a `.seal` sidecar.
    #[cfg(unix)]
    pub(crate) fn recover_from_v9_multi_lane_frozen(
        id: usize,
        vlog_enabled: bool,
        lanes: &[(
            PathBuf,
            crate::pitr::manifest::LogicalFrozenBoundary,
            crate::wal::v9::WalV9Header,
        )],
        limits: crate::pitr::WalV5Limits,
    ) -> Result<(Self, u64)> {
        let mut ret = Self::create(id, vlog_enabled);
        anyhow::ensure!(
            !lanes.is_empty(),
            "multi-lane V9 frozen recovery requires at least one lane"
        );
        let mut max_commit_ts = 0_u64;
        let mut recovered_recorded_at: Option<crate::pitr::RecordedAt> = None;
        for (wal_path, frozen_boundary, expected_header) in lanes {
            max_commit_ts = max_commit_ts.max(frozen_boundary.active.last_commit_ts);
            let lane_recorded_at = crate::wal::v8::install::replay_frozen_v9_batches(
                wal_path,
                *frozen_boundary,
                *expected_header,
                limits,
                |batch| {
                    max_commit_ts = max_commit_ts.max(batch.commit_ts);
                    ret.apply_recovered_batch(batch)
                },
            )?;
            if let Some(current) = lane_recorded_at {
                recovered_recorded_at =
                    Some(recovered_recorded_at.map_or(current, |prev| prev.max(current)));
            }
        }
        ret.wal_path = Some(lanes[0].0.clone());
        ret.wal_v8_source = true;
        ret.wal_v9_source = true;
        ret.recovered_recorded_at = recovered_recorded_at;
        ret.freeze_range_tombstones();
        ret.rebuild_bloom();

        Ok((ret, max_commit_ts))
    }

    /// Replay a multi-lane V9 generation left in `Freezing` across restart
    /// (before truncation and successor installation completed). Returns the
    /// read-only memtable plus each lane's pinned read-only WAL handle and
    /// observed identity/length so `resume_pitr` can truncate and install the
    /// successor safely without `(dev, ino)` reuse.
    #[cfg(unix)]
    pub(crate) fn recover_from_v9_multi_lane_freezing(
        id: usize,
        vlog_enabled: bool,
        lanes: &[(
            PathBuf,
            crate::pitr::manifest::LogicalFrozenBoundary,
            crate::wal::v9::WalV9Header,
        )],
        limits: crate::pitr::WalV5Limits,
    ) -> Result<(Self, u64, Vec<crate::wal::v8::install::ReplayedFrozenV9>)> {
        let mut ret = Self::create(id, vlog_enabled);
        anyhow::ensure!(
            !lanes.is_empty(),
            "multi-lane V9 freezing recovery requires at least one lane"
        );
        let mut max_commit_ts = 0_u64;
        let mut recovered_recorded_at: Option<crate::pitr::RecordedAt> = None;
        let mut replayed = Vec::with_capacity(lanes.len());
        for (wal_path, frozen_boundary, expected_header) in lanes {
            max_commit_ts = max_commit_ts.max(frozen_boundary.active.last_commit_ts);
            let lane_replay = crate::wal::v8::install::replay_frozen_v9_batches_with_mode(
                wal_path,
                *frozen_boundary,
                *expected_header,
                limits,
                true,
                |batch| {
                    max_commit_ts = max_commit_ts.max(batch.commit_ts);
                    ret.apply_recovered_batch(batch)
                },
            )?;
            if let Some(current) = lane_replay.last_recorded_at {
                recovered_recorded_at =
                    Some(recovered_recorded_at.map_or(current, |prev| prev.max(current)));
            }
            replayed.push(lane_replay);
        }
        ret.wal_path = Some(lanes[0].0.clone());
        ret.wal_v8_source = true;
        ret.wal_v9_source = true;
        ret.recovered_recorded_at = recovered_recorded_at;
        ret.freeze_range_tombstones();
        ret.rebuild_bloom();

        Ok((ret, max_commit_ts, replayed))
    }

    /// Recover an Active v7 image covered by a durable Sealing obligation as a
    /// read-only source. The recovered cursor and resource owner are retained
    /// so explicit PITR resume can build and install the seal without starting
    /// a WAL writer for the frozen segment.
    pub(crate) fn recover_from_v7_sealing_source(
        id: usize,
        vlog_enabled: bool,
        path: impl AsRef<Path>,
        installed: WalV7InstalledRecovery,
        reservation_owner: Arc<WalV7ReservationOwner>,
    ) -> Result<(Self, u64)> {
        let path = path.as_ref().to_path_buf();
        let seed = installed.runtime_seed()?;
        reservation_owner.validate_image(seed.installed_dev, seed.installed_ino)?;
        let max_commit_ts = installed.active_boundary.last_commit_ts;
        let recovered_recorded_at = installed.last_recorded_at;

        let mut ret = Self::create(id, vlog_enabled);
        ret.wal_v7_source = true;
        ret.wal_v7_sealing_frontier = Some(seed.frontier_cursor);
        for batch in &installed.batches {
            ret.apply_recovered_batch(batch)?;
        }

        ret.wal_path = Some(path);
        ret.wal_v7_reservation_owner = Some(reservation_owner);
        ret.wal_v7_seal_index = Some(Mutex::new(installed.seal_index));
        ret.last_ticket
            .store(installed.next_ticket, std::sync::atomic::Ordering::Release);
        ret.recovered_recorded_at = recovered_recorded_at;
        ret.rebuild_bloom();

        Ok((ret, max_commit_ts))
    }

    /// Recover a frozen v7 PITR source as a read-only memtable. The caller
    /// must first bind the sidecar to the manifest obligation; this method
    /// verifies the exact sealed WAL image while streaming batches into the
    /// memtable and deliberately attaches no writer.
    pub(crate) fn recover_from_v7_sealed(
        id: usize,
        vlog_enabled: bool,
        path: impl AsRef<Path>,
        seal: &crate::pitr::seal::V7Seal,
        limits: crate::pitr::WalV5Limits,
    ) -> Result<(Self, u64)> {
        let path = path.as_ref().to_path_buf();
        let mut reader = File::open(&path)
            .with_context(|| format!("open sealed v7 PITR WAL {}", path.display()))?;
        let wal_len = reader
            .metadata()
            .with_context(|| format!("inspect sealed v7 PITR WAL {}", path.display()))?
            .len();
        let mut ret = Self::create(id, vlog_enabled);
        seal.visit_wal_batches_from_reader(&mut reader, wal_len, limits, |batch| {
            ret.apply_recovered_batch(&batch)
        })?;

        ret.wal_path = Some(path);
        ret.wal_v7_source = true;
        ret.recovered_recorded_at = seal.entries.last().map(|entry| entry.recorded_at);
        ret.rebuild_bloom();

        Ok((ret, seal.boundary.active.last_commit_ts))
    }

    /// Recover a frozen v8 PITR source as a read-only memtable. The seal
    /// visitor validates the terminal FRONTIER, logical prefix, whole-image
    /// digest and ticket index before replaying any batch. The caller must
    /// first bind the seal to the manifest obligation for this source.
    #[allow(dead_code)] // Connected to LSM startup dispatch in the next recovery slice.
    pub(crate) fn recover_from_v8_sealed(
        id: usize,
        vlog_enabled: bool,
        path: impl AsRef<Path>,
        seal: &crate::pitr::seal::V8Seal,
        limits: crate::pitr::WalV5Limits,
    ) -> Result<(Self, u64)> {
        let path = path.as_ref().to_path_buf();
        let mut reader = File::open(&path)
            .with_context(|| format!("open sealed v8 PITR WAL {}", path.display()))?;
        let wal_len = reader
            .metadata()
            .with_context(|| format!("inspect sealed v8 PITR WAL {}", path.display()))?
            .len();
        let mut ret = Self::create(id, vlog_enabled);
        seal.visit_wal_batches_from_reader(&mut reader, wal_len, limits, |batch| {
            ret.apply_recovered_batch(&batch)
        })?;

        ret.wal_path = Some(path);
        ret.wal_v8_source = true;
        ret.wal_v8_sealed_boundary = Some(seal.boundary);
        ret.recovered_recorded_at = seal.entries.last().map(|entry| entry.recorded_at);
        ret.rebuild_bloom();

        Ok((ret, seal.boundary.active.last_commit_ts))
    }

    /// Recover an immutable `MemTable` backed by a coordinated multi-lane V8
    /// sealed generation. Each `(path, seal)` pair must already be verified
    /// against the manifest's durable obligation chain.
    #[cfg(target_os = "linux")]
    pub(crate) fn recover_from_v8_multi_lane_sealed(
        id: usize,
        vlog_enabled: bool,
        lanes: &[(PathBuf, crate::pitr::seal::V8Seal)],
        limits: crate::pitr::WalV5Limits,
    ) -> Result<(Self, u64)> {
        anyhow::ensure!(
            !lanes.is_empty(),
            "multi-lane sealed recovery requires at least one lane"
        );
        let mut ret = Self::create(id, vlog_enabled);
        let mut max_commit_ts = 0_u64;
        let mut recovered_recorded_at: Option<crate::pitr::RecordedAt> = None;
        for (path, seal) in lanes {
            let mut reader = File::open(path)
                .with_context(|| format!("open sealed multi-lane v8 WAL {}", path.display()))?;
            let wal_len = reader
                .metadata()
                .with_context(|| format!("inspect sealed multi-lane v8 WAL {}", path.display()))?
                .len();
            seal.visit_wal_batches_from_reader(&mut reader, wal_len, limits, |batch| {
                max_commit_ts = max_commit_ts.max(batch.commit_ts);
                ret.apply_recovered_batch(&batch)
            })?;
            max_commit_ts = max_commit_ts.max(seal.boundary.active.last_commit_ts);
            if let Some(current) = seal.entries.last().map(|entry| entry.recorded_at) {
                recovered_recorded_at =
                    Some(recovered_recorded_at.map_or(current, |prev| prev.max(current)));
            }
        }
        ret.wal_path = Some(lanes[0].0.clone());
        ret.wal_v8_source = true;
        ret.wal_v8_sealed_boundary = Some(lanes[0].1.boundary);
        ret.recovered_recorded_at = recovered_recorded_at;
        ret.freeze_range_tombstones();
        ret.rebuild_bloom();

        Ok((ret, max_commit_ts))
    }

    /// Attach resource ownership after a recovered Sealing source has been
    /// replayed and its temporary recovery reservation has been released.
    #[cfg(target_os = "linux")]
    pub(crate) fn attach_v8_reservation_owner(
        &mut self,
        owner: Arc<crate::wal::v8::resource::WalV8ReservationOwner>,
    ) -> Result<()> {
        use std::os::unix::fs::MetadataExt;

        anyhow::ensure!(
            self.wal_v8_source && self.wal.is_none() && self.wal_v8_reservation_owner.is_none(),
            "v8 reservation owner can only attach to an unowned sealed source"
        );
        let path = self
            .wal_path
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("sealed v8 source has no WAL path"))?;
        let metadata = std::fs::symlink_metadata(path)
            .with_context(|| format!("inspect sealed v8 source {}", path.display()))?;
        anyhow::ensure!(
            metadata.is_file() && !metadata.file_type().is_symlink(),
            "sealed v8 source path is not a regular file"
        );
        owner
            .image_owner()
            .validate_image(metadata.dev(), metadata.ino())?;
        anyhow::ensure!(
            self.wal_v8_sealed_boundary
                .is_some_and(|boundary| boundary.sealed_end == metadata.len()),
            "sealed v8 source extent differs from its owned image"
        );
        self.wal_v8_reservation_owner = Some(owner);

        Ok(())
    }

    pub(crate) fn is_read_only_v8_source(&self) -> bool {
        self.wal_v8_source && self.wal.is_none()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn attach_v8_multi_lane_sealing_owners(
        &mut self,
        owners: Vec<Arc<crate::wal::v8::resource::WalV8ReservationOwner>>,
    ) -> Result<()> {
        anyhow::ensure!(
            !owners.is_empty(),
            "multi-lane v8 sealing recovery requires at least one lane owner"
        );
        self.attach_v8_reservation_owner(Arc::clone(&owners[0]))?;
        self.wal_v8_sealing_lane_owners = owners;

        Ok(())
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn attach_v9_multi_lane_freezing_owners(
        &mut self,
        owners: Vec<Arc<crate::wal::v8::resource::WalV8ReservationOwner>>,
        lane0_sealed_end: u64,
    ) -> Result<()> {
        use std::os::unix::fs::MetadataExt;

        anyhow::ensure!(
            !owners.is_empty(),
            "multi-lane v9 freezing recovery requires at least one lane owner"
        );
        anyhow::ensure!(
            self.wal_v8_source && self.wal.is_none() && self.wal_v8_reservation_owner.is_none(),
            "v9 freezing reservation owners can only attach to an unowned freezing source"
        );
        let path = self
            .wal_path
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("freezing v9 source has no WAL path"))?;
        let metadata = std::fs::symlink_metadata(path)
            .with_context(|| format!("inspect freezing v9 source {}", path.display()))?;
        anyhow::ensure!(
            metadata.is_file() && !metadata.file_type().is_symlink(),
            "freezing v9 source path is not a regular file"
        );
        owners[0]
            .image_owner()
            .validate_image(metadata.dev(), metadata.ino())?;
        anyhow::ensure!(
            metadata.len() >= lane0_sealed_end,
            "freezing v9 source is shorter than its durable sealed_end ({} < {lane0_sealed_end})",
            metadata.len()
        );
        self.wal_v8_reservation_owner = Some(Arc::clone(&owners[0]));
        self.wal_v8_sealing_lane_owners = owners;

        Ok(())
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn wal_v8_sealing_lane_owners(
        &self,
    ) -> &[Arc<crate::wal::v8::resource::WalV8ReservationOwner>] {
        &self.wal_v8_sealing_lane_owners
    }

    #[allow(dead_code)]
    pub(crate) fn wal_v7_reservation_owner(&self) -> Option<Arc<WalV7ReservationOwner>> {
        self.wal_v7_reservation_owner.clone()
    }

    pub(crate) fn wal_v8_reservation_owner(
        &self,
    ) -> Option<Arc<crate::wal::v8::resource::WalV8ReservationOwner>> {
        self.wal_v8_reservation_owner.clone()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn take_v8_incremental_seal_state(
        &self,
    ) -> Option<crate::pitr::seal::V8IncrementalSealOutcome> {
        let mut worker = self.v8_incremental_seal.lock().take()?;
        Some(worker.stop_and_take())
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn take_v8_multi_lane_incremental_seal_states(
        &self,
    ) -> Option<std::collections::BTreeMap<u8, crate::pitr::seal::V8IncrementalSealOutcome>> {
        let mut workers = self.v8_multi_lane_incremental_seal.lock().take()?;
        Some(workers.stop_and_take_all())
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn wait_for_v8_multi_lane_incremental_seal_scanned(
        &self,
        min_bytes_per_lane: u64,
        timeout: std::time::Duration,
    ) -> bool {
        let guard = self.v8_multi_lane_incremental_seal.lock();
        let Some(workers) = guard.as_ref() else {
            return false;
        };

        workers.wait_for_all_lanes_background_scanned(min_bytes_per_lane, timeout)
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn retain_v8_seal_index_reservations(
        &self,
        tokens: Vec<crate::wal::v7::admission::WalV7Reservation>,
    ) {
        if !tokens.is_empty() {
            self.wal_v8_seal_index_reservations.lock().extend(tokens);
        }
    }

    pub(crate) fn quiesce_v8_wal_extent_preparation(&self) {
        if let Some(wal) = &self.wal {
            wal.quiesce_v8_extent_preparation();
        }
    }

    #[cfg(test)]
    pub(crate) fn reclaim_v8_extent_preallocator_tail_for_test(&self) -> Result<()> {
        if let Some(wal) = &self.wal {
            wal.reclaim_v8_extent_preallocator_tail_for_test()?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn set_v8_lookahead_worker_hook_for_test(
        &self,
        hook: Option<Arc<dyn Fn() + Send + Sync>>,
    ) {
        if let Some(wal) = &self.wal {
            wal.set_v8_lookahead_worker_hook_for_test(hook);
        }
    }

    #[cfg(test)]
    pub(crate) fn set_v8_lookahead_quiesce_hook_for_test(
        &self,
        hook: Option<Arc<dyn Fn() + Send + Sync>>,
    ) {
        if let Some(wal) = &self.wal {
            wal.set_v8_lookahead_quiesce_hook_for_test(hook);
        }
    }

    #[allow(dead_code)]
    pub(crate) fn wal_v7_seal_index(&self) -> Option<Vec<u64>> {
        self.wal_v7_seal_index
            .as_ref()
            .map(|seal_index| seal_index.lock().clone())
    }

    pub(crate) fn recovered_recorded_at(&self) -> Option<crate::pitr::RecordedAt> {
        self.recovered_recorded_at
    }

    /// Rebuild the bloom filter from existing skiplist entries.
    /// Used after WAL recovery where entries are inserted directly into the skiplist.
    fn rebuild_bloom(&self) {
        let mut buf = Vec::new();

        for entry in self.map.iter() {
            Self::maybe_note_ttl_value(&self.has_ttl_entries, entry.value());
            let key = entry.key();
            let hash_src: &[u8] = if crate::key::TS_ENABLED {
                buf.clear();
                crate::key::KeySlice::from_slice(key).decode_user_key_into(&mut buf);
                &buf
            } else {
                key
            };
            self.bloom
                .push_hash(super::table::bloom::hash_key(hash_src));
        }
    }

    pub fn for_testing_put_slice(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.put(key, value)
    }

    pub fn for_testing_get_slice(&self, key: &[u8]) -> Option<Bytes> {
        self.get(key)
    }

    pub fn for_testing_scan_slice(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
    ) -> MemTableIterator {
        self.scan(lower, upper)
    }

    /// Whether this memtable uses kind-prefixed values.
    pub fn vlog_enabled(&self) -> bool {
        self.vlog_enabled
    }

    pub(crate) fn has_ttl_entries(&self) -> bool {
        self.has_ttl_entries
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Get a value by key.
    /// When vlog_enabled, strips the 1-byte KvKind prefix from the stored value.
    /// Uses the bloom filter to skip skiplist lookup on negative lookups.
    #[must_use]
    pub fn get(&self, key: &[u8]) -> Option<Bytes> {
        let h = super::table::bloom::hash_key(key);

        self.get_with_hash(key, h)
    }

    /// Get a value by key using a precomputed bloom hash.
    /// Avoids recomputing the hash when checking multiple memtables.
    #[must_use]
    pub fn get_with_hash(&self, key: &[u8], hash: u32) -> Option<Bytes> {
        if self.is_empty() || !self.bloom.may_contain_hash(hash) {
            return None;
        }

        self.map.get(key).map(|x| {
            let val = x.value();

            if !val.is_empty() && val[0] != crate::vlog::KvKind::Tombstone as u8 {
                val.slice(1..)
            } else {
                val.clone()
            }
        })
    }

    /// Get the raw value (with kind prefix if vlog_enabled) by key.
    /// Uses the bloom filter to skip skiplist lookup on negative lookups.
    pub fn get_raw(&self, key: &[u8]) -> Option<Bytes> {
        let h = super::table::bloom::hash_key(key);

        self.get_raw_with_hash(key, h)
    }

    /// Get the raw value by key using a precomputed bloom hash.
    /// Avoids recomputing the hash when checking multiple memtables.
    pub fn get_raw_with_hash(&self, key: &[u8], hash: u32) -> Option<Bytes> {
        if self.is_empty() || !self.bloom.may_contain_hash(hash) {
            return None;
        }

        self.map.get(key).map(|x| x.value().clone())
    }

    /// Exact lookup by full encoded internal key (user key + timestamp).
    /// Used by GC to check if a specific version's pointer still matches.
    pub fn get_raw_exact(&self, encoded_internal_key: &[u8]) -> Option<Bytes> {
        // Check bloom filter using the decoded user key. If the bloom says
        // "not contained" we can skip the skiplist lookup entirely.
        if crate::key::TS_ENABLED {
            thread_local! {
                static BUF: std::cell::RefCell<Vec<u8>> =
                    const { std::cell::RefCell::new(Vec::new()) };
            }
            let may_contain = BUF.with(|buf| {
                let mut b = buf.borrow_mut();
                b.clear();
                crate::key::KeySlice::from_slice(encoded_internal_key).decode_user_key_into(&mut b);
                let h = super::table::bloom::hash_key(&b);

                self.bloom.may_contain_hash(h)
            });
            if !may_contain {
                return None;
            }
        } else if !self
            .bloom
            .may_contain_hash(super::table::bloom::hash_key(encoded_internal_key))
        {
            return None;
        }

        self.map
            .get(encoded_internal_key)
            .map(|x| x.value().clone())
    }

    /// Exact lookup by encoded internal key with a pre-computed bloom hash.
    ///
    /// Avoids the thread-local buffer overhead of [`Self::get_raw_exact`] by
    /// accepting a pre-computed `hash_key(user_key)` from the caller. This
    /// eliminates the per-call `thread_local!` + `RefCell` + `decode_user_key`
    /// overhead that dominates the `get_raw_exact` profile.
    pub fn get_raw_exact_with_hash(
        &self,
        encoded_internal_key: &[u8],
        bloom_hash: u32,
    ) -> Option<Bytes> {
        if !self.bloom.may_contain_hash(bloom_hash) {
            return None;
        }

        self.map
            .get(encoded_internal_key)
            .map(|x| x.value().clone())
    }

    /// Get the newest version of a user key visible at `read_ts`.
    ///
    /// The memtable stores encoded internal keys. This method seeks to
    /// `encode(user_key, u64::MAX)` (the smallest encoded form for the user key)
    /// and iterates through versions in newest-first order, returning the first
    /// version whose timestamp is <= `read_ts`.
    pub fn get_versioned(&self, user_key: &[u8], read_ts: u64) -> Option<Bytes> {
        if self.is_empty() {
            return None;
        }
        let bloom_hash = super::table::bloom::hash_key(user_key);
        if !self.bloom.may_contain_hash(bloom_hash) {
            return None;
        }
        let seek_key = Bytes::from(crate::key::encode_internal_key(user_key, u64::MAX));
        let seek_prefix = crate::key::encoded_user_key_prefix(&seek_key)
            .expect("seek_key is newly encoded and guaranteed to be well-formed");
        let mut range = self.map.range::<Bytes, _>(seek_key.clone()..);
        for entry in range.by_ref() {
            let found_key = entry.key();
            // Check if the decoded user key matches
            if let Some(found_user_key) = crate::key::encoded_user_key_prefix(found_key) {
                if found_user_key != seek_prefix {
                    // Different user key — no more versions to check.
                    break;
                }
            } else {
                break;
            }
            // Check timestamp visibility: skip versions newer than read_ts.
            // extract_ts returns None for keys < 17 bytes (non-MVCC or corrupt).
            // debug_assert catches corruption in test builds; release falls back to ts=0.
            let ts_opt = crate::key::extract_ts(found_key);
            debug_assert!(
                !crate::key::TS_ENABLED || ts_opt.is_some(),
                "corrupt MVCC key missing timestamp: {} bytes",
                found_key.len()
            );
            let ts = ts_opt.unwrap_or(0);
            if ts > read_ts {
                continue;
            }
            let val = entry.value();
            if !val.is_empty() && val[0] != crate::vlog::KvKind::Tombstone as u8 {
                return Some(val.slice(1..));
            } else {
                return Some(val.clone());
            }
        }

        None
    }

    /// Get the raw value for the newest version of a user key visible at `read_ts`.
    pub fn get_versioned_raw(&self, user_key: &[u8], read_ts: u64) -> Option<Bytes> {
        self.get_versioned_raw_with_key(user_key, read_ts)
            .map(|(val, _key)| val)
    }

    /// Like `get_versioned_raw`, but also returns the full encoded internal key
    /// of the matching entry. Used for vLog key verification.
    pub fn get_versioned_raw_with_key(
        &self,
        user_key: &[u8],
        read_ts: u64,
    ) -> Option<(Bytes, Vec<u8>)> {
        let bloom_hash = super::table::bloom::hash_key(user_key);

        self.get_versioned_raw_with_key_and_hash(user_key, read_ts, bloom_hash)
    }

    /// Like `get_versioned_raw_with_key`, but accepts a precomputed bloom hash
    /// to avoid redundant hashing when the caller already computed it.
    pub fn get_versioned_raw_with_key_and_hash(
        &self,
        user_key: &[u8],
        read_ts: u64,
        bloom_hash: u32,
    ) -> Option<(Bytes, Vec<u8>)> {
        thread_local! {
            static SEEK_BUF: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
        }

        SEEK_BUF.with(|buf| {
            self.get_versioned_with_buf(user_key, read_ts, bloom_hash, &mut buf.borrow_mut())
        })
    }

    /// Version-aware lookup that reuses an encode buffer to avoid per-key
    /// `Bytes` allocation. Used by the small-batch `batch_get` fast path.
    pub(crate) fn get_versioned_with_buf(
        &self,
        user_key: &[u8],
        read_ts: u64,
        bloom_hash: u32,
        seek_buf: &mut Vec<u8>,
    ) -> Option<(Bytes, Vec<u8>)> {
        if self.is_empty() {
            return None;
        }
        if !self.bloom.may_contain_hash(bloom_hash) {
            return None;
        }
        seek_buf.clear();
        crate::key::encode_internal_key_to_buf(seek_buf, user_key, u64::MAX);
        let seek_prefix = crate::key::encoded_user_key_prefix(seek_buf)
            .expect("seek_key is newly encoded and guaranteed to be well-formed");
        let mut range = self.map.range::<[u8], _>((
            std::ops::Bound::Included(seek_buf.as_slice()),
            std::ops::Bound::Unbounded,
        ));
        for entry in range.by_ref() {
            let found_key = entry.key();
            if let Some(found_user_key) = crate::key::encoded_user_key_prefix(found_key) {
                if found_user_key != seek_prefix {
                    break;
                }
            } else {
                break;
            }
            let ts_opt = crate::key::extract_ts(found_key);
            debug_assert!(
                !crate::key::TS_ENABLED || ts_opt.is_some(),
                "corrupt MVCC key missing timestamp: {} bytes",
                found_key.len()
            );
            let ts = ts_opt.unwrap_or(0);
            if ts > read_ts {
                continue;
            }
            return Some((entry.value().clone(), found_key.to_vec()));
        }

        None
    }

    /// Batch version-aware lookup for sorted keys.
    ///
    /// `sorted_keys` must be sorted by raw user key bytes. Each entry is
    /// `(original_index, user_key)`. `bloom_hashes` is indexed by original_index.
    ///
    /// Returns a `Vec` of `(original_index, raw_value, found_key)` for keys
    /// found in this memtable. Keys not found (bloom negative or not present)
    /// are omitted.
    pub(crate) fn batch_get_versioned(
        &self,
        sorted_keys: &[(usize, &[u8])],
        read_ts: u64,

        bloom_hashes: &[u32],
    ) -> Vec<(usize, Bytes, Bytes)> {
        if self.is_empty() || sorted_keys.is_empty() {
            return Vec::new();
        }
        let mut results = Vec::with_capacity(sorted_keys.len());
        let mut seek_buf: Vec<u8> = Vec::new();
        for &(orig_idx, user_key) in sorted_keys {
            if let Some((value, found_key)) = self.get_versioned_with_buf(
                user_key,
                read_ts,
                bloom_hashes[orig_idx],
                &mut seek_buf,
            ) {
                results.push((orig_idx, value, Bytes::from(found_key)));
            }
        }

        results
    }

    /// Collect vLog file IDs referenced by ValuePointer entries in this memtable.
    /// Used during startup to prevent orphan cleanup from deleting vLog files
    /// that are still needed by unflushed memtable entries.
    pub fn collect_vlog_file_ids(&self) -> std::collections::HashSet<u32> {
        let mut ids = std::collections::HashSet::new();
        if !self.vlog_enabled {
            return ids;
        }
        for entry in self.map.iter() {
            let val = entry.value();
            if val.len() > 1
                && val[0] == KvKind::ValuePointer as u8
                && let Some(ptr) = ValuePointer::try_decode(&val[1..])
            {
                ids.insert(ptr.file_id);
            }
            if val.len() > 9
                && val[0] == KvKind::TtlValuePointer as u8
                && let Some(ptr) = ValuePointer::try_decode(&val[9..])
            {
                ids.insert(ptr.file_id);
            }
        }

        ids
    }

    /// Put a key-value pair into the mem-table.
    ///
    /// Always prepends `KvKind::Inline` so values are self-describing
    /// regardless of vlog mode.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let mut prefixed = Vec::with_capacity(1 + value.len());
        prefixed.push(crate::vlog::KvKind::Inline as u8);
        prefixed.extend_from_slice(value);

        self.put_raw(key, &prefixed)
    }

    /// Put a key-value pair into the mem-table without syncing the WAL.
    ///
    /// Caller must call [`Self::commit_wal`] after releasing write locks.
    /// Write a tombstone (deletion marker) for the given key.
    ///
    /// When vlog_enabled, stores `[KvKind::Tombstone]` as a single-byte value.
    /// When vlog disabled, stores an empty value (legacy behavior).
    pub fn put_tombstone(&self, key: &[u8]) -> Result<()> {
        self.put_raw(key, &[crate::vlog::KvKind::Tombstone as u8])
    }

    /// Put a raw key-value pair into the mem-table without kind prefixing.
    /// Used by compare_and_set_with_kind to write pre-prefixed values.
    pub fn put_raw(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.put_raw_batch(&[(KeySlice::from_slice(key), value)])
    }

    /// Put a batch of raw (pre-prefixed) key-value pairs without WAL.
    /// Used for idempotent GC rewrites that don't need WAL replay on recovery.
    pub fn put_raw_batch_no_wal(&self, data: &[(KeySlice, &[u8])]) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }

        self.publish_raw_batch(data)
    }

    /// Put a batch of raw (pre-prefixed) key-value pairs and sync the WAL.
    /// The skiplist insert happens only after the WAL sync succeeds.
    pub fn put_raw_batch(&self, data: &[(KeySlice, &[u8])]) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let ticket = self.write_wal_batch(data)?;
        self.commit_wal_ticket(ticket)?;

        self.publish_raw_batch(data)
    }

    /// Write a batch to the WAL buffer only (no skiplist insert, no sync).
    ///
    /// Returns the WAL ticket assigned to this batch, if WAL is enabled.
    ///
    /// The caller must subsequently call:
    /// 1. [`Self::commit_wal_ticket`] with the returned ticket to durably sync the WAL.
    /// 2. The engine's `publish_raw_batch` to insert into the skiplist + bloom filter.
    ///
    /// This split ensures data is not visible to readers until the WAL sync
    /// succeeds, preventing ghost entries on fsync failure.
    pub fn write_wal_batch_only(&self, data: &[(KeySlice, &[u8])]) -> Result<Option<u64>> {
        if data.is_empty() {
            return Ok(None);
        }

        self.write_wal_batch(data)
    }

    pub(crate) fn write_wal_owned_batch_only(
        &self,
        data: &[(Bytes, Bytes)],
    ) -> Result<Option<u64>> {
        if data.is_empty() {
            return Ok(None);
        }

        self.write_wal_owned_batch(data)
    }

    #[allow(dead_code)]
    pub(crate) fn write_pitr_wal_batch_only(
        &self,
        batch: &crate::pitr::WalBatch,
        limits: crate::pitr::WalV5Limits,
    ) -> Result<Option<u64>> {
        let (ticket, frame_job) = self.admit_pitr_wal_batch_only(batch, limits)?;
        if let Some(job) = frame_job {
            job.finish()?;
        }

        Ok(ticket)
    }

    pub(crate) fn admit_pitr_wal_batch_only(
        &self,
        batch: &crate::pitr::WalBatch,
        limits: crate::pitr::WalV5Limits,
    ) -> Result<(Option<u64>, Option<crate::wal::WalV7FrameJob>)> {
        anyhow::ensure!(!batch.entries.is_empty(), "PITR WAL batch is empty");
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR WAL is not configured"))?;
        let mut v7_seal_index = self
            .wal_v7_seal_index
            .as_ref()
            .map(|seal_index| seal_index.lock());
        if let Some(seal_index) = &mut v7_seal_index {
            anyhow::ensure!(wal.is_v7(), "v7 seal index is attached to a non-v7 WAL");
            anyhow::ensure!(
                u64::try_from(seal_index.len())? == wal.next_ticket(),
                "v7 seal index does not match the WAL next-ticket cursor"
            );
            seal_index
                .try_reserve(1)
                .context("reserve v7 WAL seal-index entry")?;
        } else {
            anyhow::ensure!(!wal.is_v7(), "v7 WAL has no retained seal index");
        }
        #[cfg(feature = "bench")]
        let started = Instant::now();
        #[cfg(feature = "bench")]
        let profile = self.write_profile.load();
        let (ticket, frame_job) = if let Some(seal_index) = &mut v7_seal_index {
            let (ticket, first_data_offset, frame_job) =
                wal.admit_v7_batch_with_index(batch, limits)?;
            seal_index.push(first_data_offset);
            self.last_ticket
                .fetch_max(ticket + 1, std::sync::atomic::Ordering::Release);
            (ticket, frame_job)
        } else {
            #[cfg(feature = "bench")]
            let ticket = wal.put_v5_batch(batch, limits, Some(&profile))?;
            #[cfg(not(feature = "bench"))]
            let ticket = wal.put_v5_batch(batch, limits, None)?;
            (ticket, None)
        };
        let ticket_end = ticket
            .checked_add(1)
            .context("PITR WAL ticket end overflows")?;
        self.last_ticket
            .fetch_max(ticket_end, std::sync::atomic::Ordering::Release);
        #[cfg(feature = "bench")]
        self.write_profile.load().wal_write_ns.fetch_add(
            started.elapsed().as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );

        Ok((Some(ticket), frame_job))
    }

    /// Preflight a v8 batch before entering the MVCC commit sequencer.
    pub(crate) fn prepare_v8_pitr_wal_batch_with_credit<'a>(
        &self,
        batch: &'a crate::pitr::WalBatch,
        limits: crate::pitr::WalV5Limits,
        credit: Option<&mut crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
    ) -> Result<crate::wal::v8::leader::WalV8PreparedBatch<'a>> {
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR WAL is not configured"))?;
        anyhow::ensure!(
            wal.is_v8() && wal.is_parallel(),
            "prepared v8 batch requires a Parallel v8 WAL"
        );

        wal.preflight_v8_leader_batch_with_write_class_and_credit(
            batch,
            limits,
            crate::wal::v8::prepare::WalV8WriteClass::Batch,
            credit,
        )
    }

    pub(crate) fn prepare_v8_pitr_wal_batch_with_write_class<'a>(
        &self,
        batch: &'a crate::pitr::WalBatch,
        limits: crate::pitr::WalV5Limits,
        write_class: crate::wal::v8::prepare::WalV8WriteClass,
    ) -> Result<crate::wal::v8::leader::WalV8PreparedBatch<'a>> {
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR WAL is not configured"))?;
        anyhow::ensure!(
            wal.is_v8() && wal.is_parallel(),
            "prepared v8 batch requires a Parallel v8 WAL"
        );

        wal.preflight_v8_leader_batch_with_write_class(batch, limits, write_class)
    }

    pub(crate) fn prepare_v8_pitr_wal_point_put<'a>(
        &self,
        key: &'a [u8],
        value: &'a [u8],
        limits: crate::pitr::WalV5Limits,
    ) -> Result<crate::wal::v8::leader::WalV8PreparedBatch<'a>> {
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR WAL is not configured"))?;
        anyhow::ensure!(
            wal.is_v8() && wal.is_parallel(),
            "prepared v8 batch requires a Parallel v8 WAL"
        );

        wal.preflight_v8_leader_point_put(key, value, limits)
    }

    /// Admit a preflighted v8 batch with sequencer-allocated metadata. The
    /// returned producer job must be finished after releasing the MVCC
    /// sequencer, before waiting for the ticket's durability.
    pub(crate) fn try_acquire_v8_execution_guard(
        &self,
        write_class: crate::wal::v8::prepare::WalV8WriteClass,
    ) -> Result<Option<crate::wal::v8::leader::WalV8ExecutionGuardAcquisition<'_>>> {
        let Some(wal) = &self.wal else {
            return Ok(None);
        };
        wal.try_acquire_v8_execution_guard(write_class)
    }

    #[allow(dead_code)]
    pub(crate) fn admit_prepared_v8_pitr_wal_batch_only<'a>(
        &'a self,
        prepared: crate::wal::v8::leader::WalV8PreparedBatch<'a>,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
    ) -> Result<(
        Option<u64>,
        Option<crate::wal::v8::leader::WalV8FrameJob<'a>>,
    )> {
        self.admit_prepared_v8_pitr_wal_batch_only_inner(
            prepared,
            commit_ts,
            recorded_at,
            None,
            None,
            None,
        )
    }

    #[allow(dead_code)]
    pub(crate) fn admit_prepared_v8_pitr_wal_batch_only_with_guard<'a>(
        &'a self,
        prepared: crate::wal::v8::leader::WalV8PreparedBatch<'a>,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(
        Option<u64>,
        Option<crate::wal::v8::leader::WalV8FrameJob<'a>>,
    )> {
        self.admit_prepared_v8_pitr_wal_batch_only_inner(
            prepared,
            commit_ts,
            recorded_at,
            None,
            None,
            guard,
        )
    }

    pub(crate) fn admit_prepared_v8_pitr_wal_batch_only_with_guard_credit_and_resources<'a>(
        &'a self,
        prepared: crate::wal::v8::leader::WalV8PreparedBatch<'a>,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
        async_credit: Option<&mut crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
        prepared_resources: Option<crate::wal::v8::leader::WalV8AdmissionResources>,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(
        Option<u64>,
        Option<crate::wal::v8::leader::WalV8FrameJob<'a>>,
    )> {
        self.admit_prepared_v8_pitr_wal_batch_only_inner(
            prepared,
            commit_ts,
            recorded_at,
            async_credit,
            prepared_resources,
            guard,
        )
    }

    fn admit_prepared_v8_pitr_wal_batch_only_inner<'a>(
        &'a self,
        prepared: crate::wal::v8::leader::WalV8PreparedBatch<'a>,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
        async_credit: Option<&mut crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
        prepared_resources: Option<crate::wal::v8::leader::WalV8AdmissionResources>,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(
        Option<u64>,
        Option<crate::wal::v8::leader::WalV8FrameJob<'a>>,
    )> {
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR WAL is not configured"))?;
        anyhow::ensure!(
            wal.is_v8() && wal.is_parallel(),
            "prepared v8 batch requires a Parallel v8 WAL"
        );
        let (ticket, frame_job) = wal
            .admit_v8_prepared_parallel_batch_with_guard_credit_and_resources(
                prepared,
                commit_ts,
                recorded_at,
                async_credit,
                prepared_resources,
                guard,
            )?;
        self.last_ticket
            .fetch_max(ticket + 1, std::sync::atomic::Ordering::Release);

        Ok((Some(ticket), Some(frame_job)))
    }

    pub(crate) fn prepare_native_point(
        &self,
        scratch: &mut crate::wal::v8::leader::WalV8PointAdmissionScratch<'_>,
    ) -> Result<Option<crate::wal::v8::leader::PointReclaim>> {
        self.wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR WAL is not configured"))?
            .prepare_native_point(scratch)
    }

    pub(crate) fn prepare_v8_point_admission_resources(
        &self,
        scratch: &mut crate::wal::v8::leader::WalV8PointAdmissionScratch<'_>,
    ) -> Result<()> {
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR WAL is not configured"))?;
        anyhow::ensure!(
            wal.is_v8() && wal.is_parallel(),
            "prepared v8 batch requires a Parallel v8 WAL"
        );
        wal.prepare_v8_point_admission_resources(scratch)
    }

    pub(crate) fn prepare_v8_admission_resources(
        &self,
        prepared: &crate::wal::v8::leader::WalV8PreparedBatch<'_>,
    ) -> Result<crate::wal::v8::leader::WalV8AdmissionResources> {
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR WAL is not configured"))?;
        anyhow::ensure!(
            wal.is_v8() && wal.is_parallel(),
            "prepared v8 batch requires a Parallel v8 WAL"
        );
        wal.prepare_v8_admission_resources(prepared)
    }

    pub(crate) fn try_preallocate_prepared_v8_point_buffer_only(
        &self,
        scratch: &mut crate::wal::v8::leader::WalV8PointAdmissionScratch<'_>,
    ) -> bool {
        if let Some(wal) = &self.wal {
            return wal.try_preallocate_v8_point_buffer(scratch);
        }

        false
    }

    #[cfg(test)]
    pub(crate) fn v8_parallel_remaining_inflight_tickets(&self) -> Option<usize> {
        self.wal
            .as_ref()
            .and_then(|wal| wal.v8_parallel_remaining_inflight_tickets())
    }

    #[cfg(test)]
    pub(crate) fn v8_parallel_reserved_credit_tickets(&self) -> Option<usize> {
        self.wal
            .as_ref()
            .and_then(|wal| wal.v8_parallel_reserved_credit_tickets())
    }

    #[cfg(test)]
    pub(crate) fn v8_parallel_async_credit_waiters_len_for_test(&self) -> Option<usize> {
        self.wal
            .as_ref()
            .and_then(|wal| wal.v8_parallel_async_credit_waiters_len_for_test())
    }

    pub(crate) fn acquire_v8_resource_credit_blocking(
        &self,
        reserved_bytes: u64,
    ) -> Result<Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>> {
        let Some(wal) = self.wal.as_ref() else {
            return Ok(None);
        };
        wal.acquire_v8_resource_credit_blocking(reserved_bytes)
    }

    pub(crate) fn admit_v8_point_batch_assignments(
        &self,
        items: &mut [crate::wal::v8::parallel::WalV8PointBatchAdmissionItem<'_>],
    ) -> Result<
        Vec<
            Result<(
                crate::wal::v8::prepare::WalV8BatchAssignment,
                crate::wal::v8::parallel::WalV8ParallelAdmissionGuard,
            )>,
        >,
    > {
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR WAL is not configured"))?;
        anyhow::ensure!(
            wal.is_v8() && wal.is_parallel(),
            "prepared v8 batch requires a Parallel v8 WAL"
        );
        wal.admit_v8_point_batch_assignments(items)
    }

    pub(crate) fn finish_preassigned_v8_point_pitr_wal_batch<'a>(
        &'a self,
        scratch: crate::wal::v8::leader::WalV8PointAdmissionScratch<'a>,
        assignment: crate::wal::v8::prepare::WalV8BatchAssignment,
        admission_guard: crate::wal::v8::parallel::WalV8ParallelAdmissionGuard,
    ) -> Result<(
        Option<u64>,
        Option<crate::wal::v8::leader::WalV8FrameJob<'a>>,
    )> {
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR WAL is not configured"))?;
        anyhow::ensure!(
            wal.is_v8() && wal.is_parallel(),
            "prepared v8 batch requires a Parallel v8 WAL"
        );
        let (ticket, frame_job) =
            wal.finish_v8_preassigned_point_batch(scratch, assignment, admission_guard)?;
        self.last_ticket
            .fetch_max(ticket + 1, std::sync::atomic::Ordering::Release);

        Ok((Some(ticket), Some(frame_job)))
    }

    pub(crate) fn admit_prepared_v8_point_pitr_wal_batch_only_with_guard<'a>(
        &'a self,
        scratch: crate::wal::v8::leader::WalV8PointAdmissionScratch<'a>,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(
        Option<u64>,
        Option<crate::wal::v8::leader::WalV8FrameJob<'a>>,
    )> {
        self.admit_prepared_v8_point_pitr_wal_batch_only_inner(
            scratch,
            commit_ts,
            recorded_at,
            guard,
        )
    }

    fn admit_prepared_v8_point_pitr_wal_batch_only_inner<'a>(
        &'a self,
        scratch: crate::wal::v8::leader::WalV8PointAdmissionScratch<'a>,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(
        Option<u64>,
        Option<crate::wal::v8::leader::WalV8FrameJob<'a>>,
    )> {
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR WAL is not configured"))?;
        anyhow::ensure!(
            wal.is_v8() && wal.is_parallel(),
            "prepared v8 batch requires a Parallel v8 WAL"
        );
        let (ticket, frame_job) = wal.admit_v8_prepared_parallel_point_batch_with_guard(
            scratch,
            commit_ts,
            recorded_at,
            guard,
        )?;
        self.last_ticket
            .fetch_max(ticket + 1, std::sync::atomic::Ordering::Release);

        Ok((Some(ticket), Some(frame_job)))
    }

    pub(crate) fn finish_v8_frame_job(
        &self,
        frame_job: crate::wal::v8::leader::WalV8FrameJob<'_>,
        cpu_attribution_sampled: bool,
    ) -> Result<Option<crate::wal::v8::leader::WalV8ProducerCpuPhases>> {
        #[cfg(feature = "bench")]
        let started = Instant::now();
        #[cfg(feature = "bench")]
        let (digest_metrics, phases) = if cpu_attribution_sampled {
            let (metrics, phases) = frame_job.finish_with_cpu_attribution()?;
            (metrics, Some(phases))
        } else {
            (frame_job.finish()?, None)
        };
        #[cfg(not(feature = "bench"))]
        let digest_metrics = frame_job.finish()?;
        #[cfg(feature = "bench")]
        {
            let profile = self.write_profile.load();
            profile.record_wal_v8_digest_metrics(digest_metrics);
            profile.wal_write_ns.fetch_add(
                started.elapsed().as_nanos() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
        }
        #[cfg(not(feature = "bench"))]
        let _ = digest_metrics;

        #[cfg(feature = "bench")]
        return Ok(phases);
        #[cfg(not(feature = "bench"))]
        {
            let _ = cpu_attribution_sampled;
            Ok(None)
        }
    }

    /// Prepare a v7 Parallel point batch before entering the MVCC sequencer.
    pub(crate) fn prepare_v7_pitr_wal_batch(
        &self,
        batch: &crate::pitr::WalBatch,
        limits: crate::pitr::WalV5Limits,
    ) -> Result<crate::wal::WalV7PreparedBatch> {
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR WAL is not configured"))?;
        anyhow::ensure!(
            wal.is_v7() && wal.is_parallel(),
            "prepared v7 batch requires Parallel WAL"
        );

        wal.prepare_v7_parallel_batch(batch, limits)
    }

    /// Reserve temporary memory for an owned v7 batch before allocating it.
    pub(crate) fn reserve_v7_preparation_buffer(
        &self,
        buffer_memory_bytes: u64,
    ) -> Result<Option<crate::wal::v7::admission::WalV7OwnedPreparationReservation>> {
        anyhow::ensure!(
            self.uses_v7_wal() && self.uses_parallel_wal(),
            "preparation reservation requires v7 Parallel WAL"
        );
        let owner = self
            .wal_v7_reservation_owner
            .as_ref()
            .context("v7 WAL has no reservation owner")?;

        Ok(owner.reserve_preparation_buffer(buffer_memory_bytes)?)
    }

    /// Admit a prevalidated v7 Parallel batch and retain its first DATA offset
    /// in the seal index only after WAL admission succeeds.
    pub(crate) fn admit_prepared_v7_pitr_wal_batch_only(
        &self,
        prepared: crate::wal::WalV7PreparedBatch,
        commit_ts: u64,
        recorded_at: crate::pitr::RecordedAt,
    ) -> Result<(Option<u64>, Option<crate::wal::WalV7FrameJob>)> {
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR WAL is not configured"))?;
        anyhow::ensure!(
            wal.is_v7() && wal.is_parallel(),
            "prepared v7 batch requires Parallel WAL"
        );
        let mut seal_index = self
            .wal_v7_seal_index
            .as_ref()
            .map(|seal_index| seal_index.lock());
        let seal_index = seal_index
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("v7 WAL has no retained seal index"))?;
        anyhow::ensure!(
            u64::try_from(seal_index.len())? == wal.next_ticket(),
            "v7 seal index does not match the WAL next-ticket cursor"
        );
        seal_index
            .try_reserve(1)
            .context("reserve v7 WAL seal-index entry")?;

        #[cfg(feature = "bench")]
        let started = Instant::now();
        let (ticket, first_data_offset, frame_job) =
            wal.admit_v7_prepared_batch_with_index(prepared, commit_ts, recorded_at)?;
        seal_index.push(first_data_offset);
        self.last_ticket
            .fetch_max(ticket + 1, std::sync::atomic::Ordering::Release);
        #[cfg(feature = "bench")]
        self.write_profile.load().wal_write_ns.fetch_add(
            started.elapsed().as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );

        Ok((Some(ticket), frame_job))
    }

    pub(crate) fn uses_parallel_wal(&self) -> bool {
        self.wal.as_ref().is_some_and(Wal::is_parallel)
    }

    pub(crate) async fn prepare_wal_buffer_async(
        &self,
        entries_size: usize,
    ) -> Result<crate::wal::EncodedWalBuffer> {
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("memtable has no WAL"))?;
        #[cfg(feature = "bench")]
        let started = Instant::now();
        let buffer = wal.prepare_point_buffer_async(entries_size).await?;
        #[cfg(feature = "bench")]
        self.write_profile
            .load()
            .record_wal_prepare_ns(started.elapsed().as_nanos() as u64);

        Ok(buffer)
    }

    pub(crate) fn write_wal_prepared_batch_only(
        &self,
        data: &[(Bytes, Bytes)],
        buffer: crate::wal::EncodedWalBuffer,
    ) -> Result<Option<u64>> {
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("memtable has no WAL"))?;
        let commit_ts = data
            .first()
            .and_then(|(key, _)| crate::key::extract_ts(key))
            .unwrap_or(0);
        debug_assert!(
            data.iter()
                .all(|(key, _)| crate::key::extract_ts(key).unwrap_or(0) == commit_ts)
        );
        #[cfg(feature = "bench")]
        let started = Instant::now();
        #[cfg(feature = "bench")]
        let ticket = wal.put_owned_prepared_batch(
            data,
            commit_ts,
            buffer,
            Some(&self.write_profile.load()),
        )?;
        #[cfg(not(feature = "bench"))]
        let ticket = wal.put_owned_prepared_batch(data, commit_ts, buffer, None)?;
        self.last_ticket
            .fetch_max(ticket + 1, std::sync::atomic::Ordering::Release);
        #[cfg(feature = "bench")]
        self.write_profile.load().wal_write_ns.fetch_add(
            started.elapsed().as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );

        Ok(Some(ticket))
    }

    pub(crate) async fn commit_wal_ticket_async(&self, ticket: Option<u64>) -> Result<()> {
        let Some(ticket) = ticket else {
            return Ok(());
        };
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("memtable has no WAL"))?;
        let started = Instant::now();
        let result = wal.wait_durable_async(ticket).await;
        #[cfg(feature = "bench")]
        {
            let profile = self.write_profile.load();
            let finished = Instant::now();
            let wait_ns = finished
                .saturating_duration_since(started)
                .as_nanos()
                .min(u64::MAX as u128) as u64;
            profile
                .wal_sync_ns
                .fetch_add(wait_ns, std::sync::atomic::Ordering::Relaxed);
            if result.is_ok()
                && profile.wal_v8_durability_cycle_trace_enabled()
                && let Some(segment_incarnation) = wal.v8_segment_incarnation()
            {
                profile.observe_wal_v8_client_resume(
                    segment_incarnation,
                    ticket,
                    started,
                    finished,
                    wait_ns,
                );
            }
        }
        #[cfg(not(feature = "bench"))]
        self.write_profile.load().wal_sync_ns.fetch_add(
            started.elapsed().as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );

        result
    }

    pub(crate) fn uses_wal_v5(&self) -> bool {
        self.wal.as_ref().is_some_and(|wal| wal.is_v5())
    }

    pub(crate) fn wal_format_version(&self) -> Option<u16> {
        self.wal.as_ref().map(Wal::format_version).or_else(|| {
            if self.wal_v9_source {
                Some(crate::wal::format::WAL_FORMAT_VERSION_V9)
            } else if self.wal_v8_source {
                Some(crate::wal::format::WAL_FORMAT_VERSION_V8)
            } else {
                self.wal_v7_sealing_frontier
                    .map(|_| crate::wal::format::WAL_FORMAT_VERSION_V7)
            }
        })
    }

    pub(crate) fn wal_io_mode(&self) -> Option<crate::wal::WalIoMode> {
        self.wal.as_ref().map(Wal::io_mode)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn benchmark_wal_io_diagnostics(&self) -> Option<crate::wal::WalIoDiagnostics> {
        self.wal.as_ref().and_then(Wal::benchmark_io_diagnostics)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn benchmark_wal_placement_gate_diagnostics(
        &self,
    ) -> Option<crate::wal::WalV8PlacementGateDiagnostics> {
        self.wal
            .as_ref()
            .and_then(Wal::benchmark_placement_gate_diagnostics)
    }

    #[cfg(test)]
    pub(crate) fn set_v8_point_buffer_preallocation_for_test(&self, enabled: bool) -> Result<()> {
        self.wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("memtable has no WAL"))?
            .set_v8_point_buffer_preallocation_for_test(enabled)
    }

    #[cfg(test)]
    pub(crate) fn v8_point_buffer_preallocation_enabled_for_test(&self) -> bool {
        self.wal
            .as_ref()
            .is_some_and(Wal::v8_point_buffer_preallocation_enabled_for_test)
    }

    #[cfg(test)]
    pub(crate) fn v8_point_buffer_preallocations_in_flight_for_test(&self) -> usize {
        self.wal
            .as_ref()
            .map_or(0, Wal::v8_point_buffer_preallocations_in_flight_for_test)
    }

    #[cfg(test)]
    pub(crate) fn v8_point_buffer_preallocation_hits_for_test(&self) -> u64 {
        self.wal
            .as_ref()
            .map_or(0, Wal::v8_point_buffer_preallocation_hits_for_test)
    }

    pub(crate) fn active_v8_data_backend(&self) -> Option<&'static str> {
        self.wal.as_ref()?.active_v8_data_backend()
    }

    pub(crate) fn v8_max_inflight_tickets(&self) -> Option<usize> {
        self.wal.as_ref()?.v8_max_inflight_tickets()
    }

    pub(crate) fn active_v8_header_flags(&self) -> Option<u16> {
        self.wal.as_ref()?.active_v8_header_flags()
    }

    #[cfg(test)]
    pub(crate) fn v8_effective_config_for_test(
        &self,
    ) -> Option<crate::wal::v8::leader::WalV8EffectiveConfig> {
        self.wal
            .as_ref()
            .and_then(Wal::v8_effective_config_for_test)
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn v8_durability_config_for_test(
        &self,
    ) -> Option<(
        bool,
        bool,
        crate::wal::v8::leader::WalV8WorkerDurabilityStateMode,
        crate::wal::v8::leader::WalV8WorkerCoalesceMode,
        crate::wal::v8::leader::WalV8WorkerCoordinatorRetryMode,
        u64,
    )> {
        self.wal
            .as_ref()
            .and_then(Wal::v8_durability_config_for_test)
    }

    #[cfg(test)]
    pub(crate) fn v8_adaptive_lifecycle_for_test(
        &self,
    ) -> Option<crate::wal::v8::leader::WalV8AdaptiveLifecycleKind> {
        self.wal
            .as_ref()
            .and_then(Wal::v8_adaptive_lifecycle_for_test)
    }

    #[cfg(test)]
    pub(crate) fn try_demote_v8_parallel_to_solo_idle_for_test(&self) -> Result<bool> {
        self.wal
            .as_ref()
            .map_or(Ok(false), Wal::try_demote_v8_parallel_to_solo_idle_for_test)
    }

    #[cfg(test)]
    pub(crate) fn v8_adaptive_parallel_generation_for_test(&self) -> Option<u64> {
        self.wal
            .as_ref()
            .and_then(Wal::v8_adaptive_parallel_generation_for_test)
    }

    pub(crate) fn uses_pitr_batch_wal(&self) -> bool {
        self.wal_v7_source || self.wal_v8_source || self.wal.as_ref().is_some_and(Wal::is_pitr)
    }

    pub(crate) fn uses_v7_wal(&self) -> bool {
        self.wal_v7_source || self.wal.as_ref().is_some_and(Wal::is_v7)
    }

    pub(crate) fn uses_v8_wal(&self) -> bool {
        self.wal_v8_source || self.wal.as_ref().is_some_and(Wal::is_v8)
    }

    #[allow(dead_code)]
    pub(crate) fn v8_multi_lane(&self) -> Option<&Arc<crate::wal::v8::multi_lane::MultiLaneV8Wal>> {
        self.wal.as_ref().and_then(Wal::v8_multi_lane)
    }

    #[cfg(test)]
    pub(crate) fn v8_wal_worker_thread_ids_for_test(
        &self,
    ) -> Option<Vec<Option<std::thread::ThreadId>>> {
        self.wal
            .as_ref()
            .and_then(Wal::v8_multi_lane)
            .map(|multi| multi.worker_thread_ids_for_test())
    }

    #[cfg(test)]
    pub(crate) fn v8_adaptive_h4_hit_counts_for_test(&self) -> Option<(u64, u64)> {
        self.wal
            .as_ref()
            .and_then(Wal::v8_multi_lane)
            .map(|multi| multi.adaptive_h4_hit_counts_for_test())
    }

    #[cfg(test)]
    pub(crate) fn v8_adaptive_hysteresis_transitions_for_test(&self) -> Option<(u64, u64)> {
        self.wal
            .as_ref()
            .and_then(Wal::v8_multi_lane)
            .map(|multi| multi.adaptive_hysteresis_transitions_for_test())
    }

    #[cfg(test)]
    pub(crate) fn v8_all_lanes_support_packed_data_for_test(&self) -> Option<bool> {
        self.wal
            .as_ref()
            .and_then(Wal::v8_multi_lane)
            .map(|multi| multi.all_lanes_support_packed_data_for_test())
    }

    #[allow(dead_code)]
    pub(crate) fn is_v8_multi_lane(&self) -> bool {
        self.wal.as_ref().is_some_and(Wal::is_v8_multi_lane)
    }

    pub(crate) fn supports_v8_native_async_point_put(&self) -> bool {
        self.wal
            .as_ref()
            .is_some_and(Wal::supports_v8_native_async_point_put)
    }

    pub(crate) fn acquire_v8_async_resource_credit(
        &self,
        reserved_bytes: u64,
    ) -> Option<crate::wal::v8::parallel::WalV8AsyncResourceCreditFuture> {
        self.wal
            .as_ref()
            .and_then(|wal| wal.acquire_v8_async_resource_credit(reserved_bytes))
    }

    pub(crate) fn v8_worker_durability_enabled(&self) -> bool {
        self.wal
            .as_ref()
            .is_some_and(Wal::v8_worker_durability_enabled)
    }

    #[cfg(test)]
    pub(crate) fn v8_worker_writev_and_drain_cap_for_test(&self) -> Option<(usize, Option<usize>)> {
        self.wal
            .as_ref()
            .and_then(Wal::v8_worker_writev_and_drain_cap_for_test)
    }

    #[cfg(test)]
    pub(crate) fn set_v8_before_driver_sync_for_test(&self, hook: Box<dyn FnOnce() + Send>) {
        if let Some(wal) = &self.wal {
            wal.set_v8_before_driver_sync_for_test(hook);
        }
    }

    #[cfg(test)]
    pub(crate) fn v8_registered_async_durability_waiters_for_test(&self) -> usize {
        self.wal
            .as_ref()
            .map_or(0, Wal::v8_registered_async_durability_waiters_for_test)
    }

    #[cfg(test)]
    pub(crate) fn uses_v8_cursor_direct_completion(&self) -> bool {
        self.wal
            .as_ref()
            .is_some_and(Wal::uses_v8_cursor_direct_completion)
    }

    /// Capture both the canonical empty floor and the writer's latest v7
    /// frontier. The caller must have stopped commit admission and synced the
    /// WAL before using the returned active boundary as manifest authority.
    pub(crate) fn v7_active_boundaries(
        &self,
    ) -> Result<(
        crate::pitr::manifest::ActiveBoundary,
        crate::pitr::manifest::ActiveBoundary,
    )> {
        anyhow::ensure!(self.uses_v7_wal(), "memtable WAL is not v7");
        let path = self
            .wal_path
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("v7 memtable has no WAL path"))?;
        let mut file = File::open(path).with_context(|| {
            format!("open Active v7 WAL {} for boundary capture", path.display())
        })?;
        let mut header_bytes = [0; crate::wal::v7::codec::WAL_V7_HEADER_LEN];
        file.read_exact(&mut header_bytes)
            .context("read Active v7 WAL header for boundary capture")?;
        let header = crate::wal::v7::codec::WalV7Header::decode(&header_bytes)
            .context("decode Active v7 WAL header for boundary capture")?;
        let header_digest = header.digest()?;

        let mut frontier_bytes = [0; crate::wal::v7::codec::WAL_V7_FRAME_LEN];
        file.read_exact(&mut frontier_bytes)
            .context("read generation-zero v7 FRONTIER for boundary capture")?;
        let genesis_offset = crate::wal::v7::codec::WAL_V7_HEADER_LEN as u64;
        let genesis_frame = crate::wal::v7::codec::decode_frame_structural(
            &frontier_bytes,
            genesis_offset,
            &header_digest,
        )
        .context("decode generation-zero v7 FRONTIER for boundary capture")?;
        anyhow::ensure!(
            genesis_frame.kind == crate::wal::v7::codec::WalV7FrameKind::Frontier,
            "generation-zero v7 slot is not a FRONTIER"
        );
        let genesis = crate::wal::v7::codec::WalV7Frontier::decode_body(&genesis_frame.body)?;
        genesis.validate_generation_zero(&header_digest, genesis_offset)?;

        let active_boundary = |frontier: crate::wal::v7::codec::WalV7Frontier| {
            crate::pitr::manifest::ActiveBoundary {
                timeline_id: header.timeline_id.0,
                archive_epoch_id: header.archive_epoch_id.0,
                segment_id: header.segment_id.0,
                incarnation: header.incarnation,
                wal_format: crate::pitr::manifest::PitrWalFormat::V7,
                ticket_end: frontier.ticket_end,
                durable_end: frontier.durable_end,
                last_commit_ts: frontier.last_commit_ts,
                prefix_digest: frontier.prefix_digest,
                wal_header_flags: 0,
                lane_id: 0,
                lane_count: 0,
            }
        };
        let empty = active_boundary(genesis);
        let cursor = self.v7_frontier_cursor()?;
        let mut terminal_frame = [0; crate::wal::v7::codec::WAL_V7_FRAME_LEN];
        file.seek(SeekFrom::Start(cursor.frame_offset))
            .context("seek Active v7 WAL to its terminal FRONTIER")?;
        file.read_exact(&mut terminal_frame)
            .context("read Active v7 WAL terminal FRONTIER")?;
        let decoded_terminal = crate::wal::v7::codec::decode_frame_structural(
            &terminal_frame,
            cursor.frame_offset,
            &header_digest,
        )
        .context("decode Active v7 WAL terminal FRONTIER")?;
        anyhow::ensure!(
            decoded_terminal.kind == crate::wal::v7::codec::WalV7FrameKind::Frontier,
            "Active v7 writer cursor does not name a FRONTIER frame"
        );
        let terminal_frontier =
            crate::wal::v7::codec::WalV7Frontier::decode_body(&decoded_terminal.body)?;
        anyhow::ensure!(
            terminal_frontier == cursor.frontier
                && crate::wal::v7::codec::frame_record_digest(&terminal_frame)?
                    == cursor.frame_digest,
            "Active v7 writer cursor differs from its terminal FRONTIER frame"
        );
        let current = active_boundary(cursor.frontier);
        empty.validate()?;
        current.validate()?;
        anyhow::ensure!(
            current.ticket_end >= empty.ticket_end,
            "Active v7 frontier regresses behind generation zero"
        );

        Ok((empty, current))
    }

    pub(crate) fn v8_active_boundaries(
        &self,
    ) -> Result<(
        crate::pitr::manifest::ActiveBoundary,
        crate::pitr::manifest::ActiveBoundary,
    )> {
        anyhow::ensure!(self.uses_v8_wal(), "memtable WAL is not v8");
        if let Some(wal) = &self.wal {
            return wal.v8_active_boundaries();
        }
        let boundary = self
            .wal_v8_sealed_boundary
            .ok_or_else(|| anyhow::anyhow!("memtable has no Active v8 boundary"))?;
        let path = self
            .wal_path
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("sealed v8 memtable has no WAL path"))?;
        let mut file = File::open(path).with_context(|| {
            format!("open sealed v8 WAL {} for boundary capture", path.display())
        })?;
        let mut header_bytes = [0; crate::wal::v8::WAL_V8_HEADER_LEN];
        file.read_exact(&mut header_bytes)
            .context("read sealed v8 WAL header for boundary capture")?;
        let header = crate::wal::v8::codec::WalV8Header::decode(&header_bytes)
            .context("decode sealed v8 WAL header for boundary capture")?;
        anyhow::ensure!(
            header.segment_id.0 == boundary.active.segment_id
                && header.timeline_id.0 == boundary.active.timeline_id
                && header.archive_epoch_id.0 == boundary.active.archive_epoch_id
                && header.incarnation == boundary.active.incarnation,
            "sealed v8 WAL header differs from its immutable boundary"
        );
        let empty = crate::pitr::manifest::ActiveBoundary {
            ticket_end: 0,
            durable_end: crate::wal::v8::WAL_V8_HEADER_LEN as u64,
            last_commit_ts: 0,
            prefix_digest: header.initial_prefix_digest()?,
            ..boundary.active
        };
        empty.validate()?;
        boundary.active.validate()?;

        Ok((empty, boundary.active))
    }

    pub(crate) fn v8_wal_image_len(&self) -> Result<u64> {
        anyhow::ensure!(self.uses_v8_wal(), "memtable WAL is not v8");
        if let Some(wal) = &self.wal {
            return wal.v8_image_len();
        }

        self.wal_v8_sealed_boundary
            .map(|boundary| boundary.sealed_end)
            .ok_or_else(|| anyhow::anyhow!("memtable has no Active v8 image length"))
    }

    pub(crate) fn v7_frontier_cursor(
        &self,
    ) -> Result<crate::wal::v7::allocator::WalV7FrontierCursor> {
        self.wal
            .as_ref()
            .map(Wal::v7_frontier_cursor)
            .transpose()?
            .or(self.wal_v7_sealing_frontier)
            .ok_or_else(|| anyhow::anyhow!("memtable has no v7 frontier cursor"))
    }

    pub(crate) fn v7_wal_requires_recovery(&self) -> bool {
        self.wal.as_ref().is_some_and(Wal::v7_requires_recovery)
    }

    /// An admitted versioned WAL append may have reached disk even when it
    /// returns an error, so MVCC must fence publication until recovery.
    pub(crate) fn versioned_wal_requires_recovery(&self) -> bool {
        self.wal
            .as_ref()
            .is_some_and(|wal| wal.v7_requires_recovery() || wal.v8_requires_recovery())
    }

    pub(crate) fn stop_v7_extent_initialization(&self) -> Result<()> {
        if let Some(wal) = &self.wal {
            wal.stop_v7_extent_initialization()?;
        }

        Ok(())
    }

    /// Release the io_uring ring of a drained, immutable leader WAL.
    ///
    /// Call after writers have finished, when freezing the memtable or after
    /// recovering an immutable WAL. The WAL data stays available for recovery;
    /// only the per-WAL ring is released. See [`Wal::retire_ring`].
    pub(crate) fn retire_wal_ring(&self) -> bool {
        self.wal.as_ref().is_some_and(|wal| wal.retire_ring())
    }

    #[cfg(test)]
    pub(crate) fn has_ring(&self) -> Option<bool> {
        self.wal.as_ref().map(|wal| wal.has_ring())
    }

    /// Join the background runtime owned by a candidate parallel WAL.
    ///
    /// Call after writers have finished, when freezing the memtable or
    /// shutting down the engine. WAL data remains available for recovery;
    /// legacy WAL paths keep their existing close behavior.
    pub(crate) fn close_parallel_wal(&self) -> Result<()> {
        let wal_result = if let Some(wal) = &self.wal
            && wal.is_parallel()
        {
            wal.close()
        } else {
            Ok(())
        };
        #[cfg(target_os = "linux")]
        {
            let _ = self.take_v8_incremental_seal_state();
            let _ = self.take_v8_multi_lane_incremental_seal_states();
        }
        wal_result
    }

    #[cfg(test)]
    pub(crate) fn close_wal_for_test(&self) -> Result<()> {
        if let Some(wal) = &self.wal {
            wal.close()?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn parallel_wal_is_closed(&self) -> Option<bool> {
        self.wal.as_ref().and_then(Wal::parallel_runtime_is_closed)
    }

    #[cfg(test)]
    pub(crate) fn set_parallel_wal_file_size_limit_for_test(&self, limit: u64) -> Result<()> {
        self.wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("memtable has no WAL"))?
            .set_file_size_limit_for_test(limit)
    }

    // The WAL path is fixed at construction, including for recovered sources
    // without a live WAL. Cache negative lookups for ordinary WALs as well.
    pub(crate) fn pitr_segment_id(&self) -> Option<u64> {
        *self.pitr_segment_id.get_or_init(|| {
            let name = self.wal_path()?.file_name()?.to_str()?;
            if let Some((_, seg)) = crate::pitr::segment::parse_pitr_wal_filename(name) {
                return Some(seg);
            }
            name.strip_prefix("pitr-")?
                .strip_suffix(".wal")?
                .parse()
                .ok()
        })
    }

    pub(crate) fn wal_path(&self) -> Option<&Path> {
        self.wal_path.as_deref()
    }

    pub(crate) fn wal_logical_length(&self) -> Option<u64> {
        self.wal.as_ref().map(Wal::logical_length).or_else(|| {
            self.wal_v8_sealed_boundary
                .map(|boundary| boundary.sealed_end)
                .or_else(|| {
                    self.wal_v7_sealing_frontier.and_then(|cursor| {
                        cursor
                            .frame_offset
                            .checked_add(crate::wal::v7::codec::WAL_V7_FRAME_LEN as u64)
                    })
                })
        })
    }

    pub(crate) fn wal_max_lane_logical_length(&self) -> Option<u64> {
        self.wal
            .as_ref()
            .map(Wal::max_lane_logical_length)
            .or_else(|| self.wal_logical_length())
    }

    #[allow(dead_code)]
    pub(crate) fn wal_batch_count(&self) -> Option<u64> {
        self.wal.as_ref().map(Wal::batch_count).or_else(|| {
            self.wal_v8_sealed_boundary
                .map(|boundary| boundary.active.ticket_end)
                .or_else(|| {
                    self.wal_v7_sealing_frontier
                        .map(|cursor| cursor.frontier.ticket_end)
                })
        })
    }

    pub(crate) fn pitr_rotation_needed(&self) -> bool {
        self.wal.as_ref().is_some_and(Wal::pitr_rotation_needed)
    }

    pub(crate) fn finalize_pitr_seal(&self) -> Result<(crate::pitr::seal::V5Seal, Vec<u8>)> {
        self.wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR WAL is not configured"))?
            .finalize_pitr_seal()
    }

    pub(crate) fn configure_pitr_wal_limits(
        &self,
        max_segment_bytes: u64,
        max_unarchived_bytes: u64,
    ) -> Result<()> {
        self.wal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR WAL is not configured"))?
            .configure_pitr_limits(max_segment_bytes, max_unarchived_bytes)
    }

    fn write_wal_batch(&self, data: &[(KeySlice, &[u8])]) -> Result<Option<u64>> {
        if data.is_empty() {
            return Ok(None);
        }
        let Some(wal) = &self.wal else {
            return Ok(None);
        };
        let commit_ts = data
            .first()
            .and_then(|(k, _)| crate::key::extract_ts(k.raw_ref()))
            .unwrap_or(0);
        // All entries in a batch must share the same commit_ts (L2).
        debug_assert!(
            data.iter()
                .all(|(k, _)| { crate::key::extract_ts(k.raw_ref()).unwrap_or(0) == commit_ts }),
            "write_wal_batch: entries have mismatched commit_ts (first={commit_ts})",
        );
        #[cfg(feature = "bench")]
        let t = Instant::now();
        #[cfg(feature = "bench")]
        let ticket = crate::profile_scope!(
            "wal.put_batch",
            wal.put_key_batch_profiled(data, commit_ts, &self.write_profile.load())
        )?;
        #[cfg(not(feature = "bench"))]
        let ticket = wal.put_key_batch(data, commit_ts)?;
        self.last_ticket
            .fetch_max(ticket + 1, std::sync::atomic::Ordering::Release);
        #[cfg(feature = "bench")]
        self.write_profile.load().wal_write_ns.fetch_add(
            t.elapsed().as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );

        Ok(Some(ticket))
    }

    fn write_wal_owned_batch(&self, data: &[(Bytes, Bytes)]) -> Result<Option<u64>> {
        if data.is_empty() {
            return Ok(None);
        }
        let Some(wal) = &self.wal else {
            return Ok(None);
        };
        let commit_ts = data
            .first()
            .and_then(|(k, _)| crate::key::extract_ts(k.as_ref()))
            .unwrap_or(0);
        debug_assert!(
            data.iter()
                .all(|(k, _)| { crate::key::extract_ts(k.as_ref()).unwrap_or(0) == commit_ts }),
            "write_wal_owned_batch: entries have mismatched commit_ts (first={commit_ts})",
        );
        #[cfg(feature = "bench")]
        let t = Instant::now();
        #[cfg(feature = "bench")]
        let ticket = crate::profile_scope!(
            "wal.put_batch",
            wal.put_owned_batch_profiled(data, commit_ts, &self.write_profile.load())
        )?;
        #[cfg(not(feature = "bench"))]
        let ticket = wal.put_owned_batch(data, commit_ts)?;
        self.last_ticket
            .fetch_max(ticket + 1, std::sync::atomic::Ordering::Release);
        #[cfg(feature = "bench")]
        self.write_profile.load().wal_write_ns.fetch_add(
            t.elapsed().as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );

        Ok(Some(ticket))
    }

    pub(crate) fn publish_raw_batch(&self, data: &[(KeySlice, &[u8])]) -> Result<()> {
        struct AbortOnPanic;
        impl Drop for AbortOnPanic {
            fn drop(&mut self) {
                if std::thread::panicking() {
                    log::error!(
                        "panic during memtable publication — aborting to prevent WAL/memtable divergence"
                    );
                    std::process::abort();
                }
            }
        }
        let _abort_guard = AbortOnPanic;

        #[cfg(feature = "bench")]
        let t = Instant::now();
        #[cfg(feature = "bench")]
        let stage_profile = self.write_profile.load();
        #[cfg(feature = "bench")]
        let _probe_total =
            stage_profile.begin_stage_probe(ProducerStageProbe::MemtablePublishTotal);
        thread_local! {
            static PUBLISH_USER_KEY_BUF: std::cell::RefCell<Vec<u8>> =
                const { std::cell::RefCell::new(Vec::new()) };
        }
        PUBLISH_USER_KEY_BUF.with(|buf| {
            let mut buf = buf.borrow_mut();
            let mut approximate_size_delta = 0usize;
            #[cfg(feature = "bench")]
            let mut ttl_check_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut decode_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut bloom_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut map_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut copy_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut skipmap_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut accounting_ns = 0u64;
            crate::profile_scope!("memtable.publish_batch", {
                for (key, value) in data {
                    #[cfg(feature = "bench")]
                    let part_start = Instant::now();
                    Self::maybe_note_ttl_value(&self.has_ttl_entries, value);
                    #[cfg(feature = "bench")]
                    {
                        ttl_check_ns += part_start.elapsed().as_nanos() as u64;
                    }

                    #[cfg(feature = "bench")]
                    let part_start = Instant::now();
                    {
                        #[cfg(feature = "bench")]
                        let _probe =
                            stage_profile.begin_stage_probe(ProducerStageProbe::MemtableDecodeKey);
                        buf.clear();
                        key.decode_user_key_into(&mut buf);
                    }
                    #[cfg(feature = "bench")]
                    {
                        decode_ns += part_start.elapsed().as_nanos() as u64;
                    }

                    #[cfg(feature = "bench")]
                    let part_start = Instant::now();
                    {
                        #[cfg(feature = "bench")]
                        let _probe =
                            stage_profile.begin_stage_probe(ProducerStageProbe::MemtableBloom);
                        self.bloom.push_hash(super::table::bloom::hash_key(&buf));
                    }
                    #[cfg(feature = "bench")]
                    {
                        bloom_ns += part_start.elapsed().as_nanos() as u64;
                    }

                    #[cfg(feature = "bench")]
                    let part_start = Instant::now();
                    let (map_key, map_value) = {
                        #[cfg(feature = "bench")]
                        let _probe =
                            stage_profile.begin_stage_probe(ProducerStageProbe::MemtableCopyBytes);
                        (
                            shared_bytes_from_slice(key.raw_ref()),
                            shared_bytes_from_slice(value),
                        )
                    };
                    #[cfg(feature = "bench")]
                    {
                        copy_ns += part_start.elapsed().as_nanos() as u64;
                    }

                    #[cfg(feature = "bench")]
                    let insert_start = Instant::now();
                    {
                        #[cfg(feature = "bench")]
                        let _probe = stage_profile
                            .begin_stage_probe(ProducerStageProbe::MemtableSkiplistInsert);
                        self.map.insert(map_key, map_value);
                    }
                    #[cfg(feature = "bench")]
                    {
                        skipmap_ns += insert_start.elapsed().as_nanos() as u64;
                        map_ns += part_start.elapsed().as_nanos() as u64;
                    }

                    // approximate_size is already approximate — Relaxed ordering
                    // is sufficient and avoids unnecessary fence overhead (L3).
                    // Use raw_ref().len() for key data size (size_of_val on KeySlice

                    // returns the struct size, not the data length).
                    approximate_size_delta += key.raw_ref().len() + value.len();
                }
                #[cfg(feature = "bench")]
                let part_start = Instant::now();
                {
                    #[cfg(feature = "bench")]
                    let _probe =
                        stage_profile.begin_stage_probe(ProducerStageProbe::MemtableAccounting);
                    self.approximate_size
                        .fetch_add(approximate_size_delta, std::sync::atomic::Ordering::Relaxed);
                }
                #[cfg(feature = "bench")]
                {
                    accounting_ns += part_start.elapsed().as_nanos() as u64;
                }
            });
            #[cfg(feature = "bench")]
            stage_profile.record_memtable_publish_parts(MemtablePublishProfileParts {
                ttl_check_ns,
                decode_ns,
                bloom_ns,
                map_ns,
                copy_ns,
                skipmap_ns,
                accounting_ns,
            });
        });
        #[cfg(feature = "bench")]
        {
            let wp = self.write_profile.load();
            wp.memtable_insert_ns.fetch_add(
                t.elapsed().as_nanos() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
            wp.op_count
                .fetch_add(data.len() as u64, std::sync::atomic::Ordering::Relaxed);
        }

        Ok(())
    }

    pub(crate) fn publish_raw_batch_owned<I>(&self, entries: I) -> Result<()>
    where
        I: IntoIterator<Item = (Bytes, Bytes)>,
        I::IntoIter: ExactSizeIterator,
    {
        let entries = entries.into_iter();
        struct AbortOnPanic;
        impl Drop for AbortOnPanic {
            fn drop(&mut self) {
                if std::thread::panicking() {
                    log::error!(
                        "panic during memtable publication — aborting to prevent WAL/memtable divergence"
                    );
                    std::process::abort();
                }
            }
        }
        let _abort_guard = AbortOnPanic;

        #[cfg(feature = "bench")]
        let t = Instant::now();
        #[cfg(feature = "bench")]
        let stage_profile = self.write_profile.load();
        #[cfg(feature = "bench")]
        let _probe_total =
            stage_profile.begin_stage_probe(ProducerStageProbe::MemtablePublishTotal);
        thread_local! {
            static PUBLISH_USER_KEY_BUF: std::cell::RefCell<Vec<u8>> =
                const { std::cell::RefCell::new(Vec::new()) };
        }
        #[cfg(feature = "bench")]
        let entry_count = entries.len();
        PUBLISH_USER_KEY_BUF.with(|buf| {
            let mut buf = buf.borrow_mut();
            let mut approximate_size_delta = 0usize;
            #[cfg(feature = "bench")]
            let mut ttl_check_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut decode_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut bloom_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut map_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut copy_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut skipmap_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut accounting_ns = 0u64;
            crate::profile_scope!("memtable.publish_batch", {
                for (key, value) in entries {
                    #[cfg(feature = "bench")]
                    let part_start = Instant::now();
                    Self::maybe_note_ttl_value(&self.has_ttl_entries, &value);
                    #[cfg(feature = "bench")]
                    {
                        ttl_check_ns += part_start.elapsed().as_nanos() as u64;
                    }

                    #[cfg(feature = "bench")]
                    let part_start = Instant::now();
                    {
                        #[cfg(feature = "bench")]
                        let _probe =
                            stage_profile.begin_stage_probe(ProducerStageProbe::MemtableDecodeKey);
                        buf.clear();
                        KeySlice::from_slice(key.as_ref()).decode_user_key_into(&mut buf);
                    }
                    #[cfg(feature = "bench")]
                    {
                        decode_ns += part_start.elapsed().as_nanos() as u64;
                    }

                    #[cfg(feature = "bench")]
                    let part_start = Instant::now();
                    {
                        #[cfg(feature = "bench")]
                        let _probe =
                            stage_profile.begin_stage_probe(ProducerStageProbe::MemtableBloom);
                        self.bloom.push_hash(super::table::bloom::hash_key(&buf));
                    }
                    #[cfg(feature = "bench")]
                    {
                        bloom_ns += part_start.elapsed().as_nanos() as u64;
                    }

                    let key_len = key.len();
                    let value_len = value.len();
                    #[cfg(feature = "bench")]
                    let part_start = Instant::now();
                    let (map_key, map_value) = {
                        #[cfg(feature = "bench")]
                        let _probe =
                            stage_profile.begin_stage_probe(ProducerStageProbe::MemtableCopyBytes);
                        (key, value)
                    };
                    #[cfg(feature = "bench")]
                    let copy_elapsed_ns = part_start.elapsed().as_nanos() as u64;
                    #[cfg(feature = "bench")]
                    {
                        copy_ns += copy_elapsed_ns;
                    }

                    approximate_size_delta += key_len + value_len;

                    #[cfg(feature = "bench")]
                    let insert_start = Instant::now();
                    {
                        #[cfg(feature = "bench")]
                        let _probe = stage_profile
                            .begin_stage_probe(ProducerStageProbe::MemtableSkiplistInsert);
                        self.map.insert(map_key, map_value);
                    }
                    #[cfg(feature = "bench")]
                    {
                        let insert_elapsed_ns = insert_start.elapsed().as_nanos() as u64;
                        skipmap_ns += insert_elapsed_ns;

                        map_ns += copy_elapsed_ns + insert_elapsed_ns;
                    }
                }
                #[cfg(feature = "bench")]
                let part_start = Instant::now();
                {
                    #[cfg(feature = "bench")]
                    let _probe =
                        stage_profile.begin_stage_probe(ProducerStageProbe::MemtableAccounting);
                    self.approximate_size
                        .fetch_add(approximate_size_delta, std::sync::atomic::Ordering::Relaxed);
                }
                #[cfg(feature = "bench")]
                {
                    accounting_ns += part_start.elapsed().as_nanos() as u64;
                }
            });
            #[cfg(feature = "bench")]
            stage_profile.record_memtable_publish_parts(MemtablePublishProfileParts {
                ttl_check_ns,
                decode_ns,
                bloom_ns,
                map_ns,
                copy_ns,
                skipmap_ns,
                accounting_ns,
            });
        });
        #[cfg(feature = "bench")]
        {
            let wp = self.write_profile.load();
            wp.memtable_insert_ns.fetch_add(
                t.elapsed().as_nanos() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
            wp.op_count
                .fetch_add(entry_count as u64, std::sync::atomic::Ordering::Relaxed);
        }

        Ok(())
    }

    pub(crate) fn publish_raw_delete_batch_owned(
        &self,
        entries: Vec<(Bytes, Bytes)>,
    ) -> Result<()> {
        struct AbortOnPanic;
        impl Drop for AbortOnPanic {
            fn drop(&mut self) {
                if std::thread::panicking() {
                    log::error!(
                        "panic during memtable delete publication — aborting to prevent WAL/memtable divergence"
                    );
                    std::process::abort();
                }
            }
        }
        let _abort_guard = AbortOnPanic;

        #[cfg(feature = "bench")]
        let t = Instant::now();
        thread_local! {
            static PUBLISH_USER_KEY_BUF: std::cell::RefCell<Vec<u8>> =
                const { std::cell::RefCell::new(Vec::new()) };
        }
        #[cfg(feature = "bench")]
        let entry_count = entries.len();
        PUBLISH_USER_KEY_BUF.with(|buf| {
            let mut buf = buf.borrow_mut();
            let mut approximate_size_delta = 0usize;
            #[cfg(feature = "bench")]
            let ttl_check_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut decode_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut bloom_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut map_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut copy_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut skipmap_ns = 0u64;
            #[cfg(feature = "bench")]
            let mut accounting_ns = 0u64;
            crate::profile_scope!("memtable.publish_delete_batch", {
                for (key, _) in entries {
                    #[cfg(feature = "bench")]
                    let part_start = Instant::now();
                    buf.clear();
                    KeySlice::from_slice(key.as_ref()).decode_user_key_into(&mut buf);
                    #[cfg(feature = "bench")]
                    {
                        decode_ns += part_start.elapsed().as_nanos() as u64;
                    }

                    #[cfg(feature = "bench")]
                    let part_start = Instant::now();
                    self.bloom.push_hash(super::table::bloom::hash_key(&buf));
                    #[cfg(feature = "bench")]
                    {
                        bloom_ns += part_start.elapsed().as_nanos() as u64;
                    }

                    let key_len = key.len();
                    #[cfg(feature = "bench")]
                    let part_start = Instant::now();
                    let map_key = key;
                    let map_value = Bytes::from_static(crate::mvcc::TOMBSTONE_VALUE);
                    #[cfg(feature = "bench")]
                    let copy_elapsed_ns = part_start.elapsed().as_nanos() as u64;
                    #[cfg(feature = "bench")]
                    {
                        copy_ns += copy_elapsed_ns;
                    }

                    approximate_size_delta += key_len + crate::mvcc::TOMBSTONE_VALUE.len();

                    #[cfg(feature = "bench")]
                    let insert_start = Instant::now();
                    self.map.insert(map_key, map_value);
                    #[cfg(feature = "bench")]
                    {
                        let insert_elapsed_ns = insert_start.elapsed().as_nanos() as u64;
                        skipmap_ns += insert_elapsed_ns;

                        map_ns += copy_elapsed_ns + insert_elapsed_ns;
                    }
                }
                #[cfg(feature = "bench")]
                let part_start = Instant::now();
                self.approximate_size
                    .fetch_add(approximate_size_delta, std::sync::atomic::Ordering::Relaxed);
                #[cfg(feature = "bench")]
                {
                    accounting_ns += part_start.elapsed().as_nanos() as u64;
                }
            });
            #[cfg(feature = "bench")]
            self.write_profile
                .load()
                .record_memtable_publish_parts(MemtablePublishProfileParts {
                    ttl_check_ns,
                    decode_ns,
                    bloom_ns,
                    map_ns,
                    copy_ns,
                    skipmap_ns,
                    accounting_ns,
                });
        });
        #[cfg(feature = "bench")]
        {
            let wp = self.write_profile.load();
            wp.memtable_insert_ns.fetch_add(
                t.elapsed().as_nanos() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
            wp.op_count
                .fetch_add(entry_count as u64, std::sync::atomic::Ordering::Relaxed);
        }

        Ok(())
    }

    fn maybe_note_ttl_value(flag: &AtomicBool, value: &[u8]) {
        if value.first().is_some_and(|kind| {
            *kind == crate::vlog::KvKind::TtlInline as u8
                || *kind == crate::vlog::KvKind::TtlValuePointer as u8
        }) {
            flag.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Sync all WAL writes up to the current memtable watermark via group commit.
    ///
    /// Call this AFTER releasing any write locks (e.g., the MVCC write lock)
    /// so that concurrent writers can batch their fsyncs together.
    pub fn commit_wal(&self) -> Result<()> {
        if let Some(wal) = &self.wal {
            let watermark = self.last_ticket.load(std::sync::atomic::Ordering::Acquire);
            if watermark == 0 {
                return Ok(());
            }
            #[cfg(feature = "bench")]
            {
                let t = Instant::now();
                let write_profile = self.write_profile.load();
                crate::profile_scope!(
                    "wal.submit_and_commit",
                    wal.submit_and_commit_profiled(watermark - 1, &write_profile)
                )?;
                write_profile.wal_sync_ns.fetch_add(
                    t.elapsed().as_nanos() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
            }
            #[cfg(not(feature = "bench"))]
            {
                let t = Instant::now();
                let write_profile = self.write_profile.load();
                crate::profile_scope!(
                    "wal.submit_and_commit",
                    wal.submit_and_commit_profiled(watermark - 1, &write_profile)
                )?;
                write_profile.wal_sync_ns.fetch_add(
                    t.elapsed().as_nanos() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
            }
        }

        Ok(())
    }

    /// Sync the caller's own WAL ticket. This avoids waiting for later tickets
    /// that were enqueued by other writers after this write.
    pub(crate) fn commit_wal_ticket_with_guard(
        &self,
        ticket: Option<u64>,
        guard: Option<&crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<()> {
        let Some(ticket) = ticket else {
            return Ok(());
        };
        if let Some(wal) = &self.wal {
            let t = Instant::now();
            let write_profile = self.write_profile.load();
            crate::profile_scope!(
                "wal.submit_and_commit",
                wal.commit_ticket_with_v8_guard(ticket, guard, Some(&write_profile))
            )?;
            write_profile.wal_sync_ns.fetch_add(
                t.elapsed().as_nanos() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
        }

        Ok(())
    }

    pub fn commit_wal_ticket(&self, ticket: Option<u64>) -> Result<()> {
        let Some(ticket) = ticket else {
            return Ok(());
        };
        if let Some(wal) = &self.wal {
            #[cfg(feature = "bench")]
            {
                let t = Instant::now();
                let write_profile = self.write_profile.load();
                crate::profile_scope!(
                    "wal.submit_and_commit",
                    wal.submit_and_commit_profiled(ticket, &write_profile)
                )?;
                let finished = Instant::now();
                let wait_ns = finished
                    .saturating_duration_since(t)
                    .as_nanos()
                    .min(u64::MAX as u128) as u64;
                write_profile
                    .wal_sync_ns
                    .fetch_add(wait_ns, std::sync::atomic::Ordering::Relaxed);
                if write_profile.wal_v8_durability_cycle_trace_enabled()
                    && let Some(segment_incarnation) = wal.v8_segment_incarnation()
                {
                    write_profile.observe_wal_v8_client_resume(
                        segment_incarnation,
                        ticket,
                        t,
                        finished,
                        wait_ns,
                    );
                }
            }
            #[cfg(not(feature = "bench"))]
            {
                let t = Instant::now();
                let write_profile = self.write_profile.load();
                crate::profile_scope!(
                    "wal.submit_and_commit",
                    wal.submit_and_commit_profiled(ticket, &write_profile)
                )?;
                write_profile.wal_sync_ns.fetch_add(
                    t.elapsed().as_nanos() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
            }
        }

        Ok(())
    }

    #[cfg(feature = "bench")]
    pub(crate) fn commit_wal_ticket_with_publish_timestamp(
        &self,
        ticket: Option<u64>,
        guard: Option<&crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<Option<Instant>> {
        let Some(ticket) = ticket else {
            return Ok(None);
        };
        let Some(wal) = &self.wal else {
            return Ok(None);
        };

        let started = Instant::now();
        let profile = self.write_profile.load();
        let published_at =
            wal.submit_and_commit_profiled_with_publish_timestamp(ticket, &profile, guard)?;
        let finished = Instant::now();
        let wait_ns = finished
            .saturating_duration_since(started)
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        profile
            .wal_sync_ns
            .fetch_add(wait_ns, std::sync::atomic::Ordering::Relaxed);
        if profile.wal_v8_durability_cycle_trace_enabled()
            && let Some(segment_incarnation) = wal.v8_segment_incarnation()
        {
            profile.observe_wal_v8_client_resume(
                segment_incarnation,
                ticket,
                started,
                finished,
                wait_ns,
            );
        }

        Ok(published_at)
    }

    /// Implement this in MVCC.
    pub fn put_batch(&self, data: &[(KeySlice, &[u8])]) -> Result<()> {
        let prefixed: Vec<(KeySlice, Vec<u8>)> = data
            .iter()
            .map(|(k, v)| {
                let mut p = Vec::with_capacity(1 + v.len());
                p.push(crate::vlog::KvKind::Inline as u8);
                p.extend_from_slice(v);

                (*k, p)
            })
            .collect();
        let refs: Vec<(KeySlice, &[u8])> =
            prefixed.iter().map(|(k, v)| (*k, v.as_slice())).collect();

        self.put_raw_batch(&refs)
    }

    pub fn sync_wal(&self) -> Result<()> {
        if let Some(ref wal) = self.wal {
            wal.sync()?;
        }

        Ok(())
    }

    /// Get an iterator over a range of keys.
    pub fn scan(&self, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> MemTableIterator {
        self.scan_with_vlog(lower, upper, None)
    }

    /// Get an iterator over a range of keys, with optional vLog for ValuePointer dereferencing.
    pub fn scan_with_vlog(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
        vlog: Option<Arc<ValueLog>>,
    ) -> MemTableIterator {
        let vlog_enabled = self.vlog_enabled;
        let mut iter = MemTableIteratorBuilder {
            map: self.map.clone(),
            iter_builder: |map| map.range((map_bound(lower), map_bound(upper))),
            item_builder: |_map| None,
            vlog_enabled,
            vlog,
            resolved: OnceCell::new(),
        }
        .build();
        // next() always returns Ok(()) — positions iterator at first element or marks invalid.
        iter.next()
            .expect("next() is infallible for MemTableIterator");

        iter
    }

    /// Flush the mem-table to SSTable. Implement in scan and flush.
    /// When vlog_enabled, checks the KvKind prefix: ValuePointer and Tombstone
    /// entries are passed through via `add_raw()` to preserve the marker;
    /// Inline entries have their prefix stripped and go through `add()` for
    /// value separation.
    pub fn flush(&self, builder: &mut SsTableBuilder) -> Result<()> {
        for e in self.map.iter() {
            let key = KeySlice::from_slice(e.key().as_ref());
            let val = e.value();
            if !val.is_empty()
                && (val[0] == crate::vlog::KvKind::ValuePointer as u8
                    || val[0] == crate::vlog::KvKind::Tombstone as u8)
            {
                // ValuePointer or Tombstone — pass through as-is
                builder.add_raw(key, val)?;
            } else if !val.is_empty()
                && (val[0] == crate::vlog::KvKind::TtlInline as u8
                    || val[0] == crate::vlog::KvKind::TtlValuePointer as u8)
            {
                // TTL entry — preserve TTL metadata through flush.
                // TtlValuePointer: pass through as-is (already has vLog pointer).
                // TtlInline: if value separation is active and the user value
                // exceeds min_value_size, convert to TtlValuePointer; otherwise
                // pass through as-is.
                if val[0] == crate::vlog::KvKind::TtlValuePointer as u8 {
                    builder.add_raw(key, val)?;
                } else {
                    // TtlInline: [0x03][expire_at:8][user_value]
                    builder.add_with_ttl(key, val)?;
                }
            } else if !val.is_empty()
                && val[0] == crate::vlog::KvKind::Inline as u8
                && !builder.needs_vlog_separation(val.len() - 1)
            {
                // Inline entry without vLog separation — pass through directly
                // to avoid stripping the prefix and re-allocating a buffer.
                builder.add_raw(key, val)?;
            } else {
                // Inline entry — strip KvKind prefix, let add() handle value separation
                let raw = if !val.is_empty() {
                    &val[1..]
                } else {
                    val.as_ref()
                };
                builder.add(key, raw)?;
            }
        }

        // Write range tombstones into the SST v4 range-tombstone block.
        if !self.range_tombstones.is_empty() {
            let frags = crate::range_tombstone::fragment_range(self.range_tombstones.raw());
            builder.add_range_tombstones(frags);
        }

        Ok(())
    }

    pub fn id(&self) -> usize {
        self.id
    }

    pub fn approximate_size(&self) -> usize {
        self.approximate_size
            .load(std::sync::atomic::Ordering::Relaxed)
            + self.range_tombstones.approximate_size()
    }

    /// Access the underlying skiplist map. Intended for tests and benchmarks only.
    #[doc(hidden)]
    #[cfg(any(test, feature = "bench"))]
    pub fn raw_map(&self) -> &Arc<SkipMap<Bytes, Bytes>> {
        &self.map
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty() && self.range_tombstones.is_empty()
    }

    pub fn write_profile(&self) -> arc_swap::Guard<Arc<WriteProfile>> {
        self.write_profile.load()
    }

    /// Replace the write profile with a shared instance (e.g., from LsmStorageInner).
    /// This allows profiling to accumulate across memtable freezes.
    ///
    /// # Errors
    ///
    /// Returns an error if the profile enables V8 diagnostics that are not
    /// supported by the attached progress-ring writer.
    pub fn set_write_profile(&self, profile: Arc<WriteProfile>) -> Result<()> {
        if let Some(wal) = &self.wal {
            wal.set_write_profile(Arc::clone(&profile))?;
        }
        self.write_profile.store(profile);

        Ok(())
    }

    #[cfg(feature = "bench")]
    #[doc(hidden)]
    pub(crate) fn benchmark_adaptive_solo_state(&self) -> Option<(bool, bool)> {
        self.wal.as_ref()?.benchmark_adaptive_solo_state()
    }

    #[cfg(feature = "bench")]
    #[doc(hidden)]
    pub(crate) fn adaptive_diagnostics(&self) -> Option<serde_json::Value> {
        self.wal.as_ref()?.adaptive_diagnostics()
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_wal_sync_diagnostics_enabled(&self, enabled: bool) -> Result<()> {
        let profile = self.write_profile.load_full();

        if let Some(wal) = &self.wal {
            wal.set_wal_sync_diagnostics_enabled(&profile, enabled)
        } else {
            profile.set_wal_sync_diagnostics_enabled(enabled);
            Ok(())
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_wal_v8_durability_cycle_trace(
        &self,
        enabled: bool,
        client_sample_every: u64,
    ) -> Result<()> {
        let profile = self.write_profile.load_full();
        if let Some(wal) = &self.wal {
            wal.set_wal_v8_durability_cycle_trace_enabled(enabled)?;
        }
        profile.set_wal_v8_durability_cycle_trace(enabled, client_sample_every);
        Ok(())
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_wal_hol_diagnostics_enabled(&self, enabled: bool) -> Result<()> {
        let profile = self.write_profile.load_full();

        if let Some(wal) = &self.wal {
            wal.set_wal_hol_diagnostics_enabled(&profile, enabled)
        } else {
            profile.set_wal_hol_diagnostics_enabled(enabled);

            Ok(())
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_wal_v8_completion_timeline_sample_every(&self, every: u64) -> Result<()> {
        if every > 0
            && let Some(wal) = &self.wal
        {
            anyhow::ensure!(
                !wal.v8_progress_ring_enabled(),
                "V8 completion timeline diagnostics are not supported with the progress ring"
            );
        }

        self.write_profile
            .load_full()
            .set_wal_v8_completion_timeline_sample_every(every);
        Ok(())
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_wal_v8_durability_sample_every(&self, every: u64) -> Result<()> {
        self.write_profile
            .load_full()
            .set_wal_v8_durability_sample_every(every);
        Ok(())
    }

    /// Write a range tombstone into the memtable.
    ///
    /// Convenience wrapper around [`Self::put_range_tombstone_batch`] for a single entry.
    pub fn put_range_tombstone(
        &self,
        start: &[u8],
        end: &[u8],
        ts: u64,
        ordinal: u32,
    ) -> Result<()> {
        self.put_range_tombstone_batch(&[(start, end)], ts, ordinal)
    }

    /// Write a batch of range tombstones into the memtable.
    ///
    /// All entries share a single WAL write and sync, avoiding per-entry
    /// write amplification. The `base_ordinal` is the ordinal for the first
    /// entry; subsequent entries get `base_ordinal + i`.
    ///
    /// When WAL is enabled, the batch is durably written to the WAL before
    /// being published, satisfying the RFC Section 6.5 durability requirement.
    pub fn put_range_tombstone_batch(
        &self,
        tombstones: &[(&[u8], &[u8])],
        ts: u64,
        base_ordinal: u32,
    ) -> Result<()> {
        if tombstones.is_empty() {
            return Ok(());
        }
        // Pre-validate ordinal overflow before WAL write so that the
        // in-memory publication loop below is infallible.
        let _ = base_ordinal
            .checked_add(u32::try_from(tombstones.len()).context("ordinal overflow")?)
            .context("ordinal overflow")?;

        // Single WAL write + sync for the entire batch.
        if let Some(wal) = &self.wal {
            let ticket = wal.put_range_tombstone_batch(tombstones, ts)?;
            self.last_ticket
                .fetch_max(ticket + 1, std::sync::atomic::Ordering::Release);
            wal.submit_and_commit(ticket)?;
        }

        self.publish_range_tombstones(tombstones, ts, base_ordinal)
    }

    /// Write a batch of range tombstones into the memtable without syncing
    /// the WAL. The caller must call [`Self::commit_wal`] after releasing write
    /// locks so that concurrent writers can batch their fsyncs together.
    pub fn put_range_tombstone_batch_no_sync(
        &self,
        tombstones: &[(&[u8], &[u8])],
        ts: u64,
        base_ordinal: u32,
    ) -> Result<()> {
        if tombstones.is_empty() {
            return Ok(());
        }
        let _ = base_ordinal
            .checked_add(u32::try_from(tombstones.len()).context("ordinal overflow")?)
            .context("ordinal overflow")?;

        if let Some(wal) = &self.wal {
            let ticket = wal.put_range_tombstone_batch(tombstones, ts)?;
            self.last_ticket
                .fetch_max(ticket + 1, std::sync::atomic::Ordering::Release);
            // No sync — caller commits the WAL after releasing locks.
        }

        self.publish_range_tombstones(tombstones, ts, base_ordinal)
    }

    /// Write a batch of range tombstones to the WAL buffer only (no skiplist
    /// insert, no sync). Returns the WAL ticket assigned to this batch, if WAL
    /// is enabled. The caller must subsequently call:
    /// 1. [`Self::commit_wal_ticket`] with the returned ticket to durably sync the WAL.
    /// 2. The engine's `publish_range_tombstones` to insert into the in-memory set.
    ///
    /// This ensures tombstones are not visible to readers until the WAL sync
    /// succeeds, preventing ghost entries on fsync failure.
    pub fn put_range_tombstone_batch_wal_only(
        &self,
        tombstones: &[(&[u8], &[u8])],
        ts: u64,
        base_ordinal: u32,
    ) -> Result<Option<u64>> {
        if tombstones.is_empty() {
            return Ok(None);
        }
        let _ = base_ordinal
            .checked_add(u32::try_from(tombstones.len()).context("ordinal overflow")?)
            .context("ordinal overflow")?;

        if let Some(wal) = &self.wal {
            let ticket = wal.put_range_tombstone_batch(tombstones, ts)?;
            self.last_ticket
                .fetch_max(ticket + 1, std::sync::atomic::Ordering::Release);
            return Ok(Some(ticket));
        }

        Ok(None)
    }

    /// Insert range tombstones into the in-memory set.
    /// Abort on panic during in-memory publication. If a panic (e.g. OOM)
    /// occurs after the WAL has durably recorded the tombstone but before
    /// the memtable has published it, unwinding would leave the engine in
    /// an inconsistent state. Aborting prevents that.
    pub(crate) fn publish_range_tombstones(
        &self,
        tombstones: &[(&[u8], &[u8])],
        ts: u64,
        base_ordinal: u32,
    ) -> Result<()> {
        self.publish_range_tombstones_iter(tombstones.iter().copied(), ts, base_ordinal)
    }

    /// Insert range tombstones from an exact-size iterator without building a
    /// temporary reference vector.
    pub(crate) fn publish_range_tombstones_iter<'a>(
        &self,
        tombstones: impl ExactSizeIterator<Item = (&'a [u8], &'a [u8])>,
        ts: u64,
        base_ordinal: u32,
    ) -> Result<()> {
        let count = tombstones.len();
        anyhow::ensure!(count <= u32::MAX as usize, "too many range tombstones");
        if count > 0 {
            let last_offset = u32::try_from(count - 1).context("too many range tombstones")?;
            base_ordinal
                .checked_add(last_offset)
                .context("range tombstone ordinal overflows")?;
        }

        struct AbortOnPanic;
        impl Drop for AbortOnPanic {
            fn drop(&mut self) {
                if std::thread::panicking() {
                    log::error!(
                        "panic during range tombstone publication — aborting to prevent WAL/memtable divergence"
                    );
                    std::process::abort();
                }
            }
        }
        let _abort_guard = AbortOnPanic;

        use crate::range_tombstone::RangeTombstone;
        for (i, (start, end)) in tombstones.enumerate() {
            let ordinal = base_ordinal
                .checked_add(u32::try_from(i).expect("pre-validated"))
                .expect("pre-validated");
            self.range_tombstones.add(
                RangeTombstone {
                    start: Bytes::copy_from_slice(start),
                    end: Bytes::copy_from_slice(end),
                    ts,
                },
                ordinal,
            );
        }

        Ok(())
    }

    /// Access the range tombstone set for this memtable.
    pub fn range_tombstones(&self) -> &RangeTombstoneSet {
        &self.range_tombstones
    }

    /// Freeze the range tombstones into an immutable view with cached fragments.
    ///
    /// Called once when the memtable transitions from active to immutable.
    /// Uses `OnceLock` for interior mutability so it can be called through `&self`
    /// (the memtable may already be inside an `Arc` when frozen). Safe to call
    /// multiple times; only the first call has any effect.
    pub fn freeze_range_tombstones(&self) {
        if !self.range_tombstones.is_empty() {
            self.immutable_range_tombstones.get_or_init(|| {
                ImmutableRangeTombstoneSet::from_range_tombstone_set(&self.range_tombstones)
            });
        }
    }

    /// Access the immutable range-tombstone view (available after freeze).
    pub fn imm_range_tombstones(&self) -> Option<&ImmutableRangeTombstoneSet> {
        self.immutable_range_tombstones.get()
    }

    /// Convert a `Bound` into the key to pass to `overlaps()` as a start bound.
    /// `Included(x)` → `x`, `Excluded(x)` → `x ++ \0` (successor), `Unbounded` → `&[]`.
    fn bound_to_start(bound: Bound<&[u8]>) -> Option<Vec<u8>> {
        match bound {
            Bound::Included(x) => Some(x.to_vec()),
            Bound::Excluded(x) => {
                let mut v = x.to_vec();
                v.push(0);
                Some(v)
            }
            Bound::Unbounded => None,
        }
    }

    /// Convert a `Bound` into the key to pass to `overlaps()` as an end bound.
    /// `Included(x)` → `x ++ \0` (successor), `Excluded(x)` → `x`, `Unbounded` → `None`.
    fn bound_to_end(bound: Bound<&[u8]>) -> Option<Vec<u8>> {
        match bound {
            Bound::Included(x) => {
                let mut v = x.to_vec();
                v.push(0);
                Some(v)
            }
            Bound::Excluded(x) => Some(x.to_vec()),
            Bound::Unbounded => None,
        }
    }

    #[must_use]
    pub fn range_overlap(&self, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> bool {
        // Check point entries first.
        let point_overlap = if !self.map.is_empty() {
            let front = self.map.front().expect("map is not empty");
            let lo_raw = front.key();
            let back = self.map.back().expect("map is not empty");
            let hi_raw = back.key();
            // Decode user keys from internal keys (user_key + ts) when MVCC is
            // enabled, so comparisons with raw user key bounds are correct.
            let (lo, hi): (&[u8], &[u8]);
            let lo_decoded;
            let hi_decoded;
            if crate::key::TS_ENABLED {
                lo_decoded = crate::key::decode_user_key_cow(lo_raw);
                hi_decoded = crate::key::decode_user_key_cow(hi_raw);
                match (&lo_decoded, &hi_decoded) {
                    (Some(l), Some(h)) => {
                        lo = l.as_ref();
                        hi = h.as_ref();
                    }
                    _ => return false,
                }
            } else {
                lo = lo_raw;
                hi = hi_raw;
            }
            // Two ranges overlap iff query_start <= memtable_end && memtable_start <= query_end.

            let l_le_hi = match lower {
                Bound::Included(x) => x <= hi,
                Bound::Excluded(x) => x < hi,
                Bound::Unbounded => true,
            };
            let lo_le_u = match upper {
                Bound::Included(y) => lo <= y,
                Bound::Excluded(y) => lo < y,
                Bound::Unbounded => true,
            };
            l_le_hi && lo_le_u
        } else {
            false
        };

        if point_overlap {
            return true;
        }

        // Also check range tombstones.
        // `overlaps(l, end)` treats the range as [l, end) (half-open).
        // Use `bound_to_start`/`bound_to_end` to normalize Included/Excluded
        // bounds (adding `\0` successor for Included), then delegate.
        let start = Self::bound_to_start(lower);
        let end = Self::bound_to_end(upper);

        match (start, end) {
            (Some(ref l), Some(ref e)) => self.range_tombstones.overlaps(l, e, u64::MAX),
            (Some(ref l), None) => self
                .range_tombstones
                .raw()
                .iter()
                .any(|entry| l.as_slice() < entry.value().as_ref()),
            (None, Some(ref e)) => self.range_tombstones.overlaps(&[], e, u64::MAX),
            (None, None) => !self.range_tombstones.is_empty(),
        }
    }
}

type SkipMapRangeIter<'a> =
    crossbeam_skiplist::map::Range<'a, Bytes, (Bound<Bytes>, Bound<Bytes>), Bytes, Bytes>;
type SkipMapEntry<'a> = crossbeam_skiplist::map::Entry<'a, Bytes, Bytes>;

/// An iterator over a range of `SkipMap`. This is a self-referential structure and please refer to
/// iterator chapter for more information.
///
/// This is part of iterator.
#[self_referencing]
pub struct MemTableIterator {
    /// Stores a reference to the skipmap.
    map: Arc<SkipMap<Bytes, Bytes>>,
    /// Stores a skipmap iterator that refers to the lifetime of `MemTableIterator` itself.
    #[borrows(map)]
    #[not_covariant]
    iter: SkipMapRangeIter<'this>,
    /// Stores the current key-value pair.
    #[borrows(map)]
    #[not_covariant]
    item: Option<SkipMapEntry<'this>>,
    /// Whether values are kind-prefixed (need to strip prefix in value()).
    vlog_enabled: bool,
    /// Optional vLog for dereferencing ValuePointer entries during scans.
    vlog: Option<Arc<ValueLog>>,
    /// Cached resolved value (stripped of kind prefix, ValuePointers dereferenced).
    resolved: OnceCell<Bytes>,
}

impl StorageIterator for MemTableIterator {
    type KeyType<'a> = KeySlice<'a>;

    fn value(&self) -> &[u8] {
        self.with(|fields| {
            let item = fields.item.as_ref().unwrap();
            let val = item.value();
            if !val.is_empty() {
                if val[0] == KvKind::Inline as u8 {
                    return val.get(1..).unwrap_or(&[] as &[u8]);
                }
                if val[0] == KvKind::TtlInline as u8 {
                    return val.get(9..).unwrap_or(&[] as &[u8]);
                }
            }

            fields
                .resolved
                .get_or_init(|| Self::resolve_item_value(fields.vlog, item))
                .as_ref()
        })
    }

    fn key(&self) -> KeySlice<'_> {
        self.with(|fields| Key::from_slice(fields.item.as_ref().unwrap().key().as_ref()))
    }

    fn is_valid(&self) -> bool {
        self.with(|fields| fields.item.is_some())
    }

    fn next(&mut self) -> Result<()> {
        self.with_mut(|m| {
            *m.item = m.iter.next();
            *m.resolved = OnceCell::new();
        });

        Ok(())
    }

    fn raw_value(&self) -> &[u8] {
        self.with(|fields| fields.item.as_ref().unwrap().value().as_ref())
    }
}

impl MemTableIterator {
    /// Resolve the value for the current item: dereference ValuePointers via vLog,
    /// strip kind prefix for Inline entries.
    fn resolve_item_value(vlog: &Option<Arc<ValueLog>>, item: &SkipMapEntry<'_>) -> Bytes {
        let key = item.key();
        let val = item.value();
        if val.is_empty() {
            return Bytes::new();
        }

        // Tombstone — return as-is so callers can detect via is_tombstone_value
        if val[0] == KvKind::Tombstone as u8 {
            return Bytes::copy_from_slice(val);
        }
        // TTL Inline — strip 9-byte prefix (kind + expire_at_secs)
        if val[0] == KvKind::TtlInline as u8 {
            return if val.len() >= 9 {
                val.slice(9..)
            } else {
                Bytes::new()
            };
        }
        // TTL ValuePointer — dereference through vLog (pointer at offset 9)
        if val[0] == KvKind::TtlValuePointer as u8 {
            if val.len() < 25 {
                return Bytes::new();
            }
            let Some(vlog) = vlog else {
                return Bytes::new();
            };
            let Some(ptr) = crate::vlog::ValuePointer::try_decode(&val[9..]) else {
                return Bytes::new();
            };
            return match vlog.read(&ptr, key) {
                std::result::Result::Ok(bytes) => bytes,
                std::result::Result::Err(_) => Bytes::new(),
            };
        }
        // Not a ValuePointer — strip kind prefix (Inline or unknown)
        if val[0] != KvKind::ValuePointer as u8 {
            return val.slice(1..);
        }

        // ValuePointer — dereference through vLog
        let Some(vlog) = vlog else {
            return val.slice(1..);
        };
        let Some(ptr) = crate::vlog::ValuePointer::try_decode(&val[1..]) else {
            return Bytes::new();
        };

        // With MVCC, vLog entries are keyed by the full encoded internal key
        // (user key + ts). Pass it directly for verification.
        match vlog.read(&ptr, key) {
            std::result::Result::Ok(bytes) => bytes,
            std::result::Result::Err(_) => Bytes::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, path::Path, sync::Arc};

    use anyhow::Result;
    use bytes::Bytes;

    use super::MemTable;
    #[cfg(feature = "bench")]
    use super::WriteProfile;
    use crate::{
        mvcc::{BatchEntryKind, LsmMvccInner},
        pitr::{
            ArchiveEpochId, ChainAnchor, LIVE_WAL_V5_LIMITS, RecordedAt, SegmentId, TimelineId,
            WalBatch, WalEntry,
            manifest::{ActiveBoundary, ImmutableBoundary},
        },
        wal::WalIoMode,
        wal::v7::{
            admission::{WalV7ReservationOwner, WalV7ResourceLedger, WalV7ResourceLimits},
            codec::{
                WAL_V7_FRAME_LEN, WAL_V7_HEADER_LEN, WalV7Header, encode_generation_zero_frontier,
            },
            install::{WalV7InstalledRecovery, recover_and_install_active},
            recovery::WalV7RecoveryAuthority,
        },
        wal::v8::{
            codec::WalV8Header,
            install::{
                WalV8InstalledRecovery, create_empty_active_image,
                recover_and_install_active as recover_and_install_v8_active,
            },
        },
    };

    #[cfg(target_os = "linux")]
    use crate::wal::v7::install::recover_sealing_active_with_limits;

    #[test]
    fn pitr_segment_cache_is_per_memtable_and_preserves_filename_rules() {
        for (path, expected) in [
            ("db/pitr-00042.wal", Some(42)),
            ("db/pitr-43.wal", Some(43)),
            ("db/pitr-l00-00000000000000000007.wal", Some(7)),
            ("db/pitr-l03-00000000000000000042.wal", Some(42)),
            ("db/42.wal", None),
            ("db/pitr-42.wal.tmp", None),
            ("db/pitr-18446744073709551616.wal", None),
        ] {
            let mut table = MemTable::create(7, false);
            table.wal_path = Some(path.into());
            assert_eq!(table.pitr_segment_id(), expected);
            assert_eq!(table.pitr_segment_id.get(), Some(&expected));
            assert_eq!(table.pitr_segment_id(), expected);
        }
        assert_eq!(MemTable::create(7, false).pitr_segment_id(), None);
    }

    #[cfg(feature = "bench")]
    #[test]
    fn wal_cpu_attribution_samples_every_nth_operation_and_keeps_failures() {
        let profile = WriteProfile::default();
        profile.set_wal_cpu_attribution_sample_every(2);

        assert!(profile.begin_wal_cpu_attribution_sample(8, 1).is_none());
        let mut completed = profile
            .begin_wal_cpu_attribution_sample(8, 1)
            .expect("second operation is sampled");
        completed.mark_completed();
        drop(completed);

        assert!(profile.begin_wal_cpu_attribution_sample(7, 1).is_none());
        drop(profile.begin_wal_cpu_attribution_sample(7, 1));

        assert_eq!(profile.wal_cpu_attribution_counts(), (4, 2, 0));
        let samples = profile.wal_cpu_attribution_observations();
        assert_eq!(samples.len(), 2);
        assert_eq!(samples[0].wal_version, 8);
        assert!(samples[0].completed);
        assert_eq!(samples[1].wal_version, 7);
        assert!(!samples[1].completed);
    }

    #[cfg(feature = "bench")]
    #[test]
    fn wal_cpu_attribution_reset_discards_in_flight_warmup_samples() {
        use super::WalCpuThreadRole;

        let profile = Arc::new(WriteProfile::default());
        profile.set_wal_cpu_attribution_sample_every(1);

        let mut stale_producer = profile
            .begin_wal_cpu_attribution_sample(8, 1)
            .expect("stale producer sample");
        let mut stale_thread = profile
            .begin_wal_cpu_thread_sample(WalCpuThreadRole::V8CompletionReaper, 4)
            .expect("stale thread sample");

        // Also record a sample before reset and keep its deferred token.
        let pre_reset_token = profile
            .begin_wal_cpu_attribution_sample(8, 1)
            .expect("pre-reset deferred producer sample")
            .finish_before_await()
            .expect("pre-reset deferred token");

        profile.reset_measurements();

        stale_producer.mark_completed();
        drop(stale_producer);
        stale_thread.mark_completed();
        drop(stale_thread);
        profile.mark_wal_cpu_attribution_completed(pre_reset_token);

        assert_eq!(profile.wal_cpu_attribution_counts(), (0, 0, 0));
        assert!(profile.wal_cpu_attribution_observations().is_empty());
        assert!(profile.wal_cpu_thread_observations().is_empty());
        assert_eq!(profile.wal_cpu_thread_dropped_samples(), 0);

        // Fresh post-reset samples start cleanly at sequence 1 with no duplicates.
        let fresh_token = profile
            .begin_wal_cpu_attribution_sample(8, 1)
            .expect("fresh producer sample")
            .finish_before_await()
            .expect("fresh deferred token");
        let mut fresh_thread = profile
            .begin_wal_cpu_thread_sample(WalCpuThreadRole::V8CompletionReaper, 2)
            .expect("fresh thread sample");
        fresh_thread.mark_completed();
        drop(fresh_thread);

        // Replaying the stale token must not mark the fresh sample completed.
        profile.mark_wal_cpu_attribution_completed(pre_reset_token);
        assert!(!profile.wal_cpu_attribution_observations()[0].completed);

        profile.mark_wal_cpu_attribution_completed(fresh_token);
        assert_eq!(profile.wal_cpu_attribution_counts(), (1, 1, 0));
        let producer_samples = profile.wal_cpu_attribution_observations();
        assert_eq!(producer_samples.len(), 1);
        assert_eq!(producer_samples[0].sample_sequence, 1);
        assert!(producer_samples[0].completed);

        let thread_samples = profile.wal_cpu_thread_observations();
        assert_eq!(thread_samples.len(), 1);
        assert_eq!(thread_samples[0].sample_sequence, 1);
        assert!(thread_samples[0].completed);
    }

    #[cfg(feature = "bench")]
    #[test]
    fn producer_stage_probe_samples_only_selected_stage_and_fences_resets() {
        use super::ProducerStageProbe;

        let profile = WriteProfile::default();
        assert!(profile.producer_stage_probe_snapshot().is_none());

        profile.set_producer_stage_probe(Some(ProducerStageProbe::FrameLogicalEncode), 2);
        assert!(
            profile
                .begin_stage_probe(ProducerStageProbe::FrameIoPublish)
                .is_none()
        );
        assert!(
            profile
                .begin_stage_probe(ProducerStageProbe::FrameLogicalEncode)
                .is_none()
        );
        let stale = profile
            .begin_stage_probe_async(ProducerStageProbe::FrameLogicalEncode)
            .expect("second selected event returns token");
        profile.reset_measurements();
        profile.finish_stage_probe_async(stale);

        let after_reset = profile
            .producer_stage_probe_snapshot()
            .expect("stage probe stays armed across reset_measurements");
        assert_eq!(after_reset.stage, "frame_logical_encode");
        assert_eq!(after_reset.operations_seen, 0);
        assert_eq!(after_reset.selected_samples, 0);
        assert!(after_reset.samples_ns.is_empty());

        assert!(
            profile
                .begin_stage_probe(ProducerStageProbe::FrameLogicalEncode)
                .is_none()
        );
        drop(
            profile
                .begin_stage_probe(ProducerStageProbe::FrameLogicalEncode)
                .expect("second post-reset event is sampled"),
        );
        let snap = profile
            .producer_stage_probe_snapshot()
            .expect("stage probe snapshot");
        assert_eq!(snap.operations_seen, 2);
        assert_eq!(snap.selected_samples, 1);
        assert_eq!(snap.dropped_samples, 0);
        assert_eq!(snap.samples_ns.len(), 1);

        for name in ProducerStageProbe::ALL_NAMES {
            let parsed = ProducerStageProbe::parse(name).expect("valid stage name");
            assert_eq!(parsed.as_str(), *name);
            assert_eq!(ProducerStageProbe::from_u8(parsed.as_u8()), Some(parsed));
        }
        assert!(ProducerStageProbe::parse("unknown_stage").is_none());
        profile.reset();
        assert!(profile.producer_stage_probe_snapshot().is_none());
    }

    #[cfg(feature = "bench")]
    #[test]
    fn producer_stage_probe_stage_switch_discards_inflight_samples_from_previous_stage() {
        use super::ProducerStageProbe;

        let profile = WriteProfile::default();
        profile.set_producer_stage_probe(Some(ProducerStageProbe::FrameLogicalEncode), 1);

        let stale_guard = profile
            .begin_stage_probe(ProducerStageProbe::FrameLogicalEncode)
            .expect("frame_logical_encode guard selected");
        let stale_async = profile
            .begin_stage_probe_async(ProducerStageProbe::FrameLogicalEncode)
            .expect("frame_logical_encode async token selected");

        profile.set_producer_stage_probe(Some(ProducerStageProbe::MemtableSkiplistInsert), 1);

        drop(stale_guard);
        profile.finish_stage_probe_async(stale_async);

        let after_switch = profile
            .producer_stage_probe_snapshot()
            .expect("switched stage probe snapshot");
        assert_eq!(after_switch.stage, "memtable_skiplist_insert");
        assert_eq!(after_switch.operations_seen, 0);
        assert_eq!(after_switch.selected_samples, 0);
        assert_eq!(after_switch.dropped_samples, 0);
        assert!(after_switch.samples_ns.is_empty());

        drop(
            profile
                .begin_stage_probe(ProducerStageProbe::MemtableSkiplistInsert)
                .expect("memtable_skiplist_insert guard selected"),
        );

        let after_sample = profile
            .producer_stage_probe_snapshot()
            .expect("post-sample stage probe snapshot");
        assert_eq!(after_sample.stage, "memtable_skiplist_insert");
        assert_eq!(after_sample.operations_seen, 1);
        assert_eq!(after_sample.selected_samples, 1);
        assert_eq!(after_sample.samples_ns.len(), 1);
    }

    #[cfg(feature = "bench")]
    #[test]
    fn admission_substage_scope_restores_on_finish_early_drop_and_nesting() {
        use super::{AdmissionSubstage, AdmissionSubstageScope, AdmissionSubstageTimer};

        assert!(super::ADMISSION_SUBSTAGE_ATTRIBUTION.with(|cell| cell.get().is_none()));

        // Normal finish restores None.
        let scope = AdmissionSubstageScope::enter();
        let t = AdmissionSubstageTimer::start(AdmissionSubstage::ReserveResources);
        t.finish();
        let _ = scope.finish();
        assert!(super::ADMISSION_SUBSTAGE_ATTRIBUTION.with(|cell| cell.get().is_none()));

        // Early drop without finish restores None.
        {
            let _early = AdmissionSubstageScope::enter();
            assert!(super::ADMISSION_SUBSTAGE_ATTRIBUTION.with(|cell| cell.get().is_some()));
        }
        assert!(super::ADMISSION_SUBSTAGE_ATTRIBUTION.with(|cell| cell.get().is_none()));

        // Nested scopes: both inner finish() and inner early drop preserve outer state.
        let outer = AdmissionSubstageScope::enter();
        super::ADMISSION_SUBSTAGE_ATTRIBUTION.with(|cell| {
            let mut stats = cell.get().expect("outer scope active");
            stats.reserve_resources_wall_ns = 123;
            cell.set(Some(stats));
        });

        let inner = AdmissionSubstageScope::enter();
        super::ADMISSION_SUBSTAGE_ATTRIBUTION.with(|cell| {
            let mut stats = cell.get().expect("inner scope active");
            stats.data_buffer_acquire_wall_ns = 456;
            cell.set(Some(stats));
        });
        let inner_stats = inner.finish();
        assert_eq!(inner_stats.data_buffer_acquire_wall_ns, 456);
        assert_eq!(inner_stats.reserve_resources_wall_ns, 0);

        {
            let _inner_early = AdmissionSubstageScope::enter();
            assert_eq!(
                super::ADMISSION_SUBSTAGE_ATTRIBUTION.with(|cell| cell
                    .get()
                    .expect("inner early active")
                    .reserve_resources_wall_ns),
                0
            );
        }

        let outer_stats = outer.finish();
        assert_eq!(outer_stats.reserve_resources_wall_ns, 123);
        assert_eq!(outer_stats.data_buffer_acquire_wall_ns, 0);
        assert!(super::ADMISSION_SUBSTAGE_ATTRIBUTION.with(|cell| cell.get().is_none()));
    }

    #[cfg(feature = "bench")]
    #[test]
    fn rfc039_m1a0_sequencer_attribution_counters_snapshot_and_delta() {
        let profile = super::WriteProfile::default();
        profile.record_wal_v8_point_buf_prealloc_hit();
        profile.record_wal_v8_point_buf_prealloc_permit_exhausted();
        profile.record_wal_v8_point_buf_prealloc_ineligible();
        profile.record_wal_v8_in_lock_data_buf_alloc(false);
        profile.record_wal_v8_in_lock_data_buf_alloc(true);
        profile.record_wal_v8_extent_policy_fast_path_hit();
        profile.record_wal_v8_extent_policy_slow_path(true);
        profile.record_wal_v8_extent_policy_slow_path(false);
        let before = profile.snapshot();

        profile.record_wal_v8_point_buf_prealloc_hit();
        profile.record_wal_v8_point_buf_prealloc_permit_exhausted();
        profile.record_wal_v8_point_buf_prealloc_permit_exhausted();
        profile.record_wal_v8_in_lock_data_buf_alloc(false);
        profile.record_wal_v8_in_lock_data_buf_alloc(true);
        profile.record_wal_v8_in_lock_data_buf_alloc(true);
        profile.record_wal_v8_extent_policy_fast_path_hit();
        profile.record_wal_v8_extent_policy_fast_path_hit();
        profile.record_wal_v8_extent_policy_slow_path(false);
        let delta = profile.snapshot().saturating_sub(before);

        assert_eq!(delta.wal_v8_point_buf_prealloc_hit_count, 1);
        assert_eq!(delta.wal_v8_point_buf_prealloc_permit_exhausted_count, 2);
        assert_eq!(delta.wal_v8_point_buf_prealloc_ineligible_count, 0);
        assert_eq!(delta.wal_v8_in_lock_data_buf_alloc_count, 1);
        assert_eq!(delta.wal_v8_in_lock_data_buf_prealloc_used_count, 2);
        assert_eq!(delta.wal_v8_extent_policy_fast_path_hit_count, 2);
        assert_eq!(delta.wal_v8_extent_policy_slow_path_lookahead_count, 0);
        assert_eq!(delta.wal_v8_extent_policy_slow_path_fallocate_only_count, 1);

        profile.reset();
        let after_reset = profile.snapshot();
        assert_eq!(after_reset.wal_v8_point_buf_prealloc_hit_count, 0);
        assert_eq!(
            after_reset.wal_v8_point_buf_prealloc_permit_exhausted_count,
            0
        );
        assert_eq!(after_reset.wal_v8_point_buf_prealloc_ineligible_count, 0);
        assert_eq!(after_reset.wal_v8_in_lock_data_buf_alloc_count, 0);
        assert_eq!(after_reset.wal_v8_in_lock_data_buf_prealloc_used_count, 0);
        assert_eq!(after_reset.wal_v8_extent_policy_fast_path_hit_count, 0);
        assert_eq!(
            after_reset.wal_v8_extent_policy_slow_path_lookahead_count,
            0
        );
        assert_eq!(
            after_reset.wal_v8_extent_policy_slow_path_fallocate_only_count,
            0
        );
    }

    #[cfg(target_os = "linux")]
    use crate::wal::v7::admission::{WalV7ResourceCharge, WalV7RetainedResources};

    const TEST_V7_MAX_FILE_SIZE: u64 = 1 << 30;
    const TEST_V8_MAX_IMAGE_LEN: u64 = 1 << 30;

    #[cfg(feature = "bench")]
    #[test]
    fn v8_durability_sampling_tracks_completed_advances() {
        let profile = super::WriteProfile::default();
        profile.set_wal_v8_durability_sample_every(2);

        assert_eq!(profile.record_wal_v8_durability_driver_attempt(), Some(1));
        profile.record_wal_v8_durability_empty_driver_attempt();
        assert_eq!(profile.record_wal_v8_durability_driver_attempt(), Some(2));
        profile.record_wal_v8_durability_empty_driver_attempt();

        // Empty driver attempts do not consume the next completed-advance sample.
        assert_eq!(
            profile.next_wal_v8_durability_advance_sample_candidate(),
            None
        );
        assert_eq!(profile.complete_wal_v8_durability_advance(), 1);
        assert_eq!(
            profile.next_wal_v8_durability_advance_sample_candidate(),
            Some(2)
        );

        profile.record_wal_v8_durability_advance_attempt();
        assert_eq!(profile.complete_wal_v8_durability_advance(), 2);
        assert_eq!(
            profile.next_wal_v8_durability_advance_sample_candidate(),
            None
        );

        let counts = profile.wal_v8_durability_diagnostic_counts();
        assert_eq!(counts.driver_attempts, 2);
        assert_eq!(counts.empty_driver_attempts, 2);
        assert_eq!(counts.advance_attempts, 1);
        assert_eq!(counts.completed_advances, 2);
        assert_eq!(counts.sampled_advances, 0);
        assert_eq!(counts.dropped_samples, 0);
    }

    #[cfg(feature = "bench")]
    #[test]
    fn commit_order_trace_is_bounded_and_associates_durable_tickets() {
        let profile = super::WriteProfile::default();
        profile.configure_commit_order_trace(2);

        profile.record_commit_order_timestamp_reserved(10);
        profile.record_commit_order_timestamp_reserved(11);
        profile.record_commit_order_timestamp_reserved(12);

        profile.record_commit_order_ticket_admitted(10, 4);
        profile.record_commit_order_ticket_admitted(11, 5);
        profile.record_commit_order_frontier_published(4, 5);
        profile.record_commit_order_wal_return(10, 4);
        profile.record_commit_order_memtable_publish_complete(10);
        profile.record_commit_order_mvcc_publication_entry(10);
        profile.record_commit_order_mvcc_publication_complete(10);
        profile.record_commit_order_put_return(10);

        let snapshot = profile.commit_order_trace_snapshot();
        assert_eq!(snapshot.limit, 2);
        assert_eq!(snapshot.selected_records, 2);
        assert_eq!(snapshot.dropped_records, 0);
        assert_eq!(snapshot.dropped_frontier_events, 0);
        assert_eq!(snapshot.incomplete_records, 1);
        assert_eq!(snapshot.records.len(), 2);

        let complete = &snapshot.records[0];
        assert_eq!(complete.commit_ts, 10);
        assert_eq!(complete.wal_ticket, Some(4));
        assert_eq!(complete.frontier_ticket_end, Some(5));
        let reserved = complete.timestamp_reserved.unwrap();
        let admitted = complete.wal_ticket_admitted.unwrap();
        let durable = complete.durable_frontier_published.unwrap();
        let wal_return = complete.wal_return.unwrap();
        let memtable = complete.memtable_publish_complete.unwrap();
        let mvcc_entry = complete.mvcc_publication_entry.unwrap();
        let mvcc_complete = complete.mvcc_publication_complete.unwrap();
        assert!(reserved.sequence < admitted.sequence);
        assert!(admitted.sequence < durable.sequence);
        assert!(durable.sequence < wal_return.sequence);
        assert!(wal_return.sequence < memtable.sequence);
        assert!(memtable.sequence < mvcc_entry.sequence);
        assert!(mvcc_entry.sequence < mvcc_complete.sequence);
        assert!(mvcc_complete.sequence < complete.put_return.unwrap().sequence);
        assert_eq!(snapshot.records[1].commit_ts, 11);
        assert!(snapshot.records[1].wal_ticket_admitted.is_some());
        assert!(snapshot.records[1].durable_frontier_published.is_none());
    }

    #[cfg(feature = "bench")]
    #[test]
    fn commit_order_trace_links_frontier_published_before_admission_is_recorded() {
        let profile = super::WriteProfile::default();
        profile.configure_commit_order_trace(1);

        profile.record_commit_order_timestamp_reserved(10);
        profile.record_commit_order_frontier_published(4, 5);
        profile.record_commit_order_ticket_admitted(10, 4);
        profile.record_commit_order_wal_return(10, 4);
        profile.record_commit_order_memtable_publish_complete(10);
        profile.record_commit_order_mvcc_publication_entry(10);
        profile.record_commit_order_mvcc_publication_complete(10);
        profile.record_commit_order_put_return(10);

        let snapshot = profile.commit_order_trace_snapshot();
        assert_eq!(snapshot.dropped_frontier_events, 0);
        assert_eq!(snapshot.incomplete_records, 0);
        let record = &snapshot.records[0];
        assert_eq!(record.frontier_ticket_end, Some(5));
        assert!(
            record.durable_frontier_published.unwrap().sequence
                < record.wal_ticket_admitted.unwrap().sequence
        );
    }

    #[cfg(target_os = "linux")]
    fn install_empty_v8(path: &Path) -> Result<(WalV8Header, ActiveBoundary)> {
        let header = WalV8Header {
            timeline_id: TimelineId([21; 16]),
            archive_epoch_id: ArchiveEpochId([22; 16]),
            segment_id: SegmentId(8),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([22; 16]),
            },
            incarnation: [23; 16],
            flags: 0,
            lane_id: 0,
            lane_count: 0,
        };
        let boundary = create_empty_active_image(path, header)?;

        Ok((header, boundary))
    }

    #[cfg(target_os = "linux")]
    fn recover_v8(
        path: &Path,
        header: WalV8Header,
        anchors: &[ActiveBoundary],
    ) -> Result<WalV8InstalledRecovery> {
        recover_and_install_v8_active(
            path,
            anchors,
            header.predecessor,
            LIVE_WAL_V5_LIMITS,
            TEST_V8_MAX_IMAGE_LEN,
        )
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_parallel_buffered_worker_fallback_preserves_durable_recovery() -> Result<()> {
        let test_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../target/wal-v8-tests");
        fs::create_dir_all(&test_root)?;
        let directory = tempfile::tempdir_in(&test_root)?;
        let path = directory.path().join("active.wal");
        let (header, anchor) = install_empty_v8(&path)?;
        let installed = recover_v8(&path, header, &[anchor])?;
        let file = fs::OpenOptions::new().read(true).write(true).open(&path)?;

        #[cfg(feature = "bench")]
        {
            use std::os::unix::fs::OpenOptionsExt;

            let buffered_metadata = crate::wal::WalIoHandleMetadata::from_file(&file)?;
            assert_eq!(buffered_metadata.o_direct, Some(false));

            match fs::OpenOptions::new()
                .read(true)
                .write(true)
                .custom_flags(libc::O_DIRECT)
                .open(&path)
            {
                Ok(direct_file) => {
                    let direct_metadata = crate::wal::WalIoHandleMetadata::from_file(&direct_file)?;
                    assert_eq!(direct_metadata.o_direct, Some(true));
                }
                Err(error)
                    if matches!(
                        error.raw_os_error(),
                        Some(libc::EINVAL | libc::EOPNOTSUPP | libc::ENOSYS)
                    ) => {}
                Err(error) => return Err(error.into()),
            }
        }

        for errno in [libc::EINVAL, libc::EOPNOTSUPP, libc::ENOSYS] {
            let worker = super::open_v8_worker_file(&path, &file, &installed, |_| {
                Err(std::io::Error::from_raw_os_error(errno))
            })?;
            drop(worker);
        }
        let denied = super::open_v8_worker_file(&path, &file, &installed, |_| {
            Err(std::io::Error::from_raw_os_error(libc::EACCES))
        })
        .expect_err("permission errors must not use the buffered fallback");
        assert_eq!(
            denied
                .downcast_ref::<std::io::Error>()
                .unwrap()
                .raw_os_error(),
            Some(libc::EACCES)
        );
        let foreign_path = directory.path().join("foreign.wal");
        fs::copy(&path, &foreign_path)?;
        let foreign = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&foreign_path)?;
        let wrong_inode = super::open_v8_worker_file(&path, &foreign, &installed, |_| {
            Err(std::io::Error::from_raw_os_error(libc::EINVAL))
        })
        .expect_err("a buffered fallback must belong to the installed image");
        assert!(wrong_inode.to_string().contains("installed Active inode"));
        drop(foreign);

        let worker = super::open_v8_worker_file(&path, &file, &installed, |_| {
            Err(std::io::Error::from_raw_os_error(libc::EINVAL))
        })?;
        let leader = crate::wal::v8::leader::WalV8LeaderWriter::new(
            file.try_clone()?,
            file.try_clone()?,
            &installed,
            TEST_V8_MAX_IMAGE_LEN,
        )?;
        let writer = leader.into_parallel_with_worker_file(worker)?;
        #[cfg(feature = "bench")]
        {
            let diagnostics = writer.io_diagnostics();
            assert_eq!(diagnostics.data.o_direct, Some(false));
            assert_eq!(diagnostics.frontier.o_direct, Some(false));
            assert_eq!(diagnostics.sync.o_direct, Some(false));
            assert_eq!(diagnostics.data.device, diagnostics.frontier.device);
            assert_eq!(diagnostics.data.inode, diagnostics.frontier.inode);
            assert_eq!(diagnostics.data.inode, installed.installed_ino);
        }
        let batch = WalBatch {
            commit_ts: 1,
            recorded_at: RecordedAt { secs: 1, nanos: 0 },
            entries: vec![WalEntry::Put {
                key: b"key".to_vec(),
                value: b"buffered worker".to_vec(),
            }],
        };
        let prepared = writer.preflight_batch(&batch, LIVE_WAL_V5_LIMITS)?;
        let (commit, _) = writer.append_prepared_batch(prepared, 1, batch.recorded_at)?;
        assert_eq!(commit.frontier.ticket_end, 1);
        drop(writer);
        drop(file);

        let recovered = recover_v8(&path, header, &[anchor])?;
        let mut batches = Vec::new();
        crate::wal::v8::install::replay_installed_active_batches(
            &path,
            &recovered,
            LIVE_WAL_V5_LIMITS,
            |replayed| {
                batches.push(replayed.clone());

                Ok(())
            },
        )?;
        assert_eq!(batches, vec![batch]);

        Ok(())
    }

    fn recover_v7(path: &Path, anchor: ActiveBoundary) -> Result<WalV7InstalledRecovery> {
        Ok(recover_and_install_active(
            path,
            WalV7RecoveryAuthority::Active {
                predecessor: ChainAnchor::Genesis {
                    archive_epoch_id: ArchiveEpochId(anchor.archive_epoch_id),
                },
                durable_anchors: vec![anchor],
            },
        )?
        .installed)
    }

    fn install_empty_v7(path: &Path) -> Result<WalV7InstalledRecovery> {
        let header = WalV7Header {
            timeline_id: TimelineId([1; 16]),
            archive_epoch_id: ArchiveEpochId([2; 16]),
            segment_id: SegmentId(7),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([2; 16]),
            },
            incarnation: [3; 16],
        };
        let mut image = header.encode()?.to_vec();
        image.extend_from_slice(&encode_generation_zero_frontier(header.digest()?)?);
        fs::write(path, image)?;

        recover_v7(
            path,
            ActiveBoundary {
                timeline_id: header.timeline_id.0,
                archive_epoch_id: header.archive_epoch_id.0,
                segment_id: header.segment_id.0,
                incarnation: header.incarnation,
                wal_format: crate::pitr::manifest::PitrWalFormat::V7,
                ticket_end: 0,
                durable_end: WAL_V7_HEADER_LEN as u64,
                last_commit_ts: 0,
                prefix_digest: header.digest()?,
                wal_header_flags: 0,
                lane_id: 0,
                lane_count: 0,
            },
        )
    }

    #[cfg(target_os = "linux")]
    fn successor_header(
        segment_id: u64,
        incarnation: u8,
        archive_epoch_id: ArchiveEpochId,
    ) -> WalV7Header {
        WalV7Header {
            timeline_id: TimelineId([11; 16]),
            archive_epoch_id,
            segment_id: SegmentId(segment_id),
            predecessor: ChainAnchor::Genesis { archive_epoch_id },
            incarnation: [incarnation; 16],
        }
    }

    fn attach_v7(
        path: &Path,
        installed: WalV7InstalledRecovery,
        max_file_size: u64,
    ) -> Result<(MemTable, u64)> {
        attach_v7_with_mode(path, installed, max_file_size, WalIoMode::Leader)
    }

    fn attach_v7_with_mode(
        path: &Path,
        installed: WalV7InstalledRecovery,
        max_file_size: u64,
        io_mode: WalIoMode,
    ) -> Result<(MemTable, u64)> {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: u64::MAX,
            max_source_spool_bytes: u64::MAX,
            max_recovery_workspace_bytes: u64::MAX,
            max_buffer_memory_bytes: u64::MAX,
            max_seal_index_bytes: u64::MAX,
        })?;
        let owner = Arc::new(WalV7ReservationOwner::new(ledger, &installed)?);

        MemTable::recover_from_v7_active(7, false, path, installed, max_file_size, owner, io_mode)
    }

    #[cfg(all(target_os = "linux", feature = "chaos-testing"))]
    #[test]
    fn failpoint_v7_producer_framing_releases_mvcc_and_seal_index_for_other_writers() -> Result<()>
    {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("parallel-producer-frames.wal");
        let installed = install_empty_v7(&path)?;
        let anchor = installed.active_boundary;
        let (memtable, max_ts) =
            attach_v7_with_mode(&path, installed, TEST_V7_MAX_FILE_SIZE, WalIoMode::Parallel)?;
        let mvcc = LsmMvccInner::new(max_ts);
        let first_entries = [(
            Bytes::from_static(b"first"),
            Bytes::from(vec![0x41; 60 * 1024]),
            BatchEntryKind::PutRaw,
        )];
        let second_entries = [(
            Bytes::from_static(b"second"),
            Bytes::from(vec![0x42; 60 * 1024]),
            BatchEntryKind::PutRaw,
        )];
        let gate = crate::chaos::failpoint::arm_parallel_wal_producer_frame_gate();
        std::thread::scope(|scope| -> Result<()> {
            // The scope owns the release guard so failed assertions cannot
            // join a writer while leaving its framing gate armed.
            let gate = gate;
            let first = scope.spawn(|| {
                mvcc.write_batch_wal_only(&first_entries, &memtable, false)
                    .map(|(ts, _, ticket)| (ts, ticket))
            });
            assert!(gate.wait_until_entered(std::time::Duration::from_secs(5)));
            let second = scope.spawn(|| {
                mvcc.write_batch_wal_only(&second_entries, &memtable, false)
                    .map(|(ts, _, ticket)| (ts, ticket))
            });
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while !second.is_finished() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "another producer is blocked by the first framer"
                );
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            let second = second.join().expect("second producer panicked")?;
            assert_eq!(second, (2, Some(1)));
            assert!(!first.is_finished());
            assert_eq!(memtable.wal_v7_seal_index().unwrap().len(), 2);
            assert!(
                memtable.v7_frontier_cursor().is_err(),
                "a fully reconciled cursor is unavailable while a producer is pending"
            );
            assert_eq!(mvcc.latest_commit_ts(), 0);
            gate.release();
            let first = first.join().expect("first producer panicked")?;
            assert_eq!(first, (1, Some(0)));
            memtable.commit_wal_ticket(second.1)?;

            Ok(())
        })?;
        memtable.wal.as_ref().unwrap().close()?;
        drop(memtable);
        let recovered = recover_v7(&path, anchor)?;
        assert_eq!(recovered.batches.len(), 2);
        assert_eq!(recovered.batches[0].commit_ts, 1);
        assert_eq!(recovered.batches[1].commit_ts, 2);

        Ok(())
    }

    #[cfg(all(target_os = "linux", feature = "chaos-testing"))]
    #[test]
    fn failpoint_v7_small_admission_keeps_the_mvcc_guard_until_return() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("small-admission-guard.wal");
        let installed = install_empty_v7(&path)?;
        let anchor = installed.active_boundary;
        let (memtable, max_ts) =
            attach_v7_with_mode(&path, installed, TEST_V7_MAX_FILE_SIZE, WalIoMode::Parallel)?;
        let mvcc = LsmMvccInner::new(max_ts);
        let first_entries = [(
            Bytes::from_static(b"first"),
            Bytes::from_static(b"small"),
            BatchEntryKind::PutRaw,
        )];
        let second_entries = [(
            Bytes::from_static(b"second"),
            Bytes::from_static(b"small"),
            BatchEntryKind::PutRaw,
        )];
        let gate = crate::chaos::failpoint::arm_parallel_wal_small_admission_gate();
        std::thread::scope(|scope| -> Result<()> {
            let gate = gate;
            let first = scope.spawn(|| {
                mvcc.write_batch_wal_only(&first_entries, &memtable, false)
                    .map(|(ts, _, ticket)| (ts, ticket))
            });
            assert!(gate.wait_until_entered(std::time::Duration::from_secs(5)));
            assert!(
                mvcc.write_lock.try_lock().is_none(),
                "a small v7 write must retain the sequencer after admission"
            );
            let second = scope.spawn(|| {
                mvcc.write_batch_wal_only(&second_entries, &memtable, false)
                    .map(|(ts, _, ticket)| (ts, ticket))
            });
            assert_eq!(memtable.wal_v7_seal_index().unwrap().len(), 1);
            gate.release();
            let first = first.join().expect("first producer panicked")?;
            let second = second.join().expect("second producer panicked")?;
            assert_eq!(first, (1, Some(0)));
            assert_eq!(second, (2, Some(1)));
            memtable.commit_wal_ticket(second.1)?;

            Ok(())
        })?;
        memtable.wal.as_ref().unwrap().close()?;
        drop(memtable);
        let recovered = recover_v7(&path, anchor)?;
        assert_eq!(recovered.batches.len(), 2);
        assert_eq!(recovered.batches[0].commit_ts, 1);
        assert_eq!(recovered.batches[1].commit_ts, 2);

        Ok(())
    }

    #[test]
    fn v7_parallel_active_attach_opens_admission_without_changing_the_idle_image() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("active.wal");
        let installed = install_empty_v7(&path)?;
        let original_image = fs::read(&path)?;

        let (memtable, _) =
            attach_v7_with_mode(&path, installed, TEST_V7_MAX_FILE_SIZE, WalIoMode::Parallel)?;
        let wal = memtable.wal.as_ref().expect("recovered memtable has a WAL");
        assert!(wal.is_parallel());
        assert_eq!(wal.io_mode(), WalIoMode::Parallel);
        assert!(wal.parallel_runtime_admission_is_open());
        assert_eq!(wal.assigned_ticket_count(), 0);
        assert_eq!(fs::metadata(&path)?.len(), 2 * WAL_V7_FRAME_LEN as u64);

        wal.sync()?;
        wal.close()?;
        assert_eq!(fs::metadata(&path)?.len(), 2 * WAL_V7_FRAME_LEN as u64);
        assert_eq!(fs::read(&path)?, original_image);

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v7_sealing_source_keeps_the_frozen_image_without_starting_a_wal_runtime() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("sealing-source.wal");
        let active = install_empty_v7(&path)?;
        let predecessor = ChainAnchor::Genesis {
            archive_epoch_id: ArchiveEpochId(active.active_boundary.archive_epoch_id),
        };
        let immutable_boundary = ImmutableBoundary {
            active: active.active_boundary,
            sealed_end: active.image_len,
            terminal_frontier_digest: active.frontier_digest,
            wal_digest: active.image_digest(),
        };
        let expected_image = fs::read(&path)?;

        let sealing = recover_sealing_active_with_limits(
            &path,
            predecessor,
            immutable_boundary,
            TEST_V7_MAX_FILE_SIZE,
            u64::MAX,
        )?;
        assert_eq!(sealing.installed.image_len, immutable_boundary.sealed_end);
        assert_eq!(fs::read(&path)?, expected_image);

        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: u64::MAX,
            max_source_spool_bytes: u64::MAX,
            max_recovery_workspace_bytes: u64::MAX,
            max_buffer_memory_bytes: u64::MAX,
            max_seal_index_bytes: u64::MAX,
        })?;
        let owner = Arc::new(WalV7ReservationOwner::new(ledger, &sealing.installed)?);
        let (memtable, _) = MemTable::recover_from_v7_sealing_source(
            7,
            false,
            &path,
            sealing.installed,
            Arc::clone(&owner),
        )?;

        assert!(
            memtable.wal.is_none(),
            "a frozen Sealing source has no WAL runtime"
        );
        let retained_owner = memtable
            .wal_v7_reservation_owner()
            .expect("the frozen Sealing source retains its resource owner");
        assert!(Arc::ptr_eq(&retained_owner, &owner));
        assert_eq!(memtable.wal_path.as_deref(), Some(path.as_path()));
        assert_eq!(fs::metadata(&path)?.len(), immutable_boundary.sealed_end);
        assert_eq!(fs::read(&path)?, expected_image);

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v7_successor_attach_retry_preserves_reservation_and_incarnation() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("successor.wal");
        let segment_id = 8;
        let archive_epoch_id = ArchiveEpochId([12; 16]);
        let header = successor_header(segment_id, 13, archive_epoch_id);
        let image_len = (WAL_V7_HEADER_LEN + WAL_V7_FRAME_LEN) as u64;
        let spool_extent =
            crate::pitr::segment::filesystem_allocation_reservation(directory.path(), image_len)?;
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: u64::MAX,
            max_source_spool_bytes: u64::MAX,
            max_recovery_workspace_bytes: u64::MAX,
            max_buffer_memory_bytes: u64::MAX,
            max_seal_index_bytes: u64::MAX,
        })?;
        let retained = WalV7RetainedResources::new(ledger.clone());
        let reservation = retained.reserve_successor(segment_id, spool_extent)?;
        retained.retain_pending_successor(segment_id, reservation)?;

        // The invalid cap is checked by runtime construction, after the
        // canonical empty image has been durably installed.
        let failed = MemTable::create_with_wal_v7_active(
            8,
            false,
            &path,
            header,
            crate::wal::MAX_WAL_FILE_SIZE + WAL_V7_FRAME_LEN as u64,
            Arc::clone(&retained),
            WalIoMode::Leader,
        );
        assert!(failed.is_err());
        assert!(path.exists());
        assert_eq!(fs::metadata(&path)?.len(), image_len);
        assert!(retained.has_pending_successor(segment_id));
        assert!(!retained.has_segment_reservation(segment_id));
        assert_eq!(
            ledger.snapshot().source_spool_bytes,
            spool_extent * 2,
            "failed attachment must retain both installed-image and staging extents"
        );

        // A retry may request a fresh incarnation, but it must adopt the
        // installed image's original incarnation after validating its logical
        // identity and complete canonical bytes.
        let mut retry_header = header;
        retry_header.incarnation = [14; 16];
        let memtable = MemTable::create_with_wal_v7_active(
            8,
            false,
            &path,
            retry_header,
            TEST_V7_MAX_FILE_SIZE,
            Arc::clone(&retained),
            WalIoMode::Leader,
        )?;
        let installed_header = WalV7Header::decode(&fs::read(&path)?[..WAL_V7_HEADER_LEN])?;
        assert_eq!(installed_header.incarnation, header.incarnation);
        assert!(!retained.has_pending_successor(segment_id));
        assert!(retained.has_segment_reservation(segment_id));
        assert_eq!(ledger.snapshot().source_spool_bytes, spool_extent);
        drop(memtable);

        // Reopening after promotion uses the permanent segment reservation
        // idempotently and does not charge or release another extent.
        let mut reopen_header = header;
        reopen_header.incarnation = [15; 16];
        let reopened = MemTable::create_with_wal_v7_active(
            8,
            false,
            &path,
            reopen_header,
            TEST_V7_MAX_FILE_SIZE,
            Arc::clone(&retained),
            WalIoMode::Leader,
        )?;
        assert_eq!(
            WalV7Header::decode(&fs::read(&path)?[..WAL_V7_HEADER_LEN])?.incarnation,
            header.incarnation
        );
        assert_eq!(ledger.snapshot().source_spool_bytes, spool_extent);
        drop(reopened);

        // Keep this import meaningful in the test: only the source-spool
        // component is expected to remain charged for this empty image.
        assert_eq!(
            ledger.snapshot(),
            WalV7ResourceCharge {
                source_spool_bytes: spool_extent,
                ..WalV7ResourceCharge::default()
            }
        );

        Ok(())
    }

    #[test]
    fn v7_active_attach_replays_and_resumes_mvcc_and_seal_index() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("active.wal");
        let installed = install_empty_v7(&path)?;
        let empty_anchor = installed.active_boundary;
        let (source, _) = attach_v7(&path, installed, TEST_V7_MAX_FILE_SIZE)?;
        let recorded_at = RecordedAt {
            secs: 4_000_000_000,
            nanos: 5,
        };
        let raw_value = vec![crate::vlog::KvKind::Inline as u8, b'v'];
        let ttl_value =
            crate::vlog::encode_ttl_value(crate::vlog::KvKind::TtlInline, u64::MAX, b"ttl-value");
        let ticket = source.write_pitr_wal_batch_only(
            &WalBatch {
                commit_ts: 10,
                recorded_at,
                entries: vec![
                    WalEntry::Put {
                        key: b"point".to_vec(),
                        value: raw_value.clone(),
                    },
                    WalEntry::Put {
                        key: b"ttl".to_vec(),
                        value: ttl_value.clone(),
                    },
                    WalEntry::PointDelete {
                        key: b"deleted".to_vec(),
                    },
                    WalEntry::RangeDelete {
                        start: b"a".to_vec(),
                        end: b"y".to_vec(),
                    },
                    WalEntry::RangeDelete {
                        start: b"a".to_vec(),
                        end: b"z".to_vec(),
                    },
                ],
            },
            LIVE_WAL_V5_LIMITS,
        )?;
        source.commit_wal_ticket(ticket)?;
        drop(source);

        let installed = recover_v7(&path, empty_anchor)?;
        let anchor = installed.active_boundary;
        let recovered_index = installed.seal_index.clone();
        let (memtable, max_ts) = attach_v7(&path, installed, TEST_V7_MAX_FILE_SIZE)?;
        assert_eq!(max_ts, 10);
        assert_eq!(
            memtable.get_raw_exact(&crate::key::encode_internal_key(b"point", 10)),
            Some(Bytes::from(raw_value))
        );
        assert_eq!(
            memtable.get_raw_exact(&crate::key::encode_internal_key(b"ttl", 10)),
            Some(Bytes::from(ttl_value))
        );
        assert_eq!(
            memtable.get_raw_exact(&crate::key::encode_internal_key(b"deleted", 10)),
            Some(Bytes::from_static(crate::mvcc::TOMBSTONE_VALUE))
        );
        assert!(memtable.has_ttl_entries());
        assert_eq!(memtable.range_tombstones().len(), 2);
        assert_eq!(
            memtable
                .range_tombstones()
                .raw()
                .iter()
                .map(|entry| entry.key().ordinal)
                .collect::<Vec<_>>(),
            [0, 1],
        );
        assert_eq!(memtable.recovered_recorded_at(), Some(recorded_at));
        assert_eq!(
            memtable
                .last_ticket
                .load(std::sync::atomic::Ordering::Acquire),
            1
        );
        assert_eq!(memtable.wal_v7_seal_index(), Some(recovered_index.clone()));
        assert!(memtable.wal_v7_reservation_owner().is_some());

        let mvcc = LsmMvccInner::new(max_ts);
        mvcc.seed_pitr_recorded_at(memtable.recovered_recorded_at());
        let (commit_ts, key, value, ticket) = mvcc.write_wal_only(b"new", b"value", &memtable)?;
        assert_eq!((commit_ts, ticket), (11, Some(1)));
        memtable.commit_wal_ticket(ticket)?;
        memtable.publish_raw_batch(&[(crate::key::KeySlice::from_slice(&key), &value)])?;
        mvcc.publish_commit_ts(commit_ts)?;

        let (commit_ts, publish_data, ticket) = mvcc.write_batch_wal_only(
            &[
                (
                    Bytes::from_static(b"point"),
                    Bytes::new(),
                    BatchEntryKind::Delete,
                ),
                (
                    Bytes::from_static(b"batch"),
                    Bytes::from_static(b"value"),
                    BatchEntryKind::PutRaw,
                ),
            ],
            &memtable,
            false,
        )?;
        assert_eq!((commit_ts, ticket), (12, Some(2)));
        memtable.commit_wal_ticket(ticket)?;
        publish_data.with_borrowed_refs(|entries| memtable.publish_raw_batch(entries))?;
        mvcc.publish_commit_ts(commit_ts)?;
        assert_eq!(
            memtable
                .last_ticket
                .load(std::sync::atomic::Ordering::Acquire),
            3
        );
        let seal_index = memtable
            .wal_v7_seal_index()
            .expect("v7 retains a seal index");
        assert_eq!(&seal_index[..1], &recovered_index);
        assert_eq!(seal_index.len(), 3);
        assert!(seal_index.windows(2).all(|offsets| offsets[0] < offsets[1]));
        drop(memtable);

        let installed = recover_v7(&path, anchor)?;
        assert_eq!(installed.next_ticket, 3);
        assert_eq!(installed.seal_index, seal_index);
        assert!(
            installed
                .batches
                .iter()
                .all(|batch| batch.recorded_at == recorded_at)
        );
        let (reopened, max_ts) = attach_v7(&path, installed, TEST_V7_MAX_FILE_SIZE)?;
        assert_eq!(max_ts, 12);
        assert_eq!(
            reopened.get_versioned_raw(b"point", max_ts),
            Some(Bytes::from_static(crate::mvcc::TOMBSTONE_VALUE)),
        );
        let mut expected_value = vec![crate::vlog::KvKind::Inline as u8];
        expected_value.extend_from_slice(b"value");
        assert_eq!(
            reopened.get_versioned_raw(b"new", max_ts),
            Some(Bytes::copy_from_slice(&expected_value))
        );
        assert_eq!(
            reopened.get_versioned_raw(b"batch", max_ts),
            Some(Bytes::from(expected_value))
        );
        assert_eq!(reopened.range_tombstones().len(), 2);

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_active_memtable_reopens_from_normalized_prefix() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("active-v8.wal");
        let (header, empty_anchor) = install_empty_v8(&path)?;
        let installed = recover_v8(&path, header, &[empty_anchor])?;
        let (memtable, max_ts) =
            MemTable::recover_from_v8_active(8, false, &path, installed, TEST_V8_MAX_IMAGE_LEN)?;

        assert_eq!(max_ts, 0);
        assert!(memtable.uses_pitr_batch_wal());
        assert!(memtable.uses_v8_wal());
        assert!(memtable.wal.as_ref().is_some_and(|wal| wal.is_parallel()));
        assert_eq!(memtable.wal_batch_count(), Some(0));
        let (empty, current) = memtable.v8_active_boundaries()?;
        assert_eq!(empty, empty_anchor);
        assert_eq!(current, empty_anchor);

        let first_recorded_at = RecordedAt {
            secs: 100,
            nanos: 7,
        };
        let first_ticket = memtable
            .write_pitr_wal_batch_only(
                &WalBatch {
                    commit_ts: 1,
                    recorded_at: first_recorded_at,
                    entries: vec![WalEntry::Put {
                        key: b"first".to_vec(),
                        value: vec![crate::vlog::KvKind::Inline as u8, b'1'],
                    }],
                },
                LIVE_WAL_V5_LIMITS,
            )?
            .expect("v8 Active WAL assigns the first ticket");
        assert_eq!(first_ticket, 0);
        memtable.commit_wal_ticket(Some(first_ticket))?;
        let (empty, first_boundary) = memtable.v8_active_boundaries()?;
        assert_eq!(empty, empty_anchor);
        assert_eq!(first_boundary.ticket_end, 1);
        assert_eq!(first_boundary.last_commit_ts, 1);

        drop(memtable);

        let installed = recover_v8(&path, header, &[empty_anchor, first_boundary])?;
        let (memtable, max_ts) =
            MemTable::recover_from_v8_active(8, false, &path, installed, TEST_V8_MAX_IMAGE_LEN)?;
        assert_eq!(max_ts, 1);
        assert_eq!(memtable.wal_batch_count(), Some(1));
        assert_eq!(memtable.recovered_recorded_at(), Some(first_recorded_at));
        assert_eq!(
            memtable.get_raw_exact(&crate::key::encode_internal_key(b"first", 1)),
            Some(Bytes::from_static(&[
                crate::vlog::KvKind::Inline as u8,
                b'1'
            ]))
        );

        let second_ticket = memtable
            .write_pitr_wal_batch_only(
                &WalBatch {
                    commit_ts: 2,
                    recorded_at: RecordedAt {
                        secs: 101,
                        nanos: 9,
                    },
                    entries: vec![WalEntry::Put {
                        key: b"second".to_vec(),
                        value: vec![crate::vlog::KvKind::Inline as u8, b'2'],
                    }],
                },
                LIVE_WAL_V5_LIMITS,
            )?
            .expect("reopened v8 Active WAL assigns the next ticket");
        assert_eq!(second_ticket, 1);
        memtable.commit_wal_ticket(Some(second_ticket))?;
        let (_, second_boundary) = memtable.v8_active_boundaries()?;
        assert_eq!(second_boundary.ticket_end, 2);
        assert_eq!(second_boundary.last_commit_ts, 2);
        drop(memtable);

        let installed = recover_v8(
            &path,
            header,
            &[empty_anchor, first_boundary, second_boundary],
        )?;
        let (reopened, max_ts) =
            MemTable::recover_from_v8_active(8, false, &path, installed, TEST_V8_MAX_IMAGE_LEN)?;
        assert_eq!(max_ts, 2);
        assert_eq!(reopened.wal_batch_count(), Some(2));
        assert_eq!(
            reopened.get_raw_exact(&crate::key::encode_internal_key(b"first", 1)),
            Some(Bytes::from_static(&[
                crate::vlog::KvKind::Inline as u8,
                b'1'
            ]))
        );
        assert_eq!(
            reopened.get_raw_exact(&crate::key::encode_internal_key(b"second", 2)),
            Some(Bytes::from_static(&[
                crate::vlog::KvKind::Inline as u8,
                b'2'
            ]))
        );

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_pre_admission_rejection_leaves_mvcc_retryable() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("active-v8.wal");
        let (header, anchor) = install_empty_v8(&path)?;
        let installed = recover_v8(&path, header, &[anchor])?;
        let (memtable, max_ts) =
            MemTable::recover_from_v8_active(8, false, &path, installed, TEST_V8_MAX_IMAGE_LEN)?;
        let mvcc = LsmMvccInner::new(max_ts);
        let key = vec![b'k'; LIVE_WAL_V5_LIMITS.max_key_bytes + 1];

        assert!(mvcc.write_wal_only(&key, b"value", &memtable).is_err());
        assert!(!memtable.versioned_wal_requires_recovery());
        assert_eq!(memtable.wal_batch_count(), Some(0));
        assert_eq!(mvcc.latest_commit_ts(), 0);
        assert_eq!(mvcc.stop_commit_admission_and_capture()?, None);
        mvcc.resume_commit_admission();
        let (commit_ts, key, value, ticket) = mvcc.write_wal_only(b"retry", b"value", &memtable)?;
        assert_eq!((commit_ts, ticket), (1, Some(0)));
        memtable.commit_wal_ticket(ticket)?;
        memtable.publish_raw_batch(&[(crate::key::KeySlice::from_slice(&key), &value)])?;
        mvcc.publish_commit_ts(commit_ts)?;
        assert_eq!(mvcc.latest_commit_ts(), 1);

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_active_writer_accepts_unaligned_segment_limit() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("active-v8.wal");
        let (header, anchor) = install_empty_v8(&path)?;
        let installed = recover_v8(&path, header, &[anchor])?;
        let max_segment_bytes = 64 * 1024 + 1;
        let (memtable, _) =
            MemTable::recover_from_v8_active(8, false, &path, installed, max_segment_bytes)?;
        for timestamp in 1..=7 {
            let ticket = memtable.write_pitr_wal_batch_only(
                &WalBatch {
                    commit_ts: timestamp,
                    recorded_at: RecordedAt {
                        secs: timestamp as i64,
                        nanos: 0,
                    },
                    entries: vec![WalEntry::Put {
                        key: vec![timestamp as u8],
                        value: b"value".to_vec(),
                    }],
                },
                LIVE_WAL_V5_LIMITS,
            )?;
            memtable.commit_wal_ticket(ticket)?;
        }
        assert_eq!(fs::metadata(&path)?.len(), 64 * 1024);
        let mvcc = LsmMvccInner::new(7);
        assert!(mvcc.write_wal_only(b"next", b"value", &memtable).is_err());
        assert!(memtable.pitr_rotation_needed());
        let retry_commit_ts = mvcc.reserve_commit_ts()?;
        assert_eq!(retry_commit_ts, 9);
        mvcc.retire_commit_ts(retry_commit_ts);
        let (_, current_anchor) = memtable.v8_active_boundaries()?;
        drop(memtable);

        let installed = recover_and_install_v8_active(
            &path,
            &[current_anchor],
            header.predecessor,
            LIVE_WAL_V5_LIMITS,
            max_segment_bytes,
        )?;
        let (reopened, max_ts) =
            MemTable::recover_from_v8_active(8, false, &path, installed, max_segment_bytes)?;
        assert_eq!(max_ts, 7);
        assert_eq!(reopened.wal_batch_count(), Some(7));

        Ok(())
    }

    #[cfg(all(target_os = "linux", feature = "chaos-testing"))]
    #[test]
    fn failpoint_v8_sync_failures_poison_mvcc_for_every_write_path() -> Result<()> {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        use crate::chaos::failpoint::{self, FailScenario};

        for action in ["return", "panic"] {
            for operation in ["put", "delete", "ttl", "ranges", "batch", "deletes"] {
                let scenario = FailScenario::setup();
                let directory = tempfile::tempdir()?;
                let path = directory.path().join("active-v8.wal");
                let (header, anchor) = install_empty_v8(&path)?;
                let installed = recover_v8(&path, header, &[anchor])?;
                let (memtable, max_ts) = crate::wal::v8::leader::with_v8_requested_config_for_test(
                    crate::wal::v8::leader::WalV8RequestedConfig::candidate(),
                    || {
                        MemTable::recover_from_v8_active(
                            8,
                            false,
                            &path,
                            installed,
                            TEST_V8_MAX_IMAGE_LEN,
                        )
                    },
                )?;
                let mvcc = LsmMvccInner::new(max_ts);
                failpoint::cfg("wal.v8.leader.fdatasync", action).expect("arm v8 sync failure");
                let mut admitted_commit_ts = None;
                let result = catch_unwind(AssertUnwindSafe(|| {
                    let append_result = match operation {
                        "put" => mvcc
                            .write_wal_only(b"key", b"value", &memtable)
                            .map(|(commit_ts, _, _, ticket)| (commit_ts, ticket)),
                        "delete" => mvcc
                            .write_tombstone_wal_only(b"key", &memtable)
                            .map(|(commit_ts, _, _, ticket)| (commit_ts, ticket)),
                        "ttl" => mvcc
                            .write_ttl_wal_only(
                                b"key",
                                b"value",
                                std::time::Duration::from_secs(60),
                                &memtable,
                            )
                            .map(|(commit_ts, _, _, ticket)| (commit_ts, ticket)),
                        "ranges" => mvcc.write_range_batch_wal_only(&[(b"a", b"z")], &memtable),
                        "batch" => mvcc
                            .write_batch_wal_only(
                                &[(
                                    Bytes::from_static(b"key"),
                                    Bytes::from_static(b"value"),
                                    BatchEntryKind::PutRaw,
                                )],
                                &memtable,
                                false,
                            )
                            .map(|(commit_ts, _, ticket)| (commit_ts, ticket)),
                        "deletes" => mvcc
                            .write_delete_batch_wal_only(
                                &[Bytes::from_static(b"key")],
                                &memtable,
                                false,
                            )
                            .map(|(commit_ts, _, ticket)| (commit_ts, ticket)),
                        _ => unreachable!(),
                    };

                    append_result.and_then(|(commit_ts, ticket)| {
                        admitted_commit_ts = Some(commit_ts);

                        if let Err(error) = memtable.commit_wal_ticket(ticket) {
                            mvcc.poison_commit_ts(commit_ts);
                            Err(error)
                        } else {
                            Ok(())
                        }
                    })
                }));
                scenario.teardown();
                assert!(
                    memtable.versioned_wal_requires_recovery(),
                    "{operation}/{action} must poison the uncertain v8 frontier cycle"
                );

                if action == "panic" {
                    assert!(result.is_err(), "{operation} must unwind at the v8 sync");
                    mvcc.poison_commit_ts(
                        admitted_commit_ts.expect("sync failpoint ran after WAL admission"),
                    );
                } else {
                    let error = result
                        .expect("v8 sync returns an error")
                        .expect_err("v8 sync fails after DATA and FRONTIER writes");
                    assert!(format!("{error:#}").contains("fdatasync"), "{operation}");
                }
                assert!(mvcc.reserve_commit_ts().is_err(), "{operation}/{action}");
                assert!(mvcc.stop_commit_admission_and_capture().is_err());
                assert!(memtable.is_empty());
                drop(memtable);

                let recovered = recover_v8(&path, header, &[anchor])?;
                assert_eq!(recovered.next_ticket, 1, "{operation}/{action}");
                assert_eq!(recovered.active_boundary.last_commit_ts, 1);
            }
        }

        Ok(())
    }

    #[test]
    fn v7_pre_admission_rejections_leave_mvcc_retryable() -> Result<()> {
        for rejection in ["validation", "capacity"] {
            let directory = tempfile::tempdir()?;
            let path = directory.path().join("active.wal");
            let installed = install_empty_v7(&path)?;
            let original_image = fs::read(&path)?;
            let max_file_size = if rejection == "capacity" {
                3 * WAL_V7_FRAME_LEN as u64
            } else {
                TEST_V7_MAX_FILE_SIZE
            };
            let (memtable, max_ts) = attach_v7(&path, installed, max_file_size)?;
            let mvcc = LsmMvccInner::new(max_ts);
            let key = if rejection == "validation" {
                vec![b'k'; LIVE_WAL_V5_LIMITS.max_key_bytes + 1]
            } else {
                b"key".to_vec()
            };
            assert!(mvcc.write_wal_only(&key, b"value", &memtable).is_err());
            assert_eq!(memtable.wal_batch_count(), Some(0));
            assert_eq!(memtable.wal_v7_seal_index(), Some(Vec::new()));
            assert_eq!(fs::read(&path)?, original_image);
            memtable.sync_wal()?;
            assert_eq!(mvcc.stop_commit_admission_and_capture()?, None);
            mvcc.resume_commit_admission();

            let successor = if rejection == "capacity" {
                let successor_path = directory.path().join("successor.wal");
                let installed = install_empty_v7(&successor_path)?;
                Some(attach_v7(&successor_path, installed, TEST_V7_MAX_FILE_SIZE)?.0)
            } else {
                None
            };
            let retry_memtable = successor.as_ref().unwrap_or(&memtable);
            let (commit_ts, key, value, ticket) =
                mvcc.write_wal_only(b"retry", b"value", retry_memtable)?;
            assert_eq!((commit_ts, ticket), (2, Some(0)));
            retry_memtable.commit_wal_ticket(ticket)?;
            retry_memtable
                .publish_raw_batch(&[(crate::key::KeySlice::from_slice(&key), &value)])?;
            mvcc.publish_commit_ts(commit_ts)?;
            assert_eq!(mvcc.latest_commit_ts(), 2);
            assert_eq!(
                retry_memtable
                    .wal_v7_seal_index()
                    .expect("v7 retains its index")
                    .len(),
                1
            );
        }

        Ok(())
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn failpoint_v7_sync_failures_poison_mvcc_for_every_write_path() -> Result<()> {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        use crate::chaos::failpoint::{self, FailScenario};

        for action in ["return", "panic"] {
            for operation in ["put", "delete", "ttl", "ranges", "batch", "deletes"] {
                let scenario = FailScenario::setup();
                let directory = tempfile::tempdir()?;
                let path = directory.path().join("active.wal");
                let installed = install_empty_v7(&path)?;
                let anchor = installed.active_boundary;
                let (memtable, max_ts) = attach_v7(&path, installed, TEST_V7_MAX_FILE_SIZE)?;
                let mvcc = LsmMvccInner::new(max_ts);
                failpoint::cfg("wal.v7.leader.fdatasync", action).expect("arm v7 sync failure");
                let result = catch_unwind(AssertUnwindSafe(|| match operation {
                    "put" => mvcc.write_wal_only(b"key", b"value", &memtable).map(|_| ()),
                    "delete" => mvcc.write_tombstone_wal_only(b"key", &memtable).map(|_| ()),
                    "ttl" => mvcc
                        .write_ttl_wal_only(
                            b"key",
                            b"value",
                            std::time::Duration::from_secs(60),
                            &memtable,
                        )
                        .map(|_| ()),
                    "ranges" => mvcc
                        .write_range_batch_wal_only(&[(b"a", b"z")], &memtable)
                        .map(|_| ()),
                    "batch" => mvcc
                        .write_batch_wal_only(
                            &[(
                                Bytes::from_static(b"key"),
                                Bytes::from_static(b"value"),
                                BatchEntryKind::PutRaw,
                            )],
                            &memtable,
                            false,
                        )
                        .map(|_| ()),
                    "deletes" => mvcc
                        .write_delete_batch_wal_only(
                            &[Bytes::from_static(b"key")],
                            &memtable,
                            false,
                        )
                        .map(|_| ()),
                    _ => unreachable!(),
                }));
                scenario.teardown();

                if action == "panic" {
                    assert!(
                        result.is_err(),
                        "v7 sync panics after DATA and FRONTIER writes"
                    );
                } else {
                    let error = result
                        .expect("v7 sync returns an error")
                        .expect_err("v7 sync fails after DATA and FRONTIER writes");
                    assert!(format!("{error:#}").contains("fdatasync"), "{operation}");
                }
                assert!(
                    mvcc.reserve_commit_ts().is_err(),
                    "{operation}/{action} must close MVCC admission"
                );
                assert!(
                    mvcc.stop_commit_admission_and_capture().is_err(),
                    "{operation} must reject capture"
                );
                assert!(memtable.is_empty());
                assert_eq!(memtable.wal_batch_count(), Some(0));
                assert_eq!(memtable.wal_v7_seal_index(), Some(Vec::new()));
                drop(memtable);

                // A complete certificate can survive a failed sync. This timestamp
                // therefore cannot be retired as a gap with no recoverable data.
                let recovered = recover_v7(&path, anchor)?;
                assert_eq!(recovered.next_ticket, 1, "{operation}");
                assert_eq!(recovered.active_boundary.last_commit_ts, 1, "{operation}");
            }
        }

        Ok(())
    }

    #[test]
    fn publish_raw_batch_owned_inserts_entries() {
        let mt = MemTable::create(0, false);
        let key1 = crate::key::encode_internal_key(b"k1", 10);
        let key2 = crate::key::encode_internal_key(b"k2", 10);
        let value1 = Bytes::from_static(&[crate::vlog::KvKind::Inline as u8, b'v', b'1']);
        let value2 = Bytes::from_static(&[crate::vlog::KvKind::Inline as u8, b'v', b'2']);
        let expected_size = key1.len() + key2.len() + value1.len() + value2.len();

        mt.publish_raw_batch_owned(vec![
            (Bytes::from(key1.clone()), value1.clone()),
            (Bytes::from(key2.clone()), value2.clone()),
        ])
        .unwrap();

        assert_eq!(mt.get_raw_exact(&key1), Some(value1));
        assert_eq!(mt.get_raw_exact(&key2), Some(value2));
        assert_eq!(mt.approximate_size(), expected_size);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_prelock_reserved_batch_retains_shared_wal_quota_against_competing_put() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("sequencer-quota-order-v8.wal");
        let (header, empty_anchor) = install_empty_v8(&path)?;
        let installed = recover_v8(&path, header, &[empty_anchor])?;

        // Allow room for the empty active segment plus one 1-frame batch (DATA + FRONTIER),
        // but not both the batch and a competing put.
        let segment_limit = 64 * 1024;
        let one_batch_source_charge = 2 * crate::wal::v8::codec::WAL_V8_FRAME_LEN as u64;
        let initial_source_charge = crate::wal::v8::WAL_V8_HEADER_LEN as u64
            + crate::wal::v8::codec::WAL_V8_FRAME_LEN as u64;
        let workspace_bytes = segment_limit + initial_source_charge;
        let max_source_spool_bytes = 1024 * 1024;
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: segment_limit,
            max_source_spool_bytes,
            max_recovery_workspace_bytes: workspace_bytes,
            max_buffer_memory_bytes: 1024 * 1024,
            max_seal_index_bytes: 1024 * 1024,
        })?;
        let ledger_for_fill = ledger.clone();

        let retained_resources = crate::wal::v7::admission::WalV7RetainedResources::new(ledger);
        let (memtable, max_ts) = match MemTable::recover_from_v8_active_with_owner(
            8,
            false,
            &path,
            installed,
            segment_limit,
            WalIoMode::Parallel,
            crate::wal::v8::leader::WalV8RequestedConfig::candidate(),
            |installed| {
                Ok(Arc::new(
                    crate::wal::v8::resource::WalV8ReservationOwner::new_with_retained_resources(
                        retained_resources,
                        installed,
                        initial_source_charge,
                        workspace_bytes,
                        crate::wal::v8::codec::WAL_V8_FRAME_LEN as u64,
                    )?,
                ))
            },
        ) {
            Ok(recovered) => recovered,
            Err(error)
                if error.chain().any(|cause| {
                    cause
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|io_err| io_err.raw_os_error() == Some(libc::ENOSYS))
                }) =>
            {
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        let snapshot = ledger_for_fill.snapshot();
        let remaining_before_fill = max_source_spool_bytes
            .saturating_sub(snapshot.source_spool_bytes)
            .saturating_sub(snapshot.recovery_workspace_bytes)
            .saturating_sub(one_batch_source_charge);
        let _fill_spool = ledger_for_fill
            .reserve(crate::wal::v7::admission::WalV7ResourceCharge {
                source_spool_bytes: remaining_before_fill,
                ..Default::default()
            })
            .expect("fill_spool");
        let mvcc = LsmMvccInner::new(max_ts);
        let batch = crate::pitr::WalBatch {
            commit_ts: 1,
            recorded_at: crate::pitr::RecordedAt { secs: 0, nanos: 0 },
            entries: vec![crate::pitr::WalEntry::Put {
                key: b"batch-key".to_vec(),
                value: vec![crate::vlog::KvKind::Inline as u8]
                    .into_iter()
                    .chain(*b"batch-val")
                    .collect(),
            }],
        };

        std::thread::scope(|scope| -> Result<()> {
            // Reserve WAL quota and buffer outside the MVCC sequencer, then acquire write_lock.
            let mut v8_credit = memtable
                .acquire_v8_resource_credit_blocking(
                    crate::wal::v8::prepare::PreparedWalV8Batch::<()>::wal_batch_upper_bound_reserved_bytes(&batch)?,
                )?;
            let prepared = memtable.prepare_v8_pitr_wal_batch_with_credit(
                &batch,
                crate::pitr::LIVE_WAL_V5_LIMITS,
                v8_credit.as_mut(),
            )?;
            let v8_resources = memtable.prepare_v8_admission_resources(&prepared)?;

            let write_guard = mvcc.write_lock.lock();
            let competing_put =
                scope.spawn(|| mvcc.write_wal_only(b"queued-put", b"queued-val", &memtable));

            // Competing put fails SourceSpoolLimit pre-lock without waiting for write_lock.
            let put_err = competing_put
                .join()
                .expect("competing put panicked")
                .expect_err(
                    "competing put must fail SourceSpoolLimit while pre-lock batch holds quota",
                );
            assert!(
                matches!(
                    put_err.downcast_ref::<crate::wal::v7::admission::WalV7ReservationError>(),
                    Some(crate::wal::v7::admission::WalV7ReservationError::SourceSpoolLimit { .. })
                ),
                "expected SourceSpoolLimit for competing put, got {put_err:#}"
            );

            // Admit and commit the pre-reserved batch while holding write_lock.
            let commit_ts = mvcc.reserve_commit_ts()?;
            let recorded_at = crate::pitr::RecordedAt { secs: 1, nanos: 0 };
            let (batch_ticket, frame_job) = memtable
                .admit_prepared_v8_pitr_wal_batch_only_with_guard_credit_and_resources(
                    prepared,
                    commit_ts,
                    recorded_at,
                    v8_credit.as_mut(),
                    Some(v8_resources),
                    None,
                )?;
            drop(write_guard);
            if let Some(job) = frame_job {
                memtable.finish_v8_frame_job(job, false)?;
            }
            memtable
                .commit_wal_ticket(batch_ticket)
                .expect("commit_wal_ticket");
            mvcc.publish_commit_ts(commit_ts)?;

            Ok(())
        })?;

        memtable.wal.as_ref().unwrap().close()?;
        Ok(())
    }
}
