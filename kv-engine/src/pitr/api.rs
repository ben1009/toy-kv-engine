//! Public PITR contracts and validation.
//!
//! Public configuration, status and result types support the engine's PITR
//! lifecycle and repository operations. Persistence and replay state machines
//! remain crate-private; V8 is the default writer format for newly enabled PITR.

use std::{
    future::Future,
    num::{NonZeroU64, NonZeroUsize},
    ops::RangeInclusive,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::{Duration, SystemTime},
};

use anyhow::{Result, ensure};
use sha2::{Digest, Sha256};

#[cfg(target_os = "linux")]
use std::sync::atomic::{AtomicBool, Ordering};

pub const MAX_STATUS_PAGE_SIZE: NonZeroUsize = NonZeroUsize::new(4096).unwrap();
pub const MAX_VERIFY_PAGE_SIZE: NonZeroUsize = NonZeroUsize::new(4096).unwrap();
pub const MAX_VERIFY_SAMPLED_TARGETS: NonZeroUsize = NonZeroUsize::new(4096).unwrap();
pub const DEFAULT_PITR_ARCHIVE_BURST_BYTES: NonZeroU64 = NonZeroU64::new(1024 * 1024).unwrap();

/// Preferred format for newly enabled PITR and eligible format migrations.
///
/// Defaults to V8. Existing segments retain their encoded format. Older formats remain
/// selectable for comparisons; selecting them never downgrades an Active WAL.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PitrWriterFormat {
    /// Legacy Leader writer and lifecycle compatibility control.
    V6,
    /// Embedded-frontier format with a rolling SHA-256 logical prefix.
    V7,
    /// Default format with encode-time BLAKE3 and composable prefix links.
    #[default]
    V8,
    /// Lightweight-seal embedded-frontier format with decoupled streaming archive (RFC 042).
    V9,
}

impl PitrWriterFormat {
    pub const fn version(self) -> u16 {
        match self {
            Self::V6 => 6,
            Self::V7 => 7,
            Self::V8 => 8,
            Self::V9 => 9,
        }
    }
}

/// Eagerly dispatched asynchronous PITR operation.
///
/// The synchronous state machine remains authoritative. The task runs it on
/// Tokio's blocking pool and checks cancellation before entering the durable
/// operation. Once the operation has started, dropping the task never attempts
/// to undo a possibly durable publication.
#[cfg(target_os = "linux")]
#[derive(Debug)]
pub struct PitrTask<T> {
    handle: Option<tokio::task::JoinHandle<Result<T>>>,
    control: Arc<PitrTaskControl>,
}

#[cfg(target_os = "linux")]
#[derive(Debug)]
struct PitrTaskControl {
    cancelled: AtomicBool,
}

#[cfg(target_os = "linux")]
#[derive(Clone, Debug)]
pub struct PitrCancellationHandle {
    control: Arc<PitrTaskControl>,
}

#[cfg(target_os = "linux")]
impl<T> PitrTask<T> {
    pub(crate) fn spawn<F>(operation: F) -> Self
    where
        F: FnOnce() -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        Self::spawn_cancellable(move |_| operation())
    }

    pub(crate) fn spawn_cancellable<F>(operation: F) -> Self
    where
        F: FnOnce(PitrCancellationHandle) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let control = Arc::new(PitrTaskControl {
            cancelled: AtomicBool::new(false),
        });
        let worker_control = Arc::clone(&control);
        let handle = tokio::task::spawn_blocking(move || {
            if worker_control.cancelled.load(Ordering::Acquire) {
                return Err(anyhow::anyhow!("PITR task cancelled before execution"));
            }

            operation(PitrCancellationHandle {
                control: worker_control,
            })
        });

        Self {
            handle: Some(handle),
            control,
        }
    }

    pub fn cancellation_handle(&self) -> PitrCancellationHandle {
        PitrCancellationHandle {
            control: Arc::clone(&self.control),
        }
    }

    pub fn cancel(&self) {
        self.cancellation_handle().cancel();
    }
}

#[cfg(target_os = "linux")]
impl PitrCancellationHandle {
    pub fn cancel(&self) {
        self.control.cancelled.store(true, Ordering::Release);
    }

    pub(crate) fn control(&self) -> &AtomicBool {
        &self.control.cancelled
    }
}

#[cfg(target_os = "linux")]
impl<T> Future for PitrTask<T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match Pin::new(
            self.handle
                .as_mut()
                .expect("PITR task has no result source"),
        )
        .poll(cx)
        {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(result)) => Poll::Ready(result),
            Poll::Ready(Err(error)) => {
                Poll::Ready(Err(anyhow::anyhow!("PITR task failed: {error}")))
            }
        }
    }
}

#[cfg(target_os = "linux")]
impl<T> Drop for PitrTask<T> {
    fn drop(&mut self) {
        self.cancel();

        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

#[derive(Clone, Debug)]
pub struct PitrOptions {
    pub repository: PathBuf,
    pub config: PersistedPitrConfig,
    pub runtime: PitrRuntimeOptions,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PersistedPitrConfig {
    pub archive_interval: Duration,
    pub max_segment_bytes: u64,
    pub max_unarchived_bytes: u64,
    pub max_source_spool_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PitrRuntimeOptions {
    pub archive_io_bytes_per_second: Option<NonZeroU64>,
    pub archive_burst_bytes: NonZeroU64,
    pub archive_io_priority: ArchiveIoPriority,
    pub archive_transfer_mode: ArchiveTransferMode,
}

impl Default for PitrRuntimeOptions {
    fn default() -> Self {
        Self {
            archive_io_bytes_per_second: None,
            archive_burst_bytes: DEFAULT_PITR_ARCHIVE_BURST_BYTES,
            archive_io_priority: ArchiveIoPriority::Background,
            archive_transfer_mode: ArchiveTransferMode::Auto,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArchiveIoPriority {
    Background,
    Normal,
}

/// Strategy used when publishing verified live V8 WAL objects to the PITR repository.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ArchiveTransferMode {
    /// Attempt `FICLONE` reflink on same filesystem, falling back to streaming copy.
    #[default]
    Auto,
    /// Always use the chunked streaming copy path.
    Copy,
    /// Attempt `FICLONE` reflink first, then same-filesystem `linkat` hard link,
    /// falling back to streaming copy if unsupported.
    HardLink,
}

pub(crate) fn parse_archive_transfer_mode(raw: &str) -> Result<ArchiveTransferMode> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "auto" => Ok(ArchiveTransferMode::Auto),
        "copy" => Ok(ArchiveTransferMode::Copy),
        "hard_link" | "hardlink" => Ok(ArchiveTransferMode::HardLink),
        other => anyhow::bail!(
            "invalid TOYKV_PITR_ARCHIVE_TRANSFER_MODE={other:?}; expected auto, copy, or hard_link"
        ),
    }
}

pub(crate) fn archive_transfer_mode_from_env() -> Result<Option<ArchiveTransferMode>> {
    match std::env::var_os("TOYKV_PITR_ARCHIVE_TRANSFER_MODE") {
        Some(raw) => {
            let value = raw.to_string_lossy();
            if value.trim().is_empty() {
                return Ok(None);
            }
            parse_archive_transfer_mode(&value).map(Some)
        }
        None => Ok(None),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryTarget {
    Latest,
    CommitTs(u64),
    AtOrBeforeSystemTime(SystemTime),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveryPoint {
    pub commit_ts: Option<u64>,
    pub observed_at: SystemTime,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommitTimeHighWater {
    pub archive_epoch_id: [u8; 16],
    pub segment_id: u64,
    pub commit_ts: u64,
    pub recorded_at: SystemTime,
    pub entry_digest: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoverySelector {
    pub timeline_id: [u8; 16],
    pub archive_epoch_id: Option<[u8; 16]>,
    pub base_backup_id: Option<u64>,
}

/// Registry for persisted semantic implementations used by restore.
/// ToyKV currently has no user-installable merge operators, so the registry is
/// intentionally empty and acts as an explicit compatibility boundary.
#[derive(Clone, Debug, Default)]
pub struct ImplementationRegistry;

/// Destination resource settings for synchronous PITR restore.
///
/// The persisted compatibility generation remains authoritative; storage
/// options only control the newly-created destination engine.
#[derive(Clone, Debug)]
pub struct PitrRestoreOptions {
    pub selector: RecoverySelector,
    pub implementations: ImplementationRegistry,
    pub executor_threads: NonZeroUsize,
    pub cache_capacity: usize,
    pub storage: crate::lsm_storage::LsmStorageOptions,
}

impl PitrRestoreOptions {
    pub fn validate(&self) -> Result<()> {
        self.selector.validate_for_restore()?;
        ensure!(
            self.executor_threads.get() > 0,
            "PITR restore executor threads are zero"
        );
        ensure!(
            self.cache_capacity > 0,
            "PITR restore cache capacity is zero"
        );

        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryInterval {
    pub repository_id: [u8; 16],
    pub timeline_id: [u8; 16],
    pub archive_epoch_id: [u8; 16],
    pub base_backup_id: u64,
    pub boundary: RecoveryChainAnchor,
    pub commit_bounds: Option<RangeInclusive<u64>>,
    pub recorded_time_bounds: Option<RangeInclusive<SystemTime>>,
    pub base_time_anchor: BaseTimeAnchor,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryChainAnchor {
    Genesis {
        archive_epoch_id: [u8; 16],
    },
    Segment(SegmentAnchor),
    LogicalSegmentV9 {
        segment_id: u64,
        logical_anchor_digest: [u8; 32],
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SegmentAnchor {
    pub segment_id: u64,
    pub wal_digest: [u8; 32],
    pub seal_digest: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BaseTimeAnchor {
    Indexed {
        segment_id: u64,
        commit_ts: u64,
        recorded_at: SystemTime,
        entry_digest: [u8; 32],
    },
    ObservedBoundary {
        commit_ts: Option<u64>,
        observed_at: SystemTime,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PitrArchiveState {
    NeverEnabled,
    Disabled,
    Active,
    ReconciliationRequired,
}

/// I/O scheduler used by the current Active PITR WAL.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PitrWalIoMode {
    Leader,
    Parallel,
}

/// Why an Active legacy PITR WAL cannot transition to v7 with its persisted limits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PitrV7MigrationDeferralReason {
    SegmentLimitTooSmall,
    SegmentLimitTooLarge,
    InsufficientSourceSpool,
}

/// Result of the read-only capacity estimate for a legacy Active WAL.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PitrV7MigrationCapacityDecision {
    Eligible,
    Deferred(PitrV7MigrationDeferralReason),
}

/// Advisory capacity details for transitioning a legacy Active WAL to v7.
///
/// This is a point-in-time report; callers must still reserve the full
/// transition charge atomically before publishing migration intent.
/// Retained source fields report current filesystem allocations and live
/// segment-manager charges. Transition estimates use the configured segment
/// limit, and estimated file extents are rounded to the filesystem allocation
/// unit where applicable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PitrV7MigrationCapacityStatus {
    pub decision: PitrV7MigrationCapacityDecision,
    pub required_transition_bytes: u64,
    /// Retained source-spool usage plus the complete estimated transition.
    pub required_total_bytes: u64,
    pub available_capacity_bytes: u64,
    pub retained_source_spool_bytes: u64,
    pub source_spool_limit_bytes: u64,
    /// Current Active v5/v6 WAL image length and allocated filesystem blocks.
    /// The allocated byte count is already included in
    /// `retained_segment_source_bytes`.
    pub legacy_active_image_bytes: u64,
    pub legacy_active_allocated_bytes: u64,
    /// Current retained source usage, partitioned by accounting source. The
    /// Active WAL allocation is a detail of the segment total, not an additional
    /// category to add to it.
    /// Segment bytes include the Active WAL allocation, other visible files,
    /// and live manager charges for tracked source segments. Staging and
    /// unattributed bytes come from filesystem inspection.
    pub retained_segment_source_bytes: u64,
    pub retained_staging_bytes: u64,
    pub retained_unattributed_bytes: u64,
    /// Persisted segment limit, reported as configured. The v7 image and
    /// recovery-workspace estimates cap it at the maximum supported WAL size;
    /// a larger configured limit still produces a deferred decision.
    pub configured_segment_limit_bytes: u64,
    /// Estimated transition reservation components.
    pub v7_active_image_bytes: u64,
    pub recovery_workspace_bytes: u64,
    pub legacy_seal_sidecar_bytes: u64,
    pub v7_seal_sidecar_bytes: u64,
    pub successor_image_bytes: u64,
    pub successor_staging_bytes: u64,
    pub terminal_manifest_headroom_bytes: u64,
}

/// Why a v7 Active WAL cannot transition to v8 with its persisted limits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PitrV8MigrationDeferralReason {
    SegmentLimitTooSmall,
    SegmentLimitTooLarge,
    InsufficientSourceSpool,
}

/// Result of the read-only capacity estimate for a v7 Active WAL.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PitrV8MigrationCapacityDecision {
    Eligible,
    Deferred(PitrV8MigrationDeferralReason),
}

/// Advisory capacity details for a future transition from a v7 Active WAL to
/// v8. This estimate does not reserve resources or enable v8 creation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PitrV8MigrationCapacityStatus {
    pub decision: PitrV8MigrationCapacityDecision,
    pub required_transition_bytes: u64,
    /// Retained source-spool usage plus the complete estimated transition.
    pub required_total_bytes: u64,
    pub available_capacity_bytes: u64,
    pub retained_source_spool_bytes: u64,
    pub source_spool_limit_bytes: u64,
    /// Current Active v7 WAL image length and allocated filesystem blocks.
    /// The allocated byte count is included in `retained_segment_source_bytes`.
    pub source_v7_active_image_bytes: u64,
    pub source_v7_active_allocated_bytes: u64,
    /// Additional spool allowance for the Active v7 image to grow to its
    /// configured segment bound before rotation. The retained-source report
    /// includes the active WAL's current logical/allocated source charge.
    pub source_v7_active_growth_bytes: u64,
    /// Current retained source usage, partitioned by accounting source.
    pub retained_segment_source_bytes: u64,
    pub retained_staging_bytes: u64,
    pub retained_unattributed_bytes: u64,
    /// Persisted segment limit, reported as configured. V8 image and recovery
    /// workspace estimates cap it at the maximum supported WAL size; a larger
    /// configured limit still produces a deferred decision.
    pub configured_segment_limit_bytes: u64,
    /// Estimated transition reservation components.
    pub v8_active_image_bytes: u64,
    pub recovery_workspace_bytes: u64,
    pub source_v7_seal_sidecar_bytes: u64,
    pub v8_seal_sidecar_bytes: u64,
    pub successor_image_bytes: u64,
    pub successor_staging_bytes: u64,
    pub terminal_manifest_headroom_bytes: u64,
}

/// Per-lane archive watermark status reported for multi-lane V8 PITR epochs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LaneArchiveWatermarkStatus {
    pub lane_id: u8,
    pub archived_max_commit_ts: Option<u64>,
    pub archived_resolved_ts: Option<u64>,
}

/// Real-time telemetry for the V9 streaming background archiver.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PitrArchiveTelemetry {
    pub archived_wal_bytes_total: u64,
    pub archived_generations_total: u64,
    pub archived_segments_total: u64,
    pub archive_active_duration_us: u64,
    pub archive_throughput_bytes_per_sec: u64,
    pub unarchived_backlog_bytes: u64,
    pub backlog_slope_bytes_per_sec: i64,
    pub oldest_unarchived_generation_age: Option<Duration>,
    pub pending_generations: u64,
    pub active_workers: u32,
    pub max_concurrency: u32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PitrStatus {
    pub state: PitrArchiveState,
    pub archive_epoch_id: Option<[u8; 16]>,
    /// On-disk format version of the current Active PITR WAL, if present.
    pub active_wal_format_version: Option<u16>,
    pub active_wal_io_mode: Option<PitrWalIoMode>,
    /// Read-only v7 migration estimate for a v5/v6 Active WAL on Linux.
    /// Omitted when the Active WAL is not legacy, the manifest has no Active
    /// segment or names a different segment, or snapshot construction fails.
    pub v7_migration_capacity: Option<PitrV7MigrationCapacityStatus>,
    /// Read-only v8 migration estimate for a settled v7 Active WAL on Linux.
    /// Omitted unless the active memtable, manifest boundary and on-disk WAL
    /// header identify the same v7 segment and incarnation. The estimate is
    /// advisory and does not reserve capacity or enable v8 creation.
    pub v8_migration_capacity: Option<PitrV8MigrationCapacityStatus>,
    pub latest_durable_commit_ts: Option<u64>,
    pub latest_archived_commit_ts: Option<u64>,
    /// Per-lane archive watermarks for multi-lane V8 PITR epochs (`empty` for single-lane).
    pub lane_archive_watermarks: Vec<LaneArchiveWatermarkStatus>,
    pub recoverable_intervals: Vec<RecoveryInterval>,
    pub active_wal_bytes: u64,
    pub sealed_unarchived_wal_bytes: u64,
    pub source_spool_bytes: u64,
    pub archive_lag_commits: u64,
    pub archive_lag_bytes: u64,
    pub oldest_unarchived_recorded_at: Option<SystemTime>,
    pub archive_lag_duration: Option<Duration>,
    pub scheduler_delay: Duration,
    pub repository_staging_bytes: u64,
    pub repository_orphan_bytes: u64,
    pub next_cursor: Option<PitrStatusCursor>,
    pub last_archive_error: Option<PitrArchiveErrorSummary>,
    pub archive_telemetry: Option<PitrArchiveTelemetry>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PitrStatusCursor {
    pub catalog_digest: [u8; 32],
    pub catalog_high_water: u64,
    pub interval_index: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PitrStatusOptions {
    pub cursor: Option<PitrStatusCursor>,
    pub page_size: NonZeroUsize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VerifyPitrDepth {
    Shallow,
    Deep { sampled_targets: NonZeroUsize },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VerifyPitrOptions {
    pub depth: VerifyPitrDepth,
    pub selector: Option<RecoverySelector>,
    pub cursor: Option<VerifyPitrCursor>,
    pub page_size: NonZeroUsize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifyPitrReport {
    pub verified_intervals: Vec<RecoveryInterval>,
    pub next_cursor: Option<VerifyPitrCursor>,
    pub first_failure: Option<SegmentFailureLocator>,
    pub last_verified_commit_ts: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VerifyPitrCursor {
    pub catalog_digest: [u8; 32],
    pub catalog_high_water: u64,
    pub query_digest: [u8; 32],
    pub interval_index: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RestoreToInfo {
    pub requested_target: RecoveryTarget,
    pub resolved_commit_ts: Option<u64>,
    pub last_applied_commit_ts: Option<u64>,
    pub selected_interval: RecoveryInterval,
    pub replayed_segments: u64,
    pub replayed_batches: u64,
    /// Total physical WAL bytes across replayed segments, counted once per segment.
    pub replayed_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryIntervalPage {
    pub items: Vec<RecoveryInterval>,
    pub next_cursor: Option<PitrStatusCursor>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryGap {
    pub repository_id: [u8; 16],
    pub timeline_id: [u8; 16],
    pub archive_epoch_id: [u8; 16],
    pub after: RecoveryChainAnchor,
    pub last_archived_commit_ts: Option<u64>,
    pub first_uncovered_commit_ts: Option<u64>,
    pub reason: CoverageBreakReason,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CoverageBreakReason {
    SourceLost,
    RepositoryUnavailable,
    CorruptSegment,
    CleanupFailure,
    OperatorRequested,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PitrPurgeInfo {
    pub retained_interval_count: u64,
    pub planned_reclaim_segments: u64,
    pub planned_reclaim_bytes: u64,
    pub deleted_segments: Option<u64>,
    pub deleted_bytes: Option<u64>,
    pub oldest_recoverable_commit_ts: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PitrRetentionPolicy {
    pub minimum_window: Duration,
    pub retain_timelines: NonZeroUsize,
    pub retain_base_backups: NonZeroUsize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PitrArchiveErrorSummary {
    pub operation: PitrOperation,
    pub path: PathBuf,
    pub kind: PitrArchiveErrorKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PitrOperation {
    Archive,
    Verify,
    Reconcile,
    Reclaim,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PitrArchiveErrorKind {
    Io,
    Corruption,
    IdentityMismatch,
    Capacity,
    Unavailable,
}

#[derive(Debug)]
pub(crate) struct PitrRuntimeController {
    limiter: Arc<crate::pitr::limiter::PitrArchiveLimiter>,
    priority: Arc<parking_lot::Mutex<ArchiveIoPriority>>,
    transfer_mode: Arc<parking_lot::Mutex<ArchiveTransferMode>>,
}

impl PitrRuntimeController {
    #[allow(dead_code)]
    pub(crate) fn new(options: &PitrRuntimeOptions, now: std::time::Instant) -> Result<Self> {
        options.validate()?;
        let effective_transfer_mode = options.effective_transfer_mode()?;

        Ok(Self {
            limiter: Arc::new(crate::pitr::limiter::PitrArchiveLimiter::new(
                options.limiter_options(),
                now,
            )),
            priority: Arc::new(parking_lot::Mutex::new(options.archive_io_priority)),
            transfer_mode: Arc::new(parking_lot::Mutex::new(effective_transfer_mode)),
        })
    }

    #[allow(dead_code)]
    pub(crate) fn update(
        &self,
        options: &PitrRuntimeOptions,
        now: std::time::Instant,
    ) -> Result<()> {
        options.validate()?;
        let effective_transfer_mode = options.effective_transfer_mode()?;
        self.limiter.update(options.limiter_options(), now)?;
        *self.priority.lock() = options.archive_io_priority;
        *self.transfer_mode.lock() = effective_transfer_mode;

        Ok(())
    }

    #[allow(dead_code)]
    pub(crate) fn limiter(&self) -> Arc<crate::pitr::limiter::PitrArchiveLimiter> {
        Arc::clone(&self.limiter)
    }

    #[allow(dead_code)]
    pub(crate) fn priority(&self) -> ArchiveIoPriority {
        *self.priority.lock()
    }

    pub(crate) fn priority_handle(&self) -> Arc<parking_lot::Mutex<ArchiveIoPriority>> {
        Arc::clone(&self.priority)
    }

    #[allow(dead_code)]
    pub(crate) fn transfer_mode_handle(&self) -> Arc<parking_lot::Mutex<ArchiveTransferMode>> {
        Arc::clone(&self.transfer_mode)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SegmentFailureLocator {
    pub expected_segment_id: Option<u64>,
    pub decoded_anchor: Option<SegmentAnchor>,
    pub catalog_sequence: Option<u64>,
    pub kind: SegmentFailureKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SegmentFailureKind {
    Missing,
    Corrupt,
    WrongIdentity,
    Gap,
    Overlap,
    Unsupported,
}

#[derive(Debug)]
pub enum EnablePitrOutcome {
    Enabled {
        repository_id: [u8; 16],
        archive_epoch_id: [u8; 16],
    },
    RepositoryPublishedButNotDurable {
        repository: PathBuf,
        error: std::io::Error,
    },
    SourceManifestPublishedButNotDurable {
        archive_epoch_id: [u8; 16],
        error: std::io::Error,
    },
    PublicationUnknown {
        repository: PathBuf,
        repository_id: Option<[u8; 16]>,
        archive_epoch_id: Option<[u8; 16]>,
        request_id: [u8; 16],
        fsync_error: std::io::Error,
        revalidation_error: anyhow::Error,
    },
}

#[derive(Debug)]
pub enum PitrResumeOutcome {
    Resumed,
    ReconciliationRequired(PitrArchiveError),
}

#[derive(Debug)]
pub enum RecoveryPointOutcome {
    Durable(RecoveryPoint),
    CommitPublishedButNotDurable {
        point: RecoveryPoint,
        error: std::io::Error,
    },
    PublicationUnknown {
        point: RecoveryPoint,
        fsync_error: std::io::Error,
        revalidation_error: anyhow::Error,
    },
}

#[derive(Debug)]
/// The result of a PITR disable attempt.
///
/// `Disabled` means the epoch stopped archiving and the engine is writable
/// again, and a recorded coverage gap means the caller asked for one. The
/// uncertain arms - a final archive or disable-marker publication that may or
/// may not have landed - leave commit admission closed: the disable stopped
/// where the durable state may already name a sealed segment, and accepting
/// writes could append to a segment the persisted digests no longer describe.
/// Reopening the database and then calling `resume_pitr` reconciles the
/// outstanding obligation; the reopen alone completes the transition when the
/// disable marker was durable.
pub enum DisablePitrOutcome {
    Disabled {
        final_point: Option<RecoveryPoint>,
    },
    GapRecorded(RecoveryGap),
    FinalArchivePublishedButNotDurable {
        point: RecoveryPoint,
        error: std::io::Error,
    },
    FinalArchivePublicationUnknown {
        point: RecoveryPoint,
        fsync_error: std::io::Error,
        revalidation_error: anyhow::Error,
    },
    SourceManifestPublishedButNotDurable {
        gap: Option<RecoveryGap>,
        error: std::io::Error,
    },
    PublicationUnknown {
        gap: Option<RecoveryGap>,
        fsync_error: std::io::Error,
        revalidation_error: anyhow::Error,
    },
}

#[derive(Debug)]
pub enum PitrCloseOutcome {
    ClosedDurably {
        final_point: Option<RecoveryPoint>,
    },
    ArchiveNotDurable {
        point: Option<RecoveryPoint>,
        error: anyhow::Error,
    },
    PublicationUnknown {
        point: Option<RecoveryPoint>,
        error: anyhow::Error,
    },
}

#[derive(Debug)]
pub enum RestoreToOutcome {
    Restored(RestoreToInfo),
    NoRecoverablePoint,
    PublishedButNotDurable {
        info: RestoreToInfo,
        error: std::io::Error,
    },
    PublicationUnknown {
        info: RestoreToInfo,
        rename_error: std::io::Error,
        revalidation_error: anyhow::Error,
    },
}

#[derive(Debug)]
pub enum PitrPurgeOutcome {
    Purged(PitrPurgeInfo),
    CatalogsDurableCleanupIncomplete {
        info: PitrPurgeInfo,
        error: std::io::Error,
    },
    CatalogsPublishedButNotDurable {
        info: PitrPurgeInfo,
        error: std::io::Error,
    },
    PublicationUnknown {
        info: PitrPurgeInfo,
        fsync_error: std::io::Error,
        revalidation_error: anyhow::Error,
    },
}

#[derive(Debug)]
pub struct PitrArchiveError {
    pub operation: PitrOperation,
    pub path: PathBuf,
    pub kind: PitrArchiveErrorKind,
    pub source: anyhow::Error,
}

impl PitrOptions {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.repository.as_os_str().is_empty(),
            "PITR repository is empty"
        );
        self.config.validate()?;

        self.runtime.validate()
    }

    #[allow(dead_code)]
    pub(crate) fn persisted_config(&self) -> Result<crate::pitr::manifest::PersistedPitrConfig> {
        self.config.to_persisted()
    }

    #[allow(dead_code)]
    pub(crate) fn limiter_options(&self) -> crate::pitr::limiter::ArchiveLimiterOptions {
        self.runtime.limiter_options()
    }
}

impl PersistedPitrConfig {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.archive_interval.is_zero(),
            "PITR archive interval is zero"
        );
        ensure!(self.max_segment_bytes > 0, "PITR segment limit is zero");
        ensure!(
            self.max_unarchived_bytes >= self.max_segment_bytes,
            "PITR unarchived limit is below segment limit"
        );
        ensure!(
            self.max_source_spool_bytes >= self.max_unarchived_bytes,
            "PITR source spool limit is below unarchived limit"
        );

        Ok(())
    }

    #[allow(dead_code)]
    pub(crate) fn to_persisted(&self) -> Result<crate::pitr::manifest::PersistedPitrConfig> {
        self.validate()?;
        let archive_interval_ms = u64::try_from(self.archive_interval.as_millis())
            .map_err(|_| anyhow::anyhow!("PITR archive interval exceeds supported range"))?;
        ensure!(
            archive_interval_ms > 0,
            "PITR archive interval is below one millisecond"
        );

        Ok(crate::pitr::manifest::PersistedPitrConfig {
            archive_interval_ms,
            max_segment_bytes: self.max_segment_bytes,
            max_unarchived_bytes: self.max_unarchived_bytes,
            max_source_spool_bytes: self.max_source_spool_bytes,
        })
    }
}

impl PitrRuntimeOptions {
    pub fn validate(&self) -> Result<()> {
        let _ = self.effective_transfer_mode()?;
        Ok(())
    }

    #[allow(dead_code)]
    pub(crate) fn effective_transfer_mode(&self) -> Result<ArchiveTransferMode> {
        Ok(archive_transfer_mode_from_env()?.unwrap_or(self.archive_transfer_mode))
    }

    #[allow(dead_code)]
    pub(crate) fn limiter_options(&self) -> crate::pitr::limiter::ArchiveLimiterOptions {
        crate::pitr::limiter::ArchiveLimiterOptions {
            bytes_per_second: self.archive_io_bytes_per_second,
            burst_bytes: self.archive_burst_bytes,
        }
    }
}

impl RecoveryTarget {
    pub fn validate(self) -> Result<()> {
        ensure!(
            !matches!(self, Self::CommitTs(0)),
            "PITR recovery commit timestamp is zero"
        );

        Ok(())
    }

    #[allow(dead_code)]
    pub(crate) fn to_restore_target(self) -> Result<crate::pitr::restore::PitrRestoreTarget> {
        self.validate()?;

        Ok(match self {
            Self::Latest => anyhow::bail!("Latest target requires archived interval selection"),
            Self::CommitTs(commit_ts) => {
                crate::pitr::restore::PitrRestoreTarget::CommitTs(commit_ts)
            }
            Self::AtOrBeforeSystemTime(_) => {
                anyhow::bail!("wall-clock target requires archived time-index selection")
            }
        })
    }
}

impl RecoverySelector {
    pub fn validate(self) -> Result<()> {
        ensure!(
            self.timeline_id != [0; 16],
            "PITR timeline identity is empty"
        );
        ensure!(
            self.archive_epoch_id.is_none_or(|id| id != [0; 16]),
            "PITR archive epoch identity is empty"
        );

        Ok(())
    }

    #[allow(dead_code)]
    pub(crate) fn validate_for_restore(self) -> Result<Self> {
        self.validate()?;
        ensure!(
            self.base_backup_id.is_none_or(|id| id != 0),
            "PITR base backup identity is zero"
        );

        Ok(self)
    }
}

impl PitrStatusOptions {
    pub fn validate(self) -> Result<()> {
        ensure!(
            self.page_size <= MAX_STATUS_PAGE_SIZE,
            "PITR status page size exceeds the configured maximum"
        );

        Ok(())
    }
}

impl VerifyPitrOptions {
    pub fn validate(self) -> Result<()> {
        ensure!(
            self.page_size <= MAX_VERIFY_PAGE_SIZE,
            "PITR verification page size exceeds the configured maximum"
        );

        if let Some(selector) = self.selector {
            selector.validate()?;
        }
        if let VerifyPitrDepth::Deep { sampled_targets } = self.depth {
            ensure!(
                sampled_targets <= MAX_VERIFY_SAMPLED_TARGETS,
                "PITR verification sample count exceeds the configured maximum"
            );
        }

        Ok(())
    }
}

impl PitrRetentionPolicy {
    pub fn validate(self) -> Result<()> {
        Ok(())
    }
}

impl PitrStatus {
    #[allow(dead_code)]
    pub(crate) fn from_manifest_state(state: &crate::pitr::manifest::PitrState) -> Self {
        let archive_state = match state.mode {
            crate::pitr::manifest::PitrMode::Disabled => {
                if state.database_timeline_id.is_some() {
                    PitrArchiveState::Disabled
                } else {
                    PitrArchiveState::NeverEnabled
                }
            }
            crate::pitr::manifest::PitrMode::Enabling
            | crate::pitr::manifest::PitrMode::Enabled => PitrArchiveState::Active,
            crate::pitr::manifest::PitrMode::PublicationUncertain
            | crate::pitr::manifest::PitrMode::ReconciliationRequired => {
                PitrArchiveState::ReconciliationRequired
            }
        };
        let (latest_archived_commit_ts, lane_archive_watermarks) = if state.wal_lane_count > 1 {
            let watermarks = (0..state.wal_lane_count)
                .map(|lane_id| {
                    let wm = state
                        .lane_archive_watermarks
                        .get(&lane_id)
                        .copied()
                        .unwrap_or_default();
                    LaneArchiveWatermarkStatus {
                        lane_id,
                        archived_max_commit_ts: wm.archived_max_commit_ts,
                        archived_resolved_ts: wm.archived_resolved_ts,
                    }
                })
                .collect();
            (state.multi_lane_safe_archived_commit_ts(), watermarks)
        } else {
            // An abandoned obligation is a recorded coverage gap, not coverage:
            // `SegmentSealed` already advanced `last_commit_anchor` past a commit the
            // repository never received, so reporting it here would claim the gap.
            let latest = state
                .obligations
                .values()
                .all(|obligation| {
                    matches!(
                        obligation.state,
                        crate::pitr::manifest::ObligationState::Archived
                            | crate::pitr::manifest::ObligationState::Reclaimable
                    )
                })
                .then(|| state.last_commit_anchor.map(|anchor| anchor.commit_ts))
                .flatten();
            (latest, Vec::new())
        };

        Self {
            state: archive_state,
            archive_epoch_id: state.archive_epoch_id,
            active_wal_format_version: None,
            active_wal_io_mode: None,
            v7_migration_capacity: None,
            v8_migration_capacity: None,
            latest_durable_commit_ts: state.last_commit_anchor.map(|anchor| anchor.commit_ts),
            latest_archived_commit_ts,
            lane_archive_watermarks,
            recoverable_intervals: Vec::new(),
            active_wal_bytes: 0,
            sealed_unarchived_wal_bytes: 0,
            source_spool_bytes: 0,
            archive_lag_commits: 0,
            archive_lag_bytes: 0,
            oldest_unarchived_recorded_at: None,
            archive_lag_duration: None,
            scheduler_delay: Duration::ZERO,
            repository_staging_bytes: 0,
            repository_orphan_bytes: 0,
            next_cursor: None,
            last_archive_error: None,
            archive_telemetry: None,
        }
    }
}

impl RecoveryChainAnchor {
    #[allow(dead_code)]
    pub(crate) fn from_persisted(anchor: crate::pitr::manifest::PersistedChainAnchor) -> Self {
        match anchor {
            crate::pitr::manifest::PersistedChainAnchor::Genesis { archive_epoch_id } => {
                Self::Genesis { archive_epoch_id }
            }
            crate::pitr::manifest::PersistedChainAnchor::Segment {
                segment_id,
                wal_digest,
                seal_digest,
            } => Self::Segment(SegmentAnchor {
                segment_id,
                wal_digest,
                seal_digest,
            }),
            crate::pitr::manifest::PersistedChainAnchor::LogicalSegmentV9 {
                segment_id,
                logical_anchor_digest,
            } => Self::LogicalSegmentV9 {
                segment_id,
                logical_anchor_digest,
            },
        }
    }

    #[allow(dead_code)]
    pub(crate) fn to_persisted(self) -> crate::pitr::manifest::PersistedChainAnchor {
        match self {
            Self::Genesis { archive_epoch_id } => {
                crate::pitr::manifest::PersistedChainAnchor::Genesis { archive_epoch_id }
            }
            Self::Segment(anchor) => crate::pitr::manifest::PersistedChainAnchor::Segment {
                segment_id: anchor.segment_id,
                wal_digest: anchor.wal_digest,
                seal_digest: anchor.seal_digest,
            },
            Self::LogicalSegmentV9 {
                segment_id,
                logical_anchor_digest,
            } => crate::pitr::manifest::PersistedChainAnchor::LogicalSegmentV9 {
                segment_id,
                logical_anchor_digest,
            },
        }
    }

    #[allow(dead_code)]
    pub(crate) fn to_archive_chain_anchor(self) -> crate::pitr::ArchiveChainAnchor {
        self.to_persisted().to_archive_chain_anchor()
    }
}

impl BaseTimeAnchor {
    #[allow(dead_code)]
    pub(crate) fn to_persisted(self) -> crate::pitr::base::PitrBaseTimeAnchor {
        match self {
            Self::Indexed {
                segment_id,
                commit_ts,
                recorded_at,
                entry_digest,
            } => crate::pitr::base::PitrBaseTimeAnchor::Indexed {
                segment_id,
                commit_ts,
                recorded_at: public_recorded_at(recorded_at),
                entry_digest,
            },
            Self::ObservedBoundary {
                commit_ts,
                observed_at,
            } => crate::pitr::base::PitrBaseTimeAnchor::Observed {
                commit_ts,
                observed_at: public_recorded_at(observed_at),
            },
        }
    }
}

#[allow(dead_code)]
fn public_recorded_at(time: SystemTime) -> crate::pitr::manifest::PersistedRecordedAt {
    let recorded_at =
        crate::pitr::RecordedAt::from_system_time(time).expect("validated public PITR time anchor");

    crate::pitr::manifest::PersistedRecordedAt {
        secs: recorded_at.secs,
        nanos: recorded_at.nanos,
    }
}

#[allow(dead_code)]
pub(crate) fn page_recovery_intervals(
    intervals: &[RecoveryInterval],
    options: PitrStatusOptions,
    catalog_digest: [u8; 32],
    catalog_high_water: u64,
) -> Result<RecoveryIntervalPage> {
    options.validate()?;
    let start = match options.cursor {
        None => 0,
        Some(cursor) => {
            ensure!(
                cursor.catalog_digest == catalog_digest
                    && cursor.catalog_high_water == catalog_high_water,
                "PITR status cursor does not match the current catalog"
            );
            usize::try_from(cursor.interval_index)
                .map_err(|_| anyhow::anyhow!("PITR status cursor index is too large"))?
        }
    };
    ensure!(
        start <= intervals.len(),
        "PITR status cursor is past the interval list"
    );
    let end = start
        .saturating_add(options.page_size.get())
        .min(intervals.len());
    let next_cursor = (end < intervals.len()).then_some(PitrStatusCursor {
        catalog_digest,
        catalog_high_water,
        interval_index: u64::try_from(end)
            .map_err(|_| anyhow::anyhow!("PITR status interval list is too large"))?,
    });

    Ok(RecoveryIntervalPage {
        items: intervals[start..end].to_vec(),
        next_cursor,
    })
}

#[allow(dead_code)]
pub(crate) fn verification_query_digest(options: VerifyPitrOptions) -> Result<[u8; 32]> {
    options.validate()?;
    let mut digest = Sha256::new();
    digest.update(b"TOYKV-PITR-VERIFY-V1");

    match options.depth {
        VerifyPitrDepth::Shallow => digest.update([0]),
        VerifyPitrDepth::Deep { sampled_targets } => {
            digest.update([1]);
            digest.update(
                u64::try_from(sampled_targets.get())
                    .map_err(|_| anyhow::anyhow!("PITR verification sample count is too large"))?
                    .to_be_bytes(),
            );
        }
    }
    match options.selector {
        None => digest.update([0]),
        Some(selector) => {
            digest.update([1]);
            digest.update(selector.timeline_id);
            digest.update(selector.archive_epoch_id.unwrap_or([0; 16]));
            digest.update([u8::from(selector.base_backup_id.is_some())]);
            if let Some(base_backup_id) = selector.base_backup_id {
                digest.update(base_backup_id.to_be_bytes());
            }
        }
    }

    Ok(digest.finalize().into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runtime() -> PitrRuntimeOptions {
        PitrRuntimeOptions::default()
    }

    fn config() -> PersistedPitrConfig {
        PersistedPitrConfig {
            archive_interval: Duration::from_secs(1),
            max_segment_bytes: 1,
            max_unarchived_bytes: 1,
            max_source_spool_bytes: 1,
        }
    }

    #[test]
    fn validates_pitr_options_and_rejects_invalid_limits() {
        let options = PitrOptions {
            repository: PathBuf::from("repo"),
            config: config(),
            runtime: runtime(),
        };
        options.validate().unwrap();

        let mut invalid = options.clone();
        invalid.config.max_unarchived_bytes = 0;
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn converts_public_options_to_durable_and_limiter_contracts() {
        let options = PitrOptions {
            repository: PathBuf::from("repo"),
            config: config(),
            runtime: runtime(),
        };
        assert_eq!(
            options.persisted_config().unwrap().archive_interval_ms,
            1000
        );
        assert_eq!(
            options.limiter_options().burst_bytes,
            DEFAULT_PITR_ARCHIVE_BURST_BYTES
        );

        let mut submillisecond = options;
        submillisecond.config.archive_interval = Duration::from_nanos(1);
        assert!(submillisecond.persisted_config().is_err());
    }

    #[test]
    fn validates_targets_selectors_and_page_bounds() {
        assert!(RecoveryTarget::Latest.validate().is_ok());
        assert!(RecoveryTarget::CommitTs(0).validate().is_err());
        assert!(
            RecoverySelector {
                timeline_id: [0; 16],
                archive_epoch_id: None,
                base_backup_id: None
            }
            .validate()
            .is_err()
        );
        assert!(
            PitrStatusOptions {
                cursor: None,
                page_size: MAX_STATUS_PAGE_SIZE
            }
            .validate()
            .is_ok()
        );
        assert!(
            VerifyPitrOptions {
                depth: VerifyPitrDepth::Deep {
                    sampled_targets: MAX_VERIFY_SAMPLED_TARGETS
                },
                selector: None,
                cursor: None,
                page_size: MAX_VERIFY_PAGE_SIZE,
            }
            .validate()
            .is_ok()
        );
    }

    #[test]
    fn pages_intervals_with_catalog_bound_cursor() {
        let interval = RecoveryInterval {
            repository_id: [1; 16],
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            base_backup_id: 1,
            boundary: RecoveryChainAnchor::Genesis {
                archive_epoch_id: [3; 16],
            },
            commit_bounds: None,
            recorded_time_bounds: None,
            base_time_anchor: BaseTimeAnchor::ObservedBoundary {
                commit_ts: None,
                observed_at: SystemTime::UNIX_EPOCH,
            },
        };
        let intervals = vec![
            interval.clone(),
            RecoveryInterval {
                base_backup_id: 2,
                ..interval
            },
        ];
        let first = page_recovery_intervals(
            &intervals,
            PitrStatusOptions {
                cursor: None,
                page_size: NonZeroUsize::new(1).unwrap(),
            },
            [4; 32],
            7,
        )
        .unwrap();
        assert_eq!(first.items[0].base_backup_id, 1);
        let second = page_recovery_intervals(
            &intervals,
            PitrStatusOptions {
                cursor: first.next_cursor,
                page_size: NonZeroUsize::new(1).unwrap(),
            },
            [4; 32],
            7,
        )
        .unwrap();
        assert_eq!(second.items[0].base_backup_id, 2);
        assert!(second.next_cursor.is_none());
        assert!(
            page_recovery_intervals(
                &intervals,
                PitrStatusOptions {
                    cursor: Some(PitrStatusCursor {
                        catalog_digest: [4; 32],
                        catalog_high_water: 8,
                        interval_index: 1,
                    }),
                    page_size: NonZeroUsize::new(1).unwrap(),
                },
                [4; 32],
                7,
            )
            .is_err()
        );
    }

    #[test]
    fn verification_cursor_digest_binds_query_shape() {
        let shallow = VerifyPitrOptions {
            depth: VerifyPitrDepth::Shallow,
            selector: None,
            cursor: None,
            page_size: NonZeroUsize::new(1).unwrap(),
        };
        let deep = VerifyPitrOptions {
            depth: VerifyPitrDepth::Deep {
                sampled_targets: NonZeroUsize::new(1).unwrap(),
            },
            ..shallow
        };
        assert_ne!(
            verification_query_digest(shallow).unwrap(),
            verification_query_digest(deep).unwrap()
        );
    }

    #[test]
    fn converts_restore_coordinates_to_internal_contracts() {
        assert_eq!(
            RecoveryTarget::CommitTs(7).to_restore_target().unwrap(),
            crate::pitr::restore::PitrRestoreTarget::CommitTs(7)
        );
        assert!(RecoveryTarget::Latest.to_restore_target().is_err());
        assert_eq!(
            RecoveryChainAnchor::Genesis {
                archive_epoch_id: [3; 16]
            }
            .to_persisted(),
            crate::pitr::manifest::PersistedChainAnchor::Genesis {
                archive_epoch_id: [3; 16]
            }
        );
        let anchor = BaseTimeAnchor::ObservedBoundary {
            commit_ts: Some(7),
            observed_at: SystemTime::UNIX_EPOCH,
        }
        .to_persisted();
        assert!(matches!(
            anchor,
            crate::pitr::base::PitrBaseTimeAnchor::Observed { .. }
        ));
    }

    #[test]
    fn runtime_controller_applies_online_limiter_updates() {
        let now = std::time::Instant::now();
        let unlimited = runtime();
        let controller = PitrRuntimeController::new(&unlimited, now).unwrap();
        let limited = PitrRuntimeOptions {
            archive_io_bytes_per_second: NonZeroU64::new(10),
            archive_burst_bytes: NonZeroU64::new(20).unwrap(),
            archive_io_priority: ArchiveIoPriority::Normal,
            ..Default::default()
        };
        controller.update(&limited, now).unwrap();
        assert_eq!(controller.priority(), ArchiveIoPriority::Normal);
        assert_eq!(controller.limiter().tokens(now), 20);
        controller
            .limiter()
            .try_grant(NonZeroU64::new(5).unwrap(), now)
            .unwrap();
        let reduced = PitrRuntimeOptions {
            archive_io_bytes_per_second: NonZeroU64::new(10),
            archive_burst_bytes: NonZeroU64::new(8).unwrap(),
            archive_io_priority: ArchiveIoPriority::Background,
            ..Default::default()
        };
        controller.update(&reduced, now).unwrap();
        assert_eq!(controller.priority(), ArchiveIoPriority::Background);
        assert_eq!(controller.limiter().tokens(now), 8);
    }

    #[test]
    fn status_projection_preserves_manifest_mode_epoch_and_frontier() {
        let mut state = crate::pitr::manifest::PitrState {
            mode: crate::pitr::manifest::PitrMode::Enabled,
            archive_epoch_id: Some([3; 16]),
            last_commit_anchor: Some(crate::pitr::manifest::PersistedCommitAnchor {
                segment_id: 7,
                commit_ts: 11,
                recorded_at: crate::pitr::manifest::PersistedRecordedAt { secs: 1, nanos: 0 },
                entry_digest: [4; 32],
            }),
            ..Default::default()
        };
        let status = PitrStatus::from_manifest_state(&state);
        assert_eq!(status.state, PitrArchiveState::Active);
        assert_eq!(status.archive_epoch_id, Some([3; 16]));
        assert_eq!(status.latest_durable_commit_ts, Some(11));

        state.mode = crate::pitr::manifest::PitrMode::ReconciliationRequired;
        assert_eq!(
            PitrStatus::from_manifest_state(&state).state,
            PitrArchiveState::ReconciliationRequired
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pitr_task_runs_operation_to_terminal_result() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert_eq!(
            runtime.block_on(async {
                PitrTask::spawn(|| Ok::<_, anyhow::Error>(42_u64))
                    .await
                    .unwrap()
            }),
            42
        );
    }

    #[test]
    fn parse_archive_transfer_mode_handles_valid_and_invalid_inputs() {
        assert_eq!(
            parse_archive_transfer_mode("auto").unwrap(),
            ArchiveTransferMode::Auto
        );
        assert_eq!(
            parse_archive_transfer_mode(" COPY ").unwrap(),
            ArchiveTransferMode::Copy
        );
        assert_eq!(
            parse_archive_transfer_mode("hard_link").unwrap(),
            ArchiveTransferMode::HardLink
        );
        assert_eq!(
            parse_archive_transfer_mode("HardLink").unwrap(),
            ArchiveTransferMode::HardLink
        );
        assert!(parse_archive_transfer_mode("invalid_mode").is_err());
    }
}
