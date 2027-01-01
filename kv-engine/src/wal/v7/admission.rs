//! Shared V7/V8 resource reservations for admission and maintenance work.
//!
//! The ledger accounts for live WAL admission, recovery and lifecycle work.
//! Callers reserve all required resources before assigning a ticket or offset,
//! then retain the token until the corresponding work is canceled or durably
//! released. `logical_wal_bytes` includes the worst-case embedded FRONTIER
//! reservation for admitted DATA. Recovery workspace is tracked separately
//! and also counts against the total source-spool limit. Dropping a live token
//! releases its charges; callers can also explicitly release it after retiring
//! the reserved work. Buffer memory can retire separately after terminal I/O
//! and hash consumption, while the token continues to own persistent resources.

use std::{
    collections::{BTreeMap, BTreeSet, hash_map::Entry},
    error::Error,
    fmt,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use ahash::AHashMap;

#[cfg(test)]
use std::sync::atomic::AtomicU64;

use parking_lot::{Condvar, Mutex};

use crate::wal::mutex_diagnostics::{self, MutexLockKind};

use super::codec::{WAL_V7_FRAME_LEN, data_fragment_count};

/// Resource amounts charged atomically by one reservation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct WalV7ResourceCharge {
    pub(crate) logical_wal_bytes: u64,
    pub(crate) source_spool_bytes: u64,
    pub(crate) recovery_workspace_bytes: u64,
    pub(crate) buffer_memory_bytes: u64,
    pub(crate) seal_index_bytes: u64,
}

impl WalV7ResourceCharge {
    /// Calculate the resources for one logical batch, including all DATA
    /// frames, one worst-case FRONTIER, logical-batch and DATA/FRONTIER write
    /// buffers, and a seal-index entry. `encoded_batch_bytes` includes the
    /// logical header and entry stream.
    ///
    /// # Errors
    /// Returns an error for lengths outside the wire envelope or arithmetic
    /// overflow. This calculation does not reserve resources or WAL coordinates.
    pub(crate) fn for_batch(encoded_batch_bytes: u64) -> Result<Self, WalV7ReservationError> {
        let fragment_count = u64::from(
            data_fragment_count(encoded_batch_bytes)
                .ok_or(WalV7ReservationError::InvalidBatchLength)?,
        );
        let data_frame_bytes = fragment_count
            .checked_mul(WAL_V7_FRAME_LEN as u64)
            .ok_or(WalV7ReservationError::ArithmeticOverflow)?;
        let logical_wal_bytes = data_frame_bytes
            .checked_add(WAL_V7_FRAME_LEN as u64)
            .ok_or(WalV7ReservationError::ArithmeticOverflow)?;
        let buffer_memory_bytes = encoded_batch_bytes
            .checked_add(data_frame_bytes)
            .and_then(|bytes| bytes.checked_add(WAL_V7_FRAME_LEN as u64))
            .ok_or(WalV7ReservationError::ArithmeticOverflow)?;

        Ok(Self {
            logical_wal_bytes,
            source_spool_bytes: logical_wal_bytes,
            recovery_workspace_bytes: 0,
            buffer_memory_bytes,
            seal_index_bytes: std::mem::size_of::<u64>() as u64,
        })
    }

    fn is_empty(self) -> bool {
        self == Self::default()
    }

    fn checked_add(self, other: Self) -> Option<Self> {
        Some(Self {
            logical_wal_bytes: self
                .logical_wal_bytes
                .checked_add(other.logical_wal_bytes)?,
            source_spool_bytes: self
                .source_spool_bytes
                .checked_add(other.source_spool_bytes)?,
            recovery_workspace_bytes: self
                .recovery_workspace_bytes
                .checked_add(other.recovery_workspace_bytes)?,
            buffer_memory_bytes: self
                .buffer_memory_bytes
                .checked_add(other.buffer_memory_bytes)?,
            seal_index_bytes: self.seal_index_bytes.checked_add(other.seal_index_bytes)?,
        })
    }

    fn checked_sub(self, other: Self) -> Option<Self> {
        Some(Self {
            logical_wal_bytes: self
                .logical_wal_bytes
                .checked_sub(other.logical_wal_bytes)?,
            source_spool_bytes: self
                .source_spool_bytes
                .checked_sub(other.source_spool_bytes)?,
            recovery_workspace_bytes: self
                .recovery_workspace_bytes
                .checked_sub(other.recovery_workspace_bytes)?,
            buffer_memory_bytes: self
                .buffer_memory_bytes
                .checked_sub(other.buffer_memory_bytes)?,
            seal_index_bytes: self.seal_index_bytes.checked_sub(other.seal_index_bytes)?,
        })
    }
}

/// Independent caps for logical WAL growth and its supporting resources.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WalV7ResourceLimits {
    pub(crate) max_logical_wal_bytes: u64,
    /// Includes both source spool bytes and recovery workspace bytes.
    pub(crate) max_source_spool_bytes: u64,
    pub(crate) max_recovery_workspace_bytes: u64,
    /// Total memory cap, including any protected maintenance reserve.
    pub(crate) max_buffer_memory_bytes: u64,
    pub(crate) max_seal_index_bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WalV7ReservationError {
    InvalidLimits,
    InvalidBatchLength,
    EmptyReservation,
    ArithmeticOverflow,
    LogicalWalLimit,
    SourceSpoolLimit { generation: u64 },
    RecoveryWorkspaceLimit,
    BufferMemoryLimit,
    SealIndexLimit,
    ReservationIdExhausted,
    ForeignReservation,
    UnknownReservation,
    ReservationMismatch,
    ReservationOwnerRetired,
    ActiveOperationsOutstanding,
    AccountingUnderflow,
}

impl fmt::Display for WalV7ReservationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidLimits => "invalid v7 resource limits",
            Self::InvalidBatchLength => "invalid v7 logical batch length",
            Self::EmptyReservation => "v7 resource reservation is empty",
            Self::ArithmeticOverflow => "v7 resource accounting overflow",
            Self::LogicalWalLimit => "v7 logical WAL limit exceeded",
            Self::SourceSpoolLimit { .. } => "v7 source spool limit exceeded",
            Self::RecoveryWorkspaceLimit => "v7 recovery workspace limit exceeded",
            Self::BufferMemoryLimit => "v7 buffer memory limit exceeded",
            Self::SealIndexLimit => "v7 seal index limit exceeded",
            Self::ReservationIdExhausted => "v7 reservation ID exhausted",
            Self::ForeignReservation => "v7 reservation belongs to another resource ledger",
            Self::UnknownReservation => "unknown or already released v7 reservation",
            Self::ReservationMismatch => "v7 reservation identity mismatch",
            Self::ReservationOwnerRetired => "v7 reservation owner has been retired",
            Self::ActiveOperationsOutstanding => {
                "v7 reservation owner still has active batch operations"
            }
            Self::AccountingUnderflow => "v7 resource accounting underflow",
        })
    }
}

impl Error for WalV7ReservationError {}

#[must_use = "a v7 reservation must stay owned until its work is canceled or retired"]
#[derive(Debug)]
pub(crate) struct WalV7Reservation {
    id: u64,
    charge: WalV7ResourceCharge,
    ledger: Arc<WalV7ResourceLedgerInner>,
    active: bool,
}

impl PartialEq for WalV7Reservation {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.charge == other.charge
            && Arc::ptr_eq(&self.ledger, &other.ledger)
            && self.active == other.active
    }
}

impl Eq for WalV7Reservation {}

#[derive(Debug)]
struct LedgerState {
    next_id: u64,
    charged: WalV7ResourceCharge,
    reservations: AHashMap<u64, WalV7ResourceCharge>,
    source_spool_generation: u64,
    source_spool_work_generation: u64,
}

impl LedgerState {
    fn source_spool_progress_changed(&self, generation: u64, work_generation: Option<u64>) -> bool {
        self.source_spool_generation != generation
            || work_generation
                .is_some_and(|generation| self.source_spool_work_generation != generation)
    }
}

#[derive(Debug)]
struct WalV7ResourceLedgerInner {
    limits: WalV7ResourceLimits,
    /// Buffer headroom ordinary admissions cannot consume.
    maintenance_buffer_memory_reserve: u64,
    /// Source-spool headroom reserved for V9 rotation, archive workspace,
    /// crash recovery, and in-flight drain (RFC 042 §4).
    v9_source_spool_headroom: u64,
    #[cfg(test)]
    test_max_seal_index_bytes: AtomicU64,
    state: Mutex<LedgerState>,
    source_spool_changed: Condvar,
    async_source_spool_changed: tokio::sync::Notify,
    #[cfg(test)]
    source_spool_waiters: AtomicU64,
}

/// Thread-safe ledger for owned, multi-resource reservations.
#[derive(Clone, Debug)]
pub(crate) struct WalV7ResourceLedger {
    inner: Arc<WalV7ResourceLedgerInner>,
}

/// Keeps reconstructed charges for PITR source files on the same ledger used
/// by the Active v7 writer. Segment charges stay owned until durable source
/// cleanup; startup staging and unattributed recovery images have separate
/// lifetimes because they do not necessarily correspond to a manifest segment.
#[derive(Debug)]
pub(crate) struct WalV7RetainedResources {
    ledger: WalV7ResourceLedger,
    state: Mutex<WalV7RetainedResourceState>,
}

#[derive(Debug, Default)]
struct WalV7RetainedResourceState {
    by_segment: BTreeMap<u64, Vec<WalV7Reservation>>,
    seal_sidecars_charged: BTreeSet<u64>,
    pending_successors: BTreeMap<u64, WalV7SuccessorReservation>,
    obligation_logical: BTreeMap<u64, WalV7Reservation>,
    startup_staging: Vec<WalV7Reservation>,
    unattributed: Vec<WalV7Reservation>,
}

/// Keeps persistent reservations alive for one installed WAL image,
/// independently of the writer handle that admitted them.
///
/// Recovery and segment lifecycle code retain a clone of this owner until the
/// corresponding source image is durably reclaimed. The writer can therefore
/// be replaced after an uncertain I/O outcome without releasing the charges
/// for bytes that may still be present in the active file. Fresh-inode recovery
/// creates a new owner from the replacement image, retiring the old owner only
/// after the old image is durably removed.
#[derive(Debug)]
pub(crate) struct WalV7ReservationOwner {
    ledger: WalV7ResourceLedger,
    retained_resources: Option<Arc<WalV7RetainedResources>>,
    installed_dev: u64,
    installed_ino: u64,
    state: Mutex<WalV7ReservationOwnerState>,
}

#[derive(Debug)]
struct WalV7ReservationOwnerState {
    retired: bool,
    active_batch_operations: u64,
    active_source_spool_preparations: u64,
    durable_retained_id: Option<u64>,
    reservations: AHashMap<u64, WalV7Reservation>,
}

/// A batch reservation already held by its image owner. Declare this guard
/// before allocating the batch and frame buffers so they drop before its
/// buffer charge retires, including when an assigned append unwinds.
pub(crate) struct WalV7OwnedBatchReservation {
    operation: Arc<WalV7BatchOperation>,
    frontier_credit_held: bool,
    frontier_source_credit: u64,
}

struct WalV7BatchOperation {
    owner: Arc<WalV7ReservationOwner>,
    id: u64,
    admitted: AtomicBool,
    finished: bool,
}

/// Keeps a batch's buffer charge alive while its DATA allocation is owned by
/// the worker, including when ambiguous submission requires leaking it.
pub(crate) struct WalV7BatchBufferPin {
    _operation: Arc<WalV7BatchOperation>,
}

/// Temporary resources held while preparing v7 PITR data. A returned source
/// spool charge can outlive its buffer charge until the sidecar is reclaimed.
/// This guard owns its charges independently of source-image retirement.
#[must_use = "retain the reservation until its PITR seal sidecar is reclaimed"]
pub(crate) struct WalV7OwnedPreparationReservation {
    owner: Arc<WalV7ReservationOwner>,
    reservation: Option<WalV7Reservation>,
    holds_source_spool: bool,
}

/// Capacity reserved before a durable Sealing intent for a successor's
/// canonical image and its atomic-install staging image.
#[must_use = "retain both successor reservations through durable Sealing and installation"]
#[derive(Debug)]
pub(crate) struct WalV7SuccessorReservation {
    persistent: WalV7Reservation,
    staging: WalV7Reservation,
}

impl WalV7ReservationOwner {
    /// Charge an installed Active image exactly once when creating its owner.
    /// Reopening handles on this inode reuses the owner; fresh-inode recovery
    /// must create a replacement owner rather than add another prefix charge.
    pub(crate) fn new(
        ledger: WalV7ResourceLedger,
        installed: &super::install::WalV7InstalledRecovery,
    ) -> anyhow::Result<Self> {
        Self::new_inner(ledger, None, installed, false)
    }

    /// Create an image owner on the reconstructed PITR ledger so live Active
    /// admission shares capacity with recovered source and pin reservations.
    pub(crate) fn new_with_retained_resources(
        retained_resources: Arc<WalV7RetainedResources>,
        installed: &super::install::WalV7InstalledRecovery,
    ) -> anyhow::Result<Self> {
        Self::new_inner(
            retained_resources.ledger(),
            Some(retained_resources),
            installed,
            false,
        )
    }

    /// Create the frozen Active image owner for a durable Sealing obligation.
    /// Its logical bytes are already charged by the retained obligation, so
    /// only physical source and in-memory index usage are charged here.
    pub(crate) fn new_sealing_with_retained_resources(
        retained_resources: Arc<WalV7RetainedResources>,
        installed: &super::install::WalV7InstalledRecovery,
    ) -> anyhow::Result<Self> {
        Self::new_inner(
            retained_resources.ledger(),
            Some(retained_resources),
            installed,
            true,
        )
    }

    fn new_inner(
        ledger: WalV7ResourceLedger,
        retained_resources: Option<Arc<WalV7RetainedResources>>,
        installed: &super::install::WalV7InstalledRecovery,
        sealing: bool,
    ) -> anyhow::Result<Self> {
        let seed = installed.runtime_seed()?;
        let mut recovered_charge = installed.recovered_resource_charge()?;
        if sealing {
            recovered_charge.logical_wal_bytes = 0;
        }

        Self::new_image(
            ledger,
            retained_resources,
            seed.installed_dev,
            seed.installed_ino,
            recovered_charge,
        )
    }

    /// Bind another versioned WAL image to the same reconstructed PITR ledger.
    /// The caller supplies a verified inode and a charge excluding any fixed
    /// image bytes already retained by the segment ledger.
    pub(crate) fn new_with_retained_image_charge(
        retained_resources: Arc<WalV7RetainedResources>,
        installed_dev: u64,
        installed_ino: u64,
        recovered_charge: WalV7ResourceCharge,
    ) -> anyhow::Result<Self> {
        Self::new_image(
            retained_resources.ledger(),
            Some(retained_resources),
            installed_dev,
            installed_ino,
            recovered_charge,
        )
    }

    fn new_image(
        ledger: WalV7ResourceLedger,
        retained_resources: Option<Arc<WalV7RetainedResources>>,
        installed_dev: u64,
        installed_ino: u64,
        recovered_charge: WalV7ResourceCharge,
    ) -> anyhow::Result<Self> {
        let mut reservations = AHashMap::new();
        if recovered_charge != WalV7ResourceCharge::default() {
            let reservation = ledger.reserve(recovered_charge)?;
            reservations.insert(reservation.id, reservation);
        }

        Ok(Self {
            ledger,
            retained_resources,
            installed_dev,
            installed_ino,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations,
            }),
        })
    }

    pub(crate) fn retained_resources(&self) -> Option<Arc<WalV7RetainedResources>> {
        self.retained_resources.as_ref().map(Arc::clone)
    }

    /// Whether source-bearing preparations or batch I/O must settle before
    /// pressure recovery can reassess the Active boundary. Independent scratch
    /// buffers do not prevent that recovery.
    pub(crate) fn has_in_flight_source_spool_work(&self) -> bool {
        let (_owner_lock_timer, state) =
            mutex_diagnostics::lock(&self.state, MutexLockKind::ReservationOwner);

        state.active_source_spool_preparations != 0 || state.active_batch_operations != 0
    }

    /// A conservative hint for bounded coalescing, never a durability bound.
    /// Excess operations may be preparing batches or lingering DATA pins.
    pub(crate) fn has_batch_operations_beyond(&self, admitted_in_flight: u64) -> bool {
        let (_owner_lock_timer, state) =
            mutex_diagnostics::lock(&self.state, MutexLockKind::ReservationOwner);
        state.active_batch_operations > admitted_in_flight
    }

    pub(crate) fn source_spool_generation_changed(&self, generation: u64) -> bool {
        self.ledger.source_spool_generation() != generation
    }

    pub(crate) fn source_spool_utilization(&self) -> (u64, u64) {
        self.ledger.source_spool_utilization()
    }

    /// Capture after the rejected attempt unwinds, before checking progress,
    /// so only later work completions prompt another pressure retry.
    pub(crate) fn source_spool_work_generation(&self) -> u64 {
        let (_ledger_lock_timer, state) =
            mutex_diagnostics::lock(&self.ledger.inner.state, MutexLockKind::ResourceLedger);
        state.source_spool_work_generation
    }

    /// Wake tasks waiting for source-spool progress without releasing bytes.
    pub(crate) fn notify_source_spool_work_finished(&self) {
        self.ledger.notify_source_spool_work_finished();
    }

    pub(crate) fn release_startup_staging_resources(&self) {
        if let Some(resources) = &self.retained_resources {
            resources.release_startup_staging();
        }
    }

    pub(crate) fn validate_image(&self, dev: u64, ino: u64) -> anyhow::Result<()> {
        anyhow::ensure!(
            (self.installed_dev, self.installed_ino) == (dev, ino),
            "v7 resource owner belongs to a different installed WAL image"
        );

        Ok(())
    }

    /// Reserve one batch before materializing its logical bytes or frame
    /// buffers, and before assigning its ticket and physical offsets.
    pub(crate) fn reserve_batch(
        self: &Arc<Self>,
        encoded_batch_bytes: u64,
    ) -> Result<WalV7OwnedBatchReservation, WalV7ReservationError> {
        self.reserve_batch_charge(
            WalV7ResourceCharge::for_batch(encoded_batch_bytes)?,
            WAL_V7_FRAME_LEN as u64,
        )
    }

    /// Reserve a checked versioned-WAL batch charge with its physical marker
    /// credit. The marker may occupy more than one frame on filesystems with
    /// allocation units larger than the WAL frame size.
    pub(crate) fn reserve_batch_charge(
        self: &Arc<Self>,
        charge: WalV7ResourceCharge,
        frontier_source_credit: u64,
    ) -> Result<WalV7OwnedBatchReservation, WalV7ReservationError> {
        if charge.logical_wal_bytes < WAL_V7_FRAME_LEN as u64
            || frontier_source_credit < WAL_V7_FRAME_LEN as u64
            || charge.source_spool_bytes < frontier_source_credit
        {
            return Err(WalV7ReservationError::InvalidBatchLength);
        }
        self.reserve_owned_batch(charge, frontier_source_credit)
    }

    fn reserve_owned_batch(
        self: &Arc<Self>,
        charge: WalV7ResourceCharge,
        frontier_source_credit: u64,
    ) -> Result<WalV7OwnedBatchReservation, WalV7ReservationError> {
        let (_owner_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.state, MutexLockKind::ReservationOwnerAdmission);
        if state.retired {
            return Err(WalV7ReservationError::ReservationOwnerRetired);
        }
        let active_batch_operations = state
            .active_batch_operations
            .checked_add(1)
            .ok_or(WalV7ReservationError::ArithmeticOverflow)?;
        let reservation = self.ledger.reserve(charge)?;
        let id = reservation.id;
        state.reservations.insert(id, reservation);
        state.active_batch_operations = active_batch_operations;
        drop(state);

        Ok(WalV7OwnedBatchReservation {
            operation: Arc::new(WalV7BatchOperation {
                owner: Arc::clone(self),
                id,
                admitted: AtomicBool::new(false),
                finished: false,
            }),
            frontier_credit_held: true,
            frontier_source_credit,
        })
    }

    /// Reserve source-spool bytes for an extent allocated ahead of admitted
    /// WAL frames. The reservation belongs to this image and remains charged
    /// until durable source cleanup retires the image owner.
    pub(crate) fn reserve_image_source_spool(
        &self,
        bytes: u64,
    ) -> Result<u64, WalV7ReservationError> {
        if bytes == 0 {
            return Err(WalV7ReservationError::EmptyReservation);
        }

        let (_owner_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.state, MutexLockKind::ReservationOwner);
        if state.retired {
            return Err(WalV7ReservationError::ReservationOwnerRetired);
        }
        let reservation = self.ledger.reserve(WalV7ResourceCharge {
            source_spool_bytes: bytes,
            ..WalV7ResourceCharge::default()
        })?;
        let id = reservation.id;
        state.reservations.insert(id, reservation);

        Ok(id)
    }

    /// Transfer source-spool coverage from an unused extent suffix to the
    /// batch reservation that now occupies it.
    pub(crate) fn release_image_source_spool(
        &self,
        id: u64,
        bytes: u64,
    ) -> Result<(), WalV7ReservationError> {
        if bytes == 0 {
            return Ok(());
        }

        let (_owner_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.state, MutexLockKind::ReservationOwner);
        let inactive = {
            let reservation = state
                .reservations
                .get_mut(&id)
                .ok_or(WalV7ReservationError::UnknownReservation)?;
            self.ledger.release_source_spool_bytes(reservation, bytes)?;
            !reservation.active
        };
        if inactive {
            state.reservations.remove(&id);
        }

        Ok(())
    }

    /// Reserve temporary canonicalization memory before the point-operation
    /// index is allocated. The caller drops this token as soon as preparation
    /// has consumed the index.
    pub(crate) fn reserve_preparation_buffer(
        self: &Arc<Self>,
        buffer_memory_bytes: u64,
    ) -> Result<Option<WalV7OwnedPreparationReservation>, WalV7ReservationError> {
        self.reserve_preparation_resources(WalV7ResourceCharge {
            buffer_memory_bytes,
            ..WalV7ResourceCharge::default()
        })
    }

    /// Reserve temporary memory and/or persistent source bytes before
    /// preparing and installing a PITR seal sidecar.
    pub(crate) fn reserve_preparation_resources(
        self: &Arc<Self>,
        charge: WalV7ResourceCharge,
    ) -> Result<Option<WalV7OwnedPreparationReservation>, WalV7ReservationError> {
        self.reserve_preparation_resources_with_priority(charge, false)
    }

    /// Reserve bounded maintenance memory without consuming capacity protected
    /// from ordinary batch and range preparation.
    pub(crate) fn reserve_maintenance_preparation_resources(
        self: &Arc<Self>,
        charge: WalV7ResourceCharge,
    ) -> Result<Option<WalV7OwnedPreparationReservation>, WalV7ReservationError> {
        self.reserve_preparation_resources_with_priority(charge, true)
    }

    fn reserve_preparation_resources_with_priority(
        self: &Arc<Self>,
        charge: WalV7ResourceCharge,
        maintenance: bool,
    ) -> Result<Option<WalV7OwnedPreparationReservation>, WalV7ReservationError> {
        if charge.is_empty() {
            return Ok(None);
        }
        let (_owner_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.state, MutexLockKind::ReservationOwnerAdmission);
        if state.retired {
            return Err(WalV7ReservationError::ReservationOwnerRetired);
        }
        let holds_source_spool =
            charge.source_spool_bytes != 0 || charge.recovery_workspace_bytes != 0;
        let active_source_spool_preparations = state
            .active_source_spool_preparations
            .checked_add(u64::from(holds_source_spool))
            .ok_or(WalV7ReservationError::ArithmeticOverflow)?;
        let reservation = if maintenance {
            self.ledger.reserve_maintenance(charge)?
        } else {
            self.ledger.reserve(charge)?
        };
        state.active_source_spool_preparations = active_source_spool_preparations;
        drop(state);

        Ok(Some(WalV7OwnedPreparationReservation {
            owner: Arc::clone(self),
            reservation: Some(reservation),
            holds_source_spool,
        }))
    }

    /// Stop admission and release this image's persistent charges after its WAL
    /// and seal have been durably removed. Existing operation guards retain
    /// their charges until their work and buffer use finish.
    pub(crate) fn retire_after_durable_cleanup(&self) -> Result<(), WalV7ReservationError> {
        let (_owner_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.state, MutexLockKind::ReservationOwner);
        state.retired = true;
        let source_spool_released = release_retired_reservations(&mut state);
        drop(state);
        if source_spool_released {
            self.ledger.notify_source_spool_waiters();
        }

        Ok(())
    }

    /// Release logical WAL quota after the segment is durably archived while
    /// keeping its source-spool and seal-index charges until source cleanup.
    /// Preparers may still own scratch buffers on this image while queued to
    /// write its successor; those independent tokens retain their own charges.
    pub(crate) fn release_logical_after_archive(
        &self,
        segment_id: u64,
    ) -> Result<(), WalV7ReservationError> {
        let (_owner_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.state, MutexLockKind::ReservationOwner);
        if state.active_batch_operations != 0 {
            return Err(WalV7ReservationError::ActiveOperationsOutstanding);
        }
        for reservation in state.reservations.values_mut() {
            self.ledger.release_logical_wal_bytes(reservation)?;
        }
        drop(state);

        if let Some(resources) = &self.retained_resources {
            resources.release_obligation_logical(segment_id);
        }

        Ok(())
    }

    fn finish_batch_operation(&self, id: u64, admitted: bool) -> Result<(), WalV7ReservationError> {
        let (_owner_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.state, MutexLockKind::ReservationOwnerRetire);
        let result = if admitted {
            match state.reservations.get_mut(&id) {
                Some(reservation) => self.ledger.release_buffer_memory(reservation),
                None => Err(WalV7ReservationError::UnknownReservation),
            }
        } else {
            match state.reservations.remove(&id) {
                Some(reservation) => {
                    // Drop under the owner lock so retirement cannot pass the
                    // active operation before its pre-admission charge is released.
                    drop(reservation);
                    Ok(())
                }
                None => Err(WalV7ReservationError::UnknownReservation),
            }
        };
        let operation_result = state
            .active_batch_operations
            .checked_sub(1)
            .map(|active_batch_operations| state.active_batch_operations = active_batch_operations)
            .ok_or(WalV7ReservationError::AccountingUnderflow);
        release_retired_reservations(&mut state);
        drop(state);
        self.ledger.notify_source_spool_work_finished();

        result.and(operation_result)
    }

    fn finish_durable_batches(
        &self,
        items: impl IntoIterator<
            Item = (u64, WalV7DurableRetirementCredits),
            IntoIter: ExactSizeIterator,
        >,
    ) -> (u64, Result<(), WalV7ReservationError>) {
        let items = items.into_iter();
        let item_count = items.len();
        if item_count == 0 {
            return (0, Ok(()));
        }
        let (_owner_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.state, MutexLockKind::ReservationOwnerRetire);
        let WalV7ReservationOwnerState {
            reservations,
            durable_retained_id,
            active_batch_operations,
            ..
        } = &mut *state;
        let (finished, result) =
            self.ledger
                .finish_durable_batches(reservations, durable_retained_id, items);
        let operation_result = u64::try_from(item_count)
            .ok()
            .and_then(|count| active_batch_operations.checked_sub(count))
            .map(|remaining| *active_batch_operations = remaining)
            .ok_or(WalV7ReservationError::AccountingUnderflow);
        release_retired_reservations(&mut state);
        drop(state);
        self.ledger.notify_source_spool_waiters();

        (finished, result.and(operation_result))
    }

    fn finish_durable_batch(
        &self,
        id: u64,
        credits: WalV7DurableRetirementCredits,
    ) -> Result<(), WalV7ReservationError> {
        self.finish_durable_batches([(id, credits)]).1
    }

    fn release_frontier_credit(
        &self,
        id: u64,
        source_credit: u64,
    ) -> Result<(), WalV7ReservationError> {
        self.release_unused_frame_credits(
            id,
            WalV7DurableRetirementCredits {
                logical_wal_bytes: WAL_V7_FRAME_LEN as u64,
                source_spool_bytes: source_credit,
            },
        )
    }

    fn release_unused_frame_credits(
        &self,
        id: u64,
        credits: WalV7DurableRetirementCredits,
    ) -> Result<(), WalV7ReservationError> {
        let (_owner_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.state, MutexLockKind::ReservationOwnerRetire);
        let reservation = state
            .reservations
            .get_mut(&id)
            .ok_or(WalV7ReservationError::UnknownReservation)?;

        self.ledger
            .release_unused_frame_credits(reservation, credits)
    }

    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> WalV7ResourceCharge {
        self.ledger.snapshot()
    }

    /// Wait until source-spool capacity or in-flight work changes, or
    /// `should_wait` becomes false.
    /// The predicate is polled while blocked so callers can cancel a wait even
    /// when no reservation is released.
    pub(crate) fn wait_for_source_spool_change_while(
        &self,
        generation: u64,
        work_generation: u64,
        should_wait: impl Fn() -> bool,
    ) -> bool {
        self.ledger.wait_for_source_spool_change_while(
            generation,
            Some(work_generation),
            should_wait,
        )
    }

    /// Wait for one bounded interval for a source-spool release.
    pub(crate) fn wait_for_source_spool_change_for(
        &self,
        generation: u64,
        timeout: Duration,
    ) -> bool {
        self.ledger
            .wait_for_source_spool_change_for(generation, timeout)
    }

    /// Async counterpart to [`Self::wait_for_source_spool_change_while`].
    pub(crate) async fn wait_for_source_spool_change_async_while<F>(
        &self,
        generation: u64,
        work_generation: u64,
        closing: &tokio::sync::Notify,
        should_wait: F,
    ) -> bool
    where
        F: Fn() -> bool,
    {
        self.ledger
            .wait_for_source_spool_change_async_while(
                generation,
                Some(work_generation),
                closing,
                should_wait,
            )
            .await
    }

    #[cfg(test)]
    pub(crate) fn source_spool_waiter_count(&self) -> u64 {
        self.ledger.source_spool_waiter_count()
    }
}

/// Unused logical WAL and source-spool frame credits reclaimed together with
/// buffer memory when a durable frontier retires.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct WalV7DurableRetirementCredits {
    logical_wal_bytes: u64,
    source_spool_bytes: u64,
}

impl WalV7DurableRetirementCredits {
    fn from_frame_counts(frontier_frames: u64, data_frames: u64, frame_source_credit: u64) -> Self {
        let total_frames = frontier_frames.saturating_add(data_frames);
        Self {
            logical_wal_bytes: total_frames.saturating_mul(WAL_V7_FRAME_LEN as u64),
            source_spool_bytes: total_frames.saturating_mul(frame_source_credit),
        }
    }

    fn is_empty(self) -> bool {
        self.logical_wal_bytes == 0 && self.source_spool_bytes == 0
    }

    fn has_source_spool_credit(self) -> bool {
        self.source_spool_bytes > 0
    }
}

/// Execution path taken by [`WalV7OwnedBatchReservation::retire_durable`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WalV7DurableRetirementPath {
    ConsolidatedFastPath,
    PinnedFallback,
}

/// Bench-only diagnostics captured while retiring a durable reservation batch.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct WalV7DurableBatchRetirementDiag {
    pub(crate) owner_batch_count: u64,
    /// Buckets: `0: 1`, `1: 2..=4`, `2: 5..=8`, `3: 9..=16`,
    /// `4: 17..=32`, `5: 33..=64`, `6: 65..=128`, `7: 129+`.
    pub(crate) owner_batch_len_hist: [u64; 8],
    pub(crate) batch_ops_spills: u64,
    /// Number of times the reusable `batch_ops` scratch buffer grew its heap capacity.
    pub(crate) batch_ops_grows: u64,
    /// Always `0` after removing the intermediate `items` repack buffer.
    pub(crate) items_spills: u64,
    pub(crate) owner_switches: u64,
    pub(crate) ledger_entries: u64,
}

#[cfg(feature = "bench")]
fn owner_batch_len_bucket(len: usize) -> usize {
    match len {
        0 | 1 => 0,
        2..=4 => 1,
        5..=8 => 2,
        9..=16 => 3,
        17..=32 => 4,
        33..=64 => 5,
        65..=128 => 6,
        _ => 7,
    }
}

/// Counts of fast-path vs pinned-fallback reservations retired by
/// [`WalV7OwnedBatchReservation::retire_durable_batch`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct WalV7DurableBatchRetirementCounts {
    pub(crate) consolidated_fast_path: u64,
    pub(crate) pinned_fallback: u64,
    #[cfg(feature = "bench")]
    pub(crate) diag: WalV7DurableBatchRetirementDiag,
}

/// Reusable worker-owned scratch storage for durable reservation retirement.
#[derive(Default)]
pub(crate) struct WalV7RetirementScratch {
    batch_ops: Vec<(WalV7BatchOperation, WalV7DurableRetirementCredits)>,
}

impl WalV7RetirementScratch {
    pub(crate) fn clear(&mut self) {
        self.batch_ops.clear();
    }

    #[cfg(test)]
    pub(crate) fn capacity(&self) -> usize {
        self.batch_ops.capacity()
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.batch_ops.is_empty()
    }
}

struct ClearVecGuard<'a, T>(&'a mut Vec<T>);

impl<T> Drop for ClearVecGuard<'_, T> {
    fn drop(&mut self) {
        self.0.clear();
    }
}

impl WalV7OwnedBatchReservation {
    /// Mark the reservation persistent immediately after coordinates advance.
    pub(crate) fn mark_admitted(&mut self) {
        self.operation.admitted.store(true, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn is_admitted(&self) -> bool {
        self.operation.admitted.load(Ordering::Acquire)
    }

    pub(crate) fn pin_buffer(&self) -> WalV7BatchBufferPin {
        WalV7BatchBufferPin {
            _operation: Arc::clone(&self.operation),
        }
    }

    /// Retire this ticket's unused marker credit after a coalesced frontier
    /// has durably consumed another ticket's reserved marker frame.
    pub(crate) fn release_unused_frontier_credit(&mut self) -> Result<(), WalV7ReservationError> {
        if !self.operation.admitted.load(Ordering::Acquire) {
            return Err(WalV7ReservationError::ReservationMismatch);
        }
        if !self.frontier_credit_held {
            return Ok(());
        }
        self.operation
            .owner
            .release_frontier_credit(self.operation.id, self.frontier_source_credit)?;
        self.frontier_credit_held = false;

        Ok(())
    }

    /// Retire the coordinator's operation ownership after I/O and hashing.
    /// Any remaining buffer pin defers transient retirement until that DATA
    /// allocation is released. Persistent charges remain in the image owner.
    pub(crate) fn finish_after_io(self) -> Result<(), WalV7ReservationError> {
        if !self.operation.admitted.load(Ordering::Acquire) {
            return Err(WalV7ReservationError::ReservationMismatch);
        }

        match Arc::try_unwrap(self.operation) {
            Ok(operation) => operation.finish(),
            Err(operation) => {
                drop(operation);
                Ok(())
            }
        }
    }

    /// Consolidate unused frontier credit release, buffer memory release,
    /// active operation retirement, and waiter notification into one owner/ledger
    /// critical section when no buffer pins remain. Falls back to the pinned
    /// path when a DATA buffer pin is still held.
    pub(crate) fn retire_durable(
        self,
        release_unused_frontier_credit: bool,
    ) -> Result<WalV7DurableRetirementPath, WalV7ReservationError> {
        if !self.operation.admitted.load(Ordering::Acquire) {
            return Err(WalV7ReservationError::ReservationMismatch);
        }
        let frontier_credit_held = self.frontier_credit_held;
        let frontier_source_credit = self.frontier_source_credit;
        match Arc::try_unwrap(self.operation) {
            Ok(mut operation) => {
                let credits = WalV7DurableRetirementCredits::from_frame_counts(
                    u64::from(release_unused_frontier_credit && frontier_credit_held),
                    0,
                    frontier_source_credit,
                );
                let result = operation.owner.finish_durable_batch(operation.id, credits);
                operation.finished = true;
                result.map(|()| WalV7DurableRetirementPath::ConsolidatedFastPath)
            }
            Err(operation) => {
                let mut pinned = Self {
                    operation,
                    frontier_credit_held,
                    frontier_source_credit,
                };
                if release_unused_frontier_credit {
                    pinned.release_unused_frontier_credit()?;
                }
                pinned
                    .finish_after_io()
                    .map(|()| WalV7DurableRetirementPath::PinnedFallback)
            }
        }
    }

    /// Batch-retire durable reservations under one owner lock and one ledger
    /// lock per contiguous same-owner fast-path group, falling back per-item
    /// when a DATA buffer pin is still held. Return successful counts even
    /// when an error occurred while retiring the batch.
    pub(crate) fn retire_durable_batch(
        reservations: impl IntoIterator<Item = (Self, bool)>,
    ) -> (
        WalV7DurableBatchRetirementCounts,
        Result<(), WalV7ReservationError>,
    ) {
        Self::retire_durable_batch_with_data_credits(reservations.into_iter().map(
            |(reservation, release_unused_frontier_credit)| {
                (reservation, release_unused_frontier_credit, false)
            },
        ))
    }

    /// Batch-retire durable reservations, optionally reclaiming both unused
    /// FRONTIER credits and unused single-frame DATA credits (for interior
    /// tickets of a packed `PackedData` page) in the same ledger lock
    /// acquisition while leaving `seal_index_bytes` untouched.
    pub(crate) fn retire_durable_batch_with_data_credits(
        reservations: impl IntoIterator<Item = (Self, bool, bool)>,
    ) -> (
        WalV7DurableBatchRetirementCounts,
        Result<(), WalV7ReservationError>,
    ) {
        Self::retire_durable_batch_with_data_credits_using_scratch(
            reservations,
            &mut WalV7RetirementScratch::default(),
        )
    }

    /// Batch-retire durable reservations using caller-owned reusable scratch storage.
    pub(crate) fn retire_durable_batch_with_data_credits_using_scratch(
        reservations: impl IntoIterator<Item = (Self, bool, bool)>,
        scratch: &mut WalV7RetirementScratch,
    ) -> (
        WalV7DurableBatchRetirementCounts,
        Result<(), WalV7ReservationError>,
    ) {
        let mut counts = WalV7DurableBatchRetirementCounts::default();
        scratch.clear();
        let batch_ops = ClearVecGuard(&mut scratch.batch_ops);
        #[cfg(feature = "bench")]
        let mut prev_cap = batch_ops.0.capacity();
        #[cfg(feature = "bench")]
        let mut batch_ops_grows = 0_u64;
        let mut first_error = None;
        let mut record_err = |err: WalV7ReservationError| {
            if first_error.is_none() {
                first_error = Some(err);
            }
        };

        let iter = reservations.into_iter();
        let mut initial_reserve_hint = iter.size_hint().0;

        for (reservation, release_unused_frontier_credit, release_unused_data_credit) in iter {
            if !reservation.operation.admitted.load(Ordering::Acquire) {
                // Dropping the unadmitted reservation rolls back its pre-admission
                // charge; keep processing queued and remaining reservations so
                // their unused frontier credits are never leaked.
                record_err(WalV7ReservationError::ReservationMismatch);
                continue;
            }
            let frontier_credit_held = reservation.frontier_credit_held;
            let frontier_source_credit = reservation.frontier_source_credit;
            let release_frontier = release_unused_frontier_credit && frontier_credit_held;
            let credits = WalV7DurableRetirementCredits::from_frame_counts(
                u64::from(release_frontier),
                u64::from(release_unused_data_credit),
                frontier_source_credit,
            );
            match Arc::try_unwrap(reservation.operation) {
                Ok(operation) => {
                    if initial_reserve_hint > 0 {
                        let needed = initial_reserve_hint;
                        initial_reserve_hint = 0;
                        if needed > batch_ops.0.capacity() {
                            batch_ops.0.reserve(needed);
                            #[cfg(feature = "bench")]
                            if batch_ops.0.capacity() > prev_cap {
                                batch_ops_grows += 1;
                                prev_cap = batch_ops.0.capacity();
                            }
                        }
                    }
                    if batch_ops
                        .0
                        .first()
                        .is_some_and(|(first, _)| !Arc::ptr_eq(&first.owner, &operation.owner))
                    {
                        #[cfg(feature = "bench")]
                        {
                            counts.diag.owner_switches += 1;
                        }
                        if let Err(err) = flush_durable_batch(batch_ops.0, &mut counts) {
                            record_err(err);
                        }
                    }
                    batch_ops.0.push((operation, credits));
                    #[cfg(feature = "bench")]
                    if batch_ops.0.capacity() > prev_cap {
                        batch_ops_grows += 1;
                        prev_cap = batch_ops.0.capacity();
                    }
                }
                Err(operation) => {
                    if let Err(err) = flush_durable_batch(batch_ops.0, &mut counts) {
                        record_err(err);
                    }
                    let mut pinned = Self {
                        operation,
                        frontier_credit_held,
                        frontier_source_credit,
                    };
                    let credit_result = if !credits.is_empty() {
                        let res = pinned
                            .operation
                            .owner
                            .release_unused_frame_credits(pinned.operation.id, credits);
                        if res.is_ok() && release_frontier {
                            pinned.frontier_credit_held = false;
                        }
                        res
                    } else {
                        Ok(())
                    };
                    let finish_result = pinned.finish_after_io();
                    match credit_result.and(finish_result) {
                        Ok(()) => counts.pinned_fallback += 1,
                        Err(err) => record_err(err),
                    }
                }
            }
        }

        if let Err(err) = flush_durable_batch(batch_ops.0, &mut counts) {
            record_err(err);
        }
        #[cfg(feature = "bench")]
        {
            counts.diag.batch_ops_grows += batch_ops_grows;
        }
        (counts, first_error.map_or(Ok(()), Err))
    }
}

fn flush_durable_batch(
    batch_ops: &mut Vec<(WalV7BatchOperation, WalV7DurableRetirementCredits)>,
    counts: &mut WalV7DurableBatchRetirementCounts,
) -> Result<(), WalV7ReservationError> {
    if batch_ops.is_empty() {
        return Ok(());
    }
    let owner = Arc::clone(&batch_ops[0].0.owner);
    let batch_len = batch_ops.len();
    let (finished, result) =
        owner.finish_durable_batches(batch_ops.iter().map(|(op, credits)| (op.id, *credits)));
    counts.consolidated_fast_path += finished;
    #[cfg(feature = "bench")]
    {
        counts.diag.owner_batch_count += 1;
        counts.diag.owner_batch_len_hist[owner_batch_len_bucket(batch_len)] += 1;
        counts.diag.ledger_entries += batch_len as u64;
    }
    #[cfg(not(feature = "bench"))]
    let _ = batch_len;
    for (op, _) in batch_ops.iter_mut() {
        op.finished = true;
    }
    batch_ops.clear();
    result
}

impl WalV7BatchOperation {
    fn finish(mut self) -> Result<(), WalV7ReservationError> {
        let result = self
            .owner
            .finish_batch_operation(self.id, self.admitted.load(Ordering::Acquire));
        self.finished = true;

        result
    }
}

impl Drop for WalV7BatchOperation {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        // Only the last coordinator/buffer owner retires this operation.
        // A leaked DATA allocation retains its pin and therefore its charge.
        let _ = self
            .owner
            .finish_batch_operation(self.id, self.admitted.load(Ordering::Acquire));
    }
}

impl Drop for WalV7OwnedPreparationReservation {
    fn drop(&mut self) {
        // Release the temporary ledger token before allowing image retirement.
        drop(self.reservation.take());
        if !self.holds_source_spool {
            return;
        }
        let (_owner_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.owner.state, MutexLockKind::ReservationOwner);
        if let Some(active_preparations) = state.active_source_spool_preparations.checked_sub(1) {
            state.active_source_spool_preparations = active_preparations;
        } else {
            debug_assert!(false, "v7 preparation-operation accounting underflow");
        }
        release_retired_reservations(&mut state);
        drop(state);
        self.owner.ledger.notify_source_spool_work_finished();
    }
}

impl WalV7OwnedPreparationReservation {
    /// Retire only the temporary-memory part of this preparation reservation.
    /// Persistent source-spool bytes stay charged until the guard is dropped.
    pub(crate) fn release_buffer_memory(&mut self) -> Result<(), WalV7ReservationError> {
        let Some(reservation) = self.reservation.as_mut() else {
            return Ok(());
        };

        self.owner.ledger.release_buffer_memory(reservation)
    }

    /// Detach the temporary-memory charge on this reservation into a standalone
    /// token so callers can release it independently of `source_spool_bytes`.
    pub(crate) fn split_buffer_memory(
        &mut self,
    ) -> Result<Option<WalV7Reservation>, WalV7ReservationError> {
        let Some(reservation) = self.reservation.as_mut() else {
            return Ok(None);
        };

        let split = self.owner.ledger.split_buffer_memory(reservation)?;
        if !reservation.active {
            self.reservation = None;
        }
        Ok(split)
    }

    /// Atomically shrink the temporary-memory charge on this reservation down
    /// to `keep_buffer_memory_bytes`, releasing any excess back to the ledger.
    pub(crate) fn shrink_buffer_memory(
        &mut self,
        keep_buffer_memory_bytes: u64,
    ) -> Result<(), WalV7ReservationError> {
        let Some(reservation) = self.reservation.as_mut() else {
            return Ok(());
        };

        self.owner
            .ledger
            .shrink_buffer_memory(reservation, keep_buffer_memory_bytes)
    }
}

fn release_retired_reservations(state: &mut WalV7ReservationOwnerState) -> bool {
    if !state.retired || state.active_batch_operations != 0 {
        return false;
    }

    // Preparers own separate tokens and do not retain a reclaimed image's quota.
    // Update the ledger under the owner lock so concurrent cleanup cannot return
    // early. The caller handles notification after unlocking.
    let mut source_spool_released = false;
    state.durable_retained_id = None;
    for (_, mut reservation) in std::mem::take(&mut state.reservations) {
        if reservation.active {
            reservation.active = false;
            if let Ok(released) =
                release_reservation_charge(&reservation.ledger, reservation.id, reservation.charge)
            {
                source_spool_released |= released;
            }
        }
    }
    source_spool_released
}

impl WalV7ResourceLedger {
    pub(crate) fn new(limits: WalV7ResourceLimits) -> Result<Self, WalV7ReservationError> {
        Self::new_with_maintenance_buffer_reserve(limits, 0)
    }

    /// Construct a ledger with buffer capacity protected for bounded
    /// maintenance work such as sealing an Active WAL during rotation.
    pub(crate) fn new_with_maintenance_buffer_reserve(
        limits: WalV7ResourceLimits,
        maintenance_buffer_memory_reserve: u64,
    ) -> Result<Self, WalV7ReservationError> {
        Self::new_inner(limits, maintenance_buffer_memory_reserve, 0)
    }

    /// Construct a ledger with both maintenance buffer memory and explicit
    /// four-category V9 source-spool headroom protected from ordinary
    /// foreground writes (RFC 042 §4).
    pub(crate) fn new_with_maintenance_and_v9_spool_headroom(
        limits: WalV7ResourceLimits,
        maintenance_buffer_memory_reserve: u64,
        headroom: crate::pitr::backpressure::V9SpoolHeadroom,
    ) -> Result<Self, WalV7ReservationError> {
        headroom
            .validate()
            .map_err(|_| WalV7ReservationError::InvalidLimits)?;
        let total_headroom = headroom
            .total_bytes()
            .map_err(|_| WalV7ReservationError::InvalidLimits)?;
        if total_headroom >= limits.max_source_spool_bytes {
            return Err(WalV7ReservationError::InvalidLimits);
        }

        Self::new_inner(limits, maintenance_buffer_memory_reserve, total_headroom)
    }

    fn new_inner(
        limits: WalV7ResourceLimits,
        maintenance_buffer_memory_reserve: u64,
        v9_source_spool_headroom: u64,
    ) -> Result<Self, WalV7ReservationError> {
        if limits.max_logical_wal_bytes == 0
            || limits.max_source_spool_bytes == 0
            || limits.max_recovery_workspace_bytes > limits.max_source_spool_bytes
            || v9_source_spool_headroom >= limits.max_source_spool_bytes
            || maintenance_buffer_memory_reserve > limits.max_buffer_memory_bytes
        {
            return Err(WalV7ReservationError::InvalidLimits);
        }

        Ok(Self {
            inner: Arc::new(WalV7ResourceLedgerInner {
                limits,
                maintenance_buffer_memory_reserve,
                v9_source_spool_headroom,
                #[cfg(test)]
                test_max_seal_index_bytes: AtomicU64::new(u64::MAX),
                state: Mutex::new(LedgerState {
                    next_id: 1,
                    charged: WalV7ResourceCharge::default(),
                    reservations: AHashMap::new(),
                    source_spool_generation: 0,
                    source_spool_work_generation: 0,
                }),
                source_spool_changed: Condvar::new(),
                async_source_spool_changed: tokio::sync::Notify::new(),
                #[cfg(test)]
                source_spool_waiters: AtomicU64::new(0),
            }),
        })
    }

    pub(crate) fn v9_source_spool_headroom(&self) -> u64 {
        self.inner.v9_source_spool_headroom
    }

    pub(crate) fn effective_foreground_source_spool_limit(&self) -> u64 {
        self.inner
            .limits
            .max_source_spool_bytes
            .saturating_sub(self.inner.v9_source_spool_headroom)
    }

    /// Atomically charge every resource before a caller assigns WAL coordinates.
    pub(crate) fn reserve(
        &self,
        charge: WalV7ResourceCharge,
    ) -> Result<WalV7Reservation, WalV7ReservationError> {
        self.reserve_with_priority(charge, false)
    }

    pub(crate) fn reserve_maintenance(
        &self,
        charge: WalV7ResourceCharge,
    ) -> Result<WalV7Reservation, WalV7ReservationError> {
        self.reserve_with_priority(charge, true)
    }

    fn reserve_with_priority(
        &self,
        charge: WalV7ResourceCharge,
        maintenance: bool,
    ) -> Result<WalV7Reservation, WalV7ReservationError> {
        if charge.is_empty() {
            return Err(WalV7ReservationError::EmptyReservation);
        }

        let (_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedgerAdmission);
        self.reserve_with_priority_locked(&mut state, charge, maintenance)
    }

    fn reserve_with_priority_locked(
        &self,
        state: &mut LedgerState,
        charge: WalV7ResourceCharge,
        maintenance: bool,
    ) -> Result<WalV7Reservation, WalV7ReservationError> {
        let next = state
            .charged
            .checked_add(charge)
            .ok_or(WalV7ReservationError::ArithmeticOverflow)?;
        self.check_charge_limits(next, maintenance, state.source_spool_generation)?;
        let next_id = state
            .next_id
            .checked_add(1)
            .ok_or(WalV7ReservationError::ReservationIdExhausted)?;
        let id = state.next_id;

        state.next_id = next_id;
        Ok(self.register_reservation(state, id, charge, next))
    }

    fn register_reservation(
        &self,
        state: &mut LedgerState,
        id: u64,
        charge: WalV7ResourceCharge,
        next: WalV7ResourceCharge,
    ) -> WalV7Reservation {
        state.charged = next;
        let previous = state.reservations.insert(id, charge);
        debug_assert!(previous.is_none());

        WalV7Reservation {
            id,
            charge,
            ledger: Arc::clone(&self.inner),
            active: true,
        }
    }

    fn check_charge_limits(
        &self,
        next: WalV7ResourceCharge,
        maintenance: bool,
        source_spool_generation: u64,
    ) -> Result<(), WalV7ReservationError> {
        if next.logical_wal_bytes > self.inner.limits.max_logical_wal_bytes {
            return Err(WalV7ReservationError::LogicalWalLimit);
        }
        let source_spool_limit = if maintenance {
            self.inner.limits.max_source_spool_bytes
        } else {
            self.inner
                .limits
                .max_source_spool_bytes
                .saturating_sub(self.inner.v9_source_spool_headroom)
        };
        if next
            .source_spool_bytes
            .checked_add(next.recovery_workspace_bytes)
            .ok_or(WalV7ReservationError::ArithmeticOverflow)?
            > source_spool_limit
        {
            return Err(WalV7ReservationError::SourceSpoolLimit {
                generation: source_spool_generation,
            });
        }
        if next.recovery_workspace_bytes > self.inner.limits.max_recovery_workspace_bytes {
            return Err(WalV7ReservationError::RecoveryWorkspaceLimit);
        }
        let buffer_limit = if maintenance {
            self.inner.limits.max_buffer_memory_bytes
        } else {
            self.inner.limits.max_buffer_memory_bytes - self.inner.maintenance_buffer_memory_reserve
        };
        if next.buffer_memory_bytes > buffer_limit {
            return Err(WalV7ReservationError::BufferMemoryLimit);
        }
        let max_seal_index_bytes = self.inner.limits.max_seal_index_bytes;
        #[cfg(test)]
        let max_seal_index_bytes =
            max_seal_index_bytes.min(self.inner.test_max_seal_index_bytes.load(Ordering::Acquire));
        if next.seal_index_bytes > max_seal_index_bytes {
            return Err(WalV7ReservationError::SealIndexLimit);
        }
        Ok(())
    }

    /// Reserve the worst-case resources for one framed DATA batch before its
    /// caller assigns a ticket or file offset.
    ///
    /// The reservation includes all fixed-size DATA frames, one FRONTIER
    /// frame, logical-batch and DATA/FRONTIER write-buffer memory, and one
    /// first-DATA seal-index entry. FRONTIER reservations are per admitted batch even when a later
    /// group commit coalesces several batches into one marker.
    /// `encoded_batch_bytes` includes the logical batch header and entry stream.
    /// The caller must validate batch contents and reserve any additional
    /// maintenance resources before assigning WAL coordinates.
    ///
    /// # Errors
    /// Returns an error for lengths outside the wire envelope, accounting
    /// overflow, or a resource limit exceeded. Rejection changes no charges.
    pub(crate) fn reserve_batch(
        &self,
        encoded_batch_bytes: u64,
    ) -> Result<WalV7Reservation, WalV7ReservationError> {
        self.reserve(WalV7ResourceCharge::for_batch(encoded_batch_bytes)?)
    }

    /// Atomically retire a reservation's buffer charge after its buffers are
    /// safe to release. Persistent resource charges remain owned by the token.
    /// Repeating this operation on a live token with no buffers is harmless.
    ///
    /// # Errors
    /// Rejects foreign, retired, or mismatched tokens without changing charges.
    pub(crate) fn release_buffer_memory(
        &self,
        reservation: &mut WalV7Reservation,
    ) -> Result<(), WalV7ReservationError> {
        let (_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedgerRetire);
        self.release_buffer_memory_locked(&mut state, reservation)
    }

    fn release_buffer_memory_locked(
        &self,
        state: &mut LedgerState,
        reservation: &mut WalV7Reservation,
    ) -> Result<(), WalV7ReservationError> {
        if !Arc::ptr_eq(&reservation.ledger, &self.inner) {
            return Err(WalV7ReservationError::ForeignReservation);
        }
        let issued_charge = state
            .reservations
            .get(&reservation.id)
            .copied()
            .ok_or(WalV7ReservationError::UnknownReservation)?;
        if issued_charge != reservation.charge {
            return Err(WalV7ReservationError::ReservationMismatch);
        }
        if issued_charge.buffer_memory_bytes == 0 {
            return Ok(());
        }
        let retired = WalV7ResourceCharge {
            buffer_memory_bytes: issued_charge.buffer_memory_bytes,
            ..WalV7ResourceCharge::default()
        };
        let retained = WalV7ResourceCharge {
            buffer_memory_bytes: 0,
            ..issued_charge
        };
        let next = state
            .charged
            .checked_sub(retired)
            .ok_or(WalV7ReservationError::AccountingUnderflow)?;

        if retained.is_empty() {
            state.reservations.remove(&reservation.id);
            reservation.active = false;
        } else {
            state.reservations.insert(reservation.id, retained);
        }
        state.charged = next;
        reservation.charge = retained;

        Ok(())
    }

    /// Atomically split `buffer_memory_bytes` out of `reservation` into a new
    /// standalone token without changing `state.charged`.
    pub(crate) fn split_buffer_memory(
        &self,
        reservation: &mut WalV7Reservation,
    ) -> Result<Option<WalV7Reservation>, WalV7ReservationError> {
        if !Arc::ptr_eq(&reservation.ledger, &self.inner) {
            return Err(WalV7ReservationError::ForeignReservation);
        }
        let (_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedger);
        let issued_charge = state
            .reservations
            .get(&reservation.id)
            .copied()
            .ok_or(WalV7ReservationError::UnknownReservation)?;
        if issued_charge != reservation.charge {
            return Err(WalV7ReservationError::ReservationMismatch);
        }
        if issued_charge.buffer_memory_bytes == 0 {
            return Ok(None);
        }
        let next_id = state
            .next_id
            .checked_add(1)
            .ok_or(WalV7ReservationError::ReservationIdExhausted)?;
        let split_charge = WalV7ResourceCharge {
            buffer_memory_bytes: issued_charge.buffer_memory_bytes,
            ..WalV7ResourceCharge::default()
        };
        let retained = WalV7ResourceCharge {
            buffer_memory_bytes: 0,
            ..issued_charge
        };
        let id = state.next_id;
        state.next_id = next_id;
        if retained.is_empty() {
            state.reservations.remove(&reservation.id);
            reservation.active = false;
        } else {
            state.reservations.insert(reservation.id, retained);
        }
        state.reservations.insert(id, split_charge);
        reservation.charge = retained;

        Ok(Some(WalV7Reservation {
            id,
            charge: split_charge,
            ledger: Arc::clone(&self.inner),
            active: true,
        }))
    }

    /// Atomically split `seal_index_bytes` out of `reservation` into a new
    /// standalone token without changing `state.charged`.
    pub(crate) fn split_seal_index(
        &self,
        reservation: &mut WalV7Reservation,
    ) -> Result<Option<WalV7Reservation>, WalV7ReservationError> {
        if !Arc::ptr_eq(&reservation.ledger, &self.inner) {
            return Err(WalV7ReservationError::ForeignReservation);
        }
        let (_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedger);
        let issued_charge = state
            .reservations
            .get(&reservation.id)
            .copied()
            .ok_or(WalV7ReservationError::UnknownReservation)?;
        if issued_charge != reservation.charge {
            return Err(WalV7ReservationError::ReservationMismatch);
        }
        if issued_charge.seal_index_bytes == 0 {
            return Ok(None);
        }
        let next_id = state
            .next_id
            .checked_add(1)
            .ok_or(WalV7ReservationError::ReservationIdExhausted)?;
        let split_charge = WalV7ResourceCharge {
            seal_index_bytes: issued_charge.seal_index_bytes,
            ..WalV7ResourceCharge::default()
        };
        let retained = WalV7ResourceCharge {
            seal_index_bytes: 0,
            ..issued_charge
        };
        let id = state.next_id;
        state.next_id = next_id;
        if retained.is_empty() {
            state.reservations.remove(&reservation.id);
            reservation.active = false;
        } else {
            state.reservations.insert(reservation.id, retained);
        }
        state.reservations.insert(id, split_charge);
        reservation.charge = retained;

        Ok(Some(WalV7Reservation {
            id,
            charge: split_charge,
            ledger: Arc::clone(&self.inner),
            active: true,
        }))
    }

    /// Atomically reduce a reservation's buffer-memory charge down to
    /// `keep_buffer_memory_bytes`, releasing the excess immediately.
    pub(crate) fn shrink_buffer_memory(
        &self,
        reservation: &mut WalV7Reservation,
        keep_buffer_memory_bytes: u64,
    ) -> Result<(), WalV7ReservationError> {
        if !Arc::ptr_eq(&reservation.ledger, &self.inner) {
            return Err(WalV7ReservationError::ForeignReservation);
        }
        let (_ledger_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedger);
        let issued_charge = state
            .reservations
            .get(&reservation.id)
            .copied()
            .ok_or(WalV7ReservationError::UnknownReservation)?;
        if issued_charge != reservation.charge {
            return Err(WalV7ReservationError::ReservationMismatch);
        }
        if keep_buffer_memory_bytes >= issued_charge.buffer_memory_bytes {
            return Ok(());
        }
        let release_bytes = issued_charge
            .buffer_memory_bytes
            .saturating_sub(keep_buffer_memory_bytes);
        let retired = WalV7ResourceCharge {
            buffer_memory_bytes: release_bytes,
            ..WalV7ResourceCharge::default()
        };
        let retained = WalV7ResourceCharge {
            buffer_memory_bytes: keep_buffer_memory_bytes,
            ..issued_charge
        };
        let next = state
            .charged
            .checked_sub(retired)
            .ok_or(WalV7ReservationError::AccountingUnderflow)?;

        if retained.is_empty() {
            state.reservations.remove(&reservation.id);
            reservation.active = false;
        } else {
            state.reservations.insert(reservation.id, retained);
        }
        state.charged = next;
        reservation.charge = retained;

        Ok(())
    }

    /// Retire a reservation's logical WAL quota after durable archive
    /// publication. Physical source-spool and seal-index charges remain owned
    /// by the token until durable local cleanup.
    pub(crate) fn release_logical_wal_bytes(
        &self,
        reservation: &mut WalV7Reservation,
    ) -> Result<(), WalV7ReservationError> {
        if !Arc::ptr_eq(&reservation.ledger, &self.inner) {
            return Err(WalV7ReservationError::ForeignReservation);
        }
        let (_ledger_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedger);
        let issued_charge = state
            .reservations
            .get(&reservation.id)
            .copied()
            .ok_or(WalV7ReservationError::UnknownReservation)?;
        if issued_charge != reservation.charge {
            return Err(WalV7ReservationError::ReservationMismatch);
        }
        if issued_charge.logical_wal_bytes == 0 {
            return Ok(());
        }
        let retired = WalV7ResourceCharge {
            logical_wal_bytes: issued_charge.logical_wal_bytes,
            ..WalV7ResourceCharge::default()
        };
        let retained = WalV7ResourceCharge {
            logical_wal_bytes: 0,
            ..issued_charge
        };
        let next = state
            .charged
            .checked_sub(retired)
            .ok_or(WalV7ReservationError::AccountingUnderflow)?;

        if retained.is_empty() {
            state.reservations.remove(&reservation.id);
            reservation.active = false;
        } else {
            state.reservations.insert(reservation.id, retained);
        }
        state.charged = next;
        reservation.charge = retained;

        Ok(())
    }

    /// Release source-spool coverage from a retained preallocation window.
    pub(crate) fn release_source_spool_bytes(
        &self,
        reservation: &mut WalV7Reservation,
        bytes: u64,
    ) -> Result<(), WalV7ReservationError> {
        if !Arc::ptr_eq(&reservation.ledger, &self.inner) {
            return Err(WalV7ReservationError::ForeignReservation);
        }
        if bytes == 0 {
            return Ok(());
        }

        let (_ledger_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedger);
        let issued_charge = state
            .reservations
            .get(&reservation.id)
            .copied()
            .ok_or(WalV7ReservationError::UnknownReservation)?;
        if issued_charge != reservation.charge {
            return Err(WalV7ReservationError::ReservationMismatch);
        }
        let retired = WalV7ResourceCharge {
            source_spool_bytes: bytes,
            ..WalV7ResourceCharge::default()
        };
        let retained = issued_charge
            .checked_sub(retired)
            .ok_or(WalV7ReservationError::AccountingUnderflow)?;
        let next = state
            .charged
            .checked_sub(retired)
            .ok_or(WalV7ReservationError::AccountingUnderflow)?;

        if retained.is_empty() {
            state.reservations.remove(&reservation.id);
            reservation.active = false;
        } else {
            state.reservations.insert(reservation.id, retained);
        }
        state.charged = next;
        reservation.charge = retained;
        state.source_spool_generation = state.source_spool_generation.wrapping_add(1);
        drop(state);
        self.inner.source_spool_changed.notify_all();
        self.inner.async_source_spool_changed.notify_waiters();

        Ok(())
    }

    fn release_unused_frame_credits(
        &self,
        reservation: &mut WalV7Reservation,
        credits: WalV7DurableRetirementCredits,
    ) -> Result<(), WalV7ReservationError> {
        if !Arc::ptr_eq(&reservation.ledger, &self.inner) {
            return Err(WalV7ReservationError::ForeignReservation);
        }
        let (_ledger_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedgerRetire);
        let issued_charge = state
            .reservations
            .get(&reservation.id)
            .copied()
            .ok_or(WalV7ReservationError::UnknownReservation)?;
        if issued_charge != reservation.charge {
            return Err(WalV7ReservationError::ReservationMismatch);
        }
        let retired = WalV7ResourceCharge {
            logical_wal_bytes: credits.logical_wal_bytes,
            source_spool_bytes: credits.source_spool_bytes,
            ..WalV7ResourceCharge::default()
        };
        let retained = issued_charge
            .checked_sub(retired)
            .ok_or(WalV7ReservationError::AccountingUnderflow)?;
        let next = state
            .charged
            .checked_sub(retired)
            .ok_or(WalV7ReservationError::AccountingUnderflow)?;
        state.reservations.insert(reservation.id, retained);
        state.charged = next;
        reservation.charge = retained;
        if credits.has_source_spool_credit() {
            state.source_spool_generation = state.source_spool_generation.wrapping_add(1);
        }
        drop(state);
        if credits.has_source_spool_credit() {
            self.inner.source_spool_changed.notify_all();
            self.inner.async_source_spool_changed.notify_waiters();
        }

        Ok(())
    }

    fn finish_durable_batches(
        &self,
        owner_reservations: &mut AHashMap<u64, WalV7Reservation>,
        durable_retained_id: &mut Option<u64>,
        items: impl IntoIterator<
            Item = (u64, WalV7DurableRetirementCredits),
            IntoIter: ExactSizeIterator,
        >,
    ) -> (u64, Result<(), WalV7ReservationError>) {
        struct CachedAnchor {
            id: u64,
            charge: WalV7ResourceCharge,
            dirty: bool,
        }

        fn flush_anchor(
            cached_anchor: &mut Option<CachedAnchor>,
            owner_reservations: &mut AHashMap<u64, WalV7Reservation>,
            ledger_reservations: &mut AHashMap<u64, WalV7ResourceCharge>,
        ) {
            if let Some(anchor) = cached_anchor.as_mut()
                && anchor.dirty
            {
                if let Some(ledger_charge) = ledger_reservations.get_mut(&anchor.id) {
                    *ledger_charge = anchor.charge;
                }
                if let Some(owner_res) = owner_reservations.get_mut(&anchor.id) {
                    owner_res.charge = anchor.charge;
                }
                anchor.dirty = false;
            }
        }

        let items = items.into_iter();
        if items.len() == 0 {
            return (0, Ok(()));
        }
        let (_ledger_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedgerRetire);
        let LedgerState {
            charged,
            reservations: ledger_reservations,
            source_spool_generation,
            source_spool_work_generation,
            ..
        } = &mut *state;

        let mut cached_anchor = (*durable_retained_id).and_then(|anchor_id| {
            let ledger_charge = ledger_reservations.get(&anchor_id).copied()?;
            let owner_charge = owner_reservations.get(&anchor_id)?.charge;
            (owner_charge == ledger_charge).then_some(CachedAnchor {
                id: anchor_id,
                charge: ledger_charge,
                dirty: false,
            })
        });

        let mut finished = 0;
        let mut first_error = None;
        let mut record_err = |err: WalV7ReservationError| {
            if first_error.is_none() {
                first_error = Some(err);
            }
        };
        let mut any_source_spool_credit = false;

        for (id, credits) in items {
            if cached_anchor.as_ref().is_some_and(|a| a.id == id) {
                flush_anchor(&mut cached_anchor, owner_reservations, ledger_reservations);
                cached_anchor = None;
            }

            let Entry::Occupied(mut owner_entry) = owner_reservations.entry(id) else {
                record_err(WalV7ReservationError::UnknownReservation);
                continue;
            };
            let (reservation_id, reservation_charge) = {
                let reservation = owner_entry.get();
                if !Arc::ptr_eq(&reservation.ledger, &self.inner) {
                    record_err(WalV7ReservationError::ForeignReservation);
                    continue;
                }
                (reservation.id, reservation.charge)
            };
            let Entry::Occupied(mut ledger_entry) = ledger_reservations.entry(reservation_id)
            else {
                record_err(WalV7ReservationError::UnknownReservation);
                continue;
            };
            let issued_charge = *ledger_entry.get();
            if issued_charge != reservation_charge {
                record_err(WalV7ReservationError::ReservationMismatch);
                continue;
            }

            let retired = WalV7ResourceCharge {
                logical_wal_bytes: credits.logical_wal_bytes,
                source_spool_bytes: credits.source_spool_bytes,
                buffer_memory_bytes: issued_charge.buffer_memory_bytes,
                ..WalV7ResourceCharge::default()
            };
            let Some((retained, next)) = issued_charge
                .checked_sub(retired)
                .and_then(|retained| charged.checked_sub(retired).map(|next| (retained, next)))
            else {
                // Reclaim buffer memory even when frame-credit retirement fails so
                // batch retirement never leaves an unowned buffer charge behind.
                let buffer_only = WalV7ResourceCharge {
                    buffer_memory_bytes: issued_charge.buffer_memory_bytes,
                    ..WalV7ResourceCharge::default()
                };
                if let Some((retained_buf, next_buf)) = issued_charge
                    .checked_sub(buffer_only)
                    .and_then(|retained_buf| {
                        charged
                            .checked_sub(buffer_only)
                            .map(|next_buf| (retained_buf, next_buf))
                    })
                {
                    let reservation = owner_entry.get_mut();
                    if retained_buf.is_empty() {
                        ledger_entry.remove();
                        reservation.active = false;
                    } else {
                        *ledger_entry.get_mut() = retained_buf;
                    }
                    *charged = next_buf;
                    reservation.charge = retained_buf;
                }
                record_err(WalV7ReservationError::AccountingUnderflow);
                continue;
            };

            *charged = next;
            finished += 1;
            any_source_spool_credit |= credits.has_source_spool_credit();

            if retained.is_empty() {
                ledger_entry.remove();
                let mut removed = owner_entry.remove();
                removed.active = false;
                if *durable_retained_id == Some(id) {
                    *durable_retained_id = None;
                }
            } else if let Some(anchor) = cached_anchor.as_mut()
                && anchor.id != id
                && let Some(merged) = anchor.charge.checked_add(retained)
            {
                anchor.charge = merged;
                anchor.dirty = true;
                ledger_entry.remove();
                let mut removed = owner_entry.remove();
                removed.active = false;
            } else {
                *ledger_entry.get_mut() = retained;
                owner_entry.get_mut().charge = retained;
                flush_anchor(&mut cached_anchor, owner_reservations, ledger_reservations);
                *durable_retained_id = Some(id);
                cached_anchor = Some(CachedAnchor {
                    id,
                    charge: retained,
                    dirty: false,
                });
            }
        }

        flush_anchor(&mut cached_anchor, owner_reservations, ledger_reservations);
        if any_source_spool_credit {
            *source_spool_generation = source_spool_generation.wrapping_add(1);
        }
        *source_spool_work_generation = source_spool_work_generation.wrapping_add(1);

        (finished, first_error.map_or(Ok(()), Err))
    }
}

impl WalV7ResourceLedger {
    /// Release a reservation only after its owner has canceled or retired it.
    pub(crate) fn release(
        &self,
        reservation: &mut WalV7Reservation,
    ) -> Result<(), WalV7ReservationError> {
        if !Arc::ptr_eq(&reservation.ledger, &self.inner) {
            return Err(WalV7ReservationError::ForeignReservation);
        }
        release_reservation(&self.inner, reservation.id, reservation.charge)?;
        reservation.active = false;

        Ok(())
    }

    pub(crate) fn snapshot(&self) -> WalV7ResourceCharge {
        let (_ledger_lock_timer, state) =
            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedger);
        state.charged
    }

    pub(crate) fn source_spool_utilization(&self) -> (u64, u64) {
        let (_ledger_lock_timer, state) =
            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedger);
        (
            state
                .charged
                .source_spool_bytes
                .saturating_add(state.charged.recovery_workspace_bytes),
            self.inner.limits.max_source_spool_bytes,
        )
    }

    fn source_spool_generation(&self) -> u64 {
        let (_ledger_lock_timer, state) =
            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedger);
        state.source_spool_generation
    }

    fn notify_source_spool_work_finished(&self) {
        let (_lock_timer, mut state) =
            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedger);
        state.source_spool_work_generation = state.source_spool_work_generation.wrapping_add(1);
        drop(state);
        self.notify_source_spool_waiters();
    }

    fn notify_source_spool_waiters(&self) {
        self.inner.source_spool_changed.notify_all();
        self.inner.async_source_spool_changed.notify_waiters();
    }

    /// Wait for a release that may make a failed source-spool reservation fit.
    /// The generation comes from the failed reservation check, preventing a
    /// release between rejection and waiting from being lost.
    pub(crate) fn wait_for_source_spool_change(&self, generation: u64) {
        self.wait_for_source_spool_change_while(generation, None, || true);
    }

    pub(crate) fn wait_for_source_spool_change_while(
        &self,
        generation: u64,
        work_generation: Option<u64>,
        should_wait: impl Fn() -> bool,
    ) -> bool {
        #[cfg(test)]
        let _waiter = SourceSpoolWaiter::new(&self.inner.source_spool_waiters);
        let (mut lock_timer, mut state) =
            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedger);
        while !state.source_spool_progress_changed(generation, work_generation) && should_wait() {
            let wait_started = lock_timer.pause_for_condvar();
            self.inner
                .source_spool_changed
                .wait_for(&mut state, Duration::from_millis(50));
            lock_timer.resume_after_condvar(wait_started);
        }

        state.source_spool_progress_changed(generation, work_generation)
    }

    pub(crate) fn wait_for_source_spool_change_for(
        &self,
        generation: u64,
        timeout: Duration,
    ) -> bool {
        #[cfg(test)]
        let _waiter = SourceSpoolWaiter::new(&self.inner.source_spool_waiters);
        let (mut lock_timer, mut state) =
            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedger);
        let started = std::time::Instant::now();
        while state.source_spool_generation == generation {
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                break;
            }
            let wait_started = lock_timer.pause_for_condvar();
            self.inner
                .source_spool_changed
                .wait_for(&mut state, remaining);
            lock_timer.resume_after_condvar(wait_started);
        }

        state.source_spool_generation != generation
    }

    /// Async counterpart to [`Self::wait_for_source_spool_change`].
    pub(crate) async fn wait_for_source_spool_change_async(&self, generation: u64) {
        let closing = tokio::sync::Notify::new();
        self.wait_for_source_spool_change_async_while(generation, None, &closing, || true)
            .await;
    }

    pub(crate) async fn wait_for_source_spool_change_async_while<F>(
        &self,
        generation: u64,
        work_generation: Option<u64>,
        closing: &tokio::sync::Notify,
        should_wait: F,
    ) -> bool
    where
        F: Fn() -> bool,
    {
        #[cfg(test)]
        let _waiter = SourceSpoolWaiter::new(&self.inner.source_spool_waiters);
        let notification = self.inner.async_source_spool_changed.notified();
        tokio::pin!(notification);
        let closing_notification = closing.notified();
        tokio::pin!(closing_notification);

        loop {
            notification.as_mut().enable();
            closing_notification.as_mut().enable();
            let progress_changed = {
                let (_ledger_lock_timer, state) =
                    mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedger);
                state.source_spool_progress_changed(generation, work_generation)
            };
            if progress_changed {
                return true;
            }
            if !should_wait() {
                return false;
            }
            tokio::select! {
                () = notification.as_mut() => {
                    notification.set(self.inner.async_source_spool_changed.notified());
                }
                () = closing_notification.as_mut() => {
                    let progress_changed = {
                        let (_ledger_lock_timer, state) =
                            mutex_diagnostics::lock(&self.inner.state, MutexLockKind::ResourceLedger);
                        state.source_spool_progress_changed(generation, work_generation)
                    };
                    return progress_changed;
                }
            }
        }
    }

    #[cfg(test)]
    fn source_spool_waiter_count(&self) -> u64 {
        self.inner.source_spool_waiters.load(Ordering::Acquire)
    }

    #[cfg(test)]
    fn set_max_seal_index_bytes_for_test(&self, max_seal_index_bytes: u64) {
        self.inner
            .test_max_seal_index_bytes
            .store(max_seal_index_bytes, Ordering::Release);
    }
}

impl WalV7RetainedResources {
    pub(crate) fn new(ledger: WalV7ResourceLedger) -> Arc<Self> {
        Arc::new(Self {
            ledger,
            state: Mutex::new(WalV7RetainedResourceState::default()),
        })
    }

    pub(crate) fn ledger(&self) -> WalV7ResourceLedger {
        self.ledger.clone()
    }

    pub(crate) fn v9_source_spool_headroom(&self) -> u64 {
        self.ledger.v9_source_spool_headroom()
    }

    pub(crate) fn reserve_segment(
        &self,
        segment_id: u64,
        charge: WalV7ResourceCharge,
    ) -> Result<(), WalV7ReservationError> {
        self.reserve_segment_inner(segment_id, charge, false)
    }

    pub(crate) fn reserve_segment_maintenance(
        &self,
        segment_id: u64,
        charge: WalV7ResourceCharge,
    ) -> Result<(), WalV7ReservationError> {
        self.reserve_segment_inner(segment_id, charge, true)
    }

    fn reserve_segment_inner(
        &self,
        segment_id: u64,
        charge: WalV7ResourceCharge,
        maintenance: bool,
    ) -> Result<(), WalV7ReservationError> {
        if charge.is_empty() {
            return Ok(());
        }
        let reservation = if maintenance {
            self.ledger.reserve_maintenance(charge)?
        } else {
            self.ledger.reserve(charge)?
        };
        self.state
            .lock()
            .by_segment
            .entry(segment_id)
            .or_default()
            .push(reservation);

        Ok(())
    }

    /// Transfer a seal's persistent spool charge to the source segment and
    /// retire its temporary memory charge once the prepared seal is dropped.
    pub(crate) fn retain_preparation_reservation(
        &self,
        segment_id: u64,
        mut reservation: WalV7OwnedPreparationReservation,
    ) -> Result<(), WalV7ReservationError> {
        if !Arc::ptr_eq(&reservation.owner.ledger.inner, &self.ledger.inner) {
            return Err(WalV7ReservationError::ForeignReservation);
        }
        if let Some(token) = reservation.reservation.as_ref() {
            if !Arc::ptr_eq(&token.ledger, &self.ledger.inner) {
                return Err(WalV7ReservationError::ForeignReservation);
            }
            reservation.release_buffer_memory()?;
            let token = reservation
                .reservation
                .take()
                .ok_or(WalV7ReservationError::UnknownReservation)?;
            let mut state = self.state.lock();
            state.seal_sidecars_charged.insert(segment_id);
            if token.charge.is_empty() {
                drop(token);
            } else {
                state.by_segment.entry(segment_id).or_default().push(token);
            }
            drop(state);
        } else {
            self.state.lock().seal_sidecars_charged.insert(segment_id);
        }
        // The preparation operation is complete, while its ledger token now
        // remains owned by the source segment through durable reclamation.
        drop(reservation);

        Ok(())
    }

    /// Mark a recovered seal sidecar as included in its segment's reconstructed
    /// source-spool reservation.
    pub(crate) fn mark_seal_sidecar_charged(&self, segment_id: u64) {
        self.state.lock().seal_sidecars_charged.insert(segment_id);
    }

    /// Retain the source-spool allocation of an already installed seal
    /// sidecar. The marker and reservation are installed atomically so a
    /// preparation failure cannot leave an on-disk sidecar uncharged.
    pub(crate) fn retain_existing_seal_sidecar_charge(
        &self,
        segment_id: u64,
        source_spool_bytes: u64,
    ) -> Result<(), WalV7ReservationError> {
        let mut state = self.state.lock();
        if state.seal_sidecars_charged.contains(&segment_id) {
            return Ok(());
        }

        let reservation = self.ledger.reserve(WalV7ResourceCharge {
            source_spool_bytes,
            ..WalV7ResourceCharge::default()
        })?;
        state
            .by_segment
            .entry(segment_id)
            .or_default()
            .push(reservation);
        state.seal_sidecars_charged.insert(segment_id);

        Ok(())
    }

    /// Whether the current resource ledger already owns the canonical seal
    /// sidecar's source-spool charge for this segment.
    pub(crate) fn has_seal_sidecar_charge(&self, segment_id: u64) -> bool {
        self.state
            .lock()
            .seal_sidecars_charged
            .contains(&segment_id)
    }

    /// Reserve both the successor's empty installed image and its atomic
    /// install staging extent before the predecessor's Sealing intent is
    /// durable. The returned token releases both charges if preparation is
    /// abandoned before that intent.
    pub(crate) fn reserve_successor(
        &self,
        segment_id: u64,
        source_spool_bytes: u64,
    ) -> Result<WalV7SuccessorReservation, WalV7ReservationError> {
        self.reserve_successor_inner(segment_id, source_spool_bytes, false)
    }

    /// Reserve a V9 successor image and its atomic staging extent using the
    /// protected maintenance/headroom spool budget so rotation still completes
    /// when ordinary foreground spool quota is saturated.
    pub(crate) fn reserve_successor_maintenance(
        &self,
        segment_id: u64,
        source_spool_bytes: u64,
    ) -> Result<WalV7SuccessorReservation, WalV7ReservationError> {
        self.reserve_successor_inner(segment_id, source_spool_bytes, true)
    }

    fn reserve_successor_inner(
        &self,
        segment_id: u64,
        source_spool_bytes: u64,
        maintenance: bool,
    ) -> Result<WalV7SuccessorReservation, WalV7ReservationError> {
        if source_spool_bytes == 0 {
            return Err(WalV7ReservationError::EmptyReservation);
        }
        {
            let state = self.state.lock();
            if state.pending_successors.contains_key(&segment_id)
                || state.by_segment.contains_key(&segment_id)
            {
                return Err(WalV7ReservationError::ReservationMismatch);
            }
        }
        let charge = WalV7ResourceCharge {
            source_spool_bytes,
            ..WalV7ResourceCharge::default()
        };
        let (persistent, staging) = if maintenance {
            (
                self.ledger.reserve_maintenance(charge)?,
                self.ledger.reserve_maintenance(charge)?,
            )
        } else {
            (self.ledger.reserve(charge)?, self.ledger.reserve(charge)?)
        };

        Ok(WalV7SuccessorReservation {
            persistent,
            staging,
        })
    }

    /// Retain a pre-Sealing reservation after the manifest has recorded the
    /// durable Sealing obligation. Pending successor charges survive prepared
    /// object drop and remain charged until installation or source cleanup.
    pub(crate) fn retain_pending_successor(
        &self,
        segment_id: u64,
        reservation: WalV7SuccessorReservation,
    ) -> Result<(), WalV7ReservationError> {
        if !Arc::ptr_eq(&reservation.persistent.ledger, &self.ledger.inner)
            || !Arc::ptr_eq(&reservation.staging.ledger, &self.ledger.inner)
        {
            return Err(WalV7ReservationError::ForeignReservation);
        }
        let mut state = self.state.lock();
        if state.pending_successors.contains_key(&segment_id)
            || state.by_segment.contains_key(&segment_id)
        {
            return Err(WalV7ReservationError::ReservationMismatch);
        }
        state.pending_successors.insert(segment_id, reservation);

        Ok(())
    }

    pub(crate) fn has_pending_successor(&self, segment_id: u64) -> bool {
        self.state
            .lock()
            .pending_successors
            .contains_key(&segment_id)
    }

    pub(crate) fn has_segment_reservation(&self, segment_id: u64) -> bool {
        self.state
            .lock()
            .by_segment
            .get(&segment_id)
            .is_some_and(|reservations| !reservations.is_empty())
    }

    /// Promote a successfully installed successor's permanent image charge
    /// to its segment lifetime and release its now-clean staging charge.
    pub(crate) fn activate_pending_successor(
        &self,
        segment_id: u64,
    ) -> Result<(), WalV7ReservationError> {
        let mut state = self.state.lock();
        if state.by_segment.contains_key(&segment_id) {
            return if state.pending_successors.contains_key(&segment_id) {
                Err(WalV7ReservationError::ReservationMismatch)
            } else {
                Ok(())
            };
        }
        let reservation = state
            .pending_successors
            .remove(&segment_id)
            .ok_or(WalV7ReservationError::UnknownReservation)?;
        let WalV7SuccessorReservation {
            persistent,
            staging,
        } = reservation;
        state
            .by_segment
            .entry(segment_id)
            .or_default()
            .push(persistent);
        drop(state);
        drop(staging);

        Ok(())
    }

    pub(crate) fn reserve_startup_staging(
        &self,
        charge: WalV7ResourceCharge,
    ) -> Result<(), WalV7ReservationError> {
        if charge.is_empty() {
            return Ok(());
        }
        let reservation = self.ledger.reserve(charge)?;
        self.state.lock().startup_staging.push(reservation);

        Ok(())
    }

    pub(crate) fn reserve_obligation_logical(
        &self,
        segment_id: u64,
        logical_wal_bytes: u64,
    ) -> Result<(), WalV7ReservationError> {
        if logical_wal_bytes == 0 {
            return Ok(());
        }
        let reservation = self.ledger.reserve(WalV7ResourceCharge {
            logical_wal_bytes,
            ..WalV7ResourceCharge::default()
        })?;
        let previous = self
            .state
            .lock()
            .obligation_logical
            .insert(segment_id, reservation);
        debug_assert!(previous.is_none());

        Ok(())
    }

    pub(crate) fn release_obligation_logical(&self, segment_id: u64) {
        let mut state = self.state.lock();
        drop(state.obligation_logical.remove(&segment_id));
        let mut empty = false;
        if let Some(reservations) = state.by_segment.get_mut(&segment_id) {
            for reservation in reservations.iter_mut() {
                let _ = self.ledger.release_logical_wal_bytes(reservation);
            }
            reservations.retain(|reservation| !reservation.charge.is_empty());
            empty = reservations.is_empty();
        }
        if empty {
            state.by_segment.remove(&segment_id);
        }
    }

    pub(crate) fn reserve_unattributed(
        &self,
        charge: WalV7ResourceCharge,
    ) -> Result<(), WalV7ReservationError> {
        if charge.is_empty() {
            return Ok(());
        }
        let reservation = self.ledger.reserve(charge)?;
        self.state.lock().unattributed.push(reservation);

        Ok(())
    }

    /// Transfer a sealed image owner's persistent reservations directly into
    /// this retained resource map without storing an `Arc<WalV7ReservationOwner>`
    /// (avoiding reference cycles under LeakSanitizer). Any `seal_index_bytes`
    /// charges are atomically split out and returned as standalone tokens so
    /// the caller keeps them scoped to the frozen `MemTable` runtime lifetime
    /// instead of retaining them until segment reclamation. The source owner is
    /// retired once drained.
    pub(crate) fn transfer_sealed_image_reservations(
        &self,
        segment_id: u64,
        owner: &WalV7ReservationOwner,
    ) -> Result<Vec<WalV7Reservation>, WalV7ReservationError> {
        if !Arc::ptr_eq(&owner.ledger.inner, &self.ledger.inner) {
            return Err(WalV7ReservationError::ForeignReservation);
        }
        let tokens: Vec<WalV7Reservation> = {
            let (_owner_lock_timer, mut owner_state) =
                mutex_diagnostics::lock(&owner.state, MutexLockKind::ReservationOwner);
            if owner_state.active_batch_operations != 0 {
                return Err(WalV7ReservationError::ActiveOperationsOutstanding);
            }
            owner_state.retired = true;
            owner_state.durable_retained_id = None;
            owner_state
                .reservations
                .drain()
                .map(|(_, token)| token)
                .collect()
        };
        let mut persistent_tokens = Vec::with_capacity(tokens.len());
        let mut seal_index_tokens = Vec::new();
        for mut token in tokens {
            if let Some(seal_token) = self.ledger.split_seal_index(&mut token)? {
                seal_index_tokens.push(seal_token);
            }
            if !token.charge.is_empty() {
                persistent_tokens.push(token);
            }
        }
        let mut state = self.state.lock();
        state
            .by_segment
            .entry(segment_id)
            .or_default()
            .extend(persistent_tokens);

        Ok(seal_index_tokens)
    }

    /// Release a segment's reconstructed charges only after its source files
    /// and directory entry have been durably removed.
    pub(crate) fn release_segment(&self, segment_id: u64) {
        let mut state = self.state.lock();
        drop(state.by_segment.remove(&segment_id));
        state.seal_sidecars_charged.remove(&segment_id);
        drop(state.pending_successors.remove(&segment_id));
        drop(state.obligation_logical.remove(&segment_id));
    }

    /// Startup install staging files are removed and the directory synced
    /// before this is called. Their temporary reservations can then retire.
    pub(crate) fn release_startup_staging(&self) {
        drop(std::mem::take(&mut self.state.lock().startup_staging));
    }

    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> WalV7ResourceCharge {
        self.ledger.snapshot()
    }

    #[cfg(test)]
    pub(crate) fn set_max_seal_index_bytes_for_test(&self, max_seal_index_bytes: u64) {
        self.ledger
            .set_max_seal_index_bytes_for_test(max_seal_index_bytes);
    }
}

impl Drop for WalV7Reservation {
    fn drop(&mut self) {
        if !self.active {
            return;
        }

        if release_reservation(&self.ledger, self.id, self.charge).is_ok() {
            self.active = false;
        }
    }
}

fn release_reservation(
    ledger: &WalV7ResourceLedgerInner,
    id: u64,
    charge: WalV7ResourceCharge,
) -> Result<(), WalV7ReservationError> {
    if release_reservation_charge(ledger, id, charge)? {
        ledger.source_spool_changed.notify_all();
        ledger.async_source_spool_changed.notify_waiters();
    }
    Ok(())
}

fn release_reservation_charge(
    ledger: &WalV7ResourceLedgerInner,
    id: u64,
    charge: WalV7ResourceCharge,
) -> Result<bool, WalV7ReservationError> {
    let (_ledger_lock_timer, mut state) =
        mutex_diagnostics::lock(&ledger.state, MutexLockKind::ResourceLedger);
    let issued_charge = state
        .reservations
        .get(&id)
        .copied()
        .ok_or(WalV7ReservationError::UnknownReservation)?;
    if issued_charge != charge {
        return Err(WalV7ReservationError::ReservationMismatch);
    }
    let next = state
        .charged
        .checked_sub(charge)
        .ok_or(WalV7ReservationError::AccountingUnderflow)?;

    state.reservations.remove(&id);
    state.charged = next;
    let source_spool_released =
        charge.source_spool_bytes > 0 || charge.recovery_workspace_bytes > 0;
    if source_spool_released {
        state.source_spool_generation = state.source_spool_generation.wrapping_add(1);
    }
    Ok(source_spool_released)
}

#[cfg(test)]
struct SourceSpoolWaiter<'a> {
    waiters: &'a AtomicU64,
}

#[cfg(test)]
impl<'a> SourceSpoolWaiter<'a> {
    fn new(waiters: &'a AtomicU64) -> Self {
        waiters.fetch_add(1, Ordering::AcqRel);

        Self { waiters }
    }
}

#[cfg(test)]
impl Drop for SourceSpoolWaiter<'_> {
    fn drop(&mut self) {
        self.waiters.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};

    use super::*;

    fn limits() -> WalV7ResourceLimits {
        WalV7ResourceLimits {
            max_logical_wal_bytes: 100,
            max_source_spool_bytes: 100,
            max_recovery_workspace_bytes: 80,
            max_buffer_memory_bytes: 40,
            max_seal_index_bytes: 32,
        }
    }

    #[test]
    fn source_spool_wait_wakes_after_a_quota_release() {
        let ledger = WalV7ResourceLedger::new(limits()).unwrap();
        let held = ledger.reserve(charge(0, 100, 0, 0, 0)).unwrap();
        let generation = match ledger.reserve(charge(0, 1, 0, 0, 0)) {
            Err(WalV7ReservationError::SourceSpoolLimit { generation }) => generation,
            other => panic!("expected source-spool rejection, got {other:?}"),
        };

        let waiting_ledger = ledger.clone();
        let waiter = std::thread::spawn(move || {
            waiting_ledger.wait_for_source_spool_change(generation);
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while ledger.source_spool_waiter_count() == 0 && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }
        let registered = ledger.source_spool_waiter_count() > 0;

        drop(held);
        waiter.join().unwrap();
        assert!(registered, "the synchronous waiter was not registered");
        let retry = ledger.reserve(charge(0, 1, 0, 0, 0)).unwrap();
        assert_eq!(ledger.snapshot().source_spool_bytes, 1);
        drop(retry);
    }

    #[tokio::test]
    async fn async_source_spool_wait_wakes_after_a_quota_release() {
        let ledger = WalV7ResourceLedger::new(limits()).unwrap();
        let held = ledger.reserve(charge(0, 100, 0, 0, 0)).unwrap();
        let generation = match ledger.reserve(charge(0, 1, 0, 0, 0)) {
            Err(WalV7ReservationError::SourceSpoolLimit { generation }) => generation,
            other => panic!("expected source-spool rejection, got {other:?}"),
        };

        let waiting_ledger = ledger.clone();
        let waiter = tokio::spawn(async move {
            waiting_ledger
                .wait_for_source_spool_change_async(generation)
                .await;
        });
        let registered = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while ledger.source_spool_waiter_count() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_ok();

        drop(held);
        tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
            .await
            .expect("async quota waiter did not wake")
            .unwrap();
        assert!(registered, "the asynchronous waiter was not registered");
        let retry = ledger.reserve(charge(0, 1, 0, 0, 0)).unwrap();
        assert_eq!(ledger.snapshot().source_spool_bytes, 1);
        drop(retry);
    }

    #[tokio::test]
    async fn source_spool_wait_observes_batch_completion_before_waiting() {
        let ledger = WalV7ResourceLedger::new(batch_limits()).unwrap();
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: None,
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::new(),
            }),
        });
        let mut batch = owner.reserve_batch(128).unwrap();
        batch.mark_admitted();
        let generation = ledger.source_spool_generation();
        let work_generation = owner.source_spool_work_generation();

        // Complete before either wait registers its notification. The source
        // bytes remain charged until pressure recovery reclaims the image.
        batch.finish_after_io().unwrap();
        assert_eq!(ledger.snapshot().source_spool_bytes, 8192);
        assert!(!owner.source_spool_generation_changed(generation));
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        assert!(
            owner.wait_for_source_spool_change_while(generation, work_generation, || {
                std::time::Instant::now() < deadline
            })
        );

        let closing = tokio::sync::Notify::new();
        assert!(
            tokio::time::timeout(
                Duration::from_secs(1),
                owner.wait_for_source_spool_change_async_while(
                    generation,
                    work_generation,
                    &closing,
                    || true
                ),
            )
            .await
            .expect("batch completion before registration was lost")
        );
    }

    #[test]
    fn batch_operation_hint_includes_preparation_and_lingering_pins() {
        let ledger = WalV7ResourceLedger::new(batch_limits()).unwrap();
        let owner = Arc::new(WalV7ReservationOwner {
            ledger,
            retained_resources: None,
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::new(),
            }),
        });
        assert!(!owner.has_batch_operations_beyond(0));
        let mut batch = owner.reserve_batch(128).unwrap();
        assert!(owner.has_batch_operations_beyond(0));
        batch.mark_admitted();
        assert!(!owner.has_batch_operations_beyond(1));
        let pin = batch.pin_buffer();
        batch.finish_after_io().unwrap();
        assert!(owner.has_batch_operations_beyond(0));
        drop(pin);
        assert!(!owner.has_batch_operations_beyond(0));
    }

    fn charge(
        logical: u64,
        source: u64,
        workspace: u64,
        buffers: u64,
        index: u64,
    ) -> WalV7ResourceCharge {
        WalV7ResourceCharge {
            logical_wal_bytes: logical,
            source_spool_bytes: source,
            recovery_workspace_bytes: workspace,
            buffer_memory_bytes: buffers,
            seal_index_bytes: index,
        }
    }

    fn batch_limits() -> WalV7ResourceLimits {
        WalV7ResourceLimits {
            max_logical_wal_bytes: 16384,
            max_source_spool_bytes: 20480,
            max_recovery_workspace_bytes: 4096,
            max_buffer_memory_bytes: 32768,
            max_seal_index_bytes: 16,
        }
    }

    #[test]
    fn ordinary_reservations_preserve_maintenance_buffer_headroom() {
        let limits = WalV7ResourceLimits {
            max_buffer_memory_bytes: 100,
            ..limits()
        };
        let ledger = WalV7ResourceLedger::new_with_maintenance_buffer_reserve(limits, 40).unwrap();

        let ordinary = ledger.reserve(charge(0, 0, 0, 60, 0)).unwrap();
        assert_eq!(
            ledger.reserve(charge(0, 0, 0, 1, 0)).err(),
            Some(WalV7ReservationError::BufferMemoryLimit)
        );

        let maintenance = ledger.reserve_maintenance(charge(0, 0, 0, 40, 0)).unwrap();
        assert_eq!(ledger.snapshot().buffer_memory_bytes, 100);
        assert_eq!(
            ledger.reserve_maintenance(charge(0, 0, 0, 1, 0)).err(),
            Some(WalV7ReservationError::BufferMemoryLimit)
        );

        drop(maintenance);
        drop(ordinary);
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn retained_recovery_resources_release_by_durable_lifetime() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 100,
            max_source_spool_bytes: 100,
            max_recovery_workspace_bytes: 80,
            max_buffer_memory_bytes: 40,
            max_seal_index_bytes: 32,
        })
        .unwrap();
        let retained = WalV7RetainedResources::new(ledger.clone());
        retained.reserve_segment(7, charge(0, 15, 0, 0, 0)).unwrap();
        retained.reserve_obligation_logical(7, 20).unwrap();
        retained
            .reserve_startup_staging(charge(0, 10, 0, 0, 0))
            .unwrap();
        retained
            .reserve_unattributed(charge(0, 5, 0, 0, 0))
            .unwrap();

        assert_eq!(retained.snapshot(), charge(20, 30, 0, 0, 0));
        retained.release_startup_staging();
        retained.release_obligation_logical(7);
        assert_eq!(retained.snapshot(), charge(0, 20, 0, 0, 0));

        retained.release_segment(7);
        assert_eq!(retained.snapshot(), charge(0, 5, 0, 0, 0));
    }

    #[test]
    fn archived_image_releases_logical_quota_but_retains_source_spool() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 8192,
            max_source_spool_bytes: 16384,
            max_recovery_workspace_bytes: 4096,
            max_buffer_memory_bytes: 16384,
            max_seal_index_bytes: 32,
        })
        .unwrap();
        let retained = WalV7RetainedResources::new(ledger.clone());
        retained.reserve_obligation_logical(7, 4096).unwrap();
        let reservation = ledger.reserve(charge(4096, 4096, 0, 0, 8)).unwrap();
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: Some(Arc::clone(&retained)),
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::from([(reservation.id, reservation)]),
            }),
        });

        assert_eq!(ledger.snapshot(), charge(8192, 4096, 0, 0, 8));
        let preparation = owner.reserve_preparation_buffer(128).unwrap().unwrap();
        owner.release_logical_after_archive(7).unwrap();
        assert_eq!(ledger.snapshot(), charge(0, 4096, 0, 128, 8));

        let batch = owner.reserve_batch(49).unwrap();
        assert_eq!(
            owner.release_logical_after_archive(7),
            Err(WalV7ReservationError::ActiveOperationsOutstanding)
        );
        drop(batch);

        let successor = ledger.reserve(charge(8192, 8192, 0, 0, 8)).unwrap();
        assert_eq!(ledger.snapshot(), charge(8192, 12288, 0, 128, 16));
        drop(successor);
        let generation = ledger.source_spool_generation();
        let mut waiter = std::pin::pin!(ledger.inner.async_source_spool_changed.notified());
        assert!(!waiter.as_mut().enable());
        owner.retire_after_durable_cleanup().unwrap();
        assert!(ledger.source_spool_generation() != generation);
        assert!(waiter.as_mut().enable());
        assert_eq!(ledger.snapshot(), charge(0, 0, 0, 128, 0));
        // Independent queued scratch must not consume a reclaimed image's
        // index budget and reject a batch in its writable successor.
        let successor = ledger.reserve(charge(8192, 8192, 0, 0, 32)).unwrap();
        assert_eq!(ledger.snapshot(), charge(8192, 8192, 0, 128, 32));
        drop(successor);
        drop(preparation);
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn batch_reservation_charges_fragment_rounding_and_one_frontier() {
        let ledger = WalV7ResourceLedger::new(batch_limits()).unwrap();

        for (batch_bytes, data_bytes, wal_bytes) in [
            (49, 4096, 8192),
            (4008, 4096, 8192),
            (4009, 8192, 12288),
            (8016, 8192, 12288),
            (8017, 12288, 16384),
        ] {
            let reservation = ledger.reserve_batch(batch_bytes).unwrap();
            assert_eq!(
                ledger.snapshot(),
                charge(
                    wal_bytes,
                    wal_bytes,
                    0,
                    batch_bytes + data_bytes + WAL_V7_FRAME_LEN as u64,
                    8,
                )
            );
            drop(reservation);
            assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
        }
    }

    #[test]
    fn buffer_memory_retirement_reuses_capacity_and_preserves_persistent_charges() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_buffer_memory_bytes: 49 + 4096 + WAL_V7_FRAME_LEN as u64,
            ..batch_limits()
        })
        .unwrap();
        let mut first = ledger.reserve_batch(49).unwrap();
        let batch_buffer_bytes = 49 + 4096 + WAL_V7_FRAME_LEN as u64;
        assert_eq!(
            ledger.snapshot(),
            charge(8192, 8192, 0, batch_buffer_bytes, 8)
        );

        ledger.release_buffer_memory(&mut first).unwrap();
        assert_eq!(ledger.snapshot(), charge(8192, 8192, 0, 0, 8));
        ledger.release_buffer_memory(&mut first).unwrap();
        assert_eq!(ledger.snapshot(), charge(8192, 8192, 0, 0, 8));

        let mut second = ledger.reserve_batch(49).unwrap();
        assert_eq!(second.id, 2);
        assert_eq!(
            ledger.snapshot(),
            charge(16384, 16384, 0, batch_buffer_bytes, 16)
        );
        ledger.release_buffer_memory(&mut second).unwrap();
        assert_eq!(ledger.snapshot(), charge(16384, 16384, 0, 0, 16));
        drop(first);
        assert_eq!(ledger.snapshot(), charge(8192, 8192, 0, 0, 8));
        drop(second);
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn buffer_only_reservation_retires_without_a_second_drop_charge() {
        let ledger = WalV7ResourceLedger::new(limits()).unwrap();
        let mut reservation = ledger.reserve(charge(0, 0, 0, 8, 0)).unwrap();
        ledger.release_buffer_memory(&mut reservation).unwrap();
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
        assert_eq!(
            ledger.release_buffer_memory(&mut reservation),
            Err(WalV7ReservationError::UnknownReservation)
        );
        drop(reservation);
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn invalid_batch_lengths_consume_no_resources_or_reservation_ids() {
        let ledger = WalV7ResourceLedger::new(batch_limits()).unwrap();
        for batch_bytes in [0, 48, 4_294_967_344, u64::MAX] {
            assert_eq!(
                ledger.reserve_batch(batch_bytes),
                Err(WalV7ReservationError::InvalidBatchLength)
            );
            assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
        }
        let reservation = ledger.reserve_batch(49).unwrap();
        assert_eq!(reservation.id, 1);
    }

    #[test]
    fn rejected_batch_reservation_preserves_usage_and_reserved_workspace() {
        let exact_limits = WalV7ResourceLimits {
            max_buffer_memory_bytes: 2 * (49 + 4096 + WAL_V7_FRAME_LEN as u64),
            ..batch_limits()
        };

        for (limits, expected_error) in [
            (
                WalV7ResourceLimits {
                    max_logical_wal_bytes: 16383,
                    ..exact_limits
                },
                WalV7ReservationError::LogicalWalLimit,
            ),
            (
                WalV7ResourceLimits {
                    max_source_spool_bytes: 20479,
                    ..exact_limits
                },
                WalV7ReservationError::SourceSpoolLimit { generation: 0 },
            ),
            (
                WalV7ResourceLimits {
                    max_buffer_memory_bytes: 2 * (49 + 4096 + WAL_V7_FRAME_LEN as u64) - 1,
                    ..exact_limits
                },
                WalV7ReservationError::BufferMemoryLimit,
            ),
            (
                WalV7ResourceLimits {
                    max_seal_index_bytes: 15,
                    ..exact_limits
                },
                WalV7ReservationError::SealIndexLimit,
            ),
        ] {
            let ledger = WalV7ResourceLedger::new(limits).unwrap();
            let existing = ledger.reserve_batch(49).unwrap();
            let workspace = ledger.reserve(charge(0, 0, 4096, 0, 0)).unwrap();
            let batch_buffer_bytes = 49 + 4096 + WAL_V7_FRAME_LEN as u64;
            assert_eq!(
                ledger.snapshot(),
                charge(8192, 8192, 4096, batch_buffer_bytes, 8)
            );

            assert_eq!(ledger.reserve_batch(49), Err(expected_error));
            assert_eq!(
                ledger.snapshot(),
                charge(8192, 8192, 4096, batch_buffer_bytes, 8)
            );
            assert_eq!(ledger.inner.state.lock().next_id, 3);

            drop(existing);
            assert_eq!(ledger.snapshot(), charge(0, 0, 4096, 0, 0));
            drop(workspace);
            assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
        }
    }

    #[test]
    fn reservation_charges_all_resources_and_releases_as_one_owner() {
        let ledger = WalV7ResourceLedger::new(limits()).unwrap();
        let reservation = ledger.reserve(charge(20, 24, 16, 8, 4)).unwrap();
        assert_eq!(ledger.snapshot(), charge(20, 24, 16, 8, 4));

        let mut reservation = reservation;
        ledger.release(&mut reservation).unwrap();
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn split_buffer_memory_preserves_charge_and_releases_independently() {
        let ledger = WalV7ResourceLedger::new(limits()).unwrap();
        let mut reservation = ledger.reserve(charge(0, 24, 0, 16, 0)).unwrap();
        assert_eq!(ledger.snapshot(), charge(0, 24, 0, 16, 0));

        let split = ledger
            .split_buffer_memory(&mut reservation)
            .unwrap()
            .expect("non-zero buffer_memory_bytes must split");
        assert_eq!(ledger.snapshot(), charge(0, 24, 0, 16, 0));
        assert_eq!(reservation.charge, charge(0, 24, 0, 0, 0));
        assert_eq!(split.charge, charge(0, 0, 0, 16, 0));

        drop(reservation);
        assert_eq!(ledger.snapshot(), charge(0, 0, 0, 16, 0));
        drop(split);
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn split_buffer_memory_zero_spool_then_retain_preparation_reservation_succeeds() {
        let ledger = WalV7ResourceLedger::new(limits()).unwrap();
        let retained = WalV7RetainedResources::new(ledger.clone());
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: Some(Arc::clone(&retained)),
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::default(),
            }),
        });
        let mut prep = owner
            .reserve_maintenance_preparation_resources(charge(0, 0, 0, 16, 0))
            .unwrap()
            .expect("non-zero buffer_memory_bytes must reserve");
        assert_eq!(ledger.snapshot(), charge(0, 0, 0, 16, 0));

        let split = prep
            .split_buffer_memory()
            .unwrap()
            .expect("non-zero buffer_memory_bytes must split");
        assert_eq!(ledger.snapshot(), charge(0, 0, 0, 16, 0));
        assert!(prep.reservation.is_none());

        retained.retain_preparation_reservation(1, prep).unwrap();
        assert_eq!(ledger.snapshot(), charge(0, 0, 0, 16, 0));
        assert!(retained.state.lock().seal_sidecars_charged.contains(&1));

        drop(split);
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn rejected_reservation_does_not_partially_charge_other_resources() {
        let ledger = WalV7ResourceLedger::new(limits()).unwrap();
        let existing = ledger.reserve(charge(80, 24, 16, 8, 4)).unwrap();
        let before = ledger.snapshot();

        assert_eq!(
            ledger.reserve(charge(21, 1, 0, 1, 1)),
            Err(WalV7ReservationError::LogicalWalLimit)
        );
        assert_eq!(ledger.snapshot(), before);

        let mut existing = existing;
        ledger.release(&mut existing).unwrap();
    }

    #[test]
    fn recovery_workspace_uses_spool_capacity_and_its_own_limit() {
        let ledger = WalV7ResourceLedger::new(limits()).unwrap();
        assert_eq!(
            ledger.reserve(charge(0, 40, 61, 0, 0)),
            Err(WalV7ReservationError::SourceSpoolLimit { generation: 0 })
        );
        assert_eq!(
            ledger.reserve(charge(0, 0, 81, 0, 0)),
            Err(WalV7ReservationError::RecoveryWorkspaceLimit)
        );
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn independent_buffer_and_index_limits_are_enforced_atomically() {
        let ledger = WalV7ResourceLedger::new(limits()).unwrap();
        assert_eq!(
            ledger.reserve(charge(0, 0, 0, 41, 1)),
            Err(WalV7ReservationError::BufferMemoryLimit)
        );
        assert_eq!(
            ledger.reserve(charge(0, 0, 0, 1, 33)),
            Err(WalV7ReservationError::SealIndexLimit)
        );
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn invalid_limits_are_rejected_before_ledger_creation() {
        let invalid_limits = WalV7ResourceLimits {
            max_recovery_workspace_bytes: 101,
            ..limits()
        };
        assert_eq!(
            WalV7ResourceLedger::new(invalid_limits).err(),
            Some(WalV7ReservationError::InvalidLimits)
        );
    }

    #[test]
    fn release_rejects_forged_and_reused_tokens() {
        let ledger = WalV7ResourceLedger::new(limits()).unwrap();
        let mut reservation = ledger.reserve(charge(10, 12, 0, 4, 4)).unwrap();
        let mut forged = WalV7Reservation {
            id: reservation.id,
            charge: charge(9, 12, 0, 4, 4),
            ledger: Arc::clone(&reservation.ledger),
            active: true,
        };
        assert_eq!(
            ledger.release_buffer_memory(&mut forged),
            Err(WalV7ReservationError::ReservationMismatch)
        );
        assert_eq!(ledger.snapshot(), charge(10, 12, 0, 4, 4));
        assert_eq!(
            ledger.release(&mut forged),
            Err(WalV7ReservationError::ReservationMismatch)
        );

        ledger.release(&mut reservation).unwrap();
        let mut reused = WalV7Reservation {
            id: 1,
            charge: charge(10, 12, 0, 4, 4),
            ledger: Arc::clone(&ledger.inner),
            active: true,
        };
        assert_eq!(
            ledger.release_buffer_memory(&mut reused),
            Err(WalV7ReservationError::UnknownReservation)
        );
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
        assert_eq!(
            ledger.release(&mut reused),
            Err(WalV7ReservationError::UnknownReservation)
        );
    }

    #[test]
    fn dropping_a_reservation_releases_its_charge() {
        let ledger = WalV7ResourceLedger::new(limits()).unwrap();
        drop(ledger.reserve(charge(10, 12, 4, 8, 4)).unwrap());

        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn reservation_keeps_ledger_state_alive_until_it_is_dropped() {
        let ledger = WalV7ResourceLedger::new(limits()).unwrap();
        let ledger_state = Arc::downgrade(&ledger.inner);
        let reservation = ledger.reserve(charge(10, 12, 4, 8, 4)).unwrap();
        drop(ledger);

        let state = ledger_state.upgrade().unwrap();
        assert_eq!(state.state.lock().charged, charge(10, 12, 4, 8, 4));
        drop(state);
        drop(reservation);
        assert!(ledger_state.upgrade().is_none());
    }

    #[test]
    fn reservation_cannot_be_released_through_another_ledger() {
        let first = WalV7ResourceLedger::new(limits()).unwrap();
        let second = WalV7ResourceLedger::new(limits()).unwrap();
        let mut first_reservation = first.reserve(charge(10, 12, 4, 8, 4)).unwrap();
        let mut second_reservation = second.reserve(charge(10, 12, 4, 8, 4)).unwrap();

        assert_eq!(
            second.release_buffer_memory(&mut first_reservation),
            Err(WalV7ReservationError::ForeignReservation)
        );
        assert_eq!(
            second.release(&mut first_reservation),
            Err(WalV7ReservationError::ForeignReservation)
        );
        assert_eq!(first.snapshot(), charge(10, 12, 4, 8, 4));
        assert_eq!(second.snapshot(), charge(10, 12, 4, 8, 4));

        first.release(&mut first_reservation).unwrap();
        second.release(&mut second_reservation).unwrap();
    }

    #[test]
    fn concurrent_reservations_cannot_exceed_any_shared_limit() {
        const WRITERS: usize = 16;
        let concurrent_limits = WalV7ResourceLimits {
            max_logical_wal_bytes: 100,
            max_source_spool_bytes: 100,
            max_recovery_workspace_bytes: 0,
            max_buffer_memory_bytes: 100,
            max_seal_index_bytes: 100,
        };
        let ledger = Arc::new(WalV7ResourceLedger::new(concurrent_limits).unwrap());
        let start = Arc::new(Barrier::new(WRITERS));
        let workers = (0..WRITERS)
            .map(|_| {
                let ledger = Arc::clone(&ledger);
                let start = Arc::clone(&start);

                std::thread::spawn(move || {
                    start.wait();

                    ledger.reserve(charge(10, 10, 0, 10, 10))
                })
            })
            .collect::<Vec<_>>();

        let mut admitted = Vec::new();
        for worker in workers {
            match worker.join().expect("reservation worker panicked") {
                Ok(reservation) => admitted.push(reservation),
                Err(error) => assert!(
                    matches!(
                        error,
                        WalV7ReservationError::LogicalWalLimit
                            | WalV7ReservationError::SourceSpoolLimit { .. }
                            | WalV7ReservationError::BufferMemoryLimit
                            | WalV7ReservationError::SealIndexLimit
                    ),
                    "unexpected reservation rejection: {error}"
                ),
            }
        }
        assert_eq!(admitted.len(), 10);
        assert_eq!(ledger.snapshot(), charge(100, 100, 0, 100, 100));
        for mut reservation in admitted {
            ledger.release(&mut reservation).unwrap();
        }
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn retire_durable_consolidates_unpinned_and_falls_back_when_pinned() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 1024 * 1024,
            max_source_spool_bytes: 1024 * 1024,
            max_recovery_workspace_bytes: 1024 * 1024,
            max_buffer_memory_bytes: 1024 * 1024,
            max_seal_index_bytes: 1024 * 1024,
        })
        .unwrap();
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: None,
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::new(),
            }),
        });

        // 1. Unpinned reservation with unused frontier credit: retires credit, buffer memory, and
        // active operation count, and advances both source_spool_generation and work_generation.
        let mut r1 = owner.reserve_batch(4096).unwrap();
        r1.mark_admitted();
        let before = ledger.snapshot();
        let gen_before = ledger.source_spool_generation();
        let work_gen_before = ledger.inner.state.lock().source_spool_work_generation;
        let path1 = r1.retire_durable(true).unwrap();
        assert_eq!(path1, WalV7DurableRetirementPath::ConsolidatedFastPath);
        let after = ledger.snapshot();
        assert_eq!(after.buffer_memory_bytes, 0);
        assert_eq!(
            after.logical_wal_bytes,
            before.logical_wal_bytes - WAL_V7_FRAME_LEN as u64
        );
        assert!(after.source_spool_bytes < before.source_spool_bytes);
        assert_eq!(owner.state.lock().active_batch_operations, 0);
        assert!(ledger.source_spool_generation() > gen_before);
        assert!(ledger.inner.state.lock().source_spool_work_generation > work_gen_before);

        // 2. Pinned reservation falls back safely: releases frontier credit immediately while
        // deferring buffer memory and active operation retirement until the pin drops.
        let mut r2 = owner.reserve_batch(4096).unwrap();
        let pin = r2.pin_buffer();
        r2.mark_admitted();
        let path2 = r2.retire_durable(true).unwrap();
        assert_eq!(path2, WalV7DurableRetirementPath::PinnedFallback);
        assert!(ledger.snapshot().buffer_memory_bytes > 0);
        assert_eq!(owner.state.lock().active_batch_operations, 1);
        drop(pin);
        assert_eq!(ledger.snapshot().buffer_memory_bytes, 0);
        assert_eq!(owner.state.lock().active_batch_operations, 0);
    }

    #[test]
    fn retire_durable_batch_consolidates_owner_and_ledger_locks_and_handles_pinned_and_errors() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 1024 * 1024,
            max_source_spool_bytes: 1024 * 1024,
            max_recovery_workspace_bytes: 1024 * 1024,
            max_buffer_memory_bytes: 1024 * 1024,
            max_seal_index_bytes: 1024 * 1024,
        })
        .unwrap();
        let make_owner = || {
            Arc::new(WalV7ReservationOwner {
                ledger: ledger.clone(),
                retained_resources: None,
                installed_dev: 0,
                installed_ino: 0,
                state: Mutex::new(WalV7ReservationOwnerState {
                    retired: false,
                    active_batch_operations: 0,
                    active_source_spool_preparations: 0,
                    durable_retained_id: None,
                    reservations: AHashMap::new(),
                }),
            })
        };

        // 1. 4 unpinned reservations on one owner: retains first frontier credit,
        // releases 3 unused frontier credits and all buffer memory, and under
        // bench diagnostics acquires ReservationOwner and ResourceLedger once.
        let owner1 = make_owner();
        let mut batch1 = Vec::with_capacity(4);
        for _ in 0..4 {
            let mut r = owner1.reserve_batch(4096).unwrap();
            r.mark_admitted();
            batch1.push(r);
        }
        let before1 = ledger.snapshot();
        let gen_before1 = ledger.source_spool_generation();
        let work_gen_before1 = ledger.inner.state.lock().source_spool_work_generation;
        let owner_acq_before1 =
            mutex_diagnostics::test_thread_acquisition_count(MutexLockKind::ReservationOwnerRetire);
        let ledger_acq_before1 =
            mutex_diagnostics::test_thread_acquisition_count(MutexLockKind::ResourceLedgerRetire);
        let (counts1, result) = WalV7OwnedBatchReservation::retire_durable_batch(
            batch1.into_iter().enumerate().map(|(idx, r)| (r, idx > 0)),
        );
        result.unwrap();
        assert_eq!(
            mutex_diagnostics::test_thread_acquisition_count(MutexLockKind::ReservationOwnerRetire)
                - owner_acq_before1,
            1,
            "4-ticket same-owner batch must acquire ReservationOwnerRetire once"
        );
        assert_eq!(
            mutex_diagnostics::test_thread_acquisition_count(MutexLockKind::ResourceLedgerRetire)
                - ledger_acq_before1,
            1,
            "4-ticket same-owner batch must acquire ResourceLedgerRetire once"
        );
        assert_eq!(
            ledger.inner.state.lock().source_spool_work_generation,
            work_gen_before1 + 1,
            "batched retirement must advance source_spool_work_generation once"
        );
        assert_eq!(
            ledger.source_spool_generation(),
            gen_before1 + 1,
            "batched retirement must advance source_spool_generation once"
        );
        assert_eq!(
            (counts1.consolidated_fast_path, counts1.pinned_fallback),
            (4, 0)
        );
        let after1 = ledger.snapshot();
        assert_eq!(after1.buffer_memory_bytes, 0);
        assert_eq!(
            before1.logical_wal_bytes - after1.logical_wal_bytes,
            3 * WAL_V7_FRAME_LEN as u64
        );
        assert_eq!(
            before1.source_spool_bytes - after1.source_spool_bytes,
            3 * WAL_V7_FRAME_LEN as u64
        );
        assert_eq!(owner1.state.lock().active_batch_operations, 0);

        // 2. Mixed [unpinned, pinned, unpinned]: fast-path for 2, fallback for 1.
        let owner2 = make_owner();
        let mut u1 = owner2.reserve_batch(4096).unwrap();
        u1.mark_admitted();
        let mut p2 = owner2.reserve_batch(4096).unwrap();
        let pin = p2.pin_buffer();
        p2.mark_admitted();
        let mut u3 = owner2.reserve_batch(4096).unwrap();
        u3.mark_admitted();
        let before2 = ledger.snapshot();
        let work_gen_before2 = ledger.inner.state.lock().source_spool_work_generation;
        let (counts2, result) =
            WalV7OwnedBatchReservation::retire_durable_batch([(u1, false), (p2, true), (u3, true)]);
        result.unwrap();
        assert_eq!(
            (counts2.consolidated_fast_path, counts2.pinned_fallback),
            (2, 1)
        );
        // u1 flushed before p2 pinned fallback (+1) and u3 flushed after (+1).
        assert_eq!(
            ledger.inner.state.lock().source_spool_work_generation,
            work_gen_before2 + 2
        );
        let while_pinned = ledger.snapshot();
        assert!(while_pinned.buffer_memory_bytes > 0);
        assert_eq!(
            before2.logical_wal_bytes - while_pinned.logical_wal_bytes,
            2 * WAL_V7_FRAME_LEN as u64
        );
        assert_eq!(owner2.state.lock().active_batch_operations, 1);
        drop(pin);
        assert_eq!(ledger.snapshot().buffer_memory_bytes, 0);
        assert_eq!(owner2.state.lock().active_batch_operations, 0);

        // 3. Mid-batch unadmitted error returns ReservationMismatch and still
        // retires queued/remaining reservations without leaking buffer or credit.
        let owner3 = make_owner();
        let mut a1 = owner3.reserve_batch(4096).unwrap();
        a1.mark_admitted();
        let unadmitted = owner3.reserve_batch(4096).unwrap();
        let mut a3 = owner3.reserve_batch(4096).unwrap();
        a3.mark_admitted();
        let before3 = ledger.snapshot();
        let (counts, result) = WalV7OwnedBatchReservation::retire_durable_batch([
            (a1, false),
            (unadmitted, true),
            (a3, true),
        ]);
        assert_eq!(result, Err(WalV7ReservationError::ReservationMismatch));
        assert_eq!(counts.consolidated_fast_path, 2);
        let after3 = ledger.snapshot();
        assert_eq!(after3.buffer_memory_bytes, 0);
        // unadmitted rolled back its full logical charge (2 data + 1 frontier = 3 frames)
        // and a3 released its 1 unused frontier credit (1 frame) -> 4 frames released total.
        assert_eq!(
            before3.logical_wal_bytes - after3.logical_wal_bytes,
            4 * WAL_V7_FRAME_LEN as u64
        );
        assert_eq!(owner3.state.lock().active_batch_operations, 0);

        // 4. Retired owner deferred cleanup: retiring 3 active ops releases all
        // persistent and buffer charges under one batched ledger release.
        let before4 = ledger.snapshot();
        let owner4 = make_owner();
        let mut batch4 = Vec::with_capacity(3);
        for _ in 0..3 {
            let mut r = owner4.reserve_batch(4096).unwrap();
            r.mark_admitted();
            batch4.push(r);
        }
        owner4.state.lock().retired = true;
        let owner_acq_before4 =
            mutex_diagnostics::test_thread_acquisition_count(MutexLockKind::ReservationOwnerRetire);
        let (counts4, result) = WalV7OwnedBatchReservation::retire_durable_batch(
            batch4.into_iter().enumerate().map(|(idx, r)| (r, idx > 0)),
        );
        result.unwrap();
        assert_eq!(
            mutex_diagnostics::test_thread_acquisition_count(MutexLockKind::ReservationOwnerRetire)
                - owner_acq_before4,
            1
        );
        assert_eq!(counts4.consolidated_fast_path, 3);
        assert_eq!(owner4.state.lock().active_batch_operations, 0);
        assert!(owner4.state.lock().reservations.is_empty());
        assert_eq!(ledger.snapshot(), before4);
    }

    #[test]
    fn retire_durable_batch_reclaims_buffer_on_mid_batch_ledger_underflow() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 1024 * 1024,
            max_source_spool_bytes: 1024 * 1024,
            max_recovery_workspace_bytes: 1024 * 1024,
            max_buffer_memory_bytes: 1024 * 1024,
            max_seal_index_bytes: 1024 * 1024,
        })
        .unwrap();
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: None,
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::new(),
            }),
        });

        let mut r1 = owner.reserve_batch(4096).unwrap();
        r1.mark_admitted();
        let mut r2 = owner.reserve_batch(4096).unwrap();
        r2.mark_admitted();
        // Inflate r2's frontier_source_credit beyond its source_spool_bytes so
        // finish_durable_batch_entry hits AccountingUnderflow inside the ledger.
        r2.frontier_source_credit = u64::MAX / 2;
        let mut r3 = owner.reserve_batch(4096).unwrap();
        r3.mark_admitted();

        let before = ledger.snapshot();
        let (counts, result) =
            WalV7OwnedBatchReservation::retire_durable_batch([(r1, false), (r2, true), (r3, true)]);
        assert_eq!(result, Err(WalV7ReservationError::AccountingUnderflow));
        assert_eq!(counts.consolidated_fast_path, 2);

        let after = ledger.snapshot();
        assert_eq!(
            after.buffer_memory_bytes, 0,
            "buffer charges for all 3 reservations must be reclaimed even on mid-batch ledger error"
        );
        assert_eq!(
            before.logical_wal_bytes - after.logical_wal_bytes,
            WAL_V7_FRAME_LEN as u64,
            "r3 must release its unused frontier credit while r1 retains its credit"
        );
        assert_eq!(owner.state.lock().active_batch_operations, 0);
    }

    #[test]
    fn retire_durable_batch_flushes_separately_across_interleaved_owners() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 1024 * 1024,
            max_source_spool_bytes: 1024 * 1024,
            max_recovery_workspace_bytes: 1024 * 1024,
            max_buffer_memory_bytes: 1024 * 1024,
            max_seal_index_bytes: 1024 * 1024,
        })
        .unwrap();
        let make_owner = || {
            Arc::new(WalV7ReservationOwner {
                ledger: ledger.clone(),
                retained_resources: None,
                installed_dev: 0,
                installed_ino: 0,
                state: Mutex::new(WalV7ReservationOwnerState {
                    retired: false,
                    active_batch_operations: 0,
                    active_source_spool_preparations: 0,
                    durable_retained_id: None,
                    reservations: AHashMap::new(),
                }),
            })
        };

        let owner_a = make_owner();
        let owner_b = make_owner();
        let mut a1 = owner_a.reserve_batch(4096).unwrap();
        a1.mark_admitted();
        let mut b1 = owner_b.reserve_batch(4096).unwrap();
        b1.mark_admitted();
        let mut a2 = owner_a.reserve_batch(4096).unwrap();
        a2.mark_admitted();

        let before = ledger.snapshot();
        let work_gen_before = ledger.inner.state.lock().source_spool_work_generation;
        let (counts, result) =
            WalV7OwnedBatchReservation::retire_durable_batch([(a1, false), (b1, true), (a2, true)]);
        result.unwrap();
        assert_eq!(
            (counts.consolidated_fast_path, counts.pinned_fallback),
            (3, 0)
        );
        assert_eq!(
            ledger.inner.state.lock().source_spool_work_generation,
            work_gen_before + 3,
            "interleaved owners [A, B, A] must flush as 3 separate owner batches"
        );
        let after = ledger.snapshot();
        assert_eq!(after.buffer_memory_bytes, 0);
        assert_eq!(
            before.logical_wal_bytes - after.logical_wal_bytes,
            2 * WAL_V7_FRAME_LEN as u64
        );
        assert_eq!(owner_a.state.lock().active_batch_operations, 0);
        assert_eq!(owner_b.state.lock().active_batch_operations, 0);
    }

    #[test]
    fn admission_and_retire_mutex_diagnostics_are_tracked_separately() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 1024 * 1024,
            max_source_spool_bytes: 1024 * 1024,
            max_recovery_workspace_bytes: 1024 * 1024,
            max_buffer_memory_bytes: 1024 * 1024,
            max_seal_index_bytes: 1024 * 1024,
        })
        .unwrap();
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: None,
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::new(),
            }),
        });

        let owner_admit_before = mutex_diagnostics::test_thread_acquisition_count(
            MutexLockKind::ReservationOwnerAdmission,
        );
        let owner_retire_before =
            mutex_diagnostics::test_thread_acquisition_count(MutexLockKind::ReservationOwnerRetire);
        let ledger_admit_before = mutex_diagnostics::test_thread_acquisition_count(
            MutexLockKind::ResourceLedgerAdmission,
        );
        let ledger_retire_before =
            mutex_diagnostics::test_thread_acquisition_count(MutexLockKind::ResourceLedgerRetire);

        let mut r = owner.reserve_batch(4096).unwrap();
        r.mark_admitted();
        assert_eq!(
            mutex_diagnostics::test_thread_acquisition_count(
                MutexLockKind::ReservationOwnerAdmission
            ) - owner_admit_before,
            1
        );
        assert_eq!(
            mutex_diagnostics::test_thread_acquisition_count(
                MutexLockKind::ResourceLedgerAdmission
            ) - ledger_admit_before,
            1
        );
        assert_eq!(
            mutex_diagnostics::test_thread_acquisition_count(MutexLockKind::ReservationOwnerRetire)
                - owner_retire_before,
            0
        );
        assert_eq!(
            mutex_diagnostics::test_thread_acquisition_count(MutexLockKind::ResourceLedgerRetire)
                - ledger_retire_before,
            0
        );

        let (_, res) = WalV7OwnedBatchReservation::retire_durable_batch([(r, false)]);
        res.unwrap();
        assert_eq!(
            mutex_diagnostics::test_thread_acquisition_count(MutexLockKind::ReservationOwnerRetire)
                - owner_retire_before,
            1
        );
        assert_eq!(
            mutex_diagnostics::test_thread_acquisition_count(MutexLockKind::ResourceLedgerRetire)
                - ledger_retire_before,
            1
        );
    }

    #[test]
    fn finish_durable_batches_coalesces_retained_entries_and_releases_cleanly() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 64 * 1024 * 1024,
            max_source_spool_bytes: 64 * 1024 * 1024,
            max_recovery_workspace_bytes: 64 * 1024 * 1024,
            max_buffer_memory_bytes: 64 * 1024 * 1024,
            max_seal_index_bytes: 16 * 1024 * 1024,
        })
        .unwrap();
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: None,
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::new(),
            }),
        });

        let single_charge = WalV7ResourceCharge::for_batch(4096).unwrap();

        const TOTAL_BATCHES: usize = 1_000;
        let mut released_frontier_count: u64 = 0;
        for chunk in 0..(TOTAL_BATCHES / 8) {
            let mut batch_res = Vec::with_capacity(8);
            for i in 0..8 {
                let mut r = owner.reserve_batch(4096).unwrap();
                r.mark_admitted();
                let release_frontier = (chunk * 8 + i) % 3 != 0;
                if release_frontier {
                    released_frontier_count += 1;
                }
                batch_res.push((r, release_frontier));
            }
            let (finished, res) = WalV7OwnedBatchReservation::retire_durable_batch(batch_res);
            res.unwrap();
            assert_eq!(
                finished.consolidated_fast_path + finished.pinned_fallback,
                8
            );
        }

        let expected_logical = single_charge.logical_wal_bytes * TOTAL_BATCHES as u64
            - released_frontier_count * WAL_V7_FRAME_LEN as u64;
        let expected_spool = single_charge.source_spool_bytes * TOTAL_BATCHES as u64
            - released_frontier_count * WAL_V7_FRAME_LEN as u64;

        assert!(owner.state.lock().reservations.len() <= 2);
        assert!(ledger.inner.state.lock().reservations.len() <= 2);
        let snap = owner.snapshot();
        assert_eq!(
            snap,
            WalV7ResourceCharge {
                logical_wal_bytes: expected_logical,
                source_spool_bytes: expected_spool,
                recovery_workspace_bytes: single_charge.recovery_workspace_bytes
                    * TOTAL_BATCHES as u64,
                buffer_memory_bytes: 0,
                seal_index_bytes: single_charge.seal_index_bytes * TOTAL_BATCHES as u64,
            }
        );

        owner.release_logical_after_archive(1).unwrap();
        assert_eq!(
            owner.snapshot(),
            WalV7ResourceCharge {
                logical_wal_bytes: 0,
                source_spool_bytes: expected_spool,
                recovery_workspace_bytes: single_charge.recovery_workspace_bytes
                    * TOTAL_BATCHES as u64,
                buffer_memory_bytes: 0,
                seal_index_bytes: single_charge.seal_index_bytes * TOTAL_BATCHES as u64,
            }
        );

        owner.retire_after_durable_cleanup().unwrap();
        assert_eq!(owner.snapshot(), WalV7ResourceCharge::default());
        assert!(owner.state.lock().reservations.is_empty());
        assert!(ledger.inner.state.lock().reservations.is_empty());
    }

    #[test]
    fn finish_durable_batches_mixed_pinned_and_unpinned_stays_consistent() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 64 * 1024 * 1024,
            max_source_spool_bytes: 64 * 1024 * 1024,
            max_recovery_workspace_bytes: 64 * 1024 * 1024,
            max_buffer_memory_bytes: 64 * 1024 * 1024,
            max_seal_index_bytes: 16 * 1024 * 1024,
        })
        .unwrap();
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: None,
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::new(),
            }),
        });

        let single_charge = WalV7ResourceCharge::for_batch(4096).unwrap();
        let mut batch_res = Vec::new();
        let mut pins = Vec::new();
        let mut released_frontier_count = 0_u64;
        for i in 0..32_usize {
            let mut r = owner.reserve_batch(4096).unwrap();
            r.mark_admitted();
            if i % 4 == 0 {
                pins.push(r.pin_buffer());
            }
            let release_frontier = i % 2 == 0;
            if release_frontier {
                released_frontier_count += 1;
            }
            batch_res.push((r, release_frontier));
        }

        let (counts, res) = WalV7OwnedBatchReservation::retire_durable_batch(batch_res);
        res.unwrap();
        assert_eq!(counts.consolidated_fast_path, 24);
        assert_eq!(counts.pinned_fallback, 8);
        assert_eq!(pins.len(), 8);

        // Buffer charges for pinned batches stay held until their pins drop.
        assert_eq!(
            owner.snapshot().buffer_memory_bytes,
            single_charge.buffer_memory_bytes * 8
        );
        drop(pins);

        let expected_logical = single_charge.logical_wal_bytes * 32
            - released_frontier_count * WAL_V7_FRAME_LEN as u64;
        let expected_spool = single_charge.source_spool_bytes * 32
            - released_frontier_count * WAL_V7_FRAME_LEN as u64;
        assert_eq!(
            owner.snapshot(),
            WalV7ResourceCharge {
                logical_wal_bytes: expected_logical,
                source_spool_bytes: expected_spool,
                recovery_workspace_bytes: single_charge.recovery_workspace_bytes * 32,
                buffer_memory_bytes: 0,
                seal_index_bytes: single_charge.seal_index_bytes * 32,
            }
        );

        owner.release_logical_after_archive(1).unwrap();
        assert_eq!(owner.snapshot().logical_wal_bytes, 0);
        assert_eq!(owner.snapshot().source_spool_bytes, expected_spool);

        owner.retire_after_durable_cleanup().unwrap();
        assert_eq!(owner.snapshot(), WalV7ResourceCharge::default());
        assert!(owner.state.lock().reservations.is_empty());
        assert!(ledger.inner.state.lock().reservations.is_empty());
    }

    #[test]
    fn finish_durable_batches_multi_owner_shared_ledger_interleaved_cleanup() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 64 * 1024 * 1024,
            max_source_spool_bytes: 64 * 1024 * 1024,
            max_recovery_workspace_bytes: 64 * 1024 * 1024,
            max_buffer_memory_bytes: 64 * 1024 * 1024,
            max_seal_index_bytes: 16 * 1024 * 1024,
        })
        .unwrap();
        let make_owner = || {
            Arc::new(WalV7ReservationOwner {
                ledger: ledger.clone(),
                retained_resources: None,
                installed_dev: 0,
                installed_ino: 0,
                state: Mutex::new(WalV7ReservationOwnerState {
                    retired: false,
                    active_batch_operations: 0,
                    active_source_spool_preparations: 0,
                    durable_retained_id: None,
                    reservations: AHashMap::new(),
                }),
            })
        };
        let owner_a = make_owner();
        let owner_b = make_owner();

        let single_charge = WalV7ResourceCharge::for_batch(4096).unwrap();
        let per_batch_retained = WalV7ResourceCharge {
            logical_wal_bytes: single_charge.logical_wal_bytes - WAL_V7_FRAME_LEN as u64,
            source_spool_bytes: single_charge.source_spool_bytes - WAL_V7_FRAME_LEN as u64,
            recovery_workspace_bytes: single_charge.recovery_workspace_bytes,
            buffer_memory_bytes: 0,
            seal_index_bytes: single_charge.seal_index_bytes,
        };

        let retire_n = |owner: &Arc<WalV7ReservationOwner>, n: usize| {
            let mut batch_res = Vec::with_capacity(n);
            for _ in 0..n {
                let mut r = owner.reserve_batch(4096).unwrap();
                r.mark_admitted();
                batch_res.push((r, true));
            }
            let (counts, res) = WalV7OwnedBatchReservation::retire_durable_batch(batch_res);
            res.unwrap();
            assert_eq!(counts.consolidated_fast_path, n as u64);
        };

        retire_n(&owner_a, 16);
        retire_n(&owner_b, 12);
        assert!(owner_a.state.lock().reservations.len() <= 2);
        assert!(owner_b.state.lock().reservations.len() <= 2);

        owner_a.release_logical_after_archive(1).unwrap();
        retire_n(&owner_b, 8);
        owner_a.retire_after_durable_cleanup().unwrap();

        assert_eq!(
            ledger.snapshot(),
            WalV7ResourceCharge {
                logical_wal_bytes: per_batch_retained.logical_wal_bytes * 20,
                source_spool_bytes: per_batch_retained.source_spool_bytes * 20,
                recovery_workspace_bytes: per_batch_retained.recovery_workspace_bytes * 20,
                buffer_memory_bytes: 0,
                seal_index_bytes: per_batch_retained.seal_index_bytes * 20,
            }
        );

        owner_b.release_logical_after_archive(2).unwrap();
        owner_b.retire_after_durable_cleanup().unwrap();
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
        assert!(ledger.inner.state.lock().reservations.is_empty());
    }

    #[test]
    fn finish_durable_batches_partial_failure_preserves_anchor_and_ledger_consistency() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 64 * 1024 * 1024,
            max_source_spool_bytes: 64 * 1024 * 1024,
            max_recovery_workspace_bytes: 64 * 1024 * 1024,
            max_buffer_memory_bytes: 64 * 1024 * 1024,
            max_seal_index_bytes: 16 * 1024 * 1024,
        })
        .unwrap();
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: None,
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::new(),
            }),
        });

        let mut ops = Vec::new();
        for _ in 0..4 {
            let mut r = owner.reserve_batch(4096).unwrap();
            r.mark_admitted();
            ops.push(r);
        }
        let ids: Vec<u64> = ops.iter().map(|r| r.operation.id).collect();

        // Mark operations finished so Drop does not re-run `finish_batch_operation`
        // while we drive `ledger.finish_durable_batches` directly.
        for r in &mut ops {
            if let Some(op) = Arc::get_mut(&mut r.operation) {
                op.finished = true;
            }
        }

        let sum_charges = |charges: &[WalV7ResourceCharge]| -> WalV7ResourceCharge {
            charges
                .iter()
                .copied()
                .fold(WalV7ResourceCharge::default(), |acc, c| {
                    acc.checked_add(c).unwrap()
                })
        };
        let assert_maps_match_snapshot = || {
            let owner_state = owner.state.lock();
            let ledger_state = ledger.inner.state.lock();
            let owner_sum = sum_charges(
                &owner_state
                    .reservations
                    .values()
                    .map(|r| r.charge)
                    .collect::<Vec<_>>(),
            );
            let ledger_sum = sum_charges(
                &ledger_state
                    .reservations
                    .values()
                    .copied()
                    .collect::<Vec<_>>(),
            );
            assert_eq!(owner_sum, ledger_state.charged);
            assert_eq!(ledger_sum, ledger_state.charged);
        };

        {
            let mut state = owner.state.lock();
            let WalV7ReservationOwnerState {
                reservations,
                durable_retained_id,
                ..
            } = &mut *state;
            let (finished, res) = ledger.finish_durable_batches(
                reservations,
                durable_retained_id,
                [(ids[0], WalV7DurableRetirementCredits::default())],
            );
            assert_eq!(finished, 1);
            res.unwrap();

            // Partial failure with unknown ID in the middle of valid IDs.
            let one_frontier =
                WalV7DurableRetirementCredits::from_frame_counts(1, 0, WAL_V7_FRAME_LEN as u64);
            let (finished, res) = ledger.finish_durable_batches(
                reservations,
                durable_retained_id,
                [
                    (ids[1], one_frontier),
                    (u64::MAX, one_frontier),
                    (ids[2], one_frontier),
                ],
            );
            assert_eq!(finished, 2);
            assert_eq!(res, Err(WalV7ReservationError::UnknownReservation));

            // Underflow frontier credit on ids[3] reclaims buffer memory but returns error.
            let (finished, res) = ledger.finish_durable_batches(
                reservations,
                durable_retained_id,
                [(
                    ids[3],
                    WalV7DurableRetirementCredits::from_frame_counts(1, 0, 1024 * 1024),
                )],
            );
            assert_eq!(finished, 0);
            assert_eq!(res, Err(WalV7ReservationError::AccountingUnderflow));
        }
        assert_maps_match_snapshot();

        // Complete ids[3] cleanly without frontier credit and clear active ops for cleanup.
        {
            let mut state = owner.state.lock();
            let WalV7ReservationOwnerState {
                reservations,
                durable_retained_id,
                active_batch_operations,
                ..
            } = &mut *state;
            let (finished, res) = ledger.finish_durable_batches(
                reservations,
                durable_retained_id,
                [(ids[3], WalV7DurableRetirementCredits::default())],
            );
            assert_eq!(finished, 1);
            res.unwrap();
            *active_batch_operations = 0;
        }
        assert_maps_match_snapshot();

        owner.release_logical_after_archive(1).unwrap();
        owner.retire_after_durable_cleanup().unwrap();
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
        assert!(owner.state.lock().reservations.is_empty());
        assert!(ledger.inner.state.lock().reservations.is_empty());
    }

    #[test]
    fn finish_durable_batches_v8_large_allocation_unit_coalesces_cleanly() {
        for unit in [8192_u64, 16384_u64] {
            let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
                max_logical_wal_bytes: 64 * 1024 * 1024,
                max_source_spool_bytes: 64 * 1024 * 1024,
                max_recovery_workspace_bytes: 64 * 1024 * 1024,
                max_buffer_memory_bytes: 64 * 1024 * 1024,
                max_seal_index_bytes: 16 * 1024 * 1024,
            })
            .unwrap();
            let owner = Arc::new(WalV7ReservationOwner {
                ledger: ledger.clone(),
                retained_resources: None,
                installed_dev: 0,
                installed_ino: 0,
                state: Mutex::new(WalV7ReservationOwnerState {
                    retired: false,
                    active_batch_operations: 0,
                    active_source_spool_preparations: 0,
                    durable_retained_id: None,
                    reservations: AHashMap::new(),
                }),
            });

            let mut charge = WalV7ResourceCharge::for_batch(4096).unwrap();
            charge.source_spool_bytes = unit * 2;

            const TOTAL: usize = 64;
            let mut released_frontier_count = 0_u64;
            for chunk in 0..(TOTAL / 8) {
                let mut batch_res = Vec::with_capacity(8);
                for i in 0..8 {
                    let mut r = owner.reserve_batch_charge(charge, unit).unwrap();
                    r.mark_admitted();
                    let release_frontier = (chunk * 8 + i) % 2 == 0;
                    if release_frontier {
                        released_frontier_count += 1;
                    }
                    batch_res.push((r, release_frontier));
                }
                let (counts, res) = WalV7OwnedBatchReservation::retire_durable_batch(batch_res);
                res.unwrap();
                assert_eq!(counts.consolidated_fast_path, 8);
            }

            assert!(owner.state.lock().reservations.len() <= 2);
            assert!(ledger.inner.state.lock().reservations.len() <= 2);
            assert_eq!(
                owner.snapshot(),
                WalV7ResourceCharge {
                    logical_wal_bytes: charge.logical_wal_bytes * TOTAL as u64
                        - released_frontier_count * WAL_V7_FRAME_LEN as u64,
                    source_spool_bytes: charge.source_spool_bytes * TOTAL as u64
                        - released_frontier_count * unit,
                    recovery_workspace_bytes: charge.recovery_workspace_bytes * TOTAL as u64,
                    buffer_memory_bytes: 0,
                    seal_index_bytes: charge.seal_index_bytes * TOTAL as u64,
                }
            );

            owner.release_logical_after_archive(1).unwrap();
            owner.retire_after_durable_cleanup().unwrap();
            assert_eq!(owner.snapshot(), WalV7ResourceCharge::default());
            assert!(owner.state.lock().reservations.is_empty());
            assert!(ledger.inner.state.lock().reservations.is_empty());
        }
    }

    #[test]
    fn retire_durable_batch_with_data_credits_reclaims_packed_data_and_preserves_seal_index() {
        let unit = WAL_V7_FRAME_LEN as u64;
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 1024 * 1024,
            max_source_spool_bytes: 1024 * 1024,
            max_recovery_workspace_bytes: 1024 * 1024,
            max_buffer_memory_bytes: 1024 * 1024,
            max_seal_index_bytes: 1024 * 1024,
        })
        .unwrap();
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: None,
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::new(),
            }),
        });

        let mut charge = WalV7ResourceCharge::for_batch(64).unwrap();
        assert_eq!(charge.logical_wal_bytes, 2 * WAL_V7_FRAME_LEN as u64);
        charge.source_spool_bytes = 2 * unit;

        // Fast path: 3 packed tickets share 1 PackedData page (4 KiB) + 1 FRONTIER (4 KiB).
        let gen_before = ledger.inner.state.lock().source_spool_generation;
        let mut r0 = owner.reserve_batch_charge(charge, unit).unwrap();
        r0.mark_admitted();
        let mut r1 = owner.reserve_batch_charge(charge, unit).unwrap();
        r1.mark_admitted();
        let mut r2 = owner.reserve_batch_charge(charge, unit).unwrap();
        r2.mark_admitted();

        let (counts, res) = WalV7OwnedBatchReservation::retire_durable_batch_with_data_credits([
            (r0, false, true),
            (r1, true, true),
            (r2, true, false),
        ]);
        res.unwrap();
        assert_eq!(counts.consolidated_fast_path, 3);
        assert_eq!(counts.pinned_fallback, 0);
        assert_eq!(
            ledger.snapshot(),
            WalV7ResourceCharge {
                logical_wal_bytes: 2 * WAL_V7_FRAME_LEN as u64,
                source_spool_bytes: 2 * unit,
                recovery_workspace_bytes: charge.recovery_workspace_bytes * 3,
                buffer_memory_bytes: 0,
                seal_index_bytes: charge.seal_index_bytes * 3,
            }
        );
        assert_ne!(
            ledger.inner.state.lock().source_spool_generation,
            gen_before
        );

        // Pinned fallback path: holding a buffer pin on an interior ticket must
        // reclaim both unused DATA and unused FRONTIER credits immediately,
        // and release buffer memory when the pin drops.
        let mut p0 = owner.reserve_batch_charge(charge, unit).unwrap();
        p0.mark_admitted();
        let mut p1 = owner.reserve_batch_charge(charge, unit).unwrap();
        p1.mark_admitted();
        let pin = p1.pin_buffer();
        let mut p2 = owner.reserve_batch_charge(charge, unit).unwrap();
        p2.mark_admitted();

        let (counts, res) = WalV7OwnedBatchReservation::retire_durable_batch_with_data_credits([
            (p0, false, true),
            (p1, true, true),
            (p2, true, false),
        ]);
        res.unwrap();
        assert_eq!(counts.consolidated_fast_path, 2);
        assert_eq!(counts.pinned_fallback, 1);
        assert_eq!(
            ledger.snapshot().buffer_memory_bytes,
            charge.buffer_memory_bytes
        );
        drop(pin);
        assert_eq!(
            ledger.snapshot(),
            WalV7ResourceCharge {
                logical_wal_bytes: 4 * WAL_V7_FRAME_LEN as u64,
                source_spool_bytes: 4 * unit,
                recovery_workspace_bytes: charge.recovery_workspace_bytes * 6,
                buffer_memory_bytes: 0,
                seal_index_bytes: charge.seal_index_bytes * 6,
            }
        );

        owner.release_logical_after_archive(1).unwrap();
        owner.retire_after_durable_cleanup().unwrap();
        assert_eq!(owner.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn retire_durable_batch_r1_large_batch_records_spill_and_cleans_up() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 16 * 1024 * 1024,
            max_source_spool_bytes: 16 * 1024 * 1024,
            max_recovery_workspace_bytes: 16 * 1024 * 1024,
            max_buffer_memory_bytes: 16 * 1024 * 1024,
            max_seal_index_bytes: 16 * 1024 * 1024,
        })
        .unwrap();
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: None,
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::new(),
            }),
        });
        let mut batch = Vec::with_capacity(20);
        for _ in 0..20 {
            let mut r = owner.reserve_batch(4096).unwrap();
            r.mark_admitted();
            batch.push(r);
        }
        let before = ledger.snapshot();
        let (counts, res) = WalV7OwnedBatchReservation::retire_durable_batch(
            batch.into_iter().enumerate().map(|(i, r)| (r, i > 0)),
        );
        res.unwrap();
        assert_eq!(counts.consolidated_fast_path, 20);
        assert_eq!(counts.pinned_fallback, 0);
        #[cfg(feature = "bench")]
        assert_eq!(
            counts.diag,
            WalV7DurableBatchRetirementDiag {
                owner_batch_count: 1,
                owner_batch_len_hist: [0, 0, 0, 0, 1, 0, 0, 0],
                batch_ops_spills: 0,
                batch_ops_grows: 1,
                items_spills: 0,
                owner_switches: 0,
                ledger_entries: 20,
            }
        );
        let after = ledger.snapshot();
        assert_eq!(after.buffer_memory_bytes, 0);
        assert_eq!(
            before.logical_wal_bytes - after.logical_wal_bytes,
            19 * WAL_V7_FRAME_LEN as u64
        );
        assert_eq!(
            before.source_spool_bytes - after.source_spool_bytes,
            19 * WAL_V7_FRAME_LEN as u64
        );
        assert_eq!(owner.state.lock().active_batch_operations, 0);
        owner.release_logical_after_archive(1).unwrap();
        owner.retire_after_durable_cleanup().unwrap();
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
        assert!(owner.state.lock().reservations.is_empty());
        assert!(ledger.inner.state.lock().reservations.is_empty());
    }

    #[test]
    fn retire_durable_batch_r1_interleaved_owners_and_pinned_diag() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 16 * 1024 * 1024,
            max_source_spool_bytes: 16 * 1024 * 1024,
            max_recovery_workspace_bytes: 16 * 1024 * 1024,
            max_buffer_memory_bytes: 16 * 1024 * 1024,
            max_seal_index_bytes: 16 * 1024 * 1024,
        })
        .unwrap();
        let make_owner = || {
            Arc::new(WalV7ReservationOwner {
                ledger: ledger.clone(),
                retained_resources: None,
                installed_dev: 0,
                installed_ino: 0,
                state: Mutex::new(WalV7ReservationOwnerState {
                    retired: false,
                    active_batch_operations: 0,
                    active_source_spool_preparations: 0,
                    durable_retained_id: None,
                    reservations: AHashMap::new(),
                }),
            })
        };
        let owner_a = make_owner();
        let owner_b = make_owner();

        // Sequence: [A, A, B(pinned), B, A] -> batches: [A, A] (len 2), switch not triggered
        // because pinned flushes before B(pinned); then [B] (len 1), then switch to [A] (len 1).
        let mut a1 = owner_a.reserve_batch(4096).unwrap();
        a1.mark_admitted();
        let mut a2 = owner_a.reserve_batch(4096).unwrap();
        a2.mark_admitted();
        let mut b_pin = owner_b.reserve_batch(4096).unwrap();
        let pin = b_pin.pin_buffer();
        b_pin.mark_admitted();
        let mut b2 = owner_b.reserve_batch(4096).unwrap();
        b2.mark_admitted();
        let mut a3 = owner_a.reserve_batch(4096).unwrap();
        a3.mark_admitted();

        let (counts, res) = WalV7OwnedBatchReservation::retire_durable_batch([
            (a1, false),
            (a2, true),
            (b_pin, true),
            (b2, true),
            (a3, true),
        ]);
        res.unwrap();
        assert_eq!(counts.consolidated_fast_path, 4);
        assert_eq!(counts.pinned_fallback, 1);
        #[cfg(feature = "bench")]
        assert_eq!(
            counts.diag,
            WalV7DurableBatchRetirementDiag {
                owner_batch_count: 3,
                owner_batch_len_hist: [2, 1, 0, 0, 0, 0, 0, 0],
                batch_ops_spills: 0,
                batch_ops_grows: 1,
                items_spills: 0,
                owner_switches: 1,
                ledger_entries: 4,
            }
        );
        drop(pin);
        assert_eq!(owner_a.state.lock().active_batch_operations, 0);
        assert_eq!(owner_b.state.lock().active_batch_operations, 0);
        owner_a.release_logical_after_archive(1).unwrap();
        owner_a.retire_after_durable_cleanup().unwrap();
        owner_b.release_logical_after_archive(1).unwrap();
        owner_b.retire_after_durable_cleanup().unwrap();
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn retire_durable_batch_r1_partial_failure_over_16_items() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 16 * 1024 * 1024,
            max_source_spool_bytes: 16 * 1024 * 1024,
            max_recovery_workspace_bytes: 16 * 1024 * 1024,
            max_buffer_memory_bytes: 16 * 1024 * 1024,
            max_seal_index_bytes: 16 * 1024 * 1024,
        })
        .unwrap();
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: None,
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::new(),
            }),
        });
        let mut batch = Vec::with_capacity(18);
        for i in 0..18 {
            let mut r = owner.reserve_batch(4096).unwrap();
            r.mark_admitted();
            if i == 9 {
                // Corrupt one reservation's ledger entry to trigger mid-batch error.
                r.frontier_source_credit = 1024 * 1024;
            }
            batch.push(r);
        }
        let (counts, res) = WalV7OwnedBatchReservation::retire_durable_batch(
            batch.into_iter().enumerate().map(|(i, r)| (r, i > 0)),
        );
        assert_eq!(res, Err(WalV7ReservationError::AccountingUnderflow));
        assert_eq!(counts.consolidated_fast_path, 17);
        assert_eq!(counts.pinned_fallback, 0);
        #[cfg(feature = "bench")]
        assert_eq!(
            counts.diag,
            WalV7DurableBatchRetirementDiag {
                owner_batch_count: 1,
                owner_batch_len_hist: [0, 0, 0, 0, 1, 0, 0, 0],
                batch_ops_spills: 0,
                batch_ops_grows: 1,
                items_spills: 0,
                owner_switches: 0,
                ledger_entries: 18,
            }
        );
        // All 18 ops were marked finished so active_batch_operations dropped to 0
        // and buffer memory was reclaimed even for the failing entry.
        assert_eq!(owner.state.lock().active_batch_operations, 0);
        assert_eq!(ledger.snapshot().buffer_memory_bytes, 0);
    }

    #[test]
    fn finish_durable_batches_r2_re_retiring_anchor_mid_batch_flushes_accumulated_charge() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 16 * 1024 * 1024,
            max_source_spool_bytes: 16 * 1024 * 1024,
            max_recovery_workspace_bytes: 16 * 1024 * 1024,
            max_buffer_memory_bytes: 16 * 1024 * 1024,
            max_seal_index_bytes: 16 * 1024 * 1024,
        })
        .unwrap();
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: None,
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::new(),
            }),
        });

        let mut ids = Vec::with_capacity(5);
        for _ in 0..5 {
            let mut r = owner.reserve_batch(4096).unwrap();
            r.mark_admitted();
            let id = r.operation.id;
            std::mem::forget(r);
            ids.push(id);
        }

        let assert_maps_match_snapshot = || {
            let ledger_state = ledger.inner.state.lock();
            let owner_state = owner.state.lock();
            let owner_sum = owner_state
                .reservations
                .values()
                .fold(WalV7ResourceCharge::default(), |acc, r| {
                    acc.checked_add(r.charge).unwrap()
                });
            let ledger_sum = ledger_state
                .reservations
                .values()
                .copied()
                .fold(WalV7ResourceCharge::default(), |acc, c| {
                    acc.checked_add(c).unwrap()
                });
            assert_eq!(owner_sum, ledger_state.charged);
            assert_eq!(ledger_sum, ledger_state.charged);
            assert_eq!(
                owner_state.reservations.len(),
                ledger_state.reservations.len()
            );
        };

        let one_frontier =
            WalV7DurableRetirementCredits::from_frame_counts(1, 0, WAL_V7_FRAME_LEN as u64);
        {
            let mut state = owner.state.lock();
            let WalV7ReservationOwnerState {
                reservations,
                durable_retained_id,
                active_batch_operations,
                ..
            } = &mut *state;
            // Establish anchor ids[0].
            let (finished, res) = ledger.finish_durable_batches(
                reservations,
                durable_retained_id,
                [(ids[0], WalV7DurableRetirementCredits::default())],
            );
            assert_eq!(finished, 1);
            res.unwrap();
            assert_eq!(*durable_retained_id, Some(ids[0]));

            // Coalesce ids[1] & ids[2] into dirty cached anchor ids[0], then
            // re-retire ids[0] mid-batch (flushing the accumulated charge first),
            // and finally coalesce ids[3] & ids[4] into the refreshed anchor.
            let (finished, res) = ledger.finish_durable_batches(
                reservations,
                durable_retained_id,
                [
                    (ids[1], one_frontier),
                    (ids[2], one_frontier),
                    (ids[0], WalV7DurableRetirementCredits::default()),
                    (ids[3], one_frontier),
                    (ids[4], one_frontier),
                ],
            );
            assert_eq!(finished, 5);
            res.unwrap();
            assert_eq!(*durable_retained_id, Some(ids[0]));
            assert_eq!(reservations.len(), 1);
            *active_batch_operations = 0;
        }
        assert_maps_match_snapshot();
        assert_eq!(ledger.snapshot().buffer_memory_bytes, 0);

        owner.release_logical_after_archive(1).unwrap();
        owner.retire_after_durable_cleanup().unwrap();
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
        assert!(owner.state.lock().reservations.is_empty());
        assert!(ledger.inner.state.lock().reservations.is_empty());
    }

    #[test]
    fn finish_durable_batches_r2_empty_retained_clears_anchor_and_partial_failures_preserve_coalescing()
     {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 16 * 1024 * 1024,
            max_source_spool_bytes: 16 * 1024 * 1024,
            max_recovery_workspace_bytes: 16 * 1024 * 1024,
            max_buffer_memory_bytes: 16 * 1024 * 1024,
            max_seal_index_bytes: 16 * 1024 * 1024,
        })
        .unwrap();
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: None,
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::new(),
            }),
        });

        let mut ids = Vec::with_capacity(5);
        for _ in 0..5 {
            let mut r = owner.reserve_batch(4096).unwrap();
            r.mark_admitted();
            let id = r.operation.id;
            std::mem::forget(r);
            ids.push(id);
        }

        // First item retires completely (`retained.is_empty()`) by releasing its
        // full charge directly via ledger, clearing `durable_retained_id`.
        let full_charge = owner.state.lock().reservations.get(&ids[0]).unwrap().charge;
        let full_credits = WalV7DurableRetirementCredits {
            logical_wal_bytes: full_charge.logical_wal_bytes,
            source_spool_bytes: full_charge.source_spool_bytes,
        };
        let one_frontier =
            WalV7DurableRetirementCredits::from_frame_counts(1, 0, WAL_V7_FRAME_LEN as u64);
        let underflow_credits = WalV7DurableRetirementCredits::from_frame_counts(1, 0, 1024 * 1024);

        {
            let mut state = owner.state.lock();
            let WalV7ReservationOwnerState {
                reservations,
                durable_retained_id,
                active_batch_operations,
                ..
            } = &mut *state;

            // Zero out non-buffer/non-wal/non-spool fields on ids[0] so `retained.is_empty()`.
            {
                let mut lstate = ledger.inner.state.lock();
                let reduced = WalV7ResourceCharge {
                    logical_wal_bytes: full_charge.logical_wal_bytes,
                    source_spool_bytes: full_charge.source_spool_bytes,
                    buffer_memory_bytes: full_charge.buffer_memory_bytes,
                    ..WalV7ResourceCharge::default()
                };
                let diff = full_charge.checked_sub(reduced).unwrap();
                lstate.charged = lstate.charged.checked_sub(diff).unwrap();
                lstate.reservations.insert(ids[0], reduced);
                reservations.get_mut(&ids[0]).unwrap().charge = reduced;
            }
            *durable_retained_id = Some(ids[0]);

            let (finished, res) = ledger.finish_durable_batches(
                reservations,
                durable_retained_id,
                [
                    (ids[0], full_credits),
                    (u64::MAX, one_frontier),
                    (ids[1], WalV7DurableRetirementCredits::default()),
                    (ids[2], underflow_credits),
                    (ids[3], one_frontier),
                    (ids[4], one_frontier),
                ],
            );
            assert_eq!(finished, 4);
            assert_eq!(res, Err(WalV7ReservationError::UnknownReservation));
            assert_eq!(*durable_retained_id, Some(ids[1]));
            assert!(!reservations.contains_key(&ids[0]));
            assert!(!reservations.contains_key(&ids[3]));
            assert!(!reservations.contains_key(&ids[4]));
            assert!(reservations.contains_key(&ids[1]));
            assert!(reservations.contains_key(&ids[2]));
            *active_batch_operations = 0;
        }

        let ledger_state = ledger.inner.state.lock();
        let owner_state = owner.state.lock();
        let owner_sum = owner_state
            .reservations
            .values()
            .fold(WalV7ResourceCharge::default(), |acc, r| {
                acc.checked_add(r.charge).unwrap()
            });
        let ledger_sum = ledger_state
            .reservations
            .values()
            .copied()
            .fold(WalV7ResourceCharge::default(), |acc, c| {
                acc.checked_add(c).unwrap()
            });
        assert_eq!(owner_sum, ledger_state.charged);
        assert_eq!(ledger_sum, ledger_state.charged);
        assert_eq!(ledger_state.charged.buffer_memory_bytes, 0);
        drop(owner_state);
        drop(ledger_state);

        owner.release_logical_after_archive(1).unwrap();
        owner.retire_after_durable_cleanup().unwrap();
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn retire_durable_batch_r3_scratch_reuse_zero_grows_and_error_clears_elements() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 16 * 1024 * 1024,
            max_source_spool_bytes: 16 * 1024 * 1024,
            max_recovery_workspace_bytes: 16 * 1024 * 1024,
            max_buffer_memory_bytes: 16 * 1024 * 1024,
            max_seal_index_bytes: 16 * 1024 * 1024,
        })
        .unwrap();
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: None,
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: None,
                reservations: AHashMap::new(),
            }),
        });
        let mut scratch = WalV7RetirementScratch::default();

        // 1. First 20-item batch allocates once.
        let mut batch1 = Vec::with_capacity(20);
        for _ in 0..20 {
            let mut r = owner.reserve_batch(4096).unwrap();
            r.mark_admitted();
            batch1.push(r);
        }
        let (counts1, res1) =
            WalV7OwnedBatchReservation::retire_durable_batch_with_data_credits_using_scratch(
                batch1
                    .into_iter()
                    .enumerate()
                    .map(|(i, r)| (r, i > 0, false)),
                &mut scratch,
            );
        res1.unwrap();
        assert_eq!(counts1.consolidated_fast_path, 20);
        #[cfg(feature = "bench")]
        {
            assert_eq!(counts1.diag.batch_ops_spills, 0);
            assert_eq!(counts1.diag.batch_ops_grows, 1);
        }
        assert!(scratch.is_empty());
        assert!(scratch.capacity() >= 20);

        // 2. Second 20-item batch reuses capacity with zero grows.
        let mut batch2 = Vec::with_capacity(20);
        for _ in 0..20 {
            let mut r = owner.reserve_batch(4096).unwrap();
            r.mark_admitted();
            batch2.push(r);
        }
        let (counts2, res2) =
            WalV7OwnedBatchReservation::retire_durable_batch_with_data_credits_using_scratch(
                batch2
                    .into_iter()
                    .enumerate()
                    .map(|(i, r)| (r, i > 0, false)),
                &mut scratch,
            );
        res2.unwrap();
        assert_eq!(counts2.consolidated_fast_path, 20);
        #[cfg(feature = "bench")]
        {
            assert_eq!(counts2.diag.batch_ops_spills, 0);
            assert_eq!(counts2.diag.batch_ops_grows, 0);
        }
        assert!(scratch.is_empty());
        assert!(scratch.capacity() >= 20);

        // 3. Error batch (mid-batch underflow) clears elements without leaking and keeps capacity.
        let mut batch3 = Vec::with_capacity(18);
        for i in 0..18 {
            let mut r = owner.reserve_batch(4096).unwrap();
            r.mark_admitted();
            if i == 9 {
                r.frontier_source_credit = 1024 * 1024;
            }
            batch3.push(r);
        }
        let (counts3, res3) =
            WalV7OwnedBatchReservation::retire_durable_batch_with_data_credits_using_scratch(
                batch3
                    .into_iter()
                    .enumerate()
                    .map(|(i, r)| (r, i > 0, false)),
                &mut scratch,
            );
        assert_eq!(res3, Err(WalV7ReservationError::AccountingUnderflow));
        assert_eq!(counts3.consolidated_fast_path, 17);
        #[cfg(feature = "bench")]
        {
            assert_eq!(counts3.diag.batch_ops_spills, 0);
            assert_eq!(counts3.diag.batch_ops_grows, 0);
        }
        assert!(scratch.is_empty());
        assert!(scratch.capacity() >= 20);
        assert_eq!(owner.state.lock().active_batch_operations, 0);
        assert_eq!(ledger.snapshot().buffer_memory_bytes, 0);

        // 4. Larger 40-item batch grows exactly once.
        let mut batch4 = Vec::with_capacity(40);
        for _ in 0..40 {
            let mut r = owner.reserve_batch(4096).unwrap();
            r.mark_admitted();
            batch4.push(r);
        }
        let (counts4, res4) =
            WalV7OwnedBatchReservation::retire_durable_batch_with_data_credits_using_scratch(
                batch4
                    .into_iter()
                    .enumerate()
                    .map(|(i, r)| (r, i > 0, false)),
                &mut scratch,
            );
        res4.unwrap();
        assert_eq!(counts4.consolidated_fast_path, 40);
        #[cfg(feature = "bench")]
        {
            assert_eq!(counts4.diag.batch_ops_spills, 0);
            assert_eq!(counts4.diag.batch_ops_grows, 1);
        }
        assert!(scratch.is_empty());
        assert!(scratch.capacity() >= 40);
    }

    #[test]
    fn transfer_sealed_image_reservations_retains_charges_after_owner_drop() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 16 * 1024 * 1024,
            max_source_spool_bytes: 16 * 1024 * 1024,
            max_recovery_workspace_bytes: 16 * 1024 * 1024,
            max_buffer_memory_bytes: 16 * 1024 * 1024,
            max_seal_index_bytes: 16 * 1024 * 1024,
        })
        .unwrap();
        let retained = WalV7RetainedResources::new(ledger.clone());
        let reservation = ledger
            .reserve(WalV7ResourceCharge {
                logical_wal_bytes: 8192,
                source_spool_bytes: 16384,
                seal_index_bytes: 64,
                ..WalV7ResourceCharge::default()
            })
            .unwrap();
        let res_id = reservation.id;
        let mut reservations = AHashMap::new();
        reservations.insert(res_id, reservation);
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: Some(Arc::clone(&retained)),
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: Some(res_id),
                reservations,
            }),
        });

        let seal_index_tokens = retained
            .transfer_sealed_image_reservations(7, &owner)
            .unwrap();
        assert!(!seal_index_tokens.is_empty());
        assert!(retained.has_segment_reservation(7));
        assert!(owner.state.lock().retired);
        drop(owner);

        // Persistent and seal-index charges stay alive after dropping the owner.
        let snap = ledger.snapshot();
        assert_eq!(snap.logical_wal_bytes, 8192);
        assert_eq!(snap.source_spool_bytes, 16384);
        assert_eq!(snap.seal_index_bytes, 64);

        // Dropping the frozen MemTable's seal-index tokens releases only seal_index_bytes.
        drop(seal_index_tokens);
        let snap_after_index_drop = ledger.snapshot();
        assert_eq!(snap_after_index_drop.seal_index_bytes, 0);
        assert_eq!(snap_after_index_drop.logical_wal_bytes, 8192);
        assert_eq!(snap_after_index_drop.source_spool_bytes, 16384);

        // Releasing the segment clears remaining persistent charges back to zero.
        retained.release_segment(7);
        assert!(!retained.has_segment_reservation(7));
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn release_obligation_logical_releases_transferred_logical_wal_bytes_only() {
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 16 * 1024 * 1024,
            max_source_spool_bytes: 16 * 1024 * 1024,
            max_recovery_workspace_bytes: 16 * 1024 * 1024,
            max_buffer_memory_bytes: 16 * 1024 * 1024,
            max_seal_index_bytes: 16 * 1024 * 1024,
        })
        .unwrap();
        let retained = WalV7RetainedResources::new(ledger.clone());
        let reservation = ledger
            .reserve(WalV7ResourceCharge {
                logical_wal_bytes: 8192,
                source_spool_bytes: 16384,
                seal_index_bytes: 64,
                ..WalV7ResourceCharge::default()
            })
            .unwrap();
        let res_id = reservation.id;
        let mut reservations = AHashMap::new();
        reservations.insert(res_id, reservation);
        let owner = Arc::new(WalV7ReservationOwner {
            ledger: ledger.clone(),
            retained_resources: Some(Arc::clone(&retained)),
            installed_dev: 0,
            installed_ino: 0,
            state: Mutex::new(WalV7ReservationOwnerState {
                retired: false,
                active_batch_operations: 0,
                active_source_spool_preparations: 0,
                durable_retained_id: Some(res_id),
                reservations,
            }),
        });

        let seal_index_tokens = retained
            .transfer_sealed_image_reservations(9, &owner)
            .unwrap();
        drop(owner);
        drop(seal_index_tokens);

        let before = ledger.snapshot();
        assert_eq!(before.logical_wal_bytes, 8192);
        assert_eq!(before.source_spool_bytes, 16384);

        // Archival releases logical_wal_bytes while keeping source_spool_bytes until reclaim.
        retained.release_obligation_logical(9);
        let after_logical = ledger.snapshot();
        assert_eq!(after_logical.logical_wal_bytes, 0);
        assert_eq!(after_logical.source_spool_bytes, 16384);
        assert!(retained.has_segment_reservation(9));

        retained.release_segment(9);
        assert!(!retained.has_segment_reservation(9));
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
    }

    #[test]
    fn v9_spool_headroom_blocks_foreground_early_and_allows_successor_maintenance() {
        let headroom = crate::pitr::backpressure::V9SpoolHeadroom {
            next_gen_wal_init_bytes: 16 * 1024,
            archive_workspace_bytes: 8 * 1024,
            crash_recovery_bytes: 8 * 1024,
            inflight_drain_bytes: 8 * 1024,
        };
        let total_headroom = headroom.total_bytes().unwrap();
        let limits = WalV7ResourceLimits {
            max_logical_wal_bytes: 1024 * 1024,
            max_source_spool_bytes: 100 * 1024,
            max_recovery_workspace_bytes: 8 * 1024,
            max_buffer_memory_bytes: 1024 * 1024,
            max_seal_index_bytes: 1024 * 1024,
        };
        let ledger =
            WalV7ResourceLedger::new_with_maintenance_and_v9_spool_headroom(limits, 0, headroom)
                .unwrap();
        assert_eq!(ledger.v9_source_spool_headroom(), total_headroom);
        assert_eq!(
            ledger.effective_foreground_source_spool_limit(),
            limits.max_source_spool_bytes - total_headroom
        );
        let retained = WalV7RetainedResources::new(ledger.clone());
        assert_eq!(retained.v9_source_spool_headroom(), total_headroom);

        // Foreground fills right up to limit - headroom.
        let fg_max = limits.max_source_spool_bytes - total_headroom;
        let _fg = ledger
            .reserve(WalV7ResourceCharge {
                source_spool_bytes: fg_max,
                ..WalV7ResourceCharge::default()
            })
            .unwrap();
        assert!(matches!(
            ledger.reserve(WalV7ResourceCharge {
                source_spool_bytes: 1,
                ..WalV7ResourceCharge::default()
            }),
            Err(WalV7ReservationError::SourceSpoolLimit { .. })
        ));
        assert!(matches!(
            retained.reserve_successor(2, 8 * 1024),
            Err(WalV7ReservationError::SourceSpoolLimit { .. })
        ));

        // Maintenance successor reservation succeeds inside reserved headroom.
        let succ = retained.reserve_successor_maintenance(2, 8 * 1024).unwrap();
        retained.retain_pending_successor(2, succ).unwrap();
        retained.activate_pending_successor(2).unwrap();
        assert!(retained.has_segment_reservation(2));

        // Headroom >= max_source_spool_bytes fails closed.
        assert_eq!(
            WalV7ResourceLedger::new_with_maintenance_and_v9_spool_headroom(
                WalV7ResourceLimits {
                    max_source_spool_bytes: total_headroom,
                    ..limits
                },
                0,
                headroom,
            )
            .unwrap_err(),
            WalV7ReservationError::InvalidLimits
        );
    }
}
