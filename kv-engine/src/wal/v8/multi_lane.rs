//! Multi-lane V8 WAL container and credit-aware lane selector (RFC 041).
//!
//! Coordinates `L` independent [`WalV8ParallelOwner`] instances behind one
//! cache-line-isolated slot array and a lock-free [`LaneSelector`]. Each lane
//! preserves the complete single-file V8 protocol (page packing, embedded
//! `FRONTIER`, BLAKE3 prefix digests, and incremental `.seal` state).

use std::{
    collections::{BTreeMap, HashSet},
    fmt,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    },
};

use anyhow::{Result, ensure};

use crate::{
    pitr::manifest::ActiveBoundary,
    wal::v8::{codec::WAL_V8_HEADER_FLAG_MULTI_LANE, leader::WalV8ParallelOwner},
};

/// Upper bound on configured V8 WAL lanes per database.
pub(crate) const MAX_WAL_V8_LANES: u8 = 16;

/// Environment override for rollout and benchmark matrices (`1|2|4|...`).
pub(crate) const TOYKV_WAL_V8_LANES_ENV: &str = "TOYKV_WAL_V8_LANES";

/// Environment override decoupling WAL worker OS threads from lane count (`1..=lane_count`).
pub(crate) const TOYKV_WAL_V8_WORKERS_ENV: &str = "TOYKV_WAL_V8_WORKERS";

static NEXT_THREAD_LANE: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_PREFERRED_LANE: usize = NEXT_THREAD_LANE.fetch_add(1, Ordering::Relaxed);
}

/// Resolve the effective V8 WAL lane count from options and `TOYKV_WAL_V8_LANES`.
pub(crate) fn resolve_wal_v8_lane_count(configured: usize) -> Result<u8> {
    let env_override = match std::env::var(TOYKV_WAL_V8_LANES_ENV) {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => {
            anyhow::bail!("{TOYKV_WAL_V8_LANES_ENV} must be valid UTF-8");
        }
    };
    resolve_wal_v8_lane_count_with_env(configured, env_override.as_deref())
}

fn resolve_wal_v8_lane_count_with_env(configured: usize, env_override: Option<&str>) -> Result<u8> {
    let raw = match env_override {
        Some(value) => {
            let trimmed = value.trim();
            ensure!(
                !trimmed.is_empty(),
                "{TOYKV_WAL_V8_LANES_ENV} must not be empty"
            );
            trimmed.parse::<usize>().map_err(|_| {
                anyhow::anyhow!(
                    "{TOYKV_WAL_V8_LANES_ENV} value '{trimmed}' is not a valid lane count"
                )
            })?
        }
        None => configured,
    };
    ensure!(
        (1..=usize::from(MAX_WAL_V8_LANES)).contains(&raw),
        "V8 WAL lane count {raw} is outside supported range 1..={MAX_WAL_V8_LANES}"
    );

    u8::try_from(raw)
        .map_err(|_| anyhow::anyhow!("V8 WAL lane count {raw} exceeds u8 representation"))
}

#[cfg(test)]
thread_local! {
    static TEST_WAL_V8_WORKER_COUNT_OVERRIDE: std::cell::Cell<Option<u8>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn with_test_wal_v8_worker_count<R>(workers: u8, f: impl FnOnce() -> R) -> R {
    let previous = TEST_WAL_V8_WORKER_COUNT_OVERRIDE.with(|slot| slot.replace(Some(workers)));
    let _reset = scopeguard_reset(previous);
    f()
}

#[cfg(test)]
struct TestWorkerCountReset(Option<u8>);

#[cfg(test)]
impl Drop for TestWorkerCountReset {
    fn drop(&mut self) {
        TEST_WAL_V8_WORKER_COUNT_OVERRIDE.with(|slot| slot.set(self.0));
    }
}

#[cfg(test)]
fn scopeguard_reset(previous: Option<u8>) -> TestWorkerCountReset {
    TestWorkerCountReset(previous)
}

#[cfg(test)]
thread_local! {
    static TEST_WAL_V8_PREFERRED_LANE_OVERRIDE: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
struct TestPreferredLaneReset(Option<usize>);

#[cfg(test)]
impl Drop for TestPreferredLaneReset {
    fn drop(&mut self) {
        TEST_WAL_V8_PREFERRED_LANE_OVERRIDE.with(|slot| slot.set(self.0));
    }
}

#[cfg(test)]
pub(crate) fn with_test_wal_v8_preferred_lane<R>(lane: usize, f: impl FnOnce() -> R) -> R {
    let previous = TEST_WAL_V8_PREFERRED_LANE_OVERRIDE.with(|slot| slot.replace(Some(lane)));
    let _reset = TestPreferredLaneReset(previous);
    f()
}

/// Resolve the effective V8 WAL I/O worker thread count from `TOYKV_WAL_V8_WORKERS`.
///
/// Defaults to `lane_count` (one dedicated worker per lane) when unset.
pub(crate) fn resolve_wal_v8_worker_count(lane_count: u8) -> Result<u8> {
    #[cfg(test)]
    if let Some(workers) = TEST_WAL_V8_WORKER_COUNT_OVERRIDE.with(std::cell::Cell::get) {
        ensure!(
            (1..=lane_count).contains(&workers),
            "test V8 WAL worker count {workers} is outside supported range 1..={lane_count}"
        );
        return Ok(workers);
    }
    let env_override = match std::env::var(TOYKV_WAL_V8_WORKERS_ENV) {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => {
            anyhow::bail!("{TOYKV_WAL_V8_WORKERS_ENV} must be valid UTF-8");
        }
    };
    resolve_wal_v8_worker_count_with_env(lane_count, env_override.as_deref())
}

fn resolve_wal_v8_worker_count_with_env(lane_count: u8, env_override: Option<&str>) -> Result<u8> {
    ensure!(
        lane_count >= 1,
        "V8 WAL lane count must be at least 1, got {lane_count}"
    );
    let raw = match env_override {
        Some(value) => {
            let trimmed = value.trim();
            ensure!(
                !trimmed.is_empty(),
                "{TOYKV_WAL_V8_WORKERS_ENV} must not be empty"
            );
            trimmed.parse::<usize>().map_err(|_| {
                anyhow::anyhow!(
                    "{TOYKV_WAL_V8_WORKERS_ENV} value '{trimmed}' is not a valid worker count"
                )
            })?
        }
        None => usize::from(lane_count),
    };
    ensure!(
        (1..=usize::from(lane_count)).contains(&raw),
        "V8 WAL worker count {raw} is outside supported range 1..={lane_count}"
    );

    u8::try_from(raw)
        .map_err(|_| anyhow::anyhow!("V8 WAL worker count {raw} exceeds u8 representation"))
}

/// Select the directory backing `lane_id`, striping round-robin across `lane_dirs`
/// or falling back to `default_dir` when `lane_dirs` is empty.
pub(crate) fn lane_dir_for_lane<'a>(
    default_dir: &'a Path,
    lane_dirs: &'a [PathBuf],
    lane_id: u8,
) -> &'a Path {
    if lane_dirs.is_empty() {
        return default_dir;
    }

    &lane_dirs[usize::from(lane_id) % lane_dirs.len()]
}

pub(crate) fn lane_wal_path(
    db_path: &Path,
    lane_dirs: &[PathBuf],
    lane_id: u8,
    segment_id: u64,
) -> PathBuf {
    lane_dir_for_lane(db_path, lane_dirs, lane_id).join(crate::pitr::segment::pitr_wal_filename(
        segment_id,
        Some(lane_id),
    ))
}

pub(crate) fn lane_seal_path(
    db_path: &Path,
    lane_dirs: &[PathBuf],
    lane_id: u8,
    segment_id: u64,
) -> PathBuf {
    lane_dir_for_lane(db_path, lane_dirs, lane_id).join(crate::pitr::segment::pitr_seal_filename(
        segment_id,
        Some(lane_id),
    ))
}

/// Routing availability state for a single lane slot.
#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LaneAvailability {
    Active = 0,
    Rotating = 1,
    Draining = 2,
    Closed = 3,
}

impl LaneAvailability {
    fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Active,
            1 => Self::Rotating,
            2 => Self::Draining,
            _ => Self::Closed,
        }
    }

    fn is_routable(self) -> bool {
        self == Self::Active
    }
}

/// Error returned when [`LaneSelector`] cannot choose a healthy lane.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LaneSelectionError {
    NoLanes,
    AllLanesUnavailable,
    LanePoisoned,
}

impl fmt::Display for LaneSelectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoLanes => write!(f, "multi-lane V8 WAL has no lanes configured"),
            Self::AllLanesUnavailable => {
                write!(f, "all multi-lane V8 WAL lanes are unavailable for routing")
            }
            Self::LanePoisoned => write!(f, "a multi-lane V8 WAL lane is poisoned"),
        }
    }
}

impl std::error::Error for LaneSelectionError {}

/// Snapshot of a lane's routing state sampled by [`LaneSelector`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct LaneProbe {
    pub(crate) routable: bool,
    pub(crate) poisoned: bool,
    pub(crate) available_credit_tickets: usize,
}

/// Thread-affine, credit-aware round-robin selector across `L` V8 lanes.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct LaneSelector;

impl LaneSelector {
    pub(crate) fn preferred_lane(&self) -> usize {
        #[cfg(test)]
        if let Some(lane) = TEST_WAL_V8_PREFERRED_LANE_OVERRIDE.with(std::cell::Cell::get) {
            return lane;
        }
        THREAD_PREFERRED_LANE.with(|lane| *lane)
    }

    /// Select a routable lane starting from `preferred % lane_count`.
    ///
    /// Prefers the first healthy lane with available credit tickets. If every
    /// routable lane is currently saturated, falls back to the first routable
    /// lane so the caller waits on its `CreditSync` queue instead of spinning.
    pub(crate) fn select_from(
        &self,
        lane_count: usize,
        preferred: usize,
        probe: impl Fn(usize, bool) -> LaneProbe,
    ) -> std::result::Result<usize, LaneSelectionError> {
        if lane_count == 0 {
            return Err(LaneSelectionError::NoLanes);
        }

        let start = preferred % lane_count;
        let mut first_with_credit = None;
        let mut first_routable = None;
        for offset in 0..lane_count {
            let idx = (start + offset) % lane_count;
            let need_credit = first_with_credit.is_none();
            let state = probe(idx, need_credit);
            if state.poisoned {
                return Err(LaneSelectionError::LanePoisoned);
            }
            if !state.routable {
                continue;
            }
            if need_credit && state.available_credit_tickets > 0 {
                first_with_credit = Some(idx);
            }
            if first_routable.is_none() {
                first_routable = Some(idx);
            }
        }

        first_with_credit
            .or(first_routable)
            .ok_or(LaneSelectionError::AllLanesUnavailable)
    }
}

/// Cache-line-isolated handle for one V8 lane so availability flips on one lane
/// never false-share with sibling lanes' hot probes.
#[repr(align(64))]
struct LaneSlot {
    lane_id: u8,
    availability: AtomicU8,
    admission: parking_lot::Mutex<()>,
    #[cfg(test)]
    contended: AtomicUsize,
    owner: Arc<WalV8ParallelOwner>,
}

const _: () = assert!(std::mem::align_of::<LaneSlot>() == 64);

/// Container owning `L >= 2` independent V8 Parallel WAL lanes for one epoch.
pub(crate) struct MultiLaneV8Wal {
    lanes: Box<[LaneSlot]>,
    lane_count: u8,
    selector: LaneSelector,
}

impl MultiLaneV8Wal {
    /// Validate lane identity and epoch consistency across `owners` and build
    /// the multi-lane container.
    pub(crate) fn new(owners: Vec<Arc<WalV8ParallelOwner>>) -> Result<Self> {
        ensure!(
            owners.len() >= 2 && owners.len() <= usize::from(MAX_WAL_V8_LANES),
            "multi-lane V8 WAL requires between 2 and {MAX_WAL_V8_LANES} lanes, got {}",
            owners.len()
        );
        let lane_count = u8::try_from(owners.len())
            .map_err(|_| anyhow::anyhow!("multi-lane V8 WAL lane count exceeds u8"))?;

        let mut expected_timeline = None;
        let mut expected_epoch = None;
        let mut expected_format = None;
        let mut seen_segment_ids = HashSet::with_capacity(owners.len());
        let mut slots = Vec::with_capacity(owners.len());

        for (index, owner) in owners.into_iter().enumerate() {
            let expected_lane_id = u8::try_from(index)
                .map_err(|_| anyhow::anyhow!("multi-lane V8 WAL lane index exceeds u8"))?;
            ensure!(
                owner.worker_durability_enabled() || owner.segment_driver_enabled(),
                "multi-lane V8 WAL requires driver-backed durability"
            );
            let header = owner.header();
            ensure!(
                header.flags() & WAL_V8_HEADER_FLAG_MULTI_LANE != 0,
                "lane {expected_lane_id} is missing WAL_V8_HEADER_FLAG_MULTI_LANE"
            );
            ensure!(
                header.lane_id() == expected_lane_id && header.lane_count() == lane_count,
                "lane {expected_lane_id} header identity ({}/{}) does not match expected ({expected_lane_id}/{lane_count})",
                header.lane_id(),
                header.lane_count()
            );
            match expected_format {
                None => expected_format = Some(header.wal_format()),
                Some(format) => ensure!(
                    header.wal_format() == format,
                    "lane {expected_lane_id} WAL format {:?} differs from lane 0 ({format:?})",
                    header.wal_format()
                ),
            }
            match expected_timeline {
                None => expected_timeline = Some(header.timeline_id()),
                Some(timeline) => ensure!(
                    header.timeline_id() == timeline,
                    "lane {expected_lane_id} timeline_id differs from lane 0"
                ),
            }
            match expected_epoch {
                None => expected_epoch = Some(header.archive_epoch_id()),
                Some(epoch) => ensure!(
                    header.archive_epoch_id() == epoch,
                    "lane {expected_lane_id} archive_epoch_id differs from lane 0"
                ),
            }
            ensure!(
                seen_segment_ids.insert(header.segment_id().0),
                "lane {expected_lane_id} reuses segment_id {}",
                header.segment_id().0
            );

            slots.push(LaneSlot {
                lane_id: expected_lane_id,
                admission: parking_lot::Mutex::new(()),
                #[cfg(test)]
                contended: AtomicUsize::new(0),
                availability: AtomicU8::new(LaneAvailability::Active as u8),
                owner,
            });
        }

        Ok(Self {
            lanes: slots.into_boxed_slice(),
            lane_count,
            selector: LaneSelector,
        })
    }

    /// Acquire before the MVCC sequencer. Keep through lane ticket assignment,
    /// never through frame preparation, durability waits or publication.
    pub(crate) fn lock_admission(&self, lane_id: u8) -> Result<parking_lot::MutexGuard<'_, ()>> {
        let slot = self.slot(lane_id)?;
        #[cfg(test)]
        if slot.admission.is_locked() {
            slot.contended.fetch_add(1, Ordering::Release);
        }
        Ok(slot.admission.lock())
    }

    #[cfg(test)]
    pub(crate) fn admission_contentions(&self, lane_id: u8) -> Result<usize> {
        Ok(self.slot(lane_id)?.contended.load(Ordering::Acquire))
    }

    #[cfg(test)]
    pub(crate) fn worker_thread_ids_for_test(&self) -> Vec<Option<std::thread::ThreadId>> {
        self.lanes
            .iter()
            .map(|slot| slot.owner.worker_thread_id_for_test())
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn adaptive_h4_hit_counts_for_test(&self) -> (u64, u64) {
        self.lanes.iter().fold((0_u64, 0_u64), |(p, c), slot| {
            let (lp, lc) = slot.owner.test_adaptive_h4_hit_counts();
            (p.saturating_add(lp), c.saturating_add(lc))
        })
    }

    #[cfg(test)]
    pub(crate) fn adaptive_hysteresis_transitions_for_test(&self) -> (u64, u64) {
        self.lanes
            .iter()
            .fold((0_u64, 0_u64), |(enter, exit), slot| {
                let (le, lx) = slot.owner.test_adaptive_hysteresis_transitions();
                (enter.saturating_add(le), exit.saturating_add(lx))
            })
    }

    #[cfg(test)]
    pub(crate) fn all_lanes_support_packed_data_for_test(&self) -> bool {
        self.lanes
            .iter()
            .all(|slot| slot.owner.header().supports_packed_data())
    }

    #[cfg(feature = "bench")]
    pub(crate) fn placement_gate_diagnostics(&self) -> crate::wal::WalV8PlacementGateDiagnostics {
        let mut total = crate::wal::WalV8PlacementGateDiagnostics::default();
        for slot in &self.lanes {
            total.saturating_add_assign(slot.owner.placement_gate_diagnostics());
        }
        total
    }

    #[cfg(test)]
    pub(crate) fn admission_locked(&self, lane_id: u8) -> Result<bool> {
        Ok(self.slot(lane_id)?.admission.is_locked())
    }

    /// Join reservations that started before the barrier. Callers requiring a
    /// stable global cut must also exclude new writes via the engine gate.
    fn drain_admissions(&self) {
        for slot in &self.lanes {
            drop(slot.admission.lock());
        }
    }

    pub(crate) fn lane_count(&self) -> u8 {
        self.lane_count
    }

    pub(crate) fn lane(&self, lane_id: u8) -> Result<&Arc<WalV8ParallelOwner>> {
        let slot = self.slot(lane_id)?;

        Ok(&slot.owner)
    }

    pub(crate) fn lanes(&self) -> impl Iterator<Item = (u8, &Arc<WalV8ParallelOwner>)> {
        self.lanes.iter().map(|slot| (slot.lane_id, &slot.owner))
    }

    pub(crate) fn select_lane(
        &self,
    ) -> std::result::Result<(u8, &Arc<WalV8ParallelOwner>), LaneSelectionError> {
        self.select_lane_from(self.selector.preferred_lane())
    }

    pub(crate) fn select_lane_from(
        &self,
        preferred: usize,
    ) -> std::result::Result<(u8, &Arc<WalV8ParallelOwner>), LaneSelectionError> {
        let idx = self
            .selector
            .select_from(self.lanes.len(), preferred, |i, need_credit| {
                let slot = &self.lanes[i];
                let availability =
                    LaneAvailability::from_u8(slot.availability.load(Ordering::Acquire));
                let poisoned = slot.owner.is_poisoned();
                let routable = availability.is_routable();
                let available_credit_tickets = if need_credit && !poisoned && routable {
                    slot.owner.available_credit_tickets()
                } else {
                    0
                };
                LaneProbe {
                    routable,
                    poisoned,
                    available_credit_tickets,
                }
            })?;
        let slot = &self.lanes[idx];

        Ok((slot.lane_id, &slot.owner))
    }

    pub(crate) fn set_lane_availability(
        &self,
        lane_id: u8,
        target: LaneAvailability,
    ) -> Result<()> {
        let slot = self.slot(lane_id)?;
        let _admission = slot.admission.lock();
        slot.availability
            .try_update(Ordering::AcqRel, Ordering::Acquire, |raw| {
                let current = LaneAvailability::from_u8(raw);
                let allowed = match (current, target) {
                    (LaneAvailability::Closed, LaneAvailability::Closed) => true,
                    (LaneAvailability::Closed, _) => false,
                    (
                        LaneAvailability::Draining,
                        LaneAvailability::Active | LaneAvailability::Rotating,
                    ) => false,
                    _ => true,
                };
                allowed.then_some(target as u8)
            })
            .map_err(|raw| {
                anyhow::anyhow!(
                    "invalid V8 WAL lane {lane_id} availability transition {:?} -> {target:?}",
                    LaneAvailability::from_u8(raw)
                )
            })?;

        Ok(())
    }

    pub(crate) fn lane_availability(&self, lane_id: u8) -> Result<LaneAvailability> {
        let slot = self.slot(lane_id)?;

        Ok(LaneAvailability::from_u8(
            slot.availability.load(Ordering::Acquire),
        ))
    }

    pub(crate) fn any_poisoned(&self) -> bool {
        self.lanes.iter().any(|slot| slot.owner.is_poisoned())
    }

    /// Re-verify that `lane_id` is still routable and no lane has been poisoned.
    ///
    /// Callers must check this after waiting on credit (and again under the
    /// shared MVCC sequencer lock before allocating `commit_ts`).
    pub(crate) fn check_lane_routable(
        &self,
        lane_id: u8,
    ) -> std::result::Result<(), LaneSelectionError> {
        if self.any_poisoned() {
            return Err(LaneSelectionError::LanePoisoned);
        }
        let Ok(availability) = self.lane_availability(lane_id) else {
            return Err(LaneSelectionError::AllLanesUnavailable);
        };
        if !availability.is_routable() {
            return Err(LaneSelectionError::AllLanesUnavailable);
        }

        Ok(())
    }

    /// Acquire blocking resource credit on a healthy lane, dropping the credit
    /// and rerouting if the chosen lane stops being routable while waiting.
    pub(crate) fn acquire_lane_credit_blocking(
        &self,
        reserved_bytes: u64,
    ) -> Result<(
        u8,
        Arc<WalV8ParallelOwner>,
        crate::wal::v8::parallel::WalV8AsyncResourceCredit,
    )> {
        self.acquire_lane_credit_blocking_from(self.selector.preferred_lane(), reserved_bytes)
    }

    pub(crate) fn acquire_lane_credit_blocking_from(
        &self,
        preferred: usize,
        reserved_bytes: u64,
    ) -> Result<(
        u8,
        Arc<WalV8ParallelOwner>,
        crate::wal::v8::parallel::WalV8AsyncResourceCredit,
    )> {
        let max_retries = usize::from(self.lane_count).saturating_mul(4);
        for _ in 0..max_retries {
            let (lane_id, owner) = self.select_lane_from(preferred)?;
            let owner = Arc::clone(owner);
            let credit = match owner.acquire_resource_credit_blocking(reserved_bytes) {
                Ok(credit) => credit,
                Err(error) => {
                    if self.any_poisoned() {
                        return Err(LaneSelectionError::LanePoisoned.into());
                    }
                    if self
                        .lane_availability(lane_id)
                        .ok()
                        .is_some_and(|availability| {
                            !availability.is_routable() && availability != LaneAvailability::Closed
                        })
                    {
                        continue;
                    }
                    return Err(error);
                }
            };
            match self.check_lane_routable(lane_id) {
                Ok(()) => return Ok((lane_id, owner, credit)),
                Err(LaneSelectionError::LanePoisoned) => {
                    drop(credit);
                    return Err(LaneSelectionError::LanePoisoned.into());
                }
                Err(LaneSelectionError::AllLanesUnavailable | LaneSelectionError::NoLanes) => {
                    drop(credit);
                }
            }
        }

        Err(LaneSelectionError::AllLanesUnavailable.into())
    }

    /// Acquire async resource credit on a healthy lane, dropping the credit and
    /// rerouting if the chosen lane stops being routable while awaiting.
    pub(crate) async fn acquire_lane_credit_async(
        &self,
        reserved_bytes: u64,
    ) -> Result<(
        u8,
        Arc<WalV8ParallelOwner>,
        crate::wal::v8::parallel::WalV8AsyncResourceCredit,
    )> {
        self.acquire_lane_credit_async_from(self.selector.preferred_lane(), reserved_bytes)
            .await
    }

    pub(crate) async fn acquire_lane_credit_async_from(
        &self,
        preferred: usize,
        reserved_bytes: u64,
    ) -> Result<(
        u8,
        Arc<WalV8ParallelOwner>,
        crate::wal::v8::parallel::WalV8AsyncResourceCredit,
    )> {
        let max_retries = usize::from(self.lane_count).saturating_mul(4);
        for _ in 0..max_retries {
            let (lane_id, owner) = self.select_lane_from(preferred)?;
            let owner = Arc::clone(owner);
            let credit = match owner.acquire_async_resource_credit(reserved_bytes).await {
                Ok(credit) => credit,
                Err(error) => {
                    if self.any_poisoned() {
                        return Err(LaneSelectionError::LanePoisoned.into());
                    }
                    if self
                        .lane_availability(lane_id)
                        .ok()
                        .is_some_and(|availability| {
                            !availability.is_routable() && availability != LaneAvailability::Closed
                        })
                    {
                        continue;
                    }
                    return Err(error);
                }
            };
            match self.check_lane_routable(lane_id) {
                Ok(()) => return Ok((lane_id, owner, credit)),
                Err(LaneSelectionError::LanePoisoned) => {
                    drop(credit);
                    return Err(LaneSelectionError::LanePoisoned.into());
                }
                Err(LaneSelectionError::AllLanesUnavailable | LaneSelectionError::NoLanes) => {
                    drop(credit);
                }
            }
        }

        Err(LaneSelectionError::AllLanesUnavailable.into())
    }

    pub(crate) fn active_data_backend(&self) -> crate::wal::v8::leader::WalV8DataBackendKind {
        self.lanes[0].owner.active_data_backend()
    }

    pub(crate) fn max_inflight_tickets(&self) -> usize {
        self.lanes[0].owner.max_inflight_tickets()
    }

    pub(crate) fn total_admitted_length(&self) -> u64 {
        self.lanes.iter().fold(0_u64, |acc, slot| {
            acc.saturating_add(slot.owner.admitted_length())
        })
    }

    pub(crate) fn max_lane_admitted_length(&self) -> u64 {
        self.lanes
            .iter()
            .map(|slot| slot.owner.admitted_length())
            .max()
            .unwrap_or(0)
    }

    pub(crate) fn total_admitted_ticket_count(&self) -> u64 {
        self.lanes.iter().fold(0_u64, |acc, slot| {
            acc.saturating_add(slot.owner.admitted_ticket_end())
        })
    }

    pub(crate) fn header_flags(&self) -> u16 {
        self.lanes
            .iter()
            .fold(0_u16, |acc, slot| acc | slot.owner.header_flags())
    }

    #[cfg(test)]
    pub(crate) fn effective_config(&self) -> crate::wal::v8::leader::WalV8EffectiveConfig {
        self.lanes[0].owner.effective_config()
    }

    pub(crate) fn active_boundaries(&self) -> Result<BTreeMap<u8, ActiveBoundary>> {
        self.drain_admissions();
        let mut boundaries = BTreeMap::new();
        for slot in &self.lanes {
            let (_, active) = slot.owner.active_boundaries()?;
            boundaries.insert(slot.lane_id, active);
        }

        Ok(boundaries)
    }

    pub(crate) fn wal_format(&self) -> crate::pitr::manifest::PitrWalFormat {
        self.lanes[0].owner.header().wal_format()
    }

    pub(crate) fn active_boundary_pairs(
        &self,
    ) -> Result<BTreeMap<u8, (ActiveBoundary, ActiveBoundary)>> {
        self.drain_admissions();
        let mut pairs = BTreeMap::new();
        for slot in &self.lanes {
            pairs.insert(slot.lane_id, slot.owner.active_boundaries()?);
        }

        Ok(pairs)
    }

    #[allow(clippy::type_complexity)]
    pub(crate) fn terminal_v9_freeze_snapshots(
        &self,
    ) -> Result<
        BTreeMap<
            u8,
            (
                ActiveBoundary,
                ActiveBoundary,
                [u8; 32],
                Option<crate::pitr::RecordedAt>,
            ),
        >,
    > {
        self.drain_admissions();
        let mut snapshots = BTreeMap::new();
        for slot in &self.lanes {
            snapshots.insert(slot.lane_id, slot.owner.terminal_v9_freeze_snapshot()?);
        }

        Ok(snapshots)
    }

    pub(crate) fn release_all_recovery_workspaces(&self) {
        for slot in &self.lanes {
            if let Some(owner) = slot.owner.reservation_owner() {
                owner.release_recovery_workspace();
            }
        }
    }

    pub(crate) fn quiesce_extent_preparation(&self) {
        self.drain_admissions();
        for slot in &self.lanes {
            slot.owner.quiesce_extent_preparation();
        }
    }

    pub(crate) fn sync_all(&self) -> Result<()> {
        self.drain_admissions();
        for slot in &self.lanes {
            slot.owner.sync()?;
        }

        Ok(())
    }

    /// Mark every lane closed and stop all lane durability drivers without
    /// skipping remaining lanes when an earlier lane returns an error.
    pub(crate) fn close_all(&self) -> Result<()> {
        for slot in &self.lanes {
            slot.availability
                .store(LaneAvailability::Closed as u8, Ordering::Release);
        }
        self.drain_admissions();
        let mut first_error = None;
        for slot in &self.lanes {
            slot.owner.close_solo_writer();
            if let Err(error) = slot.owner.close_segment_driver()
                && first_error.is_none()
            {
                first_error = Some(error);
            }
            slot.owner.finish_close_parallel_backend();
        }
        if let Some(error) = first_error {
            return Err(error);
        }

        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn all_lanes_closed(&self) -> bool {
        self.lanes.iter().all(|slot| {
            LaneAvailability::from_u8(slot.availability.load(Ordering::Acquire))
                == LaneAvailability::Closed
        })
    }

    fn slot(&self, lane_id: u8) -> Result<&LaneSlot> {
        self.lanes
            .get(usize::from(lane_id))
            .ok_or_else(|| anyhow::anyhow!("invalid V8 WAL lane_id {lane_id}"))
    }
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;

    use super::*;
    use crate::{
        pitr::{ArchiveEpochId, ChainAnchor, LIVE_WAL_V5_LIMITS, SegmentId, TimelineId},
        wal::v8::{
            codec::WalV8Header,
            install::{create_empty_active_image, recover_and_install_active},
            leader::{WalV8LeaderWriter, WalV8RequestedConfig},
        },
    };

    const TEST_MAX_WAL_SIZE: u64 = 16 * 1024 * 1024;

    fn open_test_lane(
        dir: &Path,
        filename: &str,
        header: WalV8Header,
    ) -> Result<Arc<WalV8ParallelOwner>> {
        let path = dir.join(filename);
        let boundary = create_empty_active_image(&path, header)?;
        let installed = recover_and_install_active(
            &path,
            &[boundary],
            header.predecessor,
            LIVE_WAL_V5_LIMITS,
            TEST_MAX_WAL_SIZE,
        )?;
        let write_file = OpenOptions::new().read(true).write(true).open(&path)?;
        let sync_file = OpenOptions::new().read(true).write(true).open(&path)?;
        let leader = WalV8LeaderWriter::new(write_file, sync_file, &installed, TEST_MAX_WAL_SIZE)?;
        let parallel = leader.into_parallel()?;
        let enable_segment_driver = !parallel.worker_durability_enabled();

        Ok(Arc::new(WalV8ParallelOwner::with_driver_mode(
            parallel,
            enable_segment_driver,
        )?))
    }

    fn open_caller_test_lane(
        dir: &Path,
        filename: &str,
        header: WalV8Header,
    ) -> Result<Arc<WalV8ParallelOwner>> {
        let path = dir.join(filename);
        let boundary = create_empty_active_image(&path, header)?;
        let installed = recover_and_install_active(
            &path,
            &[boundary],
            header.predecessor,
            LIVE_WAL_V5_LIMITS,
            TEST_MAX_WAL_SIZE,
        )?;
        let write_file = OpenOptions::new().read(true).write(true).open(&path)?;
        let sync_file = OpenOptions::new().read(true).write(true).open(&path)?;
        let worker_file = OpenOptions::new().read(true).write(true).open(&path)?;
        let leader = WalV8LeaderWriter::new(write_file, sync_file, &installed, TEST_MAX_WAL_SIZE)?;
        let parallel = leader.into_parallel_with_worker_file_and_config(
            worker_file,
            WalV8RequestedConfig::legacy(),
        )?;

        Ok(Arc::new(WalV8ParallelOwner::with_driver_mode(
            parallel, false,
        )?))
    }

    fn make_header(
        timeline: [u8; 16],
        epoch: [u8; 16],
        segment_id: u64,
        flags: u16,
        lane_id: u8,
        lane_count: u8,
    ) -> WalV8Header {
        WalV8Header {
            timeline_id: TimelineId(timeline),
            archive_epoch_id: ArchiveEpochId(epoch),
            segment_id: SegmentId(segment_id),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId(epoch),
            },
            incarnation: [lane_id.wrapping_add(1); 16],
            flags,
            lane_id,
            lane_count,
        }
    }

    #[test]
    fn resolve_wal_v8_lane_count_validates_config_and_env_override() {
        for count in [1_usize, 2, 4, 16] {
            assert_eq!(
                resolve_wal_v8_lane_count_with_env(count, None).unwrap(),
                u8::try_from(count).unwrap()
            );
        }
        assert_eq!(resolve_wal_v8_lane_count_with_env(1, Some("4")).unwrap(), 4);
        assert_eq!(
            resolve_wal_v8_lane_count_with_env(4, Some(" 2 ")).unwrap(),
            2
        );

        assert!(resolve_wal_v8_lane_count_with_env(0, None).is_err());
        assert!(resolve_wal_v8_lane_count_with_env(17, None).is_err());
        assert!(resolve_wal_v8_lane_count_with_env(2, Some("")).is_err());
        assert!(resolve_wal_v8_lane_count_with_env(2, Some("abc")).is_err());
        assert!(resolve_wal_v8_lane_count_with_env(2, Some("0")).is_err());
        assert!(resolve_wal_v8_lane_count_with_env(2, Some("17")).is_err());
    }

    #[test]
    fn lane_dir_for_lane_stripes_round_robin_and_falls_back_to_default() {
        let default = PathBuf::from("/data/default");
        assert_eq!(lane_dir_for_lane(&default, &[], 0), default.as_path());
        assert_eq!(lane_dir_for_lane(&default, &[], 3), default.as_path());

        let dirs = vec![PathBuf::from("/mnt/nvme0"), PathBuf::from("/mnt/nvme1")];
        assert_eq!(lane_dir_for_lane(&default, &dirs, 0), dirs[0].as_path());
        assert_eq!(lane_dir_for_lane(&default, &dirs, 1), dirs[1].as_path());
        assert_eq!(lane_dir_for_lane(&default, &dirs, 2), dirs[0].as_path());
        assert_eq!(lane_dir_for_lane(&default, &dirs, 3), dirs[1].as_path());
    }

    #[test]
    fn lane_selector_credit_probe_saturation_and_failover() {
        let selector = LaneSelector;
        assert_eq!(
            selector.select_from(0, 0, |_, _| unreachable!()),
            Err(LaneSelectionError::NoLanes)
        );

        // Preferred lane has credit -> pick preferred and stop requesting credit
        // for subsequent lanes while still probing them for poison.
        let credit_probes = std::cell::RefCell::new(Vec::new());
        let picked = selector
            .select_from(4, 2, |i, need_credit| {
                credit_probes.borrow_mut().push((i, need_credit));
                LaneProbe {
                    routable: true,
                    poisoned: false,
                    available_credit_tickets: if i == 2 { 1 } else { 10 },
                }
            })
            .unwrap();
        assert_eq!(picked, 2);
        assert_eq!(
            *credit_probes.borrow(),
            vec![(2, true), (3, false), (0, false), (1, false)]
        );

        // Preferred lane saturated -> spill to next healthy lane with credit.
        let spilled = selector
            .select_from(4, 1, |i, _| LaneProbe {
                routable: true,
                poisoned: false,
                available_credit_tickets: usize::from(i == 3),
            })
            .unwrap();
        assert_eq!(spilled, 3);

        // All routable lanes saturated -> fall back to first routable lane.
        let fallback = selector
            .select_from(3, 1, |i, _| LaneProbe {
                routable: i != 1,
                poisoned: false,
                available_credit_tickets: 0,
            })
            .unwrap();
        assert_eq!(fallback, 2);

        // Skip rotating/draining/closed lanes.
        let failover = selector
            .select_from(4, 0, |i, _| match i {
                0 | 1 => LaneProbe {
                    routable: false,
                    poisoned: false,
                    available_credit_tickets: 100,
                },
                _ => LaneProbe {
                    routable: true,
                    poisoned: false,
                    available_credit_tickets: 1,
                },
            })
            .unwrap();
        assert_eq!(failover, 2);

        // All unavailable (none poisoned).
        assert_eq!(
            selector.select_from(2, 0, |_, _| LaneProbe {
                routable: false,
                poisoned: false,
                available_credit_tickets: 10,
            }),
            Err(LaneSelectionError::AllLanesUnavailable)
        );

        // Fail closed if any lane is poisoned, whether preferred or non-preferred.
        assert_eq!(
            selector.select_from(2, 0, |i, _| LaneProbe {
                routable: true,
                poisoned: i == 0,
                available_credit_tickets: 10,
            }),
            Err(LaneSelectionError::LanePoisoned)
        );
        assert_eq!(
            selector.select_from(2, 0, |i, _| LaneProbe {
                routable: true,
                poisoned: i == 1,
                available_credit_tickets: 10,
            }),
            Err(LaneSelectionError::LanePoisoned)
        );
    }

    #[test]
    fn multi_lane_v8_wal_constructs_routes_tracks_boundaries_and_closes_real_writers() -> Result<()>
    {
        let dir = tempfile::tempdir()?;
        let lane0 = open_test_lane(
            dir.path(),
            "pitr-l00-00000000000000000001.wal",
            make_header([2; 16], [3; 16], 1, WAL_V8_HEADER_FLAG_MULTI_LANE, 0, 2),
        )?;
        let lane1 = open_test_lane(
            dir.path(),
            "pitr-l01-00000000000000000002.wal",
            make_header([2; 16], [3; 16], 2, WAL_V8_HEADER_FLAG_MULTI_LANE, 1, 2),
        )?;

        let multi = MultiLaneV8Wal::new(vec![lane0, lane1])?;
        assert_eq!(multi.lane_count(), 2);
        assert!(!multi.any_poisoned());
        assert_eq!(multi.lanes().count(), 2);
        assert_eq!(multi.lane(0)?.header().segment_id().0, 1);
        assert_eq!(multi.lane(1)?.header().segment_id().0, 2);
        assert!(multi.lane(2).is_err());

        let boundaries = multi.active_boundaries()?;
        assert_eq!(boundaries.len(), 2);
        assert_eq!(boundaries[&0].lane_id, 0);
        assert_eq!(boundaries[&0].segment_id, 1);
        assert_eq!(boundaries[&1].lane_id, 1);
        assert_eq!(boundaries[&1].segment_id, 2);

        // Routing obeys availability flips.
        assert_eq!(multi.select_lane_from(0).unwrap().0, 0);
        multi.set_lane_availability(0, LaneAvailability::Rotating)?;
        assert_eq!(multi.lane_availability(0)?, LaneAvailability::Rotating);
        assert_eq!(multi.select_lane_from(0).unwrap().0, 1);
        multi.set_lane_availability(1, LaneAvailability::Rotating)?;
        assert!(matches!(
            multi.select_lane_from(0),
            Err(LaneSelectionError::AllLanesUnavailable)
        ));
        multi.set_lane_availability(0, LaneAvailability::Active)?;
        assert_eq!(multi.select_lane_from(0).unwrap().0, 0);

        multi.quiesce_extent_preparation();
        multi.sync_all()?;

        // Draining cannot revert to Active or Rotating.
        multi.set_lane_availability(1, LaneAvailability::Draining)?;
        assert!(
            multi
                .set_lane_availability(1, LaneAvailability::Active)
                .is_err()
        );
        assert!(
            multi
                .set_lane_availability(1, LaneAvailability::Rotating)
                .is_err()
        );

        multi.close_all()?;
        assert_eq!(multi.lane_availability(0)?, LaneAvailability::Closed);
        assert_eq!(multi.lane_availability(1)?, LaneAvailability::Closed);

        // Closed is terminal (idempotent Close allowed, reactivation rejected).
        assert!(
            multi
                .set_lane_availability(0, LaneAvailability::Active)
                .is_err()
        );
        assert!(
            multi
                .set_lane_availability(0, LaneAvailability::Rotating)
                .is_err()
        );
        multi.set_lane_availability(0, LaneAvailability::Closed)?;

        Ok(())
    }

    #[test]
    fn resolve_wal_v8_worker_count_validates_bounds() -> Result<()> {
        assert_eq!(resolve_wal_v8_worker_count_with_env(4, None)?, 4);
        assert_eq!(resolve_wal_v8_worker_count_with_env(4, Some("2"))?, 2);
        assert_eq!(resolve_wal_v8_worker_count_with_env(4, Some(" 1 "))?, 1);
        assert_eq!(resolve_wal_v8_worker_count_with_env(4, Some("4"))?, 4);
        assert!(resolve_wal_v8_worker_count_with_env(4, Some("")).is_err());
        assert!(resolve_wal_v8_worker_count_with_env(4, Some("0")).is_err());
        assert!(resolve_wal_v8_worker_count_with_env(4, Some("5")).is_err());
        assert!(resolve_wal_v8_worker_count_with_env(4, Some("abc")).is_err());
        assert!(resolve_wal_v8_worker_count_with_env(0, None).is_err());
        Ok(())
    }

    #[test]
    fn multi_lane_v8_wal_rejects_invalid_lane_sets() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let single = open_test_lane(
            dir.path(),
            "single.wal",
            make_header([2; 16], [3; 16], 1, 0, 0, 0),
        )?;
        let lane0 = open_test_lane(
            dir.path(),
            "l0.wal",
            make_header([2; 16], [3; 16], 10, WAL_V8_HEADER_FLAG_MULTI_LANE, 0, 2),
        )?;
        let lane1 = open_test_lane(
            dir.path(),
            "l1.wal",
            make_header([2; 16], [3; 16], 11, WAL_V8_HEADER_FLAG_MULTI_LANE, 1, 2),
        )?;
        let lane1_dup_seg = open_test_lane(
            dir.path(),
            "l1-dup.wal",
            make_header([2; 16], [3; 16], 10, WAL_V8_HEADER_FLAG_MULTI_LANE, 1, 2),
        )?;
        let lane1_wrong_count = open_test_lane(
            dir.path(),
            "l1-cnt.wal",
            make_header([2; 16], [3; 16], 12, WAL_V8_HEADER_FLAG_MULTI_LANE, 1, 4),
        )?;
        let lane1_wrong_tl = open_test_lane(
            dir.path(),
            "l1-tl.wal",
            make_header([9; 16], [3; 16], 13, WAL_V8_HEADER_FLAG_MULTI_LANE, 1, 2),
        )?;
        let lane1_wrong_epoch = open_test_lane(
            dir.path(),
            "l1-ep.wal",
            make_header([2; 16], [8; 16], 14, WAL_V8_HEADER_FLAG_MULTI_LANE, 1, 2),
        )?;

        let caller_lane1 = open_caller_test_lane(
            dir.path(),
            "l1-caller.wal",
            make_header([2; 16], [3; 16], 15, WAL_V8_HEADER_FLAG_MULTI_LANE, 1, 2),
        )?;
        assert!(!caller_lane1.worker_durability_enabled());
        assert!(!caller_lane1.segment_driver_enabled());

        assert!(MultiLaneV8Wal::new(vec![Arc::clone(&lane0)]).is_err());
        assert!(MultiLaneV8Wal::new(vec![Arc::clone(&single), Arc::clone(&lane1)]).is_err());
        assert!(MultiLaneV8Wal::new(vec![Arc::clone(&lane1), Arc::clone(&lane0)]).is_err());
        assert!(MultiLaneV8Wal::new(vec![Arc::clone(&lane0), lane1_dup_seg]).is_err());
        assert!(MultiLaneV8Wal::new(vec![Arc::clone(&lane0), lane1_wrong_count]).is_err());
        assert!(MultiLaneV8Wal::new(vec![Arc::clone(&lane0), lane1_wrong_tl]).is_err());
        assert!(
            MultiLaneV8Wal::new(vec![Arc::clone(&lane0), caller_lane1])
                .err()
                .expect("caller durability lane must be rejected")
                .to_string()
                .contains("requires driver-backed durability")
        );
        assert!(MultiLaneV8Wal::new(vec![lane0, lane1_wrong_epoch]).is_err());

        Ok(())
    }
}
