//! Opt-in sampled timing for selected hot mutexes in benchmark builds.
//!
//! Exact acquisition counters and sampled histograms are kept per thread to
//! avoid making the instrumentation itself a shared cache-line bottleneck.

#[cfg(feature = "bench")]
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

use parking_lot::{Mutex, MutexGuard};
use serde::Serialize;

#[derive(Clone, Copy, Debug)]
#[repr(usize)]
pub(crate) enum MutexLockKind {
    ResourceLedger,
    ResourceLedgerAdmission,
    ResourceLedgerRetire,
    ReservationOwner,
    ReservationOwnerAdmission,
    ReservationOwnerRetire,
    ExtentState,
    ExtentPreparation,
    MvccPublication,
    #[cfg_attr(
        all(feature = "async-admission", not(feature = "bench")),
        allow(dead_code)
    )]
    MvccSequencer,
    V8CoordinatorStateAdmission,
    V8FrontierAllocatorAdmission,
    V8TicketResourcesProducer,
    V8TicketResourcesRetire,
    V8DataSubmission,
}

#[cfg(any(feature = "bench", test))]
const LOCK_KIND_COUNT: usize = 15;
#[cfg(feature = "bench")]
const HISTOGRAM_BUCKETS: usize = 64;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[doc(hidden)]
pub struct MutexLockStatsSnapshot {
    pub name: &'static str,
    pub acquisition_count: u64,
    pub sampled_acquisition_count: u64,
    pub sampled_contended_count: u64,
    pub estimated_contended_count: u64,
    pub sampled_wait_ns_total: u64,
    pub estimated_wait_ns_total: u64,
    pub wait_p50_ns: Option<u64>,
    pub wait_p95_ns: Option<u64>,
    pub wait_p99_ns: Option<u64>,
    pub sampled_hold_ns_total: u64,
    pub estimated_hold_ns_total: u64,
    pub hold_p50_ns: Option<u64>,
    pub hold_p95_ns: Option<u64>,
    pub hold_p99_ns: Option<u64>,
    pub condvar_reacquisitions: u64,
    pub sampled_condvar_wait_ns_total: u64,
    pub condvar_wait_p50_ns: Option<u64>,
    pub condvar_wait_p95_ns: Option<u64>,
    pub condvar_wait_p99_ns: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[doc(hidden)]
pub struct MutexLockDiagnosticsSnapshot {
    pub sample_every: u64,
    pub histogram: &'static str,
    pub acquisition_scope: &'static str,
    pub locks: Vec<MutexLockStatsSnapshot>,
}

#[cfg(feature = "bench")]
struct LockCounters {
    acquisition_count: AtomicU64,
    sampled_acquisition_count: AtomicU64,
    sampled_contended_count: AtomicU64,
    sampled_wait_ns_total: AtomicU64,
    sampled_hold_ns_total: AtomicU64,
    condvar_reacquisitions: AtomicU64,
    sampled_condvar_wait_ns_total: AtomicU64,
    wait_histogram: [AtomicU64; HISTOGRAM_BUCKETS],
    hold_histogram: [AtomicU64; HISTOGRAM_BUCKETS],
    condvar_wait_histogram: [AtomicU64; HISTOGRAM_BUCKETS],
}

#[cfg(feature = "bench")]
impl LockCounters {
    fn new() -> Self {
        Self {
            acquisition_count: AtomicU64::new(0),
            sampled_acquisition_count: AtomicU64::new(0),
            sampled_contended_count: AtomicU64::new(0),
            sampled_wait_ns_total: AtomicU64::new(0),
            sampled_hold_ns_total: AtomicU64::new(0),
            condvar_reacquisitions: AtomicU64::new(0),
            sampled_condvar_wait_ns_total: AtomicU64::new(0),
            wait_histogram: std::array::from_fn(|_| AtomicU64::new(0)),
            hold_histogram: std::array::from_fn(|_| AtomicU64::new(0)),
            condvar_wait_histogram: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }

    fn reset(&self) {
        self.acquisition_count.store(0, Ordering::Relaxed);
        self.sampled_acquisition_count.store(0, Ordering::Relaxed);
        self.sampled_contended_count.store(0, Ordering::Relaxed);
        self.sampled_wait_ns_total.store(0, Ordering::Relaxed);
        self.sampled_hold_ns_total.store(0, Ordering::Relaxed);
        self.condvar_reacquisitions.store(0, Ordering::Relaxed);
        self.sampled_condvar_wait_ns_total
            .store(0, Ordering::Relaxed);
        for bucket in self
            .wait_histogram
            .iter()
            .chain(&self.hold_histogram)
            .chain(&self.condvar_wait_histogram)
        {
            bucket.store(0, Ordering::Relaxed);
        }
    }
}

#[cfg(feature = "bench")]
struct ThreadCounters {
    locks: [LockCounters; LOCK_KIND_COUNT],
}

#[cfg(feature = "bench")]
impl ThreadCounters {
    fn new() -> Self {
        Self {
            locks: std::array::from_fn(|_| LockCounters::new()),
        }
    }

    fn counter(&self, kind: MutexLockKind) -> &LockCounters {
        &self.locks[kind as usize]
    }
}

#[cfg(feature = "bench")]
struct Registry {
    sample_every: AtomicU64,
    threads: Mutex<Vec<std::sync::Arc<ThreadCounters>>>,
}

#[cfg(feature = "bench")]
impl Registry {
    fn new() -> Self {
        Self {
            sample_every: AtomicU64::new(0),
            threads: Mutex::new(Vec::new()),
        }
    }
}

#[cfg(feature = "bench")]
static REGISTRY: std::sync::OnceLock<Registry> = std::sync::OnceLock::new();

#[cfg(feature = "bench")]
thread_local! {
    static THREAD_COUNTERS: std::cell::RefCell<Option<std::sync::Arc<ThreadCounters>>> = const {
        std::cell::RefCell::new(None)
    };
}

#[cfg(feature = "bench")]
fn registry() -> &'static Registry {
    REGISTRY.get_or_init(Registry::new)
}

#[cfg(feature = "bench")]
fn lock_name(kind: MutexLockKind) -> &'static str {
    match kind {
        MutexLockKind::ResourceLedger => "resource_ledger",
        MutexLockKind::ResourceLedgerAdmission => "resource_ledger_admission",
        MutexLockKind::ResourceLedgerRetire => "resource_ledger_retire",
        MutexLockKind::ReservationOwner => "reservation_owner",
        MutexLockKind::ReservationOwnerAdmission => "reservation_owner_admission",
        MutexLockKind::ReservationOwnerRetire => "reservation_owner_retire",
        MutexLockKind::ExtentState => "v8_extent_state",
        MutexLockKind::ExtentPreparation => "v8_extent_preparation",
        MutexLockKind::MvccPublication => "mvcc_publication",
        MutexLockKind::MvccSequencer => "mvcc_sequencer",
        MutexLockKind::V8CoordinatorStateAdmission => "v8_coordinator_state_admission",
        MutexLockKind::V8FrontierAllocatorAdmission => "v8_frontier_allocator_admission",
        MutexLockKind::V8TicketResourcesProducer => "v8_ticket_resources_producer",
        MutexLockKind::V8TicketResourcesRetire => "v8_ticket_resources_retire",
        MutexLockKind::V8DataSubmission => "v8_data_submission",
    }
}

#[cfg(feature = "bench")]
fn histogram_bucket(ns: u64) -> usize {
    if ns == 0 {
        0
    } else {
        (u64::BITS - ns.leading_zeros()) as usize - 1
    }
}

#[cfg(feature = "bench")]
fn record_histogram(histogram: &[AtomicU64; HISTOGRAM_BUCKETS], ns: u64) {
    histogram[histogram_bucket(ns)].fetch_add(1, Ordering::Relaxed);
}

#[cfg(feature = "bench")]
fn histogram_quantile(
    histogram: &[u64; HISTOGRAM_BUCKETS],
    numerator: u64,
    denominator: u64,
) -> Option<u64> {
    let total = histogram.iter().copied().sum::<u64>();
    if total == 0 {
        return None;
    }
    let rank = total.saturating_mul(numerator).div_ceil(denominator).max(1);
    let mut cumulative = 0u64;
    for (index, count) in histogram.iter().enumerate() {
        cumulative = cumulative.saturating_add(*count);
        if cumulative >= rank {
            return Some(if index == 63 {
                u64::MAX
            } else {
                1u64 << (index + 1)
            });
        }
    }
    Some(u64::MAX)
}

#[cfg(feature = "bench")]
fn snapshot_lock(
    kind: MutexLockKind,
    threads: &[std::sync::Arc<ThreadCounters>],
) -> MutexLockStatsSnapshot {
    let mut acquisition_count = 0u64;
    let mut sampled_acquisition_count = 0u64;
    let mut sampled_contended_count = 0u64;
    let mut sampled_wait_ns_total = 0u64;
    let mut sampled_hold_ns_total = 0u64;
    let mut condvar_reacquisitions = 0u64;
    let mut sampled_condvar_wait_ns_total = 0u64;
    let mut wait_histogram = [0u64; HISTOGRAM_BUCKETS];
    let mut hold_histogram = [0u64; HISTOGRAM_BUCKETS];
    let mut condvar_wait_histogram = [0u64; HISTOGRAM_BUCKETS];

    for thread in threads {
        let counters = thread.counter(kind);
        acquisition_count =
            acquisition_count.saturating_add(counters.acquisition_count.load(Ordering::Relaxed));
        sampled_acquisition_count = sampled_acquisition_count
            .saturating_add(counters.sampled_acquisition_count.load(Ordering::Relaxed));
        sampled_contended_count = sampled_contended_count
            .saturating_add(counters.sampled_contended_count.load(Ordering::Relaxed));
        sampled_wait_ns_total = sampled_wait_ns_total
            .saturating_add(counters.sampled_wait_ns_total.load(Ordering::Relaxed));
        sampled_hold_ns_total = sampled_hold_ns_total
            .saturating_add(counters.sampled_hold_ns_total.load(Ordering::Relaxed));
        condvar_reacquisitions = condvar_reacquisitions
            .saturating_add(counters.condvar_reacquisitions.load(Ordering::Relaxed));
        sampled_condvar_wait_ns_total = sampled_condvar_wait_ns_total.saturating_add(
            counters
                .sampled_condvar_wait_ns_total
                .load(Ordering::Relaxed),
        );
        for index in 0..HISTOGRAM_BUCKETS {
            wait_histogram[index] = wait_histogram[index]
                .saturating_add(counters.wait_histogram[index].load(Ordering::Relaxed));
            hold_histogram[index] = hold_histogram[index]
                .saturating_add(counters.hold_histogram[index].load(Ordering::Relaxed));
            condvar_wait_histogram[index] = condvar_wait_histogram[index]
                .saturating_add(counters.condvar_wait_histogram[index].load(Ordering::Relaxed));
        }
    }

    let scale = |sampled: u64| {
        if sampled_acquisition_count == 0 {
            0
        } else {
            ((sampled as u128 * acquisition_count as u128) / sampled_acquisition_count as u128)
                .min(u64::MAX as u128) as u64
        }
    };

    MutexLockStatsSnapshot {
        name: lock_name(kind),
        acquisition_count,
        sampled_acquisition_count,
        sampled_contended_count,
        estimated_contended_count: scale(sampled_contended_count),
        sampled_wait_ns_total,
        estimated_wait_ns_total: scale(sampled_wait_ns_total),
        wait_p50_ns: histogram_quantile(&wait_histogram, 50, 100),
        wait_p95_ns: histogram_quantile(&wait_histogram, 95, 100),
        wait_p99_ns: histogram_quantile(&wait_histogram, 99, 100),
        sampled_hold_ns_total,
        estimated_hold_ns_total: scale(sampled_hold_ns_total),
        hold_p50_ns: histogram_quantile(&hold_histogram, 50, 100),
        hold_p95_ns: histogram_quantile(&hold_histogram, 95, 100),
        hold_p99_ns: histogram_quantile(&hold_histogram, 99, 100),
        condvar_reacquisitions,
        sampled_condvar_wait_ns_total,
        condvar_wait_p50_ns: histogram_quantile(&condvar_wait_histogram, 50, 100),
        condvar_wait_p95_ns: histogram_quantile(&condvar_wait_histogram, 95, 100),
        condvar_wait_p99_ns: histogram_quantile(&condvar_wait_histogram, 99, 100),
    }
}

#[cfg(feature = "bench")]
pub fn configure(sample_every: u64) {
    let registry = registry();
    registry.sample_every.store(0, Ordering::Release);
    for thread in registry.threads.lock().iter() {
        for counters in &thread.locks {
            counters.reset();
        }
    }
    registry.sample_every.store(sample_every, Ordering::Release);
}

#[cfg(not(feature = "bench"))]
pub fn configure(_sample_every: u64) {}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[doc(hidden)]
pub struct SequencerHandoffSnapshot {
    pub configured_cap: usize,
    pub configured_skip: u64,
    pub captured_events: usize,
    pub total_acquisitions_seen: u64,
    pub hold_wall_total_ns: u64,
    pub full_hold_wall_mean_ns: f64,
    pub full_hold_wall_p50_ns: Option<u64>,
    pub full_hold_wall_p95_ns: Option<u64>,
    pub full_hold_wall_p99_ns: Option<u64>,
    pub full_hold_wall_max_ns: Option<u64>,
    pub handoff_gap_count: usize,
    pub handoff_gap_mean_ns: f64,
    pub handoff_gap_p50_ns: Option<u64>,
    pub handoff_gap_p95_ns: Option<u64>,
    pub handoff_gap_p99_ns: Option<u64>,
    pub handoff_gap_max_ns: Option<u64>,
    pub gap_with_waiters_total_ns: u64,
    pub handoff_gap_with_waiters_count: usize,
    pub handoff_gap_with_waiters_mean_ns: f64,
    pub handoff_gap_with_waiters_p50_ns: Option<u64>,
    pub handoff_gap_with_waiters_p95_ns: Option<u64>,
    pub handoff_gap_with_waiters_p99_ns: Option<u64>,
    pub gap_without_waiters_total_ns: u64,
    pub handoff_gap_idle_count: usize,
    pub handoff_gap_idle_mean_ns: f64,
    pub handoff_gap_idle_p50_ns: Option<u64>,
    pub handoff_gap_idle_p99_ns: Option<u64>,
    pub trace_record_wall_total_ns: u64,
    pub trace_record_wall_mean_ns: f64,
    pub trace_record_wall_p50_ns: Option<u64>,
    pub trace_record_wall_p99_ns: Option<u64>,
    pub trace_window_elapsed_ns: u64,
    pub trace_window_ops_per_sec: f64,
    pub pending_waiters_on_acquire_mean: f64,
    pub pending_waiters_on_acquire_p50: Option<u64>,
    pub pending_waiters_on_acquire_p99: Option<u64>,
    pub pending_waiters_on_acquire_max: Option<u64>,
    pub pending_waiters_on_release_mean: f64,
    pub pending_waiters_on_release_p50: Option<u64>,
    pub pending_waiters_on_release_p99: Option<u64>,
    pub pending_waiters_on_release_max: Option<u64>,
    pub pending_waiters_on_release_nonzero_count: usize,
    pub owner_cpu_change_count: usize,
    pub owner_cpu_comparable_count: usize,
    pub owner_cpu_change_rate: f64,
    pub inter_acquire_mean_ns: f64,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug)]
struct SequencerHandoffEvent {
    full_hold_wall_ns: u64,
    handoff_gap_ns: Option<u64>,
    trace_record_wall_ns: u64,
    prev_had_waiters_on_release: bool,
    pending_waiters_on_acquire: u64,
    pending_waiters_on_release: u64,
    owner_cpu_changed: Option<bool>,
}

#[cfg(feature = "bench")]
struct SequencerHandoffRecorder {
    configured_cap: usize,
    configured_skip: u64,
    total_acquisitions_seen: u64,
    window_first_acquire: Option<Instant>,
    window_last_unlock: Option<Instant>,
    last_acquire_instant: Option<Instant>,
    last_unlock_instant: Option<Instant>,
    last_unlock_waiters: usize,
    last_owner_cpu: i32,
    events: Vec<SequencerHandoffEvent>,
    inter_acquire_ns_total: u64,
    inter_acquire_count: u64,
}

#[cfg(feature = "bench")]
impl Default for SequencerHandoffRecorder {
    fn default() -> Self {
        Self {
            configured_cap: 0,
            configured_skip: 0,
            total_acquisitions_seen: 0,
            window_first_acquire: None,
            window_last_unlock: None,
            last_acquire_instant: None,
            last_unlock_instant: None,
            last_unlock_waiters: 0,
            last_owner_cpu: -1,
            events: Vec::new(),
            inter_acquire_ns_total: 0,
            inter_acquire_count: 0,
        }
    }
}

#[cfg(feature = "bench")]
fn current_cpu() -> i32 {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `sched_getcpu` takes no pointers and returns the current CPU or -1.
        unsafe { libc::sched_getcpu() }
    }
    #[cfg(not(target_os = "linux"))]
    {
        -1
    }
}

#[cfg(feature = "bench")]
fn sorted_quantile_u64(sorted: &[u64], num: usize, den: usize) -> Option<u64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = (sorted.len() * num).div_ceil(den).max(1);
    Some(sorted[(rank - 1).min(sorted.len() - 1)])
}

#[cfg(feature = "bench")]
fn summarize_u64(values: &mut [u64]) -> (f64, Option<u64>, Option<u64>, Option<u64>, Option<u64>) {
    if values.is_empty() {
        return (0.0, None, None, None, None);
    }
    values.sort_unstable();
    let sum: u128 = values.iter().map(|&v| v as u128).sum();
    let mean = (sum as f64) / (values.len() as f64);
    (
        mean,
        sorted_quantile_u64(values, 50, 100),
        sorted_quantile_u64(values, 95, 100),
        sorted_quantile_u64(values, 99, 100),
        values.last().copied(),
    )
}

#[cfg(feature = "async-admission")]
mod admission;

pub(crate) struct SequencerLock {
    #[cfg(feature = "async-admission")]
    gate: admission::Gate,
    #[cfg(feature = "bench")]
    trace_active: AtomicBool,
    #[cfg(feature = "bench")]
    pending_waiters: AtomicUsize,
    #[cfg(feature = "bench")]
    mutex: Mutex<SequencerHandoffRecorder>,
    #[cfg(not(feature = "bench"))]
    #[cfg(not(feature = "async-admission"))]
    mutex: Mutex<()>,
}

impl SequencerLock {
    #[cfg(all(test, feature = "async-admission", target_os = "linux"))]
    pub(crate) fn queued_for_test(&self) -> usize {
        self.gate.queued()
    }

    pub(crate) fn new() -> Self {
        Self {
            #[cfg(feature = "async-admission")]
            gate: admission::Gate::default(),
            #[cfg(feature = "bench")]
            trace_active: AtomicBool::new(false),
            #[cfg(feature = "bench")]
            pending_waiters: AtomicUsize::new(0),
            #[cfg(feature = "bench")]
            mutex: Mutex::new(SequencerHandoffRecorder::default()),
            #[cfg(not(feature = "bench"))]
            #[cfg(not(feature = "async-admission"))]
            mutex: Mutex::new(()),
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn configure_handoff_trace(&self, cap: usize, skip: u64) {
        self.trace_active.store(false, Ordering::Release);
        let mut recorder = self.mutex.lock();
        *recorder = SequencerHandoffRecorder {
            configured_cap: cap,
            configured_skip: skip,
            events: if cap > 0 {
                Vec::with_capacity(cap)
            } else {
                Vec::new()
            },
            ..SequencerHandoffRecorder::default()
        };
        drop(recorder);
        if cap > 0 {
            self.trace_active.store(true, Ordering::Release);
        }
    }

    #[cfg(not(feature = "bench"))]
    #[allow(dead_code)]
    pub(crate) fn configure_handoff_trace(&self, _cap: usize, _skip: u64) {}

    #[cfg_attr(not(feature = "bench"), allow(dead_code))]
    pub(crate) fn snapshot_handoff_trace(&self) -> Option<SequencerHandoffSnapshot> {
        #[cfg(feature = "bench")]
        {
            let recorder = self.mutex.lock();
            if recorder.configured_cap == 0 {
                return None;
            }
            let mut hold_vals: Vec<u64> = recorder
                .events
                .iter()
                .map(|e| e.full_hold_wall_ns)
                .collect();
            let hold_wall_total_ns: u64 = hold_vals.iter().copied().sum();
            let (hold_mean, hold_p50, hold_p95, hold_p99, hold_max) = summarize_u64(&mut hold_vals);

            let mut trace_rec_vals: Vec<u64> = recorder
                .events
                .iter()
                .map(|e| e.trace_record_wall_ns)
                .collect();
            let trace_record_wall_total_ns: u64 = trace_rec_vals.iter().copied().sum();
            let (rec_mean, rec_p50, _, rec_p99, _) = summarize_u64(&mut trace_rec_vals);

            let mut gap_all = Vec::with_capacity(recorder.events.len());
            let mut gap_waiters = Vec::new();
            let mut gap_idle = Vec::new();
            let mut waiters_acq = Vec::with_capacity(recorder.events.len());
            let mut waiters_rel = Vec::with_capacity(recorder.events.len());
            let mut waiters_rel_nonzero = 0usize;
            let mut cpu_changes = 0usize;
            let mut cpu_comparable = 0usize;

            // `events[0]` precedes the window's first `acquire_instant`, so exclude its
            // pre-window gap from window sums so `hold + gap_waiters + gap_idle == window`.
            for (idx, e) in recorder.events.iter().enumerate() {
                if idx > 0
                    && let Some(gap) = e.handoff_gap_ns
                {
                    gap_all.push(gap);
                    if e.prev_had_waiters_on_release {
                        gap_waiters.push(gap);
                    } else {
                        gap_idle.push(gap);
                    }
                }
                waiters_acq.push(e.pending_waiters_on_acquire);
                waiters_rel.push(e.pending_waiters_on_release);
                if e.pending_waiters_on_release > 0 {
                    waiters_rel_nonzero += 1;
                }
                if let Some(changed) = e.owner_cpu_changed {
                    cpu_comparable += 1;
                    if changed {
                        cpu_changes += 1;
                    }
                }
            }

            let gap_count = gap_all.len();
            let (gap_mean, gap_p50, gap_p95, gap_p99, gap_max) = summarize_u64(&mut gap_all);
            let gap_with_waiters_total_ns: u64 = gap_waiters.iter().copied().sum();
            let gap_w_count = gap_waiters.len();
            let (gap_w_mean, gap_w_p50, gap_w_p95, gap_w_p99, _) = summarize_u64(&mut gap_waiters);
            let gap_without_waiters_total_ns: u64 = gap_idle.iter().copied().sum();
            let gap_i_count = gap_idle.len();
            let (gap_i_mean, gap_i_p50, _, gap_i_p99, _) = summarize_u64(&mut gap_idle);
            let (wa_mean, wa_p50, _, wa_p99, wa_max) = summarize_u64(&mut waiters_acq);
            let (wr_mean, wr_p50, _, wr_p99, wr_max) = summarize_u64(&mut waiters_rel);

            let trace_window_elapsed_ns = recorder
                .window_first_acquire
                .zip(recorder.window_last_unlock)
                .map_or(0, |(start, end)| {
                    end.saturating_duration_since(start)
                        .as_nanos()
                        .min(u64::MAX as u128) as u64
                });
            let trace_window_ops_per_sec = if trace_window_elapsed_ns > 0 {
                (recorder.events.len() as f64) * 1_000_000_000.0 / (trace_window_elapsed_ns as f64)
            } else {
                0.0
            };

            Some(SequencerHandoffSnapshot {
                configured_cap: recorder.configured_cap,
                configured_skip: recorder.configured_skip,
                captured_events: recorder.events.len(),
                total_acquisitions_seen: recorder.total_acquisitions_seen,
                hold_wall_total_ns,
                full_hold_wall_mean_ns: hold_mean,
                full_hold_wall_p50_ns: hold_p50,
                full_hold_wall_p95_ns: hold_p95,
                full_hold_wall_p99_ns: hold_p99,
                full_hold_wall_max_ns: hold_max,
                handoff_gap_count: gap_count,
                handoff_gap_mean_ns: gap_mean,
                handoff_gap_p50_ns: gap_p50,
                handoff_gap_p95_ns: gap_p95,
                handoff_gap_p99_ns: gap_p99,
                handoff_gap_max_ns: gap_max,
                gap_with_waiters_total_ns,
                handoff_gap_with_waiters_count: gap_w_count,
                handoff_gap_with_waiters_mean_ns: gap_w_mean,
                handoff_gap_with_waiters_p50_ns: gap_w_p50,
                handoff_gap_with_waiters_p95_ns: gap_w_p95,
                handoff_gap_with_waiters_p99_ns: gap_w_p99,
                gap_without_waiters_total_ns,
                handoff_gap_idle_count: gap_i_count,
                handoff_gap_idle_mean_ns: gap_i_mean,
                handoff_gap_idle_p50_ns: gap_i_p50,
                handoff_gap_idle_p99_ns: gap_i_p99,
                trace_record_wall_total_ns,
                trace_record_wall_mean_ns: rec_mean,
                trace_record_wall_p50_ns: rec_p50,
                trace_record_wall_p99_ns: rec_p99,
                trace_window_elapsed_ns,
                trace_window_ops_per_sec,
                pending_waiters_on_acquire_mean: wa_mean,
                pending_waiters_on_acquire_p50: wa_p50,
                pending_waiters_on_acquire_p99: wa_p99,
                pending_waiters_on_acquire_max: wa_max,
                pending_waiters_on_release_mean: wr_mean,
                pending_waiters_on_release_p50: wr_p50,
                pending_waiters_on_release_p99: wr_p99,
                pending_waiters_on_release_max: wr_max,
                pending_waiters_on_release_nonzero_count: waiters_rel_nonzero,
                owner_cpu_change_count: cpu_changes,
                owner_cpu_comparable_count: cpu_comparable,
                owner_cpu_change_rate: if cpu_comparable > 0 {
                    (cpu_changes as f64) / (cpu_comparable as f64)
                } else {
                    0.0
                },
                inter_acquire_mean_ns: if recorder.inter_acquire_count > 0 {
                    (recorder.inter_acquire_ns_total as f64) / (recorder.inter_acquire_count as f64)
                } else {
                    0.0
                },
            })
        }
        #[cfg(not(feature = "bench"))]
        {
            None
        }
    }

    #[cfg(feature = "bench")]
    fn waiter_count(&self) -> usize {
        #[cfg(feature = "async-admission")]
        return self.gate.queued();
        #[cfg(not(feature = "async-admission"))]
        self.pending_waiters.load(Ordering::Relaxed)
    }

    #[inline]
    pub(crate) fn lock(&self) -> SequencerLockGuard<'_> {
        #[cfg(feature = "async-admission")]
        let permit = self.gate.blocking();
        self.enter(
            #[cfg(feature = "async-admission")]
            permit,
        )
    }

    #[cfg(feature = "async-admission")]
    pub(crate) async fn lock_async(&self) -> SequencerLockGuard<'_> {
        self.enter(self.gate.enter().await)
    }

    #[inline]
    fn enter<'a>(
        &'a self,
        #[cfg(feature = "async-admission")] permit: admission::Permit<'a>,
    ) -> SequencerLockGuard<'a> {
        #[cfg(feature = "bench")]
        {
            if !self.trace_active.load(Ordering::Relaxed) {
                let (timer, guard) = lock(&self.mutex, MutexLockKind::MvccSequencer);
                return SequencerLockGuard {
                    #[cfg(feature = "async-admission")]
                    _permit: permit,
                    guard: Some(guard),
                    handoff: None,
                    lock: self,
                    _timer: timer,
                };
            }
            self.pending_waiters.fetch_add(1, Ordering::Relaxed);
            let (timer, guard) = lock(&self.mutex, MutexLockKind::MvccSequencer);
            let acquire_instant = Instant::now();
            self.pending_waiters.fetch_sub(1, Ordering::Relaxed);
            let waiters_on_acquire = self.waiter_count();
            let owner_cpu = current_cpu();
            SequencerLockGuard {
                #[cfg(feature = "async-admission")]
                _permit: permit,
                guard: Some(guard),
                handoff: Some(ActiveSequencerHandoff {
                    acquire_instant,
                    waiters_on_acquire,
                    owner_cpu,
                }),
                lock: self,
                _timer: timer,
            }
        }
        #[cfg(all(not(feature = "bench"), feature = "async-admission"))]
        {
            SequencerLockGuard {
                _permit: permit,
                _timer: MutexLockTimer::inactive(),
            }
        }
        #[cfg(not(any(feature = "bench", feature = "async-admission")))]
        {
            let (timer, guard) = lock(&self.mutex, MutexLockKind::MvccSequencer);
            SequencerLockGuard {
                _guard: guard,
                _timer: timer,
            }
        }
    }

    #[inline]
    pub(crate) fn try_lock(&self) -> Option<SequencerLockGuard<'_>> {
        #[cfg(feature = "async-admission")]
        let permit = self.gate.try_enter()?;
        #[cfg(feature = "bench")]
        {
            let guard = self.mutex.try_lock()?;
            if !self.trace_active.load(Ordering::Relaxed) {
                return Some(SequencerLockGuard {
                    #[cfg(feature = "async-admission")]
                    _permit: permit,
                    guard: Some(guard),
                    handoff: None,
                    lock: self,
                    _timer: MutexLockTimer::inactive(),
                });
            }
            let acquire_instant = Instant::now();
            let waiters_on_acquire = self.waiter_count();
            let owner_cpu = current_cpu();
            Some(SequencerLockGuard {
                #[cfg(feature = "async-admission")]
                _permit: permit,
                guard: Some(guard),
                handoff: Some(ActiveSequencerHandoff {
                    acquire_instant,
                    waiters_on_acquire,
                    owner_cpu,
                }),
                lock: self,
                _timer: MutexLockTimer::inactive(),
            })
        }
        #[cfg(all(not(feature = "bench"), feature = "async-admission"))]
        {
            Some(self.enter(permit))
        }
        #[cfg(not(any(feature = "bench", feature = "async-admission")))]
        {
            let guard = self.mutex.try_lock()?;
            Some(SequencerLockGuard {
                _guard: guard,
                _timer: MutexLockTimer::inactive(),
            })
        }
    }
}

#[cfg(feature = "bench")]
struct ActiveSequencerHandoff {
    acquire_instant: Instant,
    waiters_on_acquire: usize,
    owner_cpu: i32,
}

pub(crate) struct SequencerLockGuard<'a> {
    #[cfg(feature = "bench")]
    guard: Option<MutexGuard<'a, SequencerHandoffRecorder>>,
    #[cfg(feature = "bench")]
    handoff: Option<ActiveSequencerHandoff>,
    #[cfg(feature = "bench")]
    lock: &'a SequencerLock,
    #[cfg(not(feature = "bench"))]
    #[cfg(not(feature = "async-admission"))]
    _guard: MutexGuard<'a, ()>,
    _timer: MutexLockTimer,
    // Drop after the diagnostic mutex.
    #[cfg(feature = "async-admission")]
    _permit: admission::Permit<'a>,
}

#[cfg(feature = "bench")]
impl Drop for SequencerLockGuard<'_> {
    fn drop(&mut self) {
        if let (Some(active), Some(recorder)) = (self.handoff.take(), self.guard.as_mut())
            && recorder.configured_cap > 0
        {
            let record_start = Instant::now();
            let waiters_on_release = self.lock.waiter_count();
            recorder.total_acquisitions_seen = recorder.total_acquisitions_seen.saturating_add(1);
            let seq = recorder.total_acquisitions_seen;
            let handoff_gap_ns = recorder.last_unlock_instant.map(|last_unlock| {
                active
                    .acquire_instant
                    .saturating_duration_since(last_unlock)
                    .as_nanos()
                    .min(u64::MAX as u128) as u64
            });
            let prev_had_waiters_on_release =
                recorder.last_unlock_instant.is_some() && recorder.last_unlock_waiters > 0;
            let owner_cpu_changed = if recorder.last_owner_cpu >= 0 && active.owner_cpu >= 0 {
                Some(recorder.last_owner_cpu != active.owner_cpu)
            } else {
                None
            };
            let inter_acquire_ns = recorder.last_acquire_instant.map(|last_acquire| {
                active
                    .acquire_instant
                    .saturating_duration_since(last_acquire)
                    .as_nanos()
                    .min(u64::MAX as u128) as u64
            });

            recorder.last_acquire_instant = Some(active.acquire_instant);
            recorder.last_unlock_waiters = waiters_on_release;
            recorder.last_owner_cpu = active.owner_cpu;

            let in_window =
                seq > recorder.configured_skip && recorder.events.len() < recorder.configured_cap;
            if in_window {
                if recorder.window_first_acquire.is_none() {
                    recorder.window_first_acquire = Some(active.acquire_instant);
                }
                if let Some(inter) = inter_acquire_ns {
                    recorder.inter_acquire_ns_total =
                        recorder.inter_acquire_ns_total.saturating_add(inter);
                    recorder.inter_acquire_count = recorder.inter_acquire_count.saturating_add(1);
                }
                recorder.events.push(SequencerHandoffEvent {
                    full_hold_wall_ns: 0,
                    handoff_gap_ns,
                    trace_record_wall_ns: 0,
                    prev_had_waiters_on_release,
                    pending_waiters_on_acquire: active.waiters_on_acquire as u64,
                    pending_waiters_on_release: waiters_on_release as u64,
                    owner_cpu_changed,
                });
                if recorder.events.len() >= recorder.configured_cap {
                    self.lock.trace_active.store(false, Ordering::Release);
                }
            }

            // Capture release timestamp as the very last operation before releasing the mutex.
            let unlock_instant = Instant::now();
            recorder.last_unlock_instant = Some(unlock_instant);
            if in_window && let Some(event) = recorder.events.last_mut() {
                event.trace_record_wall_ns = unlock_instant
                    .saturating_duration_since(record_start)
                    .as_nanos()
                    .min(u64::MAX as u128) as u64;
                event.full_hold_wall_ns = unlock_instant
                    .saturating_duration_since(active.acquire_instant)
                    .as_nanos()
                    .min(u64::MAX as u128) as u64;
                recorder.window_last_unlock = Some(unlock_instant);
            }
        }
        drop(self.guard.take());
    }
}

pub fn snapshot() -> Option<MutexLockDiagnosticsSnapshot> {
    #[cfg(feature = "bench")]
    {
        let registry = registry();
        let sample_every = registry.sample_every.load(Ordering::Acquire);
        if sample_every == 0 {
            return None;
        }
        let threads = registry.threads.lock();
        Some(MutexLockDiagnosticsSnapshot {
            sample_every,
            histogram: "log2_upper_bound_nanoseconds",
            acquisition_scope: "instrumented synchronous WAL resource/extent and MVCC publication call sites",
            locks: [
                MutexLockKind::ResourceLedger,
                MutexLockKind::ResourceLedgerAdmission,
                MutexLockKind::ResourceLedgerRetire,
                MutexLockKind::ReservationOwner,
                MutexLockKind::ReservationOwnerAdmission,
                MutexLockKind::ReservationOwnerRetire,
                MutexLockKind::ExtentState,
                MutexLockKind::ExtentPreparation,
                MutexLockKind::MvccPublication,
                MutexLockKind::MvccSequencer,
                MutexLockKind::V8CoordinatorStateAdmission,
                MutexLockKind::V8FrontierAllocatorAdmission,
                MutexLockKind::V8TicketResourcesProducer,
                MutexLockKind::V8TicketResourcesRetire,
                MutexLockKind::V8DataSubmission,
            ]
            .into_iter()
            .map(|kind| snapshot_lock(kind, &threads))
            .collect(),
        })
    }
    #[cfg(not(feature = "bench"))]
    {
        None
    }
}

pub(crate) struct MutexLockTimer {
    #[cfg(feature = "bench")]
    counters: Option<std::sync::Arc<ThreadCounters>>,
    #[cfg(feature = "bench")]
    kind: Option<MutexLockKind>,
    #[cfg(feature = "bench")]
    hold_started: Option<Instant>,
    #[cfg(feature = "bench")]
    held_ns: u64,
}

impl MutexLockTimer {
    pub(crate) fn inactive() -> Self {
        Self {
            #[cfg(feature = "bench")]
            counters: None,
            #[cfg(feature = "bench")]
            kind: None,
            #[cfg(feature = "bench")]
            hold_started: None,
            #[cfg(feature = "bench")]
            held_ns: 0,
        }
    }

    /// Call immediately before a Condvar wait releases this mutex.
    #[inline]
    pub(crate) fn pause_for_condvar(&mut self) -> Option<Instant> {
        #[cfg(feature = "bench")]
        if self.kind.is_some() {
            self.finish_hold_segment();
            return Some(Instant::now());
        }
        None
    }

    /// Call immediately after a Condvar wait has reacquired this mutex.
    #[inline]
    pub(crate) fn resume_after_condvar(&mut self, started: Option<Instant>) {
        #[cfg(feature = "bench")]
        if let (Some(kind), Some(started), Some(counters)) =
            (self.kind, started, self.counters.as_ref())
        {
            let wait_ns = elapsed_ns(started);
            let counters = counters.counter(kind);
            counters
                .condvar_reacquisitions
                .fetch_add(1, Ordering::Relaxed);
            counters
                .sampled_condvar_wait_ns_total
                .fetch_add(wait_ns, Ordering::Relaxed);
            record_histogram(&counters.condvar_wait_histogram, wait_ns);
            self.hold_started = Some(Instant::now());
        }
        #[cfg(not(feature = "bench"))]
        let _ = started;
    }

    #[cfg(feature = "bench")]
    fn finish_hold_segment(&mut self) {
        if let Some(started) = self.hold_started.take() {
            self.held_ns = self.held_ns.saturating_add(elapsed_ns(started));
        }
    }
}

impl Drop for MutexLockTimer {
    fn drop(&mut self) {
        #[cfg(feature = "bench")]
        {
            let (Some(kind), Some(thread_counters)) = (self.kind, self.counters.clone()) else {
                return;
            };
            self.finish_hold_segment();
            let counters = thread_counters.counter(kind);
            counters
                .sampled_hold_ns_total
                .fetch_add(self.held_ns, Ordering::Relaxed);
            record_histogram(&counters.hold_histogram, self.held_ns);
        }
    }
}

#[cfg(test)]
thread_local! {
    static TEST_THREAD_ACQUISITIONS: [std::cell::Cell<u64>; LOCK_KIND_COUNT] =
        const { [const { std::cell::Cell::new(0) }; LOCK_KIND_COUNT] };
}

#[cfg(test)]
pub(crate) fn test_thread_acquisition_count(kind: MutexLockKind) -> u64 {
    TEST_THREAD_ACQUISITIONS.with(|counts| counts[kind as usize].get())
}

#[inline]
pub(crate) fn lock<'a, T>(
    mutex: &'a Mutex<T>,
    kind: MutexLockKind,
) -> (MutexLockTimer, MutexGuard<'a, T>) {
    #[cfg(test)]
    TEST_THREAD_ACQUISITIONS.with(|counts| {
        let cell = &counts[kind as usize];
        cell.set(cell.get().saturating_add(1));
    });
    #[cfg(feature = "bench")]
    {
        let registry = registry();
        let sample_every = registry.sample_every.load(Ordering::Relaxed);
        if sample_every == 0 {
            return (MutexLockTimer::inactive(), mutex.lock());
        }
        let sampled_counters = THREAD_COUNTERS.with(|thread_counters| {
            let mut thread_counters = thread_counters.borrow_mut();
            if thread_counters.is_none() {
                let counters = std::sync::Arc::new(ThreadCounters::new());
                registry
                    .threads
                    .lock()
                    .push(std::sync::Arc::clone(&counters));
                *thread_counters = Some(counters);
            }
            let counters = thread_counters
                .as_ref()
                .expect("thread counters initialized");
            let lock_counters = counters.counter(kind);
            let sequence = lock_counters
                .acquisition_count
                .fetch_add(1, Ordering::Relaxed)
                + 1;
            sequence
                .is_multiple_of(sample_every)
                .then(|| std::sync::Arc::clone(counters))
        });
        let Some(thread_counters) = sampled_counters else {
            return (MutexLockTimer::inactive(), mutex.lock());
        };

        let counters = thread_counters.counter(kind);
        let started = Instant::now();
        let (guard, contended) = match mutex.try_lock() {
            Some(guard) => (guard, false),
            None => (mutex.lock(), true),
        };
        let wait_ns = elapsed_ns(started);
        counters
            .sampled_acquisition_count
            .fetch_add(1, Ordering::Relaxed);
        if contended {
            counters
                .sampled_contended_count
                .fetch_add(1, Ordering::Relaxed);
        }
        counters
            .sampled_wait_ns_total
            .fetch_add(wait_ns, Ordering::Relaxed);
        record_histogram(&counters.wait_histogram, wait_ns);
        (
            MutexLockTimer {
                counters: Some(thread_counters),
                kind: Some(kind),
                hold_started: Some(Instant::now()),
                held_ns: 0,
            },
            guard,
        )
    }
    #[cfg(not(feature = "bench"))]
    {
        let _ = kind;
        (MutexLockTimer::inactive(), mutex.lock())
    }
}

#[cfg(feature = "bench")]
fn elapsed_ns(started: Instant) -> u64 {
    started.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

#[cfg(all(test, feature = "bench"))]
mod tests {
    use super::{HISTOGRAM_BUCKETS, histogram_bucket, histogram_quantile};

    #[test]
    fn histogram_quantiles_use_bucket_upper_bounds() {
        let mut histogram = [0; HISTOGRAM_BUCKETS];
        for value in [1, 2, 3, 100] {
            histogram[histogram_bucket(value)] += 1;
        }

        assert_eq!(histogram_quantile(&histogram, 50, 100), Some(4));
        assert_eq!(histogram_quantile(&histogram, 95, 100), Some(128));
        assert_eq!(histogram_quantile(&histogram, 99, 100), Some(128));
    }

    #[test]
    fn rfc039_m1a0b_sequencer_handoff_trace_captures_hold_gap_waiters_and_stops_at_cap() {
        let seq_lock = super::SequencerLock::new();
        let other_lock = super::SequencerLock::new();
        seq_lock.configure_handoff_trace(0, 0);
        assert!(seq_lock.snapshot_handoff_trace().is_none());

        seq_lock.configure_handoff_trace(4, 1);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let seq_ref = &seq_lock;
        let other_ref = &other_lock;
        let barrier_ref = &barrier;
        std::thread::scope(|s| {
            let h = s.spawn(move || {
                barrier_ref.wait();
                for _ in 0..4 {
                    let _g = seq_ref.lock();
                    std::thread::sleep(std::time::Duration::from_micros(50));
                }
            });
            barrier.wait();
            for _ in 0..4 {
                let _g = seq_ref.lock();
                std::thread::sleep(std::time::Duration::from_micros(50));
            }
            h.join().expect("worker joins");
        });

        // Verify per-instance isolation and `try_lock` support.
        assert!(other_ref.snapshot_handoff_trace().is_none());
        {
            let _other_g = other_ref.try_lock().expect("other_lock uncontended");
        }
        assert!(other_ref.snapshot_handoff_trace().is_none());

        let snap = seq_lock
            .snapshot_handoff_trace()
            .expect("trace snapshot present");
        assert_eq!(snap.configured_cap, 4);
        assert_eq!(snap.configured_skip, 1);
        assert_eq!(snap.captured_events, 4);
        assert!(snap.total_acquisitions_seen >= 5);
        assert!(snap.full_hold_wall_mean_ns > 0.0);
        assert!(snap.hold_wall_total_ns > 0);
        assert_eq!(snap.handoff_gap_count, 3);
        assert!(snap.handoff_gap_mean_ns > 0.0);
        assert!(snap.trace_window_elapsed_ns > 0);
        assert!(snap.trace_window_ops_per_sec > 0.0);
        assert_eq!(
            snap.hold_wall_total_ns
                + snap.gap_with_waiters_total_ns
                + snap.gap_without_waiters_total_ns,
            snap.trace_window_elapsed_ns
        );
        assert!(!seq_lock.trace_active.load(super::Ordering::Relaxed));

        seq_lock.configure_handoff_trace(0, 0);
        assert!(seq_lock.snapshot_handoff_trace().is_none());
    }

    #[test]
    fn rfc039_m1a0b_sequencer_try_lock_is_traced_when_active() {
        let seq_lock = super::SequencerLock::new();
        seq_lock.configure_handoff_trace(2, 0);
        {
            let _g1 = seq_lock.try_lock().expect("first try_lock succeeds");
            std::thread::sleep(std::time::Duration::from_micros(20));
        }
        {
            let _g2 = seq_lock.try_lock().expect("second try_lock succeeds");
            std::thread::sleep(std::time::Duration::from_micros(20));
        }
        let snap = seq_lock
            .snapshot_handoff_trace()
            .expect("trace snapshot present");
        assert_eq!(snap.captured_events, 2);
        assert_eq!(snap.handoff_gap_count, 1);
        assert_eq!(
            snap.hold_wall_total_ns
                + snap.gap_with_waiters_total_ns
                + snap.gap_without_waiters_total_ns,
            snap.trace_window_elapsed_ns
        );
    }
}
