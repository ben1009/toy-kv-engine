//! Bounded admission and readiness coordination for the V8 Parallel writer.
//!
//! Admitted tickets stay visible to group formation independently of digest,
//! frame and DATA completion. Preparation, durability progress and durable
//! publication use separate notifications for the submitter, single durability
//! driver and followers.

use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    ops::{Deref, DerefMut, Range},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, AtomicUsize, Ordering, fence},
    },
    task::{self, Poll, Waker},
    time::{Duration, Instant},
};

use crate::sync_primitives as credit_sync;
use ahash::AHashMap;
use anyhow::{Context, Result, ensure};
use crossbeam_channel::{Receiver, Sender};
use parking_lot::{Condvar, Mutex, MutexGuard};
use smallvec::SmallVec;

use crate::{
    pitr::RecordedAt,
    wal::{
        MAX_WAL_FILE_SIZE,
        mutex_diagnostics::{self, MutexLockKind, MutexLockTimer},
        v8::prepare::WalV8WriteClass,
    },
};

#[cfg(feature = "bench")]
use crate::wal::WalV8ProgressDiagnostics;

use super::{
    WAL_V8_HEADER_LEN,
    codec::{self, WAL_V8_FRAME_LEN, WalV8Header},
    digest::WalV8Digest,
    leader::WalV8LeaderCapacityError,
    prepare::{
        WalV8AdmissionGuard, WalV8AdmissionPlan, WalV8AdmissionPublisher, WalV8BatchAssignment,
        WalV8DigestReady,
    },
};

const DATA_START: u64 = (WAL_V8_HEADER_LEN + WAL_V8_FRAME_LEN) as u64;
const FRAME_LEN_U64: u64 = WAL_V8_FRAME_LEN as u64;
/// Default and upper-bound limits for concurrent unresolved v8 tickets and
/// the allocation-free cursor retirement scratch buffer.
pub(crate) const DEFAULT_PARALLEL_INFLIGHT_TICKETS: usize = 32;
pub(crate) const DEFAULT_NATIVE_ASYNC_INFLIGHT_TICKETS: usize = 512;
pub(crate) const MAX_PARALLEL_INFLIGHT_TICKETS: usize = 1024;
/// Upper bound on pre-granted credits awaiting an async poll or blocking wake.
/// Bounding unclaimed grants prevents `C > W` bursts from locking the credit
/// window inside unpolled Tokio tasks; `DurabilityStateGuard::drop` refills in
/// strict FIFO order on every claim, cancel, or release to preserve liveness.
const MAX_UNCLAIMED_CREDIT_GRANTS: usize = 64;
/// Default minimum batch size required to offload async `Waker::wake()` calls
/// onto the lazy `"wal-waker"` helper thread. Disabled (`0`, wake inline) by
/// default after the R7b Z3 single-SSD A/B
/// (`docs/wal/benchmarks/z3-v8-step3-pr904-r7b-ab-20261227/`), which showed
/// offloading regressed 256 B (−4.36%) and C16 (−4.33%) release throughput;
/// remains opt-in via `TOYKV_WAL_V8_WAKE_OFFLOAD_THRESHOLD`.
const DEFAULT_WAKE_OFFLOAD_THRESHOLD: usize = 0;
const WAKE_OFFLOAD_THRESHOLD_ENV: &str = "TOYKV_WAL_V8_WAKE_OFFLOAD_THRESHOLD";

fn wake_offload_threshold_from_environment() -> usize {
    #[cfg(loom)]
    {
        0
    }
    #[cfg(not(loom))]
    {
        match std::env::var(WAKE_OFFLOAD_THRESHOLD_ENV) {
            Ok(raw) => match raw.trim().parse::<usize>() {
                Ok(value) => value,
                Err(_) => {
                    log::warn!(
                        "invalid {WAKE_OFFLOAD_THRESHOLD_ENV}={raw:?}; using default {DEFAULT_WAKE_OFFLOAD_THRESHOLD}"
                    );
                    DEFAULT_WAKE_OFFLOAD_THRESHOLD
                }
            },
            Err(_) => DEFAULT_WAKE_OFFLOAD_THRESHOLD,
        }
    }
}

#[derive(Default)]
struct WakeOffloaderQueue {
    pending: Vec<Waker>,
    spare: Vec<Waker>,
    closed: bool,
}

struct WakeOffloaderState {
    queue: Mutex<WakeOffloaderQueue>,
    cvar: Condvar,
}

/// Lazily spawned helper thread that drains large batches of async `Waker`s
/// off the hot `wal-io-worker` thread using double-buffered `Vec<Waker>` reuse.
/// Small batches and close/poison wakeups always run inline.
struct WalWakeOffloader {
    threshold: usize,
    state: Arc<WakeOffloaderState>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    spawned: AtomicBool,
}

impl WalWakeOffloader {
    fn new(threshold: usize) -> Self {
        Self {
            threshold,
            state: Arc::new(WakeOffloaderState {
                queue: Mutex::new(WakeOffloaderQueue::default()),
                cvar: Condvar::new(),
            }),
            thread: Mutex::new(None),
            spawned: AtomicBool::new(false),
        }
    }

    fn wake_inline<I>(waking: I)
    where
        I: IntoIterator<Item = Waker>,
    {
        for waker in waking {
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.wake())).is_err() {
                log::error!("v8 segment durability waiter panicked during wake");
            }
        }
    }

    fn ensure_spawned(&self) -> bool {
        if self.spawned.load(Ordering::Acquire) {
            return true;
        }
        let mut handle = self.thread.lock();
        if self.spawned.load(Ordering::Relaxed) {
            return true;
        }
        let state = Arc::clone(&self.state);
        match std::thread::Builder::new()
            .name("wal-waker".to_string())
            .spawn(move || Self::worker_loop(state))
        {
            Ok(join) => {
                *handle = Some(join);
                self.spawned.store(true, Ordering::Release);
                true
            }
            Err(error) => {
                log::warn!(
                    "failed to spawn wal-waker thread; falling back to inline wake: {error}"
                );
                false
            }
        }
    }

    fn worker_loop(state: Arc<WakeOffloaderState>) {
        let mut local: Vec<Waker> = Vec::new();
        loop {
            {
                let mut guard = state.queue.lock();
                while guard.pending.is_empty() && !guard.closed {
                    state.cvar.wait(&mut guard);
                }
                if guard.pending.is_empty() && guard.closed {
                    break;
                }
                std::mem::swap(&mut guard.pending, &mut local);
            }
            Self::wake_inline(local.drain(..));
            {
                let mut guard = state.queue.lock();
                if local.capacity() > guard.spare.capacity() {
                    std::mem::swap(&mut local, &mut guard.spare);
                    local.clear();
                }
            }
        }
    }

    fn take_spare(&self) -> Vec<Waker> {
        if self.threshold == 0 || !self.spawned.load(Ordering::Acquire) {
            return Vec::new();
        }
        let mut guard = self.state.queue.lock();
        std::mem::take(&mut guard.spare)
    }

    fn dispatch_vec(&self, mut waking: Vec<Waker>, force_inline: bool) {
        if waking.is_empty() {
            return;
        }
        if force_inline
            || self.threshold == 0
            || waking.len() <= self.threshold
            || !self.ensure_spawned()
        {
            Self::wake_inline(waking);
            return;
        }
        let mut guard = self.state.queue.lock();
        if guard.closed {
            drop(guard);
            Self::wake_inline(waking);
            return;
        }
        let was_empty = guard.pending.is_empty();
        if was_empty {
            std::mem::swap(&mut guard.pending, &mut waking);
        } else {
            guard.pending.append(&mut waking);
        }
        if waking.capacity() > guard.spare.capacity() {
            guard.spare = waking;
        }
        drop(guard);
        if was_empty {
            self.state.cvar.notify_one();
        }
    }

    fn dispatch_iter<I>(&self, waking: I, len: usize, force_inline: bool)
    where
        I: IntoIterator<Item = Waker>,
    {
        if len == 0 {
            return;
        }
        if force_inline || self.threshold == 0 || len <= self.threshold || !self.ensure_spawned() {
            Self::wake_inline(waking);
            return;
        }
        let mut guard = self.state.queue.lock();
        if guard.closed {
            drop(guard);
            Self::wake_inline(waking);
            return;
        }
        let was_empty = guard.pending.is_empty();
        guard.pending.extend(waking);
        drop(guard);
        if was_empty {
            self.state.cvar.notify_one();
        }
    }
}

impl Drop for WalWakeOffloader {
    fn drop(&mut self) {
        if !self.spawned.load(Ordering::Acquire) {
            return;
        }
        {
            let mut guard = self.state.queue.lock();
            guard.closed = true;
        }
        self.state.cvar.notify_all();
        if let Some(handle) = self.thread.get_mut().take()
            && handle.thread().id() != std::thread::current().id()
            && let Err(panic) = handle.join()
        {
            log::error!("wal-waker thread panicked during shutdown: {panic:?}");
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WalV8ProgressTokenWait {
    Signaled,
    TimedOut,
    Disconnected,
}

/// Consume a pending wake before scanning the ring and completion queue.
/// Publications racing after this receive leave a token for the next park.
pub(crate) fn consume_progress_token_before_scan(receiver: &Receiver<()>) {
    let _ = receiver.try_recv();
}

pub(crate) fn wait_for_progress_token(
    receiver: &Receiver<()>,
    timeout: Duration,
) -> WalV8ProgressTokenWait {
    match receiver.recv_timeout(timeout) {
        Ok(()) => WalV8ProgressTokenWait::Signaled,
        Err(crossbeam_channel::RecvTimeoutError::Timeout) => WalV8ProgressTokenWait::TimedOut,
        Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
            WalV8ProgressTokenWait::Disconnected
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum WalV8ProgressMode {
    #[default]
    Eager,
    Cursor,
}

impl WalV8ProgressMode {
    pub(crate) fn uses_ring(self) -> bool {
        self == Self::Cursor
    }
}

/// Configuration for a v8 Parallel admission window resumed from recovery.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WalV8ParallelConfig {
    /// First ticket not included in the recovered durable prefix.
    pub(crate) next_ticket: u64,
    /// First physical DATA offset available to a new ticket.
    pub(crate) next_data_offset: u64,
    /// Timestamp of the last ticket in the recovered durable prefix.
    pub(crate) last_commit_ts: u64,
    /// Recorded-at value of the last recovered ticket, if one exists.
    pub(crate) last_recorded_at: Option<RecordedAt>,
    /// Verified logical prefix digest at `next_ticket` from recovery.
    pub(crate) durable_prefix_digest: WalV8Digest,
    /// Maximum number of admitted tickets whose durability is unresolved.
    pub(crate) max_inflight_tickets: usize,
    /// Maximum logical and frame buffer bytes reserved by unresolved tickets.
    pub(crate) max_inflight_bytes: u64,
    /// Configured limit for this Active WAL image.
    pub(crate) max_file_size: u64,
    /// Readiness backend, selected before Parallel attachment.
    pub(crate) progress_mode: WalV8ProgressMode,
}

#[derive(Debug)]
pub(crate) struct WalV8CoordinatorClosedError;

impl std::fmt::Display for WalV8CoordinatorClosedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("v8 Parallel coordinator is closed")
    }
}

impl std::error::Error for WalV8CoordinatorClosedError {}

#[derive(Clone)]
pub(crate) struct WalV8ParallelCoordinator {
    inner: Arc<CoordinatorInner>,
}

/// Narrow notification and terminal-failure handle lent to the I/O worker in
/// the Cursor direct-completion experiment. It carries no writer or worker
/// ownership and is used only after publishing to the bounded completion queue
/// or after worker cleanup has released its permits and admission waiters.
#[derive(Clone)]
pub(crate) struct WalV8WorkerCompletionHandle {
    coordinator: WalV8ParallelCoordinator,
}

impl WalV8WorkerCompletionHandle {
    pub(crate) fn notify_completion_queued(&self) -> Result<()> {
        ensure!(
            self.coordinator.progress_ring_enabled(),
            "direct completion notification requires Cursor progress mode"
        );
        try_signal_progress_token(&self.coordinator.inner)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn capture_data_completion_time(&self) -> Option<Instant> {
        self.coordinator.capture_data_completion_time()
    }

    #[cfg(not(feature = "bench"))]
    pub(crate) fn capture_data_completion_time(&self) -> Option<Instant> {
        None
    }

    /// This is called only after the worker has fenced admission and dropped
    /// all worker-owned permits, or from its unwind guard after stack cleanup.
    pub(crate) fn worker_failed_after_cleanup(&self) {
        self.coordinator.poison();
    }

    /// Embedded durability owns deferred async wake dispatch, so a worker
    /// failure before any DATA completion must also flush `segment_driver_wakes`.
    pub(crate) fn embedded_worker_failed_after_cleanup(&self) {
        self.coordinator.poison();
        self.coordinator.wake_segment_driver_waiters_if_enabled();
    }
}

#[derive(Default)]
struct CreditQueueState {
    waiters: BTreeMap<u64, ResourceCreditWaiter>,
    grants: AHashMap<u64, CreditGrant>,
    next_waiter_id: u64,
}

#[repr(align(64))]
struct CreditSync {
    state: Mutex<CreditQueueState>,
    changed: Condvar,
}

const _: () = assert!(std::mem::align_of::<CreditSync>() == 64);

struct CreditStateGuard<'a> {
    #[cfg(all(test, loom))]
    credit_lock: Option<loom::sync::MutexGuard<'a, ()>>,
    state: Option<MutexGuard<'a, CreditQueueState>>,
}

impl<'a> Deref for CreditStateGuard<'a> {
    type Target = CreditQueueState;

    fn deref(&self) -> &Self::Target {
        self.state.as_ref().unwrap()
    }
}

impl<'a> DerefMut for CreditStateGuard<'a> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.state.as_mut().unwrap()
    }
}

impl Drop for CreditStateGuard<'_> {
    fn drop(&mut self) {
        drop(self.state.take());
        #[cfg(all(test, loom))]
        drop(self.credit_lock.take());
    }
}

/// Releases the coordinator mutex before waking futures extracted by durability
/// publication or poison. Closing admission alone leaves uncovered waiters queued.
struct DurabilityStateGuard<'a> {
    inner: &'a CoordinatorInner,
    state: Option<MutexGuard<'a, CoordinatorState>>,
    post_drop_wake: Option<Arc<dyn Fn() + Send + Sync>>,
    post_drop_frames_ready: Option<Arc<Condvar>>,
    lock_timer: Option<MutexLockTimer>,
    credit_released: bool,
}

impl<'a> DurabilityStateGuard<'a> {
    fn new(inner: &'a CoordinatorInner, state: MutexGuard<'a, CoordinatorState>) -> Self {
        Self {
            inner,
            state: Some(state),
            post_drop_wake: None,
            post_drop_frames_ready: None,
            lock_timer: None,
            credit_released: false,
        }
    }

    fn new_with_timer(
        inner: &'a CoordinatorInner,
        (lock_timer, state): (MutexLockTimer, MutexGuard<'a, CoordinatorState>),
    ) -> Self {
        Self {
            inner,
            state: Some(state),
            post_drop_wake: None,
            post_drop_frames_ready: None,
            lock_timer: Some(lock_timer),
            credit_released: false,
        }
    }

    fn release_credit_atomic(&mut self, tickets: usize, bytes: u64) {
        if tickets == 0 && bytes == 0 {
            return;
        }
        self.inner.release_credit_atomic(tickets, bytes);
        self.credit_released = true;
    }

    fn pause_for_condvar(&mut self) -> Option<Instant> {
        self.lock_timer
            .as_mut()
            .and_then(MutexLockTimer::pause_for_condvar)
    }

    fn resume_after_condvar(&mut self, started: Option<Instant>) {
        if let Some(timer) = self.lock_timer.as_mut() {
            timer.resume_after_condvar(started);
        }
    }
}

struct WorkerRetryNotifyGuard<'a>(&'a CoordinatorInner);

impl Drop for WorkerRetryNotifyGuard<'_> {
    fn drop(&mut self) {
        self.0.notify_worker_retry_if_interested();
    }
}

impl<'a> Deref for DurabilityStateGuard<'a> {
    type Target = MutexGuard<'a, CoordinatorState>;

    fn deref(&self) -> &Self::Target {
        self.state.as_ref().unwrap()
    }
}

impl DerefMut for DurabilityStateGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.state.as_mut().unwrap()
    }
}

impl Drop for DurabilityStateGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.state.take().unwrap();
        let mut waking: SmallVec<[Waker; MAX_UNCLAIMED_CREDIT_GRANTS]> = SmallVec::new();
        if !state.protocol.async_waiters.is_empty() {
            if state.protocol.poisoned {
                waking.extend(std::mem::take(&mut state.protocol.async_waiters).into_values());
            } else {
                let durable_end = state.protocol.durable_ticket_end;
                while state
                    .protocol
                    .async_waiters
                    .first_key_value()
                    .is_some_and(|((end, _), _)| *end <= durable_end)
                {
                    waking.push(state.protocol.async_waiters.pop_first().unwrap().1);
                }
            }
            if let Some(deferred) = &mut state.protocol.segment_driver_wakes
                && !waking.is_empty()
            {
                deferred.extend(waking.drain(..));
                self.inner
                    .segment_driver_wakes_pending
                    .store(true, Ordering::Release);
            }
        }
        let is_terminal = state.protocol.poisoned || state.protocol.closed;
        drop(state);
        drop(self.lock_timer.take());
        let wake_len = waking.len();
        if wake_len > 0 {
            let force_inline = self.inner.should_force_inline_wake();
            self.inner
                .wake_offloader
                .dispatch_iter(waking, wake_len, force_inline);
        }
        if is_terminal
            || (self.credit_released
                && self.inner.credit_waiters_pending.load(Ordering::SeqCst) > 0)
        {
            self.inner.refill_or_drain_credit_queue(is_terminal);
        }
        if let Some(wake) = self.post_drop_wake.take() {
            wake();
        }
        if let Some(condvar) = self.post_drop_frames_ready.take() {
            condvar.notify_all();
        }
        self.inner.notify_worker_retry_if_interested();
    }
}

/// Releases the minimal allocator mutex before notifying an interested worker
/// retry watcher (RFC 034 U4.2).
struct AllocatorStateGuard<'a> {
    inner: &'a CoordinatorInner,
    state: Option<MutexGuard<'a, FrontierAllocatorState>>,
    lock_timer: Option<MutexLockTimer>,
}

impl<'a> AllocatorStateGuard<'a> {
    fn new(inner: &'a CoordinatorInner, state: MutexGuard<'a, FrontierAllocatorState>) -> Self {
        #[cfg(test)]
        inner
            .allocator_lock_acquisitions
            .fetch_add(1, Ordering::Relaxed);
        Self {
            inner,
            state: Some(state),
            lock_timer: None,
        }
    }

    fn new_with_timer(
        inner: &'a CoordinatorInner,
        (lock_timer, state): (MutexLockTimer, MutexGuard<'a, FrontierAllocatorState>),
    ) -> Self {
        #[cfg(test)]
        inner
            .allocator_lock_acquisitions
            .fetch_add(1, Ordering::Relaxed);
        Self {
            inner,
            state: Some(state),
            lock_timer: Some(lock_timer),
        }
    }
}

impl<'a> Deref for AllocatorStateGuard<'a> {
    type Target = MutexGuard<'a, FrontierAllocatorState>;

    fn deref(&self) -> &Self::Target {
        self.state.as_ref().unwrap()
    }
}

impl DerefMut for AllocatorStateGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.state.as_mut().unwrap()
    }
}

impl Drop for AllocatorStateGuard<'_> {
    fn drop(&mut self) {
        drop(self.state.take());
        drop(self.lock_timer.take());
        self.inner.notify_worker_retry_if_interested();
    }
}

pub(crate) struct WalV8AsyncDurabilityWaiter {
    coordinator: WalV8ParallelCoordinator,
    ticket_end: u64,
    id: Option<u64>,
    #[cfg(test)]
    before_registration: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl Future for WalV8AsyncDurabilityWaiter {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let retry_notify = WorkerRetryNotifyGuard(&this.coordinator.inner);
        let mut state = this.coordinator.inner.state.lock();
        if state.protocol.poisoned {
            return Poll::Ready(Err(anyhow::anyhow!("v8 Parallel coordinator is poisoned")));
        }
        if this.ticket_end > state.protocol.next_ticket {
            return Poll::Ready(Err(anyhow::anyhow!(
                "v8 durability waiter names an unassigned ticket"
            )));
        }
        if state.protocol.durable_ticket_end >= this.ticket_end {
            return Poll::Ready(Ok(()));
        }

        let id = match this.id {
            Some(id) => id,
            None => {
                let id = state.protocol.next_async_waiter_id;
                let Some(next) = id.checked_add(1) else {
                    return Poll::Ready(Err(anyhow::anyhow!(
                        "v8 async durability waiter ID overflow"
                    )));
                };
                state.protocol.next_async_waiter_id = next;
                this.id = Some(id);
                id
            }
        };
        let key = (this.ticket_end, id);
        if state
            .protocol
            .async_waiters
            .get(&key)
            .is_some_and(|old| old.will_wake(cx.waker()))
        {
            return Poll::Pending;
        }
        // Waker clone/drop may execute user-supplied code.
        drop(state);
        drop(retry_notify);
        let waker = cx.waker().clone();
        #[cfg(test)]
        if let Some(hook) = this.before_registration.take() {
            hook();
        }
        let _retry_notify = WorkerRetryNotifyGuard(&this.coordinator.inner);
        let mut state = this.coordinator.inner.state.lock();
        if state.protocol.poisoned {
            return Poll::Ready(Err(anyhow::anyhow!("v8 Parallel coordinator is poisoned")));
        }
        if state.protocol.durable_ticket_end >= this.ticket_end {
            return Poll::Ready(Ok(()));
        }
        let old = state.protocol.async_waiters.insert(key, waker);
        drop(state);
        drop(old);
        Poll::Pending
    }
}

impl Drop for WalV8AsyncDurabilityWaiter {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            let _retry_notify = WorkerRetryNotifyGuard(&self.coordinator.inner);
            let old = self
                .coordinator
                .inner
                .state
                .lock()
                .protocol
                .async_waiters
                .remove(&(self.ticket_end, id));
            drop(old);
        }
    }
}

const COORDINATOR_FLAG_POISONED: u8 = 1 << 0;
const COORDINATOR_FLAG_CLOSED: u8 = 1 << 1;

#[cfg(test)]
type TicketHookForTest = Arc<dyn Fn(u64) + Send + Sync>;

struct CoordinatorInner {
    #[cfg(all(test, loom))]
    credit_lock: loom::sync::Mutex<()>,
    /// Dedicated credit FIFO and grant table decoupled from `state` and
    /// cache-line aligned so contended `C > W` credit acquisition never blocks
    /// or false-shares with admissions or durability publication. Never held
    /// simultaneously with `state`.
    credit_sync: CreditSync,
    #[cfg(test)]
    ticket_admission_waiters: AtomicUsize,
    state: Mutex<CoordinatorState>,
    /// Minimal allocator and FRONTIER reservation state (RFC 034 U4.2).
    /// Lock order: `frontier` -> `state` -> `allocator` (never reversed).
    allocator: Mutex<FrontierAllocatorState>,
    /// Monotonic lifecycle bits (`POISONED | CLOSED`) mirrored on transition so
    /// lock-free preflight and health checks avoid acquiring `state`.
    lifecycle_flags: credit_sync::AtomicU8,
    changed: Condvar,
    /// Preparation and admission changes cannot make a durability waiter
    /// useful. Subscribe frontier formation to DATA/prefix progress instead.
    durability_changed: Condvar,
    /// Followers need acknowledged durability or an available driver, not
    /// another producer's preparation or DATA-completion notification.
    /// Published before releasing admission or returning a producer job. A
    /// DATA submitter can identify a lone admitted head without taking the
    /// coordinator lock under its submission lock.
    admitted_ticket_end: AtomicU64,
    /// Mirrors `FrontierAllocatorState::placed_ticket_end`: the exclusive end
    /// of tickets assigned physical DATA offsets in the single physical
    /// allocator. Always satisfies `durable_ticket_end <= placed_ticket_end <=
    /// admitted_ticket_end`.
    placed_ticket_end: AtomicU64,
    /// Exclusive physical end offset of all placed DATA/FRONTIER frames.
    placed_end_offset: AtomicU64,
    /// Exclusive logical end offset including placed frames plus unplaced
    /// deferred DATA reservations (`placed_end_offset + unplaced_data_bytes`).
    admitted_end_offset: AtomicU64,
    /// Mirrors the monotonically non-decreasing `state.protocol.durable_ticket_end` so
    /// `poison_ticket_prefix_if_pending` can verify already-published prefixes
    /// without re-acquiring `state.lock()`.
    durable_ticket_end_atomic: AtomicU64,
    /// Mirrors whether `state.protocol.segment_driver_wakes` is non-empty so
    /// `wake_segment_driver_waiters*` can skip acquiring `state.lock()` on
    /// sync workloads with no queued async wakers.
    segment_driver_wakes_pending: AtomicBool,
    outstanding_batch_tickets_atomic: std::sync::atomic::AtomicUsize,
    /// Mirrors `state.protocol.inflight_tickets()` (`next_ticket - durable_ticket_end`).
    inflight_tickets: std::sync::atomic::AtomicUsize,
    /// Packed atomic resource credit counter:
    /// - upper 16 bits: `inflight_tickets + reserved_credit_tickets`
    /// - lower 48 bits: `reserved_bytes + reserved_preparation_bytes + reserved_credit_bytes`
    credit_in_use: credit_sync::AtomicU64,
    /// Number of sync and async waiters currently parked on credit capacity.
    credit_waiters_pending: credit_sync::AtomicUsize,
    /// Avoid timestamping every DATA completion unless detailed sync
    /// diagnostics are enabled for this WAL.
    #[cfg(feature = "bench")]
    data_completion_timestamps_enabled: std::sync::atomic::AtomicBool,
    #[cfg(feature = "bench")]
    durability_cycle_trace_enabled: AtomicBool,
    /// Collect cursor progress counters without enabling detailed snapshots.
    #[cfg(feature = "bench")]
    progress_counters_enabled: AtomicBool,
    /// Fast opt-in gate for ordering HOL instrumentation.
    #[cfg(feature = "bench")]
    hol_diagnostics_enabled: std::sync::atomic::AtomicBool,
    #[cfg(feature = "bench")]
    profile: arc_swap::ArcSwapOption<crate::mem_table::WriteProfile>,
    segment_incarnation: [u8; 16],
    physical_header_digest: [u8; 32],
    initial_prefix_digest: WalV8Digest,
    max_inflight_tickets: usize,
    max_inflight_bytes: u64,
    max_file_size: u64,
    progress_mode: WalV8ProgressMode,
    progress_ring: Option<TicketProgressRing>,
    progress_token_sender: Option<Sender<()>>,
    progress_token_receiver: Mutex<Option<Receiver<()>>>,
    embedded_worker_wake: std::sync::OnceLock<Arc<dyn Fn() + Send + Sync>>,
    frames_ready_condvar: std::sync::OnceLock<Arc<Condvar>>,
    event_driven_worker_retry: AtomicBool,
    worker_retry_interest: AtomicBool,
    worker_retry_notified: AtomicBool,
    legacy_driver_state_enabled: AtomicBool,
    wake_offloader: WalWakeOffloader,
    #[cfg(feature = "bench")]
    progress_token_attempts: AtomicU64,
    #[cfg(feature = "bench")]
    progress_token_accepts: AtomicU64,
    #[cfg(feature = "bench")]
    ticket_window_full_wait_requests: AtomicU64,
    #[cfg(feature = "bench")]
    ticket_window_full_wait_count: AtomicU64,
    #[cfg(feature = "bench")]
    ticket_window_full_wait_ns: AtomicU64,
    #[cfg(feature = "bench")]
    max_inflight_tickets_observed: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    driver_drop_hook_for_test: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    worker_retry_wake_observer_for_test: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(all(feature = "bench", test))]
    worker_retry_interest_observer_for_test: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    after_allocator_advance_before_ring_init_hook_for_test: Mutex<Option<TicketHookForTest>>,
    #[cfg(test)]
    allocator_lock_acquisitions: std::sync::atomic::AtomicUsize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TicketCellIdentity {
    pub(crate) segment_incarnation: [u8; 16],
    pub(crate) ticket: u64,
}

const STATE_MASK: u64 = 0xFF;
const SEQ_STEP: u64 = 1 << 8;
const SEQ_ODD_BIT: u64 = 1 << 8;
const SEQ_MASK: u64 = !STATE_MASK;

const CELL_OCCUPIED: u64 = 1 << 0;
const CELL_WRITE_CLASS_BATCH: u64 = 1 << 1;
const CELL_FRAMES_READY: u64 = 1 << 2;
const CELL_PRODUCER_WRITING: u64 = 1 << 3;
const CELL_DIGEST_READY: u64 = 1 << 4;

struct TicketProgressRing {
    segment_incarnation: [u8; 16],
    physical_header_digest: [u8; 32],
    initial_prefix_digest: WalV8Digest,
    #[cfg(feature = "bench")]
    created_at: Instant,
    cells: Box<[TicketProgressCell]>,
    /// Set only by the Coordinator's terminal poison transition.
    poisoned: AtomicBool,
}

/// Lock-free per-ticket progress cell packing state flags (bits 0..8) and a
/// seqlock version counter (bit 8 = odd flag, bits 9..64 = version) into a
/// single `AtomicU64` so producer CAS operations cannot suffer ABA across slot
/// retirement and reuse. Aligned to two clean 64-byte cache lines to eliminate
/// false sharing between adjacent tickets.
#[repr(C, align(64))]
struct TicketProgressCell {
    // Cache line 0 (64 bytes): hot metadata read by workers and pass-1 retirement.
    state_seq: AtomicU64,
    ticket: AtomicU64,
    logical_batch_bytes: AtomicU64,
    first_data_offset: AtomicU64,
    frame_buffer_bytes: AtomicUsize,
    reserved_bytes: AtomicU64,
    commit_ts: AtomicU64,
    recorded_at_secs: AtomicI64,
    // Cache line 1 (64 bytes): digest payload and cold fields.
    batch_digest: [AtomicU64; 4],
    #[cfg(feature = "bench")]
    producer_inputs_ready_ns: AtomicU64,
    recorded_at_nanos: AtomicU32,
}

#[cfg(target_pointer_width = "64")]
const _: () = {
    assert!(std::mem::align_of::<TicketProgressCell>() == 64);
    assert!(std::mem::size_of::<TicketProgressCell>() == 128);
};

impl Default for TicketProgressCell {
    fn default() -> Self {
        Self {
            state_seq: AtomicU64::new(0),
            ticket: AtomicU64::new(0),
            logical_batch_bytes: AtomicU64::new(0),
            first_data_offset: AtomicU64::new(0),
            frame_buffer_bytes: AtomicUsize::new(0),
            reserved_bytes: AtomicU64::new(0),
            commit_ts: AtomicU64::new(0),
            recorded_at_secs: AtomicI64::new(0),
            batch_digest: [
                AtomicU64::new(0),
                AtomicU64::new(0),
                AtomicU64::new(0),
                AtomicU64::new(0),
            ],
            #[cfg(feature = "bench")]
            producer_inputs_ready_ns: AtomicU64::new(0),
            recorded_at_nanos: AtomicU32::new(0),
        }
    }
}

impl TicketProgressCell {
    #[inline]
    fn store_digest(&self, digest: &WalV8Digest) {
        for (i, slot) in self.batch_digest.iter().enumerate() {
            let start = i * 8;
            let mut word = [0u8; 8];
            word.copy_from_slice(&digest[start..start + 8]);
            slot.store(u64::from_le_bytes(word), Ordering::Relaxed);
        }
    }

    #[inline]
    fn load_digest(&self) -> WalV8Digest {
        let mut digest = [0u8; 32];
        for (i, slot) in self.batch_digest.iter().enumerate() {
            let start = i * 8;
            digest[start..start + 8].copy_from_slice(&slot.load(Ordering::Relaxed).to_le_bytes());
        }
        digest
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct TicketProgressPayload {
    pub(crate) identity: Option<TicketCellIdentity>,
    pub(crate) assignment: Option<WalV8BatchAssignment>,
    pub(crate) logical_batch_bytes: Option<u64>,
    pub(crate) reserved_bytes: u64,
    pub(crate) frame_buffer_bytes: usize,
    pub(crate) write_class: Option<WalV8WriteClass>,
    pub(crate) digest_ready: Option<WalV8DigestReady>,
    pub(crate) frames_ready: bool,
    #[cfg(feature = "bench")]
    pub(crate) producer_inputs_ready_at: Option<Instant>,
}

/// Successful completion of one physical DATA worker group. The containing
/// queue is private to a single Parallel writer instance.
#[derive(Clone, Debug)]
pub(crate) struct WalV8CompletedGroupEvent {
    pub(crate) group_id: u64,
    pub(crate) tickets: Range<u64>,
    pub(crate) write_count: u64,
    pub(crate) write_bytes: u64,
    #[cfg(feature = "bench")]
    pub(crate) completion_observed_at: Option<Instant>,
}

impl TicketProgressRing {
    fn new(
        capacity: usize,
        segment_incarnation: [u8; 16],
        physical_header_digest: [u8; 32],
        initial_prefix_digest: WalV8Digest,
    ) -> Result<Self> {
        ensure!(capacity > 0, "v8 progress ring capacity must be nonempty");
        ensure!(
            capacity <= MAX_PARALLEL_INFLIGHT_TICKETS,
            "v8 progress ring capacity exceeds the bounded progress ring capacity"
        );
        let mut cells = Vec::new();
        cells
            .try_reserve_exact(capacity)
            .context("reserve v8 progress ring cells")?;
        cells.resize_with(capacity, TicketProgressCell::default);

        Ok(Self {
            segment_incarnation,
            physical_header_digest,
            initial_prefix_digest,
            #[cfg(feature = "bench")]
            created_at: Instant::now(),
            cells: cells.into_boxed_slice(),
            poisoned: AtomicBool::new(false),
        })
    }

    #[cfg(feature = "bench")]
    #[inline]
    fn encode_now_ns(&self) -> u64 {
        let elapsed = Instant::now().saturating_duration_since(self.created_at);
        u64::try_from(elapsed.as_nanos())
            .unwrap_or(u64::MAX - 1)
            .saturating_add(1)
    }

    #[cfg(feature = "bench")]
    #[inline]
    fn decode_ns(&self, encoded: u64) -> Option<Instant> {
        if encoded == 0 {
            None
        } else {
            self.created_at
                .checked_add(Duration::from_nanos(encoded - 1))
        }
    }

    #[inline]
    fn cell(&self, ticket: u64) -> Result<&TicketProgressCell> {
        let capacity =
            u64::try_from(self.cells.len()).context("v8 progress ring capacity exceeds u64")?;
        let index =
            usize::try_from(ticket % capacity).context("v8 progress ring index exceeds usize")?;
        self.cells
            .get(index)
            .context("v8 progress ring index is outside its capacity")
    }

    fn reconstruct_payload(&self, cell: &TicketProgressCell, st: u64) -> TicketProgressPayload {
        if st & CELL_OCCUPIED == 0 {
            let mut payload = TicketProgressPayload::default();
            if st & CELL_FRAMES_READY != 0 {
                payload.frames_ready = true;
            }
            return payload;
        }
        let ticket = cell.ticket.load(Ordering::Relaxed);
        let logical_batch_bytes = cell.logical_batch_bytes.load(Ordering::Relaxed);
        let reserved_bytes = cell.reserved_bytes.load(Ordering::Relaxed);
        let frame_buffer_bytes = cell.frame_buffer_bytes.load(Ordering::Relaxed);
        let first_data_offset = cell.first_data_offset.load(Ordering::Relaxed);
        let commit_ts = cell.commit_ts.load(Ordering::Relaxed);
        let recorded_at = RecordedAt {
            secs: cell.recorded_at_secs.load(Ordering::Relaxed),
            nanos: cell.recorded_at_nanos.load(Ordering::Relaxed),
        };
        let write_class = if st & CELL_WRITE_CLASS_BATCH != 0 {
            WalV8WriteClass::Batch
        } else {
            WalV8WriteClass::Point
        };
        let digest_ready = if st & CELL_DIGEST_READY != 0 {
            Some(WalV8DigestReady {
                segment_incarnation: self.segment_incarnation,
                segment_ticket: ticket,
                logical_batch_bytes,
                batch_digest: cell.load_digest(),
            })
        } else {
            None
        };
        #[cfg(feature = "bench")]
        let producer_inputs_ready_at = if st & (CELL_DIGEST_READY | CELL_FRAMES_READY)
            == (CELL_DIGEST_READY | CELL_FRAMES_READY)
        {
            self.decode_ns(cell.producer_inputs_ready_ns.load(Ordering::Relaxed))
        } else {
            None
        };

        TicketProgressPayload {
            identity: Some(TicketCellIdentity {
                segment_incarnation: self.segment_incarnation,
                ticket,
            }),
            assignment: Some(WalV8BatchAssignment {
                segment_ticket: ticket,
                commit_ts,
                recorded_at,
                first_data_offset,
                segment_incarnation: self.segment_incarnation,
                physical_header_digest: self.physical_header_digest,
                initial_prefix_digest: self.initial_prefix_digest,
            }),
            logical_batch_bytes: Some(logical_batch_bytes),
            reserved_bytes,
            frame_buffer_bytes,
            write_class: Some(write_class),
            digest_ready,
            frames_ready: st & CELL_FRAMES_READY != 0,
            #[cfg(feature = "bench")]
            producer_inputs_ready_at,
        }
    }

    fn ensure_free(&self, ticket: u64) -> Result<()> {
        let cell = self.cell(ticket)?;
        loop {
            let w1 = cell.state_seq.load(Ordering::Acquire);
            if w1 & SEQ_ODD_BIT != 0 {
                std::hint::spin_loop();
                continue;
            }
            ensure!(
                w1 & STATE_MASK == 0,
                "v8 progress ring slot is still occupied"
            );
            return Ok(());
        }
    }

    fn initialize(
        &self,
        assignment: WalV8BatchAssignment,
        plan: &WalV8AdmissionPlan,
        reserved_bytes: u64,
    ) -> Result<()> {
        ensure!(
            assignment.segment_incarnation == self.segment_incarnation
                && assignment.physical_header_digest == self.physical_header_digest
                && assignment.initial_prefix_digest == self.initial_prefix_digest,
            "v8 progress ring assignment belongs to another segment"
        );
        let logical_batch_bytes =
            u64::try_from(plan.logical_batch_bytes).context("v8 logical batch size exceeds u64")?;
        let cell = self.cell(assignment.segment_ticket)?;
        ensure!(
            cell.state_seq.load(Ordering::Acquire) & STATE_MASK == 0,
            "v8 progress ring slot is still occupied"
        );
        let entering = cell.state_seq.fetch_add(SEQ_STEP, Ordering::AcqRel);
        debug_assert_eq!(
            entering & SEQ_ODD_BIT,
            0,
            "v8 progress ring cell sequence must be even"
        );
        cell.ticket
            .store(assignment.segment_ticket, Ordering::Relaxed);
        cell.logical_batch_bytes
            .store(logical_batch_bytes, Ordering::Relaxed);
        cell.first_data_offset
            .store(assignment.first_data_offset, Ordering::Relaxed);
        cell.frame_buffer_bytes
            .store(plan.frame_buffer_bytes, Ordering::Relaxed);
        cell.reserved_bytes.store(reserved_bytes, Ordering::Relaxed);
        cell.commit_ts
            .store(assignment.commit_ts, Ordering::Relaxed);
        cell.recorded_at_secs
            .store(assignment.recorded_at.secs, Ordering::Relaxed);
        cell.recorded_at_nanos
            .store(assignment.recorded_at.nanos, Ordering::Relaxed);
        #[cfg(feature = "bench")]
        cell.producer_inputs_ready_ns.store(0, Ordering::Relaxed);
        let mut initial_state = CELL_OCCUPIED;
        if plan.write_class == WalV8WriteClass::Batch {
            initial_state |= CELL_WRITE_CLASS_BATCH;
        }
        cell.state_seq.store(
            (entering & SEQ_MASK).wrapping_add(SEQ_STEP.wrapping_mul(2)) | initial_state,
            Ordering::Release,
        );
        Ok(())
    }

    fn update_placed_cell(
        &self,
        cell: &TicketProgressCell,
        ticket: u64,
        first_data_offset: u64,
        actual_frame_buffer_bytes: usize,
    ) -> Result<()> {
        let (st, cell_ticket, prev_offset) = loop {
            let w1 = cell.state_seq.load(Ordering::Acquire);
            if w1 & SEQ_ODD_BIT != 0 {
                std::hint::spin_loop();
                continue;
            }
            let cell_ticket = cell.ticket.load(Ordering::Relaxed);
            let prev_offset = cell.first_data_offset.load(Ordering::Relaxed);
            fence(Ordering::Acquire);
            if cell.state_seq.load(Ordering::Relaxed) & SEQ_MASK == w1 & SEQ_MASK {
                break (w1 & STATE_MASK, cell_ticket, prev_offset);
            }
            std::hint::spin_loop();
        };
        ensure!(
            st & CELL_OCCUPIED != 0 && cell_ticket == ticket,
            "v8 progress ring slot identity mismatch during placement"
        );
        ensure!(
            prev_offset == 0,
            "v8 progress ring slot already has a physical DATA offset"
        );
        let entering = cell.state_seq.fetch_add(SEQ_STEP, Ordering::AcqRel);
        debug_assert_eq!(
            entering & SEQ_ODD_BIT,
            0,
            "v8 progress ring cell sequence must be even"
        );
        cell.frame_buffer_bytes
            .store(actual_frame_buffer_bytes, Ordering::Relaxed);
        cell.first_data_offset
            .store(first_data_offset, Ordering::Release);
        cell.state_seq.fetch_add(SEQ_STEP, Ordering::Release);
        Ok(())
    }

    fn update_placed_offset(
        &self,
        ticket: u64,
        first_data_offset: u64,
        actual_frame_buffer_bytes: usize,
    ) -> Result<()> {
        ensure!(
            first_data_offset >= DATA_START && first_data_offset.is_multiple_of(FRAME_LEN_U64),
            "v8 placed DATA offset is outside the aligned DATA region"
        );
        self.update_placed_cell(
            self.cell(ticket)?,
            ticket,
            first_data_offset,
            actual_frame_buffer_bytes,
        )
    }

    fn update_placed_batch(&self, units: &[WalV8PlacementUnit], batch_start: u64) -> Result<()> {
        ensure!(
            !units.is_empty(),
            "v8 progress ring batch placement requires at least one unit"
        );
        ensure!(
            batch_start >= DATA_START && batch_start.is_multiple_of(FRAME_LEN_U64),
            "v8 placed DATA offset is outside the aligned DATA region"
        );
        let capacity =
            u64::try_from(self.cells.len()).context("v8 progress ring capacity exceeds u64")?;
        let start = usize::try_from(units[0].ticket_start % capacity)
            .context("v8 progress ring index exceeds usize")?;
        let (before, after) = self.cells.split_at(start);
        let mut cells = after.iter().chain(before);
        let mut offset = batch_start;
        for unit in units {
            ensure!(
                unit.ticket_count >= 1
                    && unit.ticket_count
                        <= super::codec::WAL_V8_PACKED_MAX_RECORDS_PER_FRAME as u64,
                "v8 progress ring placement ticket_count ({}) out of range",
                unit.ticket_count
            );
            if unit.ticket_count == 1 {
                let actual_frame_buffer_bytes = usize::try_from(unit.actual_data_bytes)?;
                let cell = cells
                    .next()
                    .context("v8 progress ring batch placement exceeds ring capacity")?;
                self.update_placed_cell(
                    cell,
                    unit.ticket_start,
                    offset,
                    actual_frame_buffer_bytes,
                )?;
            } else {
                ensure!(
                    unit.actual_data_bytes == FRAME_LEN_U64,
                    "v8 multi-ticket packed progress ring update requires one frame ({FRAME_LEN_U64}), got {}",
                    unit.actual_data_bytes
                );
                for inner in 0..(unit.ticket_count - 1) {
                    let cell = cells
                        .next()
                        .context("v8 progress ring batch placement exceeds ring capacity")?;
                    self.update_placed_cell(cell, unit.ticket_start + inner, offset, 0)?;
                }
                let last_cell = cells
                    .next()
                    .context("v8 progress ring batch placement exceeds ring capacity")?;
                self.update_placed_cell(
                    last_cell,
                    unit.ticket_start + unit.ticket_count - 1,
                    offset,
                    WAL_V8_FRAME_LEN,
                )?;
            }
            offset = offset
                .checked_add(unit.actual_data_bytes)
                .context("v8 batch placement progress ring offset overflows")?;
        }
        Ok(())
    }

    fn publish_digest(
        &self,
        digest: WalV8DigestReady,
        #[cfg(feature = "bench")] capture_trace_timestamps: bool,
    ) -> Result<bool> {
        let cell = self.cell(digest.segment_ticket)?;
        loop {
            ensure!(
                !self.poisoned.load(Ordering::Acquire),
                "v8 Parallel coordinator is poisoned"
            );
            let w1 = cell.state_seq.load(Ordering::Acquire);
            if w1 & SEQ_ODD_BIT != 0 {
                std::hint::spin_loop();
                continue;
            }
            let st = w1 & STATE_MASK;
            let cell_ticket = cell.ticket.load(Ordering::Relaxed);
            let cell_len = cell.logical_batch_bytes.load(Ordering::Relaxed);
            if st & CELL_DIGEST_READY != 0 {
                let existing = cell.load_digest();
                fence(Ordering::Acquire);
                if cell.state_seq.load(Ordering::Relaxed) & SEQ_MASK != w1 & SEQ_MASK {
                    std::hint::spin_loop();
                    continue;
                }
                ensure!(
                    digest.segment_incarnation == self.segment_incarnation
                        && st & CELL_OCCUPIED != 0
                        && cell_ticket == digest.segment_ticket,
                    "v8 progress ring digest names a stale or foreign ticket"
                );
                ensure!(
                    cell_len == digest.logical_batch_bytes,
                    "v8 progress ring digest length differs from its admitted ticket"
                );
                ensure!(
                    existing == digest.batch_digest,
                    "conflicting v8 progress ring digest"
                );
                return Ok(false);
            }
            fence(Ordering::Acquire);
            if cell.state_seq.load(Ordering::Relaxed) & SEQ_MASK != w1 & SEQ_MASK {
                std::hint::spin_loop();
                continue;
            }
            ensure!(
                digest.segment_incarnation == self.segment_incarnation
                    && st & CELL_OCCUPIED != 0
                    && cell_ticket == digest.segment_ticket,
                "v8 progress ring digest names a stale or foreign ticket"
            );
            ensure!(
                cell_len == digest.logical_batch_bytes,
                "v8 progress ring digest length differs from its admitted ticket"
            );
            if st & CELL_PRODUCER_WRITING != 0 {
                std::hint::spin_loop();
                continue;
            }
            if cell
                .state_seq
                .compare_exchange_weak(
                    w1,
                    w1 | CELL_PRODUCER_WRITING,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                )
                .is_err()
            {
                std::hint::spin_loop();
                continue;
            }
            cell.store_digest(&digest.batch_digest);
            #[cfg(feature = "bench")]
            if capture_trace_timestamps
                && st & CELL_FRAMES_READY != 0
                && cell.producer_inputs_ready_ns.load(Ordering::Relaxed) == 0
            {
                cell.producer_inputs_ready_ns
                    .store(self.encode_now_ns(), Ordering::Relaxed);
            }
            let _ = cell
                .state_seq
                .try_update(Ordering::Release, Ordering::Relaxed, |cur| {
                    Some((cur & !CELL_PRODUCER_WRITING) | CELL_DIGEST_READY)
                })
                .expect("try_update closure always returns Some");
            return Ok(true);
        }
    }

    fn publish_digest_and_frames_ready(
        &self,
        digest: WalV8DigestReady,
        #[cfg(feature = "bench")] capture_trace_timestamps: bool,
    ) -> Result<bool> {
        let cell = self.cell(digest.segment_ticket)?;
        loop {
            ensure!(
                !self.poisoned.load(Ordering::Acquire),
                "v8 Parallel coordinator is poisoned"
            );
            let w1 = cell.state_seq.load(Ordering::Acquire);
            if w1 & SEQ_ODD_BIT != 0 {
                std::hint::spin_loop();
                continue;
            }
            let st = w1 & STATE_MASK;
            let cell_ticket = cell.ticket.load(Ordering::Relaxed);
            let cell_len = cell.logical_batch_bytes.load(Ordering::Relaxed);
            if st & CELL_DIGEST_READY != 0 {
                let existing = cell.load_digest();
                fence(Ordering::Acquire);
                if cell.state_seq.load(Ordering::Relaxed) & SEQ_MASK != w1 & SEQ_MASK {
                    std::hint::spin_loop();
                    continue;
                }
                ensure!(
                    digest.segment_incarnation == self.segment_incarnation
                        && st & CELL_OCCUPIED != 0
                        && cell_ticket == digest.segment_ticket,
                    "v8 progress ring digest and frame-ready event names a stale or foreign ticket"
                );
                ensure!(
                    cell_len == digest.logical_batch_bytes,
                    "v8 progress ring digest length differs from its admitted ticket"
                );
                ensure!(
                    existing == digest.batch_digest,
                    "conflicting v8 progress ring digest"
                );
                if st & CELL_FRAMES_READY != 0 {
                    return Ok(false);
                }
                #[cfg(feature = "bench")]
                if capture_trace_timestamps {
                    if st & CELL_PRODUCER_WRITING != 0 {
                        std::hint::spin_loop();
                        continue;
                    }
                    if cell
                        .state_seq
                        .compare_exchange_weak(
                            w1,
                            w1 | CELL_PRODUCER_WRITING,
                            Ordering::Acquire,
                            Ordering::Relaxed,
                        )
                        .is_err()
                    {
                        std::hint::spin_loop();
                        continue;
                    }
                    if cell.producer_inputs_ready_ns.load(Ordering::Relaxed) == 0 {
                        cell.producer_inputs_ready_ns
                            .store(self.encode_now_ns(), Ordering::Relaxed);
                    }
                    let prev = cell
                        .state_seq
                        .try_update(Ordering::Release, Ordering::Relaxed, |cur| {
                            Some((cur & !CELL_PRODUCER_WRITING) | CELL_FRAMES_READY)
                        })
                        .expect("try_update closure always returns Some");
                    return Ok(prev & CELL_FRAMES_READY == 0);
                }
                if cell
                    .state_seq
                    .compare_exchange_weak(
                        w1,
                        w1 | CELL_FRAMES_READY,
                        Ordering::Release,
                        Ordering::Relaxed,
                    )
                    .is_ok()
                {
                    return Ok(true);
                }
                std::hint::spin_loop();
                continue;
            }
            fence(Ordering::Acquire);
            if cell.state_seq.load(Ordering::Relaxed) & SEQ_MASK != w1 & SEQ_MASK {
                std::hint::spin_loop();
                continue;
            }
            ensure!(
                digest.segment_incarnation == self.segment_incarnation
                    && st & CELL_OCCUPIED != 0
                    && cell_ticket == digest.segment_ticket,
                "v8 progress ring digest and frame-ready event names a stale or foreign ticket"
            );
            ensure!(
                cell_len == digest.logical_batch_bytes,
                "v8 progress ring digest length differs from its admitted ticket"
            );
            if st & CELL_PRODUCER_WRITING != 0 {
                std::hint::spin_loop();
                continue;
            }
            if cell
                .state_seq
                .compare_exchange_weak(
                    w1,
                    w1 | CELL_PRODUCER_WRITING,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                )
                .is_err()
            {
                std::hint::spin_loop();
                continue;
            }
            cell.store_digest(&digest.batch_digest);
            #[cfg(feature = "bench")]
            if capture_trace_timestamps
                && cell.producer_inputs_ready_ns.load(Ordering::Relaxed) == 0
            {
                cell.producer_inputs_ready_ns
                    .store(self.encode_now_ns(), Ordering::Relaxed);
            }
            let prev = cell
                .state_seq
                .try_update(Ordering::Release, Ordering::Relaxed, |cur| {
                    Some((cur & !CELL_PRODUCER_WRITING) | CELL_DIGEST_READY | CELL_FRAMES_READY)
                })
                .expect("try_update closure always returns Some");
            return Ok(prev & CELL_FRAMES_READY == 0);
        }
    }

    fn mark_frames_ready(
        &self,
        segment_incarnation: [u8; 16],
        ticket: u64,
        #[cfg(feature = "bench")] capture_trace_timestamps: bool,
    ) -> Result<bool> {
        let cell = self.cell(ticket)?;
        loop {
            ensure!(
                !self.poisoned.load(Ordering::Acquire),
                "v8 Parallel coordinator is poisoned"
            );
            let w1 = cell.state_seq.load(Ordering::Acquire);
            if w1 & SEQ_ODD_BIT != 0 {
                std::hint::spin_loop();
                continue;
            }
            let st = w1 & STATE_MASK;
            let cell_ticket = cell.ticket.load(Ordering::Relaxed);
            fence(Ordering::Acquire);
            if cell.state_seq.load(Ordering::Relaxed) & SEQ_MASK != w1 & SEQ_MASK {
                std::hint::spin_loop();
                continue;
            }
            ensure!(
                segment_incarnation == self.segment_incarnation
                    && st & CELL_OCCUPIED != 0
                    && cell_ticket == ticket,
                "v8 progress ring frame-ready event names a stale or foreign ticket"
            );
            if st & CELL_FRAMES_READY != 0 {
                return Ok(false);
            }
            #[cfg(feature = "bench")]
            if capture_trace_timestamps {
                if st & CELL_PRODUCER_WRITING != 0 {
                    std::hint::spin_loop();
                    continue;
                }
                if st & CELL_DIGEST_READY != 0 {
                    if cell
                        .state_seq
                        .compare_exchange_weak(
                            w1,
                            w1 | CELL_PRODUCER_WRITING,
                            Ordering::Acquire,
                            Ordering::Relaxed,
                        )
                        .is_err()
                    {
                        std::hint::spin_loop();
                        continue;
                    }
                    if cell.producer_inputs_ready_ns.load(Ordering::Relaxed) == 0 {
                        cell.producer_inputs_ready_ns
                            .store(self.encode_now_ns(), Ordering::Relaxed);
                    }
                    let prev = cell
                        .state_seq
                        .try_update(Ordering::Release, Ordering::Relaxed, |cur| {
                            Some((cur & !CELL_PRODUCER_WRITING) | CELL_FRAMES_READY)
                        })
                        .expect("try_update closure always returns Some");
                    return Ok(prev & CELL_FRAMES_READY == 0);
                }
            }
            if cell
                .state_seq
                .compare_exchange_weak(
                    w1,
                    w1 | CELL_FRAMES_READY,
                    Ordering::Release,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                return Ok(true);
            }
            std::hint::spin_loop();
        }
    }

    fn validate_data_completion(&self, segment_incarnation: [u8; 16], ticket: u64) -> Result<()> {
        let cell = self.cell(ticket)?;
        loop {
            let w1 = cell.state_seq.load(Ordering::Acquire);
            if w1 & SEQ_ODD_BIT != 0 {
                std::hint::spin_loop();
                continue;
            }
            let st = w1 & STATE_MASK;
            let cell_ticket = cell.ticket.load(Ordering::Relaxed);
            fence(Ordering::Acquire);
            if cell.state_seq.load(Ordering::Relaxed) & SEQ_MASK != w1 & SEQ_MASK {
                std::hint::spin_loop();
                continue;
            }
            ensure!(
                segment_incarnation == self.segment_incarnation
                    && st & CELL_OCCUPIED != 0
                    && cell_ticket == ticket
                    && st & CELL_FRAMES_READY != 0,
                "v8 DATA completion names a stale or frame-unready ticket"
            );
            return Ok(());
        }
    }

    fn read(&self, segment_incarnation: [u8; 16], ticket: u64) -> Result<TicketProgressPayload> {
        let cell = self.cell(ticket)?;
        loop {
            let w1 = cell.state_seq.load(Ordering::Acquire);
            if w1 & SEQ_ODD_BIT != 0 {
                std::hint::spin_loop();
                continue;
            }
            let st = w1 & STATE_MASK;
            let payload = self.reconstruct_payload(cell, st);
            fence(Ordering::Acquire);
            if cell.state_seq.load(Ordering::Relaxed) & SEQ_MASK != w1 & SEQ_MASK {
                std::hint::spin_loop();
                continue;
            }
            ensure!(
                segment_incarnation == self.segment_incarnation
                    && payload.identity
                        == Some(TicketCellIdentity {
                            segment_incarnation,
                            ticket,
                        }),
                "v8 progress ring read names a stale or foreign ticket"
            );
            return Ok(payload);
        }
    }

    fn retire_prefix(&self, ticket_start: u64, ticket_end: u64) -> Result<()> {
        let ticket_count = ticket_end
            .checked_sub(ticket_start)
            .context("v8 progress ring retirement range moves backwards")?;
        ensure!(
            ticket_count > 0,
            "v8 progress ring retirement range is empty"
        );
        let ticket_count = usize::try_from(ticket_count)
            .context("v8 progress ring retirement range exceeds usize")?;
        ensure!(
            ticket_count <= self.cells.len(),
            "v8 progress ring retirement exceeds its capacity"
        );

        let capacity = u64::try_from(self.cells.len())?;
        let start = usize::try_from(ticket_start % capacity)?;
        let (before, after) = self.cells.split_at(start);
        let cells = || after.iter().chain(before).take(ticket_count);

        // Pass 1: validate the entire durable prefix before mutating any cell.
        // Once a cell has OCCUPIED | FRAMES_READY | DIGEST_READY (and not
        // PRODUCER_WRITING or odd seq), producers never write to it again, so a
        // failed validation leaves the entire prefix untouched with zero copy.
        let required = CELL_OCCUPIED | CELL_FRAMES_READY | CELL_DIGEST_READY;
        for (ticket, cell) in (ticket_start..ticket_end).zip(cells()) {
            let w = cell.state_seq.load(Ordering::Acquire);
            let st = w & STATE_MASK;
            let cell_ticket = cell.ticket.load(Ordering::Relaxed);
            ensure!(
                w & SEQ_ODD_BIT == 0
                    && st & required == required
                    && st & CELL_PRODUCER_WRITING == 0
                    && cell_ticket == ticket,
                "v8 progress ring durable prefix contains an incomplete ticket"
            );
        }

        // Pass 2: clear every validated cell under its sequence lock.
        for cell in cells() {
            let entering = cell.state_seq.fetch_add(SEQ_STEP, Ordering::AcqRel);
            debug_assert_eq!(
                entering & SEQ_ODD_BIT,
                0,
                "v8 progress ring cell sequence must be even"
            );
            cell.ticket.store(0, Ordering::Relaxed);
            cell.logical_batch_bytes.store(0, Ordering::Relaxed);
            cell.first_data_offset.store(0, Ordering::Relaxed);
            cell.frame_buffer_bytes.store(0, Ordering::Relaxed);
            cell.reserved_bytes.store(0, Ordering::Relaxed);
            cell.commit_ts.store(0, Ordering::Relaxed);
            cell.recorded_at_secs.store(0, Ordering::Relaxed);
            cell.recorded_at_nanos.store(0, Ordering::Relaxed);
            #[cfg(feature = "bench")]
            cell.producer_inputs_ready_ns.store(0, Ordering::Relaxed);
            cell.state_seq.store(
                (entering & SEQ_MASK).wrapping_add(SEQ_STEP.wrapping_mul(2)),
                Ordering::Release,
            );
        }
        Ok(())
    }

    fn try_read_frames_ready(&self, ticket: u64) -> Result<Option<bool>> {
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "v8 Parallel coordinator is poisoned"
        );
        let cell = self.cell(ticket)?;
        loop {
            let w1 = cell.state_seq.load(Ordering::Acquire);
            if w1 & SEQ_ODD_BIT != 0 {
                std::hint::spin_loop();
                continue;
            }
            let st = w1 & STATE_MASK;
            let cell_ticket = cell.ticket.load(Ordering::Relaxed);
            fence(Ordering::Acquire);
            if cell.state_seq.load(Ordering::Relaxed) & SEQ_MASK != w1 & SEQ_MASK {
                std::hint::spin_loop();
                continue;
            }
            if st & CELL_OCCUPIED == 0 {
                return Ok(None);
            }
            if cell_ticket < ticket {
                return Ok(None);
            }
            ensure!(
                cell_ticket == ticket,
                "v8 progress ring slot holds a future ticket"
            );
            return Ok(Some(st & CELL_FRAMES_READY != 0));
        }
    }

    fn try_read_digest(&self, ticket: u64) -> Result<Option<Option<WalV8DigestReady>>> {
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "v8 Parallel coordinator is poisoned"
        );
        let cell = self.cell(ticket)?;
        loop {
            let w1 = cell.state_seq.load(Ordering::Acquire);
            if w1 & SEQ_ODD_BIT != 0 {
                std::hint::spin_loop();
                continue;
            }
            let st = w1 & STATE_MASK;
            let cell_ticket = cell.ticket.load(Ordering::Relaxed);
            let logical_batch_bytes = cell.logical_batch_bytes.load(Ordering::Relaxed);
            let digest = if st & CELL_DIGEST_READY != 0 {
                Some(cell.load_digest())
            } else {
                None
            };
            fence(Ordering::Acquire);
            if cell.state_seq.load(Ordering::Relaxed) & SEQ_MASK != w1 & SEQ_MASK {
                std::hint::spin_loop();
                continue;
            }
            if st & CELL_OCCUPIED == 0 {
                return Ok(None);
            }
            if cell_ticket < ticket {
                return Ok(None);
            }
            ensure!(
                cell_ticket == ticket,
                "v8 progress ring slot holds a future ticket"
            );
            return Ok(Some(digest.map(|batch_digest| WalV8DigestReady {
                segment_incarnation: self.segment_incarnation,
                segment_ticket: cell_ticket,
                logical_batch_bytes,
                batch_digest,
            })));
        }
    }

    fn try_read_admitted(&self, ticket: u64) -> Result<Option<TicketProgressPayload>> {
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "v8 Parallel coordinator is poisoned"
        );
        let cell = self.cell(ticket)?;
        loop {
            let w1 = cell.state_seq.load(Ordering::Acquire);
            if w1 & SEQ_ODD_BIT != 0 {
                std::hint::spin_loop();
                continue;
            }
            let st = w1 & STATE_MASK;
            let payload = self.reconstruct_payload(cell, st);
            fence(Ordering::Acquire);
            if cell.state_seq.load(Ordering::Relaxed) & SEQ_MASK != w1 & SEQ_MASK {
                std::hint::spin_loop();
                continue;
            }
            let Some(identity) = payload.identity else {
                return Ok(None);
            };
            ensure!(
                identity.segment_incarnation == self.segment_incarnation,
                "v8 progress ring slot belongs to another segment incarnation"
            );
            if identity.ticket < ticket {
                return Ok(None);
            }
            ensure!(
                identity.ticket == ticket,
                "v8 progress ring slot holds a future ticket"
            );
            return Ok(Some(payload));
        }
    }

    #[cfg(test)]
    fn snapshot(&self, ticket: u64) -> Result<TicketProgressPayload> {
        self.read(self.segment_incarnation, ticket)
    }

    #[cfg(test)]
    fn snapshot_raw_for_test(&self, ticket: u64) -> Result<TicketProgressPayload> {
        let cell = self.cell(ticket)?;
        loop {
            let w1 = cell.state_seq.load(Ordering::Acquire);
            if w1 & SEQ_ODD_BIT != 0 {
                std::hint::spin_loop();
                continue;
            }
            let st = w1 & STATE_MASK;
            let payload = self.reconstruct_payload(cell, st);
            fence(Ordering::Acquire);
            if cell.state_seq.load(Ordering::Relaxed) & SEQ_MASK == w1 & SEQ_MASK {
                return Ok(payload);
            }
        }
    }

    #[cfg(test)]
    fn set_frames_ready_for_test(&self, ticket: u64, ready: bool) -> Result<()> {
        let cell = self.cell(ticket)?;
        let _ = cell.state_seq.fetch_add(SEQ_STEP, Ordering::AcqRel);
        let _ = cell
            .state_seq
            .try_update(Ordering::Release, Ordering::Relaxed, |w| {
                Some(if ready {
                    w | CELL_FRAMES_READY
                } else {
                    w & !CELL_FRAMES_READY
                })
            })
            .expect("try_update closure always returns Some");
        cell.state_seq.fetch_add(SEQ_STEP, Ordering::Release);
        Ok(())
    }

    #[cfg(test)]
    fn set_identity_for_test(&self, ticket: u64) -> Result<()> {
        let cell = self.cell(ticket)?;
        let _ = cell.state_seq.fetch_add(SEQ_STEP, Ordering::AcqRel);
        cell.ticket.store(ticket, Ordering::Relaxed);
        cell.state_seq.fetch_or(CELL_OCCUPIED, Ordering::Release);
        cell.state_seq.fetch_add(SEQ_STEP, Ordering::Release);
        Ok(())
    }

    #[cfg(test)]
    fn set_first_data_offset_for_test(&self, ticket: u64, offset: u64) -> Result<()> {
        let cell = self.cell(ticket)?;
        let _ = cell.state_seq.fetch_add(SEQ_STEP, Ordering::AcqRel);
        if cell.state_seq.load(Ordering::Relaxed) & CELL_OCCUPIED != 0 {
            cell.first_data_offset.store(offset, Ordering::Release);
        }
        cell.state_seq.fetch_add(SEQ_STEP, Ordering::Release);
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct WalV8ReadyCursor {
    ticket_end: u64,
    #[cfg(feature = "bench")]
    data_bytes: u64,
}

/// Consistent snapshot of the three ticket cursors and physical allocator tail.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[allow(dead_code)]
pub(crate) struct WalV8AllocatorCursors {
    pub(crate) durable_ticket_end: u64,
    pub(crate) placed_ticket_end: u64,
    pub(crate) admitted_ticket_end: u64,
    pub(crate) next_data_offset: u64,
    pub(crate) unplaced_data_bytes: u64,
}

/// Minimal shared allocator state for atomic three-cursor snapshots
/// (`durable_ticket_end <= placed_ticket_end <= next_ticket`) and unified
/// physical offset allocation shared by DATA and FRONTIER (RFC 034 U4.2 / RFC 040 M3a).
struct FrontierAllocatorState {
    /// Logical admission cursor (`admitted_ticket_end`).
    next_ticket: u64,
    /// Exclusive end of tickets assigned physical DATA offsets (`placed_ticket_end`).
    placed_ticket_end: u64,
    /// Worst-case DATA bytes reserved for tickets in `[placed_ticket_end .. next_ticket)`.
    /// Always `0` when `placed_ticket_end == next_ticket`.
    unplaced_data_bytes: u64,
    /// Per-ticket worst-case DATA reservations in exact ticket order for
    /// `[placed_ticket_end .. next_ticket)`.
    unplaced_ticket_data_bytes: VecDeque<u64>,
    next_data_offset: u64,
    durable_ticket_end: u64,
    reserved_ticket_end: u64,
    reserved_frontier_floor: u64,
    pending_frontiers: VecDeque<WalV8FrontierReservation>,
    max_pending_frontiers: usize,
    last_frontier_end: u64,
    /// Tickets whose DATA was allocated before the previous FRONTIER marker.
    /// The next marker must cover this whole physical window so its durable
    /// byte boundary cannot split a later DATA ticket.
    last_frontier_ticket_end: u64,
    poisoned: bool,
}

impl FrontierAllocatorState {
    fn debug_assert_invariants(&self) {
        debug_assert!(self.durable_ticket_end <= self.reserved_ticket_end);
        debug_assert!(self.reserved_ticket_end <= self.placed_ticket_end);
        debug_assert!(self.placed_ticket_end <= self.next_ticket);
        debug_assert!(
            u64::try_from(self.unplaced_ticket_data_bytes.len())
                .is_ok_and(|len| len == self.next_ticket - self.placed_ticket_end)
        );
        debug_assert_eq!(
            self.unplaced_ticket_data_bytes.iter().copied().sum::<u64>(),
            self.unplaced_data_bytes
        );
        debug_assert!(self.placed_ticket_end != self.next_ticket || self.unplaced_data_bytes == 0);
    }

    fn check_admission_capacity(
        &self,
        next_ticket: u64,
        additional_data_bytes: u64,
        max_file_size: u64,
    ) -> Result<bool> {
        let reserved_frontier_bytes = next_ticket
            .checked_sub(self.durable_ticket_end)
            .and_then(|tickets| {
                tickets.checked_sub(u64::try_from(self.pending_frontiers.len()).ok()?)
            })
            .and_then(|tickets| tickets.checked_mul(FRAME_LEN_U64))
            .context("v8 Parallel FRONTIER reservation overflows")?;
        Ok(self
            .next_data_offset
            .checked_add(self.unplaced_data_bytes)
            .and_then(|bytes| bytes.checked_add(additional_data_bytes))
            .and_then(|end| end.checked_add(reserved_frontier_bytes))
            .is_some_and(|end| end <= max_file_size))
    }

    fn peek_next_unplaced_reservation(&self) -> Option<u64> {
        self.unplaced_ticket_data_bytes.front().copied()
    }

    fn admit_deferred_ticket(
        &mut self,
        worst_case_data_bytes: u64,
        max_file_size: u64,
    ) -> Result<(u64, u64)> {
        ensure!(!self.poisoned, "v8 Parallel coordinator is poisoned");
        ensure!(
            worst_case_data_bytes > 0 && worst_case_data_bytes.is_multiple_of(FRAME_LEN_U64),
            "v8 deferred DATA reservation must be a positive multiple of frame length"
        );
        let ticket = self.next_ticket;
        let next_ticket = ticket
            .checked_add(1)
            .context("v8 Parallel ticket cursor overflows")?;
        if !self.check_admission_capacity(next_ticket, worst_case_data_bytes, max_file_size)? {
            let fresh_end = u64::try_from(WAL_V8_HEADER_LEN)
                .ok()
                .and_then(|header| header.checked_add(FRAME_LEN_U64))
                .and_then(|data_start| data_start.checked_add(worst_case_data_bytes))
                .and_then(|data_end| data_end.checked_add(FRAME_LEN_U64));
            let error = if fresh_end.is_some_and(|end| end <= max_file_size) {
                WalV8LeaderCapacityError::RotationRequired
            } else {
                WalV8LeaderCapacityError::BatchTooLarge
            };
            return Err(anyhow::Error::new(error));
        }
        let next_unplaced = self
            .unplaced_data_bytes
            .checked_add(worst_case_data_bytes)
            .context("v8 unplaced DATA reservation overflows")?;
        self.unplaced_ticket_data_bytes
            .try_reserve(1)
            .context("reserve v8 per-ticket unplaced DATA reservation")?;
        self.unplaced_ticket_data_bytes
            .push_back(worst_case_data_bytes);
        self.next_ticket = next_ticket;
        self.unplaced_data_bytes = next_unplaced;
        self.debug_assert_invariants();
        Ok((ticket, next_ticket))
    }

    fn place_tickets(
        &mut self,
        ticket_start: u64,
        ticket_count: u64,
        actual_data_bytes: u64,
        max_file_size: u64,
        register: impl FnOnce(u64, u64) -> Result<()>,
    ) -> Result<(u64, u64)> {
        self.try_place_tickets(
            ticket_start,
            ticket_count,
            actual_data_bytes,
            max_file_size,
            |start, end| {
                register(start, end)?;
                Ok(true)
            },
        )?
        .ok_or_else(|| anyhow::anyhow!("v8 blocking placement unexpectedly returned busy"))
    }

    fn try_place_tickets(
        &mut self,
        ticket_start: u64,
        ticket_count: u64,
        actual_data_bytes: u64,
        max_file_size: u64,
        register: impl FnOnce(u64, u64) -> Result<bool>,
    ) -> Result<Option<(u64, u64)>> {
        ensure!(!self.poisoned, "v8 Parallel coordinator is poisoned");
        ensure!(
            ticket_count > 0,
            "v8 physical placement requires at least one ticket"
        );
        ensure!(
            ticket_start == self.placed_ticket_end,
            "v8 physical placement must start at placed_ticket_end"
        );
        let ticket_end = ticket_start
            .checked_add(ticket_count)
            .context("v8 placed ticket cursor overflows")?;
        ensure!(
            ticket_end <= self.next_ticket,
            "v8 physical placement exceeds admitted_ticket_end"
        );
        ensure!(
            actual_data_bytes > 0 && actual_data_bytes.is_multiple_of(FRAME_LEN_U64),
            "v8 physical DATA allocation must be a positive multiple of frame length"
        );
        let count = usize::try_from(ticket_count).context("v8 placement ticket count overflows")?;
        ensure!(
            count <= self.unplaced_ticket_data_bytes.len(),
            "v8 physical placement exceeds tracked unplaced ticket reservations"
        );
        let mut reserved_data_bytes = 0_u64;
        for &bytes in self.unplaced_ticket_data_bytes.iter().take(count) {
            reserved_data_bytes = reserved_data_bytes
                .checked_add(bytes)
                .context("v8 unplaced DATA reservation sum overflows")?;
        }
        ensure!(
            actual_data_bytes <= reserved_data_bytes
                && reserved_data_bytes <= self.unplaced_data_bytes,
            "v8 physical placement exceeds reserved unplaced DATA bytes"
        );
        let remaining_unplaced = self
            .unplaced_data_bytes
            .checked_sub(reserved_data_bytes)
            .context("v8 unplaced DATA reservation underflows")?;
        ensure!(
            ticket_end != self.next_ticket || remaining_unplaced == 0,
            "v8 unplaced DATA reservation accounting mismatch"
        );
        let first_data_offset = self.next_data_offset;
        let data_end = first_data_offset
            .checked_add(actual_data_bytes)
            .context("v8 Parallel DATA allocation end overflows")?;
        ensure!(
            data_end <= max_file_size,
            "v8 physical DATA allocation exceeds the configured segment limit"
        );
        if !register(first_data_offset, data_end)? {
            return Ok(None);
        }
        self.unplaced_ticket_data_bytes.drain(..count);
        self.next_data_offset = data_end;
        self.placed_ticket_end = ticket_end;
        self.unplaced_data_bytes = remaining_unplaced;
        self.debug_assert_invariants();
        Ok(Some((first_data_offset, data_end)))
    }

    fn reserve_frontier_frame(
        &mut self,
        ticket_end: u64,
        prefix_digest: WalV8Digest,
        max_file_size: u64,
    ) -> Result<WalV8FrontierReservation> {
        ensure!(
            ticket_end > self.reserved_ticket_end
                && ticket_end >= self.reserved_frontier_floor
                && ticket_end <= self.placed_ticket_end,
            "v8 FRONTIER ticket_end is outside placed bounds"
        );
        let frame_offset = self.next_data_offset;
        let frontier_end = frame_offset
            .checked_add(FRAME_LEN_U64)
            .context("v8 FRONTIER allocation end overflows")?;
        ensure!(
            frontier_end <= max_file_size,
            "v8 FRONTIER exceeds the configured segment limit"
        );
        let reservation = WalV8FrontierReservation {
            ticket_end,
            frame_offset,
            preceding_ticket_end: self.placed_ticket_end,
            prefix_digest,
        };
        self.next_data_offset = frontier_end;
        self.reserved_ticket_end = ticket_end;
        self.reserved_frontier_floor = self
            .reserved_frontier_floor
            .max(reservation.preceding_ticket_end);
        self.pending_frontiers.push_back(reservation);
        self.debug_assert_invariants();
        Ok(reservation)
    }
}

#[cfg(feature = "bench")]
#[derive(Debug, Default)]
pub(super) struct SegmentDurabilityCycleTrace {
    pub(super) ticket_t0_observed_at: std::collections::BTreeMap<u64, Instant>,
    pub(super) prev_t7_at: Option<Instant>,
    pub(super) first_ready_at: Option<(u64, Instant)>,
}

struct ResourceCreditWaiter {
    bytes: u64,
    // Blocking callers sleep on changed and share the same FIFO sequence.
    waker: Option<Waker>,
}

struct CreditGrant {
    #[cfg(feature = "bench")]
    granted_at: Instant,
    bytes: u64,
}

struct SharedProtocolState {
    durable_ticket_end: u64,
    durable_prefix_digest: WalV8Digest,
    next_ticket: u64,
    last_commit_ts: u64,
    last_recorded_at: Option<RecordedAt>,
    change_generation: u64,
    changed_waiters: usize,
    durability_generation: u64,
    durability_driver_active: bool,
    durability_driver_waiters: u64,
    follower_waiters: FollowerRegistry,
    async_waiters: BTreeMap<(u64, u64), Waker>,
    next_async_waiter_id: u64,
    segment_driver_wakes: Option<Vec<Waker>>,
    closed: bool,
    poisoned: bool,
    #[cfg(feature = "bench")]
    durability_notification_generation: u64,
    #[cfg(feature = "bench")]
    durable_publish_sample_timestamps: BTreeMap<u64, Instant>,
    #[cfg(test)]
    frontier_coalesce_waiters: usize,
    #[cfg(test)]
    durability_waiters: usize,
    #[cfg(test)]
    durable_followers: usize,
    #[cfg(test)]
    follower_wait_returns_for_test: u64,
    #[cfg(test)]
    publish_notify_all_count: u64,
    #[cfg(test)]
    publish_notify_skipped_count: u64,
    #[cfg(test)]
    driver_drop_notify_all_count: u64,
    #[cfg(test)]
    driver_drop_notify_one_count: u64,
}

impl SharedProtocolState {
    fn inflight_tickets(&self) -> usize {
        debug_assert!(
            self.next_ticket >= self.durable_ticket_end,
            "next_ticket ({}) must be >= durable_ticket_end ({})",
            self.next_ticket,
            self.durable_ticket_end,
        );
        usize::try_from(self.next_ticket - self.durable_ticket_end)
            .expect("inflight ticket count must fit in usize")
    }
}

struct ResourceAccounting {
    reserved_bytes: u64,
    reserved_preparation_bytes: u64,
    outstanding_batch_tickets: usize,
}

struct LegacyDriverState {
    tickets: VecDeque<TicketState>,
    folded_ticket_end: u64,
    folded_prefix_digest: WalV8Digest,
    /// Exclusive end of the prefix whose frames, DATA and ordered digest
    /// were validated by the driver. Only Coordinator-owned state moves it.
    ready_cursor: Option<WalV8ReadyCursor>,
    /// Cursor mode lends this buffer to the elected driver until handoff.
    completion_batch: Option<Vec<WalV8CompletedGroupEvent>>,
    /// Read-only mirror of `FrontierAllocatorState::last_frontier_ticket_end`,
    /// updated under `state.lock()` during `finish_durable_publish_locked()` so
    /// non-blocking Coordinator-mode `try_frontier_ready_snapshot()` never blocks
    /// on `allocator.lock()`.
    last_frontier_ticket_end: u64,
    #[cfg(feature = "bench")]
    progress_diagnostics: WalV8ProgressDiagnostics,
    #[cfg(feature = "bench")]
    cycle_trace_state: Option<SegmentDurabilityCycleTrace>,
    #[cfg(feature = "bench")]
    last_scanned_ready_ticket_end: u64,
    #[cfg(feature = "bench")]
    ordered_link_hash_cpu_ns: u64,
    #[cfg(feature = "bench")]
    completion_timeline_frontier_ready_end: u64,
    #[cfg(feature = "bench")]
    completion_timeline_samples: BTreeMap<u64, PendingCompletionTimeline>,
}

struct CoordinatorState {
    protocol: SharedProtocolState,
    resources: ResourceAccounting,
    legacy: LegacyDriverState,
}

thread_local! {
    static CACHED_FOLLOWER_CONDVAR: std::cell::Cell<Option<Arc<Condvar>>> =
        const { std::cell::Cell::new(None) };
}

struct FollowerWaiterLease(Option<Arc<Condvar>>);

impl FollowerWaiterLease {
    fn acquire(on_allocate: impl FnOnce()) -> Self {
        let condvar = CACHED_FOLLOWER_CONDVAR
            .try_with(std::cell::Cell::take)
            .ok()
            .flatten()
            .unwrap_or_else(|| {
                on_allocate();
                Arc::new(Condvar::new())
            });
        Self(Some(condvar))
    }

    fn condvar(&self) -> &Arc<Condvar> {
        self.0.as_ref().expect("live follower waiter lease")
    }
}

impl Drop for FollowerWaiterLease {
    fn drop(&mut self) {
        if let Some(condvar) = self.0.take() {
            // A registration that still owns a reference must never be reused.
            if Arc::strong_count(&condvar) == 1 {
                let _ = CACHED_FOLLOWER_CONDVAR.try_with(|slot| slot.set(Some(condvar)));
            }
        }
    }
}

// Keep registrations sorted by (ticket_end, waiter identity) so a handoff
// can traverse uncovered waiters once, even after the inline capacity spills.
type FollowerRegistry = SmallVec<[((u64, usize), DurabilityFollowerWaiter); 16]>;

struct DurabilityFollowerWaiter {
    condvar: Arc<Condvar>,
    #[cfg(feature = "bench")]
    notification: Option<DurabilityFollowerNotification>,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DurabilityFollowerNotification {
    generation: u64,
    notified_at: Option<Instant>,
    notified_waiters: u64,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy)]
struct DurabilityFollowerNotificationBatch {
    generation: u64,
}

#[cfg(feature = "bench")]
struct WalV8FollowerWaitSample {
    sample_id: Option<u64>,
    requested_ticket_end: u64,
    durable_ticket_end_on_resume: u64,
    coordinator_lock_wait_ns: u64,
    coordinator_lock_wait_cpu_ns: u64,
    wait_started: Option<Instant>,
    wait_cpu_started: Option<u64>,
    condvar_wait_count: u64,
    notify_to_resume_ns: Option<u64>,
    followers_woken_by_last_notify: u64,
}

#[cfg(feature = "bench")]
fn make_follower_wait_observation(
    sample: WalV8FollowerWaitSample,
) -> Option<crate::mem_table::WalV8FollowerWaitObservation> {
    let sample_id = sample.sample_id?;
    let wait_started = sample.wait_started?;
    let wait_cpu_started = sample.wait_cpu_started?;

    Some(crate::mem_table::WalV8FollowerWaitObservation {
        sample_id,
        requested_ticket_end: sample.requested_ticket_end,
        durable_ticket_end_on_resume: sample.durable_ticket_end_on_resume,
        coordinator_lock_wait_ns: sample.coordinator_lock_wait_ns,
        coordinator_lock_wait_cpu_ns: sample.coordinator_lock_wait_cpu_ns,
        total_wait_wall_ns: wait_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
        total_wait_cpu_ns: super::digest::thread_cpu_time_ns().saturating_sub(wait_cpu_started),
        condvar_wait_count: sample.condvar_wait_count,
        notify_to_resume_ns: sample.notify_to_resume_ns,
        followers_woken_by_last_notify: sample.followers_woken_by_last_notify,
    })
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct WalV8DurabilityPublishMetrics {
    pub(crate) coordinator_lock_wait_ns: u64,
    pub(crate) coordinator_lock_wait_cpu_ns: u64,
    pub(crate) coordinator_state_update_ns: u64,
    pub(crate) coordinator_wake_ns: u64,
    pub(crate) publish_wall_ns: u64,
    pub(crate) publish_cpu_ns: u64,
    pub(crate) notify_all_wall_ns: u64,
    pub(crate) followers_waiting: u64,
    #[cfg(feature = "bench")]
    pub(crate) durable_published_at: Option<Instant>,
}

struct TicketState {
    assignment: WalV8BatchAssignment,
    plan: WalV8AdmissionPlan,
    reserved_bytes: u64,
    frames_ready: bool,
    digest_ready: Option<WalV8DigestReady>,
    prefix_digest_after: Option<WalV8Digest>,
    data_complete: bool,
    #[cfg(feature = "bench")]
    data_write_started_at: Option<Instant>,
    #[cfg(feature = "bench")]
    data_completed_at: Option<Instant>,
    #[cfg(feature = "bench")]
    digest_hol_started_at: Option<Instant>,
    #[cfg(feature = "bench")]
    data_completion_hol_started_at: Option<Instant>,
}

#[derive(Default)]
struct WalV8DataGroupCompletionMetrics {
    changed: bool,
    #[cfg(feature = "bench")]
    ticket_lookup_wall_ns: Option<u64>,
    #[cfg(feature = "bench")]
    ticket_lookup_cpu_ns: Option<u64>,
    #[cfg(feature = "bench")]
    ticket_lookup_entries_scanned: Option<u64>,
    #[cfg(feature = "bench")]
    ticket_validation_wall_ns: Option<u64>,
    #[cfg(feature = "bench")]
    ticket_validation_cpu_ns: Option<u64>,
    #[cfg(feature = "bench")]
    mark_wall_ns: Option<u64>,
    #[cfg(feature = "bench")]
    mark_cpu_ns: Option<u64>,
    #[cfg(feature = "bench")]
    prefix_end_before: Option<u64>,
}

/// Validate and apply one worker completion while the caller holds the
/// Coordinator state lock. The complete range is checked before any ticket is
/// marked so FRONTIER formation cannot observe a partial worker group.
#[inline]
fn apply_data_group_completion_locked(
    inner: &CoordinatorInner,
    state: &mut CoordinatorState,
    tickets: &Range<u64>,
    #[cfg(feature = "bench")] timeline_sampled: bool,
    #[cfg(feature = "bench")] data_completed_at: Option<Instant>,
) -> Result<WalV8DataGroupCompletionMetrics> {
    ensure!(
        !state.protocol.poisoned,
        "v8 Parallel coordinator is poisoned"
    );
    let ticket_count = tickets
        .end
        .checked_sub(tickets.start)
        .context("v8 DATA completion group has an invalid ticket range")?;
    let ticket_count = usize::try_from(ticket_count)
        .context("v8 DATA completion group exceeds addressable tickets")?;
    ensure!(ticket_count > 0, "v8 DATA completion group is empty");

    #[cfg(feature = "bench")]
    let ticket_lookup_started_at = timeline_sampled.then(Instant::now);
    #[cfg(feature = "bench")]
    let ticket_lookup_started_cpu =
        timeline_sampled.then(crate::wal::v8::digest::thread_cpu_time_ns);
    let start_index = if state.legacy.ready_cursor.is_some() {
        tickets
            .start
            .checked_sub(state.protocol.durable_ticket_end)
            .and_then(|offset| {
                usize::try_from(offset)
                    .ok()
                    .filter(|&index| index < state.legacy.tickets.len())
            })
    } else {
        state
            .legacy
            .tickets
            .iter()
            .position(|entry| entry.assignment.segment_ticket == tickets.start)
    }
    .context("v8 DATA-completion group names an unknown ticket")?;
    let mut metrics = WalV8DataGroupCompletionMetrics::default();
    #[cfg(feature = "bench")]
    if timeline_sampled {
        metrics.ticket_lookup_wall_ns = Some(
            completion_timeline_duration_ns(ticket_lookup_started_at, Some(Instant::now()))
                .unwrap_or_default(),
        );
        metrics.ticket_lookup_cpu_ns = Some(
            crate::wal::v8::digest::thread_cpu_time_ns()
                .saturating_sub(ticket_lookup_started_cpu.unwrap_or_default()),
        );
        metrics.ticket_lookup_entries_scanned = Some(start_index.saturating_add(1) as u64);
    }

    #[cfg(feature = "bench")]
    let ticket_validation_started_at = timeline_sampled.then(Instant::now);
    #[cfg(feature = "bench")]
    let ticket_validation_started_cpu =
        timeline_sampled.then(crate::wal::v8::digest::thread_cpu_time_ns);
    let end_index = start_index
        .checked_add(ticket_count)
        .context("v8 DATA-completion group index overflows")?;
    ensure!(
        end_index <= state.legacy.tickets.len(),
        "v8 DATA-completion group extends past admitted tickets"
    );

    let mut all_complete = true;
    for (offset, entry) in state
        .legacy
        .tickets
        .iter()
        .skip(start_index)
        .take(ticket_count)
        .enumerate()
    {
        let expected_ticket = tickets
            .start
            .checked_add(u64::try_from(offset)?)
            .context("v8 DATA-completion ticket overflows")?;
        ensure!(
            entry.assignment.segment_ticket == expected_ticket
                && ticket_frames_ready(inner, entry)?,
            "v8 DATA-completion group does not match ready admitted tickets"
        );
        all_complete &= entry.data_complete;
    }
    ensure!(
        all_complete
            || !state
                .legacy
                .tickets
                .iter()
                .skip(start_index)
                .take(ticket_count)
                .any(|entry| entry.data_complete),
        "v8 DATA-completion group partially duplicates prior completion"
    );
    #[cfg(feature = "bench")]
    if timeline_sampled {
        metrics.ticket_validation_wall_ns = Some(
            completion_timeline_duration_ns(ticket_validation_started_at, Some(Instant::now()))
                .unwrap_or_default(),
        );
        metrics.ticket_validation_cpu_ns = Some(
            crate::wal::v8::digest::thread_cpu_time_ns()
                .saturating_sub(ticket_validation_started_cpu.unwrap_or_default()),
        );
    }

    if all_complete {
        return Ok(metrics);
    }

    #[cfg(feature = "bench")]
    if timeline_sampled {
        metrics.prefix_end_before = Some(data_complete_prefix_end(state));
    }
    #[cfg(feature = "bench")]
    let mark_started_at = timeline_sampled.then(Instant::now);
    #[cfg(feature = "bench")]
    let mark_started_cpu = timeline_sampled.then(crate::wal::v8::digest::thread_cpu_time_ns);
    for entry in state
        .legacy
        .tickets
        .iter_mut()
        .skip(start_index)
        .take(ticket_count)
    {
        entry.data_complete = true;
        #[cfg(feature = "bench")]
        {
            entry.data_completed_at = data_completed_at;
        }
    }
    metrics.changed = true;
    #[cfg(feature = "bench")]
    {
        if timeline_sampled {
            metrics.mark_wall_ns = Some(
                completion_timeline_duration_ns(mark_started_at, Some(Instant::now()))
                    .unwrap_or_default(),
            );
            metrics.mark_cpu_ns = Some(
                crate::wal::v8::digest::thread_cpu_time_ns()
                    .saturating_sub(mark_started_cpu.unwrap_or_default()),
            );
        }
    }

    Ok(metrics)
}

#[cfg(feature = "bench")]
struct PendingCompletionTimeline {
    group: crate::wal::parallel_worker::WalWorkerGroupCompletionTimeline,
    reaper_recv_to_data_complete_publish_ns: Option<u64>,
    data_complete_lock_wait_wall_ns: Option<u64>,
    data_complete_lock_wait_cpu_ns: Option<u64>,
    data_complete_lock_hold_wall_ns: Option<u64>,
    data_complete_lock_hold_cpu_ns: Option<u64>,
    data_complete_prefix_end_before: Option<u64>,
    data_complete_prefix_end_after: Option<u64>,
    hol_blocker_ticket: Option<u64>,
    hol_blocker_frames_ready: Option<bool>,
    hol_blocker_digest_folded: Option<bool>,
    hol_blocker_data_write_elapsed_ns: Option<u64>,
    prefix_ready_at: Option<Instant>,
}

/// Immutable view of one ticket in the admission window.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WalV8TicketProgress {
    pub(crate) assignment: WalV8BatchAssignment,
    pub(crate) logical_batch_bytes: usize,
    pub(crate) frame_buffer_bytes: usize,
    pub(crate) frames_ready: bool,
    pub(crate) digest_ready: Option<WalV8DigestReady>,
    /// Ordered prefix digest after this ticket, once all preceding tickets
    /// have published their producer digests.
    pub(crate) prefix_digest_after: Option<WalV8Digest>,
    pub(crate) data_complete: bool,
    #[cfg(feature = "bench")]
    pub(crate) data_write_elapsed_ns: Option<u64>,
    #[cfg(feature = "bench")]
    pub(crate) data_completed_at: Option<Instant>,
}

impl WalV8TicketProgress {
    fn is_frontier_ready(&self) -> bool {
        self.frames_ready
            && self.digest_ready.is_some()
            && self.prefix_digest_after.is_some()
            && self.data_complete
    }
}

#[derive(Clone, Copy)]
pub(crate) struct WalV8FrontierTail {
    pub(crate) first_data_offset: u64,
    pub(crate) commit_ts: u64,
    pub(crate) frame_buffer_bytes: usize,
}

pub(crate) enum WalV8ReadyPrefix {
    Tickets(Vec<WalV8TicketProgress>),
    Cursor {
        ticket_count: usize,
        tail: Option<WalV8FrontierTail>,
        #[cfg(feature = "bench")]
        data_bytes: u64,
    },
}

impl WalV8ReadyPrefix {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Tickets(tickets) => tickets.len(),
            Self::Cursor { ticket_count, .. } => *ticket_count,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn tail(&self) -> Option<WalV8FrontierTail> {
        match self {
            Self::Tickets(tickets) => tickets.last().map(|ticket| WalV8FrontierTail {
                first_data_offset: ticket.assignment.first_data_offset,
                commit_ts: ticket.assignment.commit_ts,
                frame_buffer_bytes: ticket.frame_buffer_bytes,
            }),
            Self::Cursor { tail, .. } => *tail,
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn data_bytes(&self) -> u64 {
        match self {
            Self::Tickets(tickets) => tickets.iter().fold(0_u64, |total, ticket| {
                total.saturating_add(ticket.frame_buffer_bytes as u64)
            }),
            Self::Cursor { data_bytes, .. } => *data_bytes,
        }
    }
}

/// View of the durability decision point. `next_not_ready` is the first
/// admitted ticket beyond the ready prefix. Ring snapshots collect blocker
/// and readiness details only when a diagnostic timestamp is requested.
pub(crate) struct WalV8FrontierReadySnapshot {
    pub(crate) ready_prefix: WalV8ReadyPrefix,
    pub(crate) durable_ticket_end: u64,
    pub(crate) poisoned: bool,
    pub(crate) admitted_ticket_count: usize,
    pub(crate) has_outstanding_batch_tickets: bool,
    pub(crate) closed: bool,
    #[cfg(feature = "bench")]
    pub(crate) frames_ready_prefix_count: usize,
    #[cfg(feature = "bench")]
    pub(crate) data_complete_prefix_count: usize,
    #[cfg(feature = "bench")]
    pub(crate) reserved_preparation_bytes: u64,
    #[cfg(feature = "bench")]
    pub(crate) next_not_ready: Option<WalV8TicketProgress>,
    #[cfg(feature = "bench")]
    pub(crate) data_hol_blocker: Option<WalV8TicketProgress>,
    #[cfg(feature = "bench")]
    pub(crate) snapshot_monotonic_ns: Option<u64>,
}

/// Optional timing breakdown for one Cursor completion drain and progress
/// advance. The driver supplies this only for low-frequency bench samples.
#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct WalV8ProgressAdvanceTiming {
    pub(crate) coordinator_lock_wait_wall_ns: u64,
    pub(crate) coordinator_lock_wait_cpu_ns: u64,
    pub(crate) coordinator_lock_hold_wall_ns: u64,
    pub(crate) coordinator_lock_hold_cpu_ns: u64,
    pub(crate) completion_apply_wall_ns: u64,
    pub(crate) completion_apply_cpu_ns: u64,
    pub(crate) digest_fold_wall_ns: u64,
    pub(crate) digest_fold_cpu_ns: u64,
    pub(crate) cursor_advance_wall_ns: u64,
    pub(crate) cursor_advance_cpu_ns: u64,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct WalV8CoalescingObservation {
    pub(crate) waited: bool,
    pub(crate) state_lock_wait_wall_ns: u64,
    pub(crate) state_lock_wait_cpu_ns: u64,
    pub(crate) condvar_wait_wall_ns: u64,
    pub(crate) condvar_wait_count: u64,
    pub(crate) condvar_reacquire_count: u64,
    /// Non-timeout returns, including spurious condition-variable wakeups.
    pub(crate) condvar_non_timeout_returns: u64,
    pub(crate) condvar_prefix_growth_returns: u64,
    pub(crate) condvar_generation_changed_returns: u64,
    pub(crate) condvar_timeout_returns: u64,
    pub(crate) loop_check_count: u64,
    pub(crate) condvar_wait_cpu_ns: u64,
}

/// DATA group membership comes from admission, including tickets whose
/// producers have not encoded or framed their bytes yet.
pub(crate) struct WalV8DataGroupWindow {
    pub(crate) ticket_end: u64,
    pub(crate) closed: bool,
}

/// The reservation for appending a FRONTIER after the current physical tail.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WalV8FrontierReservation {
    pub(crate) ticket_end: u64,
    pub(crate) frame_offset: u64,
    /// Exclusive ticket boundary whose DATA offsets precede this marker.
    pub(crate) preceding_ticket_end: u64,
    /// RFC 026 logical prefix digest for exactly `ticket_end`.
    pub(crate) prefix_digest: WalV8Digest,
}

/// Wake result returned by a bounded admission/readiness wait.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WalV8CoordinatorWake {
    pub(crate) change_generation: u64,
    pub(crate) closed: bool,
    pub(crate) poisoned: bool,
}

/// Opaque proof that the coordinator checked a durable ticket prefix.
pub(crate) struct WalV8DurablePrefixCheck {
    coordinator: Arc<CoordinatorInner>,
    ticket_end: u64,
}

impl WalV8DurablePrefixCheck {
    fn covers(&self, coordinator: &WalV8ParallelCoordinator, ticket: u64) -> bool {
        Arc::ptr_eq(&self.coordinator, &coordinator.inner) && ticket < self.ticket_end
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ShadowCoordinatorDurabilitySnapshot {
    pub(crate) durable_ticket_end: u64,
    pub(crate) durable_prefix_digest: WalV8Digest,
    pub(crate) folded_ticket_end: u64,
    pub(crate) folded_prefix_digest: WalV8Digest,
    pub(crate) ready_ticket_end: u64,
    pub(crate) ready_prefix_digest: Option<WalV8Digest>,
    pub(crate) ready_tail_assignment: Option<WalV8BatchAssignment>,
    pub(crate) ready_tail_frame_buffer_bytes: Option<usize>,
    pub(crate) ready_reserved_bytes: u64,
    pub(crate) ready_data_bytes: u64,
    pub(crate) ready_batch_ticket_count: usize,
    pub(crate) poisoned: bool,
}

/// Contiguous physical placement unit committed in a single allocator lock acquisition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WalV8PlacementUnit {
    pub(crate) ticket_start: u64,
    pub(crate) ticket_count: u64,
    pub(crate) actual_data_bytes: u64,
}

impl WalV8ParallelCoordinator {
    pub(crate) fn worker_completion_handle(&self) -> WalV8WorkerCompletionHandle {
        WalV8WorkerCompletionHandle {
            coordinator: self.clone(),
        }
    }

    pub(crate) fn progress_ring_enabled(&self) -> bool {
        self.inner.progress_ring.is_some()
    }

    pub(crate) fn segment_incarnation(&self) -> [u8; 16] {
        self.inner.segment_incarnation
    }

    pub(crate) fn max_inflight_tickets(&self) -> usize {
        self.inner.max_inflight_tickets
    }

    #[cfg(feature = "bench")]
    pub(crate) fn ticket_window_diagnostics(&self) -> (u64, u64, u64, usize) {
        (
            self.inner
                .ticket_window_full_wait_requests
                .load(Ordering::Relaxed),
            self.inner
                .ticket_window_full_wait_count
                .load(Ordering::Relaxed),
            self.inner
                .ticket_window_full_wait_ns
                .load(Ordering::Relaxed),
            self.inner
                .max_inflight_tickets_observed
                .load(Ordering::Relaxed),
        )
    }

    pub(crate) fn available_credit_tickets(&self) -> usize {
        self.inner
            .max_inflight_tickets
            .saturating_sub(self.inner.credit_tickets_in_use())
    }

    #[cfg(test)]
    pub(crate) fn remaining_inflight_tickets(&self) -> usize {
        self.available_credit_tickets()
    }

    #[cfg(test)]
    pub(crate) fn reserved_credit_tickets(&self) -> usize {
        let state = self.inner.state.lock();
        self.inner
            .credit_tickets_in_use()
            .saturating_sub(state.protocol.inflight_tickets())
    }

    #[cfg(test)]
    pub(crate) fn async_credit_waiters_len_for_test(&self) -> usize {
        self.inner
            .lock_credit_state()
            .waiters
            .values()
            .filter(|w| w.waker.is_some())
            .count()
    }

    pub(crate) fn has_outstanding_batch_tickets_atomic(&self) -> bool {
        self.inner
            .outstanding_batch_tickets_atomic
            .load(Ordering::Acquire)
            > 0
    }

    pub(crate) fn try_read_progress_ring_frames_ready(&self, ticket: u64) -> Result<Option<bool>> {
        let Some(progress_ring) = &self.inner.progress_ring else {
            return Ok(None);
        };
        progress_ring.try_read_frames_ready(ticket)
    }

    pub(crate) fn try_read_progress_ring_digest(
        &self,
        ticket: u64,
    ) -> Result<Option<Option<WalV8DigestReady>>> {
        let Some(progress_ring) = &self.inner.progress_ring else {
            return Ok(None);
        };
        progress_ring.try_read_digest(ticket)
    }

    pub(crate) fn try_read_progress_ring_admitted(
        &self,
        ticket: u64,
    ) -> Result<Option<TicketProgressPayload>> {
        let Some(progress_ring) = &self.inner.progress_ring else {
            return Ok(None);
        };
        progress_ring.try_read_admitted(ticket)
    }

    #[cfg(test)]
    pub(crate) fn shadow_durability_snapshot_for_test(
        &self,
    ) -> ShadowCoordinatorDurabilitySnapshot {
        debug_assert!(
            self.legacy_driver_state_enabled(),
            "shadow_durability_snapshot_for_test requires legacy driver state"
        );
        let state = self.inner.state.lock();
        let ready_ticket_end = state
            .legacy
            .ready_cursor
            .map_or(state.protocol.durable_ticket_end, |cursor| {
                cursor.ticket_end
            });
        let ready_count =
            usize::try_from(ready_ticket_end.saturating_sub(state.protocol.durable_ticket_end))
                .unwrap_or(0)
                .min(state.legacy.tickets.len());
        let mut ready_prefix_digest = None;
        let mut ready_tail_assignment = None;
        let mut ready_tail_frame_buffer_bytes = None;
        let mut ready_reserved_bytes = 0_u64;
        let mut ready_data_bytes = 0_u64;
        let mut ready_batch_ticket_count = 0_usize;
        if ready_count > 0 {
            for ticket in state.legacy.tickets.iter().take(ready_count) {
                ready_reserved_bytes = ready_reserved_bytes.saturating_add(ticket.reserved_bytes);
                ready_data_bytes =
                    ready_data_bytes.saturating_add(ticket.plan.frame_buffer_bytes as u64);
                if ticket.plan.write_class == WalV8WriteClass::Batch {
                    ready_batch_ticket_count += 1;
                }
            }
            if let Some(last) = state.legacy.tickets.get(ready_count - 1) {
                ready_prefix_digest = last.prefix_digest_after;
                ready_tail_assignment = Some(last.assignment);
                ready_tail_frame_buffer_bytes = Some(last.plan.frame_buffer_bytes);
            }
        }
        ShadowCoordinatorDurabilitySnapshot {
            durable_ticket_end: state.protocol.durable_ticket_end,
            durable_prefix_digest: state.protocol.durable_prefix_digest,
            folded_ticket_end: state.legacy.folded_ticket_end,
            folded_prefix_digest: state.legacy.folded_prefix_digest,
            ready_ticket_end,
            ready_prefix_digest,
            ready_tail_assignment,
            ready_tail_frame_buffer_bytes,
            ready_reserved_bytes,
            ready_data_bytes,
            ready_batch_ticket_count,
            poisoned: state.protocol.poisoned,
        }
    }

    /// Build a fresh coordinator with the requested readiness backend before
    /// the writer is attached to the parallel pipeline. Reconfiguration is
    /// only valid while the recovered writer has no admitted work.
    pub(crate) fn with_progress_mode(
        &self,
        header: WalV8Header,
        mode: WalV8ProgressMode,
    ) -> Result<Self> {
        self.with_progress_mode_and_max_inflight_tickets(
            header,
            mode,
            self.inner.max_inflight_tickets,
        )
    }

    /// Build a fresh coordinator with the requested readiness backend and
    /// inflight ticket window before the writer is attached to the parallel
    /// pipeline. Reconfiguration is only valid while the recovered writer has
    /// no admitted work.
    pub(crate) fn with_progress_mode_and_max_inflight_tickets(
        &self,
        header: WalV8Header,
        mode: WalV8ProgressMode,
        max_inflight_tickets: usize,
    ) -> Result<Self> {
        self.with_progress_mode_and_max_inflight_tickets_embedded(
            crate::wal::v9::WalEmbeddedHeader::V8(header),
            mode,
            max_inflight_tickets,
        )
    }

    pub(crate) fn with_progress_mode_and_max_inflight_tickets_embedded(
        &self,
        header: crate::wal::v9::WalEmbeddedHeader,
        mode: WalV8ProgressMode,
        max_inflight_tickets: usize,
    ) -> Result<Self> {
        if self.inner.progress_mode == mode
            && self.inner.max_inflight_tickets == max_inflight_tickets
        {
            return Ok(self.clone());
        }

        let state = self.inner.state.lock();
        let alloc = AllocatorStateGuard::new(&self.inner, self.inner.allocator.lock());
        ensure!(
            state.protocol.inflight_tickets() == 0
                && state.resources.reserved_bytes == 0
                && state.resources.reserved_preparation_bytes == 0
                && alloc.pending_frontiers.is_empty()
                && !state.protocol.durability_driver_active
                && !state.protocol.closed
                && !state.protocol.poisoned
                && !alloc.poisoned,
            "v8 progress mode must be selected before Parallel admission"
        );
        debug_assert!(state.legacy.tickets.is_empty());
        ensure!(
            alloc.next_data_offset == alloc.last_frontier_end
                && alloc.placed_ticket_end == alloc.next_ticket
                && alloc.unplaced_data_bytes == 0
                && alloc.unplaced_ticket_data_bytes.is_empty(),
            "v8 progress mode requires a clean recovered frontier"
        );

        Self::new_embedded(
            header,
            WalV8ParallelConfig {
                next_ticket: state.protocol.next_ticket,
                next_data_offset: alloc.next_data_offset,
                last_commit_ts: state.protocol.last_commit_ts,
                last_recorded_at: state.protocol.last_recorded_at,
                durable_prefix_digest: state.protocol.durable_prefix_digest,
                max_inflight_tickets,
                max_inflight_bytes: self.inner.max_inflight_bytes,
                max_file_size: self.inner.max_file_size,
                progress_mode: mode,
            },
        )
    }

    /// Cold read of the latest admitted `recorded_at` timestamp. Called only
    /// during V9 lightweight freeze after commit admission is stopped and all
    /// tickets have drained.
    pub(crate) fn last_recorded_at(&self) -> Option<RecordedAt> {
        let state = self.inner.state.lock();
        state.protocol.last_recorded_at
    }

    pub(crate) fn completion_queue_capacity(&self) -> usize {
        self.inner.max_inflight_tickets
    }

    pub(crate) fn legacy_driver_state_enabled(&self) -> bool {
        self.inner
            .legacy_driver_state_enabled
            .load(Ordering::Acquire)
    }

    pub(crate) fn set_worker_local_execution_mode(&self) -> Result<()> {
        let state = self.inner.state.lock();
        ensure!(
            self.inner.progress_ring.is_some(),
            "v8 WorkerLocal execution mode requires Cursor progress ring"
        );
        ensure!(
            state.protocol.inflight_tickets() == 0
                && !state.protocol.durability_driver_active
                && !state.protocol.closed
                && !state.protocol.poisoned,
            "v8 WorkerLocal execution mode must be selected before Parallel admission"
        );
        self.inner
            .legacy_driver_state_enabled
            .store(false, Ordering::Release);
        Ok(())
    }

    pub(crate) fn progress_cursor_enabled(&self) -> bool {
        self.inner.progress_mode == WalV8ProgressMode::Cursor
    }

    pub(crate) fn take_progress_token_receiver(&self) -> Result<Option<Receiver<()>>> {
        let Some(receiver) = self.inner.progress_token_receiver.lock().take() else {
            if self.progress_ring_enabled() {
                anyhow::bail!("v8 progress token receiver was already taken");
            }
            return Ok(None);
        };
        Ok(Some(receiver))
    }

    /// Nonblocking persistent wake token for F0 readiness. A full capacity-one
    /// channel already represents pending progress.
    pub(crate) fn signal_progress_token(&self) {
        signal_progress_token(&self.inner);
    }

    #[cfg(feature = "bench")]
    pub(in crate::wal) fn progress_diagnostics(&self) -> Option<WalV8ProgressDiagnostics> {
        let enabled = self
            .inner
            .data_completion_timestamps_enabled
            .load(Ordering::Acquire)
            || self.inner.progress_counters_enabled.load(Ordering::Acquire);
        if !self.progress_ring_enabled() || !enabled {
            return None;
        }
        Some(WalV8ProgressDiagnostics {
            token_accepts: self.inner.progress_token_accepts.load(Ordering::Relaxed),
            token_attempts: self.inner.progress_token_attempts.load(Ordering::Relaxed),
            ..self.inner.state.lock().legacy.progress_diagnostics
        })
    }

    pub(crate) fn publish_progress_digest(
        &self,
        digest: WalV8DigestReady,
        before_data: bool,
    ) -> Result<bool> {
        let Some(progress_ring) = &self.inner.progress_ring else {
            anyhow::bail!("v8 per-ticket progress ring is disabled");
        };
        let changed = match progress_ring.publish_digest(
            digest,
            #[cfg(feature = "bench")]
            self.durability_cycle_trace_enabled(),
        ) {
            Ok(changed) => changed,
            Err(error) => {
                self.poison();
                return Err(error).context("publish v8 progress ring digest");
            }
        };
        // FrameJob can only submit this ticket after publishing its digest.
        // Its completion will signal the owner before the ticket can become
        // ready. Independent digest events may arrive after DATA completion.
        if changed && !(before_data && self.progress_cursor_enabled()) {
            self.signal_progress_token();
        }
        Ok(changed)
    }

    pub(crate) fn publish_progress_frames_ready(&self, ticket: u64) -> Result<bool> {
        let Some(progress_ring) = &self.inner.progress_ring else {
            anyhow::bail!("v8 per-ticket progress ring is disabled");
        };
        // Buffer insertion wakes the submitter. The owner cannot use this
        // frame until the Reaper enqueues its DATA completion.
        match progress_ring.mark_frames_ready(
            self.inner.segment_incarnation,
            ticket,
            #[cfg(feature = "bench")]
            self.durability_cycle_trace_enabled(),
        ) {
            Ok(changed) => Ok(changed),
            Err(error) => {
                self.poison();
                Err(error).context("publish v8 progress ring frame readiness")
            }
        }
    }

    /// Publish digest and frame readiness in one progress-ring cell lock.
    /// Valid only in Cursor mode before DATA submission, where digest readiness
    /// does not emit a separate progress token.
    pub(crate) fn publish_digest_and_frames_ready_before_data(
        &self,
        digest: WalV8DigestReady,
        sample_timeline: bool,
    ) -> Result<Option<Instant>> {
        ensure!(
            self.progress_cursor_enabled(),
            "merged digest and frame-ready publication requires Cursor progress mode"
        );
        let Some(progress_ring) = &self.inner.progress_ring else {
            anyhow::bail!("v8 per-ticket progress ring is disabled");
        };
        let changed = match progress_ring.publish_digest_and_frames_ready(
            digest,
            #[cfg(feature = "bench")]
            self.durability_cycle_trace_enabled(),
        ) {
            Ok(changed) => changed,
            Err(error) => {
                self.poison();
                return Err(error).context("publish v8 progress ring digest and frame readiness");
            }
        };
        #[cfg(feature = "bench")]
        let frame_ready_at = (changed && sample_timeline).then(Instant::now);
        #[cfg(not(feature = "bench"))]
        let frame_ready_at = {
            let _ = sample_timeline;
            let _ = changed;
            None
        };
        Ok(frame_ready_at)
    }

    pub(crate) fn owns_durability_driver(&self, driver: &WalV8DurabilityDriver) -> bool {
        // The guard keeps ownership until it is dropped.
        Arc::ptr_eq(&self.inner, &driver.coordinator.inner)
    }

    /// Wake the elected durability driver after a completion has been placed
    /// in its private queue. The queue itself is the source of truth.
    pub(crate) fn notify_completion_queued(&self) {
        if self.progress_ring_enabled() {
            self.signal_progress_token();
            return;
        }
        let mut state = self.inner.state.lock();
        if !state.protocol.poisoned {
            signal_durability_progress(&self.inner, &mut state);
        }
    }

    /// Create a bounded ticket coordinator positioned at a recovered Active
    /// image. Source-spool capacity is managed by the caller; preparation
    /// indexes are charged against this coordinator's shared byte window.
    pub(crate) fn new(header: WalV8Header, config: WalV8ParallelConfig) -> Result<Self> {
        Self::new_embedded(crate::wal::v9::WalEmbeddedHeader::V8(header), config)
    }

    pub(crate) fn new_embedded(
        header: crate::wal::v9::WalEmbeddedHeader,
        config: WalV8ParallelConfig,
    ) -> Result<Self> {
        ensure!(
            config.max_inflight_tickets > 0,
            "v8 Parallel ticket window must be nonempty"
        );
        ensure!(
            config.max_inflight_tickets <= MAX_PACKED_CREDIT_TICKETS,
            "ticket window exceeds packed credit capacity"
        );
        ensure!(
            config.max_inflight_bytes > 0,
            "v8 Parallel byte window must be nonempty"
        );
        ensure!(
            config.max_inflight_bytes <= MAX_PACKED_CREDIT_BYTES,
            "byte window exceeds packed credit capacity"
        );
        ensure!(
            (DATA_START..=MAX_WAL_FILE_SIZE).contains(&config.max_file_size),
            "invalid v8 Parallel segment size"
        );
        ensure!(
            config.next_data_offset >= DATA_START
                && config.next_data_offset.is_multiple_of(FRAME_LEN_U64)
                && config.next_data_offset <= config.max_file_size,
            "invalid v8 Parallel next DATA offset"
        );
        if config.next_ticket == 0 {
            ensure!(
                config.last_commit_ts == 0 && config.last_recorded_at.is_none(),
                "v8 Parallel empty recovery has nonempty timestamp state"
            );
        } else {
            ensure!(
                config.last_commit_ts > 0 && config.last_recorded_at.is_some(),
                "v8 Parallel recovered ticket is missing timestamp state"
            );
        }
        if let Some(recorded_at) = config.last_recorded_at {
            ensure!(
                recorded_at.nanos < 1_000_000_000,
                "v8 Parallel recovered recorded-at timestamp is invalid"
            );
        }

        let physical_header_digest = header.physical_digest()?;
        let initial_prefix_digest = header.initial_prefix_digest()?;
        if config.next_ticket == 0 {
            ensure!(
                config.durable_prefix_digest == initial_prefix_digest,
                "v8 empty recovery prefix digest differs from P_0"
            );
        }
        let mut tickets = VecDeque::new();
        tickets
            .try_reserve_exact(config.max_inflight_tickets)
            .context("reserve v8 Parallel ticket slots")?;
        let progress_ring = config
            .progress_mode
            .uses_ring()
            .then(|| {
                TicketProgressRing::new(
                    config.max_inflight_tickets,
                    header.incarnation(),
                    physical_header_digest,
                    initial_prefix_digest,
                )
            })
            .transpose()?;
        let ready_cursor =
            (config.progress_mode == WalV8ProgressMode::Cursor).then_some(WalV8ReadyCursor {
                ticket_end: config.next_ticket,
                #[cfg(feature = "bench")]
                data_bytes: 0,
            });
        let completion_batch = if ready_cursor.is_some() {
            let mut batch = Vec::new();
            batch
                .try_reserve_exact(config.max_inflight_tickets)
                .context("reserve v8 completion event drain buffer")?;
            Some(batch)
        } else {
            None
        };
        let (progress_token_sender, progress_token_receiver) = if progress_ring.is_some() {
            let (sender, receiver) = crossbeam_channel::bounded(1);
            (Some(sender), Some(receiver))
        } else {
            (None, None)
        };

        Ok(Self {
            inner: Arc::new(CoordinatorInner {
                allocator: Mutex::new(FrontierAllocatorState {
                    next_ticket: config.next_ticket,
                    placed_ticket_end: config.next_ticket,
                    unplaced_data_bytes: 0,
                    unplaced_ticket_data_bytes: VecDeque::new(),
                    next_data_offset: config.next_data_offset,
                    durable_ticket_end: config.next_ticket,
                    reserved_ticket_end: config.next_ticket,
                    reserved_frontier_floor: config.next_ticket,
                    pending_frontiers: VecDeque::with_capacity(1),
                    max_pending_frontiers: 1,
                    last_frontier_end: config.next_data_offset,
                    last_frontier_ticket_end: config.next_ticket,
                    poisoned: false,
                }),
                #[cfg(all(test, loom))]
                credit_lock: loom::sync::Mutex::new(()),
                credit_sync: CreditSync {
                    state: Mutex::new(CreditQueueState::default()),
                    changed: Condvar::new(),
                },
                #[cfg(test)]
                ticket_admission_waiters: AtomicUsize::new(0),
                state: Mutex::new(CoordinatorState {
                    protocol: SharedProtocolState {
                        durable_ticket_end: config.next_ticket,
                        durable_prefix_digest: config.durable_prefix_digest,
                        next_ticket: config.next_ticket,
                        last_commit_ts: config.last_commit_ts,
                        last_recorded_at: config.last_recorded_at,
                        change_generation: 0,
                        changed_waiters: 0,
                        durability_generation: 0,
                        durability_driver_active: false,
                        durability_driver_waiters: 0,
                        follower_waiters: SmallVec::new(),
                        async_waiters: BTreeMap::new(),
                        next_async_waiter_id: 0,
                        segment_driver_wakes: None,
                        closed: false,
                        poisoned: false,
                        #[cfg(feature = "bench")]
                        durability_notification_generation: 0,
                        #[cfg(feature = "bench")]
                        durable_publish_sample_timestamps: BTreeMap::new(),
                        #[cfg(test)]
                        frontier_coalesce_waiters: 0,
                        #[cfg(test)]
                        durability_waiters: 0,
                        #[cfg(test)]
                        durable_followers: 0,
                        #[cfg(test)]
                        follower_wait_returns_for_test: 0,
                        #[cfg(test)]
                        publish_notify_all_count: 0,
                        #[cfg(test)]
                        publish_notify_skipped_count: 0,
                        #[cfg(test)]
                        driver_drop_notify_all_count: 0,
                        #[cfg(test)]
                        driver_drop_notify_one_count: 0,
                    },
                    resources: ResourceAccounting {
                        reserved_bytes: 0,
                        reserved_preparation_bytes: 0,
                        outstanding_batch_tickets: 0,
                    },
                    legacy: LegacyDriverState {
                        tickets,
                        folded_ticket_end: config.next_ticket,
                        folded_prefix_digest: config.durable_prefix_digest,
                        ready_cursor,
                        completion_batch,
                        last_frontier_ticket_end: config.next_ticket,
                        #[cfg(feature = "bench")]
                        progress_diagnostics: WalV8ProgressDiagnostics::default(),
                        #[cfg(feature = "bench")]
                        cycle_trace_state: None,
                        #[cfg(feature = "bench")]
                        last_scanned_ready_ticket_end: config.next_ticket,
                        #[cfg(feature = "bench")]
                        ordered_link_hash_cpu_ns: 0,
                        #[cfg(feature = "bench")]
                        completion_timeline_frontier_ready_end: config.next_ticket,
                        #[cfg(feature = "bench")]
                        completion_timeline_samples: BTreeMap::new(),
                    },
                }),
                changed: Condvar::new(),
                durability_changed: Condvar::new(),
                lifecycle_flags: credit_sync::AtomicU8::new(0),
                admitted_ticket_end: AtomicU64::new(config.next_ticket),
                placed_ticket_end: AtomicU64::new(config.next_ticket),
                placed_end_offset: AtomicU64::new(config.next_data_offset),
                admitted_end_offset: AtomicU64::new(config.next_data_offset),
                durable_ticket_end_atomic: AtomicU64::new(config.next_ticket),
                segment_driver_wakes_pending: AtomicBool::new(false),
                outstanding_batch_tickets_atomic: std::sync::atomic::AtomicUsize::new(0),
                inflight_tickets: std::sync::atomic::AtomicUsize::new(0),
                credit_in_use: credit_sync::AtomicU64::new(0),
                credit_waiters_pending: credit_sync::AtomicUsize::new(0),
                #[cfg(feature = "bench")]
                data_completion_timestamps_enabled: std::sync::atomic::AtomicBool::new(false),
                #[cfg(feature = "bench")]
                durability_cycle_trace_enabled: AtomicBool::new(false),
                #[cfg(feature = "bench")]
                progress_counters_enabled: AtomicBool::new(false),
                #[cfg(feature = "bench")]
                hol_diagnostics_enabled: std::sync::atomic::AtomicBool::new(false),
                #[cfg(feature = "bench")]
                profile: arc_swap::ArcSwapOption::empty(),
                segment_incarnation: header.incarnation(),
                physical_header_digest,
                initial_prefix_digest,
                max_inflight_tickets: config.max_inflight_tickets,
                max_inflight_bytes: config.max_inflight_bytes,
                max_file_size: config.max_file_size,
                progress_mode: config.progress_mode,
                progress_ring,
                progress_token_sender,
                progress_token_receiver: Mutex::new(progress_token_receiver),
                embedded_worker_wake: std::sync::OnceLock::new(),
                frames_ready_condvar: std::sync::OnceLock::new(),
                event_driven_worker_retry: AtomicBool::new(false),
                worker_retry_interest: AtomicBool::new(false),
                worker_retry_notified: AtomicBool::new(false),
                legacy_driver_state_enabled: AtomicBool::new(true),
                wake_offloader: WalWakeOffloader::new(wake_offload_threshold_from_environment()),
                #[cfg(feature = "bench")]
                progress_token_attempts: AtomicU64::new(0),
                #[cfg(feature = "bench")]
                progress_token_accepts: AtomicU64::new(0),
                #[cfg(feature = "bench")]
                ticket_window_full_wait_requests: AtomicU64::new(0),
                #[cfg(feature = "bench")]
                ticket_window_full_wait_count: AtomicU64::new(0),
                #[cfg(feature = "bench")]
                ticket_window_full_wait_ns: AtomicU64::new(0),
                #[cfg(feature = "bench")]
                max_inflight_tickets_observed: std::sync::atomic::AtomicUsize::new(0),
                #[cfg(test)]
                driver_drop_hook_for_test: Mutex::new(None),
                #[cfg(test)]
                worker_retry_wake_observer_for_test: Mutex::new(None),
                #[cfg(all(feature = "bench", test))]
                worker_retry_interest_observer_for_test: Mutex::new(None),
                #[cfg(test)]
                after_allocator_advance_before_ring_init_hook_for_test: Mutex::new(None),
                #[cfg(test)]
                allocator_lock_acquisitions: std::sync::atomic::AtomicUsize::new(0),
            }),
        })
    }

    /// Return all admitted tickets, including producers that have not finished
    /// encoding. This is the group-visibility source for the Parallel packer.
    pub(crate) fn admitted_window(&self) -> Vec<WalV8TicketProgress> {
        assert!(
            self.legacy_driver_state_enabled(),
            "admitted_window is disabled in WorkerLocal mode"
        );
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        match state
            .legacy
            .tickets
            .iter()
            .map(|ticket| ticket_progress(&self.inner, ticket))
            .collect::<Result<Vec<_>>>()
        {
            Ok(progress) => progress,
            Err(_) => {
                poison_locked(&self.inner, &mut state);
                Vec::new()
            }
        }
    }

    pub(crate) fn data_group_window(
        &self,
        first_ticket: u64,
        max_tickets: usize,
    ) -> Result<WalV8DataGroupWindow> {
        ensure!(max_tickets > 0, "v8 DATA group window must be nonempty");
        let state = self.inner.state.lock();
        ensure!(
            !state.protocol.poisoned,
            "v8 Parallel coordinator is poisoned"
        );
        ensure!(
            first_ticket >= state.protocol.durable_ticket_end
                && first_ticket <= state.protocol.next_ticket,
            "v8 DATA group starts outside the admitted window"
        );
        let count = usize::try_from(
            (state.protocol.next_ticket - first_ticket).min(u64::try_from(max_tickets)?),
        )?;
        let ticket_count = count;
        ensure!(ticket_count > 0, "v8 DATA group has no admitted tickets");

        Ok(WalV8DataGroupWindow {
            ticket_end: first_ticket + u64::try_from(ticket_count)?,
            closed: state.protocol.closed,
        })
    }

    pub(crate) fn admitted_ticket_end(&self) -> u64 {
        self.inner.admitted_ticket_end.load(Ordering::Acquire)
    }

    #[allow(dead_code)]
    pub(crate) fn placed_ticket_end(&self) -> u64 {
        self.inner.placed_ticket_end.load(Ordering::Acquire)
    }

    pub(crate) fn initial_prefix_digest(&self) -> WalV8Digest {
        self.inner.initial_prefix_digest
    }

    #[allow(dead_code)]
    pub(crate) fn unplaced_data_bytes(&self) -> u64 {
        self.inner.allocator.lock().unplaced_data_bytes
    }

    #[allow(dead_code)]
    pub(crate) fn allocator_cursors_snapshot(&self) -> WalV8AllocatorCursors {
        let alloc = self.inner.allocator.lock();
        WalV8AllocatorCursors {
            durable_ticket_end: alloc.durable_ticket_end,
            placed_ticket_end: alloc.placed_ticket_end,
            admitted_ticket_end: alloc.next_ticket,
            next_data_offset: alloc.next_data_offset,
            unplaced_data_bytes: alloc.unplaced_data_bytes,
        }
    }

    #[allow(dead_code)]
    pub(crate) fn place_admitted_tickets<F>(
        &self,
        ticket_start: u64,
        ticket_count: u64,
        actual_data_bytes: u64,
        register: F,
    ) -> Result<(u64, u64)>
    where
        F: FnOnce(u64, u64) -> Result<()>,
    {
        ensure!(
            ticket_count >= 1
                && ticket_count <= super::codec::WAL_V8_PACKED_MAX_RECORDS_PER_FRAME as u64,
            "v8 placement ticket_count ({ticket_count}) out of range"
        );
        let mut alloc = AllocatorStateGuard::new(&self.inner, self.inner.allocator.lock());
        if ticket_count == 1 {
            ensure!(
                alloc.peek_next_unplaced_reservation() == Some(actual_data_bytes),
                "v8 single-ticket placement actual_data_bytes ({actual_data_bytes}) must match reserved bytes ({:?})",
                alloc.peek_next_unplaced_reservation()
            );
        } else {
            ensure!(
                actual_data_bytes == FRAME_LEN_U64,
                "v8 multi-ticket packed placement must allocate exactly one frame ({FRAME_LEN_U64}), got {actual_data_bytes}"
            );
        }
        let range = alloc.place_tickets(
            ticket_start,
            ticket_count,
            actual_data_bytes,
            self.inner.max_file_size,
            register,
        )?;
        self.inner
            .placed_ticket_end
            .store(alloc.placed_ticket_end, Ordering::Release);
        self.inner
            .placed_end_offset
            .fetch_max(alloc.next_data_offset, Ordering::Release);
        self.inner.admitted_end_offset.store(
            alloc
                .next_data_offset
                .saturating_add(alloc.unplaced_data_bytes),
            Ordering::Release,
        );
        drop(alloc);
        if let Err(error) = self.update_progress_ring_placed_range(
            ticket_start,
            ticket_count,
            range.0,
            actual_data_bytes,
        ) {
            self.poison();
            return Err(error);
        }
        Ok(range)
    }

    pub(crate) fn admitted_length(&self) -> u64 {
        self.inner.admitted_end_offset.load(Ordering::Acquire)
    }

    pub(crate) fn placed_length(&self) -> u64 {
        self.inner.placed_end_offset.load(Ordering::Acquire)
    }

    pub(crate) fn durable_length(&self) -> u64 {
        self.published_cursor().1
    }

    /// Non-blocking Worker placement for a single admitted ticket.
    /// Returns `Ok(None)` when the allocator lock is contended so the Worker
    /// never blocks CQE handling or durability scheduling.
    ///
    /// Pre-commit errors (`register` failure) leave allocator cursors untouched
    /// and are retryable. Once physical placement commits, any post-commit
    /// failure poisons the coordinator so waiters cannot hang forever.
    #[allow(dead_code)]
    pub(crate) fn try_place_admitted_tickets<F>(
        &self,
        ticket_start: u64,
        ticket_count: u64,
        actual_data_bytes: u64,
        register: F,
    ) -> Result<Option<(u64, u64)>>
    where
        F: FnOnce(u64, u64) -> Result<bool>,
    {
        self.try_place_admitted_tickets_batch(
            &[WalV8PlacementUnit {
                ticket_start,
                ticket_count,
                actual_data_bytes,
            }],
            register,
        )
    }

    pub(crate) fn try_place_admitted_tickets_batch<F>(
        &self,
        units: &[WalV8PlacementUnit],
        register: F,
    ) -> Result<Option<(u64, u64)>>
    where
        F: FnOnce(u64, u64) -> Result<bool>,
    {
        ensure!(
            !units.is_empty(),
            "v8 batch placement requires at least one unit"
        );
        let Some(mut alloc) = self.try_lock_allocator_for_worker() else {
            return Ok(None);
        };
        let mut running_ticket = units[0].ticket_start;
        let mut unplaced_idx = 0_usize;
        let mut total_tickets = 0_u64;
        let mut total_actual_bytes = 0_u64;
        for unit in units {
            ensure!(
                unit.ticket_start == running_ticket,
                "v8 batch placement unit ticket_start ({}) expected {running_ticket}",
                unit.ticket_start
            );
            ensure!(
                unit.ticket_count >= 1
                    && unit.ticket_count
                        <= super::codec::WAL_V8_PACKED_MAX_RECORDS_PER_FRAME as u64,
                "v8 placement ticket_count ({}) out of range",
                unit.ticket_count
            );
            if unit.ticket_count == 1 {
                let expected = alloc.unplaced_ticket_data_bytes.get(unplaced_idx).copied();
                ensure!(
                    expected == Some(unit.actual_data_bytes),
                    "v8 single-ticket placement actual_data_bytes ({}) must match reserved bytes ({expected:?})",
                    unit.actual_data_bytes
                );
            } else {
                ensure!(
                    unit.actual_data_bytes == FRAME_LEN_U64,
                    "v8 multi-ticket packed placement must allocate exactly one frame ({FRAME_LEN_U64}), got {}",
                    unit.actual_data_bytes
                );
            }
            let count_usize = usize::try_from(unit.ticket_count)
                .context("v8 placement ticket count overflows")?;
            running_ticket = running_ticket
                .checked_add(unit.ticket_count)
                .context("v8 batch placement ticket cursor overflows")?;
            unplaced_idx = unplaced_idx
                .checked_add(count_usize)
                .context("v8 batch placement reservation index overflows")?;
            total_tickets = total_tickets
                .checked_add(unit.ticket_count)
                .context("v8 batch placement total ticket count overflows")?;
            total_actual_bytes = total_actual_bytes
                .checked_add(unit.actual_data_bytes)
                .context("v8 batch placement total bytes overflow")?;
        }
        let Some(range) = alloc.try_place_tickets(
            units[0].ticket_start,
            total_tickets,
            total_actual_bytes,
            self.inner.max_file_size,
            register,
        )?
        else {
            return Ok(None);
        };
        self.inner
            .placed_ticket_end
            .store(alloc.placed_ticket_end, Ordering::Release);
        self.inner
            .placed_end_offset
            .fetch_max(alloc.next_data_offset, Ordering::Release);
        self.inner.admitted_end_offset.store(
            alloc
                .next_data_offset
                .saturating_add(alloc.unplaced_data_bytes),
            Ordering::Release,
        );
        drop(alloc);
        if let Some(progress_ring) = &self.inner.progress_ring
            && let Err(error) = progress_ring.update_placed_batch(units, range.0)
        {
            self.poison();
            return Err(error);
        }
        Ok(Some(range))
    }

    fn update_progress_ring_placed_range(
        &self,
        ticket_start: u64,
        ticket_count: u64,
        first_data_offset: u64,
        actual_data_bytes: u64,
    ) -> Result<()> {
        ensure!(
            ticket_count >= 1
                && ticket_count <= super::codec::WAL_V8_PACKED_MAX_RECORDS_PER_FRAME as u64,
            "v8 progress ring placement ticket_count ({ticket_count}) out of range"
        );
        if let Some(progress_ring) = &self.inner.progress_ring {
            if ticket_count == 1 {
                let actual_frame_buffer_bytes = usize::try_from(actual_data_bytes)?;
                progress_ring.update_placed_offset(
                    ticket_start,
                    first_data_offset,
                    actual_frame_buffer_bytes,
                )?;
            } else {
                ensure!(
                    actual_data_bytes == FRAME_LEN_U64,
                    "v8 multi-ticket packed progress ring update requires one frame ({FRAME_LEN_U64}), got {actual_data_bytes}"
                );
                for offset in 0..(ticket_count - 1) {
                    progress_ring.update_placed_offset(
                        ticket_start + offset,
                        first_data_offset,
                        0,
                    )?;
                }
                progress_ring.update_placed_offset(
                    ticket_start + ticket_count - 1,
                    first_data_offset,
                    WAL_V8_FRAME_LEN,
                )?;
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn corrupt_progress_ring_offset_for_test(&self, ticket: u64) {
        if let Some(progress_ring) = &self.inner.progress_ring {
            progress_ring
                .set_first_data_offset_for_test(ticket, DATA_START)
                .expect("test ticket cell");
        }
    }

    #[cfg(test)]
    pub(crate) fn lock_allocator_for_test(&self) -> impl Drop + '_ {
        self.inner.allocator.lock()
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_data_completion_timestamps_enabled(&self, enabled: bool) {
        self.inner
            .data_completion_timestamps_enabled
            .store(enabled, Ordering::Release);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_progress_counters_enabled(&self, enabled: bool) -> Result<()> {
        ensure!(
            !enabled || self.progress_cursor_enabled(),
            "lightweight v8 progress counters require Cursor mode"
        );
        let state = self.inner.state.lock();
        ensure!(
            state.protocol.inflight_tickets() == 0,
            "lightweight v8 progress counters must be configured before admission"
        );
        debug_assert!(state.legacy.tickets.is_empty());
        self.inner
            .progress_counters_enabled
            .store(enabled, Ordering::Release);
        Ok(())
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_durability_cycle_trace_enabled(&self, enabled: bool) {
        self.inner
            .durability_cycle_trace_enabled
            .store(enabled, Ordering::Release);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn durability_cycle_trace_enabled(&self) -> bool {
        self.inner
            .durability_cycle_trace_enabled
            .load(Ordering::Acquire)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn capture_data_completion_time(&self) -> Option<Instant> {
        (self
            .inner
            .data_completion_timestamps_enabled
            .load(Ordering::Acquire)
            || self
                .inner
                .durability_cycle_trace_enabled
                .load(Ordering::Acquire))
        .then(Instant::now)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_hol_diagnostics_profile(&self, profile: Arc<crate::mem_table::WriteProfile>) {
        let enabled = profile.wal_hol_diagnostics_enabled();
        self.inner.profile.store(Some(profile));
        self.inner
            .hol_diagnostics_enabled
            .store(enabled, Ordering::Release);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_hol_diagnostics_enabled(&self, enabled: bool) {
        self.inner
            .hol_diagnostics_enabled
            .store(enabled, Ordering::Release);
    }

    /// Return the contiguous head prefix whose DATA frames are ready to submit.
    pub(crate) fn frame_ready_prefix(&self) -> Vec<WalV8TicketProgress> {
        assert!(
            self.legacy_driver_state_enabled(),
            "frame_ready_prefix is disabled in WorkerLocal mode"
        );
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        if state.protocol.poisoned {
            return Vec::new();
        }
        let mut prefix = Vec::new();
        for ticket in &state.legacy.tickets {
            match ticket_progress(&self.inner, ticket) {
                Ok(progress) if progress.frames_ready => prefix.push(progress),
                Ok(_) => break,
                Err(_) => {
                    poison_locked(&self.inner, &mut state);
                    return Vec::new();
                }
            }
        }
        prefix
    }

    /// Return the contiguous head prefix whose frames, ordered digest fold,
    /// and DATA completion are ready for an embedded FRONTIER.
    pub(crate) fn frontier_ready_prefix(&self) -> Vec<WalV8TicketProgress> {
        assert!(
            self.legacy_driver_state_enabled(),
            "frontier_ready_prefix is disabled in WorkerLocal mode"
        );
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        if state.protocol.poisoned {
            return Vec::new();
        }
        let mut prefix = Vec::new();
        for ticket in &state.legacy.tickets {
            match ticket_progress(&self.inner, ticket) {
                Ok(progress) if progress.is_frontier_ready() => prefix.push(progress),
                Ok(_) => break,
                Err(_) => {
                    poison_locked(&self.inner, &mut state);
                    return Vec::new();
                }
            }
        }
        if !ready_prefix_reaches_frontier_floor(&state, prefix.len()) {
            prefix.clear();
        }
        prefix
    }

    /// Give already-admitted successors one bounded opportunity to join a
    /// ready durability prefix. A lone producer or fully ready window never
    /// waits, and close/poison terminates the optional wait immediately.
    pub(crate) fn coalesce_frontier_ready(&self, budget: Duration) -> bool {
        assert!(
            self.legacy_driver_state_enabled(),
            "coalesce_frontier_ready requires legacy driver state"
        );
        #[cfg(feature = "bench")]
        {
            self.coalesce_frontier_ready_observed(budget, false).waited
        }
        #[cfg(not(feature = "bench"))]
        {
            let mut state = self.inner.state.lock();
            let deadline = Instant::now() + budget;
            let mut waited = false;
            loop {
                if state.protocol.closed
                    || state.protocol.poisoned
                    || !state
                        .legacy
                        .tickets
                        .front()
                        .is_some_and(TicketState::is_frontier_ready)
                    || !state
                        .legacy
                        .tickets
                        .iter()
                        .any(|ticket| !ticket.is_frontier_ready())
                {
                    break;
                }
                let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                    break;
                };
                waited = true;
                #[cfg(test)]
                {
                    state.protocol.frontier_coalesce_waiters += 1;
                }
                self.inner
                    .durability_changed
                    .wait_for(&mut state, remaining);
                #[cfg(test)]
                {
                    state.protocol.frontier_coalesce_waiters -= 1;
                }
            }

            waited
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn coalesce_frontier_ready_sampled(
        &self,
        budget: Duration,
    ) -> WalV8CoalescingObservation {
        self.coalesce_frontier_ready_observed(budget, true)
    }

    #[cfg(feature = "bench")]
    fn coalesce_frontier_ready_observed(
        &self,
        budget: Duration,
        capture_metrics: bool,
    ) -> WalV8CoalescingObservation {
        assert!(
            self.legacy_driver_state_enabled(),
            "coalesce_frontier_ready_observed is disabled in WorkerLocal mode"
        );
        let lock_wait_started = capture_metrics.then(Instant::now);
        let lock_wait_cpu_started = capture_metrics.then(super::digest::thread_cpu_time_ns);
        let mut observation = WalV8CoalescingObservation::default();
        let mut state = self.inner.state.lock();
        {
            observation.state_lock_wait_wall_ns = lock_wait_started
                .map(|started| started.elapsed().as_nanos().min(u64::MAX as u128) as u64)
                .unwrap_or_default();
            observation.state_lock_wait_cpu_ns = lock_wait_cpu_started
                .map(|started| super::digest::thread_cpu_time_ns().saturating_sub(started))
                .unwrap_or_default();
        }
        let deadline = Instant::now() + budget;
        loop {
            if capture_metrics {
                observation.loop_check_count = observation.loop_check_count.saturating_add(1);
            }
            if state.protocol.closed
                || state.protocol.poisoned
                || !state
                    .legacy
                    .tickets
                    .front()
                    .is_some_and(TicketState::is_frontier_ready)
                || !state
                    .legacy
                    .tickets
                    .iter()
                    .any(|ticket| !ticket.is_frontier_ready())
            {
                break;
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            observation.waited = true;
            if capture_metrics {
                observation.condvar_wait_count = observation.condvar_wait_count.saturating_add(1);
            }
            #[cfg(test)]
            {
                state.protocol.frontier_coalesce_waiters += 1;
            }
            let prior_generation = state.protocol.durability_generation;
            let prior_ready = capture_metrics.then(|| {
                state
                    .legacy
                    .tickets
                    .iter()
                    .take_while(|ticket| ticket.is_frontier_ready())
                    .count()
            });
            let condvar_cpu_started = capture_metrics.then(super::digest::thread_cpu_time_ns);
            let condvar_wall_started = capture_metrics.then(Instant::now);
            let wait_result = self
                .inner
                .durability_changed
                .wait_for(&mut state, remaining);
            if capture_metrics {
                if let Some(started) = condvar_cpu_started {
                    observation.condvar_wait_cpu_ns =
                        observation.condvar_wait_cpu_ns.saturating_add(
                            super::digest::thread_cpu_time_ns().saturating_sub(started),
                        );
                }
                if let Some(started) = condvar_wall_started {
                    observation.condvar_wait_wall_ns = observation
                        .condvar_wait_wall_ns
                        .saturating_add(started.elapsed().as_nanos().min(u64::MAX as u128) as u64);
                }
                if wait_result.timed_out() {
                    observation.condvar_timeout_returns =
                        observation.condvar_timeout_returns.saturating_add(1);
                }
                if state.protocol.durability_generation != prior_generation {
                    observation.condvar_generation_changed_returns = observation
                        .condvar_generation_changed_returns
                        .saturating_add(1);
                }
                if prior_ready.is_some_and(|before| {
                    state
                        .legacy
                        .tickets
                        .iter()
                        .take_while(|ticket| ticket.is_frontier_ready())
                        .count()
                        > before
                }) {
                    observation.condvar_prefix_growth_returns =
                        observation.condvar_prefix_growth_returns.saturating_add(1);
                }
                observation.condvar_reacquire_count =
                    observation.condvar_reacquire_count.saturating_add(1);
                if !wait_result.timed_out() {
                    observation.condvar_non_timeout_returns =
                        observation.condvar_non_timeout_returns.saturating_add(1);
                }
            }
            #[cfg(test)]
            {
                state.protocol.frontier_coalesce_waiters -= 1;
            }
        }

        observation
    }

    /// Snapshot the frontier-ready prefix and the first admitted ticket that
    /// would extend it, under one lock acquisition. Benchmark diagnostics use
    /// the blocked ticket's readiness to identify why a durability group
    /// stopped at this boundary.
    pub(crate) fn frontier_ready_snapshot(&self) -> WalV8FrontierReadySnapshot {
        self.frontier_ready_snapshot_inner(false)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn frontier_ready_snapshot_with_monotonic_ns(&self) -> WalV8FrontierReadySnapshot {
        self.frontier_ready_snapshot_inner(true)
    }

    fn frontier_ready_snapshot_inner(
        &self,
        capture_monotonic_ns: bool,
    ) -> WalV8FrontierReadySnapshot {
        assert!(
            self.legacy_driver_state_enabled(),
            "frontier_ready_snapshot requires legacy driver state"
        );
        #[cfg(not(feature = "bench"))]
        let _ = capture_monotonic_ns;

        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        match frontier_ready_snapshot_locked(&self.inner, &state, capture_monotonic_ns) {
            Ok(snapshot) => snapshot,
            Err(_) => {
                let durable_ticket_end = state.protocol.durable_ticket_end;
                poison_locked(&self.inner, &mut state);
                let mut snapshot = empty_frontier_ready_snapshot();
                snapshot.durable_ticket_end = durable_ticket_end;
                snapshot.poisoned = true;
                snapshot
            }
        }
    }

    /// Non-blocking variant of `frontier_ready_snapshot` for Worker-embedded
    /// durability scheduling (RFC 033 U2.2b): returns `None` if the coordinator
    /// state lock is currently held (e.g. during `with_allocation_tail` metadata
    /// reclamation) so the Worker never blocks CQE reaping.
    #[allow(dead_code)]
    pub(crate) fn try_frontier_ready_snapshot(&self) -> Option<WalV8FrontierReadySnapshot> {
        if !self.legacy_driver_state_enabled() {
            return None;
        }
        let mut state = self.try_lock_state_for_worker()?;
        match frontier_ready_snapshot_locked(&self.inner, &state, false) {
            Ok(snapshot) => Some(snapshot),
            Err(_) => {
                let durable_ticket_end = state.protocol.durable_ticket_end;
                poison_locked(&self.inner, &mut state);
                let mut snapshot = empty_frontier_ready_snapshot();
                snapshot.durable_ticket_end = durable_ticket_end;
                snapshot.poisoned = true;
                Some(snapshot)
            }
        }
    }

    /// Apply a batch of Worker DATA group completions non-blockingly under
    /// `try_lock()`, folding ready digests and advancing the ready-prefix
    /// cursor once (RFC 033 U2.2c). Returns `Ok(None)` when the coordinator
    /// state lock is contended so the Worker can defer and keep reaping CQEs.
    pub(crate) fn try_apply_worker_data_groups(
        &self,
        groups: &[Range<u64>],
    ) -> Result<Option<WalV8FrontierReadySnapshot>> {
        ensure!(
            self.legacy_driver_state_enabled(),
            "try_apply_worker_data_groups is disabled in WorkerLocal mode"
        );
        if groups.is_empty() {
            return Ok(self.try_frontier_ready_snapshot());
        }
        let Some(mut state) = self.try_lock_state_for_worker() else {
            return Ok(None);
        };
        self.apply_worker_data_groups_locked(&mut state, groups)
            .map(Some)
    }

    fn apply_worker_data_groups_locked(
        &self,
        state: &mut DurabilityStateGuard<'_>,
        groups: &[Range<u64>],
    ) -> Result<WalV8FrontierReadySnapshot> {
        ensure!(
            !state.protocol.poisoned,
            "v8 Parallel coordinator is poisoned"
        );

        for tickets in groups {
            let applied = apply_data_group_completion_locked(
                &self.inner,
                state,
                tickets,
                #[cfg(feature = "bench")]
                false,
                #[cfg(feature = "bench")]
                None,
            );
            if let Err(error) = applied {
                poison_locked(&self.inner, state);
                return Err(error).context("apply worker v8 DATA completion group");
            }
        }
        if let Err(error) = fold_ready_digests(&self.inner, state, None) {
            poison_locked(&self.inner, state);
            return Err(error).context("fold v8 worker ready digests");
        }
        if let Err(error) = advance_ready_cursor(state) {
            poison_locked(&self.inner, state);
            return Err(error).context("advance v8 worker ready prefix cursor");
        }
        match frontier_ready_snapshot_locked(&self.inner, state, false) {
            Ok(snapshot) => Ok(snapshot),
            Err(error) => {
                poison_locked(&self.inner, state);
                Err(error).context("snapshot v8 worker ready prefix")
            }
        }
    }

    /// Apply one Worker DATA group completion, fold ready digests, advance the
    /// ready-prefix cursor, and return a snapshot without blocking or requiring
    /// an external `WalV8DurabilityDriver` (RFC 033 U2.2b).
    #[allow(dead_code)]
    pub(crate) fn apply_worker_data_group_and_snapshot(
        &self,
        tickets: &Range<u64>,
    ) -> Result<WalV8FrontierReadySnapshot> {
        ensure!(
            self.legacy_driver_state_enabled(),
            "apply_worker_data_group_and_snapshot is disabled in WorkerLocal mode"
        );
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        self.apply_worker_data_groups_locked(&mut state, std::slice::from_ref(tickets))
    }

    /// Apply queued DATA completions and fold producer digests before taking a
    /// single owner-consistent readiness snapshot. Only the active durability
    /// driver may consume the completion queue or advance the ordered digest.
    pub(crate) fn advance_and_snapshot(
        &self,
        driver: &WalV8DurabilityDriver,
        events: &[WalV8CompletedGroupEvent],
        capture_monotonic_ns: bool,
    ) -> Result<WalV8FrontierReadySnapshot> {
        self.advance_and_snapshot_inner(
            driver,
            events,
            capture_monotonic_ns,
            #[cfg(feature = "bench")]
            None,
        )
    }

    #[cfg(feature = "bench")]
    pub(crate) fn advance_and_snapshot_with_timing(
        &self,
        driver: &WalV8DurabilityDriver,
        events: &[WalV8CompletedGroupEvent],
        capture_monotonic_ns: bool,
        timing: &mut WalV8ProgressAdvanceTiming,
    ) -> Result<WalV8FrontierReadySnapshot> {
        self.advance_and_snapshot_inner(driver, events, capture_monotonic_ns, Some(timing))
    }

    fn advance_and_snapshot_inner(
        &self,
        driver: &WalV8DurabilityDriver,
        events: &[WalV8CompletedGroupEvent],
        capture_monotonic_ns: bool,
        #[cfg(feature = "bench")] mut timing: Option<&mut WalV8ProgressAdvanceTiming>,
    ) -> Result<WalV8FrontierReadySnapshot> {
        ensure!(
            self.inner.progress_ring.is_some(),
            "v8 progress-ring advance requested while disabled"
        );
        ensure!(
            self.legacy_driver_state_enabled(),
            "advance_and_snapshot is disabled in WorkerLocal mode"
        );
        ensure!(
            self.owns_durability_driver(driver),
            "v8 progress-ring advance belongs to another durability driver"
        );
        #[cfg(not(feature = "bench"))]
        let _ = capture_monotonic_ns;

        #[cfg(feature = "bench")]
        let coordinator_lock_wait_wall_started = timing.as_ref().map(|_| Instant::now());
        #[cfg(feature = "bench")]
        let coordinator_lock_wait_cpu_started = timing
            .as_ref()
            .map(|_| crate::wal::v8::digest::thread_cpu_time_ns());
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        #[cfg(feature = "bench")]
        let coordinator_lock_hold_wall_started = timing.as_ref().map(|_| Instant::now());
        #[cfg(feature = "bench")]
        let coordinator_lock_hold_cpu_started = timing
            .as_ref()
            .map(|_| crate::wal::v8::digest::thread_cpu_time_ns());
        #[cfg(feature = "bench")]
        if let Some(timing) = timing.as_deref_mut() {
            timing.coordinator_lock_wait_wall_ns =
                timing.coordinator_lock_wait_wall_ns.saturating_add(
                    coordinator_lock_wait_wall_started
                        .map(|started| started.elapsed().as_nanos().min(u64::MAX as u128) as u64)
                        .unwrap_or_default(),
                );
            timing.coordinator_lock_wait_cpu_ns =
                timing.coordinator_lock_wait_cpu_ns.saturating_add(
                    coordinator_lock_wait_cpu_started
                        .map(|started| {
                            crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(started)
                        })
                        .unwrap_or_default(),
                );
        }
        ensure!(
            state.protocol.durability_driver_active,
            "v8 progress-ring advance has no active durability driver"
        );
        ensure!(
            !state.protocol.poisoned,
            "v8 Parallel coordinator is poisoned"
        );

        #[cfg(feature = "bench")]
        let completion_apply_wall_started = timing.as_ref().map(|_| Instant::now());
        #[cfg(feature = "bench")]
        let completion_apply_cpu_started = timing
            .as_ref()
            .map(|_| crate::wal::v8::digest::thread_cpu_time_ns());
        for event in events {
            let applied = apply_data_group_completion_locked(
                &self.inner,
                &mut state,
                &event.tickets,
                #[cfg(feature = "bench")]
                false,
                #[cfg(feature = "bench")]
                event.completion_observed_at,
            );
            if let Err(error) = applied {
                poison_locked(&self.inner, &mut state);
                return Err(error).with_context(|| {
                    format!(
                        "apply v8 DATA completion group {} ({} tickets, {} writes, {} bytes)",
                        event.group_id,
                        event.tickets.end.saturating_sub(event.tickets.start),
                        event.write_count,
                        event.write_bytes
                    )
                });
            }
        }
        #[cfg(feature = "bench")]
        if let Some(timing) = timing.as_deref_mut() {
            timing.completion_apply_wall_ns = timing.completion_apply_wall_ns.saturating_add(
                completion_apply_wall_started
                    .map(|started| started.elapsed().as_nanos().min(u64::MAX as u128) as u64)
                    .unwrap_or_default(),
            );
            timing.completion_apply_cpu_ns = timing.completion_apply_cpu_ns.saturating_add(
                completion_apply_cpu_started
                    .map(|started| {
                        crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(started)
                    })
                    .unwrap_or_default(),
            );
        }

        #[cfg(feature = "bench")]
        let fold_cpu_before = state.legacy.ordered_link_hash_cpu_ns;
        #[cfg(feature = "bench")]
        let digest_fold_wall_started = timing.as_ref().map(|_| Instant::now());
        #[cfg(feature = "bench")]
        let digest_fold_cpu_started = timing
            .as_ref()
            .map(|_| crate::wal::v8::digest::thread_cpu_time_ns());
        if let Err(error) = fold_ready_digests(&self.inner, &mut state, None) {
            poison_locked(&self.inner, &mut state);
            return Err(error).context("fold v8 progress-ring digests");
        }
        #[cfg(feature = "bench")]
        if let Some(timing) = timing.as_deref_mut() {
            timing.digest_fold_wall_ns = timing.digest_fold_wall_ns.saturating_add(
                digest_fold_wall_started
                    .map(|started| started.elapsed().as_nanos().min(u64::MAX as u128) as u64)
                    .unwrap_or_default(),
            );
            timing.digest_fold_cpu_ns = timing.digest_fold_cpu_ns.saturating_add(
                digest_fold_cpu_started
                    .map(|started| {
                        crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(started)
                    })
                    .unwrap_or_default(),
            );
        }

        #[cfg(feature = "bench")]
        let cursor_advance_wall_started = timing.as_ref().map(|_| Instant::now());
        #[cfg(feature = "bench")]
        let cursor_advance_cpu_started = timing
            .as_ref()
            .map(|_| crate::wal::v8::digest::thread_cpu_time_ns());
        if let Err(error) = advance_ready_cursor(&mut state) {
            poison_locked(&self.inner, &mut state);
            return Err(error).context("advance v8 ready prefix cursor");
        }
        #[cfg(feature = "bench")]
        if let Some(timing) = timing.as_deref_mut() {
            timing.cursor_advance_wall_ns = timing.cursor_advance_wall_ns.saturating_add(
                cursor_advance_wall_started
                    .map(|started| started.elapsed().as_nanos().min(u64::MAX as u128) as u64)
                    .unwrap_or_default(),
            );
            timing.cursor_advance_cpu_ns = timing.cursor_advance_cpu_ns.saturating_add(
                cursor_advance_cpu_started
                    .map(|started| {
                        crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(started)
                    })
                    .unwrap_or_default(),
            );
        }
        #[cfg(feature = "bench")]
        {
            let fold_cpu_ns = state
                .legacy
                .ordered_link_hash_cpu_ns
                .saturating_sub(fold_cpu_before);
            if fold_cpu_ns != 0
                && let Some(profile) = self.inner.profile.load().as_ref()
            {
                profile.record_wal_v8_ordered_link_hash_cpu_ns(fold_cpu_ns);
            }
        }

        // Applying progress does not free admission capacity. The owner
        // already has the progress token, and durable publication wakes
        // admission and ACK waiters.
        let snapshot = if let Some(cursor) = state.legacy.ready_cursor
            && !capture_monotonic_ns
        {
            cursor_frontier_snapshot_locked(&state, cursor)
        } else {
            frontier_ready_snapshot_locked(&self.inner, &state, capture_monotonic_ns)
        };
        match snapshot {
            Ok(snapshot) => {
                #[cfg(feature = "bench")]
                if capture_monotonic_ns
                    || self.inner.progress_counters_enabled.load(Ordering::Acquire)
                {
                    let ready_end =
                        state.protocol.durable_ticket_end + snapshot.ready_prefix.len() as u64;
                    let advanced = ready_end > state.legacy.last_scanned_ready_ticket_end;
                    state.legacy.last_scanned_ready_ticket_end = ready_end;
                    let stats = &mut state.legacy.progress_diagnostics;
                    stats.owner_scans += 1;
                    stats.scans_without_ready_progress += u64::from(!advanced);
                    stats.completion_events_drained += events.len() as u64;
                }
                drop(state);
                #[cfg(feature = "bench")]
                if let Some(timing) = timing.as_mut() {
                    timing.coordinator_lock_hold_wall_ns =
                        timing.coordinator_lock_hold_wall_ns.saturating_add(
                            coordinator_lock_hold_wall_started
                                .map(|started| {
                                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64
                                })
                                .unwrap_or_default(),
                        );
                    timing.coordinator_lock_hold_cpu_ns =
                        timing.coordinator_lock_hold_cpu_ns.saturating_add(
                            coordinator_lock_hold_cpu_started
                                .map(|started| {
                                    crate::wal::v8::digest::thread_cpu_time_ns()
                                        .saturating_sub(started)
                                })
                                .unwrap_or_default(),
                        );
                }
                Ok(snapshot)
            }
            Err(error) => {
                poison_locked(&self.inner, &mut state);
                Err(error).context("snapshot v8 progress-ring readiness")
            }
        }
    }

    /// Publish that one ticket's physical DATA frames have been materialized.
    pub(crate) fn mark_frames_ready(&self, ticket: u64) -> Result<()> {
        self.mark_frames_ready_inner(ticket, false).map(|_| ())
    }

    #[cfg(feature = "bench")]
    pub(crate) fn mark_frames_ready_with_timeline_sample(
        &self,
        ticket: u64,
        sample_timeline: bool,
    ) -> Result<Option<Instant>> {
        self.mark_frames_ready_inner(ticket, sample_timeline)
    }

    fn mark_frames_ready_inner(
        &self,
        ticket: u64,
        sample_timeline: bool,
    ) -> Result<Option<Instant>> {
        if self.inner.progress_ring.is_some() {
            let changed = self.publish_progress_frames_ready(ticket)?;
            #[cfg(feature = "bench")]
            let frame_ready_at = (changed && sample_timeline).then(Instant::now);
            #[cfg(not(feature = "bench"))]
            let frame_ready_at = {
                let _ = sample_timeline;
                let _ = changed;
                None
            };
            return Ok(frame_ready_at);
        }

        ensure!(
            self.legacy_driver_state_enabled(),
            "legacy mark_frames_ready without progress ring is disabled in WorkerLocal mode"
        );
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        ensure!(
            !state.protocol.poisoned,
            "v8 Parallel coordinator is poisoned"
        );
        let Some(index) = state
            .legacy
            .tickets
            .iter()
            .position(|entry| entry.assignment.segment_ticket == ticket)
        else {
            poison_locked(&self.inner, &mut state);
            anyhow::bail!("v8 frame-ready event names an unknown ticket")
        };
        if state.legacy.tickets[index].frames_ready {
            return Ok(None);
        }
        state.legacy.tickets[index].frames_ready = true;
        #[cfg(feature = "bench")]
        let frame_ready_at = sample_timeline.then(Instant::now);
        #[cfg(not(feature = "bench"))]
        let frame_ready_at = {
            let _ = sample_timeline;
            None
        };
        #[cfg(feature = "bench")]
        refresh_data_completion_order_hol(&self.inner, &mut state);
        #[cfg(feature = "bench")]
        advance_completion_timeline_prefix(&mut state);
        signal_change(&self.inner, &mut state);

        Ok(frame_ready_at)
    }

    /// Record when a producer begins publishing DATA to the ordered worker
    /// submitter for opt-in diagnostics. This is not a physical-write or
    /// readiness timestamp.
    ///
    /// In `WorkerLocal` mode (`!legacy_driver_state_enabled()`), legacy
    /// `TicketState::data_write_started_at` is intentionally skipped because
    /// `WorkerLocal` uses its own worker-side diagnostics
    /// (`WorkerCriticalPathCollector` / `WorkerLocalDurabilityState` timestamps).
    #[cfg(feature = "bench")]
    pub(crate) fn mark_data_write_started(&self, ticket: u64) -> Result<()> {
        if !self.legacy_driver_state_enabled() {
            return Ok(());
        }
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        ensure!(
            !state.protocol.poisoned,
            "v8 Parallel coordinator is poisoned"
        );
        let Some(index) = state
            .legacy
            .tickets
            .iter()
            .position(|entry| entry.assignment.segment_ticket == ticket)
        else {
            poison_locked(&self.inner, &mut state);
            anyhow::bail!("v8 DATA-write start event names an unknown ticket")
        };
        let frames_ready = match ticket_frames_ready(&self.inner, &state.legacy.tickets[index]) {
            Ok(frames_ready) => frames_ready,
            Err(error) => {
                poison_locked(&self.inner, &mut state);
                return Err(error).context("validate v8 DATA-write frame readiness");
            }
        };
        if !frames_ready
            || state.legacy.tickets[index].data_complete
            || state.legacy.tickets[index].data_write_started_at.is_some()
        {
            poison_locked(&self.inner, &mut state);
            anyhow::bail!("v8 DATA-write start event is invalid for its ticket")
        }
        state.legacy.tickets[index].data_write_started_at = Some(Instant::now());

        Ok(())
    }

    /// Publish one producer's fixed-size digest independently of frame
    /// materialization and DATA I/O completion.
    pub(crate) fn mark_digest_ready(&self, digest: WalV8DigestReady) -> Result<()> {
        self.mark_digest_ready_inner(digest, false).map(|_| ())
    }

    /// Publish a digest before any DATA for this ticket can reach the worker.
    /// Returns the ordered-link CPU time used in eager mode.
    pub(super) fn mark_digest_ready_before_data(&self, digest: WalV8DigestReady) -> Result<u64> {
        self.mark_digest_ready_inner(digest, true)
    }

    fn mark_digest_ready_inner(&self, digest: WalV8DigestReady, before_data: bool) -> Result<u64> {
        if self.inner.progress_ring.is_some() {
            self.publish_progress_digest(digest, before_data)?;
            return Ok(0);
        }

        ensure!(
            self.legacy_driver_state_enabled(),
            "legacy mark_digest_ready without progress ring is disabled in WorkerLocal mode"
        );
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        ensure!(
            !state.protocol.poisoned,
            "v8 Parallel coordinator is poisoned"
        );
        let Some(index) = state
            .legacy
            .tickets
            .iter()
            .position(|entry| entry.assignment.segment_ticket == digest.segment_ticket)
        else {
            poison_locked(&self.inner, &mut state);
            anyhow::bail!("v8 digest-ready event names an unknown ticket")
        };
        let expected_batch_bytes =
            match u64::try_from(state.legacy.tickets[index].plan.logical_batch_bytes) {
                Ok(bytes) => bytes,
                Err(error) => {
                    poison_locked(&self.inner, &mut state);
                    return Err(error.into());
                }
            };
        if digest.segment_incarnation != self.inner.segment_incarnation
            || digest.logical_batch_bytes != expected_batch_bytes
        {
            poison_locked(&self.inner, &mut state);
            anyhow::bail!("v8 digest-ready event does not match its admitted ticket");
        }
        match state.legacy.tickets[index].digest_ready {
            Some(existing) if existing == digest => return Ok(0),
            Some(_) => {
                poison_locked(&self.inner, &mut state);
                anyhow::bail!("conflicting v8 digest-ready event")
            }
            None => {
                state.legacy.tickets[index].digest_ready = Some(digest);
                #[cfg(feature = "bench")]
                if self.inner.hol_diagnostics_enabled.load(Ordering::Acquire)
                    && digest.segment_ticket > state.legacy.folded_ticket_end
                {
                    state.legacy.tickets[index].digest_hol_started_at = Some(Instant::now());
                }
            }
        }
        #[cfg(feature = "bench")]
        let cpu_before = state.legacy.ordered_link_hash_cpu_ns;
        let folded_before = state.legacy.folded_ticket_end;
        let hol_profile: Option<Arc<crate::mem_table::WriteProfile>> = {
            #[cfg(feature = "bench")]
            {
                self.inner
                    .hol_diagnostics_enabled
                    .load(Ordering::Acquire)
                    .then(|| self.inner.profile.load_full())
                    .flatten()
            }
            #[cfg(not(feature = "bench"))]
            {
                None
            }
        };
        if let Err(error) = fold_ready_digests(&self.inner, &mut state, hol_profile.as_deref()) {
            poison_locked(&self.inner, &mut state);
            return Err(error);
        }
        #[cfg(feature = "bench")]
        refresh_data_completion_order_hol(&self.inner, &mut state);
        #[cfg(feature = "bench")]
        advance_completion_timeline_prefix(&mut state);
        #[cfg(feature = "bench")]
        let ordered_link_hash_cpu_ns = state
            .legacy
            .ordered_link_hash_cpu_ns
            .saturating_sub(cpu_before);
        #[cfg(not(feature = "bench"))]
        let ordered_link_hash_cpu_ns = 0;
        signal_change(&self.inner, &mut state);
        // DATA may complete before the producer digest. Only a newly folded
        // digest inside the contiguous ready prefix can unblock durability;
        // hashing in front of unfinished DATA is preparation progress only.
        if state.legacy.folded_ticket_end > folded_before
            && state
                .legacy
                .tickets
                .iter()
                .take_while(|ticket| ticket.is_frontier_ready())
                .any(|ticket| ticket.assignment.segment_ticket >= folded_before)
        {
            signal_durability_progress(&self.inner, &mut state);
        }

        Ok(ordered_link_hash_cpu_ns)
    }

    /// Publish that a submitted DATA write has completed. Frame readiness must
    /// already have been published, while digest readiness can arrive later.
    pub(crate) fn mark_data_complete(&self, ticket: u64) -> Result<()> {
        ensure!(
            self.legacy_driver_state_enabled(),
            "mark_data_complete is disabled in WorkerLocal mode"
        );
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        ensure!(
            !state.protocol.poisoned,
            "v8 Parallel coordinator is poisoned"
        );
        let Some(index) = state
            .legacy
            .tickets
            .iter()
            .position(|entry| entry.assignment.segment_ticket == ticket)
        else {
            poison_locked(&self.inner, &mut state);
            anyhow::bail!("v8 DATA-complete event names an unknown ticket")
        };
        let frames_ready = if let Some(progress_ring) = &self.inner.progress_ring {
            match progress_ring.validate_data_completion(self.inner.segment_incarnation, ticket) {
                Ok(()) => true,
                Err(error) => {
                    poison_locked(&self.inner, &mut state);
                    return Err(error).context("validate v8 DATA completion readiness");
                }
            }
        } else {
            state.legacy.tickets[index].frames_ready
        };
        if !frames_ready {
            poison_locked(&self.inner, &mut state);
            anyhow::bail!("v8 DATA completed before its frames were published ready");
        }
        if state.legacy.tickets[index].data_complete {
            return Ok(());
        }
        state.legacy.tickets[index].data_complete = true;
        #[cfg(feature = "bench")]
        if self
            .inner
            .data_completion_timestamps_enabled
            .load(Ordering::Acquire)
        {
            state.legacy.tickets[index].data_completed_at = Some(Instant::now());
        }
        #[cfg(feature = "bench")]
        refresh_data_completion_order_hol(&self.inner, &mut state);
        #[cfg(feature = "bench")]
        advance_completion_timeline_prefix(&mut state);
        signal_change(&self.inner, &mut state);
        signal_durability_progress(&self.inner, &mut state);

        Ok(())
    }

    /// Publish a worker group's DATA completion atomically so frontier
    /// formation cannot observe a partial completion from one group.
    pub(crate) fn mark_data_group_complete(&self, tickets: Range<u64>) -> Result<()> {
        #[cfg(feature = "bench")]
        {
            self.mark_data_group_complete_inner(tickets, self.capture_data_completion_time(), None)
        }
        #[cfg(not(feature = "bench"))]
        {
            self.mark_data_group_complete_inner(tickets)
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn mark_data_group_complete_with_timeline(
        &self,
        tickets: Range<u64>,
        completion_observed_at: Option<Instant>,
        timeline: Option<crate::wal::parallel_worker::WalWorkerGroupCompletionTimeline>,
    ) -> Result<()> {
        self.mark_data_group_complete_inner(tickets, completion_observed_at, timeline)
    }

    #[inline(always)]
    fn mark_data_group_complete_inner(
        &self,
        tickets: Range<u64>,
        #[cfg(feature = "bench")] completion_observed_at: Option<Instant>,
        #[cfg(feature = "bench")] timeline: Option<
            crate::wal::parallel_worker::WalWorkerGroupCompletionTimeline,
        >,
    ) -> Result<()> {
        ensure!(
            self.legacy_driver_state_enabled(),
            "mark_data_group_complete is disabled in WorkerLocal mode"
        );
        #[cfg(feature = "bench")]
        let timeline_sampled = timeline.is_some();
        #[cfg(feature = "bench")]
        let mut handoff_timeline = timeline.clone();
        #[cfg(feature = "bench")]
        let lock_wait_started = timeline_sampled.then(Instant::now);
        #[cfg(feature = "bench")]
        let lock_wait_cpu_started =
            timeline_sampled.then(crate::wal::v8::digest::thread_cpu_time_ns);
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());

        #[cfg(feature = "bench")]
        let lock_acquired_at = timeline_sampled.then(Instant::now);
        #[cfg(feature = "bench")]
        let lock_acquired_cpu = timeline_sampled.then(crate::wal::v8::digest::thread_cpu_time_ns);
        #[cfg(feature = "bench")]
        let mut v8_prefix_diagnostic_wall_ns = None;
        #[cfg(feature = "bench")]
        let mut v8_prefix_diagnostic_cpu_ns = None;
        #[cfg(feature = "bench")]
        let mut v8_notification_wall_ns = None;
        #[cfg(feature = "bench")]
        let mut v8_notification_cpu_ns = None;

        #[cfg(feature = "bench")]
        if let Some(group) = timeline {
            ensure!(
                !state.protocol.poisoned,
                "v8 Parallel coordinator is poisoned"
            );
            ensure!(
                group.ticket_start < group.ticket_end
                    && group.ticket_start >= state.protocol.durable_ticket_end
                    && group.ticket_end <= state.protocol.next_ticket,
                "v8 completion timeline names an invalid ticket range"
            );
            ensure!(
                group.ticket_start == tickets.start && group.ticket_end == tickets.end,
                "v8 completion timeline ticket range differs from DATA completion"
            );
            ensure!(
                group.request_start <= group.request_id && group.request_id < group.request_end,
                "v8 completion timeline request is outside its group"
            );
            ensure!(
                group.ticket_end > state.legacy.completion_timeline_frontier_ready_end,
                "v8 completion timeline was recorded after its prefix became ready"
            );
            ensure!(
                state.legacy.completion_timeline_samples.len() < self.inner.max_inflight_tickets,
                "v8 completion timeline exceeded the bounded ticket window"
            );
            ensure!(
                !state
                    .legacy
                    .completion_timeline_samples
                    .contains_key(&group.ticket_end),
                "v8 completion timeline duplicates a ticket range"
            );
            let ticket_end = group.ticket_end;
            state.legacy.completion_timeline_samples.insert(
                ticket_end,
                PendingCompletionTimeline {
                    group,
                    reaper_recv_to_data_complete_publish_ns: None,
                    data_complete_lock_wait_wall_ns: None,
                    data_complete_lock_wait_cpu_ns: None,
                    data_complete_lock_hold_wall_ns: None,
                    data_complete_lock_hold_cpu_ns: None,
                    data_complete_prefix_end_before: None,
                    data_complete_prefix_end_after: None,
                    hol_blocker_ticket: None,
                    hol_blocker_frames_ready: None,
                    hol_blocker_digest_folded: None,
                    hol_blocker_data_write_elapsed_ns: None,
                    prefix_ready_at: None,
                },
            );
            advance_completion_timeline_prefix(&mut state);
        }

        let applied = match apply_data_group_completion_locked(
            &self.inner,
            &mut state,
            &tickets,
            #[cfg(feature = "bench")]
            timeline_sampled,
            #[cfg(feature = "bench")]
            completion_observed_at,
        ) {
            Ok(applied) => applied,
            Err(error) => {
                poison_locked(&self.inner, &mut state);
                return Err(error);
            }
        };
        if !applied.changed {
            return Ok(());
        }

        #[cfg(feature = "bench")]
        let prefix_diagnostic_started_at = timeline_sampled.then(Instant::now);
        #[cfg(feature = "bench")]
        let prefix_diagnostic_started_cpu =
            timeline_sampled.then(crate::wal::v8::digest::thread_cpu_time_ns);
        #[cfg(feature = "bench")]
        let data_complete_published_at = timeline_sampled.then(Instant::now);
        #[cfg(feature = "bench")]
        let data_complete_published_monotonic_ns =
            timeline_sampled.then(crate::mem_table::benchmark_monotonic_ns);
        #[cfg(feature = "bench")]
        let data_complete_prefix_end_after =
            timeline_sampled.then(|| data_complete_prefix_end(&state));
        #[cfg(feature = "bench")]
        let blocker_observed_at = timeline_sampled.then(Instant::now);
        #[cfg(feature = "bench")]
        let hol_blocker = timeline_sampled.then(|| {
            state
                .legacy
                .tickets
                .iter()
                .find(|entry| !entry.data_complete)
                .map(|entry| {
                    (
                        entry.assignment.segment_ticket,
                        entry.frames_ready,
                        entry.prefix_digest_after.is_some(),
                        entry.data_write_started_at.map(|started_at| {
                            blocker_observed_at
                                .expect("sampled blocker timestamp exists")
                                .saturating_duration_since(started_at)
                                .as_nanos()
                                .min(u64::MAX as u128) as u64
                        }),
                    )
                })
        });

        #[cfg(feature = "bench")]
        refresh_data_completion_order_hol(&self.inner, &mut state);
        #[cfg(feature = "bench")]
        advance_completion_timeline_prefix(&mut state);
        #[cfg(feature = "bench")]
        if timeline_sampled {
            v8_prefix_diagnostic_wall_ns = Some(
                completion_timeline_duration_ns(prefix_diagnostic_started_at, Some(Instant::now()))
                    .unwrap_or_default(),
            );
            v8_prefix_diagnostic_cpu_ns = Some(
                crate::wal::v8::digest::thread_cpu_time_ns()
                    .saturating_sub(prefix_diagnostic_started_cpu.unwrap_or_default()),
            );
        }
        #[cfg(feature = "bench")]
        let notification_started_at = timeline_sampled.then(Instant::now);
        #[cfg(feature = "bench")]
        let notification_started_cpu =
            timeline_sampled.then(crate::wal::v8::digest::thread_cpu_time_ns);
        signal_change(&self.inner, &mut state);
        signal_durability_progress(&self.inner, &mut state);
        #[cfg(feature = "bench")]
        if timeline_sampled {
            v8_notification_wall_ns = Some(
                completion_timeline_duration_ns(notification_started_at, Some(Instant::now()))
                    .unwrap_or_default(),
            );
            v8_notification_cpu_ns = Some(
                crate::wal::v8::digest::thread_cpu_time_ns()
                    .saturating_sub(notification_started_cpu.unwrap_or_default()),
            );
        }

        #[cfg(feature = "bench")]
        if timeline_sampled {
            let lock_hold_snapshot_at = Instant::now();
            let lock_hold_snapshot_cpu = crate::wal::v8::digest::thread_cpu_time_ns();
            let lock_wait_wall_ns =
                completion_timeline_duration_ns(lock_wait_started, lock_acquired_at)
                    .unwrap_or_default();
            let lock_wait_cpu_ns = lock_acquired_cpu
                .zip(lock_wait_cpu_started)
                .map(|(end, start)| end.saturating_sub(start))
                .unwrap_or_default();
            let ticket_end = tickets.end;
            let pending = state
                .legacy
                .completion_timeline_samples
                .get_mut(&ticket_end)
                .context("sampled DATA completion timeline disappeared")?;
            let reaper_recv_at = pending.group.reaper_recv_at;
            pending.data_complete_lock_wait_wall_ns = Some(lock_wait_wall_ns);
            pending.data_complete_lock_wait_cpu_ns = Some(lock_wait_cpu_ns);
            pending.data_complete_lock_hold_wall_ns = Some(
                completion_timeline_duration_ns(lock_acquired_at, Some(lock_hold_snapshot_at))
                    .unwrap_or_default(),
            );
            pending.data_complete_lock_hold_cpu_ns =
                Some(lock_hold_snapshot_cpu.saturating_sub(lock_acquired_cpu.unwrap_or_default()));
            pending.data_complete_prefix_end_before = applied.prefix_end_before;
            pending.data_complete_prefix_end_after = data_complete_prefix_end_after;
            if let Some(published_at) = data_complete_published_at {
                pending.reaper_recv_to_data_complete_publish_ns = Some(
                    completion_timeline_duration_ns(reaper_recv_at, Some(published_at))
                        .unwrap_or_default(),
                );
            }
            if let Some((ticket, frames_ready, digest_folded, write_elapsed_ns)) =
                hol_blocker.flatten()
            {
                pending.hol_blocker_ticket = Some(ticket);
                pending.hol_blocker_frames_ready = Some(frames_ready);
                pending.hol_blocker_digest_folded = Some(digest_folded);
                pending.hol_blocker_data_write_elapsed_ns = write_elapsed_ns;
            }
        }

        #[cfg(feature = "bench")]
        let lock_hold_finished_at = timeline_sampled.then(Instant::now);
        #[cfg(feature = "bench")]
        let lock_hold_finished_cpu =
            timeline_sampled.then(crate::wal::v8::digest::thread_cpu_time_ns);

        #[cfg(feature = "bench")]
        if let Some(timeline) = handoff_timeline.as_mut() {
            timeline.data_complete_published_at = data_complete_published_at;
            timeline.data_complete_published_monotonic_ns = data_complete_published_monotonic_ns;
            timeline.data_complete_prefix_end_before = applied.prefix_end_before;
            timeline.data_complete_prefix_end_after = data_complete_prefix_end_after;
            timeline.hol_blocker_ticket = hol_blocker.flatten().map(|(ticket, _, _, _)| ticket);
        }

        drop(state);
        #[cfg(feature = "bench")]
        if let (Some(timeline), true) = (handoff_timeline.as_mut(), timeline_sampled) {
            timeline.publication_phases = Some(crate::mem_table::WalCompletionPublicationPhases {
                v8_coordinator_state_lock_wait_wall_ns: Some(
                    completion_timeline_duration_ns(lock_wait_started, lock_acquired_at)
                        .unwrap_or_default(),
                ),
                v8_coordinator_state_lock_wait_cpu_ns: Some(
                    lock_acquired_cpu
                        .unwrap_or_default()
                        .saturating_sub(lock_wait_cpu_started.unwrap_or_default()),
                ),
                v8_ticket_lookup_wall_ns: applied.ticket_lookup_wall_ns,
                v8_ticket_lookup_cpu_ns: applied.ticket_lookup_cpu_ns,
                v8_ticket_lookup_entries_scanned: applied.ticket_lookup_entries_scanned,
                v8_ticket_validation_wall_ns: applied.ticket_validation_wall_ns,
                v8_ticket_validation_cpu_ns: applied.ticket_validation_cpu_ns,
                v8_data_complete_mark_wall_ns: applied.mark_wall_ns,
                v8_data_complete_mark_cpu_ns: applied.mark_cpu_ns,
                v8_prefix_diagnostic_wall_ns,
                v8_prefix_diagnostic_cpu_ns,
                v8_notification_wall_ns,
                v8_notification_cpu_ns,
                v8_notification_calls: Some(2),
                v8_coordinator_state_lock_hold_wall_ns: Some(
                    completion_timeline_duration_ns(lock_acquired_at, lock_hold_finished_at)
                        .unwrap_or_default(),
                ),
                v8_coordinator_state_lock_hold_cpu_ns: Some(
                    lock_hold_finished_cpu
                        .unwrap_or_default()
                        .saturating_sub(lock_acquired_cpu.unwrap_or_default()),
                ),
                ..Default::default()
            });
        }

        #[cfg(feature = "bench")]
        if let (Some(profile), Some(timeline)) = (self.inner.profile.load_full(), handoff_timeline)
            && let Some(observation) =
                crate::wal::parallel_worker::WalSyncProgress::handoff_observation(&timeline)
        {
            profile.record_wal_completion_handoff_timeline(observation);
        }

        Ok(())
    }

    /// Reserve a physical tail slot for the next FRONTIER. Admission after this
    /// call allocates DATA after the marker, even if the selected prefix's
    /// earlier DATA is still awaiting a sync.
    pub(crate) fn reserve_frontier(&self, ticket_end: u64) -> Result<WalV8FrontierReservation> {
        self.reserve_frontier_with(ticket_end, |_| Ok(()))
    }

    /// Reserve a frontier and publish its physical offset to the DATA
    /// submitter before another admission can allocate beyond that marker.
    pub(crate) fn reserve_frontier_with<F>(
        &self,
        ticket_end: u64,
        publish: F,
    ) -> Result<WalV8FrontierReservation>
    where
        F: FnOnce(WalV8FrontierReservation) -> Result<()>,
    {
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        let alloc = AllocatorStateGuard::new(&self.inner, self.inner.allocator.lock());
        self.reserve_frontier_with_locked(&mut state, alloc, ticket_end, publish)
    }

    /// Non-blocking variant of `reserve_frontier_with` for Worker-embedded
    /// durability scheduling (RFC 033 U2.2b): returns `Ok(None)` if the
    /// coordinator state lock is contended so the Worker never blocks CQE
    /// reaping.
    #[allow(dead_code)]
    pub(crate) fn try_reserve_frontier_with<F>(
        &self,
        ticket_end: u64,
        publish: F,
    ) -> Result<Option<WalV8FrontierReservation>>
    where
        F: FnOnce(WalV8FrontierReservation) -> Result<()>,
    {
        let Some(mut state) = self.try_lock_state_for_worker() else {
            return Ok(None);
        };
        let Some(alloc) = self.try_lock_allocator_for_worker() else {
            return Ok(None);
        };
        self.reserve_frontier_with_locked(&mut state, alloc, ticket_end, publish)
            .map(Some)
    }

    fn reserve_frontier_with_locked<F>(
        &self,
        state: &mut DurabilityStateGuard<'_>,
        mut alloc: AllocatorStateGuard<'_>,
        ticket_end: u64,
        publish: F,
    ) -> Result<WalV8FrontierReservation>
    where
        F: FnOnce(WalV8FrontierReservation) -> Result<()>,
    {
        ensure!(
            self.legacy_driver_state_enabled(),
            "reserve_frontier is disabled in WorkerLocal mode"
        );
        ensure!(
            !state.protocol.poisoned,
            "v8 Parallel coordinator is poisoned"
        );
        ensure!(!alloc.poisoned, "v8 Parallel coordinator is poisoned");
        ensure!(
            alloc.pending_frontiers.len() < alloc.max_pending_frontiers,
            "v8 FRONTIER cycle is already in progress"
        );
        ensure!(
            ticket_end > alloc.reserved_ticket_end,
            "v8 FRONTIER does not advance the reserved ticket boundary"
        );
        ensure!(
            ticket_end >= alloc.reserved_frontier_floor,
            "v8 FRONTIER does not cover DATA allocated before its predecessor"
        );
        let ticket_count = usize::try_from(ticket_end - state.protocol.durable_ticket_end)
            .context("v8 FRONTIER ticket count exceeds usize")?;
        let ready = if let Some(cursor) = state.legacy.ready_cursor {
            let within_cursor = ticket_end <= cursor.ticket_end;
            if within_cursor
                && !state
                    .legacy
                    .tickets
                    .get(ticket_count - 1)
                    .is_some_and(|entry| entry.assignment.segment_ticket == ticket_end - 1)
            {
                alloc.poisoned = true;
                drop(alloc);
                poison_locked(&self.inner, state);
                anyhow::bail!("v8 FRONTIER ticket does not match the validated prefix");
            }
            within_cursor
        } else {
            let mut ready_count = 0;
            for entry in &state.legacy.tickets {
                match ticket_is_frontier_ready(&self.inner, entry) {
                    Ok(true) => ready_count += 1,
                    Ok(false) => break,
                    Err(error) => {
                        alloc.poisoned = true;
                        drop(alloc);
                        poison_locked(&self.inner, state);
                        return Err(error).context("validate v8 FRONTIER readiness");
                    }
                }
            }
            ticket_count <= ready_count
        };
        if !ready {
            drop(alloc);
            anyhow::bail!("v8 FRONTIER extends past the contiguous completed ticket prefix");
        }
        let Some(prefix_digest) = state
            .legacy
            .tickets
            .get(ticket_count - 1)
            .and_then(|ticket| ticket.prefix_digest_after)
        else {
            alloc.poisoned = true;
            drop(alloc);
            poison_locked(&self.inner, state);
            anyhow::bail!("v8 FRONTIER prefix digest was not folded in ticket order");
        };
        let reservation =
            alloc.reserve_frontier_frame(ticket_end, prefix_digest, self.inner.max_file_size)?;
        self.inner
            .placed_end_offset
            .fetch_max(alloc.next_data_offset, Ordering::Release);
        self.inner.admitted_end_offset.store(
            alloc
                .next_data_offset
                .saturating_add(alloc.unplaced_data_bytes),
            Ordering::Release,
        );
        if let Err(error) = publish(reservation) {
            alloc.poisoned = true;
            drop(alloc);
            poison_locked(&self.inner, state);
            return Err(error).context("publish v8 FRONTIER offset to DATA submitter");
        }
        drop(alloc);
        signal_change(&self.inner, state);

        Ok(reservation)
    }

    /// Non-blocking `FRONTIER` reservation driven directly by a Worker-validated
    /// `ValidatedReadyPrefix` (RFC 034 U4.1b/U4.2), locking only the minimal
    /// `FrontierAllocatorState` without acquiring `CoordinatorState`.
    pub(crate) fn try_reserve_frontier_with_validated_prefix<F>(
        &self,
        prefix: super::worker_durability::ValidatedReadyPrefix,
        publish: F,
    ) -> Result<Option<WalV8FrontierReservation>>
    where
        F: FnOnce(WalV8FrontierReservation) -> Result<()>,
    {
        let Some(mut alloc) = self.try_lock_allocator_for_worker() else {
            return Ok(None);
        };
        ensure!(!alloc.poisoned, "v8 Parallel coordinator is poisoned");
        ensure!(
            alloc.pending_frontiers.len() < alloc.max_pending_frontiers,
            "v8 FRONTIER cycle is already in progress"
        );
        if prefix.segment_incarnation != self.inner.segment_incarnation
            || prefix.ticket_start != alloc.reserved_ticket_end
            || prefix.ticket_end <= alloc.reserved_ticket_end
            || prefix.ticket_end < alloc.reserved_frontier_floor
            || prefix.ticket_end > alloc.placed_ticket_end
        {
            alloc.poisoned = true;
            drop(alloc);
            self.poison();
            anyhow::bail!("v8 ValidatedReadyPrefix does not match coordinator bounds");
        }
        let reservation = alloc.reserve_frontier_frame(
            prefix.ticket_end,
            prefix.prefix_digest,
            self.inner.max_file_size,
        )?;
        self.inner
            .placed_end_offset
            .fetch_max(alloc.next_data_offset, Ordering::Release);
        self.inner.admitted_end_offset.store(
            alloc
                .next_data_offset
                .saturating_add(alloc.unplaced_data_bytes),
            Ordering::Release,
        );
        if let Err(error) = publish(reservation) {
            alloc.poisoned = true;
            drop(alloc);
            self.poison();
            return Err(error).context("publish v8 FRONTIER offset to DATA submitter");
        }
        Ok(Some(reservation))
    }

    /// Publish a FRONTIER only after its write and the covering WAL sync have
    /// succeeded. The caller must disarm the covered producer guards next.
    pub(crate) fn publish_durable_frontier(
        &self,
        reservation: WalV8FrontierReservation,
    ) -> Result<()> {
        self.publish_durable_frontier_with_metrics(reservation, false)
            .map(|_| ())
    }

    #[cfg(feature = "bench")]
    pub(crate) fn publish_durable_frontier_sampled(
        &self,
        reservation: WalV8FrontierReservation,
    ) -> Result<WalV8DurabilityPublishMetrics> {
        self.publish_durable_frontier_with_metrics(reservation, true)
    }

    /// Publish a FRONTIER reserved from a Worker-validated `ValidatedReadyPrefix`
    /// (RFC 034 U4.1b), retiring the prefix without scanning `state.legacy.tickets` for
    /// `data_complete` or `prefix_digest_after`.
    pub(crate) fn publish_durable_frontier_with_validated_prefix(
        &self,
        reservation: WalV8FrontierReservation,
        prefix: super::worker_durability::ValidatedReadyPrefix,
    ) -> Result<()> {
        self.publish_durable_frontier_with_validated_prefix_metrics(reservation, prefix, false)
            .map(|_| ())
    }

    #[cfg(feature = "bench")]
    pub(crate) fn publish_durable_frontier_with_validated_prefix_sampled(
        &self,
        reservation: WalV8FrontierReservation,
        prefix: super::worker_durability::ValidatedReadyPrefix,
    ) -> Result<WalV8DurabilityPublishMetrics> {
        self.publish_durable_frontier_with_validated_prefix_metrics(reservation, prefix, true)
    }

    pub(crate) fn publish_durable_frontier_with_validated_prefix_metrics(
        &self,
        reservation: WalV8FrontierReservation,
        prefix: super::worker_durability::ValidatedReadyPrefix,
        sample: bool,
    ) -> Result<WalV8DurabilityPublishMetrics> {
        self.publish_durable_frontier_with_validated_prefix_metrics_impl(
            reservation,
            prefix,
            sample,
            #[cfg(feature = "bench")]
            None::<fn(Instant)>,
        )
    }

    #[cfg(feature = "bench")]
    pub(crate) fn publish_durable_frontier_with_validated_prefix_metrics_and_hook(
        &self,
        reservation: WalV8FrontierReservation,
        prefix: super::worker_durability::ValidatedReadyPrefix,
        sample: bool,
        on_durable_publish: Option<impl FnOnce(Instant)>,
    ) -> Result<WalV8DurabilityPublishMetrics> {
        self.publish_durable_frontier_with_validated_prefix_metrics_impl(
            reservation,
            prefix,
            sample,
            on_durable_publish,
        )
    }

    fn publish_durable_frontier_with_validated_prefix_metrics_impl(
        &self,
        reservation: WalV8FrontierReservation,
        prefix: super::worker_durability::ValidatedReadyPrefix,
        sample: bool,
        #[cfg(feature = "bench")] on_durable_publish: Option<impl FnOnce(Instant)>,
    ) -> Result<WalV8DurabilityPublishMetrics> {
        #[cfg(feature = "bench")]
        let publish_started = sample.then(Instant::now);
        #[cfg(feature = "bench")]
        let publish_cpu_started = sample.then(super::digest::thread_cpu_time_ns);
        #[cfg(feature = "bench")]
        let lock_wait_started = sample.then(Instant::now);
        #[cfg(feature = "bench")]
        let lock_wait_cpu_started = sample.then(super::digest::thread_cpu_time_ns);
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        #[cfg(feature = "bench")]
        let lock_acquired_at = sample.then(Instant::now);
        #[cfg(feature = "bench")]
        let coordinator_lock_wait_ns = lock_acquired_at
            .zip(lock_wait_started)
            .map(|(acquired, started)| {
                acquired
                    .saturating_duration_since(started)
                    .as_nanos()
                    .min(u64::MAX as u128) as u64
            })
            .unwrap_or_default();
        #[cfg(feature = "bench")]
        let coordinator_lock_wait_cpu_ns = lock_wait_cpu_started
            .map(|started| super::digest::thread_cpu_time_ns().saturating_sub(started))
            .unwrap_or_default();
        ensure!(
            !state.protocol.poisoned,
            "v8 Parallel coordinator is poisoned"
        );
        let Some(ticket_span) = reservation
            .ticket_end
            .checked_sub(state.protocol.durable_ticket_end)
        else {
            poison_locked(&self.inner, &mut state);
            anyhow::bail!("v8 durable FRONTIER moves the ticket boundary backwards");
        };
        let ticket_count = match usize::try_from(ticket_span) {
            Ok(count) => count,
            Err(error) => {
                poison_locked(&self.inner, &mut state);
                return Err(error.into());
            }
        };
        let Some(frontier_end) = reservation.frame_offset.checked_add(FRAME_LEN_U64) else {
            poison_locked(&self.inner, &mut state);
            anyhow::bail!("v8 durable FRONTIER end overflows");
        };
        let prepared = prepare_validated_prefix_retirement(
            &self.inner,
            &state,
            reservation,
            frontier_end,
            ticket_count,
            prefix,
        );
        let prepared = commit_prepared_frontier_retirement(
            &self.inner,
            &mut state,
            reservation,
            frontier_end,
            prepared,
        )?;
        state.resources.outstanding_batch_tickets -= prepared.batch_ticket_count;
        self.inner
            .outstanding_batch_tickets_atomic
            .fetch_sub(prepared.batch_ticket_count, Ordering::Release);
        if self.legacy_driver_state_enabled() {
            for _ in 0..prepared.ticket_count {
                let _ = state.legacy.tickets.pop_front();
            }
            debug_assert_eq!(
                state.resources.outstanding_batch_tickets,
                state
                    .legacy
                    .tickets
                    .iter()
                    .filter(|ticket| ticket.plan.write_class == WalV8WriteClass::Batch)
                    .count(),
                "outstanding_batch_tickets out of sync after validated-prefix retirement"
            );
            if let Some(cursor) = &mut state.legacy.ready_cursor
                && cursor.ticket_end < reservation.ticket_end
            {
                cursor.ticket_end = reservation.ticket_end;
                #[cfg(feature = "bench")]
                {
                    cursor.data_bytes = 0;
                }
            }
            // Keep Coordinator's folded watermark monotonic with durable publication
            // so `durable_ticket_end <= ready_cursor.ticket_end <= folded_ticket_end`
            // holds when legacy driver state is enabled.
            if state.legacy.folded_ticket_end < reservation.ticket_end {
                state.legacy.folded_ticket_end = reservation.ticket_end;
                state.legacy.folded_prefix_digest = reservation.prefix_digest;
            }
        } else {
            debug_assert!(state.legacy.tickets.is_empty());
        }
        self.finish_durable_publish_locked(
            state,
            reservation,
            ticket_span,
            prepared.reserved_bytes,
            sample,
            #[cfg(feature = "bench")]
            publish_started,
            #[cfg(feature = "bench")]
            publish_cpu_started,
            #[cfg(feature = "bench")]
            lock_acquired_at,
            #[cfg(feature = "bench")]
            coordinator_lock_wait_ns,
            #[cfg(feature = "bench")]
            coordinator_lock_wait_cpu_ns,
            #[cfg(feature = "bench")]
            on_durable_publish,
        )
    }

    pub(crate) fn publish_durable_frontier_with_metrics(
        &self,
        reservation: WalV8FrontierReservation,
        sample: bool,
    ) -> Result<WalV8DurabilityPublishMetrics> {
        self.publish_durable_frontier_with_metrics_impl(
            reservation,
            sample,
            #[cfg(feature = "bench")]
            None::<fn(Instant)>,
        )
    }

    #[cfg(feature = "bench")]
    pub(crate) fn publish_durable_frontier_with_metrics_and_hook(
        &self,
        reservation: WalV8FrontierReservation,
        sample: bool,
        on_durable_publish: Option<impl FnOnce(Instant)>,
    ) -> Result<WalV8DurabilityPublishMetrics> {
        self.publish_durable_frontier_with_metrics_impl(reservation, sample, on_durable_publish)
    }

    fn publish_durable_frontier_with_metrics_impl(
        &self,
        reservation: WalV8FrontierReservation,
        sample: bool,
        #[cfg(feature = "bench")] on_durable_publish: Option<impl FnOnce(Instant)>,
    ) -> Result<WalV8DurabilityPublishMetrics> {
        ensure!(
            self.legacy_driver_state_enabled(),
            "publish_durable_frontier is disabled in WorkerLocal mode"
        );
        #[cfg(feature = "bench")]
        let publish_started = sample.then(Instant::now);
        #[cfg(feature = "bench")]
        let publish_cpu_started = sample.then(super::digest::thread_cpu_time_ns);
        #[cfg(feature = "bench")]
        let lock_wait_started = sample.then(Instant::now);
        #[cfg(feature = "bench")]
        let lock_wait_cpu_started = sample.then(super::digest::thread_cpu_time_ns);
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        #[cfg(feature = "bench")]
        let lock_acquired_at = sample.then(Instant::now);
        #[cfg(feature = "bench")]
        let coordinator_lock_wait_ns = lock_acquired_at
            .zip(lock_wait_started)
            .map(|(acquired, started)| {
                acquired
                    .saturating_duration_since(started)
                    .as_nanos()
                    .min(u64::MAX as u128) as u64
            })
            .unwrap_or_default();
        #[cfg(feature = "bench")]
        let coordinator_lock_wait_cpu_ns = lock_wait_cpu_started
            .map(|started| super::digest::thread_cpu_time_ns().saturating_sub(started))
            .unwrap_or_default();
        ensure!(
            !state.protocol.poisoned,
            "v8 Parallel coordinator is poisoned"
        );
        let Some(ticket_span) = reservation
            .ticket_end
            .checked_sub(state.protocol.durable_ticket_end)
        else {
            poison_locked(&self.inner, &mut state);
            anyhow::bail!("v8 durable FRONTIER moves the ticket boundary backwards");
        };
        let ticket_count = match usize::try_from(ticket_span) {
            Ok(count) => count,
            Err(error) => {
                poison_locked(&self.inner, &mut state);
                return Err(error.into());
            }
        };
        let Some(frontier_end) = reservation.frame_offset.checked_add(FRAME_LEN_U64) else {
            poison_locked(&self.inner, &mut state);
            anyhow::bail!("v8 durable FRONTIER end overflows");
        };
        let prepared =
            prepare_legacy_retirement(&self.inner, &state, reservation, frontier_end, ticket_count);
        let prepared = commit_prepared_frontier_retirement(
            &self.inner,
            &mut state,
            reservation,
            frontier_end,
            prepared,
        )?;
        for _ in 0..prepared.ticket_count {
            let _ = state.legacy.tickets.pop_front();
        }
        state.resources.outstanding_batch_tickets = prepared.next_outstanding_batch_tickets;
        if prepared.retired_batch_tickets > 0 {
            self.inner
                .outstanding_batch_tickets_atomic
                .fetch_sub(prepared.retired_batch_tickets, Ordering::Release);
        }
        debug_assert_eq!(
            state.resources.outstanding_batch_tickets,
            state
                .legacy
                .tickets
                .iter()
                .filter(|ticket| ticket.plan.write_class == WalV8WriteClass::Batch)
                .count(),
            "outstanding_batch_tickets out of sync after retirement"
        );
        #[cfg(feature = "bench")]
        if let (Some(cursor), Some(data_bytes)) = (
            &mut state.legacy.ready_cursor,
            prepared.remaining_ready_data_bytes,
        ) {
            cursor.data_bytes = data_bytes;
        }
        self.finish_durable_publish_locked(
            state,
            reservation,
            ticket_span,
            prepared.prefix_reserved_bytes,
            sample,
            #[cfg(feature = "bench")]
            publish_started,
            #[cfg(feature = "bench")]
            publish_cpu_started,
            #[cfg(feature = "bench")]
            lock_acquired_at,
            #[cfg(feature = "bench")]
            coordinator_lock_wait_ns,
            #[cfg(feature = "bench")]
            coordinator_lock_wait_cpu_ns,
            #[cfg(feature = "bench")]
            on_durable_publish,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_durable_publish_locked(
        &self,
        mut state: DurabilityStateGuard<'_>,
        reservation: WalV8FrontierReservation,
        ticket_span: u64,
        prefix_reserved_bytes: u64,
        sample: bool,
        #[cfg(feature = "bench")] publish_started: Option<Instant>,
        #[cfg(feature = "bench")] publish_cpu_started: Option<u64>,
        #[cfg(feature = "bench")] lock_acquired_at: Option<Instant>,
        #[cfg(feature = "bench")] coordinator_lock_wait_ns: u64,
        #[cfg(feature = "bench")] coordinator_lock_wait_cpu_ns: u64,
        #[cfg(feature = "bench")] on_durable_publish: Option<impl FnOnce(Instant)>,
    ) -> Result<WalV8DurabilityPublishMetrics> {
        #[cfg(not(feature = "bench"))]
        let _ = ticket_span;
        state.resources.reserved_bytes -= prefix_reserved_bytes;
        let retired_tickets = usize::try_from(
            reservation
                .ticket_end
                .saturating_sub(state.protocol.durable_ticket_end),
        )
        .expect("retired ticket count must fit in usize");
        state.release_credit_atomic(retired_tickets, prefix_reserved_bytes);
        #[cfg(feature = "bench")]
        let durable_ticket_start = state.protocol.durable_ticket_end;
        state.protocol.durable_ticket_end = reservation.ticket_end;
        state.protocol.durable_prefix_digest = reservation.prefix_digest;
        let current_inflight = state.protocol.inflight_tickets();
        debug_assert!(current_inflight <= self.inner.max_inflight_tickets);
        if self.legacy_driver_state_enabled() {
            state.legacy.last_frontier_ticket_end = reservation.preceding_ticket_end;
            debug_assert_eq!(state.legacy.tickets.len(), current_inflight);
        } else {
            debug_assert!(state.legacy.tickets.is_empty());
        }
        self.inner
            .inflight_tickets
            .store(current_inflight, Ordering::Release);
        #[cfg(feature = "bench")]
        {
            self.inner
                .max_inflight_tickets_observed
                .fetch_max(current_inflight, Ordering::Relaxed);
            if let Some(profile) = self.inner.profile.load().as_ref() {
                let current_u64 = current_inflight as u64;
                profile.record_v8_credit_occupancy(
                    self.inner.credit_tickets_in_use(),
                    current_inflight,
                );
                profile
                    .wal_v8_inflight_tickets_max
                    .fetch_max(current_u64, Ordering::Relaxed);
                profile
                    .wal_v8_inflight_tickets_event_sampled_occupancy_sum
                    .fetch_add(current_u64, Ordering::Relaxed);
                profile
                    .wal_v8_inflight_tickets_event_sampled_occupancy_samples
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        #[cfg(feature = "bench")]
        let durable_published_at = Instant::now();
        #[cfg(feature = "bench")]
        if let Some(callback) = on_durable_publish {
            let hook_started = Instant::now();
            callback(durable_published_at);
            let hook_ns = hook_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            if let Some(profile) = self.inner.profile.load().as_ref() {
                profile.record_wal_v8_durability_cycle_trace_hook_ns(hook_ns);
            }
        }
        self.inner
            .durable_ticket_end_atomic
            .store(reservation.ticket_end, Ordering::Release);
        #[cfg(feature = "bench")]
        if let Some(profile) = self.inner.profile.load().as_ref() {
            profile.record_commit_order_frontier_published(
                durable_ticket_start,
                reservation.ticket_end,
            );
            let every = profile.wal_v8_durability_sample_every();
            if every > 0 {
                let first_sample_end = state
                    .protocol
                    .durable_ticket_end
                    .checked_sub(ticket_span)
                    .and_then(|previous_end| previous_end.checked_div(every))
                    .and_then(|sample| sample.checked_add(1))
                    .and_then(|sample| sample.checked_mul(every));
                if let Some(mut sample_end) = first_sample_end {
                    while sample_end <= reservation.ticket_end {
                        state
                            .protocol
                            .durable_publish_sample_timestamps
                            .insert(sample_end, durable_published_at);
                        sample_end = match sample_end.checked_add(every) {
                            Some(next) => next,
                            None => break,
                        };
                    }
                }
                while state.protocol.durable_publish_sample_timestamps.len() > 4096 {
                    let Some(oldest) = state
                        .protocol
                        .durable_publish_sample_timestamps
                        .first_key_value()
                        .map(|(ticket_end, _)| *ticket_end)
                    else {
                        break;
                    };
                    state
                        .protocol
                        .durable_publish_sample_timestamps
                        .remove(&oldest);
                }
            }
        }
        #[cfg(feature = "bench")]
        let covered_timeline_samples = if self.legacy_driver_state_enabled()
            && !state.legacy.completion_timeline_samples.is_empty()
        {
            let covered_ends = state
                .legacy
                .completion_timeline_samples
                .range(..=reservation.ticket_end)
                .map(|(ticket_end, _)| *ticket_end)
                .collect::<Vec<_>>();
            covered_ends
                .into_iter()
                .filter_map(|ticket_end| {
                    state.legacy.completion_timeline_samples.remove(&ticket_end)
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        #[cfg(feature = "bench")]
        let wake_started = sample.then(Instant::now);
        #[cfg(feature = "bench")]
        let coordinator_state_update_ns = wake_started
            .zip(lock_acquired_at)
            .map(|(wake, acquired)| {
                wake.saturating_duration_since(acquired)
                    .as_nanos()
                    .min(u64::MAX as u128) as u64
            })
            .unwrap_or_default();
        #[cfg(feature = "bench")]
        let wake_scope = crate::wal::worker_cpu::enter(|s| &mut s.wakeup);
        signal_change(&self.inner, &mut state);
        signal_durability_progress(&self.inner, &mut state);
        #[cfg(feature = "bench")]
        let followers_waiting = state.protocol.durability_driver_waiters;
        #[cfg(feature = "bench")]
        let notify_started = sample.then(Instant::now);
        if state
            .protocol
            .follower_waiters
            .first()
            .is_some_and(|((end, _), _)| *end <= state.protocol.durable_ticket_end)
        {
            #[cfg(test)]
            {
                state.protocol.publish_notify_all_count += 1;
            }
            let _notified = notify_covered_followers(&self.inner, &mut state);
            #[cfg(feature = "bench")]
            if _notified > 0
                && let Some(profile) = self.inner.profile.load().as_ref()
                && profile.wal_v8_durability_sample_every() > 0
            {
                use crate::mem_table::WalV8AcquireCounter as Counter;
                profile.record_wal_v8_acquire(Counter::TargetedPublishCycles, 1);
                profile.record_wal_v8_acquire(Counter::TargetedPublishWakeups, _notified);
            }
        } else if state.protocol.durability_driver_waiters > 0 {
            #[cfg(test)]
            {
                state.protocol.publish_notify_skipped_count += 1;
            }
            #[cfg(feature = "bench")]
            if let Some(profile) = self.inner.profile.load().as_ref()
                && profile.wal_v8_durability_sample_every() > 0
            {
                profile.record_wal_v8_publish_notify_skipped();
            }
        }
        #[cfg(feature = "bench")]
        let notify_all_wall_ns = notify_started
            .map(|started| started.elapsed().as_nanos().min(u64::MAX as u128) as u64)
            .unwrap_or_default();
        drop(state);
        #[cfg(feature = "bench")]
        drop(wake_scope);
        #[cfg(feature = "bench")]
        let coordinator_wake_ns = wake_started
            .map(|started| started.elapsed().as_nanos().min(u64::MAX as u128) as u64)
            .unwrap_or_default();

        #[cfg(feature = "bench")]
        if let Some(profile) = self.inner.profile.load_full() {
            for sample in covered_timeline_samples {
                let Some(prefix_ready_at) = sample.prefix_ready_at else {
                    continue;
                };
                let group = sample.group;
                let Some(submit_to_cqe_observed_ns) =
                    completion_timeline_duration_ns(group.sqe_submitted_at, group.cqe_observed_at)
                else {
                    continue;
                };
                let Some(cqe_observed_to_group_finished_ns) =
                    completion_timeline_duration_ns(group.cqe_observed_at, group.group_finished_at)
                else {
                    continue;
                };
                let Some(group_finished_to_result_send_start_ns) = completion_timeline_duration_ns(
                    group.group_finished_at,
                    group.result_send_started_at,
                ) else {
                    continue;
                };
                let Some(result_send_to_reaper_ns) = completion_timeline_duration_ns(
                    group.result_send_started_at,
                    group.reaper_recv_at,
                ) else {
                    continue;
                };
                let Some(reaper_to_prefix_ready_ns) =
                    completion_timeline_duration_ns(group.reaper_recv_at, Some(prefix_ready_at))
                else {
                    continue;
                };
                let Some(prefix_ready_to_durable_ns) = completion_timeline_duration_ns(
                    Some(prefix_ready_at),
                    Some(durable_published_at),
                ) else {
                    continue;
                };
                let observation = crate::mem_table::WalV8CompletionTimelineObservation {
                    group_id: group.group_id,
                    ticket_start: group.ticket_start,
                    ticket_end: group.ticket_end,
                    worker_tid: group.worker_tid,
                    request_id: group.request_id,
                    request_start: group.request_start,
                    request_end: group.request_end,
                    submit_to_cqe_observed_ns,
                    cqe_observed_monotonic_ns: group.cqe_observed_monotonic_ns,
                    group_finished_monotonic_ns: group.group_finished_monotonic_ns,
                    cqe_observed_to_group_finished_ns,
                    group_finished_to_result_send_start_ns,
                    result_send_start_to_reaper_recv_ns: result_send_to_reaper_ns,
                    reaper_recv_to_data_complete_publish_ns: sample
                        .reaper_recv_to_data_complete_publish_ns
                        .unwrap_or_default(),
                    data_complete_lock_wait_wall_ns: sample
                        .data_complete_lock_wait_wall_ns
                        .unwrap_or_default(),
                    data_complete_lock_wait_cpu_ns: sample
                        .data_complete_lock_wait_cpu_ns
                        .unwrap_or_default(),
                    data_complete_lock_hold_wall_ns: sample
                        .data_complete_lock_hold_wall_ns
                        .unwrap_or_default(),
                    data_complete_lock_hold_cpu_ns: sample
                        .data_complete_lock_hold_cpu_ns
                        .unwrap_or_default(),
                    data_complete_prefix_end_before: sample
                        .data_complete_prefix_end_before
                        .unwrap_or_default(),
                    data_complete_prefix_end_after: sample
                        .data_complete_prefix_end_after
                        .unwrap_or_default(),
                    hol_blocker_ticket: sample.hol_blocker_ticket,
                    hol_blocker_frames_ready: sample.hol_blocker_frames_ready,
                    hol_blocker_digest_folded: sample.hol_blocker_digest_folded,
                    hol_blocker_data_write_elapsed_ns: sample.hol_blocker_data_write_elapsed_ns,
                    reaper_recv_to_prefix_ready_ns: reaper_to_prefix_ready_ns,
                    prefix_ready_to_durable_ns,
                };
                profile.record_wal_v8_completion_timeline(observation);
            }
        }

        #[cfg(feature = "bench")]
        {
            let metrics = WalV8DurabilityPublishMetrics {
                coordinator_lock_wait_ns,
                coordinator_lock_wait_cpu_ns,
                coordinator_state_update_ns,
                coordinator_wake_ns,
                publish_wall_ns: publish_started
                    .map(|started| started.elapsed().as_nanos().min(u64::MAX as u128) as u64)
                    .unwrap_or_default(),
                publish_cpu_ns: publish_cpu_started
                    .map(|started| super::digest::thread_cpu_time_ns().saturating_sub(started))
                    .unwrap_or_default(),
                notify_all_wall_ns,
                followers_waiting,
                durable_published_at: Some(durable_published_at),
            };

            Ok(metrics)
        }
        #[cfg(not(feature = "bench"))]
        {
            let _ = sample;
            Ok(WalV8DurabilityPublishMetrics::default())
        }
    }

    /// Stop new admissions and wake packer/durability waiters.
    pub(crate) fn close(&self) {
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());

        if !state.protocol.closed {
            state.protocol.closed = true;
            self.inner
                .lifecycle_flags
                .fetch_or(COORDINATOR_FLAG_CLOSED, Ordering::SeqCst);
            signal_change(&self.inner, &mut state);
            signal_durability_progress(&self.inner, &mut state);
            if state.protocol.segment_driver_wakes.is_none() {
                notify_terminal_followers(&self.inner, &mut state, false);
            }
        }
        drop(state);
        self.signal_progress_token();
        if let Some(condvar) = self.inner.frames_ready_condvar.get() {
            condvar.notify_all();
        }
    }

    /// Poison the admission window after an uncertain write, marker, or sync.
    pub(crate) fn poison(&self) {
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        poison_locked(&self.inner, &mut state);
    }

    pub(crate) fn is_poisoned(&self) -> bool {
        (self.inner.lifecycle_flags.load(Ordering::Acquire) & COORDINATOR_FLAG_POISONED) != 0
    }

    pub(crate) fn is_closed(&self) -> bool {
        (self.inner.lifecycle_flags.load(Ordering::Acquire) & COORDINATOR_FLAG_CLOSED) != 0
    }

    #[cfg(feature = "bench")]
    pub(crate) fn ordered_link_hash_cpu_ns(&self) -> u64 {
        self.inner.state.lock().legacy.ordered_link_hash_cpu_ns
    }

    /// Wait for a previously admitted ticket without acquiring durability ownership.
    /// The segment driver remains responsible for progress.
    #[allow(dead_code)] // Engine dispatch is introduced after the driver is available.
    pub(crate) fn wait_durable_async(&self, ticket_end: u64) -> WalV8AsyncDurabilityWaiter {
        WalV8AsyncDurabilityWaiter {
            coordinator: self.clone(),
            ticket_end,
            id: None,
            #[cfg(test)]
            before_registration: None,
        }
    }

    pub(crate) fn enable_segment_driver(&self) {
        let mut state = self.inner.state.lock();
        assert!(
            state.protocol.segment_driver_wakes.is_none(),
            "segment driver wake dispatch must only be enabled once"
        );
        state.protocol.segment_driver_wakes = Some(Vec::new());
    }

    pub(crate) fn set_embedded_worker_wake(&self, wake: Arc<dyn Fn() + Send + Sync>) {
        let _ = self.inner.embedded_worker_wake.set(Arc::clone(&wake));
        if self.is_poisoned() {
            wake();
        }
    }

    pub(crate) fn set_frames_ready_condvar(&self, condvar: Arc<Condvar>) {
        let _ = self.inner.frames_ready_condvar.set(condvar);
    }

    pub(crate) fn set_event_driven_worker_retry(&self, enabled: bool) {
        self.inner
            .event_driven_worker_retry
            .store(enabled, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn set_worker_retry_wake_observer_for_test(
        &self,
        observer: Arc<dyn Fn() + Send + Sync>,
    ) {
        *self.inner.worker_retry_wake_observer_for_test.lock() = Some(observer);
    }

    #[cfg(test)]
    pub(crate) fn set_after_allocator_advance_before_ring_init_hook_for_test(
        &self,
        hook: TicketHookForTest,
    ) {
        *self
            .inner
            .after_allocator_advance_before_ring_init_hook_for_test
            .lock() = Some(hook);
    }

    #[cfg(test)]
    pub(crate) fn corrupt_progress_ring_slot_for_test(&self, ticket: u64) -> Result<()> {
        let ring = self
            .inner
            .progress_ring
            .as_ref()
            .context("progress ring is not enabled")?;
        ring.set_frames_ready_for_test(ticket, true)?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn pending_frontier_for_test(&self) -> Option<WalV8FrontierReservation> {
        self.inner
            .allocator
            .lock()
            .pending_frontiers
            .front()
            .copied()
    }

    #[cfg(test)]
    pub(crate) fn pending_or_published_frontier_tickets_for_test(
        &self,
    ) -> (Option<WalV8FrontierReservation>, u64, u64) {
        let alloc = self.inner.allocator.lock();
        (
            alloc.pending_frontiers.front().copied(),
            alloc.durable_ticket_end,
            alloc.last_frontier_ticket_end,
        )
    }

    pub(crate) fn set_max_pending_frontiers(&self, max: usize) {
        let clamped = max.clamp(1, 2);
        let mut alloc = self.inner.allocator.lock();
        alloc.max_pending_frontiers = clamped;
        let current_len = alloc.pending_frontiers.len();
        if current_len < clamped {
            alloc.pending_frontiers.reserve(clamped - current_len);
        }
    }

    #[cfg(test)]
    pub(crate) fn set_max_pending_frontiers_for_test(&self, max: usize) {
        self.set_max_pending_frontiers(max);
    }

    #[cfg(test)]
    pub(crate) fn allocator_watermarks_for_test(&self) -> (u64, u64, u64, u64, usize) {
        let alloc = self.inner.allocator.lock();
        (
            alloc.durable_ticket_end,
            alloc.reserved_ticket_end,
            alloc.last_frontier_ticket_end,
            alloc.reserved_frontier_floor,
            alloc.pending_frontiers.len(),
        )
    }

    #[cfg(all(feature = "bench", test))]
    pub(crate) fn set_worker_retry_interest_observer_for_test(
        &self,
        observer: Arc<dyn Fn() + Send + Sync>,
    ) {
        *self.inner.worker_retry_interest_observer_for_test.lock() = Some(observer);
    }

    pub(crate) fn take_worker_retry_notified(&self) -> bool {
        if !self.inner.event_driven_worker_retry.load(Ordering::Relaxed) {
            return false;
        }
        self.inner
            .worker_retry_notified
            .swap(false, Ordering::AcqRel)
    }

    fn try_lock_mutex_for_worker<'a, T>(
        &'a self,
        mutex: &'a Mutex<T>,
    ) -> Option<MutexGuard<'a, T>> {
        if let Some(guard) = mutex.try_lock() {
            return Some(guard);
        }
        if !self.inner.event_driven_worker_retry.load(Ordering::Relaxed) {
            return None;
        }
        self.inner
            .worker_retry_interest
            .store(true, Ordering::SeqCst);
        if let Some(guard) = mutex.try_lock() {
            self.inner
                .worker_retry_interest
                .store(false, Ordering::Relaxed);
            return Some(guard);
        }
        #[cfg(all(feature = "bench", test))]
        if let Some(observer) = self
            .inner
            .worker_retry_interest_observer_for_test
            .lock()
            .as_ref()
        {
            observer();
        }
        None
    }

    fn try_lock_state_for_worker(&self) -> Option<DurabilityStateGuard<'_>> {
        self.try_lock_mutex_for_worker(&self.inner.state)
            .map(|guard| DurabilityStateGuard::new(&self.inner, guard))
    }

    fn try_lock_allocator_for_worker(&self) -> Option<AllocatorStateGuard<'_>> {
        self.try_lock_mutex_for_worker(&self.inner.allocator)
            .map(|guard| AllocatorStateGuard::new(&self.inner, guard))
    }

    /// Wait for new admitted work or graceful shutdown. The same state lock
    /// protects the ticket bound and the predicate used by the idle driver.
    pub(crate) fn segment_driver_work(&self) -> Result<Option<u64>> {
        let mut state = self.inner.state.lock();
        loop {
            ensure!(
                !state.protocol.poisoned,
                "v8 Parallel coordinator is poisoned"
            );
            if state.protocol.next_ticket > state.protocol.durable_ticket_end {
                return Ok(Some(state.protocol.next_ticket));
            }
            if state.protocol.closed {
                return Ok(None);
            }
            // Best-effort pre-wait wake: `wait()` releases the mutex internally, so a worker
            // waking immediately may re-contend once; the fallback timer guarantees progress.
            self.inner.notify_worker_retry_if_interested();
            state.protocol.changed_waiters += 1;
            self.inner.changed.wait(&mut state);
            state.protocol.changed_waiters -= 1;
        }
    }

    // The internal async path must register executor wakers that only schedule
    // their task. A callback must not block or wait for another WAL ticket:
    // this method runs on the sole durability progress thread.
    //
    // Durable-advance enqueues happen on this same thread before this call, so
    // `segment_driver_wakes_pending` is already `true` when `Acquire` loads it.
    // Cross-thread `poison()` sets `segment_driver_wakes_pending` under
    // `state.lock()` and signals `embedded_worker_wake` / `durability_changed`
    // so a concurrent fast-path `false` is always followed by another drain.
    pub(crate) fn wake_segment_driver_waiters(&self) {
        if !self
            .inner
            .segment_driver_wakes_pending
            .load(Ordering::Acquire)
        {
            return;
        }
        let mut waking = self.inner.wake_offloader.take_spare();
        {
            let mut state = self.inner.state.lock();
            self.inner
                .segment_driver_wakes_pending
                .store(false, Ordering::Release);
            std::mem::swap(
                &mut waking,
                state
                    .protocol
                    .segment_driver_wakes
                    .as_mut()
                    .expect("segment driver must own async wake dispatch"),
            );
        }
        self.dispatch_segment_driver_wakers(waking);
    }

    pub(crate) fn wake_segment_driver_waiters_if_enabled(&self) {
        if !self
            .inner
            .segment_driver_wakes_pending
            .load(Ordering::Acquire)
        {
            return;
        }
        let mut waking = self.inner.wake_offloader.take_spare();
        let enabled = {
            let mut state = self.inner.state.lock();
            self.inner
                .segment_driver_wakes_pending
                .store(false, Ordering::Release);
            if let Some(deferred) = state.protocol.segment_driver_wakes.as_mut() {
                std::mem::swap(&mut waking, deferred);
                true
            } else {
                false
            }
        };
        if !enabled {
            return;
        }
        self.dispatch_segment_driver_wakers(waking);
    }

    fn dispatch_segment_driver_wakers(&self, waking: Vec<Waker>) {
        #[cfg(feature = "bench")]
        crate::wal::worker_cpu::count(|w| w.wakeups += waking.len() as u64);
        let force_inline = self.inner.should_force_inline_wake();
        self.inner.wake_offloader.dispatch_vec(waking, force_inline);
    }

    #[cfg(test)]
    pub(crate) fn registered_durability_followers_for_test(&self) -> usize {
        self.inner.state.lock().protocol.follower_waiters.len()
    }

    #[cfg(test)]
    pub(crate) fn registered_async_durability_waiters_for_test(&self) -> usize {
        self.inner.state.lock().protocol.async_waiters.len()
    }

    #[cfg(test)]
    pub(crate) fn force_wake_durability_followers_for_test(&self) {
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        notify_terminal_followers(&self.inner, &mut state, true);
    }

    pub(crate) fn wait_durable_without_driving(&self, ticket_end: u64) -> Result<()> {
        self.acquire_or_follow_durability_driver(ticket_end, false)?;
        Ok(())
    }

    pub(crate) fn durable_ticket_end(&self) -> u64 {
        self.inner.state.lock().protocol.durable_ticket_end
    }

    pub(crate) fn durable_ticket_end_atomic(&self) -> u64 {
        self.inner.durable_ticket_end_atomic.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn durable_ticket_end_atomic_for_test(&self) -> u64 {
        self.durable_ticket_end_atomic()
    }

    #[cfg(test)]
    pub(crate) fn set_durable_ticket_end_for_test(&self, ticket_end: u64) {
        let mut state = self.inner.state.lock();
        let retired_tickets = usize::try_from(
            ticket_end
                .min(state.protocol.next_ticket)
                .saturating_sub(state.protocol.durable_ticket_end),
        )
        .expect("retired ticket count must fit in usize");
        self.inner.release_credit_atomic(retired_tickets, 0);
        state.protocol.durable_ticket_end = ticket_end;
        while state
            .legacy
            .tickets
            .front()
            .is_some_and(|entry| entry.assignment.segment_ticket < ticket_end)
        {
            let _ = state.legacy.tickets.pop_front();
        }
        drop(state);
        self.inner
            .durable_ticket_end_atomic
            .store(ticket_end, Ordering::Release);
        let mut alloc = self.inner.allocator.lock();
        alloc.durable_ticket_end = ticket_end;
        alloc.reserved_ticket_end = alloc
            .reserved_ticket_end
            .max(ticket_end.min(alloc.placed_ticket_end));
    }

    #[cfg(feature = "bench")]
    pub(crate) fn take_durable_publish_sample_timestamp(&self, ticket: u64) -> Option<Instant> {
        let ticket_end = ticket.checked_add(1)?;

        self.inner
            .state
            .lock()
            .protocol
            .durable_publish_sample_timestamps
            .remove(&ticket_end)
    }

    /// Return the published durable ticket/image ends and admission end from
    /// one state snapshot. Unfinished DATA and reserved FRONTIERs do not
    /// advance the first two fields.
    pub(crate) fn published_cursor(&self) -> (u64, u64, u64) {
        let _retry_notify = WorkerRetryNotifyGuard(&self.inner);
        let state = self.inner.state.lock();
        let last_frontier_end = self.inner.allocator.lock().last_frontier_end;

        (
            state.protocol.durable_ticket_end,
            last_frontier_end,
            state.protocol.next_ticket,
        )
    }

    /// Return the verified digest at the current durable ticket boundary.
    pub(crate) fn durable_prefix_digest(&self) -> WalV8Digest {
        self.inner.state.lock().protocol.durable_prefix_digest
    }

    /// Return the folded digest at a ticket end still represented in the live
    /// admission window, or the current durable digest. Older durable prefixes
    /// are intentionally not retained here.
    ///
    /// Note: in `worker_local` durability mode (`!legacy_driver_state_enabled()`),
    /// `LegacyDriverState` (`tickets`, `folded_ticket_end`, `folded_prefix_digest`)
    /// is not maintained, so this returns `Some(durable_prefix_digest)` at
    /// `durable_ticket_end` and `None` for any undurable ticket.
    pub(crate) fn prefix_digest_at(&self, ticket_end: u64) -> Option<WalV8Digest> {
        let state = self.inner.state.lock();
        if state.protocol.poisoned || ticket_end < state.protocol.durable_ticket_end {
            return None;
        }
        if ticket_end == state.protocol.durable_ticket_end {
            return Some(state.protocol.durable_prefix_digest);
        }
        if ticket_end > state.legacy.folded_ticket_end {
            return None;
        }
        let previous_ticket = ticket_end.checked_sub(1)?;
        let index =
            usize::try_from(previous_ticket.checked_sub(state.protocol.durable_ticket_end)?)
                .ok()?;

        state.legacy.tickets.get(index)?.prefix_digest_after
    }

    pub(crate) fn next_ticket(&self) -> u64 {
        self.inner.state.lock().protocol.next_ticket
    }

    pub(crate) fn is_quiescent_for_demotion(&self) -> bool {
        let state = self.inner.state.lock();
        let (tickets_in_use, bytes_in_use) =
            unpack_credit(self.inner.credit_in_use.load(Ordering::SeqCst));
        let quiescent = state.protocol.inflight_tickets() == 0
            && tickets_in_use == 0
            && bytes_in_use == 0
            && !state.protocol.durability_driver_active
            && state.protocol.durability_driver_waiters == 0
            && !state.protocol.closed
            && !state.protocol.poisoned
            && AllocatorStateGuard::new(&self.inner, self.inner.allocator.lock())
                .pending_frontiers
                .is_empty();
        debug_assert!(!quiescent || state.legacy.tickets.is_empty());
        quiescent
    }

    /// Run a diagnostics-state update while excluding ticket admission. This
    /// keeps the benchmark-only enablement check atomic with publication of a
    /// new ticket.
    #[cfg(feature = "bench")]
    pub(crate) fn with_next_ticket<T>(&self, update: impl FnOnce(u64) -> T) -> T {
        let state = self.inner.state.lock();

        update(state.protocol.next_ticket)
    }

    pub(crate) fn last_frontier_end(&self) -> u64 {
        AllocatorStateGuard::new(&self.inner, self.inner.allocator.lock()).last_frontier_end
    }

    /// Keep all admitted DATA and reserved FRONTIER ranges stable while
    /// invalidating speculative readiness. Never run file I/O here, enter
    /// the coordinator or acquire the submission lock.
    pub(crate) fn with_allocation_tail<T>(
        &self,
        update: impl FnOnce(u64) -> Result<T>,
    ) -> Result<T> {
        let _retry_notify = WorkerRetryNotifyGuard(&self.inner);
        let state = self.inner.state.lock();
        let alloc = self.inner.allocator.lock();
        ensure!(
            !state.protocol.poisoned && !alloc.poisoned,
            "v8 Parallel coordinator is poisoned"
        );
        update(alloc.next_data_offset)
    }

    pub(crate) fn change_generation(&self) -> u64 {
        self.inner.state.lock().protocol.change_generation
    }

    /// Notification generation for DATA/prefix readiness and durable
    /// publication. This is independent of the on-disk FRONTIER generation.
    pub(crate) fn durability_generation(&self) -> u64 {
        self.inner.state.lock().protocol.durability_generation
    }

    /// Elect one caller to form FRONTIERs. Other callers wait for published
    /// durability or driver handoff and can return at their own ticket end
    /// without acquiring the driver's physical FRONTIER mutex.
    pub(crate) fn acquire_durability_driver(
        &self,
        ticket_end: u64,
    ) -> Result<Option<WalV8DurabilityDriver>> {
        ensure!(
            self.legacy_driver_state_enabled(),
            "acquire_durability_driver is disabled in WorkerLocal mode"
        );
        self.acquire_or_follow_durability_driver(ticket_end, true)
    }

    fn acquire_or_follow_durability_driver(
        &self,
        ticket_end: u64,
        can_drive: bool,
    ) -> Result<Option<WalV8DurabilityDriver>> {
        #[cfg(feature = "bench")]
        use crate::mem_table::WalV8AcquireCounter as Counter;
        #[cfg(feature = "bench")]
        let profile = self.inner.profile.load();
        #[cfg(feature = "bench")]
        let diagnostics_enabled = profile
            .as_ref()
            .is_some_and(|profile| profile.wal_v8_durability_sample_every() > 0);
        #[cfg(feature = "bench")]
        let diagnostics = profile.as_ref().filter(|_| diagnostics_enabled);
        #[cfg(feature = "bench")]
        let entry_sample_id = diagnostics.and_then(|profile| {
            let sequence = profile
                .record_wal_v8_acquire(Counter::Calls, 1)
                .wrapping_add(1);
            sequence
                .is_multiple_of(profile.wal_v8_durability_sample_every())
                .then_some(sequence)
        });
        #[cfg(feature = "bench")]
        #[cfg(feature = "bench")]
        let lock_wait_started = entry_sample_id.is_some().then(Instant::now);
        #[cfg(feature = "bench")]
        let lock_wait_cpu_started = entry_sample_id
            .is_some()
            .then(super::digest::thread_cpu_time_ns);
        // Declare the lease first so early returns unlock the coordinator before caching it.
        let mut waiter = None;
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());
        #[cfg(feature = "bench")]
        let coordinator_lock_wait_ns = lock_wait_started
            .map(|started| started.elapsed().as_nanos().min(u64::MAX as u128) as u64)
            .unwrap_or_default();
        #[cfg(feature = "bench")]
        let coordinator_lock_wait_cpu_ns = lock_wait_cpu_started
            .map(|started| super::digest::thread_cpu_time_ns().saturating_sub(started))
            .unwrap_or_default();
        ensure!(
            !state.protocol.poisoned,
            "v8 Parallel coordinator is poisoned"
        );
        ensure!(
            ticket_end <= state.protocol.next_ticket,
            "v8 durability driver names an unassigned ticket"
        );

        #[cfg(feature = "bench")]
        let mut follower_sampling_decided = false;
        #[cfg(feature = "bench")]
        let mut follower_sample_id = None;
        #[cfg(feature = "bench")]
        let mut follower_wait_started = None;
        #[cfg(feature = "bench")]
        let mut follower_wait_cpu_started = None;
        #[cfg(feature = "bench")]
        let mut follower_condvar_wait_count = 0_u64;
        #[cfg(feature = "bench")]
        let mut notify_to_resume_ns = None;
        #[cfg(feature = "bench")]
        let mut followers_woken_by_last_notify = 0_u64;

        #[cfg(feature = "bench")]
        let mut entry_cpu_ns = None;
        #[cfg(feature = "bench")]
        let mut wait_returns = 0;
        #[cfg(feature = "bench")]
        let mut waiter_allocated = false;
        #[cfg(feature = "bench")]
        let mut registry_occupancy_sum = 0;
        #[cfg(feature = "bench")]
        let mut registry_spilled_registrations = 0;
        #[cfg(feature = "bench")]
        let mut rewaits = 0;

        let driver = loop {
            ensure!(
                !state.protocol.poisoned,
                "v8 Parallel coordinator is poisoned"
            );
            if state.protocol.durable_ticket_end >= ticket_end {
                break None;
            }
            if can_drive && !state.protocol.durability_driver_active {
                let completion_batch = state.legacy.completion_batch.take();
                #[cfg(feature = "bench")]
                let cycle_trace_state = state.legacy.cycle_trace_state.take();
                if completion_batch.is_none() && self.progress_cursor_enabled() {
                    poison_locked(&self.inner, &mut state);
                    anyhow::bail!("v8 durability driver completion buffer is missing");
                }
                state.protocol.durability_driver_active = true;
                let driver = WalV8DurabilityDriver {
                    coordinator: self.clone(),
                    completed: false,
                    completion_batch,
                    #[cfg(feature = "bench")]
                    cycle_trace_state,
                };
                break Some(driver);
            }
            #[cfg(feature = "bench")]
            if diagnostics_enabled && follower_sampling_decided {
                rewaits += 1;
            }
            #[cfg(feature = "bench")]
            if diagnostics_enabled && !follower_sampling_decided {
                follower_sampling_decided = true;
                follower_sample_id = entry_sample_id;
                if follower_sample_id.is_some() {
                    follower_wait_started = Some(Instant::now());
                    let boundary = super::digest::thread_cpu_time_ns();
                    follower_wait_cpu_started = Some(boundary);
                    entry_cpu_ns =
                        lock_wait_cpu_started.map(|start| boundary.saturating_sub(start));
                }
            }
            #[cfg(test)]
            {
                state.protocol.durable_followers += 1;
            }
            // Close wakes followers as well, but admitted tickets may still
            // drain through the active driver. Poison or driver failure is
            // terminal; a normal handoff permits the next caller to drive.
            // The allocation address is unique while this call owns the Arc.
            // Registration and Condvar wait share the predicate mutex.
            let waiter = waiter
                .get_or_insert_with(|| {
                    FollowerWaiterLease::acquire(|| {
                        #[cfg(feature = "bench")]
                        {
                            waiter_allocated = true;
                        }
                    })
                })
                .condvar();
            let key = (ticket_end, Arc::as_ptr(waiter) as usize);
            let index = state
                .protocol
                .follower_waiters
                .binary_search_by_key(&key, |(registered, _)| *registered)
                .expect_err("unique durability follower registration");
            state.protocol.follower_waiters.insert(
                index,
                (
                    key,
                    DurabilityFollowerWaiter {
                        condvar: Arc::clone(waiter),
                        #[cfg(feature = "bench")]
                        notification: None,
                    },
                ),
            );
            state.protocol.durability_driver_waiters += 1;
            #[cfg(feature = "bench")]
            if diagnostics_enabled {
                registry_occupancy_sum += state.protocol.durability_driver_waiters;
                // Count registrations served by a heap-backed registry, even after it shrinks.
                registry_spilled_registrations +=
                    u64::from(state.protocol.follower_waiters.spilled());
            }
            // Best-effort pre-wait wake: `wait()` releases the mutex internally, so a worker
            // waking immediately may re-contend once; the fallback timer guarantees progress.
            self.inner.notify_worker_retry_if_interested();
            waiter.wait(&mut state);
            let index = state
                .protocol
                .follower_waiters
                .binary_search_by_key(&key, |(registered, _)| *registered)
                .expect("registered durability follower");
            let _registration = state.protocol.follower_waiters.remove(index).1;

            #[cfg(feature = "bench")]
            if diagnostics_enabled {
                wait_returns += 1;
            }
            state.protocol.durability_driver_waiters -= 1;
            #[cfg(feature = "bench")]
            if diagnostics_enabled && follower_sample_id.is_some() {
                follower_condvar_wait_count = follower_condvar_wait_count.saturating_add(1);
                if let Some(notification) = _registration.notification {
                    notify_to_resume_ns = notification
                        .notified_at
                        .map(|at| at.elapsed().as_nanos().min(u64::MAX as u128) as u64);
                    followers_woken_by_last_notify = notification.notified_waiters;
                }
            }
            #[cfg(test)]
            {
                state.protocol.durable_followers -= 1;
                state.protocol.follower_wait_returns_for_test += 1;
            }
        };
        #[cfg(feature = "bench")]
        let durable_ticket_end_on_resume = state.protocol.durable_ticket_end;
        drop(state);
        drop(waiter);
        #[cfg(feature = "bench")]
        if let Some(profile) = diagnostics {
            let entry_cpu_ns = if follower_sampling_decided {
                entry_cpu_ns
            } else {
                lock_wait_cpu_started
                    .map(|start| super::digest::thread_cpu_time_ns().saturating_sub(start))
            };
            let observation = make_follower_wait_observation(WalV8FollowerWaitSample {
                sample_id: follower_sample_id,
                requested_ticket_end: ticket_end,
                durable_ticket_end_on_resume,
                coordinator_lock_wait_ns,
                coordinator_lock_wait_cpu_ns,
                wait_started: follower_wait_started,
                wait_cpu_started: follower_wait_cpu_started,
                condvar_wait_count: follower_condvar_wait_count,
                notify_to_resume_ns,
                followers_woken_by_last_notify,
            });
            if let Some(cpu_ns) = entry_cpu_ns {
                profile.record_wal_v8_acquire(Counter::EntrySamples, 1);
                profile.record_wal_v8_acquire(Counter::EntryCpuNs, cpu_ns);
            }
            let outcome = match (follower_sampling_decided, driver.is_some()) {
                (false, false) => Counter::AlreadyDurable,
                (false, true) => Counter::ImmediateDriver,
                (true, false) => Counter::Covered,
                (true, true) => Counter::Handoffs,
            };
            profile.record_wal_v8_acquire(outcome, 1);
            if follower_sampling_decided {
                profile.record_wal_v8_acquire(Counter::FollowersEntered, 1);
                profile
                    .record_wal_v8_acquire(Counter::WaiterAllocations, u64::from(waiter_allocated));
                profile.record_wal_v8_acquire(Counter::WaiterReuses, u64::from(!waiter_allocated));
                profile
                    .record_wal_v8_acquire(Counter::RegistryOccupancySum, registry_occupancy_sum);
                profile.record_wal_v8_acquire(
                    Counter::RegistrySpilledRegistrations,
                    registry_spilled_registrations,
                );
                profile.record_wal_v8_acquire(Counter::WaitReturns, wait_returns);
                if rewaits != 0 {
                    profile.record_wal_v8_acquire(Counter::Rewaits, rewaits);
                }
            }
            if let Some(observation) = observation {
                profile.record_wal_v8_follower_wait(observation);
            }
        };
        Ok(driver)
    }

    /// Wait for durability progress without subscribing to producer
    /// preparation notifications. The locked predicate prevents lost wakes;
    /// one deadline bounds the wait even after a spurious notification.
    pub(crate) fn wait_for_durability_change(
        &self,
        observed_generation: u64,
        timeout: Duration,
    ) -> WalV8CoordinatorWake {
        let deadline = Instant::now() + timeout;
        let mut state = self.inner.state.lock();
        while state.protocol.durability_generation == observed_generation
            && !state.protocol.closed
            && !state.protocol.poisoned
        {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            #[cfg(test)]
            {
                state.protocol.durability_waiters += 1;
            }
            self.inner
                .durability_changed
                .wait_for(&mut state, remaining);
            #[cfg(test)]
            {
                state.protocol.durability_waiters -= 1;
            }
        }

        WalV8CoordinatorWake {
            change_generation: state.protocol.durability_generation,
            closed: state.protocol.closed,
            poisoned: state.protocol.poisoned,
        }
    }

    #[cfg(test)]
    fn ticket_admission_waiter_count(&self) -> usize {
        self.inner.ticket_admission_waiters.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn allocator_lock_acquisitions_for_test(&self) -> usize {
        self.inner
            .allocator_lock_acquisitions
            .load(Ordering::Relaxed)
    }

    /// Wait until admission, readiness, close, or poison changes, with a
    /// deadline so callers can periodically recheck group policy.
    pub(crate) fn wait_for_change(
        &self,
        observed_generation: u64,
        timeout: Duration,
    ) -> WalV8CoordinatorWake {
        let mut state = self.inner.state.lock();
        if state.protocol.change_generation == observed_generation
            && !state.protocol.closed
            && !state.protocol.poisoned
        {
            state.protocol.changed_waiters += 1;
            self.inner.changed.wait_for(&mut state, timeout);
            state.protocol.changed_waiters -= 1;
        }

        WalV8CoordinatorWake {
            change_generation: state.protocol.change_generation,
            closed: state.protocol.closed,
            poisoned: state.protocol.poisoned,
        }
    }

    /// Charge preparation-index memory before canonicalization allocates it.
    /// The charge shares the admission byte window so concurrent producers
    /// cannot each allocate an unbounded pre-admission index.
    pub(crate) fn reserve_preparation(&self, bytes: u64) -> Result<WalV8PreparationReservation> {
        self.reserve_preparation_with_credit(bytes, None)
    }

    pub(crate) fn reserve_preparation_with_credit(
        &self,
        bytes: u64,
        credit: Option<&mut WalV8AsyncResourceCredit>,
    ) -> Result<WalV8PreparationReservation> {
        ensure!(
            bytes <= self.inner.max_inflight_bytes,
            "v8 preparation index exceeds the configured byte window"
        );
        if bytes == 0 {
            if let Some(credit) = credit {
                ensure!(
                    credit.matches_coordinator(self),
                    "v8 async resource credit belongs to another coordinator"
                );
                ensure!(
                    !credit.consumed,
                    "v8 async resource credit was already consumed"
                );
            }
            let flags = self.inner.lifecycle_flags.load(Ordering::Acquire);
            ensure!(
                (flags & COORDINATOR_FLAG_POISONED) == 0,
                "v8 Parallel coordinator is poisoned"
            );
            ensure!(
                (flags & COORDINATOR_FLAG_CLOSED) == 0,
                "v8 Parallel coordinator is closed"
            );
            return Ok(WalV8PreparationReservation {
                coordinator: self.clone(),
                bytes: 0,
            });
        }
        let _retry_notify = WorkerRetryNotifyGuard(&self.inner);
        let mut state = self.inner.state.lock();
        ensure!(
            !state.protocol.poisoned,
            "v8 Parallel coordinator is poisoned"
        );
        ensure!(!state.protocol.closed, "v8 Parallel coordinator is closed");
        let new_preparation_bytes = state
            .resources
            .reserved_preparation_bytes
            .checked_add(bytes)
            .context("v8 preparation reservation accounting overflows")?;
        if let Some(credit) = credit {
            ensure!(
                credit.matches_coordinator(self),
                "v8 async resource credit belongs to another coordinator"
            );
            ensure!(
                !credit.consumed,
                "v8 async resource credit was already consumed"
            );
            let transfer = bytes.min(credit.bytes);
            let excess = bytes - transfer;
            if excess > 0 {
                ensure!(
                    self.inner.try_reserve_bytes_atomic(excess),
                    "v8 preparation reservation window is full"
                );
            }
            credit.bytes -= transfer;
            state.resources.reserved_preparation_bytes = new_preparation_bytes;
        } else {
            ensure!(
                self.inner.try_reserve_bytes_atomic(bytes),
                "v8 preparation reservation window is full"
            );
            state.resources.reserved_preparation_bytes = new_preparation_bytes;
        }

        Ok(WalV8PreparationReservation {
            coordinator: self.clone(),
            bytes,
        })
    }
}

/// Driver ownership is independent of the physical FRONTIER mutex. On an
/// error or unwind, poison before allowing another caller to take over.
pub(crate) struct WalV8DurabilityDriver {
    coordinator: WalV8ParallelCoordinator,
    completed: bool,
    pub(super) completion_batch: Option<Vec<WalV8CompletedGroupEvent>>,
    #[cfg(feature = "bench")]
    pub(super) cycle_trace_state: Option<SegmentDurabilityCycleTrace>,
}

impl WalV8DurabilityDriver {
    pub(crate) fn complete(&mut self) {
        self.completed = true;
    }
}

impl Drop for WalV8DurabilityDriver {
    fn drop(&mut self) {
        let mut state =
            DurabilityStateGuard::new(&self.coordinator.inner, self.coordinator.inner.state.lock());
        if !self.completed {
            poison_locked(&self.coordinator.inner, &mut state);
        }
        if let Some(mut batch) = self.completion_batch.take() {
            batch.clear();
            state.legacy.completion_batch = Some(batch);
        }
        #[cfg(feature = "bench")]
        if let Some(cycle_trace_state) = self.cycle_trace_state.take() {
            state.legacy.cycle_trace_state = Some(cycle_trace_state);
        }
        state.protocol.durability_driver_active = false;
        let inner = &self.coordinator.inner;
        if !state.protocol.poisoned && state.protocol.segment_driver_wakes.is_none() {
            let _covered = notify_covered_followers(inner, &mut state);
            #[cfg(feature = "bench")]
            if _covered > 0
                && let Some(profile) = inner.profile.load().as_ref()
                && profile.wal_v8_durability_sample_every() > 0
            {
                profile.record_wal_v8_acquire(
                    crate::mem_table::WalV8AcquireCounter::HandoffCoveredWakeups,
                    _covered,
                );
            }
            // Skip covered followers. They return without taking ownership,
            // so one uncovered caller must also get a chance to drive.
            let durable_ticket_end = state.protocol.durable_ticket_end;
            let first_uncovered = state
                .protocol
                .follower_waiters
                .partition_point(|((ticket_end, _), _)| *ticket_end <= durable_ticket_end);
            #[cfg(feature = "bench")]
            let handoff_notification_batch =
                if first_uncovered < state.protocol.follower_waiters.len() {
                    begin_durability_notification_batch(inner, &mut state)
                } else {
                    None
                };
            let mut next = false;
            for (_, waiter) in &mut state.protocol.follower_waiters[first_uncovered..] {
                if waiter.condvar.notify_one() {
                    next = true;
                    #[cfg(feature = "bench")]
                    note_durability_follower_notification(waiter, handoff_notification_batch);
                    break;
                }
            }
            #[cfg(feature = "bench")]
            finish_durability_notification_batch(
                &mut state,
                handoff_notification_batch,
                if next { 1 } else { 0 },
            );
            if next {
                #[cfg(test)]
                {
                    state.protocol.driver_drop_notify_one_count += 1;
                }
                #[cfg(feature = "bench")]
                {
                    if let Some(profile) = self.coordinator.inner.profile.load().as_ref()
                        && profile.wal_v8_durability_sample_every() > 0
                    {
                        profile.record_wal_v8_acquire(
                            crate::mem_table::WalV8AcquireCounter::HandoffWakeups,
                            1,
                        );
                    }
                }
            }
        }
        drop(state);
        #[cfg(test)]
        {
            let hook = self
                .coordinator
                .inner
                .driver_drop_hook_for_test
                .lock()
                .take();
            if let Some(hook) = hook {
                hook();
            }
        }
    }
}

enum SingleAdmissionMode<F> {
    Immediate(F),
    Deferred,
}

impl WalV8AdmissionPublisher for WalV8ParallelCoordinator {
    type Guard = WalV8ParallelAdmissionGuard;

    fn admit_and_publish(
        &self,
        plan: WalV8AdmissionPlan,
    ) -> Result<(WalV8BatchAssignment, Self::Guard)> {
        self.admit_and_publish_with(plan, |_| Ok(()))
    }

    fn admit_and_publish_with<F>(
        &self,
        plan: WalV8AdmissionPlan,
        register: F,
    ) -> Result<(WalV8BatchAssignment, Self::Guard)>
    where
        F: FnOnce(WalV8BatchAssignment) -> Result<()>,
    {
        self.admit_and_publish_with_credit(plan, None, register)
    }
}

impl WalV8ParallelCoordinator {
    pub(crate) fn acquire_async_resource_credit(
        &self,
        bytes: u64,
    ) -> WalV8AsyncResourceCreditFuture {
        WalV8AsyncResourceCreditFuture {
            coordinator: self.clone(),
            bytes,
            waiter_id: None,
            completed: false,
        }
    }

    /// Synchronously acquire ticket + byte credit before entering the MVCC
    /// sequencer (`write_lock`). Never called while holding `write_lock`.
    pub(crate) fn acquire_resource_credit_blocking(
        &self,
        bytes: u64,
    ) -> Result<WalV8AsyncResourceCredit> {
        ensure!(
            bytes <= self.inner.max_inflight_bytes,
            "v8 Parallel batch exceeds the configured byte window"
        );
        if let Some(credit) = self.inner.try_acquire_credit_uncontended(self, bytes) {
            return Ok(credit);
        }
        let mut credit = self.inner.lock_credit_state();
        let mut waiter = None;
        loop {
            match self
                .inner
                .try_blocking_credit(&mut credit, bytes, &mut waiter, false)
            {
                Ok(true) => {
                    if waiter.is_some() {
                        self.inner.refill_and_drop_credit_state(credit);
                    } else {
                        drop(credit);
                    }
                    return Ok(WalV8AsyncResourceCredit {
                        coordinator: self.clone(),
                        bytes,
                        consumed: false,
                    });
                }
                Ok(false) => {}
                Err(err) => {
                    self.inner.refill_and_drop_credit_state(credit);
                    return Err(err);
                }
            }
            self.inner.notify_worker_retry_if_interested();
            self.inner
                .credit_sync
                .changed
                .wait(credit.state.as_mut().unwrap());
        }
    }

    pub(crate) fn admit_and_publish_with_credit<F>(
        &self,
        plan: WalV8AdmissionPlan,
        credit: Option<&mut WalV8AsyncResourceCredit>,
        register: F,
    ) -> Result<(WalV8BatchAssignment, WalV8ParallelAdmissionGuard)>
    where
        F: FnOnce(WalV8BatchAssignment) -> Result<()>,
    {
        self.admit_single_with_credit_inner(plan, credit, SingleAdmissionMode::Immediate(register))
    }

    /// Logically admit a ticket and reserve worst-case DATA/FRONTIER space
    /// without assigning a physical `first_data_offset` yet (`first_data_offset == 0`).
    /// Reuses the exact same `validate_plan`, credit ownership, FIFO credit wait,
    /// rotation error classification, and progress-ring initialization as
    /// Pre-validated static metadata for deferred WorkerLocal admission.
    ///
    /// Built before acquiring the MVCC sequencer lock so shape and credit checks
    /// stay off the global critical section while `commit_ts` and `recorded_at`
    /// remain supplied at admission time.
    pub(crate) fn precheck_deferred_credit(
        &self,
        plan_template: WalV8AdmissionPlan,
        credit: &WalV8AsyncResourceCredit,
    ) -> Result<WalV8PrecheckedDeferredAdmission> {
        ensure!(
            self.progress_cursor_enabled() && !self.legacy_driver_state_enabled(),
            "v8 deferred placement requires Cursor/WorkerLocal mode"
        );
        let (data_bytes, reserved_bytes) = validate_plan_shape(
            plan_template.logical_batch_bytes,
            plan_template.fragment_count,
            plan_template.frame_buffer_bytes,
        )?;
        ensure!(
            reserved_bytes <= self.inner.max_inflight_bytes,
            "v8 Parallel batch exceeds the configured byte window"
        );
        ensure!(
            credit.matches_coordinator(self),
            "v8 async resource credit belongs to another coordinator"
        );
        ensure!(
            !credit.consumed,
            "v8 async resource credit was already consumed"
        );
        ensure!(
            credit.bytes >= reserved_bytes,
            "v8 async resource credit is smaller than the admitted batch"
        );

        Ok(WalV8PrecheckedDeferredAdmission {
            plan_template,
            data_bytes,
            reserved_bytes,
        })
    }

    pub(crate) fn admit_deferred_prechecked_with_credit(
        &self,
        prechecked: &WalV8PrecheckedDeferredAdmission,
        commit_ts: u64,
        recorded_at: RecordedAt,
        credit: &mut WalV8AsyncResourceCredit,
    ) -> Result<(WalV8BatchAssignment, WalV8ParallelAdmissionGuard)> {
        ensure!(commit_ts > 0, "v8 admission commit timestamp is zero");
        ensure!(
            recorded_at.nanos < 1_000_000_000,
            "v8 admission recorded-at timestamp is invalid"
        );
        ensure!(
            !credit.consumed,
            "v8 async resource credit was already consumed"
        );
        ensure!(
            self.progress_cursor_enabled() && !self.legacy_driver_state_enabled(),
            "v8 deferred placement requires Cursor/WorkerLocal mode"
        );
        ensure!(
            prechecked.reserved_bytes <= self.inner.max_inflight_bytes,
            "v8 Parallel batch exceeds the configured byte window"
        );
        ensure!(
            credit.matches_coordinator(self),
            "v8 async resource credit belongs to another coordinator"
        );
        ensure!(
            credit.bytes >= prechecked.reserved_bytes,
            "v8 async resource credit is smaller than the admitted batch"
        );
        let plan = WalV8AdmissionPlan {
            commit_ts,
            recorded_at,
            ..prechecked.plan_template
        };

        self.admit_single_validated_inner::<fn(WalV8BatchAssignment) -> Result<()>>(
            plan,
            prechecked.data_bytes,
            prechecked.reserved_bytes,
            Some(credit),
            SingleAdmissionMode::Deferred,
        )
    }

    /// `admit_and_publish_with_credit`.
    #[allow(dead_code)]
    pub(crate) fn admit_deferred_with_credit(
        &self,
        plan: WalV8AdmissionPlan,
        credit: Option<&mut WalV8AsyncResourceCredit>,
    ) -> Result<(WalV8BatchAssignment, WalV8ParallelAdmissionGuard)> {
        ensure!(
            self.progress_cursor_enabled() && !self.legacy_driver_state_enabled(),
            "v8 deferred placement requires Cursor/WorkerLocal mode"
        );
        self.admit_single_with_credit_inner::<fn(WalV8BatchAssignment) -> Result<()>>(
            plan,
            credit,
            SingleAdmissionMode::Deferred,
        )
    }

    fn admit_single_with_credit_inner<F>(
        &self,
        plan: WalV8AdmissionPlan,
        credit: Option<&mut WalV8AsyncResourceCredit>,
        mode: SingleAdmissionMode<F>,
    ) -> Result<(WalV8BatchAssignment, WalV8ParallelAdmissionGuard)>
    where
        F: FnOnce(WalV8BatchAssignment) -> Result<()>,
    {
        let (data_bytes, reserved_bytes) = validate_plan(plan)?;
        ensure!(
            reserved_bytes <= self.inner.max_inflight_bytes,
            "v8 Parallel batch exceeds the configured byte window"
        );
        if let Some(credit) = credit.as_deref() {
            ensure!(
                credit.matches_coordinator(self),
                "v8 async resource credit belongs to another coordinator"
            );
            ensure!(
                !credit.consumed,
                "v8 async resource credit was already consumed"
            );
            ensure!(
                credit.bytes >= reserved_bytes,
                "v8 async resource credit is smaller than the admitted batch"
            );
        }

        self.admit_single_validated_inner(plan, data_bytes, reserved_bytes, credit, mode)
    }

    fn admit_single_validated_inner<F>(
        &self,
        plan: WalV8AdmissionPlan,
        data_bytes: u64,
        reserved_bytes: u64,
        credit: Option<&mut WalV8AsyncResourceCredit>,
        mode: SingleAdmissionMode<F>,
    ) -> Result<(WalV8BatchAssignment, WalV8ParallelAdmissionGuard)>
    where
        F: FnOnce(WalV8BatchAssignment) -> Result<()>,
    {
        let mut uncredited_reservation = if credit.is_none() {
            let mut credit_state = self.inner.lock_credit_state();
            let mut waiter = None;
            #[cfg(feature = "bench")]
            let mut entered_full_wait = false;
            loop {
                match self.inner.try_blocking_credit(
                    &mut credit_state,
                    reserved_bytes,
                    &mut waiter,
                    plan.holds_preparation_bytes,
                ) {
                    Ok(true) => {
                        if waiter.is_some() {
                            self.inner.refill_and_drop_credit_state(credit_state);
                        } else {
                            drop(credit_state);
                        }
                        break;
                    }
                    Ok(false) => {}
                    Err(err) => {
                        self.inner.refill_and_drop_credit_state(credit_state);
                        return Err(err);
                    }
                }
                // Ticket capacity is a backpressure boundary, not a failed write.
                // The durability worker frees slots and signals this condition
                // after publishing a successful FRONTIER.
                #[cfg(feature = "bench")]
                let full_wait_started = Instant::now();
                #[cfg(feature = "bench")]
                if !entered_full_wait {
                    entered_full_wait = true;
                    self.inner
                        .ticket_window_full_wait_requests
                        .fetch_add(1, Ordering::Relaxed);
                    if let Some(profile) = self.inner.profile.load().as_ref() {
                        profile
                            .wal_v8_ticket_window_full_wait_requests
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
                #[cfg(test)]
                self.inner
                    .ticket_admission_waiters
                    .fetch_add(1, Ordering::SeqCst);
                // Best-effort pre-wait wake: `wait()` releases the mutex internally, so a
                // worker waking immediately may re-contend once; the fallback timer guarantees
                // progress.
                self.inner.notify_worker_retry_if_interested();
                self.inner
                    .credit_sync
                    .changed
                    .wait(credit_state.state.as_mut().unwrap());
                #[cfg(test)]
                self.inner
                    .ticket_admission_waiters
                    .fetch_sub(1, Ordering::SeqCst);
                #[cfg(feature = "bench")]
                {
                    self.inner
                        .ticket_window_full_wait_count
                        .fetch_add(1, Ordering::Relaxed);
                    let waited_ns =
                        u64::try_from(full_wait_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    self.inner
                        .ticket_window_full_wait_ns
                        .fetch_add(waited_ns, Ordering::Relaxed);
                    if let Some(profile) = self.inner.profile.load().as_ref() {
                        profile
                            .wal_v8_ticket_window_full_wait_count
                            .fetch_add(1, Ordering::Relaxed);
                        profile
                            .wal_v8_ticket_window_full_wait_ns
                            .fetch_add(waited_ns, Ordering::Relaxed);
                    }
                }
            }

            Some(CreditReservationGuard {
                inner: &self.inner,
                bytes: reserved_bytes,
                armed: true,
            })
        } else {
            None
        };
        #[cfg(feature = "bench")]
        let coord_lock_timer = crate::mem_table::AdmissionSubstageTimer::start(
            crate::mem_table::AdmissionSubstage::CoordinatorEnterAndAllocLock,
        );
        let mut state = DurabilityStateGuard::new_with_timer(
            &self.inner,
            mutex_diagnostics::lock(
                &self.inner.state,
                MutexLockKind::V8CoordinatorStateAdmission,
            ),
        );
        ensure!(
            !state.protocol.poisoned,
            "v8 Parallel coordinator is poisoned"
        );
        ensure!(!state.protocol.closed, "v8 Parallel coordinator is closed");
        let new_reserved_bytes = state
            .resources
            .reserved_bytes
            .checked_add(reserved_bytes)
            .context("v8 Parallel reservation accounting overflows")?;
        ensure!(
            plan.commit_ts > state.protocol.last_commit_ts,
            "v8 Parallel commit timestamp does not advance"
        );
        let recorded_at = state
            .protocol
            .last_recorded_at
            .map_or(plan.recorded_at, |previous| previous.max(plan.recorded_at));
        let is_deferred = matches!(mode, SingleAdmissionMode::Deferred);
        if is_deferred {
            ensure!(
                !self.legacy_driver_state_enabled(),
                "v8 deferred placement requires WorkerLocal durability state mode"
            );
        }
        let (ticket, next_ticket, assignment, data_end) = {
            let mut alloc = AllocatorStateGuard::new_with_timer(
                &self.inner,
                mutex_diagnostics::lock(
                    &self.inner.allocator,
                    MutexLockKind::V8FrontierAllocatorAdmission,
                ),
            );
            #[cfg(feature = "bench")]
            coord_lock_timer.finish();
            ensure!(!alloc.poisoned, "v8 Parallel coordinator is poisoned");
            match mode {
                SingleAdmissionMode::Immediate(register) => {
                    ensure!(
                        alloc.placed_ticket_end == alloc.next_ticket
                            && alloc.unplaced_data_bytes == 0,
                        "v8 immediate placement requires no pending unplaced tickets"
                    );
                    let ticket = alloc.next_ticket;
                    let next_ticket = ticket
                        .checked_add(1)
                        .context("v8 Parallel ticket cursor overflows")?;
                    let first_data_offset = alloc.next_data_offset;
                    let data_end = first_data_offset
                        .checked_add(data_bytes)
                        .context("v8 Parallel DATA allocation end overflows")?;
                    // Each admitted ticket retains space for its own FRONTIER until it is
                    // durable: earlier tickets may finish before later DATA is ready. A
                    // pending marker occupies one of those reserved slots; unused group
                    // reservations are released only when that marker becomes durable.
                    if !alloc.check_admission_capacity(
                        next_ticket,
                        data_bytes,
                        self.inner.max_file_size,
                    )? {
                        let fresh_end = u64::try_from(WAL_V8_HEADER_LEN)
                            .ok()
                            .and_then(|header| header.checked_add(FRAME_LEN_U64))
                            .and_then(|data_start| data_start.checked_add(data_bytes))
                            .and_then(|data_end| data_end.checked_add(FRAME_LEN_U64));
                        let error = if fresh_end.is_some_and(|end| end <= self.inner.max_file_size)
                        {
                            WalV8LeaderCapacityError::RotationRequired
                        } else {
                            WalV8LeaderCapacityError::BatchTooLarge
                        };
                        return Err(anyhow::Error::new(error));
                    }
                    let assignment = WalV8BatchAssignment {
                        segment_ticket: ticket,
                        commit_ts: plan.commit_ts,
                        recorded_at,
                        first_data_offset,
                        segment_incarnation: self.inner.segment_incarnation,
                        physical_header_digest: self.inner.physical_header_digest,
                        initial_prefix_digest: self.inner.initial_prefix_digest,
                    };

                    if !self.progress_cursor_enabled()
                        && let Some(progress_ring) = &self.inner.progress_ring
                        && let Err(error) = progress_ring.ensure_free(ticket)
                    {
                        alloc.poisoned = true;
                        drop(alloc);
                        poison_locked(&self.inner, &mut state);
                        return Err(error).context("check v8 progress ring admission slot");
                    }

                    // Register physical-range ownership before publishing the assigned
                    // ticket. Extent preparation can otherwise race ahead and initialize
                    // a range whose DATA strategy has not yet been made visible. The
                    // Coordinator/allocator locks and admission bound exclude slot reuse
                    // here, so cursor mode only checks the cell in initialize after
                    // registration. A failed registration leaves the cell and allocator
                    // cursors untouched.
                    #[cfg(feature = "bench")]
                    let extent_register_timer = crate::mem_table::AdmissionSubstageTimer::start(
                        crate::mem_table::AdmissionSubstage::RegisterCallback,
                    );
                    let register_result = register(assignment);
                    #[cfg(feature = "bench")]
                    extent_register_timer.finish();
                    register_result?;

                    alloc.next_ticket = next_ticket;
                    alloc.placed_ticket_end = next_ticket;
                    alloc.next_data_offset = data_end;
                    alloc.debug_assert_invariants();
                    self.inner
                        .placed_end_offset
                        .fetch_max(data_end, Ordering::Release);
                    self.inner
                        .admitted_end_offset
                        .store(data_end, Ordering::Release);
                    (ticket, next_ticket, assignment, data_end)
                }
                SingleAdmissionMode::Deferred => {
                    #[cfg(feature = "bench")]
                    let deferred_alloc_timer = crate::mem_table::AdmissionSubstageTimer::start(
                        crate::mem_table::AdmissionSubstage::DeferredAlloc,
                    );
                    let (ticket, next_ticket) =
                        alloc.admit_deferred_ticket(data_bytes, self.inner.max_file_size)?;
                    self.inner.admitted_end_offset.store(
                        alloc
                            .next_data_offset
                            .saturating_add(alloc.unplaced_data_bytes),
                        Ordering::Release,
                    );
                    #[cfg(feature = "bench")]
                    deferred_alloc_timer.finish();
                    let assignment = WalV8BatchAssignment {
                        segment_ticket: ticket,
                        commit_ts: plan.commit_ts,
                        recorded_at,
                        // Sentinel indicating physical DATA offset will be assigned by the Worker.
                        first_data_offset: 0,
                        segment_incarnation: self.inner.segment_incarnation,
                        physical_header_digest: self.inner.physical_header_digest,
                        initial_prefix_digest: self.inner.initial_prefix_digest,
                    };
                    (ticket, next_ticket, assignment, 0)
                }
            }
        };
        let _ = data_end;

        #[cfg(test)]
        if let Some(hook) = self
            .inner
            .after_allocator_advance_before_ring_init_hook_for_test
            .lock()
            .as_ref()
            .cloned()
        {
            hook(ticket);
        }

        #[cfg(feature = "bench")]
        let ring_init_timer = crate::mem_table::AdmissionSubstageTimer::start(
            crate::mem_table::AdmissionSubstage::TicketPublishAndSignal,
        );
        if let Some(progress_ring) = &self.inner.progress_ring
            && let Err(error) = progress_ring.initialize(assignment, &plan, reserved_bytes)
        {
            poison_locked(&self.inner, &mut state);
            return Err(error).context("initialize v8 progress ring admission slot");
        }

        let is_batch_ticket = plan.write_class == WalV8WriteClass::Batch;
        if self.legacy_driver_state_enabled() {
            state.legacy.tickets.push_back(TicketState {
                assignment,
                plan,
                reserved_bytes,
                frames_ready: false,
                digest_ready: None,
                prefix_digest_after: None,
                data_complete: false,
                #[cfg(feature = "bench")]
                data_write_started_at: None,
                #[cfg(feature = "bench")]
                data_completed_at: None,
                #[cfg(feature = "bench")]
                digest_hol_started_at: None,
                #[cfg(feature = "bench")]
                data_completion_hol_started_at: None,
            });
        } else {
            debug_assert!(state.legacy.tickets.is_empty());
        }
        state.protocol.next_ticket = next_ticket;
        state.protocol.last_commit_ts = plan.commit_ts;
        state.protocol.last_recorded_at = Some(recorded_at);
        state.resources.reserved_bytes = new_reserved_bytes;
        if let Some(credit) = credit {
            let excess = credit
                .bytes
                .checked_sub(reserved_bytes)
                .expect("v8 async resource credit must cover admitted batch bytes");
            if excess > 0 {
                state.release_credit_atomic(0, excess);
            }
            credit.consumed = true;
        } else if let Some(guard) = uncredited_reservation.as_mut() {
            guard.armed = false;
        }
        let current_inflight = state.protocol.inflight_tickets();
        debug_assert!(current_inflight <= self.inner.max_inflight_tickets);
        if self.legacy_driver_state_enabled() {
            debug_assert_eq!(state.legacy.tickets.len(), current_inflight);
        } else {
            debug_assert!(state.legacy.tickets.is_empty());
        }
        self.inner
            .inflight_tickets
            .store(current_inflight, Ordering::Release);
        #[cfg(feature = "bench")]
        {
            self.inner
                .max_inflight_tickets_observed
                .fetch_max(current_inflight, Ordering::Relaxed);
            if let Some(profile) = self.inner.profile.load().as_ref() {
                let current_u64 = current_inflight as u64;
                profile.record_v8_credit_occupancy(
                    self.inner.credit_tickets_in_use(),
                    current_inflight,
                );
                profile
                    .wal_v8_inflight_tickets_max
                    .fetch_max(current_u64, Ordering::Relaxed);
                profile
                    .wal_v8_inflight_tickets_event_sampled_occupancy_sum
                    .fetch_add(current_u64, Ordering::Relaxed);
                profile
                    .wal_v8_inflight_tickets_event_sampled_occupancy_samples
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        if is_batch_ticket {
            state.resources.outstanding_batch_tickets += 1;
            self.inner
                .outstanding_batch_tickets_atomic
                .fetch_add(1, Ordering::Release);
        }
        self.inner
            .admitted_ticket_end
            .store(next_ticket, Ordering::Release);
        if !is_deferred {
            self.inner
                .placed_ticket_end
                .store(next_ticket, Ordering::Release);
        }
        #[cfg(feature = "bench")]
        if let Some(profile) = self.inner.profile.load().as_ref() {
            profile.record_commit_order_ticket_admitted(plan.commit_ts, ticket);
        }
        signal_change(&self.inner, &mut state);
        #[cfg(feature = "bench")]
        ring_init_timer.finish();
        #[cfg(feature = "bench")]
        let state_drop_timer = crate::mem_table::AdmissionSubstageTimer::start(
            crate::mem_table::AdmissionSubstage::StateDrop,
        );
        drop(state);
        #[cfg(feature = "bench")]
        state_drop_timer.finish();

        Ok((
            assignment,
            WalV8ParallelAdmissionGuard {
                coordinator: self.clone(),
                ticket,
                armed: true,
            },
        ))
    }

    pub(crate) fn admit_point_batch_with_credits<F>(
        &self,
        items: &mut [WalV8PointBatchAdmissionItem<'_>],
        register_range: F,
    ) -> Result<Vec<Result<(WalV8BatchAssignment, WalV8ParallelAdmissionGuard)>>>
    where
        F: FnOnce(u64, u64) -> Result<()>,
    {
        self.admit_point_batch_with_credits_inner(items, false, register_range)
    }

    pub(crate) fn admit_deferred_point_batch_with_credits(
        &self,
        items: &mut [WalV8PointBatchAdmissionItem<'_>],
    ) -> Result<Vec<Result<(WalV8BatchAssignment, WalV8ParallelAdmissionGuard)>>> {
        self.admit_point_batch_with_credits_inner(items, true, |_, _| Ok(()))
    }

    fn admit_point_batch_with_credits_inner<F>(
        &self,
        items: &mut [WalV8PointBatchAdmissionItem<'_>],
        deferred: bool,
        register_range: F,
    ) -> Result<Vec<Result<(WalV8BatchAssignment, WalV8ParallelAdmissionGuard)>>>
    where
        F: FnOnce(u64, u64) -> Result<()>,
    {
        if items.is_empty() {
            return Ok(Vec::new());
        }

        let mut item_reserved_bytes = Vec::with_capacity(items.len());
        let mut item_data_bytes = Vec::with_capacity(items.len());
        for item in items.iter() {
            validate_plan(item.plan)?;
            let data_bytes = u64::try_from(item.plan.frame_buffer_bytes)?;
            let reserved_bytes = u64::try_from(item.plan.logical_batch_bytes)?
                .checked_add(data_bytes)
                .context("v8 admitted buffer reservation overflows")?;
            ensure!(
                reserved_bytes <= self.inner.max_inflight_bytes,
                "v8 Parallel batch exceeds the configured byte window"
            );
            ensure!(
                item.credit.matches_coordinator(self),
                "v8 async resource credit belongs to another coordinator"
            );
            ensure!(
                !item.credit.consumed,
                "v8 async resource credit was already consumed"
            );
            ensure!(
                item.credit.bytes >= reserved_bytes,
                "v8 async resource credit is smaller than the admitted batch"
            );
            item_reserved_bytes.push(reserved_bytes);
            item_data_bytes.push(data_bytes);
        }

        let mut state = DurabilityStateGuard::new_with_timer(
            &self.inner,
            mutex_diagnostics::lock(
                &self.inner.state,
                MutexLockKind::V8CoordinatorStateAdmission,
            ),
        );
        ensure!(
            !state.protocol.poisoned,
            "v8 Parallel coordinator is poisoned"
        );
        ensure!(!state.protocol.closed, "v8 Parallel coordinator is closed");

        let mut prev_ts = state.protocol.last_commit_ts;
        let mut running_recorded_at = state.protocol.last_recorded_at;
        let mut item_recorded_at = Vec::with_capacity(items.len());
        for item in items.iter() {
            ensure!(
                item.plan.commit_ts > prev_ts,
                "v8 Parallel commit timestamp does not advance"
            );
            prev_ts = item.plan.commit_ts;
            let rec = running_recorded_at.map_or(item.plan.recorded_at, |previous| {
                previous.max(item.plan.recorded_at)
            });
            running_recorded_at = Some(rec);
            item_recorded_at.push(rec);
        }

        if deferred {
            ensure!(
                !self.legacy_driver_state_enabled(),
                "v8 deferred placement requires WorkerLocal durability state mode"
            );
        }
        let mut admitted_count = 0usize;
        let mut assignments = Vec::with_capacity(items.len());
        let (base_ticket, next_ticket, base_data_offset, data_end) = {
            let mut alloc = AllocatorStateGuard::new_with_timer(
                &self.inner,
                mutex_diagnostics::lock(
                    &self.inner.allocator,
                    MutexLockKind::V8FrontierAllocatorAdmission,
                ),
            );
            ensure!(!alloc.poisoned, "v8 Parallel coordinator is poisoned");
            if !deferred {
                ensure!(
                    alloc.placed_ticket_end == alloc.next_ticket && alloc.unplaced_data_bytes == 0,
                    "v8 immediate batch placement requires no pending unplaced tickets"
                );
            }

            let base_ticket = alloc.next_ticket;
            let base_data_offset = alloc.next_data_offset;
            let pending_frontiers = u64::try_from(alloc.pending_frontiers.len())?;
            let mut running_offset = base_data_offset;
            let mut running_unplaced = alloc.unplaced_data_bytes;
            let mut first_capacity_err = None;

            for (idx, (item, &data_bytes)) in items.iter().zip(item_data_bytes.iter()).enumerate() {
                let ticket = base_ticket
                    .checked_add(u64::try_from(idx)?)
                    .context("v8 Parallel ticket cursor overflows")?;
                let next_ticket = ticket
                    .checked_add(1)
                    .context("v8 Parallel ticket cursor overflows")?;
                let (data_end, next_unplaced) = if deferred {
                    let next_unplaced = running_unplaced
                        .checked_add(data_bytes)
                        .context("v8 Parallel unplaced DATA reservation overflows")?;
                    let data_end = base_data_offset
                        .checked_add(next_unplaced)
                        .context("v8 Parallel DATA allocation end overflows")?;
                    (data_end, next_unplaced)
                } else {
                    let data_end = running_offset
                        .checked_add(data_bytes)
                        .context("v8 Parallel DATA allocation end overflows")?;
                    (data_end, 0)
                };
                let reserved_frontier_bytes = next_ticket
                    .checked_sub(alloc.durable_ticket_end)
                    .and_then(|tickets| tickets.checked_sub(pending_frontiers))
                    .and_then(|tickets| tickets.checked_mul(FRAME_LEN_U64))
                    .context("v8 Parallel FRONTIER reservation overflows")?;
                if !data_end
                    .checked_add(reserved_frontier_bytes)
                    .is_some_and(|end| end <= self.inner.max_file_size)
                {
                    if idx == 0 {
                        let fresh_end = u64::try_from(WAL_V8_HEADER_LEN)
                            .ok()
                            .and_then(|header| header.checked_add(FRAME_LEN_U64))
                            .and_then(|data_start| data_start.checked_add(data_bytes))
                            .and_then(|end| end.checked_add(FRAME_LEN_U64));
                        let error = if fresh_end.is_some_and(|end| end <= self.inner.max_file_size)
                        {
                            WalV8LeaderCapacityError::RotationRequired
                        } else {
                            WalV8LeaderCapacityError::BatchTooLarge
                        };
                        first_capacity_err = Some(error);
                    }
                    break;
                }
                let first_data_offset = if deferred { 0 } else { running_offset };
                assignments.push(WalV8BatchAssignment {
                    segment_ticket: ticket,
                    commit_ts: item.plan.commit_ts,
                    recorded_at: item_recorded_at[idx],
                    first_data_offset,
                    segment_incarnation: self.inner.segment_incarnation,
                    physical_header_digest: self.inner.physical_header_digest,
                    initial_prefix_digest: self.inner.initial_prefix_digest,
                });
                if deferred {
                    running_unplaced = next_unplaced;
                } else {
                    running_offset = data_end;
                }
                admitted_count = idx + 1;
            }

            if admitted_count == 0 {
                let err = first_capacity_err.unwrap_or(WalV8LeaderCapacityError::RotationRequired);
                let mut outcomes = Vec::with_capacity(items.len());
                outcomes.push(Err(anyhow::Error::new(err)));
                for _ in 1..items.len() {
                    outcomes.push(Err(anyhow::Error::new(
                        WalV8LeaderCapacityError::RotationRequired,
                    )));
                }
                return Ok(outcomes);
            }

            if !self.progress_cursor_enabled()
                && let Some(progress_ring) = &self.inner.progress_ring
            {
                for assignment in &assignments {
                    if let Err(error) = progress_ring.ensure_free(assignment.segment_ticket) {
                        alloc.poisoned = true;
                        drop(alloc);
                        poison_locked(&self.inner, &mut state);
                        return Err(error).context("check v8 progress ring admission slot");
                    }
                }
            }

            if !deferred {
                register_range(base_data_offset, running_offset)?;
            }

            let next_ticket = base_ticket + u64::try_from(admitted_count)?;
            alloc.next_ticket = next_ticket;
            if deferred {
                alloc.unplaced_data_bytes = running_unplaced;
                for &data_bytes in item_data_bytes.iter().take(admitted_count) {
                    alloc.unplaced_ticket_data_bytes.push_back(data_bytes);
                }
                self.inner.admitted_end_offset.store(
                    alloc
                        .next_data_offset
                        .saturating_add(alloc.unplaced_data_bytes),
                    Ordering::Release,
                );
            } else {
                alloc.placed_ticket_end = next_ticket;
                alloc.next_data_offset = running_offset;
                self.inner
                    .placed_end_offset
                    .fetch_max(running_offset, Ordering::Release);
                self.inner
                    .admitted_end_offset
                    .store(running_offset, Ordering::Release);
            }
            alloc.debug_assert_invariants();
            (base_ticket, next_ticket, base_data_offset, running_offset)
        };
        let _ = (base_ticket, base_data_offset, data_end);

        let mut total_reserved_bytes = 0u64;
        let mut total_excess_bytes = 0u64;
        let mut batch_ticket_count = 0usize;
        for (idx, (item, &assignment)) in items
            .iter_mut()
            .take(admitted_count)
            .zip(assignments.iter())
            .enumerate()
        {
            let reserved_bytes = item_reserved_bytes[idx];
            total_reserved_bytes = total_reserved_bytes
                .checked_add(reserved_bytes)
                .context("v8 Parallel reservation accounting overflows")?;
            if let Some(progress_ring) = &self.inner.progress_ring
                && let Err(error) = progress_ring.initialize(assignment, &item.plan, reserved_bytes)
            {
                poison_locked(&self.inner, &mut state);
                return Err(error).context("initialize v8 progress ring admission slot");
            }
            if item.plan.write_class == WalV8WriteClass::Batch {
                batch_ticket_count += 1;
            }
            if self.legacy_driver_state_enabled() {
                state.legacy.tickets.push_back(TicketState {
                    assignment,
                    plan: item.plan,
                    reserved_bytes,
                    frames_ready: false,
                    digest_ready: None,
                    prefix_digest_after: None,
                    data_complete: false,
                    #[cfg(feature = "bench")]
                    data_write_started_at: None,
                    #[cfg(feature = "bench")]
                    data_completed_at: None,
                    #[cfg(feature = "bench")]
                    digest_hol_started_at: None,
                    #[cfg(feature = "bench")]
                    data_completion_hol_started_at: None,
                });
            }
            let excess = item
                .credit
                .bytes
                .checked_sub(reserved_bytes)
                .expect("v8 async resource credit must cover admitted batch bytes");
            total_excess_bytes = total_excess_bytes.saturating_add(excess);
            item.credit.consumed = true;
        }

        let new_reserved_bytes = state
            .resources
            .reserved_bytes
            .checked_add(total_reserved_bytes)
            .context("v8 Parallel reservation accounting overflows")?;
        state.protocol.next_ticket = next_ticket;
        state.protocol.last_commit_ts = assignments[admitted_count - 1].commit_ts;
        state.protocol.last_recorded_at = Some(assignments[admitted_count - 1].recorded_at);
        state.resources.reserved_bytes = new_reserved_bytes;
        if total_excess_bytes > 0 {
            state.release_credit_atomic(0, total_excess_bytes);
        }
        let current_inflight = state.protocol.inflight_tickets();
        debug_assert!(current_inflight <= self.inner.max_inflight_tickets);
        self.inner
            .inflight_tickets
            .store(current_inflight, Ordering::Release);
        #[cfg(feature = "bench")]
        {
            self.inner
                .max_inflight_tickets_observed
                .fetch_max(current_inflight, Ordering::Relaxed);
            if let Some(profile) = self.inner.profile.load().as_ref() {
                let current_u64 = current_inflight as u64;
                profile.record_v8_credit_occupancy(
                    self.inner.credit_tickets_in_use(),
                    current_inflight,
                );
                profile
                    .wal_v8_inflight_tickets_max
                    .fetch_max(current_u64, Ordering::Relaxed);
                profile
                    .wal_v8_inflight_tickets_event_sampled_occupancy_sum
                    .fetch_add(current_u64, Ordering::Relaxed);
                profile
                    .wal_v8_inflight_tickets_event_sampled_occupancy_samples
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        if batch_ticket_count > 0 {
            state.resources.outstanding_batch_tickets += batch_ticket_count;
            self.inner
                .outstanding_batch_tickets_atomic
                .fetch_add(batch_ticket_count, Ordering::Release);
        }
        self.inner
            .admitted_ticket_end
            .store(next_ticket, Ordering::Release);
        if !deferred {
            self.inner
                .placed_ticket_end
                .store(next_ticket, Ordering::Release);
        }
        #[cfg(feature = "bench")]
        if let Some(profile) = self.inner.profile.load().as_ref() {
            for assignment in &assignments {
                profile.record_commit_order_ticket_admitted(
                    assignment.commit_ts,
                    assignment.segment_ticket,
                );
            }
        }
        signal_change(&self.inner, &mut state);

        let mut outcomes = Vec::with_capacity(items.len());
        for assignment in assignments {
            outcomes.push(Ok((
                assignment,
                WalV8ParallelAdmissionGuard {
                    coordinator: self.clone(),
                    ticket: assignment.segment_ticket,
                    armed: true,
                },
            )));
        }
        for _ in admitted_count..items.len() {
            outcomes.push(Err(anyhow::Error::new(
                WalV8LeaderCapacityError::RotationRequired,
            )));
        }
        Ok(outcomes)
    }
}

pub(crate) struct WalV8PointBatchAdmissionItem<'a> {
    pub(crate) plan: WalV8AdmissionPlan,
    pub(crate) credit: &'a mut WalV8AsyncResourceCredit,
}

/// Guard that poisons the complete Active writer if an admitted producer is
/// dropped before its ticket is included in a successful durable FRONTIER.
pub(crate) struct WalV8ParallelAdmissionGuard {
    coordinator: WalV8ParallelCoordinator,
    ticket: u64,
    armed: bool,
}

/// RAII charge for canonicalization indexes allocated before ticket admission.
/// It releases shared-window capacity when preparation encoding consumes the
/// canonical stream or when preflight fails.
pub(crate) struct WalV8PreparationReservation {
    coordinator: WalV8ParallelCoordinator,
    bytes: u64,
}

impl Drop for WalV8PreparationReservation {
    fn drop(&mut self) {
        if self.bytes == 0 {
            return;
        }
        let mut state =
            DurabilityStateGuard::new(&self.coordinator.inner, self.coordinator.inner.state.lock());
        let Some(remaining) = state
            .resources
            .reserved_preparation_bytes
            .checked_sub(self.bytes)
        else {
            poison_locked(&self.coordinator.inner, &mut state);
            return;
        };
        state.resources.reserved_preparation_bytes = remaining;
        state.release_credit_atomic(0, self.bytes);
        signal_change(&self.coordinator.inner, &mut state);
    }
}

/// Pre-acquired async ticket + byte credit for a V8 admission (RFC 039 M7a).
///
/// Held across async backpressure waits and consumed at `Coordinator` commit;
/// dropping an unconsumed credit returns its ticket and byte capacity and wakes
/// both sync and async waiters.
pub(crate) struct WalV8AsyncResourceCredit {
    coordinator: WalV8ParallelCoordinator,
    bytes: u64,
    consumed: bool,
}

impl WalV8AsyncResourceCredit {
    fn matches_coordinator(&self, coordinator: &WalV8ParallelCoordinator) -> bool {
        Arc::ptr_eq(&self.coordinator.inner, &coordinator.inner)
    }

    #[cfg(test)]
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for WalV8AsyncResourceCredit {
    fn drop(&mut self) {
        if self.consumed {
            return;
        }
        self.coordinator.inner.release_credit_atomic(1, self.bytes);
        #[cfg(all(test, loom))]
        credit_sync::model_sc_pair();
        if self
            .coordinator
            .inner
            .credit_waiters_pending
            .load(Ordering::SeqCst)
            > 0
        {
            self.coordinator.inner.refill_or_drain_credit_queue(false);
        }
    }
}

/// Future that waits asynchronously for `WalV8ParallelCoordinator` ticket and
/// byte window capacity in strict FIFO order without blocking executor threads.
pub(crate) struct WalV8AsyncResourceCreditFuture {
    coordinator: WalV8ParallelCoordinator,
    bytes: u64,
    waiter_id: Option<u64>,
    completed: bool,
}

impl std::future::Future for WalV8AsyncResourceCreditFuture {
    type Output = Result<WalV8AsyncResourceCredit>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        if this.bytes > this.coordinator.inner.max_inflight_bytes {
            this.completed = true;
            return std::task::Poll::Ready(Err(anyhow::anyhow!(
                "v8 Parallel batch exceeds the configured byte window"
            )));
        }

        let coordinator = &this.coordinator;
        if this.waiter_id.is_none()
            && let Some(credit) = coordinator
                .inner
                .try_acquire_credit_uncontended(coordinator, this.bytes)
        {
            this.completed = true;
            return std::task::Poll::Ready(Ok(credit));
        }

        let mut credit = coordinator.inner.lock_credit_state();
        let flags = coordinator.inner.lifecycle_flags.load(Ordering::SeqCst);
        if (flags & (COORDINATOR_FLAG_POISONED | COORDINATOR_FLAG_CLOSED)) != 0 {
            let (waking, notify_blocking) = coordinator
                .inner
                .refill_or_drain_credit_locked(&mut credit, true);
            drop(credit);
            coordinator
                .inner
                .dispatch_credit_wakeups(waking, notify_blocking);
            this.completed = true;
            this.waiter_id = None;
            return std::task::Poll::Ready(Err(if (flags & COORDINATOR_FLAG_POISONED) != 0 {
                anyhow::anyhow!("v8 Parallel coordinator is poisoned")
            } else {
                anyhow::Error::new(WalV8CoordinatorClosedError)
            }));
        }

        let acquired = if let Some(id) = this.waiter_id {
            let grant = credit.grants.remove(&id);
            #[cfg(feature = "bench")]
            if let Some(grant) = &grant
                && let Some(profile) = coordinator.inner.profile.load().as_ref()
            {
                profile.wal_v8_credit_grant_to_poll_ns.fetch_add(
                    grant.granted_at.elapsed().as_nanos() as u64,
                    Ordering::Relaxed,
                );
                profile
                    .wal_v8_credit_grant_polls
                    .fetch_add(1, Ordering::Relaxed);
            }
            grant.is_some()
        } else {
            credit.waiters.is_empty()
                && coordinator
                    .inner
                    .try_reserve_credit_atomic(this.bytes)
                    .is_ok()
        };
        if acquired {
            let claimed_grant = this.waiter_id.is_some();
            this.waiter_id = None;
            this.completed = true;
            let (waking, notify_blocking) = if claimed_grant
                && coordinator
                    .inner
                    .credit_waiters_pending
                    .load(Ordering::SeqCst)
                    > 0
            {
                coordinator
                    .inner
                    .refill_or_drain_credit_locked(&mut credit, false)
            } else {
                (SmallVec::new(), false)
            };
            drop(credit);
            coordinator
                .inner
                .dispatch_credit_wakeups(waking, notify_blocking);
            return std::task::Poll::Ready(Ok(WalV8AsyncResourceCredit {
                coordinator: coordinator.clone(),
                bytes: this.bytes,
                consumed: false,
            }));
        }

        let waiter = ResourceCreditWaiter {
            bytes: this.bytes,
            waker: Some(cx.waker().clone()),
        };
        if let Some(id) = this.waiter_id {
            credit.waiters.insert(id, waiter);
        } else {
            let id = credit.next_waiter_id;
            credit.next_waiter_id = id.wrapping_add(1);
            coordinator
                .inner
                .credit_waiters_pending
                .fetch_add(1, Ordering::SeqCst);
            #[cfg(all(test, loom))]
            credit_sync::model_sc_pair();
            credit.waiters.insert(id, waiter);
            this.waiter_id = Some(id);
            let is_now_head = credit
                .waiters
                .first_key_value()
                .is_some_and(|(first_id, _)| *first_id == id);
            if is_now_head
                && coordinator
                    .inner
                    .try_reserve_credit_atomic(this.bytes)
                    .is_ok()
            {
                credit.waiters.remove(&id);
                coordinator
                    .inner
                    .credit_waiters_pending
                    .fetch_sub(1, Ordering::SeqCst);
                this.waiter_id = None;
                this.completed = true;
                return std::task::Poll::Ready(Ok(WalV8AsyncResourceCredit {
                    coordinator: coordinator.clone(),
                    bytes: this.bytes,
                    consumed: false,
                }));
            }
        }
        std::task::Poll::Pending
    }
}

impl Drop for WalV8AsyncResourceCreditFuture {
    fn drop(&mut self) {
        if !self.completed
            && let Some(id) = self.waiter_id.take()
        {
            let mut credit = self.coordinator.inner.lock_credit_state();
            let need_refill = if let Some(grant) = credit.grants.remove(&id) {
                self.coordinator.inner.release_credit_atomic(1, grant.bytes);
                true
            } else if credit.waiters.remove(&id).is_some() {
                self.coordinator
                    .inner
                    .credit_waiters_pending
                    .fetch_sub(1, Ordering::SeqCst);
                true
            } else {
                false
            };
            let (waking, notify_blocking) = if need_refill
                && self
                    .coordinator
                    .inner
                    .credit_waiters_pending
                    .load(Ordering::SeqCst)
                    > 0
            {
                self.coordinator
                    .inner
                    .refill_or_drain_credit_locked(&mut credit, false)
            } else {
                (SmallVec::new(), false)
            };
            drop(credit);
            self.coordinator
                .inner
                .dispatch_credit_wakeups(waking, notify_blocking);
        }
    }
}

impl WalV8AdmissionGuard for WalV8ParallelAdmissionGuard {
    fn segment_ticket(&self) -> u64 {
        self.ticket
    }

    fn poison(&mut self) {
        if self.armed {
            self.coordinator.poison_ticket_if_pending(self.ticket);
            self.armed = false;
        }
    }

    fn disarm_after_durable(&mut self) {
        if self.armed {
            self.coordinator.poison_ticket_if_pending(self.ticket);
            self.armed = false;
        }
    }

    fn disarm_after_durable_prefix_check(&mut self, prefix_check: &WalV8DurablePrefixCheck) {
        if self.armed && !prefix_check.covers(&self.coordinator, self.ticket) {
            self.coordinator.poison_ticket_if_pending(self.ticket);
        }

        self.armed = false;
    }
}

impl Drop for WalV8ParallelAdmissionGuard {
    fn drop(&mut self) {
        self.poison();
    }
}

impl WalV8ParallelCoordinator {
    fn poison_ticket_if_pending(&self, ticket: u64) {
        let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());

        if ticket >= state.protocol.durable_ticket_end {
            poison_locked(&self.inner, &mut state);
        }
    }

    /// Preserve the admission guards' poison fallback with one coordinator
    /// lock when the caller is retiring a contiguous, already-collected range.
    pub(crate) fn poison_ticket_prefix_if_pending(
        &self,
        ticket_end: u64,
    ) -> WalV8DurablePrefixCheck {
        if ticket_end > self.inner.durable_ticket_end_atomic.load(Ordering::Acquire) {
            let mut state = DurabilityStateGuard::new(&self.inner, self.inner.state.lock());

            if ticket_end > state.protocol.durable_ticket_end {
                poison_locked(&self.inner, &mut state);
            }
        }

        WalV8DurablePrefixCheck {
            coordinator: Arc::clone(&self.inner),
            ticket_end,
        }
    }
}

impl TicketState {
    fn progress(&self) -> WalV8TicketProgress {
        WalV8TicketProgress {
            assignment: self.assignment,
            logical_batch_bytes: self.plan.logical_batch_bytes,
            frame_buffer_bytes: self.plan.frame_buffer_bytes,
            frames_ready: self.frames_ready,
            digest_ready: self.digest_ready,
            prefix_digest_after: self.prefix_digest_after,
            data_complete: self.data_complete,
            #[cfg(feature = "bench")]
            data_write_elapsed_ns: self
                .data_write_started_at
                .map(|started| started.elapsed().as_nanos().min(u64::MAX as u128) as u64),
            #[cfg(feature = "bench")]
            data_completed_at: self.data_completed_at,
        }
    }

    fn is_frontier_ready(&self) -> bool {
        self.frames_ready
            && self.digest_ready.is_some()
            && self.prefix_digest_after.is_some()
            && self.data_complete
    }
}

fn ticket_progress(inner: &CoordinatorInner, ticket: &TicketState) -> Result<WalV8TicketProgress> {
    let mut progress = ticket.progress();
    if let Some(ring) = &inner.progress_ring {
        let cell = ring.read(inner.segment_incarnation, ticket.assignment.segment_ticket)?;
        ensure!(
            cell.logical_batch_bytes == Some(u64::try_from(ticket.plan.logical_batch_bytes)?),
            "v8 progress ring payload differs from its admitted ticket"
        );
        progress.frames_ready = cell.frames_ready;
        progress.digest_ready = cell.digest_ready;
    }
    Ok(progress)
}

fn ticket_frames_ready(inner: &CoordinatorInner, ticket: &TicketState) -> Result<bool> {
    if let Some(ring) = &inner.progress_ring {
        return Ok(ring
            .read(inner.segment_incarnation, ticket.assignment.segment_ticket)?
            .frames_ready);
    }
    Ok(ticket.frames_ready)
}

fn ticket_is_frontier_ready(inner: &CoordinatorInner, ticket: &TicketState) -> Result<bool> {
    Ok(ticket_progress(inner, ticket)?.is_frontier_ready())
}

fn empty_frontier_ready_snapshot() -> WalV8FrontierReadySnapshot {
    WalV8FrontierReadySnapshot {
        ready_prefix: WalV8ReadyPrefix::Tickets(Vec::new()),
        durable_ticket_end: 0,
        poisoned: false,
        admitted_ticket_count: 0,
        has_outstanding_batch_tickets: false,
        closed: false,
        #[cfg(feature = "bench")]
        frames_ready_prefix_count: 0,
        #[cfg(feature = "bench")]
        data_complete_prefix_count: 0,
        #[cfg(feature = "bench")]
        reserved_preparation_bytes: 0,
        #[cfg(feature = "bench")]
        next_not_ready: None,
        #[cfg(feature = "bench")]
        data_hol_blocker: None,
        #[cfg(feature = "bench")]
        snapshot_monotonic_ns: None,
    }
}

fn ready_prefix_reaches_frontier_floor(state: &CoordinatorState, ticket_count: usize) -> bool {
    state
        .protocol
        .durable_ticket_end
        .saturating_add(u64::try_from(ticket_count).unwrap_or(u64::MAX))
        >= state.legacy.last_frontier_ticket_end
}

fn empty_ready_prefix_like(prefix: &WalV8ReadyPrefix) -> WalV8ReadyPrefix {
    match prefix {
        WalV8ReadyPrefix::Tickets(_) => WalV8ReadyPrefix::Tickets(Vec::new()),
        WalV8ReadyPrefix::Cursor { .. } => WalV8ReadyPrefix::Cursor {
            ticket_count: 0,
            tail: None,
            #[cfg(feature = "bench")]
            data_bytes: 0,
        },
    }
}

fn enforce_frontier_ticket_floor(
    state: &CoordinatorState,
    snapshot: &mut WalV8FrontierReadySnapshot,
) {
    if !ready_prefix_reaches_frontier_floor(state, snapshot.ready_prefix.len()) {
        snapshot.ready_prefix = empty_ready_prefix_like(&snapshot.ready_prefix);
    }
}

fn frontier_ready_snapshot_locked(
    inner: &CoordinatorInner,
    state: &CoordinatorState,
    capture_monotonic_ns: bool,
) -> Result<WalV8FrontierReadySnapshot> {
    #[cfg(not(feature = "bench"))]
    let _ = capture_monotonic_ns;
    let mut snapshot = empty_frontier_ready_snapshot();
    snapshot.durable_ticket_end = state.protocol.durable_ticket_end;
    snapshot.poisoned = state.protocol.poisoned;
    snapshot.closed = state.protocol.closed;
    if state.protocol.poisoned {
        return Ok(snapshot);
    }
    snapshot.admitted_ticket_count = state.legacy.tickets.len();
    debug_assert_eq!(
        state.resources.outstanding_batch_tickets,
        state
            .legacy
            .tickets
            .iter()
            .filter(|ticket| ticket.plan.write_class == WalV8WriteClass::Batch)
            .count(),
        "outstanding_batch_tickets out of sync in snapshot"
    );
    snapshot.has_outstanding_batch_tickets = state.resources.outstanding_batch_tickets > 0;
    if inner.progress_ring.is_none() {
        snapshot.ready_prefix = WalV8ReadyPrefix::Tickets(
            state
                .legacy
                .tickets
                .iter()
                .take_while(|ticket| ticket.is_frontier_ready())
                .map(TicketState::progress)
                .collect(),
        );
        #[cfg(feature = "bench")]
        {
            snapshot.frames_ready_prefix_count = state
                .legacy
                .tickets
                .iter()
                .take_while(|ticket| ticket.frames_ready)
                .count();
            snapshot.data_complete_prefix_count = state
                .legacy
                .tickets
                .iter()
                .take_while(|ticket| ticket.data_complete)
                .count();
            snapshot.next_not_ready = state
                .legacy
                .tickets
                .get(snapshot.ready_prefix.len())
                .map(TicketState::progress);
            snapshot.data_hol_blocker = state
                .legacy
                .tickets
                .get(snapshot.data_complete_prefix_count)
                .map(TicketState::progress);
        }
    } else {
        let mut ready_prefix = Vec::new();
        for (index, ticket) in state.legacy.tickets.iter().enumerate() {
            // Producers can publish readiness while the Coordinator lock is
            // held. Reuse this view for both the counts and blocker fields.
            let progress = ticket_progress(inner, ticket)?;
            if ready_prefix.len() == index {
                if progress.is_frontier_ready() {
                    ready_prefix.push(progress);
                } else {
                    #[cfg(not(feature = "bench"))]
                    break;
                    #[cfg(feature = "bench")]
                    if capture_monotonic_ns {
                        snapshot.next_not_ready = Some(progress);
                    } else {
                        break;
                    }
                }
            }
            #[cfg(feature = "bench")]
            if capture_monotonic_ns {
                if snapshot.frames_ready_prefix_count == index && progress.frames_ready {
                    snapshot.frames_ready_prefix_count += 1;
                }
                if snapshot.data_complete_prefix_count == index {
                    if progress.data_complete {
                        snapshot.data_complete_prefix_count += 1;
                    } else {
                        snapshot.data_hol_blocker = Some(progress);
                    }
                }
            }
            #[cfg(feature = "bench")]
            if snapshot.frames_ready_prefix_count <= index
                && snapshot.data_hol_blocker.is_some()
                && snapshot.next_not_ready.is_some()
            {
                break;
            }
        }
        snapshot.ready_prefix = WalV8ReadyPrefix::Tickets(ready_prefix);
    }
    #[cfg(feature = "bench")]
    {
        snapshot.reserved_preparation_bytes = state.resources.reserved_preparation_bytes;
        snapshot.snapshot_monotonic_ns =
            capture_monotonic_ns.then(crate::mem_table::benchmark_monotonic_ns);
    }

    enforce_frontier_ticket_floor(state, &mut snapshot);

    Ok(snapshot)
}

fn cursor_frontier_snapshot_locked(
    state: &CoordinatorState,
    cursor: WalV8ReadyCursor,
) -> Result<WalV8FrontierReadySnapshot> {
    let ticket_count = ready_cursor_index(state, cursor)?;
    let tail = if ticket_count == 0 {
        None
    } else {
        let entry = &state.legacy.tickets[ticket_count - 1];
        Some(WalV8FrontierTail {
            first_data_offset: entry.assignment.first_data_offset,
            commit_ts: entry.assignment.commit_ts,
            frame_buffer_bytes: entry.plan.frame_buffer_bytes,
        })
    };
    let mut snapshot = empty_frontier_ready_snapshot();
    snapshot.durable_ticket_end = state.protocol.durable_ticket_end;
    snapshot.poisoned = state.protocol.poisoned;
    snapshot.ready_prefix = WalV8ReadyPrefix::Cursor {
        ticket_count,
        tail,
        #[cfg(feature = "bench")]
        data_bytes: cursor.data_bytes,
    };
    snapshot.admitted_ticket_count = state.legacy.tickets.len();
    debug_assert_eq!(
        state.resources.outstanding_batch_tickets,
        state
            .legacy
            .tickets
            .iter()
            .filter(|ticket| ticket.plan.write_class == WalV8WriteClass::Batch)
            .count(),
        "outstanding_batch_tickets out of sync in snapshot"
    );
    snapshot.has_outstanding_batch_tickets = state.resources.outstanding_batch_tickets > 0;
    snapshot.closed = state.protocol.closed;
    enforce_frontier_ticket_floor(state, &mut snapshot);
    Ok(snapshot)
}

fn ready_cursor_index(state: &CoordinatorState, cursor: WalV8ReadyCursor) -> Result<usize> {
    let index = usize::try_from(
        cursor
            .ticket_end
            .checked_sub(state.protocol.durable_ticket_end)
            .context("v8 ready cursor precedes the durable boundary")?,
    )?;
    ensure!(
        index <= state.legacy.tickets.len() && cursor.ticket_end <= state.legacy.folded_ticket_end,
        "v8 ready cursor exceeds the admitted or folded boundary"
    );
    Ok(index)
}

fn advance_ready_cursor(state: &mut CoordinatorState) -> Result<()> {
    let Some(mut cursor) = state.legacy.ready_cursor else {
        return Ok(());
    };
    let index = ready_cursor_index(state, cursor)?;
    for ticket in state.legacy.tickets.range(index..) {
        // DATA completion validates frame readiness for every member of a
        // group before setting data_complete. Neither that flag nor the
        // accepted and folded producer digest can regress on a live ticket.
        if !ticket.data_complete || cursor.ticket_end == state.legacy.folded_ticket_end {
            break;
        }
        ensure!(
            ticket.assignment.segment_ticket == cursor.ticket_end
                && ticket.prefix_digest_after.is_some(),
            "v8 ready cursor encountered an invalid ticket"
        );
        cursor.ticket_end = cursor
            .ticket_end
            .checked_add(1)
            .context("v8 ready cursor overflows")?;
        #[cfg(feature = "bench")]
        {
            cursor.data_bytes = cursor
                .data_bytes
                .checked_add(u64::try_from(ticket.plan.frame_buffer_bytes)?)
                .context("v8 ready prefix DATA byte count overflows")?;
        }
    }
    state.legacy.ready_cursor = Some(cursor);
    Ok(())
}

/// Fold producer digests in strict ticket order, even when later producers
/// finish hashing first. The fold is bounded by the admitted ticket window.
fn fold_ready_digests(
    inner: &CoordinatorInner,
    state: &mut CoordinatorState,
    hol_profile: Option<&crate::mem_table::WriteProfile>,
) -> Result<()> {
    #[cfg(not(feature = "bench"))]
    let _ = hol_profile;

    loop {
        let index = usize::try_from(
            state
                .legacy
                .folded_ticket_end
                .checked_sub(state.protocol.durable_ticket_end)
                .context("v8 folded ticket end precedes the durable boundary")?,
        )
        .context("v8 folded ticket index exceeds usize")?;
        let Some(ticket) = state.legacy.tickets.get(index) else {
            break;
        };
        let batch_digest = if let Some(ring) = &inner.progress_ring {
            ring.read(inner.segment_incarnation, ticket.assignment.segment_ticket)?
                .digest_ready
        } else {
            ticket.digest_ready
        };
        let Some(batch_digest) = batch_digest else {
            break;
        };
        ensure!(
            ticket.assignment.segment_ticket == state.legacy.folded_ticket_end,
            "v8 ordered digest fold encountered a noncontiguous ticket"
        );
        let logical_batch_bytes = u64::try_from(ticket.plan.logical_batch_bytes)
            .context("v8 folded logical batch length exceeds u64")?;
        #[cfg(feature = "bench")]
        let digest_hol_started_at = ticket.digest_hol_started_at;
        #[cfg(feature = "bench")]
        let hash_started = super::digest::should_sample_hash_cpu(state.legacy.folded_ticket_end)
            .then(super::digest::thread_cpu_time_ns);
        let prefix_digest = super::digest::advance_prefix(
            &state.legacy.folded_prefix_digest,
            state.legacy.folded_ticket_end,
            logical_batch_bytes,
            &batch_digest.batch_digest,
        );
        #[cfg(feature = "bench")]
        if let Some(hash_started) = hash_started {
            state.legacy.ordered_link_hash_cpu_ns = state
                .legacy
                .ordered_link_hash_cpu_ns
                .saturating_add(super::digest::thread_cpu_time_ns().saturating_sub(hash_started));
        }
        let next_ticket = state
            .legacy
            .folded_ticket_end
            .checked_add(1)
            .context("v8 folded ticket cursor overflows")?;
        state.legacy.tickets[index].prefix_digest_after = Some(prefix_digest);
        #[cfg(feature = "bench")]
        {
            state.legacy.tickets[index].digest_hol_started_at = None;
            if let (Some(profile), Some(started_at)) = (hol_profile, digest_hol_started_at) {
                profile.record_wal_v8_digest_order_hol(elapsed_ns(started_at, Instant::now()));
            }
        }
        state.legacy.folded_ticket_end = next_ticket;
        state.legacy.folded_prefix_digest = prefix_digest;
    }

    Ok(())
}

#[cfg(feature = "bench")]
fn refresh_data_completion_order_hol(inner: &CoordinatorInner, state: &mut CoordinatorState) {
    if !inner.hol_diagnostics_enabled.load(Ordering::Acquire) {
        return;
    }
    let Some(profile) = inner.profile.load_full() else {
        return;
    };

    let now = Instant::now();
    let mut prefix_open = true;
    for ticket in &mut state.legacy.tickets {
        let ready = ticket.data_complete;
        if prefix_open && ready {
            if let Some(started_at) = ticket.data_completion_hol_started_at.take() {
                profile.record_wal_v8_data_completion_hol(elapsed_ns(started_at, now));
            }
        } else if ready {
            ticket.data_completion_hol_started_at.get_or_insert(now);
        } else {
            prefix_open = false;
        }
    }
}

#[cfg(feature = "bench")]
fn advance_completion_timeline_prefix(state: &mut CoordinatorState) {
    state.legacy.completion_timeline_frontier_ready_end = state
        .legacy
        .completion_timeline_frontier_ready_end
        .max(state.protocol.durable_ticket_end);
    let previous_end = state.legacy.completion_timeline_frontier_ready_end;
    while let Some(index) = state
        .legacy
        .completion_timeline_frontier_ready_end
        .checked_sub(state.protocol.durable_ticket_end)
        .and_then(|offset| usize::try_from(offset).ok())
    {
        let Some(ticket) = state.legacy.tickets.get(index) else {
            break;
        };
        if ticket.assignment.segment_ticket != state.legacy.completion_timeline_frontier_ready_end
            || !ticket.is_frontier_ready()
        {
            break;
        }
        state.legacy.completion_timeline_frontier_ready_end += 1;
    }

    if state.legacy.completion_timeline_frontier_ready_end > previous_end {
        let now = Instant::now();
        let ready_end = state.legacy.completion_timeline_frontier_ready_end;
        for sample in state
            .legacy
            .completion_timeline_samples
            .range_mut((
                std::ops::Bound::Excluded(previous_end),
                std::ops::Bound::Included(ready_end),
            ))
            .map(|(_, sample)| sample)
        {
            sample.prefix_ready_at = Some(now);
        }
    }
}

#[cfg(feature = "bench")]
fn data_complete_prefix_end(state: &CoordinatorState) -> u64 {
    let completed = state
        .legacy
        .tickets
        .iter()
        .take_while(|ticket| ticket.data_complete)
        .count();
    state
        .protocol
        .durable_ticket_end
        .saturating_add(u64::try_from(completed).unwrap_or(u64::MAX))
}

#[cfg(feature = "bench")]
fn completion_timeline_duration_ns(start: Option<Instant>, end: Option<Instant>) -> Option<u64> {
    Some(
        end?.checked_duration_since(start?)?
            .as_nanos()
            .min(u64::MAX as u128) as u64,
    )
}

#[cfg(feature = "bench")]
fn elapsed_ns(started_at: Instant, ended_at: Instant) -> u64 {
    ended_at
        .saturating_duration_since(started_at)
        .as_nanos()
        .min(u64::MAX as u128) as u64
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct WalV8PrecheckedDeferredAdmission {
    plan_template: WalV8AdmissionPlan,
    data_bytes: u64,
    reserved_bytes: u64,
}

fn validate_plan_shape(
    logical_batch_bytes: usize,
    fragment_count: u32,
    frame_buffer_bytes: usize,
) -> Result<(u64, u64)> {
    let logical_batch_bytes = u64::try_from(logical_batch_bytes)?;
    let expected_fragment_count = codec::data_fragment_count(logical_batch_bytes)
        .context("v8 admission logical batch length is outside wire bounds")?;
    ensure!(
        expected_fragment_count == fragment_count,
        "v8 admission fragment count differs from its logical batch size"
    );
    let expected_frame_bytes = usize::try_from(expected_fragment_count)?
        .checked_mul(WAL_V8_FRAME_LEN)
        .context("v8 admission DATA frame length overflows")?;
    ensure!(
        expected_frame_bytes == frame_buffer_bytes,
        "v8 admission frame buffer length differs from its fragment count"
    );
    let data_bytes = u64::try_from(frame_buffer_bytes)?;
    let reserved_bytes = logical_batch_bytes
        .checked_add(data_bytes)
        .context("v8 admitted buffer reservation overflows")?;

    Ok((data_bytes, reserved_bytes))
}

fn validate_plan(plan: WalV8AdmissionPlan) -> Result<(u64, u64)> {
    ensure!(plan.commit_ts > 0, "v8 admission commit timestamp is zero");
    ensure!(
        plan.recorded_at.nanos < 1_000_000_000,
        "v8 admission recorded-at timestamp is invalid"
    );

    validate_plan_shape(
        plan.logical_batch_bytes,
        plan.fragment_count,
        plan.frame_buffer_bytes,
    )
}

fn signal_change(inner: &CoordinatorInner, state: &mut CoordinatorState) {
    state.protocol.change_generation = state.protocol.change_generation.wrapping_add(1);
    if state.protocol.changed_waiters > 0 {
        inner.changed.notify_all();
    }
}

fn signal_durability_progress(inner: &CoordinatorInner, state: &mut CoordinatorState) {
    state.protocol.durability_generation = state.protocol.durability_generation.wrapping_add(1);
    inner.durability_changed.notify_all();
}

fn notify_terminal_followers(
    _inner: &CoordinatorInner,
    state: &mut CoordinatorState,
    _poison: bool,
) {
    #[cfg(feature = "bench")]
    let notification_batch = if state.protocol.follower_waiters.is_empty() {
        None
    } else {
        begin_durability_notification_batch(_inner, state)
    };
    #[cfg(feature = "bench")]
    let mut notified = 0;
    for (_, waiter) in &mut state.protocol.follower_waiters {
        if waiter.condvar.notify_one() {
            #[cfg(feature = "bench")]
            {
                notified += 1;
                note_durability_follower_notification(waiter, notification_batch);
            }
        }
    }
    #[cfg(feature = "bench")]
    finish_durability_notification_batch(state, notification_batch, notified);
    #[cfg(feature = "bench")]
    if notified > 0
        && let Some(profile) = _inner.profile.load().as_ref()
        && profile.wal_v8_durability_sample_every() > 0
    {
        use crate::mem_table::WalV8AcquireCounter as Counter;
        let counter = if _poison {
            Counter::PoisonWakeups
        } else {
            Counter::CloseWakeups
        };
        profile.record_wal_v8_acquire(counter, notified);
    }
}

fn notify_covered_followers(_inner: &CoordinatorInner, state: &mut CoordinatorState) -> u64 {
    let durable_ticket_end = state.protocol.durable_ticket_end;
    let covered = state
        .protocol
        .follower_waiters
        .partition_point(|((ticket_end, _), _)| *ticket_end <= durable_ticket_end);
    #[cfg(feature = "bench")]
    let notification_batch = if covered != 0 {
        begin_durability_notification_batch(_inner, state)
    } else {
        None
    };
    let mut notified = 0;
    for (_, waiter) in &mut state.protocol.follower_waiters[..covered] {
        if waiter.condvar.notify_one() {
            notified += 1;
            #[cfg(feature = "bench")]
            note_durability_follower_notification(waiter, notification_batch);
        }
    }
    #[cfg(feature = "bench")]
    finish_durability_notification_batch(state, notification_batch, notified);
    notified
}

#[cfg(feature = "bench")]
fn begin_durability_notification_batch(
    inner: &CoordinatorInner,
    state: &mut CoordinatorState,
) -> Option<DurabilityFollowerNotificationBatch> {
    if !inner
        .profile
        .load()
        .as_ref()
        .is_some_and(|profile| profile.wal_v8_durability_sample_every() > 0)
    {
        return None;
    }
    state.protocol.durability_notification_generation = state
        .protocol
        .durability_notification_generation
        .wrapping_add(1);
    Some(DurabilityFollowerNotificationBatch {
        generation: state.protocol.durability_notification_generation,
    })
}

#[cfg(feature = "bench")]
fn note_durability_follower_notification(
    waiter: &mut DurabilityFollowerWaiter,
    batch: Option<DurabilityFollowerNotificationBatch>,
) {
    if let Some(batch) = batch {
        waiter.notification = Some(DurabilityFollowerNotification {
            generation: batch.generation,
            notified_at: Some(Instant::now()),
            notified_waiters: 0,
        });
    }
}

#[cfg(feature = "bench")]
fn finish_durability_notification_batch(
    state: &mut CoordinatorState,
    batch: Option<DurabilityFollowerNotificationBatch>,
    notified_waiters: u64,
) {
    if notified_waiters == 0 {
        return;
    }
    let Some(batch) = batch else {
        return;
    };
    for (_, waiter) in &mut state.protocol.follower_waiters {
        if let Some(notification) = waiter
            .notification
            .as_mut()
            .filter(|notification| notification.generation == batch.generation)
        {
            notification.notified_waiters = notified_waiters;
        }
    }
}

fn signal_progress_token(inner: &CoordinatorInner) {
    let _ = try_signal_progress_token(inner);
}

fn try_signal_progress_token(inner: &CoordinatorInner) -> Result<()> {
    let Some(sender) = &inner.progress_token_sender else {
        anyhow::bail!("v8 progress token sender is unavailable");
    };
    let result = sender.try_send(());
    #[cfg(feature = "bench")]
    if inner
        .data_completion_timestamps_enabled
        .load(Ordering::Relaxed)
        || inner.progress_counters_enabled.load(Ordering::Relaxed)
    {
        inner
            .progress_token_attempts
            .fetch_add(1, Ordering::Relaxed);
        if result.is_ok() {
            inner.progress_token_accepts.fetch_add(1, Ordering::Relaxed);
        }
    }
    match result {
        Ok(()) | Err(crossbeam_channel::TrySendError::Full(())) => Ok(()),
        Err(crossbeam_channel::TrySendError::Disconnected(())) => {
            anyhow::bail!("v8 progress token receiver disconnected")
        }
    }
}

struct CreditReservationGuard<'a> {
    inner: &'a CoordinatorInner,
    bytes: u64,
    armed: bool,
}

impl Drop for CreditReservationGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.inner.release_credit_atomic(1, self.bytes);
            if self.inner.credit_waiters_pending.load(Ordering::SeqCst) > 0 {
                self.inner.refill_or_drain_credit_queue(false);
            }
        }
    }
}

const CREDIT_TICKET_SHIFT: u32 = 48;
const MAX_PACKED_CREDIT_BYTES: u64 = (1u64 << CREDIT_TICKET_SHIFT) - 1;
const MAX_PACKED_CREDIT_TICKETS: usize = u16::MAX as usize;

#[inline]
fn pack_credit(tickets: usize, bytes: u64) -> u64 {
    debug_assert!(
        tickets <= MAX_PACKED_CREDIT_TICKETS,
        "packed credit tickets overflow u16: {tickets}"
    );
    debug_assert!(
        bytes <= MAX_PACKED_CREDIT_BYTES,
        "packed credit bytes overflow 48 bits: {bytes}"
    );
    ((tickets as u64) << CREDIT_TICKET_SHIFT) | bytes
}

#[inline]
fn unpack_credit(packed: u64) -> (usize, u64) {
    let tickets = (packed >> CREDIT_TICKET_SHIFT) as usize;
    let bytes = packed & MAX_PACKED_CREDIT_BYTES;
    (tickets, bytes)
}

impl CoordinatorInner {
    #[inline]
    fn credit_in_use(&self) -> (usize, u64) {
        unpack_credit(self.credit_in_use.load(Ordering::Acquire))
    }

    #[inline]
    fn credit_tickets_in_use(&self) -> usize {
        self.credit_in_use().0
    }

    #[inline]
    fn credit_bytes_in_use(&self) -> u64 {
        self.credit_in_use().1
    }

    fn try_reserve_bytes_atomic(&self, bytes: u64) -> bool {
        if bytes == 0 {
            return true;
        }
        let max_bytes = self.max_inflight_bytes.min(MAX_PACKED_CREDIT_BYTES);
        let mut current = self.credit_in_use.load(Ordering::SeqCst);
        loop {
            let (tickets, current_bytes) = unpack_credit(current);
            let Some(next_bytes) = current_bytes.checked_add(bytes) else {
                return false;
            };
            if next_bytes > max_bytes {
                return false;
            }
            let next = pack_credit(tickets, next_bytes);
            match self.credit_in_use.compare_exchange_weak(
                current,
                next,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(observed) => current = observed,
            }
        }
    }

    // Mirror the parking_lot critical section so Loom can schedule contenders
    // without blocking its scheduler inside a native mutex. Only the async
    // credit paths and terminal transitions participate in these models.
    #[inline]
    fn lock_credit_state(&self) -> CreditStateGuard<'_> {
        #[cfg(all(test, loom))]
        let credit_lock = self.credit_lock.lock().unwrap();
        let state = self.credit_sync.state.lock();
        CreditStateGuard {
            #[cfg(all(test, loom))]
            credit_lock: Some(credit_lock),
            state: Some(state),
        }
    }

    fn refill_or_drain_credit_locked(
        &self,
        credit: &mut CreditQueueState,
        force_terminal_check: bool,
    ) -> (SmallVec<[Waker; MAX_UNCLAIMED_CREDIT_GRANTS]>, bool) {
        let mut waking: SmallVec<[Waker; MAX_UNCLAIMED_CREDIT_GRANTS]> = SmallVec::new();
        let mut notify_blocking = false;
        let flags = self.lifecycle_flags.load(Ordering::SeqCst);
        let is_terminal = (flags & (COORDINATOR_FLAG_POISONED | COORDINATOR_FLAG_CLOSED)) != 0;
        if is_terminal {
            let pending = std::mem::take(&mut credit.waiters);
            if !pending.is_empty() {
                self.credit_waiters_pending
                    .fetch_sub(pending.len(), Ordering::SeqCst);
                for waiter in pending.into_values() {
                    if let Some(waker) = waiter.waker {
                        waking.push(waker);
                    } else {
                        notify_blocking = true;
                    }
                }
            }
            // A grant owns capacity until claimed, cancelled, or revoked here.
            for grant in std::mem::take(&mut credit.grants).into_values() {
                self.release_credit_atomic(1, grant.bytes);
            }
            if force_terminal_check {
                notify_blocking = true;
            }
        } else if !credit.waiters.is_empty() {
            let before = credit.waiters.len();
            while credit.grants.len() < MAX_UNCLAIMED_CREDIT_GRANTS
                && let Some((&id, head)) = credit.waiters.first_key_value()
            {
                if self.try_reserve_credit_atomic(head.bytes).is_err() {
                    break;
                }
                let (_, waiter) = credit.waiters.pop_first().unwrap();
                credit.grants.insert(
                    id,
                    CreditGrant {
                        #[cfg(feature = "bench")]
                        granted_at: Instant::now(),
                        bytes: waiter.bytes,
                    },
                );
                if let Some(waker) = waiter.waker {
                    waking.push(waker);
                } else {
                    notify_blocking = true;
                }
            }
            let granted = before - credit.waiters.len();
            if granted > 0 {
                #[cfg(feature = "bench")]
                if let Some(profile) = self.profile.load().as_ref() {
                    let unclaimed = credit.grants.len() as u64;
                    profile
                        .wal_v8_credit_grant_batches
                        .fetch_add(1, Ordering::Relaxed);
                    profile
                        .wal_v8_credit_grants
                        .fetch_add(granted as u64, Ordering::Relaxed);
                    profile
                        .wal_v8_credit_grant_batch_max
                        .fetch_max(granted as u64, Ordering::Relaxed);
                    profile
                        .wal_v8_credit_unclaimed_sum
                        .fetch_add(unclaimed, Ordering::Relaxed);
                    profile
                        .wal_v8_credit_unclaimed_max
                        .fetch_max(unclaimed, Ordering::Relaxed);
                }
                self.credit_waiters_pending
                    .fetch_sub(granted, Ordering::SeqCst);
            }
            if !notify_blocking
                && !credit.waiters.is_empty()
                && self.credit_tickets_in_use() == 0
                && credit.waiters.values().any(|waiter| waiter.waker.is_none())
            {
                notify_blocking = true;
            }
        }
        (waking, notify_blocking)
    }

    fn dispatch_credit_wakeups(
        &self,
        waking: SmallVec<[Waker; MAX_UNCLAIMED_CREDIT_GRANTS]>,
        notify_blocking: bool,
    ) {
        if notify_blocking {
            self.credit_sync.changed.notify_all();
        }
        let wake_len = waking.len();
        if wake_len > 0 {
            let force_inline = self.should_force_inline_wake();
            self.wake_offloader
                .dispatch_iter(waking, wake_len, force_inline);
        }
    }

    fn refill_and_drop_credit_state(&self, mut credit: CreditStateGuard<'_>) {
        let (waking, notify_blocking) = if self.credit_waiters_pending.load(Ordering::SeqCst) > 0 {
            self.refill_or_drain_credit_locked(&mut credit, false)
        } else {
            (SmallVec::new(), false)
        };
        drop(credit);
        self.dispatch_credit_wakeups(waking, notify_blocking);
    }

    fn refill_or_drain_credit_queue(&self, force_terminal_check: bool) {
        let mut credit = self.lock_credit_state();
        let (waking, notify_blocking) =
            self.refill_or_drain_credit_locked(&mut credit, force_terminal_check);
        drop(credit);
        self.dispatch_credit_wakeups(waking, notify_blocking);
    }

    /// Both blocking acquisition paths join the same FIFO as futures. A
    /// notification alone never entitles a caller to skip an older request.
    fn try_blocking_credit(
        &self,
        credit: &mut CreditQueueState,
        bytes: u64,
        waiter: &mut Option<u64>,
        holds_preparation_bytes: bool,
    ) -> Result<bool> {
        let flags = self.lifecycle_flags.load(Ordering::SeqCst);
        ensure!(
            (flags & COORDINATOR_FLAG_POISONED) == 0,
            "v8 Parallel coordinator is poisoned"
        );
        if (flags & COORDINATOR_FLAG_CLOSED) != 0 {
            return Err(anyhow::Error::new(WalV8CoordinatorClosedError));
        }
        if let Some(id) = *waiter {
            if credit.grants.remove(&id).is_some() {
                return Ok(true);
            }
        } else {
            if credit.waiters.is_empty() && self.try_reserve_credit_atomic(bytes).is_ok() {
                return Ok(true);
            }
            let id = credit.next_waiter_id;
            credit.next_waiter_id = id.wrapping_add(1);
            self.credit_waiters_pending.fetch_add(1, Ordering::SeqCst);
            credit
                .waiters
                .insert(id, ResourceCreditWaiter { bytes, waker: None });
            *waiter = Some(id);
        }
        // Recheck after publishing the waiter count to pair with lock-free
        // releases. Preparation alone can fill the byte window indefinitely.
        let id = waiter.unwrap();
        let (tickets, used) = self.credit_in_use();
        let acquired = credit
            .waiters
            .first_key_value()
            .is_some_and(|(&head, _)| head == id)
            && self.try_reserve_credit_atomic(bytes).is_ok();
        // Preflight credit and zero-preparation-byte admissions can wait behind a
        // larger head. Only an uncredited admission that already holds
        // preparation bytes must fail fast so it cannot self-deadlock behind a
        // head that needs those bytes to advance.
        let free = self.max_inflight_bytes.saturating_sub(used);
        let stalled = tickets == 0
            && (bytes > free
                || (holds_preparation_bytes
                    && credit
                        .waiters
                        .first_key_value()
                        .is_some_and(|(_, head)| head.bytes > free)));
        if acquired || stalled {
            credit.waiters.remove(&id);
            self.credit_waiters_pending.fetch_sub(1, Ordering::SeqCst);
            ensure!(acquired, "v8 Parallel buffer reservation is full");
        }
        Ok(acquired)
    }

    fn try_reserve_credit_atomic(&self, bytes: u64) -> std::result::Result<(), (usize, u64)> {
        let max_bytes = self.max_inflight_bytes.min(MAX_PACKED_CREDIT_BYTES);
        let mut current = self.credit_in_use.load(Ordering::SeqCst);
        loop {
            let (tickets, current_bytes) = unpack_credit(current);
            if tickets >= self.max_inflight_tickets {
                return Err((tickets, current_bytes));
            }
            let Some(next_bytes) = current_bytes.checked_add(bytes) else {
                return Err((tickets, current_bytes));
            };
            if next_bytes > max_bytes {
                return Err((tickets, current_bytes));
            }
            let next = pack_credit(tickets + 1, next_bytes);
            match self.credit_in_use.compare_exchange_weak(
                current,
                next,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return Ok(()),
                Err(observed) => current = observed,
            }
        }
    }

    fn release_credit_atomic(&self, tickets: usize, bytes: u64) {
        if tickets == 0 && bytes == 0 {
            return;
        }
        let delta = pack_credit(tickets, bytes);
        let prev = self.credit_in_use.fetch_sub(delta, Ordering::SeqCst);
        let (prev_tickets, prev_bytes) = unpack_credit(prev);
        debug_assert!(prev_tickets >= tickets, "credit_tickets_in_use underflow");
        debug_assert!(prev_bytes >= bytes, "credit_bytes_in_use underflow");
    }

    fn try_acquire_credit_uncontended(
        &self,
        coordinator: &WalV8ParallelCoordinator,
        bytes: u64,
    ) -> Option<WalV8AsyncResourceCredit> {
        // Soft FIFO: checking `credit_waiters_pending` before the CAS routes any
        // arrival behind an already-parked waiter onto the slow path without
        // forcing post-CAS rollbacks under concurrent enqueue races.
        if bytes > self.max_inflight_bytes
            || self.lifecycle_flags.load(Ordering::Acquire) != 0
            || self.credit_waiters_pending.load(Ordering::Acquire) != 0
        {
            return None;
        }
        if self.try_reserve_credit_atomic(bytes).is_err() {
            return None;
        }
        // SeqCst load pairs with SeqCst `lifecycle_flags.fetch_or` on close/poison
        // and SeqCst `credit_in_use` CAS above so no reservation slips past close.
        if self.lifecycle_flags.load(Ordering::SeqCst) != 0 {
            self.release_credit_atomic(1, bytes);
            if self.credit_waiters_pending.load(Ordering::SeqCst) > 0 {
                self.refill_or_drain_credit_queue(false);
            }
            return None;
        }
        Some(WalV8AsyncResourceCredit {
            coordinator: coordinator.clone(),
            bytes,
            consumed: false,
        })
    }

    #[inline]
    fn should_force_inline_wake(&self) -> bool {
        self.legacy_driver_state_enabled.load(Ordering::Acquire)
            || (self.lifecycle_flags.load(Ordering::Acquire)
                & (COORDINATOR_FLAG_CLOSED | COORDINATOR_FLAG_POISONED))
                != 0
    }

    fn notify_worker_retry_if_interested(&self) {
        if !self.event_driven_worker_retry.load(Ordering::Relaxed) {
            return;
        }
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.worker_retry_interest.load(Ordering::Relaxed)
            && self.worker_retry_interest.swap(false, Ordering::AcqRel)
        {
            self.worker_retry_notified.store(true, Ordering::Release);
            #[cfg(test)]
            if let Some(observer) = self.worker_retry_wake_observer_for_test.lock().as_ref() {
                observer();
            }
            if let Some(wake) = self.embedded_worker_wake.get() {
                wake();
            }
        }
    }
}

struct PreparedValidatedPrefixRetirement {
    ticket_count: usize,
    reserved_bytes: u64,
    batch_ticket_count: usize,
}

struct PreparedLegacyRetirement {
    ticket_count: usize,
    prefix_reserved_bytes: u64,
    retired_batch_tickets: usize,
    next_outstanding_batch_tickets: usize,
    #[cfg(feature = "bench")]
    remaining_ready_data_bytes: Option<u64>,
}

fn prepare_validated_prefix_retirement(
    inner: &CoordinatorInner,
    state: &CoordinatorState,
    reservation: WalV8FrontierReservation,
    frontier_end: u64,
    ticket_count: usize,
    prefix: super::worker_durability::ValidatedReadyPrefix,
) -> Result<PreparedValidatedPrefixRetirement> {
    if ticket_count == 0
        || ticket_count > state.protocol.inflight_tickets()
        || prefix.segment_incarnation != inner.segment_incarnation
        || prefix.ticket_start != state.protocol.durable_ticket_end
        || prefix.ticket_end != reservation.ticket_end
        || prefix.prefix_digest != reservation.prefix_digest
        || reservation.preceding_ticket_end < reservation.ticket_end
        || reservation.preceding_ticket_end > state.protocol.next_ticket
        || frontier_end > inner.max_file_size
        || prefix.reserved_bytes > state.resources.reserved_bytes
        || prefix.batch_ticket_count > state.resources.outstanding_batch_tickets
    {
        anyhow::bail!("v8 durable FRONTIER covers an invalid ValidatedReadyPrefix");
    }
    Ok(PreparedValidatedPrefixRetirement {
        ticket_count,
        reserved_bytes: prefix.reserved_bytes,
        batch_ticket_count: prefix.batch_ticket_count,
    })
}

fn prepare_legacy_retirement(
    inner: &CoordinatorInner,
    state: &CoordinatorState,
    reservation: WalV8FrontierReservation,
    frontier_end: u64,
    ticket_count: usize,
) -> Result<PreparedLegacyRetirement> {
    let valid_ticket_prefix = (|| -> Result<bool> {
        if ticket_count == 0 || ticket_count > state.legacy.tickets.len() {
            return Ok(false);
        }
        if let Some(cursor) = state.legacy.ready_cursor {
            return Ok(reservation.ticket_end <= cursor.ticket_end
                && state.legacy.tickets[ticket_count - 1]
                    .assignment
                    .segment_ticket
                    == reservation.ticket_end - 1);
        }
        for (index, entry) in state.legacy.tickets.iter().take(ticket_count).enumerate() {
            let Some(expected_ticket) = u64::try_from(index)
                .ok()
                .and_then(|index| state.protocol.durable_ticket_end.checked_add(index))
            else {
                return Ok(false);
            };
            if entry.assignment.segment_ticket != expected_ticket
                || !ticket_is_frontier_ready(inner, entry)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    })()
    .context("validate v8 durable FRONTIER ticket readiness")?;
    let Some(prefix_reserved_bytes) = state
        .legacy
        .tickets
        .iter()
        .take(ticket_count)
        .try_fold(0_u64, |total, entry| {
            total.checked_add(entry.reserved_bytes)
        })
    else {
        anyhow::bail!("v8 durable ticket reservation sum overflows");
    };
    if !valid_ticket_prefix
        || state.legacy.tickets[ticket_count - 1].prefix_digest_after
            != Some(reservation.prefix_digest)
        || reservation.preceding_ticket_end < reservation.ticket_end
        || reservation.preceding_ticket_end > state.protocol.next_ticket
        || frontier_end > inner.max_file_size
        || prefix_reserved_bytes > state.resources.reserved_bytes
    {
        anyhow::bail!("v8 durable FRONTIER covers an invalid ticket prefix");
    }
    #[cfg(feature = "bench")]
    let remaining_ready_data_bytes = if let Some(cursor) = state.legacy.ready_cursor {
        let remaining = if reservation.ticket_end == cursor.ticket_end {
            0
        } else {
            let covered_data_bytes = state
                .legacy
                .tickets
                .iter()
                .take(ticket_count)
                .map(|ticket| ticket.plan.frame_buffer_bytes as u64)
                .sum();
            let Some(remaining) = cursor.data_bytes.checked_sub(covered_data_bytes) else {
                anyhow::bail!("v8 ready prefix DATA byte count underflows");
            };
            remaining
        };
        Some(remaining)
    } else {
        None
    };
    let retired_batch_tickets = state
        .legacy
        .tickets
        .iter()
        .take(ticket_count)
        .filter(|ticket| ticket.plan.write_class == WalV8WriteClass::Batch)
        .count();
    let Some(next_outstanding_batch_tickets) = state
        .resources
        .outstanding_batch_tickets
        .checked_sub(retired_batch_tickets)
    else {
        anyhow::bail!("v8 outstanding_batch_tickets underflowed on Batch retirement");
    };
    Ok(PreparedLegacyRetirement {
        ticket_count,
        prefix_reserved_bytes,
        retired_batch_tickets,
        next_outstanding_batch_tickets,
        #[cfg(feature = "bench")]
        remaining_ready_data_bytes,
    })
}

fn commit_prepared_frontier_retirement<T>(
    inner: &CoordinatorInner,
    state: &mut DurabilityStateGuard<'_>,
    reservation: WalV8FrontierReservation,
    frontier_end: u64,
    prepared: Result<T>,
) -> Result<T> {
    let mut alloc = AllocatorStateGuard::new(inner, inner.allocator.lock());
    if alloc.poisoned {
        drop(alloc);
        poison_locked(inner, state);
        anyhow::bail!("v8 Parallel coordinator is poisoned");
    }
    if !validate_frontier_reservation_locked(&alloc, &reservation, frontier_end) {
        drop(alloc);
        poison_locked(inner, state);
        anyhow::bail!("v8 durable FRONTIER differs from its active reservation");
    }
    let prepared = match prepared {
        Ok(prepared) => prepared,
        Err(error) => {
            drop(alloc);
            poison_locked(inner, state);
            return Err(error);
        }
    };
    if let Some(progress_ring) = &inner.progress_ring
        && let Err(error) =
            progress_ring.retire_prefix(state.protocol.durable_ticket_end, reservation.ticket_end)
    {
        drop(alloc);
        poison_locked(inner, state);
        return Err(error).context("retire v8 progress ring durable prefix");
    }
    commit_frontier_allocator_locked(&mut alloc, reservation, frontier_end);
    drop(alloc);
    Ok(prepared)
}

fn validate_frontier_reservation_locked(
    alloc: &FrontierAllocatorState,
    reservation: &WalV8FrontierReservation,
    frontier_end: u64,
) -> bool {
    alloc.pending_frontiers.front() == Some(reservation)
        && frontier_end >= alloc.last_frontier_end
        && frontier_end <= alloc.next_data_offset
        && reservation.preceding_ticket_end <= alloc.placed_ticket_end
        && alloc.placed_ticket_end <= alloc.next_ticket
}

fn commit_frontier_allocator_locked(
    alloc: &mut FrontierAllocatorState,
    reservation: WalV8FrontierReservation,
    frontier_end: u64,
) {
    alloc.durable_ticket_end = reservation.ticket_end;
    alloc.last_frontier_end = frontier_end;
    alloc.last_frontier_ticket_end = alloc
        .last_frontier_ticket_end
        .max(reservation.preceding_ticket_end);
    let popped = alloc.pending_frontiers.pop_front();
    debug_assert_eq!(popped, Some(reservation));
}

fn poison_locked(inner: &CoordinatorInner, state: &mut DurabilityStateGuard<'_>) {
    AllocatorStateGuard::new(inner, inner.allocator.lock()).poisoned = true;
    if !state.protocol.poisoned {
        state.protocol.poisoned = true;
        inner
            .lifecycle_flags
            .fetch_or(COORDINATOR_FLAG_POISONED, Ordering::SeqCst);
        if let Some(ring) = &inner.progress_ring {
            ring.poisoned.store(true, Ordering::Release);
        }
        signal_progress_token(inner);
        signal_change(inner, state);
        signal_durability_progress(inner, state);
        notify_terminal_followers(inner, state, true);
        if let Some(wake) = inner.embedded_worker_wake.get() {
            state.post_drop_wake = Some(Arc::clone(wake));
        }
        if let Some(condvar) = inner.frames_ready_condvar.get() {
            state.post_drop_frames_ready = Some(Arc::clone(condvar));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        pitr::{ArchiveEpochId, ChainAnchor, SegmentId, TimelineId, WalBatch, WalEntry},
        wal::v8::prepare::{PreparedWalV8Batch, WalV8WriteClass},
    };

    fn header() -> WalV8Header {
        let archive_epoch_id = ArchiveEpochId([0x22; 16]);

        WalV8Header {
            timeline_id: TimelineId([0x11; 16]),
            archive_epoch_id,
            segment_id: SegmentId(7),
            predecessor: ChainAnchor::Genesis { archive_epoch_id },
            incarnation: [0x44; 16],
            flags: 0,
            lane_id: 0,
            lane_count: 0,
        }
    }

    #[cfg(loom)]
    mod loom_tests;

    fn coordinator_with_byte_limit(
        max_inflight_tickets: usize,
        max_inflight_bytes: u64,
    ) -> Result<WalV8ParallelCoordinator> {
        coordinator_with_limits(max_inflight_tickets, max_inflight_bytes, MAX_WAL_FILE_SIZE)
    }

    fn coordinator_with_limits(
        max_inflight_tickets: usize,
        max_inflight_bytes: u64,
        max_file_size: u64,
    ) -> Result<WalV8ParallelCoordinator> {
        let wal_header = header();

        WalV8ParallelCoordinator::new(
            wal_header,
            WalV8ParallelConfig {
                next_ticket: 0,
                next_data_offset: DATA_START,
                last_commit_ts: 0,
                last_recorded_at: None,
                durable_prefix_digest: wal_header.initial_prefix_digest()?,
                max_inflight_tickets,
                max_inflight_bytes,
                max_file_size,
                progress_mode: WalV8ProgressMode::Eager,
            },
        )
    }

    fn coordinator_with_progress_ring(
        capacity: usize,
        next_ticket: u64,
    ) -> Result<WalV8ParallelCoordinator> {
        coordinator_with_progress_mode(capacity, next_ticket, WalV8ProgressMode::Cursor)
    }

    fn coordinator_with_progress_mode(
        capacity: usize,
        next_ticket: u64,
        progress_mode: WalV8ProgressMode,
    ) -> Result<WalV8ParallelCoordinator> {
        let wal_header = header();
        let durable_prefix_digest = if next_ticket == 0 {
            wal_header.initial_prefix_digest()?
        } else {
            [0xa7; 32]
        };
        let next_data_offset = DATA_START
            .checked_add(next_ticket.saturating_sub(1).saturating_mul(FRAME_LEN_U64))
            .context("test progress ring DATA offset overflows")?;

        WalV8ParallelCoordinator::new(
            wal_header,
            WalV8ParallelConfig {
                next_ticket,
                next_data_offset,
                last_commit_ts: next_ticket.saturating_mul(10),
                last_recorded_at: (next_ticket > 0).then_some(RecordedAt {
                    secs: i64::try_from(next_ticket.saturating_mul(10)).unwrap_or(i64::MAX),
                    nanos: 17,
                }),
                durable_prefix_digest,
                max_inflight_tickets: capacity,
                max_inflight_bytes: 64 * 1024 * 1024,
                max_file_size: MAX_WAL_FILE_SIZE,
                progress_mode,
            },
        )
    }

    fn coordinator(max_inflight_tickets: usize) -> Result<WalV8ParallelCoordinator> {
        coordinator_with_byte_limit(max_inflight_tickets, 64 * 1024 * 1024)
    }

    fn set_durable_ticket_end_for_test(coordinator: &WalV8ParallelCoordinator, ticket_end: u64) {
        coordinator.set_durable_ticket_end_for_test(ticket_end);
    }

    #[test]
    fn poison_ticket_prefix_if_pending_fast_path_skips_state_lock_when_already_durable()
    -> Result<()> {
        let coordinator = coordinator(4)?;
        set_durable_ticket_end_for_test(&coordinator, 3);

        // Hold `state` across the call: an already-durable prefix check must
        // succeed via `durable_ticket_end_atomic` without deadlocking on `state`.
        let _state_guard = coordinator.inner.state.lock();
        let covered = coordinator.poison_ticket_prefix_if_pending(3);
        assert!(covered.covers(&coordinator, 2));
        assert!(!covered.covers(&coordinator, 3));
        assert!(!coordinator.is_poisoned());

        Ok(())
    }

    fn counting_waker(
        counter: Arc<std::sync::atomic::AtomicUsize>,
        inner_weak: std::sync::Weak<CoordinatorInner>,
    ) -> Waker {
        struct CountingWake {
            counter: Arc<std::sync::atomic::AtomicUsize>,
            inner_weak: std::sync::Weak<CoordinatorInner>,
        }
        impl std::task::Wake for CountingWake {
            fn wake(self: Arc<Self>) {
                if let Some(inner) = self.inner_weak.upgrade() {
                    assert!(
                        inner.state.try_lock().is_some(),
                        "waker.wake() must run after state.lock() is released"
                    );
                }
                self.counter.fetch_add(1, Ordering::SeqCst);
            }

            fn wake_by_ref(self: &Arc<Self>) {
                if let Some(inner) = self.inner_weak.upgrade() {
                    assert!(
                        inner.state.try_lock().is_some(),
                        "waker.wake_by_ref() must run after state.lock() is released"
                    );
                }
                self.counter.fetch_add(1, Ordering::SeqCst);
            }
        }
        Waker::from(Arc::new(CountingWake {
            counter,
            inner_weak,
        }))
    }

    #[test]
    fn wake_segment_driver_waiters_fast_path_skips_state_lock_when_empty() -> Result<()> {
        let coordinator = coordinator(4)?;
        coordinator.enable_segment_driver();

        // Hold `state` across both calls: when `segment_driver_wakes_pending`
        // is false, neither method may acquire `state.lock()`.
        let _state = coordinator.inner.state.lock();
        coordinator.wake_segment_driver_waiters();
        coordinator.wake_segment_driver_waiters_if_enabled();
        assert!(
            !coordinator
                .inner
                .segment_driver_wakes_pending
                .load(Ordering::Acquire)
        );

        Ok(())
    }

    #[test]
    fn wake_segment_driver_waiters_drains_enqueued_and_poison_wakers_and_resets_flag() -> Result<()>
    {
        // 1. Durable advance enqueues waker, sets pending flag, wakes outside lock, and resets
        //    flag.
        let coord1 = coordinator(4)?;
        coord1.enable_segment_driver();
        let wakes1 = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        {
            let mut state = DurabilityStateGuard::new(&coord1.inner, coord1.inner.state.lock());
            state.protocol.async_waiters.insert(
                (1, 0),
                counting_waker(Arc::clone(&wakes1), Arc::downgrade(&coord1.inner)),
            );
            state.protocol.durable_ticket_end = 1;
        }
        assert!(
            coord1
                .inner
                .segment_driver_wakes_pending
                .load(Ordering::Acquire)
        );
        assert_eq!(wakes1.load(Ordering::SeqCst), 0);
        coord1.wake_segment_driver_waiters();
        assert_eq!(wakes1.load(Ordering::SeqCst), 1);
        assert!(
            !coord1
                .inner
                .segment_driver_wakes_pending
                .load(Ordering::Acquire)
        );
        {
            let _state = coord1.inner.state.lock();
            coord1.wake_segment_driver_waiters();
        }

        // 2. Poison enqueues pending waiter, sets pending flag, and drains via
        //    wake_segment_driver_waiters_if_enabled.
        let coord2 = coordinator(4)?;
        coord2.enable_segment_driver();
        let wakes2 = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        {
            let mut state = DurabilityStateGuard::new(&coord2.inner, coord2.inner.state.lock());
            state.protocol.async_waiters.insert(
                (1, 0),
                counting_waker(Arc::clone(&wakes2), Arc::downgrade(&coord2.inner)),
            );
        }
        coord2.poison();
        assert!(
            coord2
                .inner
                .segment_driver_wakes_pending
                .load(Ordering::Acquire)
        );
        assert_eq!(wakes2.load(Ordering::SeqCst), 0);
        coord2.wake_segment_driver_waiters_if_enabled();
        assert_eq!(wakes2.load(Ordering::SeqCst), 1);
        assert!(
            !coord2
                .inner
                .segment_driver_wakes_pending
                .load(Ordering::Acquire)
        );

        Ok(())
    }

    #[test]
    fn wake_segment_driver_waiters_drain_then_reenqueue_preserves_new_pending_flag() -> Result<()> {
        let coord = coordinator(4)?;
        coord.enable_segment_driver();
        let wakes1 = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let wakes2 = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        struct ReenqueueOnWake {
            counter: Arc<std::sync::atomic::AtomicUsize>,
            coord: WalV8ParallelCoordinator,
        }
        impl std::task::Wake for ReenqueueOnWake {
            fn wake(self: Arc<Self>) {
                self.counter.fetch_add(1, Ordering::SeqCst);
                self.coord.poison();
            }

            fn wake_by_ref(self: &Arc<Self>) {
                self.counter.fetch_add(1, Ordering::SeqCst);
                self.coord.poison();
            }
        }
        let w1 = Waker::from(Arc::new(ReenqueueOnWake {
            counter: Arc::clone(&wakes1),
            coord: coord.clone(),
        }));

        {
            let mut state = DurabilityStateGuard::new(&coord.inner, coord.inner.state.lock());
            state.protocol.async_waiters.insert((1, 0), w1);
            state.protocol.async_waiters.insert(
                (2, 1),
                counting_waker(Arc::clone(&wakes2), Arc::downgrade(&coord.inner)),
            );
            state.protocol.durable_ticket_end = 1;
        }
        assert!(
            coord
                .inner
                .segment_driver_wakes_pending
                .load(Ordering::Acquire)
        );

        // Waking w1 calls `coord.poison()` outside `state.lock()` after the
        // initial drain cleared the flag, which enqueues w2 and sets the flag back to true.
        coord.wake_segment_driver_waiters();
        assert_eq!(wakes1.load(Ordering::SeqCst), 1);
        assert_eq!(wakes2.load(Ordering::SeqCst), 0);
        assert!(
            coord
                .inner
                .segment_driver_wakes_pending
                .load(Ordering::Acquire)
        );

        coord.wake_segment_driver_waiters();
        assert_eq!(wakes2.load(Ordering::SeqCst), 1);
        assert!(
            !coord
                .inner
                .segment_driver_wakes_pending
                .load(Ordering::Acquire)
        );

        Ok(())
    }

    #[test]
    fn poison_ticket_prefix_if_pending_checks_the_prefix_once() -> Result<()> {
        let coordinator = coordinator(4)?;
        set_durable_ticket_end_for_test(&coordinator, 3);

        let covered = coordinator.poison_ticket_prefix_if_pending(3);
        assert!(covered.covers(&coordinator, 2));
        assert!(!covered.covers(&coordinator, 3));
        assert!(!coordinator.is_poisoned());

        coordinator.poison_ticket_prefix_if_pending(4);
        assert!(coordinator.is_poisoned());

        Ok(())
    }

    #[test]
    fn disarm_after_durable_prefix_check_keeps_covered_guard_unarmed() -> Result<()> {
        assert!(
            std::mem::size_of::<
                crate::wal::v8::prepare::WalV8DurabilityGuard<WalV8ParallelAdmissionGuard>,
            >() < std::mem::size_of::<
                crate::wal::v8::prepare::EncodedWalV8Batch<WalV8ParallelAdmissionGuard>,
            >()
        );

        let coordinator_encoded = coordinator(4)?;
        let batch1 = batch(1);
        let mut encoded = admit(&batch1, &coordinator_encoded)?.encode()?;
        set_durable_ticket_end_for_test(&coordinator_encoded, 1);

        let prefix_check = coordinator_encoded.poison_ticket_prefix_if_pending(1);
        encoded.disarm_after_durable_prefix_check(&prefix_check);
        drop(encoded);

        assert!(!coordinator_encoded.is_poisoned());

        let coordinator_guard = coordinator(4)?;
        let mut guard = admit(&batch1, &coordinator_guard)?
            .encode()?
            .into_durability_guard();
        set_durable_ticket_end_for_test(&coordinator_guard, 1);
        let prefix_check_guard = coordinator_guard.poison_ticket_prefix_if_pending(1);
        guard.disarm_after_durable_prefix_check(&prefix_check_guard);
        drop(guard);

        assert!(!coordinator_guard.is_poisoned());

        Ok(())
    }

    #[test]
    fn disarm_after_durable_prefix_check_keeps_uncovered_guard_fail_safe() -> Result<()> {
        let coordinator_encoded = coordinator(4)?;
        let batch = batch(1);
        let mut encoded = admit(&batch, &coordinator_encoded)?.encode()?;
        let prefix_check = coordinator_encoded.poison_ticket_prefix_if_pending(0);

        encoded.disarm_after_durable_prefix_check(&prefix_check);
        drop(encoded);

        assert!(coordinator_encoded.is_poisoned());

        let coordinator_guard = coordinator(4)?;
        let mut guard = admit(&batch, &coordinator_guard)?
            .encode()?
            .into_durability_guard();
        let prefix_check_guard = coordinator_guard.poison_ticket_prefix_if_pending(0);

        guard.disarm_after_durable_prefix_check(&prefix_check_guard);
        drop(guard);

        assert!(coordinator_guard.is_poisoned());

        Ok(())
    }

    #[test]
    fn durable_prefix_check_cannot_disarm_another_coordinators_guard() -> Result<()> {
        let writer_coordinator = coordinator(4)?;
        let other_coordinator = coordinator(4)?;
        let batch = batch(1);
        let mut encoded = admit(&batch, &writer_coordinator)?.encode()?;
        set_durable_ticket_end_for_test(&other_coordinator, 1);
        let foreign_check = other_coordinator.poison_ticket_prefix_if_pending(1);

        encoded.disarm_after_durable_prefix_check(&foreign_check);
        drop(encoded);

        assert!(writer_coordinator.is_poisoned());
        assert!(!other_coordinator.is_poisoned());

        let writer_guard_coordinator = coordinator(4)?;
        let mut guard = admit(&batch, &writer_guard_coordinator)?
            .encode()?
            .into_durability_guard();
        guard.disarm_after_durable_prefix_check(&foreign_check);
        drop(guard);

        assert!(writer_guard_coordinator.is_poisoned());
        assert!(!other_coordinator.is_poisoned());

        Ok(())
    }

    fn batch(commit_ts: u64) -> WalBatch {
        WalBatch {
            commit_ts,
            recorded_at: RecordedAt {
                secs: i64::try_from(commit_ts).unwrap_or(i64::MAX),
                nanos: 17,
            },
            entries: vec![WalEntry::Put {
                key: b"key".to_vec(),
                value: vec![0x5a; 32],
            }],
        }
    }

    fn admit<'a>(
        batch: &'a WalBatch,
        coordinator: &WalV8ParallelCoordinator,
    ) -> Result<super::super::prepare::AdmittedWalV8Batch<'a, WalV8ParallelAdmissionGuard, ()>>
    {
        PreparedWalV8Batch::<()>::preflight(batch, crate::pitr::LIVE_WAL_V5_LIMITS, |_| Ok(()))?
            .admit(coordinator)
    }

    fn admission_plan(batch: &WalBatch) -> Result<WalV8AdmissionPlan> {
        let prepared = PreparedWalV8Batch::<()>::preflight(
            batch,
            crate::pitr::LIVE_WAL_V5_LIMITS,
            |_| Ok(()),
        )?;

        Ok(WalV8AdmissionPlan {
            commit_ts: batch.commit_ts,
            recorded_at: batch.recorded_at,
            write_class: WalV8WriteClass::Batch,
            logical_batch_bytes: prepared.logical_batch_bytes(),
            #[cfg(feature = "bench")]
            operation_count: u32::try_from(batch.entries.len())?,
            fragment_count: prepared.fragment_count(),
            frame_buffer_bytes: prepared.frame_buffer_bytes(),
            holds_preparation_bytes: false,
        })
    }

    fn mark_producer_ready(
        encoded: &mut super::super::prepare::EncodedWalV8Batch<WalV8ParallelAdmissionGuard>,
        coordinator: &WalV8ParallelCoordinator,
        mark_data_complete: bool,
    ) -> Result<()> {
        let assignment = encoded.assignment();
        coordinator.mark_digest_ready(encoded.digest_ready()?)?;
        let mut frames = vec![0; encoded.frame_buffer_bytes()];
        let written = encoded.encode_data_frames_into(&mut frames)?;
        ensure!(
            written == frames.len(),
            "v8 test frame buffer length changed"
        );
        coordinator.mark_frames_ready(assignment.segment_ticket)?;
        if mark_data_complete {
            coordinator.mark_data_complete(assignment.segment_ticket)?;
        }

        Ok(())
    }

    #[test]
    fn progress_cursor_preserves_registration_completion_and_poison_guards() -> Result<()> {
        let mode = WalV8ProgressMode::Cursor;
        check_progress_registration_failure(mode)?;
        check_progress_late_digest_wake(mode)?;
        check_progress_single_slot_reuse(mode)?;
        check_progress_group_atomicity(mode, false)?;
        check_progress_group_atomicity(mode, true)?;
        check_progress_stale_digest(mode)
    }

    #[test]
    fn progress_cursor_post_registration_slot_conflict_is_fail_stop() -> Result<()> {
        let coordinator = coordinator_with_progress_mode(1, 0, WalV8ProgressMode::Cursor)?;
        let ring = coordinator
            .inner
            .progress_ring
            .as_ref()
            .context("missing ring")?;
        let input = batch(10);
        let plan = admission_plan(&input)?;
        let mut registered = false;
        let result = coordinator.admit_and_publish_with(plan, |assignment| {
            ring.set_identity_for_test(assignment.segment_ticket)?;
            registered = true;
            Ok(())
        });
        assert!(registered);
        assert!(result.is_err());
        assert!(coordinator.is_poisoned());
        assert_eq!(coordinator.admitted_ticket_end(), 0);
        assert!(coordinator.inner.state.lock().legacy.tickets.is_empty());

        Ok(())
    }

    #[test]
    fn progress_cursor_retirement_failure_keeps_reserved_prefix_unpublished() -> Result<()> {
        let coordinator = coordinator_with_progress_mode(2, 0, WalV8ProgressMode::Cursor)?;
        let first_batch = batch(10);
        let second_batch = batch(20);
        let mut first = admit(&first_batch, &coordinator)?.encode()?;
        let mut second = admit(&second_batch, &coordinator)?.encode()?;
        mark_producer_ready(&mut first, &coordinator, true)?;
        mark_producer_ready(&mut second, &coordinator, true)?;
        let driver = coordinator
            .acquire_durability_driver(2)?
            .context("missing driver")?;
        coordinator.advance_and_snapshot(&driver, &[], false)?;
        let frontier = coordinator.reserve_frontier(2)?;

        // Simulate corrupted bookkeeping at the publication boundary, after
        // the reservation was validated and physical I/O would have run.
        let ring = coordinator
            .inner
            .progress_ring
            .as_ref()
            .context("missing ring")?;
        let first_before = ring.snapshot(0)?;
        ring.set_frames_ready_for_test(1, false)?;
        assert!(coordinator.publish_durable_frontier(frontier).is_err());
        assert!(coordinator.is_poisoned());
        assert_eq!(coordinator.durable_ticket_end(), 0);
        assert_eq!(ring.snapshot(0)?, first_before);
        assert_eq!(coordinator.inner.state.lock().legacy.tickets.len(), 2);

        Ok(())
    }

    #[cfg(feature = "bench")]
    #[test]
    fn lightweight_cursor_progress_counters_keep_the_cursor_snapshot_path() -> Result<()> {
        let coordinator = coordinator_with_progress_mode(1, 0, WalV8ProgressMode::Cursor)?;
        coordinator.set_progress_counters_enabled(true)?;
        assert!(
            !coordinator
                .inner
                .data_completion_timestamps_enabled
                .load(Ordering::Acquire)
        );

        let input = batch(10);
        let mut encoded = admit(&input, &coordinator)?.encode()?;
        coordinator.mark_digest_ready_before_data(encoded.digest_ready()?)?;
        coordinator.mark_frames_ready(encoded.assignment().segment_ticket)?;
        let mut driver = coordinator
            .acquire_durability_driver(1)?
            .context("missing durability driver")?;
        let event = WalV8CompletedGroupEvent {
            group_id: 1,
            tickets: 0..1,
            write_count: 1,
            write_bytes: FRAME_LEN_U64,
            completion_observed_at: None,
        };

        let snapshot = coordinator.advance_and_snapshot(&driver, &[event], false)?;
        assert!(matches!(
            snapshot.ready_prefix,
            WalV8ReadyPrefix::Cursor { .. }
        ));
        let stats = coordinator
            .progress_diagnostics()
            .context("lightweight counters were not exposed")?;
        assert_eq!(stats.owner_scans, 1);
        assert_eq!(stats.scans_without_ready_progress, 0);
        assert_eq!(stats.completion_events_drained, 1);

        let unchanged = coordinator.advance_and_snapshot(&driver, &[], false)?;
        assert!(matches!(
            unchanged.ready_prefix,
            WalV8ReadyPrefix::Cursor { .. }
        ));
        let stats = coordinator
            .progress_diagnostics()
            .context("lightweight counters disappeared")?;
        assert_eq!(stats.owner_scans, 2);
        assert_eq!(stats.scans_without_ready_progress, 1);

        let frontier = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(frontier)?;
        encoded.disarm_after_durable();
        driver.complete();

        Ok(())
    }

    #[cfg(feature = "bench")]
    #[test]
    fn lightweight_cursor_progress_counters_count_tokens_without_timestamps() -> Result<()> {
        let coordinator = coordinator_with_progress_mode(1, 0, WalV8ProgressMode::Cursor)?;
        coordinator.set_progress_counters_enabled(true)?;
        assert!(
            !coordinator
                .inner
                .data_completion_timestamps_enabled
                .load(Ordering::Acquire)
        );

        let tokens = coordinator
            .take_progress_token_receiver()?
            .context("missing progress token")?;
        coordinator.signal_progress_token();
        coordinator.signal_progress_token();

        assert_eq!(tokens.try_recv(), Ok(()));
        assert!(
            tokens.is_empty(),
            "the second token should coalesce into the first"
        );
        let stats = coordinator
            .progress_diagnostics()
            .context("lightweight counters were not exposed")?;
        assert_eq!(stats.token_attempts, 2);
        assert_eq!(stats.token_accepts, 1);

        Ok(())
    }

    #[test]
    fn progress_cursor_advances_through_a_gap_and_survives_partial_retirement_and_handoff()
    -> Result<()> {
        let coordinator = coordinator_with_progress_mode(2, 1, WalV8ProgressMode::Cursor)?;
        let tokens = coordinator
            .take_progress_token_receiver()?
            .context("missing progress token")?;
        let first_batch = batch(20);
        let second_batch = batch(30);
        let mut first = admit(&first_batch, &coordinator)?.encode()?;
        let mut second = admit(&second_batch, &coordinator)?.encode()?;
        #[cfg(feature = "bench")]
        coordinator.set_data_completion_timestamps_enabled(true);
        for encoded in [&mut first, &mut second] {
            coordinator.mark_digest_ready_before_data(encoded.digest_ready()?)?;
            coordinator.mark_frames_ready(encoded.assignment().segment_ticket)?;
        }
        assert!(tokens.is_empty(), "DATA submission will supply the wake");

        let mut driver = coordinator
            .acquire_durability_driver(2)?
            .context("missing driver")?;
        let storage = driver
            .completion_batch
            .as_ref()
            .context("missing drain buffer")?
            .as_ptr();
        let event = |ticket| WalV8CompletedGroupEvent {
            group_id: ticket,
            tickets: ticket..ticket + 1,
            write_count: 1,
            write_bytes: FRAME_LEN_U64,
            #[cfg(feature = "bench")]
            completion_observed_at: Some(Instant::now()),
        };
        coordinator.notify_completion_queued();
        coordinator.notify_completion_queued();
        assert_eq!(tokens.try_recv(), Ok(()));
        assert!(
            tokens.is_empty(),
            "the second token coalesced into the first"
        );
        let gap = coordinator.advance_and_snapshot(&driver, &[event(2)], false)?;
        assert!(gap.ready_prefix.is_empty());
        assert!(coordinator.reserve_frontier(3).is_err());

        // Applying the same fully completed live range again is idempotent.
        let filled = coordinator.advance_and_snapshot(&driver, &[event(2), event(1)], false)?;
        assert!(matches!(
            filled.ready_prefix,
            WalV8ReadyPrefix::Cursor { .. }
        ));
        assert_eq!(filled.ready_prefix.len(), 2);
        assert_eq!(
            filled
                .ready_prefix
                .tail()
                .context("missing ready tail")?
                .commit_ts,
            30
        );
        #[cfg(feature = "bench")]
        {
            assert_eq!(filled.ready_prefix.data_bytes(), 2 * FRAME_LEN_U64);
            let detailed = coordinator.advance_and_snapshot(&driver, &[], true)?;
            assert_eq!(detailed.ready_prefix.len(), filled.ready_prefix.len());
            assert_eq!(detailed.data_complete_prefix_count, 2);
            coordinator.advance_and_snapshot(&driver, &[], true)?;
            let stats = coordinator
                .progress_diagnostics()
                .context("missing progress diagnostics")?;
            assert_eq!(stats.token_attempts, 2);
            assert_eq!(stats.token_accepts, 1);
            assert_eq!(stats.owner_scans, 2);
            assert_eq!(stats.scans_without_ready_progress, 1);
            assert_eq!(stats.completion_events_drained, 0);
        }

        let first_frontier = coordinator.reserve_frontier(2)?;
        assert_eq!(
            coordinator.prefix_digest_at(2),
            Some(first_frontier.prefix_digest)
        );
        coordinator.publish_durable_frontier(first_frontier)?;
        first.disarm_after_durable();
        driver.complete();
        drop(driver);

        let third_batch = batch(40);
        let mut third = admit(&third_batch, &coordinator)?.encode()?;
        assert_eq!(third.assignment().segment_ticket, 3);
        coordinator.mark_digest_ready_before_data(third.digest_ready()?)?;
        coordinator.mark_frames_ready(3)?;
        let mut successor = coordinator
            .acquire_durability_driver(4)?
            .context("missing successor")?;
        assert_eq!(
            successor
                .completion_batch
                .as_ref()
                .context("missing drain buffer")?
                .as_ptr(),
            storage,
        );
        let carried = coordinator.advance_and_snapshot(&successor, &[], false)?;
        assert_eq!(carried.ready_prefix.len(), 1);
        #[cfg(feature = "bench")]
        assert_eq!(carried.ready_prefix.data_bytes(), FRAME_LEN_U64);
        let wrapped = coordinator.advance_and_snapshot(&successor, &[event(3)], false)?;
        assert_eq!(wrapped.ready_prefix.len(), 2);
        let frontier = coordinator.reserve_frontier(4)?;
        assert_eq!(
            coordinator.prefix_digest_at(4),
            Some(frontier.prefix_digest)
        );
        coordinator.publish_durable_frontier(frontier)?;
        second.disarm_after_durable();
        third.disarm_after_durable();
        successor.complete();
        assert_eq!(coordinator.durable_ticket_end(), 4);
        assert_eq!(coordinator.inner.state.lock().resources.reserved_bytes, 0);
        assert!(!coordinator.is_poisoned());
        assert!(
            coordinator
                .advance_and_snapshot(&successor, &[event(3)], false)
                .is_err(),
            "a completion for a retired ticket must be rejected",
        );
        assert!(coordinator.is_poisoned());
        assert_eq!(coordinator.durable_ticket_end(), 4);

        Ok(())
    }

    #[test]
    fn progress_ring_registration_failure_leaves_slot_free_for_same_ticket_retry() -> Result<()> {
        check_progress_registration_failure(WalV8ProgressMode::Cursor)
    }

    fn check_progress_registration_failure(mode: WalV8ProgressMode) -> Result<()> {
        let coordinator = coordinator_with_progress_mode(1, 0, mode)?;
        let batch = batch(10);
        let plan = admission_plan(&batch)?;

        let failed = coordinator.admit_and_publish_with(plan, |_| {
            anyhow::bail!("simulated extent registration failure")
        });
        assert!(failed.is_err());
        assert!(!coordinator.is_poisoned());
        assert_eq!(coordinator.admitted_ticket_end(), 0);
        assert_eq!(coordinator.inner.state.lock().protocol.next_ticket, 0);
        coordinator
            .inner
            .progress_ring
            .as_ref()
            .expect("test enables progress ring")
            .ensure_free(0)?;

        let (assignment, _guard) = coordinator.admit_and_publish_with(plan, |_| Ok(()))?;
        assert_eq!(assignment.segment_ticket, 0);
        assert_eq!(coordinator.admitted_ticket_end(), 1);
        assert_eq!(
            coordinator
                .inner
                .progress_ring
                .as_ref()
                .expect("test enables progress ring")
                .snapshot(0)?
                .identity,
            Some(TicketCellIdentity {
                segment_incarnation: header().incarnation,
                ticket: 0,
            })
        );

        Ok(())
    }

    #[test]
    fn progress_ring_reuses_single_slot_only_after_durable_publication() -> Result<()> {
        check_progress_single_slot_reuse(WalV8ProgressMode::Cursor)
    }

    fn check_progress_single_slot_reuse(mode: WalV8ProgressMode) -> Result<()> {
        let coordinator = coordinator_with_progress_mode(1, 0, mode)?;
        let first_batch = batch(10);
        let mut first = admit(&first_batch, &coordinator)?.encode()?;
        mark_producer_ready(&mut first, &coordinator, true)?;
        assert!(
            coordinator
                .inner
                .progress_ring
                .as_ref()
                .expect("test enables progress ring")
                .ensure_free(1)
                .is_err()
        );

        let mut driver = coordinator
            .acquire_durability_driver(1)?
            .context("test driver was not elected")?;
        coordinator.advance_and_snapshot(&driver, &[], false)?;
        let first_frontier = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(first_frontier)?;
        driver.complete();
        first.disarm_after_durable();
        coordinator
            .inner
            .progress_ring
            .as_ref()
            .expect("test enables progress ring")
            .ensure_free(0)?;

        let second_batch = batch(20);
        let second = admit(&second_batch, &coordinator)?;
        assert_eq!(second.assignment().segment_ticket, 1);
        assert_eq!(
            coordinator
                .inner
                .progress_ring
                .as_ref()
                .expect("test enables progress ring")
                .snapshot(1)?
                .identity,
            Some(TicketCellIdentity {
                segment_incarnation: header().incarnation,
                ticket: 1,
            })
        );

        Ok(())
    }

    #[test]
    fn progress_ring_reuses_capacity_two_slots_by_absolute_ticket() -> Result<()> {
        let coordinator = coordinator_with_progress_ring(2, 0)?;
        let first_batch = batch(10);
        let second_batch = batch(20);
        let mut first = admit(&first_batch, &coordinator)?.encode()?;
        let mut second = admit(&second_batch, &coordinator)?.encode()?;
        mark_producer_ready(&mut first, &coordinator, true)?;
        mark_producer_ready(&mut second, &coordinator, true)?;

        let mut driver = coordinator
            .acquire_durability_driver(2)?
            .context("test driver was not elected")?;
        coordinator.advance_and_snapshot(&driver, &[], false)?;
        let frontier = coordinator.reserve_frontier(2)?;
        coordinator.publish_durable_frontier(frontier)?;
        driver.complete();
        first.disarm_after_durable();
        second.disarm_after_durable();

        let third_batch = batch(30);
        let fourth_batch = batch(40);
        let third = admit(&third_batch, &coordinator)?;
        let fourth = admit(&fourth_batch, &coordinator)?;
        assert_eq!(third.assignment().segment_ticket, 2);
        assert_eq!(fourth.assignment().segment_ticket, 3);

        let ring = coordinator
            .inner
            .progress_ring
            .as_ref()
            .expect("test enables progress ring");
        assert_eq!(ring.snapshot(2)?.identity.unwrap().ticket, 2);
        assert_eq!(ring.snapshot(3)?.identity.unwrap().ticket, 3);

        Ok(())
    }

    #[test]
    fn progress_ring_maps_nonzero_recovered_ticket_to_its_absolute_slot() -> Result<()> {
        let coordinator = coordinator_with_progress_ring(2, 5)?;
        let recovered_batch = batch(60);
        let recovered = admit(&recovered_batch, &coordinator)?;
        assert_eq!(recovered.assignment().segment_ticket, 5);

        let next_batch = batch(70);
        let next = admit(&next_batch, &coordinator)?;
        assert_eq!(next.assignment().segment_ticket, 6);

        let ring = coordinator
            .inner
            .progress_ring
            .as_ref()
            .expect("test enables progress ring");
        assert_eq!(ring.snapshot(5)?.identity.unwrap().ticket, 5);
        assert_eq!(ring.snapshot(6)?.identity.unwrap().ticket, 6);

        Ok(())
    }

    #[test]
    fn progress_ring_readiness_publishes_without_the_coordinator_lock() -> Result<()> {
        let coordinator = coordinator_with_progress_ring(1, 0)?;
        let input = batch(10);
        let encoded = admit(&input, &coordinator)?.encode()?;
        let digest = encoded.digest_ready()?;
        let tokens = coordinator
            .take_progress_token_receiver()?
            .context("missing progress token receiver")?;
        let (result_tx, result_rx) = std::sync::mpsc::channel();

        std::thread::scope(|scope| {
            let state = coordinator.inner.state.lock();
            scope.spawn(|| {
                let result = (|| {
                    assert!(coordinator.publish_progress_frames_ready(0)?);
                    assert!(
                        tokens.is_empty(),
                        "frame readiness alone must not wake the owner"
                    );
                    assert!(coordinator.publish_progress_digest(digest, false)?);
                    assert_eq!(tokens.try_recv(), Ok(()));
                    Ok(())
                })();
                let _ = result_tx.send(result);
            });
            let result = result_rx.recv_timeout(Duration::from_secs(2));
            drop(state);

            result.context("ring publication waited for the Coordinator mutex")?
        })
    }

    #[test]
    fn progress_ring_readiness_rejects_events_after_poison_without_mutating_ticket() -> Result<()> {
        let coordinator = coordinator_with_progress_ring(1, 0)?;
        let input = batch(10);
        let encoded = admit(&input, &coordinator)?.encode()?;
        let digest = encoded.digest_ready()?;
        let ring = coordinator
            .inner
            .progress_ring
            .as_ref()
            .expect("test enables progress ring");
        let before = ring.snapshot(0)?;

        coordinator.poison();
        assert!(coordinator.publish_progress_digest(digest, false).is_err());
        assert!(coordinator.publish_progress_frames_ready(0).is_err());
        assert_eq!(ring.snapshot(0)?, before);

        Ok(())
    }

    #[test]
    fn progress_ring_readiness_can_drain_admitted_ticket_after_close() -> Result<()> {
        let coordinator = coordinator_with_progress_ring(1, 0)?;
        let input = batch(10);
        let encoded = admit(&input, &coordinator)?.encode()?;
        let digest = encoded.digest_ready()?;

        coordinator.close();
        assert!(coordinator.publish_progress_digest(digest, false)?);
        assert!(coordinator.publish_progress_frames_ready(0)?);
        let payload = coordinator
            .inner
            .progress_ring
            .as_ref()
            .expect("test enables progress ring")
            .snapshot(0)?;
        assert_eq!(payload.digest_ready, Some(digest));
        assert!(payload.frames_ready);

        Ok(())
    }

    #[test]
    fn progress_ring_late_digest_wakes_after_consumed_data_token_and_scan() -> Result<()> {
        check_progress_late_digest_wake(WalV8ProgressMode::Cursor)
    }

    fn check_progress_late_digest_wake(mode: WalV8ProgressMode) -> Result<()> {
        let coordinator = coordinator_with_progress_mode(1, 0, mode)?;
        let receiver = coordinator
            .take_progress_token_receiver()?
            .context("missing progress token")?;
        let input = batch(10);
        let mut encoded = admit(&input, &coordinator)?.encode()?;
        let digest = encoded.digest_ready()?;
        coordinator.publish_progress_frames_ready(0)?;

        let mut driver = coordinator
            .acquire_durability_driver(1)?
            .context("missing durability driver")?;

        // Observe the missing digest before the DATA completion arrives.
        consume_progress_token_before_scan(&receiver);
        assert!(
            coordinator
                .advance_and_snapshot(&driver, &[], false)?
                .ready_prefix
                .is_empty()
        );
        assert_eq!(coordinator.inner.state.lock().legacy.folded_ticket_end, 0);

        // A DATA completion is queued and its only token is consumed. The
        // owner applies the completion but still cannot advance without the
        // digest. No later DATA event will arrive to wake it.
        let (completion_tx, completion_rx) = crossbeam_channel::bounded(1);
        completion_tx.send(WalV8CompletedGroupEvent {
            group_id: 1,
            tickets: 0..1,
            write_count: 1,
            write_bytes: u64::try_from(WAL_V8_FRAME_LEN)?,
            #[cfg(feature = "bench")]
            completion_observed_at: None,
        })?;
        coordinator.notify_completion_queued();
        consume_progress_token_before_scan(&receiver);
        let event = [completion_rx.try_recv()?];
        assert!(
            coordinator
                .advance_and_snapshot(&driver, &event, false)?
                .ready_prefix
                .is_empty()
        );
        assert!(coordinator.inner.state.lock().legacy.tickets[0].data_complete);

        // Publish after the scan and before the driver parks. The persistent
        // token must carry this wake into the subsequent receive.
        coordinator.publish_progress_digest(digest, false)?;
        assert_eq!(
            wait_for_progress_token(&receiver, Duration::from_secs(1)),
            WalV8ProgressTokenWait::Signaled
        );
        consume_progress_token_before_scan(&receiver);
        assert_eq!(
            coordinator
                .advance_and_snapshot(&driver, &[], false)?
                .ready_prefix
                .len(),
            1
        );
        assert_eq!(coordinator.inner.state.lock().legacy.folded_ticket_end, 1);

        let frontier = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(frontier)?;
        driver.complete();
        encoded.disarm_after_durable();

        Ok(())
    }

    #[test]
    fn progress_ring_handoff_scans_completion_queued_after_previous_scan() -> Result<()> {
        let coordinator = coordinator_with_progress_ring(2, 0)?;
        let first_input = batch(10);
        let second_input = batch(20);
        let mut first = admit(&first_input, &coordinator)?.encode()?;
        let mut second = admit(&second_input, &coordinator)?.encode()?;
        for encoded in [&first, &second] {
            coordinator.mark_digest_ready(encoded.digest_ready()?)?;
            coordinator.publish_progress_frames_ready(encoded.assignment().segment_ticket)?;
        }

        let tokens = coordinator
            .take_progress_token_receiver()?
            .context("missing progress token")?;
        let (completion_tx, completion_rx) = crossbeam_channel::bounded(2);
        let first_event = WalV8CompletedGroupEvent {
            group_id: 1,
            tickets: 0..1,
            write_count: 1,
            write_bytes: u64::try_from(WAL_V8_FRAME_LEN)?,
            #[cfg(feature = "bench")]
            completion_observed_at: None,
        };
        completion_tx.send(first_event)?;
        coordinator.notify_completion_queued();

        let mut first_driver = coordinator
            .acquire_durability_driver(1)?
            .context("missing first durability driver")?;
        consume_progress_token_before_scan(&tokens);
        let first_event = [completion_rx.try_recv()?];
        assert_eq!(
            coordinator
                .advance_and_snapshot(&first_driver, &first_event, false)?
                .ready_prefix
                .len(),
            1
        );
        let frontier = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(frontier)?;
        first.disarm_after_durable();
        first_driver.complete();

        // This completion arrives after the previous owner's final scan but
        // before its handoff. The queued event and pending token must be seen
        // by the next owner without another publication.
        completion_tx.send(WalV8CompletedGroupEvent {
            group_id: 2,
            tickets: 1..2,
            write_count: 1,
            write_bytes: u64::try_from(WAL_V8_FRAME_LEN)?,
            #[cfg(feature = "bench")]
            completion_observed_at: None,
        })?;
        coordinator.notify_completion_queued();
        drop(first_driver);

        let mut second_driver = coordinator
            .acquire_durability_driver(2)?
            .context("missing handed-off durability driver")?;
        consume_progress_token_before_scan(&tokens);
        let second_event = [completion_rx.try_recv()?];
        assert_eq!(
            coordinator
                .advance_and_snapshot(&second_driver, &second_event, false)?
                .ready_prefix
                .len(),
            1
        );
        let frontier = coordinator.reserve_frontier(2)?;
        coordinator.publish_durable_frontier(frontier)?;
        second.disarm_after_durable();
        second_driver.complete();

        Ok(())
    }

    #[test]
    fn progress_ring_close_and_poison_leave_persistent_wake_tokens() -> Result<()> {
        for poison in [false, true] {
            let coordinator = coordinator_with_progress_ring(1, 0)?;
            let receiver = coordinator
                .take_progress_token_receiver()?
                .context("missing progress token")?;
            let waiting_coordinator = coordinator.clone();
            let (ready_tx, ready_rx) = std::sync::mpsc::channel();
            let waiter = std::thread::spawn(move || {
                // The parent may signal before this receive parks. The
                // capacity-one token must preserve that wake until consumed.
                ready_tx.send(()).expect("parent remains connected");
                wait_for_progress_token(&receiver, Duration::from_secs(5))
            });
            ready_rx.recv_timeout(Duration::from_secs(1))?;

            if poison {
                waiting_coordinator.poison();
            } else {
                waiting_coordinator.close();
            }

            assert_eq!(
                waiter.join().expect("progress-token waiter panicked"),
                WalV8ProgressTokenWait::Signaled
            );
        }

        Ok(())
    }

    #[test]
    fn progress_ring_concurrent_publishers_coalesce_to_one_persistent_token() -> Result<()> {
        const PUBLISHERS: usize = 8;
        let coordinator = coordinator_with_progress_ring(1, 0)?;
        let receiver = coordinator
            .take_progress_token_receiver()?
            .context("missing progress token")?;
        let start = Arc::new(std::sync::Barrier::new(PUBLISHERS + 1));

        std::thread::scope(|scope| {
            for _ in 0..PUBLISHERS {
                let coordinator = coordinator.clone();
                let start = Arc::clone(&start);
                scope.spawn(move || {
                    start.wait();
                    for _ in 0..32 {
                        coordinator.signal_progress_token();
                    }
                });
            }
            start.wait();
        });

        assert_eq!(
            wait_for_progress_token(&receiver, Duration::from_secs(1)),
            WalV8ProgressTokenWait::Signaled
        );
        assert_eq!(
            wait_for_progress_token(&receiver, Duration::from_millis(10)),
            WalV8ProgressTokenWait::TimedOut
        );

        Ok(())
    }

    #[test]
    fn progress_ring_rejects_bad_digest_length_without_mutating_cell() -> Result<()> {
        let coordinator = coordinator_with_progress_ring(2, 0)?;
        let point_batch = batch(10);
        let encoded = admit(&point_batch, &coordinator)?.encode()?;
        let mut digest = encoded.digest_ready()?;
        digest.logical_batch_bytes = digest.logical_batch_bytes.saturating_add(1);
        let before = coordinator
            .inner
            .progress_ring
            .as_ref()
            .expect("test enables progress ring")
            .snapshot(0)?;

        let progress_ring = coordinator
            .inner
            .progress_ring
            .as_ref()
            .expect("test enables progress ring");
        assert!(
            progress_ring
                .publish_digest(
                    digest,
                    #[cfg(feature = "bench")]
                    false,
                )
                .is_err()
        );
        assert_eq!(progress_ring.snapshot(0)?, before);
        assert!(coordinator.mark_digest_ready(digest).is_err());
        assert!(coordinator.is_poisoned());
        assert_eq!(
            coordinator
                .inner
                .progress_ring
                .as_ref()
                .expect("test enables progress ring")
                .snapshot(0)?,
            before
        );
        Ok(())
    }

    #[test]
    fn progress_ring_rejects_foreign_incarnation_without_mutating_cell() -> Result<()> {
        let coordinator = coordinator_with_progress_ring(2, 0)?;
        let point_batch = batch(10);
        let encoded = admit(&point_batch, &coordinator)?.encode()?;
        let mut digest = encoded.digest_ready()?;
        digest.segment_incarnation[0] ^= 0xff;
        let before = coordinator
            .inner
            .progress_ring
            .as_ref()
            .expect("test enables progress ring")
            .snapshot(0)?;

        let progress_ring = coordinator
            .inner
            .progress_ring
            .as_ref()
            .expect("test enables progress ring");
        assert!(
            progress_ring
                .publish_digest(
                    digest,
                    #[cfg(feature = "bench")]
                    false,
                )
                .is_err()
        );
        assert_eq!(progress_ring.snapshot(0)?, before);
        assert!(coordinator.mark_digest_ready(digest).is_err());
        assert!(coordinator.is_poisoned());
        assert_eq!(
            coordinator
                .inner
                .progress_ring
                .as_ref()
                .expect("test enables progress ring")
                .snapshot(0)?,
            before
        );
        Ok(())
    }

    #[test]
    fn progress_ring_accepts_identical_digest_retry_after_fold() -> Result<()> {
        let coordinator = coordinator_with_progress_ring(1, 0)?;
        let point_batch = batch(10);
        let encoded = admit(&point_batch, &coordinator)?.encode()?;
        let digest = encoded.digest_ready()?;

        coordinator.mark_digest_ready(digest)?;
        let mut driver = coordinator
            .acquire_durability_driver(1)?
            .context("test driver was not elected")?;
        coordinator.advance_and_snapshot(&driver, &[], false)?;
        let folded_prefix = coordinator.inner.state.lock().legacy.folded_ticket_end;
        assert_eq!(folded_prefix, 1);
        coordinator.mark_digest_ready(digest)?;
        assert_eq!(
            coordinator.inner.state.lock().legacy.folded_ticket_end,
            folded_prefix
        );
        assert_eq!(
            coordinator
                .inner
                .progress_ring
                .as_ref()
                .expect("test enables progress ring")
                .snapshot(0)?
                .digest_ready,
            Some(digest)
        );
        driver.complete();

        Ok(())
    }

    #[test]
    fn progress_ring_conflicting_digest_after_fold_preserves_first_value() -> Result<()> {
        let coordinator = coordinator_with_progress_ring(1, 0)?;
        let point_batch = batch(10);
        let encoded = admit(&point_batch, &coordinator)?.encode()?;
        let digest = encoded.digest_ready()?;
        coordinator.mark_digest_ready(digest)?;
        let before = coordinator
            .inner
            .progress_ring
            .as_ref()
            .expect("test enables progress ring")
            .snapshot(0)?;
        let mut conflicting = digest;
        conflicting.batch_digest[0] ^= 0xff;

        assert!(coordinator.mark_digest_ready(conflicting).is_err());
        assert!(coordinator.is_poisoned());
        assert_eq!(
            coordinator
                .inner
                .progress_ring
                .as_ref()
                .expect("test enables progress ring")
                .snapshot(0)?,
            before
        );

        Ok(())
    }

    #[test]
    fn progress_ring_stale_digest_after_slot_reuse_does_not_change_new_ticket() -> Result<()> {
        check_progress_stale_digest(WalV8ProgressMode::Cursor)
    }

    fn check_progress_stale_digest(mode: WalV8ProgressMode) -> Result<()> {
        let coordinator = coordinator_with_progress_mode(1, 0, mode)?;
        let first_batch = batch(10);
        let mut first = admit(&first_batch, &coordinator)?.encode()?;
        let stale_digest = first.digest_ready()?;
        mark_producer_ready(&mut first, &coordinator, true)?;
        let mut driver = coordinator
            .acquire_durability_driver(1)?
            .context("test driver was not elected")?;
        coordinator.advance_and_snapshot(&driver, &[], false)?;
        let frontier = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(frontier)?;
        driver.complete();
        first.disarm_after_durable();

        let second_batch = batch(20);
        let second = admit(&second_batch, &coordinator)?;
        let before = coordinator
            .inner
            .progress_ring
            .as_ref()
            .expect("test enables progress ring")
            .snapshot(1)?;
        let progress_ring = coordinator
            .inner
            .progress_ring
            .as_ref()
            .expect("test enables progress ring");
        assert!(
            progress_ring
                .mark_frames_ready(
                    stale_digest.segment_incarnation,
                    stale_digest.segment_ticket,
                    #[cfg(feature = "bench")]
                    false,
                )
                .is_err()
        );
        assert_eq!(progress_ring.snapshot(1)?, before);
        assert!(coordinator.mark_digest_ready(stale_digest).is_err());
        assert!(coordinator.is_poisoned());
        assert_eq!(
            coordinator
                .inner
                .progress_ring
                .as_ref()
                .expect("test enables progress ring")
                .snapshot(1)?,
            before
        );
        drop(second);

        Ok(())
    }

    #[test]
    fn progress_ring_retires_prefix_atomically_after_validating_every_cell() -> Result<()> {
        let coordinator = coordinator_with_progress_ring(2, 0)?;
        let first_batch = batch(10);
        let second_batch = batch(20);
        let mut first = admit(&first_batch, &coordinator)?.encode()?;
        let second = admit(&second_batch, &coordinator)?;
        let first_digest = first.digest_ready()?;
        coordinator.mark_digest_ready(first_digest)?;
        let mut first_frames = vec![0; first.frame_buffer_bytes()];
        first.encode_data_frames_into(&mut first_frames)?;
        coordinator.mark_frames_ready(0)?;

        let ring = coordinator
            .inner
            .progress_ring
            .as_ref()
            .expect("test enables progress ring");
        let first_before = ring.snapshot(0)?;
        let second_before = ring.snapshot(1)?;
        assert!(ring.retire_prefix(0, 2).is_err());
        assert_eq!(ring.snapshot(0)?, first_before);
        assert_eq!(ring.snapshot(1)?, second_before);
        drop(second);

        Ok(())
    }

    #[test]
    fn progress_ring_completion_batch_applies_multi_ticket_group_for_active_driver() -> Result<()> {
        let coordinator = coordinator_with_progress_ring(2, 0)?;
        #[cfg(feature = "bench")]
        let profile = Arc::new(crate::mem_table::WriteProfile::default());
        #[cfg(feature = "bench")]
        coordinator.set_hol_diagnostics_profile(Arc::clone(&profile));
        let first_batch = batch(10);
        let second_batch = batch(20);
        let mut first = admit(&first_batch, &coordinator)?.encode()?;
        let mut second = admit(&second_batch, &coordinator)?.encode()?;
        let first_assignment = first.assignment();

        coordinator.mark_digest_ready(first.digest_ready()?)?;
        coordinator.mark_digest_ready(second.digest_ready()?)?;
        coordinator.mark_frames_ready(first_assignment.segment_ticket)?;
        coordinator.mark_frames_ready(second.assignment().segment_ticket)?;

        let mut driver = coordinator
            .acquire_durability_driver(2)?
            .context("test driver was not elected")?;
        let change_generation = coordinator.change_generation();
        let durability_generation = coordinator.durability_generation();
        #[cfg(feature = "bench")]
        let completion_observed_at = {
            assert!(coordinator.capture_data_completion_time().is_none());
            coordinator.set_data_completion_timestamps_enabled(true);
            coordinator.capture_data_completion_time()
        };
        let events = [WalV8CompletedGroupEvent {
            group_id: 7,
            tickets: 0..2,
            write_count: 2,
            write_bytes: u64::try_from(2 * WAL_V8_FRAME_LEN)?,
            #[cfg(feature = "bench")]
            completion_observed_at,
        }];
        let snapshot =
            coordinator.advance_and_snapshot(&driver, &events, cfg!(feature = "bench"))?;
        assert_eq!(snapshot.ready_prefix.len(), 2);
        assert_eq!(coordinator.change_generation(), change_generation);
        assert_eq!(coordinator.durability_generation(), durability_generation);
        #[cfg(feature = "bench")]
        {
            assert!(completion_observed_at.is_some());
            let WalV8ReadyPrefix::Tickets(tickets) = snapshot.ready_prefix else {
                anyhow::bail!("detailed readiness snapshot did not include its tickets");
            };
            assert!(
                tickets
                    .iter()
                    .all(|ticket| ticket.data_completed_at == completion_observed_at)
            );
            assert_eq!(snapshot.frames_ready_prefix_count, 2);
            assert_eq!(snapshot.data_complete_prefix_count, 2);
            let fold_cpu_ns = coordinator
                .inner
                .state
                .lock()
                .legacy
                .ordered_link_hash_cpu_ns;
            assert_eq!(
                profile.snapshot().wal_v8_ordered_link_hash_cpu_ns,
                fold_cpu_ns
            );
            coordinator.advance_and_snapshot(&driver, &[], false)?;
            let measured = profile.snapshot();
            assert_eq!(measured.wal_v8_ordered_link_hash_cpu_ns, fold_cpu_ns);
            assert_eq!(measured.wal_v8_cpu_timing_sampled_tickets, 0);
        }

        let reservation = coordinator.reserve_frontier(2)?;
        coordinator.publish_durable_frontier(reservation)?;
        driver.complete();
        first.disarm_after_durable();
        second.disarm_after_durable();

        Ok(())
    }

    #[test]
    fn progress_ring_completion_batch_validates_entire_group_before_mutation() -> Result<()> {
        check_progress_group_atomicity(WalV8ProgressMode::Cursor, false)
    }

    fn check_progress_group_atomicity(
        mode: WalV8ProgressMode,
        partial_duplicate: bool,
    ) -> Result<()> {
        let coordinator = coordinator_with_progress_mode(2, 0, mode)?;
        let first_batch = batch(10);
        let second_batch = batch(20);
        let first = admit(&first_batch, &coordinator)?.encode()?;
        let second = admit(&second_batch, &coordinator)?.encode()?;
        let first_assignment = first.assignment();
        coordinator.mark_digest_ready(first.digest_ready()?)?;
        coordinator.mark_digest_ready(second.digest_ready()?)?;
        coordinator.mark_frames_ready(first_assignment.segment_ticket)?;

        #[cfg(feature = "bench")]
        {
            coordinator.mark_data_write_started(first_assignment.segment_ticket)?;
            let snapshot = coordinator.frontier_ready_snapshot_with_monotonic_ns();
            assert_eq!(snapshot.frames_ready_prefix_count, 1);
            assert_eq!(snapshot.data_complete_prefix_count, 0);
            let blocked = snapshot
                .next_not_ready
                .context("missing readiness blocker")?;
            assert_eq!(Some(blocked), snapshot.data_hol_blocker);
            assert!(blocked.frames_ready);
            assert!(blocked.data_write_elapsed_ns.is_some());
        }

        let driver = coordinator
            .acquire_durability_driver(2)?
            .context("test driver was not elected")?;
        if partial_duplicate {
            coordinator.mark_frames_ready(second.assignment().segment_ticket)?;
            coordinator.advance_and_snapshot(
                &driver,
                &[WalV8CompletedGroupEvent {
                    group_id: 8,
                    tickets: 0..1,
                    write_count: 1,
                    write_bytes: FRAME_LEN_U64,
                    #[cfg(feature = "bench")]
                    completion_observed_at: None,
                }],
                false,
            )?;
        }
        let events = [WalV8CompletedGroupEvent {
            group_id: 9,
            tickets: 0..2,
            write_count: 2,
            write_bytes: u64::try_from(2 * WAL_V8_FRAME_LEN)?,
            #[cfg(feature = "bench")]
            completion_observed_at: None,
        }];
        assert!(
            coordinator
                .advance_and_snapshot(&driver, &events, false)
                .is_err()
        );
        let state = coordinator.inner.state.lock();
        assert_eq!(state.legacy.tickets[0].data_complete, partial_duplicate);
        assert!(!state.legacy.tickets[1].data_complete);
        drop(state);
        assert!(coordinator.is_poisoned());
        drop(driver);
        drop(first);
        drop(second);

        Ok(())
    }

    #[test]
    fn progress_ring_completion_batch_rejects_a_foreign_driver() -> Result<()> {
        let coordinator = coordinator_with_progress_ring(1, 0)?;
        let foreign = coordinator_with_progress_ring(1, 0)?;
        let target_batch = batch(10);
        let encoded = admit(&target_batch, &coordinator)?.encode()?;
        let assignment = encoded.assignment();
        coordinator.mark_digest_ready(encoded.digest_ready()?)?;
        coordinator.mark_frames_ready(assignment.segment_ticket)?;

        let foreign_batch = batch(10);
        let foreign_encoded = admit(&foreign_batch, &foreign)?.encode()?;

        let target_driver = coordinator
            .acquire_durability_driver(1)?
            .context("target test driver was not elected")?;
        let foreign_driver = foreign
            .acquire_durability_driver(1)?
            .context("foreign test driver was not elected")?;
        let events = [WalV8CompletedGroupEvent {
            group_id: 1,
            tickets: 0..1,
            write_count: 1,
            write_bytes: WAL_V8_FRAME_LEN as u64,
            #[cfg(feature = "bench")]
            completion_observed_at: None,
        }];
        assert!(
            coordinator
                .advance_and_snapshot(&foreign_driver, &events, false)
                .is_err()
        );
        assert!(!coordinator.inner.state.lock().legacy.tickets[0].data_complete);
        assert!(!coordinator.is_poisoned());

        drop(foreign_driver);
        drop(foreign_encoded);
        drop(target_driver);
        drop(encoded);
        assert!(coordinator.is_poisoned());

        Ok(())
    }

    #[test]
    fn admission_is_visible_before_encoding_and_the_open_window_grows() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let second = batch(20);
        let first_admitted = admit(&first, &coordinator)?;
        assert_eq!(coordinator.admitted_window().len(), 1);
        assert!(!coordinator.admitted_window()[0].frames_ready);
        assert_eq!(coordinator.admitted_window()[0].digest_ready, None);

        let second_admitted = admit(&second, &coordinator)?;
        let window = coordinator.admitted_window();
        assert_eq!(
            window
                .iter()
                .map(|ticket| ticket.assignment.segment_ticket)
                .collect::<Vec<_>>(),
            [0, 1]
        );
        assert!(window.iter().all(|ticket| !ticket.frames_ready));
        drop(first_admitted);
        drop(second_admitted);
        assert!(coordinator.is_poisoned());

        Ok(())
    }

    fn wait_for_frontier_coalescer(coordinator: &WalV8ParallelCoordinator) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(1);
        while coordinator
            .inner
            .state
            .lock()
            .protocol
            .frontier_coalesce_waiters
            == 0
        {
            ensure!(
                Instant::now() < deadline,
                "frontier coalescer did not start waiting"
            );
            std::thread::yield_now();
        }

        Ok(())
    }

    #[test]
    fn frontier_coalescing_skips_lone_producers_and_bounds_unfinished_successors() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let mut first_encoded = admit(&first, &coordinator)?.encode()?;
        assert!(!coordinator.coalesce_frontier_ready(Duration::from_secs(1)));
        mark_producer_ready(&mut first_encoded, &coordinator, true)?;
        assert!(!coordinator.coalesce_frontier_ready(Duration::from_secs(1)));

        let second = batch(20);
        let _unfinished = admit(&second, &coordinator)?;
        assert!(coordinator.coalesce_frontier_ready(Duration::from_millis(1)));
        assert_eq!(coordinator.frontier_ready_prefix().len(), 1);
        assert_eq!(coordinator.durable_ticket_end(), 0);

        Ok(())
    }

    #[test]
    fn frontier_coalescing_joins_completed_successors_without_publishing_durability() -> Result<()>
    {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let second = batch(20);
        let mut first_encoded = admit(&first, &coordinator)?.encode()?;
        let mut second_encoded = admit(&second, &coordinator)?.encode()?;
        mark_producer_ready(&mut first_encoded, &coordinator, true)?;
        mark_producer_ready(&mut second_encoded, &coordinator, false)?;

        let (tx, rx) = std::sync::mpsc::channel();
        let waiting = coordinator.clone();
        let waiter = std::thread::spawn(move || {
            let _ = tx.send(waiting.coalesce_frontier_ready(Duration::from_secs(2)));
        });
        wait_for_frontier_coalescer(&coordinator)?;
        coordinator.mark_data_complete(1)?;
        assert!(rx.recv_timeout(Duration::from_secs(1))?);
        waiter.join().expect("frontier coalescer panicked");
        assert_eq!(coordinator.frontier_ready_prefix().len(), 2);
        assert_eq!(coordinator.durable_ticket_end(), 0);
        assert!(!coordinator.coalesce_frontier_ready(Duration::from_secs(1)));

        Ok(())
    }

    #[test]
    fn close_and_poison_wake_frontier_coalescing() -> Result<()> {
        for poison in [false, true] {
            let coordinator = coordinator(8)?;
            let first = batch(10);
            let second = batch(20);
            let mut first_encoded = admit(&first, &coordinator)?.encode()?;
            let _unfinished = admit(&second, &coordinator)?;
            mark_producer_ready(&mut first_encoded, &coordinator, true)?;
            let (tx, rx) = std::sync::mpsc::channel();
            let waiting = coordinator.clone();
            let waiter = std::thread::spawn(move || {
                let _ = tx.send(waiting.coalesce_frontier_ready(Duration::from_secs(2)));
            });
            wait_for_frontier_coalescer(&coordinator)?;
            if poison {
                coordinator.poison();
            } else {
                coordinator.close();
            }
            assert!(rx.recv_timeout(Duration::from_secs(1))?);
            waiter.join().expect("frontier coalescer panicked");
            assert_eq!(coordinator.durable_ticket_end(), 0);
        }

        Ok(())
    }

    #[test]
    fn later_ticket_readiness_waits_for_a_contiguous_head_prefix() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let second = batch(20);
        let first_admitted = admit(&first, &coordinator)?;
        let second_admitted = admit(&second, &coordinator)?;
        let mut first_encoded = first_admitted.encode()?;
        let mut second_encoded = second_admitted.encode()?;
        let first_digest = first_encoded.digest_ready()?;
        let second_digest = second_encoded.digest_ready()?;
        coordinator.mark_digest_ready(second_digest)?;

        assert!(coordinator.frame_ready_prefix().is_empty());
        assert!(coordinator.frontier_ready_prefix().is_empty());
        assert_eq!(coordinator.prefix_digest_at(2), None);

        coordinator.mark_digest_ready(first_digest)?;
        let prefix_one = super::super::digest::advance_prefix(
            &header().initial_prefix_digest()?,
            0,
            first_digest.logical_batch_bytes,
            &first_digest.batch_digest,
        );
        let prefix_two = super::super::digest::advance_prefix(
            &prefix_one,
            1,
            second_digest.logical_batch_bytes,
            &second_digest.batch_digest,
        );
        assert_eq!(coordinator.prefix_digest_at(1), Some(prefix_one));
        assert_eq!(coordinator.prefix_digest_at(2), Some(prefix_two));

        mark_producer_ready(&mut second_encoded, &coordinator, true)?;
        mark_producer_ready(&mut first_encoded, &coordinator, true)?;
        assert_eq!(
            coordinator
                .frontier_ready_prefix()
                .iter()
                .map(|ticket| ticket.assignment.segment_ticket)
                .collect::<Vec<_>>(),
            [0, 1]
        );
        let reservation = coordinator.reserve_frontier(2)?;
        assert_eq!(reservation.frame_offset, DATA_START + 2 * FRAME_LEN_U64);
        assert_eq!(reservation.prefix_digest, prefix_two);
        coordinator.publish_durable_frontier(reservation)?;
        first_encoded.disarm_after_durable();
        second_encoded.disarm_after_durable();
        assert_eq!(coordinator.durable_ticket_end(), 2);
        assert_eq!(coordinator.durable_prefix_digest(), prefix_two);
        assert_eq!(coordinator.prefix_digest_at(2), Some(prefix_two));
        assert_eq!(coordinator.prefix_digest_at(1), None);
        assert_eq!(
            coordinator.last_frontier_end(),
            reservation.frame_offset + FRAME_LEN_U64
        );
        assert!(coordinator.admitted_window().is_empty());

        Ok(())
    }

    #[test]
    fn digest_frames_and_data_completion_are_independent_events() -> Result<()> {
        let coordinator = coordinator(8)?;
        let batch = batch(10);
        let mut encoded = admit(&batch, &coordinator)?.encode()?;
        let assignment = encoded.assignment();

        coordinator.mark_digest_ready(encoded.digest_ready()?)?;
        assert!(coordinator.frame_ready_prefix().is_empty());
        assert!(coordinator.frontier_ready_prefix().is_empty());

        let mut frames = vec![0; encoded.frame_buffer_bytes()];
        encoded.encode_data_frames_into(&mut frames)?;
        coordinator.mark_frames_ready(assignment.segment_ticket)?;
        assert_eq!(coordinator.frame_ready_prefix().len(), 1);
        assert!(coordinator.frontier_ready_prefix().is_empty());

        coordinator.mark_data_complete(assignment.segment_ticket)?;
        assert_eq!(coordinator.frontier_ready_prefix().len(), 1);
        let reservation = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(reservation)?;
        encoded.disarm_after_durable();

        Ok(())
    }

    #[test]
    #[cfg(feature = "bench")]
    fn frontier_snapshot_reports_the_first_blocking_ticket_stage() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first_batch = batch(10);
        let second_batch = batch(20);
        let mut first = admit(&first_batch, &coordinator)?.encode()?;
        let mut second = admit(&second_batch, &coordinator)?.encode()?;
        let preparation = coordinator.reserve_preparation(640)?;

        mark_producer_ready(&mut first, &coordinator, true)?;
        coordinator.mark_digest_ready(second.digest_ready()?)?;

        let snapshot = coordinator.frontier_ready_snapshot();
        assert_eq!(snapshot.admitted_ticket_count, 2);
        assert_eq!(snapshot.frames_ready_prefix_count, 1);
        assert_eq!(snapshot.data_complete_prefix_count, 1);
        assert_eq!(snapshot.reserved_preparation_bytes, 640);
        assert_eq!(snapshot.ready_prefix.len(), 1);
        let blocked = snapshot
            .next_not_ready
            .expect("second admitted ticket blocks the prefix");
        assert!(!blocked.frames_ready);
        assert!(blocked.prefix_digest_after.is_some());
        assert!(!blocked.data_complete);
        assert_eq!(blocked.data_write_elapsed_ns, None);

        let mut second_frames = vec![0; second.frame_buffer_bytes()];
        second.encode_data_frames_into(&mut second_frames)?;
        coordinator.mark_frames_ready(1)?;
        let snapshot = coordinator.frontier_ready_snapshot();
        assert_eq!(snapshot.frames_ready_prefix_count, 2);
        assert_eq!(snapshot.data_complete_prefix_count, 1);
        let blocked = snapshot
            .next_not_ready
            .expect("second ticket still awaits DATA completion");
        assert!(blocked.frames_ready);
        assert!(blocked.prefix_digest_after.is_some());
        assert!(!blocked.data_complete);
        assert_eq!(blocked.data_write_elapsed_ns, None);

        coordinator.mark_data_write_started(1)?;
        let snapshot = coordinator.frontier_ready_snapshot();
        let blocked = snapshot
            .next_not_ready
            .expect("second ticket still awaits DATA completion");
        assert!(blocked.data_write_elapsed_ns.is_some());

        coordinator.mark_data_complete(1)?;
        let snapshot = coordinator.frontier_ready_snapshot();
        assert_eq!(snapshot.ready_prefix.len(), 2);
        assert_eq!(snapshot.frames_ready_prefix_count, 2);
        assert_eq!(snapshot.data_complete_prefix_count, 2);
        assert!(snapshot.next_not_ready.is_none());

        let reservation = coordinator.reserve_frontier(2)?;
        coordinator.publish_durable_frontier(reservation)?;
        first.disarm_after_durable();
        second.disarm_after_durable();
        drop(preparation);

        Ok(())
    }

    #[test]
    fn next_frontier_waits_for_tickets_before_previous_marker() -> Result<()> {
        for mode in [WalV8ProgressMode::Eager, WalV8ProgressMode::Cursor] {
            let coordinator = coordinator_with_progress_mode(3, 0, mode)?;
            let mut first = admit(&batch(10), &coordinator)?.encode()?;
            let mut second = admit(&batch(20), &coordinator)?.encode()?;
            let mut third = admit(&batch(30), &coordinator)?.encode()?;
            let mut driver = if mode == WalV8ProgressMode::Cursor {
                Some(
                    coordinator
                        .acquire_durability_driver(3)?
                        .context("missing cursor durability driver")?,
                )
            } else {
                None
            };

            let mark_frames_ready = |encoded: &mut super::super::prepare::EncodedWalV8Batch<
                WalV8ParallelAdmissionGuard,
            >,
                                     coordinator: &WalV8ParallelCoordinator|
             -> Result<()> {
                let assignment = encoded.assignment();
                coordinator.mark_digest_ready(encoded.digest_ready()?)?;
                let mut frames = vec![0; encoded.frame_buffer_bytes()];
                encoded.encode_data_frames_into(&mut frames)?;
                coordinator.mark_frames_ready(assignment.segment_ticket)
            };
            let complete_cursor_group = |driver: &WalV8DurabilityDriver,
                                         ticket: u64|
             -> Result<WalV8FrontierReadySnapshot> {
                coordinator.advance_and_snapshot(
                    driver,
                    &[WalV8CompletedGroupEvent {
                        group_id: ticket + 1,
                        tickets: ticket..ticket + 1,
                        write_count: 1,
                        write_bytes: FRAME_LEN_U64,
                        #[cfg(feature = "bench")]
                        completion_observed_at: None,
                    }],
                    false,
                )
            };

            mark_frames_ready(&mut first, &coordinator)?;
            let first_snapshot = if let Some(driver) = &mut driver {
                complete_cursor_group(driver, 0)?
            } else {
                coordinator.mark_data_complete(0)?;
                coordinator.frontier_ready_snapshot()
            };
            assert_eq!(first_snapshot.ready_prefix.len(), 1);

            let first_frontier = coordinator.reserve_frontier(1)?;
            assert_eq!(first_frontier.preceding_ticket_end, 3);
            coordinator.publish_durable_frontier(first_frontier)?;
            first.disarm_after_durable();

            mark_frames_ready(&mut second, &coordinator)?;
            let partial_snapshot = if let Some(driver) = &mut driver {
                complete_cursor_group(driver, 1)?
            } else {
                coordinator.mark_data_complete(1)?;
                coordinator.frontier_ready_snapshot()
            };
            assert!(
                partial_snapshot.ready_prefix.is_empty(),
                "frontier must not advance past only part of the pre-marker DATA window"
            );
            assert!(coordinator.reserve_frontier(2).is_err());
            assert!(!coordinator.is_poisoned());

            mark_frames_ready(&mut third, &coordinator)?;
            let complete_snapshot = if let Some(driver) = &mut driver {
                complete_cursor_group(driver, 2)?
            } else {
                coordinator.mark_data_complete(2)?;
                coordinator.frontier_ready_snapshot()
            };
            assert_eq!(complete_snapshot.ready_prefix.len(), 2);

            let second_frontier = coordinator.reserve_frontier(3)?;
            coordinator.publish_durable_frontier(second_frontier)?;
            second.disarm_after_durable();
            third.disarm_after_durable();
            if let Some(mut driver) = driver {
                driver.complete();
            }
        }

        Ok(())
    }

    #[test]
    fn ordered_fold_resumes_from_recovered_durable_prefix() -> Result<()> {
        let wal_header = header();
        let recovered_prefix = [0xa7; 32];
        let coordinator = WalV8ParallelCoordinator::new(
            wal_header,
            WalV8ParallelConfig {
                next_ticket: 5,
                next_data_offset: DATA_START + 4 * FRAME_LEN_U64,
                last_commit_ts: 50,
                last_recorded_at: Some(RecordedAt { secs: 50, nanos: 9 }),
                durable_prefix_digest: recovered_prefix,
                max_inflight_tickets: 8,
                max_inflight_bytes: 64 * 1024 * 1024,
                max_file_size: MAX_WAL_FILE_SIZE,
                progress_mode: WalV8ProgressMode::Eager,
            },
        )?;
        let batch = batch(60);
        let mut encoded = admit(&batch, &coordinator)?.encode()?;
        let digest_ready = encoded.digest_ready()?;
        assert_eq!(digest_ready.segment_ticket, 5);

        coordinator.mark_digest_ready(digest_ready)?;
        let expected_prefix = super::super::digest::advance_prefix(
            &recovered_prefix,
            5,
            digest_ready.logical_batch_bytes,
            &digest_ready.batch_digest,
        );
        assert_eq!(coordinator.durable_prefix_digest(), recovered_prefix);
        assert_eq!(coordinator.prefix_digest_at(5), Some(recovered_prefix));
        assert_eq!(coordinator.prefix_digest_at(6), Some(expected_prefix));

        mark_producer_ready(&mut encoded, &coordinator, true)?;
        let reservation = coordinator.reserve_frontier(6)?;
        assert_eq!(reservation.prefix_digest, expected_prefix);
        coordinator.publish_durable_frontier(reservation)?;
        encoded.disarm_after_durable();
        assert_eq!(coordinator.durable_prefix_digest(), expected_prefix);

        Ok(())
    }

    #[test]
    fn dropped_admission_poison_stops_the_ticket_window() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first_batch = batch(10);
        drop(admit(&first_batch, &coordinator)?);
        assert!(coordinator.is_poisoned());
        assert!(coordinator.admitted_window().iter().all(|ticket| {
            !ticket.frames_ready && ticket.digest_ready.is_none() && !ticket.data_complete
        }));
        assert!(admit(&batch(20), &coordinator).is_err());

        Ok(())
    }

    #[test]
    fn invalid_digest_identity_poisons_without_advancing_frontier() -> Result<()> {
        let coordinator = coordinator(8)?;
        let batch = batch(10);
        let mut encoded = admit(&batch, &coordinator)?.encode()?;
        let mut invalid_digest = encoded.digest_ready()?;
        invalid_digest.segment_incarnation[0] ^= 1;

        assert!(coordinator.mark_digest_ready(invalid_digest).is_err());
        assert!(coordinator.is_poisoned());
        assert!(coordinator.frontier_ready_prefix().is_empty());
        assert!(coordinator.reserve_frontier(1).is_err());
        encoded.disarm_after_durable();

        Ok(())
    }

    #[test]
    fn data_completion_before_frame_readiness_poisons() -> Result<()> {
        let coordinator = coordinator(8)?;
        let batch = batch(10);
        let mut encoded = admit(&batch, &coordinator)?.encode()?;

        assert!(coordinator.mark_data_complete(0).is_err());
        assert!(coordinator.is_poisoned());
        assert!(coordinator.frontier_ready_prefix().is_empty());
        encoded.disarm_after_durable();

        Ok(())
    }

    #[test]
    fn frontier_reservation_stays_after_speculative_data() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first_batch = batch(10);
        let second_batch = batch(20);
        let third_batch = batch(30);
        let fourth_batch = batch(40);
        let first_admitted = admit(&first_batch, &coordinator)?;
        let second_admitted = admit(&second_batch, &coordinator)?;
        let third_admitted = admit(&third_batch, &coordinator)?;
        let mut first_encoded = first_admitted.encode()?;
        let mut second_encoded = second_admitted.encode()?;
        let mut third_encoded = third_admitted.encode()?;
        let first_digest = first_encoded.digest_ready()?;
        let second_digest = second_encoded.digest_ready()?;
        let third_digest = third_encoded.digest_ready()?;
        coordinator.mark_digest_ready(third_digest)?;
        coordinator.mark_digest_ready(second_digest)?;
        assert_eq!(coordinator.prefix_digest_at(3), None);
        coordinator.mark_digest_ready(first_digest)?;
        let prefix_one = super::super::digest::advance_prefix(
            &header().initial_prefix_digest()?,
            0,
            first_digest.logical_batch_bytes,
            &first_digest.batch_digest,
        );
        let prefix_two = super::super::digest::advance_prefix(
            &prefix_one,
            1,
            second_digest.logical_batch_bytes,
            &second_digest.batch_digest,
        );
        let prefix_three = super::super::digest::advance_prefix(
            &prefix_two,
            2,
            third_digest.logical_batch_bytes,
            &third_digest.batch_digest,
        );
        assert_eq!(coordinator.prefix_digest_at(1), Some(prefix_one));
        assert_eq!(coordinator.prefix_digest_at(2), Some(prefix_two));
        assert_eq!(coordinator.prefix_digest_at(3), Some(prefix_three));

        let mut first_frames = vec![0; first_encoded.frame_buffer_bytes()];
        first_encoded.encode_data_frames_into(&mut first_frames)?;
        coordinator.mark_frames_ready(0)?;
        coordinator.mark_data_complete(0)?;

        let first_frontier = coordinator.reserve_frontier(1)?;
        assert_eq!(first_frontier.frame_offset, DATA_START + 3 * FRAME_LEN_U64);
        assert_eq!(first_frontier.prefix_digest, prefix_one);
        let fourth_admitted = admit(&fourth_batch, &coordinator)?;
        let mut fourth_encoded = fourth_admitted.encode()?;
        assert_eq!(
            fourth_encoded.assignment().first_data_offset,
            first_frontier.frame_offset + FRAME_LEN_U64
        );

        coordinator.publish_durable_frontier(first_frontier)?;
        first_encoded.disarm_after_durable();
        assert_eq!(coordinator.durable_prefix_digest(), prefix_one);
        assert_eq!(coordinator.prefix_digest_at(1), Some(prefix_one));
        assert_eq!(coordinator.prefix_digest_at(2), Some(prefix_two));
        assert_eq!(coordinator.prefix_digest_at(3), Some(prefix_three));

        let fourth_digest = fourth_encoded.digest_ready()?;
        coordinator.mark_digest_ready(fourth_digest)?;
        let prefix_four = super::super::digest::advance_prefix(
            &prefix_three,
            3,
            fourth_digest.logical_batch_bytes,
            &fourth_digest.batch_digest,
        );
        assert_eq!(coordinator.prefix_digest_at(4), Some(prefix_four));

        mark_producer_ready(&mut second_encoded, &coordinator, true)?;
        mark_producer_ready(&mut third_encoded, &coordinator, true)?;
        mark_producer_ready(&mut fourth_encoded, &coordinator, true)?;
        assert_eq!(coordinator.frontier_ready_prefix().len(), 3);
        let second_frontier = coordinator.reserve_frontier(4)?;
        assert_eq!(second_frontier.prefix_digest, prefix_four);
        assert_eq!(
            second_frontier.frame_offset,
            fourth_encoded.assignment().first_data_offset + FRAME_LEN_U64
        );
        coordinator.publish_durable_frontier(second_frontier)?;
        second_encoded.disarm_after_durable();
        third_encoded.disarm_after_durable();
        fourth_encoded.disarm_after_durable();
        assert!(!coordinator.is_poisoned());
        assert_eq!(coordinator.durable_ticket_end(), 4);
        assert_eq!(coordinator.durable_prefix_digest(), prefix_four);

        Ok(())
    }

    #[test]
    fn frontier_space_covers_every_admitted_ticket() -> Result<()> {
        let coordinator =
            coordinator_with_limits(8, 64 * 1024 * 1024, DATA_START + 4 * FRAME_LEN_U64)?;
        let first = batch(10);
        let second = batch(20);
        let third = batch(30);
        let mut first_encoded = admit(&first, &coordinator)?.encode()?;
        let mut second_encoded = admit(&second, &coordinator)?.encode()?;

        // Both tickets must remain able to commit separately, even if the
        // second DATA write is not complete when the first FRONTIER is issued.
        assert!(admit(&third, &coordinator).is_err());
        mark_producer_ready(&mut first_encoded, &coordinator, true)?;
        let first_frontier = coordinator.reserve_frontier(1)?;
        assert!(admit(&third, &coordinator).is_err());
        coordinator.publish_durable_frontier(first_frontier)?;
        first_encoded.disarm_after_durable();

        mark_producer_ready(&mut second_encoded, &coordinator, true)?;
        let second_frontier = coordinator.reserve_frontier(2)?;
        assert_eq!(
            second_frontier.frame_offset + FRAME_LEN_U64,
            DATA_START + 4 * FRAME_LEN_U64
        );
        coordinator.publish_durable_frontier(second_frontier)?;
        second_encoded.disarm_after_durable();
        assert_eq!(coordinator.durable_ticket_end(), 2);
        assert!(!coordinator.is_poisoned());

        Ok(())
    }

    #[test]
    fn group_frontier_releases_unused_marker_space_after_durability() -> Result<()> {
        let coordinator =
            coordinator_with_limits(8, 64 * 1024 * 1024, DATA_START + 5 * FRAME_LEN_U64)?;
        let first = batch(10);
        let second = batch(20);
        let third = batch(30);
        let mut first_encoded = admit(&first, &coordinator)?.encode()?;
        let mut second_encoded = admit(&second, &coordinator)?.encode()?;
        assert!(admit(&third, &coordinator).is_err());

        mark_producer_ready(&mut first_encoded, &coordinator, true)?;
        mark_producer_ready(&mut second_encoded, &coordinator, true)?;
        let group_frontier = coordinator.reserve_frontier(2)?;
        // The unused marker reservation is retained until the pending group
        // has actually become durable.
        assert!(admit(&third, &coordinator).is_err());
        coordinator.publish_durable_frontier(group_frontier)?;
        first_encoded.disarm_after_durable();
        second_encoded.disarm_after_durable();

        let mut third_encoded = admit(&third, &coordinator)?.encode()?;
        mark_producer_ready(&mut third_encoded, &coordinator, true)?;
        let final_frontier = coordinator.reserve_frontier(3)?;
        coordinator.publish_durable_frontier(final_frontier)?;
        third_encoded.disarm_after_durable();
        assert_eq!(coordinator.durable_ticket_end(), 3);
        assert!(!coordinator.is_poisoned());

        Ok(())
    }

    #[test]
    fn bounded_admission_waits_until_a_ticket_is_durable() -> Result<()> {
        use std::sync::mpsc;

        let coordinator = coordinator(1)?;
        let first = batch(10);
        let mut first_encoded = admit(&first, &coordinator)?.encode()?;
        mark_producer_ready(&mut first_encoded, &coordinator, true)?;

        let waiter_coordinator = coordinator.clone();
        let (started_tx, started_rx) = mpsc::channel();
        let (ticket_tx, ticket_rx) = mpsc::channel();
        let (durable_tx, durable_rx) = mpsc::channel();
        let waiter = std::thread::spawn(move || -> Result<()> {
            let second = batch(20);
            started_tx
                .send(())
                .context("notify test that the waiter is starting")?;
            let mut encoded = admit(&second, &waiter_coordinator)?.encode()?;
            let ticket = encoded.assignment().segment_ticket;
            mark_producer_ready(&mut encoded, &waiter_coordinator, true)?;
            ticket_tx
                .send(ticket)
                .context("publish second test ticket")?;
            durable_rx
                .recv()
                .context("wait for second test ticket durability")?;
            encoded.disarm_after_durable();

            Ok(())
        });

        started_rx
            .recv()
            .context("wait for admission waiter to start")?;
        let observed_waiter = std::time::Instant::now() + Duration::from_secs(1);
        while coordinator.ticket_admission_waiter_count() == 0
            && std::time::Instant::now() < observed_waiter
        {
            std::thread::yield_now();
        }
        assert_eq!(coordinator.ticket_admission_waiter_count(), 1);
        assert!(matches!(
            ticket_rx.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));

        let first_frontier = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(first_frontier)?;
        first_encoded.disarm_after_durable();

        let second_ticket = ticket_rx
            .recv_timeout(Duration::from_secs(1))
            .context("wait for admission after durable capacity is released")?;
        assert_eq!(second_ticket, 1);
        let second_frontier = coordinator.reserve_frontier(2)?;
        coordinator.publish_durable_frontier(second_frontier)?;
        durable_tx
            .send(())
            .context("release second test ticket guard")?;
        waiter
            .join()
            .map_err(|_| anyhow::anyhow!("admission waiter panicked"))??;
        assert_eq!(coordinator.durable_ticket_end(), 2);
        assert!(!coordinator.is_poisoned());

        Ok(())
    }

    #[test]
    fn closing_wakes_an_admission_waiter() -> Result<()> {
        use std::sync::mpsc;

        let coordinator = coordinator(1)?;
        let first = batch(10);
        let _first_admitted = admit(&first, &coordinator)?;

        let waiter_coordinator = coordinator.clone();
        let (started_tx, started_rx) = mpsc::channel();
        let (result_tx, result_rx) = mpsc::channel();
        let waiter = std::thread::spawn(move || -> Result<()> {
            let second = batch(20);
            started_tx
                .send(())
                .context("notify test that the waiter is starting")?;
            let result = admit(&second, &waiter_coordinator).map(|_| ());
            result_tx
                .send(result.map_err(|error| error.to_string()))
                .context("publish closed admission result")?;

            Ok(())
        });

        started_rx
            .recv()
            .context("wait for admission waiter to start")?;
        let observed_waiter = std::time::Instant::now() + Duration::from_secs(1);
        while coordinator.ticket_admission_waiter_count() == 0
            && std::time::Instant::now() < observed_waiter
        {
            std::thread::yield_now();
        }
        assert_eq!(coordinator.ticket_admission_waiter_count(), 1);

        coordinator.close();
        let error = result_rx
            .recv_timeout(Duration::from_secs(1))
            .context("wait for closed admission to wake its waiter")?
            .expect_err("closed ticket window unexpectedly admitted a ticket");
        assert!(error.contains("coordinator is closed"));
        waiter
            .join()
            .map_err(|_| anyhow::anyhow!("admission waiter panicked"))??;

        Ok(())
    }

    #[test]
    fn preparation_reservation_counts_against_admission_window() -> Result<()> {
        let mut batch = batch(10);
        batch.entries.push(WalEntry::Put {
            key: b"other".to_vec(),
            value: vec![0x3c; 24],
        });
        let preparation_bytes = PreparedWalV8Batch::<()>::preparation_buffer_bytes(
            &batch,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )?;
        assert!(preparation_bytes > 0);
        let prepared =
            PreparedWalV8Batch::<()>::preflight(&batch, crate::pitr::LIVE_WAL_V5_LIMITS, |_| {
                Ok(())
            })?;
        let ticket_bytes = u64::try_from(prepared.logical_batch_bytes())?
            .checked_add(u64::try_from(prepared.frame_buffer_bytes())?)
            .context("test ticket reservation overflows")?;
        drop(prepared);

        let byte_limit = ticket_bytes
            .checked_add(preparation_bytes)
            .and_then(|total| total.checked_sub(1))
            .context("test byte limit underflows")?;
        let coordinator = coordinator_with_byte_limit(8, byte_limit)?;
        let preparation = coordinator.reserve_preparation(preparation_bytes)?;

        assert!(admit(&batch, &coordinator).is_err());
        assert_eq!(coordinator.next_ticket(), 0);
        assert!(coordinator.admitted_window().is_empty());
        assert!(!coordinator.is_poisoned());

        drop(preparation);
        let admitted = admit(&batch, &coordinator)?;
        assert_eq!(coordinator.next_ticket(), 1);
        drop(admitted);
        assert!(coordinator.is_poisoned());

        Ok(())
    }

    #[test]
    fn batch_larger_than_byte_window_is_rejected_as_permanent() -> Result<()> {
        let coordinator = coordinator_with_byte_limit(8, 1)?;
        let batch = batch(10);
        let error = match admit(&batch, &coordinator) {
            Ok(_) => anyhow::bail!("batch unexpectedly fit in the byte window"),
            Err(error) => error,
        };

        assert!(
            error
                .to_string()
                .contains("exceeds the configured byte window")
        );
        assert_eq!(coordinator.next_ticket(), 0);
        assert!(coordinator.admitted_window().is_empty());
        assert!(!coordinator.is_poisoned());

        Ok(())
    }

    #[test]
    fn duplicate_readiness_is_idempotent_and_conflicts_poison() -> Result<()> {
        let coordinator = coordinator(8)?;
        let batch = batch(10);
        let mut encoded = admit(&batch, &coordinator)?.encode()?;
        let assignment = encoded.assignment();
        let digest = encoded.digest_ready()?;
        coordinator.mark_digest_ready(digest)?;
        coordinator.mark_digest_ready(digest)?;
        coordinator.mark_frames_ready(assignment.segment_ticket)?;
        coordinator.mark_frames_ready(assignment.segment_ticket)?;

        let mut conflicting = digest;
        conflicting.batch_digest[0] ^= 0x80;
        assert!(coordinator.mark_digest_ready(conflicting).is_err());
        assert!(coordinator.is_poisoned());
        assert!(coordinator.frontier_ready_prefix().is_empty());
        encoded.disarm_after_durable();

        Ok(())
    }

    #[test]
    fn closing_wakes_waiters_and_rejects_new_admissions() -> Result<()> {
        let coordinator = coordinator(8)?;
        let observed = coordinator.change_generation();
        let waiter = coordinator.clone();
        let thread =
            std::thread::spawn(move || waiter.wait_for_change(observed, Duration::from_secs(5)));
        coordinator.close();
        let wake = thread.join().expect("coordinator waiter panicked");
        assert!(wake.closed);
        assert!(!wake.poisoned);
        let batch = batch(10);
        assert!(admit(&batch, &coordinator).is_err());
        assert_eq!(coordinator.next_ticket(), 0);

        Ok(())
    }

    fn wait_for_durability_subscriber(coordinator: &WalV8ParallelCoordinator) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(1);
        while coordinator.inner.state.lock().protocol.durability_waiters == 0 {
            ensure!(
                Instant::now() < deadline,
                "durability subscriber did not start waiting"
            );
            std::thread::yield_now();
        }

        Ok(())
    }

    #[test]
    fn preparation_updates_do_not_release_durability_waiters() -> Result<()> {
        let coordinator = coordinator(8)?;
        let generation = coordinator.durability_generation();
        let waiting = coordinator.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let waiter = std::thread::spawn(move || {
            let _ = tx.send(waiting.wait_for_durability_change(generation, Duration::from_secs(5)));
        });
        wait_for_durability_subscriber(&coordinator)?;

        let first = batch(10);
        let mut encoded = admit(&first, &coordinator)?.encode()?;
        mark_producer_ready(&mut encoded, &coordinator, false)?;
        assert!(coordinator.change_generation() > 0);
        assert_eq!(coordinator.durability_generation(), generation);
        assert!(matches!(
            rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));

        coordinator.mark_data_complete(0)?;
        let wake = rx.recv_timeout(Duration::from_secs(1))?;
        assert_ne!(wake.change_generation, generation);
        assert!(!wake.closed && !wake.poisoned);
        assert_eq!(coordinator.durable_ticket_end(), 0);
        waiter.join().expect("durability subscriber panicked");
        let frontier = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(frontier)?;
        encoded.disarm_after_durable();

        Ok(())
    }

    #[test]
    fn late_digest_fold_wakes_durability_waiters_after_data_completes() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let second = batch(20);
        let mut first_encoded = admit(&first, &coordinator)?.encode()?;
        let mut second_encoded = admit(&second, &coordinator)?.encode()?;
        coordinator.mark_frames_ready(0)?;
        coordinator.mark_frames_ready(1)?;
        coordinator.mark_data_group_complete(0..2)?;
        assert!(coordinator.frontier_ready_prefix().is_empty());

        let generation = coordinator.durability_generation();
        let waiting = coordinator.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let waiter = std::thread::spawn(move || {
            let _ = tx.send(waiting.wait_for_durability_change(generation, Duration::from_secs(5)));
        });
        wait_for_durability_subscriber(&coordinator)?;
        coordinator.mark_digest_ready(second_encoded.digest_ready()?)?;
        assert_eq!(coordinator.durability_generation(), generation);
        assert!(matches!(
            rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));

        coordinator.mark_digest_ready(first_encoded.digest_ready()?)?;
        let wake = rx.recv_timeout(Duration::from_secs(1))?;
        assert_ne!(wake.change_generation, generation);
        assert_eq!(coordinator.frontier_ready_prefix().len(), 2);
        assert_eq!(coordinator.durable_ticket_end(), 0);
        waiter.join().expect("late-digest subscriber panicked");
        let frontier = coordinator.reserve_frontier(2)?;
        coordinator.publish_durable_frontier(frontier)?;
        first_encoded.disarm_after_durable();
        second_encoded.disarm_after_durable();

        Ok(())
    }

    #[test]
    fn out_of_order_data_completion_keeps_durable_frontier_contiguous() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let second = batch(20);
        let mut first_encoded = admit(&first, &coordinator)?.encode()?;
        let mut second_encoded = admit(&second, &coordinator)?.encode()?;
        mark_producer_ready(&mut first_encoded, &coordinator, false)?;
        mark_producer_ready(&mut second_encoded, &coordinator, false)?;

        coordinator.mark_data_group_complete(1..2)?;
        assert!(coordinator.frontier_ready_prefix().is_empty());
        assert_eq!(coordinator.durable_ticket_end(), 0);

        coordinator.mark_data_group_complete(0..1)?;
        assert_eq!(
            coordinator
                .frontier_ready_prefix()
                .iter()
                .map(|ticket| ticket.assignment.segment_ticket)
                .collect::<Vec<_>>(),
            [0, 1]
        );
        let frontier = coordinator.reserve_frontier(2)?;
        coordinator.publish_durable_frontier(frontier)?;
        first_encoded.disarm_after_durable();
        second_encoded.disarm_after_durable();

        Ok(())
    }

    struct AsyncWakeProbe {
        coordinator: WalV8ParallelCoordinator,
        wakes: std::sync::atomic::AtomicUsize,
    }

    impl std::task::Wake for AsyncWakeProbe {
        fn wake(self: Arc<Self>) {
            assert!(self.coordinator.inner.state.try_lock().is_some());
            self.wakes.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl AsyncWakeProbe {
        fn new(coordinator: &WalV8ParallelCoordinator) -> Arc<Self> {
            Arc::new(Self {
                coordinator: coordinator.clone(),
                wakes: std::sync::atomic::AtomicUsize::new(0),
            })
        }

        fn poll(self: &Arc<Self>, waiter: &mut WalV8AsyncDurabilityWaiter) -> Poll<Result<()>> {
            let waker = Waker::from(Arc::clone(self));
            Pin::new(waiter).poll(&mut task::Context::from_waker(&waker))
        }

        fn count(&self) -> usize {
            self.wakes.load(Ordering::Relaxed)
        }
    }

    #[test]
    fn async_durability_rechecks_publication_before_registering() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let mut encoded = admit(&first, &coordinator)?.encode()?;
        mark_producer_ready(&mut encoded, &coordinator, true)?;

        let frontier = coordinator.reserve_frontier(1)?;
        let publisher = coordinator.clone();
        let mut waiter = coordinator.wait_durable_async(1);
        waiter.before_registration = Some(Box::new(move || {
            assert!(publisher.inner.state.try_lock().is_some());
            publisher
                .publish_durable_frontier(frontier)
                .expect("publish while the waiter is unlocked");
        }));

        let probe = AsyncWakeProbe::new(&coordinator);
        assert!(matches!(probe.poll(&mut waiter), Poll::Ready(Ok(()))));
        assert!(waiter.before_registration.is_none());
        assert_eq!(probe.count(), 0);
        assert!(
            coordinator
                .inner
                .state
                .lock()
                .protocol
                .async_waiters
                .is_empty()
        );
        encoded.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn async_durability_rechecks_poison_before_registering() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let _admitted = admit(&first, &coordinator)?;
        let poisoner = coordinator.clone();
        let mut waiter = coordinator.wait_durable_async(1);
        waiter.before_registration = Some(Box::new(move || {
            assert!(poisoner.inner.state.try_lock().is_some());
            poisoner.poison();
        }));

        let probe = AsyncWakeProbe::new(&coordinator);
        let Poll::Ready(Err(error)) = probe.poll(&mut waiter) else {
            panic!("the waiter must return the poison error without registering");
        };
        assert!(error.to_string().contains("coordinator is poisoned"));
        assert!(waiter.before_registration.is_none());
        assert_eq!(probe.count(), 0);
        assert!(
            coordinator
                .inner
                .state
                .lock()
                .protocol
                .async_waiters
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn async_durability_replaces_waker_and_cancels_only_its_registration() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let mut encoded = admit(&first, &coordinator)?.encode()?;
        mark_producer_ready(&mut encoded, &coordinator, true)?;

        let old = AsyncWakeProbe::new(&coordinator);
        let current = AsyncWakeProbe::new(&coordinator);
        let cancelled = AsyncWakeProbe::new(&coordinator);
        let sibling = AsyncWakeProbe::new(&coordinator);
        let mut waiter = coordinator.wait_durable_async(1);
        let mut other = coordinator.wait_durable_async(1);
        let mut dropped = coordinator.wait_durable_async(1);

        assert!(old.poll(&mut waiter).is_pending());
        for _ in 0..2 {
            assert!(current.poll(&mut waiter).is_pending());
        }
        assert!(sibling.poll(&mut other).is_pending());
        assert!(cancelled.poll(&mut dropped).is_pending());
        assert_eq!(
            coordinator.inner.state.lock().protocol.async_waiters.len(),
            3
        );
        drop(dropped);
        assert_eq!(
            coordinator.inner.state.lock().protocol.async_waiters.len(),
            2
        );

        coordinator.close();
        assert!(current.poll(&mut waiter).is_pending());
        assert_eq!(current.count(), 0);
        let frontier = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(frontier)?;
        encoded.disarm_after_durable();

        assert_eq!(
            (
                old.count(),
                current.count(),
                cancelled.count(),
                sibling.count()
            ),
            (0, 1, 0, 1)
        );
        assert!(matches!(current.poll(&mut waiter), Poll::Ready(Ok(()))));
        assert!(matches!(sibling.poll(&mut other), Poll::Ready(Ok(()))));
        // Publication before registration also completes immediately.
        let mut late = coordinator.wait_durable_async(1);
        assert!(matches!(current.poll(&mut late), Poll::Ready(Ok(()))));
        assert!(
            coordinator
                .inner
                .state
                .lock()
                .protocol
                .async_waiters
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn async_durability_wakes_only_covered_waiters_then_wakes_pending_on_poison() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let second = batch(20);
        let mut encoded = admit(&first, &coordinator)?.encode()?;
        let _pending = admit(&second, &coordinator)?;
        mark_producer_ready(&mut encoded, &coordinator, true)?;

        let covered = AsyncWakeProbe::new(&coordinator);
        let uncovered = AsyncWakeProbe::new(&coordinator);
        let mut first_wait = coordinator.wait_durable_async(1);
        let mut second_wait = coordinator.wait_durable_async(2);
        assert!(covered.poll(&mut first_wait).is_pending());
        assert!(uncovered.poll(&mut second_wait).is_pending());
        let frontier = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(frontier)?;
        encoded.disarm_after_durable();
        assert_eq!((covered.count(), uncovered.count()), (1, 0));

        coordinator.poison();
        assert_eq!((covered.count(), uncovered.count()), (1, 1));
        assert!(matches!(
            uncovered.poll(&mut second_wait),
            Poll::Ready(Err(_))
        ));
        assert!(
            coordinator
                .inner
                .state
                .lock()
                .protocol
                .async_waiters
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn frontier_reservation_does_not_replace_durable_publication_notification() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let mut encoded = admit(&first, &coordinator)?.encode()?;
        mark_producer_ready(&mut encoded, &coordinator, true)?;
        let generation = coordinator.durability_generation();
        let frontier = coordinator.reserve_frontier(1)?;
        assert_eq!(coordinator.durability_generation(), generation);
        assert_eq!(coordinator.durable_ticket_end(), 0);

        let waiting = coordinator.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let waiter = std::thread::spawn(move || {
            let _ = tx.send(waiting.wait_for_durability_change(generation, Duration::from_secs(5)));
        });
        wait_for_durability_subscriber(&coordinator)?;
        coordinator.publish_durable_frontier(frontier)?;
        let wake = rx.recv_timeout(Duration::from_secs(1))?;
        assert_ne!(wake.change_generation, generation);
        assert_eq!(coordinator.durable_ticket_end(), 1);
        waiter
            .join()
            .expect("durable-publication subscriber panicked");
        encoded.disarm_after_durable();

        Ok(())
    }

    #[test]
    fn close_and_poison_wake_durability_subscribers() -> Result<()> {
        for poison in [false, true] {
            let coordinator = coordinator(8)?;
            let generation = coordinator.durability_generation();
            let waiting = coordinator.clone();
            let (tx, rx) = std::sync::mpsc::channel();
            let waiter = std::thread::spawn(move || {
                let _ =
                    tx.send(waiting.wait_for_durability_change(generation, Duration::from_secs(5)));
            });
            wait_for_durability_subscriber(&coordinator)?;
            if poison {
                coordinator.poison();
            } else {
                coordinator.close();
            }
            let wake = rx.recv_timeout(Duration::from_secs(1))?;
            assert_ne!(wake.change_generation, generation);
            assert_eq!(wake.poisoned, poison);
            assert_eq!(wake.closed, !poison);
            waiter.join().expect("lifecycle subscriber panicked");
        }

        Ok(())
    }

    #[test]
    fn late_digest_wakes_frontier_coalescing_without_a_data_completion_event() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let second = batch(20);
        let mut first_encoded = admit(&first, &coordinator)?.encode()?;
        let mut second_encoded = admit(&second, &coordinator)?.encode()?;
        mark_producer_ready(&mut first_encoded, &coordinator, true)?;
        coordinator.mark_frames_ready(1)?;
        coordinator.mark_data_complete(1)?;

        let waiting = coordinator.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let waiter = std::thread::spawn(move || {
            let _ = tx.send(waiting.coalesce_frontier_ready(Duration::from_secs(5)));
        });
        wait_for_frontier_coalescer(&coordinator)?;
        coordinator.mark_digest_ready(second_encoded.digest_ready()?)?;
        assert!(rx.recv_timeout(Duration::from_secs(1))?);
        assert_eq!(coordinator.frontier_ready_prefix().len(), 2);
        waiter.join().expect("late-digest coalescer panicked");
        let frontier = coordinator.reserve_frontier(2)?;
        coordinator.publish_durable_frontier(frontier)?;
        first_encoded.disarm_after_durable();
        second_encoded.disarm_after_durable();

        Ok(())
    }

    fn wait_for_durable_follower(coordinator: &WalV8ParallelCoordinator) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(1);
        while coordinator.inner.state.lock().protocol.durable_followers == 0 {
            ensure!(
                Instant::now() < deadline,
                "durable follower did not start waiting"
            );
            std::thread::yield_now();
        }

        Ok(())
    }

    #[test]
    fn segment_driver_sync_followers_wake_only_when_covered() -> Result<()> {
        let coordinator = coordinator(8)?;
        coordinator.enable_segment_driver();
        let mut first = admit(&batch(10), &coordinator)?.encode()?;
        let mut second = admit(&batch(20), &coordinator)?.encode()?;
        mark_producer_ready(&mut first, &coordinator, true)?;

        std::thread::scope(|scope| -> Result<()> {
            // Poison on any early test exit to release the scoped waiters.
            let (first_tx, first_rx) = std::sync::mpsc::channel();
            let (second_tx, second_rx) = std::sync::mpsc::channel();
            let coordinator_ref = &coordinator;
            let first_wait =
                scope.spawn(move || first_tx.send(coordinator_ref.wait_durable_without_driving(1)));
            let second_wait = scope
                .spawn(move || second_tx.send(coordinator_ref.wait_durable_without_driving(2)));
            let result = (|| -> Result<()> {
                let deadline = Instant::now() + Duration::from_secs(2);
                while coordinator
                    .inner
                    .state
                    .lock()
                    .protocol
                    .follower_waiters
                    .len()
                    != 2
                {
                    ensure!(
                        Instant::now() < deadline,
                        "wait-only callers did not register"
                    );
                    std::thread::yield_now();
                }
                ensure!(
                    !coordinator
                        .inner
                        .state
                        .lock()
                        .protocol
                        .durability_driver_active
                );
                let mut driver = coordinator
                    .acquire_durability_driver(1)?
                    .context("driver should be available")?;
                let frontier = coordinator.reserve_frontier(1)?;
                coordinator.publish_durable_frontier(frontier)?;
                driver.complete();
                drop(driver);

                first_rx.recv_timeout(Duration::from_secs(2))??;
                {
                    let state = coordinator.inner.state.lock();
                    ensure!(state.protocol.follower_wait_returns_for_test == 1);
                    ensure!(state.protocol.driver_drop_notify_one_count == 0);
                    ensure!(state.protocol.follower_waiters.len() == 1);
                }
                first.disarm_after_durable();
                mark_producer_ready(&mut second, &coordinator, true)?;
                let mut driver = coordinator
                    .acquire_durability_driver(2)?
                    .context("driver should be available")?;
                let frontier = coordinator.reserve_frontier(2)?;
                coordinator.publish_durable_frontier(frontier)?;
                driver.complete();
                drop(driver);
                second_rx.recv_timeout(Duration::from_secs(2))??;
                second.disarm_after_durable();
                Ok(())
            })();
            if result.is_err() {
                coordinator.poison();
            }
            first_wait.join().expect("first waiter did not panic")?;
            second_wait.join().expect("second waiter did not panic")?;
            result
        })
    }

    #[test]
    fn durable_follower_returns_while_driver_still_owns_a_later_ticket() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let second = batch(20);
        let mut first_encoded = admit(&first, &coordinator)?.encode()?;
        let mut second_encoded = admit(&second, &coordinator)?.encode()?;
        mark_producer_ready(&mut first_encoded, &coordinator, true)?;
        mark_producer_ready(&mut second_encoded, &coordinator, false)?;
        let mut driver = coordinator
            .acquire_durability_driver(2)?
            .context("missing driver")?;

        let waiting = coordinator.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let follower = std::thread::spawn(move || {
            let result = waiting
                .acquire_durability_driver(1)
                .map(|driver| driver.is_none());
            let _ = tx.send(result);
        });
        wait_for_durable_follower(&coordinator)?;
        let frontier = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(frontier)?;
        first_encoded.disarm_after_durable();
        assert!(rx.recv_timeout(Duration::from_secs(1))??);
        assert!(
            coordinator
                .inner
                .state
                .lock()
                .protocol
                .durability_driver_active
        );
        assert_eq!(coordinator.durable_ticket_end(), 1);
        follower.join().expect("durable follower panicked");

        coordinator.mark_data_complete(1)?;
        let frontier = coordinator.reserve_frontier(2)?;
        coordinator.publish_durable_frontier(frontier)?;
        second_encoded.disarm_after_durable();
        driver.complete();
        drop(driver);
        assert!(!coordinator.is_poisoned());

        Ok(())
    }

    #[test]
    fn driver_handoff_releases_a_follower_whose_ticket_is_not_yet_durable() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let second = batch(20);
        let mut first_encoded = admit(&first, &coordinator)?.encode()?;
        let mut second_encoded = admit(&second, &coordinator)?.encode()?;
        mark_producer_ready(&mut first_encoded, &coordinator, true)?;
        mark_producer_ready(&mut second_encoded, &coordinator, false)?;
        let mut first_driver = coordinator
            .acquire_durability_driver(1)?
            .context("missing first driver")?;

        let waiting = coordinator.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let follower = std::thread::spawn(move || {
            let _ = tx.send(waiting.acquire_durability_driver(2));
        });
        wait_for_durable_follower(&coordinator)?;
        let frontier = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(frontier)?;
        first_encoded.disarm_after_durable();
        assert!(matches!(
            rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        first_driver.complete();
        drop(first_driver);
        let mut second_driver = rx
            .recv_timeout(Duration::from_secs(1))??
            .context("missing successor driver")?;
        follower.join().expect("driver-handoff follower panicked");

        coordinator.mark_data_complete(1)?;
        let frontier = coordinator.reserve_frontier(2)?;
        coordinator.publish_durable_frontier(frontier)?;
        second_encoded.disarm_after_durable();
        second_driver.complete();
        drop(second_driver);
        assert_eq!(coordinator.durable_ticket_end(), 2);
        assert!(!coordinator.is_poisoned());

        Ok(())
    }

    #[test]
    fn unfinished_driver_poisons_before_waking_a_successor() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let _unfinished = admit(&first, &coordinator)?;
        let driver = coordinator
            .acquire_durability_driver(1)?
            .context("missing driver")?;
        let waiting = coordinator.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let follower = std::thread::spawn(move || {
            let result = waiting
                .acquire_durability_driver(1)
                .map(|driver| driver.is_some())
                .map_err(|error| error.to_string());
            let _ = tx.send(result);
        });
        wait_for_durable_follower(&coordinator)?;
        drop(driver);
        let result = rx.recv_timeout(Duration::from_secs(1))?;
        assert!(
            result
                .expect_err("follower took over a failed runtime")
                .contains("poisoned")
        );
        follower.join().expect("poisoned follower panicked");
        assert!(coordinator.is_poisoned());
        assert_eq!(coordinator.durable_ticket_end(), 0);

        Ok(())
    }

    #[test]
    fn closing_before_driver_election_still_allows_admitted_ready_work_to_drain() -> Result<()> {
        let coordinator = coordinator(8)?;
        let first = batch(10);
        let mut encoded = admit(&first, &coordinator)?.encode()?;
        mark_producer_ready(&mut encoded, &coordinator, true)?;
        coordinator.close();
        let mut driver = coordinator
            .acquire_durability_driver(1)?
            .context("missing close driver")?;
        let frontier = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(frontier)?;
        encoded.disarm_after_durable();
        driver.complete();
        drop(driver);
        assert_eq!(coordinator.durable_ticket_end(), 1);
        assert!(!coordinator.is_poisoned());
        assert!(coordinator.acquire_durability_driver(1)?.is_none());

        Ok(())
    }

    #[test]
    fn published_cursor_excludes_unfinished_data_and_reserved_frontiers() -> Result<()> {
        let coordinator = coordinator(8)?;
        assert_eq!(coordinator.published_cursor(), (0, DATA_START, 0));
        let first = batch(10);
        let second = batch(20);
        let mut first_encoded = admit(&first, &coordinator)?.encode()?;
        let mut second_encoded = admit(&second, &coordinator)?.encode()?;
        mark_producer_ready(&mut first_encoded, &coordinator, true)?;
        mark_producer_ready(&mut second_encoded, &coordinator, false)?;
        assert_eq!(coordinator.published_cursor(), (0, DATA_START, 2));
        let frontier = coordinator.reserve_frontier(1)?;
        assert_eq!(coordinator.published_cursor(), (0, DATA_START, 2));
        coordinator.publish_durable_frontier(frontier)?;
        first_encoded.disarm_after_durable();
        assert_eq!(
            coordinator.published_cursor(),
            (1, frontier.frame_offset + FRAME_LEN_U64, 2)
        );

        coordinator.mark_data_complete(1)?;
        let frontier = coordinator.reserve_frontier(2)?;
        coordinator.publish_durable_frontier(frontier)?;
        second_encoded.disarm_after_durable();
        assert_eq!(
            coordinator.published_cursor(),
            (2, frontier.frame_offset + FRAME_LEN_U64, 2)
        );

        Ok(())
    }

    #[test]
    fn driver_handoff_via_notify_one_wakes_uncovered_follower_and_completes_all() -> Result<()> {
        let coordinator = coordinator(8)?;
        let mut first_encoded = admit(&batch(10), &coordinator)?.encode()?;
        let mut second_encoded = admit(&batch(20), &coordinator)?.encode()?;
        let mut third_encoded = admit(&batch(30), &coordinator)?.encode()?;
        mark_producer_ready(&mut first_encoded, &coordinator, true)?;
        mark_producer_ready(&mut second_encoded, &coordinator, true)?;
        mark_producer_ready(&mut third_encoded, &coordinator, true)?;

        let mut driver1 = coordinator
            .acquire_durability_driver(1)?
            .context("missing first driver")?;

        let (tx2, rx2) = std::sync::mpsc::channel();
        let coord2 = coordinator.clone();
        let f2 = std::thread::spawn(move || {
            let res = (|| -> Result<()> {
                if let Some(mut d) = coord2.acquire_durability_driver(2)? {
                    if coord2.durable_ticket_end() < 3 {
                        let f = coord2.reserve_frontier(3)?;
                        coord2.publish_durable_frontier(f)?;
                    }
                    d.complete();
                }
                Ok(())
            })();
            let _ = tx2.send(res);
        });

        let (tx3, rx3) = std::sync::mpsc::channel();
        let coord3 = coordinator.clone();
        let f3 = std::thread::spawn(move || {
            let res = (|| -> Result<()> {
                if let Some(mut d) = coord3.acquire_durability_driver(3)? {
                    if coord3.durable_ticket_end() < 3 {
                        let f = coord3.reserve_frontier(3)?;
                        coord3.publish_durable_frontier(f)?;
                    }
                    d.complete();
                }
                Ok(())
            })();
            let _ = tx3.send(res);
        });

        // Wait until both followers are parked on durable_published.
        let deadline = Instant::now() + Duration::from_secs(2);
        while coordinator
            .inner
            .state
            .lock()
            .protocol
            .durability_driver_waiters
            < 2
        {
            assert!(Instant::now() < deadline, "followers did not park in time");
            std::thread::yield_now();
        }

        // Publish only ticket 1 (no waiting ticket is covered), then drop driver1 (notify_one).
        let frontier1 = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(frontier1)?;
        first_encoded.disarm_after_durable();
        driver1.complete();
        drop(driver1);

        rx2.recv_timeout(Duration::from_secs(2))??;
        rx3.recv_timeout(Duration::from_secs(2))??;
        f2.join().expect("follower 2 panicked");
        f3.join().expect("follower 3 panicked");

        second_encoded.disarm_after_durable();
        third_encoded.disarm_after_durable();
        assert_eq!(coordinator.durable_ticket_end(), 3);
        assert_eq!(
            coordinator
                .inner
                .state
                .lock()
                .protocol
                .durability_driver_waiters,
            0
        );
        assert_eq!(
            coordinator
                .inner
                .state
                .lock()
                .protocol
                .follower_waiters
                .len(),
            0
        );

        Ok(())
    }

    #[test]
    fn follower_reuses_waiter_across_poisoned_coordinators() -> Result<()> {
        let first = coordinator(8)?;
        let second = coordinator(8)?;
        let _first_entry = admit(&batch(10), &first)?.encode()?;
        let _second_entry = admit(&batch(10), &second)?.encode()?;
        let first_driver = first
            .acquire_durability_driver(1)?
            .context("missing driver")?;
        let second_driver = second
            .acquire_durability_driver(1)?
            .context("missing driver")?;

        let first_follower = first.clone();
        let second_follower = second.clone();
        let follower = std::thread::spawn(move || {
            assert!(first_follower.acquire_durability_driver(1).is_err());
            let first_address = CACHED_FOLLOWER_CONDVAR.with(|slot| {
                let cached = slot.take().expect("waiter returned after poison");
                let address = Arc::as_ptr(&cached);
                slot.set(Some(cached));
                address
            });
            assert!(second_follower.acquire_durability_driver(1).is_err());
            let cached = CACHED_FOLLOWER_CONDVAR.with(std::cell::Cell::take);
            assert_eq!(
                first_address,
                Arc::as_ptr(&cached.expect("waiter returned again"))
            );
        });

        wait_for_waiter_count(&first, 1);
        drop(first_driver);
        wait_for_waiter_count(&second, 1);
        drop(second_driver);
        follower.join().expect("follower panicked");
        assert!(
            first
                .inner
                .state
                .lock()
                .protocol
                .follower_waiters
                .is_empty()
        );
        assert!(
            second
                .inner
                .state
                .lock()
                .protocol
                .follower_waiters
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn follower_waiter_lease_reuses_only_unregistered_condvars() {
        let first = FollowerWaiterLease::acquire(|| {});
        let registered = Arc::clone(first.condvar());
        drop(first);

        let second = FollowerWaiterLease::acquire(|| {});
        assert!(!Arc::ptr_eq(&registered, second.condvar()));
        let second_address = Arc::as_ptr(second.condvar());

        let overlapping = FollowerWaiterLease::acquire(|| {});
        assert_ne!(second_address, Arc::as_ptr(overlapping.condvar()));
        drop(overlapping);
        drop(second);

        let reused = FollowerWaiterLease::acquire(|| {});
        assert_eq!(second_address, Arc::as_ptr(reused.condvar()));
    }

    #[cfg(feature = "bench")]
    #[test]
    fn bench_wake_metadata_is_kept_per_registration() -> Result<()> {
        let coordinator = coordinator(4)?;
        let first_condvar = Arc::new(Condvar::new());
        let second_condvar = Arc::new(Condvar::new());
        let first_key = (1, Arc::as_ptr(&first_condvar) as usize);
        let second_key = (2, Arc::as_ptr(&second_condvar) as usize);
        let mut state = coordinator.inner.state.lock();
        state.protocol.follower_waiters.push((
            first_key,
            DurabilityFollowerWaiter {
                condvar: first_condvar,
                notification: None,
            },
        ));
        state.protocol.follower_waiters.push((
            second_key,
            DurabilityFollowerWaiter {
                condvar: second_condvar,
                notification: None,
            },
        ));

        let publish_batch = DurabilityFollowerNotificationBatch { generation: 1 };
        note_durability_follower_notification(
            state
                .protocol
                .follower_waiters
                .iter_mut()
                .find(|(key, _)| *key == first_key)
                .map(|(_, waiter)| waiter)
                .expect("first waiter exists"),
            Some(publish_batch),
        );
        note_durability_follower_notification(
            state
                .protocol
                .follower_waiters
                .iter_mut()
                .find(|(key, _)| *key == second_key)
                .map(|(_, waiter)| waiter)
                .expect("second waiter exists"),
            Some(publish_batch),
        );
        finish_durability_notification_batch(&mut state, Some(publish_batch), 2);
        let first_wake = state
            .protocol
            .follower_waiters
            .iter()
            .find(|(key, _)| *key == first_key)
            .map(|(_, waiter)| waiter)
            .and_then(|waiter| waiter.notification)
            .expect("first waiter has publish metadata");

        let handoff_batch = DurabilityFollowerNotificationBatch { generation: 2 };
        note_durability_follower_notification(
            state
                .protocol
                .follower_waiters
                .iter_mut()
                .find(|(key, _)| *key == second_key)
                .map(|(_, waiter)| waiter)
                .expect("second waiter exists"),
            Some(handoff_batch),
        );
        finish_durability_notification_batch(&mut state, Some(handoff_batch), 1);

        assert_eq!(
            state
                .protocol
                .follower_waiters
                .iter()
                .find(|(key, _)| *key == first_key)
                .map(|(_, waiter)| waiter)
                .and_then(|waiter| waiter.notification),
            Some(first_wake),
        );
        let second_wake = state
            .protocol
            .follower_waiters
            .iter()
            .find(|(key, _)| *key == second_key)
            .map(|(_, waiter)| waiter)
            .and_then(|waiter| waiter.notification)
            .expect("second waiter has handoff metadata");
        assert_eq!(first_wake.notified_waiters, 2);
        assert_eq!(second_wake.generation, 2);
        assert_eq!(second_wake.notified_waiters, 1);

        Ok(())
    }

    fn wakeup_counts(coordinator: &WalV8ParallelCoordinator) -> (u64, u64, u64, u64) {
        let state = coordinator.inner.state.lock();
        (
            state.protocol.publish_notify_all_count,
            state.protocol.publish_notify_skipped_count,
            state.protocol.driver_drop_notify_all_count,
            state.protocol.driver_drop_notify_one_count,
        )
    }

    fn wait_for_waiter_count(coordinator: &WalV8ParallelCoordinator, expected: u64) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while coordinator
            .inner
            .state
            .lock()
            .protocol
            .durability_driver_waiters
            < expected
        {
            assert!(Instant::now() < deadline, "followers did not park in time");
            std::thread::yield_now();
        }
    }

    #[test]
    fn publication_wakes_every_follower_at_the_same_ticket() -> Result<()> {
        let coordinator = coordinator(8)?;
        let mut encoded = admit(&batch(10), &coordinator)?.encode()?;
        mark_producer_ready(&mut encoded, &coordinator, true)?;
        let mut driver = coordinator
            .acquire_durability_driver(1)?
            .context("missing driver")?;

        let (send, receive) = std::sync::mpsc::channel();
        let followers: Vec<_> = (0..3)
            .map(|_| {
                let (coordinator, send) = (coordinator.clone(), send.clone());
                std::thread::spawn(move || {
                    let result = coordinator
                        .acquire_durability_driver(1)
                        .map(|driver| driver.is_none());
                    let _ = send.send(result);
                })
            })
            .collect();
        wait_for_waiter_count(&coordinator, 3);
        let frontier = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(frontier)?;
        encoded.disarm_after_durable();

        for _ in 0..3 {
            assert!(receive.recv_timeout(Duration::from_secs(2))??);
        }
        for follower in followers {
            follower.join().expect("follower panicked");
        }
        assert!(
            coordinator
                .inner
                .state
                .lock()
                .protocol
                .follower_waiters
                .is_empty()
        );
        driver.complete();
        Ok(())
    }

    #[test]
    fn spilled_follower_registry_preserves_order_through_publication_and_handoff() -> Result<()> {
        let coordinator = coordinator(8)?;
        let mut first = admit(&batch(10), &coordinator)?.encode()?;
        mark_producer_ready(&mut first, &coordinator, true)?;
        let mut driver = coordinator
            .acquire_durability_driver(1)?
            .context("missing driver")?;
        let frontier = coordinator.reserve_frontier(1)?;
        let mut second = admit(&batch(20), &coordinator)?.encode()?;
        mark_producer_ready(&mut second, &coordinator, true)?;

        let (send, receive) = std::sync::mpsc::channel();
        let mut followers = Vec::new();
        // Register later tickets first, then earlier tickets, to exercise
        // ordered insertion and spill beyond the inline capacity.
        for ticket_end in [2, 1] {
            for _ in 0..16 {
                let (coordinator, send) = (coordinator.clone(), send.clone());
                followers.push(std::thread::spawn(move || {
                    let result = (|| -> Result<bool> {
                        if let Some(mut driver) =
                            coordinator.acquire_durability_driver(ticket_end)?
                        {
                            let frontier = coordinator.reserve_frontier(ticket_end)?;
                            coordinator.publish_durable_frontier(frontier)?;
                            driver.complete();
                            Ok(true)
                        } else {
                            Ok(false)
                        }
                    })();
                    let _ = send.send((ticket_end, result));
                }));
            }
            wait_for_waiter_count(&coordinator, if ticket_end == 2 { 16 } else { 32 });
        }
        {
            let state = coordinator.inner.state.lock();
            assert!(state.protocol.follower_waiters.spilled());
            assert_eq!(state.protocol.follower_waiters.len(), 32);
            assert!(
                state
                    .protocol
                    .follower_waiters
                    .windows(2)
                    .all(|pair| pair[0].0 < pair[1].0)
            );
        }

        coordinator.publish_durable_frontier(frontier)?;
        first.disarm_after_durable();
        for _ in 0..16 {
            let (ticket_end, result) = receive.recv_timeout(Duration::from_secs(2))?;
            assert_eq!(ticket_end, 1);
            assert!(!result?);
        }
        {
            let state = coordinator.inner.state.lock();
            assert_eq!(state.protocol.follower_waiters.len(), 16);
            assert!(
                state
                    .protocol
                    .follower_waiters
                    .iter()
                    .all(|((end, _), _)| *end == 2)
            );
            assert!(
                state
                    .protocol
                    .follower_waiters
                    .windows(2)
                    .all(|pair| pair[0].0 < pair[1].0)
            );
        }

        driver.complete();
        drop(driver);
        let mut elected = 0;
        for _ in 0..16 {
            let (ticket_end, result) = receive.recv_timeout(Duration::from_secs(2))?;
            assert_eq!(ticket_end, 2);
            elected += usize::from(result?);
        }
        for follower in followers {
            follower.join().expect("follower panicked");
        }
        second.disarm_after_durable();
        assert_eq!(elected, 1);
        assert_eq!(coordinator.durable_ticket_end(), 2);
        assert_eq!(
            coordinator
                .inner
                .state
                .lock()
                .protocol
                .durability_driver_waiters,
            0
        );
        assert!(
            coordinator
                .inner
                .state
                .lock()
                .protocol
                .follower_waiters
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn publish_skips_wakeup_when_no_follower_is_covered() -> Result<()> {
        let coordinator = coordinator(8)?;
        let mut first_encoded = admit(&batch(10), &coordinator)?.encode()?;
        let mut second_encoded = admit(&batch(20), &coordinator)?.encode()?;
        mark_producer_ready(&mut first_encoded, &coordinator, true)?;
        mark_producer_ready(&mut second_encoded, &coordinator, true)?;

        let mut driver1 = coordinator
            .acquire_durability_driver(1)?
            .context("missing first driver")?;

        let (tx, rx) = std::sync::mpsc::channel();
        let coord_f = coordinator.clone();
        let follower = std::thread::spawn(move || {
            let res = (|| -> Result<()> {
                if let Some(mut d) = coord_f.acquire_durability_driver(2)? {
                    if coord_f.durable_ticket_end() < 2 {
                        let f = coord_f.reserve_frontier(2)?;
                        coord_f.publish_durable_frontier(f)?;
                    }
                    d.complete();
                }
                Ok(())
            })();
            let _ = tx.send(res);
        });
        wait_for_waiter_count(&coordinator, 1);

        let f1 = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(f1)?;
        first_encoded.disarm_after_durable();

        // Publish covered only ticket 1 while follower waits for 2: no wakeup should fire.
        assert_eq!(wakeup_counts(&coordinator), (0, 1, 0, 0));
        assert_eq!(
            coordinator
                .inner
                .state
                .lock()
                .protocol
                .durability_driver_waiters,
            1
        );

        driver1.complete();
        drop(driver1);

        rx.recv_timeout(Duration::from_secs(2))??;
        follower.join().expect("follower panicked");
        second_encoded.disarm_after_durable();
        assert_eq!(wakeup_counts(&coordinator), (0, 1, 0, 1));
        assert_eq!(coordinator.durable_ticket_end(), 2);

        Ok(())
    }

    #[test]
    fn partial_publish_wakes_covered_follower_and_reregisters_uncovered_min_bound() -> Result<()> {
        let coordinator = coordinator(8)?;
        let mut e1 = admit(&batch(10), &coordinator)?.encode()?;
        mark_producer_ready(&mut e1, &coordinator, true)?;

        let mut driver1 = coordinator
            .acquire_durability_driver(1)?
            .context("missing first driver")?;
        // Reserve f1 before admitting e2/e3 so f1's preceding_ticket_end is 1,
        // allowing a later partial frontier for ticket 2 before ticket 3.
        let f1 = coordinator.reserve_frontier(1)?;

        let mut e2 = admit(&batch(20), &coordinator)?.encode()?;
        let mut e3 = admit(&batch(30), &coordinator)?.encode()?;
        mark_producer_ready(&mut e2, &coordinator, true)?;
        mark_producer_ready(&mut e3, &coordinator, true)?;

        // Follower A waits for ticket 1 (covered by round 1).
        let (tx_a, rx_a) = std::sync::mpsc::channel();
        let coord_a = coordinator.clone();
        let fa = std::thread::spawn(move || {
            let res = coord_a.acquire_durability_driver(1).map(|d| d.is_none());
            let _ = tx_a.send(res);
        });

        // Follower B waits for ticket 3 (uncovered by round 1 and round 2).
        let (tx_b, rx_b) = std::sync::mpsc::channel();
        let coord_b = coordinator.clone();
        let fb = std::thread::spawn(move || {
            let res = (|| -> Result<()> {
                if let Some(mut d) = coord_b.acquire_durability_driver(3)? {
                    if coord_b.durable_ticket_end() < 3 {
                        let f = coord_b.reserve_frontier(3)?;
                        coord_b.publish_durable_frontier(f)?;
                    }
                    d.complete();
                }
                Ok(())
            })();
            let _ = tx_b.send(res);
        });

        wait_for_waiter_count(&coordinator, 2);

        // Publishing ticket 1 wakes A while B remains registered at ticket 3.
        coordinator.publish_durable_frontier(f1)?;
        e1.disarm_after_durable();
        assert!(
            rx_a.recv_timeout(Duration::from_secs(2))??,
            "covered follower A must return while driver1 is still active"
        );
        fa.join().expect("follower A panicked");

        assert_eq!(
            coordinator
                .inner
                .state
                .lock()
                .protocol
                .follower_waiters
                .iter()
                .map(|((end, _), _)| *end)
                .min(),
            Some(3),
        );

        assert_eq!(
            coordinator
                .inner
                .state
                .lock()
                .protocol
                .follower_wait_returns_for_test,
            1
        );

        // Round 2: publish ticket 2 -> the remaining follower waits for ticket 3, so publish skips
        // wakeup.
        let f2 = coordinator.reserve_frontier(2)?;
        coordinator.publish_durable_frontier(f2)?;
        e2.disarm_after_durable();
        assert_eq!(wakeup_counts(&coordinator), (1, 1, 0, 0));

        // Drop driver1 -> notify_one wakes B to finish ticket 3.
        driver1.complete();
        drop(driver1);
        rx_b.recv_timeout(Duration::from_secs(2))??;
        fb.join().expect("follower B panicked");
        e3.disarm_after_durable();
        assert_eq!(wakeup_counts(&coordinator), (1, 1, 0, 1));
        assert_eq!(coordinator.durable_ticket_end(), 3);

        Ok(())
    }

    #[test]
    fn new_caller_preempting_driver_after_notify_one_does_not_strand_follower() -> Result<()> {
        let coordinator = coordinator(8)?;
        let mut e1 = admit(&batch(10), &coordinator)?.encode()?;
        let mut e2 = admit(&batch(20), &coordinator)?.encode()?;
        mark_producer_ready(&mut e1, &coordinator, true)?;
        mark_producer_ready(&mut e2, &coordinator, true)?;

        let mut driver1 = coordinator
            .acquire_durability_driver(1)?
            .context("missing first driver")?;

        let (tx, rx) = std::sync::mpsc::channel();
        let coord_f = coordinator.clone();
        let follower = std::thread::spawn(move || {
            let res = (|| -> Result<()> {
                if let Some(mut d) = coord_f.acquire_durability_driver(2)? {
                    if coord_f.durable_ticket_end() < 2 {
                        let f = coord_f.reserve_frontier(2)?;
                        coord_f.publish_durable_frontier(f)?;
                    }
                    d.complete();
                }
                Ok(())
            })();
            let _ = tx.send(res);
        });
        wait_for_waiter_count(&coordinator, 1);

        let f1 = coordinator.reserve_frontier(1)?;
        coordinator.publish_durable_frontier(f1)?;
        e1.disarm_after_durable();

        // Install a real driver-drop hook that attempts to preempt driver ownership
        // immediately after driver1's Drop releases the coordinator lock and notifies one.
        let coord_preempt = coordinator.clone();
        let preempt_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let preempt_ran_hook = Arc::clone(&preempt_ran);
        *coordinator.inner.driver_drop_hook_for_test.lock() = Some(Arc::new(move || {
            preempt_ran_hook.store(true, Ordering::Release);
            if let Some(mut preempt_driver) = coord_preempt
                .acquire_durability_driver(2)
                .expect("preempting caller must not fail")
            {
                if coord_preempt.durable_ticket_end() < 2 {
                    let f2 = coord_preempt
                        .reserve_frontier(2)
                        .expect("reserve preempt frontier");
                    coord_preempt
                        .publish_durable_frontier(f2)
                        .expect("publish preempt frontier");
                }
                preempt_driver.complete();
                drop(preempt_driver);
            }
        }));

        driver1.complete();
        drop(driver1);
        assert!(preempt_ran.load(Ordering::Acquire));

        rx.recv_timeout(Duration::from_secs(2))??;
        follower.join().expect("follower panicked");
        e2.disarm_after_durable();
        assert_eq!(coordinator.durable_ticket_end(), 2);
        assert_eq!(
            coordinator
                .inner
                .state
                .lock()
                .protocol
                .durability_driver_waiters,
            0
        );

        Ok(())
    }

    #[test]
    fn multiple_parked_followers_all_exit_when_coordinator_is_poisoned() -> Result<()> {
        let coordinator = coordinator(8)?;
        let _e1 = admit(&batch(10), &coordinator)?.encode()?;
        let driver = coordinator
            .acquire_durability_driver(1)?
            .context("missing driver")?;

        let mut receivers = Vec::new();
        let mut handles = Vec::new();
        for _ in 0..3 {
            let (tx, rx) = std::sync::mpsc::channel();
            let coord = coordinator.clone();
            handles.push(std::thread::spawn(move || {
                let err = coord
                    .acquire_durability_driver(1)
                    .map(|d| d.is_some())
                    .expect_err("poisoned coordinator must reject all parked followers");
                let _ = tx.send(err.to_string());
            }));
            receivers.push(rx);
        }
        wait_for_waiter_count(&coordinator, 3);

        drop(driver);
        for rx in receivers {
            let msg = rx.recv_timeout(Duration::from_secs(2))?;
            assert!(msg.contains("poisoned"), "unexpected error: {msg}");
        }
        for handle in handles {
            handle.join().expect("follower panicked");
        }
        assert_eq!(wakeup_counts(&coordinator), (0, 0, 0, 0));
        assert!(coordinator.is_poisoned());

        Ok(())
    }

    #[test]
    fn zero_byte_preparation_and_lifecycle_flags_reject_closed_and_poisoned() -> Result<()> {
        // 1. Zero-byte preparation leaves accounting unchanged and Drop is a no-op.
        let coord = coordinator(8)?;
        let zero_res = coord.reserve_preparation(0)?;
        assert_eq!(
            coord
                .inner
                .state
                .lock()
                .resources
                .reserved_preparation_bytes,
            0
        );
        assert!(!coord.is_closed());
        assert!(!coord.is_poisoned());
        drop(zero_res);
        assert_eq!(
            coord
                .inner
                .state
                .lock()
                .resources
                .reserved_preparation_bytes,
            0
        );

        // 2. Poison between zero-byte preflight and admission rejects admission without ticket.
        let coord_poison = coordinator(8)?;
        let _prep = coord_poison.reserve_preparation(0)?;
        coord_poison.poison();
        assert!(coord_poison.is_poisoned());
        assert!(!coord_poison.is_closed());
        let err = coord_poison
            .reserve_preparation(0)
            .err()
            .expect("poisoned coordinator must reject zero-byte preparation");
        assert!(err.to_string().contains("poisoned"));
        let admit_err = admit(&batch(10), &coord_poison)
            .err()
            .expect("poisoned coordinator must reject admission");
        assert!(admit_err.to_string().contains("poisoned"));
        assert_eq!(coord_poison.admitted_ticket_end(), 0);

        // 3. Close rejects zero-byte preparation, and subsequent poison preserves both bits.
        let coord_close = coordinator(8)?;
        coord_close.close();
        assert!(coord_close.is_closed());
        assert!(!coord_close.is_poisoned());
        let close_err = coord_close
            .reserve_preparation(0)
            .err()
            .expect("closed coordinator must reject zero-byte preparation");
        assert!(close_err.to_string().contains("closed"));
        coord_close.poison();
        assert!(coord_close.is_closed());
        assert!(coord_close.is_poisoned());

        Ok(())
    }

    #[test]
    fn concurrent_admitted_ticket_end_never_regresses_or_misses_tickets() -> Result<()> {
        let coord = coordinator(8)?;
        let published = AtomicU64::new(0);
        let sequencer = Mutex::new(1u64);

        std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for _ in 0..3 {
                handles.push(scope.spawn(|| {
                    let mut seen = Vec::with_capacity(2);
                    for _ in 0..2 {
                        let mut next_ts = sequencer.lock();
                        let ts = *next_ts;
                        *next_ts += 1;
                        let batch_item = batch(ts);
                        let encoded = admit(&batch_item, &coord)
                            .expect("admit")
                            .encode()
                            .expect("encode");
                        drop(next_ts);
                        let ticket = encoded.assignment().segment_ticket;
                        let cursor = coord.admitted_ticket_end();
                        assert!(cursor > ticket);
                        let prev = published.fetch_max(cursor, Ordering::AcqRel);
                        assert!(published.load(Ordering::Acquire) >= prev);
                        seen.push((ticket, encoded));
                    }
                    seen
                }));
            }
            let mut all_tickets = Vec::new();
            let mut all_encoded = Vec::new();
            for handle in handles {
                for (ticket, encoded) in handle.join().expect("worker panicked") {
                    all_tickets.push(ticket);
                    all_encoded.push(encoded);
                }
            }
            set_durable_ticket_end_for_test(&coord, 6);
            for mut encoded in all_encoded {
                encoded.disarm_after_durable();
            }
            all_tickets.sort_unstable();
            assert_eq!(all_tickets, (0..6).collect::<Vec<u64>>());
        });

        assert_eq!(coord.admitted_ticket_end(), 6);
        assert_eq!(published.load(Ordering::Acquire), 6);

        Ok(())
    }

    fn cursor_ring_coordinator(max_inflight_tickets: usize) -> Result<WalV8ParallelCoordinator> {
        coordinator_with_progress_mode(max_inflight_tickets, 0, WalV8ProgressMode::Cursor)
    }

    #[test]
    fn publish_digest_and_frames_ready_sets_both_without_progress_token_in_cursor_mode()
    -> Result<()> {
        let coord = cursor_ring_coordinator(4)?;
        let token_rx = coord
            .take_progress_token_receiver()?
            .expect("progress ring must provide a token receiver");
        let batch_item = batch(1);
        let mut encoded = admit(&batch_item, &coord)?.encode()?;
        let digest = encoded.digest_ready()?;

        assert!(
            coord
                .publish_digest_and_frames_ready_before_data(digest, false)?
                .is_none()
        );
        assert!(
            token_rx.try_recv().is_err(),
            "Cursor merged publish must not emit a progress token before DATA completion"
        );
        let ring = coord
            .inner
            .progress_ring
            .as_ref()
            .expect("progress ring enabled");
        let payload = ring.read(digest.segment_incarnation, digest.segment_ticket)?;
        assert_eq!(payload.digest_ready, Some(digest));
        assert!(payload.frames_ready);

        // Idempotent repeat succeeds without error.
        assert!(
            coord
                .publish_digest_and_frames_ready_before_data(digest, false)?
                .is_none()
        );

        set_durable_ticket_end_for_test(&coord, 1);
        encoded.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn publish_digest_and_frames_ready_rejects_stale_foreign_conflicting_and_poison_atomically()
    -> Result<()> {
        // 1. Stale / unknown ticket.
        let coord_stale = cursor_ring_coordinator(4)?;
        let batch_item = batch(1);
        let mut encoded_stale = admit(&batch_item, &coord_stale)?.encode()?;
        let mut stale_digest = encoded_stale.digest_ready()?;
        stale_digest.segment_ticket = 99;
        assert!(
            coord_stale
                .publish_digest_and_frames_ready_before_data(stale_digest, false)
                .is_err()
        );
        assert!(coord_stale.is_poisoned());
        encoded_stale.disarm_after_durable();

        // 2. Foreign incarnation leaves cell untouched.
        let coord_foreign = cursor_ring_coordinator(4)?;
        let mut encoded_foreign = admit(&batch_item, &coord_foreign)?.encode()?;
        let valid_digest = encoded_foreign.digest_ready()?;
        let mut foreign_digest = valid_digest;
        foreign_digest.segment_incarnation = [0x99; 16];
        assert!(
            coord_foreign
                .publish_digest_and_frames_ready_before_data(foreign_digest, false)
                .is_err()
        );
        assert!(coord_foreign.is_poisoned());
        let ring_foreign = coord_foreign
            .inner
            .progress_ring
            .as_ref()
            .expect("progress ring");
        let payload_foreign = ring_foreign.read(
            valid_digest.segment_incarnation,
            valid_digest.segment_ticket,
        )?;
        assert_eq!(payload_foreign.digest_ready, None);
        assert!(!payload_foreign.frames_ready);
        encoded_foreign.disarm_after_durable();

        // 3. Conflicting digest must not flip frames_ready.
        let coord_conflict = cursor_ring_coordinator(4)?;
        let mut encoded_conflict = admit(&batch_item, &coord_conflict)?.encode()?;
        let digest_a = encoded_conflict.digest_ready()?;
        coord_conflict.mark_digest_ready(digest_a)?;
        let mut digest_b = digest_a;
        digest_b.batch_digest[0] ^= 0xff;
        assert!(
            coord_conflict
                .publish_digest_and_frames_ready_before_data(digest_b, false)
                .is_err()
        );
        assert!(coord_conflict.is_poisoned());
        let ring_conflict = coord_conflict
            .inner
            .progress_ring
            .as_ref()
            .expect("progress ring");
        let payload_conflict =
            ring_conflict.read(digest_a.segment_incarnation, digest_a.segment_ticket)?;
        assert_eq!(payload_conflict.digest_ready, Some(digest_a));
        assert!(!payload_conflict.frames_ready);
        encoded_conflict.disarm_after_durable();

        // 4. Poisoned coordinator rejects and leaves cell untouched.
        let coord_poison = cursor_ring_coordinator(4)?;
        let mut encoded_poison = admit(&batch_item, &coord_poison)?.encode()?;
        let poison_digest = encoded_poison.digest_ready()?;
        coord_poison.poison();
        assert!(
            coord_poison
                .publish_digest_and_frames_ready_before_data(poison_digest, false)
                .is_err()
        );
        let ring_poison = coord_poison
            .inner
            .progress_ring
            .as_ref()
            .expect("progress ring");
        let payload_poison = ring_poison.read(
            poison_digest.segment_incarnation,
            poison_digest.segment_ticket,
        )?;
        assert_eq!(payload_poison.digest_ready, None);
        assert!(!payload_poison.frames_ready);
        encoded_poison.disarm_after_durable();

        Ok(())
    }

    #[test]
    fn publish_digest_and_frames_ready_handles_out_of_order_data_completion() -> Result<()> {
        let first_batch = batch(20);
        let second_batch = batch(30);
        let third_batch = batch(40);

        // Compute the expected prefix digest using the independent publish path.
        let baseline_coord = coordinator_with_progress_mode(2, 1, WalV8ProgressMode::Cursor)?;
        let mut base_first = admit(&first_batch, &baseline_coord)?.encode()?;
        let mut base_second = admit(&second_batch, &baseline_coord)?.encode()?;
        for encoded in [&mut base_first, &mut base_second] {
            baseline_coord.mark_digest_ready_before_data(encoded.digest_ready()?)?;
            baseline_coord.mark_frames_ready(encoded.assignment().segment_ticket)?;
        }
        let mut base_driver = baseline_coord
            .acquire_durability_driver(2)?
            .context("missing baseline driver")?;
        let make_event = |ticket| WalV8CompletedGroupEvent {
            group_id: ticket,
            tickets: ticket..ticket + 1,
            write_count: 1,
            write_bytes: FRAME_LEN_U64,
            #[cfg(feature = "bench")]
            completion_observed_at: Some(Instant::now()),
        };
        let base_filled = baseline_coord.advance_and_snapshot(
            &base_driver,
            &[make_event(1), make_event(2)],
            false,
        )?;
        assert_eq!(base_filled.ready_prefix.len(), 2);
        let baseline_frontier = baseline_coord.reserve_frontier(2)?;
        baseline_coord.publish_durable_frontier(baseline_frontier)?;
        base_first.disarm_after_durable();
        base_second.disarm_after_durable();
        base_driver.complete();
        drop(base_driver);

        // Exercise the merged publish path with out-of-order completion, Cursor
        // prefix advancement, partial retirement, and ring-cell wraparound reuse.
        let coord = coordinator_with_progress_mode(2, 1, WalV8ProgressMode::Cursor)?;
        let mut first = admit(&first_batch, &coord)?.encode()?;
        let mut second = admit(&second_batch, &coord)?.encode()?;
        let d1 = first.digest_ready()?;
        let d2 = second.digest_ready()?;
        assert_eq!(d1.segment_ticket, 1);
        assert_eq!(d2.segment_ticket, 2);

        // Publish ticket 2 before ticket 1 via merged publish.
        coord.publish_digest_and_frames_ready_before_data(d2, false)?;
        coord.publish_digest_and_frames_ready_before_data(d1, false)?;

        let mut driver = coord
            .acquire_durability_driver(2)?
            .context("missing driver")?;

        // Ticket 2 completes first: ready prefix must remain empty.
        let gap = coord.advance_and_snapshot(&driver, &[make_event(2)], false)?;
        assert!(gap.ready_prefix.is_empty());
        assert!(coord.reserve_frontier(3).is_err());

        // Ticket 1 completes: ready prefix advances across [1, 2].
        let filled = coord.advance_and_snapshot(&driver, &[make_event(2), make_event(1)], false)?;
        assert!(matches!(
            filled.ready_prefix,
            WalV8ReadyPrefix::Cursor { .. }
        ));
        assert_eq!(filled.ready_prefix.len(), 2);
        assert_eq!(
            filled
                .ready_prefix
                .tail()
                .context("missing ready tail")?
                .commit_ts,
            30
        );

        let first_frontier = coord.reserve_frontier(2)?;
        assert_eq!(
            first_frontier.prefix_digest,
            baseline_frontier.prefix_digest
        );
        assert_eq!(
            coord.prefix_digest_at(2),
            Some(first_frontier.prefix_digest)
        );
        coord.publish_durable_frontier(first_frontier)?;
        first.disarm_after_durable();
        driver.complete();
        drop(driver);

        // Ticket 3 reuses ticket 1's retired ring cell in capacity-2 ring.
        let mut third = admit(&third_batch, &coord)?.encode()?;
        let d3 = third.digest_ready()?;
        assert_eq!(d3.segment_ticket, 3);
        coord.publish_digest_and_frames_ready_before_data(d3, false)?;
        let mut successor = coord
            .acquire_durability_driver(4)?
            .context("missing successor")?;
        let wrapped = coord.advance_and_snapshot(&successor, &[make_event(3)], false)?;
        assert_eq!(wrapped.ready_prefix.len(), 2);
        let frontier = coord.reserve_frontier(4)?;
        assert_eq!(coord.prefix_digest_at(4), Some(frontier.prefix_digest));
        coord.publish_durable_frontier(frontier)?;
        second.disarm_after_durable();
        third.disarm_after_durable();
        successor.complete();
        assert_eq!(coord.durable_ticket_end(), 4);
        assert!(!coord.is_poisoned());

        Ok(())
    }

    fn make_validated_prefix_for_test(
        coord: &WalV8ParallelCoordinator,
        encoded: &super::super::prepare::EncodedWalV8Batch<WalV8ParallelAdmissionGuard>,
    ) -> Result<super::super::worker_durability::ValidatedReadyPrefix> {
        let digest = encoded.digest_ready()?;
        coord.publish_digest_and_frames_ready_before_data(digest, false)?;
        let assignment = encoded.assignment();
        let prefix_digest = super::super::digest::advance_prefix(
            &coord.durable_prefix_digest(),
            assignment.segment_ticket,
            digest.logical_batch_bytes,
            &digest.batch_digest,
        );
        let reserved_bytes = u64::try_from(encoded.frame_buffer_bytes())?;
        Ok(super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: assignment.segment_ticket,
            ticket_end: assignment.segment_ticket + 1,
            prefix_digest,
            tail_assignment: assignment,
            tail_frame_buffer_bytes: encoded.frame_buffer_bytes(),
            reserved_bytes,
            data_bytes: reserved_bytes,
            batch_ticket_count: 1,
        })
    }

    #[test]
    fn worker_local_frontier_reservation_succeeds_while_coordinator_state_locked() -> Result<()> {
        let coord = cursor_ring_coordinator(4)?;
        let batch_item = batch(1);
        let mut encoded = admit(&batch_item, &coord)?.encode()?;
        let prefix = make_validated_prefix_for_test(&coord, &encoded)?;

        let _state_guard = coord.inner.state.lock();
        let mut published = None;
        let reservation = coord
            .try_reserve_frontier_with_validated_prefix(prefix, |reserved| {
                published = Some(reserved);
                Ok(())
            })?
            .expect("FRONTIER reservation must not block on CoordinatorState mutex");
        assert_eq!(published, Some(reservation));
        assert_eq!(reservation.ticket_end, 1);
        assert_eq!(reservation.preceding_ticket_end, 1);
        assert_eq!(reservation.prefix_digest, prefix.prefix_digest);
        drop(_state_guard);

        coord.publish_durable_frontier_with_validated_prefix(reservation, prefix)?;
        encoded.disarm_after_durable();
        Ok(())
    }

    #[cfg(feature = "bench")]
    #[test]
    fn worker_local_frontier_reservation_retries_and_wakes_on_allocator_unlock() -> Result<()> {
        use std::sync::atomic::AtomicUsize;

        let coord = cursor_ring_coordinator(4)?;
        coord.set_event_driven_worker_retry(true);
        let wake_count = Arc::new(AtomicUsize::new(0));
        let wake_count_cb = Arc::clone(&wake_count);
        coord.set_worker_retry_wake_observer_for_test(Arc::new(move || {
            wake_count_cb.fetch_add(1, Ordering::AcqRel);
        }));

        let batch_item = batch(1);
        let mut encoded = admit(&batch_item, &coord)?.encode()?;
        let prefix = make_validated_prefix_for_test(&coord, &encoded)?;

        let alloc_guard = AllocatorStateGuard::new(&coord.inner, coord.inner.allocator.lock());
        assert!(
            coord
                .try_reserve_frontier_with_validated_prefix(prefix, |_| Ok(()))?
                .is_none()
        );
        assert_eq!(wake_count.load(Ordering::Acquire), 0);
        drop(alloc_guard);

        assert_eq!(wake_count.load(Ordering::Acquire), 1);
        assert!(coord.take_worker_retry_notified());

        let mut published = None;
        let reservation = coord
            .try_reserve_frontier_with_validated_prefix(prefix, |reserved| {
                published = Some(reserved);
                Ok(())
            })?
            .expect("reservation succeeds after allocator unlock");
        assert_eq!(published, Some(reservation));
        coord.publish_durable_frontier_with_validated_prefix(reservation, prefix)?;
        encoded.disarm_after_durable();
        Ok(())
    }

    #[cfg(feature = "bench")]
    #[test]
    fn with_allocation_tail_wakes_only_after_releasing_both_state_and_allocator_locks() -> Result<()>
    {
        use std::sync::atomic::{AtomicBool, AtomicUsize};

        let coord = cursor_ring_coordinator(4)?;
        coord.set_event_driven_worker_retry(true);
        let wake_count = Arc::new(AtomicUsize::new(0));
        let both_unlocked_on_wake = Arc::new(AtomicBool::new(true));
        let wake_count_cb = Arc::clone(&wake_count);
        let both_unlocked_cb = Arc::clone(&both_unlocked_on_wake);
        let inner_weak = Arc::downgrade(&coord.inner);
        let inner_drop_check = Arc::downgrade(&coord.inner);
        coord.set_worker_retry_wake_observer_for_test(Arc::new(move || {
            let inner = inner_weak.upgrade().expect("coordinator must be alive");
            let state_unlocked = inner.state.try_lock().is_some();
            let alloc_unlocked = inner.allocator.try_lock().is_some();
            if !state_unlocked || !alloc_unlocked {
                both_unlocked_cb.store(false, Ordering::Release);
            }
            wake_count_cb.fetch_add(1, Ordering::AcqRel);
        }));

        // 1. Normal Ok(()) return path.
        coord.with_allocation_tail(|_| {
            coord
                .inner
                .worker_retry_interest
                .store(true, Ordering::Release);
            Ok(())
        })?;
        assert_eq!(wake_count.load(Ordering::Acquire), 1);
        assert!(both_unlocked_on_wake.load(Ordering::Acquire));
        assert!(coord.take_worker_retry_notified());

        // 2. Early Err return path.
        let err = coord.with_allocation_tail(|_| -> Result<()> {
            coord
                .inner
                .worker_retry_interest
                .store(true, Ordering::Release);
            anyhow::bail!("early error inside with_allocation_tail");
        });
        assert!(err.is_err());
        assert_eq!(wake_count.load(Ordering::Acquire), 2);
        assert!(both_unlocked_on_wake.load(Ordering::Acquire));
        assert!(coord.take_worker_retry_notified());

        // 3. Panic unwind path.
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = coord.with_allocation_tail(|_| -> Result<()> {
                coord
                    .inner
                    .worker_retry_interest
                    .store(true, Ordering::Release);
                panic!("simulated unwind inside with_allocation_tail");
            });
        }));
        assert!(panicked.is_err());
        assert_eq!(wake_count.load(Ordering::Acquire), 3);
        assert!(both_unlocked_on_wake.load(Ordering::Acquire));
        assert!(coord.take_worker_retry_notified());

        drop(coord);
        assert!(
            inner_drop_check.upgrade().is_none(),
            "coordinator must drop cleanly without an Arc cycle"
        );
        Ok(())
    }

    #[test]
    fn worker_local_frontier_reservation_error_poisons_both_allocator_and_state() -> Result<()> {
        let coord = cursor_ring_coordinator(4)?;
        let batch_item = batch(1);
        let mut encoded = admit(&batch_item, &coord)?.encode()?;
        let prefix = make_validated_prefix_for_test(&coord, &encoded)?;

        let err = coord
            .try_reserve_frontier_with_validated_prefix(prefix, |_| {
                anyhow::bail!("injected publish failure")
            })
            .expect_err("publish failure must propagate");
        assert!(err.to_string().contains("publish v8 FRONTIER offset"));
        assert!(coord.is_poisoned());
        assert!(coord.inner.state.lock().protocol.poisoned);
        assert!(coord.inner.allocator.lock().poisoned);

        encoded.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn worker_local_frontier_reservation_during_dual_cursor_admission_window_preserves_physical_floor()
    -> Result<()> {
        let coord = cursor_ring_coordinator(4)?;
        let batch0 = batch(10);
        let mut encoded0 = admit(&batch0, &coord)?.encode()?;
        let prefix0 = make_validated_prefix_for_test(&coord, &encoded0)?;

        let (paused_tx, paused_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let resume_rx = Mutex::new(Some(resume_rx));
        *coord
            .inner
            .after_allocator_advance_before_ring_init_hook_for_test
            .lock() = Some(Arc::new(move |ticket| {
            if ticket == 1 {
                let _ = paused_tx.send(());
                if let Some(rx) = resume_rx.lock().take() {
                    let _ = rx.recv_timeout(Duration::from_secs(5));
                }
            }
        }));

        let coord_bg = coord.clone();
        let producer2 = std::thread::spawn(move || -> Result<_> {
            let batch1 = batch(20);
            admit(&batch1, &coord_bg)?.encode()
        });

        paused_rx
            .recv_timeout(Duration::from_secs(2))
            .context("producer 2 did not pause in dual-cursor window")?;

        // `CoordinatorState` is held by producer 2, and `alloc.next_ticket == 2`,
        // while `progress_ring.initialize(1)` and `admitted_ticket_end` have not run yet.
        // Worker-local FRONTIER reservation for ticket 0 must succeed immediately and
        // capture `preceding_ticket_end == 2` and `frame_offset == alloc.next_data_offset`.
        let expected_data_end_1 = coord.inner.allocator.lock().next_data_offset;
        let reservation0 = coord
            .try_reserve_frontier_with_validated_prefix(prefix0, |_| Ok(()))?
            .expect("FRONTIER reservation must succeed during dual-cursor admission window");
        assert_eq!(reservation0.ticket_end, 1);
        assert_eq!(reservation0.preceding_ticket_end, 2);
        assert_eq!(reservation0.frame_offset, expected_data_end_1);

        let _ = resume_tx.send(());
        let mut encoded1 = producer2
            .join()
            .map_err(|_| anyhow::anyhow!("producer 2 panicked"))??;
        assert_eq!(coord.admitted_ticket_end(), 2);

        coord.publish_durable_frontier_with_validated_prefix(reservation0, prefix0)?;
        encoded0.disarm_after_durable();
        assert_eq!(coord.durable_ticket_end(), 1);
        assert_eq!(coord.inner.allocator.lock().last_frontier_ticket_end, 2);
        assert_eq!(coord.inner.state.lock().legacy.last_frontier_ticket_end, 2);

        // Next FRONTIER covers ticket 1 (ticket_end == 2 >= last_frontier_ticket_end == 2).
        let prefix1 = make_validated_prefix_for_test(&coord, &encoded1)?;
        assert_eq!(prefix1.ticket_end, 2);
        let reservation1 = coord
            .try_reserve_frontier_with_validated_prefix(prefix1, |_| Ok(()))?
            .expect("second FRONTIER reservation succeeds");
        coord.publish_durable_frontier_with_validated_prefix(reservation1, prefix1)?;
        encoded1.disarm_after_durable();
        assert_eq!(coord.durable_ticket_end(), 2);
        assert!(!coord.is_poisoned());
        Ok(())
    }

    #[test]
    fn progress_ring_initialize_failure_after_allocator_advance_poisons_both_locks() -> Result<()> {
        let coord = cursor_ring_coordinator(4)?;
        {
            let ring = coord
                .inner
                .progress_ring
                .as_ref()
                .expect("progress ring enabled");
            ring.set_frames_ready_for_test(0, true)?;
        }

        let batch0 = batch(10);
        let err = match admit(&batch0, &coord) {
            Ok(_) => anyhow::bail!("expected progress_ring.initialize failure"),
            Err(err) => err,
        };
        assert!(
            err.to_string()
                .contains("initialize v8 progress ring admission slot")
        );
        assert!(coord.is_poisoned());
        assert!(coord.inner.state.lock().protocol.poisoned);
        assert!(coord.inner.allocator.lock().poisoned);
        Ok(())
    }

    #[test]
    fn signal_change_wakes_registered_waiters_and_restores_waiter_count() -> Result<()> {
        let coord = cursor_ring_coordinator(16)?;
        assert_eq!(coord.inner.state.lock().protocol.changed_waiters, 0);

        let timeout_wake = coord.wait_for_change(0, Duration::from_millis(5));
        assert_eq!(timeout_wake.change_generation, 0);
        assert_eq!(coord.inner.state.lock().protocol.changed_waiters, 0);

        let driver_coord = coord.clone();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let driver = std::thread::spawn(move || {
            let _ = started_tx.send(());
            let _ = done_tx.send(driver_coord.segment_driver_work());
        });
        started_rx
            .recv_timeout(Duration::from_secs(2))
            .context("driver thread did not start")?;
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while coord.inner.state.lock().protocol.changed_waiters == 0 {
            if std::time::Instant::now() >= deadline {
                coord.close();
                coord.inner.changed.notify_all();
                let _ = driver.join();
                anyhow::bail!("timed out waiting for segment_driver_work to register waiter");
            }
            std::thread::sleep(Duration::from_millis(1));
        }

        let batch0 = batch(10);
        let _admitted = admit(&batch0, &coord)?;
        let woke_result = match done_rx.recv_timeout(Duration::from_secs(2)) {
            Ok(res) => res,
            Err(err) => {
                coord.close();
                coord.inner.changed.notify_all();
                let _ = driver.join();
                return Err(err).context("timed out waiting for segment_driver_work wakeup");
            }
        };
        driver.join().expect("driver thread panicked");
        let woke = woke_result.context("segment_driver_work failed")?;
        assert_eq!(woke, Some(1));
        assert_eq!(coord.inner.state.lock().protocol.changed_waiters, 0);
        Ok(())
    }

    #[test]
    fn allocator_separates_reserved_and_durable_watermarks_and_rejects_out_of_order_publish()
    -> Result<()> {
        let coord = cursor_ring_coordinator(16)?;
        coord.set_max_pending_frontiers_for_test(2);

        let mut b0 = admit(&batch(10), &coord)?.encode()?;
        let mut b1 = admit(&batch(11), &coord)?.encode()?;
        let mut b2 = admit(&batch(12), &coord)?.encode()?;
        let p0 = make_validated_prefix_for_test(&coord, &b0)?;
        let mut p1 = make_validated_prefix_for_test(&coord, &b1)?;
        p1.prefix_digest = super::super::digest::advance_prefix(
            &p0.prefix_digest,
            1,
            b1.digest_ready()?.logical_batch_bytes,
            &b1.digest_ready()?.batch_digest,
        );

        let r0 = coord
            .try_reserve_frontier_with_validated_prefix(p0, |_| Ok(()))?
            .context("expected r0 reservation")?;
        assert_eq!(r0.ticket_end, 1);
        assert_eq!(r0.preceding_ticket_end, 3);
        assert_eq!(coord.allocator_watermarks_for_test(), (0, 1, 0, 3, 1));
        assert_eq!(coord.durable_ticket_end(), 0);

        // Ticket 1 (ticket_end == 2) cannot reserve yet because reserved_frontier_floor == 3 > 2.
        let floor_err = coord
            .try_reserve_frontier_with_validated_prefix(p1, |_| Ok(()))
            .expect_err("Cycle N+1 below reserved_frontier_floor must be rejected");
        assert!(floor_err.to_string().contains("ValidatedReadyPrefix"));
        assert!(coord.is_poisoned());

        b0.disarm_after_durable();
        b1.disarm_after_durable();
        b2.disarm_after_durable();
        drop(coord);

        // Fresh coordinator: admit 3 tickets, reserve [0,1) (floor=2), then [1,3) (covers floor=2).
        let coord2 = cursor_ring_coordinator(16)?;
        coord2.set_max_pending_frontiers_for_test(2);
        let mut c0 = admit(&batch(10), &coord2)?.encode()?;
        let p0 = make_validated_prefix_for_test(&coord2, &c0)?;
        let mut c1 = admit(&batch(11), &coord2)?.encode()?;
        let c1_digest = c1.digest_ready()?;
        coord2.publish_digest_and_frames_ready_before_data(c1_digest, false)?;
        let r0 = coord2
            .try_reserve_frontier_with_validated_prefix(p0, |_| Ok(()))?
            .context("expected r0")?;
        assert_eq!(r0.preceding_ticket_end, 2);

        let mut c2 = admit(&batch(12), &coord2)?.encode()?;
        let c2_digest = c2.digest_ready()?;
        coord2.publish_digest_and_frames_ready_before_data(c2_digest, false)?;
        let d12 = super::super::digest::advance_prefix(
            &p0.prefix_digest,
            1,
            c1_digest.logical_batch_bytes,
            &c1_digest.batch_digest,
        );
        let d123 = super::super::digest::advance_prefix(
            &d12,
            2,
            c2_digest.logical_batch_bytes,
            &c2_digest.batch_digest,
        );
        let p12 = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord2.segment_incarnation(),
            ticket_start: 1,
            ticket_end: 3,
            prefix_digest: d123,
            tail_assignment: c2.assignment(),
            tail_frame_buffer_bytes: c2.frame_buffer_bytes(),
            reserved_bytes: u64::try_from(c1.frame_buffer_bytes() + c2.frame_buffer_bytes())?,
            data_bytes: u64::try_from(c1.frame_buffer_bytes() + c2.frame_buffer_bytes())?,
            batch_ticket_count: 2,
        };
        let r1 = coord2
            .try_reserve_frontier_with_validated_prefix(p12, |_| Ok(()))?
            .context("expected r1")?;
        assert_eq!(coord2.allocator_watermarks_for_test(), (0, 3, 0, 3, 2));

        // Out-of-order publication (r1 before r0) must be rejected and poison coordinator.
        let ooo_err = coord2
            .publish_durable_frontier_with_validated_prefix(r1, p12)
            .expect_err("out-of-order publication must fail");
        assert!(ooo_err.to_string().contains("active reservation"));
        assert!(coord2.is_poisoned());

        c0.disarm_after_durable();
        c1.disarm_after_durable();
        c2.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn allocator_in_order_multi_slot_publish_retires_fifo() -> Result<()> {
        let coord = cursor_ring_coordinator(16)?;
        coord.set_max_pending_frontiers_for_test(2);

        let mut c0 = admit(&batch(10), &coord)?.encode()?;
        let p0 = make_validated_prefix_for_test(&coord, &c0)?;
        let r0 = coord
            .try_reserve_frontier_with_validated_prefix(p0, |_| Ok(()))?
            .context("expected r0")?;
        assert_eq!(coord.allocator_watermarks_for_test(), (0, 1, 0, 1, 1));

        let mut c1 = admit(&batch(11), &coord)?.encode()?;
        let c1_digest = c1.digest_ready()?;
        coord.publish_digest_and_frames_ready_before_data(c1_digest, false)?;
        let p1 = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 1,
            ticket_end: 2,
            prefix_digest: super::super::digest::advance_prefix(
                &p0.prefix_digest,
                1,
                c1_digest.logical_batch_bytes,
                &c1_digest.batch_digest,
            ),
            tail_assignment: c1.assignment(),
            tail_frame_buffer_bytes: c1.frame_buffer_bytes(),
            reserved_bytes: u64::try_from(c1.frame_buffer_bytes())?,
            data_bytes: u64::try_from(c1.frame_buffer_bytes())?,
            batch_ticket_count: 1,
        };
        let r1 = coord
            .try_reserve_frontier_with_validated_prefix(p1, |_| Ok(()))?
            .context("expected r1")?;
        assert_eq!(coord.allocator_watermarks_for_test(), (0, 2, 0, 2, 2));

        coord.publish_durable_frontier_with_validated_prefix(r0, p0)?;
        assert_eq!(coord.allocator_watermarks_for_test(), (1, 2, 1, 2, 1));
        assert_eq!(coord.pending_frontier_for_test(), Some(r1));

        coord.publish_durable_frontier_with_validated_prefix(r1, p1)?;
        assert_eq!(coord.allocator_watermarks_for_test(), (2, 2, 2, 2, 0));
        assert_eq!(coord.pending_frontier_for_test(), None);

        c0.disarm_after_durable();
        c1.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn progress_ring_wrap_and_rollback_at_64_and_128() -> Result<()> {
        for capacity in [64_usize, 128_usize] {
            let coord = coordinator_with_progress_ring(capacity, 0)?;
            let ring = coord
                .inner
                .progress_ring
                .as_ref()
                .expect("test enables progress ring");
            let mut prefix_digest = coord.durable_prefix_digest();
            let total_tickets = u64::try_from(capacity * 2 + 12)?;

            // Wrap around the ring more than twice in out-of-order 4-ticket waves.
            for base in (0..total_tickets).step_by(4) {
                let mut encoded = Vec::with_capacity(4);
                let mut digests = Vec::with_capacity(4);
                for offset in 0..4_u64 {
                    let enc = admit(&batch(base + offset + 1), &coord)?.encode()?;
                    digests.push(enc.digest_ready()?);
                    encoded.push(enc);
                }
                // Complete DATA/digest out-of-order before retiring the contiguous prefix.
                for idx in [3_usize, 1, 2, 0] {
                    coord.publish_digest_and_frames_ready_before_data(digests[idx], true)?;
                }
                for (offset, d) in digests.iter().enumerate() {
                    prefix_digest = super::super::digest::advance_prefix(
                        &prefix_digest,
                        base + offset as u64,
                        d.logical_batch_bytes,
                        &d.batch_digest,
                    );
                }
                let tail_enc = &encoded[3];
                let total_bytes: u64 = encoded
                    .iter()
                    .map(|e| u64::try_from(e.frame_buffer_bytes()))
                    .collect::<std::result::Result<Vec<_>, _>>()?
                    .into_iter()
                    .sum();
                let total_logical: u64 = digests.iter().map(|d| d.logical_batch_bytes).sum();
                let prefix = super::super::worker_durability::ValidatedReadyPrefix {
                    segment_incarnation: coord.segment_incarnation(),
                    ticket_start: base,
                    ticket_end: base + 4,
                    prefix_digest,
                    tail_assignment: tail_enc.assignment(),
                    tail_frame_buffer_bytes: tail_enc.frame_buffer_bytes(),
                    reserved_bytes: total_bytes + total_logical,
                    data_bytes: total_bytes,
                    batch_ticket_count: 4,
                };
                let reservation = coord
                    .try_reserve_frontier_with_validated_prefix(prefix, |_| Ok(()))?
                    .context("expected frontier reservation")?;
                coord.publish_durable_frontier_with_validated_prefix(reservation, prefix)?;
                assert_eq!(coord.inner.state.lock().resources.reserved_bytes, 0);
                for mut enc in encoded {
                    enc.disarm_after_durable();
                }
            }
            assert_eq!(coord.durable_ticket_end(), total_tickets);

            // Verify atomic retirement rollback when a later cell is incomplete.
            let mut partial = Vec::with_capacity(4);
            let mut partial_digests = Vec::with_capacity(4);
            for offset in 0..4_u64 {
                let enc = admit(&batch(total_tickets + offset + 1), &coord)?.encode()?;
                partial_digests.push(enc.digest_ready()?);
                partial.push(enc);
            }
            // Mark cells 0, 1, 3 ready, leaving cell 2 without frames_ready.
            for idx in [0_usize, 1, 3] {
                ring.publish_digest(
                    partial_digests[idx],
                    #[cfg(feature = "bench")]
                    false,
                )?;
                ring.mark_frames_ready(
                    coord.segment_incarnation(),
                    total_tickets + idx as u64,
                    #[cfg(feature = "bench")]
                    false,
                )?;
            }
            ring.publish_digest(
                partial_digests[2],
                #[cfg(feature = "bench")]
                false,
            )?;

            let snap0 = ring.snapshot(total_tickets)?;
            let snap1 = ring.snapshot(total_tickets + 1)?;
            assert!(
                ring.retire_prefix(total_tickets, total_tickets + 4)
                    .is_err()
            );
            assert_eq!(ring.snapshot(total_tickets)?, snap0);
            assert_eq!(ring.snapshot(total_tickets + 1)?, snap1);

            // Now complete cell 2 and verify retirement succeeds cleanly.
            ring.mark_frames_ready(
                coord.segment_incarnation(),
                total_tickets + 2,
                #[cfg(feature = "bench")]
                false,
            )?;
            ring.retire_prefix(total_tickets, total_tickets + 4)?;
            for mut enc in partial {
                enc.disarm_after_durable();
            }
        }
        Ok(())
    }

    #[test]
    fn full_128_ticket_window_backpressure_ooo_and_reuse() -> Result<()> {
        let coord = coordinator_with_progress_ring(128, 0)?;
        assert_eq!(coord.max_inflight_tickets(), 128);
        assert_eq!(coord.remaining_inflight_tickets(), 128);

        // 1. Admit 128 simultaneous inflight tickets without retiring any.
        let mut wave1 = Vec::with_capacity(128);
        let mut wave1_digests = Vec::with_capacity(128);
        for i in 0..128_u64 {
            let enc = admit(&batch(i + 1), &coord)?.encode()?;
            wave1_digests.push(enc.digest_ready()?);
            wave1.push(enc);
        }
        assert_eq!(coord.remaining_inflight_tickets(), 0);

        // 2. 129th ticket must block on backpressure until capacity is retired.
        let coord_blocked = coord.clone();
        let blocked_handle = std::thread::spawn(move || -> Result<_> {
            let enc = admit(&batch(129), &coord_blocked)?.encode()?;
            let digest = enc.digest_ready()?;
            coord_blocked.publish_digest_and_frames_ready_before_data(digest, true)?;
            Ok(enc)
        });
        while coord.ticket_admission_waiter_count() < 1 {
            std::thread::yield_now();
        }

        // 3. Complete wave1 DATA/digests out-of-order (reverse order 127..0).
        for idx in (0..128_usize).rev() {
            coord
                .publish_digest_and_frames_ready_before_data(wave1_digests[idx], true)
                .with_context(|| format!("step 3 publish idx={idx}"))?;
        }

        // 4. Advance durable frontier for 0..64, unblocking the 129th ticket.
        let mut prefix_digest = coord.durable_prefix_digest();
        let mut bytes_first_half = 0_u64;
        let mut logical_first_half = 0_u64;
        for (i, d) in wave1_digests.iter().take(64).enumerate() {
            prefix_digest = super::super::digest::advance_prefix(
                &prefix_digest,
                i as u64,
                d.logical_batch_bytes,
                &d.batch_digest,
            );
            bytes_first_half += u64::try_from(wave1[i].frame_buffer_bytes())?;
            logical_first_half += d.logical_batch_bytes;
        }
        let p_first = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 0,
            ticket_end: 64,
            prefix_digest,
            tail_assignment: wave1[63].assignment(),
            tail_frame_buffer_bytes: wave1[63].frame_buffer_bytes(),
            reserved_bytes: bytes_first_half + logical_first_half,
            data_bytes: bytes_first_half,
            batch_ticket_count: 64,
        };
        let r_first = coord
            .try_reserve_frontier_with_validated_prefix(p_first, |_| Ok(()))
            .context("step 4 reserve r_first")?
            .context("expected first half frontier reservation")?;
        coord
            .publish_durable_frontier_with_validated_prefix(r_first, p_first)
            .context("step 4 publish r_first")?;
        for mut enc in wave1.drain(..64) {
            enc.disarm_after_durable();
        }

        let mut enc_129 = blocked_handle
            .join()
            .map_err(|_| anyhow::anyhow!("129th ticket thread panicked"))??;
        assert_eq!(enc_129.assignment().segment_ticket, 128);

        // 5. Retire remaining 64..129 (64..128 + ticket 128), then run a second
        // full 128-ticket wave (129..257) to verify slot reuse at capacity 128.
        let mut bytes_second_half = 0_u64;
        let mut logical_second_half = 0_u64;
        for (offset, d) in wave1_digests.iter().skip(64).enumerate() {
            prefix_digest = super::super::digest::advance_prefix(
                &prefix_digest,
                (64 + offset) as u64,
                d.logical_batch_bytes,
                &d.batch_digest,
            );
            bytes_second_half += u64::try_from(wave1[offset].frame_buffer_bytes())?;
            logical_second_half += d.logical_batch_bytes;
        }
        let d_129 = enc_129.digest_ready()?;
        prefix_digest = super::super::digest::advance_prefix(
            &prefix_digest,
            128,
            d_129.logical_batch_bytes,
            &d_129.batch_digest,
        );
        bytes_second_half += u64::try_from(enc_129.frame_buffer_bytes())?;
        logical_second_half += d_129.logical_batch_bytes;
        let p_second = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 64,
            ticket_end: 129,
            prefix_digest,
            tail_assignment: enc_129.assignment(),
            tail_frame_buffer_bytes: enc_129.frame_buffer_bytes(),
            reserved_bytes: bytes_second_half + logical_second_half,
            data_bytes: bytes_second_half,
            batch_ticket_count: 65,
        };
        let r_second = coord
            .try_reserve_frontier_with_validated_prefix(p_second, |_| Ok(()))
            .context("step 5 reserve r_second")?
            .context("expected second half frontier reservation")?;
        coord
            .publish_durable_frontier_with_validated_prefix(r_second, p_second)
            .context("step 5 publish r_second")?;
        assert_eq!(coord.inner.state.lock().resources.reserved_bytes, 0);
        for mut enc in wave1 {
            enc.disarm_after_durable();
        }
        enc_129.disarm_after_durable();
        assert_eq!(coord.durable_ticket_end(), 129);
        assert_eq!(coord.remaining_inflight_tickets(), 128);

        let mut wave2 = Vec::with_capacity(128);
        let mut wave2_bytes = 0_u64;
        let mut wave2_logical = 0_u64;
        for i in 0..128_u64 {
            let enc = admit(&batch(130 + i), &coord)?.encode()?;
            let d = enc.digest_ready()?;
            coord.publish_digest_and_frames_ready_before_data(d, true)?;
            prefix_digest = super::super::digest::advance_prefix(
                &prefix_digest,
                129 + i,
                d.logical_batch_bytes,
                &d.batch_digest,
            );
            wave2_bytes += u64::try_from(enc.frame_buffer_bytes())?;
            wave2_logical += d.logical_batch_bytes;
            wave2.push(enc);
        }
        assert_eq!(coord.remaining_inflight_tickets(), 0);
        let p_wave2 = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 129,
            ticket_end: 257,
            prefix_digest,
            tail_assignment: wave2[127].assignment(),
            tail_frame_buffer_bytes: wave2[127].frame_buffer_bytes(),
            reserved_bytes: wave2_bytes + wave2_logical,
            data_bytes: wave2_bytes,
            batch_ticket_count: 128,
        };
        let r_wave2 = coord
            .try_reserve_frontier_with_validated_prefix(p_wave2, |_| Ok(()))?
            .context("expected wave2 frontier reservation")?;
        coord.publish_durable_frontier_with_validated_prefix(r_wave2, p_wave2)?;
        assert_eq!(coord.inner.state.lock().resources.reserved_bytes, 0);
        for mut enc in wave2 {
            enc.disarm_after_durable();
        }
        assert_eq!(coord.durable_ticket_end(), 257);

        #[cfg(feature = "bench")]
        {
            let (full_reqs, full_cnt, _full_ns, max_obs) = coord.ticket_window_diagnostics();
            assert_eq!(max_obs, 128);
            assert!(full_reqs >= 1);
            assert!(full_cnt >= 1);
        }

        // 6. Poisoning rejects subsequent admissions cleanly.
        coord.poison();
        assert!(admit(&batch(258), &coord).is_err());
        Ok(())
    }

    #[test]
    fn protocol_inflight_tickets_tracks_window_and_quiescence() -> Result<()> {
        let coord = coordinator_with_progress_ring(4, 0)?;
        assert!(coord.is_quiescent_for_demotion());
        assert_eq!(coord.remaining_inflight_tickets(), 4);

        let mut prefix_digest = coord.durable_prefix_digest();
        let mut encoded = Vec::with_capacity(4);
        let mut digests = Vec::with_capacity(4);
        for ts in 1..=4_u64 {
            let enc = admit(&batch(ts), &coord)?.encode()?;
            let d = enc.digest_ready()?;
            coord.publish_digest_and_frames_ready_before_data(d, true)?;
            prefix_digest = super::super::digest::advance_prefix(
                &prefix_digest,
                ts - 1,
                d.logical_batch_bytes,
                &d.batch_digest,
            );
            digests.push((d, prefix_digest));
            encoded.push(enc);
        }

        {
            let state = coord.inner.state.lock();
            assert_eq!(state.protocol.inflight_tickets(), 4);
            assert_eq!(
                state.protocol.next_ticket - state.protocol.durable_ticket_end,
                4
            );
        }
        assert_eq!(coord.remaining_inflight_tickets(), 0);
        assert!(!coord.is_quiescent_for_demotion());

        // 5th admission hits the protocol ticket-window backpressure until a prefix retires.
        let coord_bg = coord.clone();
        let blocked = std::thread::spawn(move || {
            let b5 = batch(5);
            admit(&b5, &coord_bg)?.encode()
        });
        let wait_deadline = Instant::now() + Duration::from_secs(5);
        while coord.inner.ticket_admission_waiters.load(Ordering::Acquire) == 0 {
            ensure!(
                Instant::now() < wait_deadline,
                "timed out waiting for 5th admission to hit ticket window backpressure"
            );
            std::thread::yield_now();
        }

        // Partial retirement: retire tickets 0..2 while leaving tickets 2..4 inflight.
        let partial_data_bytes: u64 = encoded[..2]
            .iter()
            .map(|e| u64::try_from(e.frame_buffer_bytes()))
            .collect::<std::result::Result<Vec<_>, _>>()?
            .into_iter()
            .sum();
        let partial_logical_bytes: u64 = digests[..2]
            .iter()
            .map(|(d, _)| d.logical_batch_bytes)
            .sum();
        let partial_prefix = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 0,
            ticket_end: 2,
            prefix_digest: digests[1].1,
            tail_assignment: encoded[1].assignment(),
            tail_frame_buffer_bytes: encoded[1].frame_buffer_bytes(),
            reserved_bytes: partial_data_bytes + partial_logical_bytes,
            data_bytes: partial_data_bytes,
            batch_ticket_count: 2,
        };
        let partial_res = coord
            .try_reserve_frontier_with_validated_prefix(partial_prefix, |_| Ok(()))?
            .context("expected partial frontier reservation for tickets 0..2")?;
        coord.publish_durable_frontier_with_validated_prefix(partial_res, partial_prefix)?;
        for enc in &mut encoded[..2] {
            enc.disarm_after_durable();
        }

        // 5th ticket (ticket 4) now admits while tickets 2..4 remain inflight (3 inflight total).
        let mut enc5 = blocked.join().expect("blocked writer joined")?;
        assert_eq!(enc5.assignment().segment_ticket, 4);
        assert_eq!(coord.remaining_inflight_tickets(), 1);
        assert!(!coord.is_quiescent_for_demotion());
        let d5 = enc5.digest_ready()?;
        coord.publish_digest_and_frames_ready_before_data(d5, true)?;
        let final_prefix_digest = super::super::digest::advance_prefix(
            &digests[3].1,
            4,
            d5.logical_batch_bytes,
            &d5.batch_digest,
        );

        let rem_data_bytes: u64 = encoded[2..4]
            .iter()
            .map(|e| u64::try_from(e.frame_buffer_bytes()))
            .collect::<std::result::Result<Vec<_>, _>>()?
            .into_iter()
            .sum::<u64>()
            + u64::try_from(enc5.frame_buffer_bytes())?;
        let rem_logical_bytes: u64 = digests[2..4]
            .iter()
            .map(|(d, _)| d.logical_batch_bytes)
            .sum::<u64>()
            + d5.logical_batch_bytes;
        let p_rem = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 2,
            ticket_end: 5,
            prefix_digest: final_prefix_digest,
            tail_assignment: enc5.assignment(),
            tail_frame_buffer_bytes: enc5.frame_buffer_bytes(),
            reserved_bytes: rem_data_bytes + rem_logical_bytes,
            data_bytes: rem_data_bytes,
            batch_ticket_count: 3,
        };
        let r_rem = coord
            .try_reserve_frontier_with_validated_prefix(p_rem, |_| Ok(()))?
            .context("expected frontier reservation for remaining tickets 2..5")?;
        coord.publish_durable_frontier_with_validated_prefix(r_rem, p_rem)?;
        for enc in &mut encoded[2..] {
            enc.disarm_after_durable();
        }
        enc5.disarm_after_durable();

        assert_eq!(coord.remaining_inflight_tickets(), 4);
        assert!(coord.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn worker_local_execution_mode_isolates_legacy_driver_paths() -> Result<()> {
        let eager = coordinator_with_progress_mode(4, 0, WalV8ProgressMode::Eager)?;
        assert!(eager.legacy_driver_state_enabled());
        assert!(eager.set_worker_local_execution_mode().is_err());

        let coord = coordinator_with_progress_ring(4, 0)?;
        assert!(coord.legacy_driver_state_enabled());
        coord.set_worker_local_execution_mode()?;
        assert!(!coord.legacy_driver_state_enabled());

        // Legacy driver paths are rejected once WorkerLocal execution mode is active.
        assert!(coord.acquire_durability_driver(1).is_err());
        assert!(coord.reserve_frontier(1).is_err());
        assert!(coord.mark_data_complete(0).is_err());
        assert!(coord.mark_data_group_complete(0..1).is_err());
        assert!(coord.try_apply_worker_data_groups(&[]).is_err());
        assert!(coord.apply_worker_data_group_and_snapshot(&(0..1)).is_err());

        // WorkerLocal validated-prefix path works end-to-end.
        let mut enc = admit(&batch(1), &coord)?.encode()?;
        let d = enc.digest_ready()?;
        coord.publish_digest_and_frames_ready_before_data(d, true)?;
        let prefix_digest = super::super::digest::advance_prefix(
            &coord.durable_prefix_digest(),
            0,
            d.logical_batch_bytes,
            &d.batch_digest,
        );
        let prefix = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 0,
            ticket_end: 1,
            prefix_digest,
            tail_assignment: enc.assignment(),
            tail_frame_buffer_bytes: enc.frame_buffer_bytes(),
            reserved_bytes: u64::try_from(enc.frame_buffer_bytes())? + d.logical_batch_bytes,
            data_bytes: u64::try_from(enc.frame_buffer_bytes())?,
            batch_ticket_count: 1,
        };
        let res = coord
            .try_reserve_frontier_with_validated_prefix(prefix, |_| Ok(()))?
            .context("expected frontier reservation in WorkerLocal mode")?;
        coord.publish_durable_frontier_with_validated_prefix(res, prefix)?;
        enc.disarm_after_durable();
        assert!(coord.is_quiescent_for_demotion());

        // Rejects switching after admission has started on a fresh coordinator.
        let coord2 = coordinator_with_progress_ring(4, 0)?;
        let mut enc2 = admit(&batch(1), &coord2)?.encode()?;
        assert!(coord2.set_worker_local_execution_mode().is_err());
        enc2.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn worker_local_mode_skips_legacy_queue_and_cursors() -> Result<()> {
        let coord = coordinator_with_progress_ring(4, 0)?;
        coord.set_worker_local_execution_mode()?;
        assert!(!coord.legacy_driver_state_enabled());

        let mut prefix_digest = coord.durable_prefix_digest();
        let mut encoded = Vec::with_capacity(4);
        let mut digests = Vec::with_capacity(4);
        for ts in 1..=4_u64 {
            let enc = admit(&batch(ts), &coord)?.encode()?;
            let d = enc.digest_ready()?;
            coord.publish_digest_and_frames_ready_before_data(d, true)?;
            prefix_digest = super::super::digest::advance_prefix(
                &prefix_digest,
                ts - 1,
                d.logical_batch_bytes,
                &d.batch_digest,
            );
            digests.push((d, prefix_digest));
            encoded.push(enc);
        }

        {
            let state = coord.inner.state.lock();
            assert!(state.legacy.tickets.is_empty());
            assert_eq!(state.legacy.folded_ticket_end, 0);
            assert_eq!(state.legacy.ready_cursor.map(|c| c.ticket_end), Some(0));
            assert_eq!(state.legacy.last_frontier_ticket_end, 0);
            assert_eq!(state.protocol.inflight_tickets(), 4);
            assert_eq!(state.resources.outstanding_batch_tickets, 4);
            assert!(state.resources.reserved_bytes > 0);
        }
        assert_eq!(coord.remaining_inflight_tickets(), 0);

        // 5th admission hits backpressure until partial retirement frees slots.
        let coord_bg = coord.clone();
        let blocked = std::thread::spawn(move || {
            let b5 = batch(5);
            admit(&b5, &coord_bg)?.encode()
        });
        let wait_deadline = Instant::now() + Duration::from_secs(5);
        while coord.inner.ticket_admission_waiters.load(Ordering::Acquire) == 0 {
            ensure!(
                Instant::now() < wait_deadline,
                "timed out waiting for 5th admission in WorkerLocal mode"
            );
            std::thread::yield_now();
        }

        let partial_data_bytes: u64 = encoded[..2]
            .iter()
            .map(|e| u64::try_from(e.frame_buffer_bytes()))
            .collect::<std::result::Result<Vec<_>, _>>()?
            .into_iter()
            .sum();
        let partial_logical_bytes: u64 = digests[..2]
            .iter()
            .map(|(d, _)| d.logical_batch_bytes)
            .sum();
        let partial_prefix = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 0,
            ticket_end: 2,
            prefix_digest: digests[1].1,
            tail_assignment: encoded[1].assignment(),
            tail_frame_buffer_bytes: encoded[1].frame_buffer_bytes(),
            reserved_bytes: partial_data_bytes + partial_logical_bytes,
            data_bytes: partial_data_bytes,
            batch_ticket_count: 2,
        };
        let partial_res = coord
            .try_reserve_frontier_with_validated_prefix(partial_prefix, |_| Ok(()))?
            .context("expected partial frontier reservation")?;
        coord.publish_durable_frontier_with_validated_prefix(partial_res, partial_prefix)?;
        for enc in &mut encoded[..2] {
            enc.disarm_after_durable();
        }

        let mut enc5 = blocked.join().expect("blocked writer joined")?;
        assert_eq!(enc5.assignment().segment_ticket, 4);
        {
            let state = coord.inner.state.lock();
            assert!(state.legacy.tickets.is_empty());
            assert_eq!(state.legacy.folded_ticket_end, 0);
            assert_eq!(state.legacy.ready_cursor.map(|c| c.ticket_end), Some(0));
            assert_eq!(state.legacy.last_frontier_ticket_end, 0);
            assert_eq!(state.protocol.inflight_tickets(), 3);
            assert_eq!(state.resources.outstanding_batch_tickets, 3);
        }
        assert_eq!(coord.durable_ticket_end(), 2);
        assert_eq!(coord.remaining_inflight_tickets(), 1);

        let d5 = enc5.digest_ready()?;
        coord.publish_digest_and_frames_ready_before_data(d5, true)?;
        let final_prefix_digest = super::super::digest::advance_prefix(
            &digests[3].1,
            4,
            d5.logical_batch_bytes,
            &d5.batch_digest,
        );
        let rem_data_bytes: u64 = encoded[2..4]
            .iter()
            .map(|e| u64::try_from(e.frame_buffer_bytes()))
            .collect::<std::result::Result<Vec<_>, _>>()?
            .into_iter()
            .sum::<u64>()
            + u64::try_from(enc5.frame_buffer_bytes())?;
        let rem_logical_bytes: u64 = digests[2..4]
            .iter()
            .map(|(d, _)| d.logical_batch_bytes)
            .sum::<u64>()
            + d5.logical_batch_bytes;
        let p_rem = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 2,
            ticket_end: 5,
            prefix_digest: final_prefix_digest,
            tail_assignment: enc5.assignment(),
            tail_frame_buffer_bytes: enc5.frame_buffer_bytes(),
            reserved_bytes: rem_data_bytes + rem_logical_bytes,
            data_bytes: rem_data_bytes,
            batch_ticket_count: 3,
        };
        let r_rem = coord
            .try_reserve_frontier_with_validated_prefix(p_rem, |_| Ok(()))?
            .context("expected remaining frontier reservation")?;
        coord.publish_durable_frontier_with_validated_prefix(r_rem, p_rem)?;
        for enc in &mut encoded[2..] {
            enc.disarm_after_durable();
        }
        enc5.disarm_after_durable();

        let state = coord.inner.state.lock();
        assert!(state.legacy.tickets.is_empty());
        assert_eq!(state.legacy.folded_ticket_end, 0);
        assert_eq!(state.legacy.ready_cursor.map(|c| c.ticket_end), Some(0));
        assert_eq!(state.legacy.last_frontier_ticket_end, 0);
        assert_eq!(state.protocol.durable_ticket_end, 5);
        assert_eq!(state.resources.reserved_bytes, 0);
        assert_eq!(state.resources.outstanding_batch_tickets, 0);
        drop(state);
        assert!(coord.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn publish_durable_frontier_with_validated_prefix_acquires_allocator_once() -> Result<()> {
        let coord = coordinator_with_progress_ring(4, 0)?;
        coord.set_worker_local_execution_mode()?;
        let mut enc = admit(&batch(1), &coord)?.encode()?;
        let d = enc.digest_ready()?;
        coord.publish_digest_and_frames_ready_before_data(d, true)?;
        let prefix_digest = super::super::digest::advance_prefix(
            &coord.durable_prefix_digest(),
            0,
            d.logical_batch_bytes,
            &d.batch_digest,
        );
        let prefix = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 0,
            ticket_end: 1,
            prefix_digest,
            tail_assignment: enc.assignment(),
            tail_frame_buffer_bytes: enc.frame_buffer_bytes(),
            reserved_bytes: u64::try_from(enc.frame_buffer_bytes())? + d.logical_batch_bytes,
            data_bytes: u64::try_from(enc.frame_buffer_bytes())?,
            batch_ticket_count: 1,
        };
        let res = coord
            .try_reserve_frontier_with_validated_prefix(prefix, |_| Ok(()))?
            .context("expected frontier reservation in WorkerLocal mode")?;

        let before = coord.allocator_lock_acquisitions_for_test();
        coord.publish_durable_frontier_with_validated_prefix(res, prefix)?;
        let after = coord.allocator_lock_acquisitions_for_test();
        assert_eq!(after - before, 1);

        enc.disarm_after_durable();
        assert!(coord.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn publish_durable_frontier_legacy_acquires_allocator_once() -> Result<()> {
        let coord = coordinator_with_limits(4, 1024 * 1024, MAX_WAL_FILE_SIZE)?;
        let mut enc = admit(&batch(1), &coord)?.encode()?;
        let d = enc.digest_ready()?;
        coord.mark_digest_ready(d)?;
        coord.mark_frames_ready(0)?;
        coord.mark_data_complete(0)?;
        let res = coord.reserve_frontier(1)?;

        let before = coord.allocator_lock_acquisitions_for_test();
        coord.publish_durable_frontier(res)?;
        let after = coord.allocator_lock_acquisitions_for_test();
        assert_eq!(after - before, 1);

        enc.disarm_after_durable();
        assert!(coord.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn publish_durable_frontier_with_validated_prefix_mismatched_reservation_poisons_cleanly()
    -> Result<()> {
        let coord = coordinator_with_progress_ring(4, 0)?;
        coord.set_worker_local_execution_mode()?;
        let mut enc = admit(&batch(1), &coord)?.encode()?;
        let d = enc.digest_ready()?;
        coord.publish_digest_and_frames_ready_before_data(d, true)?;
        let prefix_digest = super::super::digest::advance_prefix(
            &coord.durable_prefix_digest(),
            0,
            d.logical_batch_bytes,
            &d.batch_digest,
        );
        let prefix = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 0,
            ticket_end: 1,
            prefix_digest,
            tail_assignment: enc.assignment(),
            tail_frame_buffer_bytes: enc.frame_buffer_bytes(),
            reserved_bytes: u64::try_from(enc.frame_buffer_bytes())? + d.logical_batch_bytes,
            data_bytes: u64::try_from(enc.frame_buffer_bytes())?,
            batch_ticket_count: 1,
        };
        let mut res = coord
            .try_reserve_frontier_with_validated_prefix(prefix, |_| Ok(()))?
            .context("expected frontier reservation in WorkerLocal mode")?;
        res.frame_offset += FRAME_LEN_U64;

        let err = coord
            .publish_durable_frontier_with_validated_prefix(res, prefix)
            .expect_err("mismatched reservation must fail and poison");
        assert!(
            err.to_string()
                .contains("v8 durable FRONTIER differs from its active reservation"),
            "unexpected error: {err}"
        );
        assert!(coord.is_poisoned());
        enc.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn publish_durable_frontier_with_validated_prefix_invalid_prefix_preserves_allocator_state()
    -> Result<()> {
        let coord = coordinator_with_progress_ring(4, 0)?;
        coord.set_worker_local_execution_mode()?;
        let mut enc = admit(&batch(1), &coord)?.encode()?;
        let d = enc.digest_ready()?;
        coord.publish_digest_and_frames_ready_before_data(d, true)?;
        let prefix_digest = super::super::digest::advance_prefix(
            &coord.durable_prefix_digest(),
            0,
            d.logical_batch_bytes,
            &d.batch_digest,
        );
        let prefix = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 0,
            ticket_end: 1,
            prefix_digest,
            tail_assignment: enc.assignment(),
            tail_frame_buffer_bytes: enc.frame_buffer_bytes(),
            reserved_bytes: u64::try_from(enc.frame_buffer_bytes())? + d.logical_batch_bytes,
            data_bytes: u64::try_from(enc.frame_buffer_bytes())?,
            batch_ticket_count: 1,
        };
        let res = coord
            .try_reserve_frontier_with_validated_prefix(prefix, |_| Ok(()))?
            .context("expected frontier reservation in WorkerLocal mode")?;

        let mut bad_prefix = prefix;
        bad_prefix.reserved_bytes += 1;

        let err = coord
            .publish_durable_frontier_with_validated_prefix(res, bad_prefix)
            .expect_err("invalid ValidatedReadyPrefix must fail and poison");
        assert!(
            err.to_string()
                .contains("v8 durable FRONTIER covers an invalid ValidatedReadyPrefix"),
            "unexpected error: {err}"
        );
        assert!(coord.is_poisoned());
        assert_eq!(coord.durable_ticket_end(), 0);
        let (durable, _reserved, _floor, _next, pending_len) =
            coord.allocator_watermarks_for_test();
        assert_eq!(durable, 0);
        assert_eq!(pending_len, 1);
        let alloc = coord.inner.allocator.lock();
        assert_eq!(alloc.last_frontier_end, DATA_START);
        assert_eq!(alloc.pending_frontiers.front(), Some(&res));
        drop(alloc);
        enc.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn publish_durable_frontier_with_validated_prefix_ring_retire_failure_preserves_allocator_state()
    -> Result<()> {
        let coord = coordinator_with_progress_ring(4, 0)?;
        coord.set_worker_local_execution_mode()?;
        let mut enc = admit(&batch(1), &coord)?.encode()?;
        let d = enc.digest_ready()?;
        // Intentionally skip publish_digest_and_frames_ready_before_data so
        // progress_ring.retire_prefix fails after reservation validation passes.
        let prefix_digest = super::super::digest::advance_prefix(
            &coord.durable_prefix_digest(),
            0,
            d.logical_batch_bytes,
            &d.batch_digest,
        );
        let prefix = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 0,
            ticket_end: 1,
            prefix_digest,
            tail_assignment: enc.assignment(),
            tail_frame_buffer_bytes: enc.frame_buffer_bytes(),
            reserved_bytes: u64::try_from(enc.frame_buffer_bytes())? + d.logical_batch_bytes,
            data_bytes: u64::try_from(enc.frame_buffer_bytes())?,
            batch_ticket_count: 1,
        };
        let res = coord
            .try_reserve_frontier_with_validated_prefix(prefix, |_| Ok(()))?
            .context("expected frontier reservation in WorkerLocal mode")?;

        let err = coord
            .publish_durable_frontier_with_validated_prefix(res, prefix)
            .expect_err("incomplete progress ring must fail retirement");
        assert!(
            err.to_string()
                .contains("retire v8 progress ring durable prefix"),
            "unexpected error: {err}"
        );
        assert!(coord.is_poisoned());
        assert_eq!(coord.durable_ticket_end(), 0);
        let (durable, _reserved, _floor, _next, pending_len) =
            coord.allocator_watermarks_for_test();
        assert_eq!(durable, 0);
        assert_eq!(pending_len, 1);
        let alloc = coord.inner.allocator.lock();
        assert_eq!(alloc.last_frontier_end, DATA_START);
        assert_eq!(alloc.pending_frontiers.front(), Some(&res));
        drop(alloc);
        enc.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn publish_durable_frontier_with_two_pending_frontiers_first_failure_preserves_both()
    -> Result<()> {
        let coord = coordinator_with_progress_ring(8, 0)?;
        coord.set_worker_local_execution_mode()?;
        coord.set_max_pending_frontiers_for_test(2);

        let mut c0 = admit(&batch(1), &coord)?.encode()?;
        let d0 = c0.digest_ready()?;
        let p0 = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 0,
            ticket_end: 1,
            prefix_digest: super::super::digest::advance_prefix(
                &coord.durable_prefix_digest(),
                0,
                d0.logical_batch_bytes,
                &d0.batch_digest,
            ),
            tail_assignment: c0.assignment(),
            tail_frame_buffer_bytes: c0.frame_buffer_bytes(),
            reserved_bytes: u64::try_from(c0.frame_buffer_bytes())? + d0.logical_batch_bytes,
            data_bytes: u64::try_from(c0.frame_buffer_bytes())?,
            batch_ticket_count: 1,
        };
        let r0 = coord
            .try_reserve_frontier_with_validated_prefix(p0, |_| Ok(()))?
            .context("expected r0")?;

        let mut c1 = admit(&batch(2), &coord)?.encode()?;
        let d1 = c1.digest_ready()?;
        coord.publish_digest_and_frames_ready_before_data(d1, true)?;
        let p1 = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 1,
            ticket_end: 2,
            prefix_digest: super::super::digest::advance_prefix(
                &p0.prefix_digest,
                1,
                d1.logical_batch_bytes,
                &d1.batch_digest,
            ),
            tail_assignment: c1.assignment(),
            tail_frame_buffer_bytes: c1.frame_buffer_bytes(),
            reserved_bytes: u64::try_from(c1.frame_buffer_bytes())? + d1.logical_batch_bytes,
            data_bytes: u64::try_from(c1.frame_buffer_bytes())?,
            batch_ticket_count: 1,
        };
        let r1 = coord
            .try_reserve_frontier_with_validated_prefix(p1, |_| Ok(()))?
            .context("expected r1")?;

        // c0 was never published to the progress ring, so r0 fails retirement.
        let err = coord
            .publish_durable_frontier_with_validated_prefix(r0, p0)
            .expect_err("r0 must fail progress ring retirement");
        assert!(
            err.to_string()
                .contains("retire v8 progress ring durable prefix"),
            "unexpected error: {err}"
        );
        assert!(coord.is_poisoned());
        assert_eq!(coord.durable_ticket_end(), 0);
        let (durable, _reserved, _floor, _next, pending_len) =
            coord.allocator_watermarks_for_test();
        assert_eq!(durable, 0);
        assert_eq!(pending_len, 2);
        let alloc = coord.inner.allocator.lock();
        assert_eq!(alloc.last_frontier_end, DATA_START);
        assert_eq!(alloc.pending_frontiers.front(), Some(&r0));
        assert_eq!(alloc.pending_frontiers.back(), Some(&r1));
        drop(alloc);

        c0.disarm_after_durable();
        c1.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn publish_durable_frontier_legacy_failure_preserves_allocator_state() -> Result<()> {
        let coord = coordinator_with_limits(4, 1024 * 1024, MAX_WAL_FILE_SIZE)?;
        let mut enc = admit(&batch(1), &coord)?.encode()?;
        let d = enc.digest_ready()?;
        coord.mark_digest_ready(d)?;
        coord.mark_frames_ready(0)?;
        coord.mark_data_complete(0)?;
        let res = coord.reserve_frontier(1)?;

        // Corrupt legacy ticket readiness after reserving FRONTIER so legacy validation fails.
        coord.inner.state.lock().legacy.tickets[0].prefix_digest_after = None;

        let err = coord
            .publish_durable_frontier(res)
            .expect_err("corrupted legacy prefix must fail and poison");
        assert!(
            err.to_string()
                .contains("v8 durable FRONTIER covers an invalid ticket prefix"),
            "unexpected error: {err}"
        );
        assert!(coord.is_poisoned());
        assert_eq!(coord.durable_ticket_end(), 0);
        let (durable, _reserved, _floor, _next, pending_len) =
            coord.allocator_watermarks_for_test();
        assert_eq!(durable, 0);
        assert_eq!(pending_len, 1);
        let alloc = coord.inner.allocator.lock();
        assert_eq!(alloc.last_frontier_end, DATA_START);
        assert_eq!(alloc.pending_frontiers.front(), Some(&res));
        drop(alloc);
        enc.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn publish_durable_frontier_rejects_when_allocator_poisoned_before_state() -> Result<()> {
        // WorkerLocal path: allocator poisoned before state.lock() observes it.
        let coord = coordinator_with_progress_ring(4, 0)?;
        coord.set_worker_local_execution_mode()?;
        let mut enc = admit(&batch(1), &coord)?.encode()?;
        let d = enc.digest_ready()?;
        coord.publish_digest_and_frames_ready_before_data(d, true)?;
        let prefix_digest = super::super::digest::advance_prefix(
            &coord.durable_prefix_digest(),
            0,
            d.logical_batch_bytes,
            &d.batch_digest,
        );
        let prefix = super::super::worker_durability::ValidatedReadyPrefix {
            segment_incarnation: coord.segment_incarnation(),
            ticket_start: 0,
            ticket_end: 1,
            prefix_digest,
            tail_assignment: enc.assignment(),
            tail_frame_buffer_bytes: enc.frame_buffer_bytes(),
            reserved_bytes: u64::try_from(enc.frame_buffer_bytes())? + d.logical_batch_bytes,
            data_bytes: u64::try_from(enc.frame_buffer_bytes())?,
            batch_ticket_count: 1,
        };
        let res = coord
            .try_reserve_frontier_with_validated_prefix(prefix, |_| Ok(()))?
            .context("expected frontier reservation in WorkerLocal mode")?;

        coord.inner.allocator.lock().poisoned = true;
        assert!(!coord.is_poisoned());

        let err = coord
            .publish_durable_frontier_with_validated_prefix(res, prefix)
            .expect_err("poisoned allocator must reject WorkerLocal publish");
        assert!(
            err.to_string()
                .contains("v8 Parallel coordinator is poisoned"),
            "unexpected error: {err}"
        );
        assert!(coord.is_poisoned());
        assert_eq!(coord.durable_ticket_end(), 0);
        let (durable, _reserved, _floor, _next, pending_len) =
            coord.allocator_watermarks_for_test();
        assert_eq!(durable, 0);
        assert_eq!(pending_len, 1);
        let alloc = coord.inner.allocator.lock();
        assert_eq!(alloc.last_frontier_end, DATA_START);
        assert_eq!(alloc.pending_frontiers.front(), Some(&res));
        drop(alloc);
        enc.disarm_after_durable();

        // Legacy path: allocator poisoned before state.lock() observes it.
        let legacy = coordinator_with_limits(4, 1024 * 1024, MAX_WAL_FILE_SIZE)?;
        let mut legacy_enc = admit(&batch(2), &legacy)?.encode()?;
        let legacy_d = legacy_enc.digest_ready()?;
        legacy.mark_digest_ready(legacy_d)?;
        legacy.mark_frames_ready(0)?;
        legacy.mark_data_complete(0)?;
        let legacy_res = legacy.reserve_frontier(1)?;

        legacy.inner.allocator.lock().poisoned = true;
        assert!(!legacy.is_poisoned());

        let legacy_err = legacy
            .publish_durable_frontier(legacy_res)
            .expect_err("poisoned allocator must reject legacy publish");
        assert!(
            legacy_err
                .to_string()
                .contains("v8 Parallel coordinator is poisoned"),
            "unexpected error: {legacy_err}"
        );
        assert!(legacy.is_poisoned());
        assert_eq!(legacy.durable_ticket_end(), 0);
        let (durable, _reserved, _floor, _next, pending_len) =
            legacy.allocator_watermarks_for_test();
        assert_eq!(durable, 0);
        assert_eq!(pending_len, 1);
        let alloc = legacy.inner.allocator.lock();
        assert_eq!(alloc.last_frontier_end, DATA_START);
        assert_eq!(alloc.pending_frontiers.front(), Some(&legacy_res));
        drop(alloc);
        legacy_enc.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn async_resource_credit_acquire_consume_and_release() -> Result<()> {
        let coord = coordinator_with_limits(2, 32 * 1024, MAX_WAL_FILE_SIZE)?;
        let b = batch(1);
        let prepared =
            PreparedWalV8Batch::preflight(&b, crate::pitr::LIVE_WAL_V5_LIMITS, |_| Ok(()))?;
        let reserved_bytes =
            u64::try_from(prepared.logical_batch_bytes() + prepared.frame_buffer_bytes())?;

        let probe = AsyncWakeProbe::new(&coord);
        let mut fut = coord.acquire_async_resource_credit(reserved_bytes);
        let waker = Arc::clone(&probe).into();
        let Poll::Ready(Ok(mut credit)) =
            Pin::new(&mut fut).poll(&mut task::Context::from_waker(&waker))
        else {
            panic!("expected immediate async resource credit");
        };
        assert_eq!(credit.bytes(), reserved_bytes);
        assert_eq!(coord.reserved_credit_tickets(), 1);
        assert_eq!(coord.inner.credit_bytes_in_use(), reserved_bytes);

        let plan = WalV8AdmissionPlan {
            commit_ts: b.commit_ts,
            recorded_at: b.recorded_at,
            write_class: prepared.write_class(),
            logical_batch_bytes: prepared.logical_batch_bytes(),
            #[cfg(feature = "bench")]
            operation_count: 1,
            fragment_count: prepared.fragment_count(),
            frame_buffer_bytes: prepared.frame_buffer_bytes(),
            holds_preparation_bytes: false,
        };
        let (_assignment, mut guard) =
            coord.admit_and_publish_with_credit(plan, Some(&mut credit), |_| Ok(()))?;
        {
            let state = coord.inner.state.lock();
            assert_eq!(state.resources.reserved_bytes, reserved_bytes);
            assert_eq!(state.protocol.inflight_tickets(), 1);
        }
        assert_eq!(coord.reserved_credit_tickets(), 0);
        assert_eq!(coord.inner.credit_bytes_in_use(), reserved_bytes);
        // Reusing an already-consumed credit must be rejected.
        let Err(reuse_err) =
            coord.admit_and_publish_with_credit(plan, Some(&mut credit), |_| Ok(()))
        else {
            panic!("reusing consumed credit must fail");
        };
        assert!(reuse_err.to_string().contains("already consumed"));
        guard.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn admit_point_batch_with_credits_partial_rotation_splits_prefix_and_retries_suffix()
    -> Result<()> {
        let b0 = batch(1);
        let prepared0 =
            PreparedWalV8Batch::preflight(&b0, crate::pitr::LIVE_WAL_V5_LIMITS, |_| Ok(()))?;
        let data_bytes = u64::try_from(prepared0.frame_buffer_bytes())?;
        let reserved_bytes =
            u64::try_from(prepared0.logical_batch_bytes() + prepared0.frame_buffer_bytes())?;
        // Fit exactly 3 items (plus their 3 frontier frame reservations) in coord1.
        let max_file_size = DATA_START + 3 * (data_bytes + FRAME_LEN_U64);
        let coord1 = coordinator_with_limits(8, 128 * 1024, max_file_size)?;

        let probe = AsyncWakeProbe::new(&coord1);
        let waker = Arc::clone(&probe).into();
        let mut credits = Vec::with_capacity(6);
        for _ in 0..6 {
            let mut fut = coord1.acquire_async_resource_credit(reserved_bytes);
            let Poll::Ready(Ok(credit)) =
                Pin::new(&mut fut).poll(&mut task::Context::from_waker(&waker))
            else {
                panic!("expected immediate async resource credit");
            };
            credits.push(credit);
        }

        let mut items: Vec<_> = credits
            .iter_mut()
            .enumerate()
            .map(|(idx, credit)| {
                let commit_ts = u64::try_from(idx + 1).unwrap();
                let plan = WalV8AdmissionPlan {
                    commit_ts,
                    recorded_at: crate::pitr::RecordedAt {
                        secs: 10,
                        nanos: u32::try_from(idx).unwrap(),
                    },
                    write_class: WalV8WriteClass::Point,
                    logical_batch_bytes: prepared0.logical_batch_bytes(),
                    #[cfg(feature = "bench")]
                    operation_count: 1,
                    fragment_count: prepared0.fragment_count(),
                    frame_buffer_bytes: prepared0.frame_buffer_bytes(),
                    holds_preparation_bytes: false,
                };
                WalV8PointBatchAdmissionItem { plan, credit }
            })
            .collect();

        let mut outcomes = coord1.admit_point_batch_with_credits(&mut items, |_, _| Ok(()))?;
        assert_eq!(outcomes.len(), 6);
        for outcome in outcomes.iter().skip(3) {
            let err = outcome
                .as_ref()
                .err()
                .expect("suffix item must return RotationRequired");
            assert_eq!(
                err.downcast_ref::<WalV8LeaderCapacityError>(),
                Some(&WalV8LeaderCapacityError::RotationRequired)
            );
        }
        drop(items);
        assert!(credits[..3].iter().all(|c| c.consumed));
        assert!(credits[3..].iter().all(|c| !c.consumed));
        drop(credits);
        assert_eq!(coord1.reserved_credit_tickets(), 0);
        assert_eq!(coord1.inner.credit_bytes_in_use(), 3 * reserved_bytes);

        let mut encoded_prefix = Vec::with_capacity(3);
        for (idx, outcome) in outcomes.drain(..3).enumerate() {
            let (assignment, guard) = outcome.expect("prefix item must admit");
            assert_eq!(assignment.segment_ticket, u64::try_from(idx)?);
            assert_eq!(
                assignment.first_data_offset,
                DATA_START + u64::try_from(idx)? * data_bytes
            );
            let b = batch(u64::try_from(idx + 1)?);
            let prepared =
                PreparedWalV8Batch::preflight(&b, crate::pitr::LIVE_WAL_V5_LIMITS, |_| Ok(()))?;
            let mut enc = prepared
                .admit_with_preassigned(assignment, guard)?
                .encode()?;
            mark_producer_ready(&mut enc, &coord1, true)?;
            encoded_prefix.push(enc);
        }
        let res1 = coord1.reserve_frontier(3)?;
        coord1.publish_durable_frontier(res1)?;
        for mut enc in encoded_prefix {
            enc.disarm_after_durable();
        }
        assert!(!coord1.is_poisoned());
        assert_eq!(coord1.durable_ticket_end(), 3);
        assert_eq!(coord1.inner.credit_bytes_in_use(), 0);
        assert_eq!(coord1.inner.credit_tickets_in_use(), 0);

        // Retry the 3 suffix items against a rotated coordinator with sufficient capacity.
        let coord2 = coordinator_with_limits(8, 128 * 1024, MAX_WAL_FILE_SIZE)?;
        let probe2 = AsyncWakeProbe::new(&coord2);
        let waker2 = Arc::clone(&probe2).into();
        let mut retry_credits = Vec::with_capacity(3);
        for _ in 0..3 {
            let mut fut = coord2.acquire_async_resource_credit(reserved_bytes);
            let Poll::Ready(Ok(credit)) =
                Pin::new(&mut fut).poll(&mut task::Context::from_waker(&waker2))
            else {
                panic!("expected immediate async resource credit on rotated coordinator");
            };
            retry_credits.push(credit);
        }
        let mut retry_items: Vec<_> = retry_credits
            .iter_mut()
            .enumerate()
            .map(|(idx, credit)| {
                let commit_ts = u64::try_from(idx + 4).unwrap();
                let plan = WalV8AdmissionPlan {
                    commit_ts,
                    recorded_at: crate::pitr::RecordedAt {
                        secs: 10,
                        nanos: u32::try_from(idx + 3).unwrap(),
                    },
                    write_class: WalV8WriteClass::Point,
                    logical_batch_bytes: prepared0.logical_batch_bytes(),
                    #[cfg(feature = "bench")]
                    operation_count: 1,
                    fragment_count: prepared0.fragment_count(),
                    frame_buffer_bytes: prepared0.frame_buffer_bytes(),
                    holds_preparation_bytes: false,
                };
                WalV8PointBatchAdmissionItem { plan, credit }
            })
            .collect();
        let retry_outcomes =
            coord2.admit_point_batch_with_credits(&mut retry_items, |_, _| Ok(()))?;
        assert_eq!(retry_outcomes.len(), 3);
        drop(retry_items);
        drop(retry_credits);
        let mut encoded_suffix = Vec::with_capacity(3);
        for (idx, outcome) in retry_outcomes.into_iter().enumerate() {
            let (assignment, guard) = outcome.expect("rotated suffix item must admit");
            assert_eq!(assignment.segment_ticket, u64::try_from(idx)?);
            let b = batch(u64::try_from(idx + 4)?);
            let prepared =
                PreparedWalV8Batch::preflight(&b, crate::pitr::LIVE_WAL_V5_LIMITS, |_| Ok(()))?;
            let mut enc = prepared
                .admit_with_preassigned(assignment, guard)?
                .encode()?;
            mark_producer_ready(&mut enc, &coord2, true)?;
            encoded_suffix.push(enc);
        }
        let res2 = coord2.reserve_frontier(3)?;
        coord2.publish_durable_frontier(res2)?;
        for mut enc in encoded_suffix {
            enc.disarm_after_durable();
        }
        assert!(!coord2.is_poisoned());
        assert_eq!(coord2.durable_ticket_end(), 3);
        assert_eq!(coord2.inner.credit_bytes_in_use(), 0);
        assert_eq!(coord2.inner.credit_tickets_in_use(), 0);
        Ok(())
    }

    #[test]
    fn async_resource_credit_waits_for_ticket_and_byte_windows_and_wakes_off_lock() -> Result<()> {
        let single_bytes = {
            let b = batch(1);
            let p = PreparedWalV8Batch::preflight(&b, crate::pitr::LIVE_WAL_V5_LIMITS, |_| Ok(()))?;
            u64::try_from(p.logical_batch_bytes() + p.frame_buffer_bytes())?
        };
        let coord = coordinator_with_limits(1, single_bytes * 2, MAX_WAL_FILE_SIZE)?;

        // 1. Ticket window full: admit 1 ticket synchronously.
        let b0 = batch(1);
        let mut enc0 = admit(&b0, &coord)?.encode()?;
        mark_producer_ready(&mut enc0, &coord, true)?;

        let probe = AsyncWakeProbe::new(&coord);
        let waker: task::Waker = Arc::clone(&probe).into();
        let mut cx = task::Context::from_waker(&waker);
        let mut fut1 = coord.acquire_async_resource_credit(single_bytes);
        assert!(matches!(Pin::new(&mut fut1).poll(&mut cx), Poll::Pending));
        assert_eq!(probe.count(), 0);

        let res0 = coord.reserve_frontier(1)?;
        coord.publish_durable_frontier(res0)?;
        enc0.disarm_after_durable();
        assert_eq!(probe.count(), 1);

        let Poll::Ready(Ok(credit1)) = Pin::new(&mut fut1).poll(&mut cx) else {
            panic!("expected credit1 ready after durable publish");
        };
        drop(credit1);

        // 2. Byte window full: preparation consumes single_bytes + 1, leaving < single_bytes.
        let prep = coord.reserve_preparation(single_bytes + 1)?;
        let mut fut2 = coord.acquire_async_resource_credit(single_bytes);
        assert!(matches!(Pin::new(&mut fut2).poll(&mut cx), Poll::Pending));
        drop(prep);

        let Poll::Ready(Ok(credit2)) = Pin::new(&mut fut2).poll(&mut cx) else {
            panic!("expected credit2 ready after preparation bytes released");
        };
        drop(credit2);
        assert!(coord.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn async_resource_credit_cancel_and_drop_unblock_fifo_and_sync() -> Result<()> {
        let coord = coordinator_with_limits(1, 64 * 1024, MAX_WAL_FILE_SIZE)?;
        let probe1 = AsyncWakeProbe::new(&coord);
        let waker1: task::Waker = Arc::clone(&probe1).into();
        let mut cx1 = task::Context::from_waker(&waker1);

        let probe2 = AsyncWakeProbe::new(&coord);
        let waker2: task::Waker = Arc::clone(&probe2).into();
        let mut cx2 = task::Context::from_waker(&waker2);

        let mut f1 = coord.acquire_async_resource_credit(4096);
        let Poll::Ready(Ok(c1)) = Pin::new(&mut f1).poll(&mut cx1) else {
            panic!("expected c1 ready");
        };

        // f2 and f3 queue in FIFO order behind c1.
        let mut f2 = coord.acquire_async_resource_credit(4096);
        let mut f3 = coord.acquire_async_resource_credit(4096);
        assert!(matches!(Pin::new(&mut f2).poll(&mut cx1), Poll::Pending));
        assert!(matches!(Pin::new(&mut f3).poll(&mut cx2), Poll::Pending));

        // Dropping c1 wakes f2 (FIFO head), not f3.
        drop(c1);
        assert_eq!(probe1.count(), 1);
        assert_eq!(probe2.count(), 0);

        // Cancelling f2 (without polling) must remove it and wake f3.
        drop(f2);
        assert_eq!(probe2.count(), 1);
        let Poll::Ready(Ok(c3)) = Pin::new(&mut f3).poll(&mut cx2) else {
            panic!("expected f3 ready after f2 cancelled");
        };

        // Dropping unconsumed c3 returns ticket and wakes a blocked sync writer.
        let coord_sync = coord.clone();
        let sync_thread = std::thread::spawn(move || -> Result<()> {
            let mut enc = admit(&batch(1), &coord_sync)?.encode()?;
            enc.disarm_after_durable();
            Ok(())
        });
        while coord.ticket_admission_waiter_count() == 0 {
            std::thread::yield_now();
        }
        drop(c3);
        sync_thread.join().expect("sync thread joined")?;
        Ok(())
    }

    #[test]
    fn async_resource_credit_close_and_poison_wake_waiters() -> Result<()> {
        // Close wakes pending credit waiters with WalV8CoordinatorClosedError,
        // while still allowing an already-admitted ticket to finish.
        let coord = coordinator_with_limits(1, 64 * 1024, MAX_WAL_FILE_SIZE)?;
        let mut enc = admit(&batch(1), &coord)?.encode()?;
        mark_producer_ready(&mut enc, &coord, true)?;

        let probe = AsyncWakeProbe::new(&coord);
        let waker: task::Waker = Arc::clone(&probe).into();
        let mut cx = task::Context::from_waker(&waker);
        let mut fut = coord.acquire_async_resource_credit(4096);
        assert!(matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending));

        coord.close();
        assert_eq!(probe.count(), 1);
        let Poll::Ready(Err(err)) = Pin::new(&mut fut).poll(&mut cx) else {
            panic!("expected closed error");
        };
        assert!(err.downcast_ref::<WalV8CoordinatorClosedError>().is_some());

        let res = coord.reserve_frontier(1)?;
        coord.publish_durable_frontier(res)?;
        enc.disarm_after_durable();

        // Poison wakes pending credit waiters with poisoned error.
        let coord_p = coordinator_with_limits(1, 64 * 1024, MAX_WAL_FILE_SIZE)?;
        let mut enc_p = admit(&batch(2), &coord_p)?.encode()?;
        let probe_p = AsyncWakeProbe::new(&coord_p);
        let waker_p: task::Waker = Arc::clone(&probe_p).into();
        let mut cx_p = task::Context::from_waker(&waker_p);
        let mut fut_p = coord_p.acquire_async_resource_credit(4096);
        assert!(matches!(
            Pin::new(&mut fut_p).poll(&mut cx_p),
            Poll::Pending
        ));

        coord_p.poison();
        assert_eq!(probe_p.count(), 1);
        let Poll::Ready(Err(err_p)) = Pin::new(&mut fut_p).poll(&mut cx_p) else {
            panic!("expected poisoned error");
        };
        assert!(err_p.to_string().contains("is poisoned"));
        enc_p.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn async_resource_credit_rejects_invalid_credit_on_admission() -> Result<()> {
        let coord1 = coordinator_with_limits(2, 64 * 1024, MAX_WAL_FILE_SIZE)?;
        let coord2 = coordinator_with_limits(2, 64 * 1024, MAX_WAL_FILE_SIZE)?;
        let probe = AsyncWakeProbe::new(&coord1);
        let waker: task::Waker = Arc::clone(&probe).into();
        let mut cx = task::Context::from_waker(&waker);

        let mut fut = coord1.acquire_async_resource_credit(1);
        let Poll::Ready(Ok(mut small_credit)) = Pin::new(&mut fut).poll(&mut cx) else {
            panic!("expected credit");
        };
        let b = batch(1);
        let prepared =
            PreparedWalV8Batch::preflight(&b, crate::pitr::LIVE_WAL_V5_LIMITS, |_| Ok(()))?;
        let plan = WalV8AdmissionPlan {
            commit_ts: b.commit_ts,
            recorded_at: b.recorded_at,
            write_class: prepared.write_class(),
            logical_batch_bytes: prepared.logical_batch_bytes(),
            #[cfg(feature = "bench")]
            operation_count: 1,
            fragment_count: prepared.fragment_count(),
            frame_buffer_bytes: prepared.frame_buffer_bytes(),
            holds_preparation_bytes: false,
        };

        // Foreign coordinator rejected.
        assert!(
            coord2
                .admit_and_publish_with_credit(plan, Some(&mut small_credit), |_| Ok(()))
                .is_err()
        );
        // Insufficient bytes rejected.
        assert!(
            coord1
                .admit_and_publish_with_credit(plan, Some(&mut small_credit), |_| Ok(()))
                .is_err()
        );
        drop(small_credit);
        assert!(coord1.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn batch_credit_respects_fifo_limits_and_revokes_on_terminal_state() -> Result<()> {
        for (tickets, poison) in [(2, false), (3, true)] {
            let coord = coordinator_with_byte_limit(tickets, 8)?;
            #[cfg(feature = "bench")]
            let profile = Arc::new(crate::mem_table::WriteProfile::default());
            #[cfg(feature = "bench")]
            coord.set_hol_diagnostics_profile(profile.clone());
            let held = coord.acquire_resource_credit_blocking(5)?;
            let mut futures = [5, 2, 2, 1].map(|bytes| coord.acquire_async_resource_credit(bytes));
            let mut cx = task::Context::from_waker(task::Waker::noop());
            for f in &mut futures {
                assert!(Pin::new(f).poll(&mut cx).is_pending());
            }
            // Three free bytes cannot bypass the five-byte head.
            assert_eq!(coord.inner.credit_in_use(), (1, 5));
            drop(held);
            // One release grants two. The next request hits either the ticket or byte limit.
            assert_eq!(coord.inner.credit_in_use(), (2, 7));
            assert_eq!(coord.async_credit_waiters_len_for_test(), 2);
            let [head, mut second, third, fourth] = futures;
            let Poll::Ready(Ok(claimed)) = Pin::new(&mut second).poll(&mut cx) else {
                panic!()
            };
            #[cfg(feature = "bench")]
            {
                assert_eq!(
                    profile.wal_v8_credit_grant_batches.load(Ordering::Relaxed),
                    1
                );
                assert_eq!(
                    profile
                        .wal_v8_credit_grant_batch_max
                        .load(Ordering::Relaxed),
                    2
                );
                assert_eq!(
                    profile.wal_v8_credit_unclaimed_sum.load(Ordering::Relaxed),
                    2
                );
                assert_eq!(profile.wal_v8_credit_grant_polls.load(Ordering::Relaxed), 1);
            }
            drop(head);
            assert_eq!(
                coord.inner.credit_in_use(),
                if tickets == 2 { (2, 4) } else { (3, 5) }
            );
            if poison {
                coord.poison();
            } else {
                coord.close();
            }
            assert_eq!(coord.inner.credit_in_use(), (1, 2));
            for mut f in [third, fourth] {
                assert!(matches!(
                    Pin::new(&mut f).poll(&mut cx),
                    Poll::Ready(Err(_))
                ));
            }
            drop(claimed);
            assert_eq!(coord.inner.credit_in_use(), (0, 0));
        }
        Ok(())
    }

    #[test]
    fn unclaimed_credit_grants_are_capped_and_refill_fifo_on_claim_and_cancel() -> Result<()> {
        let coord = coordinator_with_byte_limit(128, 128)?;
        let mut cx = task::Context::from_waker(task::Waker::noop());

        // Fill the entire 128-ticket window and queue 100 async waiters.
        let held: Vec<_> = (0..128)
            .map(|_| coord.acquire_resource_credit_blocking(1))
            .collect::<Result<_>>()?;
        let mut futures: Vec<_> = (0..100)
            .map(|_| coord.acquire_async_resource_credit(1))
            .collect();
        for f in &mut futures {
            assert!(Pin::new(f).poll(&mut cx).is_pending());
        }
        assert_eq!(coord.inner.credit_in_use(), (128, 128));
        assert_eq!(coord.async_credit_waiters_len_for_test(), 100);

        // Releasing all 128 credits grants at most MAX_UNCLAIMED_CREDIT_GRANTS.
        drop(held);
        assert_eq!(
            coord.inner.credit_sync.state.lock().grants.len(),
            MAX_UNCLAIMED_CREDIT_GRANTS
        );
        assert_eq!(
            coord.async_credit_waiters_len_for_test(),
            100 - MAX_UNCLAIMED_CREDIT_GRANTS
        );
        assert_eq!(
            coord.inner.credit_in_use(),
            (
                MAX_UNCLAIMED_CREDIT_GRANTS,
                MAX_UNCLAIMED_CREDIT_GRANTS as u64
            )
        );

        // Cancelling 10 granted futures promotes 10 more FIFO waiters.
        drop(futures.drain(..10));
        assert_eq!(
            coord.inner.credit_sync.state.lock().grants.len(),
            MAX_UNCLAIMED_CREDIT_GRANTS
        );
        assert_eq!(
            coord.async_credit_waiters_len_for_test(),
            90 - MAX_UNCLAIMED_CREDIT_GRANTS
        );
        assert_eq!(
            coord.inner.credit_in_use(),
            (
                MAX_UNCLAIMED_CREDIT_GRANTS,
                MAX_UNCLAIMED_CREDIT_GRANTS as u64
            )
        );

        // Polling all remaining 90 futures in FIFO order resolves every one.
        let mut claimed = Vec::with_capacity(90);
        for mut f in futures {
            let Poll::Ready(Ok(credit)) = Pin::new(&mut f).poll(&mut cx) else {
                panic!("expected queued future to become ready in FIFO order");
            };
            claimed.push(credit);
        }
        assert!(coord.inner.credit_sync.state.lock().grants.is_empty());
        assert_eq!(coord.async_credit_waiters_len_for_test(), 0);
        assert_eq!(coord.inner.credit_in_use(), (90, 90));
        drop(claimed);
        assert_eq!(coord.inner.credit_in_use(), (0, 0));

        // Closing while grants are capped drains both grants and remaining waiters.
        let held: Vec<_> = (0..128)
            .map(|_| coord.acquire_resource_credit_blocking(1))
            .collect::<Result<_>>()?;
        let mut futures: Vec<_> = (0..100)
            .map(|_| coord.acquire_async_resource_credit(1))
            .collect();
        for f in &mut futures {
            assert!(Pin::new(f).poll(&mut cx).is_pending());
        }
        drop(held);
        assert_eq!(
            coord.inner.credit_sync.state.lock().grants.len(),
            MAX_UNCLAIMED_CREDIT_GRANTS
        );
        assert_eq!(
            coord.async_credit_waiters_len_for_test(),
            100 - MAX_UNCLAIMED_CREDIT_GRANTS
        );

        coord.close();
        assert!(coord.inner.credit_sync.state.lock().grants.is_empty());
        assert_eq!(coord.async_credit_waiters_len_for_test(), 0);
        assert_eq!(coord.inner.credit_in_use(), (0, 0));
        for mut f in futures {
            let Poll::Ready(Err(err)) = Pin::new(&mut f).poll(&mut cx) else {
                panic!("expected closed coordinator error");
            };
            assert!(
                err.downcast_ref::<WalV8CoordinatorClosedError>().is_some(),
                "expected WalV8CoordinatorClosedError, got {err:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn async_resource_credit_fifo_out_of_order_poll_and_remaining_tickets() -> Result<()> {
        let coord = coordinator_with_limits(2, 64 * 1024, MAX_WAL_FILE_SIZE)?;
        assert_eq!(coord.remaining_inflight_tickets(), 2);
        assert_eq!(coord.reserved_credit_tickets(), 0);

        let probe0 = AsyncWakeProbe::new(&coord);
        let waker0: task::Waker = Arc::clone(&probe0).into();
        let mut cx0 = task::Context::from_waker(&waker0);
        let probe1 = AsyncWakeProbe::new(&coord);
        let waker1: task::Waker = Arc::clone(&probe1).into();
        let mut cx1 = task::Context::from_waker(&waker1);
        let probe2 = AsyncWakeProbe::new(&coord);
        let waker2: task::Waker = Arc::clone(&probe2).into();
        let mut cx2 = task::Context::from_waker(&waker2);

        // Occupy both ticket slots with async credits.
        let mut f0a = coord.acquire_async_resource_credit(4096);
        let mut f0b = coord.acquire_async_resource_credit(4096);
        let Poll::Ready(Ok(c0a)) = Pin::new(&mut f0a).poll(&mut cx0) else {
            panic!("expected c0a ready");
        };
        let Poll::Ready(Ok(c0b)) = Pin::new(&mut f0b).poll(&mut cx0) else {
            panic!("expected c0b ready");
        };
        assert_eq!(coord.reserved_credit_tickets(), 2);
        assert_eq!(coord.remaining_inflight_tickets(), 0);

        // Queue W1 and W2 in FIFO order.
        let mut f1 = coord.acquire_async_resource_credit(4096);
        let mut f2 = coord.acquire_async_resource_credit(4096);
        assert!(matches!(Pin::new(&mut f1).poll(&mut cx1), Poll::Pending));
        assert!(matches!(Pin::new(&mut f2).poll(&mut cx2), Poll::Pending));

        drop(c0a);
        assert_eq!(probe1.count(), 1);
        assert_eq!(probe2.count(), 0);
        drop(c0b);
        assert_eq!(probe2.count(), 1);
        assert_eq!(coord.remaining_inflight_tickets(), 0);

        // FIFO authorization allows the second task to resume first.
        let Poll::Ready(Ok(c2)) = Pin::new(&mut f2).poll(&mut cx2) else {
            panic!()
        };
        let Poll::Ready(Ok(c1)) = Pin::new(&mut f1).poll(&mut cx1) else {
            panic!()
        };
        assert_eq!(coord.reserved_credit_tickets(), 2);
        assert_eq!(coord.remaining_inflight_tickets(), 0);

        drop(c1);
        drop(c2);
        assert_eq!(coord.reserved_credit_tickets(), 0);
        assert_eq!(coord.remaining_inflight_tickets(), 2);
        assert!(coord.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn fitting_blocking_credit_waits_behind_larger_async_head() -> Result<()> {
        let c = coordinator_with_byte_limit(2, 8)?;
        let prep = c.reserve_preparation(5)?;
        let mut head = c.acquire_async_resource_credit(5);
        let mut cx = task::Context::from_waker(task::Waker::noop());
        assert!(Pin::new(&mut head).poll(&mut cx).is_pending());
        {
            let mut credit = c.inner.lock_credit_state();
            let err = c
                .inner
                .try_blocking_credit(&mut credit, 2, &mut None, true)
                .unwrap_err();
            assert!(err.to_string().contains("buffer reservation is full"));
        }
        let other = c.clone();
        let writer = std::thread::spawn(move || other.acquire_resource_credit_blocking(2));
        let deadline = Instant::now() + Duration::from_secs(2);
        while c.inner.credit_sync.state.lock().waiters.len() != 2 {
            assert!(
                !writer.is_finished(),
                "fitting request failed or bypassed the FIFO"
            );
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert_eq!(c.inner.credit_in_use(), (0, 5));
        drop(prep);
        let blocking = writer.join().unwrap()?;
        assert_eq!(c.inner.credit_in_use(), (2, 7));
        let Poll::Ready(Ok(first)) = Pin::new(&mut head).poll(&mut cx) else {
            panic!()
        };
        drop((blocking, first));
        assert_eq!(c.inner.credit_in_use(), (0, 0));
        Ok(())
    }

    #[test]
    fn async_resource_credit_blocking_fails_instead_of_waiting_forever_when_preparation_fills_window()
    -> Result<()> {
        let coord = coordinator_with_limits(4, 4096, MAX_WAL_FILE_SIZE)?;
        let prep = coord.reserve_preparation(1024)?;

        let err = match coord.acquire_resource_credit_blocking(3500) {
            Ok(_) => {
                panic!("blocking credit must fail when preparation prevents fitting in window")
            }
            Err(err) => err,
        };
        assert!(
            err.to_string()
                .contains("v8 Parallel buffer reservation is full"),
            "unexpected error: {err:#}"
        );

        let probe = AsyncWakeProbe::new(&coord);
        let waker: task::Waker = Arc::clone(&probe).into();
        let mut cx = task::Context::from_waker(&waker);
        let mut fut = coord.acquire_async_resource_credit(3500);
        assert!(matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending));

        drop(prep);
        assert_eq!(probe.count(), 1);
        let Poll::Ready(Ok(async_credit)) = Pin::new(&mut fut).poll(&mut cx) else {
            panic!("expected async credit ready after preparation reservation dropped");
        };
        drop(async_credit);

        let sync_credit = coord.acquire_resource_credit_blocking(3500)?;
        drop(sync_credit);
        assert!(coord.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn async_resource_credit_preparation_draws_from_own_credit_and_does_not_double_charge()
    -> Result<()> {
        // Case 1: Solo batch transfers preparation bytes from its own credit so total
        // reserved bytes stay unchanged while the preparation index remains charged.
        let coord = coordinator_with_limits(4, 4096, MAX_WAL_FILE_SIZE)?;
        let mut credit = coord.acquire_resource_credit_blocking(3500)?;
        let prep = coord.reserve_preparation_with_credit(1024, Some(&mut credit))?;
        assert_eq!(credit.bytes, 2476);
        assert_eq!(coord.inner.credit_bytes_in_use(), 3500);
        {
            let state = coord.inner.state.lock();
            assert_eq!(state.resources.reserved_preparation_bytes, 1024);
        }
        drop(prep);
        assert_eq!(coord.inner.credit_bytes_in_use(), 2476);
        {
            let state = coord.inner.state.lock();
            assert_eq!(state.resources.reserved_preparation_bytes, 0);
        }
        drop(credit);
        assert!(coord.is_quiescent_for_demotion());

        // Case 2: Two concurrent credited batches filling the 65536-byte window.
        let coord2 = coordinator_with_limits(4, 65536, MAX_WAL_FILE_SIZE)?;
        let mut credit_a = coord2.acquire_resource_credit_blocking(28512)?;
        let credit_b = coord2.acquire_resource_credit_blocking(37024)?;
        let prep_a = coord2.reserve_preparation_with_credit(48, Some(&mut credit_a))?;
        assert_eq!(credit_a.bytes, 28464);
        assert_eq!(coord2.inner.credit_bytes_in_use(), 28512 + 37024);
        {
            let state = coord2.inner.state.lock();
            assert_eq!(state.resources.reserved_preparation_bytes, 48);
        }
        drop(prep_a);
        drop(credit_a);
        drop(credit_b);
        assert!(coord2.is_quiescent_for_demotion());

        // Case 3: When another credit occupies the remaining window and the excess index
        // above the caller's own credit overflows the window, preparation fails consistently.
        let coord3 = coordinator_with_limits(4, 4096, MAX_WAL_FILE_SIZE)?;
        let mut credit3 = coord3.acquire_resource_credit_blocking(3000)?;
        let credit3_other = coord3.acquire_resource_credit_blocking(1000)?;
        let err = match coord3.reserve_preparation_with_credit(3500, Some(&mut credit3)) {
            Ok(_) => panic!("excess preparation above credit that overflows window must fail"),
            Err(err) => err,
        };
        assert!(
            err.to_string()
                .contains("v8 preparation reservation window is full"),
            "unexpected error: {err:#}"
        );
        assert_eq!(credit3.bytes, 3000);
        drop(credit3);
        drop(credit3_other);
        assert!(coord3.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn async_resource_credit_two_sync_batches_competing_for_minimal_byte_window_no_deadlock()
    -> Result<()> {
        struct CreditPublisher<'a> {
            coord: &'a WalV8ParallelCoordinator,
            credit: parking_lot::Mutex<Option<&'a mut WalV8AsyncResourceCredit>>,
        }
        impl WalV8AdmissionPublisher for CreditPublisher<'_> {
            type Guard = WalV8ParallelAdmissionGuard;

            fn admit_and_publish(
                &self,
                plan: WalV8AdmissionPlan,
            ) -> Result<(WalV8BatchAssignment, Self::Guard)> {
                self.admit_and_publish_with(plan, |_| Ok(()))
            }

            fn admit_and_publish_with<F>(
                &self,
                plan: WalV8AdmissionPlan,
                register: F,
            ) -> Result<(WalV8BatchAssignment, Self::Guard)>
            where
                F: FnOnce(WalV8BatchAssignment) -> Result<()>,
            {
                let credit = self.credit.lock().take();
                self.coord
                    .admit_and_publish_with_credit(plan, credit, register)
            }
        }

        let coord = Arc::new(coordinator_with_limits(4, 64 * 1024, MAX_WAL_FILE_SIZE)?);
        let b = batch(1);
        let prepared_sample =
            PreparedWalV8Batch::preflight(&b, crate::pitr::LIVE_WAL_V5_LIMITS, |_| Ok(()))?;
        let admit_bytes = u64::try_from(
            prepared_sample.logical_batch_bytes() + prepared_sample.frame_buffer_bytes(),
        )?;
        assert!(admit_bytes <= 56 * 1024);

        let barrier = Arc::new(std::sync::Barrier::new(2));
        let admit_lock = Arc::new(parking_lot::Mutex::new(()));
        let next_ts = Arc::new(AtomicU64::new(1));
        let frontier_lock = Arc::new(parking_lot::Mutex::new(()));
        let mut handles = Vec::new();
        for _ in 0..2usize {
            let coord = Arc::clone(&coord);
            let barrier = Arc::clone(&barrier);
            let admit_lock = Arc::clone(&admit_lock);
            let next_ts = Arc::clone(&next_ts);
            let frontier_lock = Arc::clone(&frontier_lock);
            handles.push(std::thread::spawn(move || -> Result<()> {
                barrier.wait();
                let mut credit = coord.acquire_resource_credit_blocking(64 * 1024)?;
                let prep = coord.reserve_preparation_with_credit(8 * 1024, Some(&mut credit))?;
                let mut enc = {
                    let _admit_guard = admit_lock.lock();
                    let ts = next_ts.fetch_add(1, Ordering::Relaxed);
                    let b = batch(ts);
                    let p =
                        PreparedWalV8Batch::preflight(&b, crate::pitr::LIVE_WAL_V5_LIMITS, |_| {
                            Ok(prep)
                        })?;
                    let publisher = CreditPublisher {
                        coord: &coord,
                        credit: parking_lot::Mutex::new(Some(&mut credit)),
                    };
                    let admitted = p.admit(&publisher)?;
                    drop(_admit_guard);
                    admitted.encode()?
                };
                mark_producer_ready(&mut enc, &coord, true)?;
                let _frontier_guard = frontier_lock.lock();
                let res = coord.reserve_frontier(enc.assignment().segment_ticket + 1)?;
                coord.publish_durable_frontier(res)?;
                enc.disarm_after_durable();
                Ok(())
            }));
        }

        for handle in handles {
            handle.join().unwrap()?;
        }
        assert!(coord.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn async_resource_credit_blocking_oversized_total_demand_fails_immediately() -> Result<()> {
        let coord = coordinator_with_limits(4, 64 * 1024, MAX_WAL_FILE_SIZE)?;
        let err = match coord.acquire_resource_credit_blocking(64 * 1024 + 1) {
            Ok(_) => panic!("oversized total demand must fail immediately"),
            Err(err) => err,
        };
        assert!(
            err.to_string()
                .contains("v8 Parallel batch exceeds the configured byte window"),
            "unexpected error: {err:#}"
        );
        assert!(coord.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn async_resource_credit_full_lifecycle_accounting_credit_prep_admit_encode_retire()
    -> Result<()> {
        struct CreditPublisher<'a> {
            coord: &'a WalV8ParallelCoordinator,
            credit: parking_lot::Mutex<Option<&'a mut WalV8AsyncResourceCredit>>,
        }
        impl WalV8AdmissionPublisher for CreditPublisher<'_> {
            type Guard = WalV8ParallelAdmissionGuard;

            fn admit_and_publish(
                &self,
                plan: WalV8AdmissionPlan,
            ) -> Result<(WalV8BatchAssignment, Self::Guard)> {
                self.admit_and_publish_with(plan, |_| Ok(()))
            }

            fn admit_and_publish_with<F>(
                &self,
                plan: WalV8AdmissionPlan,
                register: F,
            ) -> Result<(WalV8BatchAssignment, Self::Guard)>
            where
                F: FnOnce(WalV8BatchAssignment) -> Result<()>,
            {
                let credit = self.credit.lock().take();
                self.coord
                    .admit_and_publish_with_credit(plan, credit, register)
            }
        }

        let coord = coordinator_with_limits(4, 64 * 1024, MAX_WAL_FILE_SIZE)?;
        let b = batch(1);
        let p_sample =
            PreparedWalV8Batch::preflight(&b, crate::pitr::LIVE_WAL_V5_LIMITS, |_| Ok(()))?;
        let admit_bytes =
            u64::try_from(p_sample.logical_batch_bytes() + p_sample.frame_buffer_bytes())?;
        let prep_bytes = 1024_u64;

        // 1. Acquire complete credit (admit + prep).
        let mut credit = coord.acquire_resource_credit_blocking(admit_bytes + prep_bytes)?;
        assert_eq!(coord.inner.credit_bytes_in_use(), admit_bytes + prep_bytes);
        {
            let state = coord.inner.state.lock();
            assert_eq!(state.resources.reserved_preparation_bytes, 0);
            assert_eq!(state.resources.reserved_bytes, 0);
        }

        // 2. Prepare: transfer prep_bytes from credit into reserved_preparation_bytes.
        let p = PreparedWalV8Batch::preflight(&b, crate::pitr::LIVE_WAL_V5_LIMITS, |_| {
            coord.reserve_preparation_with_credit(prep_bytes, Some(&mut credit))
        })?;
        assert_eq!(coord.inner.credit_bytes_in_use(), admit_bytes + prep_bytes);
        {
            let state = coord.inner.state.lock();
            assert_eq!(state.resources.reserved_preparation_bytes, prep_bytes);
            assert_eq!(state.resources.reserved_bytes, 0);
        }

        // 3. Admit: transfer remaining credit into reserved_bytes while prep stays charged.
        let publisher = CreditPublisher {
            coord: &coord,
            credit: parking_lot::Mutex::new(Some(&mut credit)),
        };
        let admitted = p.admit(&publisher)?;
        assert_eq!(coord.inner.credit_bytes_in_use(), admit_bytes + prep_bytes);
        {
            let state = coord.inner.state.lock();
            assert_eq!(state.resources.reserved_preparation_bytes, prep_bytes);
            assert_eq!(state.resources.reserved_bytes, admit_bytes);
        }

        // 4. Encode completes: encode() drops the preparation reservation.
        let mut enc = admitted.encode()?;
        assert_eq!(coord.inner.credit_bytes_in_use(), admit_bytes);
        {
            let state = coord.inner.state.lock();
            assert_eq!(state.resources.reserved_preparation_bytes, 0);
            assert_eq!(state.resources.reserved_bytes, admit_bytes);
        }

        // 5. Durable retirement: all reserved bytes return to zero.
        mark_producer_ready(&mut enc, &coord, true)?;
        let res = coord.reserve_frontier(1)?;
        coord.publish_durable_frontier(res)?;
        enc.disarm_after_durable();
        assert_eq!(coord.inner.credit_bytes_in_use(), 0);
        assert_eq!(coord.inner.credit_tickets_in_use(), 0);
        {
            let state = coord.inner.state.lock();
            assert_eq!(state.resources.reserved_preparation_bytes, 0);
            assert_eq!(state.resources.reserved_bytes, 0);
        }
        assert!(coord.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn lockfree_uncontended_credit_fast_path_and_drop_no_leak() -> Result<()> {
        let coord = coordinator_with_limits(4, 16 * 1024, MAX_WAL_FILE_SIZE)?;
        let c1 = coord.acquire_resource_credit_blocking(4096)?;
        let c2 = coord.acquire_resource_credit_blocking(4096)?;
        assert_eq!(coord.inner.credit_tickets_in_use(), 2);
        assert_eq!(coord.inner.credit_bytes_in_use(), 8192);
        assert_eq!(
            coord.inner.credit_waiters_pending.load(Ordering::Acquire),
            0
        );
        drop(c1);
        drop(c2);
        assert_eq!(coord.inner.credit_tickets_in_use(), 0);
        assert_eq!(coord.inner.credit_bytes_in_use(), 0);
        assert!(coord.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn contended_async_credit_fifo_wakeup_and_close_race() -> Result<()> {
        let coord = coordinator_with_limits(1, 8192, MAX_WAL_FILE_SIZE)?;
        let held = coord.acquire_resource_credit_blocking(4096)?;
        let w1_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let w2_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let w1 = counting_waker(Arc::clone(&w1_count), Arc::downgrade(&coord.inner));
        let w2 = counting_waker(Arc::clone(&w2_count), Arc::downgrade(&coord.inner));

        let mut f1 = coord.acquire_async_resource_credit(4096);
        let mut f2 = coord.acquire_async_resource_credit(4096);
        assert!(
            Pin::new(&mut f1)
                .poll(&mut task::Context::from_waker(&w1))
                .is_pending()
        );
        assert!(
            Pin::new(&mut f2)
                .poll(&mut task::Context::from_waker(&w2))
                .is_pending()
        );
        assert_eq!(
            coord.inner.credit_waiters_pending.load(Ordering::Acquire),
            2
        );

        drop(held);
        assert!(w1_count.load(Ordering::Acquire) > 0);
        assert_eq!(w2_count.load(Ordering::Acquire), 0);

        let task::Poll::Ready(Ok(held2)) =
            Pin::new(&mut f1).poll(&mut task::Context::from_waker(&w1))
        else {
            panic!("FIFO head must acquire credit after release");
        };
        assert_eq!(
            coord.inner.credit_waiters_pending.load(Ordering::Acquire),
            1
        );

        coord.close();
        assert!(w2_count.load(Ordering::Acquire) > 0);
        let task::Poll::Ready(Err(err)) =
            Pin::new(&mut f2).poll(&mut task::Context::from_waker(&w2))
        else {
            panic!("closed coordinator must fail waiting credit future");
        };
        assert!(err.downcast_ref::<WalV8CoordinatorClosedError>().is_some());
        assert_eq!(
            coord.inner.credit_waiters_pending.load(Ordering::Acquire),
            0
        );
        drop(held2);
        assert_eq!(coord.inner.credit_tickets_in_use(), 0);
        assert_eq!(coord.inner.credit_bytes_in_use(), 0);
        Ok(())
    }

    #[test]
    fn mixed_byte_size_credit_contention_no_lost_wakeup() -> Result<()> {
        // Window allows 4 tickets and 8192 bytes.
        // Holding 6000 bytes leaves 2192 bytes free: a 4096-byte waiter must not
        // transiently reserve a ticket and drop it without waking a 1024-byte waiter,
        // and once the 6000-byte holder drops, the 4096-byte waiter must wake and succeed.
        let coord = coordinator_with_limits(4, 8192, MAX_WAL_FILE_SIZE)?;
        let large_held = coord.acquire_resource_credit_blocking(6000)?;
        let coord_clone = coord.clone();
        let small_thread = std::thread::spawn(move || -> Result<()> {
            for _ in 0..16 {
                let credit = coord_clone.acquire_resource_credit_blocking(1024)?;
                std::thread::yield_now();
                drop(credit);
            }
            Ok(())
        });
        let coord_large = coord.clone();
        let large_waiter =
            std::thread::spawn(move || coord_large.acquire_resource_credit_blocking(4096));

        std::thread::sleep(Duration::from_millis(5));
        drop(large_held);

        let acquired_large = large_waiter.join().expect("large waiter panicked")?;
        drop(acquired_large);
        small_thread.join().expect("small waiter panicked")?;

        assert_eq!(coord.inner.credit_tickets_in_use(), 0);
        assert_eq!(coord.inner.credit_bytes_in_use(), 0);
        assert!(coord.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn blocking_credit_progresses_inside_continuous_async_backlog() -> Result<()> {
        let c = coordinator_with_byte_limit(1, 8)?;
        let held = c.acquire_resource_credit_blocking(8)?;
        let mut cx = task::Context::from_waker(task::Waker::noop());
        let mut older = c.acquire_async_resource_credit(8);
        assert!(Pin::new(&mut older).poll(&mut cx).is_pending());
        let other = c.clone();
        let (send, recv) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            send.send(other.acquire_resource_credit_blocking(8))
                .unwrap()
        });
        let deadline = Instant::now() + Duration::from_secs(2);
        while c.inner.credit_sync.state.lock().waiters.len() != 2 {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        let mut backlog = Vec::new();
        for _ in 0..16 {
            let mut f = c.acquire_async_resource_credit(1);
            assert!(Pin::new(&mut f).poll(&mut cx).is_pending());
            backlog.push(f);
        }
        drop(held);
        let Poll::Ready(Ok(first)) = Pin::new(&mut older).poll(&mut cx) else {
            panic!()
        };
        drop(first);
        let blocking = recv.recv_timeout(Duration::from_secs(2))??;
        writer.join().unwrap();
        assert_eq!(c.async_credit_waiters_len_for_test(), 16);
        drop(blocking);
        for mut f in backlog {
            assert!(matches!(Pin::new(&mut f).poll(&mut cx), Poll::Ready(Ok(_))));
        }
        assert_eq!(c.inner.credit_in_use(), (0, 0));
        Ok(())
    }

    #[test]
    fn stalled_blocking_credit_wakes_when_last_ticket_releases() -> Result<()> {
        let c = coordinator_with_byte_limit(2, 8)?;
        let held = c.acquire_resource_credit_blocking(4)?;
        let prep = c.reserve_preparation(4)?;
        let other = c.clone();
        let (send, recv) = std::sync::mpsc::channel();
        let waiter = std::thread::spawn(move || {
            send.send(other.acquire_resource_credit_blocking(5))
                .unwrap();
        });
        let deadline = Instant::now() + Duration::from_secs(2);
        while c.inner.credit_sync.state.lock().waiters.len() != 1 {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        drop(held);
        let Err(err) = recv
            .recv_timeout(Duration::from_secs(2))
            .expect("stalled blocking credit waiter must wake when last ticket releases")
        else {
            panic!("request exceeding remaining free bytes with zero tickets must fail");
        };
        assert!(
            err.to_string().contains("buffer reservation is full"),
            "unexpected error: {err:#}"
        );
        waiter.join().unwrap();
        drop(prep);
        assert_eq!(c.inner.credit_in_use(), (0, 0));
        Ok(())
    }

    #[test]
    fn mixed_sync_and_async_credit_waiters_stress() -> Result<()> {
        let coord = coordinator_with_limits(2, 8192, MAX_WAL_FILE_SIZE)?;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;

        let mut sync_handles = Vec::new();
        for tid in 0..4 {
            let coord_sync = coord.clone();
            sync_handles.push(std::thread::spawn(move || -> Result<()> {
                let bytes = if tid % 2 == 0 { 2048 } else { 4096 };
                for _ in 0..25 {
                    let credit = coord_sync.acquire_resource_credit_blocking(bytes)?;
                    std::thread::yield_now();
                    drop(credit);
                }
                Ok(())
            }));
        }

        rt.block_on(async {
            let mut async_handles = Vec::new();
            for tid in 0..4 {
                let coord_async = coord.clone();
                async_handles.push(tokio::spawn(async move {
                    let bytes = if tid % 2 == 0 { 2048 } else { 4096 };
                    for _ in 0..25 {
                        let credit = coord_async
                            .acquire_async_resource_credit(bytes)
                            .await
                            .unwrap();
                        tokio::task::yield_now().await;
                        drop(credit);
                    }
                }));
            }
            for handle in async_handles {
                handle.await.unwrap();
            }
        });

        for handle in sync_handles {
            handle.join().expect("sync credit thread panicked")?;
        }

        assert_eq!(coord.inner.credit_tickets_in_use(), 0);
        assert_eq!(coord.inner.credit_bytes_in_use(), 0);
        assert_eq!(
            coord.inner.credit_waiters_pending.load(Ordering::Acquire),
            0
        );
        assert!(coord.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn concurrent_credit_waiters_wake_on_close_and_poison() -> Result<()> {
        // Case 1: close() wakes both sync and async waiters.
        let coord = coordinator_with_limits(1, 8192, MAX_WAL_FILE_SIZE)?;
        let held = coord.acquire_resource_credit_blocking(4096)?;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;

        let coord_sync = coord.clone();
        let sync_handle =
            std::thread::spawn(move || coord_sync.acquire_resource_credit_blocking(4096));

        let coord_async = coord.clone();
        rt.block_on(async move {
            let async_task =
                tokio::spawn(async move { coord_async.acquire_async_resource_credit(4096).await });
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(5));
            coord.close();
            drop(held);
            let Err(err) = async_task.await.unwrap() else {
                panic!("closed coordinator must fail async credit waiter");
            };
            assert!(err.downcast_ref::<WalV8CoordinatorClosedError>().is_some());
            assert_eq!(coord.inner.credit_tickets_in_use(), 0);
            assert_eq!(coord.inner.credit_bytes_in_use(), 0);
        });
        let Err(sync_err) = sync_handle.join().expect("sync close waiter panicked") else {
            panic!("closed coordinator must fail sync credit waiter");
        };
        assert!(
            sync_err
                .downcast_ref::<WalV8CoordinatorClosedError>()
                .is_some()
        );

        // Case 2: poison() wakes both sync and async waiters.
        let coord_p = coordinator_with_limits(1, 8192, MAX_WAL_FILE_SIZE)?;
        let held_p = coord_p.acquire_resource_credit_blocking(4096)?;
        let coord_p_sync = coord_p.clone();
        let sync_p_handle =
            std::thread::spawn(move || coord_p_sync.acquire_resource_credit_blocking(4096));
        let coord_p_async = coord_p.clone();
        rt.block_on(async move {
            let async_task =
                tokio::spawn(
                    async move { coord_p_async.acquire_async_resource_credit(4096).await },
                );
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(5));
            coord_p.poison();
            drop(held_p);
            let Err(err) = async_task.await.unwrap() else {
                panic!("poisoned coordinator must fail async credit waiter");
            };
            assert!(err.to_string().contains("poisoned"));
            assert_eq!(coord_p.inner.credit_tickets_in_use(), 0);
            assert_eq!(coord_p.inner.credit_bytes_in_use(), 0);
        });
        let Err(sync_p_err) = sync_p_handle.join().expect("sync poison waiter panicked") else {
            panic!("poisoned coordinator must fail sync credit waiter");
        };
        assert!(sync_p_err.to_string().contains("poisoned"));
        Ok(())
    }

    #[test]
    fn coordinator_rejects_window_exceeding_packed_credit_capacity() {
        let Err(ticket_err) =
            coordinator_with_limits(MAX_PACKED_CREDIT_TICKETS + 1, 8192, MAX_WAL_FILE_SIZE)
        else {
            panic!("ticket window above MAX_PACKED_CREDIT_TICKETS must fail");
        };
        assert!(
            ticket_err
                .to_string()
                .contains("ticket window exceeds packed credit capacity")
        );

        let Err(byte_err) =
            coordinator_with_limits(4, MAX_PACKED_CREDIT_BYTES + 1, MAX_WAL_FILE_SIZE)
        else {
            panic!("byte window above MAX_PACKED_CREDIT_BYTES must fail");
        };
        assert!(
            byte_err
                .to_string()
                .contains("byte window exceeds packed credit capacity")
        );
    }

    #[test]
    fn cursor_coordinator_admits_and_retires_512_inflight_tickets() -> Result<()> {
        let coordinator = coordinator_with_progress_mode(512, 0, WalV8ProgressMode::Cursor)?;
        assert_eq!(coordinator.max_inflight_tickets(), 512);

        let mut encoded_batches = Vec::with_capacity(512);
        for seq in 1..=512_u64 {
            let b = batch(seq * 10);
            let mut encoded = admit(&b, &coordinator)?.encode()?;
            mark_producer_ready(&mut encoded, &coordinator, false)?;
            encoded_batches.push(encoded);
        }

        let mut driver = coordinator
            .acquire_durability_driver(512)?
            .context("test driver was not elected")?;
        let completed_groups: Vec<WalV8CompletedGroupEvent> = (0..512_u64)
            .map(|ticket| WalV8CompletedGroupEvent {
                group_id: ticket,
                tickets: ticket..(ticket + 1),
                write_count: 1,
                write_bytes: 4096,
                #[cfg(feature = "bench")]
                completion_observed_at: None,
            })
            .collect();
        coordinator.advance_and_snapshot(&driver, &completed_groups, false)?;
        let frontier = coordinator.reserve_frontier(512)?;
        coordinator.publish_durable_frontier(frontier)?;
        driver.complete();
        for encoded in &mut encoded_batches {
            encoded.disarm_after_durable();
        }
        assert_eq!(coordinator.durable_ticket_end(), 512);

        let wrap_batch = batch(5130);
        let mut wrap_encoded = admit(&wrap_batch, &coordinator)?.encode()?;
        assert_eq!(wrap_encoded.assignment().segment_ticket, 512);
        wrap_encoded.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn cursor_coordinator_admits_and_retires_1024_inflight_tickets() -> Result<()> {
        let coordinator = coordinator_with_progress_mode(1024, 0, WalV8ProgressMode::Cursor)?;
        assert_eq!(coordinator.max_inflight_tickets(), 1024);

        let mut encoded_batches = Vec::with_capacity(1024);
        for seq in 1..=1024_u64 {
            let b = batch(seq * 10);
            let mut encoded = admit(&b, &coordinator)?.encode()?;
            mark_producer_ready(&mut encoded, &coordinator, false)?;
            encoded_batches.push(encoded);
        }

        let mut driver = coordinator
            .acquire_durability_driver(1024)?
            .context("test driver was not elected")?;
        let completed_groups: Vec<WalV8CompletedGroupEvent> = (0..1024_u64)
            .map(|ticket| WalV8CompletedGroupEvent {
                group_id: ticket,
                tickets: ticket..(ticket + 1),
                write_count: 1,
                write_bytes: 4096,
                #[cfg(feature = "bench")]
                completion_observed_at: None,
            })
            .collect();
        coordinator.advance_and_snapshot(&driver, &completed_groups, false)?;
        let frontier = coordinator.reserve_frontier(1024)?;
        coordinator.publish_durable_frontier(frontier)?;
        driver.complete();
        for encoded in &mut encoded_batches {
            encoded.disarm_after_durable();
        }
        assert_eq!(coordinator.durable_ticket_end(), 1024);

        let wrap_batch = batch(10250);
        let mut wrap_encoded = admit(&wrap_batch, &coordinator)?.encode()?;
        assert_eq!(wrap_encoded.assignment().segment_ticket, 1024);
        wrap_encoded.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn v8_uncredited_admission_without_preparation_bytes_waits_behind_oversized_head() -> Result<()>
    {
        let b = batch(1);
        let prepared =
            PreparedWalV8Batch::preflight(&b, crate::pitr::LIVE_WAL_V5_LIMITS, |_| Ok(()))?;
        let reserved_bytes =
            u64::try_from(prepared.logical_batch_bytes() + prepared.frame_buffer_bytes())?;
        let coord = coordinator_with_byte_limit(2, reserved_bytes * 2)?;

        let prep = coord.reserve_preparation(reserved_bytes)?;
        let waker = task::Waker::noop();
        let mut head_fut = coord.acquire_async_resource_credit(reserved_bytes + 1);
        assert!(
            matches!(
                Pin::new(&mut head_fut).poll(&mut task::Context::from_waker(waker)),
                Poll::Pending
            ),
            "head credit request must wait while preparation holds half the window"
        );

        let plan = WalV8AdmissionPlan {
            commit_ts: b.commit_ts,
            recorded_at: b.recorded_at,
            write_class: prepared.write_class(),
            logical_batch_bytes: prepared.logical_batch_bytes(),
            #[cfg(feature = "bench")]
            operation_count: 1,
            fragment_count: prepared.fragment_count(),
            frame_buffer_bytes: prepared.frame_buffer_bytes(),
            holds_preparation_bytes: false,
        };
        let coord_bg = coord.clone();
        let handle = std::thread::spawn(move || {
            coord_bg.admit_and_publish_with_credit(plan, None, |_| Ok(()))
        });

        let deadline = Instant::now() + Duration::from_secs(5);
        while coord.inner.credit_sync.state.lock().waiters.len() < 2 {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for uncredited admission to queue behind head"
            );
            std::thread::yield_now();
        }
        assert!(
            !handle.is_finished(),
            "zero-prep-byte uncredited admission must wait in FIFO behind oversized head"
        );

        drop(prep);
        let Poll::Ready(Ok(head_credit)) =
            Pin::new(&mut head_fut).poll(&mut task::Context::from_waker(waker))
        else {
            panic!("expected oversized head credit after dropping preparation reservation");
        };
        drop(head_credit);

        let (assignment, guard) = handle
            .join()
            .map_err(|_| anyhow::anyhow!("uncredited admission thread panicked"))??;
        assert_eq!(assignment.segment_ticket, 0);
        let mut encoded = prepared
            .admit_with_preassigned(assignment, guard)?
            .encode()?;
        mark_producer_ready(&mut encoded, &coord, true)?;
        let res = coord.reserve_frontier(1)?;
        coord.publish_durable_frontier(res)?;
        encoded.disarm_after_durable();
        assert!(!coord.is_poisoned());
        assert!(coord.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn v8_uncredited_admission_with_preparation_bytes_fails_fast_behind_oversized_head()
    -> Result<()> {
        let b = batch(1);
        let prepared =
            PreparedWalV8Batch::preflight(&b, crate::pitr::LIVE_WAL_V5_LIMITS, |_| Ok(()))?;
        let reserved_bytes =
            u64::try_from(prepared.logical_batch_bytes() + prepared.frame_buffer_bytes())?;
        let coord = coordinator_with_byte_limit(2, reserved_bytes * 2)?;

        let prep = coord.reserve_preparation(reserved_bytes)?;
        let waker = task::Waker::noop();
        let mut head_fut = coord.acquire_async_resource_credit(reserved_bytes + 1);
        assert!(
            matches!(
                Pin::new(&mut head_fut).poll(&mut task::Context::from_waker(waker)),
                Poll::Pending
            ),
            "head credit request must wait while preparation holds half the window"
        );

        let plan = WalV8AdmissionPlan {
            commit_ts: b.commit_ts,
            recorded_at: b.recorded_at,
            write_class: prepared.write_class(),
            logical_batch_bytes: prepared.logical_batch_bytes(),
            #[cfg(feature = "bench")]
            operation_count: 1,
            fragment_count: prepared.fragment_count(),
            frame_buffer_bytes: prepared.frame_buffer_bytes(),
            holds_preparation_bytes: true,
        };
        let Err(err) = coord.admit_and_publish_with_credit(plan, None, |_| Ok(())) else {
            panic!("uncredited admission holding preparation bytes must fail fast");
        };
        assert!(
            err.to_string()
                .contains("v8 Parallel buffer reservation is full"),
            "unexpected error: {err}"
        );

        drop(head_fut);
        drop(prep);
        assert!(coord.is_quiescent_for_demotion());
        Ok(())
    }

    #[test]
    fn three_cursor_allocator_separates_admitted_placed_and_durable_across_frontier() -> Result<()>
    {
        let coord = coordinator(8)?;
        let p0 = coord.inner.initial_prefix_digest;
        let max_file_size = coord.inner.max_file_size;

        // Admit two immediate tickets (0, 1): placed == admitted == 2.
        let make_plan = |commit_ts: u64| WalV8AdmissionPlan {
            commit_ts,
            recorded_at: RecordedAt {
                secs: i64::try_from(commit_ts).unwrap_or(0),
                nanos: 0,
            },
            write_class: WalV8WriteClass::Point,
            logical_batch_bytes: 64,
            #[cfg(feature = "bench")]
            operation_count: 1,
            fragment_count: 1,
            frame_buffer_bytes: WAL_V8_FRAME_LEN,
            holds_preparation_bytes: false,
        };
        let _g0 = coord.admit_and_publish_with_credit(make_plan(10), None, |_| Ok(()))?;
        let _g1 = coord.admit_and_publish_with_credit(make_plan(20), None, |_| Ok(()))?;
        assert_eq!(coord.placed_ticket_end(), 2);
        assert_eq!(coord.admitted_ticket_end(), 2);
        assert_eq!(coord.unplaced_data_bytes(), 0);

        // Admit two deferred tickets (2, 3): placed stays 2, admitted advances to 4.
        let (t2, a3) = coord
            .inner
            .allocator
            .lock()
            .admit_deferred_ticket(FRAME_LEN_U64, max_file_size)?;
        let (t3, a4) = coord
            .inner
            .allocator
            .lock()
            .admit_deferred_ticket(FRAME_LEN_U64, max_file_size)?;
        assert_eq!((t2, a3, t3, a4), (2, 3, 3, 4));
        coord.inner.admitted_ticket_end.store(4, Ordering::Release);
        assert_eq!(coord.placed_ticket_end(), 2);
        assert_eq!(coord.admitted_ticket_end(), 4);
        assert_eq!(coord.unplaced_data_bytes(), 2 * FRAME_LEN_U64);

        // Reserving a FRONTIER above placed_ticket_end must be rejected.
        let invalid_err = coord
            .inner
            .allocator
            .lock()
            .reserve_frontier_frame(3, p0, max_file_size)
            .unwrap_err()
            .to_string();
        assert!(
            invalid_err.contains("outside placed bounds"),
            "unexpected error: {invalid_err}"
        );

        // Reserving a FRONTIER at placed_ticket_end == 2 uses preceding_ticket_end == 2
        // (NOT admitted_ticket_end == 4).
        let reservation =
            coord
                .inner
                .allocator
                .lock()
                .reserve_frontier_frame(2, p0, max_file_size)?;
        assert_eq!(reservation.ticket_end, 2);
        assert_eq!(reservation.preceding_ticket_end, 2);
        let frontier_end = reservation.frame_offset + FRAME_LEN_U64;

        // Place deferred tickets 2 and 3 after the FRONTIER frame, coalesced into 1 page.
        // The allocator derives the 2-frame reservation directly from tickets [2..4).
        let snap_before = coord.allocator_cursors_snapshot();
        assert_eq!(snap_before.durable_ticket_end, 0);
        assert_eq!(snap_before.placed_ticket_end, 2);
        assert_eq!(snap_before.admitted_ticket_end, 4);
        assert_eq!(snap_before.next_data_offset, frontier_end);
        assert_eq!(snap_before.unplaced_data_bytes, 2 * FRAME_LEN_U64);

        let (first_data_offset, data_end) = coord.inner.allocator.lock().place_tickets(
            2,
            2,
            FRAME_LEN_U64,
            max_file_size,
            |start, end| {
                assert_eq!(start, frontier_end);
                assert_eq!(end, frontier_end + FRAME_LEN_U64);
                Ok(())
            },
        )?;
        coord.inner.placed_ticket_end.store(4, Ordering::Release);
        assert_eq!(first_data_offset, frontier_end);
        assert_eq!(data_end, frontier_end + FRAME_LEN_U64);
        let snap_after = coord.allocator_cursors_snapshot();
        assert_eq!(snap_after.placed_ticket_end, 4);
        assert_eq!(snap_after.admitted_ticket_end, 4);
        assert_eq!(snap_after.unplaced_data_bytes, 0);
        assert_eq!(coord.placed_ticket_end(), 4);
        assert_eq!(coord.unplaced_data_bytes(), 0);

        Ok(())
    }

    #[test]
    fn three_cursor_allocator_place_tickets_rolls_back_on_register_error_and_rejects_out_of_order()
    -> Result<()> {
        let max_file_size = DATA_START + 5 * FRAME_LEN_U64;
        let header = WalV8Header {
            timeline_id: crate::pitr::TimelineId([1; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([2; 16]),
            segment_id: crate::pitr::SegmentId(3),
            predecessor: crate::pitr::ChainAnchor::Genesis {
                archive_epoch_id: crate::pitr::ArchiveEpochId([2; 16]),
            },
            incarnation: [4; 16],
            flags: 0,
            lane_id: 0,
            lane_count: 0,
        };
        let initial_prefix_digest = header.initial_prefix_digest()?;
        let coord = WalV8ParallelCoordinator::new(
            header,
            WalV8ParallelConfig {
                next_ticket: 0,
                next_data_offset: DATA_START,
                last_commit_ts: 0,
                last_recorded_at: None,
                durable_prefix_digest: initial_prefix_digest,
                max_inflight_tickets: 8,
                max_inflight_bytes: max_file_size,
                max_file_size,
                progress_mode: WalV8ProgressMode::Cursor,
            },
        )?;

        // Ticket 0 reserves 2 frames; ticket 1 reserves 1 frame (plus 2 FRONTIER frames = 5 total).
        let (t0, _) = coord
            .inner
            .allocator
            .lock()
            .admit_deferred_ticket(2 * FRAME_LEN_U64, max_file_size)?;
        let (t1, _) = coord
            .inner
            .allocator
            .lock()
            .admit_deferred_ticket(FRAME_LEN_U64, max_file_size)?;
        assert_eq!((t0, t1), (0, 1));
        assert!(
            coord
                .inner
                .allocator
                .lock()
                .admit_deferred_ticket(FRAME_LEN_U64, max_file_size)
                .is_err(),
            "capacity check must include unplaced_data_bytes and reserved_frontier_bytes"
        );

        // Out-of-order placement (start != placed_ticket_end) fails without mutating state.
        assert!(
            coord
                .place_admitted_tickets(1, 1, FRAME_LEN_U64, |_, _| Ok(()))
                .is_err()
        );
        // Exceeding admitted_ticket_end fails.
        assert!(
            coord
                .place_admitted_tickets(0, 3, FRAME_LEN_U64, |_, _| Ok(()))
                .is_err()
        );
        // Trying to consume ticket 1's budget while placing only ticket 0 (3 > 2 frames) fails.
        assert!(
            coord
                .place_admitted_tickets(0, 1, 3 * FRAME_LEN_U64, |_, _| Ok(()))
                .is_err()
        );
        // Failed register callback leaves cursors and unplaced reservation untouched.
        assert!(
            coord
                .place_admitted_tickets(0, 1, FRAME_LEN_U64, |_, _| {
                    anyhow::bail!("simulated extent registration failure")
                })
                .is_err()
        );
        assert_eq!(coord.placed_ticket_end(), 0);
        assert_eq!(coord.unplaced_data_bytes(), 3 * FRAME_LEN_U64);
        assert_eq!(coord.inner.allocator.lock().next_data_offset, DATA_START);

        // Placing ticket 0 with actual 1 frame < reserved 2 frames retires ONLY ticket 0's
        // 2-frame reservation, leaving exactly ticket 1's 1-frame reservation intact.
        let (start, end) = coord.inner.allocator.lock().place_tickets(
            0,
            1,
            FRAME_LEN_U64,
            max_file_size,
            |_, _| Ok(()),
        )?;
        coord.inner.placed_ticket_end.store(1, Ordering::Release);
        assert_eq!((start, end), (DATA_START, DATA_START + FRAME_LEN_U64));
        assert_eq!(coord.placed_ticket_end(), 1);
        assert_eq!(coord.unplaced_data_bytes(), FRAME_LEN_U64);

        // Ticket 1 cannot exceed its own 1-frame reservation.
        assert!(
            coord
                .place_admitted_tickets(1, 1, 2 * FRAME_LEN_U64, |_, _| Ok(()))
                .is_err()
        );
        assert_eq!(coord.placed_ticket_end(), 1);
        assert_eq!(coord.unplaced_data_bytes(), FRAME_LEN_U64);

        let (start1, end1) = coord.inner.allocator.lock().place_tickets(
            1,
            1,
            FRAME_LEN_U64,
            max_file_size,
            |_, _| Ok(()),
        )?;
        coord.inner.placed_ticket_end.store(2, Ordering::Release);
        assert_eq!(
            (start1, end1),
            (DATA_START + FRAME_LEN_U64, DATA_START + 2 * FRAME_LEN_U64)
        );
        assert_eq!(coord.placed_ticket_end(), 2);
        assert_eq!(coord.unplaced_data_bytes(), 0);

        Ok(())
    }

    #[test]
    fn precheck_deferred_credit_rejects_mismatched_consumed_and_undersized_credit() -> Result<()> {
        let b0 = batch(1);
        let prepared0 =
            PreparedWalV8Batch::preflight(&b0, crate::pitr::LIVE_WAL_V5_LIMITS, |_| Ok(()))?;
        let data_bytes = u64::try_from(prepared0.frame_buffer_bytes())?;
        let reserved_bytes =
            u64::try_from(prepared0.logical_batch_bytes() + prepared0.frame_buffer_bytes())?;
        let max_file_size = DATA_START + 2 * (data_bytes + FRAME_LEN_U64);
        let coord = coordinator_with_limits(4, 128 * 1024, max_file_size)?
            .with_progress_mode(header(), WalV8ProgressMode::Cursor)?;
        coord.set_worker_local_execution_mode()?;
        let other_coord = coordinator_with_limits(4, 128 * 1024, max_file_size)?
            .with_progress_mode(header(), WalV8ProgressMode::Cursor)?;
        other_coord.set_worker_local_execution_mode()?;

        let template = prepared0.admission_plan_template();
        let acquire_now = |c: &WalV8ParallelCoordinator, bytes: u64| {
            let probe = AsyncWakeProbe::new(c);
            let waker = Arc::clone(&probe).into();
            let mut fut = c.acquire_async_resource_credit(bytes);
            let Poll::Ready(Ok(credit)) =
                Pin::new(&mut fut).poll(&mut task::Context::from_waker(&waker))
            else {
                panic!("expected immediate async resource credit");
            };
            credit
        };

        // Mismatched coordinator credit is rejected.
        let mut other_credit = acquire_now(&other_coord, reserved_bytes);
        let err = coord
            .precheck_deferred_credit(template, &other_credit)
            .unwrap_err();
        assert!(
            err.to_string().contains("another coordinator"),
            "unexpected error: {err}"
        );

        // Undersized credit is rejected.
        let mut small_credit = acquire_now(&coord, reserved_bytes - 1);
        let err = coord
            .precheck_deferred_credit(template, &small_credit)
            .unwrap_err();
        assert!(
            err.to_string().contains("smaller than the admitted batch"),
            "unexpected error: {err}"
        );

        // Invalid fragment/frame shape is rejected.
        let mut bad_template = template;
        bad_template.fragment_count += 1;
        let ok_credit = acquire_now(&coord, reserved_bytes);
        let err = coord
            .precheck_deferred_credit(bad_template, &ok_credit)
            .unwrap_err();
        assert!(
            err.to_string().contains("fragment count differs"),
            "unexpected error: {err}"
        );

        // Consumed credit is rejected both in precheck and at admission time,
        // and swapping a wrong credit after precheck fails closed before state mutation.
        let mut consumed_credit = acquire_now(&coord, reserved_bytes);
        let prechecked = coord.precheck_deferred_credit(template, &consumed_credit)?;

        let err = coord
            .admit_deferred_prechecked_with_credit(
                &prechecked,
                1,
                crate::pitr::RecordedAt { secs: 10, nanos: 0 },
                &mut other_credit,
            )
            .err()
            .expect("swapped credit from another coordinator must be rejected");
        assert!(
            err.to_string().contains("another coordinator"),
            "unexpected error: {err}"
        );
        assert_eq!(coord.admitted_ticket_end(), 0);
        assert!(!other_credit.consumed);

        let err = coord
            .admit_deferred_prechecked_with_credit(
                &prechecked,
                1,
                crate::pitr::RecordedAt { secs: 10, nanos: 0 },
                &mut small_credit,
            )
            .err()
            .expect("swapped undersized credit must be rejected");
        assert!(
            err.to_string().contains("smaller than the admitted batch"),
            "unexpected error: {err}"
        );
        assert_eq!(coord.admitted_ticket_end(), 0);
        assert!(!small_credit.consumed);

        let (assignment, guard) = coord.admit_deferred_prechecked_with_credit(
            &prechecked,
            1,
            crate::pitr::RecordedAt { secs: 10, nanos: 0 },
            &mut consumed_credit,
        )?;
        assert_eq!(assignment.segment_ticket, 0);
        assert!(consumed_credit.consumed);
        let err = coord
            .precheck_deferred_credit(template, &consumed_credit)
            .unwrap_err();
        assert!(
            err.to_string().contains("already consumed"),
            "unexpected error: {err}"
        );
        let err = coord
            .admit_deferred_prechecked_with_credit(
                &prechecked,
                2,
                crate::pitr::RecordedAt { secs: 10, nanos: 1 },
                &mut consumed_credit,
            )
            .err()
            .expect("consumed credit must be rejected");
        assert!(
            err.to_string().contains("already consumed"),
            "unexpected error: {err}"
        );
        drop(guard);

        Ok(())
    }

    #[test]
    fn admit_deferred_point_batch_with_credits_batches_and_splits_on_rotation() -> Result<()> {
        let b0 = batch(1);
        let prepared0 =
            PreparedWalV8Batch::preflight(&b0, crate::pitr::LIVE_WAL_V5_LIMITS, |_| Ok(()))?;
        let data_bytes = u64::try_from(prepared0.frame_buffer_bytes())?;
        let reserved_bytes =
            u64::try_from(prepared0.logical_batch_bytes() + prepared0.frame_buffer_bytes())?;
        // Fit exactly 3 deferred items (plus 3 frontier reservations) in coord.
        let max_file_size = DATA_START + 3 * (data_bytes + FRAME_LEN_U64);
        let coord = coordinator_with_limits(8, 128 * 1024, max_file_size)?
            .with_progress_mode(header(), WalV8ProgressMode::Cursor)?;
        coord.set_worker_local_execution_mode()?;

        let probe = AsyncWakeProbe::new(&coord);
        let waker = Arc::clone(&probe).into();
        let mut credits = Vec::with_capacity(5);
        for _ in 0..5 {
            let mut fut = coord.acquire_async_resource_credit(reserved_bytes);
            let Poll::Ready(Ok(credit)) =
                Pin::new(&mut fut).poll(&mut task::Context::from_waker(&waker))
            else {
                panic!("expected immediate async resource credit");
            };
            credits.push(credit);
        }

        let mut items: Vec<_> = credits
            .iter_mut()
            .enumerate()
            .map(|(idx, credit)| WalV8PointBatchAdmissionItem {
                plan: WalV8AdmissionPlan {
                    commit_ts: u64::try_from(idx + 1).unwrap(),
                    recorded_at: crate::pitr::RecordedAt {
                        secs: 10,
                        nanos: u32::try_from(idx).unwrap(),
                    },
                    write_class: WalV8WriteClass::Point,
                    logical_batch_bytes: prepared0.logical_batch_bytes(),
                    #[cfg(feature = "bench")]
                    operation_count: 1,
                    fragment_count: prepared0.fragment_count(),
                    frame_buffer_bytes: prepared0.frame_buffer_bytes(),
                    holds_preparation_bytes: false,
                },
                credit,
            })
            .collect();

        let outcomes = coord.admit_deferred_point_batch_with_credits(&mut items)?;
        assert_eq!(outcomes.len(), 5);
        let mut guards = Vec::new();
        for (idx, outcome) in outcomes.into_iter().enumerate() {
            if idx < 3 {
                let (assignment, guard) = outcome?;
                assert_eq!(assignment.segment_ticket, u64::try_from(idx)?);
                assert_eq!(assignment.first_data_offset, 0);
                assert!(assignment.is_deferred());
                assert_eq!(assignment.placed_first_data_offset(), None);
                guards.push(guard);
            } else {
                let err = outcome.err().expect("suffix must request rotation");
                assert!(matches!(
                    err.downcast_ref::<WalV8LeaderCapacityError>(),
                    Some(WalV8LeaderCapacityError::RotationRequired)
                ));
            }
        }
        assert_eq!(coord.admitted_ticket_end(), 3);
        assert_eq!(coord.placed_ticket_end(), 0);
        assert_eq!(coord.unplaced_data_bytes(), 3 * data_bytes);
        assert_eq!(coord.durable_length(), DATA_START);
        assert_eq!(coord.placed_length(), DATA_START);
        assert_eq!(coord.admitted_length(), DATA_START + 3 * data_bytes);
        assert!(items[0].credit.consumed);
        assert!(items[1].credit.consumed);
        assert!(items[2].credit.consumed);
        assert!(!items[3].credit.consumed);
        assert!(!items[4].credit.consumed);

        // Non-WorkerLocal coordinator must reject deferred admission.
        let legacy_coord = coordinator_with_limits(8, 128 * 1024, max_file_size)?;
        let legacy_plan = WalV8AdmissionPlan {
            commit_ts: 1,
            recorded_at: crate::pitr::RecordedAt { secs: 10, nanos: 0 },
            write_class: WalV8WriteClass::Point,
            logical_batch_bytes: prepared0.logical_batch_bytes(),
            #[cfg(feature = "bench")]
            operation_count: 1,
            fragment_count: prepared0.fragment_count(),
            frame_buffer_bytes: prepared0.frame_buffer_bytes(),
            holds_preparation_bytes: false,
        };
        assert!(
            legacy_coord
                .admit_deferred_with_credit(legacy_plan, None)
                .is_err()
        );
        let mut legacy_credit = legacy_coord.acquire_resource_credit_blocking(reserved_bytes)?;
        let mut legacy_items = [WalV8PointBatchAdmissionItem {
            plan: legacy_plan,
            credit: &mut legacy_credit,
        }];
        assert!(
            legacy_coord
                .admit_deferred_point_batch_with_credits(&mut legacy_items)
                .is_err()
        );

        // Clean up armed guards so test does not trip unintended poison assertions.
        drop(guards);
        Ok(())
    }

    #[test]
    fn try_place_admitted_tickets_batch_commits_mixed_units_rolls_back_on_busy_and_poisons_on_post_commit()
    -> Result<()> {
        use crate::wal::v8::codec::WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY;
        let max_file_size = DATA_START + 16 * FRAME_LEN_U64;
        let single_frame_plan = |commit_ts: u64| WalV8AdmissionPlan {
            commit_ts,
            recorded_at: crate::pitr::RecordedAt {
                secs: 10,
                nanos: u32::try_from(commit_ts).unwrap(),
            },
            write_class: WalV8WriteClass::Point,
            logical_batch_bytes: 64,
            #[cfg(feature = "bench")]
            operation_count: 1,
            fragment_count: 1,
            frame_buffer_bytes: WAL_V8_FRAME_LEN,
            holds_preparation_bytes: false,
        };
        let two_frame_plan = |commit_ts: u64| WalV8AdmissionPlan {
            commit_ts,
            recorded_at: crate::pitr::RecordedAt {
                secs: 10,
                nanos: u32::try_from(commit_ts).unwrap(),
            },
            write_class: WalV8WriteClass::Batch,
            logical_batch_bytes: WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY + 16,
            #[cfg(feature = "bench")]
            operation_count: 1,
            fragment_count: 2,
            frame_buffer_bytes: 2 * WAL_V8_FRAME_LEN,
            holds_preparation_bytes: false,
        };

        // 1. Mixed [Packed(3), Packed(3), Single(2 frames)] commits in one batch call, and register
        //    returning Ok(false) rolls back with zero mutation and no poison.
        let coord = coordinator_with_progress_mode(16, 0, WalV8ProgressMode::Cursor)?;
        coord.set_worker_local_execution_mode()?;
        let mut guards = Vec::new();
        for ts in 1..=6_u64 {
            let (_, guard) = coord.admit_deferred_with_credit(single_frame_plan(ts), None)?;
            guards.push(guard);
        }
        let (_, guard) = coord.admit_deferred_with_credit(two_frame_plan(7), None)?;
        guards.push(guard);
        let units = [
            WalV8PlacementUnit {
                ticket_start: 0,
                ticket_count: 3,
                actual_data_bytes: FRAME_LEN_U64,
            },
            WalV8PlacementUnit {
                ticket_start: 3,
                ticket_count: 3,
                actual_data_bytes: FRAME_LEN_U64,
            },
            WalV8PlacementUnit {
                ticket_start: 6,
                ticket_count: 1,
                actual_data_bytes: 2 * FRAME_LEN_U64,
            },
        ];

        assert_eq!(
            coord.try_place_admitted_tickets_batch(&units, |_, _| Ok(false))?,
            None
        );
        assert!(!coord.is_poisoned());
        assert_eq!(coord.placed_ticket_end(), 0);
        assert_eq!(coord.placed_length(), DATA_START);
        assert_eq!(coord.unplaced_data_bytes(), 8 * FRAME_LEN_U64);
        assert_eq!(coord.admitted_length(), DATA_START + 8 * FRAME_LEN_U64);

        let range = coord
            .try_place_admitted_tickets_batch(&units, |start, end| {
                assert_eq!(start, DATA_START);
                assert_eq!(end, DATA_START + 4 * FRAME_LEN_U64);
                Ok(true)
            })?
            .expect("batch placement should commit");
        assert_eq!(range, (DATA_START, DATA_START + 4 * FRAME_LEN_U64));
        assert_eq!(coord.placed_ticket_end(), 7);
        assert_eq!(coord.placed_length(), DATA_START + 4 * FRAME_LEN_U64);
        assert_eq!(coord.admitted_length(), DATA_START + 4 * FRAME_LEN_U64);
        assert_eq!(coord.unplaced_data_bytes(), 0);
        // Verify ring entries: interior packed tickets hold 0; the final ticket holds full frame
        // bytes.
        let ring = coord.inner.progress_ring.as_ref().expect("cursor ring");
        assert_eq!(
            ring.snapshot_raw_for_test(0)?
                .assignment
                .map(|a| a.first_data_offset),
            Some(DATA_START)
        );
        assert_eq!(ring.snapshot_raw_for_test(0)?.frame_buffer_bytes, 0);
        assert_eq!(ring.snapshot_raw_for_test(1)?.frame_buffer_bytes, 0);
        assert_eq!(
            ring.snapshot_raw_for_test(2)?.frame_buffer_bytes,
            WAL_V8_FRAME_LEN
        );
        assert_eq!(
            ring.snapshot_raw_for_test(3)?
                .assignment
                .map(|a| a.first_data_offset),
            Some(DATA_START + FRAME_LEN_U64)
        );
        assert_eq!(ring.snapshot_raw_for_test(3)?.frame_buffer_bytes, 0);
        assert_eq!(ring.snapshot_raw_for_test(4)?.frame_buffer_bytes, 0);
        assert_eq!(
            ring.snapshot_raw_for_test(5)?.frame_buffer_bytes,
            WAL_V8_FRAME_LEN
        );
        assert_eq!(
            ring.snapshot_raw_for_test(6)?
                .assignment
                .map(|a| a.first_data_offset),
            Some(DATA_START + 2 * FRAME_LEN_U64)
        );
        assert_eq!(
            ring.snapshot_raw_for_test(6)?.frame_buffer_bytes,
            2 * WAL_V8_FRAME_LEN
        );
        drop(guards);

        // 2. Corrupting the second unit's ring cell causes post-commit failure and poisons.
        let _ = max_file_size;
        let coord_fail = coordinator_with_progress_mode(16, 0, WalV8ProgressMode::Cursor)?;
        coord_fail.set_worker_local_execution_mode()?;
        let mut fail_guards = Vec::new();
        for ts in 1..=6_u64 {
            let (_, guard) = coord_fail.admit_deferred_with_credit(single_frame_plan(ts), None)?;
            fail_guards.push(guard);
        }
        coord_fail.corrupt_progress_ring_offset_for_test(3);
        let two_units = [
            WalV8PlacementUnit {
                ticket_start: 0,
                ticket_count: 3,
                actual_data_bytes: FRAME_LEN_U64,
            },
            WalV8PlacementUnit {
                ticket_start: 3,
                ticket_count: 3,
                actual_data_bytes: FRAME_LEN_U64,
            },
        ];
        assert!(
            coord_fail
                .try_place_admitted_tickets_batch(&two_units, |_, _| Ok(true))
                .is_err()
        );
        assert!(coord_fail.is_poisoned());
        drop(fail_guards);
        Ok(())
    }

    #[test]
    fn update_placed_batch_handles_ring_wraparound_and_mixed_packed_units() -> Result<()> {
        let capacity = 16_usize;
        let start_ticket = 14_u64; // wraps slots 15 -> 0..4
        let coord =
            coordinator_with_progress_mode(capacity, start_ticket, WalV8ProgressMode::Cursor)?;
        coord.set_worker_local_execution_mode()?;
        let base_offset = coord.placed_length();
        let single_frame_plan = |commit_ts: u64| WalV8AdmissionPlan {
            commit_ts,
            recorded_at: crate::pitr::RecordedAt {
                secs: 1_000,
                nanos: u32::try_from(commit_ts).unwrap(),
            },
            write_class: WalV8WriteClass::Point,
            logical_batch_bytes: 64,
            #[cfg(feature = "bench")]
            operation_count: 1,
            fragment_count: 1,
            frame_buffer_bytes: WAL_V8_FRAME_LEN,
            holds_preparation_bytes: false,
        };
        let mut guards = Vec::new();
        for ts in 1_001..=1_006_u64 {
            let (_, guard) = coord.admit_deferred_with_credit(single_frame_plan(ts), None)?;
            guards.push(guard);
        }
        // Ticket 20 is a 2-frame solo batch; tickets 14..17 are packed (3), 17 is solo (1),
        // 18..20 are packed (2). Total = 7 tickets spanning ring slots 14,15,0,1,2,3,4.
        let (_, g7) = coord.admit_deferred_with_credit(
            WalV8AdmissionPlan {
                commit_ts: 1_007,
                recorded_at: crate::pitr::RecordedAt {
                    secs: 1_000,
                    nanos: 1_007,
                },
                write_class: WalV8WriteClass::Batch,
                logical_batch_bytes: 5000,
                #[cfg(feature = "bench")]
                operation_count: 1,
                fragment_count: 2,
                frame_buffer_bytes: 2 * WAL_V8_FRAME_LEN,
                holds_preparation_bytes: false,
            },
            None,
        )?;
        guards.push(g7);

        let units = [
            WalV8PlacementUnit {
                ticket_start: start_ticket,
                ticket_count: 3,
                actual_data_bytes: FRAME_LEN_U64,
            },
            WalV8PlacementUnit {
                ticket_start: start_ticket + 3,
                ticket_count: 1,
                actual_data_bytes: FRAME_LEN_U64,
            },
            WalV8PlacementUnit {
                ticket_start: start_ticket + 4,
                ticket_count: 2,
                actual_data_bytes: FRAME_LEN_U64,
            },
            WalV8PlacementUnit {
                ticket_start: start_ticket + 6,
                ticket_count: 1,
                actual_data_bytes: 2 * FRAME_LEN_U64,
            },
        ];
        assert_eq!(
            coord.try_place_admitted_tickets_batch(&units, |_, _| Ok(true))?,
            Some((base_offset, base_offset + 5 * FRAME_LEN_U64))
        );
        let ring = coord
            .inner
            .progress_ring
            .as_ref()
            .expect("cursor progress ring");
        let expected = [
            (start_ticket, base_offset, 0_usize),
            (start_ticket + 1, base_offset, 0),
            (start_ticket + 2, base_offset, WAL_V8_FRAME_LEN),
            (
                start_ticket + 3,
                base_offset + FRAME_LEN_U64,
                WAL_V8_FRAME_LEN,
            ),
            (start_ticket + 4, base_offset + 2 * FRAME_LEN_U64, 0),
            (
                start_ticket + 5,
                base_offset + 2 * FRAME_LEN_U64,
                WAL_V8_FRAME_LEN,
            ),
            (
                start_ticket + 6,
                base_offset + 3 * FRAME_LEN_U64,
                2 * WAL_V8_FRAME_LEN,
            ),
        ];
        for (ticket, exp_off, exp_buf) in expected {
            let p = ring.snapshot_raw_for_test(ticket)?;
            assert_eq!(
                p.assignment.map(|a| a.first_data_offset),
                Some(exp_off),
                "ticket {ticket}"
            );
            assert_eq!(p.frame_buffer_bytes, exp_buf, "ticket {ticket}");
        }
        drop(guards);
        Ok(())
    }

    #[test]
    fn progress_ring_retire_prefix_partial_failure_leaves_all_cells_intact() -> Result<()> {
        let h = header();
        let p0 = h.physical_digest()?;
        let d0 = h.initial_prefix_digest()?;
        let ring = TicketProgressRing::new(8, h.incarnation, p0, d0)?;
        let make_assignment = |ticket: u64| WalV8BatchAssignment {
            segment_ticket: ticket,
            commit_ts: ticket + 1,
            recorded_at: RecordedAt {
                secs: 100,
                nanos: u32::try_from(ticket).unwrap(),
            },
            first_data_offset: DATA_START + ticket * FRAME_LEN_U64,
            segment_incarnation: h.incarnation,
            physical_header_digest: p0,
            initial_prefix_digest: d0,
        };
        let make_plan = |ticket: u64| WalV8AdmissionPlan {
            commit_ts: ticket + 1,
            recorded_at: RecordedAt {
                secs: 100,
                nanos: u32::try_from(ticket).unwrap(),
            },
            write_class: WalV8WriteClass::Point,
            logical_batch_bytes: 64,
            #[cfg(feature = "bench")]
            operation_count: 1,
            fragment_count: 1,
            frame_buffer_bytes: WAL_V8_FRAME_LEN,
            holds_preparation_bytes: false,
        };
        for ticket in 0..4_u64 {
            ring.initialize(make_assignment(ticket), &make_plan(ticket), 128)?;
            let digest = WalV8DigestReady {
                segment_incarnation: h.incarnation,
                segment_ticket: ticket,
                logical_batch_bytes: 64,
                batch_digest: [u8::try_from(ticket + 1).unwrap(); 32],
            };
            assert!(ring.publish_digest(
                digest,
                #[cfg(feature = "bench")]
                true,
            )?);
            if ticket != 2 {
                assert!(ring.mark_frames_ready(
                    h.incarnation,
                    ticket,
                    #[cfg(feature = "bench")]
                    true,
                )?);
            }
        }
        let before = (0..4_u64)
            .map(|t| ring.snapshot(t))
            .collect::<Result<Vec<_>>>()?;
        let err = ring
            .retire_prefix(0, 4)
            .expect_err("ticket 2 lacks frames_ready");
        assert!(
            err.to_string()
                .contains("v8 progress ring durable prefix contains an incomplete ticket")
        );
        for (ticket, prev) in before.into_iter().enumerate() {
            assert_eq!(ring.snapshot(ticket as u64)?, prev);
        }
        Ok(())
    }

    #[test]
    fn progress_ring_duplicate_and_conflicting_digest_publish_without_mutation() -> Result<()> {
        let h = header();
        let p0 = h.physical_digest()?;
        let d0 = h.initial_prefix_digest()?;
        let ring = TicketProgressRing::new(4, h.incarnation, p0, d0)?;
        let assignment = WalV8BatchAssignment {
            segment_ticket: 0,
            commit_ts: 1,
            recorded_at: RecordedAt {
                secs: 100,
                nanos: 1,
            },
            first_data_offset: DATA_START,
            segment_incarnation: h.incarnation,
            physical_header_digest: p0,
            initial_prefix_digest: d0,
        };
        let plan = WalV8AdmissionPlan {
            commit_ts: 1,
            recorded_at: RecordedAt {
                secs: 100,
                nanos: 1,
            },
            write_class: WalV8WriteClass::Point,
            logical_batch_bytes: 64,
            #[cfg(feature = "bench")]
            operation_count: 1,
            fragment_count: 1,
            frame_buffer_bytes: WAL_V8_FRAME_LEN,
            holds_preparation_bytes: false,
        };
        ring.initialize(assignment, &plan, 128)?;
        let digest = WalV8DigestReady {
            segment_incarnation: h.incarnation,
            segment_ticket: 0,
            logical_batch_bytes: 64,
            batch_digest: [0xAB; 32],
        };
        assert!(ring.publish_digest(
            digest,
            #[cfg(feature = "bench")]
            false,
        )?);
        let snap1 = ring.snapshot(0)?;
        assert!(!ring.publish_digest(
            digest,
            #[cfg(feature = "bench")]
            false,
        )?);
        assert_eq!(ring.snapshot(0)?, snap1);

        let conflicting = WalV8DigestReady {
            batch_digest: [0xCD; 32],
            ..digest
        };
        let err = ring
            .publish_digest(
                conflicting,
                #[cfg(feature = "bench")]
                false,
            )
            .expect_err("conflicting digest must fail");
        assert!(
            err.to_string()
                .contains("conflicting v8 progress ring digest")
        );
        assert_eq!(ring.snapshot(0)?, snap1);

        assert!(ring.mark_frames_ready(
            h.incarnation,
            0,
            #[cfg(feature = "bench")]
            false,
        )?);
        let snap2 = ring.snapshot(0)?;
        assert!(!ring.mark_frames_ready(
            h.incarnation,
            0,
            #[cfg(feature = "bench")]
            false,
        )?);
        assert!(!ring.publish_digest_and_frames_ready(
            digest,
            #[cfg(feature = "bench")]
            false,
        )?);
        assert_eq!(ring.snapshot(0)?, snap2);
        Ok(())
    }

    #[test]
    fn progress_ring_lockfree_concurrent_admit_place_publish_read_and_retire() -> Result<()> {
        let capacity = 32_usize;
        let total_tickets = 512_u64;
        let h = header();
        let p0 = h.physical_digest()?;
        let d0 = h.initial_prefix_digest()?;
        let ring = Arc::new(TicketProgressRing::new(capacity, h.incarnation, p0, d0)?);
        let admitted_end = Arc::new(AtomicU64::new(0));
        let retired_end = Arc::new(AtomicU64::new(0));
        let published_count = Arc::new(AtomicU64::new(0));

        let ring_admit = Arc::clone(&ring);
        let admitted_admit = Arc::clone(&admitted_end);
        let retired_admit = Arc::clone(&retired_end);
        let admitter = std::thread::spawn(move || -> Result<()> {
            for ticket in 0..total_tickets {
                while ticket.saturating_sub(retired_admit.load(Ordering::Acquire))
                    >= capacity as u64
                {
                    std::hint::spin_loop();
                }
                ring_admit.ensure_free(ticket)?;
                let assignment = WalV8BatchAssignment {
                    segment_ticket: ticket,
                    commit_ts: ticket + 1,
                    recorded_at: RecordedAt {
                        secs: 1_000,
                        nanos: u32::try_from(ticket).unwrap(),
                    },
                    first_data_offset: 0,
                    segment_incarnation: h.incarnation,
                    physical_header_digest: p0,
                    initial_prefix_digest: d0,
                };
                let plan = WalV8AdmissionPlan {
                    commit_ts: ticket + 1,
                    recorded_at: RecordedAt {
                        secs: 1_000,
                        nanos: u32::try_from(ticket).unwrap(),
                    },
                    write_class: if ticket.is_multiple_of(5) {
                        WalV8WriteClass::Batch
                    } else {
                        WalV8WriteClass::Point
                    },
                    logical_batch_bytes: 64 + usize::try_from(ticket).unwrap(),
                    #[cfg(feature = "bench")]
                    operation_count: 1,
                    fragment_count: 1,
                    frame_buffer_bytes: WAL_V8_FRAME_LEN,
                    holds_preparation_bytes: false,
                };
                ring_admit.initialize(assignment, &plan, 128 + ticket)?;
                admitted_admit.store(ticket + 1, Ordering::Release);
            }
            Ok(())
        });

        let ring_pub = Arc::clone(&ring);
        let admitted_pub = Arc::clone(&admitted_end);
        let published_pub = Arc::clone(&published_count);
        let publisher = std::thread::spawn(move || -> Result<()> {
            for ticket in 0..total_tickets {
                while admitted_pub.load(Ordering::Acquire) <= ticket {
                    std::hint::spin_loop();
                }
                let mut batch_digest = [0u8; 32];
                batch_digest[..8].copy_from_slice(&ticket.to_le_bytes());
                let digest = WalV8DigestReady {
                    segment_incarnation: h.incarnation,
                    segment_ticket: ticket,
                    logical_batch_bytes: 64 + ticket,
                    batch_digest,
                };
                let changed = ring_pub.publish_digest_and_frames_ready(
                    digest,
                    #[cfg(feature = "bench")]
                    true,
                )?;
                assert!(changed);
                published_pub.store(ticket + 1, Ordering::Release);
            }
            Ok(())
        });

        let ring_retire = Arc::clone(&ring);
        let admitted_retire = Arc::clone(&admitted_end);
        let published_retire = Arc::clone(&published_count);
        let retired_retire = Arc::clone(&retired_end);
        let worker = std::thread::spawn(move || -> Result<()> {
            let mut next_place = 0_u64;
            let mut next_retire = 0_u64;
            let mut offset = DATA_START;
            while next_retire < total_tickets {
                let adm = admitted_retire.load(Ordering::Acquire);
                while next_place < adm {
                    let count = (adm - next_place).min(3);
                    let units = [WalV8PlacementUnit {
                        ticket_start: next_place,
                        ticket_count: count,
                        actual_data_bytes: FRAME_LEN_U64,
                    }];
                    ring_retire.update_placed_batch(&units, offset)?;
                    offset += FRAME_LEN_U64;
                    next_place += count;
                }
                let ready_end = published_retire.load(Ordering::Acquire).min(next_place);
                if ready_end > next_retire {
                    for ticket in next_retire..ready_end {
                        assert_eq!(ring_retire.try_read_frames_ready(ticket)?, Some(true));
                        let Some(Some(digest)) = ring_retire.try_read_digest(ticket)? else {
                            anyhow::bail!("expected digest for ticket {ticket}");
                        };
                        let mut expected_digest = [0u8; 32];
                        expected_digest[..8].copy_from_slice(&ticket.to_le_bytes());
                        assert_eq!(digest.batch_digest, expected_digest);
                        let Some(payload) = ring_retire.try_read_admitted(ticket)? else {
                            anyhow::bail!("expected payload for ticket {ticket}");
                        };
                        assert_eq!(payload.reserved_bytes, 128 + ticket);
                        assert!(
                            payload
                                .assignment
                                .is_some_and(|a| a.first_data_offset >= DATA_START)
                        );
                    }
                    ring_retire.retire_prefix(next_retire, ready_end)?;
                    next_retire = ready_end;
                    retired_retire.store(next_retire, Ordering::Release);
                } else {
                    std::hint::spin_loop();
                }
            }
            Ok(())
        });

        admitter.join().expect("admitter panicked")?;
        publisher.join().expect("publisher panicked")?;
        worker.join().expect("worker panicked")?;
        for ticket in 0..(capacity as u64) {
            ring.ensure_free(ticket)?;
        }
        Ok(())
    }

    #[test]
    fn progress_ring_concurrent_merged_and_frames_ready_returns_true_once() -> Result<()> {
        let iterations = 256_u64;
        let h = header();
        let p0 = h.physical_digest()?;
        let d0 = h.initial_prefix_digest()?;
        let ring = Arc::new(TicketProgressRing::new(4, h.incarnation, p0, d0)?);
        let barrier = Arc::new(std::sync::Barrier::new(2));

        for ticket in 0..iterations {
            let assignment = WalV8BatchAssignment {
                segment_ticket: ticket,
                commit_ts: ticket + 1,
                recorded_at: RecordedAt {
                    secs: 2_000,
                    nanos: u32::try_from(ticket).unwrap(),
                },
                first_data_offset: DATA_START,
                segment_incarnation: h.incarnation,
                physical_header_digest: p0,
                initial_prefix_digest: d0,
            };
            let plan = WalV8AdmissionPlan {
                commit_ts: ticket + 1,
                recorded_at: RecordedAt {
                    secs: 2_000,
                    nanos: u32::try_from(ticket).unwrap(),
                },
                write_class: WalV8WriteClass::Point,
                logical_batch_bytes: 64,
                #[cfg(feature = "bench")]
                operation_count: 1,
                fragment_count: 1,
                frame_buffer_bytes: WAL_V8_FRAME_LEN,
                holds_preparation_bytes: false,
            };
            ring.initialize(assignment, &plan, 128)?;

            let digest = WalV8DigestReady {
                segment_incarnation: h.incarnation,
                segment_ticket: ticket,
                logical_batch_bytes: 64,
                batch_digest: [u8::try_from(ticket & 0xFF).unwrap(); 32],
            };
            let ring_a = Arc::clone(&ring);
            let bar_a = Arc::clone(&barrier);
            let t_merged = std::thread::spawn(move || {
                bar_a.wait();
                ring_a.publish_digest_and_frames_ready(
                    digest,
                    #[cfg(feature = "bench")]
                    true,
                )
            });
            barrier.wait();
            let changed_frames = ring.mark_frames_ready(
                h.incarnation,
                ticket,
                #[cfg(feature = "bench")]
                true,
            )?;
            let changed_merged = t_merged.join().expect("merged publisher panicked")?;
            assert!(
                changed_merged ^ changed_frames,
                "ticket {ticket}: merged={changed_merged}, frames={changed_frames}"
            );
            ring.retire_prefix(ticket, ticket + 1)?;
        }
        Ok(())
    }

    #[test]
    fn progress_ring_stale_producer_rejected_after_retire_and_slot_reuse() -> Result<()> {
        let capacity = 4_u64;
        let h = header();
        let p0 = h.physical_digest()?;
        let d0 = h.initial_prefix_digest()?;
        let ring = TicketProgressRing::new(capacity as usize, h.incarnation, p0, d0)?;
        let make_assignment = |ticket: u64| WalV8BatchAssignment {
            segment_ticket: ticket,
            commit_ts: ticket + 1,
            recorded_at: RecordedAt {
                secs: 3_000,
                nanos: u32::try_from(ticket).unwrap(),
            },
            first_data_offset: DATA_START,
            segment_incarnation: h.incarnation,
            physical_header_digest: p0,
            initial_prefix_digest: d0,
        };
        let make_plan = |ticket: u64| WalV8AdmissionPlan {
            commit_ts: ticket + 1,
            recorded_at: RecordedAt {
                secs: 3_000,
                nanos: u32::try_from(ticket).unwrap(),
            },
            write_class: WalV8WriteClass::Point,
            logical_batch_bytes: 64,
            #[cfg(feature = "bench")]
            operation_count: 1,
            fragment_count: 1,
            frame_buffer_bytes: WAL_V8_FRAME_LEN,
            holds_preparation_bytes: false,
        };

        // Ticket 0 completes and retires.
        ring.initialize(make_assignment(0), &make_plan(0), 128)?;
        let stale_digest = WalV8DigestReady {
            segment_incarnation: h.incarnation,
            segment_ticket: 0,
            logical_batch_bytes: 64,
            batch_digest: [0x11; 32],
        };
        assert!(ring.publish_digest_and_frames_ready(
            stale_digest,
            #[cfg(feature = "bench")]
            true,
        )?);
        ring.retire_prefix(0, 1)?;

        // Slot 0 is reused by ticket `capacity` (4).
        ring.initialize(make_assignment(capacity), &make_plan(capacity), 256)?;
        let before = ring.snapshot(capacity)?;

        assert!(
            ring.publish_digest(
                stale_digest,
                #[cfg(feature = "bench")]
                true,
            )
            .is_err()
        );
        assert!(
            ring.publish_digest_and_frames_ready(
                stale_digest,
                #[cfg(feature = "bench")]
                true,
            )
            .is_err()
        );
        assert!(
            ring.mark_frames_ready(
                h.incarnation,
                0,
                #[cfg(feature = "bench")]
                true,
            )
            .is_err()
        );
        assert_eq!(ring.snapshot(capacity)?, before);
        Ok(())
    }

    #[test]
    fn wake_offloader_wakes_small_batches_inline_without_spawning_thread() {
        struct CountWake(Arc<std::sync::atomic::AtomicUsize>);
        impl std::task::Wake for CountWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let offloader = WalWakeOffloader::new(4);
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let batch: Vec<Waker> = (0..4)
            .map(|_| Waker::from(Arc::new(CountWake(Arc::clone(&hits)))))
            .collect();
        offloader.dispatch_vec(batch, false);
        assert_eq!(hits.load(Ordering::SeqCst), 4);
        assert!(!offloader.spawned.load(Ordering::Acquire));

        let iter_batch: Vec<Waker> = (0..3)
            .map(|_| Waker::from(Arc::new(CountWake(Arc::clone(&hits)))))
            .collect();
        offloader.dispatch_iter(iter_batch, 3, false);
        assert_eq!(hits.load(Ordering::SeqCst), 7);
        assert!(!offloader.spawned.load(Ordering::Acquire));
    }

    #[test]
    fn wake_offloader_offloads_large_batches_and_drains_cleanly_on_drop() {
        struct CountWake(Arc<std::sync::atomic::AtomicUsize>);
        impl std::task::Wake for CountWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let offloader = WalWakeOffloader::new(4);
        for _ in 0..3 {
            let mut batch = offloader.take_spare();
            batch.extend((0..16).map(|_| Waker::from(Arc::new(CountWake(Arc::clone(&hits))))));
            offloader.dispatch_vec(batch, false);
        }
        let iter_batch: Vec<Waker> = (0..12)
            .map(|_| Waker::from(Arc::new(CountWake(Arc::clone(&hits)))))
            .collect();
        offloader.dispatch_iter(iter_batch, 12, false);
        assert!(offloader.spawned.load(Ordering::Acquire));
        // Dropping joins `wal-waker` after draining every queued waker.
        drop(offloader);
        assert_eq!(hits.load(Ordering::SeqCst), 3 * 16 + 12);
    }

    #[test]
    fn wake_offloader_force_inline_and_panic_isolation() {
        struct CountWake(Arc<std::sync::atomic::AtomicUsize>);
        impl std::task::Wake for CountWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        struct PanicWake;
        impl std::task::Wake for PanicWake {
            fn wake(self: Arc<Self>) {
                panic!("simulated waker panic");
            }
        }
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let offloader = WalWakeOffloader::new(2);
        let inline_batch: Vec<Waker> = (0..8)
            .map(|_| Waker::from(Arc::new(CountWake(Arc::clone(&hits)))))
            .collect();
        offloader.dispatch_vec(inline_batch, true);
        assert_eq!(hits.load(Ordering::SeqCst), 8);
        assert!(!offloader.spawned.load(Ordering::Acquire));

        let mut panic_batch: Vec<Waker> = vec![Waker::from(Arc::new(PanicWake))];
        panic_batch.extend((0..8).map(|_| Waker::from(Arc::new(CountWake(Arc::clone(&hits))))));
        offloader.dispatch_vec(panic_batch, false);
        assert!(offloader.spawned.load(Ordering::Acquire));
        drop(offloader);
        assert_eq!(hits.load(Ordering::SeqCst), 16);
    }

    #[test]
    fn wake_offloader_default_disables_offloading_and_wakes_inline() {
        struct CountWake(Arc<std::sync::atomic::AtomicUsize>);
        impl std::task::Wake for CountWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        assert_eq!(DEFAULT_WAKE_OFFLOAD_THRESHOLD, 0);
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let offloader = WalWakeOffloader::new(DEFAULT_WAKE_OFFLOAD_THRESHOLD);
        let batch: Vec<Waker> = (0..16)
            .map(|_| Waker::from(Arc::new(CountWake(Arc::clone(&hits)))))
            .collect();
        offloader.dispatch_vec(batch, false);
        assert_eq!(hits.load(Ordering::SeqCst), 16);
        assert!(!offloader.spawned.load(Ordering::Acquire));
    }
}
