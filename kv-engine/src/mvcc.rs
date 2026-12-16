pub mod snapshot;
pub mod txn;
mod watermark;

use std::{
    collections::{BTreeMap, BTreeSet, HashSet, VecDeque},
    ptr::NonNull,
    sync::Arc,
    sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
};

use bytes::Bytes;

use crossbeam_skiplist::SkipMap;
use ouroboros::self_referencing;
use parking_lot::{Condvar, Mutex, RwLock};

use self::{txn::Transaction, watermark::Watermark};
use crate::{
    key::{KeySlice, encode_internal_key, encode_internal_key_to_buf, encoded_internal_key_len},
    lsm_storage::LsmStorageInner,
    mem_table::MemTable,
};

pub(crate) const TOMBSTONE_VALUE: &[u8] = &[crate::vlog::KvKind::Tombstone as u8];
static NEXT_MVCC_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);
/// Spin budget before a publication waiter parks under low contention.
const PUBLICATION_SPIN_LIMIT: u32 = 256;
const CONTENDED_PUBLICATION_SPIN_LIMIT: u32 = 256;
const PUBLICATION_CONTENTION_THRESHOLD: u64 = 32;
const PUBLICATION_DISTANCE_THRESHOLD: u64 = 16;

/// How long the commit barrier waits before rechecking a drain, so that a
/// signal missed by the lock-free publication path costs a bounded delay
/// rather than a hang.
const DRAIN_RECHECK: std::time::Duration = std::time::Duration::from_millis(1);
pub(crate) const DEFAULT_V8_NATIVE_PREP_PERMITS: usize = 4;
const MAX_V8_NATIVE_PREP_PERMITS: usize = 64;
const WAL_V8_NATIVE_PREP_PERMITS_ENV: &str = "TOYKV_WAL_V8_NATIVE_PREP_PERMITS";
#[cfg(feature = "bench")]
const BENCH_V8_NATIVE_PREP_PERMITS_ENV: &str = "TOYKV_BENCH_V8_NATIVE_PREP_PERMITS";
const MAX_V8_BATCH_ADMISSION_MAX: usize = 16;

fn v8_batch_admission_max_from_env() -> usize {
    static MAX_BATCH: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *MAX_BATCH.get_or_init(|| {
        std::env::var("TOYKV_WAL_V8_BATCH_ADMISSION_MAX")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .map_or(1, |value| value.clamp(1, MAX_V8_BATCH_ADMISSION_MAX))
    })
}

const BATCH_NODE_WAITING: u8 = 0;
const BATCH_NODE_DONE: u8 = 1;
const BATCH_NODE_BECOME_COMBINER: u8 = 2;

trait FlatCombinerSpec {
    type Req<'mvcc, 'mem, 'g, 'w>: Send
    where
        'w: 'g;
    type Resp<'mvcc, 'mem>: Send;

    fn panic_resp<'mvcc, 'mem>() -> Self::Resp<'mvcc, 'mem>;
}

trait WaiterHandler<'mvcc, S: FlatCombinerSpec> {
    fn should_stop<'mem, 'g, 'w>(&self, req: &S::Req<'mvcc, 'mem, 'g, 'w>) -> bool
    where
        'w: 'g;
    fn process<'mem, 'g, 'w>(self, req: S::Req<'mvcc, 'mem, 'g, 'w>) -> S::Resp<'mvcc, 'mem>
    where
        'mem: 'mem,
        'w: 'g;
}

#[derive(Clone, Copy)]
struct FlatCombinerNodePtr(NonNull<()>);

// SAFETY: `FlatCombinerQueue<S>` is bound at compile time to a single `S: FlatCombinerSpec`
// whose `Req` and `Resp` are `Send`, and `FlatCombinerNodePtr` is only dereferenced as
// `&FlatCombinerNode<S>` by the single active combiner while popped from the queue.
unsafe impl Send for FlatCombinerNodePtr {}
// SAFETY: Waiters only read `state` (`AtomicU8`) while parked (and abort on unwind via
// `ParkedNodeGuard` if still `WAITING`), never touching `payload` or `handoff_at` until
// `Acquire` observes `DONE` or `BECOME_COMBINER`.
unsafe impl Sync for FlatCombinerNodePtr {}

#[derive(Default)]
struct FlatCombinerQueueState {
    combiner_running: bool,
    waiters: VecDeque<FlatCombinerNodePtr>,
}

#[derive(Default)]
struct FlatCombinerMutex<T> {
    #[cfg(not(miri))]
    inner: Mutex<T>,
    #[cfg(miri)]
    inner: std::sync::Mutex<T>,
}

impl<T> FlatCombinerMutex<T> {
    #[cfg(not(miri))]
    fn lock(&self) -> parking_lot::MutexGuard<'_, T> {
        self.inner.lock()
    }

    #[cfg(miri)]
    fn lock(&self) -> std::sync::MutexGuard<'_, T> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

struct FlatCombinerQueue<S: FlatCombinerSpec> {
    inner: FlatCombinerMutex<FlatCombinerQueueState>,
    _spec: std::marker::PhantomData<S>,
}

impl<S: FlatCombinerSpec> Default for FlatCombinerQueue<S> {
    fn default() -> Self {
        Self {
            inner: FlatCombinerMutex::default(),
            _spec: std::marker::PhantomData,
        }
    }
}

struct FlatCombinerPayload<'mvcc, 'mem, 'g, 'w, S: FlatCombinerSpec>
where
    'w: 'g,
{
    req: Option<S::Req<'mvcc, 'mem, 'g, 'w>>,
    result: Option<S::Resp<'mvcc, 'mem>>,
}

#[repr(C)]
struct FlatCombinerNodeHeader {
    state: AtomicU8,
    waiter_thread: std::thread::Thread,
    #[cfg(feature = "bench")]
    enqueued_at: std::time::Instant,
    #[cfg(feature = "bench")]
    handoff_at: std::cell::UnsafeCell<Option<std::time::Instant>>,
}

#[repr(C)]
struct FlatCombinerNode<'mvcc, 'mem, 'g, 'w, S: FlatCombinerSpec>
where
    'w: 'g,
{
    header: FlatCombinerNodeHeader,
    payload: std::cell::UnsafeCell<FlatCombinerPayload<'mvcc, 'mem, 'g, 'w, S>>,
    _pin: std::marker::PhantomPinned,
}

struct ParkedNodeGuard<'a>(&'a AtomicU8);

impl Drop for ParkedNodeGuard<'_> {
    fn drop(&mut self) {
        if self.0.load(Ordering::Acquire) == BATCH_NODE_WAITING {
            // SAFETY: A waiter unwinding while `BATCH_NODE_WAITING` would drop its
            // pinned stack `FlatCombinerNode` while `FlatCombinerQueue` or an active
            // combiner may still hold a pointer to it.
            std::process::abort();
        }
    }
}

enum PoppedSlotState {
    Empty,
    Pending(FlatCombinerNodePtr),
    DoneNeedsUnpark(std::thread::Thread),
    Finished,
}

struct CombinerBatch<'a, 'mvcc, S: FlatCombinerSpec> {
    queue: &'a FlatCombinerQueue<S>,
    slots: [PoppedSlotState; MAX_V8_BATCH_ADMISSION_MAX],
    popped_len: usize,
    processed_len: usize,
    handoff_done: bool,
    _marker: std::marker::PhantomData<&'mvcc ()>,
}

impl<'a, 'mvcc, S: FlatCombinerSpec> CombinerBatch<'a, 'mvcc, S> {
    fn pop_waiters(&mut self, extra_limit: usize) -> usize {
        let limit = extra_limit.min(MAX_V8_BATCH_ADMISSION_MAX - 1);
        if limit == 0 {
            return 0;
        }
        let mut queue = self.queue.inner.lock();
        while self.popped_len < limit {
            let Some(ptr) = queue.waiters.pop_front() else {
                break;
            };
            self.slots[self.popped_len] = PoppedSlotState::Pending(ptr);
            self.popped_len += 1;
        }
        self.popped_len
    }

    /// Process waiter `idx` via a universally-quantified [`WaiterHandler`] so
    /// the waiter's borrowed request and response cannot escape to the combiner or
    /// any other writer. Returns `false` (leaving the slot `Pending` for front-requeue)
    /// if `handler.should_stop` returns `true`.
    fn try_process_waiter<H: WaiterHandler<'mvcc, S>>(&mut self, idx: usize, handler: H) -> bool {
        assert_eq!(
            idx, self.processed_len,
            "try_process_waiter must be called sequentially"
        );
        assert!(
            idx < self.popped_len,
            "waiter index {idx} out of bounds for popped_len {}",
            self.popped_len
        );
        let ptr = match self.slots[idx] {
            PoppedSlotState::Pending(ptr) => ptr,
            _ => unreachable!("slot {idx} must be Pending"),
        };
        // SAFETY: `ptr` points to a pinned stack `FlatCombinerNode<S>` queued into
        // `FlatCombinerQueue<S>`, whose waiter is parked until `BATCH_NODE_DONE` is
        // stored. Only a shared reference is created, and `payload` is exclusively
        // owned by this combiner until the `Release` store below.
        let node = unsafe { &*(ptr.0.as_ptr() as *const FlatCombinerNode<'mvcc, '_, '_, '_, S>) };
        {
            // SAFETY: Combiner exclusively owns `payload` while slot is `Pending`.
            let req_ref = unsafe {
                (*node.payload.get())
                    .req
                    .as_ref()
                    .expect("waiter req present")
            };
            if handler.should_stop(req_ref) {
                return false;
            }
        }
        // SAFETY: Combiner exclusively owns `payload` while slot is `Pending`.
        let req = unsafe {
            (*node.payload.get())
                .req
                .take()
                .expect("waiter req present")
        };
        let resp = handler.process(req);
        let thread = node.header.waiter_thread.clone();
        // SAFETY: Combiner exclusively owns `payload` until `BATCH_NODE_DONE` store.
        unsafe {
            (*node.payload.get()).result = Some(resp);
        }
        node.header.state.store(BATCH_NODE_DONE, Ordering::Release);
        self.slots[idx] = PoppedSlotState::DoneNeedsUnpark(thread);
        self.processed_len += 1;
        true
    }

    fn finish(mut self) -> usize {
        for slot in &mut self.slots[..self.processed_len] {
            if let PoppedSlotState::DoneNeedsUnpark(thread) =
                std::mem::replace(slot, PoppedSlotState::Finished)
            {
                thread.unpark();
            }
        }
        let next_thread = {
            let mut queue = self.queue.inner.lock();
            for slot in self.slots[self.processed_len..self.popped_len]
                .iter_mut()
                .rev()
            {
                if let PoppedSlotState::Pending(ptr) =
                    std::mem::replace(slot, PoppedSlotState::Finished)
                {
                    queue.waiters.push_front(ptr);
                }
            }
            self.queue.handoff_or_clear_locked(&mut queue)
        };
        self.handoff_done = true;
        if let Some(thread) = next_thread {
            thread.unpark();
        }
        self.processed_len
    }
}

impl<'mvcc, S: FlatCombinerSpec> Drop for CombinerBatch<'_, 'mvcc, S> {
    fn drop(&mut self) {
        if self.handoff_done {
            return;
        }
        for slot in &mut self.slots[..self.popped_len] {
            match std::mem::replace(slot, PoppedSlotState::Finished) {
                PoppedSlotState::Empty | PoppedSlotState::Finished => {}
                PoppedSlotState::Pending(ptr) => {
                    // SAFETY: Waiter stack node is pinned until `BATCH_NODE_DONE` store.
                    let node = unsafe {
                        &*(ptr.0.as_ptr() as *const FlatCombinerNode<'mvcc, '_, '_, '_, S>)
                    };
                    let thread = node.header.waiter_thread.clone();
                    // SAFETY: Exclusive access to `payload` until `Release` store.
                    unsafe {
                        (*node.payload.get()).result = Some(S::panic_resp());
                    }
                    node.header.state.store(BATCH_NODE_DONE, Ordering::Release);
                    thread.unpark();
                }
                PoppedSlotState::DoneNeedsUnpark(thread) => {
                    thread.unpark();
                }
            }
        }
        let next_thread = {
            let mut queue = self.queue.inner.lock();
            self.queue.handoff_or_clear_locked(&mut queue)
        };
        if let Some(thread) = next_thread {
            thread.unpark();
        }
    }
}

impl<S: FlatCombinerSpec> FlatCombinerQueue<S> {
    fn handoff_or_clear_locked(
        &self,
        queue: &mut FlatCombinerQueueState,
    ) -> Option<std::thread::Thread> {
        if let Some(next_ptr) = queue.waiters.pop_front() {
            // SAFETY: `FlatCombinerNode<S>` is `#[repr(C)]` with
            // `header: FlatCombinerNodeHeader` at offset 0, and waiter stack node is
            // pinned until `BATCH_NODE_BECOME_COMBINER` store.
            let next = unsafe { &*(next_ptr.0.as_ptr() as *const FlatCombinerNodeHeader) };
            let thread = next.waiter_thread.clone();
            #[cfg(feature = "bench")]
            // SAFETY: Exclusive access to `handoff_at` until `Release` store.
            unsafe {
                *next.handoff_at.get() = Some(std::time::Instant::now());
            }
            next.state
                .store(BATCH_NODE_BECOME_COMBINER, Ordering::Release);
            Some(thread)
        } else {
            queue.combiner_running = false;
            None
        }
    }

    /// # Safety
    ///
    /// - The caller must exclusively hold the `combiner_running` token; at most one `CombinerBatch`
    ///   may exist at a time for this queue.
    /// - All concurrent callers sharing this `FlatCombinerQueue<S>` must use the same `'mvcc` owner
    ///   (the owner of `self`), and every parked waiter's `'mvcc` borrow must remain valid at least
    ///   until its `BATCH_NODE_DONE` or `BATCH_NODE_BECOME_COMBINER` transition completes.
    /// - Any `WaiterHandler<'mvcc, S>` used with the returned `CombinerBatch` must only construct
    ///   `S::Resp<'mvcc, 'mem>` borrowing from that same `'mvcc` owner.
    unsafe fn begin_batch<'a, 'mvcc>(&'a self) -> CombinerBatch<'a, 'mvcc, S> {
        CombinerBatch {
            queue: self,
            slots: std::array::from_fn(|_| PoppedSlotState::Empty),
            popped_len: 0,
            processed_len: 0,
            handoff_done: false,
            _marker: std::marker::PhantomData,
        }
    }

    /// # Safety
    ///
    /// - All concurrent callers submitting to this `FlatCombinerQueue<S>` must share the same
    ///   `'mvcc` owner, and every waiter's `'mvcc` borrow must outlive its parked wait
    ///   (`BATCH_NODE_DONE` / `BATCH_NODE_BECOME_COMBINER`).
    /// - `run_combiner` and any `WaiterHandler<'mvcc, S>` it invokes must only construct
    ///   `S::Resp<'mvcc, 'mem>` borrowing from that same `'mvcc` owner.
    unsafe fn submit<'mvcc, 'mem, 'g, 'w, F>(
        &self,
        req: S::Req<'mvcc, 'mem, 'g, 'w>,
        #[cfg(feature = "bench")] on_wait: impl FnOnce(u64),
        #[cfg(feature = "bench")] on_handoff: impl FnOnce(u64),
        run_combiner: F,
    ) -> S::Resp<'mvcc, 'mem>
    where
        'w: 'g,
        F: FnOnce(S::Req<'mvcc, 'mem, 'g, 'w>, CombinerBatch<'_, 'mvcc, S>) -> S::Resp<'mvcc, 'mem>,
    {
        let is_combiner = {
            let mut queue = self.inner.lock();
            if !queue.combiner_running {
                queue.combiner_running = true;
                true
            } else {
                false
            }
        };

        if is_combiner {
            // SAFETY: Caller upholds the shared `'mvcc` owner contract for `self`.
            let batch = unsafe { self.begin_batch() };
            return run_combiner(req, batch);
        }

        let node = std::pin::pin!(FlatCombinerNode::<'mvcc, 'mem, 'g, 'w, S> {
            header: FlatCombinerNodeHeader {
                state: AtomicU8::new(BATCH_NODE_WAITING),
                waiter_thread: std::thread::current(),
                #[cfg(feature = "bench")]
                enqueued_at: std::time::Instant::now(),
                #[cfg(feature = "bench")]
                handoff_at: std::cell::UnsafeCell::new(None),
            },
            payload: std::cell::UnsafeCell::new(FlatCombinerPayload {
                req: Some(req),
                result: None,
            }),
            _pin: std::marker::PhantomPinned,
        });
        // SAFETY: `node` is pinned on this stack frame until the park loop below
        // observes `DONE` or `BECOME_COMBINER` (and `ParkedNodeGuard` aborts on unwind
        // while `WAITING`). Only a shared `&FlatCombinerNode` is ever created.
        let node_ptr = FlatCombinerNodePtr(NonNull::from(node.as_ref().get_ref()).cast());
        {
            let mut queue = self.inner.lock();
            if !queue.combiner_running {
                queue.combiner_running = true;
                drop(queue);
                // SAFETY: Caller upholds the shared `'mvcc` owner contract for `self`.
                let batch = unsafe { self.begin_batch() };
                // SAFETY: Never enqueued; exclusively owned by this thread.
                let immediate_req =
                    unsafe { (*node.payload.get()).req.take().expect("node req present") };
                return run_combiner(immediate_req, batch);
            }
            queue.waiters.push_back(node_ptr);
        }

        let park_guard = ParkedNodeGuard(&node.header.state);
        let final_state = loop {
            let state = node.header.state.load(Ordering::Acquire);
            if state != BATCH_NODE_WAITING {
                break state;
            }
            std::thread::park();
        };
        drop(park_guard);

        if final_state == BATCH_NODE_DONE {
            #[cfg(feature = "bench")]
            on_wait(
                node.header
                    .enqueued_at
                    .elapsed()
                    .as_nanos()
                    .min(u64::MAX as u128) as u64,
            );
            // SAFETY: `Acquire` observed `BATCH_NODE_DONE`; combiner no longer accesses `node`.
            return unsafe {
                (*node.payload.get())
                    .result
                    .take()
                    .expect("combiner populated waiter result")
            };
        }

        // Bind the `combiner_running` token immediately to `CombinerBatch` before any
        // callbacks so a panic in `on_wait` or `on_handoff` still releases/hands off
        // the combiner role cleanly.
        // SAFETY: Caller upholds the shared `'mvcc` owner contract for `self`.
        let batch = unsafe { self.begin_batch() };
        #[cfg(feature = "bench")]
        on_wait(
            node.header
                .enqueued_at
                .elapsed()
                .as_nanos()
                .min(u64::MAX as u128) as u64,
        );
        #[cfg(feature = "bench")]
        // SAFETY: `Acquire` observed `BECOME_COMBINER`; combiner no longer accesses `node`.
        if let Some(handoff_at) = unsafe { (*node.header.handoff_at.get()).take() } {
            on_handoff(handoff_at.elapsed().as_nanos().min(u64::MAX as u128) as u64);
        }
        // SAFETY: Handed `BECOME_COMBINER`; this node owns the `combiner_running` token.
        let handoff_req = unsafe { (*node.payload.get()).req.take().expect("node req present") };
        run_combiner(handoff_req, batch)
    }

    #[cfg(test)]
    fn is_combiner_running(&self) -> bool {
        self.inner.lock().combiner_running
    }

    #[cfg(test)]
    fn waiter_len(&self) -> usize {
        self.inner.lock().waiters.len()
    }

    #[cfg(test)]
    fn set_combiner_running_for_test(&self, running: bool) {
        self.inner.lock().combiner_running = running;
    }
}

struct BatchAdmissionSpec;

impl FlatCombinerSpec for BatchAdmissionSpec {
    type Req<'mvcc, 'mem, 'g, 'w>
        = BatchAdmissionRequest<'mem, 'g, 'w>
    where
        'w: 'g;
    type Resp<'mvcc, 'mem> = Result<AdmittedV8PointPut<'mvcc, 'mem>, anyhow::Error>;

    fn panic_resp<'mvcc, 'mem>() -> Self::Resp<'mvcc, 'mem> {
        Err(anyhow::anyhow!(
            "batch admission combiner exited unexpectedly"
        ))
    }
}

struct BatchAdmissionWaiterHandler<'mvcc> {
    mvcc: &'mvcc LsmMvccInner,
    #[cfg(test)]
    idx: usize,
}

impl<'mvcc> WaiterHandler<'mvcc, BatchAdmissionSpec> for BatchAdmissionWaiterHandler<'mvcc> {
    fn should_stop<'mem, 'g, 'w>(&self, req: &BatchAdmissionRequest<'mem, 'g, 'w>) -> bool
    where
        'w: 'g,
    {
        let stop = !req.prepared.point_scratch.has_async_credit()
            && req.memtable.v8_parallel_remaining_inflight_tickets() == Some(0);
        #[cfg(feature = "bench")]
        if stop {
            req.memtable
                .write_profile()
                .record_wal_v8_batch_admission_backpressure_stop();
        }
        stop
    }

    fn process<'mem, 'g, 'w>(
        self,
        req: BatchAdmissionRequest<'mem, 'g, 'w>,
    ) -> Result<AdmittedV8PointPut<'mvcc, 'mem>, anyhow::Error>
    where
        'mem: 'mem,
        'w: 'g,
    {
        #[cfg(test)]
        if let Some(hook) = self
            .mvcc
            .batch_admission_waiter_hook_for_test
            .lock()
            .clone()
        {
            hook(self.idx);
        }
        #[cfg(feature = "bench")]
        let mut no_cpu_attr = None;
        self.mvcc.admit_v8_point_put_locked(
            req.prepared,
            req.memtable,
            req.guard,
            #[cfg(feature = "bench")]
            &mut no_cpu_attr,
        )
    }
}

struct BatchAdmissionRequest<'mem, 'g, 'w> {
    prepared: PreparedV8PointPut<'mem>,
    memtable: &'mem MemTable,
    guard: Option<&'g mut crate::wal::v8::leader::WriteExecutionGuard<'w>>,
}
type WalPublish = (u64, Vec<u8>, Vec<u8>, Option<u64>);
#[cfg(test)]
type BatchAdmissionWaiterHook = Arc<dyn Fn(usize) + Send + Sync>;
#[cfg(test)]
type BatchAdmissionResultObserver = Arc<dyn Fn(u64, Option<u64>) + Send + Sync>;

#[cfg(test)]
thread_local! {
    static V8_NATIVE_PREP_PERMITS_TEST_OVERRIDE: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) struct V8NativePrepPermitsTestGuard {
    previous: Option<usize>,
}

#[cfg(test)]
impl V8NativePrepPermitsTestGuard {
    pub(crate) fn set(permits: usize) -> Self {
        let clamped = permits.clamp(1, MAX_V8_NATIVE_PREP_PERMITS);
        let previous =
            V8_NATIVE_PREP_PERMITS_TEST_OVERRIDE.with(|cell| cell.replace(Some(clamped)));

        Self { previous }
    }
}

#[cfg(test)]
impl Drop for V8NativePrepPermitsTestGuard {
    fn drop(&mut self) {
        V8_NATIVE_PREP_PERMITS_TEST_OVERRIDE.with(|cell| cell.set(self.previous));
    }
}

fn parse_v8_native_prep_permits(
    value: Option<&std::ffi::OsStr>,
    env_name: &str,
) -> anyhow::Result<Option<usize>> {
    let Some(raw) = value else {
        return Ok(None);
    };
    let text = raw
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("{env_name} must be valid UTF-8"))?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    match trimmed.parse::<usize>() {
        Ok(permits) if (1..=MAX_V8_NATIVE_PREP_PERMITS).contains(&permits) => Ok(Some(permits)),
        Ok(other) => anyhow::bail!(
            "unsupported {env_name}={other}; expected an integer in 1..={MAX_V8_NATIVE_PREP_PERMITS}"
        ),
        Err(err) => anyhow::bail!(
            "invalid {env_name}={text:?}; expected an integer in 1..={MAX_V8_NATIVE_PREP_PERMITS}: {err}"
        ),
    }
}

fn resolve_v8_native_prep_permits(
    prod_value: Option<&std::ffi::OsStr>,
    #[cfg(feature = "bench")] bench_value: Option<&std::ffi::OsStr>,
) -> anyhow::Result<usize> {
    #[cfg(test)]
    if let Some(permits) = V8_NATIVE_PREP_PERMITS_TEST_OVERRIDE.with(std::cell::Cell::get) {
        return Ok(permits.clamp(1, MAX_V8_NATIVE_PREP_PERMITS));
    }
    if let Some(permits) = parse_v8_native_prep_permits(prod_value, WAL_V8_NATIVE_PREP_PERMITS_ENV)?
    {
        return Ok(permits);
    }
    #[cfg(feature = "bench")]
    if let Some(permits) =
        parse_v8_native_prep_permits(bench_value, BENCH_V8_NATIVE_PREP_PERMITS_ENV)?
    {
        return Ok(permits);
    }

    Ok(DEFAULT_V8_NATIVE_PREP_PERMITS)
}

pub(crate) fn v8_native_preparation_permits_from_env() -> anyhow::Result<usize> {
    resolve_v8_native_prep_permits(
        std::env::var_os(WAL_V8_NATIVE_PREP_PERMITS_ENV).as_deref(),
        #[cfg(feature = "bench")]
        std::env::var_os(BENCH_V8_NATIVE_PREP_PERMITS_ENV).as_deref(),
    )
}

struct PreparedV8PointPut<'a> {
    prefixed: Vec<u8>,
    point_scratch: crate::wal::v8::leader::WalV8PointAdmissionScratch<'a>,
    point_buffer_preallocated: bool,
}

struct AdmittedV8PointPut<'mvcc, 'mem> {
    commit_ts: u64,
    prefixed: Vec<u8>,
    ticket: Option<u64>,
    frame_job: Option<crate::wal::v8::leader::WalV8FrameJob<'mem>>,
    _unwind_guard: VersionedCommitUnwindGuard<'mvcc>,
}

enum VersionedWalFrameJob<'a> {
    V7(Box<crate::wal::WalV7FrameJob>),
    V8(Box<crate::wal::v8::leader::WalV8FrameJob<'a>>),
}

#[cfg(feature = "bench")]
struct WalCpuPhaseTimer {
    started: Option<(std::time::Instant, u64)>,
}

#[cfg(feature = "bench")]
impl WalCpuPhaseTimer {
    fn start(enabled: bool) -> Self {
        Self {
            started: enabled.then(|| {
                (
                    std::time::Instant::now(),
                    crate::wal::v8::digest::thread_cpu_time_ns(),
                )
            }),
        }
    }

    fn finish(self) -> (u64, u64) {
        let Some((wall_started, cpu_started)) = self.started else {
            return (0, 0);
        };
        (
            wall_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(cpu_started),
        )
    }
}

/// A caught versioned-WAL panic cannot leave an outstanding reservation without closing
/// admission. The synchronous append may already have written or synced its
/// batch, so conservatively require recovery even if the panic preceded I/O.
struct VersionedCommitUnwindGuard<'a> {
    mvcc: &'a LsmMvccInner,
    commit_ts: u64,
    enabled: bool,
}

impl Drop for VersionedCommitUnwindGuard<'_> {
    fn drop(&mut self) {
        if self.enabled && std::thread::panicking() {
            self.mvcc.poison_commit_ts(self.commit_ts);
        }
    }
}

pub(crate) struct CommittedTxnData {
    pub(crate) write_set: HashSet<Bytes>,
    // Stored for watermark/GC purposes; currently only write_set is read during
    // conflict detection. Suppress dead_code until GC consumes these fields.
    #[allow(dead_code)]
    pub(crate) read_ts: u64,
    #[allow(dead_code)]
    pub(crate) commit_ts: u64,
}

#[self_referencing]
pub(crate) struct DeferredBatchPublish {
    entries: Vec<(Bytes, Bytes)>,
    #[borrows(entries)]
    #[not_covariant]
    refs: Vec<(KeySlice<'this>, &'this [u8])>,
}

impl DeferredBatchPublish {
    pub(crate) fn from_entries(entries: Vec<(Bytes, Bytes)>) -> Self {
        DeferredBatchPublishBuilder {
            entries,
            refs_builder: |entries| {
                entries
                    .iter()
                    .map(|(k, v)| (KeySlice::from_slice(k.as_ref()), v.as_ref()))
                    .collect()
            },
        }
        .build()
    }

    pub(crate) fn from_entries_without_refs(entries: Vec<(Bytes, Bytes)>) -> Self {
        DeferredBatchPublishBuilder {
            entries,
            refs_builder: |_| Vec::new(),
        }
        .build()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.borrow_entries().is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.borrow_entries().len()
    }

    pub(crate) fn is_delete_only(&self) -> bool {
        self.borrow_entries()
            .iter()
            .all(|(_, value)| value.as_ref() == TOMBSTONE_VALUE)
    }

    pub(crate) fn has_borrowed_refs(&self) -> bool {
        self.with_refs(|refs| !refs.is_empty()) || self.borrow_entries().is_empty()
    }

    pub(crate) fn with_borrowed_refs<R>(&self, f: impl FnOnce(&[(KeySlice<'_>, &[u8])]) -> R) -> R {
        self.with_refs(|refs| f(refs.as_slice()))
    }

    pub(crate) fn into_entries(self) -> Vec<(Bytes, Bytes)> {
        self.into_heads().entries
    }
}

#[cfg(test)]
type V8PointStage1Hook = Arc<dyn Fn() + Send + Sync>;
#[cfg(test)]
type V8PointStage3Hook = Arc<dyn Fn(u64) + Send + Sync>;
#[cfg(test)]
type V8PointStage3ErrorHook = Arc<dyn Fn(u64) -> Option<String> + Send + Sync>;

pub(crate) struct LsmMvccInner {
    instance_id: u64,
    pub(crate) write_lock: crate::wal::mutex_diagnostics::SequencerLock,
    /// Fairly serialize native preparation without holding the sequencer lock
    /// across buffer backpressure. Release before durability or publication so
    /// multiple admitted groups remain in flight.
    native_preparation: Arc<tokio::sync::Semaphore>,
    /// Bounded parallel preparation permits for V8 native async Point Put.
    /// Held only across Stage 1 (prepare) and Stage 2 (ordered admission),
    /// then released before Stage 3 (encoding/DATA submission) and durability.
    v8_native_preparation: Arc<tokio::sync::Semaphore>,
    v8_native_preparation_permits: usize,
    pub(crate) commit_lock: Mutex<()>,
    pub(crate) reader_lock: RwLock<()>,
    pub(crate) current_ts: AtomicU64,
    next_commit_ts: AtomicU64,
    #[allow(dead_code)]
    recorded_at_high_water: Mutex<Option<crate::pitr::RecordedAt>>,
    publication: Mutex<PublicationState>,
    publication_condvar: Condvar,
    async_publication_changed: tokio::sync::Notify,
    /// Mirror of `publication.{admission_open, poisoned_at}`, so the write path
    /// can reject a reservation without taking the publication lock.
    ///
    /// A writer reads this before and after allocating a commit timestamp; the
    /// barrier stores it (sequentially consistent, both sides) before it reads
    /// `next_commit_ts` for its drain target. That pairing is what makes the
    /// drain exact: if a writer's second read still sees the gate open, its
    /// allocation is ordered before the barrier's target read and the barrier
    /// waits for it; otherwise the writer undoes the allocation.
    commit_gate: AtomicBool,
    /// Mirror of `publication.next_to_publish`, stored under the publication
    /// lock and read by waiters without it. See `await_publication`.
    frontier: AtomicU64,
    /// Live commit reservations. A ready timestamp may already be visible
    /// while its original publisher is still returning; that reservation stays
    /// counted until the publisher completes. Barriers conservatively wait
    /// for every earlier attempt to finish publication or retire.
    in_flight: AtomicU64,
    /// Opt-in, bounded diagnostics for synchronous MVCC publication. These
    /// are kept on the sequencer so the benchmark samples the real lock and
    /// wait paths without changing the production API.
    #[cfg(feature = "bench")]
    publication_diagnostics: PublicationDiagnostics,
    pub(crate) watermark: Watermark,
    pub(crate) committed_txns: Arc<Mutex<BTreeMap<u64, CommittedTxnData>>>,
    #[cfg(test)]
    pub(crate) v8_point_stage1_hook: Mutex<Option<V8PointStage1Hook>>,
    #[cfg(test)]
    pub(crate) v8_point_stage3_hook: Mutex<Option<V8PointStage3Hook>>,
    #[cfg(test)]
    pub(crate) v8_point_stage3_error_hook: Mutex<Option<V8PointStage3ErrorHook>>,
    batch_admission_queue: FlatCombinerQueue<BatchAdmissionSpec>,
    #[cfg(test)]
    batch_admission_max_override: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    batch_admission_waiter_hook_for_test: Mutex<Option<BatchAdmissionWaiterHook>>,
    #[cfg(test)]
    batch_admission_result_observer_for_test: Mutex<Option<BatchAdmissionResultObserver>>,
}

struct PublicationState {
    admission_open: bool,
    fence_generation: u64,
    next_to_publish: u64,
    retired: BTreeSet<u64>,
    /// Memtable publication is complete, but an earlier reservation still
    /// prevents these timestamps from joining the visible prefix.
    ready: BTreeSet<u64>,
    poisoned_at: Option<u64>,
    /// How many barrier drain callers are waiting on `publication_condvar`.
    /// Publishers only signal `publication_condvar` when this is nonzero, so
    /// the common path pays no condvar wakeup.
    waiters: usize,
    /// Synchronous publishers whose spin budget exhausted, keyed by their
    /// assigned `commit_ts` so frontier advancement / poison only notifies the
    /// covered publishers.
    parked_publishers: BTreeMap<u64, Arc<PublicationSignal>>,
}

#[derive(Default)]
struct PublicationSignal {
    notified: Mutex<bool>,
    changed: Condvar,
}

impl PublicationSignal {
    fn notify(&self) {
        *self.notified.lock() = true;
        self.changed.notify_one();
    }

    /// Returns whether the condition variable wait timed out.
    fn wait_timed_out(&self) -> bool {
        let mut notified = self.notified.lock();
        let timed_out = !*notified
            && self
                .changed
                .wait_for(&mut notified, DRAIN_RECHECK)
                .timed_out();
        *notified = false;
        timed_out
    }
}

enum PublicationWakeups {
    None,
    One(Arc<PublicationSignal>),
    Many(Vec<Arc<PublicationSignal>>),
}

impl PublicationWakeups {
    fn push(&mut self, thread: Arc<PublicationSignal>) {
        match std::mem::replace(self, Self::None) {
            Self::None => *self = Self::One(thread),
            Self::One(first) => *self = Self::Many(vec![first, thread]),
            Self::Many(mut list) => {
                list.push(thread);
                *self = Self::Many(list);
            }
        }
    }

    fn notify_all(self) {
        match self {
            Self::None => {}
            Self::One(thread) => thread.notify(),
            Self::Many(list) => {
                for thread in list {
                    thread.notify();
                }
            }
        }
    }
}

/// Ownership outcome of waiting in [`LsmMvccInner::await_publication`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublicationWaitOutcome {
    /// The spin loop observed `frontier > commit_ts`; the caller still owns
    /// `in_flight` retirement.
    SpinCompleted,
    /// The waiter exhausted spinning, waited under `self.publication`, and
    /// retired `in_flight` before releasing the lock.
    RetiredUnderLock,
}

#[cfg(feature = "bench")]
const MAX_PUBLICATION_DIAGNOSTIC_SAMPLES: usize = 16_384;

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
/// Publication path taken by a sampled commit timestamp.
pub enum MvccPublicationPath {
    #[default]
    Unclassified,
    Poisoned,
    AlreadyPublished,
    InOrder,
    OutOfOrder,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
/// Reason a sampled publication stopped spinning for its predecessor.
pub enum MvccPublicationSpinExit {
    #[default]
    NotRequired,
    FrontierAdvanced,
    BudgetExhausted,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
/// Per-call synchronous MVCC publication measurements for benchmark diagnosis.
pub struct MvccPublicationObservation {
    pub sample_sequence: u64,
    pub commit_ts: u64,
    pub next_to_publish_at_entry: u64,
    pub distance_at_entry: i64,
    pub next_to_publish_at_decision: u64,
    pub distance_at_decision: i64,
    pub path: MvccPublicationPath,
    pub frontier_timestamps_advanced: u64,
    pub waited_for_predecessor: bool,
    pub publication_lock_acquisitions: u64,
    pub publication_lock_wait_wall_ns: u64,
    pub publication_lock_wait_cpu_ns: u64,
    pub spin_limit: u32,
    pub spin_iterations: u32,
    pub spin_exit: MvccPublicationSpinExit,
    /// Counts waits on a publication-owned condition variable, independent of thread park tokens.
    pub condvar_wait_calls: u64,
    pub condvar_returns: u64,
    pub condvar_frontier_advanced_returns: u64,
    pub condvar_timeout_returns: u64,
    pub condvar_wait_wall_ns: u64,
    pub condvar_wait_cpu_ns: u64,
    pub total_wall_ns: u64,
    pub total_thread_cpu_ns: u64,
}

#[cfg(feature = "bench")]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
/// Bounded sample set and accounting for MVCC publication diagnostics.
pub struct MvccPublicationDiagnosticsSnapshot {
    pub sample_every: u64,
    pub selected_samples: u64,
    pub dropped_samples: u64,
    pub samples: Vec<MvccPublicationObservation>,
}

#[cfg(feature = "bench")]
#[derive(Default)]
struct PublicationDiagnostics {
    sample_every: AtomicU64,
    selected_samples: AtomicU64,
    dropped_samples: AtomicU64,
    samples: Mutex<Vec<MvccPublicationObservation>>,
}

#[cfg(feature = "bench")]
#[derive(Default)]
struct MvccPublicationSampleBuilder {
    observation: MvccPublicationObservation,
    started_at: Option<std::time::Instant>,
    thread_cpu_started_ns: u64,
}

#[cfg(feature = "bench")]
impl MvccPublicationSampleBuilder {
    fn new(sample_sequence: u64, commit_ts: u64, next_to_publish_at_entry: u64) -> Self {
        Self {
            observation: MvccPublicationObservation {
                sample_sequence,
                commit_ts,
                next_to_publish_at_entry,
                distance_at_entry: timestamp_distance(commit_ts, next_to_publish_at_entry),
                ..MvccPublicationObservation::default()
            },
            started_at: Some(std::time::Instant::now()),
            thread_cpu_started_ns: crate::wal::v8::digest::thread_cpu_time_ns(),
        }
    }

    fn finish(mut self) -> MvccPublicationObservation {
        if let Some(started_at) = self.started_at.take() {
            self.observation.total_wall_ns = duration_ns(started_at.elapsed());
        }
        self.observation.total_thread_cpu_ns =
            crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(self.thread_cpu_started_ns);

        self.observation
    }
}

#[cfg(feature = "bench")]
impl PublicationDiagnostics {
    fn configure(&self, sample_every: u64) {
        self.sample_every.store(0, Ordering::Release);
        self.selected_samples.store(0, Ordering::Relaxed);
        self.dropped_samples.store(0, Ordering::Relaxed);
        self.samples.lock().clear();
        self.sample_every.store(sample_every, Ordering::Release);
    }

    fn start_sample(
        &self,
        commit_ts: u64,
        read_frontier: impl FnOnce() -> u64,
    ) -> Option<MvccPublicationSampleBuilder> {
        let sample_every = self.sample_every.load(Ordering::Relaxed);
        if sample_every == 0 || !commit_ts.is_multiple_of(sample_every) {
            return None;
        }

        let sample_sequence = self.selected_samples.fetch_add(1, Ordering::Relaxed);
        let next_to_publish_at_entry = read_frontier();

        Some(MvccPublicationSampleBuilder::new(
            sample_sequence,
            commit_ts,
            next_to_publish_at_entry,
        ))
    }

    fn record(&self, observation: MvccPublicationObservation) {
        let mut samples = self.samples.lock();
        if samples.len() < MAX_PUBLICATION_DIAGNOSTIC_SAMPLES {
            samples.push(observation);
        } else {
            self.dropped_samples.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn snapshot(&self) -> MvccPublicationDiagnosticsSnapshot {
        MvccPublicationDiagnosticsSnapshot {
            sample_every: self.sample_every.load(Ordering::Relaxed),
            selected_samples: self.selected_samples.load(Ordering::Relaxed),
            dropped_samples: self.dropped_samples.load(Ordering::Relaxed),
            samples: self.samples.lock().clone(),
        }
    }
}

#[cfg(feature = "bench")]
fn timestamp_distance(commit_ts: u64, next_to_publish: u64) -> i64 {
    if commit_ts >= next_to_publish {
        commit_ts
            .saturating_sub(next_to_publish)
            .min(i64::MAX as u64) as i64
    } else {
        -(next_to_publish
            .saturating_sub(commit_ts)
            .min(i64::MAX as u64) as i64)
    }
}

#[cfg(feature = "bench")]
fn duration_ns(duration: std::time::Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}

/// Explicit entry kind for [`LsmMvccInner::write_batch_wal_only`].
///
/// Replaces the previous `bool` (`is_tombstone`) + byte-sniffing heuristic
/// so callers unambiguously tell the write path whether a value is raw,
/// already kind-prefixed, or a tombstone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BatchEntryKind {
    Delete,
    PutRaw,
    PutPrefixed,
}

impl LsmMvccInner {
    pub(crate) async fn native_preparation_permit(
        &self,
    ) -> anyhow::Result<tokio::sync::OwnedSemaphorePermit> {
        Ok(Arc::clone(&self.native_preparation).acquire_owned().await?)
    }

    pub(crate) async fn v8_native_preparation_permit(
        &self,
    ) -> anyhow::Result<tokio::sync::OwnedSemaphorePermit> {
        Ok(Arc::clone(&self.v8_native_preparation)
            .acquire_owned()
            .await?)
    }

    pub(crate) fn v8_native_preparation_permits(&self) -> usize {
        self.v8_native_preparation_permits
    }

    #[cfg(test)]
    pub(crate) fn v8_native_preparation_available_permits(&self) -> usize {
        self.v8_native_preparation.available_permits()
    }

    pub(crate) fn instance_id(&self) -> u64 {
        self.instance_id
    }

    #[allow(dead_code)]
    pub(crate) fn stop_commit_admission_and_capture(&self) -> anyhow::Result<Option<u64>> {
        self.stop_commit_admission(false)
            .map(|(_, current)| current)
    }

    /// Drain a sync without replacing an existing owner's admission fence.
    #[cfg(target_os = "linux")]
    pub(crate) fn stop_commit_admission_for_sync(&self) -> anyhow::Result<bool> {
        self.stop_commit_admission(true)
            .map(|(was_open, _)| was_open)
    }

    fn stop_commit_admission(
        &self,
        preserve_closed_fence: bool,
    ) -> anyhow::Result<(bool, Option<u64>)> {
        let mut publication = self.publication.lock();
        anyhow::ensure!(
            publication.poisoned_at.is_none(),
            "commit publication barrier requires recovery"
        );
        let was_open = publication.admission_open;
        if was_open || !preserve_closed_fence {
            publication.fence_generation = publication
                .fence_generation
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("commit admission fence generation exhausted"))?;
        }
        publication.admission_open = false;
        // Before reading the drain target: a writer that still sees the gate
        // open must have allocated below it. See `commit_gate`.
        self.commit_gate.store(true, Ordering::SeqCst);
        publication.waiters += 1;
        // Timed rather than indefinite: a writer that completes on the
        // lock-free publication path decrements `in_flight` without taking
        // this lock, so its signal can be missed. Rechecking after each
        // timeout is what makes that safe; the timeout only bounds how much
        // delay a missed signal can add, and the drain is normally immediate.
        while self.in_flight.load(Ordering::SeqCst) != 0 && publication.poisoned_at.is_none() {
            self.publication_condvar
                .wait_for(&mut publication, DRAIN_RECHECK);
        }
        publication.waiters -= 1;
        if publication.poisoned_at.is_some() {
            publication.admission_open = true;
            // The gate stays closed: a poisoned sequencer refuses writes until
            // the database is reopened, whether or not the barrier was armed.
            self.publication_condvar.notify_all();
            self.async_publication_changed.notify_waiters();
            anyhow::bail!("commit publication barrier requires recovery");
        }
        // Every commit admitted so far has now published or been retired, so
        // ordered publication can start from a frontier consistent with the
        // timestamps that already went out: everything below it is visible, and
        // the retired holes above it are skipped.
        publication.next_to_publish = publication
            .next_to_publish
            .max(self.current_ts.load(Ordering::Acquire).saturating_add(1));
        loop {
            let next = publication.next_to_publish;
            if !publication.retired.remove(&next) {
                break;
            }
            publication.next_to_publish = next.saturating_add(1);
        }
        self.publish_frontier(&publication);
        let current = self.current_ts.load(Ordering::Acquire);

        Ok((was_open, (current != 0).then_some(current)))
    }

    #[allow(dead_code)]
    pub(crate) fn resume_commit_admission(&self) {
        let mut publication = self.publication.lock();
        publication.admission_open = true;
        // Only reopen the lock-free path while the sequencer is healthy; a
        // poisoned one must keep refusing writes until it is reopened.
        if publication.poisoned_at.is_none() {
            self.commit_gate.store(false, Ordering::SeqCst);
        }
        self.publication_condvar.notify_all();
        self.async_publication_changed.notify_waiters();
    }

    pub(crate) fn closed_admission_generation(&self) -> Option<u64> {
        let publication = self.publication.lock();

        (!publication.admission_open).then_some(publication.fence_generation)
    }

    pub(crate) fn resume_commit_admission_if_generation(&self, generation: u64) -> bool {
        let mut publication = self.publication.lock();
        if publication.admission_open
            || publication.fence_generation != generation
            || publication.poisoned_at.is_some()
        {
            return false;
        }
        publication.admission_open = true;
        self.commit_gate.store(false, Ordering::SeqCst);
        self.publication_condvar.notify_all();
        self.async_publication_changed.notify_waiters();

        true
    }

    pub(crate) fn wait_for_commit_admission_open(&self, timeout: std::time::Duration) {
        let deadline = std::time::Instant::now() + timeout;
        let mut publication = self.publication.lock();
        while !publication.admission_open && publication.poisoned_at.is_none() {
            let Some(remaining) = deadline.checked_duration_since(std::time::Instant::now()) else {
                break;
            };
            if remaining.is_zero() {
                break;
            }
            if self
                .publication_condvar
                .wait_for(&mut publication, remaining)
                .timed_out()
            {
                break;
            }
        }
    }

    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn commit_admission_is_open(&self) -> bool {
        self.publication.lock().admission_open
    }

    fn encode_internal_key_bytes(user_key: &[u8], ts: u64, shared: bool) -> Bytes {
        if shared {
            let mut buf = Vec::with_capacity(encoded_internal_key_len(user_key.len()) + 1);
            encode_internal_key_to_buf(&mut buf, user_key, ts);
            Bytes::from(buf)
        } else {
            Bytes::from(encode_internal_key(user_key, ts))
        }
    }

    #[cfg(test)]
    pub fn new(initial_ts: u64) -> Self {
        let permits =
            v8_native_preparation_permits_from_env().unwrap_or(DEFAULT_V8_NATIVE_PREP_PERMITS);
        Self::new_with_v8_native_prep_permits(initial_ts, permits)
    }

    #[cfg(test)]
    pub(crate) fn try_new(initial_ts: u64) -> anyhow::Result<Self> {
        let permits = v8_native_preparation_permits_from_env()?;
        Ok(Self::new_with_v8_native_prep_permits(initial_ts, permits))
    }

    pub(crate) fn new_with_v8_native_prep_permits(
        initial_ts: u64,
        v8_native_preparation_permits: usize,
    ) -> Self {
        let instance_id = NEXT_MVCC_INSTANCE_ID.fetch_add(1, Ordering::Relaxed);
        assert!(instance_id != 0, "MVCC instance identity exhausted");

        Self {
            instance_id,
            write_lock: crate::wal::mutex_diagnostics::SequencerLock::new(),
            native_preparation: Arc::new(tokio::sync::Semaphore::new(1)),
            v8_native_preparation: Arc::new(tokio::sync::Semaphore::new(
                v8_native_preparation_permits,
            )),
            v8_native_preparation_permits,
            commit_lock: Mutex::new(()),
            reader_lock: RwLock::new(()),
            current_ts: AtomicU64::new(initial_ts),
            next_commit_ts: AtomicU64::new(initial_ts.saturating_add(1)),
            recorded_at_high_water: Mutex::new(None),
            publication: Mutex::new(PublicationState {
                admission_open: true,
                fence_generation: 0,
                next_to_publish: initial_ts.saturating_add(1),
                retired: BTreeSet::new(),
                ready: BTreeSet::new(),
                poisoned_at: None,
                waiters: 0,
                parked_publishers: BTreeMap::new(),
            }),
            commit_gate: AtomicBool::new(false),
            frontier: AtomicU64::new(initial_ts.saturating_add(1)),
            in_flight: AtomicU64::new(0),
            publication_condvar: Condvar::new(),
            async_publication_changed: tokio::sync::Notify::new(),
            #[cfg(feature = "bench")]
            publication_diagnostics: PublicationDiagnostics::default(),
            watermark: Watermark::new(),
            committed_txns: Arc::new(Mutex::new(BTreeMap::new())),
            #[cfg(test)]
            v8_point_stage1_hook: Mutex::new(None),
            #[cfg(test)]
            v8_point_stage3_hook: Mutex::new(None),
            #[cfg(test)]
            v8_point_stage3_error_hook: Mutex::new(None),
            batch_admission_queue: FlatCombinerQueue::default(),
            #[cfg(test)]
            batch_admission_max_override: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            batch_admission_waiter_hook_for_test: Mutex::new(None),
            #[cfg(test)]
            batch_admission_result_observer_for_test: Mutex::new(None),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_v8_batch_admission_max_for_test(&self, max: usize) {
        self.batch_admission_max_override
            .store(max.clamp(1, MAX_V8_BATCH_ADMISSION_MAX), Ordering::Relaxed);
    }

    #[inline]
    fn effective_v8_batch_admission_max(&self) -> usize {
        #[cfg(test)]
        {
            let override_val = self.batch_admission_max_override.load(Ordering::Relaxed);
            if override_val > 0 {
                return override_val;
            }
        }
        v8_batch_admission_max_from_env()
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_benchmark_publication_sample_every(&self, sample_every: u64) {
        self.publication_diagnostics.configure(sample_every);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn benchmark_publication_diagnostics(&self) -> MvccPublicationDiagnosticsSnapshot {
        self.publication_diagnostics.snapshot()
    }

    #[allow(dead_code)]
    pub fn latest_commit_ts(&self) -> u64 {
        self.current_ts.load(Ordering::Acquire)
    }

    #[allow(dead_code)]
    pub fn update_commit_ts(&self, ts: u64) -> bool {
        let mut publication = self.publication.lock();
        // No live reservations: every commit admitted so far has published or
        // been retired, so a new high-water mark cannot skip one. This is
        // advisory: a reservation between its allocation and its count is not
        // visible here. No production caller races it - both callers run on an
        // engine with no concurrent writers (a freshly opened restore staging
        // engine) or in tests.
        if self.in_flight.load(Ordering::SeqCst) != 0 {
            return false;
        }
        self.current_ts.fetch_max(ts, Ordering::Release);
        self.next_commit_ts
            .fetch_max(ts.saturating_add(1), Ordering::Release);
        publication.next_to_publish = publication.next_to_publish.max(ts.saturating_add(1));
        publication.retired.retain(|retired| *retired > ts);
        self.publish_frontier(&publication);

        if publication.waiters > 0 {
            self.publication_condvar.notify_all();
            self.async_publication_changed.notify_waiters();
        }

        true
    }

    /// Allocate the next commit timestamp.
    ///
    /// This is the hottest part of the write path: it runs once per operation,
    /// with `write_lock` held, so it allocates with a single atomic increment
    /// and checks the admission gate twice rather than serializing on the
    /// publication lock. See `commit_gate` for why the double check is what
    /// keeps the barrier's drain exact.
    pub(crate) fn reserve_commit_ts(&self) -> anyhow::Result<u64> {
        if self.commit_gate.load(Ordering::SeqCst) {
            return Err(self.commit_gate_error());
        }
        let next = self.next_commit_ts.fetch_add(1, Ordering::SeqCst);
        if next == u64::MAX || next == 0 {
            // Exhausted. Saturate so no further allocation can wrap into a low
            // timestamp - zero is only reachable through that wrap, since a
            // fresh instance allocates from one upwards - and take no
            // reservation for a commit that will never publish: a reservation
            // leaked here would leave every later barrier drain waiting.
            self.next_commit_ts.store(u64::MAX, Ordering::SeqCst);
            anyhow::bail!("commit timestamp exhausted");
        }
        // Counted before the second gate check, so a barrier that sees the gate
        // open below cannot also see zero in flight and drain past this commit.
        self.in_flight.fetch_add(1, Ordering::SeqCst);

        if self.commit_gate.load(Ordering::SeqCst) {
            // Admission closed, or the sequencer was poisoned, between the two
            // checks. Retire the allocation so the barrier's drain is not left
            // waiting for a timestamp this call will never publish.
            self.retire_commit_ts(next);
            return Err(self.commit_gate_error());
        }

        Ok(next)
    }

    /// Republish the frontier where waiters can read it without the lock.
    fn publish_frontier(&self, publication: &PublicationState) {
        self.frontier
            .store(publication.next_to_publish, Ordering::Release);
    }

    /// Finish retiring an in-flight publication under `self.publication`.
    fn finish_publication_locked(&self, publication: &PublicationState) {
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        // The barrier still drains callers whose ready timestamps were made
        // visible by another publisher but whose calls have not yet finished.
        if publication.waiters > 0 && !publication.admission_open {
            self.publication_condvar.notify_all();
            self.async_publication_changed.notify_waiters();
        }
    }

    /// Wait until `commit_ts` and every earlier commit have published or retired.
    ///
    /// Spin briefly on the mirrored frontier before parking. The caller has
    /// already registered its completed work, so a predecessor can publish it
    /// without another handoff to this thread. A missing predecessor cannot
    /// cause unbounded spinning; prefix advancement or poison wakes parked
    /// callers, which always recheck the predicate under the publication lock.
    fn await_publication(
        &self,
        commit_ts: u64,
        #[cfg(feature = "bench")] mut sample: Option<&mut MvccPublicationSampleBuilder>,
    ) -> anyhow::Result<PublicationWaitOutcome> {
        // Ready work can advance while this caller is parked. Under contention
        // or far behind a missing predecessor, leave CPU time for publishers
        // and WAL workers. Counts and distance are only scheduling hints; the
        // frontier and locked predicate still decide completion.
        let in_flight = self.in_flight.load(Ordering::Relaxed);
        let spin_limit = if in_flight > PUBLICATION_CONTENTION_THRESHOLD
            || (in_flight > PUBLICATION_DISTANCE_THRESHOLD
                && commit_ts.saturating_sub(self.frontier.load(Ordering::Acquire))
                    >= PUBLICATION_DISTANCE_THRESHOLD)
        {
            CONTENDED_PUBLICATION_SPIN_LIMIT
        } else {
            PUBLICATION_SPIN_LIMIT
        };
        #[cfg(feature = "bench")]
        if let Some(sample) = sample.as_deref_mut() {
            sample.observation.spin_limit = spin_limit;
        }
        for _spin_iteration in 0..spin_limit {
            if self.frontier.load(Ordering::Acquire) > commit_ts {
                #[cfg(feature = "bench")]
                if let Some(sample) = sample.as_deref_mut() {
                    sample.observation.spin_iterations = _spin_iteration + 1;
                    sample.observation.spin_exit = MvccPublicationSpinExit::FrontierAdvanced;
                }

                return Ok(PublicationWaitOutcome::SpinCompleted);
            }
            std::hint::spin_loop();
        }
        #[cfg(feature = "bench")]
        if let Some(sample) = sample.as_deref_mut() {
            sample.observation.spin_iterations = spin_limit;
            sample.observation.spin_exit = MvccPublicationSpinExit::BudgetExhausted;
        }
        #[cfg(feature = "bench")]
        let lock_wait_started = sample.as_ref().map(|_| std::time::Instant::now());
        #[cfg(feature = "bench")]
        let lock_wait_cpu_started = sample
            .as_ref()
            .map(|_| crate::wal::v8::digest::thread_cpu_time_ns());
        let (mut publication_lock_timer, mut publication) = crate::wal::mutex_diagnostics::lock(
            &self.publication,
            crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
        );
        #[cfg(feature = "bench")]
        if let Some(sample) = sample.as_deref_mut() {
            sample.observation.publication_lock_acquisitions += 1;
            if let Some(started) = lock_wait_started {
                sample.observation.publication_lock_wait_wall_ns = sample
                    .observation
                    .publication_lock_wait_wall_ns
                    .saturating_add(duration_ns(started.elapsed()));
            }
            if let Some(started) = lock_wait_cpu_started {
                sample.observation.publication_lock_wait_cpu_ns = sample
                    .observation
                    .publication_lock_wait_cpu_ns
                    .saturating_add(
                        crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(started),
                    );
            }
        }
        let mut signal = None;
        while publication.next_to_publish <= commit_ts {
            if publication
                .poisoned_at
                .is_some_and(|poisoned| commit_ts >= poisoned)
            {
                publication.parked_publishers.remove(&commit_ts);
                anyhow::bail!("commit sequencer requires recovery after unknown WAL durability");
            }
            let signal = signal.get_or_insert_with(|| Arc::new(PublicationSignal::default()));
            publication
                .parked_publishers
                .entry(commit_ts)
                .or_insert_with(|| Arc::clone(signal));
            #[cfg(feature = "bench")]
            let frontier_before_wait = publication.next_to_publish;
            #[cfg(feature = "bench")]
            let condvar_wait_started = sample.as_ref().map(|_| std::time::Instant::now());
            #[cfg(feature = "bench")]
            let condvar_wait_cpu_started = sample
                .as_ref()
                .map(|_| crate::wal::v8::digest::thread_cpu_time_ns());
            #[cfg(feature = "bench")]
            if let Some(sample) = sample.as_deref_mut() {
                sample.observation.condvar_wait_calls += 1;
            }
            drop(publication);
            drop(publication_lock_timer);
            let _timed_out = signal.wait_timed_out();
            #[cfg(feature = "bench")]
            if let Some(sample) = sample.as_deref_mut() {
                if let Some(started) = condvar_wait_started {
                    sample.observation.condvar_wait_wall_ns = sample
                        .observation
                        .condvar_wait_wall_ns
                        .saturating_add(duration_ns(started.elapsed()));
                }
                if let Some(started) = condvar_wait_cpu_started {
                    sample.observation.condvar_wait_cpu_ns =
                        sample.observation.condvar_wait_cpu_ns.saturating_add(
                            crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(started),
                        );
                }
            }
            #[cfg(feature = "bench")]
            let lock_wait_started = sample.as_ref().map(|_| std::time::Instant::now());
            #[cfg(feature = "bench")]
            let lock_wait_cpu_started = sample
                .as_ref()
                .map(|_| crate::wal::v8::digest::thread_cpu_time_ns());
            let (timer, guard) = crate::wal::mutex_diagnostics::lock(
                &self.publication,
                crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
            );
            publication_lock_timer = timer;
            publication = guard;
            #[cfg(feature = "bench")]
            if let Some(sample) = sample.as_deref_mut() {
                sample.observation.publication_lock_acquisitions += 1;
                if let Some(started) = lock_wait_started {
                    sample.observation.publication_lock_wait_wall_ns = sample
                        .observation
                        .publication_lock_wait_wall_ns
                        .saturating_add(duration_ns(started.elapsed()));
                }
                if let Some(started) = lock_wait_cpu_started {
                    sample.observation.publication_lock_wait_cpu_ns = sample
                        .observation
                        .publication_lock_wait_cpu_ns
                        .saturating_add(
                            crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(started),
                        );
                }
                sample.observation.condvar_returns += 1;
                sample.observation.condvar_timeout_returns += u64::from(_timed_out);
                if publication.next_to_publish > frontier_before_wait {
                    sample.observation.condvar_frontier_advanced_returns += 1;
                }
            }
        }
        publication.parked_publishers.remove(&commit_ts);
        self.finish_publication_locked(&publication);

        Ok(PublicationWaitOutcome::RetiredUnderLock)
    }

    /// The error a writer deserves when the gate is closed. Read under the
    /// publication lock so the message names the state that actually closed it.
    fn commit_gate_error(&self) -> anyhow::Error {
        let publication = self.publication.lock();

        if publication.poisoned_at.is_some() {
            anyhow::anyhow!("commit sequencer requires recovery after unknown WAL durability")
        } else {
            anyhow::anyhow!("commit admission is stopped at a PITR barrier")
        }
    }

    #[allow(dead_code)]
    pub(crate) fn next_pitr_recorded_at(
        &self,
        now: std::time::SystemTime,
    ) -> anyhow::Result<crate::pitr::RecordedAt> {
        let sampled = crate::pitr::RecordedAt::from_system_time(now)?;
        let mut high_water = self.recorded_at_high_water.lock();
        let recorded_at = high_water.map_or(sampled, |previous| previous.max(sampled));
        *high_water = Some(recorded_at);

        Ok(recorded_at)
    }

    pub(crate) fn seed_pitr_recorded_at(&self, recorded_at: Option<crate::pitr::RecordedAt>) {
        let Some(recorded_at) = recorded_at else {
            return;
        };
        let mut high_water = self.recorded_at_high_water.lock();
        *high_water = Some(high_water.map_or(recorded_at, |previous| previous.max(recorded_at)));
    }

    /// Advance visibility only across completed work, never across a missing
    /// timestamp or the poison boundary. Retired timestamps carry no data.
    fn advance_ready_publications(&self, publication: &mut PublicationState) -> PublicationWakeups {
        let previous_frontier = self.frontier.load(Ordering::Relaxed);
        let mut published = None;
        loop {
            let next = publication.next_to_publish;
            if publication.poisoned_at.is_some_and(|poison| next >= poison) {
                break;
            }
            if publication.retired.remove(&next) {
                publication.next_to_publish = next.saturating_add(1);
            } else if publication.ready.remove(&next) {
                published = Some(next);
                publication.next_to_publish = next.saturating_add(1);
            } else {
                break;
            }
        }
        if let Some(timestamp) = published {
            self.current_ts.store(timestamp, Ordering::Release);
        }
        self.publish_frontier(publication);
        let mut wake_threads = PublicationWakeups::None;
        if publication.next_to_publish != previous_frontier {
            while publication
                .parked_publishers
                .first_key_value()
                .is_some_and(|(&ts, _)| ts < publication.next_to_publish)
            {
                if let Some((_, thread)) = publication.parked_publishers.pop_first() {
                    wake_threads.push(thread);
                }
            }
            self.async_publication_changed.notify_waiters();
            if publication.waiters > 0 {
                self.publication_condvar.notify_all();
            }
        }
        wake_threads
    }

    fn guard_versioned_commit_unwind(
        &self,
        memtable: &MemTable,
        commit_ts: u64,
    ) -> VersionedCommitUnwindGuard<'_> {
        VersionedCommitUnwindGuard {
            mvcc: self,
            commit_ts,
            enabled: memtable.uses_v7_wal() || memtable.uses_v8_wal(),
        }
    }

    fn finish_v7_frame_job(
        &self,
        memtable: &MemTable,
        commit_ts: u64,
        frame_job: crate::wal::WalV7FrameJob,
    ) -> anyhow::Result<()> {
        if let Err(error) = frame_job.finish() {
            self.record_wal_append_failure(memtable, commit_ts);
            return Err(error);
        }

        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn in_flight_count_for_test(&self) -> u64 {
        self.in_flight.load(Ordering::SeqCst)
    }

    fn finish_v8_frame_job(
        &self,
        memtable: &MemTable,
        commit_ts: u64,
        frame_job: crate::wal::v8::leader::WalV8FrameJob<'_>,
        cpu_attribution_sampled: bool,
    ) -> anyhow::Result<Option<crate::wal::v8::leader::WalV8ProducerCpuPhases>> {
        #[cfg(test)]
        {
            let hook = self.v8_point_stage3_error_hook.lock().clone();
            if let Some(err_msg) = hook.and_then(|hook| hook(commit_ts)) {
                self.record_wal_append_failure(memtable, commit_ts);
                drop(frame_job);
                return Err(anyhow::anyhow!(err_msg));
            }
        }
        match memtable.finish_v8_frame_job(frame_job, cpu_attribution_sampled) {
            Ok(phases) => Ok(phases),
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                Err(error)
            }
        }
    }

    fn finish_versioned_frame_job(
        &self,
        memtable: &MemTable,
        commit_ts: u64,
        frame_job: VersionedWalFrameJob<'_>,
    ) -> anyhow::Result<()> {
        match frame_job {
            VersionedWalFrameJob::V7(job) => self.finish_v7_frame_job(memtable, commit_ts, *job),
            VersionedWalFrameJob::V8(job) => {
                self.finish_v8_frame_job(memtable, commit_ts, *job, false)?;
                Ok(())
            }
        }
    }

    /// A versioned producer failure after admission can leave a recoverable batch,
    /// just like a failed ticket barrier; only a pre-admission rejection can
    /// retire a data-free gap.
    fn record_wal_append_failure(&self, memtable: &MemTable, commit_ts: u64) {
        if memtable.versioned_wal_requires_recovery() {
            self.poison_commit_ts(commit_ts);
        } else {
            self.retire_commit_ts(commit_ts);
        }
    }

    /// Record the PITR timestamp for an admitted commit, retiring the commit if
    /// timestamp conversion fails before any WAL append has been attempted.
    fn pitr_recorded_at_for_commit(
        &self,
        commit_ts: u64,
    ) -> anyhow::Result<crate::pitr::RecordedAt> {
        match self.next_pitr_recorded_at(std::time::SystemTime::now()) {
            Ok(recorded_at) => Ok(recorded_at),
            Err(error) => {
                self.retire_commit_ts(commit_ts);
                Err(error)
            }
        }
    }

    pub(crate) fn retire_commit_ts(&self, commit_ts: u64) {
        let mut publication = self.publication.lock();
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        if publication
            .poisoned_at
            .is_some_and(|poison| commit_ts >= poison)
            || commit_ts < publication.next_to_publish
        {
            return;
        }
        publication.retired.insert(commit_ts);
        let wake_threads = self.advance_ready_publications(&mut publication);
        drop(publication);
        wake_threads.notify_all();
    }

    fn poison_publication_locked(
        &self,
        publication: &mut PublicationState,
        commit_ts: u64,
    ) -> PublicationWakeups {
        let poisoned = publication
            .poisoned_at
            .map_or(commit_ts, |existing| existing.min(commit_ts));
        publication.poisoned_at = Some(poisoned);
        // Writes must fail closed from here on, including the ones that would
        // otherwise take the lock-free reservation path.
        self.commit_gate.store(true, Ordering::SeqCst);
        let mut wake_threads = PublicationWakeups::None;
        while publication
            .parked_publishers
            .last_key_value()
            .is_some_and(|(&ts, _)| ts >= poisoned)
        {
            if let Some((_, thread)) = publication.parked_publishers.pop_last() {
                wake_threads.push(thread);
            }
        }
        self.publication_condvar.notify_all();
        self.async_publication_changed.notify_waiters();
        wake_threads
    }

    pub(crate) fn poison_commit_ts(&self, commit_ts: u64) {
        let mut publication = self.publication.lock();
        let wake_threads = self.poison_publication_locked(&mut publication, commit_ts);
        drop(publication);
        wake_threads.notify_all();
    }

    pub(crate) async fn publish_commit_ts_async(&self, commit_ts: u64) -> anyhow::Result<()> {
        {
            let mut publication = self.publication.lock();
            anyhow::ensure!(
                !publication
                    .poisoned_at
                    .is_some_and(|poison| commit_ts >= poison),
                "commit sequencer requires recovery after unknown WAL durability"
            );
            if commit_ts < publication.next_to_publish {
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
                return Ok(());
            }
            if commit_ts == publication.next_to_publish {
                self.current_ts.store(commit_ts, Ordering::Release);
                publication.next_to_publish = commit_ts.saturating_add(1);
            } else {
                let inserted = publication.ready.insert(commit_ts);
                debug_assert!(inserted, "commit publication is registered once");
            }
            let wake_threads = self.advance_ready_publications(&mut publication);
            drop(publication);
            wake_threads.notify_all();
        }
        let notification = self.async_publication_changed.notified();
        tokio::pin!(notification);

        loop {
            notification.as_mut().enable();
            {
                let publication = self.publication.lock();
                if publication.next_to_publish > commit_ts {
                    self.in_flight.fetch_sub(1, Ordering::SeqCst);
                    if publication.waiters > 0 && !publication.admission_open {
                        self.publication_condvar.notify_all();
                    }
                    return Ok(());
                }
                anyhow::ensure!(
                    !publication
                        .poisoned_at
                        .is_some_and(|poison| commit_ts >= poison),
                    "commit sequencer requires recovery after unknown WAL durability"
                );
            }
            notification.as_mut().await;
            notification.set(self.async_publication_changed.notified());
        }
    }

    /// Cancellation can race a predecessor making this ready commit visible.
    /// Preserve that prefix and retire only the caller's remaining reservation.
    /// Otherwise its admitted WAL outcome is unknown and requires recovery.
    pub(crate) fn cancel_admitted_commit(&self, commit_ts: u64) {
        let mut publication = self.publication.lock();
        let wake_threads = if commit_ts < publication.next_to_publish {
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            self.publication_condvar.notify_all();
            self.async_publication_changed.notify_waiters();
            PublicationWakeups::None
        } else {
            self.poison_publication_locked(&mut publication, commit_ts)
        };
        drop(publication);
        wake_threads.notify_all();
    }

    pub(crate) fn ensure_publication_healthy(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.publication.lock().poisoned_at.is_none(),
            "commit sequencer requires recovery after unknown WAL durability"
        );

        Ok(())
    }

    pub(crate) fn publish_commit_ts(&self, commit_ts: u64) -> anyhow::Result<()> {
        #[cfg(feature = "bench")]
        if let Some(mut sample) = self
            .publication_diagnostics
            .start_sample(commit_ts, || self.frontier.load(Ordering::Acquire))
        {
            let result = self.publish_commit_ts_impl(commit_ts, Some(&mut sample));
            self.publication_diagnostics.record(sample.finish());

            return result;
        }

        #[cfg(feature = "bench")]
        return self.publish_commit_ts_impl(commit_ts, None);

        #[cfg(not(feature = "bench"))]
        self.publish_commit_ts_impl(commit_ts)
    }

    fn publish_commit_ts_impl(
        &self,
        commit_ts: u64,
        #[cfg(feature = "bench")] mut sample: Option<&mut MvccPublicationSampleBuilder>,
    ) -> anyhow::Result<()> {
        let mut reacquired_publication_lock_timer = None;
        #[cfg(feature = "bench")]
        let lock_wait_started = sample.as_ref().map(|_| std::time::Instant::now());
        #[cfg(feature = "bench")]
        let lock_wait_cpu_started = sample
            .as_ref()
            .map(|_| crate::wal::v8::digest::thread_cpu_time_ns());
        let (publication_lock_timer, mut publication) = crate::wal::mutex_diagnostics::lock(
            &self.publication,
            crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
        );
        #[cfg(feature = "bench")]
        if let Some(sample) = sample.as_deref_mut() {
            sample.observation.publication_lock_acquisitions += 1;
            if let Some(started) = lock_wait_started {
                sample.observation.publication_lock_wait_wall_ns = sample
                    .observation
                    .publication_lock_wait_wall_ns
                    .saturating_add(duration_ns(started.elapsed()));
            }
            if let Some(started) = lock_wait_cpu_started {
                sample.observation.publication_lock_wait_cpu_ns = sample
                    .observation
                    .publication_lock_wait_cpu_ns
                    .saturating_add(
                        crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(started),
                    );
            }
            sample.observation.next_to_publish_at_decision = publication.next_to_publish;
            sample.observation.distance_at_decision =
                timestamp_distance(commit_ts, publication.next_to_publish);
        }
        if publication
            .poisoned_at
            .is_some_and(|poisoned| commit_ts >= poisoned)
        {
            #[cfg(feature = "bench")]
            if let Some(sample) = sample.as_deref_mut() {
                sample.observation.path = MvccPublicationPath::Poisoned;
            }

            // Failed reservations remain in flight until recovery.
            anyhow::bail!("commit sequencer requires recovery after unknown WAL durability");
        }
        if commit_ts < publication.next_to_publish {
            #[cfg(feature = "bench")]
            if let Some(sample) = sample.as_deref_mut() {
                sample.observation.path = MvccPublicationPath::AlreadyPublished;
            }
            self.in_flight.fetch_sub(1, Ordering::SeqCst);

            return Ok(());
        }
        #[cfg(feature = "bench")]
        if let Some(sample) = sample.as_deref_mut() {
            sample.observation.path = if commit_ts == publication.next_to_publish {
                MvccPublicationPath::InOrder
            } else {
                MvccPublicationPath::OutOfOrder
            };
        }
        #[cfg(feature = "bench")]
        let frontier_before_advance = publication.next_to_publish;
        if commit_ts == publication.next_to_publish {
            // Preserve the allocation-free in-order path.
            self.current_ts.store(commit_ts, Ordering::Release);
            publication.next_to_publish = commit_ts.saturating_add(1);
        } else {
            // Memtable publication is complete. An earlier publisher may now
            // advance this timestamp without waiting for this thread to run.
            let inserted = publication.ready.insert(commit_ts);
            debug_assert!(inserted, "commit publication is registered once");
        }
        let wake_threads = self.advance_ready_publications(&mut publication);
        #[cfg(feature = "bench")]
        if let Some(sample) = sample.as_deref_mut() {
            sample.observation.frontier_timestamps_advanced = publication
                .next_to_publish
                .saturating_sub(frontier_before_advance);
        }
        if publication.next_to_publish <= commit_ts {
            #[cfg(feature = "bench")]
            if let Some(sample) = sample.as_deref_mut() {
                sample.observation.waited_for_predecessor = true;
            }
            drop(publication);
            drop(publication_lock_timer);
            wake_threads.notify_all();
            #[cfg(feature = "bench")]
            let outcome = self.await_publication(commit_ts, sample.as_deref_mut())?;
            #[cfg(not(feature = "bench"))]
            let outcome = self.await_publication(commit_ts)?;
            if outcome == PublicationWaitOutcome::RetiredUnderLock {
                return Ok(());
            }
            #[cfg(feature = "bench")]
            let lock_wait_started = sample.as_ref().map(|_| std::time::Instant::now());
            #[cfg(feature = "bench")]
            let lock_wait_cpu_started = sample
                .as_ref()
                .map(|_| crate::wal::v8::digest::thread_cpu_time_ns());
            let (timer, guard) = crate::wal::mutex_diagnostics::lock(
                &self.publication,
                crate::wal::mutex_diagnostics::MutexLockKind::MvccPublication,
            );
            reacquired_publication_lock_timer = Some(timer);
            publication = guard;
            #[cfg(feature = "bench")]
            if let Some(sample) = sample {
                sample.observation.publication_lock_acquisitions += 1;
                if let Some(started) = lock_wait_started {
                    sample.observation.publication_lock_wait_wall_ns = sample
                        .observation
                        .publication_lock_wait_wall_ns
                        .saturating_add(duration_ns(started.elapsed()));
                }
                if let Some(started) = lock_wait_cpu_started {
                    sample.observation.publication_lock_wait_cpu_ns = sample
                        .observation
                        .publication_lock_wait_cpu_ns
                        .saturating_add(
                            crate::wal::v8::digest::thread_cpu_time_ns().saturating_sub(started),
                        );
                }
            }
            self.finish_publication_locked(&publication);
            drop(publication);
            drop(reacquired_publication_lock_timer);

            return Ok(());
        }
        self.finish_publication_locked(&publication);
        drop(publication);
        drop(reacquired_publication_lock_timer);
        wake_threads.notify_all();

        Ok(())
    }

    /// All ts (strictly) below this ts can be garbage collected.
    /// Acquires the write lock on `reader_lock` to ensure no reader is
    /// mid-registration (between reading `current_ts` and calling `add_reader`),
    /// which could cause premature GC of versions still in use.
    pub fn watermark(&self) -> u64 {
        let _guard = self.reader_lock.write();

        self.watermark
            .watermark()
            .unwrap_or(self.current_ts.load(Ordering::Acquire))
    }

    /// Physical deletion by compaction filters is only safe when no active
    /// readers remain. Readers reload the current LSM state on each access, so
    /// even readers with read_ts > cutoff_ts could observe disappearing keys if
    /// deletion were published while they are active. This check is
    /// intentionally stronger than `watermark > cutoff_ts` — it requires zero
    /// active readers regardless of their read timestamp.
    /// Acquires the write lock to ensure no reader is mid-registration.
    pub(crate) fn can_publish_filter_deletion(&self) -> bool {
        let _guard = self.reader_lock.write();

        self.watermark.watermark().is_none()
    }

    /// Acquire an exclusive reader-registration barrier for publishing a
    /// physical-deletion state transition.
    ///
    /// Returns `Some(guard)` only when there are currently no active readers.
    /// Holding the returned guard prevents new readers from registering until
    /// the caller finishes publishing the new state and reclaiming old files.
    pub(crate) fn begin_filter_deletion_barrier(
        &self,
    ) -> Option<parking_lot::lock_api::RwLockWriteGuard<'_, parking_lot::RawRwLock, ()>> {
        let guard = self.reader_lock.write();

        if self.watermark.watermark().is_none() {
            Some(guard)
        } else {
            drop(guard);
            None
        }
    }

    /// Write to WAL only (no skiplist insert). Returns `(commit_ts, encoded_key,
    /// prefixed_value, wal_ticket)`. The caller must subsequently call
    /// [`MemTable::commit_wal_ticket`] then [`MemTable::publish_raw_batch`] to
    /// make the data visible to readers.
    ///
    /// This ensures data is not visible until the WAL sync succeeds.
    #[cfg(any(test, not(feature = "bench")))]
    #[allow(dead_code)]
    pub fn write_wal_only(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
    ) -> Result<WalPublish, anyhow::Error> {
        self.write_wal_only_inner(user_key, value, memtable, None)
    }

    pub(crate) fn write_wal_only_with_guard(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<WalPublish, anyhow::Error> {
        self.write_wal_only_inner(user_key, value, memtable, guard)
    }

    fn write_wal_only_inner(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<WalPublish, anyhow::Error> {
        anyhow::ensure!(
            !(value.len() == 1 && value[0] == crate::vlog::KvKind::Tombstone as u8),
            "value must not be the tombstone marker byte (0x02)"
        );
        if memtable.uses_v8_wal() && memtable.uses_parallel_wal() {
            return self.write_v8_parallel_wal_only(user_key, value, memtable, guard);
        }
        if memtable.uses_v7_wal() && memtable.uses_parallel_wal() {
            return self.write_v7_parallel_wal_only(user_key, value, memtable);
        }
        let _write_lock_guard = self.write_lock.lock();
        let commit_ts = self.reserve_commit_ts()?;
        #[cfg(feature = "bench")]
        memtable
            .write_profile()
            .record_commit_order_timestamp_reserved(commit_ts);
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let encoded_key = encode_internal_key(user_key, commit_ts);
        let mut prefixed = Vec::with_capacity(1 + value.len());
        prefixed.push(crate::vlog::KvKind::Inline as u8);
        prefixed.extend_from_slice(value);
        let ticket = match if memtable.uses_pitr_batch_wal() {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            memtable.write_pitr_wal_batch_only(
                &crate::pitr::WalBatch {
                    commit_ts,
                    recorded_at,
                    entries: vec![crate::pitr::WalEntry::Put {
                        key: user_key.to_vec(),
                        value: prefixed.clone(),
                    }],
                },
                crate::pitr::LIVE_WAL_V5_LIMITS,
            )
        } else {
            memtable.write_wal_batch_only(&[(
                crate::key::KeySlice::from_slice(&encoded_key),
                prefixed.as_slice(),
            )])
        } {
            Ok(ticket) => ticket,
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                return Err(error);
            }
        };
        #[cfg(feature = "bench")]
        if let Some(ticket) = ticket {
            memtable
                .write_profile()
                .record_commit_order_ticket_admitted(commit_ts, ticket);
        }
        // Do NOT advance current_ts here — readers would see the timestamp
        // before the data is published to the skiplist. The caller must
        // advance current_ts after commit_wal_ticket + publish_raw_batch succeed.

        Ok((commit_ts, encoded_key, prefixed, ticket))
    }

    /// Preflight v8 canonical bytes before taking the sequencer, then release
    /// it immediately after ticket admission so producer hashing and DATA I/O
    /// can overlap with later commits.
    fn build_v8_point_batch(user_key: &[u8], value: &[u8]) -> (Vec<u8>, crate::pitr::WalBatch) {
        let mut prefixed = Vec::with_capacity(1 + value.len());
        prefixed.push(crate::vlog::KvKind::Inline as u8);
        prefixed.extend_from_slice(value);
        let batch = crate::pitr::WalBatch {
            commit_ts: 1,
            recorded_at: crate::pitr::RecordedAt { secs: 0, nanos: 0 },
            entries: vec![crate::pitr::WalEntry::Put {
                key: user_key.to_vec(),
                value: prefixed.clone(),
            }],
        };

        (prefixed, batch)
    }

    fn prepare_v8_point_put<'a>(
        &self,
        batch: &'a crate::pitr::WalBatch,
        prefixed: Vec<u8>,
        memtable: &MemTable,
        #[cfg(feature = "bench")] cpu_attribution: &mut Option<
            crate::mem_table::WalCpuAttributionSample<'_>,
        >,
    ) -> Result<PreparedV8PointPut<'a>, anyhow::Error> {
        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let prepared_result = memtable.prepare_v8_pitr_wal_batch_with_write_class(
            batch,
            crate::pitr::LIVE_WAL_V5_LIMITS,
            crate::wal::v8::prepare::WalV8WriteClass::Point,
        );
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.preflight_wall_ns = wall_ns;
            sample.observation.preflight_cpu_ns = cpu_ns;
        }
        let prepared = prepared_result?;

        let mut point_scratch = crate::wal::v8::leader::WalV8PointAdmissionScratch::new(prepared);
        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let point_buffer_preallocated =
            memtable.try_preallocate_prepared_v8_point_buffer_only(&mut point_scratch);
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.point_buffer_preallocation_wall_ns = wall_ns;
            sample.observation.point_buffer_preallocation_cpu_ns = cpu_ns;
        }
        #[cfg(test)]
        {
            let hook = self.v8_point_stage1_hook.lock().clone();
            if let Some(hook) = hook {
                hook();
            }
        }

        Ok(PreparedV8PointPut {
            prefixed,
            point_scratch,
            point_buffer_preallocated,
        })
    }

    #[cfg(feature = "bench")]
    fn seq_diag_outer_only_enabled() -> bool {
        static OUTER_ONLY: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *OUTER_ONLY.get_or_init(|| {
            matches!(
                std::env::var("TOYKV_BENCH_V8_SEQ_DIAG_OUTER_ONLY").as_deref(),
                Ok("1" | "true")
            )
        })
    }

    fn admit_v8_point_put<'mvcc, 'mem>(
        &'mvcc self,
        prepared: PreparedV8PointPut<'mem>,
        memtable: &'mem MemTable,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
        #[cfg(feature = "bench")] cpu_attribution: &mut Option<
            crate::mem_table::WalCpuAttributionSample<'_>,
        >,
    ) -> Result<AdmittedV8PointPut<'mvcc, 'mem>, anyhow::Error> {
        let max_batch = self.effective_v8_batch_admission_max();
        if max_batch <= 1 {
            #[cfg(feature = "bench")]
            let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
            let write_lock_guard = self.write_lock.lock();
            #[cfg(feature = "bench")]
            if let Some(sample) = cpu_attribution.as_mut() {
                let (wall_ns, cpu_ns) = phase_timer.finish();
                sample.observation.sequencer_wait_wall_ns = wall_ns;
                sample.observation.sequencer_wait_cpu_ns = cpu_ns;
            }
            let result = self.admit_v8_point_put_locked(
                prepared,
                memtable,
                guard,
                #[cfg(feature = "bench")]
                cpu_attribution,
            );
            drop(write_lock_guard);
            return result;
        }

        self.admit_v8_point_put_combining(
            max_batch,
            prepared,
            memtable,
            guard,
            #[cfg(feature = "bench")]
            cpu_attribution,
        )
    }

    fn admit_v8_point_put_combining<'mvcc, 'mem, 'g, 'w>(
        &'mvcc self,
        max_batch: usize,
        prepared: PreparedV8PointPut<'mem>,
        memtable: &'mem MemTable,
        guard: Option<&'g mut crate::wal::v8::leader::WriteExecutionGuard<'w>>,
        #[cfg(feature = "bench")] cpu_attribution: &mut Option<
            crate::mem_table::WalCpuAttributionSample<'_>,
        >,
    ) -> Result<AdmittedV8PointPut<'mvcc, 'mem>, anyhow::Error> {
        let req = BatchAdmissionRequest {
            prepared,
            memtable,
            guard,
        };
        // SAFETY: `self: &'mvcc LsmMvccInner` owns `self.batch_admission_queue`; all
        // callers share the same `LsmMvccInner` instance (`'mvcc`) and stay alive across
        // their synchronous `submit` call.
        unsafe {
            self.batch_admission_queue.submit(
                req,
                #[cfg(feature = "bench")]
                |wait_ns| {
                    memtable
                        .write_profile()
                        .record_wal_v8_batch_admission_queue_wait(wait_ns);
                },
                #[cfg(feature = "bench")]
                |handoff_ns| {
                    memtable
                        .write_profile()
                        .record_wal_v8_batch_admission_combiner_handoff(handoff_ns);
                },
                |combiner_req, batch| {
                    self.run_v8_batch_combiner(
                        max_batch,
                        combiner_req,
                        batch,
                        #[cfg(feature = "bench")]
                        cpu_attribution,
                    )
                },
            )
        }
    }

    fn run_v8_batch_combiner<'mvcc, 'mem, 'g, 'w>(
        &'mvcc self,
        max_batch: usize,
        req: BatchAdmissionRequest<'mem, 'g, 'w>,
        mut batch: CombinerBatch<'_, 'mvcc, BatchAdmissionSpec>,
        #[cfg(feature = "bench")] cpu_attribution: &mut Option<
            crate::mem_table::WalCpuAttributionSample<'_>,
        >,
    ) -> Result<AdmittedV8PointPut<'mvcc, 'mem>, anyhow::Error> {
        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let write_lock_guard = self.write_lock.lock();
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.sequencer_wait_wall_ns = wall_ns;
            sample.observation.sequencer_wait_cpu_ns = cpu_ns;
        }

        let combiner_memtable = req.memtable;
        let combiner_result = self.admit_v8_point_put_locked(
            req.prepared,
            combiner_memtable,
            req.guard,
            #[cfg(feature = "bench")]
            cpu_attribution,
        );

        let mut extra_limit = max_batch
            .saturating_sub(1)
            .min(MAX_V8_BATCH_ADMISSION_MAX - 1);
        if combiner_result.is_ok()
            && let Some(remaining) = combiner_memtable.v8_parallel_remaining_inflight_tickets()
        {
            let combinable_capacity = remaining.saturating_add(
                combiner_memtable
                    .v8_parallel_reserved_credit_tickets()
                    .unwrap_or(0),
            );
            if combinable_capacity == 0 && extra_limit > 0 {
                #[cfg(feature = "bench")]
                combiner_memtable
                    .write_profile()
                    .record_wal_v8_batch_admission_backpressure_stop();
                extra_limit = 0;
            } else {
                extra_limit = extra_limit.min(combinable_capacity);
            }
        }
        let popped_len = batch.pop_waiters(extra_limit);

        for idx in 0..popped_len {
            if !batch.try_process_waiter(
                idx,
                BatchAdmissionWaiterHandler {
                    mvcc: self,
                    #[cfg(test)]
                    idx,
                },
            ) {
                break;
            }
        }

        // Release the sequencer lock before unparking waiters or handing off combiner role.
        drop(write_lock_guard);
        let processed_len = batch.finish();

        #[cfg(feature = "bench")]
        combiner_memtable
            .write_profile()
            .record_wal_v8_batch_admission(1 + processed_len);
        let _ = processed_len;

        combiner_result
    }

    fn admit_v8_point_put_locked<'mvcc, 'mem>(
        &'mvcc self,
        prepared: PreparedV8PointPut<'mem>,
        memtable: &'mem MemTable,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
        #[cfg(feature = "bench")] cpu_attribution: &mut Option<
            crate::mem_table::WalCpuAttributionSample<'_>,
        >,
    ) -> Result<AdmittedV8PointPut<'mvcc, 'mem>, anyhow::Error> {
        let PreparedV8PointPut {
            prefixed,
            point_scratch,
            point_buffer_preallocated,
        } = prepared;

        #[cfg(feature = "bench")]
        let outer_only = Self::seq_diag_outer_only_enabled();
        #[cfg(feature = "bench")]
        let hold_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());

        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(!outer_only && cpu_attribution.is_some());
        let commit_ts = self.reserve_commit_ts()?;
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            sample.observation.commit_ts = Some(commit_ts);
        }
        #[cfg(feature = "bench")]
        memtable
            .write_profile()
            .record_commit_order_timestamp_reserved(commit_ts);
        let unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
        #[cfg(feature = "bench")]
        if !outer_only && let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.commit_setup_wall_ns = wall_ns;
            sample.observation.commit_setup_cpu_ns = cpu_ns;
        }

        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(!outer_only && cpu_attribution.is_some());
        #[cfg(feature = "bench")]
        let substage_scope = if !outer_only && cpu_attribution.is_some() {
            Some(crate::mem_table::AdmissionSubstageScope::enter())
        } else {
            None
        };
        let admission_result = if point_buffer_preallocated || point_scratch.has_async_credit() {
            memtable.admit_prepared_v8_point_pitr_wal_batch_only_with_guard(
                point_scratch,
                commit_ts,
                recorded_at,
                guard,
            )
        } else {
            let prepared = point_scratch.into_prepared();
            memtable.admit_prepared_v8_pitr_wal_batch_only_with_guard(
                prepared,
                commit_ts,
                recorded_at,
                guard,
            )
        };
        #[cfg(feature = "bench")]
        if !outer_only && let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.admission_wall_ns = wall_ns;
            sample.observation.admission_cpu_ns = cpu_ns;
            if let Some(scope) = substage_scope {
                let sub = scope.finish();
                sample.observation.admit_reserve_resources_wall_ns = sub.reserve_resources_wall_ns;
                sample.observation.admit_reserve_resources_cpu_ns = sub.reserve_resources_cpu_ns;
                sample.observation.admit_data_buffer_acquire_wall_ns =
                    sub.data_buffer_acquire_wall_ns;
                sample.observation.admit_data_buffer_acquire_cpu_ns =
                    sub.data_buffer_acquire_cpu_ns;
                sample
                    .observation
                    .admit_coordinator_enter_and_alloc_lock_wall_ns =
                    sub.coordinator_enter_and_alloc_lock_wall_ns;
                sample
                    .observation
                    .admit_coordinator_enter_and_alloc_lock_cpu_ns =
                    sub.coordinator_enter_and_alloc_lock_cpu_ns;
                sample.observation.admit_register_callback_wall_ns = sub.register_callback_wall_ns;
                sample.observation.admit_register_callback_cpu_ns = sub.register_callback_cpu_ns;
                sample.observation.admit_ticket_publish_and_signal_wall_ns =
                    sub.ticket_publish_and_signal_wall_ns;
                sample.observation.admit_ticket_publish_and_signal_cpu_ns =
                    sub.ticket_publish_and_signal_cpu_ns;
                sample.observation.admit_ticket_resources_wall_ns = sub.ticket_resources_wall_ns;
                sample.observation.admit_ticket_resources_cpu_ns = sub.ticket_resources_cpu_ns;
                sample.observation.admit_frame_job_construct_wall_ns =
                    sub.frame_job_construct_wall_ns;
                sample.observation.admit_frame_job_construct_cpu_ns =
                    sub.frame_job_construct_cpu_ns;
                sample.observation.admit_wal_finish_wall_ns = sub.wal_finish_wall_ns;
                sample.observation.admit_wal_finish_cpu_ns = sub.wal_finish_cpu_ns;
            }
        }
        let (ticket, frame_job) = match admission_result {
            Ok((ticket, frame_job)) => (ticket, frame_job),
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                return Err(error);
            }
        };
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            sample.observation.ticket = ticket;
        }
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = hold_timer.finish();
            sample.observation.sequencer_hold_wall_ns = wall_ns;
            sample.observation.sequencer_hold_cpu_ns = cpu_ns;
        }

        #[cfg(test)]
        if let Some(observer) = self.batch_admission_result_observer_for_test.lock().clone() {
            observer(commit_ts, ticket);
        }

        Ok(AdmittedV8PointPut {
            commit_ts,
            prefixed,
            ticket,
            frame_job,
            _unwind_guard: unwind_guard,
        })
    }

    fn finish_v8_point_put_submission(
        &self,
        user_key: &[u8],
        admitted: AdmittedV8PointPut<'_, '_>,
        memtable: &MemTable,
        #[cfg(feature = "bench")] cpu_attribution: &mut Option<
            crate::mem_table::WalCpuAttributionSample<'_>,
        >,
    ) -> Result<WalPublish, anyhow::Error> {
        let AdmittedV8PointPut {
            commit_ts,
            prefixed,
            ticket,
            frame_job,
            _unwind_guard,
        } = admitted;
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            if sample.observation.commit_ts.is_none() {
                sample.observation.admitted_by_combiner_delegate = true;
            }
            sample.observation.commit_ts = Some(commit_ts);
            sample.observation.ticket = ticket;
        }
        #[cfg(test)]
        {
            let hook = self.v8_point_stage3_hook.lock().clone();
            if let Some(hook) = hook {
                hook(commit_ts);
            }
        }
        let encoded_key = encode_internal_key(user_key, commit_ts);
        if let Some(frame_job) = frame_job {
            #[cfg(feature = "bench")]
            let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
            #[cfg(feature = "bench")]
            let finish_result =
                self.finish_v8_frame_job(memtable, commit_ts, frame_job, cpu_attribution.is_some());
            #[cfg(not(feature = "bench"))]
            let finish_result = self.finish_v8_frame_job(memtable, commit_ts, frame_job, false);
            #[cfg(feature = "bench")]
            if let Some(sample) = cpu_attribution.as_mut() {
                let (wall_ns, cpu_ns) = phase_timer.finish();
                sample.observation.frame_finish_wall_ns = wall_ns;
                sample.observation.frame_finish_cpu_ns = cpu_ns;
            }
            #[cfg(feature = "bench")]
            let phases = finish_result?;
            #[cfg(not(feature = "bench"))]
            let _ = finish_result?;
            #[cfg(feature = "bench")]
            if let (Some(sample), Some(phases)) = (cpu_attribution.as_mut(), phases) {
                sample.observation.v8_logical_encode_wall_ns = phases.logical_encode_wall_ns;
                sample.observation.v8_logical_encode_cpu_ns = phases.logical_encode_cpu_ns;
                sample.observation.v8_digest_ready_wall_ns = phases.digest_ready_wall_ns;
                sample.observation.v8_digest_ready_cpu_ns = phases.digest_ready_cpu_ns;
                sample.observation.v8_frame_encode_wall_ns = phases.frame_encode_wall_ns;
                sample.observation.v8_frame_encode_cpu_ns = phases.frame_encode_cpu_ns;
                sample.observation.v8_frames_ready_submit_wall_ns =
                    phases.frames_ready_submit_wall_ns;
                sample.observation.v8_frames_ready_submit_cpu_ns =
                    phases.frames_ready_submit_cpu_ns;
            }
        }

        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            sample.mark_completed();
        }

        Ok((commit_ts, encoded_key, prefixed, ticket))
    }

    pub(crate) fn build_deferred_point_publish(
        encoded_key: Vec<u8>,
        prefixed: Vec<u8>,
        shared_publish_bytes: bool,
    ) -> DeferredBatchPublish {
        let entry = (
            bytes::Bytes::from(encoded_key),
            bytes::Bytes::from(prefixed),
        );
        if shared_publish_bytes {
            DeferredBatchPublish::from_entries_without_refs(vec![entry])
        } else {
            DeferredBatchPublish::from_entries(vec![entry])
        }
    }

    pub(crate) fn write_v8_parallel_wal_only_staged(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
        on_admitted: impl FnOnce(u64),
    ) -> Result<WalPublish, anyhow::Error> {
        self.write_v8_parallel_wal_only_staged_with_credit(
            user_key,
            value,
            memtable,
            guard,
            None,
            on_admitted,
        )
    }

    fn acquire_v8_credit_before_prepare(
        memtable: &MemTable,
        batch: &crate::pitr::WalBatch,
        existing_credit: Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
    ) -> Result<Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>, anyhow::Error> {
        if existing_credit.is_some() {
            return Ok(existing_credit);
        }
        if !memtable.uses_v8_wal() || !memtable.uses_parallel_wal() {
            return Ok(None);
        }
        let reserved_bytes =
            crate::wal::v8::prepare::PreparedWalV8Batch::<()>::wal_batch_upper_bound_reserved_bytes(
                batch,
            )?;
        memtable.acquire_v8_resource_credit_blocking(reserved_bytes)
    }

    pub(crate) fn write_v8_parallel_wal_only_staged_with_credit(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
        async_credit: Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
        on_admitted: impl FnOnce(u64),
    ) -> Result<WalPublish, anyhow::Error> {
        #[cfg(feature = "bench")]
        let profile = memtable.write_profile();
        #[cfg(feature = "bench")]
        let mut cpu_attribution = profile.begin_wal_cpu_attribution_sample(8, 1);
        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let (prefixed, batch) = Self::build_v8_point_batch(user_key, value);
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.input_build_wall_ns = wall_ns;
            sample.observation.input_build_cpu_ns = cpu_ns;
        }

        let mut prepared = self.prepare_v8_point_put(
            &batch,
            prefixed,
            memtable,
            #[cfg(feature = "bench")]
            &mut cpu_attribution,
        )?;
        let async_credit = match async_credit {
            Some(credit) => Some(credit),
            None => {
                let reserved_bytes = u64::try_from(
                    prepared.point_scratch.prepared_logical_batch_bytes()
                        + prepared.point_scratch.prepared_frame_buffer_bytes(),
                )?;
                memtable.acquire_v8_resource_credit_blocking(reserved_bytes)?
            }
        };
        prepared.point_scratch = prepared.point_scratch.with_async_credit(async_credit);
        let admitted = self.admit_v8_point_put(
            prepared,
            memtable,
            guard,
            #[cfg(feature = "bench")]
            &mut cpu_attribution,
        )?;
        on_admitted(admitted.commit_ts);

        self.finish_v8_point_put_submission(
            user_key,
            admitted,
            memtable,
            #[cfg(feature = "bench")]
            &mut cpu_attribution,
        )
    }

    fn write_v8_parallel_wal_only(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
        guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<WalPublish, anyhow::Error> {
        self.write_v8_parallel_wal_only_staged(user_key, value, memtable, guard, |_| {})
    }

    /// Prepare owned v7 bytes and buffer reservations before taking the MVCC
    /// sequencer. Ticket assignment and admission remain timestamp ordered.
    fn write_v7_parallel_wal_only(
        &self,
        user_key: &[u8],
        value: &[u8],
        memtable: &MemTable,
    ) -> Result<WalPublish, anyhow::Error> {
        #[cfg(feature = "bench")]
        let profile = memtable.write_profile();
        #[cfg(feature = "bench")]
        let mut cpu_attribution = profile.begin_wal_cpu_attribution_sample(7, 1);
        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let recorded_at = self.next_pitr_recorded_at(std::time::SystemTime::now())?;
        let mut prefixed = Vec::with_capacity(1 + value.len());
        prefixed.push(crate::vlog::KvKind::Inline as u8);
        prefixed.extend_from_slice(value);
        let batch = crate::pitr::WalBatch {
            commit_ts: 1,
            recorded_at,
            entries: vec![crate::pitr::WalEntry::Put {
                key: user_key.to_vec(),
                value: prefixed.clone(),
            }],
        };
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.input_build_wall_ns = wall_ns;
            sample.observation.input_build_cpu_ns = cpu_ns;
        }

        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let prepared_result =
            memtable.prepare_v7_pitr_wal_batch(&batch, crate::pitr::LIVE_WAL_V5_LIMITS);
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.preflight_wall_ns = wall_ns;
            sample.observation.preflight_cpu_ns = cpu_ns;
        }
        let prepared = prepared_result?;
        drop(batch);

        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let _write_lock_guard = self.write_lock.lock();
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.sequencer_wait_wall_ns = wall_ns;
            sample.observation.sequencer_wait_cpu_ns = cpu_ns;
        }

        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let commit_ts = self.reserve_commit_ts()?;
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            sample.observation.commit_ts = Some(commit_ts);
        }
        #[cfg(feature = "bench")]
        memtable
            .write_profile()
            .record_commit_order_timestamp_reserved(commit_ts);
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let encoded_key = encode_internal_key(user_key, commit_ts);
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.commit_setup_wall_ns = wall_ns;
            sample.observation.commit_setup_cpu_ns = cpu_ns;
        }

        #[cfg(feature = "bench")]
        let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
        let admission_result =
            memtable.admit_prepared_v7_pitr_wal_batch_only(prepared, commit_ts, recorded_at);
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            let (wall_ns, cpu_ns) = phase_timer.finish();
            sample.observation.admission_wall_ns = wall_ns;
            sample.observation.admission_cpu_ns = cpu_ns;
        }
        let (ticket, frame_job) = match admission_result {
            Ok(ticket) => ticket,
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                return Err(error);
            }
        };
        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            sample.observation.ticket = ticket;
        }
        if let Some(frame_job) = frame_job {
            drop(_write_lock_guard);
            #[cfg(feature = "bench")]
            let phase_timer = WalCpuPhaseTimer::start(cpu_attribution.is_some());
            let finish_result = self.finish_v7_frame_job(memtable, commit_ts, frame_job);
            #[cfg(feature = "bench")]
            if let Some(sample) = cpu_attribution.as_mut() {
                let (wall_ns, cpu_ns) = phase_timer.finish();
                sample.observation.frame_finish_wall_ns = wall_ns;
                sample.observation.frame_finish_cpu_ns = cpu_ns;
            }
            finish_result?;
        }

        #[cfg(feature = "bench")]
        if let Some(sample) = cpu_attribution.as_mut() {
            sample.mark_completed();
        }

        Ok((commit_ts, encoded_key, prefixed, ticket))
    }

    /// Write a tombstone to WAL only. Returns `(commit_ts, encoded_key, tombstone_value,
    /// wal_ticket)`. The caller must subsequently call [`MemTable::commit_wal_ticket`] then
    /// [`MemTable::publish_raw_batch`].
    #[allow(dead_code)]
    pub fn write_tombstone_wal_only(
        &self,
        user_key: &[u8],
        memtable: &MemTable,
    ) -> Result<WalPublish, anyhow::Error> {
        self.write_tombstone_wal_only_with_guard(user_key, memtable, None)
    }

    pub(crate) fn write_tombstone_wal_only_with_guard(
        &self,
        user_key: &[u8],
        memtable: &MemTable,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<WalPublish, anyhow::Error> {
        let v8_batch = memtable.uses_v8_wal().then(|| crate::pitr::WalBatch {
            commit_ts: 1,
            recorded_at: crate::pitr::RecordedAt { secs: 0, nanos: 0 },
            entries: vec![crate::pitr::WalEntry::PointDelete {
                key: user_key.to_vec(),
            }],
        });
        let mut v8_credit = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| Self::acquire_v8_credit_before_prepare(memtable, batch, None))
            .transpose()?
            .flatten();
        let prepared_v8 = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| {
                memtable.prepare_v8_pitr_wal_batch_with_write_class(
                    batch,
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                    crate::wal::v8::prepare::WalV8WriteClass::Point,
                )
            })
            .transpose()?;
        let _write_lock_guard = self.write_lock.lock();
        let commit_ts = self.reserve_commit_ts()?;
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let encoded_key = encode_internal_key(user_key, commit_ts);
        let tombstone_val = vec![crate::vlog::KvKind::Tombstone as u8];
        let (ticket, frame_job) = match if let Some(prepared) = prepared_v8 {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            memtable
                .admit_prepared_v8_pitr_wal_batch_only_with_guard_and_credit(
                    prepared,
                    commit_ts,
                    recorded_at,
                    v8_credit.as_mut(),
                    execution_guard,
                )
                .map(|(ticket, frame_job)| {
                    (
                        ticket,
                        frame_job.map(|job| VersionedWalFrameJob::V8(Box::new(job))),
                    )
                })
        } else if memtable.uses_pitr_batch_wal() {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            memtable
                .admit_pitr_wal_batch_only(
                    &crate::pitr::WalBatch {
                        commit_ts,
                        recorded_at,
                        entries: vec![crate::pitr::WalEntry::PointDelete {
                            key: user_key.to_vec(),
                        }],
                    },
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                )
                .map(|(ticket, frame_job)| {
                    (
                        ticket,
                        frame_job.map(|job| VersionedWalFrameJob::V7(Box::new(job))),
                    )
                })
        } else {
            memtable
                .write_wal_batch_only(&[(
                    crate::key::KeySlice::from_slice(&encoded_key),
                    tombstone_val.as_slice(),
                )])
                .map(|ticket| (ticket, None))
        } {
            Ok(ticket) => ticket,
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                return Err(error);
            }
        };
        if let Some(frame_job) = frame_job {
            drop(_write_lock_guard);
            self.finish_versioned_frame_job(memtable, commit_ts, frame_job)?;
        }
        // Do NOT advance current_ts here — see write_wal_only comment.

        Ok((commit_ts, encoded_key, tombstone_val, ticket))
    }

    /// Write a TTL-prefixed key-value pair to WAL only.
    /// Returns `(commit_ts, encoded_key, ttl_prefixed_value, wal_ticket)`.
    /// The caller must subsequently call [`MemTable::commit_wal_ticket`] then
    /// [`MemTable::publish_raw_batch`].
    #[allow(dead_code)]
    pub fn write_ttl_wal_only(
        &self,
        user_key: &[u8],
        value: &[u8],
        ttl: std::time::Duration,
        memtable: &MemTable,
    ) -> Result<WalPublish, anyhow::Error> {
        self.write_ttl_wal_only_with_guard(user_key, value, ttl, memtable, None)
    }

    pub(crate) fn write_ttl_wal_only_with_guard(
        &self,
        user_key: &[u8],
        value: &[u8],
        ttl: std::time::Duration,
        memtable: &MemTable,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<WalPublish, anyhow::Error> {
        anyhow::ensure!(
            !(value.len() == 1 && value[0] == crate::vlog::KvKind::Tombstone as u8),
            "value must not be the tombstone marker byte (0x02)"
        );
        let expire_at = crate::vlog::compute_expire_at(ttl);
        let prefixed =
            crate::vlog::encode_ttl_value(crate::vlog::KvKind::TtlInline, expire_at, value);
        let v8_batch = memtable.uses_v8_wal().then(|| crate::pitr::WalBatch {
            commit_ts: 1,
            recorded_at: crate::pitr::RecordedAt { secs: 0, nanos: 0 },
            entries: vec![crate::pitr::WalEntry::Put {
                key: user_key.to_vec(),
                value: prefixed.clone(),
            }],
        });
        let mut v8_credit = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| Self::acquire_v8_credit_before_prepare(memtable, batch, None))
            .transpose()?
            .flatten();
        let prepared_v8 = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| {
                memtable.prepare_v8_pitr_wal_batch_with_write_class(
                    batch,
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                    crate::wal::v8::prepare::WalV8WriteClass::Point,
                )
            })
            .transpose()?;
        let _write_lock_guard = self.write_lock.lock();
        let commit_ts = self.reserve_commit_ts()?;
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let encoded_key = encode_internal_key(user_key, commit_ts);
        let (ticket, frame_job) = match if let Some(prepared) = prepared_v8 {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            memtable
                .admit_prepared_v8_pitr_wal_batch_only_with_guard_and_credit(
                    prepared,
                    commit_ts,
                    recorded_at,
                    v8_credit.as_mut(),
                    execution_guard,
                )
                .map(|(ticket, frame_job)| {
                    (
                        ticket,
                        frame_job.map(|job| VersionedWalFrameJob::V8(Box::new(job))),
                    )
                })
        } else if memtable.uses_pitr_batch_wal() {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            memtable
                .admit_pitr_wal_batch_only(
                    &crate::pitr::WalBatch {
                        commit_ts,
                        recorded_at,
                        entries: vec![crate::pitr::WalEntry::Put {
                            key: user_key.to_vec(),
                            value: prefixed.clone(),
                        }],
                    },
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                )
                .map(|(ticket, frame_job)| {
                    (
                        ticket,
                        frame_job.map(|job| VersionedWalFrameJob::V7(Box::new(job))),
                    )
                })
        } else {
            memtable
                .write_wal_batch_only(&[(
                    crate::key::KeySlice::from_slice(&encoded_key),
                    prefixed.as_slice(),
                )])
                .map(|ticket| (ticket, None))
        } {
            Ok(ticket) => ticket,
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                return Err(error);
            }
        };
        if let Some(frame_job) = frame_job {
            drop(_write_lock_guard);
            self.finish_versioned_frame_job(memtable, commit_ts, frame_job)?;
        }

        Ok((commit_ts, encoded_key, prefixed, ticket))
    }

    /// Write a batch of range tombstones to WAL buffer only (no skiplist
    /// insert, no sync). Returns `(commit_ts, wal_ticket)`.
    ///
    /// The caller must subsequently call [`MemTable::commit_wal_ticket`] then
    /// [`MemTable::publish_range_tombstones`] to make tombstones visible.
    #[allow(dead_code)]
    pub fn write_range_batch_wal_only(
        &self,
        entries: &[(&[u8], &[u8])],
        memtable: &MemTable,
    ) -> Result<(u64, Option<u64>), anyhow::Error> {
        self.write_range_batch_wal_only_with_guard(entries, memtable, None)
    }

    pub(crate) fn write_range_batch_wal_only_with_guard(
        &self,
        entries: &[(&[u8], &[u8])],
        memtable: &MemTable,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(u64, Option<u64>), anyhow::Error> {
        self.write_range_batch_wal_only_with_v8_guard_and_credit(
            entries,
            memtable,
            None,
            execution_guard,
        )
    }

    pub(crate) fn write_range_batch_wal_only_with_v8_guard_and_credit(
        &self,
        entries: &[(&[u8], &[u8])],
        memtable: &MemTable,
        v8_credit: Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(u64, Option<u64>), anyhow::Error> {
        if entries.is_empty() {
            return Ok((0, None));
        }
        anyhow::ensure!(
            entries.len() <= u32::MAX as usize,
            "range tombstone batch too large: {} entries",
            entries.len()
        );
        let v8_batch = if memtable.uses_v8_wal() {
            let mut wal_entries = Vec::with_capacity(entries.len());
            for (start, end) in entries {
                wal_entries.push(crate::pitr::WalEntry::RangeDelete {
                    start: (*start).to_vec(),
                    end: (*end).to_vec(),
                });
            }
            Some(crate::pitr::WalBatch {
                commit_ts: 1,
                recorded_at: crate::pitr::RecordedAt { secs: 0, nanos: 0 },
                entries: wal_entries,
            })
        } else {
            None
        };
        let mut v8_credit = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| Self::acquire_v8_credit_before_prepare(memtable, batch, v8_credit))
            .transpose()?
            .flatten();
        let prepared_v8 = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| {
                memtable.prepare_v8_pitr_wal_batch_with_credit(
                    batch,
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                    v8_credit.as_mut(),
                )
            })
            .transpose()?;
        let _write_lock_guard = self.write_lock.lock();
        let commit_ts = self.reserve_commit_ts()?;
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let (ticket, frame_job) = match if let Some(prepared) = prepared_v8 {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            memtable
                .admit_prepared_v8_pitr_wal_batch_only_with_guard_and_credit(
                    prepared,
                    commit_ts,
                    recorded_at,
                    v8_credit.as_mut(),
                    execution_guard,
                )
                .map(|(ticket, frame_job)| {
                    (
                        ticket,
                        frame_job.map(|job| VersionedWalFrameJob::V8(Box::new(job))),
                    )
                })
        } else if memtable.uses_pitr_batch_wal() {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            let mut wal_entries = Vec::with_capacity(entries.len());
            for (start, end) in entries {
                wal_entries.push(crate::pitr::WalEntry::RangeDelete {
                    start: (*start).to_vec(),
                    end: (*end).to_vec(),
                });
            }
            memtable
                .admit_pitr_wal_batch_only(
                    &crate::pitr::WalBatch {
                        commit_ts,
                        recorded_at,
                        entries: wal_entries,
                    },
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                )
                .map(|(ticket, frame_job)| {
                    (
                        ticket,
                        frame_job.map(|job| VersionedWalFrameJob::V7(Box::new(job))),
                    )
                })
        } else {
            memtable
                .put_range_tombstone_batch_wal_only(entries, commit_ts, 0)
                .map(|ticket| (ticket, None))
        } {
            Ok(ticket) => ticket,
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                return Err(error);
            }
        };
        if let Some(frame_job) = frame_job {
            drop(_write_lock_guard);
            self.finish_versioned_frame_job(memtable, commit_ts, frame_job)?;
        }
        // Do NOT advance current_ts here — see write_wal_only comment.

        Ok((commit_ts, ticket))
    }

    /// Prepare a v7 Parallel range-delete batch before contending for the
    /// ordered MVCC writer lock. `None` asks the async caller to yield and
    /// retry; no timestamp or WAL ticket has been reserved in that case.
    pub(crate) fn write_range_batch_wal_only_native(
        &self,
        entries: &[(bytes::Bytes, bytes::Bytes)],
        memtable: &MemTable,
    ) -> Result<Option<(u64, Option<u64>)>, anyhow::Error> {
        if entries.is_empty() {
            return Ok(Some((0, None)));
        }
        anyhow::ensure!(
            entries.len() <= u32::MAX as usize,
            "range tombstone batch too large: {} entries",
            entries.len()
        );
        anyhow::ensure!(
            memtable.uses_v7_wal() && memtable.uses_parallel_wal(),
            "native range preparation requires v7 Parallel WAL"
        );

        let recorded_at = self.next_pitr_recorded_at(std::time::SystemTime::now())?;
        let mut wal_entries = Vec::with_capacity(entries.len());
        for (start, end) in entries {
            wal_entries.push(crate::pitr::WalEntry::RangeDelete {
                start: start.to_vec(),
                end: end.to_vec(),
            });
        }
        let batch = crate::pitr::WalBatch {
            // The prepared encoder substitutes the ordered timestamp on append.
            commit_ts: 1,
            recorded_at,
            entries: wal_entries,
        };
        let prepared =
            memtable.prepare_v7_pitr_wal_batch(&batch, crate::pitr::LIVE_WAL_V5_LIMITS)?;

        let Some(_write_guard) = self.write_lock.try_lock() else {
            return Ok(None);
        };
        let commit_ts = self.reserve_commit_ts()?;
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let (ticket, frame_job) = match memtable.admit_prepared_v7_pitr_wal_batch_only(
            prepared,
            commit_ts,
            recorded_at,
        ) {
            Ok(ticket) => ticket,
            Err(error) => {
                self.record_wal_append_failure(memtable, commit_ts);
                return Err(error);
            }
        };
        if let Some(frame_job) = frame_job {
            drop(_write_guard);
            self.finish_v7_frame_job(memtable, commit_ts, frame_job)?;
        }

        Ok(Some((commit_ts, ticket)))
    }

    /// Write a batch to the WAL buffer only — no skiplist insert, no sync.
    ///
    /// Each entry carries a [`BatchEntryKind`] so the caller unambiguously
    /// specifies whether the value is raw, already kind-prefixed, or a tombstone
    /// — no byte-sniffing.
    ///
    /// Returns `(commit_ts, publish_data, wal_ticket)` where `publish_data` owns the
    /// encoded key-value pairs needed by `MemTable::publish_raw_batch` after
    /// the caller confirms WAL sync via `commit_wal_ticket`.
    ///
    /// The caller must subsequently:
    /// 1. Call `memtable.commit_wal_ticket(ticket)` to durably sync this write's WAL ticket.
    /// 2. Call `memtable.publish_raw_batch(&publish_data)` to insert into the skiplist + bloom
    ///    filter.
    /// 3. Store `commit_ts` into `current_ts`.
    ///
    /// This split prevents ghost entries: data is not visible to readers until
    /// the WAL sync succeeds.
    #[cfg_attr(not(test), allow(dead_code))]
    #[allow(clippy::type_complexity)]
    pub(crate) fn write_batch_wal_only(
        &self,
        entries: &[(bytes::Bytes, bytes::Bytes, BatchEntryKind)],
        memtable: &MemTable,
        shared_publish_bytes: bool,
    ) -> Result<(u64, DeferredBatchPublish, Option<u64>), anyhow::Error> {
        self.write_batch_wal_only_inner(
            entries,
            memtable,
            shared_publish_bytes,
            false,
            None,
            None,
            None,
            None,
        )
    }

    #[allow(clippy::type_complexity)]
    pub(crate) fn write_batch_wal_only_with_v8_guard(
        &self,
        entries: &[(bytes::Bytes, bytes::Bytes, BatchEntryKind)],
        memtable: &MemTable,
        shared_publish_bytes: bool,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(u64, DeferredBatchPublish, Option<u64>), anyhow::Error> {
        self.write_batch_wal_only_with_v8_guard_and_credit(
            entries,
            memtable,
            shared_publish_bytes,
            None,
            execution_guard,
        )
    }

    #[allow(clippy::type_complexity)]
    pub(crate) fn write_batch_wal_only_with_v8_guard_and_credit(
        &self,
        entries: &[(bytes::Bytes, bytes::Bytes, BatchEntryKind)],
        memtable: &MemTable,
        shared_publish_bytes: bool,
        v8_credit: Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(u64, DeferredBatchPublish, Option<u64>), anyhow::Error> {
        self.write_batch_wal_only_inner(
            entries,
            memtable,
            shared_publish_bytes,
            false,
            None,
            None,
            v8_credit,
            execution_guard,
        )
    }

    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    pub(crate) fn write_batch_wal_only_with_guard_for_test(
        &self,
        entries: &[(bytes::Bytes, bytes::Bytes, BatchEntryKind)],
        memtable: &MemTable,
        shared_publish_bytes: bool,
        write_guard: crate::wal::mutex_diagnostics::SequencerLockGuard<'_>,
    ) -> Result<(u64, DeferredBatchPublish, Option<u64>), anyhow::Error> {
        self.write_batch_wal_only_inner(
            entries,
            memtable,
            shared_publish_bytes,
            false,
            None,
            Some(write_guard),
            None,
            None,
        )
    }

    /// Native async point writes prepare v7 batches while holding the bounded
    /// preparation permit, before waiting for the ordered MVCC sequencer.
    #[allow(clippy::type_complexity)]
    pub(crate) fn write_batch_wal_only_native(
        &self,
        entries: &[(bytes::Bytes, bytes::Bytes, BatchEntryKind)],
        memtable: &MemTable,
        shared_publish_bytes: bool,
    ) -> Result<(u64, DeferredBatchPublish, Option<u64>), anyhow::Error> {
        self.write_batch_wal_only_inner(
            entries,
            memtable,
            shared_publish_bytes,
            true,
            None,
            None,
            None,
            None,
        )
    }

    /// Buffer preparation precedes timestamp allocation. Encoding/admission stay
    /// under the same short sequencer operation as synchronous writers.
    #[allow(clippy::type_complexity)]
    pub(crate) fn write_batch_wal_only_prepared(
        &self,
        entries: &[(Bytes, Bytes, BatchEntryKind)],
        memtable: &MemTable,
        shared_publish_bytes: bool,
        buffer: crate::wal::EncodedWalBuffer,
    ) -> anyhow::Result<Option<(u64, DeferredBatchPublish, Option<u64>)>> {
        anyhow::ensure!(
            memtable.uses_parallel_wal(),
            "native admission requires a parallel v4 WAL"
        );
        // A synchronous producer may hold write_lock while waiting for buffer
        // budget. Never block that lock with prepared memory: release it and
        // retry before consuming a timestamp. The async caller yields between
        // attempts, so another owner can allocate/admit and make progress.
        let Some(guard) = self.write_lock.try_lock() else {
            return Ok(None);
        };

        self.write_batch_wal_only_inner(
            entries,
            memtable,
            shared_publish_bytes,
            false,
            Some(buffer),
            Some(guard),
            None,
            None,
        )
        .map(Some)
    }

    /// The exact v4 entry size, before assigning a timestamp. Internal key length
    /// does not depend on the timestamp's value.
    pub(crate) fn point_batch_wal_size(
        entries: &[(Bytes, Bytes, BatchEntryKind)],
    ) -> anyhow::Result<usize> {
        u32::try_from(entries.len())
            .map_err(|_| anyhow::anyhow!("batch entry count exceeds u32::MAX"))?;

        entries
            .iter()
            .try_fold(0usize, |total, (key, value, kind)| {
                let key_len = encoded_internal_key_len(key.len());
                let value_len = match kind {
                    BatchEntryKind::Delete => 1,
                    BatchEntryKind::PutRaw => value
                        .len()
                        .checked_add(1)
                        .ok_or_else(|| anyhow::anyhow!("value size overflow"))?,
                    BatchEntryKind::PutPrefixed => value.len(),
                };
                anyhow::ensure!(
                    key_len <= u16::MAX as usize,
                    "WAL batch key too large: {key_len} bytes"
                );
                anyhow::ensure!(
                    value_len <= u16::MAX as usize,
                    "WAL batch value too large: {value_len} bytes"
                );

                total
                    .checked_add(5 + key_len + value_len)
                    .ok_or_else(|| anyhow::anyhow!("batch size overflow"))
            })
    }

    #[allow(clippy::too_many_arguments)]
    fn write_batch_wal_only_inner(
        &self,
        entries: &[(Bytes, Bytes, BatchEntryKind)],
        memtable: &MemTable,
        shared_publish_bytes: bool,
        prepare_v7_before_lock: bool,
        prepared: Option<crate::wal::EncodedWalBuffer>,
        write_guard: Option<crate::wal::mutex_diagnostics::SequencerLockGuard<'_>>,
        v8_credit: Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> anyhow::Result<(u64, DeferredBatchPublish, Option<u64>)> {
        if entries.is_empty() {
            return Ok((0, DeferredBatchPublish::from_entries(Vec::new()), None));
        }

        let v7_sampled_recorded_at =
            if prepare_v7_before_lock && memtable.uses_v7_wal() && memtable.uses_parallel_wal() {
                Some(self.next_pitr_recorded_at(std::time::SystemTime::now())?)
            } else {
                None
            };
        let prepare_v8 = memtable.uses_v8_wal() && memtable.uses_parallel_wal();
        let preparation_batch = if v7_sampled_recorded_at.is_some() || prepare_v8 {
            Some(crate::pitr::WalBatch {
                // Canonical entry preparation does not depend on these
                // sequencer-owned values. V7 substitutes its pre-sampled time;
                // v8 substitutes both values after entering the sequencer.
                commit_ts: 1,
                recorded_at: v7_sampled_recorded_at
                    .unwrap_or(crate::pitr::RecordedAt { secs: 0, nanos: 0 }),
                entries: entries
                    .iter()
                    .map(|(key, value, kind)| match kind {
                        BatchEntryKind::Delete => {
                            crate::pitr::WalEntry::PointDelete { key: key.to_vec() }
                        }
                        BatchEntryKind::PutPrefixed => crate::pitr::WalEntry::Put {
                            key: key.to_vec(),
                            value: value.to_vec(),
                        },
                        BatchEntryKind::PutRaw => {
                            let mut prefixed = Vec::with_capacity(1 + value.len());
                            prefixed.push(crate::vlog::KvKind::Inline as u8);
                            prefixed.extend_from_slice(value);
                            crate::pitr::WalEntry::Put {
                                key: key.to_vec(),
                                value: prefixed,
                            }
                        }
                    })
                    .collect(),
            })
        } else {
            None
        };
        let prepared_v7 = match (v7_sampled_recorded_at, preparation_batch.as_ref()) {
            (Some(_), Some(batch)) => {
                Some(memtable.prepare_v7_pitr_wal_batch(batch, crate::pitr::LIVE_WAL_V5_LIMITS)?)
            }
            _ => None,
        };
        let mut v8_credit = match (
            prepare_v8 && write_guard.is_none(),
            preparation_batch.as_ref(),
        ) {
            (true, Some(batch)) => {
                Self::acquire_v8_credit_before_prepare(memtable, batch, v8_credit)?
            }
            _ => v8_credit,
        };
        let prepared_v8 = match (prepare_v8, preparation_batch.as_ref()) {
            (true, Some(batch)) => Some(memtable.prepare_v8_pitr_wal_batch_with_credit(
                batch,
                crate::pitr::LIVE_WAL_V5_LIMITS,
                v8_credit.as_mut(),
            )?),
            _ => None,
        };

        let _write_lock_guard = write_guard.unwrap_or_else(|| self.write_lock.lock());
        let commit_ts = self.reserve_commit_ts()?;
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let publish_data: Vec<(Bytes, Bytes)> = entries
            .iter()
            .map(|(key, value, kind)| match kind {
                BatchEntryKind::Delete => (
                    Self::encode_internal_key_bytes(key, commit_ts, shared_publish_bytes),
                    Bytes::from_static(TOMBSTONE_VALUE),
                ),
                BatchEntryKind::PutPrefixed => (
                    Self::encode_internal_key_bytes(key, commit_ts, shared_publish_bytes),
                    value.clone(),
                ),
                BatchEntryKind::PutRaw => {
                    let mut p =
                        Vec::with_capacity(1 + value.len() + usize::from(shared_publish_bytes));
                    p.push(crate::vlog::KvKind::Inline as u8);
                    p.extend_from_slice(value.as_ref());
                    (
                        Self::encode_internal_key_bytes(key, commit_ts, shared_publish_bytes),
                        Bytes::from(p),
                    )
                }
            })
            .collect();
        if memtable.uses_pitr_batch_wal() {
            let ticket_result = if let Some(prepared) = prepared_v8 {
                let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
                memtable
                    .admit_prepared_v8_pitr_wal_batch_only_with_guard_and_credit(
                        prepared,
                        commit_ts,
                        recorded_at,
                        v8_credit.as_mut(),
                        execution_guard,
                    )
                    .map(|(ticket, frame_job)| {
                        (
                            ticket,
                            frame_job.map(|job| VersionedWalFrameJob::V8(Box::new(job))),
                        )
                    })
            } else if let Some(prepared) = prepared_v7 {
                let recorded_at = v7_sampled_recorded_at
                    .expect("prepared v7 batch has a preflighted recorded time");
                memtable
                    .admit_prepared_v7_pitr_wal_batch_only(prepared, commit_ts, recorded_at)
                    .map(|(ticket, frame_job)| {
                        (
                            ticket,
                            frame_job.map(|job| VersionedWalFrameJob::V7(Box::new(job))),
                        )
                    })
            } else {
                let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
                let wal_entries = entries
                    .iter()
                    .map(|(key, value, kind)| match kind {
                        BatchEntryKind::Delete => {
                            crate::pitr::WalEntry::PointDelete { key: key.to_vec() }
                        }
                        BatchEntryKind::PutPrefixed | BatchEntryKind::PutRaw => {
                            let value = match kind {
                                BatchEntryKind::PutPrefixed => value.to_vec(),
                                BatchEntryKind::PutRaw => {
                                    let mut prefixed = Vec::with_capacity(1 + value.len());
                                    prefixed.push(crate::vlog::KvKind::Inline as u8);
                                    prefixed.extend_from_slice(value);
                                    prefixed
                                }
                                BatchEntryKind::Delete => unreachable!(),
                            };
                            crate::pitr::WalEntry::Put {
                                key: key.to_vec(),
                                value,
                            }
                        }
                    })
                    .collect();
                memtable
                    .admit_pitr_wal_batch_only(
                        &crate::pitr::WalBatch {
                            commit_ts,
                            recorded_at,
                            entries: wal_entries,
                        },
                        crate::pitr::LIVE_WAL_V5_LIMITS,
                    )
                    .map(|(ticket, frame_job)| {
                        (
                            ticket,
                            frame_job.map(|job| VersionedWalFrameJob::V7(Box::new(job))),
                        )
                    })
            };
            let (ticket, frame_job) = match ticket_result {
                Ok(ticket) => ticket,
                Err(error) => {
                    self.record_wal_append_failure(memtable, commit_ts);
                    return Err(error);
                }
            };
            #[cfg(all(test, feature = "chaos-testing"))]
            let small_v7_ticket = if frame_job.is_none() && memtable.uses_v7_wal() {
                ticket
            } else {
                None
            };
            if let Some(frame_job) = frame_job {
                drop(_write_lock_guard);
                self.finish_versioned_frame_job(memtable, commit_ts, frame_job)?;
            }
            #[cfg(all(test, feature = "chaos-testing"))]
            if let Some(ticket) = small_v7_ticket {
                crate::chaos::failpoint::after_parallel_wal_small_admission(ticket);
            }
            let publish_data = if shared_publish_bytes {
                DeferredBatchPublish::from_entries_without_refs(publish_data)
            } else {
                DeferredBatchPublish::from_entries(publish_data)
            };
            return Ok((commit_ts, publish_data, ticket));
        }
        // Write to WAL buffer only — do NOT publish to skiplist yet.
        let (publish_data, ticket) = if let Some(buffer) = prepared {
            let ticket = match memtable.write_wal_prepared_batch_only(&publish_data, buffer) {
                Ok(ticket) => ticket,
                Err(error) => {
                    self.retire_commit_ts(commit_ts);
                    return Err(error);
                }
            };
            let data = if shared_publish_bytes {
                DeferredBatchPublish::from_entries_without_refs(publish_data)
            } else {
                DeferredBatchPublish::from_entries(publish_data)
            };
            (data, ticket)
        } else if shared_publish_bytes {
            let ticket = match memtable.write_wal_owned_batch_only(&publish_data) {
                Ok(ticket) => ticket,
                Err(error) => {
                    self.retire_commit_ts(commit_ts);
                    return Err(error);
                }
            };
            (
                DeferredBatchPublish::from_entries_without_refs(publish_data),
                ticket,
            )
        } else {
            let publish_data = DeferredBatchPublish::from_entries(publish_data);
            let ticket = match publish_data.with_refs(|refs| memtable.write_wal_batch_only(refs)) {
                Ok(ticket) => ticket,
                Err(error) => {
                    self.retire_commit_ts(commit_ts);
                    return Err(error);
                }
            };
            (publish_data, ticket)
        };
        // Do NOT advance current_ts here — see write_wal_only comment.

        Ok((commit_ts, publish_data, ticket))
    }

    /// Write a delete-only point batch to the WAL buffer only — no skiplist
    /// insert, no sync.
    ///
    /// This is specialized for large public `write_batch` deletes: callers pass
    /// only raw user keys, avoiding per-entry empty value buffers and kind
    /// tuples before MVCC assigns one commit timestamp to the whole batch.
    ///
    /// Returns `(commit_ts, publish_data, wal_ticket)`. The caller must
    /// subsequently call `memtable.commit_wal_ticket(ticket)`, then publish
    /// `publish_data`, then advance `current_ts`, in that order. Do NOT advance
    /// `current_ts` here: readers must not observe the timestamp before WAL
    /// sync succeeds and the tombstones are visible in the skiplist.
    #[allow(dead_code)]
    pub(crate) fn write_delete_batch_wal_only(
        &self,
        keys: &[bytes::Bytes],
        memtable: &MemTable,
        shared_publish_bytes: bool,
    ) -> Result<(u64, DeferredBatchPublish, Option<u64>), anyhow::Error> {
        self.write_delete_batch_wal_only_with_v8_guard(keys, memtable, shared_publish_bytes, None)
    }

    pub(crate) fn write_delete_batch_wal_only_with_v8_guard(
        &self,
        keys: &[bytes::Bytes],
        memtable: &MemTable,
        shared_publish_bytes: bool,
        execution_guard: Option<&mut crate::wal::v8::leader::WriteExecutionGuard<'_>>,
    ) -> Result<(u64, DeferredBatchPublish, Option<u64>), anyhow::Error> {
        if keys.is_empty() {
            return Ok((0, DeferredBatchPublish::from_entries(Vec::new()), None));
        }
        let v8_batch = memtable.uses_v8_wal().then(|| crate::pitr::WalBatch {
            commit_ts: 1,
            recorded_at: crate::pitr::RecordedAt { secs: 0, nanos: 0 },
            entries: keys
                .iter()
                .map(|key| crate::pitr::WalEntry::PointDelete { key: key.to_vec() })
                .collect(),
        });
        let mut v8_credit = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| Self::acquire_v8_credit_before_prepare(memtable, batch, None))
            .transpose()?
            .flatten();
        let prepared_v8 = v8_batch
            .as_ref()
            .filter(|_| memtable.uses_parallel_wal())
            .map(|batch| {
                memtable.prepare_v8_pitr_wal_batch_with_credit(
                    batch,
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                    v8_credit.as_mut(),
                )
            })
            .transpose()?;
        let _write_lock_guard = self.write_lock.lock();
        let commit_ts = self.reserve_commit_ts()?;
        let _unwind_guard = self.guard_versioned_commit_unwind(memtable, commit_ts);
        let publish_data: Vec<(Bytes, Bytes)> = keys
            .iter()
            .map(|key| {
                (
                    Self::encode_internal_key_bytes(key, commit_ts, shared_publish_bytes),
                    Bytes::from_static(TOMBSTONE_VALUE),
                )
            })
            .collect();
        if memtable.uses_pitr_batch_wal() {
            let recorded_at = self.pitr_recorded_at_for_commit(commit_ts)?;
            let ticket_result = if let Some(prepared) = prepared_v8 {
                memtable
                    .admit_prepared_v8_pitr_wal_batch_only_with_guard_and_credit(
                        prepared,
                        commit_ts,
                        recorded_at,
                        v8_credit.as_mut(),
                        execution_guard,
                    )
                    .map(|(ticket, frame_job)| {
                        (
                            ticket,
                            frame_job.map(|job| VersionedWalFrameJob::V8(Box::new(job))),
                        )
                    })
            } else {
                memtable
                    .admit_pitr_wal_batch_only(
                        &crate::pitr::WalBatch {
                            commit_ts,
                            recorded_at,
                            entries: keys
                                .iter()
                                .map(|key| crate::pitr::WalEntry::PointDelete { key: key.to_vec() })
                                .collect(),
                        },
                        crate::pitr::LIVE_WAL_V5_LIMITS,
                    )
                    .map(|(ticket, frame_job)| {
                        (
                            ticket,
                            frame_job.map(|job| VersionedWalFrameJob::V7(Box::new(job))),
                        )
                    })
            };
            let (ticket, frame_job) = match ticket_result {
                Ok(ticket) => ticket,
                Err(error) => {
                    self.record_wal_append_failure(memtable, commit_ts);
                    return Err(error);
                }
            };
            if let Some(frame_job) = frame_job {
                drop(_write_lock_guard);
                self.finish_versioned_frame_job(memtable, commit_ts, frame_job)?;
            }
            let publish_data = if shared_publish_bytes {
                DeferredBatchPublish::from_entries_without_refs(publish_data)
            } else {
                DeferredBatchPublish::from_entries(publish_data)
            };
            return Ok((commit_ts, publish_data, ticket));
        }
        let (publish_data, ticket) = if shared_publish_bytes {
            let ticket = match memtable.write_wal_owned_batch_only(&publish_data) {
                Ok(ticket) => ticket,
                Err(error) => {
                    self.retire_commit_ts(commit_ts);
                    return Err(error);
                }
            };
            (
                DeferredBatchPublish::from_entries_without_refs(publish_data),
                ticket,
            )
        } else {
            let publish_data = DeferredBatchPublish::from_entries(publish_data);
            let ticket = match publish_data.with_refs(|refs| memtable.write_wal_batch_only(refs)) {
                Ok(ticket) => ticket,
                Err(error) => {
                    self.retire_commit_ts(commit_ts);
                    return Err(error);
                }
            };
            (publish_data, ticket)
        };

        Ok((commit_ts, publish_data, ticket))
    }

    /// Get a read timestamp (the latest committed ts).
    /// This does NOT add a reader to the watermark — use `new_read_guard()` instead.
    #[allow(dead_code)]
    pub(crate) fn read_ts(&self) -> u64 {
        self.current_ts.load(Ordering::Acquire)
    }

    /// Advance the reader-visible timestamp to `ts` (monotonically).
    ///
    /// Uses `fetch_max` so concurrent writers that finish out of order
    /// cannot regress `current_ts`. Called AFTER WAL sync + publish
    /// succeed, so readers never see a timestamp whose data is not yet
    /// visible in the skiplist.
    #[allow(dead_code)]
    pub(crate) fn advance_ts(&self, ts: u64) -> bool {
        let mut publication = self.publication.lock();
        // No live reservations: every commit admitted so far has published or
        // been retired, so a new high-water mark cannot skip one. This is
        // advisory: a reservation between its allocation and its count is not
        // visible here. No production caller races it - both callers run on an
        // engine with no concurrent writers (a freshly opened restore staging
        // engine) or in tests.
        if self.in_flight.load(Ordering::SeqCst) != 0 {
            return false;
        }
        self.current_ts.fetch_max(ts, Ordering::Release);
        self.next_commit_ts
            .fetch_max(ts.saturating_add(1), Ordering::Release);
        publication.next_to_publish = publication.next_to_publish.max(ts.saturating_add(1));
        publication.retired.retain(|retired| *retired > ts);
        self.publish_frontier(&publication);

        if publication.waiters > 0 {
            self.publication_condvar.notify_all();
            self.async_publication_changed.notify_waiters();
        }

        true
    }

    pub fn new_txn(
        self: &Arc<Self>,
        inner: Arc<LsmStorageInner>,
        serializable: bool,
    ) -> Arc<Transaction> {
        let blocking = inner.blocking.clone();
        let read_guard = self.new_read_guard();
        let read_ts = read_guard.read_ts();
        let occ_sets = if serializable {
            (
                Some(Arc::new(Mutex::new(HashSet::new()))),
                Some(Arc::new(Mutex::new(HashSet::new()))),
            )
        } else {
            (None, None)
        };

        #[allow(clippy::arc_with_non_send_sync)]
        Arc::new(Transaction {
            read_ts,
            read_guard: Arc::new(Mutex::new(Some(Arc::new(read_guard)))),
            inner,
            local_storage: Arc::new(SkipMap::new()),
            committed: Arc::new(AtomicBool::new(false)),
            operation_lock: Arc::new(Mutex::new(())),
            read_set: occ_sets.0,
            write_set: occ_sets.1,
            lifecycle_guard: Arc::new(Mutex::new(None)),
            blocking,
            _not_sync: std::marker::PhantomData,
        })
    }

    /// Create a transaction with a pre-acquired lifecycle admission guard.
    pub fn new_txn_with_guard(
        self: &Arc<Self>,
        inner: Arc<LsmStorageInner>,
        serializable: bool,
        guard: crate::lsm_storage::AdmissionGuard,
    ) -> Arc<Transaction> {
        let txn = self.new_txn(inner, serializable);
        *txn.lifecycle_guard.lock() = Some(guard);

        txn
    }

    /// Create a `ReadGuard` that atomically reads the latest commit timestamp
    /// and registers it in the watermark. The guard unregisters on drop.
    pub(crate) fn new_read_guard(self: &Arc<Self>) -> ReadGuard {
        ReadGuard::new_latest(Arc::clone(self))
    }

    /// Record a committed write set in `committed_txns` for serializable OCC.
    /// Prunes entries below watermark to prevent unbounded memory growth.
    pub(crate) fn record_committed_txn(
        &self,
        commit_ts: u64,
        write_set: std::collections::HashSet<bytes::Bytes>,
        read_ts: u64,
    ) {
        let watermark = self.watermark();
        let mut committed = self.committed_txns.lock();
        if let Some(cutoff) = watermark.checked_add(1) {
            *committed = committed.split_off(&cutoff);
        } else {
            committed.clear();
        }
        committed.insert(
            commit_ts,
            CommittedTxnData {
                write_set,
                read_ts,
                commit_ts,
            },
        );
    }
}

/// RAII guard that registers a read timestamp in the MVCC watermark.
///
/// While the guard is alive, compaction will not GC versions at or above
/// `read_ts`. On drop, the timestamp is unregistered and the watermark
/// advances if this was the oldest reader.
pub(crate) struct ReadGuard {
    read_ts: u64,
    mvcc: Arc<LsmMvccInner>,
}

impl ReadGuard {
    /// Read the latest commit timestamp and register it in the watermark
    /// atomically. Acquires the read lock on `reader_lock` so that concurrent
    /// readers can register simultaneously (shared lock), while `watermark()`
    /// and `can_publish_filter_deletion()` acquire the write lock to ensure no
    /// reader is mid-registration during compaction/GC decisions.
    pub(crate) fn new_latest(mvcc: Arc<LsmMvccInner>) -> Self {
        let read_ts = {
            let _guard = mvcc.reader_lock.read();
            let ts = mvcc.current_ts.load(Ordering::Acquire);
            mvcc.watermark.add_reader(ts);
            ts
        };

        Self { read_ts, mvcc }
    }

    pub(crate) fn read_ts(&self) -> u64 {
        self.read_ts
    }
}

impl Drop for ReadGuard {
    fn drop(&mut self) {
        self.mvcc.watermark.remove_reader(self.read_ts);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::sync::{Barrier, mpsc};

    /// Test helper: write a key-value pair using WAL-only + publish + advance_ts.
    /// Mimics the old `write()` for test convenience.
    fn test_write(
        mvcc: &LsmMvccInner,
        key: &[u8],
        val: &[u8],
        memtable: &crate::mem_table::MemTable,
    ) -> anyhow::Result<u64> {
        let (commit_ts, encoded_key, prefixed, ticket) = mvcc.write_wal_only(key, val, memtable)?;
        memtable.commit_wal_ticket(ticket)?;
        memtable.publish_raw_batch(&[(
            crate::key::KeySlice::from_slice(&encoded_key),
            prefixed.as_slice(),
        )])?;
        mvcc.publish_commit_ts(commit_ts)?;

        Ok(commit_ts)
    }

    #[test]
    fn test_mvcc_inner_new() {
        let mvcc = LsmMvccInner::new(0);
        assert_eq!(mvcc.latest_commit_ts(), 0);
        assert_eq!(mvcc.read_ts(), 0);
        assert_eq!(mvcc.watermark(), 0); // no readers → returns latest_commit_ts
    }

    #[test]
    fn test_mvcc_inner_write() {
        let mvcc = LsmMvccInner::new(0);
        let memtable = crate::mem_table::MemTable::create(0, false);
        test_write(&mvcc, b"key1", b"val1", &memtable).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 1);
        test_write(&mvcc, b"key1", b"val2", &memtable).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 2);
        // Both versions should be in the memtable (use versioned lookup
        // which matches the bloom filter's decoded-user-key hashing)
        // Verify memtable is not empty
        assert!(
            !memtable.is_empty(),
            "memtable should have entries after write"
        );
        let v2 = memtable.get_versioned(b"key1", 2);
        assert!(
            v2.is_some(),
            "ts=2 version should exist, commit_ts={}",
            mvcc.latest_commit_ts()
        );
        assert_eq!(v2.unwrap().as_ref(), b"val2");
    }

    #[test]
    fn test_mvcc_inner_update_commit_ts() {
        let mvcc = LsmMvccInner::new(0);
        assert!(mvcc.update_commit_ts(100));
        assert_eq!(mvcc.latest_commit_ts(), 100);
        assert_eq!(mvcc.read_ts(), 100);
    }

    #[test]
    fn test_advance_ts_never_regresses() {
        let mvcc = LsmMvccInner::new(0);
        // Simulate concurrent writers finishing out of order:
        // Writer B (ts=7) finishes before Writer A (ts=6).
        assert!(mvcc.advance_ts(7));
        assert!(mvcc.advance_ts(6)); // must NOT regress
        assert_eq!(mvcc.latest_commit_ts(), 7);
        assert_eq!(mvcc.read_ts(), 7);

        // Same for update_commit_ts
        assert!(mvcc.update_commit_ts(5)); // must NOT regress
        assert_eq!(mvcc.latest_commit_ts(), 7);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 8);
    }

    #[test]
    fn commit_reservations_are_unique_under_concurrency() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        let barrier = Arc::new(Barrier::new(8));
        let mut workers = Vec::new();
        for _ in 0..8 {
            let mvcc = Arc::clone(&mvcc);
            let barrier = Arc::clone(&barrier);
            workers.push(std::thread::spawn(move || {
                barrier.wait();

                mvcc.reserve_commit_ts().unwrap()
            }));
        }
        let mut timestamps: Vec<_> = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect();
        timestamps.sort_unstable();
        assert_eq!(timestamps, (1..=8).collect::<Vec<_>>());
    }

    #[test]
    fn pitr_recorded_at_clamps_wall_clock_rollback() {
        let mvcc = LsmMvccInner::new(0);
        let later = std::time::UNIX_EPOCH + std::time::Duration::from_secs(10);
        let earlier = std::time::UNIX_EPOCH + std::time::Duration::from_secs(5);
        let high_water = mvcc.next_pitr_recorded_at(later).unwrap();
        assert_eq!(mvcc.next_pitr_recorded_at(earlier).unwrap(), high_water);
        assert_eq!(
            mvcc.next_pitr_recorded_at(later + std::time::Duration::from_nanos(1))
                .unwrap(),
            crate::pitr::RecordedAt { secs: 10, nanos: 1 }
        );
    }

    #[test]
    fn publication_frontier_waits_for_earlier_timestamp() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 2);
        let (finished_tx, finished_rx) = mpsc::channel();
        let follower = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || {
                mvcc.publish_commit_ts(2).unwrap();
                finished_tx.send(()).unwrap();
            })
        };
        assert!(
            finished_rx
                .recv_timeout(std::time::Duration::from_millis(20))
                .is_err()
        );
        mvcc.publish_commit_ts(1).unwrap();
        finished_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .unwrap();
        follower.join().unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 2);
    }

    #[test]
    fn barrier_drains_a_commit_published_without_ordering() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        // A commit taken on the unordered path and not yet published.
        let commit_ts = mvcc.reserve_commit_ts().unwrap();
        let capture = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.stop_commit_admission_and_capture())
        };
        // The barrier closes admission before it drains, so a new write is
        // refused while the in-flight one is still outstanding.
        while mvcc.commit_admission_is_open() {
            std::hint::spin_loop();
        }
        assert!(mvcc.reserve_commit_ts().is_err());
        // The in-flight commit still completes, and the captured boundary is
        // its timestamp: the barrier drained it rather than racing past it.
        mvcc.publish_commit_ts(commit_ts).unwrap();
        assert_eq!(capture.join().unwrap().unwrap(), Some(commit_ts));
        // Publication is ordered from here on.
        mvcc.resume_commit_admission();
        let next = mvcc.reserve_commit_ts().unwrap();
        assert_eq!(next, commit_ts + 1);
        mvcc.publish_commit_ts(next).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), next);
    }

    #[test]
    fn step2a_await_publication_spin_success_retires_via_caller() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        let ts1 = mvcc.reserve_commit_ts().unwrap();
        let ts2 = mvcc.reserve_commit_ts().unwrap();
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 2);

        // Publish ts2 first so it registers in ready, then immediately publish ts1.
        // We also test await_publication directly when frontier is already past commit_ts
        // to deterministically exercise PublicationWaitOutcome::SpinCompleted.
        mvcc.publish_commit_ts(ts1).unwrap();
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 1);

        // Simulate a caller whose spin loop observes frontier > ts2.
        {
            let mut publication = mvcc.publication.lock();
            publication.ready.insert(ts2);
            mvcc.advance_ready_publications(&mut publication);
        }
        #[cfg(feature = "bench")]
        let outcome = mvcc.await_publication(ts2, None).unwrap();
        #[cfg(not(feature = "bench"))]
        let outcome = mvcc.await_publication(ts2).unwrap();
        assert_eq!(outcome, PublicationWaitOutcome::SpinCompleted);
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 1);
        {
            let publication = mvcc.publication.lock();
            mvcc.finish_publication_locked(&publication);
        }
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn step2a_await_publication_condvar_wait_retires_once_without_double_retire() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        let ts1 = mvcc.reserve_commit_ts().unwrap();
        let ts2 = mvcc.reserve_commit_ts().unwrap();
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 2);

        let waiter = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.publish_commit_ts(ts2))
        };
        wait_for_ready(&mvcc, 1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !mvcc.publication.lock().parked_publishers.contains_key(&ts2) {
            assert!(std::time::Instant::now() < deadline, "waiter did not park");
            std::thread::yield_now();
        }

        mvcc.publish_commit_ts(ts1).unwrap();
        waiter.join().unwrap().unwrap();
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 0);
        assert_eq!(mvcc.latest_commit_ts(), ts2);
    }

    #[test]
    fn step2a_poison_during_condvar_wait_does_not_retire_failed_reservation() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        let ts1 = mvcc.reserve_commit_ts().unwrap();
        let ts2 = mvcc.reserve_commit_ts().unwrap();
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 2);

        let waiter = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.publish_commit_ts(ts2))
        };
        wait_for_ready(&mvcc, 1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !mvcc.publication.lock().parked_publishers.contains_key(&ts2) {
            assert!(std::time::Instant::now() < deadline, "waiter did not park");
            std::thread::yield_now();
        }

        mvcc.poison_commit_ts(ts1);
        assert!(waiter.join().unwrap().is_err());
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn step2a_barrier_closed_last_waiter_retires_and_wakes_barrier() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        let ts1 = mvcc.reserve_commit_ts().unwrap();
        let ts2 = mvcc.reserve_commit_ts().unwrap();

        let waiter = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.publish_commit_ts(ts2))
        };
        wait_for_ready(&mvcc, 1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !mvcc.publication.lock().parked_publishers.contains_key(&ts2) {
            assert!(std::time::Instant::now() < deadline, "waiter did not park");
            std::thread::yield_now();
        }

        let barrier = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.stop_commit_admission_and_capture())
        };
        while mvcc.commit_admission_is_open() {
            std::hint::spin_loop();
        }

        mvcc.publish_commit_ts(ts1).unwrap();
        waiter.join().unwrap().unwrap();
        assert_eq!(barrier.join().unwrap().unwrap(), Some(ts2));
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn publication_signal_retains_notification_sent_before_wait() {
        let signal = PublicationSignal::default();
        signal.notify();
        assert!(!signal.wait_timed_out());
        assert!(signal.wait_timed_out());
    }

    #[test]
    fn publication_signal_preserves_caller_park_token() {
        std::thread::spawn(|| {
            let signal = PublicationSignal::default();
            std::thread::current().unpark();
            signal.wait_timed_out();
            let started = std::time::Instant::now();
            std::thread::park_timeout(std::time::Duration::from_secs(2));
            assert!(started.elapsed() < std::time::Duration::from_secs(1));
        })
        .join()
        .unwrap();
    }

    #[test]
    fn cancel_admitted_commit_wakes_parked_synchronous_publisher() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        let ts1 = mvcc.reserve_commit_ts().unwrap();
        let ts2 = mvcc.reserve_commit_ts().unwrap();

        let waiter = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.publish_commit_ts(ts2))
        };
        wait_for_ready(&mvcc, 1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !mvcc.publication.lock().parked_publishers.contains_key(&ts2) {
            assert!(std::time::Instant::now() < deadline, "waiter did not park");
            std::thread::yield_now();
        }

        mvcc.cancel_admitted_commit(ts1);
        assert!(waiter.join().unwrap().is_err());
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn parked_publisher_handles_spurious_unpark_and_cross_instance_isolation() {
        let mvcc_a = Arc::new(LsmMvccInner::new(0));
        let mvcc_b = Arc::new(LsmMvccInner::new(0));
        let ts1 = mvcc_a.reserve_commit_ts().unwrap();
        let ts2 = mvcc_a.reserve_commit_ts().unwrap();

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let waiter = {
            let mvcc_a = Arc::clone(&mvcc_a);
            std::thread::spawn(move || {
                // Pre-arm this thread's park token before entering await_publication.
                std::thread::current().unpark();
                let res = mvcc_a.publish_commit_ts(ts2);
                let started = std::time::Instant::now();
                std::thread::park_timeout(std::time::Duration::from_secs(2));
                assert!(started.elapsed() < std::time::Duration::from_secs(1));
                let _ = done_tx.send(res);
            })
        };

        wait_for_ready(&mvcc_a, 1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !mvcc_a
            .publication
            .lock()
            .parked_publishers
            .contains_key(&ts2)
        {
            assert!(std::time::Instant::now() < deadline, "waiter did not park");
            std::thread::yield_now();
        }

        // A prearmed caller token and activity on independent mvcc_b must not
        // prematurely complete ts2 on mvcc_a.
        let b1 = mvcc_b.reserve_commit_ts().unwrap();
        mvcc_b.publish_commit_ts(b1).unwrap();
        assert!(
            done_rx
                .recv_timeout(std::time::Duration::from_millis(20))
                .is_err()
        );

        mvcc_a.publish_commit_ts(ts1).unwrap();
        done_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .unwrap()
            .unwrap();
        waiter.join().unwrap();
        assert_eq!(mvcc_a.in_flight.load(Ordering::SeqCst), 0);
        assert_eq!(mvcc_a.latest_commit_ts(), ts2);
    }

    fn wait_for_ready(mvcc: &LsmMvccInner, count: usize) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);

        while mvcc.publication.lock().ready.len() != count {
            assert!(
                std::time::Instant::now() < deadline,
                "publishers did not become ready"
            );
            std::thread::yield_now();
        }
    }

    #[test]
    fn ready_publications_advance_together_after_a_retired_gap() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        for timestamp in 1..=4 {
            assert_eq!(mvcc.reserve_commit_ts().unwrap(), timestamp);
        }
        let followers: Vec<_> = (3..=4)
            .map(|timestamp| {
                let mvcc = Arc::clone(&mvcc);

                std::thread::spawn(move || mvcc.publish_commit_ts(timestamp).unwrap())
            })
            .collect();
        wait_for_ready(&mvcc, 2);
        assert_eq!(mvcc.latest_commit_ts(), 0);
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 4);
        mvcc.publish_commit_ts(1).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 1);
        mvcc.retire_commit_ts(2);
        assert_eq!(mvcc.latest_commit_ts(), 4);
        for follower in followers {
            follower.join().unwrap();
        }
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 0);
        assert_eq!(mvcc.stop_commit_admission_and_capture().unwrap(), Some(4));
    }

    #[test]
    fn ready_publications_stop_at_poison_and_preserve_the_earlier_prefix() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        for _ in 0..4 {
            mvcc.reserve_commit_ts().unwrap();
        }
        let earlier = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.publish_commit_ts(2))
        };
        let later = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || mvcc.publish_commit_ts(4))
        };
        wait_for_ready(&mvcc, 2);
        mvcc.poison_commit_ts(3);
        // Retirement before the poison boundary must still release the ready prefix.
        mvcc.retire_commit_ts(1);
        earlier.join().unwrap().unwrap();
        assert!(later.join().unwrap().is_err());
        assert_eq!(mvcc.latest_commit_ts(), 2);
        assert_eq!(mvcc.frontier.load(Ordering::Acquire), 3);
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 2);
        assert!(mvcc.stop_commit_admission_and_capture().is_err());
    }

    #[test]
    fn ready_publication_barrier_waits_for_the_missing_head() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        for _ in 0..64 {
            mvcc.reserve_commit_ts().unwrap();
        }
        let followers: Vec<_> = (2..=64)
            .map(|timestamp| {
                let mvcc = Arc::clone(&mvcc);

                std::thread::spawn(move || mvcc.publish_commit_ts(timestamp).unwrap())
            })
            .collect();
        wait_for_ready(&mvcc, 63);
        let (captured_tx, captured_rx) = mpsc::channel();
        let barrier = {
            let mvcc = Arc::clone(&mvcc);
            std::thread::spawn(move || {
                captured_tx
                    .send(mvcc.stop_commit_admission_and_capture())
                    .unwrap();
            })
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while mvcc.commit_admission_is_open() {
            assert!(std::time::Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert!(captured_rx.try_recv().is_err());
        assert_eq!(mvcc.latest_commit_ts(), 0);
        mvcc.publish_commit_ts(1).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 64);
        assert_eq!(
            captured_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap()
                .unwrap(),
            Some(64)
        );
        for follower in followers {
            follower.join().unwrap();
        }
        barrier.join().unwrap();
        assert_eq!(mvcc.in_flight.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn retired_timestamp_unblocks_the_next_publication() {
        let mvcc = LsmMvccInner::new(0);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 2);
        mvcc.retire_commit_ts(1);
        mvcc.publish_commit_ts(2).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 2);
    }

    #[test]
    fn recovery_timestamp_update_waits_for_live_reservations() {
        let mvcc = LsmMvccInner::new(0);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
        assert!(!mvcc.update_commit_ts(100));
        assert_eq!(mvcc.latest_commit_ts(), 0);
        mvcc.retire_commit_ts(1);
        assert!(mvcc.update_commit_ts(100));
        assert_eq!(mvcc.latest_commit_ts(), 100);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 101);
    }

    #[test]
    fn unknown_wal_durability_poisons_commit_sequencer() {
        let mvcc = LsmMvccInner::new(0);
        let commit_ts = mvcc.reserve_commit_ts().unwrap();
        mvcc.poison_commit_ts(commit_ts);
        assert!(mvcc.reserve_commit_ts().is_err());
        assert!(mvcc.publish_commit_ts(commit_ts).is_err());
        assert_eq!(mvcc.latest_commit_ts(), 0);
        assert!(!mvcc.update_commit_ts(100));
    }

    #[test]
    fn commit_timestamp_exhaustion_is_reported() {
        let mvcc = LsmMvccInner::new(u64::MAX);
        assert!(mvcc.reserve_commit_ts().is_err());
        assert_eq!(mvcc.latest_commit_ts(), u64::MAX);
    }

    // --- ReadGuard tests ---

    #[test]
    fn test_read_guard_registers_in_watermark() {
        let mvcc = Arc::new(LsmMvccInner::new(50));
        let memtable = crate::mem_table::MemTable::create(0, false);
        test_write(&mvcc, b"k", b"v", &memtable).unwrap(); // ts=51

        // Create guard at ts=51 while latest is still 51
        let guard = mvcc.new_read_guard();
        assert_eq!(guard.read_ts(), 51);
        // Watermark should be 51 (registered reader), not 51 (latest fallback)
        // Both happen to be 51 here, but the reader IS registered
        assert_eq!(mvcc.watermark.watermark(), Some(51));
    }

    #[test]
    fn test_read_guard_drop_unregisters() {
        let mvcc = Arc::new(LsmMvccInner::new(50));
        let memtable = crate::mem_table::MemTable::create(0, false);

        {
            let _guard = mvcc.new_read_guard(); // read_ts=50
            test_write(&mvcc, b"k", b"v1", &memtable).unwrap(); // ts=51
            test_write(&mvcc, b"k", b"v2", &memtable).unwrap(); // ts=52
            // Guard is still alive at ts=50, so watermark is 50
            assert_eq!(mvcc.watermark(), 50);
        }
        // After guard drops, no readers → watermark falls back to latest (52)
        assert_eq!(mvcc.watermark(), 52);
    }

    #[test]
    fn test_read_guard_multiple_readers() {
        let mvcc = Arc::new(LsmMvccInner::new(50));
        // Write to advance the timestamp
        let memtable = crate::mem_table::MemTable::create(0, false);
        test_write(&mvcc, b"k", b"v1", &memtable).unwrap(); // ts=51
        test_write(&mvcc, b"k", b"v2", &memtable).unwrap(); // ts=52

        let guard_old = ReadGuard::new_latest(Arc::clone(&mvcc)); // read_ts=52
        test_write(&mvcc, b"k", b"v3", &memtable).unwrap(); // ts=53
        let guard_new = ReadGuard::new_latest(Arc::clone(&mvcc)); // read_ts=53

        // Watermark should be the oldest reader (52)
        assert_eq!(mvcc.watermark(), 52);

        drop(guard_old);
        // Now the only reader is at 53
        assert_eq!(mvcc.watermark(), 53);

        drop(guard_new);
        // No readers → falls back to latest_commit_ts (53)
        assert_eq!(mvcc.watermark(), 53);
    }

    #[test]
    fn test_read_guard_duplicate_ts() {
        let mvcc = Arc::new(LsmMvccInner::new(10));
        let guard1 = ReadGuard::new_latest(Arc::clone(&mvcc));
        let guard2 = ReadGuard::new_latest(Arc::clone(&mvcc));

        // Both guards have the same read_ts=10, refcount=2
        assert_eq!(guard1.read_ts(), 10);
        assert_eq!(guard2.read_ts(), 10);
        assert_eq!(mvcc.watermark(), 10);

        drop(guard1);
        // Still one reader at ts=10
        assert_eq!(mvcc.watermark(), 10);

        drop(guard2);
        // No readers → falls back to latest_commit_ts
        assert_eq!(mvcc.watermark(), 10);
    }

    #[test]
    fn test_read_guard_watermark_pins_after_write() {
        let mvcc = Arc::new(LsmMvccInner::new(100));
        let guard = mvcc.new_read_guard(); // read_ts=100
        assert_eq!(guard.read_ts(), 100);

        // Advance the timestamp — watermark should stay pinned at 100
        let memtable = crate::mem_table::MemTable::create(0, false);
        test_write(&mvcc, b"k", b"v1", &memtable).unwrap(); // ts=101
        test_write(&mvcc, b"k", b"v2", &memtable).unwrap(); // ts=102
        assert_eq!(mvcc.watermark(), 100);

        // After dropping the guard, watermark advances to latest
        drop(guard);
        assert_eq!(mvcc.watermark(), 102);
    }

    #[test]
    fn test_can_publish_filter_deletion_requires_no_active_readers() {
        let mvcc = Arc::new(LsmMvccInner::new(7));
        assert!(mvcc.can_publish_filter_deletion());

        let guard = mvcc.new_read_guard();
        assert!(!mvcc.can_publish_filter_deletion());
        drop(guard);

        assert!(mvcc.can_publish_filter_deletion());
    }

    #[test]
    fn test_txn_put_get_local() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path(),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let txn = engine.new_txn().unwrap();
        txn.put(b"name", b"alice").unwrap();
        assert_eq!(
            txn.get(b"name").unwrap(),
            Some(Bytes::from_static(b"alice"))
        );
        // Not committed yet — engine shouldn't see it.
        assert_eq!(engine.get(b"name").unwrap(), None);
    }

    #[test]
    fn test_txn_delete_local() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path(),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let txn = engine.new_txn().unwrap();
        txn.put(b"k", b"v").unwrap();
        assert_eq!(txn.get(b"k").unwrap(), Some(Bytes::from_static(b"v")));
        txn.delete(b"k").unwrap();
        assert_eq!(txn.get(b"k").unwrap(), None);
    }

    #[test]
    fn test_txn_commit_visible() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path(),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let txn = engine.new_txn().unwrap();
        txn.put(b"k", b"v").unwrap();
        txn.commit().unwrap();
        // After commit, engine should see the value.
        assert_eq!(engine.get(b"k").unwrap(), Some(Bytes::from_static(b"v")));
    }

    #[test]
    fn test_txn_double_commit_fails() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path(),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        let txn = engine.new_txn().unwrap();
        txn.put(b"k", b"v").unwrap();
        txn.commit().unwrap();
        assert!(txn.commit().is_err());
    }

    #[test]
    fn test_txn_snapshot_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path(),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        // Write initial value.
        engine.put(b"k", b"v1").unwrap();
        // Start txn — should see v1 at its snapshot.
        let txn = engine.new_txn().unwrap();
        assert_eq!(txn.get(b"k").unwrap(), Some(Bytes::from_static(b"v1")));
        // Write a new value outside the txn.
        engine.put(b"k", b"v2").unwrap();
        // Txn should still see v1 (snapshot isolation).
        assert_eq!(txn.get(b"k").unwrap(), Some(Bytes::from_static(b"v1")));
    }

    #[test]
    fn test_txn_local_writes_shadow_engine() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(
            dir.path(),
            crate::lsm_storage::LsmStorageOptions::default_for_test(),
        )
        .unwrap();
        engine.put(b"k", b"engine_val").unwrap();
        let txn = engine.new_txn().unwrap();
        txn.put(b"k", b"txn_val").unwrap();
        // Local write should shadow engine value.
        assert_eq!(txn.get(b"k").unwrap(), Some(Bytes::from_static(b"txn_val")));
    }

    // --- OCC (Optimistic Concurrency Control) tests ---

    fn serializable_opts() -> crate::lsm_storage::LsmStorageOptions {
        crate::lsm_storage::LsmStorageOptions {
            serializable: true,
            ..crate::lsm_storage::LsmStorageOptions::default_for_test()
        }
    }

    #[test]
    fn test_occ_read_write_conflict() {
        // txn reads k, writes other; non-txn writes k after txn's read_ts -> conflict
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        engine.put(b"k", b"v0").unwrap();
        let txn = engine.new_txn().unwrap();
        // Read k — records k in read_set.
        assert_eq!(txn.get(b"k").unwrap(), Some(Bytes::from_static(b"v0")));
        // Write something else so write_set is non-empty (triggers OCC check).
        txn.put(b"other", b"v").unwrap();
        // Non-transactional write to k after txn's read_ts.
        engine.put(b"k", b"v1").unwrap();
        // Commit should fail: committed_txn {"k"} ∩ read_set {"k"} ≠ ∅.
        assert!(txn.commit().is_err());
    }

    #[test]
    fn test_occ_no_conflict_different_keys() {
        // txn reads k1, non-txn writes k2, txn commits -> ok
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        engine.put(b"k1", b"v0").unwrap();
        engine.put(b"k2", b"v0").unwrap();
        let txn = engine.new_txn().unwrap();
        assert_eq!(txn.get(b"k1").unwrap(), Some(Bytes::from_static(b"v0")));
        engine.put(b"k2", b"v1").unwrap();
        assert!(txn.commit().is_ok());
    }

    #[test]
    fn test_occ_no_conflict_before_read_ts() {
        // txn reads k, non-txn writes k before txn's read_ts, txn commits -> ok
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        engine.put(b"k", b"v0").unwrap();
        // write happens before txn starts
        engine.put(b"k", b"v1").unwrap();
        let txn = engine.new_txn().unwrap();
        assert_eq!(txn.get(b"k").unwrap(), Some(Bytes::from_static(b"v1")));
        // No writes after txn's read_ts — no conflict.
        assert!(txn.commit().is_ok());
    }

    #[test]
    fn test_occ_negative_read_recorded() {
        // get returns None, txn writes something else, non-txn inserts key -> conflict
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        let txn = engine.new_txn().unwrap();
        // Key doesn't exist — still recorded in read_set.
        assert_eq!(txn.get(b"new_key").unwrap(), None);
        // Write something else so write_set is non-empty (triggers OCC check).
        txn.put(b"other", b"v").unwrap();
        // Non-transactional insert after txn's read_ts.
        engine.put(b"new_key", b"val").unwrap();
        // Should conflict: committed_txn {"new_key"} ∩ read_set {"new_key", "other"} ≠ ∅.
        assert!(txn.commit().is_err());
    }

    #[test]
    fn test_occ_negative_read_tombstoned_key() {
        // Reading a tombstoned key (deleted) records a negative read.
        // If another writer inserts that key after read_ts, commit aborts.
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();

        // Write then delete — key is tombstoned.
        engine.put(b"dead_key", b"v1").unwrap();
        engine.delete(b"dead_key").unwrap();

        // Start txn — get returns None (tombstoned), still recorded in read_set.
        let txn = engine.new_txn().unwrap();
        assert_eq!(txn.get(b"dead_key").unwrap(), None);
        // Write something else so write_set is non-empty.
        txn.put(b"other", b"v").unwrap();

        // Non-transactional insert after txn's read_ts.
        engine.put(b"dead_key", b"resurrected").unwrap();

        // Should conflict: committed_txn {"dead_key"} ∩ read_set {"dead_key", "other"} ≠ ∅.
        assert!(txn.commit().is_err());
    }

    #[test]
    fn test_occ_scan_rejected_for_serializable() {
        // scan() is not supported for serializable transactions until
        // phantom/range predicate tracking is implemented.
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        engine.put(b"a", b"1").unwrap();
        let txn = engine.new_txn().unwrap();
        assert!(
            txn.scan(
                std::ops::Bound::Included(b"a".as_slice()),
                std::ops::Bound::Included(b"z".as_slice()),
            )
            .is_err()
        );
    }

    #[test]
    fn test_occ_mutation_after_commit() {
        // put/delete after commit -> error
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        let txn = engine.new_txn().unwrap();
        txn.put(b"k", b"v").unwrap();
        txn.commit().unwrap();
        assert!(txn.put(b"k2", b"v2").is_err());
        assert!(txn.delete(b"k").is_err());
        assert!(txn.get(b"k").is_err());
    }

    #[test]
    fn test_occ_read_only_commits() {
        // read-only txn skips conflict detection
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        engine.put(b"k", b"v").unwrap();
        let txn = engine.new_txn().unwrap();
        txn.get(b"k").unwrap();
        // No writes in txn — commit should succeed even with concurrent writes.
        engine.put(b"k", b"v2").unwrap();
        assert!(txn.commit().is_ok());
    }

    #[test]
    fn test_occ_two_txns_write_same_key() {
        // txn1 and txn2 both read k, both write k; txn1 commits first, txn2 conflicts.
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        engine.put(b"k", b"v0").unwrap();
        let txn1 = engine.new_txn().unwrap();
        let txn2 = engine.new_txn().unwrap();
        txn1.get(b"k").unwrap();
        txn2.get(b"k").unwrap();
        txn1.put(b"k", b"v1").unwrap();
        txn2.put(b"k", b"v2").unwrap();
        assert!(txn1.commit().is_ok());
        // txn2's read_set {"k"} intersects txn1's committed write_set {"k"}.
        assert!(txn2.commit().is_err());
    }

    #[test]
    fn test_occ_read_then_conflicting_txn_write() {
        // txn1 reads k; txn2 writes k and commits; txn1 writes k and tries to commit.
        // Conflict: txn2's write_set {"k"} intersects txn1's read_set {"k"}.
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::lsm_storage::KvEngine::open(dir.path(), serializable_opts()).unwrap();
        engine.put(b"k", b"v0").unwrap();
        let txn1 = engine.new_txn().unwrap();
        let txn2 = engine.new_txn().unwrap();
        txn1.get(b"k").unwrap();
        txn2.put(b"k", b"v2").unwrap();
        assert!(txn2.commit().is_ok());
        txn1.put(b"k", b"v1").unwrap();
        assert!(txn1.commit().is_err());
    }
}

#[cfg(test)]
mod native_async_tests {
    use super::*;
    use std::{
        future::{Future, poll_fn},
        task::Poll,
    };

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_publication_waits_for_the_contiguous_prefix() {
        for retire in [false, true] {
            let mvcc = LsmMvccInner::new(0);
            assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
            assert_eq!(mvcc.reserve_commit_ts().unwrap(), 2);
            let publish = mvcc.publish_commit_ts_async(2);
            tokio::pin!(publish);
            poll_fn(|cx| {
                assert!(publish.as_mut().poll(cx).is_pending());

                Poll::Ready(())
            })
            .await;
            assert_eq!(mvcc.latest_commit_ts(), 0);
            if retire {
                mvcc.retire_commit_ts(1);
            } else {
                mvcc.publish_commit_ts(1).unwrap();
            }
            publish.await.unwrap();
            assert_eq!(mvcc.latest_commit_ts(), 2);
            assert_eq!(mvcc.in_flight.load(Ordering::Acquire), 0);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_publication_poison_wakes_later_waiters_and_preserves_predecessors() {
        let mvcc = LsmMvccInner::new(0);
        mvcc.reserve_commit_ts().unwrap();
        mvcc.reserve_commit_ts().unwrap();
        let publish = mvcc.publish_commit_ts_async(2);
        tokio::pin!(publish);
        poll_fn(|cx| {
            assert!(publish.as_mut().poll(cx).is_pending());

            Poll::Ready(())
        })
        .await;
        mvcc.poison_commit_ts(2);
        mvcc.publish_commit_ts(1).unwrap();
        assert!(publish.await.is_err());
        assert_eq!(mvcc.latest_commit_ts(), 1);
        assert_eq!(mvcc.in_flight.load(Ordering::Acquire), 1);
    }
}

#[cfg(test)]
mod async_cancellation_tests {
    use super::*;
    use std::{
        future::{Future, poll_fn},
        task::Poll,
    };

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_cancel_after_predecessor_publishes_preserves_visible_commit() {
        let mvcc = LsmMvccInner::new(0);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 1);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 2);
        let mut later = Box::pin(mvcc.publish_commit_ts_async(2));
        poll_fn(|cx| {
            assert!(later.as_mut().poll(cx).is_pending());

            Poll::Ready(())
        })
        .await;
        mvcc.publish_commit_ts(1).unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 2);
        drop(later);
        mvcc.cancel_admitted_commit(2);
        mvcc.ensure_publication_healthy().unwrap();
        assert_eq!(mvcc.in_flight.load(Ordering::Acquire), 0);
        assert_eq!(mvcc.reserve_commit_ts().unwrap(), 3);
        mvcc.publish_commit_ts_async(3).await.unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 3);
    }
}

#[cfg(test)]
mod flat_combiner_protocol_tests {
    use super::{CombinerBatch, FlatCombinerQueue, FlatCombinerSpec, WaiterHandler};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    struct TestCombinerSpec;

    impl FlatCombinerSpec for TestCombinerSpec {
        type Req<'mvcc, 'mem, 'g, 'w>
            = usize
        where
            'w: 'g;
        type Resp<'mvcc, 'mem> = Result<usize, &'static str>;

        fn panic_resp<'mvcc, 'mem>() -> Self::Resp<'mvcc, 'mem> {
            Err("combiner panicked")
        }
    }

    struct TestWaiterHandler<'a> {
        seq: &'a AtomicUsize,
        idx: usize,
        capacity_limit: Option<usize>,
        panic_on_waiter_idx: Option<usize>,
    }

    impl<'mvcc> WaiterHandler<'mvcc, TestCombinerSpec> for TestWaiterHandler<'_> {
        fn should_stop<'mem, 'g, 'w>(&self, _req: &usize) -> bool
        where
            'w: 'g,
        {
            self.capacity_limit.is_some_and(|limit| self.idx >= limit)
        }

        fn process<'mem, 'g, 'w>(self, val: usize) -> Result<usize, &'static str>
        where
            'mem: 'mem,
            'w: 'g,
        {
            if self.panic_on_waiter_idx == Some(self.idx) {
                panic!("injected protocol panic on waiter {}", self.idx);
            }
            Ok(val * 10 + self.seq.fetch_add(1, Ordering::Relaxed))
        }
    }

    struct TestCombiner {
        queue: FlatCombinerQueue<TestCombinerSpec>,
        seq: AtomicUsize,
    }

    impl TestCombiner {
        fn new() -> Self {
            Self {
                queue: FlatCombinerQueue::default(),
                seq: AtomicUsize::new(0),
            }
        }

        fn submit(
            &self,
            input: usize,
            max_batch: usize,
            capacity_limit: Option<usize>,
            panic_on_waiter_idx: Option<usize>,
        ) -> Result<usize, &'static str> {
            // SAFETY: `TestCombiner` uses `'static` `usize` / `&'static str`.
            unsafe {
                self.queue.submit(
                    input,
                    #[cfg(feature = "bench")]
                    |_| {},
                    #[cfg(feature = "bench")]
                    |_| {},
                    |own_input, batch| {
                        self.run_combiner(
                            own_input,
                            batch,
                            max_batch,
                            capacity_limit,
                            panic_on_waiter_idx,
                        )
                    },
                )
            }
        }

        fn run_combiner<'a, 'mvcc>(
            &self,
            own_input: usize,
            mut batch: CombinerBatch<'a, 'mvcc, TestCombinerSpec>,
            max_batch: usize,
            capacity_limit: Option<usize>,
            panic_on_waiter_idx: Option<usize>,
        ) -> Result<usize, &'static str> {
            let own_res = Ok(own_input * 10 + self.seq.fetch_add(1, Ordering::Relaxed));
            let popped = batch.pop_waiters(max_batch.saturating_sub(1));
            for idx in 0..popped {
                if !batch.try_process_waiter(
                    idx,
                    TestWaiterHandler {
                        seq: &self.seq,
                        idx,
                        capacity_limit,
                        panic_on_waiter_idx,
                    },
                ) {
                    break;
                }
            }
            batch.finish();
            own_res
        }
    }

    #[test]
    fn flat_combiner_protocol_batches_and_unparks_all_waiters() {
        let combiner = Arc::new(TestCombiner::new());
        let threads = 6usize;
        let per_thread = 10usize;
        let results = thread::scope(|s| {
            let handles: Vec<_> = (0..threads)
                .map(|t| {
                    let combiner = Arc::clone(&combiner);
                    s.spawn(move || {
                        (0..per_thread)
                            .map(|i| combiner.submit(t * 100 + i, 8, None, None).unwrap())
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            handles
                .into_iter()
                .flat_map(|h| h.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(results.len(), threads * per_thread);
        assert!(!combiner.queue.is_combiner_running());
    }

    #[test]
    fn flat_combiner_protocol_panic_wakes_done_and_pending_waiters() {
        let combiner = Arc::new(TestCombiner::new());
        combiner.queue.set_combiner_running_for_test(true);
        thread::scope(|s| {
            let w0 = s.spawn(|| combiner.submit(1, 8, None, None));
            while combiner.queue.waiter_len() < 1 {
                thread::yield_now();
            }
            let w1 = s.spawn(|| combiner.submit(2, 8, None, None));
            while combiner.queue.waiter_len() < 2 {
                thread::yield_now();
            }
            let w2 = s.spawn(|| combiner.submit(3, 8, None, None));
            while combiner.queue.waiter_len() < 3 {
                thread::yield_now();
            }
            let c = s.spawn(|| {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    // SAFETY: `TestCombiner` uses `'static` `usize` / `&'static str`.
                    let batch = unsafe { combiner.queue.begin_batch() };
                    combiner.run_combiner(0, batch, 8, None, Some(1))
                }))
            });
            assert!(c.join().unwrap().is_err());
            assert!(w0.join().unwrap().is_ok());
            assert_eq!(w1.join().unwrap(), Err("combiner panicked"));
            assert_eq!(w2.join().unwrap(), Err("combiner panicked"));
        });
        assert!(!combiner.queue.is_combiner_running());
    }

    #[test]
    fn flat_combiner_protocol_backpressure_requeues_fifo_and_hands_off() {
        let combiner = Arc::new(TestCombiner::new());
        combiner.queue.set_combiner_running_for_test(true);
        thread::scope(|s| {
            let w0 = s.spawn(|| combiner.submit(1, 8, None, None));
            while combiner.queue.waiter_len() < 1 {
                thread::yield_now();
            }
            let w1 = s.spawn(|| combiner.submit(2, 8, None, None));
            while combiner.queue.waiter_len() < 2 {
                thread::yield_now();
            }
            let w2 = s.spawn(|| combiner.submit(3, 8, None, None));
            while combiner.queue.waiter_len() < 3 {
                thread::yield_now();
            }
            // Capacity limit = 1 extra waiter: w0 completes in first batch; w1 & w2 are
            // requeued at the front in FIFO order and w1 becomes the next combiner.
            // SAFETY: `TestCombiner` uses `'static` `usize` / `&'static str`.
            let batch = unsafe { combiner.queue.begin_batch() };
            let c_res = combiner.run_combiner(0, batch, 8, Some(1), None).unwrap();
            let r0 = w0.join().unwrap().unwrap();
            let r1 = w1.join().unwrap().unwrap();
            let r2 = w2.join().unwrap().unwrap();
            assert_eq!(c_res % 10, 0);
            assert_eq!(r0 % 10, 1);
            assert_eq!(r1 % 10, 2);
            assert_eq!(r2 % 10, 3);
        });
        assert!(!combiner.queue.is_combiner_running());
    }

    #[test]
    fn flat_combiner_protocol_handoff_panic_before_work_releases_token() {
        let combiner = Arc::new(TestCombiner::new());
        combiner.queue.set_combiner_running_for_test(true);
        thread::scope(|s| {
            let w0 = s.spawn(|| {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    // SAFETY: `TestCombiner` uses `'static` `usize` / `&'static str`.
                    unsafe {
                        combiner.queue.submit(
                            1,
                            #[cfg(feature = "bench")]
                            |_| {},
                            #[cfg(feature = "bench")]
                            |_| {},
                            |_own, _batch| -> Result<usize, &'static str> {
                                panic!("panic immediately on BECOME_COMBINER before run_combiner");
                            },
                        )
                    }
                }))
            });
            while combiner.queue.waiter_len() < 1 {
                thread::yield_now();
            }
            // Initial combiner finishes empty batch, handing `BECOME_COMBINER` to w0.
            // SAFETY: `TestCombiner` uses `'static` `usize` / `&'static str`.
            let batch = unsafe { combiner.queue.begin_batch() };
            batch.finish();
            assert!(w0.join().unwrap().is_err());
        });
        assert!(!combiner.queue.is_combiner_running());
    }

    struct BorrowedTestSpec;

    impl FlatCombinerSpec for BorrowedTestSpec {
        type Req<'mvcc, 'mem, 'g, 'w>
            = (&'mem str, &'g mut usize)
        where
            'w: 'g;
        type Resp<'mvcc, 'mem> = Result<&'mem str, &'static str>;

        fn panic_resp<'mvcc, 'mem>() -> Self::Resp<'mvcc, 'mem> {
            Err("combiner panicked")
        }
    }

    struct BorrowedWaiterHandler<'a>(&'a AtomicUsize);

    impl<'mvcc> WaiterHandler<'mvcc, BorrowedTestSpec> for BorrowedWaiterHandler<'_> {
        fn should_stop<'mem, 'g, 'w>(&self, _req: &(&'mem str, &'g mut usize)) -> bool
        where
            'w: 'g,
        {
            false
        }

        fn process<'mem, 'g, 'w>(
            self,
            (w_msg, w_counter): (&'mem str, &'g mut usize),
        ) -> Result<&'mem str, &'static str>
        where
            'mem: 'mem,
            'w: 'g,
        {
            *w_counter = self.0.fetch_add(1, Ordering::Relaxed);
            Ok(w_msg)
        }
    }

    #[test]
    fn flat_combiner_protocol_borrowed_non_static_requests_and_responses() {
        let queue = Arc::new(FlatCombinerQueue::<BorrowedTestSpec>::default());
        let seq = Arc::new(AtomicUsize::new(1));

        // Phase 1: deterministically form a 4-request batch (`batch_size == 4`) with
        // non-'static stack-local `&str` and `&mut usize` borrows.
        queue.set_combiner_running_for_test(true);
        thread::scope(|s| {
            let mut handles = Vec::new();
            for i in 0..3usize {
                let queue_clone = Arc::clone(&queue);
                let seq = Arc::clone(&seq);
                handles.push(s.spawn(move || {
                    let local_msg = format!("det-waiter-{i}");
                    let mut local_counter = 0usize;
                    // SAFETY: `BorrowedTestSpec::Resp` borrows only from the waiter's own
                    // `'mem` (`&'mem str`), not from `'mvcc`.
                    let ret = unsafe {
                        queue_clone.submit(
                            (local_msg.as_str(), &mut local_counter),
                            #[cfg(feature = "bench")]
                            |_| {},
                            #[cfg(feature = "bench")]
                            |_| {},
                            |(msg, counter), mut batch| {
                                *counter = seq.fetch_add(1, Ordering::Relaxed);
                                let popped = batch.pop_waiters(7);
                                for idx in 0..popped {
                                    assert!(
                                        batch.try_process_waiter(idx, BorrowedWaiterHandler(&seq),)
                                    );
                                }
                                batch.finish();
                                Ok(msg)
                            },
                        )
                    }
                    .unwrap();
                    assert_eq!(ret, local_msg.as_str());
                    assert!(local_counter > 0);
                }));
                while queue.waiter_len() <= i {
                    thread::yield_now();
                }
            }

            // SAFETY: `BorrowedTestSpec::Resp` borrows only from each waiter's `'mem`.
            let mut batch = unsafe { queue.begin_batch() };
            let popped = batch.pop_waiters(7);
            assert_eq!(popped, 3);
            for idx in 0..popped {
                assert!(batch.try_process_waiter(idx, BorrowedWaiterHandler(&seq)));
            }
            let processed = batch.finish();
            assert_eq!(processed, 3);
            for handle in handles {
                handle.join().unwrap();
            }
        });
        assert!(!queue.is_combiner_running());

        // Phase 2: concurrent 4-thread x 10-iteration borrowed-lifetime stress.
        let barrier = Arc::new(std::sync::Barrier::new(4));
        thread::scope(|s| {
            for t in 0..4usize {
                let queue = Arc::clone(&queue);
                let seq = Arc::clone(&seq);
                let barrier = Arc::clone(&barrier);
                s.spawn(move || {
                    barrier.wait();
                    for i in 0..10usize {
                        let local_msg = format!("thread-{t}-iter-{i}");
                        let mut local_counter = 0usize;
                        // SAFETY: `BorrowedTestSpec::Resp` borrows only from the waiter's
                        // own `'mem` (`&'mem str`), not from `'mvcc`.
                        let ret =
                            unsafe {
                                queue.submit(
                                    (local_msg.as_str(), &mut local_counter),
                                    #[cfg(feature = "bench")]
                                    |_| {},
                                    #[cfg(feature = "bench")]
                                    |_| {},
                                    |(msg, counter), mut batch| {
                                        *counter = seq.fetch_add(1, Ordering::Relaxed);
                                        let popped = batch.pop_waiters(7);
                                        for idx in 0..popped {
                                            assert!(batch.try_process_waiter(
                                                idx,
                                                BorrowedWaiterHandler(&seq),
                                            ));
                                        }
                                        batch.finish();
                                        Ok(msg)
                                    },
                                )
                            }
                            .unwrap();
                        assert_eq!(ret, local_msg.as_str());
                        assert!(local_counter > 0);
                    }
                });
            }
        });
        assert!(!queue.is_combiner_running());
    }
}

#[cfg(test)]
mod rfc039_m3a_tests {
    use crate::PitrWriterFormat;
    use crate::lsm_storage::{KvEngine, LsmStorageOptions};
    use crate::mvcc::{
        DEFAULT_V8_NATIVE_PREP_PERMITS, LsmMvccInner, V8NativePrepPermitsTestGuard,
        resolve_v8_native_prep_permits,
    };
    use crate::tests::harness::is_io_uring_unavailable_error;
    use crate::wal::WalIoMode;
    use crate::wal::v8::leader::{
        WalV8WorkerCoalesceMode, WalV8WorkerCoordinatorRetryMode, WalV8WorkerDurabilityStateMode,
        with_v8_max_inflight_tickets_for_test, with_v8_native_async_for_test,
    };
    use std::sync::Arc;

    fn open_v8_native_async_engine(
        dir: &std::path::Path,
        enable_pitr: bool,
    ) -> Option<Arc<KvEngine>> {
        let mut options = LsmStorageOptions::default_for_test();
        options.enable_wal = true;
        options.pitr_writer_format = PitrWriterFormat::V8;
        let engine = with_v8_native_async_for_test(|| {
            let engine = match KvEngine::open_with_wal_io_mode(dir, options, WalIoMode::Parallel) {
                Ok(engine) => engine,
                Err(error)
                    if std::env::var_os("TOYKV_REQUIRE_IO_URING").is_none()
                        && is_io_uring_unavailable_error(&error) =>
                {
                    return Ok(None);
                }
                Err(error) => return Err(error),
            };
            if enable_pitr {
                engine.enable_pitr(crate::pitr::api::PitrOptions {
                    repository: dir.join("pitr-repo"),
                    config: crate::pitr::api::PersistedPitrConfig {
                        archive_interval: std::time::Duration::from_secs(60),
                        max_segment_bytes: 16 * 1024 * 1024,
                        max_unarchived_bytes: 64 * 1024 * 1024,
                        max_source_spool_bytes: 128 * 1024 * 1024,
                    },
                    runtime: crate::pitr::api::PitrRuntimeOptions::default(),
                })?;
            }
            Ok(Some(engine))
        })
        .unwrap()?;

        let expected_native_async = Some((
            true,
            false,
            WalV8WorkerDurabilityStateMode::WorkerLocal,
            WalV8WorkerCoalesceMode::Short,
            WalV8WorkerCoordinatorRetryMode::EventDriven,
            5_u64,
        ));
        assert_eq!(
            engine
                .inner
                .state
                .load()
                .memtable
                .v8_durability_config_for_test(),
            expected_native_async
        );
        Some(engine)
    }

    #[test]
    fn rfc039_m3a_batch_admission_concurrent_point_puts_preserve_order_and_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_native_async_engine(dir.path(), true) else {
            return;
        };
        let mvcc = engine.inner.mvcc.as_ref().expect("mvcc enabled");
        mvcc.set_v8_batch_admission_max_for_test(8);

        let threads = 8usize;
        let per_thread = 100usize;
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(threads));
        std::thread::scope(|s| {
            for t in 0..threads {
                let engine = std::sync::Arc::clone(&engine);
                let barrier = std::sync::Arc::clone(&barrier);
                s.spawn(move || {
                    barrier.wait();
                    for i in 0..per_thread {
                        let key = format!("m3a-k-{t:02}-{i:04}");
                        let val = format!("m3a-v-{t:02}-{i:04}-payload");
                        engine.put(key.as_bytes(), val.as_bytes()).unwrap();
                    }
                });
            }
        });

        for t in 0..threads {
            for i in 0..per_thread {
                let key = format!("m3a-k-{t:02}-{i:04}");
                let expected = format!("m3a-v-{t:02}-{i:04}-payload");
                let got = engine.get(key.as_bytes()).unwrap().unwrap();
                assert_eq!(got.as_ref(), expected.as_bytes());
            }
        }

        #[cfg(feature = "bench")]
        {
            let snap = engine.write_profile();
            assert!(snap.wal_v8_batch_admission_batches > 0);
            assert_eq!(
                snap.wal_v8_batch_admission_requests,
                (threads * per_thread) as u64
            );
        }

        engine.close().unwrap();
        let Some(reopened) = open_v8_native_async_engine(dir.path(), false) else {
            return;
        };
        for t in 0..threads {
            for i in 0..per_thread {
                let key = format!("m3a-k-{t:02}-{i:04}");
                let expected = format!("m3a-v-{t:02}-{i:04}-payload");
                let got = reopened.get(key.as_bytes()).unwrap().unwrap();
                assert_eq!(got.as_ref(), expected.as_bytes());
            }
        }
    }

    #[test]
    fn rfc039_m3a_batch_admission_isolates_per_request_errors_without_hanging_waiters() {
        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_native_async_engine(dir.path(), true) else {
            return;
        };
        let mvcc = engine.inner.mvcc.as_ref().expect("mvcc enabled");
        mvcc.set_v8_batch_admission_max_for_test(4);

        // Close commit admission to force `reserve_commit_ts()` errors inside the combiner.
        mvcc.stop_commit_admission(false).unwrap();
        let threads = 4usize;
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(threads));
        std::thread::scope(|s| {
            for t in 0..threads {
                let engine = std::sync::Arc::clone(&engine);
                let barrier = std::sync::Arc::clone(&barrier);
                s.spawn(move || {
                    barrier.wait();
                    let key = format!("err-k-{t}");
                    let res = engine.put(key.as_bytes(), b"val");
                    assert!(res.is_err());
                });
            }
        });

        // Queue must be clean (`combiner_running == false`) and subsequent reopened admission
        // works.
        assert!(!mvcc.batch_admission_queue.is_combiner_running());
        mvcc.resume_commit_admission();
        engine.put(b"after-err-k", b"after-err-v").unwrap();
        assert_eq!(
            engine.get(b"after-err-k").unwrap().unwrap().as_ref(),
            b"after-err-v"
        );
    }

    #[test]
    fn rfc039_m3a_batch_admission_default_max_1_preserves_single_op_path() {
        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_native_async_engine(dir.path(), true) else {
            return;
        };
        let mvcc = engine.inner.mvcc.as_ref().expect("mvcc enabled");
        mvcc.set_v8_batch_admission_max_for_test(1);

        for i in 0..16 {
            let key = format!("single-{i}");
            engine.put(key.as_bytes(), b"v").unwrap();
        }
        #[cfg(feature = "bench")]
        assert_eq!(engine.write_profile().wal_v8_batch_admission_batches, 0);
    }

    #[test]
    fn rfc039_m3a_batch_admission_combiner_panic_wakes_done_and_pending_waiters_and_poisons_cleanly()
     {
        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_native_async_engine(dir.path(), true) else {
            return;
        };
        let mvcc = engine.inner.mvcc.as_ref().expect("mvcc enabled");
        mvcc.set_v8_batch_admission_max_for_test(8);

        let write_guard = mvcc.write_lock.lock();
        std::thread::scope(|s| {
            let combiner_handle = {
                let engine = Arc::clone(&engine);
                s.spawn(move || {
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        let _ = engine.put(b"panic-c", b"v-c");
                    }))
                })
            };
            while !mvcc.batch_admission_queue.is_combiner_running() {
                std::thread::yield_now();
            }

            let mut waiter_handles = Vec::new();
            for i in 0..3 {
                let engine = Arc::clone(&engine);
                waiter_handles.push(s.spawn(move || {
                    let key = format!("panic-w-{i}");
                    engine.put(key.as_bytes(), b"v-w")
                }));
                while mvcc.batch_admission_queue.waiter_len() <= i {
                    std::thread::yield_now();
                }
            }

            *mvcc.batch_admission_waiter_hook_for_test.lock() = Some(Arc::new(|idx| {
                if idx == 1 {
                    panic!("injected mid-batch combiner panic on waiter 1");
                }
            }));
            drop(write_guard);

            assert!(combiner_handle.join().unwrap().is_err());
            let mut results = Vec::new();
            for handle in waiter_handles {
                results.push(handle.join().unwrap());
            }
            // Waiter 0 was already marked DONE before waiter 1 panicked; waiters 1 & 2
            // must be woken with the combiner-exited error rather than hanging parked.
            assert!(results[1].is_err());
            assert!(results[2].is_err());
        });

        *mvcc.batch_admission_waiter_hook_for_test.lock() = None;
        assert!(!mvcc.batch_admission_queue.is_combiner_running());
        assert!(mvcc.ensure_publication_healthy().is_err());
        assert!(engine.put(b"after-panic", b"v").is_err());
    }

    #[test]
    fn rfc039_m3a_batch_admission_ticket_backpressure_does_not_deadlock() {
        for (ticket_limit, threads, per_thread) in [(2usize, 8usize, 40usize), (1, 4, 20)] {
            let dir = tempfile::tempdir().unwrap();
            let Some(engine) = with_v8_max_inflight_tickets_for_test(ticket_limit, || {
                open_v8_native_async_engine(dir.path(), true)
            }) else {
                return;
            };
            let mvcc = engine.inner.mvcc.as_ref().expect("mvcc enabled");
            mvcc.set_v8_batch_admission_max_for_test(8);

            let barrier = Arc::new(std::sync::Barrier::new(threads));
            std::thread::scope(|s| {
                for t in 0..threads {
                    let engine = Arc::clone(&engine);
                    let barrier = Arc::clone(&barrier);
                    s.spawn(move || {
                        barrier.wait();
                        for i in 0..per_thread {
                            let key = format!("bp-{ticket_limit}-{t:02}-{i:04}");
                            let val = format!("bp-v-{t:02}-{i:04}");
                            engine.put(key.as_bytes(), val.as_bytes()).unwrap();
                        }
                    });
                }
            });

            for t in 0..threads {
                for i in 0..per_thread {
                    let key = format!("bp-{ticket_limit}-{t:02}-{i:04}");
                    let expected = format!("bp-v-{t:02}-{i:04}");
                    assert_eq!(
                        engine.get(key.as_bytes()).unwrap().unwrap().as_ref(),
                        expected.as_bytes()
                    );
                }
            }
            #[cfg(feature = "bench")]
            {
                let snap = engine.write_profile();
                assert_eq!(
                    snap.wal_v8_batch_admission_requests,
                    (threads * per_thread) as u64
                );
            }

            engine.close().unwrap();
            let Some(reopened) = open_v8_native_async_engine(dir.path(), false) else {
                return;
            };
            for t in 0..threads {
                for i in 0..per_thread {
                    let key = format!("bp-{ticket_limit}-{t:02}-{i:04}");
                    let expected = format!("bp-v-{t:02}-{i:04}");
                    assert_eq!(
                        reopened.get(key.as_bytes()).unwrap().unwrap().as_ref(),
                        expected.as_bytes()
                    );
                }
            }
        }
    }

    #[test]
    fn rfc039_m3a_batch_admission_deterministic_batch_monotonic_ts_ticket_and_recovery_order() {
        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_native_async_engine(dir.path(), true) else {
            return;
        };
        let mvcc = engine.inner.mvcc.as_ref().expect("mvcc enabled");
        mvcc.set_v8_batch_admission_max_for_test(8);

        let observed = Arc::new(parking_lot::Mutex::new(Vec::<(u64, u64)>::new()));
        {
            let observed = Arc::clone(&observed);
            *mvcc.batch_admission_result_observer_for_test.lock() =
                Some(Arc::new(move |commit_ts, ticket| {
                    if let Some(ticket) = ticket {
                        observed.lock().push((commit_ts, ticket));
                    }
                }));
        }

        let write_guard = mvcc.write_lock.lock();
        std::thread::scope(|s| {
            let combiner_handle = {
                let engine = Arc::clone(&engine);
                s.spawn(move || engine.put(b"same-key", b"val-0"))
            };
            while !mvcc.batch_admission_queue.is_combiner_running() {
                std::thread::yield_now();
            }

            let mut waiter_handles = Vec::new();
            for i in 1..=3 {
                let engine = Arc::clone(&engine);
                waiter_handles.push(s.spawn(move || {
                    let val = format!("val-{i}");
                    engine.put(b"same-key", val.as_bytes())
                }));
                while mvcc.batch_admission_queue.waiter_len() < i {
                    std::thread::yield_now();
                }
            }

            drop(write_guard);
            combiner_handle.join().unwrap().unwrap();
            for handle in waiter_handles {
                handle.join().unwrap().unwrap();
            }
        });

        *mvcc.batch_admission_result_observer_for_test.lock() = None;
        let pairs = observed.lock().clone();
        assert_eq!(pairs.len(), 4);
        for w in pairs.windows(2) {
            assert!(w[0].0 < w[1].0, "commit_ts must be strictly increasing");
            assert!(w[0].1 < w[1].1, "ticket must be strictly increasing");
        }
        #[cfg(feature = "bench")]
        {
            let snap = engine.write_profile();
            assert_eq!(snap.wal_v8_batch_admission_batches, 1);
            assert_eq!(snap.wal_v8_batch_admission_requests, 4);
            assert_eq!(snap.wal_v8_batch_admission_size_3_4, 1);
        }

        // Waiter 3 was admitted last (highest commit_ts) so its value must win both live and
        // after WAL recovery.
        assert_eq!(engine.get(b"same-key").unwrap().unwrap().as_ref(), b"val-3");
        engine.close().unwrap();
        let Some(reopened) = open_v8_native_async_engine(dir.path(), false) else {
            return;
        };
        assert_eq!(
            reopened.get(b"same-key").unwrap().unwrap().as_ref(),
            b"val-3"
        );
    }

    #[test]
    fn rfc039_m3a_batch_admission_concurrent_pitr_rotation_and_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_native_async_engine(dir.path(), true) else {
            return;
        };
        let mvcc = engine.inner.mvcc.as_ref().expect("mvcc enabled");
        mvcc.set_v8_batch_admission_max_for_test(8);

        let threads = 6usize;
        let per_thread = 80usize;
        let barrier = Arc::new(std::sync::Barrier::new(threads + 1));
        std::thread::scope(|s| {
            for t in 0..threads {
                let engine = Arc::clone(&engine);
                let barrier = Arc::clone(&barrier);
                s.spawn(move || {
                    barrier.wait();
                    for i in 0..per_thread {
                        let key = format!("rot-k-{t:02}-{i:04}");
                        let val = format!("rot-v-{t:02}-{i:04}-{}", "x".repeat(900));
                        loop {
                            match engine.put(key.as_bytes(), val.as_bytes()) {
                                Ok(()) => break,
                                Err(err)
                                    if err.to_string().contains(
                                        "commit admission is stopped at a PITR barrier",
                                    ) =>
                                {
                                    std::thread::yield_now();
                                }
                                Err(err) => panic!("unexpected put error during rotation: {err:?}"),
                            }
                        }
                    }
                });
            }
            let rotator = Arc::clone(&engine);
            let rot_barrier = Arc::clone(&barrier);
            s.spawn(move || {
                rot_barrier.wait();
                for _ in 0..5 {
                    std::thread::sleep(std::time::Duration::from_millis(2));
                    let _ = rotator.create_recovery_point().unwrap();
                }
            });
        });

        for t in 0..threads {
            for i in 0..per_thread {
                let key = format!("rot-k-{t:02}-{i:04}");
                let expected = format!("rot-v-{t:02}-{i:04}-{}", "x".repeat(900));
                assert_eq!(
                    engine.get(key.as_bytes()).unwrap().unwrap().as_ref(),
                    expected.as_bytes()
                );
            }
        }

        engine.close().unwrap();
        let Some(reopened) = open_v8_native_async_engine(dir.path(), false) else {
            return;
        };
        for t in 0..threads {
            for i in 0..per_thread {
                let key = format!("rot-k-{t:02}-{i:04}");
                let expected = format!("rot-v-{t:02}-{i:04}-{}", "x".repeat(900));
                assert_eq!(
                    reopened.get(key.as_bytes()).unwrap().unwrap().as_ref(),
                    expected.as_bytes()
                );
            }
        }
    }

    #[test]
    fn rfc039_m3a_batch_admission_isolates_single_request_error_within_same_batch() {
        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_native_async_engine(dir.path(), true) else {
            return;
        };
        let mvcc = engine.inner.mvcc.as_ref().expect("mvcc enabled");
        mvcc.set_v8_batch_admission_max_for_test(8);

        let write_guard = mvcc.write_lock.lock();
        std::thread::scope(|s| {
            let combiner_handle = {
                let engine = Arc::clone(&engine);
                s.spawn(move || engine.put(b"iso-c", b"v-c"))
            };
            while !mvcc.batch_admission_queue.is_combiner_running() {
                std::thread::yield_now();
            }

            let mut waiter_handles = Vec::new();
            for i in 0..3 {
                let engine = Arc::clone(&engine);
                waiter_handles.push(s.spawn(move || {
                    let key = format!("iso-w-{i}");
                    engine.put(key.as_bytes(), b"v-w")
                }));
                while mvcc.batch_admission_queue.waiter_len() <= i {
                    std::thread::yield_now();
                }
            }

            // Fail only waiter idx == 1 inside the same 4-request batch via `commit_gate`
            // (without calling `stop_commit_admission`, which drains `in_flight == 0`).
            {
                let mvcc_hook = Arc::clone(mvcc);
                *mvcc.batch_admission_waiter_hook_for_test.lock() = Some(Arc::new(move |idx| {
                    if idx == 1 {
                        mvcc_hook
                            .commit_gate
                            .store(true, std::sync::atomic::Ordering::SeqCst);
                    } else if idx == 2 {
                        mvcc_hook
                            .commit_gate
                            .store(false, std::sync::atomic::Ordering::SeqCst);
                    }
                }));
            }
            drop(write_guard);

            combiner_handle.join().unwrap().unwrap();
            let results: Vec<_> = waiter_handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .collect();
            assert!(results[0].is_ok());
            assert!(results[1].is_err());
            assert!(results[2].is_ok());
        });

        *mvcc.batch_admission_waiter_hook_for_test.lock() = None;
        mvcc.resume_commit_admission();
        assert!(!mvcc.batch_admission_queue.is_combiner_running());
        assert_eq!(engine.get(b"iso-c").unwrap().unwrap().as_ref(), b"v-c");
        assert_eq!(engine.get(b"iso-w-0").unwrap().unwrap().as_ref(), b"v-w");
        assert!(engine.get(b"iso-w-1").unwrap().is_none());
        assert_eq!(engine.get(b"iso-w-2").unwrap().unwrap().as_ref(), b"v-w");

        engine.close().unwrap();
        let Some(reopened) = open_v8_native_async_engine(dir.path(), false) else {
            return;
        };
        assert_eq!(reopened.get(b"iso-c").unwrap().unwrap().as_ref(), b"v-c");
        assert_eq!(reopened.get(b"iso-w-0").unwrap().unwrap().as_ref(), b"v-w");
        assert!(reopened.get(b"iso-w-1").unwrap().is_none());
        assert_eq!(reopened.get(b"iso-w-2").unwrap().unwrap().as_ref(), b"v-w");
    }

    #[test]
    fn v8_native_async_128_inflight_tickets_write_and_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = with_v8_max_inflight_tickets_for_test(128, || {
            open_v8_native_async_engine(dir.path(), true)
        }) else {
            return;
        };

        assert_eq!(engine.v8_max_inflight_tickets(), Some(128));

        const THREADS: usize = 64;
        const PER_THREAD: usize = 8;
        let barrier = Arc::new(std::sync::Barrier::new(THREADS));
        std::thread::scope(|s| {
            for t in 0..THREADS {
                let engine = Arc::clone(&engine);
                let barrier = Arc::clone(&barrier);
                s.spawn(move || {
                    barrier.wait();
                    for i in 0..PER_THREAD {
                        let key = format!("m3d-{t:02}-{i:04}");
                        let val = vec![b'a' + ((t % 26) as u8); 1024];
                        engine.put(key.as_bytes(), &val).unwrap();
                    }
                });
            }
        });

        #[cfg(feature = "bench")]
        {
            let diag = engine
                .benchmark_wal_io_diagnostics()
                .expect("v8 diagnostics available");
            assert_eq!(diag.max_inflight_tickets, 128);
            assert!(diag.max_inflight_tickets_observed > 0);
        }

        engine.close().unwrap();
        let Some(reopened) = with_v8_max_inflight_tickets_for_test(128, || {
            open_v8_native_async_engine(dir.path(), false)
        }) else {
            return;
        };
        assert_eq!(reopened.v8_max_inflight_tickets(), Some(128));
        for t in 0..THREADS {
            let expected = vec![b'a' + ((t % 26) as u8); 1024];
            for i in 0..PER_THREAD {
                let key = format!("m3d-{t:02}-{i:04}");
                assert_eq!(
                    reopened.get(key.as_bytes()).unwrap().unwrap().as_ref(),
                    expected.as_slice()
                );
            }
        }
    }

    #[test]
    fn parse_v8_native_prep_permits_accepts_default_and_valid_range_and_rejects_invalid() {
        assert_eq!(
            resolve_v8_native_prep_permits(
                None,
                #[cfg(feature = "bench")]
                None,
            )
            .unwrap(),
            DEFAULT_V8_NATIVE_PREP_PERMITS
        );
        assert_eq!(
            resolve_v8_native_prep_permits(
                Some(std::ffi::OsStr::new("")),
                #[cfg(feature = "bench")]
                None,
            )
            .unwrap(),
            DEFAULT_V8_NATIVE_PREP_PERMITS
        );
        assert_eq!(
            resolve_v8_native_prep_permits(
                Some(std::ffi::OsStr::new("  ")),
                #[cfg(feature = "bench")]
                None,
            )
            .unwrap(),
            DEFAULT_V8_NATIVE_PREP_PERMITS
        );
        for (raw, expected) in [("1", 1), ("4", 4), (" 16 ", 16), ("64", 64)] {
            assert_eq!(
                resolve_v8_native_prep_permits(
                    Some(std::ffi::OsStr::new(raw)),
                    #[cfg(feature = "bench")]
                    None,
                )
                .unwrap(),
                expected
            );
        }
        for invalid in ["0", "65", "-1", "abc"] {
            assert!(
                resolve_v8_native_prep_permits(
                    Some(std::ffi::OsStr::new(invalid)),
                    #[cfg(feature = "bench")]
                    None,
                )
                .is_err(),
                "expected {invalid:?} to fail validation"
            );
        }
        #[cfg(feature = "bench")]
        {
            assert_eq!(
                resolve_v8_native_prep_permits(
                    Some(std::ffi::OsStr::new("16")),
                    Some(std::ffi::OsStr::new("8")),
                )
                .unwrap(),
                16
            );
            assert_eq!(
                resolve_v8_native_prep_permits(None, Some(std::ffi::OsStr::new("8"))).unwrap(),
                8
            );
            assert!(
                resolve_v8_native_prep_permits(
                    Some(std::ffi::OsStr::new("0")),
                    Some(std::ffi::OsStr::new("8")),
                )
                .is_err()
            );
            assert!(
                resolve_v8_native_prep_permits(None, Some(std::ffi::OsStr::new("65"))).is_err()
            );
            assert_eq!(
                resolve_v8_native_prep_permits(None, None).unwrap(),
                DEFAULT_V8_NATIVE_PREP_PERMITS
            );
        }
    }

    #[test]
    fn v8_native_prep_permits_enforces_limit_and_releases_on_drop() {
        let _guard = V8NativePrepPermitsTestGuard::set(16);
        let mvcc = LsmMvccInner::try_new(0).unwrap();
        assert_eq!(mvcc.v8_native_preparation_permits(), 16);
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 16);

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut held = Vec::with_capacity(16);
            for _ in 0..16 {
                held.push(mvcc.v8_native_preparation_permit().await.unwrap());
            }
            assert_eq!(mvcc.v8_native_preparation_available_permits(), 0);
            assert!(
                tokio::time::timeout(
                    std::time::Duration::from_millis(10),
                    mvcc.v8_native_preparation_permit(),
                )
                .await
                .is_err(),
                "17th permit acquisition must block when all 16 permits are held"
            );
            drop(held);
            assert_eq!(mvcc.v8_native_preparation_available_permits(), 16);
        });
    }
}
