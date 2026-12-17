//! Bounded blocking executor for running synchronous engine work inside async tasks.
//!
//! Wraps [`tokio::task::spawn_blocking`] with a simple atomic counter to cap
//! concurrent blocking operations, preventing unbounded thread pool expansion
//! under load.
//!
//! This is the engine-owned blocking boundary required by RFC 014 section 8.4.

use std::sync::Arc;
#[cfg(feature = "bench")]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;

use parking_lot::Mutex;

/// Snapshot of bounded blocking executor occupancy for benchmark diagnostics.
#[cfg(feature = "bench")]
#[derive(Debug, Clone, Copy, Default)]
pub struct BlockingExecutorStats {
    pub max_blocking: usize,
    pub peak_active: usize,
    pub acquisitions: u64,
    pub active_sum: u64,
}

/// Default maximum number of concurrent blocking operations.
pub(crate) const DEFAULT_MAX_BLOCKING_THREADS: usize = 512;

type WalIoJob = Box<dyn FnOnce(&AtomicBool, WalIoSlotGuard) -> bool + Send>;

struct WalIoTask {
    slot: WalIoSlotGuard,
    job: WalIoJob,
}

struct WalIoWorkerHandle {
    tx: mpsc::Sender<WalIoTask>,
    _handle: thread::JoinHandle<()>,
}

/// Dedicated, lazily spawned OS worker thread for slow WAL I/O (`reclaim_tail`
/// and pending extent `fallocate`). Isolated from Tokio's blocking thread pool
/// so maintenance holding the general pool cannot starve lease-bound WAL I/O.
struct WalIoWorker {
    state: Mutex<Option<WalIoWorkerHandle>>,
    poisoned: Arc<AtomicBool>,
}

impl WalIoWorker {
    fn new() -> Self {
        Self {
            state: Mutex::new(None),
            poisoned: Arc::new(AtomicBool::new(false)),
        }
    }

    fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::SeqCst)
    }

    fn dispatch(&self, slot: WalIoSlotGuard, job: WalIoJob) -> anyhow::Result<()> {
        if self.is_poisoned() {
            drop(slot);
            anyhow::bail!("wal-slow-io worker is poisoned");
        }
        let mut guard = self.state.lock();
        if self.is_poisoned() {
            drop(slot);
            anyhow::bail!("wal-slow-io worker is poisoned");
        }
        if guard.is_none() {
            let (tx, rx) = mpsc::channel::<WalIoTask>();
            let poisoned = Arc::clone(&self.poisoned);
            let handle = thread::Builder::new()
                .name("wal-slow-io".to_string())
                .spawn(move || {
                    while let Ok(WalIoTask { slot, job }) = rx.recv() {
                        let panicked =
                            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                job(&poisoned, slot)
                            }))
                            .unwrap_or(true);
                        if panicked {
                            poisoned.store(true, Ordering::SeqCst);
                            break;
                        }
                    }
                })
                .map_err(|err| {
                    anyhow::anyhow!("failed to spawn wal-slow-io worker thread: {err}")
                })?;
            *guard = Some(WalIoWorkerHandle {
                tx,
                _handle: handle,
            });
        }
        let send_res = guard
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("wal-slow-io worker handle missing"))?
            .tx
            .send(WalIoTask { slot, job });
        if let Err(err) = send_res {
            self.poisoned.store(true, Ordering::SeqCst);
            drop(err);
            anyhow::bail!("wal-slow-io worker exited unexpectedly");
        }
        Ok(())
    }
}

impl Drop for WalIoWorker {
    fn drop(&mut self) {
        // Closing `tx` lets the worker exit after its queued job, while dropping
        // `_handle` detaches the thread so `Drop` never blocks a Tokio worker.
        drop(self.state.get_mut().take());
    }
}

/// A bounded blocking executor that runs synchronous closures via
/// [`tokio::task::spawn_blocking`], with concurrency limited by an atomic counter.
///
/// This ensures the engine owns the blocking boundary — callers never need to
/// wrap engine calls in their own `spawn_blocking`.
#[derive(Clone)]
pub(crate) struct BlockingExecutor {
    // A maintenance job may occupy the last general slot (or exhaust Tokio's
    // blocking pool) while draining a lease. Lease-bound WAL work must be able
    // to complete independently on its dedicated OS worker thread.
    wal_io: Arc<tokio::sync::Semaphore>,
    wal_io_released: Arc<tokio::sync::Notify>,
    wal_worker: Arc<WalIoWorker>,
    max_blocking: usize,
    active: Arc<AtomicUsize>,
    #[cfg(feature = "bench")]
    peak_active: Arc<AtomicUsize>,
    #[cfg(feature = "bench")]
    acquisitions: Arc<AtomicU64>,
    #[cfg(feature = "bench")]
    active_sum: Arc<AtomicU64>,
}

/// RAII guard that releases the WAL I/O semaphore permit BEFORE notifying waiters.
pub(crate) struct WalIoSlotGuard {
    slot: Option<tokio::sync::OwnedSemaphorePermit>,
    released: Arc<tokio::sync::Notify>,
}

impl Drop for WalIoSlotGuard {
    fn drop(&mut self) {
        drop(self.slot.take());
        self.released.notify_waiters();
    }
}

/// RAII guard that decrements the active count on drop.
struct DecrementOnDrop(Arc<AtomicUsize>);

impl Drop for DecrementOnDrop {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

impl BlockingExecutor {
    /// Create a new executor with the given maximum concurrent blocking tasks.
    pub fn new(max_blocking: usize) -> Self {
        Self {
            wal_io: Arc::new(tokio::sync::Semaphore::new(1)),
            wal_io_released: Arc::new(tokio::sync::Notify::new()),
            wal_worker: Arc::new(WalIoWorker::new()),
            max_blocking,
            active: Arc::new(AtomicUsize::new(0)),
            #[cfg(feature = "bench")]
            peak_active: Arc::new(AtomicUsize::new(0)),
            #[cfg(feature = "bench")]
            acquisitions: Arc::new(AtomicU64::new(0)),
            #[cfg(feature = "bench")]
            active_sum: Arc::new(AtomicU64::new(0)),
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn reset_benchmark_stats(&self) {
        self.peak_active
            .store(self.active.load(Ordering::Acquire), Ordering::Release);
        self.acquisitions.store(0, Ordering::Release);
        self.active_sum.store(0, Ordering::Release);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn benchmark_stats(&self) -> BlockingExecutorStats {
        BlockingExecutorStats {
            max_blocking: self.max_blocking,
            peak_active: self.peak_active.load(Ordering::Acquire),
            acquisitions: self.acquisitions.load(Ordering::Acquire),
            active_sum: self.active_sum.load(Ordering::Acquire),
        }
    }

    /// Default executor with [`DEFAULT_MAX_BLOCKING_THREADS`] concurrent slots.
    pub fn with_default() -> Self {
        Self::new(DEFAULT_MAX_BLOCKING_THREADS)
    }

    /// Run a synchronous closure on the blocking thread pool.
    ///
    /// Waits (cooperatively via `yield_now`) until fewer than `max_blocking`
    /// tasks are active, then spawns the closure via `spawn_blocking`.
    ///
    /// # Panics
    ///
    /// Panics if the blocking task panics.
    pub async fn run<F, R>(&self, f: F) -> R
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.acquire_slot().await;
        let active = Arc::clone(&self.active);

        tokio::task::spawn_blocking(move || {
            let _guard = DecrementOnDrop(active);

            f()
        })
        .await
        .expect("blocking task panicked")
    }

    pub(crate) fn try_acquire_wal_io_slot(&self) -> anyhow::Result<Option<WalIoSlotGuard>> {
        if self.wal_worker.is_poisoned() {
            anyhow::bail!("wal-slow-io worker is poisoned");
        }
        Ok(self
            .wal_io
            .clone()
            .try_acquire_owned()
            .ok()
            .map(|slot| WalIoSlotGuard {
                slot: Some(slot),
                released: Arc::clone(&self.wal_io_released),
            }))
    }

    pub(crate) fn wal_io_released_notified(&self) -> tokio::sync::futures::OwnedNotified {
        Arc::clone(&self.wal_io_released).notified_owned()
    }

    pub(crate) async fn run_wal_io_with_slot<F, R>(
        &self,
        slot: WalIoSlotGuard,
        f: F,
    ) -> anyhow::Result<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        if self.wal_worker.is_poisoned() {
            drop(slot);
            anyhow::bail!("wal-slow-io worker is poisoned");
        }
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        self.wal_worker.dispatch(
            slot,
            Box::new(move |poisoned, slot| {
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
                let panicked = outcome.is_err();
                if panicked {
                    poisoned.store(true, Ordering::SeqCst);
                }
                // Release the slot and wake waiters before delivering the result
                // so callers immediately observe `available_permits() == 1`.
                drop(slot);
                match outcome {
                    Ok(result) => {
                        let _ = done_tx.send(result);
                    }
                    Err(_) => {
                        drop(done_tx);
                    }
                }
                panicked
            }),
        )?;
        done_rx
            .await
            .map_err(|_| anyhow::anyhow!("wal-slow-io worker panicked"))
    }

    /// A single independently bounded slot for slow WAL I/O. Move the lease
    /// into the closure so cancelling its waiter cannot race file rotation.
    /// Executes on a dedicated OS thread isolated from Tokio's blocking pool.
    pub(crate) async fn run_wal_io<F, R>(&self, f: F) -> anyhow::Result<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        if self.wal_worker.is_poisoned() {
            anyhow::bail!("wal-slow-io worker is poisoned");
        }
        let slot = self
            .wal_io
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| anyhow::anyhow!("WAL I/O semaphore closed"))?;
        self.run_wal_io_with_slot(
            WalIoSlotGuard {
                slot: Some(slot),
                released: Arc::clone(&self.wal_io_released),
            },
            f,
        )
        .await
    }

    /// Run a fallible synchronous closure on the blocking thread pool.
    ///
    /// Like [`run`], but propagates the closure's `Result`.
    pub async fn run_result<F, T, E>(&self, f: F) -> Result<T, E>
    where
        F: FnOnce() -> Result<T, E> + Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        self.acquire_slot().await;
        let active = Arc::clone(&self.active);

        tokio::task::spawn_blocking(move || {
            let _guard = DecrementOnDrop(active);

            f()
        })
        .await
        .expect("blocking task panicked")
    }

    /// Run lifecycle maintenance on the blocking pool. Ordinary work leaves
    /// one slot available whenever the executor has more than one slot. A
    /// maintenance operation may release resources awaited by ordinary work.
    pub async fn run_result_with_reserved_capacity<F, T, E>(&self, f: F) -> Result<T, E>
    where
        F: FnOnce() -> Result<T, E> + Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        self.acquire_slot_below(self.max_blocking).await;
        let active = Arc::clone(&self.active);

        tokio::task::spawn_blocking(move || {
            let _guard = DecrementOnDrop(active);

            f()
        })
        .await
        .expect("blocking task panicked")
    }

    pub async fn run_result_cancelable<F, T, E>(
        &self,
        cancelled: &AtomicBool,
        f: F,
    ) -> Result<Option<T>, E>
    where
        F: FnOnce() -> Result<T, E> + Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        if !self.acquire_slot_cancelable(cancelled).await {
            return Ok(None);
        }
        if cancelled.load(Ordering::Acquire) {
            self.active.fetch_sub(1, Ordering::Release);
            return Ok(None);
        }
        let active = Arc::clone(&self.active);

        tokio::task::spawn_blocking(move || {
            let _guard = DecrementOnDrop(active);

            f()
        })
        .await
        .expect("blocking task panicked")
        .map(Some)
    }

    /// Wait until we are under the concurrency limit, then increment.
    async fn acquire_slot(&self) {
        // Keep one slot available for lifecycle maintenance when possible.
        // A source-spool waiter can occupy a blocking thread until that same
        // maintenance reclaims its WAL and releases quota.
        let limit = if self.max_blocking > 1 {
            self.max_blocking - 1
        } else {
            self.max_blocking
        };
        self.acquire_slot_below(limit).await;
    }

    async fn acquire_slot_below(&self, limit: usize) {
        loop {
            let current = self.active.load(Ordering::Acquire);
            if current < limit
                && self
                    .active
                    .compare_exchange(current, current + 1, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
            {
                #[cfg(feature = "bench")]
                {
                    let new_active = current + 1;
                    self.peak_active.fetch_max(new_active, Ordering::Relaxed);
                    self.acquisitions.fetch_add(1, Ordering::Relaxed);
                    self.active_sum
                        .fetch_add(new_active as u64, Ordering::Relaxed);
                }

                return;
            }
            tokio::task::yield_now().await;
        }
    }

    async fn acquire_slot_cancelable(&self, cancelled: &AtomicBool) -> bool {
        let limit = if self.max_blocking > 1 {
            self.max_blocking - 1
        } else {
            self.max_blocking
        };

        loop {
            if cancelled.load(Ordering::Acquire) {
                return false;
            }
            let current = self.active.load(Ordering::Acquire);
            if current < limit
                && self
                    .active
                    .compare_exchange(current, current + 1, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
            {
                return true;
            }
            tokio::task::yield_now().await;
        }
    }

    #[cfg(test)]
    pub(crate) fn hold_all_slots_for_test(&self) -> HeldBlockingSlots {
        self.hold_slots_leaving_for_test(0)
    }

    #[cfg(test)]
    pub(crate) fn hold_slots_leaving_for_test(&self, remaining: usize) -> HeldBlockingSlots {
        let slots = self.max_blocking.saturating_sub(remaining);
        self.active.fetch_add(slots, Ordering::AcqRel);

        HeldBlockingSlots {
            active: Arc::clone(&self.active),
            slots,
        }
    }

    /// Check available slots without blocking.
    #[allow(dead_code)]
    pub fn available_permits(&self) -> usize {
        self.max_blocking
            .saturating_sub(self.active.load(Ordering::Acquire))
    }
}

#[cfg(test)]
pub(crate) struct HeldBlockingSlots {
    active: Arc<AtomicUsize>,
    slots: usize,
}

#[cfg(test)]
impl Drop for HeldBlockingSlots {
    fn drop(&mut self) {
        self.active.fetch_sub(self.slots, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::BlockingExecutor;

    #[tokio::test(flavor = "current_thread")]
    async fn reserved_capacity_runs_maintenance_when_regular_slots_are_full() {
        let executor = BlockingExecutor::new(2);
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();

        let regular_executor = executor.clone();
        let regular = tokio::spawn(async move {
            regular_executor
                .run(move || {
                    started_tx.send(()).unwrap();
                    release_rx.blocking_recv().unwrap();
                })
                .await;
        });
        started_rx.await.unwrap();

        let queued_executor = executor.clone();
        let queued = tokio::spawn(async move { queued_executor.run(|| ()).await });
        tokio::task::yield_now().await;
        assert!(
            !queued.is_finished(),
            "ordinary work must leave maintenance capacity free"
        );

        tokio::time::timeout(
            Duration::from_secs(1),
            executor.run_result_with_reserved_capacity(|| Ok::<_, anyhow::Error>(())),
        )
        .await
        .expect("maintenance must acquire reserved capacity")
        .unwrap();
        assert!(
            !queued.is_finished(),
            "ordinary work must not consume the reserved slot"
        );

        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), regular)
            .await
            .expect("regular task must finish after release")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), queued)
            .await
            .expect("queued regular task must acquire its slot after release")
            .unwrap();
        assert_eq!(executor.available_permits(), 2);
    }

    #[tokio::test]
    async fn cancelled_wal_waiter_keeps_slot_until_io_finishes() {
        let executor = super::Arc::new(BlockingExecutor::new(1));
        let _held = executor.hold_all_slots_for_test();
        let worker = executor.clone();
        let (started, ready) = tokio::sync::oneshot::channel();
        let (finish, wait) = std::sync::mpsc::channel();
        let task = tokio::spawn(async move {
            let _ = worker
                .run_wal_io(move || {
                    started.send(()).unwrap();
                    wait.recv().unwrap();
                })
                .await;
        });
        ready.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(executor.wal_io.available_permits(), 0);
        finish.send(()).unwrap();
        executor.run_wal_io(|| ()).await.unwrap();
    }

    #[test]
    fn run_wal_io_completes_when_tokio_blocking_pool_is_exhausted() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let executor = BlockingExecutor::new(1);
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
            started_rx.await.unwrap();

            let result =
                tokio::time::timeout(Duration::from_secs(2), executor.run_wal_io(|| 42usize))
                    .await
                    .expect("run_wal_io must not be starved when Tokio blocking pool is exhausted")
                    .unwrap();
            assert_eq!(result, 42);

            release_tx.send(()).unwrap();
            blocker.await.unwrap();
        });
    }

    #[tokio::test]
    async fn wal_io_worker_panic_poisons_worker_and_rejects_subsequent_jobs_cleanly() {
        let executor = BlockingExecutor::new(1);
        let first = executor
            .run_wal_io(|| -> usize { panic!("injected wal-slow-io panic") })
            .await;
        assert!(first.is_err());
        assert!(executor.wal_worker.is_poisoned());
        assert_eq!(executor.wal_io.available_permits(), 1);

        let second = executor.run_wal_io(|| 7usize).await;
        assert!(second.is_err());
        assert_eq!(executor.wal_io.available_permits(), 1);
    }

    #[tokio::test]
    async fn try_acquire_wal_io_slot_coalesces_and_wakes_waiters_on_completion() {
        let executor = super::Arc::new(BlockingExecutor::new(1));
        let slot = executor.try_acquire_wal_io_slot().unwrap().unwrap();
        assert!(executor.try_acquire_wal_io_slot().unwrap().is_none());

        let notified = executor.wal_io_released_notified();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let worker = super::Arc::clone(&executor);
        let runner = tokio::spawn(async move {
            worker
                .run_wal_io_with_slot(slot, move || {
                    started_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    99usize
                })
                .await
                .unwrap()
        });
        started_rx.await.unwrap();

        let waiter = tokio::spawn(async move {
            notified.await;
        });
        release_tx.send(()).unwrap();
        assert_eq!(runner.await.unwrap(), 99);
        tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("coalesced waiter must wake when slot is released")
            .unwrap();
        assert!(executor.try_acquire_wal_io_slot().unwrap().is_some());
    }

    #[tokio::test]
    async fn wal_io_slot_guard_releases_permit_before_waking_waiters() {
        let executor = super::Arc::new(BlockingExecutor::new(1));
        let slot = executor.try_acquire_wal_io_slot().unwrap().unwrap();
        let notified = executor.wal_io_released_notified();
        let waiter_exec = super::Arc::clone(&executor);
        let waiter = tokio::spawn(async move {
            notified.await;
            // Must succeed immediately on the very first wake because
            // WalIoSlotGuard::drop releases the permit before notify_waiters().
            assert!(
                waiter_exec.try_acquire_wal_io_slot().unwrap().is_some(),
                "woken waiter must observe the released permit immediately"
            );
        });
        tokio::task::yield_now().await;
        drop(slot);
        tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("early slot drop must wake coalesced waiters")
            .unwrap();
    }

    #[tokio::test]
    async fn wal_io_slot_waiter_wakes_and_observes_poison_on_worker_panic() {
        let executor = super::Arc::new(BlockingExecutor::new(1));
        let slot = executor.try_acquire_wal_io_slot().unwrap().unwrap();
        let notified = executor.wal_io_released_notified();
        let waiter_exec = super::Arc::clone(&executor);
        let waiter = tokio::spawn(async move {
            notified.await;
            assert!(waiter_exec.try_acquire_wal_io_slot().is_err());
        });
        tokio::task::yield_now().await;
        let res = executor
            .run_wal_io_with_slot(slot, || -> usize { panic!("slot panic") })
            .await;
        assert!(res.is_err());
        tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("worker panic must release slot and wake waiter")
            .unwrap();
        assert_eq!(executor.wal_io.available_permits(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wal_io_worker_panic_publishes_poison_before_releasing_slot_and_waking_waiters() {
        for _ in 0..32 {
            let executor = super::Arc::new(BlockingExecutor::new(1));
            let slot = executor.try_acquire_wal_io_slot().unwrap().unwrap();
            let notified = executor.wal_io_released_notified();
            let waiter_exec = super::Arc::clone(&executor);
            let waiter = tokio::spawn(async move {
                notified.await;
                assert!(waiter_exec.wal_worker.is_poisoned());
                assert!(waiter_exec.try_acquire_wal_io_slot().is_err());
            });
            tokio::task::yield_now().await;
            let res = executor
                .run_wal_io_with_slot(slot, || -> usize { panic!("slot panic race") })
                .await;
            assert!(res.is_err());
            assert_eq!(executor.wal_io.available_permits(), 1);
            assert!(executor.wal_worker.is_poisoned());
            assert!(executor.try_acquire_wal_io_slot().is_err());
            tokio::time::timeout(Duration::from_secs(2), waiter)
                .await
                .expect("worker panic must release slot and wake waiter")
                .unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wal_io_run_releases_slot_before_returning_result() {
        let executor = super::Arc::new(BlockingExecutor::new(1));
        for iteration in 0..32usize {
            let slot = executor.try_acquire_wal_io_slot().unwrap().unwrap();
            let result = executor
                .run_wal_io_with_slot(slot, move || iteration)
                .await
                .unwrap();
            assert_eq!(result, iteration);
            assert_eq!(executor.wal_io.available_permits(), 1);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn wal_io_worker_drop_detaches_without_blocking_during_active_io() {
        let executor = BlockingExecutor::new(1);
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();

        let task = tokio::spawn(async move {
            let _ = executor
                .run_wal_io(move || {
                    let _ = started_tx.send(());
                    let _ = release_rx.recv();
                    let _ = finished_tx.send(());
                })
                .await;
        });

        tokio::time::timeout(Duration::from_secs(5), started_rx)
            .await
            .expect("wal-slow-io job did not start within timeout")
            .unwrap();

        let drop_started = std::time::Instant::now();
        task.abort();
        let _ = task.await;
        assert!(
            drop_started.elapsed() < Duration::from_millis(100),
            "dropping WalIoWorker during active I/O must detach without blocking"
        );

        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), finished_rx)
            .await
            .expect("detached wal-slow-io job must complete after release")
            .unwrap();
    }
}
