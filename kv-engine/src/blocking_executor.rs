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

/// A bounded blocking executor that runs synchronous closures via
/// [`tokio::task::spawn_blocking`], with concurrency limited by an atomic counter.
///
/// This ensures the engine owns the blocking boundary — callers never need to
/// wrap engine calls in their own `spawn_blocking`.
#[derive(Clone)]
pub(crate) struct BlockingExecutor {
    // A maintenance job may occupy the last general slot while draining a
    // lease. Lease-bound WAL work must be able to complete independently.
    #[cfg(feature = "async-admission")]
    wal_io: Arc<tokio::sync::Semaphore>,
    max_blocking: usize,
    active: Arc<AtomicUsize>,
    #[cfg(feature = "bench")]
    peak_active: Arc<AtomicUsize>,
    #[cfg(feature = "bench")]
    acquisitions: Arc<AtomicU64>,
    #[cfg(feature = "bench")]
    active_sum: Arc<AtomicU64>,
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
            #[cfg(feature = "async-admission")]
            wal_io: Arc::new(tokio::sync::Semaphore::new(1)),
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

    /// A single independently bounded slot for slow WAL I/O. Move the lease
    /// into the closure so cancelling its waiter cannot race file rotation.
    #[cfg(feature = "async-admission")]
    pub(crate) async fn run_wal_io<F, R>(
        &self,
        #[cfg(feature = "bench")] dispatches: &AtomicU64,
        f: F,
    ) -> R
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let slot = self
            .wal_io
            .clone()
            .acquire_owned()
            .await
            .expect("WAL slot never closes");
        #[cfg(feature = "bench")]
        dispatches.fetch_add(1, Ordering::Relaxed);
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            f()
        })
        .await
        .expect("WAL I/O task panicked")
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
}

#[cfg(all(test, feature = "async-admission"))]
#[tokio::test]
async fn cancelled_wal_waiter_keeps_slot_until_io_finishes() {
    let executor = Arc::new(BlockingExecutor::new(1));
    let _held = executor.hold_all_slots_for_test();
    let worker = executor.clone();
    let (started, ready) = tokio::sync::oneshot::channel();
    let (finish, wait) = std::sync::mpsc::channel();
    let task = tokio::spawn(async move {
        worker
            .run_wal_io(
                #[cfg(feature = "bench")]
                &AtomicU64::new(0),
                move || {
                    started.send(()).unwrap();
                    wait.recv().unwrap();
                },
            )
            .await;
    });
    ready.await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(executor.wal_io.available_permits(), 0);
    finish.send(()).unwrap();
    executor
        .run_wal_io(
            #[cfg(feature = "bench")]
            &AtomicU64::new(0),
            || (),
        )
        .await;
}
