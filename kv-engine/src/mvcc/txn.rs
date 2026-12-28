use std::{collections::HashSet, ops::Bound, sync::Arc, sync::atomic::AtomicBool};

use anyhow::{Context, Result};
use bytes::Bytes;
use crossbeam_skiplist::SkipMap;
use ouroboros::self_referencing;
use parking_lot::Mutex;

use crate::{
    blocking_executor::BlockingExecutor,
    iterators::{StorageIterator, two_merge_iterator::TwoMergeIterator},
    lsm_iterator::{FusedIterator, LsmIterator},
    lsm_storage::{AdmissionGuard, LsmStorageInner, MvccWriteBatchOutcome, prefix_upper_bound},
    mem_table::map_bound,
    mvcc::ReadGuard,
};

/// An MVCC transaction that provides snapshot isolation.
///
/// Reads see a consistent snapshot at the transaction's `read_ts`.
/// Writes are buffered locally and only become visible to other
/// transactions on [`commit`](Transaction::commit).
pub struct Transaction {
    /// Cached read timestamp for snapshot reads.
    pub(crate) read_ts: u64,
    /// Registers read_ts in the MVCC watermark, preventing GC of visible
    /// versions. Commit releases the transaction's reference on success;
    /// accepted reads and cursors retain independent references to the pin.
    pub(crate) read_guard: Arc<Mutex<Option<Arc<ReadGuard>>>>,
    pub(crate) inner: Arc<LsmStorageInner>,
    pub(crate) local_storage: Arc<SkipMap<Bytes, Bytes>>,
    pub(crate) committed: Arc<AtomicBool>,
    /// Linearizes local operations with the owned commit's claim. Released
    /// before engine I/O or awaits, so a claim cannot overtake an accepted mutation.
    pub(crate) operation_lock: Arc<Mutex<()>>,
    /// Read set for OCC conflict detection (None when not serializable).
    pub(crate) read_set: Option<Arc<Mutex<HashSet<Bytes>>>>,
    /// Write set for OCC conflict detection (None when not serializable).
    pub(crate) write_set: Option<Arc<Mutex<HashSet<Bytes>>>>,
    /// Keeps the transaction registered with shutdown tracking until commit or drop.
    pub(crate) lifecycle_guard: Arc<Mutex<Option<AdmissionGuard>>>,
    /// Bounded blocking executor for offloading sync I/O in async txn methods.
    pub(crate) blocking: BlockingExecutor,
    /// Transaction is intentionally `!Sync` — it must be used from a single
    /// thread. Concurrent access to `local_storage`, `read_set`, and
    /// `write_set` without external synchronization would be unsound.
    /// Uses `Cell<()>` instead of `*const ()` to keep `Send` for async runtimes.
    pub(crate) _not_sync: std::marker::PhantomData<std::cell::Cell<()>>,
}

impl Transaction {
    fn ensure_not_committed(&self) -> Result<()> {
        anyhow::ensure!(
            !self.committed.load(std::sync::atomic::Ordering::SeqCst),
            "transaction already committed"
        );

        Ok(())
    }

    /// Get a value by key.
    ///
    /// Checks local writes first (shadowing the engine), then falls back
    /// to the engine at the transaction's snapshot timestamp.
    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let _read_pin = {
            let _operation = self.operation_lock.lock();
            self.ensure_not_committed()?;
            // Record this key even if a local write shadows the engine read.
            if let Some(ref rs) = self.read_set {
                let mut guard = rs.lock();
                if !guard.contains(key) {
                    guard.insert(Bytes::copy_from_slice(key));
                }
            }
            self.read_guard
                .lock()
                .clone()
                .context("transaction snapshot is no longer available")?
        };
        // Check local writes first — they shadow the engine.
        if let Some(entry) = self.local_storage.get(key) {
            let val = entry.value();
            // Tombstone in local storage means deleted within this txn.
            if crate::vlog::KvKind::is_tombstone_value(val) {
                return Ok(None);
            }
            return Ok(Some(val.clone()));
        }
        // Fall back to engine read at our snapshot timestamp.

        self.inner.get_with_ts(key, self.read_ts)
    }

    /// Get a value by key, asynchronously.
    ///
    /// Checks local writes first (CPU-only), then offloads the
    /// engine read (may do SST pread) to the bounded blocking executor.
    ///
    /// Returns `impl Future + Send` — all state extracted from `&self`
    /// before the async block (Transaction is `!Sync`, so `async fn(&self)`
    /// would produce a `!Send` future).
    pub fn get_async(
        &self,
        key: &[u8],
    ) -> impl std::future::Future<Output = Result<Option<Bytes>>> + Send + use<> {
        let committed = Arc::clone(&self.committed);
        {
            let _operation = self.operation_lock.lock();
            if !committed.load(std::sync::atomic::Ordering::SeqCst)
                && let Some(ref rs) = self.read_set
            {
                let mut guard = rs.lock();
                if !guard.contains(key) {
                    guard.insert(Bytes::copy_from_slice(key));
                }
            }
        }
        let local_storage = Arc::clone(&self.local_storage);
        let inner = self.inner.clone();
        let read_ts = self.read_ts;
        let key = Bytes::copy_from_slice(key);
        let blocking = self.blocking.clone();
        let read_guard = Arc::clone(&self.read_guard);
        let lifecycle_guard = Arc::clone(&self.lifecycle_guard);
        let operation_lock = Arc::clone(&self.operation_lock);
        let read_set = self.read_set.clone();

        async move {
            let read_guard = {
                let _operation = operation_lock.lock();
                anyhow::ensure!(
                    !committed.load(std::sync::atomic::Ordering::SeqCst),
                    "transaction already committed"
                );
                // Construction may have overlapped a claimed attempt that
                // then failed recoverably. Register every accepted read even
                // when the eager construction-time registration was skipped.
                if let Some(read_set) = read_set {
                    let mut read_set = read_set.lock();
                    if !read_set.contains(key.as_ref()) {
                        read_set.insert(key.clone());
                    }
                }
                read_guard
                    .lock()
                    .clone()
                    .context("transaction snapshot is no longer available")?
            };
            if let Some(entry) = local_storage.get(&key[..]) {
                let val = entry.value();
                if crate::vlog::KvKind::is_tombstone_value(val) {
                    return Ok(None);
                }
                return Ok(Some(val.clone()));
            }
            blocking
                .run_result(move || {
                    let _read_guard = read_guard;
                    let _lifecycle_guard = lifecycle_guard;

                    inner.get_with_ts(&key, read_ts)
                })
                .await
        }
    }

    /// Scan a range of keys.
    ///
    /// Merges local writes with the engine snapshot at the transaction's
    /// read timestamp, returning entries in sorted order.
    pub fn scan(self: &Arc<Self>, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> Result<TxnIterator> {
        let read_guard = {
            let _operation = self.operation_lock.lock();
            self.ensure_not_committed()?;
            self.read_guard
                .lock()
                .clone()
                .context("transaction snapshot is no longer available")?
        };
        // Serializable transactions cannot use scan() because range reads
        // would leave phantom keys untracked in the read_set. Reject until
        // range predicate tracking is implemented.
        anyhow::ensure!(
            self.read_set.is_none(),
            "scan() is not supported for serializable transactions until phantom/range tracking is implemented"
        );
        let lsm_iter = self.inner.scan_with_ts(lower, upper, self.read_ts)?;
        let mut local_iter = TxnLocalIterator::new(
            self.local_storage.clone(),
            |map| map.range::<Bytes, _>((map_bound(lower), map_bound(upper))),
            (Bytes::new(), Bytes::new()),
        );
        // Position at first entry (same as MemTableIterator::scan).
        local_iter.next()?;
        let merged = TwoMergeIterator::create(local_iter, lsm_iter)?;

        TxnIterator::create(
            self.read_set.clone(),
            read_guard,
            Arc::clone(&self.lifecycle_guard),
            merged,
        )
    }

    /// Return all visible keys whose user key starts with `prefix`, in sorted
    /// key order. An empty prefix is equivalent to a full scan.
    ///
    /// When prefix bloom filters are enabled, irrelevant SSTs are skipped
    /// before creating iterators.
    pub fn prefix_scan(self: &Arc<Self>, prefix: &[u8]) -> Result<TxnIterator> {
        if prefix.is_empty() {
            return self.scan(Bound::Unbounded, Bound::Unbounded);
        }
        let read_guard = {
            let _operation = self.operation_lock.lock();
            self.ensure_not_committed()?;
            self.read_guard
                .lock()
                .clone()
                .context("transaction snapshot is no longer available")?
        };
        anyhow::ensure!(
            self.read_set.is_none(),
            "prefix_scan() is not supported for serializable transactions until phantom/range tracking is implemented"
        );
        let upper_bound = prefix_upper_bound(prefix);
        let lower = Bound::Included(prefix);
        let upper = match &upper_bound {
            Some(upper) => Bound::Excluded(upper.as_slice()),
            None => Bound::Unbounded,
        };
        let lsm_iter = self
            .inner
            .scan_with_prefix_hint(lower, upper, self.read_ts, prefix)?;
        let mut local_iter = TxnLocalIterator::new(
            self.local_storage.clone(),
            |map| map.range::<Bytes, _>((map_bound(lower), map_bound(upper))),
            (Bytes::new(), Bytes::new()),
        );
        local_iter.next()?;
        let merged = TwoMergeIterator::create(local_iter, lsm_iter)?;

        TxnIterator::create(
            self.read_set.clone(),
            read_guard,
            Arc::clone(&self.lifecycle_guard),
            merged,
        )
    }

    /// Scan a range of keys, asynchronously.
    ///
    /// Returns an owned async cursor over the transaction snapshot.
    pub fn scan_async(
        self: &Arc<Self>,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
    ) -> impl std::future::Future<Output = Result<AsyncTxnScan>> + Send + use<> {
        let read_guard = Arc::clone(&self.read_guard);
        let lifecycle_guard = Arc::clone(&self.lifecycle_guard);
        let read_set = self.read_set.clone();
        let local_storage = Arc::clone(&self.local_storage);
        let inner = Arc::clone(&self.inner);
        let committed = Arc::clone(&self.committed);
        let read_ts = self.read_ts;
        let lower_owned = lower.map(Bytes::copy_from_slice);
        let upper_owned = upper.map(Bytes::copy_from_slice);
        let blocking = self.blocking.clone();
        let operation_lock = Arc::clone(&self.operation_lock);

        async move {
            let read_guard = {
                let _operation = operation_lock.lock();
                anyhow::ensure!(
                    !committed.load(std::sync::atomic::Ordering::SeqCst),
                    "transaction already committed"
                );
                read_guard
                    .lock()
                    .clone()
                    .context("transaction snapshot is no longer available")?
            };
            anyhow::ensure!(
                read_set.is_none(),
                "scan() is not supported for serializable transactions until phantom/range tracking is implemented"
            );
            let cursor_blocking = blocking.clone();
            blocking
                .run_result(move || {
                    use std::ops::Bound::*;
                    let lower: Bound<&[u8]> = match &lower_owned {
                        Included(b) => Included(b.as_ref()),
                        Excluded(b) => Excluded(b.as_ref()),
                        Unbounded => Unbounded,
                    };
                    let upper: Bound<&[u8]> = match &upper_owned {
                        Included(b) => Included(b.as_ref()),
                        Excluded(b) => Excluded(b.as_ref()),
                        Unbounded => Unbounded,
                    };
                    let lsm_iter = inner.scan_with_ts(lower, upper, read_ts)?;
                    let mut local_iter = TxnLocalIterator::new(
                        local_storage,
                        |map| map.range::<Bytes, _>((map_bound(lower), map_bound(upper))),
                        (Bytes::new(), Bytes::new()),
                    );
                    local_iter.next()?;
                    let merged = TwoMergeIterator::create(local_iter, lsm_iter)?;

                    Ok(AsyncTxnScan {
                        inner: Arc::new(Mutex::new(TxnIterator::create(
                            read_set,
                            read_guard,
                            lifecycle_guard,
                            merged,
                        )?)),
                        blocking: cursor_blocking,
                    })
                })
                .await
        }
    }

    /// Prefix scan, asynchronously.
    ///
    /// Returns an owned async cursor over the transaction snapshot.
    pub fn prefix_scan_async(
        self: &Arc<Self>,
        prefix: &[u8],
    ) -> impl std::future::Future<Output = Result<AsyncTxnScan>> + Send + use<> {
        let read_guard = Arc::clone(&self.read_guard);
        let lifecycle_guard = Arc::clone(&self.lifecycle_guard);
        let read_set = self.read_set.clone();
        let local_storage = Arc::clone(&self.local_storage);
        let inner = Arc::clone(&self.inner);
        let committed = Arc::clone(&self.committed);
        let read_ts = self.read_ts;
        let prefix = Bytes::copy_from_slice(prefix);
        let upper_bound = prefix_upper_bound(&prefix);
        let blocking = self.blocking.clone();
        let operation_lock = Arc::clone(&self.operation_lock);

        async move {
            let read_guard = {
                let _operation = operation_lock.lock();
                anyhow::ensure!(
                    !committed.load(std::sync::atomic::Ordering::SeqCst),
                    "transaction already committed"
                );
                read_guard
                    .lock()
                    .clone()
                    .context("transaction snapshot is no longer available")?
            };
            anyhow::ensure!(
                read_set.is_none(),
                "prefix_scan() is not supported for serializable transactions until phantom/range tracking is implemented"
            );
            let cursor_blocking = blocking.clone();
            blocking
                .run_result(move || {
                    let (lsm_iter, lower, upper) = if prefix.is_empty() {
                        (
                            inner.scan_with_ts(Bound::Unbounded, Bound::Unbounded, read_ts)?,
                            Bound::Unbounded,
                            Bound::Unbounded,
                        )
                    } else {
                        let lower = Bound::Included(prefix.as_ref());
                        let upper = match &upper_bound {
                            Some(upper) => Bound::Excluded(upper.as_slice()),
                            None => Bound::Unbounded,
                        };
                        (
                            inner.scan_with_prefix_hint(lower, upper, read_ts, &prefix)?,
                            lower,
                            upper,
                        )
                    };
                    let mut local_iter = TxnLocalIterator::new(
                        local_storage,
                        |map| map.range::<Bytes, _>((map_bound(lower), map_bound(upper))),
                        (Bytes::new(), Bytes::new()),
                    );
                    local_iter.next()?;
                    let merged = TwoMergeIterator::create(local_iter, lsm_iter)?;

                    Ok(AsyncTxnScan {
                        inner: Arc::new(Mutex::new(TxnIterator::create(
                            read_set,
                            read_guard,
                            lifecycle_guard,
                            merged,
                        )?)),
                        blocking: cursor_blocking,
                    })
                })
                .await
        }
    }

    /// Buffer a write locally.
    ///
    /// The value is not visible to other transactions until
    /// [`commit`](Transaction::commit) is called.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let _operation = self.operation_lock.lock();
        self.ensure_not_committed()?;
        anyhow::ensure!(
            !crate::vlog::KvKind::is_tombstone_value(value),
            "value must not be the tombstone marker byte (0x02)"
        );
        // Record in write_set for OCC conflict detection.
        if let Some(ref ws) = self.write_set {
            ws.lock().insert(Bytes::copy_from_slice(key));
        }
        self.local_storage
            .insert(Bytes::copy_from_slice(key), Bytes::copy_from_slice(value));

        Ok(())
    }

    /// Buffer a deletion locally.
    ///
    /// The deletion is not visible to other transactions until
    /// [`commit`](Transaction::commit) is called.
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        let _operation = self.operation_lock.lock();
        self.ensure_not_committed()?;
        // Record in write_set for OCC conflict detection.
        if let Some(ref ws) = self.write_set {
            ws.lock().insert(Bytes::copy_from_slice(key));
        }
        self.local_storage.insert(
            Bytes::copy_from_slice(key),
            Bytes::from_static(&[crate::vlog::KvKind::Tombstone as u8]),
        );

        Ok(())
    }

    /// Commit the transaction.
    ///
    /// All buffered writes are applied atomically under a single commit
    /// timestamp. Returns an error if the transaction was already committed.
    /// For serializable transactions, performs OCC conflict detection.
    pub fn commit(&self) -> Result<()> {
        self.commit_with_native_preparation(None)
    }

    fn commit_with_native_preparation(
        &self,
        preparation: Option<tokio::sync::OwnedSemaphorePermit>,
    ) -> Result<()> {
        let mut preparation = preparation;

        self.commit_with_native_preparation_mode(&mut preparation, false, false)?
            .into_result()
    }

    fn commit_with_native_preparation_mode(
        &self,
        preparation: &mut Option<tokio::sync::OwnedSemaphorePermit>,
        defer_source_spool_wait: bool,
        already_claimed: bool,
    ) -> Result<MvccWriteBatchOutcome> {
        let allow_lifecycle_closing = self.lifecycle_guard.lock().is_some();
        if already_claimed {
            anyhow::ensure!(
                self.committed.load(std::sync::atomic::Ordering::SeqCst),
                "transaction claim was released before an owned retry"
            );
        } else {
            // A mutation that passed its committed check must finish both its
            // local write and OCC metadata before this owner can claim inputs.
            let _operation = self.operation_lock.lock();
            if self
                .committed
                .compare_exchange(
                    false,
                    true,
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                )
                .is_err()
            {
                anyhow::bail!("transaction already committed");
            }
        }
        // Collect local writes as Bytes (cheap clone — refcount only).
        let entries: Vec<(Bytes, Bytes, crate::mvcc::BatchEntryKind)> = self
            .local_storage
            .iter()
            .map(|e| {
                let val = e.value();
                let kind = if crate::vlog::KvKind::is_tombstone_value(val) {
                    crate::mvcc::BatchEntryKind::Delete
                } else {
                    crate::mvcc::BatchEntryKind::PutRaw
                };

                (e.key().clone(), val.clone(), kind)
            })
            .collect();

        // Read-only transactions: skip conflict detection and write.
        if entries.is_empty() {
            // Release the read guard to unpin the watermark.
            self.read_guard.lock().take();
            return Ok(MvccWriteBatchOutcome::Complete);
        }
        // For serializable transactions, perform OCC conflict detection.
        if let (Some(read_set), Some(write_set)) = (&self.read_set, &self.write_set) {
            let read_set_guard = read_set.lock();
            let mut write_set_guard = write_set.lock();
            if !write_set_guard.is_empty() {
                let mvcc = self
                    .inner
                    .mvcc
                    .as_ref()
                    .expect("serializable requires MVCC");
                // Acquire commit_lock to serialize conflict check + write.
                let read_ts = self.read_ts;
                // No conflict — write batch and record our write_set.
                let owned: Vec<(bytes::Bytes, bytes::Bytes, crate::mvcc::BatchEntryKind)> = entries
                    .iter()
                    .map(|(k, v, t)| (k.clone(), v.clone(), *t))
                    .collect();
                let mut retries = 0;
                loop {
                    let _commit_guard = mvcc.commit_lock.lock();
                    // Re-run OCC after each WAL rotation while the transaction's
                    // snapshot guard remains pinned.
                    let watermark = mvcc.watermark();
                    {
                        let mut committed = mvcc.committed_txns.lock();
                        if let Some(cutoff) = watermark.checked_add(1) {
                            *committed = committed.split_off(&cutoff);
                        } else {
                            committed.clear();
                        }
                        for (commit_ts, txn_data) in committed.range((
                            std::ops::Bound::Excluded(read_ts),
                            std::ops::Bound::Unbounded,
                        )) {
                            if txn_data
                                .write_set
                                .intersection(&read_set_guard)
                                .next()
                                .is_some()
                            {
                                self.read_guard.lock().take();
                                anyhow::bail!(
                                    "serializable conflict: key written by another transaction at ts={}",
                                    commit_ts
                                );
                            }
                        }
                    }

                    let expected_memtable = self.inner.state.load().memtable.clone();
                    match self.inner.mvcc_write_batch_inner(&owned) {
                        Ok(commit_ts) => {
                            mvcc.record_committed_txn(
                                commit_ts,
                                std::mem::take(&mut *write_set_guard),
                                read_ts,
                            );
                            self.read_guard.lock().take();
                            drop(_commit_guard);
                            self.inner.try_freeze_memtable()?;
                            return Ok(MvccWriteBatchOutcome::Complete);
                        }
                        Err(error)
                            if crate::wal::Wal::is_retryable_full_error(&error)
                                || crate::wal::Wal::is_v7_capacity_retry_error(&error)
                                || crate::wal::Wal::v7_source_spool_wait_generation(&error)
                                    .is_some() =>
                        {
                            if defer_source_spool_wait
                                && let Some(generation) =
                                    crate::wal::Wal::v7_source_spool_wait_generation(&error)
                            {
                                return Ok(MvccWriteBatchOutcome::SourceSpoolWait {
                                    generation,
                                    error,
                                });
                            }
                            drop(_commit_guard);
                            #[cfg(all(test, feature = "chaos-testing"))]
                            crate::chaos::failpoint::before_parallel_wal_transaction_rotation();
                            let rotation_result = if allow_lifecycle_closing {
                                self.inner.retry_after_capacity_error_admitted(
                                    error,
                                    &expected_memtable,
                                    &mut retries,
                                )
                            } else {
                                self.inner.retry_after_capacity_error(
                                    error,
                                    &expected_memtable,
                                    &mut retries,
                                )
                            };
                            if let Err(rotation_error) = rotation_result {
                                self.committed
                                    .store(false, std::sync::atomic::Ordering::SeqCst);
                                return Err(rotation_error);
                            }
                        }
                        Err(error) => {
                            if crate::wal::Wal::v7_capacity_failure(&error).is_some() {
                                // Capacity rejection precedes WAL admission. Retain
                                // the snapshot and buffered writes for caller retry.
                                self.committed
                                    .store(false, std::sync::atomic::Ordering::SeqCst);
                            }
                            return Err(error);
                        }
                    }
                }
            }
        }
        // Non-serializable path (or read-only serializable).
        let owned: Vec<(bytes::Bytes, bytes::Bytes, crate::mvcc::BatchEntryKind)> = entries
            .iter()
            .map(|(k, v, t)| (k.clone(), v.clone(), *t))
            .collect();
        let outcome = match self.inner.mvcc_write_batch_with_native_preparation(
            &owned,
            preparation,
            allow_lifecycle_closing,
            defer_source_spool_wait,
        ) {
            Ok(outcome) => outcome,
            Err(error) => {
                // Revert committed flag so caller can retry.
                self.committed
                    .store(false, std::sync::atomic::Ordering::SeqCst);
                return Err(error);
            }
        };
        if matches!(&outcome, MvccWriteBatchOutcome::Complete) {
            // A deferred wait retains the claim and snapshot for the owned retry.
            self.read_guard.lock().take();
        }

        Ok(outcome)
    }

    /// Commit the transaction asynchronously.
    ///
    /// Runs the same OCC, WAL rotation and publication protocol as
    /// [`commit`](Self::commit) on the bounded blocking executor.
    /// Once the owned coordinator is spawned, it retains its snapshot and
    /// shutdown registration until it settles, even if the caller cancels the wait.
    pub fn commit_async(&self) -> impl std::future::Future<Output = Result<()>> + Send + use<> {
        let owned = self.clone_for_async_commit();
        let blocking = self.blocking.clone();

        async move {
            // A detached coordinator may still need PITR maintenance or close
            // reconciliation. Keep the public owner alive so dropping the last
            // caller cannot shut that work down before this commit settles.
            let engine_owner = owned
                .inner
                .weak_engine
                .get()
                .and_then(std::sync::Weak::upgrade);
            if !owned.inner.options.serializable
                && owned.inner.state.load().memtable.uses_v8_wal()
                && !owned.inner.state.load().memtable.is_v8_multi_lane()
            {
                let Some((claim_guard, entries)) = owned.claim_and_collect_entries()? else {
                    return Ok(());
                };
                let reserved_bytes =
                    crate::wal::v8::prepare::PreparedWalV8Batch::<()>::batch_upper_bound_reserved_bytes(
                        &entries,
                    )?;
                // Acquire initial V8 credit before entering the blocking pool or
                // spawning the owned coordinator. Dropping this future on
                // cancellation releases the credit/waiter and resets the claim
                // via `claim_guard` while retaining `read_guard`.
                let (initial_memtable, initial_credit) =
                    acquire_v8_txn_credit(&owned.inner, reserved_bytes).await?;
                claim_guard.disarm();
                return crate::future_ext::InlineOrDetach::new(
                    tokio::runtime::Handle::current(),
                    async move {
                    let _engine_owner = engine_owner;
                    let allow_lifecycle_closing = owned.lifecycle_guard.lock().is_some();
                    let mut initial = Some((initial_memtable, initial_credit));
                    let mut retries = 0;
                    loop {
                        let (snapshot_memtable, credit) = match initial.take() {
                            Some(pair) => pair,
                            None => match acquire_v8_txn_credit(&owned.inner, reserved_bytes).await
                            {
                                Ok(pair) => pair,
                                Err(error) => {
                                    owned
                                        .committed
                                        .store(false, std::sync::atomic::Ordering::SeqCst);
                                    return Err(error);
                                }
                            },
                        };
                        if !snapshot_memtable.uses_v8_wal() {
                            let mut already_claimed = true;
                            loop {
                                let attempt = owned.clone_for_async_commit();
                                let attempt_result = blocking
                                    .run(move || {
                                        attempt.commit_with_native_preparation_mode(
                                            &mut None,
                                            true,
                                            already_claimed,
                                        )
                                    })
                                    .await;
                                match attempt_result {
                                    Ok(MvccWriteBatchOutcome::Complete) => return Ok(()),
                                    Ok(MvccWriteBatchOutcome::SourceSpoolWait {
                                        generation,
                                        error,
                                    }) => {
                                        already_claimed = true;
                                        if let Err(wait_error) = wait_for_v7_source_spool_capacity(
                                            Arc::clone(&owned.inner),
                                            blocking.clone(),
                                            generation,
                                            allow_lifecycle_closing,
                                            error,
                                        )
                                        .await
                                        {
                                            owned
                                                .committed
                                                .store(false, std::sync::atomic::Ordering::SeqCst);
                                            return Err(wait_error);
                                        }
                                    }
                                    Err(error) => return Err(error),
                                }
                            }
                        }

                        let inner = Arc::clone(&owned.inner);
                        let batch_entries = entries.clone();
                        let attempt = blocking
                            .run(move || {
                                inner.mvcc_write_batch_single_attempt_with_v8_credit(
                                    &batch_entries,
                                    &snapshot_memtable,
                                    credit,
                                )
                            })
                            .await;
                        match attempt {
                            crate::lsm_storage::native_write::NativeV8BatchAttempt::Complete => {
                                owned.read_guard.lock().take();
                                return Ok(());
                            }
                            crate::lsm_storage::native_write::NativeV8BatchAttempt::CompleteWithFollowUpError(error) => {
                                // The batch is already durable and published; keep `committed = true`
                                // and release `read_guard` so retries cannot duplicate writes.
                                owned.read_guard.lock().take();
                                return Err(error);
                            }
                            crate::lsm_storage::native_write::NativeV8BatchAttempt::ExclusivePending => {
                                let lease = owned.inner.active_memtable_lock.read_async().await;
                                drop(lease);
                                continue;
                            }
                            crate::lsm_storage::native_write::NativeV8BatchAttempt::RetryCredit => {
                                continue;
                            }
                            crate::lsm_storage::native_write::NativeV8BatchAttempt::CapacityRetry(
                                error,
                                err_memtable,
                            ) => {
                                let retry_result = if let Some(generation) =
                                    crate::wal::Wal::v7_source_spool_wait_generation(&error)
                                    && err_memtable.wal_v8_reservation_owner().is_some()
                                {
                                    owned
                                        .inner
                                        .wait_for_v8_source_spool_capacity_async(
                                            error,
                                            err_memtable,
                                            generation,
                                            allow_lifecycle_closing,
                                            None,
                                        )
                                        .await
                                        .map(|()| retries)
                                } else if crate::wal::Wal::is_v7_capacity_retry_error(&error)
                                    && err_memtable.uses_v8_wal()
                                {
                                    #[cfg(all(test, feature = "chaos-testing"))]
                                    crate::chaos::failpoint::before_parallel_wal_transaction_rotation();
                                    owned
                                        .inner
                                        .wait_or_run_v8_rotation_singleflight_async(
                                            error,
                                            err_memtable,
                                            retries,
                                            allow_lifecycle_closing,
                                            (),
                                        )
                                        .await
                                } else {
                                    let inner = Arc::clone(&owned.inner);
                                    blocking
                                        .run_result_with_reserved_capacity(move || {
                                            if crate::wal::Wal::is_retryable_full_error(&error)
                                                || crate::wal::Wal::is_v7_capacity_retry_error(&error)
                                            {
                                                #[cfg(all(test, feature = "chaos-testing"))]
                                                crate::chaos::failpoint::before_parallel_wal_transaction_rotation();
                                            }
                                            if allow_lifecycle_closing {
                                                inner.retry_after_capacity_error_admitted(
                                                    error,
                                                    &err_memtable,
                                                    &mut retries,
                                                )?;
                                            } else {
                                                inner.retry_after_capacity_error(
                                                    error,
                                                    &err_memtable,
                                                    &mut retries,
                                                )?;
                                            }
                                            Ok::<_, anyhow::Error>(retries)
                                        })
                                        .await
                                };
                                match retry_result {
                                    Ok(updated_retries) => {
                                        retries = updated_retries;
                                        #[cfg(test)]
                                        owned
                                            .inner
                                            .pause_native_write(
                                                crate::lsm_storage::native_write::NativeWriteStage::CapacityRetry,
                                                0,
                                            )
                                            .await;
                                        continue;
                                    }
                                    Err(rotation_error) => {
                                        owned
                                            .committed
                                            .store(false, std::sync::atomic::Ordering::SeqCst);
                                        return Err(rotation_error);
                                    }
                                }
                            }
                            crate::lsm_storage::native_write::NativeV8BatchAttempt::FatalErr(error) => {
                                owned
                                    .committed
                                    .store(false, std::sync::atomic::Ordering::SeqCst);
                                return Err(error);
                            }
                        }
                    }
                },
                )
                .await;
            }
            // Preserve the existing pre-dispatch admission point. Poll inline
            // and detach on caller drop so the coordinator owns the transaction
            // across quota waits and retries even after caller cancellation.
            let preparation = acquire_native_preparation(Arc::clone(&owned.inner)).await?;
            crate::future_ext::InlineOrDetach::new(tokio::runtime::Handle::current(), async move {
                let _engine_owner = engine_owner;
                let mut preparation = preparation;
                let mut already_claimed = false;
                loop {
                    let attempt = owned.clone_for_async_commit();
                    let mut attempt_preparation = preparation.take();
                    let (attempt_result, returned_preparation) = blocking
                        .run(move || {
                            let result = attempt.commit_with_native_preparation_mode(
                                &mut attempt_preparation,
                                true,
                                already_claimed,
                            );

                            (result, attempt_preparation)
                        })
                        .await;
                    preparation = returned_preparation;
                    match attempt_result {
                        Ok(MvccWriteBatchOutcome::Complete) => return Ok(()),
                        Ok(MvccWriteBatchOutcome::SourceSpoolWait { generation, error }) => {
                            already_claimed = true;
                            let allow_lifecycle_closing = owned.lifecycle_guard.lock().is_some();
                            if let Err(wait_error) = wait_for_v7_source_spool_capacity(
                                Arc::clone(&owned.inner),
                                blocking.clone(),
                                generation,
                                allow_lifecycle_closing,
                                error,
                            )
                            .await
                            {
                                owned
                                    .committed
                                    .store(false, std::sync::atomic::Ordering::SeqCst);
                                return Err(wait_error);
                            }
                        }
                        Err(error) => return Err(error),
                    }
                }
            })
            .await
        }
    }

    fn claim_and_collect_entries(&self) -> Result<Option<ClaimedTransactionBatch>> {
        let _operation = self.operation_lock.lock();
        if self
            .committed
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_err()
        {
            anyhow::bail!("transaction already committed");
        }
        let guard = TransactionClaimGuard::new(Arc::clone(&self.committed));
        let entries: Vec<(Bytes, Bytes, crate::mvcc::BatchEntryKind)> = self
            .local_storage
            .iter()
            .map(|e| {
                let val = e.value();
                let kind = if crate::vlog::KvKind::is_tombstone_value(val) {
                    crate::mvcc::BatchEntryKind::Delete
                } else {
                    crate::mvcc::BatchEntryKind::PutRaw
                };

                (e.key().clone(), val.clone(), kind)
            })
            .collect();
        if entries.is_empty() {
            self.read_guard.lock().take();
            guard.disarm();
            return Ok(None);
        }

        Ok(Some((guard, entries)))
    }

    fn clone_for_async_commit(&self) -> Self {
        Self {
            read_ts: self.read_ts,
            read_guard: Arc::clone(&self.read_guard),
            inner: Arc::clone(&self.inner),
            local_storage: Arc::clone(&self.local_storage),
            committed: Arc::clone(&self.committed),
            operation_lock: Arc::clone(&self.operation_lock),
            read_set: self.read_set.clone(),
            write_set: self.write_set.clone(),
            lifecycle_guard: Arc::clone(&self.lifecycle_guard),
            blocking: self.blocking.clone(),
            _not_sync: std::marker::PhantomData,
        }
    }
}

type ClaimedTransactionBatch = (
    TransactionClaimGuard,
    Vec<(Bytes, Bytes, crate::mvcc::BatchEntryKind)>,
);

struct TransactionClaimGuard {
    committed: Arc<std::sync::atomic::AtomicBool>,
    armed: bool,
}

impl TransactionClaimGuard {
    fn new(committed: Arc<std::sync::atomic::AtomicBool>) -> Self {
        Self {
            committed,
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for TransactionClaimGuard {
    fn drop(&mut self) {
        if self.armed {
            self.committed
                .store(false, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

async fn acquire_v8_txn_credit(
    inner: &LsmStorageInner,
    reserved_bytes: u64,
) -> Result<(
    Arc<crate::mem_table::MemTable>,
    Option<crate::wal::v8::parallel::WalV8AsyncResourceCredit>,
)> {
    loop {
        let snapshot_memtable = inner.state.load().memtable.clone();
        if !snapshot_memtable.uses_v8_wal() {
            return Ok((snapshot_memtable, None));
        }
        match snapshot_memtable.acquire_v8_async_resource_credit(reserved_bytes) {
            Some(credit_future) => {
                #[cfg(feature = "bench")]
                let credit_started = std::time::Instant::now();
                let credit_result = credit_future.await;
                #[cfg(feature = "bench")]
                inner
                    .write_profile
                    .record_native_async_credit_wait_ns(credit_started.elapsed().as_nanos() as u64);
                match credit_result {
                    Ok(credit) => return Ok((snapshot_memtable, Some(credit))),
                    Err(error)
                        if error
                            .downcast_ref::<crate::wal::v8::parallel::WalV8CoordinatorClosedError>()
                            .is_some() =>
                    {
                        let lease = inner.active_memtable_lock.read_async().await;
                        let rotated =
                            !Arc::ptr_eq(&inner.state.load().memtable, &snapshot_memtable);
                        drop(lease);
                        if !rotated {
                            return Err(error);
                        }
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            }
            None => return Ok((snapshot_memtable, None)),
        }
    }
}

async fn acquire_native_preparation(
    inner: Arc<LsmStorageInner>,
) -> Result<Option<tokio::sync::OwnedSemaphorePermit>> {
    let uses_native_v7 = !inner.options.serializable && {
        let state = inner.state.load();
        state.memtable.uses_v7_wal() && state.memtable.uses_parallel_wal()
    };

    if uses_native_v7 {
        Ok(Some(
            inner
                .mvcc
                .as_ref()
                .expect("v7 transactions require MVCC")
                .native_preparation_permit()
                .await?,
        ))
    } else {
        Ok(None)
    }
}

pub(crate) async fn wait_for_v7_source_spool_capacity(
    inner: Arc<LsmStorageInner>,
    blocking: BlockingExecutor,
    generation: u64,
    allow_lifecycle_closing: bool,
    source_spool_error: anyhow::Error,
) -> Result<()> {
    let active_memtable = inner.state.load().memtable.clone();
    if active_memtable.uses_v8_wal() {
        return inner
            .wait_for_v8_source_spool_capacity_async(
                source_spool_error,
                active_memtable,
                generation,
                allow_lifecycle_closing,
                None,
            )
            .await;
    }
    let owner = active_memtable
        .wal_v7_reservation_owner()
        .context("v7 source-spool rejection has no reservation owner")?;
    let work_generation = owner.source_spool_work_generation();

    let flush_inner = Arc::clone(&inner);
    blocking
        .run_result_with_reserved_capacity(move || {
            flush_inner.flush_immutable_for_source_spool_pressure()
        })
        .await
        .context("failed to flush an immutable memtable under v7 source-spool pressure")?;

    if inner.lifecycle.ensure_open().is_ok() && !owner.source_spool_generation_changed(generation) {
        let reclaim_inner = Arc::clone(&inner);
        let reclaim_owner = Arc::clone(&owner);
        let reclaim_result = blocking
            .run_result_with_reserved_capacity(move || {
                reclaim_inner.reclaim_active_source_spool_for_pressure(&reclaim_owner, generation)
            })
            .await;
        let reclaimed = match reclaim_result {
            Ok(reclaimed) => reclaimed,
            Err(maintenance_error) => {
                return Err(source_spool_error.context(format!(
                    "PITR maintenance under v7 source-spool pressure failed: {maintenance_error:#}"
                )));
            }
        };
        if reclaimed && !owner.source_spool_generation_changed(generation) {
            return Err(source_spool_error
                .context("PITR maintenance completed without releasing v7 source-spool capacity"));
        }
        if !owner.source_spool_generation_changed(generation)
            && !inner.source_spool_wait_has_releaser(&owner)
        {
            return Err(source_spool_error.context(
                "v7 source-spool capacity is exhausted and no active WAL, immutable source, archive obligation, or in-flight preparation can release it",
            ));
        }
    }

    let closing = inner.lifecycle.close_notify();
    if owner
        .wait_for_source_spool_change_async_while(generation, work_generation, closing, || {
            inner.lifecycle.ensure_open().is_ok()
        })
        .await
    {
        return Ok(());
    }

    if !allow_lifecycle_closing {
        inner.lifecycle.ensure_open()?;
    }

    #[cfg(target_os = "linux")]
    {
        let close_inner = Arc::clone(&inner);
        let engine = close_inner
            .weak_engine
            .get()
            .and_then(std::sync::Weak::upgrade)
            .ok_or_else(|| {
                anyhow::anyhow!("engine handle is unavailable for source-spool recovery")
            })?;
        let quota_reclaimed = blocking
            .run_result_with_reserved_capacity(move || {
                while !close_inner.state.load().imm_memtables.is_empty() {
                    close_inner
                        .flush_immutable_for_source_spool_pressure()
                        .context("failed to flush immutable memtables during close-time source-spool recovery")?;
                }
                engine.reconcile_pitr_obligations_for_source_spool_wait()?;

                // Keep the bounded close-time check with cleanup so the caller's
                // runtime does not need a timer driver.
                Ok::<_, anyhow::Error>(owner.wait_for_source_spool_change_for(
                    generation,
                    std::time::Duration::from_secs(1),
                ))
            })
            .await
            .context("failed to reconcile PITR obligations while close drained an admitted transaction")?;

        if !quota_reclaimed {
            return Err(source_spool_error.context(
                "source-spool capacity was not reclaimed while close drained the admitted transaction",
            ));
        }
        Ok(())
    }

    #[cfg(not(target_os = "linux"))]
    {
        Err(source_spool_error
            .context("source-spool capacity cannot be reclaimed during close on this platform"))
    }
}

type SkipMapRangeIter<'a> =
    crossbeam_skiplist::map::Range<'a, Bytes, (Bound<Bytes>, Bound<Bytes>), Bytes, Bytes>;

/// Iterator over a transaction's local writes (the SkipMap).
///
/// Uses ouroboros to safely self-reference the skipmap iterator.
#[self_referencing]
pub struct TxnLocalIterator {
    /// Stores a reference to the skipmap.
    map: Arc<SkipMap<Bytes, Bytes>>,
    /// Stores a skipmap iterator that refers to the lifetime of `TxnLocalIterator` itself.
    #[borrows(map)]
    #[not_covariant]
    iter: SkipMapRangeIter<'this>,
    /// Stores the current key-value pair.
    item: (Bytes, Bytes),
}

impl StorageIterator for TxnLocalIterator {
    type KeyType<'a> = &'a [u8];

    fn value(&self) -> &[u8] {
        self.borrow_item().1.as_ref()
    }

    fn key(&self) -> &[u8] {
        self.borrow_item().0.as_ref()
    }

    fn is_valid(&self) -> bool {
        !self.borrow_item().0.is_empty()
    }

    fn next(&mut self) -> Result<()> {
        let n = self.with_iter_mut(|iter| {
            iter.next()
                .map(|e| (e.key().clone(), e.value().clone()))
                .unwrap_or_else(|| (Bytes::new(), Bytes::new()))
        });
        self.with_mut(|m| *m.item = n);

        Ok(())
    }
}

/// Iterator that merges a transaction's local writes with the engine snapshot.
///
/// Local writes shadow engine entries with the same key. Tombstones
/// (both local and from the engine) are skipped automatically.
pub struct TxnIterator {
    _read_guard: Arc<ReadGuard>,
    _lifecycle_guard: Arc<Mutex<Option<AdmissionGuard>>>,
    read_set: Option<Arc<Mutex<HashSet<Bytes>>>>,
    iter: TwoMergeIterator<TxnLocalIterator, FusedIterator<LsmIterator>>,
}

impl TxnIterator {
    pub(crate) fn create(
        read_set: Option<Arc<Mutex<HashSet<Bytes>>>>,
        read_guard: Arc<ReadGuard>,
        lifecycle_guard: Arc<Mutex<Option<AdmissionGuard>>>,
        iter: TwoMergeIterator<TxnLocalIterator, FusedIterator<LsmIterator>>,
    ) -> Result<Self> {
        let mut s = Self {
            _read_guard: read_guard,
            _lifecycle_guard: lifecycle_guard,
            read_set,
            iter,
        };
        // Position at first valid entry, skipping tombstones.
        while s.iter.is_valid() && crate::vlog::KvKind::is_tombstone_value(s.iter.value()) {
            s.iter.next()?;
        }
        // Record the first key in read_set for OCC.
        if s.iter.is_valid()
            && let Some(ref rs) = s.read_set
        {
            rs.lock().insert(Bytes::copy_from_slice(s.iter.key()));
        }

        Ok(s)
    }
}

impl StorageIterator for TxnIterator {
    type KeyType<'a>
        = &'a [u8]
    where
        Self: 'a;

    fn value(&self) -> &[u8] {
        self.iter.value()
    }

    fn key(&self) -> Self::KeyType<'_> {
        self.iter.key()
    }

    fn is_valid(&self) -> bool {
        self.iter.is_valid()
    }

    fn next(&mut self) -> Result<()> {
        // Advance past current entry, then skip tombstones.
        self.iter.next()?;

        while self.iter.is_valid() && crate::vlog::KvKind::is_tombstone_value(self.iter.value()) {
            self.iter.next()?;
        }
        // Record the current key in read_set for OCC.
        if self.iter.is_valid()
            && let Some(ref rs) = self.read_set
        {
            rs.lock().insert(Bytes::copy_from_slice(self.iter.key()));
        }

        Ok(())
    }

    fn num_active_iterators(&self) -> usize {
        self.iter.num_active_iterators()
    }
}

/// Owned async cursor over a transaction snapshot.
pub struct AsyncTxnScan {
    inner: Arc<Mutex<TxnIterator>>,
    blocking: BlockingExecutor,
}

impl AsyncTxnScan {
    pub fn try_next(
        &mut self,
    ) -> impl std::future::Future<Output = Result<Option<(Bytes, Bytes)>>> + Send {
        let inner = Arc::clone(&self.inner);
        let blocking = self.blocking.clone();

        async move {
            blocking
                .run_result(move || {
                    let mut inner = inner.lock();
                    if !inner.is_valid() {
                        return Ok(None);
                    }
                    let kv = (
                        Bytes::copy_from_slice(inner.key()),
                        Bytes::from(inner.value().to_vec()),
                    );
                    inner.next()?;

                    Ok(Some(kv))
                })
                .await
        }
    }
}
