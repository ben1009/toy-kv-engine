//! Native async waits for non-serializable parallel point commits.
//!
//! The caller prepares owned entries; v4 buffers are prepared asynchronously,
//! while v7 batch encoding stays on the bounded blocking executor. An owned
//! task finishes admission, durability and publication even when the caller
//! drops its response future. Memtable leases exclude freeze and GC CAS until
//! publication is finished. Runtime cancellation after admission poisons the
//! unknown commit, while a ready commit that a predecessor already made visible
//! remains successful.

use std::sync::Arc;

use anyhow::{Context, Result};
use bytes::Bytes;

use super::{AdmissionGuard, LsmStorageInner};
use crate::mvcc::{BatchEntryKind, LsmMvccInner};

/// Owns an admitted timestamp until async durability and publication take over.
/// V7 returns this guard from the blocking executor so cancellation while
/// awaiting the worker result poisons the sequencer instead of leaking a gap.
struct AdmittedCommit {
    mvcc: Arc<LsmMvccInner>,
    timestamp: u64,
    finished: bool,
}

impl Drop for AdmittedCommit {
    fn drop(&mut self) {
        if !self.finished {
            self.mvcc.cancel_admitted_commit(self.timestamp);
        }
    }
}

/// Holds a write admission guard uniquely on the fast path and promotes it to
/// `Arc<AdmissionGuard>` only when work is offloaded to a blocking executor or
/// retried through a shared path.
pub(crate) enum NativeAdmission {
    Owned(Option<AdmissionGuard>),
    Shared(Arc<AdmissionGuard>),
}

impl NativeAdmission {
    pub(crate) fn new(guard: AdmissionGuard) -> Self {
        Self::Owned(Some(guard))
    }

    pub(crate) fn share(&mut self) -> Arc<AdmissionGuard> {
        match self {
            Self::Owned(slot) => {
                let guard = slot.take().expect("NativeAdmission guard already consumed");
                let shared = Arc::new(guard);
                *self = Self::Shared(Arc::clone(&shared));
                shared
            }
            Self::Shared(shared) => Arc::clone(shared),
        }
    }

    pub(crate) fn into_arc(self) -> Arc<AdmissionGuard> {
        match self {
            Self::Owned(slot) => Arc::new(slot.expect("NativeAdmission guard already consumed")),
            Self::Shared(shared) => shared,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum NativeWriteOrigin {
    PointPut,
    Batch,
}

#[cfg(feature = "bench")]
fn v8_async_point_blocking_mode_enabled() -> bool {
    std::env::var_os("TOYKV_BENCH_V8_ASYNC_POINT_MODE")
        .is_some_and(|value| value == "blocking_point")
}

#[cfg(not(feature = "bench"))]
fn v8_async_point_blocking_mode_enabled() -> bool {
    false
}

fn extract_inline_point_put_entry(
    entries: &[(Bytes, Bytes, BatchEntryKind)],
) -> Result<(Bytes, Bytes)> {
    match entries {
        [(key, value, BatchEntryKind::PutRaw)] => Ok((key.clone(), value.clone())),
        [(key, value, BatchEntryKind::PutPrefixed)]
            if value.first() == Some(&(crate::vlog::KvKind::Inline as u8)) =>
        {
            Ok((key.clone(), value.slice(1..)))
        }
        _ => anyhow::bail!("native V8 async Point Put requires a single inline Put entry"),
    }
}

enum NativeV8PointAttempt {
    Admitted {
        commit: AdmittedCommit,
        data: crate::mvcc::DeferredBatchPublish,
        ticket: Option<u64>,
        lease: super::write_gate::MemtableLease,
        memtable: Arc<crate::mem_table::MemTable>,
    },
    ExclusivePending,
    RetryableOrErr(anyhow::Error, Arc<crate::mem_table::MemTable>),
    FatalErr(anyhow::Error),
    FallbackToLegacy,
}

pub(crate) enum NativeV8BatchAttempt {
    Complete,
    CompleteWithFollowUpError(anyhow::Error),
    ExclusivePending,
    RetryCredit,
    CapacityRetry(anyhow::Error, Arc<crate::mem_table::MemTable>),
    FatalErr(anyhow::Error),
}

impl LsmStorageInner {
    pub(super) fn uses_native_async_writes(&self) -> bool {
        self.selects_parallel_wal_io() && self.mvcc.is_some() && !self.options.serializable
    }

    /// Async V8 source-spool wait shared by Point Put, Batch, Range, and
    /// Transaction paths. Never holds a blocking-pool slot, WAL credit,
    /// preparation permit, or active memtable lease across `.await`.
    pub(crate) async fn wait_for_v8_source_spool_capacity_async(
        self: &Arc<Self>,
        error: anyhow::Error,
        memtable: Arc<crate::mem_table::MemTable>,
        generation: u64,
        allow_lifecycle_closing: bool,
        admission: Option<&Arc<AdmissionGuard>>,
    ) -> Result<()> {
        let Some(v8_owner) = memtable.wal_v8_reservation_owner() else {
            return Err(error);
        };
        let image_owner = v8_owner.image_owner();
        drop(v8_owner);
        drop(memtable);
        let work_generation = image_owner.source_spool_work_generation();
        if !self.state.load().imm_memtables.is_empty() {
            if self
                .background_flush_running
                .load(std::sync::atomic::Ordering::Acquire)
            {
                self.request_background_flush_for_source_spool_pressure();
            } else {
                let flush_inner = Arc::clone(self);
                let flush_owner = Arc::clone(&image_owner);
                let flush_admission = admission.cloned();
                self.blocking
                    .run_result_with_reserved_capacity(move || {
                        let _admission = flush_admission;
                        while !flush_inner.state.load().imm_memtables.is_empty()
                            && !flush_owner.source_spool_generation_changed(generation)
                        {
                            flush_inner.flush_immutable_for_source_spool_pressure()?;
                        }
                        Ok::<_, anyhow::Error>(())
                    })
                    .await
                    .context(
                        "failed to flush an immutable memtable under v8 source-spool pressure",
                    )?;
            }
        }
        if !image_owner.source_spool_generation_changed(generation) {
            if let Some(bg_error) = self.v8_source_spool_background_error() {
                return Err(error.context(bg_error));
            }
            if !self.v8_source_spool_wait_has_releaser(&image_owner) {
                if image_owner.source_spool_generation_changed(generation) {
                    return Ok(());
                }
                if !self
                    .background_flush_running
                    .load(std::sync::atomic::Ordering::Acquire)
                    && !self.state.load().imm_memtables.is_empty()
                {
                    return Ok(());
                }
                return Err(error.context("v8 source-spool capacity is exhausted"));
            }
            if let Err(maint_err) = self.try_queue_pitr_maintenance_after_write()
                && (!allow_lifecycle_closing || self.lifecycle.ensure_open().is_ok())
                && !self.v8_has_active_releaser_without_maintenance(&image_owner)
            {
                return Err(error.context(format!(
                    "failed to queue PITR maintenance under v8 source-spool pressure: {maint_err:#}"
                )));
            }
            let closing = self.lifecycle.close_notify();
            if !image_owner
                .wait_for_source_spool_change_async_while(
                    generation,
                    work_generation,
                    closing,
                    || {
                        self.lifecycle.ensure_open().is_ok()
                            && self.v8_source_spool_background_error().is_none()
                    },
                )
                .await
            {
                if let Some(bg_error) = self.v8_source_spool_background_error() {
                    return Err(error.context(bg_error));
                }
                if self.lifecycle.ensure_open().is_ok() {
                    return Ok(());
                }
                if !allow_lifecycle_closing {
                    self.lifecycle.ensure_open()?;
                }
                #[cfg(target_os = "linux")]
                {
                    let close_inner = Arc::clone(self);
                    let engine = close_inner
                        .weak_engine
                        .get()
                        .and_then(std::sync::Weak::upgrade)
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "engine handle is unavailable for source-spool recovery"
                            )
                        })?;
                    let close_owner = Arc::clone(&image_owner);
                    let quota_reclaimed = self
                        .blocking
                        .run_result_with_reserved_capacity(move || {
                            while !close_inner.state.load().imm_memtables.is_empty() {
                                close_inner
                                    .flush_immutable_for_source_spool_pressure()
                                    .context(
                                        "failed to flush immutable memtables during close-time source-spool recovery",
                                    )?;
                            }
                            engine.reconcile_pitr_obligations_for_source_spool_wait()?;
                            Ok::<_, anyhow::Error>(close_owner.wait_for_source_spool_change_for(
                                generation,
                                std::time::Duration::from_secs(1),
                            ))
                        })
                        .await
                        .context(
                            "failed to reconcile PITR obligations while close drained an admitted transaction",
                        )?;
                    if !quota_reclaimed {
                        return Err(error.context(
                            "source-spool capacity was not reclaimed while close drained the admitted transaction",
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    async fn write_point_put_native_v8_owned(
        self: &Arc<Self>,
        mvcc: &Arc<LsmMvccInner>,
        key: &Bytes,
        prefixed: &Bytes,
        shared_publish_bytes: bool,
        admission: &mut NativeAdmission,
    ) -> Result<bool> {
        let reserved_bytes =
            crate::wal::v8::prepare::PreparedWalV8Batch::<()>::point_put_reserved_bytes(
                key.len(),
                prefixed.len() - 1,
            )?;
        let mut retries = 0;

        loop {
            let snapshot_memtable = self.state.load().memtable.clone();
            let credit = match snapshot_memtable.acquire_v8_async_resource_credit(reserved_bytes) {
                Some(credit_future) => {
                    #[cfg(feature = "bench")]
                    let credit_started = std::time::Instant::now();
                    let credit_result = credit_future.await;
                    #[cfg(feature = "bench")]
                    self.write_profile.record_native_async_credit_wait_ns(
                        credit_started.elapsed().as_nanos() as u64,
                    );
                    match credit_result {
                        Ok(credit) => Some(credit),
                        Err(error)
                            if error
                                .downcast_ref::<crate::wal::v8::parallel::WalV8CoordinatorClosedError>()
                                .is_some() =>
                        {
                            let lease = self.active_memtable_lock.read_async().await;
                            let rotated = !Arc::ptr_eq(&self.state.load().memtable, &snapshot_memtable);
                            drop(lease);
                            if !rotated {
                                return Err(error);
                            }
                            continue;
                        }
                        Err(error) => return Err(error),
                    }
                }
                None => None,
            };
            #[cfg(test)]
            self.pause_native_write(NativeWriteStage::PointCreditAcquired, 0)
                .await;

            #[cfg(feature = "bench")]
            let prep_started = std::time::Instant::now();
            let preparation = mvcc.v8_native_preparation_permit().await?;
            #[cfg(feature = "bench")]
            self.write_profile
                .record_native_preparation_wait_ns(prep_started.elapsed().as_nanos() as u64);

            if credit.is_some() && !Arc::ptr_eq(&self.state.load().memtable, &snapshot_memtable) {
                drop(credit);
                drop(preparation);
                let lease = self.active_memtable_lock.read_async().await;
                drop(lease);
                continue;
            }

            #[cfg(feature = "bench")]
            let started = std::time::Instant::now();
            let attempt = if self.v8_native_direct_tokio_point
                && snapshot_memtable.v8_worker_durability_enabled()
                && let Some(credit) = credit
            {
                let mut preparation = Some(preparation);
                let mut admitted = false;
                let result = mvcc
                    .write_v8_point_direct_tokio(
                        self,
                        &snapshot_memtable,
                        (key.as_ref(), prefixed.as_ref()),
                        credit,
                        admission,
                        || {
                            admitted = true;
                            drop(preparation.take());
                        },
                    )
                    .await;
                match result {
                    Ok(Some(((timestamp, encoded_key, ticket), lease))) => {
                        let commit = AdmittedCommit {
                            mvcc: Arc::clone(mvcc),
                            timestamp,
                            finished: false,
                        };
                        let data = LsmMvccInner::build_deferred_point_publish_bytes(
                            encoded_key,
                            prefixed.clone(),
                            shared_publish_bytes,
                        );
                        NativeV8PointAttempt::Admitted {
                            commit,
                            data,
                            ticket,
                            lease,
                            memtable: snapshot_memtable,
                        }
                    }
                    Ok(None) => {
                        drop(preparation.take());
                        let lease = self.active_memtable_lock.read_async().await;
                        drop(lease);
                        continue;
                    }
                    Err(error) if admitted => NativeV8PointAttempt::FatalErr(error),
                    Err(error) => {
                        drop(preparation.take());
                        NativeV8PointAttempt::RetryableOrErr(error, snapshot_memtable)
                    }
                }
            } else {
                let inner = Arc::clone(self);
                let append_mvcc = Arc::clone(mvcc);
                let append_admission = admission.share();
                let append_key = key.clone();
                let append_value = prefixed.slice(1..);
                self.blocking
                    .run(move || {
                        let _admission = append_admission;
                        // Acquire the memtable read lease without blocking a pool slot
                        // behind an exclusive freeze/rotation so max_blocking == 1
                        // cannot deadlock against maintenance.
                        let Some(lease) = inner.active_memtable_lock.try_read_lease() else {
                            drop(credit);
                            drop(preparation);
                            return NativeV8PointAttempt::ExclusivePending;
                        };
                        let memtable = inner.state.load().memtable.clone();
                        if !memtable.uses_v8_wal()
                            || !memtable.uses_parallel_wal()
                            || !memtable.supports_v8_native_async_point_put()
                        {
                            drop(credit);
                            drop(lease);
                            drop(preparation);
                            return NativeV8PointAttempt::FallbackToLegacy;
                        }
                        if credit.is_some() && !Arc::ptr_eq(&memtable, &snapshot_memtable) {
                            drop(credit);
                            drop(lease);
                            drop(preparation);
                            return NativeV8PointAttempt::ExclusivePending;
                        }

                        let mut preparation = Some(preparation);
                        let mut admitted = false;
                        let published = append_mvcc.write_v8_parallel_wal_only_staged_with_credit(
                            &append_key,
                            &append_value,
                            &memtable,
                            None,
                            credit,
                            |_commit_ts| {
                                admitted = true;
                                // Release the V8 preparation permit immediately
                                // after ordered admission (Stage 2), before Stage 3
                                // encoding and io_uring DATA submission.
                                drop(preparation.take());
                            },
                        );
                        let (commit_ts, encoded_key, prefixed, ticket) = match published {
                            Ok(published) => published,
                            Err(error) => {
                                if admitted {
                                    drop(lease);
                                    return NativeV8PointAttempt::FatalErr(error);
                                }
                                drop(lease);
                                drop(preparation);
                                return NativeV8PointAttempt::RetryableOrErr(error, memtable);
                            }
                        };
                        // Construct AdmittedCommit only after staged WAL submission
                        // returns Ok; Stage 3 Err paths already retired the
                        // reservation via record_wal_append_failure.
                        let commit = AdmittedCommit {
                            mvcc: Arc::clone(&append_mvcc),
                            timestamp: commit_ts,
                            finished: false,
                        };
                        let data = LsmMvccInner::build_deferred_point_publish(
                            encoded_key,
                            prefixed,
                            shared_publish_bytes,
                        );

                        NativeV8PointAttempt::Admitted {
                            commit,
                            data,
                            ticket,
                            lease,
                            memtable,
                        }
                    })
                    .await
            };
            #[cfg(feature = "bench")]
            self.write_profile
                .record_mvcc_wal_only_ns(started.elapsed().as_nanos() as u64);

            let (mut commit, data, ticket, lease, memtable) = match attempt {
                NativeV8PointAttempt::Admitted {
                    commit,
                    data,
                    ticket,
                    lease,
                    memtable,
                } => (commit, data, ticket, lease, memtable),
                NativeV8PointAttempt::ExclusivePending => {
                    #[cfg(test)]
                    self.v8_exclusive_pending_retries
                        .fetch_add(1, std::sync::atomic::Ordering::Release);
                    let lease = self.active_memtable_lock.read_async().await;
                    drop(lease);
                    continue;
                }
                NativeV8PointAttempt::FallbackToLegacy => return Ok(false),
                NativeV8PointAttempt::FatalErr(error) => return Err(error),
                NativeV8PointAttempt::RetryableOrErr(error, memtable) => {
                    if let Some(generation) =
                        crate::wal::Wal::v7_source_spool_wait_generation(&error)
                        && memtable.wal_v8_reservation_owner().is_some()
                    {
                        self.wait_for_v8_source_spool_capacity_async(
                            error,
                            memtable,
                            generation,
                            false,
                            Some(&admission.share()),
                        )
                        .await?;
                        continue;
                    }
                    let v7_capacity = crate::wal::Wal::is_v7_capacity_retry_error(&error);
                    let source_spool =
                        crate::wal::Wal::v7_source_spool_wait_generation(&error).is_some();
                    if !source_spool
                        && !v7_capacity
                        && !crate::wal::Wal::is_retryable_full_error(&error)
                    {
                        return Err(error);
                    }
                    #[cfg(test)]
                    if v7_capacity {
                        self.pause_native_write(NativeWriteStage::CapacityRetry, 0)
                            .await;
                    }
                    retries = if v7_capacity && memtable.uses_v8_wal() {
                        self.wait_or_run_v8_rotation_singleflight_async(
                            error,
                            memtable,
                            retries,
                            true,
                            admission.share(),
                        )
                        .await?
                    } else {
                        let inner = Arc::clone(self);
                        let rotation_admission = admission.share();
                        self.blocking
                            .run_result_with_reserved_capacity(move || {
                                let _admission = rotation_admission;
                                inner.retry_after_capacity_error_admitted(
                                    error,
                                    &memtable,
                                    &mut retries,
                                )?;

                                Ok::<_, anyhow::Error>(retries)
                            })
                            .await?
                    };
                    continue;
                }
            };

            let timestamp = commit.timestamp;
            #[cfg(test)]
            self.pause_native_write(NativeWriteStage::Admitted, timestamp)
                .await;
            memtable.commit_wal_ticket_async(ticket).await?;
            #[cfg(test)]
            self.pause_native_write(NativeWriteStage::Durable, timestamp)
                .await;
            Self::publish_deferred_batch_or_poison(&memtable, data, &commit.mvcc, timestamp)?;
            #[cfg(feature = "bench")]
            let publish_ts_probe = memtable
                .write_profile()
                .begin_stage_probe_async(crate::mem_table::ProducerStageProbe::MvccPublishCommitTs);
            let publish_ts_result = commit.mvcc.publish_commit_ts_async(timestamp).await;
            #[cfg(feature = "bench")]
            if let Some(token) = publish_ts_probe {
                memtable.write_profile().finish_stage_probe_async(token);
            }
            publish_ts_result?;
            commit.finished = true;
            drop(commit);
            drop(lease);

            #[cfg(feature = "bench")]
            self.write_profile.record_async_point_native();
            self.try_queue_pitr_maintenance_after_write()?;

            return Ok(true);
        }
    }

    #[cfg(test)]
    pub(super) async fn write_entries_native(
        self: &Arc<Self>,
        entries: Vec<(Bytes, Bytes, BatchEntryKind)>,
        shared_publish_bytes: bool,
        admission: AdmissionGuard,
    ) -> Result<()> {
        self.write_entries_native_with_origin(
            entries,
            shared_publish_bytes,
            admission,
            NativeWriteOrigin::Batch,
        )
        .await
    }

    pub(super) async fn write_point_put_native_owned(
        self: &Arc<Self>,
        key: Bytes,
        prefixed: Bytes,
        shared_publish_bytes: bool,
        admission: AdmissionGuard,
    ) -> Result<()> {
        let mut admission = NativeAdmission::new(admission);
        let mvcc = self.mvcc.as_ref().context("native writes require MVCC")?;
        if !v8_async_point_blocking_mode_enabled() {
            let mut retries = 0;
            loop {
                let snapshot_memtable = self.state.load().memtable.clone();
                if !snapshot_memtable.is_v8_multi_lane() {
                    break;
                }
                let lease = self.active_memtable_lock.read_async().await;
                let memtable = self.state.load().memtable.clone();
                if !memtable.is_v8_multi_lane() {
                    drop(lease);
                    break;
                }
                match mvcc
                    .write_v8_multi_lane_point_async(&key, prefixed.clone(), &memtable)
                    .await
                {
                    Ok(_) => return Ok(()),
                    Err(error) => {
                        drop(lease);
                        let needs_rotation = crate::wal::Wal::v7_capacity_failure(&error)
                            == Some(crate::wal::WalV7CapacityFailure::SegmentRotation)
                            || crate::wal::Wal::is_retryable_full_error(&error);
                        if !needs_rotation {
                            match self
                                .wait_for_active_multi_lane_rotation_async(
                                    error,
                                    &memtable,
                                    &mut retries,
                                )
                                .await
                            {
                                super::MultiLaneBarrierWait::Retry => continue,
                                super::MultiLaneBarrierWait::Propagate(error) => return Err(error),
                            }
                        }
                        retries = self
                            .wait_or_run_v8_rotation_singleflight_async(
                                error,
                                memtable,
                                retries,
                                true,
                                admission.share(),
                            )
                            .await?;
                    }
                }
            }
            let snapshot_memtable = self.state.load().memtable.clone();
            if snapshot_memtable.uses_v8_wal()
                && snapshot_memtable.uses_parallel_wal()
                && snapshot_memtable.supports_v8_native_async_point_put()
                && self
                    .write_point_put_native_v8_owned(
                        mvcc,
                        &key,
                        &prefixed,
                        shared_publish_bytes,
                        &mut admission,
                    )
                    .await?
            {
                return Ok(());
            }
        }
        self.write_entries_native_with_origin_admission(
            vec![(key, prefixed, BatchEntryKind::PutPrefixed)],
            shared_publish_bytes,
            admission.into_arc(),
            NativeWriteOrigin::PointPut,
        )
        .await
    }

    pub(super) async fn write_entries_native_with_origin(
        self: &Arc<Self>,
        entries: Vec<(Bytes, Bytes, BatchEntryKind)>,
        shared_publish_bytes: bool,
        admission: AdmissionGuard,
        origin: NativeWriteOrigin,
    ) -> Result<()> {
        self.write_entries_native_with_origin_admission(
            entries,
            shared_publish_bytes,
            Arc::new(admission),
            origin,
        )
        .await
    }

    async fn write_entries_native_with_origin_admission(
        self: &Arc<Self>,
        entries: Vec<(Bytes, Bytes, BatchEntryKind)>,
        shared_publish_bytes: bool,
        admission: Arc<AdmissionGuard>,
        origin: NativeWriteOrigin,
    ) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mvcc = self.mvcc.as_ref().context("native writes require MVCC")?;
        if origin == NativeWriteOrigin::PointPut && !v8_async_point_blocking_mode_enabled() {
            let snapshot_memtable = self.state.load().memtable.clone();
            if snapshot_memtable.uses_v8_wal()
                && snapshot_memtable.uses_parallel_wal()
                && snapshot_memtable.supports_v8_native_async_point_put()
            {
                let (key, value) = extract_inline_point_put_entry(&entries)?;
                let mut prefixed_buf = Vec::with_capacity(1 + value.len());
                prefixed_buf.push(crate::vlog::KvKind::Inline as u8);
                prefixed_buf.extend_from_slice(&value);
                let prefixed = Bytes::from(prefixed_buf);
                let mut native_admission = NativeAdmission::Shared(Arc::clone(&admission));
                if self
                    .write_point_put_native_v8_owned(
                        mvcc,
                        &key,
                        &prefixed,
                        shared_publish_bytes,
                        &mut native_admission,
                    )
                    .await?
                {
                    return Ok(());
                }
            }
        }
        let mut encoded_size = None;
        let mut retries = 0;

        loop {
            // Queue native preparers fairly. Unrestricted try-lock retries
            // repeatedly discard prepared buffers and can starve individual
            // tasks, even when aggregate throughput is high.
            #[cfg(feature = "bench")]
            let prep_started = std::time::Instant::now();
            let preparation = mvcc.native_preparation_permit().await?;
            #[cfg(feature = "bench")]
            self.write_profile
                .record_native_preparation_wait_ns(prep_started.elapsed().as_nanos() as u64);
            let lease = self.active_memtable_lock.read_async().await;
            let memtable = self.state.load().memtable.clone();
            if memtable.uses_v8_wal() {
                drop(lease);
                drop(preparation);
                if origin == NativeWriteOrigin::PointPut
                    && !v8_async_point_blocking_mode_enabled()
                    && memtable.uses_parallel_wal()
                    && memtable.supports_v8_native_async_point_put()
                {
                    let (key, value) = extract_inline_point_put_entry(&entries)?;
                    let mut prefixed_buf = Vec::with_capacity(1 + value.len());
                    prefixed_buf.push(crate::vlog::KvKind::Inline as u8);
                    prefixed_buf.extend_from_slice(&value);
                    let prefixed = Bytes::from(prefixed_buf);
                    let mut native_admission = NativeAdmission::Shared(Arc::clone(&admission));
                    if self
                        .write_point_put_native_v8_owned(
                            mvcc,
                            &key,
                            &prefixed,
                            shared_publish_bytes,
                            &mut native_admission,
                        )
                        .await?
                    {
                        return Ok(());
                    }
                    continue;
                }
                let inner = Arc::clone(self);
                if origin == NativeWriteOrigin::PointPut
                    && memtable.uses_parallel_wal()
                    && v8_async_point_blocking_mode_enabled()
                {
                    let (key, value) = extract_inline_point_put_entry(&entries)?;
                    #[cfg(feature = "bench")]
                    self.write_profile.record_async_point_blocking_point();
                    return self
                        .blocking
                        .run_result(move || {
                            let _admission = admission;

                            inner.put_admitted(&key, &value)
                        })
                        .await;
                }
                #[cfg(feature = "bench")]
                if origin == NativeWriteOrigin::PointPut {
                    self.write_profile.record_async_point_blocking_batch();
                }
                let reserved_bytes = if memtable.uses_parallel_wal() {
                    Some(
                        crate::wal::v8::prepare::PreparedWalV8Batch::<()>::batch_upper_bound_reserved_bytes(
                            &entries,
                        )?,
                    )
                } else {
                    None
                };
                let mut v8_batch_retries = 0;
                loop {
                    let snapshot_memtable = self.state.load().memtable.clone();
                    if !snapshot_memtable.uses_v8_wal() {
                        break;
                    }
                    let credit = if let Some(reserved_bytes) = reserved_bytes {
                        match snapshot_memtable.acquire_v8_async_resource_credit(reserved_bytes) {
                            Some(credit_future) => {
                                #[cfg(feature = "bench")]
                                let credit_started = std::time::Instant::now();
                                let credit_result = credit_future.await;
                                #[cfg(feature = "bench")]
                                self.write_profile.record_native_async_credit_wait_ns(
                                    credit_started.elapsed().as_nanos() as u64,
                                );
                                match credit_result {
                                    Ok(credit) => Some(credit),
                                    Err(error)
                                        if error
                                            .downcast_ref::<crate::wal::v8::parallel::WalV8CoordinatorClosedError>(
                                            )
                                            .is_some() =>
                                    {
                                        let lease = self.active_memtable_lock.read_async().await;
                                        let rotated = !Arc::ptr_eq(
                                            &self.state.load().memtable,
                                            &snapshot_memtable,
                                        );
                                        drop(lease);
                                        if !rotated {
                                            return Err(error);
                                        }
                                        continue;
                                    }
                                    Err(error) => return Err(error),
                                }
                            }
                            None => None,
                        }
                    } else {
                        None
                    };
                    #[cfg(test)]
                    self.pause_native_write(NativeWriteStage::BatchCreditAcquired, 0)
                        .await;
                    let inner = Arc::clone(self);
                    let batch_entries = entries.clone();
                    let batch_admission = Arc::clone(&admission);
                    let attempt = self
                        .blocking
                        .run(move || {
                            let _admission = batch_admission;
                            inner.mvcc_write_batch_single_attempt_with_v8_credit(
                                &batch_entries,
                                &snapshot_memtable,
                                credit,
                            )
                        })
                        .await;
                    match attempt {
                        NativeV8BatchAttempt::Complete => return Ok(()),
                        NativeV8BatchAttempt::CompleteWithFollowUpError(error) => {
                            return Err(error);
                        }
                        NativeV8BatchAttempt::ExclusivePending => {
                            let lease = self.active_memtable_lock.read_async().await;
                            drop(lease);
                            continue;
                        }
                        NativeV8BatchAttempt::RetryCredit => continue,
                        NativeV8BatchAttempt::CapacityRetry(error, err_memtable) => {
                            if let Some(generation) =
                                crate::wal::Wal::v7_source_spool_wait_generation(&error)
                                && err_memtable.wal_v8_reservation_owner().is_some()
                            {
                                self.wait_for_v8_source_spool_capacity_async(
                                    error,
                                    err_memtable,
                                    generation,
                                    false,
                                    Some(&admission),
                                )
                                .await?;
                                continue;
                            }
                            let inner = Arc::clone(self);
                            let rotation_admission = Arc::clone(&admission);
                            v8_batch_retries = self
                                .blocking
                                .run_result_with_reserved_capacity(move || {
                                    let _admission = rotation_admission;
                                    inner.retry_after_capacity_error_admitted(
                                        error,
                                        &err_memtable,
                                        &mut v8_batch_retries,
                                    )?;
                                    Ok::<_, anyhow::Error>(v8_batch_retries)
                                })
                                .await?;
                            continue;
                        }
                        NativeV8BatchAttempt::FatalErr(error) => return Err(error),
                    }
                }
                continue;
            }
            if !memtable.uses_parallel_wal()
                || (memtable.uses_pitr_batch_wal() && !memtable.uses_v7_wal())
            {
                // v5/v6 use their blocking Leader barrier; v7 Leader also has
                // no async durability waiter. V7 Parallel uses the common
                // async completion path below, with canonical preparation and
                // resource admission on the bounded blocking executor before
                // the MVCC write lock is acquired.
                drop(lease);
                drop(preparation);
                let inner = Arc::clone(self);
                #[cfg(feature = "bench")]
                if origin == NativeWriteOrigin::PointPut {
                    self.write_profile.record_async_point_blocking_batch();
                }
                return self
                    .blocking
                    .run_result(move || {
                        let _admission = admission;

                        inner.mvcc_write_batch(&entries)
                    })
                    .await;
            }
            #[cfg(feature = "bench")]
            let started = std::time::Instant::now();
            let result = if memtable.uses_v7_wal() {
                let append_mvcc = Arc::clone(mvcc);
                let append_memtable = Arc::clone(&memtable);
                let append_entries = entries.clone();
                let append_admission = Arc::clone(&admission);
                self.blocking
                    .run_result(move || {
                        let _admission = append_admission;

                        append_mvcc
                            .write_batch_wal_only_native(
                                &append_entries,
                                &append_memtable,
                                shared_publish_bytes,
                            )
                            .map(|(timestamp, data, ticket)| {
                                (
                                    AdmittedCommit {
                                        mvcc: Arc::clone(&append_mvcc),
                                        timestamp,
                                        finished: false,
                                    },
                                    data,
                                    ticket,
                                )
                            })
                    })
                    .await
                    .map(Some)
            } else {
                let entries_size = match encoded_size {
                    Some(size) => size,
                    None => {
                        let size = LsmMvccInner::point_batch_wal_size(&entries)?;
                        encoded_size = Some(size);
                        size
                    }
                };
                let buffer = memtable.prepare_wal_buffer_async(entries_size).await?;
                mvcc.write_batch_wal_only_prepared(
                    &entries,
                    &memtable,
                    shared_publish_bytes,
                    buffer,
                )
                .map(|prepared| {
                    prepared.map(|(timestamp, data, ticket)| {
                        (
                            AdmittedCommit {
                                mvcc: Arc::clone(mvcc),
                                timestamp,
                                finished: false,
                            },
                            data,
                            ticket,
                        )
                    })
                })
            };
            #[cfg(feature = "bench")]
            self.write_profile
                .record_mvcc_wal_only_ns(started.elapsed().as_nanos() as u64);

            let (mut commit, data, ticket) = match result {
                Ok(Some(prepared)) => {
                    drop(preparation);
                    prepared
                }
                Ok(None) => {
                    drop(preparation);
                    drop(lease);
                    tokio::task::yield_now().await;
                    continue;
                }
                Err(error) => {
                    drop(lease);
                    if let Some(generation) =
                        crate::wal::Wal::v7_source_spool_wait_generation(&error)
                    {
                        if memtable.uses_v8_wal() {
                            let inner = Arc::clone(self);
                            let retry_admission = Arc::clone(&admission);
                            retries = self
                                .blocking
                                .run_result(move || {
                                    let _admission = retry_admission;
                                    let _preparation = preparation;
                                    inner.retry_after_capacity_error_admitted(
                                        error,
                                        &memtable,
                                        &mut retries,
                                    )?;

                                    Ok::<_, anyhow::Error>(retries)
                                })
                                .await?;
                            continue;
                        }
                        drop(preparation);
                        let owner = memtable
                            .wal_v7_reservation_owner()
                            .context("v7 source-spool rejection has no reservation owner")?;
                        let work_generation = owner.source_spool_work_generation();
                        let flush_inner = Arc::clone(self);
                        let flush_admission = Arc::clone(&admission);
                        self.blocking
                            .run_result_with_reserved_capacity(move || {
                                let _admission = flush_admission;

                                flush_inner.flush_immutable_for_source_spool_pressure()
                            })
                            .await
                            .context(
                                "failed to dispatch immutable flush under v7 source-spool pressure",
                            )?;
                        if self.lifecycle.ensure_open().is_ok()
                            && !owner.source_spool_generation_changed(generation)
                        {
                            let reclaim_inner = Arc::clone(self);
                            let reclaim_owner = Arc::clone(&owner);
                            let reclaim_result = self
                                .blocking
                                .run_result_with_reserved_capacity(move || {
                                    reclaim_inner.reclaim_active_source_spool_for_pressure(
                                        &reclaim_owner,
                                        generation,
                                    )
                                })
                                .await;
                            let reclaimed = match reclaim_result {
                                Ok(reclaimed) => reclaimed,
                                Err(maintenance_error) => {
                                    return Err(error.context(format!(
                                        "PITR maintenance under v7 source-spool pressure failed: {maintenance_error:#}"
                                    )));
                                }
                            };
                            if reclaimed && !owner.source_spool_generation_changed(generation) {
                                return Err(error.context(
                                    "PITR maintenance completed without releasing v7 source-spool capacity",
                                ));
                            }
                            if !owner.source_spool_generation_changed(generation)
                                && !self.source_spool_wait_has_releaser(&owner)
                            {
                                return Err(error.context(
                                    "v7 source-spool capacity is exhausted and no active WAL, immutable source, archive obligation, or in-flight preparation can release it",
                                ));
                            }
                        }
                        let closing = self.lifecycle.close_notify();
                        if !owner
                            .wait_for_source_spool_change_async_while(
                                generation,
                                work_generation,
                                closing,
                                || self.lifecycle.ensure_open().is_ok(),
                            )
                            .await
                        {
                            self.lifecycle.ensure_open()?;
                        }
                        continue;
                    }
                    let v7_capacity = crate::wal::Wal::is_v7_capacity_retry_error(&error);
                    if !v7_capacity && !crate::wal::Wal::is_retryable_full_error(&error) {
                        drop(preparation);
                        return Err(error);
                    }
                    #[cfg(test)]
                    if v7_capacity {
                        self.pause_native_write(NativeWriteStage::CapacityRetry, 0)
                            .await;
                    }
                    let inner = Arc::clone(self);
                    let rotation_admission = Arc::clone(&admission);
                    retries = self
                        .blocking
                        .run_result(move || {
                            let _admission = rotation_admission;
                            // Keep the native preparation permit through rotation.
                            // The current single-permit semaphore leaves queued
                            // preparers without active-memtable leases while the
                            // exclusive freeze runs.
                            let _preparation = preparation;
                            inner.retry_after_capacity_error_admitted(
                                error,
                                &memtable,
                                &mut retries,
                            )?;

                            Ok::<_, anyhow::Error>(retries)
                        })
                        .await?;
                    continue;
                }
            };

            let timestamp = commit.timestamp;
            #[cfg(test)]
            self.pause_native_write(NativeWriteStage::Admitted, timestamp)
                .await;
            memtable.commit_wal_ticket_async(ticket).await?;
            #[cfg(test)]
            self.pause_native_write(NativeWriteStage::Durable, timestamp)
                .await;
            Self::publish_deferred_batch_or_poison(&memtable, data, &commit.mvcc, timestamp)?;
            #[cfg(feature = "bench")]
            let publish_ts_probe = memtable
                .write_profile()
                .begin_stage_probe_async(crate::mem_table::ProducerStageProbe::MvccPublishCommitTs);
            let publish_ts_result = commit.mvcc.publish_commit_ts_async(timestamp).await;
            #[cfg(feature = "bench")]
            if let Some(token) = publish_ts_probe {
                memtable.write_profile().finish_stage_probe_async(token);
            }
            publish_ts_result?;
            commit.finished = true;
            drop(commit);
            drop(lease);

            // PITR uses this hook to start/check active-segment maintenance after
            // every write. Ordinary WALs only need a freeze check at the size threshold.
            if memtable.uses_pitr_batch_wal()
                || self.state.load().memtable.approximate_size() >= self.options.target_sst_size
            {
                let inner = Arc::clone(self);
                return self
                    .blocking
                    .run_result(move || {
                        let _admission = admission;

                        inner.try_freeze_memtable()
                    })
                    .await;
            }

            return Ok(());
        }
    }

    pub(super) async fn write_ranges_native_v8(
        self: &Arc<Self>,
        ranges: Vec<(Bytes, Bytes)>,
        admission: AdmissionGuard,
    ) -> Result<()> {
        let admission = Arc::new(admission);
        if ranges.is_empty() {
            return Ok(());
        }
        let reserved_bytes =
            crate::wal::v8::prepare::PreparedWalV8Batch::<()>::range_batch_upper_bound_reserved_bytes(
                &ranges,
            )?;
        let mut v8_range_retries = 0;

        loop {
            let snapshot_memtable = self.state.load().memtable.clone();
            if !snapshot_memtable.uses_v8_wal() {
                let inner = Arc::clone(self);
                let batch: Vec<super::WriteBatchRecord<Vec<u8>>> = ranges
                    .iter()
                    .map(|(start, end)| {
                        super::WriteBatchRecord::DelRange(start.to_vec(), end.to_vec())
                    })
                    .collect();
                return self
                    .blocking
                    .run_result(move || {
                        let _admission = admission;

                        inner.write_batch(&batch)
                    })
                    .await;
            }
            let credit = match snapshot_memtable.acquire_v8_async_resource_credit(reserved_bytes) {
                Some(credit_future) => {
                    #[cfg(feature = "bench")]
                    let credit_started = std::time::Instant::now();
                    let credit_result = credit_future.await;
                    #[cfg(feature = "bench")]
                    self.write_profile.record_native_async_credit_wait_ns(
                        credit_started.elapsed().as_nanos() as u64,
                    );
                    match credit_result {
                        Ok(credit) => Some(credit),
                        Err(error)
                            if error
                                .downcast_ref::<crate::wal::v8::parallel::WalV8CoordinatorClosedError>()
                                .is_some() =>
                        {
                            let lease = self.active_memtable_lock.read_async().await;
                            let rotated = !Arc::ptr_eq(&self.state.load().memtable, &snapshot_memtable);
                            drop(lease);
                            if !rotated {
                                return Err(error);
                            }
                            continue;
                        }
                        Err(error) => return Err(error),
                    }
                }
                None => None,
            };
            let inner = Arc::clone(self);
            let range_entries = ranges.clone();
            let range_admission = Arc::clone(&admission);
            let attempt = self
                .blocking
                .run(move || {
                    let _admission = range_admission;
                    inner.mvcc_write_range_batch_single_attempt_with_v8_credit(
                        &range_entries,
                        &snapshot_memtable,
                        credit,
                    )
                })
                .await;
            match attempt {
                NativeV8BatchAttempt::Complete => return Ok(()),
                NativeV8BatchAttempt::CompleteWithFollowUpError(error) => return Err(error),
                NativeV8BatchAttempt::ExclusivePending => {
                    let lease = self.active_memtable_lock.read_async().await;
                    drop(lease);
                    continue;
                }
                NativeV8BatchAttempt::RetryCredit => continue,
                NativeV8BatchAttempt::CapacityRetry(error, err_memtable) => {
                    if let Some(generation) =
                        crate::wal::Wal::v7_source_spool_wait_generation(&error)
                        && err_memtable.wal_v8_reservation_owner().is_some()
                    {
                        self.wait_for_v8_source_spool_capacity_async(
                            error,
                            err_memtable,
                            generation,
                            false,
                            Some(&admission),
                        )
                        .await?;
                        continue;
                    }
                    let inner = Arc::clone(self);
                    let rotation_admission = Arc::clone(&admission);
                    v8_range_retries = self
                        .blocking
                        .run_result_with_reserved_capacity(move || {
                            let _admission = rotation_admission;
                            inner.retry_after_capacity_error_admitted(
                                error,
                                &err_memtable,
                                &mut v8_range_retries,
                            )?;
                            Ok::<_, anyhow::Error>(v8_range_retries)
                        })
                        .await?;
                    continue;
                }
                NativeV8BatchAttempt::FatalErr(error) => return Err(error),
            }
        }
    }

    /// Write v7 Parallel range tombstones with asynchronous durability and
    /// ordered publication. Range payload preparation and WAL admission stay
    /// on the bounded blocking executor; the async task owns the commit through
    /// publication if its caller cancels.
    pub(super) async fn write_ranges_native(
        self: &Arc<Self>,
        mut ranges: Vec<(Bytes, Bytes)>,
        admission: AdmissionGuard,
        mut range_preparation_reservation: crate::wal::v7::admission::WalV7OwnedPreparationReservation,
    ) -> Result<()> {
        let admission = Arc::new(admission);
        if ranges.is_empty() {
            return Ok(());
        }
        let mvcc = self
            .mvcc
            .as_ref()
            .context("native range writes require MVCC")?;
        let mut retries = 0;

        loop {
            let preparation = mvcc.native_preparation_permit().await?;
            let lease = self.active_memtable_lock.read_async().await;
            let memtable = self.state.load().memtable.clone();
            if !memtable.uses_v7_wal() || !memtable.uses_parallel_wal() {
                drop(lease);
                drop(preparation);
                let inner = Arc::clone(self);
                let mut batch = Vec::with_capacity(ranges.len());
                for (start, end) in &ranges {
                    batch.push(super::WriteBatchRecord::DelRange(
                        start.clone(),
                        end.clone(),
                    ));
                }
                return self
                    .blocking
                    .run_result(move || {
                        let _admission = admission;

                        inner.write_batch(&batch)
                    })
                    .await;
            }

            #[cfg(feature = "bench")]
            let started = std::time::Instant::now();
            let append_mvcc = Arc::clone(mvcc);
            let append_memtable = Arc::clone(&memtable);
            let append_admission = Arc::clone(&admission);
            let (
                result,
                returned_ranges,
                returned_reservation,
                lease,
                returned_admission,
                preparation,
            ) = self
                .blocking
                .run(move || {
                    let result = append_mvcc
                        .write_range_batch_wal_only_native(&ranges, &append_memtable)
                        .map(|prepared| {
                            prepared.map(|(timestamp, ticket)| {
                                (
                                    AdmittedCommit {
                                        mvcc: Arc::clone(&append_mvcc),
                                        timestamp,
                                        finished: false,
                                    },
                                    timestamp,
                                    ticket,
                                )
                            })
                        });

                    // Keep commit poisoning first, then release its buffers,
                    // memtable lease, and lifecycle admission if the async
                    // waiter disappears before receiving this result.
                    (
                        result,
                        ranges,
                        range_preparation_reservation,
                        lease,
                        append_admission,
                        preparation,
                    )
                })
                .await;
            ranges = returned_ranges;
            range_preparation_reservation = returned_reservation;
            drop(returned_admission);
            #[cfg(feature = "bench")]
            self.write_profile
                .record_mvcc_wal_only_ns(started.elapsed().as_nanos() as u64);

            let (mut commit, timestamp, ticket) = match result {
                Ok(Some(prepared)) => {
                    drop(preparation);
                    prepared
                }
                Ok(None) => {
                    drop(preparation);
                    drop(lease);
                    tokio::task::yield_now().await;
                    continue;
                }
                Err(error) => {
                    drop(lease);
                    if let Some(generation) =
                        crate::wal::Wal::v7_source_spool_wait_generation(&error)
                    {
                        drop(preparation);
                        let owner = memtable
                            .wal_v7_reservation_owner()
                            .context("v7 source-spool rejection has no reservation owner")?;
                        let work_generation = owner.source_spool_work_generation();
                        let flush_inner = Arc::clone(self);
                        let flush_admission = Arc::clone(&admission);
                        self.blocking
                            .run_result_with_reserved_capacity(move || {
                                let _admission = flush_admission;

                                flush_inner.flush_immutable_for_source_spool_pressure()
                            })
                            .await
                            .context(
                                "failed to dispatch immutable flush under v7 source-spool pressure",
                            )?;
                        if self.lifecycle.ensure_open().is_ok()
                            && !owner.source_spool_generation_changed(generation)
                        {
                            let reclaim_inner = Arc::clone(self);
                            let reclaim_owner = Arc::clone(&owner);
                            let reclaim_result = self
                                .blocking
                                .run_result_with_reserved_capacity(move || {
                                    reclaim_inner.reclaim_active_source_spool_for_pressure(
                                        &reclaim_owner,
                                        generation,
                                    )
                                })
                                .await;
                            let reclaimed = match reclaim_result {
                                Ok(reclaimed) => reclaimed,
                                Err(maintenance_error) => {
                                    return Err(error.context(format!(
                                        "PITR maintenance under v7 source-spool pressure failed: {maintenance_error:#}"
                                    )));
                                }
                            };
                            if reclaimed && !owner.source_spool_generation_changed(generation) {
                                return Err(error.context(
                                    "PITR maintenance completed without releasing v7 source-spool capacity",
                                ));
                            }
                            if !owner.source_spool_generation_changed(generation)
                                && !self.source_spool_wait_has_releaser(&owner)
                            {
                                return Err(error.context(
                                    "v7 source-spool capacity is exhausted and no active WAL, immutable source, archive obligation, or in-flight preparation can release it",
                                ));
                            }
                        }
                        let closing = self.lifecycle.close_notify();
                        if !owner
                            .wait_for_source_spool_change_async_while(
                                generation,
                                work_generation,
                                closing,
                                || self.lifecycle.ensure_open().is_ok(),
                            )
                            .await
                        {
                            self.lifecycle.ensure_open()?;
                        }
                        continue;
                    }
                    let v7_capacity = crate::wal::Wal::is_v7_capacity_retry_error(&error);
                    if !v7_capacity && !crate::wal::Wal::is_retryable_full_error(&error) {
                        drop(preparation);
                        return Err(error);
                    }
                    #[cfg(test)]
                    if v7_capacity {
                        self.pause_native_write(NativeWriteStage::CapacityRetry, 0)
                            .await;
                    }
                    let inner = Arc::clone(self);
                    let rotation_admission = Arc::clone(&admission);
                    retries = self
                        .blocking
                        .run_result(move || {
                            let _admission = rotation_admission;
                            // Keep the native preparation permit through rotation so
                            // queued writers cannot lease the source memtable before
                            // the exclusive freeze has installed its successor.
                            let _preparation = preparation;
                            inner.retry_after_capacity_error_admitted(
                                error,
                                &memtable,
                                &mut retries,
                            )?;

                            Ok::<_, anyhow::Error>(retries)
                        })
                        .await?;
                    continue;
                }
            };

            #[cfg(test)]
            self.pause_native_write(NativeWriteStage::Admitted, timestamp)
                .await;
            memtable.commit_wal_ticket_async(ticket).await?;
            #[cfg(test)]
            self.pause_native_write(NativeWriteStage::Durable, timestamp)
                .await;
            Self::publish_range_tombstones_or_poison(
                &memtable,
                ranges
                    .iter()
                    .map(|(start, end)| (start.as_ref(), end.as_ref())),
                timestamp,
                mvcc,
            )?;
            mvcc.publish_commit_ts_async(timestamp).await?;
            commit.finished = true;
            drop(commit);
            drop(lease);
            drop(ranges);
            drop(range_preparation_reservation);

            let inner = Arc::clone(self);
            return self
                .blocking
                .run_result(move || {
                    let _admission = admission;

                    inner.try_freeze_memtable()
                })
                .await;
        }
    }
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum NativeWriteStage {
    BeforeWalAdmission,
    PointCreditAcquired,
    BatchCreditAcquired,
    Admitted,
    Durable,
    CapacityRetry,
}

#[cfg(test)]
pub(crate) struct NativeWritePause {
    pub(crate) stage: NativeWriteStage,
    pub(crate) reached: tokio::sync::Notify,
    pub(crate) release: tokio::sync::Notify,
    pub(crate) timestamp: std::sync::atomic::AtomicU64,
    fired: std::sync::atomic::AtomicBool,
    blocking_release: (std::sync::Mutex<bool>, std::sync::Condvar),
}

#[cfg(test)]
impl NativeWritePause {
    pub(crate) fn new(stage: NativeWriteStage) -> Arc<Self> {
        Arc::new(Self {
            stage,
            reached: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            timestamp: std::sync::atomic::AtomicU64::new(0),
            fired: std::sync::atomic::AtomicBool::new(false),
            blocking_release: (std::sync::Mutex::new(false), std::sync::Condvar::new()),
        })
    }

    pub(crate) fn release_blocking(&self) {
        let (released, condition) = &self.blocking_release;
        *released.lock().unwrap() = true;
        condition.notify_one();
    }

    fn wait_for_blocking_release(&self) {
        let (released, condition) = &self.blocking_release;
        let mut released = released.lock().unwrap();

        while !*released {
            released = condition.wait(released).unwrap();
        }
    }
}

#[cfg(test)]
impl LsmStorageInner {
    pub(crate) async fn pause_native_write(&self, stage: NativeWriteStage, timestamp: u64) {
        let pause = self.native_write_pause.lock().clone();

        if let Some(pause) = pause
            && pause.stage == stage
            && !pause.fired.swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            pause
                .timestamp
                .store(timestamp, std::sync::atomic::Ordering::Release);
            pause.reached.notify_one();
            pause.release.notified().await;
        }
    }

    pub(crate) fn pause_native_write_blocking(&self, stage: NativeWriteStage, timestamp: u64) {
        let pause = self.native_write_pause.lock().clone();

        if let Some(pause) = pause
            && pause.stage == stage
            && !pause.fired.swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            pause
                .timestamp
                .store(timestamp, std::sync::atomic::Ordering::Release);
            pause.reached.notify_one();
            pause.wait_for_blocking_release();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::atomic::Ordering, time::Duration};

    use crate::{
        compact::CompactionOptions,
        lsm_storage::{KvEngine, LsmStorageOptions, WriteBatchRecord},
        wal::WalIoMode,
    };

    fn options() -> LsmStorageOptions {
        LsmStorageOptions {
            enable_wal: true,
            target_sst_size: 1 << 30,
            compaction_options: CompactionOptions::NoCompaction,
            ..LsmStorageOptions::default_for_test()
        }
    }

    fn open(path: &std::path::Path) -> Arc<KvEngine> {
        KvEngine::open_with_wal_io_mode(path, options(), WalIoMode::Parallel).unwrap()
    }

    async fn until(mut condition: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !condition() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("condition must become true");
    }

    #[test]
    fn dropped_worker_admission_poisons_the_commit_sequencer() {
        let mvcc = Arc::new(LsmMvccInner::new(0));
        let timestamp = mvcc.reserve_commit_ts().unwrap();
        drop(AdmittedCommit {
            mvcc: Arc::clone(&mvcc),
            timestamp,
            finished: false,
        });

        assert!(mvcc.reserve_commit_ts().is_err());
        assert_eq!(mvcc.latest_commit_ts(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_moved_engine_point_writes_recover() {
        let directory = tempfile::tempdir().unwrap();
        let engine = Arc::try_unwrap(open(directory.path()))
            .ok()
            .expect("engine has one public owner");
        engine
            .put_async(b"point", b"before")
            .await
            .expect("a moved engine must still accept async point writes");
        engine
            .write_batch_async(&[
                WriteBatchRecord::Put(b"batch".as_slice(), b"value".as_slice()),
                WriteBatchRecord::Del(b"point".as_slice()),
            ])
            .await
            .unwrap();

        // Rewrapping cannot revive the constructor's original weak owner.
        let engine = Arc::new(engine);
        engine.put_async(b"rewrapped", b"survives").await.unwrap();
        engine.delete_async(b"batch").await.unwrap();
        engine.close_async().await.unwrap();
        drop(engine);

        let recovered = open(directory.path());
        assert_eq!(recovered.get(b"point").unwrap(), None);
        assert_eq!(recovered.get(b"batch").unwrap(), None);
        assert_eq!(
            recovered.get(b"rewrapped").unwrap().as_deref(),
            Some(b"survives".as_slice())
        );
        recovered.close_async().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_queued_preparation_does_not_pin_the_old_memtable() {
        let directory = tempfile::tempdir().unwrap();
        let engine = open(directory.path());
        engine.put_async(b"first", b"value").await.unwrap();
        let old_memtable = engine.inner.state.load().memtable.clone();
        let mvcc = engine.inner.mvcc.as_ref().unwrap();
        let preparation = mvcc.native_preparation_permit().await.unwrap();
        let writer_engine = Arc::clone(&engine);
        let writer =
            tokio::spawn(async move { writer_engine.put_async(b"queued", b"value").await });
        until(|| {
            engine
                .inner
                .lifecycle
                .0
                .active_writes
                .load(Ordering::Acquire)
                == 1
        })
        .await;
        tokio::task::yield_now().await;
        assert!(!writer.is_finished());
        assert_eq!(mvcc.latest_commit_ts(), 1);

        tokio::time::timeout(Duration::from_secs(5), engine.force_flush_async())
            .await
            .expect("a queued preparation must not hold a memtable lease")
            .unwrap();
        assert_ne!(engine.inner.state.load().memtable.id(), old_memtable.id());
        assert_eq!(old_memtable.wal_batch_count(), Some(1));
        drop(preparation);
        writer.await.unwrap().unwrap();
        assert_eq!(
            engine.inner.state.load().memtable.wal_batch_count(),
            Some(1)
        );
        assert_eq!(mvcc.latest_commit_ts(), 2);
        engine.close_async().await.unwrap();
        drop(engine);

        let engine = open(directory.path());
        for key in [b"first".as_slice(), b"queued"] {
            assert_eq!(
                engine.get(key).unwrap().as_deref(),
                Some(b"value".as_slice())
            );
        }
        engine.close_async().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_point_commits_progress_without_blocking_slots_and_recover() {
        let directory = tempfile::tempdir().unwrap();
        let engine = open(directory.path());
        let blocked_slots = engine.inner.blocking.hold_all_slots_for_test();
        let mut writers = tokio::task::JoinSet::new();
        for writer in 0..16 {
            let engine = Arc::clone(&engine);
            writers.spawn(async move {
                for batch in 0..8 {
                    let records = (0..4)
                        .map(|record| {
                            WriteBatchRecord::Put(
                                format!("{writer:02}/{batch:02}/{record}").into_bytes(),
                                vec![writer as u8; 1024],
                            )
                        })
                        .collect::<Vec<_>>();
                    engine.write_batch_async(&records).await.unwrap();
                }
            });
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(result) = writers.join_next().await {
                result.unwrap();
            }
        })
        .await
        .expect("a single executor thread must keep native commits moving");
        assert_eq!(
            engine.inner.state.load().memtable.wal_batch_count(),
            Some(128)
        );
        for writer in 0..16 {
            let key = format!("{writer:02}/07/3");
            assert_eq!(
                engine.get(key.as_bytes()).unwrap(),
                Some(Bytes::from(vec![writer as u8; 1024]))
            );
        }
        drop(blocked_slots);
        engine.close_async().await.unwrap();
        drop(engine);
        let engine = open(directory.path());
        for writer in 0..16 {
            let key = format!("{writer:02}/07/3");
            assert_eq!(
                engine.get(key.as_bytes()).unwrap(),
                Some(Bytes::from(vec![writer as u8; 1024]))
            );
        }
        engine.close_async().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_cancelled_caller_leaves_an_owned_commit_and_close_drains_it() {
        let directory = tempfile::tempdir().unwrap();
        let engine = open(directory.path());
        let pause = NativeWritePause::new(NativeWriteStage::Admitted);
        *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));
        let writer_engine = Arc::clone(&engine);
        let writer =
            tokio::spawn(async move { writer_engine.put_async(b"cancelled", b"value").await });
        pause.reached.notified().await;
        assert_eq!(engine.get(b"cancelled").unwrap(), None);
        writer.abort();
        assert!(matches!(writer.await, Err(e) if e.is_cancelled()));
        let close_engine = Arc::clone(&engine);
        let close = tokio::spawn(async move { close_engine.close_async().await });
        until(|| engine.inner.lifecycle.ensure_open().is_err()).await;
        assert!(!close.is_finished());
        assert_eq!(
            engine.inner.state.load().memtable.parallel_wal_is_closed(),
            Some(false)
        );
        pause.release.notify_one();
        close.await.unwrap().unwrap();
        assert_eq!(
            engine.get(b"cancelled").unwrap().as_deref(),
            Some(b"value".as_slice())
        );
        drop(engine);
        let engine = open(directory.path());
        assert_eq!(
            engine.get(b"cancelled").unwrap().as_deref(),
            Some(b"value".as_slice())
        );
        engine.close_async().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_detached_commit_keeps_engine_alive_when_the_last_caller_drops_it() {
        let directory = tempfile::tempdir().unwrap();
        let engine = open(directory.path());
        let weak = Arc::downgrade(&engine);
        let pause = NativeWritePause::new(NativeWriteStage::Admitted);
        *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));
        let writer_engine = Arc::clone(&engine);
        let writer = tokio::spawn(async move { writer_engine.put_async(b"drop", b"value").await });
        pause.reached.notified().await;
        writer.abort();
        assert!(matches!(writer.await, Err(e) if e.is_cancelled()));
        drop(engine);
        assert!(
            weak.upgrade().is_some(),
            "the owned commit must retain the public owner until its admission settles"
        );
        pause.release.notify_one();
        until(|| weak.upgrade().is_none()).await;
        let engine = open(directory.path());
        assert_eq!(
            engine.get(b"drop").unwrap().as_deref(),
            Some(b"value".as_slice())
        );
        engine.close_async().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_checkpoint_waits_for_pending_publication_before_freezing() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("db");
        let target = directory.path().join("checkpoint");
        let engine = open(&path);
        let old_memtable = engine.inner.state.load().memtable.clone();
        let pause = NativeWritePause::new(NativeWriteStage::Durable);
        *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));
        let writer_engine = Arc::clone(&engine);
        let writer =
            tokio::spawn(async move { writer_engine.put_async(b"checkpoint", b"value").await });
        pause.reached.notified().await;
        let checkpoint_engine = Arc::clone(&engine);
        let checkpoint_target = target.clone();
        let checkpoint = tokio::spawn(async move {
            checkpoint_engine
                .create_checkpoint_async(checkpoint_target)
                .await
        });
        until(|| {
            engine
                .inner
                .active_memtable_lock
                .exclusive_pending_for_test()
        })
        .await;
        assert!(!checkpoint.is_finished());
        assert!(engine.inner.state.load().imm_memtables.is_empty());
        assert_eq!(old_memtable.parallel_wal_is_closed(), Some(false));
        pause.release.notify_one();
        writer.await.unwrap().unwrap();
        checkpoint.await.unwrap().unwrap();
        assert_eq!(old_memtable.parallel_wal_is_closed(), Some(true));
        let copy = open(&target);
        assert_eq!(
            copy.get(b"checkpoint").unwrap().as_deref(),
            Some(b"value".as_slice())
        );
        copy.close_async().await.unwrap();
        engine.close_async().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_checkpoint_rejects_hidden_entries_after_publication_poison() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("db");
        let target = directory.path().join("checkpoint");
        let engine = open(&path);
        engine.put_async(b"prefix", b"success").await.unwrap();
        let memtable = engine.inner.state.load().memtable.clone();
        let pause = NativeWritePause::new(NativeWriteStage::Durable);
        *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));
        let admission = engine.inner.lifecycle.admit_write().unwrap();
        let task_inner = Arc::clone(&engine.inner);
        let predecessor = tokio::spawn(async move {
            task_inner
                .write_entries_native(
                    vec![(
                        Bytes::from_static(b"aborted"),
                        Bytes::from_static(b"unknown"),
                        BatchEntryKind::PutRaw,
                    )],
                    false,
                    admission,
                )
                .await
        });
        pause.reached.notified().await;
        assert_eq!(pause.timestamp.load(Ordering::Acquire), 2);
        let writer_engine = Arc::clone(&engine);
        let successor =
            tokio::spawn(async move { writer_engine.put_async(b"hidden", b"value").await });
        until(|| memtable.get_versioned_raw(b"hidden", 3).is_some()).await;
        assert_eq!(engine.get(b"hidden").unwrap(), None);

        let checkpoint_engine = Arc::clone(&engine);
        let checkpoint_target = target.clone();
        let checkpoint = tokio::spawn(async move {
            checkpoint_engine
                .create_checkpoint_async(checkpoint_target)
                .await
        });
        until(|| {
            engine
                .inner
                .active_memtable_lock
                .exclusive_pending_for_test()
        })
        .await;
        assert!(!checkpoint.is_finished());
        predecessor.abort();
        assert!(predecessor.await.unwrap_err().is_cancelled());
        assert!(successor.await.unwrap().is_err());
        let error = checkpoint.await.unwrap().unwrap_err();
        assert!(format!("{error:#}").contains("requires recovery"));
        assert!(!target.exists());
        assert_eq!(engine.inner.mvcc.as_ref().unwrap().latest_commit_ts(), 1);
        assert_eq!(engine.get(b"hidden").unwrap(), None);
        assert!(engine.force_flush_async().await.is_err());
        assert_eq!(engine.inner.state.load().memtable.id(), memtable.id());
        assert!(engine.inner.state.load().imm_memtables.is_empty());
        assert!(engine.inner.state.load().sstables.is_empty());
        assert_eq!(memtable.parallel_wal_is_closed(), Some(false));

        assert!(engine.close_async().await.is_err());
        assert_eq!(memtable.parallel_wal_is_closed(), Some(true));
        drop(memtable);
        drop(engine);
        // Recovery may replay unacknowledged commits, but must retain the
        // complete WAL history rather than a checkpoint missing its predecessor.
        let recovered = open(&path);
        for (key, value) in [
            (b"prefix".as_slice(), b"success".as_slice()),
            (b"aborted".as_slice(), b"unknown".as_slice()),
            (b"hidden".as_slice(), b"value".as_slice()),
        ] {
            assert_eq!(recovered.get(key).unwrap().as_deref(), Some(value));
        }
        recovered.close_async().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_checkpoint_rejects_publication_poison_with_an_empty_memtable() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("db");
        let target = directory.path().join("checkpoint");
        let engine = open(&path);
        let pause = NativeWritePause::new(NativeWriteStage::Durable);
        *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));
        let admission = engine.inner.lifecycle.admit_write().unwrap();
        let task_inner = Arc::clone(&engine.inner);
        let writer = tokio::spawn(async move {
            task_inner
                .write_entries_native(
                    vec![(
                        Bytes::from_static(b"aborted"),
                        Bytes::from_static(b"unknown"),
                        BatchEntryKind::PutRaw,
                    )],
                    false,
                    admission,
                )
                .await
        });
        pause.reached.notified().await;
        writer.abort();
        assert!(matches!(writer.await, Err(e) if e.is_cancelled()));
        assert!(engine.inner.state.load().memtable.is_empty());
        let error = engine.create_checkpoint_async(&target).await.unwrap_err();
        assert!(format!("{error:#}").contains("requires recovery"));
        assert!(!target.exists());
        assert!(engine.close_async().await.is_err());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_owned_task_cancellation_poison_preserves_prefix_and_drains_wal() {
        for stage in [NativeWriteStage::Admitted, NativeWriteStage::Durable] {
            let directory = tempfile::tempdir().unwrap();
            let engine = open(directory.path());
            engine.put_async(b"prefix", b"success").await.unwrap();
            let pause = NativeWritePause::new(stage);
            *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));
            let admission = engine.inner.lifecycle.admit_write().unwrap();
            let task_inner = Arc::clone(&engine.inner);
            let task = tokio::spawn(async move {
                task_inner
                    .write_entries_native(
                        vec![(
                            Bytes::from_static(b"aborted"),
                            Bytes::from_static(b"unknown"),
                            BatchEntryKind::PutRaw,
                        )],
                        false,
                        admission,
                    )
                    .await
            });
            pause.reached.notified().await;
            assert_eq!(pause.timestamp.load(Ordering::Acquire), 2);
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            assert_eq!(
                engine.get(b"prefix").unwrap().as_deref(),
                Some(b"success".as_slice())
            );
            assert_eq!(engine.get(b"aborted").unwrap(), None);
            assert!(engine.put_async(b"later", b"rejected").await.is_err());
            let error = engine.close_async().await.unwrap_err();
            assert!(error.to_string().contains("requires recovery"));
            assert!(engine.inner.lifecycle.is_closed());
            assert_eq!(
                engine.inner.state.load().memtable.parallel_wal_is_closed(),
                Some(true)
            );
            assert!(
                engine.close_async().await.is_err(),
                "terminal close error must survive a second caller"
            );
            drop(engine);
            let engine = open(directory.path());
            assert_eq!(
                engine.get(b"prefix").unwrap().as_deref(),
                Some(b"success".as_slice())
            );
            assert_eq!(
                engine.get(b"aborted").unwrap().as_deref(),
                Some(b"unknown".as_slice())
            );
            assert_eq!(engine.get(b"later").unwrap(), None);
            engine.close_async().await.unwrap();
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_full_wal_rotates_without_consuming_a_wal_ticket_for_retry() {
        let directory = tempfile::tempdir().unwrap();
        let engine = open(directory.path());
        let old_memtable = engine.inner.state.load().memtable.clone();
        old_memtable
            .set_parallel_wal_file_size_limit_for_test(1 << 20)
            .unwrap();
        let mut writers = tokio::task::JoinSet::new();
        for index in 0..12 {
            let engine = Arc::clone(&engine);
            writers.spawn(async move {
                let records = [
                    WriteBatchRecord::Put(
                        format!("rotate/{index:02}/a").into_bytes(),
                        vec![index as u8; 60_000],
                    ),
                    WriteBatchRecord::Put(
                        format!("rotate/{index:02}/b").into_bytes(),
                        vec![index as u8; 60_000],
                    ),
                ];
                engine.write_batch_async(&records).await.unwrap();
            });
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(result) = writers.join_next().await {
                result.unwrap();
            }
        })
        .await
        .expect("WAL-full retries must release every old-memtable lease before rotating");
        assert_ne!(engine.inner.state.load().memtable.id(), old_memtable.id());
        assert_eq!(old_memtable.parallel_wal_is_closed(), Some(true));
        assert_eq!(old_memtable.wal_batch_count(), Some(8));
        assert_eq!(
            engine.inner.state.load().memtable.wal_batch_count(),
            Some(4)
        );
        engine.close_async().await.unwrap();
        drop(engine);
        let engine = open(directory.path());
        for index in 0..12 {
            for suffix in ["a", "b"] {
                let key = format!("rotate/{index:02}/{suffix}");
                assert_eq!(
                    engine.get(key.as_bytes()).unwrap(),
                    Some(Bytes::from(vec![index as u8; 60_000]))
                );
            }
        }
        engine.close_async().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_invalid_batch_does_not_leave_a_timestamp_or_wal_ticket_hole() {
        let directory = tempfile::tempdir().unwrap();
        let engine = open(directory.path());
        assert!(
            engine
                .put_async(b"invalid", &vec![1; u16::MAX as usize])
                .await
                .is_err()
        );
        assert!(
            engine
                .put_async(b"invalid", crate::mvcc::TOMBSTONE_VALUE)
                .await
                .is_err()
        );
        engine.write_batch_async::<Vec<u8>>(&[]).await.unwrap();
        assert_eq!(
            engine.inner.state.load().memtable.wal_batch_count(),
            Some(0)
        );
        engine.put_async(b"valid", b"value").await.unwrap();
        assert_eq!(engine.inner.mvcc.as_ref().unwrap().latest_commit_ts(), 1);
        engine.close_async().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_buffer_backpressure_does_not_block_the_commit_sequencer() {
        let directory = tempfile::tempdir().unwrap();
        let engine = open(directory.path());
        let memtable = engine.inner.state.load().memtable.clone();
        let mvcc = engine.inner.mvcc.as_ref().unwrap();
        let mut prepared = Vec::new();
        // Normal residency is 64 MiB; each pooled DirectBuf owns 256 KiB.
        for _ in 0..256 {
            prepared.push(memtable.prepare_wal_buffer_async(0).await.unwrap());
        }
        let sync_engine = Arc::clone(&engine);
        let sync_writer = tokio::task::spawn_blocking(move || sync_engine.put(b"sync", b"value"));
        until(|| mvcc.write_lock.try_lock().is_none()).await;
        let buffer = prepared.pop().unwrap();
        let attempt = mvcc
            .write_batch_wal_only_prepared(
                &[(
                    Bytes::from_static(b"native"),
                    Bytes::from_static(b"value"),
                    BatchEntryKind::PutRaw,
                )],
                &memtable,
                false,
                buffer,
            )
            .unwrap();
        assert!(
            attempt.is_none(),
            "a busy sequencer must release memory without assigning a timestamp"
        );
        tokio::time::timeout(Duration::from_secs(5), sync_writer)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        drop(prepared);
        engine.put_async(b"native", b"value").await.unwrap();
        assert_eq!(mvcc.latest_commit_ts(), 2);
        assert_eq!(memtable.wal_batch_count(), Some(2));
        engine.close_async().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_mixed_sync_writers_and_value_separation_survive_automatic_freeze() {
        let directory = tempfile::tempdir().unwrap();
        let mut options = options();
        options.target_sst_size = 64 * 1024;
        options.value_separation = Some(crate::vlog::ValueSeparationOptions {
            enabled: true,
            min_value_size: 64,
            ..Default::default()
        });
        let engine =
            KvEngine::open_with_wal_io_mode(directory.path(), options.clone(), WalIoMode::Parallel)
                .unwrap();
        let first_memtable = engine.inner.state.load().memtable.clone();
        let mut writers = tokio::task::JoinSet::new();
        for writer in 0..12 {
            let engine = Arc::clone(&engine);
            if writer < 4 {
                writers.spawn_blocking(move || {
                    for batch in 0..8 {
                        engine.write_batch(&[WriteBatchRecord::Put(
                            format!("mixed/{writer:02}/{batch}").into_bytes(),
                            vec![writer as u8; 1024],
                        )])?;
                    }

                    Ok::<_, anyhow::Error>(())
                });
            } else {
                writers.spawn(async move {
                    for batch in 0..8 {
                        engine
                            .write_batch_async(&[WriteBatchRecord::Put(
                                format!("mixed/{writer:02}/{batch}").into_bytes(),
                                vec![writer as u8; 1024],
                            )])
                            .await?;
                    }

                    Ok::<_, anyhow::Error>(())
                });
            }
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(result) = writers.join_next().await {
                result.unwrap().unwrap();
            }
        })
        .await
        .expect("mixed sync/native writers must finish through automatic rotation");
        assert_ne!(engine.inner.state.load().memtable.id(), first_memtable.id());
        assert_eq!(first_memtable.parallel_wal_is_closed(), Some(true));
        engine.drain_flush_async().await.unwrap();
        assert!(engine.vlog_stats().unwrap().vlog_file_count > 0);
        engine.close_async().await.unwrap();
        drop(engine);
        let engine =
            KvEngine::open_with_wal_io_mode(directory.path(), options, WalIoMode::Parallel)
                .unwrap();
        for writer in 0..12 {
            for batch in 0..8 {
                assert_eq!(
                    engine
                        .get(format!("mixed/{writer:02}/{batch}").as_bytes())
                        .unwrap(),
                    Some(Bytes::from(vec![writer as u8; 1024]))
                );
            }
        }
        engine.close_async().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_cancelled_blocking_read_and_maintenance_keep_close_waiting() {
        for maintenance in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let engine = open(directory.path());
            engine.background_workers.begin_shutdown(&engine.inner);
            engine.background_workers.join_blocking().unwrap();
            let inner = Arc::clone(&engine.inner);
            let (entered_tx, entered_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = std::thread::spawn(move || {
                let checkpoint = maintenance.then(|| inner.checkpoint_lock.lock());
                let reader =
                    (!maintenance).then(|| inner.mvcc.as_ref().unwrap().reader_lock.write());
                entered_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                drop((checkpoint, reader));
            });
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let operation_engine = Arc::clone(&engine);
            let operation = tokio::spawn(async move {
                if maintenance {
                    operation_engine.force_flush_async().await.unwrap();
                } else {
                    for result in operation_engine.batch_get_async(&[b"a", b"b"]).await {
                        result.unwrap();
                    }
                }
            });
            until(|| {
                engine.inner.blocking.available_permits()
                    < crate::blocking_executor::DEFAULT_MAX_BLOCKING_THREADS
            })
            .await;
            operation.abort();
            assert!(operation.await.unwrap_err().is_cancelled());
            assert_eq!(
                engine
                    .inner
                    .lifecycle
                    .0
                    .active_writes
                    .load(Ordering::Acquire),
                1,
                "the detached blocking closure must keep its admission after cancellation"
            );
            let close_engine = Arc::clone(&engine);
            let close = tokio::spawn(async move { close_engine.close_async().await });
            until(|| engine.inner.lifecycle.ensure_open().is_err()).await;
            assert!(!close.is_finished());
            release_tx.send(()).unwrap();
            blocker.join().unwrap();
            close.await.unwrap().unwrap();
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_point_dedup_ttl_and_delete_survive_rotation() {
        let directory = tempfile::tempdir().unwrap();
        let engine = open(directory.path());
        engine.put_async(b"deleted", b"old").await.unwrap();
        let records = [
            WriteBatchRecord::Put(b"dedup".to_vec(), b"first".to_vec()),
            WriteBatchRecord::PutWithTtl(b"ttl".to_vec(), b"live".to_vec(), 3600),
            WriteBatchRecord::Del(b"deleted".to_vec()),
            WriteBatchRecord::Put(b"dedup".to_vec(), b"last".to_vec()),
        ];
        engine.write_batch_async(&records).await.unwrap();
        engine.put_async(b"delete_api", b"old").await.unwrap();
        engine.delete_async(b"delete_api").await.unwrap();
        engine.force_flush_async().await.unwrap();
        engine.close_async().await.unwrap();
        drop(engine);
        let engine = open(directory.path());
        assert_eq!(
            engine.get(b"dedup").unwrap().as_deref(),
            Some(b"last".as_slice())
        );
        assert_eq!(
            engine.get(b"ttl").unwrap().as_deref(),
            Some(b"live".as_slice())
        );
        assert_eq!(engine.get(b"deleted").unwrap(), None);
        assert_eq!(engine.get(b"delete_api").unwrap(), None);
        engine.close_async().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn async_ttl_convenience_write_uses_parallel_and_leader_paths() {
        let directory = tempfile::tempdir().unwrap();
        let engine = open(directory.path());
        engine
            .put_with_ttl_async(b"ttl", b"live", Duration::from_secs(3_600))
            .await
            .unwrap();
        engine
            .put_with_ttl_async(b"expired", b"gone", Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            engine.get(b"ttl").unwrap().as_deref(),
            Some(b"live".as_slice())
        );
        assert_eq!(engine.get(b"expired").unwrap(), None);
        engine.close_async().await.unwrap();
        drop(engine);

        let engine = open(directory.path());
        assert_eq!(
            engine.get(b"ttl").unwrap().as_deref(),
            Some(b"live".as_slice())
        );
        assert_eq!(engine.get(b"expired").unwrap(), None);
        engine.close_async().await.unwrap();
        drop(engine);

        let engine =
            KvEngine::open_with_wal_io_mode(directory.path(), options(), WalIoMode::Leader)
                .unwrap();
        engine
            .put_with_ttl_async(b"leader-ttl", b"live", Duration::from_secs(3_600))
            .await
            .unwrap();
        assert_eq!(
            engine.get(b"leader-ttl").unwrap().as_deref(),
            Some(b"live".as_slice())
        );
        engine.close_async().await.unwrap();
    }

    #[test]
    fn async_ttl_duration_rounds_fractional_seconds_up() {
        assert_eq!(
            super::super::ttl_duration_secs_rounded_up(Duration::from_millis(1)),
            1
        );
        assert_eq!(
            super::super::ttl_duration_secs_rounded_up(Duration::from_millis(1_500)),
            2
        );
        assert_eq!(
            super::super::ttl_duration_secs_rounded_up(Duration::from_secs(2)),
            2
        );
        assert_eq!(
            super::super::ttl_duration_secs_rounded_up(Duration::MAX),
            u64::MAX
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_cancelled_close_keeps_a_shutdown_owner_and_a_second_caller_finishes() {
        let directory = tempfile::tempdir().unwrap();
        let engine = open(directory.path());
        let admission = engine.inner.lifecycle.admit_write().unwrap();
        let close_engine = Arc::clone(&engine);
        let close = tokio::spawn(async move { close_engine.close_async().await });
        until(|| engine.inner.lifecycle.ensure_open().is_err()).await;
        close.abort();
        assert!(close.await.unwrap_err().is_cancelled());
        drop(admission);
        tokio::time::timeout(Duration::from_secs(5), engine.close_async())
            .await
            .unwrap()
            .unwrap();
        assert!(engine.inner.lifecycle.is_closed());
        assert_eq!(
            engine.inner.state.load().memtable.parallel_wal_is_closed(),
            Some(true)
        );
    }

    #[test]
    fn native_async_close_leaves_one_blocking_thread_available_for_pending_freeze() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let directory = tempfile::tempdir().unwrap();
            let mut options = options();
            options.target_sst_size = 1;
            let engine =
                KvEngine::open_with_wal_io_mode(directory.path(), options, WalIoMode::Parallel)
                    .unwrap();
            engine.background_workers.begin_shutdown(&engine.inner);
            engine.background_workers.join_blocking().unwrap();
            let initial_memtable = engine.inner.state.load().memtable.id();
            let pause = NativeWritePause::new(NativeWriteStage::Admitted);
            *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));
            let writer_engine = Arc::clone(&engine);
            let writer =
                tokio::spawn(async move { writer_engine.put_async(b"key", b"value").await });
            pause.reached.notified().await;

            let first_engine = Arc::clone(&engine);
            let first_close = tokio::spawn(async move { first_engine.close_async().await });
            until(|| engine.inner.lifecycle.ensure_open().is_err()).await;
            first_close.abort();
            assert!(first_close.await.unwrap_err().is_cancelled());
            let second_engine = Arc::clone(&engine);
            let third_engine = Arc::clone(&engine);
            let second_close = tokio::spawn(async move { second_engine.close_async().await });
            let third_close = tokio::spawn(async move { third_engine.close_async().await });
            tokio::task::yield_now().await;
            assert_eq!(
                engine.inner.blocking.available_permits(),
                crate::blocking_executor::DEFAULT_MAX_BLOCKING_THREADS,
                "close callers must not reserve a blocking slot while draining writes"
            );
            pause.release.notify_one();
            tokio::time::timeout(Duration::from_secs(5), async {
                writer.await.unwrap().unwrap();
                second_close.await.unwrap().unwrap();
                third_close.await.unwrap().unwrap();
            })
            .await
            .unwrap();
            assert_ne!(engine.inner.state.load().memtable.id(), initial_memtable);
            assert!(engine.inner.lifecycle.is_closed());
            assert_eq!(
                engine.inner.state.load().memtable.parallel_wal_is_closed(),
                Some(true)
            );
        });
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_transaction_full_wal_retries_with_a_fresh_occ_check() {
        let directory = tempfile::tempdir().unwrap();
        let mut options = options();
        options.serializable = true;
        let engine =
            KvEngine::open_with_wal_io_mode(directory.path(), options, WalIoMode::Parallel)
                .unwrap();
        let old_memtable = engine.inner.state.load().memtable.clone();
        old_memtable
            .set_parallel_wal_file_size_limit_for_test(1 << 20)
            .unwrap();
        let value = vec![1; 60 * 1024];
        for _ in 0..15 {
            engine.put_async(b"filler", &value).await.unwrap();
        }
        let txn = engine.new_txn_async().unwrap();
        txn.put(b"transaction", &value).unwrap();
        txn.commit_async().await.unwrap();
        drop(txn);
        assert_ne!(engine.inner.state.load().memtable.id(), old_memtable.id());
        assert_eq!(old_memtable.wal_batch_count(), Some(15));
        assert_eq!(
            engine.inner.state.load().memtable.wal_batch_count(),
            Some(1)
        );
        assert_eq!(
            engine.get(b"transaction").unwrap().as_deref(),
            Some(value.as_slice())
        );
        engine.close_async().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_read_created_during_a_failed_commit_registers_occ_on_first_poll() {
        let directory = tempfile::tempdir().unwrap();
        let mut options = options();
        options.serializable = true;
        let engine =
            KvEngine::open_with_wal_io_mode(directory.path(), options, WalIoMode::Parallel)
                .unwrap();
        engine.background_workers.begin_shutdown(&engine.inner);
        engine.background_workers.join_blocking().unwrap();
        let memtable = engine.inner.state.load().memtable.clone();
        memtable
            .set_parallel_wal_file_size_limit_for_test(1 << 20)
            .unwrap();
        engine.put(b"conflict", b"old").unwrap();
        let value = vec![1; 60 * 1024];
        for _ in 0..15 {
            engine.put(b"filler", &value).unwrap();
        }
        let txn = engine.new_txn_async().unwrap();
        txn.put(b"unpublished", &value).unwrap();
        // Block rotation and make its successor file creation fail before
        // swapping memtables. This is a real recoverable commit failure.
        let successor = engine
            .inner
            .path_of_wal(engine.inner.next_sst_id.load(Ordering::Acquire));
        std::fs::create_dir(&successor).unwrap();
        let inner = Arc::clone(&engine.inner);
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let blocker = std::thread::spawn(move || {
            let _checkpoint = inner.checkpoint_lock.lock();
            entered_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        });
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let commit = tokio::spawn(txn.commit_async());
        until(|| txn.committed.load(Ordering::SeqCst)).await;
        let read = txn.get_async(b"conflict");
        release_tx.send(()).unwrap();
        blocker.join().unwrap();
        let error = commit.await.unwrap().unwrap_err();
        assert!(format!("{error:#}").contains("failed to rotate full active WAL"));
        assert!(!txn.committed.load(Ordering::SeqCst));
        assert!(txn.read_guard.lock().is_some());
        std::fs::remove_dir(&successor).unwrap();
        assert_eq!(read.await.unwrap().as_deref(), Some(&b"old"[..]));
        engine.put(b"conflict", b"new").unwrap();
        let error = txn.commit_async().await.unwrap_err();
        assert!(error.to_string().contains("serializable conflict"));
        assert_eq!(engine.get(b"unpublished").unwrap(), None);
        drop(txn);
        engine.close_async().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_cancelled_transaction_keeps_snapshot_and_close_waits_for_its_owner() {
        let directory = tempfile::tempdir().unwrap();
        let mut options = options();
        options.serializable = true;
        let engine =
            KvEngine::open_with_wal_io_mode(directory.path(), options, WalIoMode::Parallel)
                .unwrap();
        let transaction = Arc::try_unwrap(engine.new_txn_async().unwrap())
            .unwrap_or_else(|_| panic!("new transaction must have one owner"));
        transaction.put(b"cancelled-transaction", b"value").unwrap();
        let committed = Arc::clone(&transaction.committed);
        let snapshot = Arc::clone(&transaction.read_guard);
        let mvcc = Arc::clone(engine.inner.mvcc.as_ref().unwrap());
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let blocker = std::thread::spawn(move || {
            let _guard = mvcc.commit_lock.lock();
            entered_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        });
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let commit = tokio::spawn(async move { transaction.commit_async().await });
        until(|| committed.load(Ordering::SeqCst)).await;
        commit.abort();
        assert!(commit.await.unwrap_err().is_cancelled());
        assert!(
            snapshot.lock().is_some(),
            "the dispatched OCC job still owns its snapshot"
        );
        let close_engine = Arc::clone(&engine);
        let close = tokio::spawn(async move { close_engine.close_async().await });
        until(|| engine.inner.lifecycle.ensure_open().is_err()).await;
        assert!(
            !close.is_finished(),
            "shutdown must wait for the detached commit owner"
        );
        release_tx.send(()).unwrap();
        blocker.join().unwrap();
        close.await.unwrap().unwrap();
        assert!(snapshot.lock().is_none());
        assert_eq!(
            engine.get(b"cancelled-transaction").unwrap().as_deref(),
            Some(b"value".as_slice())
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_async_shutdown_join_error_still_closes_wal_and_records_a_terminal_error() {
        let directory = tempfile::tempdir().unwrap();
        let engine = open(directory.path());
        engine.put_async(b"prefix", b"value").await.unwrap();
        engine.background_workers.begin_shutdown(&engine.inner);
        engine.background_workers.join_blocking().unwrap();
        *engine.background_workers.runtime_thread.lock() = Some(std::thread::spawn(|| {
            panic!("injected background join failure")
        }));
        assert!(engine.close_async().await.is_err());
        assert!(engine.inner.lifecycle.is_closed());
        assert_eq!(
            engine.inner.state.load().memtable.parallel_wal_is_closed(),
            Some(true)
        );
        assert!(engine.close_async().await.is_err());
    }

    #[cfg(feature = "chaos-testing")]
    #[tokio::test(flavor = "current_thread")]
    async fn failpoint_native_async_sync_failure_poisons_waiters_without_ghost_publication() {
        use crate::chaos::failpoint::{self, FailScenario};

        let _scenario = FailScenario::setup();
        let directory = tempfile::tempdir().unwrap();
        let engine = open(directory.path());
        engine.put_async(b"prefix", b"value").await.unwrap();
        failpoint::cfg("parallel_wal.fdatasync_failure", "return").unwrap();
        let result = engine.put_async(b"failed", b"invisible").await;
        failpoint::cfg("parallel_wal.fdatasync_failure", "off").unwrap();
        assert!(result.is_err());
        assert_eq!(
            engine.get(b"prefix").unwrap().as_deref(),
            Some(b"value".as_slice())
        );
        assert_eq!(engine.get(b"failed").unwrap(), None);
        assert!(engine.put_async(b"later", b"rejected").await.is_err());
        assert!(engine.close_async().await.is_err());
        assert_eq!(
            engine.inner.state.load().memtable.parallel_wal_is_closed(),
            Some(true)
        );
    }

    #[cfg(target_os = "linux")]
    fn open_v8_pitr_engine(
        root: &std::path::Path,
        segment_driver: bool,
    ) -> Result<Option<Arc<KvEngine>>> {
        use crate::{
            pitr::api::{PersistedPitrConfig, PitrOptions, PitrRuntimeOptions},
            tests::harness::is_io_uring_unavailable_error,
            wal::v8::leader::with_v8_segment_driver_for_test,
        };

        let database = root.join("db");
        let repository = root.join("repository");
        let open_inner = || -> Result<Option<Arc<KvEngine>>> {
            let engine =
                match KvEngine::open_with_wal_io_mode(&database, options(), WalIoMode::Parallel) {
                    Ok(engine) => engine,
                    Err(error) if is_io_uring_unavailable_error(&error) => return Ok(None),
                    Err(error) => return Err(error),
                };
            engine.enable_pitr(PitrOptions {
                repository: repository.clone(),
                config: PersistedPitrConfig {
                    archive_interval: Duration::from_secs(60),
                    max_segment_bytes: 16 * 1024 * 1024,
                    max_unarchived_bytes: 64 * 1024 * 1024,
                    max_source_spool_bytes: 128 * 1024 * 1024,
                },
                runtime: PitrRuntimeOptions::default(),
            })?;

            Ok(Some(engine))
        };

        if segment_driver {
            with_v8_segment_driver_for_test(open_inner)
        } else {
            open_inner()
        }
    }

    #[cfg(target_os = "linux")]
    async fn put_async_through_transient_pitr_barrier(
        engine: &KvEngine,
        key: &[u8],
        value: &[u8],
    ) -> Result<()> {
        const PITR_BARRIER_ERROR: &str = "commit admission is stopped at a PITR barrier";
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            match engine.put_async(key, value).await {
                Ok(()) => return Ok(()),
                Err(error)
                    if format!("{error:#}").contains(PITR_BARRIER_ERROR)
                        && tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "current_thread")]
    async fn v8_native_async_point_put_releases_blocking_slots_during_durability_wait_and_recovers()
    {
        let directory = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_pitr_engine(directory.path(), true).unwrap() else {
            return;
        };
        assert!(
            engine
                .inner
                .state
                .load()
                .memtable
                .supports_v8_native_async_point_put()
        );

        let pause = NativeWritePause::new(NativeWriteStage::Admitted);
        *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));

        let writer_engine = Arc::clone(&engine);
        let writer = tokio::spawn(async move {
            writer_engine
                .put_async(b"v8-native-key", b"v8-native-value")
                .await
        });

        pause.reached.notified().await;
        // Admission and DATA submission are done; the blocking slot is released
        // before awaiting durability and completing publication.
        let blocked_slots = engine.inner.blocking.hold_all_slots_for_test();
        pause.release.notify_one();

        tokio::time::timeout(Duration::from_secs(5), writer)
            .await
            .expect("native V8 Point Put must finish without a blocking slot after admission")
            .unwrap()
            .unwrap();
        drop(blocked_slots);

        assert_eq!(
            engine.get(b"v8-native-key").unwrap().as_deref(),
            Some(b"v8-native-value".as_slice())
        );
        engine.close_async().await.unwrap();
        drop(engine);

        let reopened = open(&directory.path().join("db"));
        assert_eq!(
            reopened.get(b"v8-native-key").unwrap().as_deref(),
            Some(b"v8-native-value".as_slice())
        );
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "current_thread")]
    async fn v8_native_async_single_entry_write_batch_retains_batch_dispatch() {
        let directory = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_pitr_engine(directory.path(), true).unwrap() else {
            return;
        };
        let pause = NativeWritePause::new(NativeWriteStage::Admitted);
        *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));

        engine
            .write_batch_async(&[WriteBatchRecord::Put(
                b"batch-put".as_slice(),
                b"v1".as_slice(),
            )])
            .await
            .unwrap();
        assert_eq!(pause.timestamp.load(Ordering::Acquire), 0);

        engine.delete_async(b"batch-put").await.unwrap();
        assert_eq!(pause.timestamp.load(Ordering::Acquire), 0);

        engine.close_async().await.unwrap();
        drop(engine);

        let reopened = open(&directory.path().join("db"));
        assert_eq!(reopened.get(b"batch-put").unwrap(), None);
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "current_thread")]
    async fn v8_native_async_point_put_without_segment_driver_falls_back_to_blocking() {
        let directory = tempfile::tempdir().unwrap();
        let Some(engine) = crate::wal::v8::leader::with_v8_requested_config_for_test(
            crate::wal::v8::leader::WalV8RequestedConfig::candidate(),
            || open_v8_pitr_engine(directory.path(), false),
        )
        .unwrap() else {
            return;
        };
        assert!(
            !engine
                .inner
                .state
                .load()
                .memtable
                .supports_v8_native_async_point_put()
        );
        let pause = NativeWritePause::new(NativeWriteStage::Admitted);
        *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));

        engine.put_async(b"fallback-key", b"v1").await.unwrap();
        assert_eq!(pause.timestamp.load(Ordering::Acquire), 0);

        engine.close_async().await.unwrap();
        drop(engine);

        let reopened = open(&directory.path().join("db"));
        assert_eq!(
            reopened.get(b"fallback-key").unwrap().as_deref(),
            Some(b"v1".as_slice())
        );
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "current_thread")]
    async fn v8_native_async_concurrent_point_puts_and_mixed_sync_recover() {
        let directory = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_pitr_engine(directory.path(), true).unwrap() else {
            return;
        };

        let sync_engine = Arc::clone(&engine);
        let sync_thread = std::thread::spawn(move || -> Result<()> {
            for idx in 0..16u32 {
                sync_engine.put(
                    format!("sync-{idx:02}").as_bytes(),
                    format!("sync-val-{idx:02}").as_bytes(),
                )?;
            }

            Ok(())
        });

        let mut writers = tokio::task::JoinSet::new();
        for writer in 0..16u32 {
            let engine = Arc::clone(&engine);
            writers.spawn(async move {
                for idx in 0..4u32 {
                    engine
                        .put_async(
                            format!("async-{writer:02}-{idx:02}").as_bytes(),
                            vec![writer as u8; 256].as_slice(),
                        )
                        .await
                        .unwrap();
                }
            });
        }

        while let Some(result) = writers.join_next().await {
            result.unwrap();
        }
        sync_thread.join().unwrap().unwrap();
        engine.close_async().await.unwrap();
        drop(engine);

        let reopened = open(&directory.path().join("db"));
        for idx in 0..16u32 {
            assert_eq!(
                reopened
                    .get(format!("sync-{idx:02}").as_bytes())
                    .unwrap()
                    .as_deref(),
                Some(format!("sync-val-{idx:02}").as_bytes())
            );
        }
        for writer in 0..16u32 {
            assert_eq!(
                reopened
                    .get(format!("async-{writer:02}-03").as_bytes())
                    .unwrap(),
                Some(Bytes::from(vec![writer as u8; 256]))
            );
        }
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "current_thread")]
    async fn v8_native_async_cancelled_point_put_finishes_via_owned_task_and_close_drains() {
        let directory = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_pitr_engine(directory.path(), true).unwrap() else {
            return;
        };
        let pause = NativeWritePause::new(NativeWriteStage::Admitted);
        *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));

        let writer_engine = Arc::clone(&engine);
        let writer = tokio::spawn(async move {
            writer_engine
                .put_async(b"v8-cancelled", b"owned-value")
                .await
        });
        pause.reached.notified().await;
        assert_eq!(engine.get(b"v8-cancelled").unwrap(), None);

        writer.abort();
        assert!(matches!(writer.await, Err(e) if e.is_cancelled()));

        let close_engine = Arc::clone(&engine);
        let close = tokio::spawn(async move { close_engine.close_async().await });
        until(|| engine.inner.lifecycle.ensure_open().is_err()).await;
        assert!(!close.is_finished());

        pause.release.notify_one();
        close.await.unwrap().unwrap();
        assert_eq!(
            engine.get(b"v8-cancelled").unwrap().as_deref(),
            Some(b"owned-value".as_slice())
        );
        drop(engine);

        let reopened = open(&directory.path().join("db"));
        assert_eq!(
            reopened.get(b"v8-cancelled").unwrap().as_deref(),
            Some(b"owned-value".as_slice())
        );
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "current_thread")]
    async fn v8_native_async_point_put_suspends_pending_while_driver_sync_paused_and_frees_executor_and_blocking_slots()
     {
        let directory = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_pitr_engine(directory.path(), true).unwrap() else {
            return;
        };
        let memtable = engine.inner.state.load().memtable.clone();
        assert!(memtable.supports_v8_native_async_point_put());

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        memtable.set_v8_before_driver_sync_for_test(Box::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv_timeout(Duration::from_secs(5));
        }));

        let writer_engine = Arc::clone(&engine);
        let writer = tokio::spawn(async move {
            writer_engine
                .put_async(b"pending-key", b"pending-val")
                .await
        });

        until(|| memtable.v8_registered_async_durability_waiters_for_test() == 1).await;
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("segment driver should reach fdatasync hook");
        assert!(!writer.is_finished());
        assert_eq!(engine.get(b"pending-key").unwrap(), None);

        let blocked_slots = engine.inner.blocking.hold_all_slots_for_test();
        let independent = tokio::spawn(async { 42usize });
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), independent)
                .await
                .expect("Tokio executor must remain responsive while Put is Pending")
                .unwrap(),
            42
        );

        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), writer)
            .await
            .expect("Pending Put must complete after fdatasync resumes with blocking slots held")
            .unwrap()
            .unwrap();
        drop(blocked_slots);

        assert_eq!(
            engine.get(b"pending-key").unwrap().as_deref(),
            Some(b"pending-val".as_slice())
        );
        engine.close_async().await.unwrap();
        drop(engine);

        let reopened = open(&directory.path().join("db"));
        assert_eq!(
            reopened.get(b"pending-key").unwrap().as_deref(),
            Some(b"pending-val".as_slice())
        );
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "current_thread")]
    async fn v8_native_async_point_put_preserves_segment_driver_and_native_path_across_pitr_rotation()
     {
        use crate::{
            pitr::api::{PersistedPitrConfig, PitrOptions, PitrRuntimeOptions},
            tests::harness::is_io_uring_unavailable_error,
            wal::v8::leader::with_v8_segment_driver_for_test,
        };

        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("db");
        let repository = directory.path().join("repository");
        let engine = match with_v8_segment_driver_for_test(|| -> Result<Option<Arc<KvEngine>>> {
            let engine =
                match KvEngine::open_with_wal_io_mode(&database, options(), WalIoMode::Parallel) {
                    Ok(engine) => engine,
                    Err(error) if is_io_uring_unavailable_error(&error) => return Ok(None),
                    Err(error) => return Err(error),
                };
            engine.enable_pitr(PitrOptions {
                repository: repository.clone(),
                config: PersistedPitrConfig {
                    archive_interval: Duration::from_millis(50),
                    max_segment_bytes: 4 * 1024 * 1024,
                    max_unarchived_bytes: 16 * 1024 * 1024,
                    max_source_spool_bytes: 64 * 1024 * 1024,
                },
                runtime: PitrRuntimeOptions::default(),
            })?;

            Ok(Some(engine))
        })
        .unwrap()
        {
            Some(engine) => engine,
            None => return,
        };

        let initial_memtable = engine.inner.state.load().memtable.clone();
        assert!(initial_memtable.supports_v8_native_async_point_put());

        for idx in 0..8u32 {
            put_async_through_transient_pitr_barrier(
                &engine,
                format!("rot-k-{idx:02}").as_bytes(),
                format!("rot-v-{idx:02}").as_bytes(),
            )
            .await
            .unwrap();
        }

        until(|| {
            let current = engine.inner.state.load().memtable.clone();
            !Arc::ptr_eq(&current, &initial_memtable)
        })
        .await;

        let rotated_memtable = engine.inner.state.load().memtable.clone();
        assert!(
            rotated_memtable.supports_v8_native_async_point_put(),
            "rotated successor segment must retain the V8 segment durability driver"
        );

        let pause = NativeWritePause::new(NativeWriteStage::Admitted);
        *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));

        let writer_engine = Arc::clone(&engine);
        let mut writer = tokio::spawn(async move {
            put_async_through_transient_pitr_barrier(
                &writer_engine,
                b"rot-successor-key",
                b"rot-successor-val",
            )
            .await
        });
        tokio::select! {
            notified = tokio::time::timeout(Duration::from_secs(20), pause.reached.notified()) => {
                notified.expect("rotated successor Put must take the native async path");
            }
            outcome = &mut writer => {
                panic!("rotated successor Put exited before NativeWriteStage::Admitted: {outcome:?}");
            }
        }

        let blocked_slots = engine.inner.blocking.hold_all_slots_for_test();
        pause.release.notify_one();
        tokio::time::timeout(Duration::from_secs(20), writer)
            .await
            .expect("rotated successor native Put must finish with blocking slots held")
            .unwrap()
            .unwrap();
        drop(blocked_slots);

        engine.close_async().await.unwrap();
        drop(engine);

        let reopened = open(&database);
        for idx in 0..8u32 {
            assert_eq!(
                reopened
                    .get(format!("rot-k-{idx:02}").as_bytes())
                    .unwrap()
                    .as_deref(),
                Some(format!("rot-v-{idx:02}").as_bytes())
            );
        }
        assert_eq!(
            reopened.get(b"rot-successor-key").unwrap().as_deref(),
            Some(b"rot-successor-val".as_slice())
        );
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn v8_native_async_point_put_parallel_preparers_complete_concurrently_and_preserve_visibility()
     {
        struct ActivePrepGuard<'a>(&'a std::sync::atomic::AtomicUsize);
        impl Drop for ActivePrepGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let _prep_guard = crate::mvcc::V8NativePrepPermitsTestGuard::set(4);
        let Some(engine) = open_v8_pitr_engine(dir.path(), true).unwrap() else {
            return;
        };
        let mvcc = Arc::clone(engine.inner.mvcc.as_ref().unwrap());
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 4);

        let entered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let max_active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let rendezvous = Arc::new((std::sync::Mutex::new(0usize), std::sync::Condvar::new()));
        *mvcc.v8_point_stage1_hook.lock() = Some(Arc::new({
            let entered = Arc::clone(&entered);
            let active = Arc::clone(&active);
            let max_active = Arc::clone(&max_active);
            let rendezvous = Arc::clone(&rendezvous);
            move || {
                let current = active.fetch_add(1, Ordering::AcqRel) + 1;
                max_active.fetch_max(current, Ordering::AcqRel);
                let _guard = ActivePrepGuard(&active);
                if entered.fetch_add(1, Ordering::AcqRel) < 2 {
                    let (arrived, cvar) = &*rendezvous;
                    let deadline = std::time::Instant::now() + Duration::from_secs(5);
                    let mut count = arrived.lock().unwrap();
                    *count += 1;
                    if *count >= 2 {
                        cvar.notify_all();
                    } else {
                        while *count < 2 {
                            let Some(remaining) =
                                deadline.checked_duration_since(std::time::Instant::now())
                            else {
                                break;
                            };
                            let (next, _) = cvar.wait_timeout(count, remaining).unwrap();
                            count = next;
                        }
                    }
                }
            }
        }));

        let mut tasks = tokio::task::JoinSet::new();
        for idx in 0..16u32 {
            let writer_engine = Arc::clone(&engine);
            tasks.spawn(async move {
                let key = format!("a3-k-{idx:02}");
                let value = format!("a3-v-{idx:02}");
                writer_engine
                    .put_async(key.as_bytes(), value.as_bytes())
                    .await
                    .unwrap();
            });
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(joined) = tasks.join_next().await {
                joined.unwrap();
            }
        })
        .await
        .expect("parallel preparers must clear Stage 1 barrier and complete");
        *mvcc.v8_point_stage1_hook.lock() = None;

        assert!(
            max_active.load(Ordering::Acquire) >= 2,
            "expected at least 2 concurrent Stage 1 preparations, got {}",
            max_active.load(Ordering::Acquire)
        );
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 4);

        #[cfg(feature = "bench")]
        assert_eq!(engine.write_profile().async_point_native_count, 16);

        for idx in 0..16u32 {
            assert_eq!(
                engine
                    .get(format!("a3-k-{idx:02}").as_bytes())
                    .unwrap()
                    .as_deref(),
                Some(format!("a3-v-{idx:02}").as_bytes())
            );
        }

        engine.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn v8_native_async_point_put_releases_permit_after_stage2_while_stage3_is_paused() {
        let dir = tempfile::tempdir().unwrap();
        let _prep_guard = crate::mvcc::V8NativePrepPermitsTestGuard::set(1);
        let Some(engine) = open_v8_pitr_engine(dir.path(), true).unwrap() else {
            return;
        };
        let mvcc = Arc::clone(engine.inner.mvcc.as_ref().unwrap());
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 1);

        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let ts1 = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let ts2 = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let p1_entered = Arc::new(tokio::sync::Notify::new());
        let p2_entered = Arc::new(tokio::sync::Notify::new());
        struct Stage3ReleaseGuard(Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);
        impl Drop for Stage3ReleaseGuard {
            fn drop(&mut self) {
                let (locked, cvar) = &*self.0;
                *locked.lock().unwrap() = true;
                cvar.notify_all();
            }
        }

        let p1_release = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let _p1_release_guard = Stage3ReleaseGuard(Arc::clone(&p1_release));

        *mvcc.v8_point_stage3_hook.lock() = Some(Arc::new({
            let calls = Arc::clone(&calls);
            let ts1 = Arc::clone(&ts1);
            let ts2 = Arc::clone(&ts2);
            let p1_entered = Arc::clone(&p1_entered);
            let p2_entered = Arc::clone(&p2_entered);
            let p1_release = Arc::clone(&p1_release);
            move |commit_ts| match calls.fetch_add(1, Ordering::AcqRel) {
                0 => {
                    ts1.store(commit_ts, Ordering::Release);
                    p1_entered.notify_one();
                    let (locked, cvar) = &*p1_release;
                    let deadline = std::time::Instant::now() + Duration::from_secs(5);
                    let mut released = locked.lock().unwrap();
                    while !*released {
                        let Some(remaining) =
                            deadline.checked_duration_since(std::time::Instant::now())
                        else {
                            break;
                        };
                        let (next, _) = cvar.wait_timeout(released, remaining).unwrap();
                        released = next;
                    }
                }
                1 => {
                    ts2.store(commit_ts, Ordering::Release);
                    p2_entered.notify_one();
                }
                _ => {}
            }
        }));

        let p1_engine = Arc::clone(&engine);
        let p1 = tokio::spawn(async move { p1_engine.put_async(b"s3-p1", b"v1").await });
        tokio::time::timeout(Duration::from_secs(5), p1_entered.notified())
            .await
            .expect("producer 1 must reach Stage 3");

        assert_eq!(
            mvcc.v8_native_preparation_available_permits(),
            1,
            "single preparation permit must be released before Stage 3"
        );

        let p2_engine = Arc::clone(&engine);
        let p2 = tokio::spawn(async move { p2_engine.put_async(b"s3-p2", b"v2").await });
        tokio::time::timeout(Duration::from_secs(5), p2_entered.notified())
            .await
            .expect("producer 2 must admit and enter Stage 3 while producer 1 is paused");

        assert!(
            ts2.load(Ordering::Acquire) > ts1.load(Ordering::Acquire),
            "producer 2 must receive a strictly later commit_ts"
        );

        {
            let (locked, cvar) = &*p1_release;
            *locked.lock().unwrap() = true;
            cvar.notify_one();
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            p1.await.unwrap().unwrap();
            p2.await.unwrap().unwrap();
        })
        .await
        .expect("both producers must finish after Stage 3 resumes");
        *mvcc.v8_point_stage3_hook.lock() = None;

        assert_eq!(
            engine.get(b"s3-p1").unwrap().as_deref(),
            Some(b"v1".as_slice())
        );
        assert_eq!(
            engine.get(b"s3-p2").unwrap().as_deref(),
            Some(b"v2".as_slice())
        );
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 1);
        engine.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn v8_native_async_point_put_parallel_preparers_rotate_without_deadlock_when_permits_exceed_blocking_slots()
     {
        use crate::{
            pitr::api::{PersistedPitrConfig, PitrOptions, PitrRuntimeOptions},
            tests::harness::is_io_uring_unavailable_error,
            wal::v8::leader::with_v8_segment_driver_for_test,
        };

        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("db");
        let repository = dir.path().join("repository");
        let _prep_guard = crate::mvcc::V8NativePrepPermitsTestGuard::set(4);

        let mut opts = options();
        opts.target_sst_size = 128 * 1024;
        let engine = with_v8_segment_driver_for_test(|| {
            match KvEngine::open_with_wal_io_mode(&database, opts.clone(), WalIoMode::Parallel) {
                Ok(engine) => Ok(Some(engine)),
                Err(error) if is_io_uring_unavailable_error(&error) => Ok(None),
                Err(error) => Err(error),
            }
        })
        .unwrap();
        let Some(engine) = engine else {
            return;
        };
        engine
            .create_backup(crate::BackupOptions {
                repository: repository.clone(),
                use_hard_links: false,
            })
            .unwrap();
        with_v8_segment_driver_for_test(|| {
            engine.enable_pitr(PitrOptions {
                repository,
                config: PersistedPitrConfig {
                    archive_interval: Duration::from_millis(50),
                    max_segment_bytes: 4 * 1024 * 1024,
                    max_unarchived_bytes: 64 * 1024 * 1024,
                    max_source_spool_bytes: 64 * 1024 * 1024,
                },
                runtime: PitrRuntimeOptions::default(),
            })
        })
        .unwrap();

        let initial_memtable = engine.inner.state.load().memtable.clone();

        // Leave only 1 ordinary blocking slot (plus the 1 reserved maintenance
        // slot) while 4 V8 prep permits exist.
        let held_slots = engine.inner.blocking.hold_slots_leaving_for_test(2);

        // Hold the exclusive memtable gate and verify queued preparers yield
        // via ExclusivePending rather than deadlocking the sole ordinary slot.
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let exclusive_engine = Arc::clone(&engine);
        let exclusive_thread = std::thread::spawn(move || {
            let _guard = exclusive_engine.inner.active_memtable_lock.write();
            locked_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        });
        locked_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let mut tasks = tokio::task::JoinSet::new();
        let value = vec![b'r'; 32 * 1024];
        for idx in 0..4u32 {
            let writer_engine = Arc::clone(&engine);
            let value = value.clone();
            tasks.spawn(async move {
                let key = format!("a3-rot-{idx:02}");
                put_async_through_transient_pitr_barrier(&writer_engine, key.as_bytes(), &value)
                    .await
            });
        }
        tokio::time::timeout(
            Duration::from_secs(5),
            until(|| {
                engine
                    .inner
                    .v8_exclusive_pending_retries
                    .load(Ordering::Acquire)
                    > 0
            }),
        )
        .await
        .expect("parallel preparers must retry via ExclusivePending under exclusive gate");

        release_tx.send(()).unwrap();
        exclusive_thread.join().unwrap();

        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(joined) = tasks.join_next().await {
                joined.unwrap().unwrap();
            }
        })
        .await
        .expect("initial parallel preparers must complete after exclusive gate releases");

        // Deterministically wait for V8 PITR maintenance to rotate the active
        // segment while ordinary blocking slots remain constrained.
        tokio::time::timeout(
            Duration::from_secs(10),
            until(|| !Arc::ptr_eq(&engine.inner.state.load().memtable, &initial_memtable)),
        )
        .await
        .expect("V8 PITR maintenance must rotate the active segment without deadlocking");

        let mut rotated_tasks = tokio::task::JoinSet::new();
        for idx in 4..8u32 {
            let writer_engine = Arc::clone(&engine);
            let value = value.clone();
            rotated_tasks.spawn(async move {
                let key = format!("a3-rot-{idx:02}");
                put_async_through_transient_pitr_barrier(&writer_engine, key.as_bytes(), &value)
                    .await
            });
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(joined) = rotated_tasks.join_next().await {
                joined.unwrap().unwrap();
            }
        })
        .await
        .expect("post-rotation parallel preparers must complete with constrained blocking slots");
        drop(held_slots);

        let rotated_memtable = engine.inner.state.load().memtable.clone();
        assert!(
            !Arc::ptr_eq(&initial_memtable, &rotated_memtable),
            "writes must have rotated the active V8 PITR WAL segment"
        );

        engine.close_async().await.unwrap();
        drop(engine);

        let reopened = open(&database);
        for idx in 0..8u32 {
            assert_eq!(
                reopened
                    .get(format!("a3-rot-{idx:02}").as_bytes())
                    .unwrap()
                    .as_deref(),
                Some(value.as_slice())
            );
        }
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn v8_sync_point_put_panic_after_admission_poisons_mvcc_publication() {
        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_pitr_engine(dir.path(), true).unwrap() else {
            return;
        };
        let mvcc = Arc::clone(engine.inner.mvcc.as_ref().unwrap());

        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        *mvcc.v8_point_stage3_hook.lock() = Some(Arc::new({
            let fired = Arc::clone(&fired);
            move |_commit_ts| {
                if !fired.swap(true, Ordering::AcqRel) {
                    panic!("injected stage3 panic");
                }
            }
        }));

        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            engine.put(b"panic-k", b"panic-v")
        }));
        assert!(
            panic_res.is_err(),
            "sync Point Put must unwind on Stage 3 panic"
        );
        *mvcc.v8_point_stage3_hook.lock() = None;

        assert!(
            mvcc.ensure_publication_healthy().is_err(),
            "MVCC publication must be poisoned after Stage 3 panic"
        );
        let after_err = engine.put(b"after-panic", b"v");
        assert!(
            after_err.is_err(),
            "MVCC publication must be poisoned after Stage 3 panic"
        );
        drop(engine);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn v8_native_async_point_put_stage3_error_retires_once_and_releases_resources() {
        let dir = tempfile::tempdir().unwrap();
        let _prep_guard = crate::mvcc::V8NativePrepPermitsTestGuard::set(4);
        let Some(engine) = open_v8_pitr_engine(dir.path(), true).unwrap() else {
            return;
        };
        let mvcc = Arc::clone(engine.inner.mvcc.as_ref().unwrap());

        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        *mvcc.v8_point_stage3_error_hook.lock() = Some(Arc::new({
            let fired = Arc::clone(&fired);
            move |_commit_ts| {
                (!fired.swap(true, Ordering::AcqRel))
                    .then(|| "injected stage3 frame error".to_string())
            }
        }));

        let err = engine
            .put_async(b"s3-err-k", b"s3-err-v")
            .await
            .expect_err("Stage 3 frame error must propagate");
        assert!(
            format!("{err:#}").contains("injected stage3 frame error"),
            "unexpected error: {err:#}"
        );
        *mvcc.v8_point_stage3_error_hook.lock() = None;

        assert_eq!(
            mvcc.in_flight_count_for_test(),
            0,
            "failed Stage 3 commit must retire once without in_flight underflow"
        );
        assert!(
            mvcc.ensure_publication_healthy().is_ok(),
            "Stage 3 non-recovery Err must not poison MVCC publication"
        );
        assert_eq!(
            mvcc.v8_native_preparation_available_permits(),
            4,
            "preparation permit must be released after Stage 2"
        );
        assert!(
            engine.inner.active_memtable_lock.try_write().is_some(),
            "memtable lease must be released on Stage 3 error"
        );
        drop(engine);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn v8_native_async_point_put_mixed_sync_and_async_writers_preserve_order_and_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let _prep_guard = crate::mvcc::V8NativePrepPermitsTestGuard::set(4);
        let Some(engine) = open_v8_pitr_engine(dir.path(), true).unwrap() else {
            return;
        };
        let mvcc = Arc::clone(engine.inner.mvcc.as_ref().unwrap());

        let mut tasks = tokio::task::JoinSet::new();
        for writer in 0..4u32 {
            let writer_engine = Arc::clone(&engine);
            tasks.spawn_blocking(move || {
                for step in 0..8u32 {
                    if step == 7 {
                        writer_engine
                            .put(b"shared-key", format!("sync-{writer}").as_bytes())
                            .unwrap();
                    } else {
                        writer_engine
                            .put(
                                format!("mix-s-{writer}-{step}").as_bytes(),
                                format!("sv-{writer}-{step}").as_bytes(),
                            )
                            .unwrap();
                    }
                }
            });
        }
        for writer in 0..8u32 {
            let writer_engine = Arc::clone(&engine);
            tasks.spawn(async move {
                for step in 0..8u32 {
                    if step == 7 {
                        writer_engine
                            .put_async(b"shared-key", format!("async-{writer}").as_bytes())
                            .await
                            .unwrap();
                    } else {
                        writer_engine
                            .put_async(
                                format!("mix-a-{writer}-{step}").as_bytes(),
                                format!("av-{writer}-{step}").as_bytes(),
                            )
                            .await
                            .unwrap();
                    }
                }
            });
        }

        tokio::time::timeout(Duration::from_secs(15), async {
            while let Some(joined) = tasks.join_next().await {
                joined.unwrap();
            }
        })
        .await
        .expect("mixed sync and async V8 Point Put writers must complete");

        assert_eq!(mvcc.latest_commit_ts(), 96);
        for writer in 0..4u32 {
            for step in 0..7u32 {
                assert_eq!(
                    engine
                        .get(format!("mix-s-{writer}-{step}").as_bytes())
                        .unwrap()
                        .as_deref(),
                    Some(format!("sv-{writer}-{step}").as_bytes())
                );
            }
        }
        for writer in 0..8u32 {
            for step in 0..7u32 {
                assert_eq!(
                    engine
                        .get(format!("mix-a-{writer}-{step}").as_bytes())
                        .unwrap()
                        .as_deref(),
                    Some(format!("av-{writer}-{step}").as_bytes())
                );
            }
        }
        let shared_before = engine.get(b"shared-key").unwrap();
        assert!(shared_before.is_some());

        engine.close_async().await.unwrap();
        drop(engine);

        let reopened = open(&dir.path().join("db"));
        for writer in 0..4u32 {
            for step in 0..7u32 {
                assert_eq!(
                    reopened
                        .get(format!("mix-s-{writer}-{step}").as_bytes())
                        .unwrap()
                        .as_deref(),
                    Some(format!("sv-{writer}-{step}").as_bytes())
                );
            }
        }
        for writer in 0..8u32 {
            for step in 0..7u32 {
                assert_eq!(
                    reopened
                        .get(format!("mix-a-{writer}-{step}").as_bytes())
                        .unwrap()
                        .as_deref(),
                    Some(format!("av-{writer}-{step}").as_bytes())
                );
            }
        }
        assert_eq!(reopened.get(b"shared-key").unwrap(), shared_before);
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn v8_native_async_point_put_releases_preparation_permit_before_durability_and_handles_cancellation()
     {
        let dir = tempfile::tempdir().unwrap();
        let _prep_guard = crate::mvcc::V8NativePrepPermitsTestGuard::set(4);
        let Some(engine) = open_v8_pitr_engine(dir.path(), true).unwrap() else {
            return;
        };
        let mvcc = Arc::clone(engine.inner.mvcc.as_ref().unwrap());
        let pause = NativeWritePause::new(NativeWriteStage::Admitted);
        *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));

        let writer_engine = Arc::clone(&engine);
        let mut handle = tokio::spawn(async move {
            writer_engine
                .put_async(b"a3-cancel-k", b"a3-cancel-v")
                .await
                .unwrap();
        });
        tokio::time::timeout(Duration::from_secs(20), pause.reached.notified())
            .await
            .unwrap();

        // Preparation permit must already be released at Admitted (before durability).
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 4);

        handle.abort();
        let _ = (&mut handle).await;
        pause.release.notify_one();

        tokio::time::timeout(Duration::from_secs(5), async {
            while engine.get(b"a3-cancel-k").unwrap().is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("cancelled native Put must still complete durability and publish");

        assert_eq!(mvcc.v8_native_preparation_available_permits(), 4);
        engine.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_native_async_mixed_point_and_batch_ticket_window_1_and_2() {
        use crate::{
            lsm_storage::WriteBatchRecord,
            tests::harness::is_io_uring_unavailable_error,
            wal::v8::leader::{
                with_v8_max_inflight_tickets_for_test, with_v8_native_async_for_test,
            },
        };

        for (ticket_limit, max_blocking) in [(1, 1), (1, 2), (2, 1)] {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .max_blocking_threads(max_blocking)
                .build()
                .unwrap();
            runtime.block_on(async {
                let dir = tempfile::tempdir().unwrap();
                let database = dir.path().join("db");
                let repository = dir.path().join("repository");
                let engine = with_v8_native_async_for_test(|| {
                    with_v8_max_inflight_tickets_for_test(ticket_limit, || {
                        let engine = match KvEngine::open_with_wal_io_mode(
                            &database,
                            options(),
                            WalIoMode::Parallel,
                        ) {
                            Ok(engine) => engine,
                            Err(error) if is_io_uring_unavailable_error(&error) => {
                                return Ok(None);
                            }
                            Err(error) => return Err(error),
                        };
                        engine.enable_pitr(crate::pitr::api::PitrOptions {
                            repository,
                            config: crate::pitr::api::PersistedPitrConfig {
                                archive_interval: Duration::from_secs(60),
                                max_segment_bytes: 16 * 1024 * 1024,
                                max_unarchived_bytes: 64 * 1024 * 1024,
                                max_source_spool_bytes: 128 * 1024 * 1024,
                            },
                            runtime: crate::pitr::api::PitrRuntimeOptions::default(),
                        })?;
                        Ok(Some(engine))
                    })
                })
                .unwrap();
                let Some(engine) = engine else {
                    return;
                };
                assert_eq!(engine.v8_max_inflight_tickets(), Some(ticket_limit));

                let mut tasks = Vec::new();
                // Async Point Puts
                for w in 0..4u32 {
                    let e = Arc::clone(&engine);
                    tasks.push(tokio::spawn(async move {
                        for i in 0..6u32 {
                            e.put_async(
                                format!("pt-{ticket_limit}-{w}-{i}").as_bytes(),
                                format!("pv-{w}-{i}").as_bytes(),
                            )
                            .await
                            .unwrap();
                        }
                    }));
                }
                // Async Batches
                for w in 0..2u32 {
                    let e = Arc::clone(&engine);
                    tasks.push(tokio::spawn(async move {
                        for i in 0..4u32 {
                            e.write_batch_async(&[
                                WriteBatchRecord::Put(
                                    format!("ab-{ticket_limit}-{w}-{i}-a").into_bytes(),
                                    b"bv1".to_vec(),
                                ),
                                WriteBatchRecord::Put(
                                    format!("ab-{ticket_limit}-{w}-{i}-b").into_bytes(),
                                    b"bv2".to_vec(),
                                ),
                            ])
                            .await
                            .unwrap();
                        }
                    }));
                }
                // Uncredited synchronous Batch + Put on a dedicated OS thread
                let sync_engine = Arc::clone(&engine);
                let sync_handle = std::thread::spawn(move || {
                    for i in 0..4u32 {
                        sync_engine
                            .write_batch(&[WriteBatchRecord::Put(
                                format!("sb-{ticket_limit}-{i}").into_bytes(),
                                b"sbv".to_vec(),
                            )])
                            .unwrap();
                        sync_engine
                            .put(format!("sp-{ticket_limit}-{i}").as_bytes(), b"spv")
                            .unwrap();
                    }
                });

                tokio::time::timeout(Duration::from_secs(15), async {
                    for t in tasks {
                        t.await.unwrap();
                    }
                })
                .await
                .expect("mixed Point/Batch workload must complete without deadlock");
                sync_handle.join().unwrap();

                assert_eq!(
                    engine
                        .inner
                        .state
                        .load()
                        .memtable
                        .v8_parallel_reserved_credit_tickets(),
                    Some(0)
                );
                engine.close_async().await.unwrap();
            });
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn v8_native_async_ticket_window_2_and_mixed_writers() {
        use crate::wal::v8::leader::{
            with_v8_max_inflight_tickets_for_test, with_v8_native_async_for_test,
        };

        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = with_v8_native_async_for_test(|| {
            with_v8_max_inflight_tickets_for_test(2, || open_v8_pitr_engine(dir.path(), true))
        })
        .unwrap() else {
            return;
        };
        engine.inner.mvcc.as_ref().unwrap();

        let mut tasks = Vec::new();
        for w in 0..6u32 {
            let e = Arc::clone(&engine);
            tasks.push(tokio::spawn(async move {
                for i in 0..6u32 {
                    e.put_async(format!("fc-a-{w}-{i}").as_bytes(), b"v")
                        .await
                        .unwrap();
                }
            }));
        }
        let sync_engine = Arc::clone(&engine);
        let sync_handle = std::thread::spawn(move || {
            for i in 0..8u32 {
                sync_engine
                    .put(format!("fc-s-{i}").as_bytes(), b"v")
                    .unwrap();
            }
        });

        tokio::time::timeout(Duration::from_secs(60), async {
            for t in tasks {
                t.await.unwrap();
            }
        })
        .await
        .expect("mixed async/sync with ticket window 2 must not deadlock");
        sync_handle.join().unwrap();
        assert_eq!(
            engine
                .inner
                .state
                .load()
                .memtable
                .v8_parallel_reserved_credit_tickets(),
            Some(0)
        );
        engine.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn v8_native_async_ticket_window_1024_opens_and_writes() {
        use crate::wal::v8::leader::{
            with_v8_max_inflight_tickets_for_test, with_v8_native_async_for_test,
        };

        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = with_v8_native_async_for_test(|| {
            with_v8_max_inflight_tickets_for_test(1024, || open_v8_pitr_engine(dir.path(), true))
        })
        .unwrap() else {
            return;
        };
        assert_eq!(
            engine
                .inner
                .state
                .load()
                .memtable
                .v8_parallel_remaining_inflight_tickets(),
            Some(1024)
        );

        let mut tasks = Vec::new();
        for w in 0..16u32 {
            let e = Arc::clone(&engine);
            tasks.push(tokio::spawn(async move {
                for i in 0..4u32 {
                    e.put_async(
                        format!("w1024-{w}-{i}").as_bytes(),
                        format!("val-{w}-{i}").as_bytes(),
                    )
                    .await
                    .unwrap();
                }
            }));
        }

        tokio::time::timeout(Duration::from_secs(60), async {
            for t in tasks {
                t.await.unwrap();
            }
        })
        .await
        .expect("async writes with ticket window 1024 must succeed without stalling");

        for w in 0..16u32 {
            for i in 0..4u32 {
                let key = format!("w1024-{w}-{i}");
                let expected = format!("val-{w}-{i}");
                assert_eq!(
                    engine.get(key.as_bytes()).unwrap().as_deref(),
                    Some(expected.as_bytes())
                );
            }
        }
        assert_eq!(
            engine
                .inner
                .state
                .load()
                .memtable
                .v8_parallel_reserved_credit_tickets(),
            Some(0)
        );
        engine.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn v8_native_async_credit_cancellation_and_rotation_with_outstanding_credits() {
        use crate::wal::v8::leader::{
            with_v8_max_inflight_tickets_for_test, with_v8_native_async_for_test,
        };

        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = with_v8_native_async_for_test(|| {
            with_v8_max_inflight_tickets_for_test(2, || open_v8_pitr_engine(dir.path(), true))
        })
        .unwrap() else {
            return;
        };

        let mut tasks = Vec::new();
        for w in 0..6u32 {
            let e = Arc::clone(&engine);
            tasks.push(tokio::spawn(async move {
                for i in 0..10u32 {
                    e.put_async(format!("rot-{w}-{i}").as_bytes(), b"rv")
                        .await
                        .unwrap();
                }
            }));
        }
        let cancel_engine = Arc::clone(&engine);
        let cancelled = tokio::spawn(async move {
            for i in 0..20u32 {
                cancel_engine
                    .put_async(format!("rot-cancel-{i}").as_bytes(), b"rv")
                    .await
                    .unwrap();
            }
        });
        // Trigger memtable freeze/rotation and task cancellation while credited Point Puts are in
        // flight.
        for step in 0..3 {
            tokio::time::sleep(Duration::from_millis(2)).await;
            if step == 1 {
                cancelled.abort();
            }
            let e = Arc::clone(&engine);
            tokio::task::spawn_blocking(move || {
                let state_lock = e.inner.state_lock.lock();
                let _ = e.inner.force_freeze_memtable(&state_lock);
            })
            .await
            .unwrap();
        }
        let _ = cancelled.await;

        tokio::time::timeout(Duration::from_secs(60), async {
            for t in tasks {
                t.await.unwrap();
            }
        })
        .await
        .expect("rotation with outstanding credits must complete without deadlock");

        assert_eq!(
            engine
                .inner
                .state
                .load()
                .memtable
                .v8_parallel_reserved_credit_tickets(),
            Some(0)
        );
        engine.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_native_async_batch_rotation_exits_blocking_pool_and_reacquires_credit_deterministically()
    {
        use crate::{
            lsm_storage::WriteBatchRecord,
            tests::harness::is_io_uring_unavailable_error,
            wal::v8::{
                leader::{with_v8_max_inflight_tickets_for_test, with_v8_native_async_for_test},
                prepare::PreparedWalV8Batch,
            },
        };

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let database = dir.path().join("db");
            let repository = dir.path().join("repository");
            let engine = with_v8_native_async_for_test(|| {
                with_v8_max_inflight_tickets_for_test(1, || {
                    let engine = match KvEngine::open_with_wal_io_mode(
                        &database,
                        options(),
                        WalIoMode::Parallel,
                    ) {
                        Ok(engine) => engine,
                        Err(error) if is_io_uring_unavailable_error(&error) => return Ok(None),
                        Err(error) => return Err(error),
                    };
                    engine.enable_pitr(crate::pitr::api::PitrOptions {
                        repository,
                        config: crate::pitr::api::PersistedPitrConfig {
                            archive_interval: Duration::from_secs(60),
                            max_segment_bytes: 16 * 1024 * 1024,
                            max_unarchived_bytes: 64 * 1024 * 1024,
                            max_source_spool_bytes: 128 * 1024 * 1024,
                        },
                        runtime: crate::pitr::api::PitrRuntimeOptions::default(),
                    })?;
                    Ok(Some(engine))
                })
            })
            .unwrap();
            let Some(engine) = engine else {
                return;
            };
            assert_eq!(engine.v8_max_inflight_tickets(), Some(1));
            put_async_through_transient_pitr_barrier(&engine, b"warm-rot", b"1")
                .await
                .unwrap();

            let pause = NativeWritePause::new(NativeWriteStage::BatchCreditAcquired);
            *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));

            let old_memtable = engine.inner.state.load().memtable.clone();
            let batch_engine = Arc::clone(&engine);
            let batch_handle = tokio::spawn(async move {
                batch_engine
                    .write_batch_async(&[WriteBatchRecord::Put(
                        b"det-rot-k".to_vec(),
                        b"det-rot-v".to_vec(),
                    )])
                    .await
                    .unwrap();
            });

            // 1. Batch A holds old_memtable's sole credit before entering blocking pool.
            tokio::time::timeout(Duration::from_secs(20), pause.reached.notified())
                .await
                .unwrap();
            assert_eq!(old_memtable.v8_parallel_reserved_credit_tickets(), Some(1));

            // 2. Trigger PITR rotation to new_memtable while Batch A holds old_memtable's credit.
            let rotate_engine = Arc::clone(&engine);
            let old_segment_id = engine
                .pitr_manifest_state
                .lock()
                .active_segment_id
                .expect("active PITR segment id");
            std::thread::spawn(move || rotate_engine.run_pitr_maintenance(old_segment_id))
                .join()
                .expect("PITR maintenance thread panicked")
                .expect("explicit PITR rotation to new_memtable must succeed");
            tokio::time::timeout(
                Duration::from_secs(5),
                until(|| {
                    let current = engine.inner.state.load().memtable.clone();
                    !Arc::ptr_eq(&current, &old_memtable)
                }),
            )
            .await
            .expect("PITR rotation to new_memtable must complete");
            let new_memtable = engine.inner.state.load().memtable.clone();
            assert_ne!(new_memtable.id(), old_memtable.id());

            // 3. Occupy all of new_memtable's ticket credits (simulating Point B holding the last
            //    slot).
            let point_b_bytes = PreparedWalV8Batch::<()>::point_put_reserved_bytes(4, 4).unwrap();
            let new_limit = new_memtable.v8_max_inflight_tickets().unwrap();
            let mut new_memtable_credits = Vec::with_capacity(new_limit);
            for _ in 0..new_limit {
                let credit = new_memtable
                    .acquire_v8_async_resource_credit(point_b_bytes)
                    .expect("new_memtable supports V8 async credit")
                    .await
                    .unwrap();
                new_memtable_credits.push(credit);
            }
            assert_eq!(
                new_memtable.v8_parallel_remaining_inflight_tickets(),
                Some(0)
            );

            // 4. Release Batch A into the sole Blocking Pool slot: it must see rotation, drop old
            //    credit, return RetryCredit, and exit the Blocking Pool without waiting.
            pause.release.notify_one();
            tokio::time::timeout(
                Duration::from_secs(5),
                until(|| {
                    old_memtable.v8_parallel_reserved_credit_tickets() == Some(0)
                        && new_memtable.v8_parallel_async_credit_waiters_len_for_test() == Some(1)
                }),
            )
            .await
            .expect(
                "Batch A must drop old credit, return RetryCredit, and park on new_memtable async credit queue",
            );
            let pool_probe =
                tokio::time::timeout(Duration::from_secs(5), engine.inner.blocking.run(|| 42_u32))
                    .await
                    .expect("Blocking Pool slot must remain free while Batch A awaits new credit");
            assert_eq!(pool_probe, 42);

            // 5. Release the held credits: Batch A must re-acquire credit and complete cleanly.
            drop(new_memtable_credits);
            tokio::time::timeout(Duration::from_secs(5), batch_handle)
                .await
                .expect("Batch A must complete after credit release")
                .unwrap();

            assert_eq!(
                engine.get(b"det-rot-k").unwrap().as_deref(),
                Some(b"det-rot-v".as_slice())
            );
            assert_eq!(new_memtable.v8_parallel_reserved_credit_tickets(), Some(0));
            engine.close_async().await.unwrap();
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_native_async_transaction_and_point_put_window_1_blocking_1_no_deadlock() {
        use crate::{
            tests::harness::is_io_uring_unavailable_error,
            wal::v8::leader::{
                with_v8_max_inflight_tickets_for_test, with_v8_native_async_for_test,
            },
        };

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let database = dir.path().join("db");
            let repository = dir.path().join("repository");
            let engine = with_v8_native_async_for_test(|| {
                with_v8_max_inflight_tickets_for_test(1, || {
                    let engine = match KvEngine::open_with_wal_io_mode(
                        &database,
                        options(),
                        WalIoMode::Parallel,
                    ) {
                        Ok(engine) => engine,
                        Err(error) if is_io_uring_unavailable_error(&error) => return Ok(None),
                        Err(error) => return Err(error),
                    };
                    engine.enable_pitr(crate::pitr::api::PitrOptions {
                        repository,
                        config: crate::pitr::api::PersistedPitrConfig {
                            archive_interval: Duration::from_secs(60),
                            max_segment_bytes: 16 * 1024 * 1024,
                            max_unarchived_bytes: 64 * 1024 * 1024,
                            max_source_spool_bytes: 128 * 1024 * 1024,
                        },
                        runtime: crate::pitr::api::PitrRuntimeOptions::default(),
                    })?;
                    Ok(Some(engine))
                })
            })
            .unwrap();
            let Some(engine) = engine else {
                return;
            };
            assert_eq!(engine.v8_max_inflight_tickets(), Some(1));
            engine.put(b"warm-txn-w1", b"1").unwrap();

            let memtable = engine.inner.state.load().memtable.clone();
            let pause = NativeWritePause::new(NativeWriteStage::PointCreditAcquired);
            *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));

            let point_engine = Arc::clone(&engine);
            let point_handle = tokio::spawn(async move {
                point_engine.put_async(b"point-a", b"va").await.unwrap();
            });
            tokio::time::timeout(Duration::from_secs(20), pause.reached.notified())
                .await
                .unwrap();

            let txn = engine.new_txn_async().unwrap();
            txn.put(b"txn-b", b"vb").unwrap();
            let commit_fut = txn.commit_async();
            let txn_handle = tokio::spawn(async move { commit_fut.await.unwrap() });

            tokio::time::timeout(
                Duration::from_secs(5),
                until(|| memtable.v8_parallel_async_credit_waiters_len_for_test() == Some(1)),
            )
            .await
            .expect("Transaction commit must park on async credit queue");

            let pool_probe =
                tokio::time::timeout(Duration::from_secs(5), engine.inner.blocking.run(|| 42_u32))
                    .await
                    .expect("Sole Blocking Pool slot must remain free while txn awaits credit");
            assert_eq!(pool_probe, 42);

            pause.release.notify_one();
            tokio::time::timeout(Duration::from_secs(5), async {
                point_handle.await.unwrap();
                txn_handle.await.unwrap();
            })
            .await
            .expect("Point Put and Transaction commit must complete without deadlock");
            drop(txn);

            assert_eq!(
                engine.get(b"point-a").unwrap().as_deref(),
                Some(b"va".as_slice())
            );
            assert_eq!(
                engine.get(b"txn-b").unwrap().as_deref(),
                Some(b"vb".as_slice())
            );
            assert_eq!(memtable.v8_parallel_reserved_credit_tickets(), Some(0));

            *engine.inner.native_write_pause.lock() = None;
            let mut wave = Vec::with_capacity(16);
            for i in 0..8usize {
                let pe = Arc::clone(&engine);
                wave.push(tokio::spawn(async move {
                    pe.put_async(format!("wave-p-{i}").as_bytes(), b"pv")
                        .await
                        .unwrap();
                }));
                let te = Arc::clone(&engine);
                wave.push(tokio::spawn(async move {
                    let commit_fut = {
                        let txn = te.new_txn_async().unwrap();
                        txn.put(format!("wave-t-{i}").as_bytes(), b"tv").unwrap();
                        txn.commit_async()
                    };
                    commit_fut.await.unwrap();
                }));
            }
            tokio::time::timeout(Duration::from_secs(10), async {
                for handle in wave {
                    handle.await.unwrap();
                }
            })
            .await
            .expect(
                "Concurrent Point Put + Transaction wave under window=1, blocking=1 must complete",
            );

            engine.close_async().await.unwrap();
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_native_async_transaction_capacity_retry_reacquires_credit_asynchronously() {
        use crate::{
            tests::harness::is_io_uring_unavailable_error,
            wal::v8::{leader::with_v8_max_inflight_tickets_for_test, prepare::PreparedWalV8Batch},
        };

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let database = dir.path().join("db");
            let repository = dir.path().join("repository");
            let mut requested = crate::wal::v8::leader::WalV8RequestedConfig::native_async();
            requested.max_inflight_tickets_override = Some(32);
            let engine = crate::wal::v8::leader::with_v8_requested_config_for_test(requested, || {
                with_v8_max_inflight_tickets_for_test(1, || {
                    let engine = match KvEngine::open_with_wal_io_mode(
                        &database,
                        options(),
                        WalIoMode::Parallel,
                    ) {
                        Ok(engine) => engine,
                        Err(error) if is_io_uring_unavailable_error(&error) => return Ok(None),
                        Err(error) => return Err(error),
                    };
                    engine.enable_pitr(crate::pitr::api::PitrOptions {
                        repository,
                        config: crate::pitr::api::PersistedPitrConfig {
                            archive_interval: Duration::from_secs(3600),
                            max_segment_bytes: 256 * 1024,
                            max_unarchived_bytes: 2 * 1024 * 1024,
                            max_source_spool_bytes: 2 * 1024 * 1024,
                        },
                        runtime: crate::pitr::api::PitrRuntimeOptions::default(),
                    })?;
                    Ok(Some(engine))
                })
            })
            .unwrap();
            let Some(engine) = engine else {
                return;
            };
            // Keep `imm0` unflushed while filling `spool_holds` so the test
            // reliably exercises the `SourceSpoolLimit` `CapacityRetry` emergency
            // flush path instead of being preempted by proactive background flush.
            engine.inner.set_pitr_proactive_flush_watermark_pct_for_test(0);
            let seed_val = vec![b's'; 32 * 1024];
            let prev_memtable = engine.inner.state.load().memtable.clone();
            for entry_idx in 0..8usize {
                if !Arc::ptr_eq(&engine.inner.state.load().memtable, &prev_memtable) {
                    break;
                }
                match put_async_through_transient_pitr_barrier(
                    &engine,
                    format!("seed-spool-0-{entry_idx}").as_bytes(),
                    &seed_val,
                )
                .await
                {
                    Ok(()) => {}
                    Err(error)
                        if format!("{error:#}")
                            .contains("v8 WAL segment rotation required before retrying batch") =>
                    {
                        break;
                    }
                    Err(error) => panic!("unexpected seed put error: {error:#}"),
                }
            }
            tokio::time::timeout(
                Duration::from_secs(5),
                until(|| !Arc::ptr_eq(&engine.inner.state.load().memtable, &prev_memtable)),
            )
            .await
            .expect("PITR must rotate seed memtable");
            tokio::time::timeout(
                Duration::from_secs(5),
                until(|| {
                    let guard = engine.pitr_manifest_state.lock();
                    !guard.obligations.is_empty()
                        && guard
                            .obligations
                            .values()
                            .all(|o| o.state == crate::pitr::manifest::ObligationState::Reclaimable)
                }),
            )
            .await
            .expect("PITR must archive seed segment and mark it reclaimable");

            let active_memtable = engine.inner.state.load().memtable.clone();
            // Flush any speculative O_DIRECT extent tail slack on the rotated
            // segment before filling the source spool so the transaction's first
            // attempt hits `SourceSpoolLimit` cleanly instead of reclaiming tail
            // slack inline inside `reserve_batch_resources`.
            active_memtable
                .reclaim_v8_extent_preallocator_tail_for_test()
                .unwrap();
            let active_owner = active_memtable
                .wal_v8_reservation_owner()
                .expect("active V8 PITR memtable has reservation owner");
            let chunk_bytes = 32 * 1024_u64;
            let chunk_frame_bytes =
                crate::wal::v7::admission::WalV7ResourceCharge::for_batch(chunk_bytes)
                    .unwrap()
                    .logical_wal_bytes
                    - crate::wal::v8::codec::WAL_V8_FRAME_LEN as u64;
            let mut spool_holds = Vec::new();
            loop {
                match active_owner.reserve_batch(chunk_bytes, chunk_frame_bytes) {
                    Ok(hold) => spool_holds.push(hold),
                    Err(error) => {
                        assert!(
                            matches!(
                                error.downcast_ref::<crate::wal::v7::admission::WalV7ReservationError>(),
                                Some(crate::wal::v7::admission::WalV7ReservationError::SourceSpoolLimit { .. })
                            ),
                            "expected SourceSpoolLimit while filling spool, got {error:#}"
                        );
                        break;
                    }
                }
            }
            assert!(
                !spool_holds.is_empty(),
                "expected at least one source-spool reservation before hitting limit"
            );

            let pause = NativeWritePause::new(NativeWriteStage::CapacityRetry);
            *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));

            let txn = engine.new_txn_async().unwrap();
            let txn_val = vec![b'x'; 32 * 1024];
            for entry_idx in 0..2usize {
                txn.put(format!("cap-txn-k-{entry_idx}").as_bytes(), &txn_val)
                    .unwrap();
            }
            let commit_fut = txn.commit_async();
            let mut txn_handle = tokio::spawn(commit_fut);

            tokio::select! {
                reached = tokio::time::timeout(Duration::from_secs(20), pause.reached.notified()) => {
                    reached.expect("Transaction must hit SourceSpoolLimit CapacityRetry and flush spool");
                }
                early = &mut txn_handle => {
                    panic!("Transaction finished before hitting SourceSpoolLimit CapacityRetry: {early:?}");
                }
            }

            let retry_memtable = engine.inner.state.load().memtable.clone();

            let point_bytes = PreparedWalV8Batch::<()>::point_put_reserved_bytes(4, 4).unwrap();
            let retry_limit = retry_memtable.v8_max_inflight_tickets().unwrap();
            let mut retry_memtable_credits = Vec::with_capacity(retry_limit);
            for _ in 0..retry_limit {
                let credit = tokio::time::timeout(
                    Duration::from_secs(5),
                    retry_memtable
                        .acquire_v8_async_resource_credit(point_bytes)
                        .expect("retry_memtable supports V8 async credit"),
                )
                .await
                .expect("timed out acquiring retry_memtable credit")
                .unwrap();
                retry_memtable_credits.push(credit);
            }
            assert_eq!(
                retry_memtable.v8_parallel_remaining_inflight_tickets(),
                Some(0)
            );

            pause.release.notify_one();
            tokio::time::timeout(
                Duration::from_secs(5),
                until(|| retry_memtable.v8_parallel_async_credit_waiters_len_for_test() == Some(1)),
            )
            .await
            .expect(
                "Transaction must park on retry_memtable async credit queue after CapacityRetry",
            );

            let pool_probe =
                tokio::time::timeout(Duration::from_secs(5), engine.inner.blocking.run(|| 42_u32))
                    .await
                    .expect("Sole Blocking Pool slot must remain free after CapacityRetry");
            assert_eq!(pool_probe, 42);

            drop(retry_memtable_credits);
            tokio::time::timeout(Duration::from_secs(5), txn_handle)
                .await
                .expect("Transaction must complete after credit release")
                .unwrap()
                .unwrap();

            drop(spool_holds);
            assert!(txn.read_guard.lock().is_none());
            drop(txn);
            assert_eq!(
                engine.get(b"cap-txn-k-0").unwrap().as_deref(),
                Some(txn_val.as_slice())
            );
            assert_eq!(
                retry_memtable.v8_parallel_reserved_credit_tickets(),
                Some(0)
            );
            engine.close_async().await.unwrap();
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_native_async_transaction_cancellation_releases_credit_and_resets_claim() {
        use crate::{
            tests::harness::is_io_uring_unavailable_error,
            wal::v8::{
                leader::{with_v8_max_inflight_tickets_for_test, with_v8_native_async_for_test},
                prepare::PreparedWalV8Batch,
            },
        };

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let database = dir.path().join("db");
            let repository = dir.path().join("repository");
            let engine = with_v8_native_async_for_test(|| {
                with_v8_max_inflight_tickets_for_test(1, || {
                    let engine = match KvEngine::open_with_wal_io_mode(
                        &database,
                        options(),
                        WalIoMode::Parallel,
                    ) {
                        Ok(engine) => engine,
                        Err(error) if is_io_uring_unavailable_error(&error) => return Ok(None),
                        Err(error) => return Err(error),
                    };
                    engine.enable_pitr(crate::pitr::api::PitrOptions {
                        repository,
                        config: crate::pitr::api::PersistedPitrConfig {
                            archive_interval: Duration::from_secs(60),
                            max_segment_bytes: 16 * 1024 * 1024,
                            max_unarchived_bytes: 64 * 1024 * 1024,
                            max_source_spool_bytes: 128 * 1024 * 1024,
                        },
                        runtime: crate::pitr::api::PitrRuntimeOptions::default(),
                    })?;
                    Ok(Some(engine))
                })
            })
            .unwrap();
            let Some(engine) = engine else {
                return;
            };
            assert_eq!(engine.v8_max_inflight_tickets(), Some(1));
            engine.put(b"warm-cancel-txn", b"1").unwrap();

            let memtable = engine.inner.state.load().memtable.clone();
            let hold_bytes = PreparedWalV8Batch::<()>::point_put_reserved_bytes(4, 4).unwrap();
            let held_credit = memtable
                .acquire_v8_async_resource_credit(hold_bytes)
                .expect("memtable supports V8 async credit")
                .await
                .unwrap();
            assert_eq!(memtable.v8_parallel_remaining_inflight_tickets(), Some(0));

            let txn = engine.new_txn_async().unwrap();
            txn.put(b"cancel-txn-k", b"cancel-txn-v").unwrap();
            let commit_fut = txn.commit_async();
            let commit_handle = tokio::spawn(commit_fut);

            tokio::time::timeout(
                Duration::from_secs(5),
                until(|| memtable.v8_parallel_async_credit_waiters_len_for_test() == Some(1)),
            )
            .await
            .expect("Cancelled transaction must wait on async credit queue");
            assert!(txn.committed.load(Ordering::SeqCst));
            assert!(txn.read_guard.lock().is_some());

            commit_handle.abort();
            assert!(commit_handle.await.unwrap_err().is_cancelled());

            assert_eq!(
                memtable.v8_parallel_async_credit_waiters_len_for_test(),
                Some(0)
            );
            assert!(!txn.committed.load(Ordering::SeqCst));
            assert!(txn.read_guard.lock().is_some());
            assert_eq!(engine.get(b"cancel-txn-k").unwrap(), None);

            drop(held_credit);
            txn.commit_async().await.unwrap();
            assert!(txn.committed.load(Ordering::SeqCst));
            assert!(txn.read_guard.lock().is_none());
            assert_eq!(
                engine.get(b"cancel-txn-k").unwrap().as_deref(),
                Some(b"cancel-txn-v".as_slice())
            );
            assert_eq!(memtable.v8_parallel_reserved_credit_tickets(), Some(0));

            let second_err = txn.commit_async().await.unwrap_err();
            assert!(
                second_err
                    .to_string()
                    .contains("transaction already committed"),
                "unexpected error: {second_err:#}"
            );
            drop(txn);
            engine.close_async().await.unwrap();
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_native_async_transaction_commit_on_closed_engine_returns_error_without_spinning() {
        use crate::{
            tests::harness::is_io_uring_unavailable_error,
            wal::v8::leader::with_v8_native_async_for_test,
        };

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let database = dir.path().join("db");
            let repository = dir.path().join("repository");
            let engine = with_v8_native_async_for_test(|| {
                let engine = match KvEngine::open_with_wal_io_mode(
                    &database,
                    options(),
                    WalIoMode::Parallel,
                ) {
                    Ok(engine) => engine,
                    Err(error) if is_io_uring_unavailable_error(&error) => return Ok(None),
                    Err(error) => return Err(error),
                };
                engine.enable_pitr(crate::pitr::api::PitrOptions {
                    repository,
                    config: crate::pitr::api::PersistedPitrConfig {
                        archive_interval: Duration::from_secs(60),
                        max_segment_bytes: 16 * 1024 * 1024,
                        max_unarchived_bytes: 64 * 1024 * 1024,
                        max_source_spool_bytes: 128 * 1024 * 1024,
                    },
                    runtime: crate::pitr::api::PitrRuntimeOptions::default(),
                })?;
                Ok(Some(engine))
            })
            .unwrap();
            let Some(engine) = engine else {
                return;
            };

            let txn = engine.new_txn().unwrap();
            txn.put(b"closed-k", b"closed-v").unwrap();
            engine.close_async().await.unwrap();

            let err = tokio::time::timeout(Duration::from_secs(5), txn.commit_async())
                .await
                .expect("commit_async on closed engine must not spin")
                .expect_err("commit_async on closed engine must return Err");
            assert!(
                !txn.committed.load(Ordering::SeqCst),
                "failed closed-engine commit must reset claim, err={err:#}"
            );
            drop(txn);
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_native_async_range_delete_and_point_put_window_1_blocking_1_no_deadlock() {
        use crate::{
            tests::harness::is_io_uring_unavailable_error,
            wal::v8::leader::{
                with_v8_max_inflight_tickets_for_test, with_v8_native_async_for_test,
            },
        };

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let database = dir.path().join("db");
            let repository = dir.path().join("repository");
            let engine = with_v8_native_async_for_test(|| {
                with_v8_max_inflight_tickets_for_test(1, || {
                    let engine = match KvEngine::open_with_wal_io_mode(
                        &database,
                        options(),
                        WalIoMode::Parallel,
                    ) {
                        Ok(engine) => engine,
                        Err(error) if is_io_uring_unavailable_error(&error) => return Ok(None),
                        Err(error) => return Err(error),
                    };
                    engine.enable_pitr(crate::pitr::api::PitrOptions {
                        repository,
                        config: crate::pitr::api::PersistedPitrConfig {
                            archive_interval: Duration::from_secs(60),
                            max_segment_bytes: 16 * 1024 * 1024,
                            max_unarchived_bytes: 64 * 1024 * 1024,
                            max_source_spool_bytes: 128 * 1024 * 1024,
                        },
                        runtime: crate::pitr::api::PitrRuntimeOptions::default(),
                    })?;
                    Ok(Some(engine))
                })
            })
            .unwrap();
            let Some(engine) = engine else {
                return;
            };
            assert_eq!(engine.v8_max_inflight_tickets(), Some(1));
            engine.put(b"rng-b", b"vb").unwrap();

            let memtable = engine.inner.state.load().memtable.clone();
            let pause = NativeWritePause::new(NativeWriteStage::PointCreditAcquired);
            *engine.inner.native_write_pause.lock() = Some(Arc::clone(&pause));

            let point_engine = Arc::clone(&engine);
            let point_handle = tokio::spawn(async move {
                point_engine.put_async(b"point-rng", b"vp").await.unwrap();
            });
            tokio::time::timeout(Duration::from_secs(20), pause.reached.notified())
                .await
                .unwrap();

            let range_engine = Arc::clone(&engine);
            let range_handle = tokio::spawn(async move {
                range_engine
                    .delete_range_async(b"rng-a", b"rng-z")
                    .await
                    .unwrap();
            });

            tokio::time::timeout(
                Duration::from_secs(5),
                until(|| memtable.v8_parallel_async_credit_waiters_len_for_test() == Some(1)),
            )
            .await
            .expect("Range delete must park on async credit queue");

            let pool_probe =
                tokio::time::timeout(Duration::from_secs(5), engine.inner.blocking.run(|| 42_u32))
                    .await
                    .expect(
                        "Sole Blocking Pool slot must remain free while range delete awaits credit",
                    );
            assert_eq!(pool_probe, 42);

            pause.release.notify_one();
            tokio::time::timeout(Duration::from_secs(5), async {
                point_handle.await.unwrap();
                range_handle.await.unwrap();
            })
            .await
            .expect("Point Put and Range Delete must complete without deadlock");

            assert_eq!(
                engine.get(b"point-rng").unwrap().as_deref(),
                Some(b"vp".as_slice())
            );
            assert_eq!(engine.get(b"rng-b").unwrap(), None);
            assert_eq!(memtable.v8_parallel_reserved_credit_tickets(), Some(0));
            engine.close_async().await.unwrap();
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_native_async_range_delete_rejected_when_vlog_enabled() {
        use crate::{
            tests::harness::is_io_uring_unavailable_error,
            wal::v8::leader::with_v8_native_async_for_test,
        };

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let database = dir.path().join("db");
            let repository = dir.path().join("repository");
            let engine = with_v8_native_async_for_test(|| {
                let mut opts = options();
                opts.value_separation = Some(crate::vlog::ValueSeparationOptions {
                    enabled: true,
                    min_value_size: 64,
                    ..Default::default()
                });
                let engine =
                    match KvEngine::open_with_wal_io_mode(&database, opts, WalIoMode::Parallel) {
                        Ok(engine) => engine,
                        Err(error) if is_io_uring_unavailable_error(&error) => return Ok(None),
                        Err(error) => return Err(error),
                    };
                engine.enable_pitr(crate::pitr::api::PitrOptions {
                    repository,
                    config: crate::pitr::api::PersistedPitrConfig {
                        archive_interval: Duration::from_secs(60),
                        max_segment_bytes: 16 * 1024 * 1024,
                        max_unarchived_bytes: 64 * 1024 * 1024,
                        max_source_spool_bytes: 128 * 1024 * 1024,
                    },
                    runtime: crate::pitr::api::PitrRuntimeOptions::default(),
                })?;
                Ok(Some(engine))
            })
            .unwrap();
            let Some(engine) = engine else {
                return;
            };

            let memtable = engine.inner.state.load().memtable.clone();
            let err = engine.delete_range_async(b"a", b"z").await.unwrap_err();
            assert!(
                err.to_string()
                    .contains("delete_range is not supported when value-log (vlog) is enabled"),
                "unexpected error: {err:#}"
            );
            assert_eq!(memtable.v8_parallel_reserved_credit_tickets(), Some(0));
            engine.close_async().await.unwrap();
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_native_async_range_delete_invalid_ranges_match_sync_behavior() {
        use crate::{
            tests::harness::is_io_uring_unavailable_error,
            wal::v8::leader::with_v8_native_async_for_test,
        };

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let database = dir.path().join("db");
            let repository = dir.path().join("repository");
            let engine = with_v8_native_async_for_test(|| {
                let engine = match KvEngine::open_with_wal_io_mode(
                    &database,
                    options(),
                    WalIoMode::Parallel,
                ) {
                    Ok(engine) => engine,
                    Err(error) if is_io_uring_unavailable_error(&error) => return Ok(None),
                    Err(error) => return Err(error),
                };
                engine.enable_pitr(crate::pitr::api::PitrOptions {
                    repository,
                    config: crate::pitr::api::PersistedPitrConfig {
                        archive_interval: Duration::from_secs(60),
                        max_segment_bytes: 16 * 1024 * 1024,
                        max_unarchived_bytes: 64 * 1024 * 1024,
                        max_source_spool_bytes: 128 * 1024 * 1024,
                    },
                    runtime: crate::pitr::api::PitrRuntimeOptions::default(),
                })?;
                Ok(Some(engine))
            })
            .unwrap();
            let Some(engine) = engine else {
                return;
            };

            let memtable = engine.inner.state.load().memtable.clone();
            let oversized = vec![b'k'; 65536];
            let cases: Vec<(&[u8], &[u8], &str)> = vec![
                (b"z", b"a", "invalid range"),
                (b"m", b"m", "invalid range"),
                (oversized.as_slice(), b"z", "key"),
            ];
            for (start, end, expected_substr) in cases {
                let sync_err = engine.delete_range(start, end).unwrap_err();
                let async_err = engine.delete_range_async(start, end).await.unwrap_err();
                assert!(
                    sync_err.to_string().contains(expected_substr),
                    "sync err={sync_err:#}"
                );
                assert!(
                    async_err.to_string().contains(expected_substr),
                    "async err={async_err:#}"
                );
            }
            assert_eq!(memtable.v8_parallel_reserved_credit_tickets(), Some(0));
            engine.close_async().await.unwrap();
        });
    }

    #[test]
    fn v8_native_async_mixed_put_batch_delete_with_prelock_resources_no_leak() {
        use crate::lsm_storage::WriteBatchRecord;
        use crate::wal::v8::leader::{
            with_v8_max_inflight_tickets_for_test, with_v8_native_async_for_test,
        };

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let engine = with_v8_native_async_for_test(|| {
                with_v8_max_inflight_tickets_for_test(2, || open_v8_pitr_engine(dir.path(), true))
            })
            .unwrap();
            let Some(engine) = engine else {
                return;
            };

            let mut tasks = Vec::new();
            for t in 0..4u32 {
                let e = Arc::clone(&engine);
                tasks.push(tokio::spawn(async move {
                    for i in 0..8u32 {
                        let k = format!("m7b2-p-{t}-{i}");
                        e.put_async(k.as_bytes(), b"val-point").await.unwrap();
                        if i % 2 == 0 {
                            e.write_batch_async(&[
                                WriteBatchRecord::Put(
                                    format!("m7b2-b-{t}-{i}").into_bytes(),
                                    b"val-batch".to_vec(),
                                ),
                                WriteBatchRecord::Del(k.into_bytes()),
                            ])
                            .await
                            .unwrap();
                        }
                    }
                }));
            }
            tokio::time::timeout(Duration::from_secs(15), async {
                for task in tasks {
                    task.await.unwrap();
                }
            })
            .await
            .expect("mixed async put/batch/delete with prelock resources must not deadlock");

            let memtable = engine.inner.state.load().memtable.clone();
            assert_eq!(memtable.v8_parallel_reserved_credit_tickets(), Some(0));
            assert_eq!(memtable.v8_parallel_remaining_inflight_tickets(), Some(2));
            engine.close_async().await.unwrap();
        });
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn v8_native_direct_tokio_point_runtime_liveness_with_blocked_pool() {
        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = crate::wal::v8::leader::with_v8_native_async_for_test(|| {
            let _direct = crate::mvcc::V8NativeDirectTokioPointTestGuard::set(true);
            open_v8_pitr_engine(dir.path(), false)
        })
        .unwrap() else {
            return;
        };
        assert!(engine.v8_native_direct_tokio_point());
        // Seed one put so initial WAL extent preparation is complete before
        // saturating all general blocking pool slots.
        engine.put_async(b"seed", b"seed-val").await.unwrap();

        let _held_slots = engine.inner.blocking.hold_all_slots_for_test();
        let timer = tokio::spawn(async {
            tokio::time::sleep(Duration::from_millis(20)).await;
        });

        let mut writers = Vec::new();
        for t in 0..8usize {
            let e = Arc::clone(&engine);
            writers.push(tokio::spawn(async move {
                for i in 0..16usize {
                    let k = format!("m7c-live-{t}-{i}");
                    let v = format!("val-{t}-{i}");
                    put_async_through_transient_pitr_barrier(&e, k.as_bytes(), v.as_bytes())
                        .await
                        .unwrap();
                }
            }));
        }

        tokio::time::timeout(Duration::from_secs(5), async {
            timer.await.unwrap();
            for w in writers {
                w.await.unwrap();
            }
        })
        .await
        .expect("direct Tokio point puts and timer must make progress with general pool held");

        drop(_held_slots);
        for t in 0..8usize {
            for i in 0..16usize {
                let k = format!("m7c-live-{t}-{i}");
                let v = format!("val-{t}-{i}");
                assert_eq!(
                    engine.get(k.as_bytes()).unwrap().as_deref(),
                    Some(v.as_bytes())
                );
            }
        }
        let memtable = engine.inner.state.load().memtable.clone();
        assert_eq!(memtable.v8_parallel_reserved_credit_tickets(), Some(0));
        assert_eq!(
            engine
                .inner
                .mvcc
                .as_ref()
                .unwrap()
                .in_flight_count_for_test(),
            0
        );
        engine.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn v8_native_direct_tokio_point_cancellation_releases_credit_and_recovers() {
        use std::future::Future;

        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = crate::wal::v8::leader::with_v8_native_async_for_test(|| {
            let _direct = crate::mvcc::V8NativeDirectTokioPointTestGuard::set(true);
            open_v8_pitr_engine(dir.path(), false)
        })
        .unwrap() else {
            return;
        };
        assert!(engine.v8_native_direct_tokio_point());
        let mvcc = engine.inner.mvcc.as_ref().unwrap().clone();
        let memtable = engine.inner.state.load().memtable.clone();
        let before = mvcc.latest_commit_ts();
        let permits = mvcc.v8_native_preparation_available_permits();
        let bytes = crate::wal::v8::prepare::PreparedWalV8Batch::<()>::point_put_reserved_bytes(
            b"cancel-k".len(),
            b"cancel-v".len(),
        )
        .unwrap();
        let credit = memtable
            .acquire_v8_async_resource_credit(bytes)
            .unwrap()
            .await
            .unwrap();
        {
            let mut admission = NativeAdmission::new(engine.inner.lifecycle.admit_write().unwrap());
            let fut = mvcc.write_v8_point_direct_tokio(
                &engine.inner,
                &memtable,
                (b"cancel-k", b"\x00cancel-v"),
                credit,
                &mut admission,
                || panic!("unexpected admission while unpolled"),
            );
            drop(fut);
        }
        assert_eq!(memtable.v8_parallel_reserved_credit_tickets(), Some(0));
        let credit = memtable
            .acquire_v8_async_resource_credit(bytes)
            .unwrap()
            .await
            .unwrap();
        {
            let _lease_hold = engine.inner.active_memtable_lock.write();
            let mut admission = NativeAdmission::new(engine.inner.lifecycle.admit_write().unwrap());
            let mut fut = Box::pin(mvcc.write_v8_point_direct_tokio(
                &engine.inner,
                &memtable,
                (b"cancel-k", b"\x00cancel-v"),
                credit,
                &mut admission,
                || panic!("unexpected admission while memtable gate is held"),
            ));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(matches!(
                fut.as_mut().poll(&mut cx),
                std::task::Poll::Ready(Ok(None))
            ));
            assert_eq!(memtable.v8_parallel_reserved_credit_tickets(), Some(0));
            drop(fut);
        }
        assert_eq!(memtable.v8_parallel_reserved_credit_tickets(), Some(0));
        assert_eq!(mvcc.in_flight_count_for_test(), 0);
        assert_eq!(mvcc.v8_native_preparation_available_permits(), permits);
        engine.put_async(b"after-cancel", b"ok").await.unwrap();
        assert_eq!(mvcc.latest_commit_ts(), before + 1);
        assert_eq!(
            engine.get(b"after-cancel").unwrap().as_deref(),
            Some(b"ok".as_slice())
        );
        engine.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn v8_native_direct_tokio_point_rotation_and_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db");
        let Some(engine) = crate::wal::v8::leader::with_v8_native_async_for_test(|| {
            let _direct = crate::mvcc::V8NativeDirectTokioPointTestGuard::set(true);
            open_v8_pitr_engine(dir.path(), false)
        })
        .unwrap() else {
            return;
        };
        assert!(engine.v8_native_direct_tokio_point());
        engine.put_async(b"seed", b"seed-val").await.unwrap();

        let mut writers = Vec::new();
        for t in 0..4usize {
            let e = Arc::clone(&engine);
            writers.push(tokio::spawn(async move {
                for i in 0..25usize {
                    let k = format!("m7c-rot-{t}-{i}");
                    let v = format!("rot-val-{t}-{i}");
                    put_async_through_transient_pitr_barrier(&e, k.as_bytes(), v.as_bytes())
                        .await
                        .unwrap();
                }
            }));
        }

        let rot_engine = Arc::clone(&engine);
        let rotation = tokio::task::spawn_blocking(move || {
            for _ in 0..3 {
                let id = rot_engine
                    .pitr_manifest_state
                    .lock()
                    .active_segment_id
                    .unwrap();
                rot_engine.run_pitr_maintenance(id)?;
            }
            Ok::<(), anyhow::Error>(())
        });

        tokio::time::timeout(Duration::from_secs(10), async {
            rotation.await.unwrap().unwrap();
            for w in writers {
                w.await.unwrap();
            }
        })
        .await
        .expect("concurrent direct Tokio puts and PITR rotations must complete");

        engine.close_async().await.unwrap();
        drop(engine);

        let reopened =
            KvEngine::open_with_wal_io_mode(&db_path, options(), WalIoMode::Parallel).unwrap();
        assert_eq!(
            reopened.get(b"seed").unwrap().as_deref(),
            Some(b"seed-val".as_slice())
        );
        for t in 0..4usize {
            for i in 0..25usize {
                let k = format!("m7c-rot-{t}-{i}");
                let v = format!("rot-val-{t}-{i}");
                assert_eq!(
                    reopened.get(k.as_bytes()).unwrap().as_deref(),
                    Some(v.as_bytes())
                );
            }
        }
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn v8_native_direct_tokio_point_cancel_during_pending_extent_poisons_and_closes_cleanly()
    {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db");
        let Some(engine) = crate::wal::v8::leader::with_v8_native_async_for_test(|| {
            let _direct = crate::mvcc::V8NativeDirectTokioPointTestGuard::set(true);
            open_v8_pitr_engine(dir.path(), false)
        })
        .unwrap() else {
            return;
        };
        assert!(engine.v8_native_direct_tokio_point());
        let mvcc = engine.inner.mvcc.as_ref().unwrap().clone();
        let memtable = engine.inner.state.load().memtable.clone();
        let permits = mvcc.v8_native_preparation_available_permits();
        let bytes = crate::wal::v8::prepare::PreparedWalV8Batch::<()>::point_put_reserved_bytes(
            b"extent-cancel-k".len(),
            b"extent-cancel-v".len(),
        )
        .unwrap();
        let credit = memtable
            .acquire_v8_async_resource_credit(bytes)
            .unwrap()
            .await
            .unwrap();

        // Force `write_v8_point_direct_tokio` to suspend inside `run_wal_io`
        // with `admitted._unwind_guard.extent_pending = true`, then abort it directly.
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        *mvcc.v8_direct_tokio_pending_extent_hook.lock() = Some(Box::new(move || {
            started_tx.send(()).unwrap();
            let _ = release_rx.recv();
            Ok(())
        }));

        let writer_engine = Arc::clone(&engine);
        let writer_mvcc = Arc::clone(&mvcc);
        let writer_memtable = Arc::clone(&memtable);
        let mut admission = NativeAdmission::new(engine.inner.lifecycle.admit_write().unwrap());
        let writer = tokio::spawn(async move {
            writer_mvcc
                .write_v8_point_direct_tokio(
                    &writer_engine.inner,
                    &writer_memtable,
                    (b"extent-cancel-k", b"\x00extent-cancel-v"),
                    credit,
                    &mut admission,
                    || {},
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), started_rx)
            .await
            .expect("pending extent hook was not invoked within timeout")
            .unwrap();
        assert!(mvcc.v8_direct_tokio_pending_extent_hook.lock().is_none());
        assert_eq!(mvcc.in_flight_count_for_test(), 1);

        // Cancel the admitted future while `extent_pending = true`.
        writer.abort();
        assert!(matches!(writer.await, Err(e) if e.is_cancelled()));

        // Release the slow WAL I/O worker so close/shutdown can proceed.
        release_tx.send(()).unwrap();

        // MVCC/WAL must be poisoned, no prep permit leaked, and close_async
        // must complete without hanging.
        assert!(engine.put_async(b"after-poison", b"v").await.is_err());
        assert_eq!(mvcc.v8_native_preparation_available_permits(), permits);
        let _ = tokio::time::timeout(Duration::from_secs(5), engine.close_async())
            .await
            .expect("close_async must not hang after post-admission extent cancellation");
        drop(engine);

        let reopened =
            KvEngine::open_with_wal_io_mode(&db_path, options(), WalIoMode::Parallel).unwrap();
        assert_eq!(reopened.get(b"extent-cancel-k").unwrap(), None);
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn v8_native_direct_tokio_point_extent_io_error_poisons_and_closes_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db");
        let Some(engine) = crate::wal::v8::leader::with_v8_native_async_for_test(|| {
            let _direct = crate::mvcc::V8NativeDirectTokioPointTestGuard::set(true);
            open_v8_pitr_engine(dir.path(), false)
        })
        .unwrap() else {
            return;
        };
        assert!(engine.v8_native_direct_tokio_point());
        let mvcc = engine.inner.mvcc.as_ref().unwrap().clone();
        let permits = mvcc.v8_native_preparation_available_permits();

        *mvcc.v8_direct_tokio_pending_extent_hook.lock() = Some(Box::new(|| {
            Err(anyhow::anyhow!("injected extent fallocate failure"))
        }));

        assert!(
            engine
                .put_async(b"extent-err-k", b"extent-err-v")
                .await
                .is_err()
        );
        assert!(mvcc.v8_direct_tokio_pending_extent_hook.lock().is_none());
        assert!(engine.put_async(b"after-err", b"v").await.is_err());
        assert_eq!(mvcc.v8_native_preparation_available_permits(), permits);
        let _ = tokio::time::timeout(Duration::from_secs(5), engine.close_async())
            .await
            .expect("close_async must not hang after extent I/O error");
        drop(engine);

        let reopened =
            KvEngine::open_with_wal_io_mode(&db_path, options(), WalIoMode::Parallel).unwrap();
        assert_eq!(reopened.get(b"extent-err-k").unwrap(), None);
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn v8_native_direct_tokio_point_drop_during_active_io_and_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db");
        let Some(engine) = crate::wal::v8::leader::with_v8_native_async_for_test(|| {
            let _direct = crate::mvcc::V8NativeDirectTokioPointTestGuard::set(true);
            open_v8_pitr_engine(dir.path(), false)
        })
        .unwrap() else {
            return;
        };
        assert!(engine.v8_native_direct_tokio_point());
        engine
            .put_async(b"active-io-seed-k", b"active-io-seed-v")
            .await
            .unwrap();

        let mvcc = engine.inner.mvcc.as_ref().unwrap().clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        *mvcc.v8_direct_tokio_pending_extent_hook.lock() = Some(Box::new(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
            let _ = finished_tx.send(());
            Ok(())
        }));

        // Drive the public `put_async` API so normal lifecycle `AdmissionGuard` is held.
        let writer_engine = Arc::clone(&engine);
        let writer = tokio::spawn(async move {
            writer_engine
                .put_async(b"active-io-k", b"active-io-v")
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), started_rx)
            .await
            .expect("pending extent hook was not invoked within timeout")
            .unwrap();

        // Abort the caller future while `wal-slow-io` still holds the lifecycle admission
        // and is executing active extent I/O.
        writer.abort();
        assert!(matches!(writer.await, Err(e) if e.is_cancelled()));

        // `close_async` must wait asynchronously for the active WAL I/O job to finish
        // before completing shutdown and releasing `wal_v7_open_lock`.
        let close_engine = Arc::clone(&engine);
        let close_task = tokio::spawn(async move { close_engine.close_async().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !close_task.is_finished(),
            "close_async must wait for active slow WAL I/O before completing"
        );

        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), finished_rx)
            .await
            .expect("active WAL I/O job must finish cleanly after release")
            .unwrap();

        let close_res = tokio::time::timeout(Duration::from_secs(5), close_task)
            .await
            .expect("close_async must complete once active WAL I/O finishes")
            .unwrap();
        close_res.unwrap();
        drop(engine);

        let reopened =
            KvEngine::open_with_wal_io_mode(&db_path, options(), WalIoMode::Parallel).unwrap();
        assert_eq!(
            reopened.get(b"active-io-seed-k").unwrap(),
            Some(Bytes::from_static(b"active-io-seed-v"))
        );
        // `put_async` detaches its owned commit task on caller abort, so `close_async`
        // waits for the active I/O and commit to finish cleanly before shutting down.
        assert_eq!(
            reopened.get(b"active-io-k").unwrap(),
            Some(Bytes::from_static(b"active-io-v"))
        );
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn v8_native_direct_tokio_point_worker_retains_admission_when_inner_task_aborts() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db");
        let Some(engine) = crate::wal::v8::leader::with_v8_native_async_for_test(|| {
            let _direct = crate::mvcc::V8NativeDirectTokioPointTestGuard::set(true);
            open_v8_pitr_engine(dir.path(), false)
        })
        .unwrap() else {
            return;
        };
        assert!(engine.v8_native_direct_tokio_point());
        engine
            .put_async(b"inner-abort-seed-k", b"inner-abort-seed-v")
            .await
            .unwrap();

        let mvcc = engine.inner.mvcc.as_ref().unwrap().clone();
        let memtable = engine.inner.state.load().memtable.clone();
        let bytes = crate::wal::v8::prepare::PreparedWalV8Batch::<()>::point_put_reserved_bytes(
            b"inner-abort-k".len(),
            b"inner-abort-v".len(),
        )
        .unwrap();
        let credit = memtable
            .acquire_v8_async_resource_credit(bytes)
            .unwrap()
            .await
            .unwrap();
        let admission = Arc::new(engine.inner.lifecycle.admit_write().unwrap());

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        *mvcc.v8_direct_tokio_pending_extent_hook.lock() = Some(Box::new(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
            let _ = finished_tx.send(());
            Ok(())
        }));

        // Move the sole `Arc<AdmissionGuard>` into the inner task so aborting it drops
        // the task's copy, leaving only the `wal-slow-io` worker holding `AdmissionGuard`.
        let writer_engine = Arc::clone(&engine);
        let writer_mvcc = Arc::clone(&mvcc);
        let writer_memtable = Arc::clone(&memtable);
        let mut admission = NativeAdmission::Shared(admission);
        let writer = tokio::spawn(async move {
            writer_mvcc
                .write_v8_point_direct_tokio(
                    &writer_engine.inner,
                    &writer_memtable,
                    (b"inner-abort-k", b"\x00inner-abort-v"),
                    credit,
                    &mut admission,
                    || {},
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), started_rx)
            .await
            .expect("pending extent hook was not invoked within timeout")
            .unwrap();

        writer.abort();
        assert!(matches!(writer.await, Err(e) if e.is_cancelled()));

        let close_engine = Arc::clone(&engine);
        let close_task = tokio::spawn(async move { close_engine.close_async().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !close_task.is_finished(),
            "close_async must wait while wal-slow-io worker retains AdmissionGuard"
        );

        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), finished_rx)
            .await
            .expect("active WAL I/O job must finish cleanly after release")
            .unwrap();

        let close_res = tokio::time::timeout(Duration::from_secs(5), close_task)
            .await
            .expect("close_async must complete once wal-slow-io drops AdmissionGuard")
            .unwrap();
        assert!(
            close_res.is_err(),
            "aborting inner task post-admission must poison WAL and surface close error, got {close_res:?}"
        );
        drop(engine);

        let reopened =
            KvEngine::open_with_wal_io_mode(&db_path, options(), WalIoMode::Parallel).unwrap();
        assert_eq!(
            reopened.get(b"inner-abort-seed-k").unwrap(),
            Some(Bytes::from_static(b"inner-abort-seed-v"))
        );
        assert_eq!(reopened.get(b"inner-abort-k").unwrap(), None);
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn v8_native_direct_tokio_point_batch_sequencer_64_tasks_and_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db");
        let Some(engine) = crate::wal::v8::leader::with_v8_native_async_for_test(|| {
            let _direct = crate::mvcc::V8NativeDirectTokioPointTestGuard::set(true);
            let _batch_seq = crate::mvcc::V8NativeBatchSequencerTestGuard::set(true, 16);
            open_v8_pitr_engine(dir.path(), false)
        })
        .unwrap() else {
            return;
        };
        assert!(engine.v8_native_direct_tokio_point());
        assert!(engine.v8_native_batch_sequencer());
        assert_eq!(engine.v8_native_batch_sequencer_max(), 16);

        let mut handles = Vec::with_capacity(64);
        for task_id in 0..64usize {
            let e = Arc::clone(&engine);
            handles.push(tokio::spawn(async move {
                for op in 0..8usize {
                    let key = format!("batch-seq-{task_id:02}-{op:02}");
                    let val = format!("val-{task_id:02}-{op:02}");
                    e.put_async(key.as_bytes(), val.as_bytes()).await.unwrap();
                }
            }));
        }
        for handle in handles {
            handle.await.unwrap();
        }
        let mvcc = engine.inner.mvcc.as_ref().unwrap();
        assert!(
            mvcc.v8_direct_tokio_sequencer_max_batch_size() > 1,
            "multi-thread 64-task run must coalesce > 1 item per sequencer batch, got {}",
            mvcc.v8_direct_tokio_sequencer_max_batch_size()
        );
        tokio::time::timeout(Duration::from_secs(5), engine.close_async())
            .await
            .expect("close_async timed out")
            .unwrap();
        drop(engine);

        let reopened =
            KvEngine::open_with_wal_io_mode(&db_path, options(), WalIoMode::Parallel).unwrap();
        for task_id in 0..64usize {
            for op in 0..8usize {
                let key = format!("batch-seq-{task_id:02}-{op:02}");
                let val = format!("val-{task_id:02}-{op:02}");
                assert_eq!(
                    reopened.get(key.as_bytes()).unwrap(),
                    Some(Bytes::from(val))
                );
            }
        }
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn v8_native_direct_tokio_point_batch_sequencer_pre_drain_cancel_releases_credit() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db");
        let Some(engine) = crate::wal::v8::leader::with_v8_native_async_for_test(|| {
            let _direct = crate::mvcc::V8NativeDirectTokioPointTestGuard::set(true);
            let _batch_seq = crate::mvcc::V8NativeBatchSequencerTestGuard::set(true, 16);
            open_v8_pitr_engine(dir.path(), false)
        })
        .unwrap() else {
            return;
        };
        let mvcc = engine.inner.mvcc.as_ref().unwrap().clone();
        let memtable = engine.inner.state.load().memtable.clone();
        let bytes = crate::wal::v8::prepare::PreparedWalV8Batch::<()>::point_put_reserved_bytes(
            b"pre-drain-k".len(),
            b"pre-drain-v".len(),
        )
        .unwrap();
        let credit = memtable
            .acquire_v8_async_resource_credit(bytes)
            .unwrap()
            .await
            .unwrap();
        let admission = Arc::new(engine.inner.lifecycle.admit_write().unwrap());

        // Hold `write_lock` while a leader task is active, enqueue a follower, then abort
        // the follower before `write_lock` is released so it cancels pre-drain without poison.
        let leader_engine = Arc::clone(&engine);
        let write_guard = mvcc.write_lock.lock();
        let leader =
            tokio::spawn(async move { leader_engine.put_async(b"leader-k", b"leader-v").await });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !mvcc.v8_direct_tokio_sequencer_state().0 {
            assert!(
                std::time::Instant::now() < deadline,
                "leader did not become active in sequencer"
            );
            tokio::task::yield_now().await;
        }

        let follower_engine = Arc::clone(&engine);
        let follower_mvcc = Arc::clone(&mvcc);
        let follower_memtable = Arc::clone(&memtable);
        let mut admission = NativeAdmission::Shared(admission);
        let follower = tokio::spawn(async move {
            follower_mvcc
                .write_v8_point_direct_tokio(
                    &follower_engine.inner,
                    &follower_memtable,
                    (b"pre-drain-k", b"\x00pre-drain-v"),
                    credit,
                    &mut admission,
                    || {},
                )
                .await
        });
        let waiter_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while mvcc.v8_direct_tokio_sequencer_state().1 != 1 {
            assert!(
                std::time::Instant::now() < waiter_deadline,
                "follower did not enqueue in sequencer"
            );
            tokio::task::yield_now().await;
        }
        follower.abort();
        assert!(matches!(follower.await, Err(e) if e.is_cancelled()));
        drop(write_guard);

        leader.await.unwrap().unwrap();

        // Engine must remain unpoisoned and subsequent writes must succeed.
        engine
            .put_async(b"post-cancel-k", b"post-cancel-v")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), engine.close_async())
            .await
            .expect("close_async after pre-drain cancel timed out")
            .unwrap();
        drop(engine);

        let reopened =
            KvEngine::open_with_wal_io_mode(&db_path, options(), WalIoMode::Parallel).unwrap();
        assert_eq!(
            reopened.get(b"leader-k").unwrap(),
            Some(Bytes::from_static(b"leader-v"))
        );
        assert_eq!(reopened.get(b"pre-drain-k").unwrap(), None);
        assert_eq!(
            reopened.get(b"post-cancel-k").unwrap(),
            Some(Bytes::from_static(b"post-cancel-v"))
        );
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn v8_native_direct_tokio_point_batch_sequencer_leader_handoff_cancel_unblocks_next() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db");
        let Some(engine) = crate::wal::v8::leader::with_v8_native_async_for_test(|| {
            let _direct = crate::mvcc::V8NativeDirectTokioPointTestGuard::set(true);
            let _batch_seq = crate::mvcc::V8NativeBatchSequencerTestGuard::set(true, 1);
            open_v8_pitr_engine(dir.path(), false)
        })
        .unwrap() else {
            return;
        };
        let mvcc = engine.inner.mvcc.as_ref().unwrap().clone();
        let memtable = engine.inner.state.load().memtable.clone();
        let bytes = crate::wal::v8::prepare::PreparedWalV8Batch::<()>::point_put_reserved_bytes(
            b"handoff-cancel-k".len(),
            b"handoff-cancel-v".len(),
        )
        .unwrap();
        let credit = memtable
            .acquire_v8_async_resource_credit(bytes)
            .unwrap()
            .await
            .unwrap();
        let admission = Arc::new(engine.inner.lifecycle.admit_write().unwrap());

        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel();
        mvcc.set_v8_direct_tokio_before_follower_await(gate_rx);

        // Hold `write_lock` while Leader A is active, enqueue Follower B (paused before
        // `reply_rx.await`) and Follower C. With `max_batch == 1`, A hands `BecomeLeader`
        // to B upon finishing; aborting B drops `BecomeLeader { leader_guard }` unconsumed,
        // which must automatically hand off leadership to C without leaving `active = true`.
        let leader_engine = Arc::clone(&engine);
        let write_guard = mvcc.write_lock.lock();
        let leader_a = tokio::spawn(async move {
            leader_engine
                .put_async(b"handoff-a-k", b"handoff-a-v")
                .await
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !(mvcc.v8_direct_tokio_sequencer_state().0
            && mvcc.v8_direct_tokio_sequencer_max_batch_size() >= 1)
        {
            assert!(
                std::time::Instant::now() < deadline,
                "leader A did not complete initial drain"
            );
            tokio::task::yield_now().await;
        }

        let b_engine = Arc::clone(&engine);
        let b_mvcc = Arc::clone(&mvcc);
        let b_memtable = Arc::clone(&memtable);
        let mut admission = NativeAdmission::Shared(admission);
        let follower_b = tokio::spawn(async move {
            b_mvcc
                .write_v8_point_direct_tokio(
                    &b_engine.inner,
                    &b_memtable,
                    (b"handoff-cancel-k", b"\x00handoff-cancel-v"),
                    credit,
                    &mut admission,
                    || {},
                )
                .await
        });
        let b_deadline = std::time::Instant::now() + Duration::from_secs(5);
        while mvcc.v8_direct_tokio_sequencer_state().1 != 1 {
            assert!(
                std::time::Instant::now() < b_deadline,
                "follower B did not enqueue"
            );
            tokio::task::yield_now().await;
        }

        let c_engine = Arc::clone(&engine);
        let follower_c =
            tokio::spawn(async move { c_engine.put_async(b"handoff-c-k", b"handoff-c-v").await });
        let c_deadline = std::time::Instant::now() + Duration::from_secs(5);
        while mvcc.v8_direct_tokio_sequencer_state().1 != 2 {
            assert!(
                std::time::Instant::now() < c_deadline,
                "follower C did not enqueue"
            );
            tokio::task::yield_now().await;
        }

        // Release `write_lock`: A finishes and sends `BecomeLeader` to B (which is paused
        // on `gate_rx`), then A's drop returns. Abort B before releasing `gate_rx` so
        // `BecomeLeader { leader_guard }` drops unconsumed inside B's `reply_rx`.
        drop(write_guard);
        leader_a.await.unwrap().unwrap();
        follower_b.abort();
        assert!(matches!(follower_b.await, Err(e) if e.is_cancelled()));
        drop(gate_tx);

        tokio::time::timeout(Duration::from_secs(5), follower_c)
            .await
            .expect("follower C hung after leader handoff cancellation")
            .unwrap()
            .unwrap();

        tokio::time::timeout(
            Duration::from_secs(5),
            engine.put_async(b"handoff-after-k", b"handoff-after-v"),
        )
        .await
        .expect("subsequent write hung after leader handoff cancellation")
        .unwrap();

        tokio::time::timeout(Duration::from_secs(5), engine.close_async())
            .await
            .expect("close_async timed out after leader handoff cancellation")
            .unwrap();
        drop(engine);

        let reopened =
            KvEngine::open_with_wal_io_mode(&db_path, options(), WalIoMode::Parallel).unwrap();
        assert_eq!(
            reopened.get(b"handoff-a-k").unwrap(),
            Some(Bytes::from_static(b"handoff-a-v"))
        );
        assert_eq!(reopened.get(b"handoff-cancel-k").unwrap(), None);
        assert_eq!(
            reopened.get(b"handoff-c-k").unwrap(),
            Some(Bytes::from_static(b"handoff-c-v"))
        );
        assert_eq!(
            reopened.get(b"handoff-after-k").unwrap(),
            Some(Bytes::from_static(b"handoff-after-v"))
        );
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn v8_native_direct_tokio_point_batch_sequencer_assigned_follower_cancel_poisons_and_closes()
     {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db");
        let Some(engine) = crate::wal::v8::leader::with_v8_native_async_for_test(|| {
            let _direct = crate::mvcc::V8NativeDirectTokioPointTestGuard::set(true);
            let _batch_seq = crate::mvcc::V8NativeBatchSequencerTestGuard::set(true, 16);
            open_v8_pitr_engine(dir.path(), false)
        })
        .unwrap() else {
            return;
        };
        let mvcc = engine.inner.mvcc.as_ref().unwrap().clone();
        let memtable = engine.inner.state.load().memtable.clone();
        let bytes = crate::wal::v8::prepare::PreparedWalV8Batch::<()>::point_put_reserved_bytes(
            b"assigned-cancel-k".len(),
            b"assigned-cancel-v".len(),
        )
        .unwrap();
        let credit = memtable
            .acquire_v8_async_resource_credit(bytes)
            .unwrap()
            .await
            .unwrap();
        let admission = Arc::new(engine.inner.lifecycle.admit_write().unwrap());

        let leader_engine = Arc::clone(&engine);
        let write_guard = mvcc.write_lock.lock();
        let leader_a = tokio::spawn(async move {
            leader_engine
                .put_async(b"assigned-leader-a-k", b"assigned-leader-a-v")
                .await
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !(mvcc.v8_direct_tokio_sequencer_state().0
            && mvcc.v8_direct_tokio_sequencer_max_batch_size() >= 1)
        {
            assert!(
                std::time::Instant::now() < deadline,
                "leader A did not complete initial drain"
            );
            tokio::task::yield_now().await;
        }

        let b_engine = Arc::clone(&engine);
        let leader_b = tokio::spawn(async move {
            b_engine
                .put_async(b"assigned-leader-b-k", b"assigned-leader-b-v")
                .await
        });
        let b_deadline = std::time::Instant::now() + Duration::from_secs(5);
        while mvcc.v8_direct_tokio_sequencer_state().1 != 1 {
            assert!(
                std::time::Instant::now() < b_deadline,
                "leader B did not enqueue"
            );
            tokio::task::yield_now().await;
        }

        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel();
        mvcc.set_v8_direct_tokio_before_follower_await(gate_rx);

        let c_engine = Arc::clone(&engine);
        let c_mvcc = Arc::clone(&mvcc);
        let c_memtable = Arc::clone(&memtable);
        let mut admission = NativeAdmission::Shared(admission);
        let follower = tokio::spawn(async move {
            c_mvcc
                .write_v8_point_direct_tokio(
                    &c_engine.inner,
                    &c_memtable,
                    (b"assigned-cancel-k", b"\x00assigned-cancel-v"),
                    credit,
                    &mut admission,
                    || {},
                )
                .await
        });
        let wait_deadline = std::time::Instant::now() + Duration::from_secs(5);
        while mvcc.v8_direct_tokio_sequencer_state().1 != 2 {
            assert!(
                std::time::Instant::now() < wait_deadline,
                "follower C did not enqueue"
            );
            tokio::task::yield_now().await;
        }

        // Release `write_lock`: Leader A finishes (`batch_len = 1`) and hands leadership
        // to B; B drains Follower C, assigns `commit_ts` + WAL ticket, and sends
        // `Admitted(Ok(pre))` while C is paused before `reply_rx.await`.
        drop(write_guard);
        tokio::time::timeout(Duration::from_secs(5), leader_a)
            .await
            .expect("leader_a timed out")
            .unwrap()
            .unwrap();
        let assign_deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !(mvcc.v8_direct_tokio_sequencer_state() == (false, 0)
            && mvcc.v8_direct_tokio_sequencer_max_batch_size() >= 2)
        {
            assert!(
                std::time::Instant::now() < assign_deadline,
                "leader B did not finish draining follower C: seq={:?}, max_batch={}",
                mvcc.v8_direct_tokio_sequencer_state(),
                mvcc.v8_direct_tokio_sequencer_max_batch_size(),
            );
            tokio::task::yield_now().await;
        }

        // Abort Follower C before it consumes `PreassignedV8PointAdmission`.
        // Both WAL and MVCC RAII guards must drop cleanly so `leader_b` and `close_async` finish.
        follower.abort();
        assert!(matches!(follower.await, Err(e) if e.is_cancelled()));
        drop(gate_tx);

        let _ = tokio::time::timeout(Duration::from_secs(5), leader_b)
            .await
            .expect("leader_b hung after follower cancel")
            .unwrap();

        let close_res = tokio::time::timeout(Duration::from_secs(5), engine.close_async())
            .await
            .expect("close_async hung in stop_commit_admission after assigned follower cancel");
        assert!(
            close_res.is_err(),
            "post-assignment follower cancellation must poison WAL and surface close error, got {close_res:?}"
        );
        drop(engine);

        let reopened =
            KvEngine::open_with_wal_io_mode(&db_path, options(), WalIoMode::Parallel).unwrap();
        assert_eq!(
            reopened.get(b"assigned-leader-a-k").unwrap(),
            Some(Bytes::from_static(b"assigned-leader-a-v"))
        );
        assert_eq!(reopened.get(b"assigned-cancel-k").unwrap(), None);
        tokio::time::timeout(Duration::from_secs(5), reopened.close_async())
            .await
            .expect("reopened.close_async timed out")
            .unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn v8_native_direct_tokio_point_batch_sequencer_recorded_at_failure_retires_once() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db");
        let Some(engine) = crate::wal::v8::leader::with_v8_native_async_for_test(|| {
            let _direct = crate::mvcc::V8NativeDirectTokioPointTestGuard::set(true);
            let _batch_seq = crate::mvcc::V8NativeBatchSequencerTestGuard::set(true, 16);
            open_v8_pitr_engine(dir.path(), false)
        })
        .unwrap() else {
            return;
        };
        let mvcc = engine.inner.mvcc.as_ref().unwrap().clone();

        let write_guard = mvcc.write_lock.lock();
        let mut handles = Vec::with_capacity(4);
        let leader_engine = Arc::clone(&engine);
        handles.push(tokio::spawn(async move {
            leader_engine.put_async(b"rec-fail-0", b"val").await
        }));
        let active_deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !(mvcc.v8_direct_tokio_sequencer_state().0
            && mvcc.v8_direct_tokio_sequencer_max_batch_size() >= 1)
        {
            assert!(
                std::time::Instant::now() < active_deadline,
                "leader did not complete initial drain"
            );
            tokio::task::yield_now().await;
        }
        // Leader has completed its initial drain (0 waiters) and is parked on `write_lock`.
        for idx in 1..4usize {
            let e = Arc::clone(&engine);
            handles.push(tokio::spawn(async move {
                let k = format!("rec-fail-{idx}");
                e.put_async(k.as_bytes(), b"val").await
            }));
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while mvcc.v8_direct_tokio_sequencer_state().1 != 3 {
            assert!(
                std::time::Instant::now() < deadline,
                "3 waiters did not queue"
            );
            tokio::task::yield_now().await;
        }

        // Fail both the initial single-item leader and the next drained batch of 3.
        mvcc.set_fail_next_pitr_recorded_at(2);
        drop(write_guard);

        for handle in handles {
            assert!(handle.await.unwrap().is_err());
        }
        assert_eq!(mvcc.v8_direct_tokio_sequencer_max_batch_size(), 3);
        assert_eq!(
            mvcc.in_flight_count_for_test(),
            0,
            "recorded_at failure in batch sequencer must retire each commit_ts exactly once"
        );

        engine.put_async(b"rec-ok-k", b"rec-ok-v").await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), engine.close_async())
            .await
            .expect("close_async timed out")
            .unwrap();
        drop(engine);

        let reopened =
            KvEngine::open_with_wal_io_mode(&db_path, options(), WalIoMode::Parallel).unwrap();
        assert_eq!(
            reopened.get(b"rec-ok-k").unwrap(),
            Some(Bytes::from_static(b"rec-ok-v"))
        );
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn v8_native_direct_tokio_point_batch_sequencer_partial_rotation_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db");
        let Some(engine) = crate::wal::v8::leader::with_v8_native_async_for_test(|| {
            let _direct = crate::mvcc::V8NativeDirectTokioPointTestGuard::set(true);
            let _batch_seq = crate::mvcc::V8NativeBatchSequencerTestGuard::set(true, 16);
            open_v8_pitr_engine(dir.path(), false)
        })
        .unwrap() else {
            return;
        };
        engine.put_async(b"seed", b"seed-val").await.unwrap();
        let initial_memtable = engine.inner.state.load().memtable.id();

        let mut writers = Vec::new();
        for t in 0..8usize {
            let e = Arc::clone(&engine);
            writers.push(tokio::spawn(async move {
                for i in 0..25usize {
                    let k = format!("m7b6-rot-{t}-{i}");
                    let v = format!("rot-val-{t}-{i}");
                    put_async_through_transient_pitr_barrier(&e, k.as_bytes(), v.as_bytes())
                        .await
                        .unwrap();
                }
            }));
        }

        let rot_engine = Arc::clone(&engine);
        let rotation = tokio::task::spawn_blocking(move || {
            for _ in 0..3 {
                let id = rot_engine
                    .pitr_manifest_state
                    .lock()
                    .active_segment_id
                    .unwrap();
                rot_engine.run_pitr_maintenance(id)?;
            }
            Ok::<(), anyhow::Error>(())
        });

        tokio::time::timeout(Duration::from_secs(10), async {
            rotation.await.unwrap().unwrap();
            for w in writers {
                w.await.unwrap();
            }
        })
        .await
        .expect("batched rotation test timed out");

        assert_ne!(
            engine.inner.state.load().memtable.id(),
            initial_memtable,
            "rotation must advance active memtable"
        );
        let mvcc = engine.inner.mvcc.as_ref().unwrap();
        assert!(
            mvcc.v8_direct_tokio_sequencer_max_batch_size() > 1,
            "expected batched sequencing during concurrent rotation"
        );

        tokio::time::timeout(Duration::from_secs(5), engine.close_async())
            .await
            .expect("close_async timed out")
            .unwrap();
        drop(engine);

        let reopened =
            KvEngine::open_with_wal_io_mode(&db_path, options(), WalIoMode::Parallel).unwrap();
        assert_eq!(
            reopened.get(b"seed").unwrap(),
            Some(Bytes::from_static(b"seed-val"))
        );
        for t in 0..8usize {
            for i in 0..25usize {
                let k = format!("m7b6-rot-{t}-{i}");
                let v = format!("rot-val-{t}-{i}");
                assert_eq!(reopened.get(k.as_bytes()).unwrap(), Some(Bytes::from(v)));
            }
        }
        reopened.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn v8_native_async_point_put_does_not_hold_prep_permit_while_waiting_for_credit() {
        use crate::wal::v8::leader::{
            with_v8_max_inflight_tickets_for_test, with_v8_native_async_for_test,
        };

        let dir = tempfile::tempdir().unwrap();
        let _prep_guard = crate::mvcc::V8NativePrepPermitsTestGuard::set(1);
        let Some(engine) = with_v8_native_async_for_test(|| {
            with_v8_max_inflight_tickets_for_test(1, || open_v8_pitr_engine(dir.path(), true))
        })
        .unwrap() else {
            return;
        };
        let mvcc = Arc::clone(engine.inner.mvcc.as_ref().unwrap());
        let memtable = engine.inner.state.load().memtable.clone();
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 1);

        let reserved_bytes =
            crate::wal::v8::prepare::PreparedWalV8Batch::<()>::point_put_reserved_bytes(
                b"k-wait".len(),
                b"v-wait".len(),
            )
            .unwrap();
        let held_credit = memtable
            .acquire_v8_async_resource_credit(reserved_bytes)
            .unwrap()
            .await
            .unwrap();

        let put_engine = Arc::clone(&engine);
        let put_task =
            tokio::spawn(async move { put_engine.put_async(b"k-wait", b"v-wait").await });

        tokio::time::timeout(
            Duration::from_secs(5),
            until(|| memtable.v8_parallel_async_credit_waiters_len_for_test() == Some(1)),
        )
        .await
        .expect("put_async must park on async credit queue");

        assert_eq!(
            mvcc.v8_native_preparation_available_permits(),
            1,
            "credit-waiting task must not hold v8_native_preparation_permit"
        );

        drop(held_credit);
        tokio::time::timeout(Duration::from_secs(5), put_task)
            .await
            .expect("put_async must complete after credit release")
            .unwrap()
            .unwrap();

        assert_eq!(
            engine.get(b"k-wait").unwrap().as_deref(),
            Some(b"v-wait".as_slice())
        );
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 1);
        engine.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn v8_native_async_point_put_cancelled_while_waiting_for_prep_permit_releases_credit() {
        use crate::wal::v8::leader::{
            with_v8_max_inflight_tickets_for_test, with_v8_native_async_for_test,
        };

        let dir = tempfile::tempdir().unwrap();
        let _prep_guard = crate::mvcc::V8NativePrepPermitsTestGuard::set(1);
        let Some(engine) = with_v8_native_async_for_test(|| {
            with_v8_max_inflight_tickets_for_test(1, || open_v8_pitr_engine(dir.path(), true))
        })
        .unwrap() else {
            return;
        };
        let mvcc = Arc::clone(engine.inner.mvcc.as_ref().unwrap());
        let memtable = engine.inner.state.load().memtable.clone();

        let held_prep = mvcc.v8_native_preparation_permit().await.unwrap();
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 0);

        let admission = engine.inner.lifecycle.admit_write().unwrap();
        let inner = Arc::clone(&engine.inner);
        let put_task = tokio::spawn(async move {
            inner
                .write_entries_native_with_origin(
                    vec![(
                        Bytes::from_static(b"k-cancel"),
                        Bytes::from_static(b"v-cancel"),
                        BatchEntryKind::PutRaw,
                    )],
                    false,
                    admission,
                    NativeWriteOrigin::PointPut,
                )
                .await
        });

        tokio::time::timeout(
            Duration::from_secs(5),
            until(|| memtable.v8_parallel_reserved_credit_tickets() == Some(1)),
        )
        .await
        .expect("put_async must acquire V8 credit before parking on preparation permit");

        put_task.abort();
        let _ = put_task.await;

        tokio::time::timeout(
            Duration::from_secs(5),
            until(|| memtable.v8_parallel_reserved_credit_tickets() == Some(0)),
        )
        .await
        .expect("aborting task parked on preparation permit must release acquired V8 credit");

        drop(held_prep);
        assert_eq!(mvcc.v8_native_preparation_available_permits(), 1);

        engine.put_async(b"k-after", b"v-after").await.unwrap();
        assert_eq!(
            engine.get(b"k-after").unwrap().as_deref(),
            Some(b"v-after".as_slice())
        );
        engine.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn v8_native_async_default_source_spool_quota_pressure_and_recovery() {
        use crate::{
            pitr::api::{PersistedPitrConfig, PitrOptions, PitrRuntimeOptions},
            tests::harness::is_io_uring_unavailable_error,
        };

        let directory = tempfile::tempdir().unwrap();
        let db = directory.path().join("db");
        let repo = directory.path().join("repo");
        let mut opts = options();
        opts.target_sst_size = 256 * 1024;
        opts.num_memtable_limit = 2;

        let engine = match KvEngine::open_with_wal_io_mode(&db, opts.clone(), WalIoMode::Parallel) {
            Ok(engine) => Arc::new(engine),
            Err(error) if is_io_uring_unavailable_error(&error) => {
                eprintln!("skipping spool quota pressure test (io_uring unavailable): {error:#}");
                return;
            }
            Err(error) => panic!("failed to open engine: {error:#}"),
        };
        engine
            .enable_pitr(PitrOptions {
                repository: repo.clone(),
                config: PersistedPitrConfig {
                    archive_interval: Duration::from_millis(50),
                    max_segment_bytes: 512 * 1024,
                    max_unarchived_bytes: 1024 * 1024,
                    max_source_spool_bytes: 3 * 1024 * 1024,
                },
                runtime: PitrRuntimeOptions::default(),
            })
            .unwrap();

        let initial_memtable = Arc::clone(&engine.inner.state.load().memtable);
        assert!(initial_memtable.v8_worker_durability_enabled());
        assert_eq!(
            initial_memtable.v8_worker_writev_and_drain_cap_for_test(),
            Some((16, Some(0)))
        );
        drop(initial_memtable);

        // `enable_pitr` leaves migration/archive maintenance in flight. With
        // async source-spool waiting, a writer correctly waits for such a
        // releaser instead of failing, so settle maintenance first to test the
        // no-releaser exhaustion path deterministically.
        engine.wait_for_pitr_benchmark_maintenance().unwrap();
        // Migration leaves a frozen immutable memtable. The periodic flush only
        // runs above `num_memtable_limit`, but source-spool pressure flushes it,
        // so it is a genuine releaser. Drain it explicitly to test exhaustion
        // without any releaser.
        while !engine.inner.state.load().imm_memtables.is_empty() {
            engine.inner.force_flush_next_imm_memtable().unwrap();
        }
        engine.wait_for_pitr_benchmark_maintenance().unwrap();
        assert!(
            engine.inner.state.load().imm_memtables.is_empty(),
            "no immutable memtable may remain as a source-spool releaser"
        );

        // Deterministically exhaust the source spool quota and confirm that a
        // NativeAsync put_async fails with SourceSpoolLimit, then succeeds once
        // the spool reservations are released.
        let payload = vec![0x5a_u8; 4096];
        {
            let active_memtable = engine.inner.state.load().memtable.clone();
            // Flush any speculative O_DIRECT extent tail slack on the rotated
            // segment before filling the source spool so the transaction's first
            // attempt hits `SourceSpoolLimit` cleanly instead of reclaiming tail
            // slack inline inside `reserve_batch_resources`.
            active_memtable
                .reclaim_v8_extent_preallocator_tail_for_test()
                .unwrap();
            let active_owner = active_memtable
                .wal_v8_reservation_owner()
                .expect("active V8 PITR memtable has reservation owner");
            let chunk_bytes = 32 * 1024_u64;
            let unit_bytes = active_owner.source_allocation_unit();
            let mut spool_holds = Vec::new();
            for step in [chunk_bytes, unit_bytes] {
                loop {
                    match active_owner.reserve_extent_slack(step) {
                        Ok(id) => spool_holds.push((id, step)),
                        Err(error) => {
                            assert!(
                                matches!(
                                    error,
                                    crate::wal::v7::admission::WalV7ReservationError::SourceSpoolLimit { .. }
                                ),
                                "expected SourceSpoolLimit while filling spool (step={step}), got {error:?}"
                            );
                            break;
                        }
                    }
                }
            }
            assert!(
                !spool_holds.is_empty(),
                "expected at least one source-spool reservation before hitting limit"
            );

            let err = tokio::time::timeout(
                Duration::from_secs(20),
                engine.put_async(b"spool-limit-trigger", &payload),
            )
            .await
            .expect("put_async must fail with SourceSpoolLimit without timing out")
            .expect_err("put_async must fail with SourceSpoolLimit when spool is exhausted");
            assert!(
                err.chain().any(|cause| {
                    matches!(
                        cause.downcast_ref::<crate::wal::v7::admission::WalV7ReservationError>(),
                        Some(crate::wal::v7::admission::WalV7ReservationError::SourceSpoolLimit { .. })
                    )
                }),
                "expected SourceSpoolLimit error chain, got {err:#}"
            );

            for (id, bytes) in spool_holds {
                active_owner.release_extent_slack(id, bytes).unwrap();
            }

            engine
                .put_async(b"spool-limit-trigger", &payload)
                .await
                .expect("spool-limit-trigger put_async must succeed after holds release");
            assert_eq!(
                engine.get(b"spool-limit-trigger").unwrap().as_deref(),
                Some(payload.as_slice()),
                "spool-limit-trigger value mismatch"
            );
        }

        // Write ~4 MiB of payload across 8 concurrent tasks against a 3 MiB
        // source spool limit and 512 KiB segment limit to exercise rotations,
        // flush/archive reclamation, and spool quota backpressure.
        const TASKS: usize = 8;
        const PUTS_PER_TASK: usize = 128;
        let mut handles = Vec::with_capacity(TASKS);
        for tid in 0..TASKS {
            let engine = Arc::clone(&engine);
            let value = payload.clone();
            handles.push(tokio::spawn(async move {
                let mut written = Vec::with_capacity(PUTS_PER_TASK);
                for idx in 0..PUTS_PER_TASK {
                    let key = format!("spool-{tid:02}-{idx:03}");
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
                    loop {
                        match engine.put_async(key.as_bytes(), &value).await {
                            Ok(()) => {
                                written.push(key);
                                break;
                            }
                            Err(err) => {
                                let msg = format!("{err:#}");
                                if (msg.contains("segment rotation required")
                                    || msg.contains("PITR barrier")
                                    || msg.contains("logical WAL limit exceeded")
                                    || msg.contains("seal index limit exceeded")
                                    || msg.contains("InsufficientSourceSpool")
                                    || msg.contains("source-spool"))
                                    && tokio::time::Instant::now() < deadline
                                {
                                    tokio::time::sleep(Duration::from_millis(5)).await;
                                    continue;
                                }
                                panic!("unexpected put_async failure on {key}: {msg}");
                            }
                        }
                    }
                }
                written
            }));
        }

        let mut all_keys = Vec::with_capacity(TASKS * PUTS_PER_TASK);
        for handle in handles {
            all_keys.extend(
                tokio::time::timeout(Duration::from_secs(60), handle)
                    .await
                    .expect("spool quota pressure workload must not deadlock")
                    .unwrap(),
            );
        }

        for key in &all_keys {
            assert_eq!(
                engine.get(key.as_bytes()).unwrap().as_deref(),
                Some(payload.as_slice()),
                "missing or mismatched key {key} before close"
            );
        }
        engine.close_async().await.unwrap();
        drop(engine);

        let mut reopen_opts = opts;
        reopen_opts.pitr_repository = Some(repo);
        let reopened = KvEngine::open_with_wal_io_mode(&db, reopen_opts, WalIoMode::Parallel)
            .expect("reopen after spool quota pressure");
        assert_eq!(
            reopened.get(b"spool-limit-trigger").unwrap().as_deref(),
            Some(payload.as_slice()),
            "missing or mismatched spool-limit-trigger after reopen"
        );
        for key in &all_keys {
            assert_eq!(
                reopened.get(key.as_bytes()).unwrap().as_deref(),
                Some(payload.as_slice()),
                "missing or mismatched key {key} after reopen"
            );
        }
        reopened.close().unwrap();
    }

    #[cfg(target_os = "linux")]
    fn fill_v8_source_spool_for_test(
        owner: &crate::wal::v8::resource::WalV8ReservationOwner,
    ) -> Vec<(u64, u64)> {
        let chunk_bytes = 32 * 1024_u64;
        let unit_bytes = owner.source_allocation_unit();
        let mut holds = Vec::new();
        for step in [chunk_bytes, unit_bytes] {
            loop {
                match owner.reserve_extent_slack(step) {
                    Ok(id) => holds.push((id, step)),
                    Err(crate::wal::v7::admission::WalV7ReservationError::SourceSpoolLimit {
                        ..
                    }) => break,
                    Err(error) => {
                        panic!(
                            "expected SourceSpoolLimit while filling spool (step={step}), got {error:?}"
                        );
                    }
                }
            }
        }
        assert!(
            !holds.is_empty(),
            "expected at least one source-spool reservation before hitting limit"
        );
        holds
    }

    #[cfg(target_os = "linux")]
    fn open_v8_pitr_spool_engine_for_rfs5(
        dir: &std::path::Path,
        num_memtable_limit: usize,
    ) -> Option<Arc<KvEngine>> {
        use crate::{
            pitr::api::{PersistedPitrConfig, PitrOptions, PitrRuntimeOptions},
            tests::harness::is_io_uring_unavailable_error,
        };

        let db = dir.join("db");
        let repo = dir.join("repo");
        let mut opts = options();
        opts.target_sst_size = 256 * 1024;
        opts.num_memtable_limit = num_memtable_limit;

        let engine = match KvEngine::open_with_wal_io_mode(&db, opts, WalIoMode::Parallel) {
            Ok(engine) => engine,
            Err(error) if is_io_uring_unavailable_error(&error) => {
                eprintln!("skipping RFS5 test (io_uring unavailable): {error:#}");
                return None;
            }
            Err(error) => panic!("failed to open engine: {error:#}"),
        };
        engine
            .enable_pitr(PitrOptions {
                repository: repo,
                config: PersistedPitrConfig {
                    archive_interval: Duration::from_secs(60),
                    max_segment_bytes: 512 * 1024,
                    max_unarchived_bytes: 1024 * 1024,
                    max_source_spool_bytes: 3 * 1024 * 1024,
                },
                runtime: PitrRuntimeOptions::default(),
            })
            .unwrap();
        engine.wait_for_pitr_benchmark_maintenance().unwrap();
        while !engine.inner.state.load().imm_memtables.is_empty() {
            engine.inner.force_flush_next_imm_memtable().unwrap();
        }
        engine.wait_for_pitr_benchmark_maintenance().unwrap();
        Some(engine)
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn v8_rfs5_single_flight_flush_coalesces_concurrent_source_spool_waiters() {
        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_pitr_spool_engine_for_rfs5(dir.path(), 8) else {
            return;
        };
        let payload = vec![0x42_u8; 4096];
        // Write enough real data into seg0 so flushing imm0 reclaims enough
        // source spool for all 8 concurrent writers WITHOUT manually releasing
        // the artificial holds.
        for i in 0..16usize {
            engine
                .put_async(format!("seed-{i:02}").as_bytes(), &payload)
                .await
                .unwrap();
        }
        let seg0 = engine
            .pitr_manifest_state
            .lock()
            .active_segment_id
            .expect("active seg0");
        engine.run_pitr_maintenance_background(seg0, true).unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            until(|| engine.inner.state.load().imm_memtables.len() == 1),
        )
        .await
        .expect("rotation must leave one immutable memtable");
        engine.wait_for_pitr_benchmark_maintenance().unwrap();

        let imm_id = engine.inner.state.load().imm_memtables[0].id();
        let pause = crate::lsm_storage::FlushPhase2Pause::new(Some(imm_id));
        *engine.inner.flush_phase2_pause.lock() = Some(Arc::clone(&pause));

        let active_owner = engine
            .inner
            .state
            .load()
            .memtable
            .wal_v8_reservation_owner()
            .expect("active V8 owner");
        let holds = fill_v8_source_spool_for_test(&active_owner);
        let entry_before = engine
            .inner
            .flush_entry_count
            .load(std::sync::atomic::Ordering::Acquire);

        let mut handles = Vec::new();
        for i in 0..8usize {
            let engine = Arc::clone(&engine);
            let value = payload.clone();
            handles.push(tokio::spawn(async move {
                engine
                    .put_async(format!("rfs5-{i}").as_bytes(), &value)
                    .await
            }));
        }

        // Background flush worker must pick up the single-flight request and
        // pause in Phase 2 while all 8 concurrent writers wait asynchronously.
        let paused_id = tokio::task::spawn_blocking({
            let pause = Arc::clone(&pause);
            move || pause.wait_until_paused(Duration::from_secs(5))
        })
        .await
        .unwrap();
        assert_eq!(paused_id, Some(imm_id));
        tokio::time::sleep(Duration::from_millis(50)).await;
        let entries_while_paused = engine
            .inner
            .flush_entry_count
            .load(std::sync::atomic::Ordering::Acquire)
            - entry_before;
        assert_eq!(
            entries_while_paused, 1,
            "8 concurrent source-spool waiters must coalesce into one background flush"
        );

        // Release ONLY the Phase 2 pause — keep `holds` held so recovery
        // proves real flush/reclamation freed the source spool.
        pause.release();
        for (i, handle) in handles.into_iter().enumerate() {
            let res = tokio::time::timeout(Duration::from_secs(10), handle)
                .await
                .expect("waiter must finish purely from real flush reclamation")
                .unwrap();
            res.unwrap_or_else(|e| panic!("writer {i} failed: {e:#}"));
            assert_eq!(
                engine
                    .get(format!("rfs5-{i}").as_bytes())
                    .unwrap()
                    .as_deref(),
                Some(payload.as_slice())
            );
        }
        for (id, bytes) in holds {
            active_owner.release_extent_slack(id, bytes).unwrap();
        }
        engine.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn v8_rfs5_async_point_put_waits_for_in_flight_archive_when_imm_empty() {
        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_pitr_spool_engine_for_rfs5(dir.path(), 8) else {
            return;
        };
        engine
            .pitr_archive_worker
            .set_pause_inside_archive_for_test(true);

        let payload = vec![0x33_u8; 4096];
        for i in 0..8usize {
            engine
                .put_async(format!("arch-seed-{i:02}").as_bytes(), &payload)
                .await
                .unwrap();
        }
        let seg0 = engine
            .pitr_manifest_state
            .lock()
            .active_segment_id
            .expect("active seg0");
        engine.run_pitr_maintenance_background(seg0, true).unwrap();
        assert!(
            engine
                .pitr_archive_worker
                .wait_until_paused_inside_archive_for_test(seg0, Duration::from_secs(5)),
            "seg0 must pause inside background archive"
        );
        while !engine.inner.state.load().imm_memtables.is_empty() {
            engine.inner.force_flush_next_imm_memtable().unwrap();
        }
        assert!(engine.inner.state.load().imm_memtables.is_empty());

        let active_owner = engine
            .inner
            .state
            .load()
            .memtable
            .wal_v8_reservation_owner()
            .expect("active V8 owner");
        let holds = fill_v8_source_spool_for_test(&active_owner);

        let put_engine = Arc::clone(&engine);
        let put_payload = payload.clone();
        let mut put_task =
            tokio::spawn(
                async move { put_engine.put_async(b"wait-on-archive", &put_payload).await },
            );

        assert!(
            tokio::time::timeout(Duration::from_millis(120), &mut put_task)
                .await
                .is_err(),
            "put_async must wait instead of failing prematurely while archive is in flight"
        );

        // Unpause archive WITHOUT releasing `holds` so recovery proves real
        // archive reclamation released the source spool.
        engine
            .pitr_archive_worker
            .set_pause_inside_archive_for_test(false);
        tokio::time::timeout(Duration::from_secs(10), put_task)
            .await
            .expect("put_async must complete purely from real archive reclamation")
            .unwrap()
            .unwrap();
        assert_eq!(
            engine.get(b"wait-on-archive").unwrap().as_deref(),
            Some(payload.as_slice())
        );
        for (id, bytes) in holds {
            active_owner.release_extent_slack(id, bytes).unwrap();
        }
        engine.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn v8_rfs5_source_spool_wait_cancellation_close_and_background_error() {
        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_pitr_spool_engine_for_rfs5(dir.path(), 8) else {
            return;
        };
        engine
            .pitr_archive_worker
            .set_pause_inside_archive_for_test(true);

        let payload = vec![0x77_u8; 4096];
        engine.put_async(b"cancel-seed", &payload).await.unwrap();
        let seg0 = engine
            .pitr_manifest_state
            .lock()
            .active_segment_id
            .expect("active seg0");
        engine.run_pitr_maintenance_background(seg0, true).unwrap();
        assert!(
            engine
                .pitr_archive_worker
                .wait_until_paused_inside_archive_for_test(seg0, Duration::from_secs(5))
        );
        while !engine.inner.state.load().imm_memtables.is_empty() {
            engine.inner.force_flush_next_imm_memtable().unwrap();
        }

        let active_memtable = engine.inner.state.load().memtable.clone();
        let active_owner = active_memtable
            .wal_v8_reservation_owner()
            .expect("active V8 owner");
        let _holds = fill_v8_source_spool_for_test(&active_owner);

        // 1. Cancellation releases credits cleanly.
        let cancelled = tokio::spawn({
            let engine = Arc::clone(&engine);
            let value = payload.clone();
            async move { engine.put_async(b"cancelled", &value).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancelled.abort();
        let _ = cancelled.await;
        assert_eq!(
            active_memtable.v8_parallel_reserved_credit_tickets(),
            Some(0)
        );

        // 2. Background flush error wakes parked waiter promptly.
        let err_waiter = tokio::spawn({
            let engine = Arc::clone(&engine);
            let value = payload.clone();
            async move { engine.put_async(b"err-wake", &value).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        *engine.inner.last_background_flush_error.lock() = Some("injected flush failure".into());
        active_owner
            .image_owner()
            .notify_source_spool_work_finished();
        let err = tokio::time::timeout(Duration::from_secs(5), err_waiter)
            .await
            .expect("background flush error must wake parked waiter")
            .unwrap()
            .expect_err("waiter must fail on background flush error");
        assert!(
            format!("{err:#}").contains("background flush failed"),
            "unexpected error: {err:#}"
        );
        *engine.inner.last_background_flush_error.lock() = None;

        // 3. Unrecoverable PITR publication-unknown error wakes parked waiter immediately even
        //    while the archive worker is NOT idle.
        assert!(!engine.pitr_archive_worker.is_idle());
        let unrec_waiter = tokio::spawn({
            let engine = Arc::clone(&engine);
            let value = payload.clone();
            async move { engine.put_async(b"unrec-wake", &value).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        engine
            .pitr_publication_unknown
            .store(true, std::sync::atomic::Ordering::Release);
        active_owner
            .image_owner()
            .notify_source_spool_work_finished();
        let unrec_err = tokio::time::timeout(Duration::from_secs(5), unrec_waiter)
            .await
            .expect("unrecoverable error must wake parked waiter even while archive is busy")
            .unwrap()
            .expect_err("waiter must fail on unrecoverable PITR state");
        assert!(
            format!("{unrec_err:#}").contains("reopen required"),
            "unexpected error: {unrec_err:#}"
        );
        engine
            .pitr_publication_unknown
            .store(false, std::sync::atomic::Ordering::Release);

        // 4. Engine close wakes parked waiter promptly WITHOUT releasing holds.
        let close_waiter = tokio::spawn({
            let engine = Arc::clone(&engine);
            let value = payload.clone();
            async move { engine.put_async(b"close-wake", &value).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        let close_res = tokio::time::timeout(Duration::from_secs(10), engine.close_async())
            .await
            .expect("close_async must not hang while a waiter is parked with holds still active");
        let close_waiter_res = tokio::time::timeout(Duration::from_secs(5), close_waiter)
            .await
            .expect("close_async must wake parked waiter")
            .unwrap();
        assert!(
            close_waiter_res.is_err(),
            "parked waiter must fail promptly on engine close without releasing holds"
        );
        close_res.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn v8_rfs5_rotation_fail_safe_resume_reopens_pre_seal_and_keeps_closed_post_seal() {
        let dir = tempfile::tempdir().unwrap();
        let Some(engine) = open_v8_pitr_spool_engine_for_rfs5(dir.path(), 8) else {
            return;
        };
        let payload = vec![0x66_u8; 4096];
        engine.put_async(b"rot-seed", &payload).await.unwrap();
        let active_memtable = engine.inner.state.load().memtable.clone();
        let active_owner = active_memtable
            .wal_v8_reservation_owner()
            .expect("active V8 owner");
        let seg0 = engine
            .pitr_manifest_state
            .lock()
            .active_segment_id
            .expect("active seg0");
        let sequencer = engine.inner.mvcc.as_ref().expect("mvcc").as_ref();

        // Pre-seal state must allow resuming commit admission.
        assert!(engine.can_resume_v8_commit_admission_after_rotation_error(
            seg0,
            &active_memtable,
            sequencer
        ));

        // Simulated post-`SegmentSealed` state (manifest active_segment_id
        // advanced to successor while installed memtable is still seg0) must
        // keep commit admission CLOSED.
        let saved_active = {
            let mut st = engine.pitr_manifest_state.lock();
            let prev = st.active_segment_id;
            st.active_segment_id = Some(seg0 + 1);
            prev
        };
        assert!(
            !engine.can_resume_v8_commit_admission_after_rotation_error(
                seg0,
                &active_memtable,
                sequencer
            ),
            "must keep commit admission closed once manifest active_segment_id advanced"
        );
        engine.pitr_manifest_state.lock().active_segment_id = saved_active;

        // Real pre-`SealStarted` rotation failure under full source spool must
        // return Err AND leave commit admission open.
        let holds = fill_v8_source_spool_for_test(&active_owner);
        let rot_err = engine
            .rotate_v8_active_segment_async(Some(&active_memtable), None, true)
            .expect_err("rotation must fail under exhausted source spool");
        assert!(
            format!("{rot_err:#}").contains("source spool")
                || format!("{rot_err:#}").contains("SourceSpoolLimit"),
            "unexpected rotation error: {rot_err:#}"
        );
        assert!(
            sequencer.commit_admission_is_open(),
            "pre-seal rotation failure must reopen commit admission"
        );

        for (id, bytes) in holds {
            active_owner.release_extent_slack(id, bytes).unwrap();
        }
        engine.close_async().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_rfs5_max_blocking_one_batch_range_and_txn_do_not_deadlock() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let Some(engine) = open_v8_pitr_spool_engine_for_rfs5(dir.path(), 8) else {
                return;
            };
            let payload = vec![0x55_u8; 4096];
            for i in 0..16usize {
                engine
                    .put_async(format!("mb-seed-{i:02}").as_bytes(), &payload)
                    .await
                    .unwrap();
            }
            let seg0 = engine
                .pitr_manifest_state
                .lock()
                .active_segment_id
                .expect("active seg0");
            engine.run_pitr_maintenance_background(seg0, true).unwrap();
            tokio::time::timeout(
                Duration::from_secs(5),
                until(|| engine.inner.state.load().imm_memtables.len() == 1),
            )
            .await
            .expect("rotation must leave one immutable memtable");
            engine.wait_for_pitr_benchmark_maintenance().unwrap();

            let imm_id = engine.inner.state.load().imm_memtables[0].id();
            let pause = crate::lsm_storage::FlushPhase2Pause::new(Some(imm_id));
            *engine.inner.flush_phase2_pause.lock() = Some(Arc::clone(&pause));

            let active_owner = engine
                .inner
                .state
                .load()
                .memtable
                .wal_v8_reservation_owner()
                .expect("active V8 owner");
            let holds = fill_v8_source_spool_for_test(&active_owner);

            let batch_handle = tokio::spawn({
                let engine = Arc::clone(&engine);
                let value = payload.clone();
                async move {
                    engine
                        .write_batch_async(&[WriteBatchRecord::Put(
                            b"mb-batch".as_slice(),
                            value.as_slice(),
                        )])
                        .await
                }
            });
            let range_handle = tokio::spawn({
                let engine = Arc::clone(&engine);
                async move { engine.delete_range_async(b"mb-del-a", b"mb-del-z").await }
            });
            let txn = engine.new_txn_async().unwrap();
            txn.put(b"mb-txn", &payload).unwrap();
            let txn_commit = txn.commit_async();
            drop(txn);
            let txn_handle = tokio::spawn(txn_commit);

            let paused_id = std::thread::spawn({
                let pause = Arc::clone(&pause);
                move || pause.wait_until_paused(Duration::from_secs(5))
            })
            .join()
            .unwrap();
            assert_eq!(paused_id, Some(imm_id));
            tokio::time::sleep(Duration::from_millis(50)).await;

            // Release only Phase 2; real flush reclamation must unblock all three.
            pause.release();
            tokio::time::timeout(Duration::from_secs(10), batch_handle)
                .await
                .expect("write_batch_async must not deadlock with max_blocking=1")
                .unwrap()
                .unwrap();
            tokio::time::timeout(Duration::from_secs(10), range_handle)
                .await
                .expect("delete_range_async must not deadlock with max_blocking=1")
                .unwrap()
                .unwrap();
            tokio::time::timeout(Duration::from_secs(10), txn_handle)
                .await
                .expect("txn commit_async must not deadlock with max_blocking=1")
                .unwrap()
                .unwrap();

            assert_eq!(
                engine.get(b"mb-batch").unwrap().as_deref(),
                Some(payload.as_slice())
            );
            assert_eq!(
                engine.get(b"mb-txn").unwrap().as_deref(),
                Some(payload.as_slice())
            );
            for (id, bytes) in holds {
                active_owner.release_extent_slack(id, bytes).unwrap();
            }
            engine.close_async().await.unwrap();
        });
    }

    #[cfg(all(target_os = "linux", feature = "chaos-testing"))]
    #[tokio::test(flavor = "current_thread")]
    async fn failpoint_v8_native_async_fsync_cqe_failure_poisons_mvcc() {
        use crate::{
            chaos::failpoint::{self, FailScenario},
            pitr::api::{PersistedPitrConfig, PitrOptions, PitrRuntimeOptions},
            tests::harness::is_io_uring_unavailable_error,
        };

        let _scenario = FailScenario::setup();
        let directory = tempfile::tempdir().unwrap();
        let db = directory.path().join("db");
        let repo = directory.path().join("repo");

        let engine = match KvEngine::open_with_wal_io_mode(&db, options(), WalIoMode::Parallel) {
            Ok(engine) => engine,
            Err(error) if is_io_uring_unavailable_error(&error) => {
                eprintln!("skipping fsync CQE poison test (io_uring unavailable): {error:#}");
                return;
            }
            Err(error) => panic!("failed to open engine: {error:#}"),
        };
        engine
            .enable_pitr(PitrOptions {
                repository: repo.clone(),
                config: PersistedPitrConfig {
                    archive_interval: Duration::from_secs(60),
                    max_segment_bytes: 16 * 1024 * 1024,
                    max_unarchived_bytes: 64 * 1024 * 1024,
                    max_source_spool_bytes: 128 * 1024 * 1024,
                },
                runtime: PitrRuntimeOptions::default(),
            })
            .unwrap();
        assert!(
            engine
                .inner
                .state
                .load()
                .memtable
                .v8_worker_durability_enabled()
        );

        engine.put_async(b"prefix", b"ok").await.unwrap();
        assert_eq!(
            engine.get(b"prefix").unwrap().as_deref(),
            Some(b"ok".as_slice())
        );

        failpoint::cfg("wal.v8.worker.fsync_cqe_eio", "return").unwrap();
        let failed = engine.put_async(b"failed", b"invisible").await;
        failpoint::cfg("wal.v8.worker.fsync_cqe_eio", "off").unwrap();
        assert!(
            failed.is_err(),
            "put_async must fail when worker Fsync CQE returns -EIO"
        );
        assert_eq!(
            engine.get(b"prefix").unwrap().as_deref(),
            Some(b"ok".as_slice())
        );
        assert_eq!(
            engine.get(b"failed").unwrap(),
            None,
            "failed write must not be published to MVCC"
        );
        assert!(
            engine.put_async(b"later-async", b"rejected").await.is_err(),
            "subsequent async write must fail closed after Fsync CQE poison"
        );
        assert!(
            engine.put(b"later-sync", b"rejected").is_err(),
            "subsequent sync write must fail closed after Fsync CQE poison"
        );
        assert!(
            engine.close_async().await.is_err(),
            "close_async must surface poison error after Fsync CQE failure"
        );
        drop(engine);

        let mut reopen_opts = options();
        reopen_opts.pitr_repository = Some(repo);
        let reopened = KvEngine::open_with_wal_io_mode(&db, reopen_opts, WalIoMode::Parallel)
            .expect("reopen after Fsync CQE poison");
        assert_eq!(
            reopened.get(b"prefix").unwrap().as_deref(),
            Some(b"ok".as_slice())
        );
        // Because DATA + FRONTIER frames were already written before the injected
        // Fsync CQE -EIO, recovery after reopen may either omit or replay the
        // CRC-valid frame; in-memory MVCC never published it before poison.
        let recovered_failed = reopened.get(b"failed").unwrap();
        assert!(
            recovered_failed.is_none()
                || recovered_failed.as_deref() == Some(b"invisible".as_slice()),
            "unexpected recovered value for failed key: {recovered_failed:?}"
        );
        reopened.close().unwrap();
    }
}
