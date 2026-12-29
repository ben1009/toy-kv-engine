//! Two-phase canonical batch preparation for the V8 writer.
//!
//! Preflight owns only the canonical operation view and checked sizes. The
//! caller publishes the assigned ticket through `admit` before `encode` can
//! serialize payload bytes or update the payload digest.

use anyhow::{Context, Result, ensure};

use crate::pitr::{CanonicalWalEntryStream, RecordedAt, WalBatch, WalV5Limits};

use super::{WAL_V8_HEADER_LEN, codec, digest, parallel::WalV8DurablePrefixCheck};

const WAL_V8_DATA_START: u64 = (WAL_V8_HEADER_LEN + codec::WAL_V8_FRAME_LEN) as u64;

/// API-level class used to select V8 DATA scheduling and preallocation policy.
/// It is not serialized and never changes ticket or durability ordering.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum WalV8WriteClass {
    Point,
    #[default]
    Batch,
}

/// Coordinates assigned by the writer after resource reservation and before
/// payload encoding begins.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WalV8BatchAssignment {
    pub(crate) segment_ticket: u64,
    pub(crate) commit_ts: u64,
    pub(crate) recorded_at: RecordedAt,
    pub(crate) first_data_offset: u64,
    pub(crate) segment_incarnation: [u8; 16],
    pub(crate) physical_header_digest: [u8; 32],
    pub(crate) initial_prefix_digest: digest::WalV8Digest,
}

impl WalV8BatchAssignment {
    #[inline]
    pub(crate) fn is_deferred(&self) -> bool {
        self.first_data_offset == 0
    }

    #[inline]
    pub(crate) fn placed_first_data_offset(&self) -> Option<u64> {
        (self.first_data_offset != 0).then_some(self.first_data_offset)
    }
}

/// Checked sizes that the runtime must reserve before assigning a ticket.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WalV8AdmissionPlan {
    pub(crate) commit_ts: u64,
    pub(crate) recorded_at: RecordedAt,
    pub(crate) write_class: WalV8WriteClass,
    pub(crate) logical_batch_bytes: usize,
    #[cfg(feature = "bench")]
    pub(crate) operation_count: u32,
    pub(crate) fragment_count: u32,
    pub(crate) frame_buffer_bytes: usize,
    pub(crate) holds_preparation_bytes: bool,
}

/// Runtime-owned failure guard for an admitted ticket.
///
/// Implementations must remain armed until durable publication. Dropping an
/// armed guard poisons the ticket and wakes group and durability waiters.
pub(crate) trait WalV8AdmissionGuard {
    fn segment_ticket(&self) -> u64;
    fn poison(&mut self);
    fn disarm_after_durable(&mut self);

    /// Disarm after the caller has checked the whole durable prefix once.
    /// Implementations with cheap per-ticket checks can keep the default.
    fn disarm_after_durable_prefix_check(&mut self, _prefix_check: &WalV8DurablePrefixCheck) {
        self.disarm_after_durable();
    }
}

/// Parallel admission boundary used by v8 producers.
///
/// Implementations must reserve all logical/frame/spool capacity before
/// assigning a ticket, publish the `Preparing` ticket to group formation, and
/// return only after that publication is visible. The guard owns the charges
/// and poisons the ticket if dropped before durable publication. If an error
/// occurs after ticket allocation but before the guard is returned, the
/// implementation must poison that ticket before returning the error. Callers
/// must serialize ordered commit metadata through this call so a producer
/// waiting for ticket capacity cannot be overtaken by a later commit timestamp.
pub(crate) trait WalV8AdmissionPublisher {
    type Guard: WalV8AdmissionGuard;

    fn admit_and_publish(
        &self,
        plan: WalV8AdmissionPlan,
    ) -> Result<(WalV8BatchAssignment, Self::Guard)>;

    /// Run a range-registration callback after the assignment is known and
    /// before it becomes visible to other producers. Implementations that can
    /// do this atomically should override the default post-admission callback.
    fn admit_and_publish_with<F>(
        &self,
        plan: WalV8AdmissionPlan,
        register: F,
    ) -> Result<(WalV8BatchAssignment, Self::Guard)>
    where
        F: FnOnce(WalV8BatchAssignment) -> Result<()>,
    {
        let (assignment, guard) = self.admit_and_publish(plan)?;
        register(assignment)?;
        Ok((assignment, guard))
    }
}

/// Canonical operations and checked encoded sizes, with no serialized payload.
pub(crate) struct PreparedWalV8Batch<'a, R> {
    canonical: CanonicalWalEntryStream<'a>,
    limits: WalV5Limits,
    commit_ts: u64,
    recorded_at: RecordedAt,
    write_class: WalV8WriteClass,
    logical_batch_bytes: usize,
    preparation_buffer_bytes: u64,
    #[cfg(feature = "bench")]
    operation_count: u32,
    fragment_count: u32,
    frame_buffer_bytes: usize,
    preparation_reservation: R,
}

impl<'a, R> PreparedWalV8Batch<'a, R> {
    pub(crate) fn write_class(&self) -> WalV8WriteClass {
        self.write_class
    }

    /// Calculate the canonical point-index charge before allocating it during
    /// preflight.
    pub(crate) fn preparation_buffer_bytes(batch: &WalBatch, limits: WalV5Limits) -> Result<u64> {
        CanonicalWalEntryStream::preparation_buffer_bytes(batch, limits)
    }

    /// Calculate the exact coordinator byte-window reservation (`logical_batch_bytes +
    /// frame_buffer_bytes`) for a single inline Point Put before entering the blocking
    /// executor or canonicalizing the batch.
    pub(crate) fn point_put_reserved_bytes(user_key_len: usize, value_len: usize) -> Result<u64> {
        let prefixed_value_len = value_len
            .checked_add(1)
            .context("v8 point put prefixed value length overflows")?;
        let entry_len = 6_usize
            .checked_add(8)
            .and_then(|len| len.checked_add(user_key_len))
            .and_then(|len| len.checked_add(prefixed_value_len))
            .context("v8 point put entry length overflows")?;
        let logical_batch_bytes = codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN
            .checked_add(entry_len)
            .context("v8 logical batch length overflows")?;
        let logical_batch_bytes_u64 =
            u64::try_from(logical_batch_bytes).context("v8 logical batch length exceeds u64")?;
        let fragment_count = codec::data_fragment_count(logical_batch_bytes_u64)
            .context("v8 logical batch length is outside wire bounds")?;
        let frame_buffer_bytes = u64::from(fragment_count)
            .checked_mul(u64::try_from(codec::WAL_V8_FRAME_LEN)?)
            .context("v8 DATA frame buffer length overflows")?;
        logical_batch_bytes_u64
            .checked_add(frame_buffer_bytes)
            .context("v8 point put reserved bytes overflow")
    }

    /// Calculate an upper bound on the coordinator byte-window reservation
    /// (`logical_batch_bytes + frame_buffer_bytes`) for a raw batch of entries
    /// before entering the blocking executor or canonicalizing the batch.
    pub(crate) fn batch_upper_bound_reserved_bytes(
        entries: &[(bytes::Bytes, bytes::Bytes, crate::mvcc::BatchEntryKind)],
    ) -> Result<u64> {
        let mut entry_stream_len = 0_usize;
        for (key, value, kind) in entries {
            let entry_len = match kind {
                crate::mvcc::BatchEntryKind::PutRaw => 6_usize
                    .checked_add(8)
                    .and_then(|len| len.checked_add(key.len()))
                    .and_then(|len| len.checked_add(value.len()))
                    .and_then(|len| len.checked_add(1)),
                crate::mvcc::BatchEntryKind::PutPrefixed => 6_usize
                    .checked_add(8)
                    .and_then(|len| len.checked_add(key.len()))
                    .and_then(|len| len.checked_add(value.len())),
                crate::mvcc::BatchEntryKind::Delete => 6_usize
                    .checked_add(4)
                    .and_then(|len| len.checked_add(key.len())),
            }
            .context("v8 batch entry length overflows")?;
            entry_stream_len = entry_stream_len
                .checked_add(entry_len)
                .context("v8 batch stream length overflows")?;
        }
        let logical_batch_bytes = codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN
            .checked_add(entry_stream_len)
            .context("v8 logical batch length overflows")?;
        let logical_batch_bytes_u64 =
            u64::try_from(logical_batch_bytes).context("v8 logical batch length exceeds u64")?;
        let fragment_count = codec::data_fragment_count(logical_batch_bytes_u64)
            .context("v8 logical batch length is outside wire bounds")?;
        let frame_buffer_bytes = u64::from(fragment_count)
            .checked_mul(u64::try_from(codec::WAL_V8_FRAME_LEN)?)
            .context("v8 DATA frame buffer length overflows")?;
        let preparation_bytes = if entries.len() <= 1 {
            0_u64
        } else {
            u64::try_from(
                entries
                    .len()
                    .checked_mul(std::mem::size_of::<(&[u8], usize)>())
                    .context("v8 canonical point index size overflows")?,
            )
            .context("v8 canonical point index size exceeds u64")?
        };
        logical_batch_bytes_u64
            .checked_add(frame_buffer_bytes)
            .and_then(|bytes| bytes.checked_add(preparation_bytes))
            .context("v8 batch reserved bytes overflow")
    }

    pub(crate) fn range_batch_upper_bound_reserved_bytes(
        ranges: &[(bytes::Bytes, bytes::Bytes)],
    ) -> Result<u64> {
        let mut entry_stream_len = 0_usize;
        for (start, end) in ranges {
            let entry_len = 6_usize
                .checked_add(8)
                .and_then(|len| len.checked_add(start.len()))
                .and_then(|len| len.checked_add(end.len()))
                .context("v8 range batch entry length overflows")?;
            entry_stream_len = entry_stream_len
                .checked_add(entry_len)
                .context("v8 range batch stream length overflows")?;
        }
        let logical_batch_bytes = codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN
            .checked_add(entry_stream_len)
            .context("v8 range logical batch length overflows")?;
        let logical_batch_bytes_u64 = u64::try_from(logical_batch_bytes)
            .context("v8 range logical batch length exceeds u64")?;
        let fragment_count = codec::data_fragment_count(logical_batch_bytes_u64)
            .context("v8 range logical batch length is outside wire bounds")?;
        let frame_buffer_bytes = u64::from(fragment_count)
            .checked_mul(u64::try_from(codec::WAL_V8_FRAME_LEN)?)
            .context("v8 range DATA frame buffer length overflows")?;
        logical_batch_bytes_u64
            .checked_add(frame_buffer_bytes)
            .context("v8 range batch reserved bytes overflow")
    }

    pub(crate) fn wal_batch_upper_bound_reserved_bytes(batch: &WalBatch) -> Result<u64> {
        let mut entry_stream_len = 0_usize;
        let mut point_count = 0_usize;
        for entry in &batch.entries {
            let entry_len = match entry {
                crate::pitr::WalEntry::Put { key, value } => {
                    point_count = point_count
                        .checked_add(1)
                        .context("v8 batch point count overflows")?;
                    6_usize
                        .checked_add(8)
                        .and_then(|len| len.checked_add(key.len()))
                        .and_then(|len| len.checked_add(value.len()))
                }
                crate::pitr::WalEntry::PointDelete { key } => {
                    point_count = point_count
                        .checked_add(1)
                        .context("v8 batch point count overflows")?;
                    6_usize
                        .checked_add(4)
                        .and_then(|len| len.checked_add(key.len()))
                }
                crate::pitr::WalEntry::RangeDelete { start, end } => 6_usize
                    .checked_add(8)
                    .and_then(|len| len.checked_add(start.len()))
                    .and_then(|len| len.checked_add(end.len())),
            }
            .context("v8 wal batch entry length overflows")?;
            entry_stream_len = entry_stream_len
                .checked_add(entry_len)
                .context("v8 wal batch stream length overflows")?;
        }
        let logical_batch_bytes = codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN
            .checked_add(entry_stream_len)
            .context("v8 wal logical batch length overflows")?;
        let logical_batch_bytes_u64 = u64::try_from(logical_batch_bytes)
            .context("v8 wal logical batch length exceeds u64")?;
        let fragment_count = codec::data_fragment_count(logical_batch_bytes_u64)
            .context("v8 wal logical batch length is outside wire bounds")?;
        let frame_buffer_bytes = u64::from(fragment_count)
            .checked_mul(u64::try_from(codec::WAL_V8_FRAME_LEN)?)
            .context("v8 wal DATA frame buffer length overflows")?;
        let preparation_bytes = if point_count <= 1 {
            0_u64
        } else {
            u64::try_from(
                point_count
                    .checked_mul(std::mem::size_of::<(&[u8], usize)>())
                    .context("v8 canonical point index size overflows")?,
            )
            .context("v8 canonical point index size exceeds u64")?
        };
        logical_batch_bytes_u64
            .checked_add(frame_buffer_bytes)
            .and_then(|bytes| bytes.checked_add(preparation_bytes))
            .context("v8 wal batch reserved bytes overflow")
    }

    /// Reserve the canonicalization index before allocating it. This only
    /// canonicalizes operations and computes encoded sizes; it does not
    /// serialize or hash payload bytes.
    pub(crate) fn preflight<F>(
        batch: &'a WalBatch,
        limits: WalV5Limits,
        reserve_preparation: F,
    ) -> Result<PreparedWalV8Batch<'a, R>>
    where
        F: FnOnce(u64) -> Result<R>,
    {
        Self::preflight_with_write_class(batch, limits, WalV8WriteClass::Batch, reserve_preparation)
    }

    /// Preflight with the caller's API-level write class for benchmark-only
    /// scheduling experiments. The class is carried with admission metadata,
    /// but is not part of the WAL encoding.
    pub(crate) fn preflight_with_write_class<F>(
        batch: &'a WalBatch,
        limits: WalV5Limits,
        write_class: WalV8WriteClass,
        reserve_preparation: F,
    ) -> Result<PreparedWalV8Batch<'a, R>>
    where
        F: FnOnce(u64) -> Result<R>,
    {
        #[cfg(feature = "bench")]
        let operation_count = u32::try_from(batch.entries.len())
            .context("v8 operation count exceeds the admission limit")?;
        let preparation_bytes = Self::preparation_buffer_bytes(batch, limits)?;
        let preparation_reservation = reserve_preparation(preparation_bytes)?;
        let canonical = CanonicalWalEntryStream::new(batch, limits)?;
        let logical_batch_bytes = codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN
            .checked_add(canonical.data_len())
            .context("v8 logical batch length overflows")?;
        let logical_batch_bytes_u64 =
            u64::try_from(logical_batch_bytes).context("v8 logical batch length exceeds u64")?;
        let fragment_count = codec::data_fragment_count(logical_batch_bytes_u64)
            .context("v8 logical batch length is outside wire bounds")?;
        let frame_buffer_bytes = usize::try_from(fragment_count)?
            .checked_mul(codec::WAL_V8_FRAME_LEN)
            .context("v8 DATA frame buffer length overflows")?;

        Ok(PreparedWalV8Batch {
            canonical,
            limits,
            commit_ts: batch.commit_ts,
            recorded_at: batch.recorded_at,
            write_class,
            logical_batch_bytes,
            preparation_buffer_bytes: preparation_bytes,
            #[cfg(feature = "bench")]
            operation_count,
            fragment_count,
            frame_buffer_bytes,
            preparation_reservation,
        })
    }

    pub(crate) fn preflight_point_put<F>(
        key: &'a [u8],
        value: &'a [u8],
        limits: WalV5Limits,
        reserve_preparation: F,
    ) -> Result<PreparedWalV8Batch<'a, R>>
    where
        F: FnOnce(u64) -> Result<R>,
    {
        let preparation_reservation = reserve_preparation(0)?;
        let canonical = CanonicalWalEntryStream::new_point_put(key, value, limits)?;
        let logical_batch_bytes = codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN
            .checked_add(canonical.data_len())
            .context("v8 logical batch length overflows")?;
        let logical_batch_bytes_u64 =
            u64::try_from(logical_batch_bytes).context("v8 logical batch length exceeds u64")?;
        let fragment_count = codec::data_fragment_count(logical_batch_bytes_u64)
            .context("v8 logical batch length is outside wire bounds")?;
        let frame_buffer_bytes = usize::try_from(fragment_count)?
            .checked_mul(codec::WAL_V8_FRAME_LEN)
            .context("v8 DATA frame buffer length overflows")?;

        Ok(PreparedWalV8Batch {
            canonical,
            limits,
            commit_ts: 1,
            recorded_at: RecordedAt { secs: 0, nanos: 0 },
            write_class: WalV8WriteClass::Point,
            logical_batch_bytes,
            preparation_buffer_bytes: 0,
            #[cfg(feature = "bench")]
            operation_count: 1,
            fragment_count,
            frame_buffer_bytes,
            preparation_reservation,
        })
    }

    pub(crate) fn logical_batch_bytes(&self) -> usize {
        self.logical_batch_bytes
    }

    pub(crate) fn preparation_index_bytes(&self) -> u64 {
        self.preparation_buffer_bytes
    }

    pub(crate) fn fragment_count(&self) -> u32 {
        self.fragment_count
    }

    pub(crate) fn frame_buffer_bytes(&self) -> usize {
        self.frame_buffer_bytes
    }

    /// Complete Parallel admission and publication before returning a value
    /// that can encode payload bytes.
    #[cfg(test)]
    pub(crate) fn admit<P>(self, publisher: &P) -> Result<AdmittedWalV8Batch<'a, P::Guard, R>>
    where
        P: WalV8AdmissionPublisher,
    {
        let commit_ts = self.commit_ts;
        let recorded_at = self.recorded_at;

        self.admit_with_metadata(commit_ts, recorded_at, publisher)
    }

    pub(crate) fn admission_plan_template(&self) -> WalV8AdmissionPlan {
        WalV8AdmissionPlan {
            commit_ts: 0,
            recorded_at: RecordedAt { secs: 0, nanos: 0 },
            write_class: self.write_class,
            logical_batch_bytes: self.logical_batch_bytes,
            #[cfg(feature = "bench")]
            operation_count: self.operation_count,
            fragment_count: self.fragment_count,
            frame_buffer_bytes: self.frame_buffer_bytes,
            holds_preparation_bytes: self.preparation_buffer_bytes > 0,
        }
    }

    pub(crate) fn admission_plan(
        &self,
        commit_ts: u64,
        recorded_at: RecordedAt,
    ) -> Result<WalV8AdmissionPlan> {
        ensure!(commit_ts > 0, "v8 admission commit timestamp is zero");
        ensure!(
            recorded_at.nanos < 1_000_000_000,
            "v8 admission recorded-at timestamp is invalid"
        );
        Ok(WalV8AdmissionPlan {
            commit_ts,
            recorded_at,
            write_class: self.write_class,
            logical_batch_bytes: self.logical_batch_bytes,
            #[cfg(feature = "bench")]
            operation_count: self.operation_count,
            fragment_count: self.fragment_count,
            frame_buffer_bytes: self.frame_buffer_bytes,
            holds_preparation_bytes: self.preparation_buffer_bytes > 0,
        })
    }

    pub(crate) fn admit_with_preassigned<G>(
        self,
        assignment: WalV8BatchAssignment,
        admission_guard: G,
    ) -> Result<AdmittedWalV8Batch<'a, G, R>>
    where
        G: WalV8AdmissionGuard,
    {
        let plan = self.admission_plan(assignment.commit_ts, assignment.recorded_at)?;
        validate_assignment(assignment, plan)?;
        ensure!(
            admission_guard.segment_ticket() == assignment.segment_ticket,
            "v8 admission guard ticket does not match its published assignment"
        );

        Ok(AdmittedWalV8Batch {
            canonical: self.canonical,
            limits: self.limits,
            logical_batch_bytes: self.logical_batch_bytes,
            assignment,
            write_class: self.write_class,
            fragment_count: self.fragment_count,
            frame_buffer_bytes: self.frame_buffer_bytes,
            admission_guard,
            preparation_reservation: self.preparation_reservation,
        })
    }

    /// Complete admission with MVCC metadata allocated by the sequencer.
    /// Parallel callers can preflight canonical operation sizes before taking
    /// that sequencer, then publish the actual ticket and timestamp before
    /// encoding or hashing payload bytes.
    pub(crate) fn admit_with_metadata<P>(
        self,
        commit_ts: u64,
        recorded_at: RecordedAt,
        publisher: &P,
    ) -> Result<AdmittedWalV8Batch<'a, P::Guard, R>>
    where
        P: WalV8AdmissionPublisher,
    {
        ensure!(commit_ts > 0, "v8 admission commit timestamp is zero");
        ensure!(
            recorded_at.nanos < 1_000_000_000,
            "v8 admission recorded-at timestamp is invalid"
        );
        let plan = WalV8AdmissionPlan {
            commit_ts,
            recorded_at,
            write_class: self.write_class,
            logical_batch_bytes: self.logical_batch_bytes,
            #[cfg(feature = "bench")]
            operation_count: self.operation_count,
            fragment_count: self.fragment_count,
            frame_buffer_bytes: self.frame_buffer_bytes,
            holds_preparation_bytes: self.preparation_buffer_bytes > 0,
        };
        let (assignment, admission_guard) = publisher.admit_and_publish(plan)?;
        validate_assignment(assignment, plan)?;
        ensure!(
            admission_guard.segment_ticket() == assignment.segment_ticket,
            "v8 admission guard ticket does not match its published assignment"
        );

        Ok(AdmittedWalV8Batch {
            canonical: self.canonical,
            limits: self.limits,
            logical_batch_bytes: self.logical_batch_bytes,
            assignment,
            write_class: self.write_class,
            fragment_count: self.fragment_count,
            frame_buffer_bytes: self.frame_buffer_bytes,
            admission_guard,
            preparation_reservation: self.preparation_reservation,
        })
    }

    pub(crate) fn admit_deferred_with_preassigned<G>(
        self,
        assignment: WalV8BatchAssignment,
        admission_guard: G,
    ) -> Result<AdmittedWalV8Batch<'a, G, R>>
    where
        G: WalV8AdmissionGuard,
    {
        let plan = self.admission_plan(assignment.commit_ts, assignment.recorded_at)?;
        validate_deferred_assignment(assignment, plan)?;
        ensure!(
            admission_guard.segment_ticket() == assignment.segment_ticket,
            "v8 admission guard ticket does not match its published assignment"
        );

        Ok(AdmittedWalV8Batch {
            canonical: self.canonical,
            limits: self.limits,
            logical_batch_bytes: self.logical_batch_bytes,
            assignment,
            write_class: self.write_class,
            fragment_count: self.fragment_count,
            frame_buffer_bytes: self.frame_buffer_bytes,
            admission_guard,
            preparation_reservation: self.preparation_reservation,
        })
    }

    pub(crate) fn admit_deferred_with_metadata<P>(
        self,
        commit_ts: u64,
        recorded_at: RecordedAt,
        publisher: &P,
    ) -> Result<AdmittedWalV8Batch<'a, P::Guard, R>>
    where
        P: WalV8AdmissionPublisher,
    {
        ensure!(commit_ts > 0, "v8 admission commit timestamp is zero");
        ensure!(
            recorded_at.nanos < 1_000_000_000,
            "v8 admission recorded-at timestamp is invalid"
        );
        let plan = WalV8AdmissionPlan {
            commit_ts,
            recorded_at,
            write_class: self.write_class,
            logical_batch_bytes: self.logical_batch_bytes,
            #[cfg(feature = "bench")]
            operation_count: self.operation_count,
            fragment_count: self.fragment_count,
            frame_buffer_bytes: self.frame_buffer_bytes,
            holds_preparation_bytes: self.preparation_buffer_bytes > 0,
        };
        let (assignment, admission_guard) = publisher.admit_and_publish(plan)?;
        validate_deferred_assignment(assignment, plan)?;
        ensure!(
            admission_guard.segment_ticket() == assignment.segment_ticket,
            "v8 admission guard ticket does not match its published assignment"
        );

        Ok(AdmittedWalV8Batch {
            canonical: self.canonical,
            limits: self.limits,
            logical_batch_bytes: self.logical_batch_bytes,
            assignment,
            write_class: self.write_class,
            fragment_count: self.fragment_count,
            frame_buffer_bytes: self.frame_buffer_bytes,
            admission_guard,
            preparation_reservation: self.preparation_reservation,
        })
    }
}

fn validate_deferred_assignment(
    assignment: WalV8BatchAssignment,
    plan: WalV8AdmissionPlan,
) -> Result<()> {
    ensure!(
        assignment.commit_ts == plan.commit_ts,
        "v8 admission changed the batch commit timestamp"
    );
    ensure!(
        assignment.recorded_at >= plan.recorded_at,
        "v8 admission moved the recorded-at timestamp backwards"
    );
    ensure!(
        assignment.commit_ts > 0,
        "v8 batch commit timestamp is zero"
    );
    ensure!(
        assignment.recorded_at.nanos < 1_000_000_000,
        "v8 recorded-at nanos out of range"
    );
    ensure!(
        assignment.first_data_offset == 0,
        "v8 deferred admission assignment must use sentinel offset 0"
    );
    Ok(())
}

fn validate_assignment(assignment: WalV8BatchAssignment, plan: WalV8AdmissionPlan) -> Result<()> {
    ensure!(
        assignment.commit_ts == plan.commit_ts,
        "v8 admission changed the batch commit timestamp"
    );
    ensure!(
        assignment.recorded_at >= plan.recorded_at,
        "v8 admission moved the recorded-at timestamp backwards"
    );
    ensure!(
        assignment.commit_ts > 0,
        "v8 batch commit timestamp is zero"
    );
    ensure!(
        assignment.recorded_at.nanos < 1_000_000_000,
        "v8 recorded-at nanos out of range"
    );
    ensure!(
        assignment.first_data_offset >= WAL_V8_DATA_START
            && assignment
                .first_data_offset
                .is_multiple_of(codec::WAL_V8_FRAME_LEN as u64),
        "v8 DATA allocation starts outside the aligned DATA region"
    );
    assignment
        .first_data_offset
        .checked_add(u64::try_from(plan.frame_buffer_bytes)?)
        .context("v8 DATA allocation end overflows")?;

    Ok(())
}

/// A preflighted batch whose group membership has already been published.
pub(crate) struct AdmittedWalV8Batch<'a, G, R> {
    canonical: CanonicalWalEntryStream<'a>,
    limits: WalV5Limits,
    logical_batch_bytes: usize,
    assignment: WalV8BatchAssignment,
    write_class: WalV8WriteClass,
    fragment_count: u32,
    frame_buffer_bytes: usize,
    admission_guard: G,
    preparation_reservation: R,
}

impl<G: WalV8AdmissionGuard, R> AdmittedWalV8Batch<'_, G, R> {
    /// Coordinates published during admission, available before payload
    /// encoding so persistent reservations can be attached to the ticket.
    pub(crate) fn assignment(&self) -> WalV8BatchAssignment {
        self.assignment
    }

    pub(crate) fn write_class(&self) -> WalV8WriteClass {
        self.write_class
    }

    /// True only for an API-level Point with one canonical entry in one DATA frame.
    pub(crate) fn can_encode_point_single_frame(&self) -> bool {
        self.write_class == WalV8WriteClass::Point
            && self.fragment_count == 1
            && self.canonical.entry_count() == 1
    }

    /// Experimental Point-only encoder: place the logical bytes inside the
    /// already-allocated aligned DATA frame. The physical frame envelope is
    /// deliberately finalized later, after the digest has been published.
    pub(crate) fn encode_point_single_frame_logical_into(
        self,
        output: &mut [u8],
    ) -> Result<EncodedWalV8Batch<G>> {
        ensure!(
            self.can_encode_point_single_frame(),
            "direct v8 Point encoding requires exactly one Point DATA frame"
        );
        let Self {
            preparation_reservation,
            canonical,
            limits,
            logical_batch_bytes,
            assignment,
            fragment_count,
            frame_buffer_bytes,
            admission_guard,
            write_class: _,
        } = self;
        ensure!(
            frame_buffer_bytes == codec::WAL_V8_FRAME_LEN && output.len() == frame_buffer_bytes,
            "v8 direct Point frame buffer size mismatch"
        );
        let payload_start = codec::WAL_V8_FRAME_HEADER_LEN + codec::WAL_V8_DATA_FRAGMENT_HEADER_LEN;
        let payload_end = payload_start
            .checked_add(logical_batch_bytes)
            .context("v8 direct Point payload end overflows")?;
        ensure!(
            payload_end <= output.len(),
            "v8 direct Point payload exceeds DATA frame"
        );
        let entry_stream_len = canonical.data_len();
        let entry_count = canonical.entry_count();
        ensure!(
            logical_batch_bytes == codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN + entry_stream_len,
            "v8 direct Point logical batch size changed after admission"
        );
        let logical = &mut output[payload_start..payload_end];
        let expected_entry_len = u64::try_from(entry_stream_len)?;
        #[cfg(feature = "bench")]
        let mut entry_hasher =
            digest::WalV8EntryHasher::new_for_ticket(expected_entry_len, assignment.segment_ticket);
        #[cfg(not(feature = "bench"))]
        let mut entry_hasher = digest::WalV8EntryHasher::new(expected_entry_len);
        let (written, entry_stream_crc) = canonical.encode_into_with_observer(
            &mut logical[codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN..],
            |range| entry_hasher.update(range),
        )?;
        ensure!(
            written == entry_stream_len,
            "v8 direct Point entry stream length changed while encoding"
        );
        #[cfg(feature = "bench")]
        let (entry_digest, mut digest_metrics) = entry_hasher.finish_with_metrics()?;
        #[cfg(not(feature = "bench"))]
        let entry_digest = entry_hasher.finish()?;
        let header = codec::WalV8LogicalBatchHeader {
            segment_ticket: assignment.segment_ticket,
            commit_ts: assignment.commit_ts,
            recorded_at_secs: assignment.recorded_at.secs,
            recorded_at_nanos: assignment.recorded_at.nanos,
            entry_count,
        }
        .encode_with_data_crc(written, entry_stream_crc, limits)?;
        logical[..codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN].copy_from_slice(&header);
        #[cfg(feature = "bench")]
        let batch_hash_started = digest::should_sample_hash_cpu(assignment.segment_ticket)
            .then(digest::thread_cpu_time_ns);
        let batch_digest = digest::batch_digest(&header, &entry_digest);
        #[cfg(feature = "bench")]
        if let Some(batch_hash_started) = batch_hash_started {
            digest_metrics.header_batch_hash_cpu_ns =
                digest::thread_cpu_time_ns().saturating_sub(batch_hash_started);
        }

        drop(canonical);
        drop(preparation_reservation);

        Ok(EncodedWalV8Batch {
            storage: EncodedWalV8BatchStorage::DirectPointFramePending,
            logical_batch_bytes,
            assignment,
            entry_digest,
            batch_digest,
            #[cfg(feature = "bench")]
            digest_metrics,
            fragment_count,
            frame_buffer_bytes,
            admission_guard,
        })
    }

    /// Encode canonical entries while updating CRC and BLAKE3 from the same
    /// emitted slices, then finalize the assigned logical header and batch hash.
    pub(crate) fn encode(self) -> Result<EncodedWalV8Batch<G>> {
        let Self {
            preparation_reservation,
            canonical,
            limits,
            logical_batch_bytes,
            assignment,
            fragment_count,
            frame_buffer_bytes,
            admission_guard,
            write_class: _,
        } = self;
        let entry_stream_len = canonical.data_len();
        let entry_count = canonical.entry_count();
        let mut logical_batch = Vec::new();
        logical_batch
            .try_reserve_exact(logical_batch_bytes)
            .context("reserve admitted v8 logical batch bytes")?;
        logical_batch.resize(logical_batch_bytes, 0);

        let expected_entry_len = u64::try_from(entry_stream_len)?;
        #[cfg(feature = "bench")]
        let mut entry_hasher =
            digest::WalV8EntryHasher::new_for_ticket(expected_entry_len, assignment.segment_ticket);
        #[cfg(not(feature = "bench"))]
        let mut entry_hasher = digest::WalV8EntryHasher::new(expected_entry_len);
        let entry_stream = &mut logical_batch[codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN..];
        let (written, entry_stream_crc) = canonical
            .encode_into_with_observer(entry_stream, |range| entry_hasher.update(range))?;
        ensure!(
            written == entry_stream_len,
            "v8 canonical entry stream length changed while encoding"
        );
        #[cfg(feature = "bench")]
        let (entry_digest, mut digest_metrics) = entry_hasher.finish_with_metrics()?;
        #[cfg(not(feature = "bench"))]
        let entry_digest = entry_hasher.finish()?;

        let header = codec::WalV8LogicalBatchHeader {
            segment_ticket: assignment.segment_ticket,
            commit_ts: assignment.commit_ts,
            recorded_at_secs: assignment.recorded_at.secs,
            recorded_at_nanos: assignment.recorded_at.nanos,
            entry_count,
        }
        .encode_with_data_crc(written, entry_stream_crc, limits)?;
        logical_batch[..codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN].copy_from_slice(&header);
        #[cfg(feature = "bench")]
        let batch_hash_started = digest::should_sample_hash_cpu(assignment.segment_ticket)
            .then(digest::thread_cpu_time_ns);
        let batch_digest = digest::batch_digest(&header, &entry_digest);
        #[cfg(feature = "bench")]
        {
            if let Some(batch_hash_started) = batch_hash_started {
                digest_metrics.header_batch_hash_cpu_ns =
                    digest::thread_cpu_time_ns().saturating_sub(batch_hash_started);
            }
        }

        // Release the shared preparation charge only after its index storage
        // has actually been dropped, on both success and error paths.
        drop(canonical);
        drop(preparation_reservation);

        Ok(EncodedWalV8Batch {
            storage: EncodedWalV8BatchStorage::Logical(logical_batch),
            logical_batch_bytes,
            assignment,
            entry_digest,
            batch_digest,
            #[cfg(feature = "bench")]
            digest_metrics,
            fragment_count,
            frame_buffer_bytes,
            admission_guard,
        })
    }
}

/// One completed producer digest, available before physical frame materialization.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WalV8DigestReady {
    pub(crate) segment_incarnation: [u8; 16],
    pub(crate) segment_ticket: u64,
    pub(crate) logical_batch_bytes: u64,
    pub(crate) batch_digest: digest::WalV8Digest,
}

/// Lightweight durability-only guard retained after DATA frame materialization
/// so the encoded logical buffer and digests can be dropped before durability
/// retirement.
pub(crate) struct WalV8DurabilityGuard<G> {
    segment_ticket: u64,
    admission_guard: G,
}

impl<G: WalV8AdmissionGuard> WalV8DurabilityGuard<G> {
    pub(crate) fn segment_ticket(&self) -> u64 {
        self.segment_ticket
    }

    /// Disarm the ticket's poison guard only after durable publication.
    #[cfg(test)]
    pub(crate) fn disarm_after_durable(&mut self) {
        self.admission_guard.disarm_after_durable();
    }

    /// Disarm after the caller validates that the complete covered prefix is durable.
    pub(crate) fn disarm_after_durable_prefix_check(
        &mut self,
        prefix_check: &WalV8DurablePrefixCheck,
    ) {
        self.admission_guard
            .disarm_after_durable_prefix_check(prefix_check);
    }
}

/// Immutable canonical bytes and their digest, ready for independent framing.
pub(crate) struct EncodedWalV8Batch<G> {
    storage: EncodedWalV8BatchStorage,
    logical_batch_bytes: usize,
    assignment: WalV8BatchAssignment,
    entry_digest: digest::WalV8Digest,
    batch_digest: digest::WalV8Digest,
    #[cfg(feature = "bench")]
    digest_metrics: digest::WalV8DigestMetrics,
    fragment_count: u32,
    frame_buffer_bytes: usize,
    admission_guard: G,
}

enum EncodedWalV8BatchStorage {
    Logical(Vec<u8>),
    DirectPointFramePending,
    DirectPointFrameReady,
    Consumed,
}

impl<G: WalV8AdmissionGuard> EncodedWalV8Batch<G> {
    pub(crate) fn assignment(&self) -> WalV8BatchAssignment {
        self.assignment
    }

    pub(crate) fn logical_bytes(&self) -> Result<&[u8]> {
        match &self.storage {
            EncodedWalV8BatchStorage::Logical(bytes) => Ok(bytes),
            EncodedWalV8BatchStorage::DirectPointFramePending
            | EncodedWalV8BatchStorage::DirectPointFrameReady => {
                anyhow::bail!("direct DATA frame does not own a separate logical buffer")
            }
            EncodedWalV8BatchStorage::Consumed => {
                anyhow::bail!("v8 logical batch bytes were already consumed")
            }
        }
    }

    /// Move out the `[48 B WalV8LogicalBatchHeader | entry_bytes]` Vec for
    /// worker-side compact packing without allocating a 4 KiB frame or computing
    /// a throwaway DATA frame CRC. (`digest_ready()` does not read `self.storage`.)
    pub(crate) fn take_logical_bytes(&mut self) -> Result<Vec<u8>> {
        match std::mem::replace(&mut self.storage, EncodedWalV8BatchStorage::Consumed) {
            EncodedWalV8BatchStorage::Logical(bytes) => Ok(bytes),
            other => {
                self.storage = other;
                self.admission_guard.poison();
                anyhow::bail!("v8 logical batch bytes are not available to take")
            }
        }
    }

    pub(crate) fn entry_digest(&self) -> &digest::WalV8Digest {
        &self.entry_digest
    }

    pub(crate) fn batch_digest(&self) -> &digest::WalV8Digest {
        &self.batch_digest
    }

    #[cfg(feature = "bench")]
    pub(crate) fn digest_metrics(&self) -> digest::WalV8DigestMetrics {
        self.digest_metrics
    }

    /// Publish this fixed-size result independently from DATA framing or I/O.
    pub(crate) fn digest_ready(&self) -> Result<WalV8DigestReady> {
        Ok(WalV8DigestReady {
            segment_incarnation: self.assignment.segment_incarnation,
            segment_ticket: self.assignment.segment_ticket,
            logical_batch_bytes: u64::try_from(self.logical_batch_bytes)?,
            batch_digest: self.batch_digest,
        })
    }

    pub(crate) fn frame_buffer_bytes(&self) -> usize {
        self.frame_buffer_bytes
    }

    pub(crate) fn logical_batch_bytes(&self) -> usize {
        self.logical_batch_bytes
    }

    pub(crate) fn fragment_count(&self) -> u32 {
        self.fragment_count
    }

    /// Finish the physical envelope of a Point frame after its logical digest
    /// has been published to the ordered Coordinator.
    pub(crate) fn finish_point_frame_in_place(&mut self, output: &mut [u8]) -> Result<()> {
        let result = (|| {
            ensure!(
                matches!(
                    &self.storage,
                    EncodedWalV8BatchStorage::DirectPointFramePending
                ),
                "v8 direct Point frame is not pending physical finalization"
            );
            ensure!(
                self.frame_buffer_bytes == codec::WAL_V8_FRAME_LEN
                    && output.len() == self.frame_buffer_bytes,
                "v8 direct Point frame buffer size mismatch"
            );

            codec::finish_preencoded_data_fragment_frame_in_place(
                self.assignment.physical_header_digest,
                self.assignment.initial_prefix_digest,
                self.assignment.first_data_offset,
                codec::WalV8DataFragmentHeader {
                    segment_ticket: self.assignment.segment_ticket,
                    fragment_index: 0,
                    fragment_count: self.fragment_count,
                    batch_bytes: u64::try_from(self.logical_batch_bytes)?,
                },
                self.logical_batch_bytes,
                output,
            )?;
            Ok(())
        })();
        if let Err(error) = result {
            self.admission_guard.poison();
            return Err(error);
        }
        self.storage = EncodedWalV8BatchStorage::DirectPointFrameReady;
        Ok(())
    }

    /// Disarm the ticket's poison guard only after durable publication.
    pub(crate) fn disarm_after_durable(&mut self) {
        self.admission_guard.disarm_after_durable();
    }

    /// Disarm after the caller validates that the complete covered prefix is durable.
    pub(crate) fn disarm_after_durable_prefix_check(
        &mut self,
        prefix_check: &WalV8DurablePrefixCheck,
    ) {
        self.admission_guard
            .disarm_after_durable_prefix_check(prefix_check);
    }

    /// Release the encoded logical buffer and digests after DATA framing,
    /// retaining only the ticket identity and admission guard until durable.
    pub(crate) fn into_durability_guard(self) -> WalV8DurabilityGuard<G> {
        let Self {
            storage,
            assignment,
            admission_guard,
            ..
        } = self;
        drop(storage);
        WalV8DurabilityGuard {
            segment_ticket: assignment.segment_ticket,
            admission_guard,
        }
    }

    /// Materialize the assigned logical bytes into the v8 physical DATA frames.
    /// The output is separately owned so a runtime can publish frame readiness
    /// and digest readiness as independent coordinator events.
    pub(crate) fn encode_data_frames_into(&mut self, output: &mut [u8]) -> Result<usize> {
        self.encode_data_frames_into_with_initialization::<true>(output)
    }

    /// Materialize a single-frame Point into a DATA buffer whose entire
    /// frame was zeroed by the caller and has not been written since.
    /// The encoder leaves reserved bytes and padding at their initialized values.
    pub(crate) fn encode_zeroed_point_frame_into(&mut self, output: &mut [u8]) -> Result<usize> {
        if self.frame_buffer_bytes != codec::WAL_V8_FRAME_LEN
            || output.len() != codec::WAL_V8_FRAME_LEN
        {
            self.admission_guard.poison();
            anyhow::bail!("v8 zeroed Point output must be exactly one DATA frame");
        }
        debug_assert!(output.iter().all(|&byte| byte == 0));
        self.encode_data_frames_into_with_initialization::<false>(output)
    }

    fn encode_data_frames_into_with_initialization<const CLEAR_OUTPUT: bool>(
        &mut self,
        output: &mut [u8],
    ) -> Result<usize> {
        let result = self.encode_data_frames::<CLEAR_OUTPUT>(output);
        if result.is_err() {
            self.admission_guard.poison();
        }

        result
    }

    /// Materialize the assigned logical bytes into deferred v8 DATA frames
    /// without assigning `frame_offset` or `frame_crc`, returning the per-frame
    /// payload CRCs for Worker-side O(1) stamping (RFC 040 M3c).
    pub(crate) fn encode_deferred_data_frames_into<const CLEAR_OUTPUT: bool>(
        &mut self,
        output: &mut [u8],
    ) -> Result<smallvec::SmallVec<[u32; 1]>> {
        let result = self.encode_deferred_data_frames::<CLEAR_OUTPUT>(output);
        if result.is_err() {
            self.admission_guard.poison();
        }
        result
    }

    fn encode_deferred_data_frames<const CLEAR_OUTPUT: bool>(
        &self,
        output: &mut [u8],
    ) -> Result<smallvec::SmallVec<[u32; 1]>> {
        ensure!(
            matches!(&self.storage, EncodedWalV8BatchStorage::Logical(_)),
            "direct DATA frame is already materialized"
        );
        let EncodedWalV8BatchStorage::Logical(logical_batch) = &self.storage else {
            anyhow::bail!("direct DATA frame is already materialized")
        };
        ensure!(
            output.len() >= self.frame_buffer_bytes,
            "v8 DATA frame output buffer is too small"
        );
        let chunk_capacity = codec::WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY;
        let batch_bytes = u64::try_from(logical_batch.len())?;
        let actual_fragment_count = codec::data_fragment_count(batch_bytes)
            .context("v8 logical batch length is outside wire bounds")?;
        ensure!(
            actual_fragment_count == self.fragment_count,
            "v8 DATA fragment count changed after admission"
        );
        let mut base_frame_crcs =
            smallvec::SmallVec::with_capacity(usize::try_from(self.fragment_count)?);
        for (index, payload) in logical_batch.chunks(chunk_capacity).enumerate() {
            let fragment_index = u32::try_from(index)?;
            let fragment = codec::WalV8DataFragmentHeader {
                segment_ticket: self.assignment.segment_ticket,
                fragment_index,
                fragment_count: self.fragment_count,
                batch_bytes,
            };
            let output_start = index
                .checked_mul(codec::WAL_V8_FRAME_LEN)
                .context("v8 DATA frame output offset overflows")?;
            let output_end = output_start
                .checked_add(codec::WAL_V8_FRAME_LEN)
                .context("v8 DATA frame output end overflows")?;
            let base_frame_crc = codec::encode_deferred_data_fragment_frame_into::<CLEAR_OUTPUT>(
                self.assignment.physical_header_digest,
                fragment,
                payload,
                &mut output[output_start..output_end],
            )?;
            base_frame_crcs.push(base_frame_crc);
        }
        Ok(base_frame_crcs)
    }

    fn encode_data_frames<const CLEAR_OUTPUT: bool>(&self, output: &mut [u8]) -> Result<usize> {
        ensure!(
            matches!(&self.storage, EncodedWalV8BatchStorage::Logical(_)),
            "direct DATA frame is already materialized"
        );
        let EncodedWalV8BatchStorage::Logical(logical_batch) = &self.storage else {
            anyhow::bail!("direct DATA frame is already materialized")
        };
        ensure!(
            output.len() >= self.frame_buffer_bytes,
            "v8 DATA frame output buffer is too small"
        );
        let frame_buffer_bytes_u64 = u64::try_from(self.frame_buffer_bytes)?;
        self.assignment
            .first_data_offset
            .checked_add(frame_buffer_bytes_u64)
            .context("v8 DATA frame range overflows")?;

        let chunk_capacity = codec::WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY;
        let batch_bytes = u64::try_from(logical_batch.len())?;
        let actual_fragment_count = codec::data_fragment_count(batch_bytes)
            .context("v8 logical batch length is outside wire bounds")?;
        ensure!(
            actual_fragment_count == self.fragment_count,
            "v8 DATA fragment count changed after admission"
        );

        for (index, payload) in logical_batch.chunks(chunk_capacity).enumerate() {
            let fragment_index = u32::try_from(index)?;
            let fragment = codec::WalV8DataFragmentHeader {
                segment_ticket: self.assignment.segment_ticket,
                fragment_index,
                fragment_count: self.fragment_count,
                batch_bytes,
            };
            let frame_offset_delta = u64::try_from(index)?
                .checked_mul(codec::WAL_V8_FRAME_LEN as u64)
                .context("v8 DATA frame offset overflows")?;
            let frame_offset = self
                .assignment
                .first_data_offset
                .checked_add(frame_offset_delta)
                .context("v8 DATA frame offset overflows")?;
            let output_start = index
                .checked_mul(codec::WAL_V8_FRAME_LEN)
                .context("v8 DATA frame output offset overflows")?;
            let output_end = output_start
                .checked_add(codec::WAL_V8_FRAME_LEN)
                .context("v8 DATA frame output end overflows")?;
            codec::encode_data_fragment_frame_into::<CLEAR_OUTPUT>(
                self.assignment.physical_header_digest,
                self.assignment.initial_prefix_digest,
                frame_offset,
                fragment,
                payload,
                &mut output[output_start..output_end],
            )?;
        }

        Ok(self.frame_buffer_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use crate::{
        pitr::{WalEntry, decode_wal_entry_stream},
        wal::{
            v7::codec::prepare_logical_batch as prepare_v7_logical_batch,
            v8::codec::{
                DecodedWalV8Frame, WalV8FrameKind, WalV8LogicalBatchHeader, decode_frame_structural,
            },
        },
    };

    struct TestPreparationReservation {
        _bytes: u64,
    }

    struct TestAdmissionGuard {
        ticket: u64,
        poisoned: Arc<AtomicBool>,
        armed: bool,
    }

    impl WalV8AdmissionGuard for TestAdmissionGuard {
        fn segment_ticket(&self) -> u64 {
            self.ticket
        }

        fn poison(&mut self) {
            if self.armed {
                self.poisoned.store(true, Ordering::Release);
                self.armed = false;
            }
        }

        fn disarm_after_durable(&mut self) {
            self.armed = false;
        }
    }

    impl Drop for TestAdmissionGuard {
        fn drop(&mut self) {
            if self.armed {
                self.poisoned.store(true, Ordering::Release);
            }
        }
    }

    struct TestPublisher {
        assignment: WalV8BatchAssignment,
        admitted_tickets: parking_lot::Mutex<Vec<u64>>,
        plans: parking_lot::Mutex<Vec<WalV8AdmissionPlan>>,
        poisoned: Arc<AtomicBool>,
    }

    impl TestPublisher {
        fn new(first_data_offset: u64) -> Self {
            Self {
                assignment: assignment(first_data_offset),
                admitted_tickets: parking_lot::Mutex::new(Vec::new()),
                plans: parking_lot::Mutex::new(Vec::new()),
                poisoned: Arc::new(AtomicBool::new(false)),
            }
        }

        fn group_window(&self) -> Vec<u64> {
            self.admitted_tickets.lock().clone()
        }

        fn is_poisoned(&self) -> bool {
            self.poisoned.load(Ordering::Acquire)
        }
    }

    impl WalV8AdmissionPublisher for TestPublisher {
        type Guard = TestAdmissionGuard;

        fn admit_and_publish(
            &self,
            plan: WalV8AdmissionPlan,
        ) -> Result<(WalV8BatchAssignment, Self::Guard)> {
            self.plans.lock().push(plan);
            // This is the group-formation visibility boundary in the test
            // publisher. `admit` cannot return an encoder before this push.
            self.admitted_tickets
                .lock()
                .push(self.assignment.segment_ticket);

            Ok((
                self.assignment,
                TestAdmissionGuard {
                    ticket: self.assignment.segment_ticket,
                    poisoned: Arc::clone(&self.poisoned),
                    armed: true,
                },
            ))
        }
    }

    fn batch(value_len: usize) -> WalBatch {
        WalBatch {
            commit_ts: 17,
            recorded_at: RecordedAt { secs: -2, nanos: 7 },
            entries: vec![
                WalEntry::Put {
                    key: b"duplicate".to_vec(),
                    value: b"superseded".to_vec(),
                },
                WalEntry::PointDelete {
                    key: b"duplicate".to_vec(),
                },
                WalEntry::Put {
                    key: b"k".to_vec(),
                    value: vec![0x5a; value_len],
                },
                WalEntry::RangeDelete {
                    start: b"a".to_vec(),
                    end: b"z".to_vec(),
                },
            ],
        }
    }

    fn assignment(first_data_offset: u64) -> WalV8BatchAssignment {
        WalV8BatchAssignment {
            segment_ticket: 3,
            commit_ts: 17,
            recorded_at: RecordedAt { secs: -2, nanos: 7 },
            first_data_offset,
            segment_incarnation: [0x33; 16],
            physical_header_digest: [0x11; 32],
            initial_prefix_digest: [0x22; 32],
        }
    }

    fn preflight(batch: &WalBatch) -> Result<PreparedWalV8Batch<'_, TestPreparationReservation>> {
        PreparedWalV8Batch::<TestPreparationReservation>::preflight(
            batch,
            crate::pitr::LIVE_WAL_V5_LIMITS,
            |bytes| Ok(TestPreparationReservation { _bytes: bytes }),
        )
    }

    fn prepare_and_encode(batch: &WalBatch) -> Result<EncodedWalV8Batch<TestAdmissionGuard>> {
        let publisher = TestPublisher::new(WAL_V8_DATA_START);

        preflight(batch)?.admit(&publisher)?.encode()
    }

    #[test]
    fn admission_uses_sequencer_metadata_from_after_preflight() -> Result<()> {
        let batch = batch(32);
        let prepared = preflight(&batch)?;
        let mut publisher = TestPublisher::new(WAL_V8_DATA_START);
        let commit_ts = 42;
        let recorded_at = RecordedAt {
            secs: 123,
            nanos: 456,
        };
        #[cfg(feature = "bench")]
        let operation_count = prepared.operation_count;
        let holds_preparation_bytes = prepared.preparation_buffer_bytes > 0;
        publisher.assignment.commit_ts = commit_ts;
        publisher.assignment.recorded_at = recorded_at;

        let mut encoded = prepared
            .admit_with_metadata(commit_ts, recorded_at, &publisher)?
            .encode()?;
        assert_eq!(publisher.group_window(), vec![3]);
        assert_eq!(
            publisher.plans.lock().as_slice(),
            &[WalV8AdmissionPlan {
                commit_ts,
                recorded_at,
                write_class: WalV8WriteClass::Batch,
                logical_batch_bytes: encoded.logical_bytes()?.len(),
                #[cfg(feature = "bench")]
                operation_count,
                fragment_count: encoded.fragment_count,
                frame_buffer_bytes: encoded.frame_buffer_bytes,
                holds_preparation_bytes,
            }]
        );

        let logical_bytes = encoded.logical_bytes()?;
        let header = codec::WalV8LogicalBatchHeader::decode(
            &logical_bytes[..codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN],
            &logical_bytes[codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN..],
            3,
            u64::try_from(logical_bytes.len())?,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )?;
        assert_eq!(header.commit_ts, commit_ts);
        assert_eq!(header.recorded_at_secs, recorded_at.secs);
        assert_eq!(header.recorded_at_nanos, recorded_at.nanos);
        encoded.disarm_after_durable();

        Ok(())
    }

    #[test]
    fn admission_preserves_the_api_write_class_without_encoding_it() -> Result<()> {
        let batch = batch(32);
        let prepared =
            PreparedWalV8Batch::<TestPreparationReservation>::preflight_with_write_class(
                &batch,
                crate::pitr::LIVE_WAL_V5_LIMITS,
                WalV8WriteClass::Point,
                |bytes| Ok(TestPreparationReservation { _bytes: bytes }),
            )?;
        let publisher = TestPublisher::new(WAL_V8_DATA_START);
        let admitted = prepared.admit(&publisher)?;

        assert_eq!(admitted.write_class(), WalV8WriteClass::Point);
        assert_eq!(
            publisher.plans.lock()[0].write_class,
            WalV8WriteClass::Point
        );

        let mut point_encoded = admitted.encode()?;
        let batch_publisher = TestPublisher::new(WAL_V8_DATA_START);
        let mut batch_encoded = preflight(&batch)?.admit(&batch_publisher)?.encode()?;
        assert_eq!(
            point_encoded.logical_bytes()?,
            batch_encoded.logical_bytes()?
        );
        point_encoded.disarm_after_durable();
        batch_encoded.disarm_after_durable();

        Ok(())
    }

    #[test]
    fn direct_point_frame_is_byte_identical_to_existing_encoder() -> Result<()> {
        let recorded_at = RecordedAt {
            secs: 123,
            nanos: 456,
        };
        let mut cases = [0_usize, 64, 256, 1024, 3072, 3900]
            .into_iter()
            .map(|value_len| {
                let mut value = vec![0x5a; value_len + 1];
                value[0] = crate::vlog::KvKind::Inline as u8;
                (
                    "inline Put",
                    WalBatch {
                        commit_ts: 17,
                        recorded_at,
                        entries: vec![crate::pitr::WalEntry::Put {
                            key: b"point".to_vec(),
                            value,
                        }],
                    },
                )
            })
            .collect::<Vec<_>>();
        cases.push((
            "PointDelete",
            WalBatch {
                commit_ts: 17,
                recorded_at,
                entries: vec![crate::pitr::WalEntry::PointDelete {
                    key: b"point".to_vec(),
                }],
            },
        ));
        cases.push((
            "TTL inline Put",
            WalBatch {
                commit_ts: 17,
                recorded_at,
                entries: vec![crate::pitr::WalEntry::Put {
                    key: b"point".to_vec(),
                    value: crate::vlog::encode_ttl_value(
                        crate::vlog::KvKind::TtlInline,
                        1_800_000_000,
                        b"ttl-value",
                    ),
                }],
            },
        ));

        for (case_name, batch) in cases {
            let limits = crate::pitr::LIVE_WAL_V5_LIMITS;
            let prepared =
                PreparedWalV8Batch::<TestPreparationReservation>::preflight_with_write_class(
                    &batch,
                    limits,
                    WalV8WriteClass::Point,
                    |bytes| Ok(TestPreparationReservation { _bytes: bytes }),
                )?;
            let mut publisher = TestPublisher::new(WAL_V8_DATA_START);
            publisher.assignment.commit_ts = batch.commit_ts;
            publisher.assignment.recorded_at = batch.recorded_at;
            let admitted =
                prepared.admit_with_metadata(batch.commit_ts, batch.recorded_at, &publisher)?;
            assert!(admitted.can_encode_point_single_frame());
            let mut direct_frame = [0xa5_u8; codec::WAL_V8_FRAME_LEN];
            let mut direct = admitted.encode_point_single_frame_logical_into(&mut direct_frame)?;
            assert!(direct.logical_bytes().is_err());
            assert!(
                direct_frame
                    [..codec::WAL_V8_FRAME_HEADER_LEN + codec::WAL_V8_DATA_FRAGMENT_HEADER_LEN]
                    .iter()
                    .all(|byte| *byte == 0xa5),
                "physical frame envelope must remain unfinished before digest publication"
            );

            let reference =
                PreparedWalV8Batch::<TestPreparationReservation>::preflight_with_write_class(
                    &batch,
                    limits,
                    WalV8WriteClass::Point,
                    |bytes| Ok(TestPreparationReservation { _bytes: bytes }),
                )?;
            let mut publisher = TestPublisher::new(WAL_V8_DATA_START);
            publisher.assignment.commit_ts = batch.commit_ts;
            publisher.assignment.recorded_at = batch.recorded_at;
            let mut normal = reference
                .admit_with_metadata(batch.commit_ts, batch.recorded_at, &publisher)?
                .encode()?;
            let mut expected = vec![0xa5; codec::WAL_V8_FRAME_LEN];
            assert_eq!(
                normal.encode_data_frames_into(&mut expected)?,
                expected.len(),
                "unexpected encoded length for {case_name}"
            );
            let mut zeroed = [0; codec::WAL_V8_FRAME_LEN];
            assert_eq!(
                normal.encode_zeroed_point_frame_into(&mut zeroed)?,
                zeroed.len()
            );
            assert_eq!(zeroed.as_slice(), expected.as_slice(), "{case_name}");
            assert_eq!(
                direct.digest_ready()?,
                normal.digest_ready()?,
                "{case_name}"
            );
            assert_eq!(direct.entry_digest(), normal.entry_digest(), "{case_name}");
            assert_eq!(direct.batch_digest(), normal.batch_digest(), "{case_name}");
            direct.finish_point_frame_in_place(&mut direct_frame)?;
            assert_eq!(direct_frame.as_slice(), expected.as_slice(), "{case_name}");
            direct.disarm_after_durable();
            normal.disarm_after_durable();
        }
        Ok(())
    }

    #[test]
    fn direct_point_frame_finalization_failure_poisons_admission() -> Result<()> {
        let batch = WalBatch {
            commit_ts: 17,
            recorded_at: RecordedAt {
                secs: 123,
                nanos: 456,
            },
            entries: vec![WalEntry::Put {
                key: b"point".to_vec(),
                value: vec![crate::vlog::KvKind::Inline as u8, 0x5a],
            }],
        };
        let prepared =
            PreparedWalV8Batch::<TestPreparationReservation>::preflight_with_write_class(
                &batch,
                crate::pitr::LIVE_WAL_V5_LIMITS,
                WalV8WriteClass::Point,
                |bytes| Ok(TestPreparationReservation { _bytes: bytes }),
            )?;
        let mut publisher = TestPublisher::new(WAL_V8_DATA_START);
        publisher.assignment.commit_ts = batch.commit_ts;
        publisher.assignment.recorded_at = batch.recorded_at;
        let mut direct_frame = [0_u8; codec::WAL_V8_FRAME_LEN];
        let mut encoded = prepared
            .admit_with_metadata(batch.commit_ts, batch.recorded_at, &publisher)?
            .encode_point_single_frame_logical_into(&mut direct_frame)?;
        let mut undersized_frame = vec![0_u8; codec::WAL_V8_FRAME_LEN - 1];

        assert!(
            encoded
                .finish_point_frame_in_place(&mut undersized_frame)
                .is_err()
        );
        assert!(publisher.is_poisoned());

        Ok(())
    }

    #[test]
    fn direct_point_frame_respects_exact_payload_boundary() -> Result<()> {
        let capacity = codec::WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY;
        let exact_value_bytes = (0..capacity)
            .find(|value_bytes| {
                let mut value = vec![0x5a; value_bytes + 1];
                value[0] = crate::vlog::KvKind::Inline as u8;
                let batch = WalBatch {
                    commit_ts: 17,
                    recorded_at: RecordedAt {
                        secs: 123,
                        nanos: 456,
                    },
                    entries: vec![WalEntry::Put {
                        key: b"point".to_vec(),
                        value,
                    }],
                };
                PreparedWalV8Batch::<TestPreparationReservation>::preflight_with_write_class(
                    &batch,
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                    WalV8WriteClass::Point,
                    |bytes| Ok(TestPreparationReservation { _bytes: bytes }),
                )
                .is_ok_and(|prepared| prepared.logical_batch_bytes() == capacity)
            })
            .context("could not construct an exact DATA fragment payload boundary")?;

        let make_batch = |value_bytes: usize| {
            let mut value = vec![0x5a; value_bytes + 1];
            value[0] = crate::vlog::KvKind::Inline as u8;
            WalBatch {
                commit_ts: 17,
                recorded_at: RecordedAt {
                    secs: 123,
                    nanos: 456,
                },
                entries: vec![WalEntry::Put {
                    key: b"point".to_vec(),
                    value,
                }],
            }
        };
        let exact = make_batch(exact_value_bytes);
        let exact_prepared =
            PreparedWalV8Batch::<TestPreparationReservation>::preflight_with_write_class(
                &exact,
                crate::pitr::LIVE_WAL_V5_LIMITS,
                WalV8WriteClass::Point,
                |bytes| Ok(TestPreparationReservation { _bytes: bytes }),
            )?;
        assert_eq!(exact_prepared.logical_batch_bytes(), capacity);
        assert_eq!(exact_prepared.fragment_count(), 1);
        let mut publisher = TestPublisher::new(WAL_V8_DATA_START);
        publisher.assignment.commit_ts = exact.commit_ts;
        publisher.assignment.recorded_at = exact.recorded_at;
        assert!(
            exact_prepared
                .admit_with_metadata(exact.commit_ts, exact.recorded_at, &publisher)?
                .can_encode_point_single_frame()
        );

        let over = make_batch(exact_value_bytes + 1);
        let over_prepared =
            PreparedWalV8Batch::<TestPreparationReservation>::preflight_with_write_class(
                &over,
                crate::pitr::LIVE_WAL_V5_LIMITS,
                WalV8WriteClass::Point,
                |bytes| Ok(TestPreparationReservation { _bytes: bytes }),
            )?;
        assert_eq!(over_prepared.logical_batch_bytes(), capacity + 1);
        assert_eq!(over_prepared.fragment_count(), 2);
        let mut publisher = TestPublisher::new(WAL_V8_DATA_START);
        publisher.assignment.commit_ts = over.commit_ts;
        publisher.assignment.recorded_at = over.recorded_at;
        assert!(
            !over_prepared
                .admit_with_metadata(over.commit_ts, over.recorded_at, &publisher)?
                .can_encode_point_single_frame()
        );

        Ok(())
    }

    #[test]
    fn multi_frame_point_cannot_use_direct_encoder() -> Result<()> {
        let batch = WalBatch {
            commit_ts: 3,
            recorded_at: RecordedAt { secs: 0, nanos: 0 },
            entries: vec![crate::pitr::WalEntry::Put {
                key: b"k".to_vec(),
                value: vec![0x42; 5000],
            }],
        };
        let prepared =
            PreparedWalV8Batch::<TestPreparationReservation>::preflight_with_write_class(
                &batch,
                crate::pitr::LIVE_WAL_V5_LIMITS,
                WalV8WriteClass::Point,
                |bytes| Ok(TestPreparationReservation { _bytes: bytes }),
            )?;
        let mut publisher = TestPublisher::new(WAL_V8_DATA_START);
        publisher.assignment.commit_ts = batch.commit_ts;
        publisher.assignment.recorded_at = batch.recorded_at;
        let admitted =
            prepared.admit_with_metadata(batch.commit_ts, batch.recorded_at, &publisher)?;
        assert!(!admitted.can_encode_point_single_frame());
        let mut encoded = admitted.encode()?;
        encoded.disarm_after_durable();
        Ok(())
    }

    #[test]
    fn invalid_sequencer_metadata_is_rejected_before_publication() -> Result<()> {
        let batch = batch(16);
        let publisher = TestPublisher::new(WAL_V8_DATA_START);
        assert!(
            preflight(&batch)?
                .admit_with_metadata(0, batch.recorded_at, &publisher)
                .is_err()
        );
        assert!(
            preflight(&batch)?
                .admit_with_metadata(
                    batch.commit_ts,
                    RecordedAt {
                        secs: batch.recorded_at.secs,
                        nanos: 1_000_000_000,
                    },
                    &publisher,
                )
                .is_err()
        );
        assert!(publisher.group_window().is_empty());
        assert!(publisher.plans.lock().is_empty());

        Ok(())
    }

    #[test]
    fn canonical_bytes_crc_and_entry_digest_share_one_encoding_pass() -> Result<()> {
        let batch = batch(32);
        let preparation_bytes =
            PreparedWalV8Batch::<TestPreparationReservation>::preparation_buffer_bytes(
                &batch,
                crate::pitr::LIVE_WAL_V5_LIMITS,
            )?;
        let mut reserved_bytes = None;
        let prepared = PreparedWalV8Batch::<TestPreparationReservation>::preflight(
            &batch,
            crate::pitr::LIVE_WAL_V5_LIMITS,
            |bytes| {
                reserved_bytes = Some(bytes);

                Ok(TestPreparationReservation { _bytes: bytes })
            },
        )?;
        assert_eq!(reserved_bytes, Some(preparation_bytes));
        let publisher = TestPublisher::new(WAL_V8_DATA_START);
        let plan_expected = WalV8AdmissionPlan {
            commit_ts: batch.commit_ts,
            recorded_at: batch.recorded_at,
            write_class: WalV8WriteClass::Batch,
            logical_batch_bytes: prepared.logical_batch_bytes(),
            #[cfg(feature = "bench")]
            operation_count: prepared.operation_count,
            fragment_count: prepared.fragment_count(),
            frame_buffer_bytes: prepared.frame_buffer_bytes(),
            holds_preparation_bytes: preparation_bytes > 0,
        };
        let admitted = prepared.admit(&publisher)?;
        assert_eq!(publisher.group_window(), vec![3]);
        assert_eq!(publisher.plans.lock().as_slice(), &[plan_expected]);
        let mut encoded = admitted.encode()?;

        let v7 = prepare_v7_logical_batch(&batch, crate::pitr::LIVE_WAL_V5_LIMITS)?
            .encode_entry_stream()?
            .into_logical_batch(3, batch.commit_ts, batch.recorded_at)?;
        let logical_bytes = encoded.logical_bytes()?;
        let entry_stream = &logical_bytes[codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN..];
        assert_eq!(entry_stream, &v7.as_bytes()[48..]);

        let header: [u8; codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN] =
            logical_bytes[..codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN].try_into()?;
        let decoded = WalV8LogicalBatchHeader::decode(
            &header,
            entry_stream,
            3,
            u64::try_from(logical_bytes.len())?,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )?;
        assert_eq!(
            u32::from_be_bytes(header[36..40].try_into()?),
            crc32fast::hash(entry_stream)
        );
        let mut expected_entry_hasher =
            digest::WalV8EntryHasher::new(u64::try_from(entry_stream.len())?);
        expected_entry_hasher.update(entry_stream)?;
        assert_eq!(encoded.entry_digest(), &expected_entry_hasher.finish()?);
        assert_eq!(
            decode_wal_entry_stream(
                decoded.commit_ts,
                RecordedAt {
                    secs: decoded.recorded_at_secs,
                    nanos: decoded.recorded_at_nanos,
                },
                decoded.entry_count,
                entry_stream,
                crate::pitr::LIVE_WAL_V5_LIMITS,
            )?,
            WalBatch {
                commit_ts: batch.commit_ts,
                recorded_at: batch.recorded_at,
                entries: vec![
                    WalEntry::PointDelete {
                        key: b"duplicate".to_vec(),
                    },
                    WalEntry::Put {
                        key: b"k".to_vec(),
                        value: vec![0x5a; 32],
                    },
                    WalEntry::RangeDelete {
                        start: b"a".to_vec(),
                        end: b"z".to_vec(),
                    },
                ],
            }
        );
        assert_eq!(
            encoded.batch_digest(),
            &digest::batch_digest(&header, encoded.entry_digest())
        );
        encoded.disarm_after_durable();
        assert!(!publisher.is_poisoned());

        Ok(())
    }

    #[test]
    fn digest_is_ready_before_frames_and_frames_round_trip_at_fragment_boundaries() -> Result<()> {
        for value_len in [3945, 3946, 7953, 7954] {
            let mut encoded = prepare_and_encode(&batch(value_len))?;
            let digest_ready = encoded.digest_ready()?;
            assert_eq!(digest_ready.segment_incarnation, [0x33; 16]);
            assert_eq!(digest_ready.segment_ticket, 3);
            assert_eq!(
                digest_ready.logical_batch_bytes,
                u64::try_from(encoded.logical_bytes()?.len())?
            );
            assert_eq!(digest_ready.batch_digest, *encoded.batch_digest());

            let mut frame_output = vec![0xa5; encoded.frame_buffer_bytes() + 19];
            assert_eq!(
                encoded.encode_data_frames_into(&mut frame_output)?,
                encoded.frame_buffer_bytes()
            );
            assert!(
                frame_output[encoded.frame_buffer_bytes()..]
                    .iter()
                    .all(|byte| *byte == 0xa5)
            );
            let (frames, remainder) = frame_output[..encoded.frame_buffer_bytes()]
                .as_chunks::<{ codec::WAL_V8_FRAME_LEN }>();
            assert!(remainder.is_empty());

            let mut logical = Vec::new();
            for (index, frame) in frames.iter().enumerate() {
                let offset =
                    WAL_V8_DATA_START + u64::try_from(index)? * codec::WAL_V8_FRAME_LEN as u64;
                let payload_start = index
                    .checked_mul(codec::WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY)
                    .context("test DATA payload offset overflows")?;
                let payload_end = payload_start
                    .checked_add(codec::WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY)
                    .context("test DATA payload end overflows")?
                    .min(encoded.logical_bytes()?.len());
                let payload = &encoded.logical_bytes()?[payload_start..payload_end];
                let expected_fragment = codec::WalV8DataFragmentHeader {
                    segment_ticket: encoded.assignment.segment_ticket,
                    fragment_index: u32::try_from(index)?,
                    fragment_count: encoded.fragment_count,
                    batch_bytes: u64::try_from(encoded.logical_bytes()?.len())?,
                };
                let expected_body = expected_fragment.encode_body(payload)?;
                let expected_frame = codec::encode_data_frame(
                    encoded.assignment.physical_header_digest,
                    encoded.assignment.initial_prefix_digest,
                    offset,
                    &expected_body,
                )?;
                assert_eq!(frame, &expected_frame);

                let decoded: DecodedWalV8Frame =
                    decode_frame_structural(frame, offset, &[0x11; 32], &[0x22; 32])?;
                assert_eq!(decoded.kind, WalV8FrameKind::Data);
                let (fragment, payload) =
                    codec::WalV8DataFragmentHeader::decode_body(&decoded.body)?;
                assert_eq!(fragment.segment_ticket, 3);
                assert_eq!(usize::try_from(fragment.fragment_index)?, index);
                assert_eq!(usize::try_from(fragment.fragment_count)?, frames.len());
                assert_eq!(
                    fragment.batch_bytes,
                    u64::try_from(encoded.logical_bytes()?.len())?
                );
                logical.extend_from_slice(payload);
            }
            assert_eq!(logical, encoded.logical_bytes()?);
            encoded.disarm_after_durable();
        }

        Ok(())
    }

    #[test]
    fn invalid_published_assignment_poisons_its_ticket() -> Result<()> {
        let batch = batch(1);
        for first_data_offset in [
            0,
            WAL_V8_HEADER_LEN as u64,
            WAL_V8_DATA_START + 1,
            u64::MAX - 4095,
        ] {
            let publisher = TestPublisher::new(first_data_offset);
            assert!(preflight(&batch)?.admit(&publisher).is_err());
            assert_eq!(publisher.group_window(), vec![3]);
            assert!(publisher.is_poisoned());
        }

        Ok(())
    }

    #[test]
    fn dropping_a_preparing_ticket_trips_its_poison_guard() -> Result<()> {
        let publisher = TestPublisher::new(WAL_V8_DATA_START);
        let batch = batch(1);
        let admitted = preflight(&batch)?.admit(&publisher)?;
        assert_eq!(publisher.group_window(), vec![3]);
        assert!(!publisher.is_poisoned());

        drop(admitted);
        assert!(publisher.is_poisoned());

        Ok(())
    }

    #[test]
    fn frame_preparation_failure_poisons_the_admitted_ticket() -> Result<()> {
        let batch = batch(1);
        let publisher = TestPublisher::new(WAL_V8_DATA_START);
        let mut encoded = preflight(&batch)?.admit(&publisher)?.encode()?;

        assert!(encoded.encode_data_frames_into(&mut []).is_err());
        assert!(publisher.is_poisoned());

        Ok(())
    }

    #[test]
    fn durability_guard_preserves_ticket_and_poison_on_drop_until_disarmed() -> Result<()> {
        let batch = batch(1);
        let mut publisher = TestPublisher::new(WAL_V8_DATA_START);
        publisher.assignment.segment_ticket = 17;
        publisher.assignment.commit_ts = batch.commit_ts;
        publisher.assignment.recorded_at = batch.recorded_at;
        let encoded = preflight(&batch)?
            .admit_with_metadata(batch.commit_ts, batch.recorded_at, &publisher)?
            .encode()?;
        let mut guard = encoded.into_durability_guard();
        assert_eq!(guard.segment_ticket(), 17);
        assert!(!publisher.is_poisoned());

        guard.disarm_after_durable();
        drop(guard);
        assert!(!publisher.is_poisoned());

        let publisher_drop = TestPublisher::new(WAL_V8_DATA_START);
        let encoded_drop = preflight(&batch)?.admit(&publisher_drop)?.encode()?;
        let guard_drop = encoded_drop.into_durability_guard();
        drop(guard_drop);
        assert!(publisher_drop.is_poisoned());

        Ok(())
    }

    #[test]
    fn point_put_reserved_bytes_matches_preflight_exact_bytes() -> Result<()> {
        for (key_len, val_len) in [(0, 0), (16, 64), (32, 4096), (64, 16384)] {
            let key = vec![b'k'; key_len];
            let mut prefixed = Vec::with_capacity(1 + val_len);
            prefixed.push(1);
            prefixed.resize(1 + val_len, b'v');
            let wal_batch = WalBatch {
                commit_ts: 1,
                recorded_at: RecordedAt { secs: 0, nanos: 0 },
                entries: vec![WalEntry::Put {
                    key,
                    value: prefixed,
                }],
            };
            let prepared = PreparedWalV8Batch::preflight_with_write_class(
                &wal_batch,
                crate::pitr::LIVE_WAL_V5_LIMITS,
                WalV8WriteClass::Point,
                |_| Ok(()),
            )?;
            let expected =
                u64::try_from(prepared.logical_batch_bytes() + prepared.frame_buffer_bytes())?;
            let actual = PreparedWalV8Batch::<()>::point_put_reserved_bytes(key_len, val_len)?;
            assert_eq!(actual, expected, "mismatch for ({key_len}, {val_len})");
        }
        Ok(())
    }

    #[test]
    fn take_logical_bytes_preserves_digest_ready_and_rejects_double_take() -> Result<()> {
        let b = batch(7);
        let publisher = TestPublisher::new(WAL_V8_DATA_START);
        let mut encoded = preflight(&b)?.admit(&publisher)?.encode()?;
        let expected_bytes = encoded.logical_bytes()?.to_vec();
        let expected_digest = encoded.digest_ready()?;

        let taken = encoded.take_logical_bytes()?;
        assert_eq!(taken, expected_bytes);
        assert_eq!(encoded.digest_ready()?, expected_digest);
        assert!(!publisher.is_poisoned());
        assert!(encoded.logical_bytes().is_err());

        // Second take must fail closed and poison the guard.
        assert!(encoded.take_logical_bytes().is_err());
        assert!(publisher.is_poisoned());
        Ok(())
    }
}
