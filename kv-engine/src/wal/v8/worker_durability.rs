//! Worker-owned V8 durability state and shadow validation (RFC 034 U4.1a).

use std::collections::{BTreeSet, VecDeque};
use std::ops::Range;

use anyhow::{Context, Result, ensure};

use super::digest::{self, WalV8Digest};
use super::parallel::{TicketCellIdentity, WalV8ParallelCoordinator};
use super::prepare::{WalV8BatchAssignment, WalV8WriteClass};

/// Immutable validated ready-prefix descriptor produced by `IoWorker` for
/// `FRONTIER` reservation and durable publication (RFC 034 U4.1b+).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ValidatedReadyPrefix {
    pub(crate) segment_incarnation: [u8; 16],
    pub(crate) ticket_start: u64,
    pub(crate) ticket_end: u64,
    pub(crate) prefix_digest: WalV8Digest,
    pub(crate) tail_assignment: WalV8BatchAssignment,
    pub(crate) tail_frame_buffer_bytes: usize,
    pub(crate) reserved_bytes: u64,
    pub(crate) data_bytes: u64,
    pub(crate) batch_ticket_count: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ReadyTicketAccounting {
    ticket: u64,
    reserved_bytes: u64,
    frame_buffer_bytes: usize,
    is_batch: bool,
}

/// Worker-owned durability state tracking ordered BLAKE3 digest folding,
/// `DATA` completion, and the contiguous ready prefix without locking
/// `CoordinatorState`.
pub(crate) struct WorkerLocalDurabilityState {
    segment_incarnation: [u8; 16],
    durable_ticket_end: u64,
    durable_prefix_digest: WalV8Digest,
    folded_ticket_end: u64,
    folded_prefix_digest: WalV8Digest,
    folded_digests: VecDeque<WalV8Digest>,
    ready_ticket_end: u64,
    ready_tickets: VecDeque<ReadyTicketAccounting>,
    ready_reserved_bytes: u64,
    ready_data_bytes: u64,
    ready_batch_ticket_count: usize,
    ready_tail: Option<(WalV8BatchAssignment, usize)>,
    completed_data_tickets: BTreeSet<u64>,
    poisoned: bool,
}

impl WorkerLocalDurabilityState {
    pub(crate) fn new(
        segment_incarnation: [u8; 16],
        durable_ticket_end: u64,
        durable_prefix_digest: WalV8Digest,
    ) -> Self {
        Self {
            segment_incarnation,
            durable_ticket_end,
            durable_prefix_digest,
            folded_ticket_end: durable_ticket_end,
            folded_prefix_digest: durable_prefix_digest,
            folded_digests: VecDeque::new(),
            ready_ticket_end: durable_ticket_end,
            ready_tickets: VecDeque::new(),
            ready_reserved_bytes: 0,
            ready_data_bytes: 0,
            ready_batch_ticket_count: 0,
            ready_tail: None,
            completed_data_tickets: BTreeSet::new(),
            poisoned: false,
        }
    }

    pub(crate) fn durable_ticket_end(&self) -> u64 {
        self.durable_ticket_end
    }

    pub(crate) fn durable_prefix_digest(&self) -> WalV8Digest {
        self.durable_prefix_digest
    }

    pub(crate) fn folded_ticket_end(&self) -> u64 {
        self.folded_ticket_end
    }

    pub(crate) fn folded_prefix_digest(&self) -> WalV8Digest {
        self.folded_prefix_digest
    }

    pub(crate) fn ready_ticket_end(&self) -> u64 {
        self.ready_ticket_end
    }

    pub(crate) fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Record completed `DATA` tickets from an `io_uring` `DATA` CQE group.
    pub(crate) fn on_data_group_completed(&mut self, tickets: Range<u64>) -> Result<()> {
        ensure!(!self.poisoned, "worker-local durability state is poisoned");
        ensure!(
            tickets.start < tickets.end,
            "worker-local DATA completion group range is empty or backwards"
        );
        for ticket in tickets {
            if ticket >= self.ready_ticket_end {
                self.completed_data_tickets.insert(ticket);
            }
        }
        Ok(())
    }

    /// Pull newly encoded digests and `frames_ready` flags from `TicketProgressRing`,
    /// folding digests in strict ticket order and advancing `ready_ticket_end`.
    pub(crate) fn advance_from_coordinator_ring(
        &mut self,
        coordinator: &WalV8ParallelCoordinator,
    ) -> Result<()> {
        ensure!(!self.poisoned, "worker-local durability state is poisoned");
        ensure!(
            coordinator.segment_incarnation() == self.segment_incarnation,
            "worker-local durability state does not match coordinator segment incarnation"
        );

        // 1. Fold contiguous producer digests in strict ticket order.
        loop {
            let ticket = self.folded_ticket_end;
            let Some(payload) = coordinator.try_read_progress_ring_admitted(ticket)? else {
                break;
            };
            let Some(digest_ready) = payload.digest_ready else {
                break;
            };
            ensure!(
                payload.identity
                    == Some(TicketCellIdentity {
                        segment_incarnation: self.segment_incarnation,
                        ticket,
                    }),
                "worker-local digest fold encountered mismatched cell identity"
            );
            ensure!(
                digest_ready.segment_incarnation == self.segment_incarnation
                    && digest_ready.segment_ticket == ticket
                    && payload.logical_batch_bytes == Some(digest_ready.logical_batch_bytes),
                "worker-local digest fold encountered invalid digest metadata"
            );
            let next_prefix = digest::advance_prefix(
                &self.folded_prefix_digest,
                ticket,
                digest_ready.logical_batch_bytes,
                &digest_ready.batch_digest,
            );
            let next_ticket = ticket
                .checked_add(1)
                .context("worker-local folded ticket end overflows")?;
            self.folded_digests.push_back(next_prefix);
            self.folded_prefix_digest = next_prefix;
            self.folded_ticket_end = next_ticket;
        }

        // 2. Advance `ready_ticket_end` across tickets that are folded, `frames_ready`, and
        //    `DATA`-complete.
        while self.ready_ticket_end < self.folded_ticket_end {
            let ticket = self.ready_ticket_end;
            if !self.completed_data_tickets.contains(&ticket) {
                break;
            }
            let Some(payload) = coordinator.try_read_progress_ring_admitted(ticket)? else {
                break;
            };
            if !payload.frames_ready {
                break;
            }
            let assignment = payload
                .assignment
                .context("worker-local ready ticket missing WalV8BatchAssignment")?;
            let write_class = payload
                .write_class
                .context("worker-local ready ticket missing WalV8WriteClass")?;
            ensure!(
                assignment.segment_incarnation == self.segment_incarnation
                    && assignment.segment_ticket == ticket,
                "worker-local ready ticket assignment mismatches ticket"
            );
            self.completed_data_tickets.remove(&ticket);

            let is_batch = write_class == WalV8WriteClass::Batch;
            self.ready_reserved_bytes = self
                .ready_reserved_bytes
                .checked_add(payload.reserved_bytes)
                .context("worker-local ready reserved bytes overflow")?;
            let frame_bytes_u64 = u64::try_from(payload.frame_buffer_bytes)
                .context("worker-local frame buffer bytes exceed u64")?;
            self.ready_data_bytes = self
                .ready_data_bytes
                .checked_add(frame_bytes_u64)
                .context("worker-local ready data bytes overflow")?;
            if is_batch {
                self.ready_batch_ticket_count = self
                    .ready_batch_ticket_count
                    .checked_add(1)
                    .context("worker-local batch ticket count overflows")?;
            }
            self.ready_tickets.push_back(ReadyTicketAccounting {
                ticket,
                reserved_bytes: payload.reserved_bytes,
                frame_buffer_bytes: payload.frame_buffer_bytes,
                is_batch,
            });
            self.ready_tail = Some((assignment, payload.frame_buffer_bytes));
            self.ready_ticket_end = ticket
                .checked_add(1)
                .context("worker-local ready ticket end overflows")?;
        }

        Ok(())
    }

    /// Return an immutable `ValidatedReadyPrefix` covering `[durable_ticket_end,
    /// ready_ticket_end)`.
    pub(crate) fn validated_ready_prefix(&self) -> Option<ValidatedReadyPrefix> {
        if self.poisoned || self.ready_ticket_end <= self.durable_ticket_end {
            return None;
        }
        let count = usize::try_from(self.ready_ticket_end - self.durable_ticket_end).ok()?;
        if count == 0 || count > self.folded_digests.len() || count != self.ready_tickets.len() {
            return None;
        }
        let prefix_digest = *self.folded_digests.get(count - 1)?;
        let (tail_assignment, tail_frame_buffer_bytes) = self.ready_tail?;
        Some(ValidatedReadyPrefix {
            segment_incarnation: self.segment_incarnation,
            ticket_start: self.durable_ticket_end,
            ticket_end: self.ready_ticket_end,
            prefix_digest,
            tail_assignment,
            tail_frame_buffer_bytes,
            reserved_bytes: self.ready_reserved_bytes,
            data_bytes: self.ready_data_bytes,
            batch_ticket_count: self.ready_batch_ticket_count,
        })
    }

    /// Retire `[durable_ticket_end, new_durable_ticket_end)` after `Fsync` publication.
    pub(crate) fn on_durable_published(
        &mut self,
        new_durable_ticket_end: u64,
        expected_prefix_digest: WalV8Digest,
    ) -> Result<()> {
        ensure!(!self.poisoned, "worker-local durability state is poisoned");
        ensure!(
            new_durable_ticket_end > self.durable_ticket_end
                && new_durable_ticket_end <= self.ready_ticket_end,
            "worker-local durable publication range is out of bounds"
        );
        let count = usize::try_from(new_durable_ticket_end - self.durable_ticket_end)
            .context("worker-local durable publication count exceeds usize")?;
        ensure!(
            count <= self.folded_digests.len() && count <= self.ready_tickets.len(),
            "worker-local durable publication exceeds tracked prefix"
        );
        let published_digest = *self
            .folded_digests
            .get(count - 1)
            .context("worker-local published prefix digest missing")?;
        ensure!(
            published_digest == expected_prefix_digest,
            "worker-local published prefix digest mismatches reservation"
        );

        for _ in 0..count {
            let _ = self.folded_digests.pop_front();
            if let Some(retired) = self.ready_tickets.pop_front() {
                self.ready_reserved_bytes = self
                    .ready_reserved_bytes
                    .checked_sub(retired.reserved_bytes)
                    .context("worker-local ready reserved bytes underflow")?;
                let frame_bytes_u64 = u64::try_from(retired.frame_buffer_bytes)
                    .context("worker-local frame buffer bytes exceed u64")?;
                self.ready_data_bytes = self
                    .ready_data_bytes
                    .checked_sub(frame_bytes_u64)
                    .context("worker-local ready data bytes underflow")?;
                if retired.is_batch {
                    self.ready_batch_ticket_count = self
                        .ready_batch_ticket_count
                        .checked_sub(1)
                        .context("worker-local batch ticket count underflow")?;
                }
            }
        }

        self.durable_ticket_end = new_durable_ticket_end;
        self.durable_prefix_digest = expected_prefix_digest;
        if self.ready_ticket_end == self.durable_ticket_end {
            self.ready_tail = None;
        }
        Ok(())
    }

    pub(crate) fn poison(&mut self) {
        self.poisoned = true;
        self.completed_data_tickets.clear();
        self.folded_digests.clear();
        self.ready_tickets.clear();
        self.ready_reserved_bytes = 0;
        self.ready_data_bytes = 0;
        self.ready_batch_ticket_count = 0;
        self.ready_tail = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pitr::{ArchiveEpochId, ChainAnchor, SegmentId, TimelineId, WalBatch, WalEntry};
    use crate::wal::v8::WAL_V8_HEADER_LEN;
    use crate::wal::v8::codec::{WAL_V8_FRAME_LEN, WalV8Header};
    use crate::wal::v8::parallel::{
        WalV8ParallelAdmissionGuard, WalV8ParallelConfig, WalV8ProgressMode,
    };
    use crate::wal::v8::prepare::{EncodedWalV8Batch, PreparedWalV8Batch};

    fn test_header(segment_id: u64, incarnation_byte: u8) -> WalV8Header {
        let archive_epoch_id = ArchiveEpochId([0x22; 16]);
        WalV8Header {
            timeline_id: TimelineId([0x11; 16]),
            archive_epoch_id,
            segment_id: SegmentId(segment_id),
            predecessor: ChainAnchor::Genesis { archive_epoch_id },
            incarnation: [incarnation_byte; 16],
        }
    }

    fn coordinator_cursor(
        max_inflight_tickets: usize,
        initial_ticket: u64,
        header: WalV8Header,
    ) -> Result<WalV8ParallelCoordinator> {
        let durable_prefix_digest = header.initial_prefix_digest()?;
        WalV8ParallelCoordinator::new(
            header,
            WalV8ParallelConfig {
                next_ticket: initial_ticket,
                next_data_offset: (WAL_V8_HEADER_LEN + WAL_V8_FRAME_LEN) as u64,
                last_commit_ts: 0,
                last_recorded_at: None,
                durable_prefix_digest,
                max_inflight_tickets,
                max_inflight_bytes: 512 * 1024,
                max_file_size: 1024 * 1024,
                progress_mode: WalV8ProgressMode::Cursor,
            },
        )
    }

    fn test_batch(seq: u64) -> WalBatch {
        WalBatch {
            commit_ts: seq * 10,
            recorded_at: crate::pitr::RecordedAt {
                secs: (seq * 10) as i64,
                nanos: 0,
            },
            entries: vec![WalEntry::Put {
                key: format!("k{seq}").into_bytes(),
                value: format!("val-{seq}").into_bytes(),
            }],
        }
    }

    fn admit_and_encode(
        batch: &WalBatch,
        coordinator: &WalV8ParallelCoordinator,
    ) -> Result<EncodedWalV8Batch<WalV8ParallelAdmissionGuard>> {
        let prepared = PreparedWalV8Batch::<()>::preflight(
            batch,
            crate::pitr::LIVE_WAL_V5_LIMITS,
            |_| Ok(()),
        )?;
        let admitted = prepared.admit(coordinator)?;
        admitted.encode()
    }

    fn publish_ready_ticket(
        coordinator: &WalV8ParallelCoordinator,
        encoded: &EncodedWalV8Batch<WalV8ParallelAdmissionGuard>,
    ) -> Result<()> {
        let digest = encoded.digest_ready()?;
        let _ = coordinator.publish_digest_and_frames_ready_before_data(digest, false)?;
        Ok(())
    }

    fn assert_shadow_matches(
        local: &WorkerLocalDurabilityState,
        coordinator: &WalV8ParallelCoordinator,
    ) {
        let snap = coordinator.shadow_durability_snapshot_for_test();
        assert_eq!(local.durable_ticket_end(), snap.durable_ticket_end);
        assert_eq!(local.durable_prefix_digest(), snap.durable_prefix_digest);
        assert_eq!(local.folded_ticket_end(), snap.folded_ticket_end);
        assert_eq!(local.folded_prefix_digest(), snap.folded_prefix_digest);
        assert_eq!(local.ready_ticket_end(), snap.ready_ticket_end);
        assert_eq!(local.is_poisoned(), snap.poisoned);

        if local.is_poisoned() {
            assert!(local.validated_ready_prefix().is_none());
            return;
        }
        match local.validated_ready_prefix() {
            None => {
                assert_eq!(snap.ready_ticket_end, snap.durable_ticket_end);
            }
            Some(prefix) => {
                assert_eq!(
                    prefix.segment_incarnation,
                    coordinator.segment_incarnation()
                );
                assert_eq!(prefix.ticket_start, snap.durable_ticket_end);
                assert_eq!(prefix.ticket_end, snap.ready_ticket_end);
                assert_eq!(Some(prefix.prefix_digest), snap.ready_prefix_digest);
                assert_eq!(Some(prefix.tail_assignment), snap.ready_tail_assignment);
                assert_eq!(
                    Some(prefix.tail_frame_buffer_bytes),
                    snap.ready_tail_frame_buffer_bytes
                );
                assert_eq!(prefix.reserved_bytes, snap.ready_reserved_bytes);
                assert_eq!(prefix.data_bytes, snap.ready_data_bytes);
                assert_eq!(prefix.batch_ticket_count, snap.ready_batch_ticket_count);
            }
        }
    }

    #[test]
    fn u4_1a_out_of_order_data_completion_matches_coordinator() -> Result<()> {
        let coordinator = coordinator_cursor(8, 0, test_header(1, 0x44))?;
        let mut local = WorkerLocalDurabilityState::new(
            coordinator.segment_incarnation(),
            coordinator.durable_ticket_end(),
            coordinator.durable_prefix_digest(),
        );

        let mut guards = Vec::new();
        for seq in 1..=3_u64 {
            let b = test_batch(seq);
            let encoded = admit_and_encode(&b, &coordinator)?;
            publish_ready_ticket(&coordinator, &encoded)?;
            guards.push(encoded);
        }

        // Complete DATA out of order: ticket 2, then ticket 1, then ticket 0.
        local.on_data_group_completed(2..3)?;
        local.advance_from_coordinator_ring(&coordinator)?;
        let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&(2..3)))?;
        assert_eq!(local.ready_ticket_end(), 0);
        assert!(local.validated_ready_prefix().is_none());
        assert_shadow_matches(&local, &coordinator);

        local.on_data_group_completed(1..2)?;
        local.advance_from_coordinator_ring(&coordinator)?;
        let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&(1..2)))?;
        assert_eq!(local.ready_ticket_end(), 0);
        assert!(local.validated_ready_prefix().is_none());
        assert_shadow_matches(&local, &coordinator);

        local.on_data_group_completed(0..1)?;
        local.advance_from_coordinator_ring(&coordinator)?;
        let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&(0..1)))?;
        assert_eq!(local.ready_ticket_end(), 3);
        assert!(local.validated_ready_prefix().is_some());
        assert_shadow_matches(&local, &coordinator);
        for guard in guards {
            std::mem::forget(guard);
        }
        Ok(())
    }

    #[test]
    fn u4_1a_out_of_order_digest_fold_matches_coordinator() -> Result<()> {
        let coordinator = coordinator_cursor(8, 0, test_header(2, 0x55))?;
        let mut local = WorkerLocalDurabilityState::new(
            coordinator.segment_incarnation(),
            coordinator.durable_ticket_end(),
            coordinator.durable_prefix_digest(),
        );

        let mut encoded_tickets = Vec::new();
        for seq in 1..=3_u64 {
            let b = test_batch(seq);
            encoded_tickets.push(admit_and_encode(&b, &coordinator)?);
        }

        // Mark frames_ready on all 3 tickets, publish digests in reverse order
        // (2, 1), and complete DATA for 1..3 first; ticket 0's digest is still missing.
        for ticket in 0..3_u64 {
            let _ = coordinator.publish_progress_frames_ready(ticket)?;
        }
        let _ = coordinator.publish_progress_digest(encoded_tickets[2].digest_ready()?, true)?;
        let _ = coordinator.publish_progress_digest(encoded_tickets[1].digest_ready()?, true)?;
        local.on_data_group_completed(1..3)?;
        local.advance_from_coordinator_ring(&coordinator)?;
        let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&(1..3)))?;
        assert_eq!(local.folded_ticket_end(), 0);
        assert_eq!(local.ready_ticket_end(), 0);
        assert_shadow_matches(&local, &coordinator);

        // Now publish ticket 0's digest and complete DATA for 0..1:
        // all 3 tickets fold and become ready together.
        let _ = coordinator.publish_progress_digest(encoded_tickets[0].digest_ready()?, true)?;
        local.on_data_group_completed(0..1)?;
        local.advance_from_coordinator_ring(&coordinator)?;
        let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&(0..1)))?;
        assert_eq!(local.folded_ticket_end(), 3);
        assert_eq!(local.ready_ticket_end(), 3);
        assert_shadow_matches(&local, &coordinator);
        for guard in encoded_tickets {
            std::mem::forget(guard);
        }
        Ok(())
    }

    #[test]
    fn u4_1a_ring_wraparound_matches_coordinator_across_cycles() -> Result<()> {
        let coordinator = coordinator_cursor(2, 0, test_header(3, 0x66))?;
        let mut local = WorkerLocalDurabilityState::new(
            coordinator.segment_incarnation(),
            coordinator.durable_ticket_end(),
            coordinator.durable_prefix_digest(),
        );

        for cycle in 0..3_u64 {
            let mut batch_guards = Vec::new();
            for offset in 0..2_u64 {
                let seq = cycle * 2 + offset + 1;
                let b = test_batch(seq);
                let encoded = admit_and_encode(&b, &coordinator)?;
                publish_ready_ticket(&coordinator, &encoded)?;
                batch_guards.push(encoded);
            }

            let range = (cycle * 2)..(cycle * 2 + 2);
            local.on_data_group_completed(range.clone())?;
            local.advance_from_coordinator_ring(&coordinator)?;
            let _ = coordinator.try_apply_worker_data_groups(&[range])?;
            assert_shadow_matches(&local, &coordinator);

            let prefix = local
                .validated_ready_prefix()
                .expect("prefix must be ready for publication");
            let reservation = coordinator
                .try_reserve_frontier_with(prefix.ticket_end, |_| Ok(()))?
                .expect("reservation must succeed");
            assert_eq!(reservation.prefix_digest, prefix.prefix_digest);
            coordinator.publish_durable_frontier(reservation)?;
            local.on_durable_published(prefix.ticket_end, prefix.prefix_digest)?;
            let prefix_check = coordinator.poison_ticket_prefix_if_pending(prefix.ticket_end);
            for mut guard in batch_guards {
                guard.disarm_after_durable_prefix_check(&prefix_check);
            }
            assert_shadow_matches(&local, &coordinator);
        }
        Ok(())
    }

    #[test]
    fn u4_1a_rotation_isolates_incarnations() -> Result<()> {
        let coord_a = coordinator_cursor(4, 0, test_header(10, 0xaa))?;
        let mut local_a = WorkerLocalDurabilityState::new(
            coord_a.segment_incarnation(),
            coord_a.durable_ticket_end(),
            coord_a.durable_prefix_digest(),
        );

        let b1 = test_batch(1);
        let encoded_a = admit_and_encode(&b1, &coord_a)?;
        publish_ready_ticket(&coord_a, &encoded_a)?;
        local_a.on_data_group_completed(0..1)?;
        local_a.advance_from_coordinator_ring(&coord_a)?;
        let _ = coord_a.try_apply_worker_data_groups(std::slice::from_ref(&(0..1)))?;
        assert_shadow_matches(&local_a, &coord_a);
        std::mem::forget(encoded_a);

        // Rotate to segment 11 with a new incarnation.
        let coord_b = coordinator_cursor(4, 0, test_header(11, 0xbb))?;
        assert!(local_a.advance_from_coordinator_ring(&coord_b).is_err());

        let mut local_b = WorkerLocalDurabilityState::new(
            coord_b.segment_incarnation(),
            coord_b.durable_ticket_end(),
            coord_b.durable_prefix_digest(),
        );
        let b2 = test_batch(2);
        let encoded_b = admit_and_encode(&b2, &coord_b)?;
        publish_ready_ticket(&coord_b, &encoded_b)?;
        local_b.on_data_group_completed(0..1)?;
        local_b.advance_from_coordinator_ring(&coord_b)?;
        let _ = coord_b.try_apply_worker_data_groups(std::slice::from_ref(&(0..1)))?;
        assert_shadow_matches(&local_b, &coord_b);
        std::mem::forget(encoded_b);
        Ok(())
    }

    #[test]
    fn u4_1a_poison_clears_prefix_and_rejects_further_progress() -> Result<()> {
        let coordinator = coordinator_cursor(4, 0, test_header(12, 0xcc))?;
        let mut local = WorkerLocalDurabilityState::new(
            coordinator.segment_incarnation(),
            coordinator.durable_ticket_end(),
            coordinator.durable_prefix_digest(),
        );

        let b1 = test_batch(1);
        let encoded = admit_and_encode(&b1, &coordinator)?;
        publish_ready_ticket(&coordinator, &encoded)?;
        local.on_data_group_completed(0..1)?;
        local.advance_from_coordinator_ring(&coordinator)?;
        let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&(0..1)))?;
        assert!(local.validated_ready_prefix().is_some());

        coordinator.poison();
        local.poison();
        assert!(local.validated_ready_prefix().is_none());
        assert!(local.on_data_group_completed(1..2).is_err());
        assert!(local.advance_from_coordinator_ring(&coordinator).is_err());
        assert_shadow_matches(&local, &coordinator);
        std::mem::forget(encoded);
        Ok(())
    }
}
