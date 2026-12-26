//! Worker-owned V8 durability state and shadow validation (RFC 034 U4.1a).

#[cfg(feature = "bench")]
use crate::wal::worker_cpu as cpu;
use std::collections::VecDeque;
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
    assignment: WalV8BatchAssignment,
    reserved_bytes: u64,
    frame_buffer_bytes: usize,
    is_batch: bool,
}

#[cfg(feature = "bench")]
type TicketTimestampRing = Box<[Option<(u64, std::time::Instant)>]>;
#[cfg(feature = "bench")]
type ReadyTimestampRing = Box<[Option<(u64, std::time::Instant, Option<std::time::Instant>)>]>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) struct BoundedAdvanceOutcome {
    pub(crate) folded_tickets: usize,
    pub(crate) ready_tickets_advanced: usize,
    pub(crate) budget_exhausted: bool,
}

/// Worker-owned durability state tracking ordered BLAKE3 digest folding,
/// `DATA` completion, and the contiguous ready prefix without locking
/// `CoordinatorState`.
pub(crate) struct WorkerLocalDurabilityState {
    segment_incarnation: [u8; 16],
    durable_ticket_end: u64,
    durable_prefix_digest: WalV8Digest,
    reserved_ticket_end: u64,
    reserved_frontier_floor: u64,
    folded_ticket_end: u64,
    folded_prefix_digest: WalV8Digest,
    folded_digests: VecDeque<WalV8Digest>,
    ready_ticket_end: u64,
    ready_tickets: VecDeque<ReadyTicketAccounting>,
    ready_reserved_bytes: u64,
    ready_data_bytes: u64,
    ready_batch_ticket_count: usize,
    ready_tail: Option<(WalV8BatchAssignment, usize)>,
    last_frontier_ticket_end: u64,
    /// Fixed-capacity ticket-indexed completion ring (O(1), zero heap growth).
    completed_slots: Box<[Option<u64>]>,
    #[cfg(feature = "bench")]
    completed_observed_at: Option<TicketTimestampRing>,
    #[cfg(feature = "bench")]
    ready_observed_at: Option<ReadyTimestampRing>,
    poisoned: bool,
}

impl WorkerLocalDurabilityState {
    pub(crate) fn new(
        segment_incarnation: [u8; 16],
        durable_ticket_end: u64,
        durable_prefix_digest: WalV8Digest,
        max_inflight_tickets: usize,
    ) -> Self {
        let capacity = max_inflight_tickets.max(1);
        Self {
            segment_incarnation,
            durable_ticket_end,
            durable_prefix_digest,
            reserved_ticket_end: durable_ticket_end,
            reserved_frontier_floor: durable_ticket_end,
            folded_ticket_end: durable_ticket_end,
            folded_prefix_digest: durable_prefix_digest,
            folded_digests: VecDeque::with_capacity(capacity),
            ready_ticket_end: durable_ticket_end,
            ready_tickets: VecDeque::with_capacity(capacity),
            ready_reserved_bytes: 0,
            ready_data_bytes: 0,
            ready_batch_ticket_count: 0,
            ready_tail: None,
            last_frontier_ticket_end: durable_ticket_end,
            completed_slots: vec![None; capacity].into_boxed_slice(),
            #[cfg(feature = "bench")]
            completed_observed_at: None,
            #[cfg(feature = "bench")]
            ready_observed_at: None,
            poisoned: false,
        }
    }

    pub(crate) fn durable_ticket_end(&self) -> u64 {
        self.durable_ticket_end
    }

    pub(crate) fn durable_prefix_digest(&self) -> WalV8Digest {
        self.durable_prefix_digest
    }

    #[cfg(test)]
    pub(crate) fn reserved_ticket_end(&self) -> u64 {
        self.reserved_ticket_end
    }

    #[cfg(test)]
    pub(crate) fn reserved_frontier_floor(&self) -> u64 {
        self.reserved_frontier_floor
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

    fn slot_index(&self, ticket: u64) -> usize {
        (ticket as usize) % self.completed_slots.len()
    }

    fn is_data_complete(&self, ticket: u64) -> bool {
        let idx = self.slot_index(ticket);
        self.completed_slots[idx] == Some(ticket)
    }

    fn set_data_complete(&mut self, ticket: u64) {
        let idx = self.slot_index(ticket);
        self.completed_slots[idx] = Some(ticket);
    }

    fn clear_data_complete(&mut self, ticket: u64) {
        let idx = self.slot_index(ticket);
        if self.completed_slots[idx] == Some(ticket) {
            self.completed_slots[idx] = None;
        }
        #[cfg(feature = "bench")]
        if let Some(slots) = self.completed_observed_at.as_mut()
            && slots[idx].is_some_and(|(t, _)| t == ticket)
        {
            slots[idx] = None;
        }
        #[cfg(feature = "bench")]
        if let Some(slots) = self.ready_observed_at.as_mut()
            && slots[idx].is_some_and(|(t, _, _)| t == ticket)
        {
            slots[idx] = None;
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn cycle_t0_t1_timestamps(
        &self,
        ticket_start: u64,
        ticket_end: u64,
    ) -> (
        Option<std::time::Instant>,
        Option<std::time::Instant>,
        Option<std::time::Instant>,
        Option<std::time::Instant>,
    ) {
        let mut t0_first: Option<std::time::Instant> = None;
        let mut t0_last: Option<std::time::Instant> = None;
        let mut t0_ticket_start: Option<std::time::Instant> = None;
        if let Some(slots) = self.completed_observed_at.as_ref() {
            for ticket in ticket_start..ticket_end {
                let idx = self.slot_index(ticket);
                if let Some((t, ts)) = slots[idx]
                    && t == ticket
                {
                    if ticket == ticket_start {
                        t0_ticket_start = Some(ts);
                    }
                    t0_first = Some(t0_first.map_or(ts, |prev| prev.min(ts)));
                    t0_last = Some(t0_last.map_or(ts, |prev| prev.max(ts)));
                }
            }
        }
        let (t1_observed_ready, producer_inputs_ready_at) = self
            .ready_observed_at
            .as_ref()
            .and_then(|slots| {
                let idx = self.slot_index(ticket_start);
                slots[idx]
                    .and_then(|(t, obs, prod)| (t == ticket_start).then_some((Some(obs), prod)))
            })
            .unwrap_or((None, None));
        let t1_inputs_ready = match (t0_ticket_start, producer_inputs_ready_at) {
            (Some(t0), Some(prod)) => Some(t0.max(prod)),
            _ => None,
        };
        (t0_first, t0_last, t1_inputs_ready, t1_observed_ready)
    }

    /// Validate and record completed `DATA` tickets from an `io_uring` `DATA` CQE group.
    ///
    /// Mirrors `apply_data_group_completion_locked()` validation:
    /// - rejects empty/backwards ranges, retired tickets, and unadmitted tickets
    /// - validates `TicketCellIdentity` and `frames_ready` for every ticket in the group
    /// - accepts full-group duplicate completions idempotently, rejects partial duplicates
    /// - performs all validation before mutating local completion state.
    pub(crate) fn on_data_group_completed(
        &mut self,
        coordinator: &WalV8ParallelCoordinator,
        tickets: Range<u64>,
    ) -> Result<()> {
        self.on_data_group_completed_with_observed_at(
            coordinator,
            tickets,
            #[cfg(feature = "bench")]
            None,
        )
    }

    pub(crate) fn on_data_group_completed_with_observed_at(
        &mut self,
        coordinator: &WalV8ParallelCoordinator,
        tickets: Range<u64>,
        #[cfg(feature = "bench")] observed_at: Option<std::time::Instant>,
    ) -> Result<()> {
        ensure!(!self.poisoned, "worker-local durability state is poisoned");
        ensure!(
            coordinator.segment_incarnation() == self.segment_incarnation,
            "worker-local DATA completion does not match coordinator segment incarnation"
        );
        let ticket_count = tickets
            .end
            .checked_sub(tickets.start)
            .context("v8 DATA completion group has an invalid ticket range")?;
        let ticket_count = usize::try_from(ticket_count)
            .context("v8 DATA completion group exceeds addressable tickets")?;
        ensure!(ticket_count > 0, "v8 DATA completion group is empty");
        ensure!(
            tickets.start >= self.durable_ticket_end,
            "v8 DATA-completion group names an already-retired ticket"
        );
        let admitted_end = coordinator.admitted_ticket_end();
        ensure!(
            tickets.end <= admitted_end,
            "v8 DATA-completion group extends past admitted tickets"
        );
        let inflight_end = tickets.end.saturating_sub(self.durable_ticket_end);
        ensure!(
            usize::try_from(inflight_end).is_ok_and(|n| n <= self.completed_slots.len()),
            "v8 DATA-completion group exceeds completion ring capacity"
        );

        let mut all_complete = true;
        let mut any_complete = false;
        for ticket in tickets.clone() {
            let Some(payload) = coordinator.try_read_progress_ring_admitted(ticket)? else {
                anyhow::bail!("v8 DATA-completion group names an unknown or uninitialized ticket");
            };
            ensure!(
                payload.identity
                    == Some(TicketCellIdentity {
                        segment_incarnation: self.segment_incarnation,
                        ticket,
                    })
                    && payload.frames_ready,
                "v8 DATA-completion group does not match ready admitted tickets"
            );
            let complete = self.is_data_complete(ticket);
            all_complete &= complete;
            any_complete |= complete;
        }
        ensure!(
            all_complete || !any_complete,
            "v8 DATA-completion group partially duplicates prior completion"
        );
        if all_complete {
            return Ok(());
        }

        for ticket in tickets {
            self.set_data_complete(ticket);
            #[cfg(feature = "bench")]
            if let Some(ts) = observed_at {
                let idx = self.slot_index(ticket);
                let slots = self.completed_observed_at.get_or_insert_with(|| {
                    vec![None; self.completed_slots.len()].into_boxed_slice()
                });
                slots[idx] = Some((ticket, ts));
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
        self.advance_from_coordinator_ring_with_trace(
            coordinator,
            #[cfg(feature = "bench")]
            false,
        )
    }

    pub(crate) fn advance_from_coordinator_ring_with_trace(
        &mut self,
        coordinator: &WalV8ParallelCoordinator,
        #[cfg(feature = "bench")] capture_ready_timestamps: bool,
    ) -> Result<()> {
        let _ = self.advance_from_coordinator_ring_bounded(
            coordinator,
            #[cfg(feature = "bench")]
            capture_ready_timestamps,
            #[cfg(not(feature = "bench"))]
            false,
            usize::MAX,
        )?;
        Ok(())
    }

    pub(crate) fn advance_from_coordinator_ring_bounded(
        &mut self,
        coordinator: &WalV8ParallelCoordinator,
        #[cfg(feature = "bench")] capture_ready_timestamps: bool,
        #[cfg(not(feature = "bench"))] _capture_ready_timestamps: bool,
        max_steps: usize,
    ) -> Result<BoundedAdvanceOutcome> {
        ensure!(!self.poisoned, "worker-local durability state is poisoned");
        ensure!(
            coordinator.segment_incarnation() == self.segment_incarnation,
            "worker-local durability state does not match coordinator segment incarnation"
        );

        let mut outcome = BoundedAdvanceOutcome::default();
        if max_steps == 0 {
            return Ok(outcome);
        }
        let mut steps_used = 0usize;

        #[cfg(feature = "bench")]
        let _cpu_digest = cpu::enter(|s| &mut s.digest);
        // 1. Fold contiguous producer digests in strict ticket order.
        loop {
            let ticket = self.folded_ticket_end;
            let Some(payload) = coordinator.try_read_progress_ring_admitted(ticket)? else {
                break;
            };
            let Some(digest_ready) = payload.digest_ready else {
                break;
            };
            if steps_used >= max_steps {
                outcome.budget_exhausted = true;
                return Ok(outcome);
            }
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
            steps_used += 1;
            outcome.folded_tickets += 1;
        }

        #[cfg(feature = "bench")]
        drop(_cpu_digest);
        // 2. Advance `ready_ticket_end` across tickets that are folded, `frames_ready`, and
        //    `DATA`-complete.
        #[cfg(feature = "bench")]
        let mut batch_ready_now: Option<std::time::Instant> = None;
        while self.ready_ticket_end < self.folded_ticket_end {
            let ticket = self.ready_ticket_end;
            if !self.is_data_complete(ticket) {
                break;
            }
            let Some(payload) = coordinator.try_read_progress_ring_admitted(ticket)? else {
                break;
            };
            if !payload.frames_ready {
                break;
            }
            if steps_used >= max_steps {
                outcome.budget_exhausted = true;
                return Ok(outcome);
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
                assignment,
                reserved_bytes: payload.reserved_bytes,
                frame_buffer_bytes: payload.frame_buffer_bytes,
                is_batch,
            });
            self.ready_tail = Some((assignment, payload.frame_buffer_bytes));
            self.ready_ticket_end = ticket
                .checked_add(1)
                .context("worker-local ready ticket end overflows")?;
            #[cfg(feature = "bench")]
            if capture_ready_timestamps {
                let ready_now = *batch_ready_now.get_or_insert_with(std::time::Instant::now);
                let idx = self.slot_index(ticket);
                let slots = self.ready_observed_at.get_or_insert_with(|| {
                    vec![None; self.completed_slots.len()].into_boxed_slice()
                });
                slots[idx] = Some((ticket, ready_now, payload.producer_inputs_ready_at));
            }
            steps_used += 1;
            outcome.ready_tickets_advanced += 1;
        }

        Ok(outcome)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn ready_ticket_count(&self) -> u64 {
        self.ready_ticket_end
            .saturating_sub(self.durable_ticket_end)
    }

    /// Return the folded prefix digest at an exact ticket boundary `ticket_end`
    /// within `[durable_ticket_end, folded_ticket_end]`.
    pub(crate) fn folded_prefix_digest_at(&self, ticket_end: u64) -> Option<WalV8Digest> {
        if ticket_end == self.durable_ticket_end {
            return Some(self.durable_prefix_digest);
        }
        if ticket_end < self.durable_ticket_end || ticket_end > self.folded_ticket_end {
            return None;
        }
        let index = usize::try_from(ticket_end - self.durable_ticket_end - 1).ok()?;
        self.folded_digests.get(index).copied()
    }

    /// Return an immutable `ValidatedReadyPrefix` covering `[durable_ticket_end,
    /// ready_ticket_end)`.
    pub(crate) fn validated_ready_prefix(&self) -> Option<ValidatedReadyPrefix> {
        self.validated_ready_prefix_at(self.ready_ticket_end)
    }

    /// Return `validated_ready_prefix()` only when it covers `last_frontier_ticket_end`,
    /// preserving the physical boundary floor lock-free (RFC 034 U4.1b).
    #[allow(dead_code)]
    pub(crate) fn eligible_ready_prefix(&self) -> Option<ValidatedReadyPrefix> {
        self.validated_ready_prefix()
            .filter(|prefix| prefix.ticket_end >= self.last_frontier_ticket_end)
    }

    /// Return an immutable `ValidatedReadyPrefix` covering the unreserved ready
    /// interval `[reserved_ticket_end, ready_ticket_end)` only when
    /// `ticket_end >= reserved_frontier_floor` (RFC 036 U3c).
    #[allow(dead_code)]
    pub(crate) fn eligible_unreserved_prefix(&self) -> Option<ValidatedReadyPrefix> {
        self.validated_ready_interval(self.reserved_ticket_end, self.ready_ticket_end)
            .filter(|prefix| prefix.ticket_end >= self.reserved_frontier_floor)
    }

    /// Record a sequential `FRONTIER` reservation for `[ticket_start, ticket_end)`
    /// without retiring ticket resources or advancing `durable_ticket_end`.
    #[allow(dead_code)]
    pub(crate) fn on_frontier_reserved(
        &mut self,
        ticket_start: u64,
        ticket_end: u64,
        preceding_ticket_end: u64,
    ) -> Result<()> {
        ensure!(!self.poisoned, "worker-local durability state is poisoned");
        ensure!(
            ticket_start == self.reserved_ticket_end
                && ticket_end > self.reserved_ticket_end
                && ticket_end <= self.ready_ticket_end
                && ticket_end >= self.reserved_frontier_floor
                && preceding_ticket_end >= ticket_end,
            "worker-local FRONTIER reservation range is out of bounds"
        );
        self.reserved_ticket_end = ticket_end;
        self.reserved_frontier_floor = self.reserved_frontier_floor.max(preceding_ticket_end);
        Ok(())
    }

    /// Return whether `ticket` is an interior ticket of a packed `PackedData`
    /// page whose reserved physical DATA frame was reclaimed (`frame_buffer_bytes == 0`).
    pub(crate) fn is_ticket_data_reclaimed(&self, ticket: u64) -> bool {
        let Some(offset) = ticket.checked_sub(self.durable_ticket_end) else {
            return false;
        };
        let Ok(index) = usize::try_from(offset) else {
            return false;
        };
        self.ready_tickets
            .get(index)
            .is_some_and(|entry| entry.ticket == ticket && entry.frame_buffer_bytes == 0)
    }

    /// Return an immutable `ValidatedReadyPrefix` for an exact boundary
    /// `ticket_end` within `(durable_ticket_end, ready_ticket_end]`.
    pub(crate) fn validated_ready_prefix_at(
        &self,
        ticket_end: u64,
    ) -> Option<ValidatedReadyPrefix> {
        self.validated_ready_interval(self.durable_ticket_end, ticket_end)
    }

    /// Return an immutable `ValidatedReadyPrefix` covering `[ticket_start, ticket_end)`
    /// within `[durable_ticket_end, ready_ticket_end]`.
    pub(crate) fn validated_ready_interval(
        &self,
        ticket_start: u64,
        ticket_end: u64,
    ) -> Option<ValidatedReadyPrefix> {
        if self.poisoned
            || ticket_start < self.durable_ticket_end
            || ticket_start >= ticket_end
            || ticket_end > self.ready_ticket_end
        {
            return None;
        }
        let end_offset = usize::try_from(ticket_end - self.durable_ticket_end).ok()?;
        let start_offset = usize::try_from(ticket_start - self.durable_ticket_end).ok()?;
        if end_offset == 0
            || end_offset > self.folded_digests.len()
            || end_offset > self.ready_tickets.len()
        {
            return None;
        }
        let prefix_digest = *self.folded_digests.get(end_offset - 1)?;
        if ticket_start == self.durable_ticket_end && ticket_end == self.ready_ticket_end {
            let (tail_assignment, tail_frame_buffer_bytes) = self.ready_tail?;
            if tail_frame_buffer_bytes == 0 {
                return None;
            }
            return Some(ValidatedReadyPrefix {
                segment_incarnation: self.segment_incarnation,
                ticket_start,
                ticket_end,
                prefix_digest,
                tail_assignment,
                tail_frame_buffer_bytes,
                reserved_bytes: self.ready_reserved_bytes,
                data_bytes: self.ready_data_bytes,
                batch_ticket_count: self.ready_batch_ticket_count,
            });
        }

        let mut reserved_bytes = 0_u64;
        let mut data_bytes = 0_u64;
        let mut batch_ticket_count = 0_usize;
        for entry in self
            .ready_tickets
            .iter()
            .skip(start_offset)
            .take(end_offset - start_offset)
        {
            reserved_bytes = reserved_bytes.saturating_add(entry.reserved_bytes);
            data_bytes = data_bytes.saturating_add(entry.frame_buffer_bytes as u64);
            if entry.is_batch {
                batch_ticket_count += 1;
            }
        }
        let tail = self.ready_tickets.get(end_offset - 1)?;
        if tail.frame_buffer_bytes == 0 {
            return None;
        }
        Some(ValidatedReadyPrefix {
            segment_incarnation: self.segment_incarnation,
            ticket_start,
            ticket_end,
            prefix_digest,
            tail_assignment: tail.assignment,
            tail_frame_buffer_bytes: tail.frame_buffer_bytes,
            reserved_bytes,
            data_bytes,
            batch_ticket_count,
        })
    }

    /// Retire `[durable_ticket_end, new_durable_ticket_end)` after `Fsync` publication.
    pub(crate) fn on_durable_published(
        &mut self,
        new_durable_ticket_end: u64,
        expected_prefix_digest: WalV8Digest,
    ) -> Result<()> {
        self.on_durable_published_with_frontier_floor(
            new_durable_ticket_end,
            new_durable_ticket_end,
            expected_prefix_digest,
        )
    }

    /// Retire `[durable_ticket_end, new_durable_ticket_end)` and record the
    /// `last_frontier_ticket_end` floor from the published `FRONTIER` reservation.
    pub(crate) fn on_durable_published_with_frontier_floor(
        &mut self,
        new_durable_ticket_end: u64,
        new_last_frontier_ticket_end: u64,
        expected_prefix_digest: WalV8Digest,
    ) -> Result<()> {
        ensure!(!self.poisoned, "worker-local durability state is poisoned");
        ensure!(
            new_durable_ticket_end > self.durable_ticket_end
                && new_durable_ticket_end <= self.ready_ticket_end,
            "worker-local durable publication range is out of bounds"
        );
        self.last_frontier_ticket_end = self
            .last_frontier_ticket_end
            .max(new_last_frontier_ticket_end);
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

        for ticket in self.durable_ticket_end..new_durable_ticket_end {
            self.clear_data_complete(ticket);
            let _ = self.folded_digests.pop_front();
            if let Some(retired) = self.ready_tickets.pop_front() {
                debug_assert_eq!(retired.ticket, ticket);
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
        self.reserved_ticket_end = self.reserved_ticket_end.max(new_durable_ticket_end);
        self.reserved_frontier_floor = self
            .reserved_frontier_floor
            .max(self.last_frontier_ticket_end);
        if self.ready_ticket_end == self.durable_ticket_end {
            self.ready_tail = None;
        }
        Ok(())
    }

    pub(crate) fn poison(&mut self) {
        self.poisoned = true;
        self.completed_slots.fill(None);
        #[cfg(feature = "bench")]
        if let Some(slots) = self.completed_observed_at.as_mut() {
            slots.fill(None);
        }
        #[cfg(feature = "bench")]
        if let Some(slots) = self.ready_observed_at.as_mut() {
            slots.fill(None);
        }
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
            flags: 0,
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
        admit_and_encode_with_class(batch, coordinator, WalV8WriteClass::Point)
    }

    fn admit_and_encode_with_class(
        batch: &WalBatch,
        coordinator: &WalV8ParallelCoordinator,
        write_class: WalV8WriteClass,
    ) -> Result<EncodedWalV8Batch<WalV8ParallelAdmissionGuard>> {
        let prepared = PreparedWalV8Batch::<()>::preflight_with_write_class(
            batch,
            crate::pitr::LIVE_WAL_V5_LIMITS,
            write_class,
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

    fn new_local(coordinator: &WalV8ParallelCoordinator) -> WorkerLocalDurabilityState {
        WorkerLocalDurabilityState::new(
            coordinator.segment_incarnation(),
            coordinator.durable_ticket_end(),
            coordinator.durable_prefix_digest(),
            coordinator.max_inflight_tickets(),
        )
    }

    fn assert_shadow_matches(
        local: &WorkerLocalDurabilityState,
        coordinator: &WalV8ParallelCoordinator,
    ) {
        let snap = coordinator.shadow_durability_snapshot_for_test();
        assert_eq!(local.durable_ticket_end(), snap.durable_ticket_end);
        assert_eq!(local.durable_prefix_digest(), snap.durable_prefix_digest);
        assert_eq!(local.is_poisoned(), snap.poisoned);
        if local.is_poisoned() {
            assert!(local.validated_ready_prefix().is_none());
            return;
        }
        assert!(local.folded_ticket_end() >= snap.folded_ticket_end);
        assert_eq!(
            local.folded_prefix_digest_at(snap.folded_ticket_end),
            Some(snap.folded_prefix_digest)
        );
        assert!(local.ready_ticket_end() >= snap.ready_ticket_end);

        match local.validated_ready_prefix_at(snap.ready_ticket_end) {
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
    fn out_of_order_data_completion_matches_coordinator() -> Result<()> {
        let coordinator = coordinator_cursor(8, 0, test_header(1, 0x44))?;
        let mut local = new_local(&coordinator);

        let mut guards = Vec::new();
        for seq in 1..=3_u64 {
            let b = test_batch(seq);
            let encoded = admit_and_encode(&b, &coordinator)?;
            publish_ready_ticket(&coordinator, &encoded)?;
            guards.push(encoded);
        }

        // Complete DATA out of order: ticket 2, then ticket 1, then ticket 0.
        local.on_data_group_completed(&coordinator, 2..3)?;
        local.advance_from_coordinator_ring(&coordinator)?;
        let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&(2..3)))?;
        assert_eq!(local.ready_ticket_end(), 0);
        assert!(local.validated_ready_prefix().is_none());
        assert_shadow_matches(&local, &coordinator);

        local.on_data_group_completed(&coordinator, 1..2)?;
        local.advance_from_coordinator_ring(&coordinator)?;
        let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&(1..2)))?;
        assert_eq!(local.ready_ticket_end(), 0);
        assert!(local.validated_ready_prefix().is_none());
        assert_shadow_matches(&local, &coordinator);

        local.on_data_group_completed(&coordinator, 0..1)?;
        local.advance_from_coordinator_ring(&coordinator)?;
        let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&(0..1)))?;
        assert_eq!(local.ready_ticket_end(), 3);
        assert!(local.validated_ready_prefix().is_some());
        assert_shadow_matches(&local, &coordinator);

        coordinator.poison();
        local.poison();
        drop(guards);
        Ok(())
    }

    #[test]
    fn out_of_order_digest_fold_matches_coordinator() -> Result<()> {
        let coordinator = coordinator_cursor(8, 0, test_header(2, 0x55))?;
        let mut local = new_local(&coordinator);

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
        local.on_data_group_completed(&coordinator, 1..3)?;
        local.advance_from_coordinator_ring(&coordinator)?;
        let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&(1..3)))?;
        assert_eq!(local.folded_ticket_end(), 0);
        assert_eq!(local.ready_ticket_end(), 0);
        assert_shadow_matches(&local, &coordinator);

        // Now publish ticket 0's digest and complete DATA for 0..1:
        // all 3 tickets fold and become ready together.
        let _ = coordinator.publish_progress_digest(encoded_tickets[0].digest_ready()?, true)?;
        local.on_data_group_completed(&coordinator, 0..1)?;
        local.advance_from_coordinator_ring(&coordinator)?;
        let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&(0..1)))?;
        assert_eq!(local.folded_ticket_end(), 3);
        assert_eq!(local.ready_ticket_end(), 3);
        assert_shadow_matches(&local, &coordinator);

        coordinator.poison();
        local.poison();
        drop(encoded_tickets);
        Ok(())
    }

    #[test]
    fn ring_wraparound_matches_coordinator_across_cycles() -> Result<()> {
        let coordinator = coordinator_cursor(2, 0, test_header(3, 0x66))?;
        let mut local = new_local(&coordinator);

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
            local.on_data_group_completed(&coordinator, range.clone())?;
            local.advance_from_coordinator_ring(&coordinator)?;
            let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&range))?;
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
    fn rotation_isolates_incarnations() -> Result<()> {
        let coord_a = coordinator_cursor(4, 0, test_header(10, 0xaa))?;
        let mut local_a = new_local(&coord_a);

        let b1 = test_batch(1);
        let encoded_a = admit_and_encode(&b1, &coord_a)?;
        publish_ready_ticket(&coord_a, &encoded_a)?;
        local_a.on_data_group_completed(&coord_a, 0..1)?;
        local_a.advance_from_coordinator_ring(&coord_a)?;
        let _ = coord_a.try_apply_worker_data_groups(std::slice::from_ref(&(0..1)))?;
        assert_shadow_matches(&local_a, &coord_a);
        // Rotate to segment 11 with a new incarnation while local_a is still
        // healthy, verifying cross-incarnation rejection before poisoning A.
        let coord_b = coordinator_cursor(4, 0, test_header(11, 0xbb))?;
        let advance_err = local_a
            .advance_from_coordinator_ring(&coord_b)
            .expect_err("unpoisoned local_a must reject foreign segment incarnation");
        assert!(advance_err.to_string().contains("segment incarnation"));
        let complete_err = local_a
            .on_data_group_completed(&coord_b, 0..1)
            .expect_err("unpoisoned local_a must reject foreign DATA completion");
        assert!(complete_err.to_string().contains("segment incarnation"));

        coord_a.poison();
        local_a.poison();
        drop(encoded_a);

        let mut local_b = new_local(&coord_b);
        let b2 = test_batch(2);
        let encoded_b = admit_and_encode(&b2, &coord_b)?;
        publish_ready_ticket(&coord_b, &encoded_b)?;
        local_b.on_data_group_completed(&coord_b, 0..1)?;
        local_b.advance_from_coordinator_ring(&coord_b)?;
        let _ = coord_b.try_apply_worker_data_groups(std::slice::from_ref(&(0..1)))?;
        assert_shadow_matches(&local_b, &coord_b);
        coord_b.poison();
        local_b.poison();
        drop(encoded_b);
        Ok(())
    }

    #[test]
    fn poison_clears_prefix_and_rejects_further_progress() -> Result<()> {
        let coordinator = coordinator_cursor(4, 0, test_header(12, 0xcc))?;
        let mut local = new_local(&coordinator);

        let b1 = test_batch(1);
        let encoded = admit_and_encode(&b1, &coordinator)?;
        publish_ready_ticket(&coordinator, &encoded)?;
        local.on_data_group_completed(&coordinator, 0..1)?;
        local.advance_from_coordinator_ring(&coordinator)?;
        let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&(0..1)))?;
        assert!(local.validated_ready_prefix().is_some());

        coordinator.poison();
        local.poison();
        assert!(local.validated_ready_prefix().is_none());
        assert!(local.on_data_group_completed(&coordinator, 1..2).is_err());
        assert!(local.advance_from_coordinator_ring(&coordinator).is_err());
        assert_shadow_matches(&local, &coordinator);
        drop(encoded);
        Ok(())
    }

    #[test]
    fn partial_prefix_publication_preserves_remaining_ready_accounting() -> Result<()> {
        let coordinator = coordinator_cursor(8, 0, test_header(13, 0xdd))?;
        let mut local = new_local(&coordinator);

        let mut guards = Vec::new();
        for seq in 1..=3_u64 {
            let b = test_batch(seq);
            let encoded = admit_and_encode(&b, &coordinator)?;
            publish_ready_ticket(&coordinator, &encoded)?;
            guards.push(encoded);
        }
        local.on_data_group_completed(&coordinator, 0..3)?;
        local.advance_from_coordinator_ring(&coordinator)?;
        let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&(0..3)))?;
        assert_shadow_matches(&local, &coordinator);

        // Publish only the partial prefix 0..2.
        let partial = local
            .validated_ready_prefix_at(2)
            .expect("partial prefix 0..2 must be available");
        let reservation = coordinator
            .try_reserve_frontier_with(2, |_| Ok(()))?
            .expect("reservation 0..2 must succeed");
        assert_eq!(reservation.prefix_digest, partial.prefix_digest);
        coordinator.publish_durable_frontier(reservation)?;
        local.on_durable_published(2, partial.prefix_digest)?;
        assert_shadow_matches(&local, &coordinator);

        let check_partial = coordinator.poison_ticket_prefix_if_pending(2);
        let mut remaining_guards = guards.split_off(2);
        for mut guard in guards {
            guard.disarm_after_durable_prefix_check(&check_partial);
        }

        // Remaining ticket 2..3 must still match Coordinator exactly, then publish cleanly.
        let rest = local
            .validated_ready_prefix()
            .expect("remaining prefix 2..3 must still be ready");
        assert_eq!(rest.ticket_start, 2);
        assert_eq!(rest.ticket_end, 3);
        let res_rest = coordinator
            .try_reserve_frontier_with(3, |_| Ok(()))?
            .expect("reservation 2..3 must succeed");
        coordinator.publish_durable_frontier(res_rest)?;
        local.on_durable_published(3, rest.prefix_digest)?;
        assert!(local.validated_ready_prefix().is_none());
        assert_shadow_matches(&local, &coordinator);

        let check_rest = coordinator.poison_ticket_prefix_if_pending(3);
        for guard in &mut remaining_guards {
            guard.disarm_after_durable_prefix_check(&check_rest);
        }
        drop(remaining_guards);
        Ok(())
    }

    #[test]
    fn mixed_point_and_batch_tickets_match_coordinator() -> Result<()> {
        let coordinator = coordinator_cursor(8, 0, test_header(14, 0xee))?;
        let mut local = new_local(&coordinator);

        let classes = [
            WalV8WriteClass::Point,
            WalV8WriteClass::Batch,
            WalV8WriteClass::Point,
            WalV8WriteClass::Batch,
        ];
        let mut guards = Vec::new();
        for (idx, class) in classes.into_iter().enumerate() {
            let b = test_batch((idx + 1) as u64);
            let encoded = admit_and_encode_with_class(&b, &coordinator, class)?;
            publish_ready_ticket(&coordinator, &encoded)?;
            guards.push(encoded);
        }

        local.on_data_group_completed(&coordinator, 0..4)?;
        local.advance_from_coordinator_ring(&coordinator)?;
        let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&(0..4)))?;
        assert_shadow_matches(&local, &coordinator);

        let full = local.validated_ready_prefix().expect("4 ready tickets");
        assert_eq!(full.batch_ticket_count, 2);

        // Publish 0..2 (1 Point + 1 Batch), leaving 2..4 (1 Point + 1 Batch).
        let first_half = local.validated_ready_prefix_at(2).expect("0..2 ready");
        assert_eq!(first_half.batch_ticket_count, 1);
        let res = coordinator
            .try_reserve_frontier_with(2, |_| Ok(()))?
            .expect("reserve 0..2");
        coordinator.publish_durable_frontier(res)?;
        local.on_durable_published(2, first_half.prefix_digest)?;
        assert_shadow_matches(&local, &coordinator);

        let remaining = local.validated_ready_prefix().expect("2..4 ready");
        assert_eq!(remaining.batch_ticket_count, 1);

        let check = coordinator.poison_ticket_prefix_if_pending(2);
        let remaining_guards = guards.split_off(2);
        for mut g in guards {
            g.disarm_after_durable_prefix_check(&check);
        }
        coordinator.poison();
        local.poison();
        drop(remaining_guards);
        Ok(())
    }

    #[test]
    fn invalid_data_completion_ranges_rejected_without_mutation() -> Result<()> {
        let coordinator = coordinator_cursor(4, 0, test_header(15, 0xff))?;
        let mut local = new_local(&coordinator);

        // Ticket 0: frames_ready = true; Ticket 1: admitted but frames_ready = false.
        let b0 = test_batch(1);
        let e0 = admit_and_encode(&b0, &coordinator)?;
        publish_ready_ticket(&coordinator, &e0)?;

        let b1 = test_batch(2);
        let e1 = admit_and_encode(&b1, &coordinator)?;
        // e1 not marked frames_ready yet.

        // 1. Empty / backwards ranges rejected.
        assert!(local.on_data_group_completed(&coordinator, 0..0).is_err());
        assert!(
            local
                .on_data_group_completed(&coordinator, Range { start: 1, end: 0 })
                .is_err()
        );
        // 2. Unadmitted range rejected.
        assert!(local.on_data_group_completed(&coordinator, 0..3).is_err());
        // 3. Unready frames (ticket 1) rejected atomically without marking ticket 0 complete.
        assert!(local.on_data_group_completed(&coordinator, 0..2).is_err());
        assert!(!local.is_data_complete(0));

        // 4. Valid completion for 0..1 succeeds and is idempotent on exact repeat.
        local.on_data_group_completed(&coordinator, 0..1)?;
        local.on_data_group_completed(&coordinator, 0..1)?;
        local.advance_from_coordinator_ring(&coordinator)?;
        let _ = coordinator.try_apply_worker_data_groups(std::slice::from_ref(&(0..1)))?;
        assert_shadow_matches(&local, &coordinator);

        // 5. Partial duplicate 0..2 (after marking ticket 1 ready) rejected without mutating ticket
        //    1.
        publish_ready_ticket(&coordinator, &e1)?;
        assert!(local.on_data_group_completed(&coordinator, 0..2).is_err());
        assert!(!local.is_data_complete(1));

        // 6. Publish ticket 0, then verify retired ticket 0..1 is rejected.
        let prefix = local.validated_ready_prefix().expect("0..1 ready");
        let res = coordinator
            .try_reserve_frontier_with(1, |_| Ok(()))?
            .expect("reserve 0..1");
        coordinator.publish_durable_frontier(res)?;
        local.on_durable_published(1, prefix.prefix_digest)?;
        let check = coordinator.poison_ticket_prefix_if_pending(1);
        let mut e0 = e0;
        e0.disarm_after_durable_prefix_check(&check);
        assert!(local.on_data_group_completed(&coordinator, 0..1).is_err());

        coordinator.poison();
        local.poison();
        drop(e1);
        Ok(())
    }

    #[test]
    fn validated_prefix_reserve_and_publish_wraparound_and_rejects_stale() -> Result<()> {
        let coordinator = coordinator_cursor(2, 0, test_header(16, 0x77))?;
        let mut local = new_local(&coordinator);

        // 3 cycles on a capacity-2 ring with mixed Point and Batch tickets,
        // driving reservation & publication solely through `ValidatedReadyPrefix`.
        for cycle in 0..3_u64 {
            let mut guards = Vec::new();
            for (offset, class) in [WalV8WriteClass::Point, WalV8WriteClass::Batch]
                .into_iter()
                .enumerate()
            {
                let seq = cycle * 2 + offset as u64 + 1;
                let b = test_batch(seq);
                let encoded = admit_and_encode_with_class(&b, &coordinator, class)?;
                publish_ready_ticket(&coordinator, &encoded)?;
                guards.push(encoded);
            }
            assert!(coordinator.has_outstanding_batch_tickets_atomic());

            let range = (cycle * 2)..(cycle * 2 + 2);
            local.on_data_group_completed(&coordinator, range)?;
            local.advance_from_coordinator_ring(&coordinator)?;
            let prefix = local
                .eligible_ready_prefix()
                .expect("validated prefix must be ready");
            assert_eq!(prefix.batch_ticket_count, 1);

            let reservation = coordinator
                .try_reserve_frontier_with_validated_prefix(prefix, |_| Ok(()))?
                .expect("validated-prefix reservation must succeed");
            assert_eq!(reservation.ticket_end, prefix.ticket_end);
            assert_eq!(reservation.prefix_digest, prefix.prefix_digest);

            coordinator.publish_durable_frontier_with_validated_prefix(reservation, prefix)?;
            local.on_durable_published_with_frontier_floor(
                prefix.ticket_end,
                reservation.preceding_ticket_end,
                prefix.prefix_digest,
            )?;
            assert!(!coordinator.has_outstanding_batch_tickets_atomic());
            assert_eq!(coordinator.durable_ticket_end(), prefix.ticket_end);

            let check = coordinator.poison_ticket_prefix_if_pending(prefix.ticket_end);
            for mut guard in guards {
                guard.disarm_after_durable_prefix_check(&check);
            }

            if cycle == 2 {
                // Stale prefix (old ticket_start) must be rejected without advancing offset.
                let stale_err = coordinator
                    .try_reserve_frontier_with_validated_prefix(prefix, |_| Ok(()))
                    .expect_err("stale ValidatedReadyPrefix must be rejected");
                assert!(stale_err.to_string().contains("ValidatedReadyPrefix"));
            }
        }

        // Verify `eligible_ready_prefix()` enforces `last_frontier_ticket_end` floor
        // when `preceding_ticket_end > ticket_end`.
        let floor_coord = coordinator_cursor(4, 0, test_header(17, 0x88))?;
        let mut floor_local = new_local(&floor_coord);
        let mut floor_guards = Vec::new();
        for seq in 1..=2_u64 {
            let b = test_batch(seq);
            let encoded = admit_and_encode(&b, &floor_coord)?;
            publish_ready_ticket(&floor_coord, &encoded)?;
            floor_guards.push(encoded);
        }
        floor_local.on_data_group_completed(&floor_coord, 0..1)?;
        floor_local.advance_from_coordinator_ring(&floor_coord)?;
        let p0 = floor_local.eligible_ready_prefix().expect("0..1 ready");
        let r0 = floor_coord
            .try_reserve_frontier_with_validated_prefix(p0, |_| Ok(()))?
            .expect("reserve 0..1 with preceding_ticket_end == 2");
        assert_eq!(r0.preceding_ticket_end, 2);
        floor_coord.publish_durable_frontier_with_validated_prefix(r0, p0)?;
        floor_local.on_durable_published_with_frontier_floor(
            p0.ticket_end,
            r0.preceding_ticket_end,
            p0.prefix_digest,
        )?;
        assert!(floor_local.eligible_ready_prefix().is_none());

        floor_coord.poison();
        floor_local.poison();
        drop(floor_guards);
        Ok(())
    }

    #[cfg(feature = "bench")]
    #[test]
    fn worker_local_trace_preserves_cross_cycle_t1_and_skips_alloc_when_off() -> Result<()> {
        // 1. OFF-mode fast path allocates neither timestamp ring.
        let off_coord = coordinator_cursor(4, 0, test_header(18, 0x91))?;
        let mut off_local = new_local(&off_coord);
        let b0 = test_batch(1);
        let e0 = admit_and_encode(&b0, &off_coord)?;
        publish_ready_ticket(&off_coord, &e0)?;
        off_local.on_data_group_completed(&off_coord, 0..1)?;
        off_local.advance_from_coordinator_ring(&off_coord)?;
        assert!(off_local.completed_observed_at.is_none());
        assert!(off_local.ready_observed_at.is_none());
        off_coord.poison();
        off_local.poison();
        drop(e0);

        // 2. Cross-cycle T1 preservation: tickets 0 and 1 both become ready before cycle 1
        //    publishes ticket 0; after publishing [0, 1), ticket 1 retains its original T1.
        let coord = coordinator_cursor(4, 0, test_header(19, 0x92))?;
        coord.set_durability_cycle_trace_enabled(true);
        let mut local = new_local(&coord);
        let b0 = test_batch(1);
        let b1 = test_batch(2);
        let mut e0 = admit_and_encode(&b0, &coord)?;
        let e1 = admit_and_encode(&b1, &coord)?;
        publish_ready_ticket(&coord, &e0)?;
        publish_ready_ticket(&coord, &e1)?;

        let t0_ts = std::time::Instant::now();
        local.on_data_group_completed_with_observed_at(&coord, 0..2, Some(t0_ts))?;
        local.advance_from_coordinator_ring_with_trace(&coord, true)?;
        let (_, _, t1_in_ticket0, t1_obs_ticket0) = local.cycle_t0_t1_timestamps(0, 1);
        let (_, _, t1_in_ticket1_before, t1_obs_ticket1_before) =
            local.cycle_t0_t1_timestamps(1, 2);
        assert!(t1_in_ticket0.is_some());
        assert!(t1_obs_ticket0.is_some());
        assert!(t1_in_ticket0.unwrap() <= t1_obs_ticket0.unwrap());
        assert_eq!(t1_in_ticket1_before, t1_in_ticket0);
        assert_eq!(t1_obs_ticket1_before, t1_obs_ticket0);

        std::thread::sleep(std::time::Duration::from_millis(2));
        let p0 = local
            .validated_ready_prefix_at(1)
            .expect("prefix 0..1 must be ready");
        let r0 = coord
            .try_reserve_frontier_with_validated_prefix(p0, |_| Ok(()))?
            .expect("reserve 0..1");
        coord.publish_durable_frontier_with_validated_prefix(r0, p0)?;
        local.on_durable_published_with_frontier_floor(
            p0.ticket_end,
            r0.preceding_ticket_end,
            p0.prefix_digest,
        )?;
        let post_publish = std::time::Instant::now();

        let (t0_after, _, t1_in_ticket1_after, t1_obs_ticket1_after) =
            local.cycle_t0_t1_timestamps(1, 2);
        assert_eq!(t0_after, Some(t0_ts));
        assert_eq!(
            t1_in_ticket1_after, t1_in_ticket1_before,
            "ticket 1's T1 inputs_ready must not be overwritten on cycle 0 publish"
        );
        assert_eq!(
            t1_obs_ticket1_after, t1_obs_ticket1_before,
            "ticket 1's T1 observed_ready must not be overwritten on cycle 0 publish"
        );
        assert!(t1_obs_ticket1_after.expect("t1_obs present") < post_publish);

        let check = coord.poison_ticket_prefix_if_pending(1);
        e0.disarm_after_durable_prefix_check(&check);
        coord.poison();
        local.poison();
        drop(e1);
        Ok(())
    }

    #[test]
    fn advance_from_coordinator_ring_bounded_respects_budget_and_preserves_floor() -> Result<()> {
        let coord = coordinator_cursor(8, 0, test_header(20, 0x93))?;
        let mut local = new_local(&coord);
        let mut guards = Vec::new();
        for seq in 1..=3_u64 {
            let b = test_batch(seq);
            let encoded = admit_and_encode(&b, &coord)?;
            publish_ready_ticket(&coord, &encoded)?;
            guards.push(encoded);
        }
        local.on_data_group_completed(&coord, 0..3)?;

        let zero = local.advance_from_coordinator_ring_bounded(&coord, false, 0)?;
        assert_eq!(zero, BoundedAdvanceOutcome::default());

        let step1 = local.advance_from_coordinator_ring_bounded(&coord, false, 2)?;
        assert_eq!(
            step1,
            BoundedAdvanceOutcome {
                folded_tickets: 2,
                ready_tickets_advanced: 0,
                budget_exhausted: true,
            }
        );

        let step2 = local.advance_from_coordinator_ring_bounded(&coord, false, 2)?;
        assert_eq!(
            step2,
            BoundedAdvanceOutcome {
                folded_tickets: 1,
                ready_tickets_advanced: 1,
                budget_exhausted: true,
            }
        );

        let step3 = local.advance_from_coordinator_ring_bounded(&coord, false, 10)?;
        assert_eq!(
            step3,
            BoundedAdvanceOutcome {
                folded_tickets: 0,
                ready_tickets_advanced: 2,
                budget_exhausted: false,
            }
        );
        assert_eq!(local.folded_ticket_end(), 3);
        assert_eq!(local.ready_ticket_end(), 3);

        // Publish [0, 1) with preceding_ticket_end == 3 and verify tickets 1..3 remain
        // pre-folded/ready while still obeying the physical boundary floor.
        let p0 = local
            .validated_ready_prefix_at(1)
            .expect("prefix 0..1 ready");
        let r0 = coord
            .try_reserve_frontier_with_validated_prefix(p0, |_| Ok(()))?
            .expect("reserve 0..1");
        assert_eq!(r0.preceding_ticket_end, 3);
        coord.publish_durable_frontier_with_validated_prefix(r0, p0)?;
        local.on_durable_published_with_frontier_floor(
            p0.ticket_end,
            r0.preceding_ticket_end,
            p0.prefix_digest,
        )?;
        assert_eq!(local.folded_ticket_end(), 3);
        assert_eq!(local.ready_ticket_end(), 3);
        let p1 = local
            .eligible_ready_prefix()
            .expect("1..3 covers physical boundary floor 3");
        assert_eq!(p1.ticket_start, 1);
        assert_eq!(p1.ticket_end, 3);

        coord.poison();
        local.poison();
        drop(guards);
        Ok(())
    }

    #[test]
    fn worker_local_interval_accounting_separates_reserved_intervals_and_retires_in_order()
    -> Result<()> {
        let header = test_header(1, 0x44);
        let coord = coordinator_cursor(16, 0, header)?;
        coord.set_max_pending_frontiers_for_test(2);
        let mut local = WorkerLocalDurabilityState::new(
            header.incarnation,
            coord.durable_ticket_end(),
            coord.durable_prefix_digest(),
            16,
        );
        let mut guards = Vec::new();
        let write_classes = [
            WalV8WriteClass::Batch,
            WalV8WriteClass::Point,
            WalV8WriteClass::Batch,
            WalV8WriteClass::Batch,
        ];
        let mut expected_prefix = header.initial_prefix_digest()?;
        let mut expected_prefixes = Vec::with_capacity(write_classes.len());
        let mut ticket_reserved_bytes = Vec::with_capacity(write_classes.len());
        let mut ticket_data_bytes = Vec::with_capacity(write_classes.len());

        for (idx, write_class) in write_classes.into_iter().enumerate() {
            let ticket = u64::try_from(idx)?;
            let ts = ticket + 1;
            let encoded = admit_and_encode_with_class(&test_batch(ts), &coord, write_class)?;
            let digest = encoded.digest_ready()?;
            expected_prefix = digest::advance_prefix(
                &expected_prefix,
                digest.segment_ticket,
                digest.logical_batch_bytes,
                &digest.batch_digest,
            );
            expected_prefixes.push(expected_prefix);
            coord.publish_digest_and_frames_ready_before_data(digest, false)?;
            let payload = coord
                .try_read_progress_ring_admitted(ticket)?
                .expect("admitted ticket payload");
            ticket_reserved_bytes.push(payload.reserved_bytes);
            ticket_data_bytes.push(u64::try_from(encoded.frame_buffer_bytes())?);
            guards.push(encoded);
        }

        // Complete tickets 0..2 first.
        local.on_data_group_completed(&coord, 0..2)?;
        local.advance_from_coordinator_ring(&coord)?;
        let p0 = local
            .eligible_unreserved_prefix()
            .expect("0..2 ready and unreserved");
        assert_eq!(p0.ticket_start, 0);
        assert_eq!(p0.ticket_end, 2);
        assert_eq!(p0.batch_ticket_count, 1);
        assert_eq!(
            p0.reserved_bytes,
            ticket_reserved_bytes[0] + ticket_reserved_bytes[1]
        );
        assert_eq!(p0.data_bytes, ticket_data_bytes[0] + ticket_data_bytes[1]);
        assert_eq!(p0.prefix_digest, expected_prefixes[1]);

        let r0 = coord
            .try_reserve_frontier_with_validated_prefix(p0, |_| Ok(()))?
            .expect("reserve 0..2");
        assert_eq!(r0.preceding_ticket_end, 4);
        local.on_frontier_reserved(p0.ticket_start, p0.ticket_end, r0.preceding_ticket_end)?;
        assert_eq!(local.durable_ticket_end(), 0);
        assert_eq!(local.reserved_ticket_end(), 2);
        assert_eq!(local.reserved_frontier_floor(), 4);

        // Complete ticket 2 only: reserved_frontier_floor == 4 must block Cycle 1!
        local.on_data_group_completed(&coord, 2..3)?;
        local.advance_from_coordinator_ring(&coord)?;
        assert!(local.eligible_unreserved_prefix().is_none());

        // Complete ticket 3: now [2, 4) covers reserved_frontier_floor == 4.
        local.on_data_group_completed(&coord, 3..4)?;
        local.advance_from_coordinator_ring(&coord)?;
        let p1 = local
            .eligible_unreserved_prefix()
            .expect("2..4 covers floor 4");
        assert_eq!(p1.ticket_start, 2);
        assert_eq!(p1.ticket_end, 4);
        assert_eq!(p1.batch_ticket_count, 2);
        assert_eq!(
            p1.reserved_bytes,
            ticket_reserved_bytes[2] + ticket_reserved_bytes[3]
        );
        assert_eq!(p1.data_bytes, ticket_data_bytes[2] + ticket_data_bytes[3]);
        assert_eq!(p1.prefix_digest, expected_prefixes[3]);
        assert_ne!(p0.prefix_digest, p1.prefix_digest);
        assert_eq!(
            local.ready_reserved_bytes,
            p0.reserved_bytes + p1.reserved_bytes
        );
        assert_eq!(local.ready_data_bytes, p0.data_bytes + p1.data_bytes);
        assert_eq!(
            local.ready_batch_ticket_count,
            p0.batch_ticket_count + p1.batch_ticket_count
        );

        let r1 = coord
            .try_reserve_frontier_with_validated_prefix(p1, |_| Ok(()))?
            .expect("reserve 2..4");
        local.on_frontier_reserved(p1.ticket_start, p1.ticket_end, r1.preceding_ticket_end)?;
        assert_eq!(local.reserved_ticket_end(), 4);

        // Retire Cycle 0 ([0, 2)): Cycle 1 ([2, 4)) must remain intact.
        coord.publish_durable_frontier_with_validated_prefix(r0, p0)?;
        local.on_durable_published_with_frontier_floor(
            p0.ticket_end,
            r0.preceding_ticket_end,
            p0.prefix_digest,
        )?;
        assert_eq!(local.durable_ticket_end(), 2);
        assert_eq!(local.reserved_ticket_end(), 4);
        assert!(local.eligible_unreserved_prefix().is_none());
        assert_eq!(local.ready_reserved_bytes, p1.reserved_bytes);
        assert_eq!(local.ready_data_bytes, p1.data_bytes);
        assert_eq!(local.ready_batch_ticket_count, p1.batch_ticket_count);
        assert_eq!(local.ready_tickets.len(), 2);

        // Retire Cycle 1 ([2, 4)).
        coord.publish_durable_frontier_with_validated_prefix(r1, p1)?;
        local.on_durable_published_with_frontier_floor(
            p1.ticket_end,
            r1.preceding_ticket_end,
            p1.prefix_digest,
        )?;
        assert_eq!(local.durable_ticket_end(), 4);
        assert_eq!(local.reserved_ticket_end(), 4);
        assert_eq!(local.ready_reserved_bytes, 0);
        assert_eq!(local.ready_data_bytes, 0);
        assert_eq!(local.ready_batch_ticket_count, 0);
        assert!(local.ready_tickets.is_empty());
        assert!(local.folded_digests.is_empty());

        for guard in &mut guards {
            guard.disarm_after_durable();
        }
        Ok(())
    }

    #[test]
    fn packed_page_interior_ticket_cannot_form_frontier() -> Result<()> {
        let header = test_header(19, 0x99);
        let coordinator = coordinator_cursor(8, 0, header)?;

        let mut guards = Vec::new();
        for seq in 1..=3_u64 {
            let batch = test_batch(seq);
            let encoded = admit_and_encode(&batch, &coordinator)?;
            publish_ready_ticket(&coordinator, &encoded)?;
            guards.push(encoded);
        }

        // Mark tickets 0 and 1 as interior tickets of a packed `PackedData` page
        // (`frame_buffer_bytes == 0`), keeping `WAL_V8_FRAME_LEN` on tail ticket 2.
        let mut placed_bytes = Vec::new();
        let mut ticket_digests = Vec::new();
        for (idx, encoded) in guards.iter().enumerate() {
            let a = encoded.assignment();
            let frame_bytes = if idx < 2 {
                0
            } else {
                crate::wal::v8::codec::WAL_V8_FRAME_LEN
            };
            placed_bytes.push((a.segment_ticket, frame_bytes));
            ticket_digests.push(encoded.digest_ready()?);
        }
        // Directly construct a `WorkerLocalDurabilityState` fed with the packed
        // page's `ReadyTicketAccounting` layout via a deferred coordinator.
        drop(guards);

        let coordinator = coordinator_cursor(8, 0, header)?;
        coordinator.set_worker_local_execution_mode()?;
        let mut guards = Vec::new();
        let mut assignments = Vec::new();
        for (idx, digest_ready) in ticket_digests.iter().enumerate() {
            let (assignment, guard) = coordinator.admit_deferred_with_credit(
                crate::wal::v8::prepare::WalV8AdmissionPlan {
                    logical_batch_bytes: usize::try_from(digest_ready.logical_batch_bytes)?,
                    fragment_count: 1,
                    frame_buffer_bytes: crate::wal::v8::codec::WAL_V8_FRAME_LEN,
                    commit_ts: (idx as u64 + 1) * 10,
                    recorded_at: crate::pitr::RecordedAt {
                        secs: (idx as i64 + 1) * 10,
                        nanos: 0,
                    },
                    write_class: WalV8WriteClass::Point,
                    #[cfg(feature = "bench")]
                    operation_count: 1,
                    holds_preparation_bytes: false,
                },
                None,
            )?;
            assignments.push(assignment);
            guards.push(guard);
        }
        let _ = coordinator.place_admitted_tickets(
            0,
            3,
            crate::wal::v8::codec::WAL_V8_FRAME_LEN as u64,
            |_, _| Ok(()),
        )?;
        for ((assignment, mut digest_ready), &(_, _)) in assignments
            .iter()
            .zip(ticket_digests.iter().copied())
            .zip(placed_bytes.iter())
        {
            digest_ready.segment_incarnation = assignment.segment_incarnation;
            digest_ready.segment_ticket = assignment.segment_ticket;
            let _ = coordinator.publish_digest_and_frames_ready_before_data(digest_ready, false)?;
        }

        let mut local = new_local(&coordinator);
        local.on_data_group_completed(&coordinator, 0..3)?;
        local.advance_from_coordinator_ring(&coordinator)?;

        // Interior tickets (0 and 1) must never form a FRONTIER boundary.
        assert!(local.validated_ready_prefix_at(1).is_none());
        assert!(local.validated_ready_prefix_at(2).is_none());
        assert!(local.is_ticket_data_reclaimed(0));
        assert!(local.is_ticket_data_reclaimed(1));
        assert!(!local.is_ticket_data_reclaimed(2));

        // The packed page tail (ticket 2, ticket_end = 3) forms a valid FRONTIER
        // charging exactly one 4 KiB DATA frame across all 3 tickets.
        let full = local
            .validated_ready_prefix_at(3)
            .expect("packed page tail ticket must form a valid FRONTIER");
        assert_eq!(full.ticket_start, 0);
        assert_eq!(full.ticket_end, 3);
        assert_eq!(
            full.data_bytes,
            crate::wal::v8::codec::WAL_V8_FRAME_LEN as u64
        );
        assert_eq!(
            full.tail_frame_buffer_bytes,
            crate::wal::v8::codec::WAL_V8_FRAME_LEN
        );

        let reservation = coordinator
            .try_reserve_frontier_with_validated_prefix(full, |_| Ok(()))?
            .expect("frontier reservation at packed tail must succeed");
        assert_eq!(reservation.prefix_digest, full.prefix_digest);
        coordinator.publish_durable_frontier_with_validated_prefix(reservation, full)?;
        local.on_durable_published(3, full.prefix_digest)?;
        for mut guard in guards {
            crate::wal::v8::prepare::WalV8AdmissionGuard::disarm_after_durable(&mut guard);
        }
        Ok(())
    }
}
