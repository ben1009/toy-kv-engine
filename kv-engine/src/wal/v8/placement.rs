//! Dynamic-`W` ordered Worker placement queue for deferred V8 DATA encoding
//! (RFC 040 M3b).
//!
//! Producers encode DATA frames without assigning `frame_offset` or `frame_crc`
//! and hand the encoded frames plus per-frame base frame CRCs (with offset=0)
//! to this queue. The Worker drains contiguous tickets starting at
//! `next_place_ticket`, allocates physical offsets non-blockingly from
//! `WalV8ParallelCoordinator`, and stamps `frame_offset` + `frame_crc` in O(1)
//! via `codec::stamp_deferred_data_frame_offset`.

#[cfg(feature = "bench")]
use crate::wal::worker_cpu as cpu;
use std::ops::DerefMut;

use anyhow::{Context, Result, ensure};

use super::codec::{
    self, WAL_V8_DATA_FRAGMENT_HEADER_LEN, WAL_V8_FRAME_BODY_CAPACITY, WAL_V8_FRAME_HEADER_LEN,
    WAL_V8_FRAME_LEN, WAL_V8_LOGICAL_BATCH_HEADER_LEN, WAL_V8_PACKED_HEADER_LEN,
    WAL_V8_PACKED_MAX_RECORD_BYTES, WAL_V8_PACKED_MAX_RECORDS_PER_FRAME,
    WAL_V8_PACKED_OFFSET_ENTRY_LEN,
};
use super::digest::WalV8Digest;
use super::parallel::{WalV8ParallelCoordinator, WalV8PlacementUnit};
use super::prepare::WalV8WriteClass;

const FRAME_LEN_U64: u64 = WAL_V8_FRAME_LEN as u64;
const DATA_RECORD_OFFSET: usize = WAL_V8_FRAME_HEADER_LEN + WAL_V8_DATA_FRAGMENT_HEADER_LEN;

/// Payload carried by a ticket waiting in `WalV8DeferredPlacementQueue`.
pub(crate) enum DeferredTicketPayload<B> {
    PreencodedFrames {
        base_frame_crcs: smallvec::SmallVec<[u32; 1]>,
        /// Length of the `[48 B WalV8LogicalBatchHeader | entries]` payload inside
        /// `frames[DATA_RECORD_OFFSET..]` when this ticket is a single-fragment
        /// batch eligible for `PackedData` coalescing.
        packable_record_len: Option<usize>,
        frames: B,
    },
    CompactPackable {
        logical_record: Vec<u8>,
        write_class: WalV8WriteClass,
        frame_ready_at: Option<std::time::Instant>,
    },
}

/// Ticket awaiting physical offset assignment in ticket order.
pub(crate) struct DeferredDataTicket<B> {
    pub(crate) ticket: u64,
    pub(crate) payload: DeferredTicketPayload<B>,
}

/// Ticket range whose DATA frames have been assigned contiguous physical offsets
/// and stamped with final `frame_offset` and `frame_crc`.
pub(crate) struct PlacedDataTicket<B> {
    pub(crate) ticket_start: u64,
    pub(crate) ticket_end: u64,
    pub(crate) first_data_offset: u64,
    pub(crate) data_end: u64,
    pub(crate) frames: B,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct DeferredPlacementDrainOutcome {
    pub(crate) placed_count: usize,
    pub(crate) busy: bool,
    pub(crate) budget_exhausted: bool,
    /// True when draining stopped with queued out-of-order tickets because
    /// `next_place_ticket` was missing (including after placing earlier tickets).
    pub(crate) head_missing: bool,
    /// True when draining held back a lone trailing packable ticket because
    /// the immediately following ticket is already admitted and in flight.
    pub(crate) tail_hold: bool,
    #[cfg(feature = "bench")]
    pub(crate) stamp_cpu_ns: u64,
    #[cfg(feature = "bench")]
    pub(crate) packed_encode_cpu_ns: u64,
}

enum PlannedUnit {
    Packed {
        ticket_start: u64,
        pack_count: usize,
        all_point: bool,
    },
    Single {
        ticket: u64,
        frame_count: usize,
    },
}

/// Bounded, ticket-indexed reorder queue sized dynamically from `max_inflight_tickets`.
pub(crate) struct WalV8DeferredPlacementQueue<B> {
    slots: Box<[Option<DeferredDataTicket<B>>]>,
    next_place_ticket: u64,
    buffered: usize,
    planned_units: Vec<PlannedUnit>,
    placement_units: Vec<WalV8PlacementUnit>,
}

impl<B> WalV8DeferredPlacementQueue<B> {
    pub(crate) fn new(next_place_ticket: u64, max_inflight_tickets: usize) -> Self {
        let capacity = max_inflight_tickets.max(1);
        let mut slots = Vec::with_capacity(capacity);
        slots.resize_with(capacity, || None);
        Self {
            slots: slots.into_boxed_slice(),
            next_place_ticket,
            buffered: 0,
            planned_units: Vec::new(),
            placement_units: Vec::new(),
        }
    }

    pub(crate) fn capacity(&self) -> usize {
        self.slots.len()
    }

    pub(crate) fn next_place_ticket(&self) -> u64 {
        self.next_place_ticket
    }

    #[cfg(feature = "bench")]
    pub(crate) fn head_buffered(&self) -> bool {
        self.slots[(self.next_place_ticket % self.slots.len() as u64) as usize].is_some()
    }

    pub(crate) fn buffered_len(&self) -> usize {
        self.buffered
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.buffered == 0
    }

    pub(crate) fn clear(&mut self) {
        for slot in &mut self.slots {
            *slot = None;
        }
        self.buffered = 0;
        self.planned_units.clear();
        self.placement_units.clear();
    }

    pub(crate) fn enqueue(&mut self, item: DeferredDataTicket<B>) -> Result<()>
    where
        B: DerefMut<Target = [u8]>,
    {
        let capacity = u64::try_from(self.slots.len())?;
        ensure!(
            item.ticket >= self.next_place_ticket,
            "deferred placement ticket {} is behind next_place_ticket {}",
            item.ticket,
            self.next_place_ticket
        );
        ensure!(
            item.ticket
                < self
                    .next_place_ticket
                    .checked_add(capacity)
                    .context("deferred placement window overflows")?,
            "deferred placement ticket {} exceeds queue window [{}, {})",
            item.ticket,
            self.next_place_ticket,
            self.next_place_ticket.saturating_add(capacity)
        );
        match &item.payload {
            DeferredTicketPayload::PreencodedFrames {
                base_frame_crcs,
                packable_record_len,
                frames,
            } => {
                ensure!(
                    !base_frame_crcs.is_empty(),
                    "deferred placement ticket {} has no frames",
                    item.ticket
                );
                let expected_len = base_frame_crcs
                    .len()
                    .checked_mul(WAL_V8_FRAME_LEN)
                    .context("deferred placement frame byte length overflows")?;
                ensure!(
                    frames.len() == expected_len,
                    "deferred placement frame buffer length {} does not match expected {}",
                    frames.len(),
                    expected_len
                );
                if let Some(record_len) = *packable_record_len {
                    ensure!(
                        base_frame_crcs.len() == 1 && record_len <= WAL_V8_PACKED_MAX_RECORD_BYTES,
                        "deferred placement ticket {} has invalid packable_record_len {record_len}",
                        item.ticket
                    );
                }
            }
            DeferredTicketPayload::CompactPackable { logical_record, .. } => {
                ensure!(
                    logical_record.len() > WAL_V8_LOGICAL_BATCH_HEADER_LEN
                        && logical_record.len() <= WAL_V8_PACKED_MAX_RECORD_BYTES,
                    "deferred placement ticket {} has invalid compact logical_record len {}",
                    item.ticket,
                    logical_record.len()
                );
            }
        }
        let slot_index = usize::try_from(item.ticket % capacity)?;
        ensure!(
            self.slots[slot_index].is_none(),
            "deferred placement slot {} is already occupied",
            item.ticket
        );
        self.slots[slot_index] = Some(item);
        self.buffered += 1;
        Ok(())
    }

    /// Drain up to `max_tickets` contiguous tickets starting at `next_place_ticket`,
    /// allocating physical offsets non-blockingly from `coordinator`.
    ///
    /// Pre-commit errors (`busy` or `register` failure) leave the head buffered
    /// and do not poison the coordinator so callers may retry. Once physical
    /// placement commits, any post-commit error (frame stamping or `on_placed`)
    /// poisons the coordinator so waiters cannot stall permanently.
    pub(crate) fn drain_contiguous_nonblocking<F, G>(
        &mut self,
        coordinator: &WalV8ParallelCoordinator,
        initial_prefix_digest: &WalV8Digest,
        max_tickets: usize,
        mut register: F,
        mut on_placed: G,
    ) -> Result<DeferredPlacementDrainOutcome>
    where
        B: DerefMut<Target = [u8]>,
        F: FnMut(u64, &B, u64, u64) -> Result<bool>,
        G: FnMut(PlacedDataTicket<B>) -> Result<()>,
    {
        let capacity = u64::try_from(self.slots.len())?;
        let mut placed_count = 0_usize;
        #[cfg(feature = "bench")]
        let mut stamp_cpu_ns = 0_u64;

        while let Some(slot_ticket) = {
            let slot_index = usize::try_from(self.next_place_ticket % capacity)?;
            self.slots[slot_index].as_ref().map(|item| item.ticket)
        } {
            if slot_ticket != self.next_place_ticket {
                break;
            }
            if placed_count >= max_tickets {
                return Ok(DeferredPlacementDrainOutcome {
                    placed_count,
                    busy: false,
                    budget_exhausted: true,
                    head_missing: false,
                    tail_hold: false,
                    #[cfg(feature = "bench")]
                    stamp_cpu_ns,
                    #[cfg(feature = "bench")]
                    packed_encode_cpu_ns: 0,
                });
            }
            let slot_index = usize::try_from(self.next_place_ticket % capacity)?;
            let frame_count = match &self.slots[slot_index]
                .as_ref()
                .expect("slot just inspected as Some")
                .payload
            {
                DeferredTicketPayload::PreencodedFrames {
                    base_frame_crcs, ..
                } => base_frame_crcs.len(),
                DeferredTicketPayload::CompactPackable { .. } => {
                    anyhow::bail!(
                        "compact packable deferred ticket {} encountered with page packing disabled",
                        slot_ticket
                    );
                }
            };
            let actual_data_bytes = u64::try_from(frame_count)?
                .checked_mul(FRAME_LEN_U64)
                .context("deferred placement allocation bytes overflow")?;

            let Some((first_data_offset, data_end)) = coordinator.try_place_admitted_tickets(
                slot_ticket,
                1,
                actual_data_bytes,
                |start, end| {
                    let DeferredTicketPayload::PreencodedFrames { frames, .. } = &self.slots
                        [slot_index]
                        .as_ref()
                        .expect("slot remained occupied across placement")
                        .payload
                    else {
                        anyhow::bail!("unexpected compact packable ticket in non-packed drain");
                    };
                    register(slot_ticket, frames, start, end)
                },
            )?
            else {
                return Ok(DeferredPlacementDrainOutcome {
                    placed_count,
                    busy: true,
                    budget_exhausted: false,
                    head_missing: false,
                    tail_hold: false,
                    #[cfg(feature = "bench")]
                    stamp_cpu_ns,
                    #[cfg(feature = "bench")]
                    packed_encode_cpu_ns: 0,
                });
            };

            let item = self.slots[slot_index]
                .take()
                .expect("slot remained occupied across placement");
            self.next_place_ticket = self
                .next_place_ticket
                .checked_add(1)
                .context("deferred placement cursor overflows")?;
            self.buffered -= 1;

            let post_commit_result = (|| -> Result<()> {
                let DeferredTicketPayload::PreencodedFrames {
                    base_frame_crcs,
                    mut frames,
                    ..
                } = item.payload
                else {
                    anyhow::bail!("unexpected compact packable ticket in non-packed drain");
                };
                #[cfg(feature = "bench")]
                let stamp_started = super::digest::thread_cpu_time_ns();
                for (frame_idx, &base_frame_crc) in base_frame_crcs.iter().enumerate() {
                    let start = frame_idx * WAL_V8_FRAME_LEN;
                    let end = start + WAL_V8_FRAME_LEN;
                    let frame_offset = first_data_offset
                        .checked_add(
                            u64::try_from(frame_idx)?
                                .checked_mul(FRAME_LEN_U64)
                                .context("deferred placement frame offset overflows")?,
                        )
                        .context("deferred placement frame offset overflows")?;
                    codec::stamp_deferred_data_frame_offset(
                        frame_offset,
                        base_frame_crc,
                        initial_prefix_digest,
                        &mut frames[start..end],
                    )?;
                }
                #[cfg(feature = "bench")]
                {
                    stamp_cpu_ns = stamp_cpu_ns
                        .saturating_add(cpu::codec_elapsed(|s| &mut s.stamp, stamp_started));
                }

                on_placed(PlacedDataTicket {
                    ticket_start: item.ticket,
                    ticket_end: item.ticket + 1,
                    first_data_offset,
                    data_end,
                    frames,
                })
            })();
            if let Err(error) = post_commit_result {
                coordinator.poison();
                return Err(error);
            }
            placed_count += 1;
        }

        Ok(DeferredPlacementDrainOutcome {
            placed_count,
            busy: false,
            budget_exhausted: false,
            head_missing: self.buffered > 0,
            tail_hold: false,
            #[cfg(feature = "bench")]
            stamp_cpu_ns,
            #[cfg(feature = "bench")]
            packed_encode_cpu_ns: 0,
        })
    }

    /// Drain up to `max_tickets` contiguous tickets starting at `next_place_ticket`,
    /// planning policy-homogeneous batches of `PackedData` (`k >= 2`) and standard
    /// `Data` (`k = 1` or multi-fragment) units and committing each batch under a
    /// single coordinator allocator lock acquisition.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn drain_contiguous_packed_nonblocking<P, F, A, G>(
        &mut self,
        coordinator: &WalV8ParallelCoordinator,
        physical_header_digest: [u8; 32],
        initial_prefix_digest: &WalV8Digest,
        max_tickets: usize,
        allow_head_tail_hold: bool,
        is_point_buffer: P,
        register: F,
        alloc_frame_buf: A,
        on_placed: G,
    ) -> Result<DeferredPlacementDrainOutcome>
    where
        B: DerefMut<Target = [u8]>,
        P: Fn(&B) -> bool,
        F: FnMut(bool, u64, u64) -> Result<bool>,
        A: FnMut(WalV8WriteClass, Option<std::time::Instant>) -> B,
        G: FnMut(PlacedDataTicket<B>) -> Result<()>,
    {
        self.drain_contiguous_packed_nonblocking_with_options(
            coordinator,
            physical_header_digest,
            initial_prefix_digest,
            max_tickets,
            usize::MAX,
            allow_head_tail_hold,
            false,
            is_point_buffer,
            register,
            alloc_frame_buf,
            on_placed,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn drain_contiguous_packed_nonblocking_with_options<P, F, A, G>(
        &mut self,
        coordinator: &WalV8ParallelCoordinator,
        physical_header_digest: [u8; 32],
        initial_prefix_digest: &WalV8Digest,
        max_tickets: usize,
        max_units: usize,
        allow_head_tail_hold: bool,
        full_packed_pages_only: bool,
        is_point_buffer: P,
        register: F,
        alloc_frame_buf: A,
        on_placed: G,
    ) -> Result<DeferredPlacementDrainOutcome>
    where
        B: DerefMut<Target = [u8]>,
        P: Fn(&B) -> bool,
        F: FnMut(bool, u64, u64) -> Result<bool>,
        A: FnMut(WalV8WriteClass, Option<std::time::Instant>) -> B,
        G: FnMut(PlacedDataTicket<B>) -> Result<()>,
    {
        let mut planned_units = std::mem::take(&mut self.planned_units);
        let mut placement_units = std::mem::take(&mut self.placement_units);
        planned_units.clear();
        placement_units.clear();
        let result = self.drain_contiguous_packed_nonblocking_with_scratch(
            coordinator,
            physical_header_digest,
            initial_prefix_digest,
            max_tickets,
            max_units,
            allow_head_tail_hold,
            full_packed_pages_only,
            is_point_buffer,
            register,
            alloc_frame_buf,
            on_placed,
            &mut planned_units,
            &mut placement_units,
        );
        planned_units.clear();
        placement_units.clear();
        self.planned_units = planned_units;
        self.placement_units = placement_units;
        result
    }

    #[allow(clippy::too_many_arguments)]
    fn drain_contiguous_packed_nonblocking_with_scratch<P, F, A, G>(
        &mut self,
        coordinator: &WalV8ParallelCoordinator,
        physical_header_digest: [u8; 32],
        initial_prefix_digest: &WalV8Digest,
        max_tickets: usize,
        max_units: usize,
        allow_head_tail_hold: bool,
        full_packed_pages_only: bool,
        is_point_buffer: P,
        mut register: F,
        mut alloc_frame_buf: A,
        mut on_placed: G,
        planned_units: &mut Vec<PlannedUnit>,
        placement_units: &mut Vec<WalV8PlacementUnit>,
    ) -> Result<DeferredPlacementDrainOutcome>
    where
        B: DerefMut<Target = [u8]>,
        P: Fn(&B) -> bool,
        F: FnMut(bool, u64, u64) -> Result<bool>,
        A: FnMut(WalV8WriteClass, Option<std::time::Instant>) -> B,
        G: FnMut(PlacedDataTicket<B>) -> Result<()>,
    {
        let cap_usize = self.slots.len();
        let capacity = u64::try_from(cap_usize)?;
        let next_slot = |idx: usize| if idx + 1 == cap_usize { 0 } else { idx + 1 };
        let mut placed_count = 0_usize;
        let mut placed_units = 0_usize;
        #[cfg(feature = "bench")]
        let mut stamp_cpu_ns = 0_u64;
        #[cfg(feature = "bench")]
        let mut packed_encode_cpu_ns = 0_u64;

        let inspect_packable = |item: &DeferredDataTicket<B>| -> Option<(usize, bool)> {
            match &item.payload {
                DeferredTicketPayload::CompactPackable {
                    logical_record,
                    write_class,
                    ..
                } => Some((logical_record.len(), *write_class == WalV8WriteClass::Point)),
                DeferredTicketPayload::PreencodedFrames {
                    packable_record_len,
                    frames,
                    ..
                } => (*packable_record_len).map(|len| (len, is_point_buffer(frames))),
            }
        };

        while let Some(head_ticket) = {
            let slot_index = usize::try_from(self.next_place_ticket % capacity)?;
            self.slots[slot_index].as_ref().map(|item| item.ticket)
        } {
            if head_ticket != self.next_place_ticket {
                break;
            }
            if placed_units >= max_units {
                return Ok(DeferredPlacementDrainOutcome {
                    placed_count,
                    busy: false,
                    budget_exhausted: false,
                    head_missing: false,
                    tail_hold: false,
                    #[cfg(feature = "bench")]
                    stamp_cpu_ns,
                    #[cfg(feature = "bench")]
                    packed_encode_cpu_ns,
                });
            }
            if placed_count >= max_tickets {
                return Ok(DeferredPlacementDrainOutcome {
                    placed_count,
                    busy: false,
                    budget_exhausted: true,
                    head_missing: false,
                    tail_hold: false,
                    #[cfg(feature = "bench")]
                    stamp_cpu_ns,
                    #[cfg(feature = "bench")]
                    packed_encode_cpu_ns,
                });
            }

            // Phase 1: lock-free planning of contiguous units sharing a single extent policy.
            planned_units.clear();
            placement_units.clear();
            let mut cursor = self.next_place_ticket;
            let mut cursor_slot = usize::try_from(cursor % capacity)?;
            let mut planned_tickets = 0_usize;
            let mut batch_policy: Option<bool> = None;
            let mut stop_after_commit = false;
            let remaining_budget = max_tickets - placed_count;

            while planned_tickets < remaining_budget
                && placed_units + planned_units.len() < max_units
            {
                let Some(head_item) = self.slots[cursor_slot].as_ref() else {
                    break;
                };
                if head_item.ticket != cursor {
                    break;
                }
                let unit_budget = remaining_budget - planned_tickets;

                let (planned_unit, placement_unit, unit_policy, unit_tickets, next_cursor_slot) =
                    if let Some((len0, is_point0)) = inspect_packable(head_item) {
                        let mut total_payload_bytes = len0;
                        let mut last_len = len0;
                        let mut pack_count = 1_usize;
                        let mut all_point = is_point0;
                        let max_pack = WAL_V8_PACKED_MAX_RECORDS_PER_FRAME.min(unit_budget);
                        let mut scan_slot = next_slot(cursor_slot);
                        while pack_count < max_pack {
                            let next_ticket = cursor + u64::try_from(pack_count)?;
                            let Some(next_item) = self.slots[scan_slot].as_ref() else {
                                break;
                            };
                            if next_item.ticket != next_ticket {
                                break;
                            }
                            let Some((next_len, next_is_point)) = inspect_packable(next_item)
                            else {
                                break;
                            };
                            let candidate_payload = match total_payload_bytes.checked_add(next_len)
                            {
                                Some(v) => v,
                                None => break,
                            };
                            let dir_end = WAL_V8_PACKED_HEADER_LEN
                                + (pack_count + 2) * WAL_V8_PACKED_OFFSET_ENTRY_LEN;
                            if dir_end + candidate_payload > WAL_V8_FRAME_BODY_CAPACITY {
                                break;
                            }
                            total_payload_bytes = candidate_payload;
                            last_len = next_len;
                            all_point &= next_is_point;
                            pack_count += 1;
                            scan_slot = next_slot(scan_slot);
                        }
                        if full_packed_pages_only {
                            let next_dir_end = WAL_V8_PACKED_HEADER_LEN
                                + (pack_count + 2) * WAL_V8_PACKED_OFFSET_ENTRY_LEN;
                            let another_same_size_fits = pack_count
                                < WAL_V8_PACKED_MAX_RECORDS_PER_FRAME
                                && next_dir_end
                                    .saturating_add(total_payload_bytes)
                                    .saturating_add(last_len)
                                    <= WAL_V8_FRAME_BODY_CAPACITY;
                            // Require at least two packed records and a full page so a
                            // non-packable delimiter or oversized singleton stays queued
                            // for the normal drain instead of emitting a partial frame.
                            let page_full = pack_count >= 2 && !another_same_size_fits;
                            if !page_full {
                                if !planned_units.is_empty() {
                                    stop_after_commit = true;
                                    break;
                                }
                                let tail_hold = if pack_count == 1 {
                                    const MIN_SECOND_RECORD_BYTES: usize =
                                        WAL_V8_LOGICAL_BATCH_HEADER_LEN + 1;
                                    let can_fit_second = WAL_V8_PACKED_HEADER_LEN
                                        .saturating_add(3 * WAL_V8_PACKED_OFFSET_ENTRY_LEN)
                                        .saturating_add(len0)
                                        .saturating_add(MIN_SECOND_RECORD_BYTES)
                                        <= WAL_V8_FRAME_BODY_CAPACITY;
                                    let hold_next_ticket = cursor
                                        .checked_add(1)
                                        .context("deferred placement tail-hold cursor overflows")?;
                                    let hold_next_slot = next_slot(cursor_slot);
                                    let next_missing = !self.slots[hold_next_slot]
                                        .as_ref()
                                        .is_some_and(|item| item.ticket == hold_next_ticket);
                                    can_fit_second
                                        && next_missing
                                        && coordinator.admitted_ticket_end() > hold_next_ticket
                                        && !coordinator.is_closed()
                                        && !coordinator.is_poisoned()
                                        && (placed_count > 0 || allow_head_tail_hold)
                                } else {
                                    false
                                };
                                return Ok(DeferredPlacementDrainOutcome {
                                    placed_count,
                                    busy: false,
                                    budget_exhausted: false,
                                    head_missing: false,
                                    tail_hold,
                                    #[cfg(feature = "bench")]
                                    stamp_cpu_ns,
                                    #[cfg(feature = "bench")]
                                    packed_encode_cpu_ns,
                                });
                            }
                        }
                        if pack_count >= 2 {
                            (
                                PlannedUnit::Packed {
                                    ticket_start: cursor,
                                    pack_count,
                                    all_point,
                                },
                                WalV8PlacementUnit {
                                    ticket_start: cursor,
                                    ticket_count: u64::try_from(pack_count)?,
                                    actual_data_bytes: FRAME_LEN_U64,
                                },
                                all_point,
                                pack_count,
                                scan_slot,
                            )
                        } else {
                            const MIN_SECOND_RECORD_BYTES: usize =
                                WAL_V8_LOGICAL_BATCH_HEADER_LEN + 1;
                            let can_fit_second = WAL_V8_PACKED_HEADER_LEN
                                .saturating_add(3 * WAL_V8_PACKED_OFFSET_ENTRY_LEN)
                                .saturating_add(len0)
                                .saturating_add(MIN_SECOND_RECORD_BYTES)
                                <= WAL_V8_FRAME_BODY_CAPACITY;
                            let next_ticket = cursor
                                .checked_add(1)
                                .context("deferred placement tail-hold cursor overflows")?;
                            let next_slot_index = next_slot(cursor_slot);
                            let next_missing = !self.slots[next_slot_index]
                                .as_ref()
                                .is_some_and(|item| item.ticket == next_ticket);
                            let should_hold_tail = can_fit_second
                                && next_missing
                                && coordinator.admitted_ticket_end() > next_ticket
                                && !coordinator.is_closed()
                                && !coordinator.is_poisoned();
                            if should_hold_tail {
                                if !planned_units.is_empty() {
                                    break;
                                }
                                if placed_count > 0 || allow_head_tail_hold {
                                    return Ok(DeferredPlacementDrainOutcome {
                                        placed_count,
                                        busy: false,
                                        budget_exhausted: false,
                                        head_missing: false,
                                        tail_hold: true,
                                        #[cfg(feature = "bench")]
                                        stamp_cpu_ns,
                                        #[cfg(feature = "bench")]
                                        packed_encode_cpu_ns,
                                    });
                                }
                            }
                            (
                                PlannedUnit::Single {
                                    ticket: cursor,
                                    frame_count: 1,
                                },
                                WalV8PlacementUnit {
                                    ticket_start: cursor,
                                    ticket_count: 1,
                                    actual_data_bytes: FRAME_LEN_U64,
                                },
                                is_point0,
                                1,
                                next_slot_index,
                            )
                        }
                    } else {
                        if full_packed_pages_only {
                            if !planned_units.is_empty() {
                                stop_after_commit = true;
                                break;
                            }
                            return Ok(DeferredPlacementDrainOutcome {
                                placed_count,
                                busy: false,
                                budget_exhausted: false,
                                head_missing: false,
                                tail_hold: false,
                                #[cfg(feature = "bench")]
                                stamp_cpu_ns,
                                #[cfg(feature = "bench")]
                                packed_encode_cpu_ns,
                            });
                        }
                        let (frame_count, is_point) = match &head_item.payload {
                            DeferredTicketPayload::PreencodedFrames {
                                base_frame_crcs,
                                frames,
                                ..
                            } => (base_frame_crcs.len(), is_point_buffer(frames)),
                            DeferredTicketPayload::CompactPackable { .. } => {
                                unreachable!("compact packable items are always packable")
                            }
                        };
                        let actual_data_bytes = u64::try_from(frame_count)?
                            .checked_mul(FRAME_LEN_U64)
                            .context("deferred placement allocation bytes overflow")?;
                        (
                            PlannedUnit::Single {
                                ticket: cursor,
                                frame_count,
                            },
                            WalV8PlacementUnit {
                                ticket_start: cursor,
                                ticket_count: 1,
                                actual_data_bytes,
                            },
                            is_point && frame_count == 1,
                            1,
                            next_slot(cursor_slot),
                        )
                    };

                if let Some(current_policy) = batch_policy
                    && current_policy != unit_policy
                {
                    break;
                }
                batch_policy = Some(unit_policy);
                planned_units.push(planned_unit);
                placement_units.push(placement_unit);
                cursor = cursor
                    .checked_add(u64::try_from(unit_tickets)?)
                    .context("deferred placement plan cursor overflows")?;
                cursor_slot = next_cursor_slot;
                planned_tickets += unit_tickets;
            }

            let is_point_lookahead = batch_policy.expect("planned at least one unit");
            // Phase 2: commit all planned same-policy units under one allocator lock.
            let Some((batch_start, _batch_end)) = coordinator
                .try_place_admitted_tickets_batch(placement_units, |start, end| {
                    register(is_point_lookahead, start, end)
                })?
            else {
                return Ok(DeferredPlacementDrainOutcome {
                    placed_count,
                    busy: true,
                    budget_exhausted: false,
                    head_missing: false,
                    tail_hold: false,
                    #[cfg(feature = "bench")]
                    stamp_cpu_ns,
                    #[cfg(feature = "bench")]
                    packed_encode_cpu_ns,
                });
            };

            // Phase 3: dequeue and encode each committed unit; any error poisons coordinator.
            let mut unit_offset = batch_start;
            let mut batch_placed = 0_usize;
            let batch_units = planned_units.len();
            let mut unit_slot = usize::try_from(self.next_place_ticket % capacity)?;
            for (planned_unit, placement_unit) in
                planned_units.drain(..).zip(placement_units.drain(..))
            {
                let first_data_offset = unit_offset;
                let data_end = first_data_offset
                    .checked_add(placement_unit.actual_data_bytes)
                    .context("deferred placement unit end offset overflows")?;
                unit_offset = data_end;

                match planned_unit {
                    PlannedUnit::Packed {
                        ticket_start,
                        pack_count,
                        all_point,
                    } => {
                        let ticket_end = ticket_start + u64::try_from(pack_count)?;
                        let pack_start_slot = unit_slot;
                        let mut records: [&[u8]; WAL_V8_PACKED_MAX_RECORDS_PER_FRAME] =
                            [&[]; WAL_V8_PACKED_MAX_RECORDS_PER_FRAME];
                        let encode_result = (|| -> Result<(B, u64)> {
                            let mut idx = pack_start_slot;
                            for rec_slot in records.iter_mut().take(pack_count) {
                                let item = self.slots[idx]
                                    .as_ref()
                                    .expect("packed slot remained occupied across placement");
                                match &item.payload {
                                    DeferredTicketPayload::CompactPackable {
                                        logical_record,
                                        ..
                                    } => {
                                        *rec_slot = &logical_record[..];
                                    }
                                    DeferredTicketPayload::PreencodedFrames {
                                        packable_record_len,
                                        frames,
                                        ..
                                    } => {
                                        let record_len = (*packable_record_len)
                                            .context("packed ticket lost packable_record_len")?;
                                        let end = DATA_RECORD_OFFSET
                                            .checked_add(record_len)
                                            .context("packed record slice end overflows")?;
                                        ensure!(
                                            end <= frames.len(),
                                            "packed record slice exceeds frame buffer"
                                        );
                                        *rec_slot = &frames[DATA_RECORD_OFFSET..end];
                                    }
                                }
                                idx = next_slot(idx);
                            }
                            let write_class = if all_point {
                                WalV8WriteClass::Point
                            } else {
                                WalV8WriteClass::Batch
                            };
                            let mut packed_buf = alloc_frame_buf(write_class, None);
                            #[cfg(feature = "bench")]
                            let encode_started = super::digest::thread_cpu_time_ns();
                            codec::encode_packed_data_frame_into::<true>(
                                physical_header_digest,
                                *initial_prefix_digest,
                                first_data_offset,
                                ticket_start,
                                &records[..pack_count],
                                &mut packed_buf[..WAL_V8_FRAME_LEN],
                            )?;
                            #[cfg(feature = "bench")]
                            let unit_encode_cpu_ns =
                                cpu::codec_elapsed(|s| &mut s.encode, encode_started);
                            #[cfg(not(feature = "bench"))]
                            let unit_encode_cpu_ns = 0_u64;
                            Ok((packed_buf, unit_encode_cpu_ns))
                        })();
                        let mut clear_idx = pack_start_slot;
                        for _ in 0..pack_count {
                            self.slots[clear_idx] = None;
                            clear_idx = next_slot(clear_idx);
                        }
                        unit_slot = clear_idx;
                        self.next_place_ticket = ticket_end;
                        self.buffered -= pack_count;

                        let (packed_buf, unit_encode_cpu_ns) = match encode_result {
                            Ok(v) => v,
                            Err(error) => {
                                coordinator.poison();
                                return Err(error);
                            }
                        };
                        #[cfg(feature = "bench")]
                        {
                            packed_encode_cpu_ns =
                                packed_encode_cpu_ns.saturating_add(unit_encode_cpu_ns);
                        }
                        #[cfg(not(feature = "bench"))]
                        let _ = unit_encode_cpu_ns;

                        if let Err(error) = on_placed(PlacedDataTicket {
                            ticket_start,
                            ticket_end,
                            first_data_offset,
                            data_end,
                            frames: packed_buf,
                        }) {
                            coordinator.poison();
                            return Err(error);
                        }
                        batch_placed += pack_count;
                    }
                    PlannedUnit::Single {
                        ticket,
                        frame_count: _,
                    } => {
                        let item = self.slots[unit_slot]
                            .take()
                            .expect("slot remained occupied across placement");
                        unit_slot = next_slot(unit_slot);
                        self.next_place_ticket = ticket
                            .checked_add(1)
                            .context("deferred placement cursor overflows")?;
                        self.buffered -= 1;

                        let post_commit_result = (|| -> Result<()> {
                            let frames = match item.payload {
                                DeferredTicketPayload::CompactPackable {
                                    logical_record,
                                    write_class,
                                    frame_ready_at,
                                } => {
                                    let mut buf = alloc_frame_buf(write_class, frame_ready_at);
                                    let fragment = codec::WalV8DataFragmentHeader {
                                        segment_ticket: ticket,
                                        fragment_index: 0,
                                        fragment_count: 1,
                                        batch_bytes: u64::try_from(logical_record.len())?,
                                    };
                                    #[cfg(feature = "bench")]
                                    let stamp_started = super::digest::thread_cpu_time_ns();
                                    codec::encode_data_fragment_frame_into::<true>(
                                        physical_header_digest,
                                        *initial_prefix_digest,
                                        first_data_offset,
                                        fragment,
                                        &logical_record,
                                        &mut buf[..WAL_V8_FRAME_LEN],
                                    )?;
                                    #[cfg(feature = "bench")]
                                    {
                                        stamp_cpu_ns = stamp_cpu_ns.saturating_add(
                                            cpu::codec_elapsed(|s| &mut s.stamp, stamp_started),
                                        );
                                    }
                                    buf
                                }
                                DeferredTicketPayload::PreencodedFrames {
                                    base_frame_crcs,
                                    mut frames,
                                    ..
                                } => {
                                    #[cfg(feature = "bench")]
                                    let stamp_started = super::digest::thread_cpu_time_ns();
                                    for (frame_idx, &base_frame_crc) in
                                        base_frame_crcs.iter().enumerate()
                                    {
                                        let start = frame_idx * WAL_V8_FRAME_LEN;
                                        let end = start + WAL_V8_FRAME_LEN;
                                        let frame_offset = first_data_offset
                                            .checked_add(
                                                u64::try_from(frame_idx)?
                                                    .checked_mul(FRAME_LEN_U64)
                                                    .context(
                                                        "deferred placement frame offset overflows",
                                                    )?,
                                            )
                                            .context("deferred placement frame offset overflows")?;
                                        codec::stamp_deferred_data_frame_offset(
                                            frame_offset,
                                            base_frame_crc,
                                            initial_prefix_digest,
                                            &mut frames[start..end],
                                        )?;
                                    }
                                    #[cfg(feature = "bench")]
                                    {
                                        stamp_cpu_ns = stamp_cpu_ns.saturating_add(
                                            cpu::codec_elapsed(|s| &mut s.stamp, stamp_started),
                                        );
                                    }
                                    frames
                                }
                            };
                            on_placed(PlacedDataTicket {
                                ticket_start: ticket,
                                ticket_end: ticket + 1,
                                first_data_offset,
                                data_end,
                                frames,
                            })
                        })();
                        if let Err(error) = post_commit_result {
                            coordinator.poison();
                            return Err(error);
                        }
                        batch_placed += 1;
                    }
                }
            }
            placed_count += batch_placed;
            placed_units += batch_units;
            if stop_after_commit || placed_units >= max_units {
                return Ok(DeferredPlacementDrainOutcome {
                    placed_count,
                    busy: false,
                    budget_exhausted: false,
                    head_missing: false,
                    tail_hold: false,
                    #[cfg(feature = "bench")]
                    stamp_cpu_ns,
                    #[cfg(feature = "bench")]
                    packed_encode_cpu_ns,
                });
            }
        }

        Ok(DeferredPlacementDrainOutcome {
            placed_count,
            busy: false,
            budget_exhausted: false,
            head_missing: self.buffered > 0,
            tail_hold: false,
            #[cfg(feature = "bench")]
            stamp_cpu_ns,
            #[cfg(feature = "bench")]
            packed_encode_cpu_ns,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pitr::{ArchiveEpochId, ChainAnchor, RecordedAt, SegmentId, TimelineId};
    use crate::wal::v8::codec::{
        WAL_V8_FRAME_LEN, WalV8DataFragmentHeader, WalV8FrameKind, WalV8Header,
        decode_frame_structural, encode_deferred_data_fragment_frame_into,
    };
    use crate::wal::v8::parallel::{
        WalV8ParallelConfig, WalV8ParallelCoordinator, WalV8ProgressMode,
    };
    use crate::wal::v8::prepare::{WalV8AdmissionPlan, WalV8WriteClass};
    use crate::wal::v8::worker_durability::ValidatedReadyPrefix;

    const DATA_START: u64 = (crate::wal::v8::WAL_V8_HEADER_LEN + WAL_V8_FRAME_LEN) as u64;

    fn test_coordinator(max_inflight_tickets: usize) -> Result<WalV8ParallelCoordinator> {
        let header = WalV8Header {
            timeline_id: TimelineId([1; 16]),
            archive_epoch_id: ArchiveEpochId([2; 16]),
            segment_id: SegmentId(7),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([2; 16]),
            },
            incarnation: [9; 16],
            flags: 0,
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
                max_inflight_tickets,
                max_inflight_bytes: 16 * 1024 * 1024,
                max_file_size: 16 * 1024 * 1024,
                progress_mode: WalV8ProgressMode::Cursor,
            },
        )?;
        coord.set_worker_local_execution_mode()?;
        Ok(coord)
    }

    fn deferred_plan(commit_ts: u64, fragment_count: u32) -> WalV8AdmissionPlan {
        use crate::wal::v8::codec::{
            WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY, WAL_V8_LOGICAL_BATCH_HEADER_LEN,
        };
        let count = usize::try_from(fragment_count).unwrap();
        let logical_batch_bytes = if count == 1 {
            WAL_V8_LOGICAL_BATCH_HEADER_LEN + 8
        } else {
            (count - 1) * WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY + 16
        };
        WalV8AdmissionPlan {
            commit_ts,
            recorded_at: RecordedAt {
                secs: i64::try_from(commit_ts).unwrap_or(0),
                nanos: 0,
            },
            write_class: if fragment_count == 1 {
                WalV8WriteClass::Point
            } else {
                WalV8WriteClass::Batch
            },
            logical_batch_bytes,
            #[cfg(feature = "bench")]
            operation_count: 1,
            fragment_count,
            frame_buffer_bytes: count * WAL_V8_FRAME_LEN,
            holds_preparation_bytes: false,
        }
    }

    fn encode_deferred_ticket(
        physical_header_digest: [u8; 32],
        ticket: u64,
        fragment_count: u32,
    ) -> Result<DeferredDataTicket<Vec<u8>>> {
        use crate::wal::v8::codec::{
            WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY, WAL_V8_LOGICAL_BATCH_HEADER_LEN,
        };
        let count = usize::try_from(fragment_count)?;
        let total_batch_bytes = if count == 1 {
            WAL_V8_LOGICAL_BATCH_HEADER_LEN + 8
        } else {
            (count - 1) * WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY + 16
        };
        let mut frames = vec![0_u8; count * WAL_V8_FRAME_LEN];
        let mut base_frame_crcs = smallvec::SmallVec::with_capacity(count);
        for idx in 0..count {
            let start = idx * WAL_V8_FRAME_LEN;
            let end = start + WAL_V8_FRAME_LEN;
            let payload_len = if count == 1 {
                total_batch_bytes
            } else if idx + 1 < count {
                WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY
            } else {
                16
            };
            let payload = vec![u8::try_from(ticket + 1)?; payload_len];
            let crc = encode_deferred_data_fragment_frame_into::<false>(
                physical_header_digest,
                WalV8DataFragmentHeader {
                    segment_ticket: ticket,
                    fragment_index: u32::try_from(idx)?,
                    fragment_count,
                    batch_bytes: u64::try_from(total_batch_bytes)?,
                },
                &payload,
                &mut frames[start..end],
            )?;
            base_frame_crcs.push(crc);
        }
        Ok(DeferredDataTicket {
            ticket,
            payload: DeferredTicketPayload::PreencodedFrames {
                base_frame_crcs,
                packable_record_len: None,
                frames,
            },
        })
    }

    #[test]
    fn deferred_placement_orders_out_of_order_tickets_interleaves_frontier_and_decodes_frames()
    -> Result<()> {
        let coord = test_coordinator(8)?;
        let (a0, _g0) = coord.admit_deferred_with_credit(deferred_plan(10, 1), None)?;
        let (a1, _g1) = coord.admit_deferred_with_credit(deferred_plan(20, 2), None)?;
        let (a2, _g2) = coord.admit_deferred_with_credit(deferred_plan(30, 1), None)?;
        assert_eq!((a0.segment_ticket, a0.first_data_offset), (0, 0));
        assert_eq!((a1.segment_ticket, a1.first_data_offset), (1, 0));
        assert_eq!((a2.segment_ticket, a2.first_data_offset), (2, 0));

        let snap = coord.allocator_cursors_snapshot();
        assert_eq!(snap.durable_ticket_end, 0);
        assert_eq!(snap.placed_ticket_end, 0);
        assert_eq!(snap.admitted_ticket_end, 3);
        assert_eq!(snap.unplaced_data_bytes, 4 * FRAME_LEN_U64);

        let phys = a0.physical_header_digest;
        let p0 = a0.initial_prefix_digest;
        let mut queue = WalV8DeferredPlacementQueue::new(0, 8);
        let mut placed = Vec::new();

        // Enqueue ticket 1 (2 fragments) before ticket 0: must wait for ticket 0.
        queue.enqueue(encode_deferred_ticket(phys, 1, 2)?)?;
        let out = queue.drain_contiguous_nonblocking(
            &coord,
            &p0,
            usize::MAX,
            |_, _, _, _| Ok(true),
            |item| {
                placed.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out.placed_count, 0);
        assert!(!out.busy);
        assert!(!out.budget_exhausted);
        assert!(out.head_missing);
        assert_eq!(queue.buffered_len(), 1);
        assert_eq!(coord.placed_ticket_end(), 0);

        // Enqueue ticket 0: drain budget of 1 places ticket 0 and reports budget_exhausted.
        queue.enqueue(encode_deferred_ticket(phys, 0, 1)?)?;
        let out = queue.drain_contiguous_nonblocking(
            &coord,
            &p0,
            1,
            |_, _, _, _| Ok(true),
            |item| {
                placed.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out.placed_count, 1);
        assert!(!out.busy);
        assert!(out.budget_exhausted);
        assert!(!out.head_missing);
        assert_eq!(queue.buffered_len(), 1);

        // Next drain completes ticket 1.
        let out = queue.drain_contiguous_nonblocking(
            &coord,
            &p0,
            usize::MAX,
            |_, _, _, _| Ok(true),
            |item| {
                placed.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out.placed_count, 1);
        assert!(!out.busy);
        assert!(!out.budget_exhausted);
        assert!(!out.head_missing);
        assert!(queue.is_empty());
        assert_eq!(placed[0].ticket_start, 0);
        assert_eq!(placed[0].first_data_offset, DATA_START);
        assert_eq!(placed[0].data_end, DATA_START + FRAME_LEN_U64);
        assert_eq!(placed[1].ticket_start, 1);
        assert_eq!(placed[1].first_data_offset, DATA_START + FRAME_LEN_U64);
        assert_eq!(placed[1].data_end, DATA_START + 3 * FRAME_LEN_U64);

        // Reserve a FRONTIER for [0..2) while ticket 2 is still unplaced.
        let prefix = ValidatedReadyPrefix {
            segment_incarnation: a1.segment_incarnation,
            ticket_start: 0,
            ticket_end: 2,
            prefix_digest: p0,
            tail_assignment: crate::wal::v8::prepare::WalV8BatchAssignment {
                first_data_offset: placed[1].first_data_offset,
                ..a1
            },
            tail_frame_buffer_bytes: 2 * WAL_V8_FRAME_LEN,
            reserved_bytes: 0,
            data_bytes: 3 * FRAME_LEN_U64,
            batch_ticket_count: 1,
        };
        let reservation = coord
            .try_reserve_frontier_with_validated_prefix(prefix, |_| Ok(()))?
            .expect("allocator uncontended");
        assert_eq!(reservation.preceding_ticket_end, 2);
        assert_eq!(reservation.frame_offset, DATA_START + 3 * FRAME_LEN_U64);
        let frontier_end = reservation.frame_offset + FRAME_LEN_U64;

        // Place ticket 2 after the FRONTIER frame (zero physical holes).
        queue.enqueue(encode_deferred_ticket(phys, 2, 1)?)?;
        let out = queue.drain_contiguous_nonblocking(
            &coord,
            &p0,
            usize::MAX,
            |_, _, _, _| Ok(true),
            |item| {
                placed.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out.placed_count, 1);
        assert_eq!(placed[2].ticket_start, 2);
        assert_eq!(placed[2].first_data_offset, frontier_end);
        assert_eq!(placed[2].data_end, frontier_end + FRAME_LEN_U64);
        assert_eq!(coord.placed_ticket_end(), 3);
        assert_eq!(coord.unplaced_data_bytes(), 0);

        // Every stamped frame decodes structurally at its assigned offset.
        for item in &placed {
            let count = item.frames.len() / WAL_V8_FRAME_LEN;
            for idx in 0..count {
                let start = idx * WAL_V8_FRAME_LEN;
                let end = start + WAL_V8_FRAME_LEN;
                let offset = item.first_data_offset + (idx as u64) * FRAME_LEN_U64;
                let decoded =
                    decode_frame_structural(&item.frames[start..end], offset, &phys, &p0)?;
                assert_eq!(decoded.kind, WalV8FrameKind::Data);
            }
        }

        Ok(())
    }

    #[test]
    fn deferred_placement_returns_busy_when_allocator_contended_and_rolls_back_on_register_error()
    -> Result<()> {
        let coord = test_coordinator(4)?;
        let (a0, _g0) = coord.admit_deferred_with_credit(deferred_plan(10, 1), None)?;
        let mut queue = WalV8DeferredPlacementQueue::new(0, 4);
        queue.enqueue(encode_deferred_ticket(a0.physical_header_digest, 0, 1)?)?;

        // Contended allocator: returns busy without blocking and preserves buffered ticket.
        let guard = coord.lock_allocator_for_test();
        let busy = queue.drain_contiguous_nonblocking(
            &coord,
            &a0.initial_prefix_digest,
            usize::MAX,
            |_, _, _, _| panic!("register must not run when allocator is busy"),
            |_| panic!("on_placed must not run when allocator is busy"),
        )?;
        assert_eq!(busy.placed_count, 0);
        assert!(busy.busy);
        assert!(!busy.budget_exhausted);
        assert!(!busy.head_missing);
        assert_eq!(queue.buffered_len(), 1);
        drop(guard);

        // Failing extent registration leaves queue, cursors, and unplaced bytes unchanged,
        // and does NOT poison the coordinator (pre-commit error is retryable).
        let err = queue
            .drain_contiguous_nonblocking(
                &coord,
                &a0.initial_prefix_digest,
                usize::MAX,
                |_, _, _, _| anyhow::bail!("simulated extent failure"),
                |_| panic!("on_placed must not run after register error"),
            )
            .unwrap_err()
            .to_string();
        assert!(err.contains("simulated extent failure"), "{err}");
        assert!(!coord.is_poisoned());
        assert_eq!(queue.buffered_len(), 1);
        assert_eq!(coord.placed_ticket_end(), 0);
        assert_eq!(coord.unplaced_data_bytes(), FRAME_LEN_U64);

        // Retry succeeds cleanly.
        let mut placed = Vec::new();
        let busy_register = queue.drain_contiguous_nonblocking(
            &coord,
            &a0.initial_prefix_digest,
            usize::MAX,
            |_, _, _, _| Ok(false),
            |_| panic!("on_placed must not run when register returns busy"),
        )?;
        assert_eq!(busy_register.placed_count, 0);
        assert!(busy_register.busy);
        assert!(!busy_register.budget_exhausted);
        assert!(!busy_register.head_missing);
        assert_eq!(queue.buffered_len(), 1);
        assert_eq!(coord.placed_ticket_end(), 0);
        assert_eq!(coord.unplaced_data_bytes(), FRAME_LEN_U64);

        let ok = queue.drain_contiguous_nonblocking(
            &coord,
            &a0.initial_prefix_digest,
            usize::MAX,
            |ticket, _frames, start, end| {
                assert_eq!(
                    (ticket, start, end),
                    (0, DATA_START, DATA_START + FRAME_LEN_U64)
                );
                Ok(true)
            },
            |item| {
                placed.push(item);
                Ok(())
            },
        )?;
        assert_eq!(ok.placed_count, 1);
        assert!(!ok.busy);
        assert!(!ok.budget_exhausted);
        assert!(!ok.head_missing);
        assert!(queue.is_empty());
        assert_eq!(placed.len(), 1);
        assert_eq!(coord.placed_ticket_end(), 1);
        assert_eq!(coord.unplaced_data_bytes(), 0);

        Ok(())
    }

    #[test]
    fn deferred_admission_enforces_credit_ownership_validate_plan_and_single_ticket_placement()
    -> Result<()> {
        let coord = test_coordinator(4)?;
        let other = test_coordinator(4)?;

        // P1-1: Foreign-coordinator credit must be rejected before admission.
        let mut foreign_credit =
            other.acquire_resource_credit_blocking(WAL_V8_FRAME_LEN as u64 + 64)?;
        let err = coord
            .admit_deferred_with_credit(deferred_plan(10, 1), Some(&mut foreign_credit))
            .err()
            .expect("foreign credit must be rejected")
            .to_string();
        assert!(err.contains("another coordinator"), "{err}");
        assert_eq!(coord.admitted_ticket_end(), 0);
        drop(foreign_credit);

        // P1-2: Invalid plan (mismatched frame_buffer_bytes) is rejected via shared validate_plan.
        let mut bad_plan = deferred_plan(10, 1);
        bad_plan.frame_buffer_bytes = 2 * WAL_V8_FRAME_LEN;
        assert!(coord.admit_deferred_with_credit(bad_plan, None).is_err());
        assert_eq!(coord.admitted_ticket_end(), 0);

        // P2-1: Multi-ticket placement is rejected before mutating allocator state.
        let (_a0, _g0) = coord.admit_deferred_with_credit(deferred_plan(10, 1), None)?;
        let (_a1, _g1) = coord.admit_deferred_with_credit(deferred_plan(20, 2), None)?;
        let multi_err = coord
            .try_place_admitted_tickets(0, 2, 2 * FRAME_LEN_U64, |_, _| Ok(true))
            .unwrap_err()
            .to_string();
        assert!(
            multi_err.contains("must allocate exactly one frame"),
            "{multi_err}"
        );
        assert_eq!(coord.placed_ticket_end(), 0);
        assert_eq!(coord.unplaced_data_bytes(), 3 * FRAME_LEN_U64);

        // Place ticket 0 normally (1 frame == 1 frame reserved).
        assert!(
            coord
                .try_place_admitted_tickets(0, 1, FRAME_LEN_U64, |_, _| Ok(true))?
                .is_some()
        );
        // P2 (#825): Single-ticket placement must reject actual_data_bytes < reserved bytes.
        let mismatch_err = coord
            .try_place_admitted_tickets(1, 1, FRAME_LEN_U64, |_, _| Ok(true))
            .unwrap_err()
            .to_string();
        assert!(
            mismatch_err.contains("must match reserved bytes"),
            "{mismatch_err}"
        );
        assert_eq!(coord.placed_ticket_end(), 1);
        assert_eq!(coord.unplaced_data_bytes(), 2 * FRAME_LEN_U64);

        Ok(())
    }

    #[test]
    fn deferred_placement_poisons_coordinator_on_post_commit_failures() -> Result<()> {
        // 1) Post-commit on_placed error poisons coordinator.
        {
            let coord = test_coordinator(4)?;
            let (a0, _g0) = coord.admit_deferred_with_credit(deferred_plan(10, 1), None)?;
            let mut queue = WalV8DeferredPlacementQueue::new(0, 4);
            queue.enqueue(encode_deferred_ticket(a0.physical_header_digest, 0, 1)?)?;
            let err = queue
                .drain_contiguous_nonblocking(
                    &coord,
                    &a0.initial_prefix_digest,
                    usize::MAX,
                    |_, _, _, _| Ok(true),
                    |_| anyhow::bail!("simulated on_placed failure"),
                )
                .unwrap_err()
                .to_string();
            assert!(err.contains("simulated on_placed failure"), "{err}");
            assert!(coord.is_poisoned());
        }

        // 2) Post-commit frame stamping error poisons coordinator.
        {
            let coord = test_coordinator(4)?;
            let (a0, _g0) = coord.admit_deferred_with_credit(deferred_plan(10, 1), None)?;
            let mut item = encode_deferred_ticket(a0.physical_header_digest, 0, 1)?;
            // Corrupt body_len in frame header so stamp_deferred_data_frame_offset fails.
            if let DeferredTicketPayload::PreencodedFrames { frames, .. } = &mut item.payload {
                frames[56..60].copy_from_slice(&0_u32.to_be_bytes());
            }
            let mut queue = WalV8DeferredPlacementQueue::new(0, 4);
            queue.enqueue(item)?;
            assert!(
                queue
                    .drain_contiguous_nonblocking(
                        &coord,
                        &a0.initial_prefix_digest,
                        usize::MAX,
                        |_, _, _, _| Ok(true),
                        |_| panic!("on_placed must not run after stamp failure"),
                    )
                    .is_err()
            );
            assert!(coord.is_poisoned());
        }

        // 3) Post-commit progress-ring update_placed_offset failure poisons coordinator.
        {
            let coord = test_coordinator(4)?;
            let (_a0, _g0) = coord.admit_deferred_with_credit(deferred_plan(10, 1), None)?;
            coord.corrupt_progress_ring_offset_for_test(0);
            let err = coord
                .try_place_admitted_tickets(0, 1, FRAME_LEN_U64, |_, _| Ok(true))
                .unwrap_err()
                .to_string();
            assert!(err.contains("already has a physical DATA offset"), "{err}");
            assert!(coord.is_poisoned());
        }

        Ok(())
    }

    #[test]
    fn packed_deferred_placement_packs_contiguous_small_tickets_reclaims_space_and_falls_back_for_solo_and_batch()
    -> Result<()> {
        use crate::wal::v8::codec::{WAL_V8_HEADER_FLAG_PACKED_DATA, WalV8LogicalBatchHeader};
        let header = WalV8Header {
            timeline_id: TimelineId([1; 16]),
            archive_epoch_id: ArchiveEpochId([2; 16]),
            segment_id: SegmentId(9),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([2; 16]),
            },
            incarnation: [7; 16],
            flags: WAL_V8_HEADER_FLAG_PACKED_DATA,
        };
        let p0 = header.initial_prefix_digest()?;
        let phys = header.physical_digest()?;
        let coord = WalV8ParallelCoordinator::new(
            header,
            WalV8ParallelConfig {
                next_ticket: 0,
                next_data_offset: DATA_START,
                last_commit_ts: 0,
                last_recorded_at: None,
                durable_prefix_digest: p0,
                max_inflight_tickets: 16,
                max_inflight_bytes: 16 * 1024 * 1024,
                max_file_size: 16 * 1024 * 1024,
                progress_mode: WalV8ProgressMode::Cursor,
            },
        )?;
        coord.set_worker_local_execution_mode()?;

        let make_small_ticket =
            |ticket: u64, payload_len: usize| -> Result<DeferredDataTicket<Vec<u8>>> {
                let entry_bytes = vec![u8::try_from(ticket + 0x10)?; payload_len];
                let entry_crc = crc32fast::hash(&entry_bytes);
                let mut record = Vec::with_capacity(
                    crate::wal::v8::codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN + payload_len,
                );
                let header_bytes = WalV8LogicalBatchHeader {
                    segment_ticket: ticket,
                    commit_ts: (ticket + 1) * 10,
                    recorded_at_secs: i64::try_from((ticket + 1) * 10)?,
                    recorded_at_nanos: 0,
                    entry_count: 1,
                }
                .encode_with_data_crc(
                    payload_len,
                    entry_crc,
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                )?;
                record.extend_from_slice(&header_bytes);
                record.extend_from_slice(&entry_bytes);
                let record_len = record.len();
                let mut frames = vec![0_u8; WAL_V8_FRAME_LEN];
                let crc = encode_deferred_data_fragment_frame_into::<false>(
                    phys,
                    WalV8DataFragmentHeader {
                        segment_ticket: ticket,
                        fragment_index: 0,
                        fragment_count: 1,
                        batch_bytes: u64::try_from(record_len)?,
                    },
                    &record,
                    &mut frames,
                )?;
                Ok(DeferredDataTicket {
                    ticket,
                    payload: DeferredTicketPayload::PreencodedFrames {
                        base_frame_crcs: smallvec::smallvec![crc],
                        packable_record_len: Some(record_len),
                        frames,
                    },
                })
            };

        // 1) Solo small ticket (k = 1) emits standard Data (kind = 1).
        let (_a0, _g0) = coord.admit_deferred_with_credit(deferred_plan(10, 1), None)?;
        let mut queue = WalV8DeferredPlacementQueue::new(0, 16);
        queue.enqueue(make_small_ticket(0, 1024)?)?;
        let mut placed = Vec::new();
        let out = queue.drain_contiguous_packed_nonblocking(
            &coord,
            phys,
            &p0,
            16,
            true,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |item| {
                placed.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out.placed_count, 1);
        assert_eq!(placed[0].ticket_start, 0);
        assert_eq!(placed[0].ticket_end, 1);
        let decoded0 =
            decode_frame_structural(&placed[0].frames, placed[0].first_data_offset, &phys, &p0)?;
        assert_eq!(decoded0.kind, WalV8FrameKind::Data);

        // 2) Three contiguous 1 KiB small tickets pack into ONE 4 KiB PackedData frame and reclaim
        //    8 KiB from admitted_length().
        let (_a1, _g1) = coord.admit_deferred_with_credit(deferred_plan(20, 1), None)?;
        let (_a2, _g2) = coord.admit_deferred_with_credit(deferred_plan(30, 1), None)?;
        let (_a3, _g3) = coord.admit_deferred_with_credit(deferred_plan(40, 1), None)?;
        assert_eq!(coord.admitted_length(), DATA_START + 4 * FRAME_LEN_U64);

        queue.enqueue(make_small_ticket(1, 1024)?)?;
        queue.enqueue(make_small_ticket(2, 1024)?)?;
        queue.enqueue(make_small_ticket(3, 1024)?)?;

        // Busy register rolls back all 3 tickets with zero offset allocated.
        let busy_out = queue.drain_contiguous_packed_nonblocking(
            &coord,
            phys,
            &p0,
            16,
            true,
            |_| true,
            |is_point, start, end| {
                assert!(is_point);
                assert_eq!(
                    (start, end),
                    (DATA_START + FRAME_LEN_U64, DATA_START + 2 * FRAME_LEN_U64)
                );
                Ok(false)
            },
            |_, _| panic!("alloc_frame_buf must not run when register returns busy"),
            |_| panic!("on_placed must not run when register returns busy"),
        )?;
        assert!(busy_out.busy);
        assert_eq!(queue.buffered_len(), 3);
        assert_eq!(coord.placed_ticket_end(), 1);
        assert_eq!(coord.admitted_length(), DATA_START + 4 * FRAME_LEN_U64);

        // Retry succeeds: packs tickets [1..4) into one PackedData frame at DATA_START + 4096.
        let out = queue.drain_contiguous_packed_nonblocking(
            &coord,
            phys,
            &p0,
            16,
            true,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |item| {
                placed.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out.placed_count, 3);
        assert_eq!(placed[1].ticket_start, 1);
        assert_eq!(placed[1].ticket_end, 4);
        assert_eq!(placed[1].first_data_offset, DATA_START + FRAME_LEN_U64);
        assert_eq!(placed[1].data_end, DATA_START + 2 * FRAME_LEN_U64);
        assert_eq!(coord.placed_ticket_end(), 4);
        assert_eq!(coord.placed_length(), DATA_START + 2 * FRAME_LEN_U64);
        // Reclaimed 8 KiB!
        assert_eq!(coord.admitted_length(), DATA_START + 2 * FRAME_LEN_U64);
        assert_eq!(coord.unplaced_data_bytes(), 0);
        let decoded1 =
            decode_frame_structural(&placed[1].frames, placed[1].first_data_offset, &phys, &p0)?;
        assert_eq!(decoded1.kind, WalV8FrameKind::PackedData);

        // 3) Mixed packable + multi-fragment batch emits PackedData then Data.
        let (_a4, _g4) = coord.admit_deferred_with_credit(deferred_plan(50, 1), None)?;
        let (_a5, _g5) = coord.admit_deferred_with_credit(deferred_plan(60, 1), None)?;
        let (_a6, _g6) = coord.admit_deferred_with_credit(deferred_plan(70, 2), None)?;
        queue.enqueue(make_small_ticket(4, 512)?)?;
        queue.enqueue(make_small_ticket(5, 512)?)?;
        queue.enqueue(encode_deferred_ticket(phys, 6, 2)?)?;
        let out = queue.drain_contiguous_packed_nonblocking(
            &coord,
            phys,
            &p0,
            16,
            true,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |item| {
                placed.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out.placed_count, 3);
        assert_eq!((placed[2].ticket_start, placed[2].ticket_end), (4, 6));
        assert_eq!((placed[3].ticket_start, placed[3].ticket_end), (6, 7));
        assert_eq!(
            decode_frame_structural(&placed[2].frames, placed[2].first_data_offset, &phys, &p0)?
                .kind,
            WalV8FrameKind::PackedData
        );
        assert_eq!(
            decode_frame_structural(
                &placed[3].frames[..WAL_V8_FRAME_LEN],
                placed[3].first_data_offset,
                &phys,
                &p0,
            )?
            .kind,
            WalV8FrameKind::Data
        );
        Ok(())
    }

    #[test]
    fn drain_reports_head_missing_after_partial_progress() -> Result<()> {
        let coord = test_coordinator(8)?;
        let (a0, _g0) = coord.admit_deferred_with_credit(deferred_plan(10, 1), None)?;
        let (_a1, _g1) = coord.admit_deferred_with_credit(deferred_plan(20, 1), None)?;
        let (_a2, _g2) = coord.admit_deferred_with_credit(deferred_plan(30, 1), None)?;
        let phys = a0.physical_header_digest;
        let p0 = a0.initial_prefix_digest;

        let mut queue = WalV8DeferredPlacementQueue::new(0, 8);
        queue.enqueue(encode_deferred_ticket(phys, 0, 1)?)?;
        queue.enqueue(encode_deferred_ticket(phys, 2, 1)?)?;

        let mut placed = Vec::new();
        let out = queue.drain_contiguous_nonblocking(
            &coord,
            &p0,
            16,
            |_, _, _, _| Ok(true),
            |item| {
                placed.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out.placed_count, 1);
        assert!(!out.busy);
        assert!(!out.budget_exhausted);
        assert!(
            out.head_missing,
            "partial drain followed by missing ticket 1 must report head_missing"
        );
        assert_eq!(queue.buffered_len(), 1);

        queue.enqueue(encode_deferred_ticket(phys, 1, 1)?)?;
        let out = queue.drain_contiguous_nonblocking(
            &coord,
            &p0,
            16,
            |_, _, _, _| Ok(true),
            |item| {
                placed.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out.placed_count, 2);
        assert!(!out.head_missing);
        assert!(queue.is_empty());
        assert_eq!(placed.len(), 3);
        Ok(())
    }

    #[test]
    fn compact_packable_batch_drain_packs_multi_handles_solo_and_splits_policy_boundaries()
    -> Result<()> {
        use crate::wal::v8::codec::{WAL_V8_HEADER_FLAG_PACKED_DATA, WalV8LogicalBatchHeader};
        let header = WalV8Header {
            timeline_id: TimelineId([3; 16]),
            archive_epoch_id: ArchiveEpochId([4; 16]),
            segment_id: SegmentId(11),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([4; 16]),
            },
            incarnation: [5; 16],
            flags: WAL_V8_HEADER_FLAG_PACKED_DATA,
        };
        let p0 = header.initial_prefix_digest()?;
        let phys = header.physical_digest()?;
        let make_compact =
            |ticket: u64, payload_len: usize| -> Result<DeferredDataTicket<Vec<u8>>> {
                let entry_bytes = vec![u8::try_from(ticket + 0x20)?; payload_len];
                let entry_crc = crc32fast::hash(&entry_bytes);
                let mut record = Vec::with_capacity(WAL_V8_LOGICAL_BATCH_HEADER_LEN + payload_len);
                let hdr = WalV8LogicalBatchHeader {
                    segment_ticket: ticket,
                    commit_ts: (ticket + 1) * 10,
                    recorded_at_secs: i64::try_from((ticket + 1) * 10)?,
                    recorded_at_nanos: 0,
                    entry_count: 1,
                }
                .encode_with_data_crc(
                    payload_len,
                    entry_crc,
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                )?;
                record.extend_from_slice(&hdr);
                record.extend_from_slice(&entry_bytes);
                Ok(DeferredDataTicket {
                    ticket,
                    payload: DeferredTicketPayload::CompactPackable {
                        logical_record: record,
                        write_class: WalV8WriteClass::Point,
                        frame_ready_at: None,
                    },
                })
            };

        // 1) 7 contiguous 1 KiB CompactPackable tickets commit in ONE batch placement as 3 + 3
        //    PackedData frames + 1 solo kind=1 Data frame.
        let coord = WalV8ParallelCoordinator::new(
            header,
            WalV8ParallelConfig {
                next_ticket: 0,
                next_data_offset: DATA_START,
                last_commit_ts: 0,
                last_recorded_at: None,
                durable_prefix_digest: p0,
                max_inflight_tickets: 16,
                max_inflight_bytes: 16 * 1024 * 1024,
                max_file_size: 16 * 1024 * 1024,
                progress_mode: WalV8ProgressMode::Cursor,
            },
        )?;
        coord.set_worker_local_execution_mode()?;
        let mut guards = Vec::new();
        let mut queue = WalV8DeferredPlacementQueue::new(0, 16);
        for t in 0..7_u64 {
            let (_a, g) = coord.admit_deferred_with_credit(deferred_plan((t + 1) * 10, 1), None)?;
            guards.push(g);
            queue.enqueue(make_compact(t, 1024)?)?;
        }
        let mut register_calls = Vec::new();
        let mut placed = Vec::new();
        let out = queue.drain_contiguous_packed_nonblocking(
            &coord,
            phys,
            &p0,
            16,
            true,
            |_| true,
            |is_point, start, end| {
                register_calls.push((is_point, start, end));
                Ok(true)
            },
            |_, _| vec![0xFF_u8; WAL_V8_FRAME_LEN],
            |item| {
                placed.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out.placed_count, 7);
        assert_eq!(
            register_calls,
            vec![(true, DATA_START, DATA_START + 3 * FRAME_LEN_U64)]
        );
        assert_eq!(placed.len(), 3);
        assert_eq!((placed[0].ticket_start, placed[0].ticket_end), (0, 3));
        assert_eq!((placed[1].ticket_start, placed[1].ticket_end), (3, 6));
        assert_eq!((placed[2].ticket_start, placed[2].ticket_end), (6, 7));
        assert_eq!(
            decode_frame_structural(&placed[0].frames, placed[0].first_data_offset, &phys, &p0)?
                .kind,
            WalV8FrameKind::PackedData
        );
        assert_eq!(
            decode_frame_structural(&placed[1].frames, placed[1].first_data_offset, &phys, &p0)?
                .kind,
            WalV8FrameKind::PackedData
        );
        assert_eq!(
            decode_frame_structural(&placed[2].frames, placed[2].first_data_offset, &phys, &p0)?
                .kind,
            WalV8FrameKind::Data
        );
        drop(guards);

        // 2) Policy boundary split: Point followed by 2-frame Batch triggers two register calls.
        let coord2 = WalV8ParallelCoordinator::new(
            header,
            WalV8ParallelConfig {
                next_ticket: 0,
                next_data_offset: DATA_START,
                last_commit_ts: 0,
                last_recorded_at: None,
                durable_prefix_digest: p0,
                max_inflight_tickets: 16,
                max_inflight_bytes: 16 * 1024 * 1024,
                max_file_size: 16 * 1024 * 1024,
                progress_mode: WalV8ProgressMode::Cursor,
            },
        )?;
        coord2.set_worker_local_execution_mode()?;
        let (_p0a, g0) = coord2.admit_deferred_with_credit(deferred_plan(10, 1), None)?;
        let (_b1a, g1) = coord2.admit_deferred_with_credit(deferred_plan(20, 2), None)?;
        let mut queue2 = WalV8DeferredPlacementQueue::new(0, 16);
        queue2.enqueue(make_compact(0, 512)?)?;
        queue2.enqueue(encode_deferred_ticket(phys, 1, 2)?)?;
        let mut policy_calls = Vec::new();
        let mut placed2 = Vec::new();
        let out2 = queue2.drain_contiguous_packed_nonblocking(
            &coord2,
            phys,
            &p0,
            16,
            true,
            |frames| frames.len() == WAL_V8_FRAME_LEN,
            |is_point, start, end| {
                policy_calls.push((is_point, start, end));
                Ok(true)
            },
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |item| {
                placed2.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out2.placed_count, 2);
        assert_eq!(
            policy_calls,
            vec![
                (true, DATA_START, DATA_START + FRAME_LEN_U64),
                (
                    false,
                    DATA_START + FRAME_LEN_U64,
                    DATA_START + 3 * FRAME_LEN_U64
                ),
            ]
        );
        drop((g0, g1));
        Ok(())
    }

    #[test]
    fn tail_ticket_hold_protects_inflight_packable_tail_without_penalizing_c1_or_bounded_deadline()
    -> Result<()> {
        use crate::wal::v8::codec::{WAL_V8_HEADER_FLAG_PACKED_DATA, WalV8LogicalBatchHeader};
        let header = WalV8Header {
            timeline_id: TimelineId([6; 16]),
            archive_epoch_id: ArchiveEpochId([7; 16]),
            segment_id: SegmentId(12),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([7; 16]),
            },
            incarnation: [8; 16],
            flags: WAL_V8_HEADER_FLAG_PACKED_DATA,
        };
        let p0 = header.initial_prefix_digest()?;
        let phys = header.physical_digest()?;
        let make_compact =
            |ticket: u64, payload_len: usize| -> Result<DeferredDataTicket<Vec<u8>>> {
                let entry_bytes = vec![u8::try_from(ticket + 0x30)?; payload_len];
                let entry_crc = crc32fast::hash(&entry_bytes);
                let mut record = Vec::with_capacity(WAL_V8_LOGICAL_BATCH_HEADER_LEN + payload_len);
                let hdr = WalV8LogicalBatchHeader {
                    segment_ticket: ticket,
                    commit_ts: (ticket + 1) * 10,
                    recorded_at_secs: i64::try_from((ticket + 1) * 10)?,
                    recorded_at_nanos: 0,
                    entry_count: 1,
                }
                .encode_with_data_crc(
                    payload_len,
                    entry_crc,
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                )?;
                record.extend_from_slice(&hdr);
                record.extend_from_slice(&entry_bytes);
                Ok(DeferredDataTicket {
                    ticket,
                    payload: DeferredTicketPayload::CompactPackable {
                        logical_record: record,
                        write_class: WalV8WriteClass::Point,
                        frame_ready_at: None,
                    },
                })
            };
        let new_coord = || -> Result<WalV8ParallelCoordinator> {
            let coord = WalV8ParallelCoordinator::new(
                header,
                WalV8ParallelConfig {
                    next_ticket: 0,
                    next_data_offset: DATA_START,
                    last_commit_ts: 0,
                    last_recorded_at: None,
                    durable_prefix_digest: p0,
                    max_inflight_tickets: 16,
                    max_inflight_bytes: 16 * 1024 * 1024,
                    max_file_size: 16 * 1024 * 1024,
                    progress_mode: WalV8ProgressMode::Cursor,
                },
            )?;
            coord.set_worker_local_execution_mode()?;
            Ok(coord)
        };

        // 1) C = 1: admitted_ticket_end == 1, ticket 0 queued -> emits solo immediately.
        let coord1 = new_coord()?;
        let (_a0, _g0) = coord1.admit_deferred_with_credit(deferred_plan(10, 1), None)?;
        let mut q1 = WalV8DeferredPlacementQueue::new(0, 16);
        q1.enqueue(make_compact(0, 1024)?)?;
        let mut placed1 = Vec::new();
        let out1 = q1.drain_contiguous_packed_nonblocking(
            &coord1,
            phys,
            &p0,
            16,
            true,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |item| {
                placed1.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out1.placed_count, 1);
        assert!(!out1.tail_hold);
        assert!(!out1.head_missing);
        assert_eq!(
            decode_frame_structural(&placed1[0].frames, placed1[0].first_data_offset, &phys, &p0)?
                .kind,
            WalV8FrameKind::Data
        );

        // 2) 5 admitted, 0..=3 queued -> drains [0..3) as PackedData, holds 3, then packs [3..5).
        let coord2 = new_coord()?;
        let mut guards2 = Vec::new();
        for t in 0..5_u64 {
            let (_a, g) =
                coord2.admit_deferred_with_credit(deferred_plan((t + 1) * 10, 1), None)?;
            guards2.push(g);
        }
        let mut q2 = WalV8DeferredPlacementQueue::new(0, 16);
        for t in 0..4_u64 {
            q2.enqueue(make_compact(t, 1024)?)?;
        }
        let mut placed2 = Vec::new();
        let out2a = q2.drain_contiguous_packed_nonblocking(
            &coord2,
            phys,
            &p0,
            16,
            true,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |item| {
                placed2.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out2a.placed_count, 3);
        assert!(out2a.tail_hold);
        assert!(!out2a.head_missing);
        assert_eq!(q2.buffered_len(), 1);
        assert_eq!(q2.next_place_ticket(), 3);
        assert_eq!(placed2.len(), 1);
        assert_eq!((placed2[0].ticket_start, placed2[0].ticket_end), (0, 3));
        assert_eq!(
            decode_frame_structural(&placed2[0].frames, placed2[0].first_data_offset, &phys, &p0)?
                .kind,
            WalV8FrameKind::PackedData
        );

        q2.enqueue(make_compact(4, 1024)?)?;
        let out2b = q2.drain_contiguous_packed_nonblocking(
            &coord2,
            phys,
            &p0,
            16,
            true,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |item| {
                placed2.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out2b.placed_count, 2);
        assert!(!out2b.tail_hold);
        assert!(q2.is_empty());
        assert_eq!(placed2.len(), 2);
        assert_eq!((placed2[1].ticket_start, placed2[1].ticket_end), (3, 5));
        assert_eq!(
            decode_frame_structural(&placed2[1].frames, placed2[1].first_data_offset, &phys, &p0)?
                .kind,
            WalV8FrameKind::PackedData
        );
        drop(guards2);

        // 3) Single head ticket 0 with 1 admitted but missing: holds when allowed, emits on expiry.
        let coord3 = new_coord()?;
        let (_a30, _g30) = coord3.admit_deferred_with_credit(deferred_plan(10, 1), None)?;
        let (_a31, _g31) = coord3.admit_deferred_with_credit(deferred_plan(20, 1), None)?;
        let mut q3 = WalV8DeferredPlacementQueue::new(0, 16);
        q3.enqueue(make_compact(0, 1024)?)?;
        let mut placed3 = Vec::new();
        let out3a = q3.drain_contiguous_packed_nonblocking(
            &coord3,
            phys,
            &p0,
            16,
            true,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |item| {
                placed3.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out3a.placed_count, 0);
        assert!(out3a.tail_hold);
        assert!(placed3.is_empty());

        let out3b = q3.drain_contiguous_packed_nonblocking(
            &coord3,
            phys,
            &p0,
            16,
            false,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |item| {
                placed3.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out3b.placed_count, 1);
        assert!(!out3b.tail_hold);
        assert_eq!(placed3.len(), 1);
        assert_eq!(
            decode_frame_structural(&placed3[0].frames, placed3[0].first_data_offset, &phys, &p0)?
                .kind,
            WalV8FrameKind::Data
        );

        // 4) Packable ticket 0 followed by already-queued multi-fragment ticket 1 does not hold.
        let coord4 = new_coord()?;
        let (_a40, _g40) = coord4.admit_deferred_with_credit(deferred_plan(10, 1), None)?;
        let (_a41, _g41) = coord4.admit_deferred_with_credit(deferred_plan(20, 2), None)?;
        let mut q4 = WalV8DeferredPlacementQueue::new(0, 16);
        q4.enqueue(make_compact(0, 1024)?)?;
        q4.enqueue(encode_deferred_ticket(phys, 1, 2)?)?;
        let mut placed4 = Vec::new();
        let out4 = q4.drain_contiguous_packed_nonblocking(
            &coord4,
            phys,
            &p0,
            16,
            true,
            |frames| frames.len() == WAL_V8_FRAME_LEN,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |item| {
                placed4.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out4.placed_count, 2);
        assert!(!out4.tail_hold);
        assert!(q4.is_empty());
        assert_eq!(placed4.len(), 2);
        assert_eq!((placed4[0].ticket_start, placed4[0].ticket_end), (0, 1));
        assert_eq!((placed4[1].ticket_start, placed4[1].ticket_end), (1, 2));

        // 5) Oversized packable record (4008 B) leaves no room for a second record (>= 49 B), so it
        //    must emit solo immediately without holding even when ticket 1 is admitted.
        let coord5 = new_coord()?;
        let (_a50, _g50) = coord5.admit_deferred_with_credit(deferred_plan(10, 1), None)?;
        let (_a51, _g51) = coord5.admit_deferred_with_credit(deferred_plan(20, 1), None)?;
        let mut q5 = WalV8DeferredPlacementQueue::new(0, 16);
        let max_payload = WAL_V8_PACKED_MAX_RECORD_BYTES - WAL_V8_LOGICAL_BATCH_HEADER_LEN;
        q5.enqueue(make_compact(0, max_payload)?)?;
        let mut placed5 = Vec::new();
        let out5 = q5.drain_contiguous_packed_nonblocking(
            &coord5,
            phys,
            &p0,
            16,
            true,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |item| {
                placed5.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out5.placed_count, 1);
        assert!(!out5.tail_hold);
        assert!(q5.is_empty());
        assert_eq!(placed5.len(), 1);
        assert_eq!(
            decode_frame_structural(&placed5[0].frames, placed5[0].first_data_offset, &phys, &p0)?
                .kind,
            WalV8FrameKind::Data
        );
        Ok(())
    }

    #[test]
    fn drain_contiguous_packed_reuses_scratch_and_packs_over_8_small_records() -> Result<()> {
        let capacity = 16_usize;
        let start_ticket = 13_u64; // wraps slots 15 -> 0..10
        let header = WalV8Header {
            timeline_id: TimelineId([1; 16]),
            archive_epoch_id: ArchiveEpochId([2; 16]),
            segment_id: SegmentId(7),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([2; 16]),
            },
            incarnation: [9; 16],
            flags: 0,
        };
        let phys = header.physical_digest()?;
        let p0 = header.initial_prefix_digest()?;
        let coord = WalV8ParallelCoordinator::new(
            header,
            WalV8ParallelConfig {
                next_ticket: start_ticket,
                next_data_offset: DATA_START,
                last_commit_ts: 1,
                last_recorded_at: Some(crate::pitr::RecordedAt { secs: 1, nanos: 0 }),
                durable_prefix_digest: p0,
                max_inflight_tickets: capacity,
                max_inflight_bytes: 16 * 1024 * 1024,
                max_file_size: 16 * 1024 * 1024,
                progress_mode: WalV8ProgressMode::Cursor,
            },
        )?;
        coord.set_worker_local_execution_mode()?;
        let mut queue = WalV8DeferredPlacementQueue::new(start_ticket, capacity);

        let make_compact =
            |ticket: u64, payload_len: usize| -> Result<DeferredDataTicket<Vec<u8>>> {
                let mut logical_record = vec![0_u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN + payload_len];
                logical_record[0..8].copy_from_slice(&ticket.to_le_bytes());
                logical_record[8..].fill((ticket & 0xff) as u8);
                Ok(DeferredDataTicket {
                    ticket,
                    payload: DeferredTicketPayload::CompactPackable {
                        logical_record,
                        write_class: WalV8WriteClass::Point,
                        frame_ready_at: None,
                    },
                })
            };

        let mut guards = Vec::new();
        // 14 contiguous 256 B records (payload 208 B + 48 B header = 256 B each) span wrap-around.
        for i in 0..14_u64 {
            let ticket = start_ticket + i;
            let (_, guard) = coord.admit_deferred_with_credit(deferred_plan(100 + i, 1), None)?;
            guards.push(guard);
            queue.enqueue(make_compact(ticket, 208)?)?;
        }
        let mut placed = Vec::new();
        let out = queue.drain_contiguous_packed_nonblocking(
            &coord,
            phys,
            &p0,
            capacity,
            false,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |item| {
                placed.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out.placed_count, 14);
        assert!(queue.is_empty());
        assert!(queue.planned_units.is_empty());
        assert!(queue.placement_units.is_empty());
        assert!(queue.planned_units.capacity() >= 1);
        assert!(queue.placement_units.capacity() >= 1);
        assert_eq!(placed.len(), 1);
        assert_eq!(
            (placed[0].ticket_start, placed[0].ticket_end),
            (start_ticket, start_ticket + 14)
        );
        let decoded =
            decode_frame_structural(&placed[0].frames, placed[0].first_data_offset, &phys, &p0)?;
        assert_eq!(decoded.kind, WalV8FrameKind::PackedData);
        let view = codec::WalV8PackedDataHeader::decode_body(&decoded.body)?;
        assert_eq!(view.header().first_segment_ticket, start_ticket);
        assert_eq!(view.record_count(), 14);
        for i in 0..14_usize {
            let expected_ticket = start_ticket + i as u64;
            let rec = view.record(i)?;
            assert_eq!(rec.len(), WAL_V8_LOGICAL_BATCH_HEADER_LEN + 208);
            assert_eq!(&rec[0..8], &expected_ticket.to_le_bytes());
            let fill = (expected_ticket & 0xff) as u8;
            assert!(
                rec[8..].iter().all(|&b| b == fill),
                "record {i} payload mismatch for ticket {expected_ticket}"
            );
        }
        let cap_planned = queue.planned_units.capacity();
        let cap_placement = queue.placement_units.capacity();

        // Post-commit error in `on_placed` clears scratch buffers, retains capacity, and poisons.
        for i in 0..2_u64 {
            let ticket = start_ticket + 14 + i;
            let (_, guard) = coord.admit_deferred_with_credit(deferred_plan(200 + i, 1), None)?;
            guards.push(guard);
            queue.enqueue(make_compact(ticket, 208)?)?;
        }
        let err = queue.drain_contiguous_packed_nonblocking(
            &coord,
            phys,
            &p0,
            capacity,
            false,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |_| anyhow::bail!("injected on_placed failure"),
        );
        assert!(err.is_err());
        assert!(coord.is_poisoned());
        assert!(queue.is_empty());
        assert!(queue.planned_units.is_empty());
        assert!(queue.placement_units.is_empty());
        assert_eq!(queue.planned_units.capacity(), cap_planned);
        assert_eq!(queue.placement_units.capacity(), cap_placement);
        drop(guards);
        Ok(())
    }

    #[test]
    fn packed_drain_full_pages_only_emits_full_1k_page_and_holds_partial_256b() -> Result<()> {
        let capacity = 16;
        let coord = test_coordinator(32)?;
        let phys = [0x11_u8; 32];
        let p0: WalV8Digest = [0x22_u8; 32];
        let mut queue = WalV8DeferredPlacementQueue::<Vec<u8>>::new(0, capacity);
        let mut guards = Vec::new();
        let make_compact =
            |ticket: u64, payload_len: usize| -> Result<DeferredDataTicket<Vec<u8>>> {
                let mut logical_record =
                    vec![(ticket & 0xff) as u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN + payload_len];
                logical_record[0..8].copy_from_slice(&ticket.to_le_bytes());
                Ok(DeferredDataTicket {
                    ticket,
                    payload: DeferredTicketPayload::CompactPackable {
                        logical_record,
                        write_class: WalV8WriteClass::Point,
                        frame_ready_at: None,
                    },
                })
            };

        // 5 x 1 KiB tickets: 3 fill one 4 KiB page, trailing 2 stay buffered.
        for i in 0..5_u64 {
            let (_, guard) = coord.admit_deferred_with_credit(deferred_plan(i + 1, 1), None)?;
            guards.push(guard);
            queue.enqueue(make_compact(i, 1024)?)?;
        }
        let mut placed = Vec::new();
        let out = queue.drain_contiguous_packed_nonblocking_with_options(
            &coord,
            phys,
            &p0,
            16,
            usize::MAX,
            true,
            true,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |item| {
                placed.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out.placed_count, 3);
        assert!(!out.budget_exhausted);
        assert!(!out.head_missing);
        assert!(!out.tail_hold);
        assert_eq!(placed.len(), 1);
        assert_eq!(placed[0].ticket_start..placed[0].ticket_end, 0..3);
        assert_eq!(queue.buffered_len(), 2);

        // Drain remaining 2 x 1 KiB normally, then test 3 x 256 B (partial page -> 0 placed, no
        // lock).
        let out_rest = queue.drain_contiguous_packed_nonblocking(
            &coord,
            phys,
            &p0,
            16,
            false,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |_| Ok(()),
        )?;
        assert_eq!(out_rest.placed_count, 2);
        assert!(queue.is_empty());

        for i in 5..8_u64 {
            let (_, guard) = coord.admit_deferred_with_credit(deferred_plan(i + 1, 1), None)?;
            guards.push(guard);
            queue.enqueue(make_compact(i, 256)?)?;
        }
        let mut locked = false;
        let out_256 = queue.drain_contiguous_packed_nonblocking_with_options(
            &coord,
            phys,
            &p0,
            16,
            usize::MAX,
            true,
            true,
            |_| true,
            |_, _, _| {
                locked = true;
                Ok(true)
            },
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |_| Ok(()),
        )?;
        assert_eq!(out_256.placed_count, 0);
        assert!(!out_256.tail_hold);
        assert!(!locked);
        assert_eq!(queue.buffered_len(), 3);
        drop(guards);
        Ok(())
    }

    #[test]
    fn packed_drain_full_pages_only_respects_max_units_cap() -> Result<()> {
        let capacity = 16;
        let coord = test_coordinator(32)?;
        let phys = [0x33_u8; 32];
        let p0: WalV8Digest = [0x44_u8; 32];
        let mut queue = WalV8DeferredPlacementQueue::<Vec<u8>>::new(0, capacity);
        let mut guards = Vec::new();
        for i in 0..6_u64 {
            let (_, guard) = coord.admit_deferred_with_credit(deferred_plan(i + 1, 1), None)?;
            guards.push(guard);
            let mut logical_record = vec![0x55_u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN + 1024];
            logical_record[0..8].copy_from_slice(&i.to_le_bytes());
            queue.enqueue(DeferredDataTicket {
                ticket: i,
                payload: DeferredTicketPayload::CompactPackable {
                    logical_record,
                    write_class: WalV8WriteClass::Point,
                    frame_ready_at: None,
                },
            })?;
        }
        let mut placed = Vec::new();
        let out = queue.drain_contiguous_packed_nonblocking_with_options(
            &coord,
            phys,
            &p0,
            16,
            1,
            true,
            true,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |item| {
                placed.push(item);
                Ok(())
            },
        )?;
        assert_eq!(out.placed_count, 3);
        assert!(!out.budget_exhausted);
        assert!(!out.head_missing);
        assert_eq!(placed.len(), 1);
        assert_eq!(queue.buffered_len(), 3);
        drop(guards);
        Ok(())
    }

    #[test]
    fn packed_drain_full_pages_only_holds_partial_before_non_packable_and_large_singleton()
    -> Result<()> {
        let capacity = 16;
        let coord = test_coordinator(32)?;
        let phys = [0x55_u8; 32];
        let p0: WalV8Digest = [0x66_u8; 32];
        let mut queue = WalV8DeferredPlacementQueue::<Vec<u8>>::new(0, capacity);
        let mut guards = Vec::new();
        let make_compact = |ticket: u64, payload_len: usize| -> DeferredDataTicket<Vec<u8>> {
            let mut logical_record =
                vec![(ticket & 0xff) as u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN + payload_len];
            logical_record[0..8].copy_from_slice(&ticket.to_le_bytes());
            DeferredDataTicket {
                ticket,
                payload: DeferredTicketPayload::CompactPackable {
                    logical_record,
                    write_class: WalV8WriteClass::Point,
                    frame_ready_at: None,
                },
            }
        };

        // 1) 1 x 256 B packable followed by a non-packable PreencodedFrames ticket.
        let (_, g0) = coord.admit_deferred_with_credit(deferred_plan(1, 1), None)?;
        let (_, g1) = coord.admit_deferred_with_credit(deferred_plan(2, 1), None)?;
        guards.extend([g0, g1]);
        queue.enqueue(make_compact(0, 256))?;
        queue.enqueue(encode_deferred_ticket(phys, 1, 1)?)?;
        let mut registered = false;
        let out = queue.drain_contiguous_packed_nonblocking_with_options(
            &coord,
            phys,
            &p0,
            16,
            usize::MAX,
            true,
            true,
            |_| true,
            |_, _, _| {
                registered = true;
                Ok(true)
            },
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |_| Ok(()),
        )?;
        assert_eq!(out.placed_count, 0);
        assert!(!registered);
        assert_eq!(queue.buffered_len(), 2);
        let normal = queue.drain_contiguous_packed_nonblocking(
            &coord,
            phys,
            &p0,
            16,
            false,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |_| Ok(()),
        )?;
        assert_eq!(normal.placed_count, 2);
        assert!(queue.is_empty());

        // 2) 2 x 256 B packable followed by a non-packable PreencodedFrames ticket.
        for t in 2..5_u64 {
            let (_, g) = coord.admit_deferred_with_credit(deferred_plan(t + 1, 1), None)?;
            guards.push(g);
        }
        queue.enqueue(make_compact(2, 256))?;
        queue.enqueue(make_compact(3, 256))?;
        queue.enqueue(encode_deferred_ticket(phys, 4, 1)?)?;
        registered = false;
        let out2 = queue.drain_contiguous_packed_nonblocking_with_options(
            &coord,
            phys,
            &p0,
            16,
            usize::MAX,
            true,
            true,
            |_| true,
            |_, _, _| {
                registered = true;
                Ok(true)
            },
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |_| Ok(()),
        )?;
        assert_eq!(out2.placed_count, 0);
        assert!(!registered);
        assert_eq!(queue.buffered_len(), 3);
        let normal2 = queue.drain_contiguous_packed_nonblocking(
            &coord,
            phys,
            &p0,
            16,
            false,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |_| Ok(()),
        )?;
        assert_eq!(normal2.placed_count, 3);
        assert!(queue.is_empty());

        // 3) 1 x oversized packable (2500 B; two do not fit in a single frame body).
        let (_, g5) = coord.admit_deferred_with_credit(deferred_plan(6, 1), None)?;
        guards.push(g5);
        queue.enqueue(make_compact(5, 2500))?;
        registered = false;
        let out3 = queue.drain_contiguous_packed_nonblocking_with_options(
            &coord,
            phys,
            &p0,
            16,
            usize::MAX,
            true,
            true,
            |_| true,
            |_, _, _| {
                registered = true;
                Ok(true)
            },
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |_| Ok(()),
        )?;
        assert_eq!(out3.placed_count, 0);
        assert!(!registered);
        assert_eq!(queue.buffered_len(), 1);
        let normal3 = queue.drain_contiguous_packed_nonblocking(
            &coord,
            phys,
            &p0,
            16,
            false,
            |_| true,
            |_, _, _| Ok(true),
            |_, _| vec![0_u8; WAL_V8_FRAME_LEN],
            |_| Ok(()),
        )?;
        assert_eq!(normal3.placed_count, 1);
        assert!(queue.is_empty());
        drop(guards);
        Ok(())
    }
}
