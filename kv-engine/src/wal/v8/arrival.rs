//! Worker-local sampling for deferred DATA. Each row belongs to the durability state at staging.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct ArrivalDiagnostics {
    pub idle: ArrivalRow,
    pub ready: ArrivalRow,
    pub inflight: ArrivalRow,
    pub deadline_overshoot_ns: u64,
    pub deadline_overshoot_hist: [u64; 9],
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct ArrivalRow {
    pub sqes: u64,
    pub frames: u64,
    pub queue_empty: u64,
    pub empty_samples: u64,
    pub unpublished_estimate_sum: u64,
    pub unplaced_sum: u64,
    pub incoming_sum: u64,
    pub buffered_sum: u64,
    pub pending_extent_sum: u64,
    pub head_buffered: u64,
    pub tail_held: u64,
    pub no_unplaced: u64,
    pub offset_gap: u64,
    pub contiguous_ns_hist: [u64; 9],
}

#[derive(Default)]
pub(crate) struct Counters {
    pub rows: [Row; 3],
    overshoot: AtomicU64,
    late: [AtomicU64; 9],
}

#[derive(Default)]
pub(crate) struct Row {
    pub sqes: AtomicU64,
    pub frames: AtomicU64,
    queue_empty: AtomicU64,
    empty_samples: AtomicU64,
    pub unpublished_estimate_sum: AtomicU64,
    pub unplaced_sum: AtomicU64,
    pub incoming_sum: AtomicU64,
    pub buffered_sum: AtomicU64,
    pub pending_extent_sum: AtomicU64,
    pub head_buffered: AtomicU64,
    pub tail_held: AtomicU64,
    pub no_unplaced: AtomicU64,
    offset_gap: AtomicU64,
    contiguous: [AtomicU64; 9],
}

impl Row {
    pub fn record_pending_extent<'a, B: 'a>(
        &self,
        pending: impl Iterator<Item = &'a super::placement::PlacedDataTicket<B>>,
    ) {
        // One packed frame may represent multiple logical tickets.
        let tickets: u64 = pending
            .map(|item| item.ticket_end - item.ticket_start)
            .sum();
        self.pending_extent_sum.fetch_add(tickets, Relaxed);
    }
}

fn bucket(ns: u64) -> usize {
    [1000, 2000, 5000, 10000, 20000, 50000, 100000, 1000000].partition_point(|&upper| upper < ns)
}

impl Counters {
    pub fn expired(&self, wait_ns: u64, limit_ns: u64) {
        let late = wait_ns.saturating_sub(limit_ns);
        self.overshoot.fetch_add(late, Relaxed);
        self.late[bucket(late)].fetch_add(1, Relaxed);
    }

    pub fn snapshot(&self) -> ArrivalDiagnostics {
        let [idle, ready, inflight] = self.rows.each_ref().map(|r| ArrivalRow {
            sqes: r.sqes.load(Relaxed),
            frames: r.frames.load(Relaxed),
            queue_empty: r.queue_empty.load(Relaxed),
            empty_samples: r.empty_samples.load(Relaxed),
            unpublished_estimate_sum: r.unpublished_estimate_sum.load(Relaxed),
            unplaced_sum: r.unplaced_sum.load(Relaxed),
            incoming_sum: r.incoming_sum.load(Relaxed),
            buffered_sum: r.buffered_sum.load(Relaxed),
            pending_extent_sum: r.pending_extent_sum.load(Relaxed),
            head_buffered: r.head_buffered.load(Relaxed),
            tail_held: r.tail_held.load(Relaxed),
            no_unplaced: r.no_unplaced.load(Relaxed),
            offset_gap: r.offset_gap.load(Relaxed),
            contiguous_ns_hist: r.contiguous.each_ref().map(|v| v.load(Relaxed)),
        });
        ArrivalDiagnostics {
            idle,
            ready,
            inflight,
            deadline_overshoot_ns: self.overshoot.load(Relaxed),
            deadline_overshoot_hist: self.late.each_ref().map(|v| v.load(Relaxed)),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Durability {
    Idle,
    Ready,
    Inflight,
}

#[derive(Default)]
pub(crate) struct Probe {
    pending: Option<(u64, Durability, Instant)>,
}

impl Probe {
    pub fn stage(
        &mut self,
        state: Durability,
        frames: usize,
        empty: bool,
        end: u64,
        counters: &Counters,
    ) -> bool {
        let row = &counters.rows[state as usize];
        row.sqes.fetch_add(1, Relaxed);
        row.frames.fetch_add(frames as u64, Relaxed);
        if !empty {
            return false;
        }
        if !row.queue_empty.fetch_add(1, Relaxed).is_multiple_of(64) {
            return false;
        }
        self.pending = Some((end, state, Instant::now()));
        row.empty_samples.fetch_add(1, Relaxed);
        true
    }

    pub fn enqueue(&mut self, start: u64, counters: &Counters) {
        if let Some((end, state, at)) = self.pending.take() {
            let row = &counters.rows[state as usize];
            if start == end {
                row.contiguous[bucket(at.elapsed().as_nanos() as u64)].fetch_add(1, Relaxed);
            } else {
                row.offset_gap.fetch_add(1, Relaxed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arrival_counts_only_first_successor_and_separates_gaps() {
        let mut probe = Probe::default();
        let counters = Counters::default();
        for (state, offset) in [(Durability::Ready, 4096), (Durability::Inflight, 8192)] {
            for i in 1..=64 {
                assert_eq!(probe.stage(state, 2, true, 4096, &counters), i == 1);
            }
            probe.enqueue(offset, &counters);
            probe.enqueue(4096, &counters);
        }
        assert!(!probe.stage(Durability::Idle, 16, false, 8192, &counters));
        let s = counters.snapshot();
        assert_eq!(s.ready.frames, 128);
        assert_eq!(s.ready.queue_empty, 64);
        assert_eq!(s.ready.empty_samples, 1);
        assert_eq!(s.ready.contiguous_ns_hist.iter().sum::<u64>(), 1);
        assert_eq!(s.inflight.offset_gap, 1);
        assert_eq!(s.inflight.contiguous_ns_hist, [0; 9]);
        assert_eq!(s.idle.empty_samples, 0);
    }

    #[test]
    fn arrival_pending_extent_counts_logical_tickets() {
        let counters = Counters::default();
        let placed = |ticket_start, ticket_end, first_data_offset| {
            crate::wal::v8::placement::PlacedDataTicket {
                ticket_start,
                ticket_end,
                first_data_offset,
                data_end: first_data_offset + 4096,
                frames: (),
            }
        };
        let pending = [placed(10, 13, 4096), placed(13, 14, 8192)];
        counters.rows[Durability::Ready as usize].record_pending_extent(pending.iter());
        assert_eq!(counters.snapshot().ready.pending_extent_sum, 4);
    }

    #[test]
    fn arrival_deadline_buckets_are_inclusive() {
        let counters = Counters::default();
        for wait in [2000, 3000, 3001, 1002001] {
            counters.expired(wait, 2000);
        }
        let s = counters.snapshot();
        assert_eq!(s.deadline_overshoot_ns, 1002002);
        assert_eq!(s.deadline_overshoot_hist, [2, 1, 0, 0, 0, 0, 0, 0, 1]);
    }
}
