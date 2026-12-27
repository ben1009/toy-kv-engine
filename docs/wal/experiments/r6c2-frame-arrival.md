# R6c-2 · Deferred DATA availability

Use a bench build of write-perf with the R6c-1 wal_async_point workload and
`--profile`. First keep DATA coalescing disabled. Use only a separate
diagnostic run with a nonzero target and wait to measure deadline handling.
The instrumentation is compiled out without the bench feature.

For a stable WAL segment subtract each field of
`result.wal_pipeline.wal_io_start.worker_arrival` from the corresponding
`wal_io_end` field. Histogram entries are counts in disjoint intervals with
inclusive upper bounds of 1, 2, 5, 10, 20, 50, 100 and 1000 µs, followed by
an overflow bin. Ignore runs with unstable handles or counter resets.

## Scheduling state

Rows use WorkerCore durability state immediately before staging. Ready takes
precedence when multiple operations exist. Inflight means an active operation
without a ready one. Idle means no active durability operation. A newly
staged durability request and DATA in the same submission thus share the
ready classification. This measures worker state before submission, which
may differ from hardware activity.

- Divide frames by sqes for the mean DATA batch size in each state.
  `frames` counts physical 4 KiB V8 DATA frames (`write_len / WAL_V8_FRAME_LEN`),
  not `WriteBuffer` members.
- Deferred placement must be enabled for arrival metrics to record. On buffered
  fallback, native async can disable deferred placement, causing
  `on_arrival_stage` to return early and report zero arrival rows even when
  writes occur. Check the effective configuration before interpreting zero
  arrival counts.
- queue_empty counts DATA staging decisions that exhausted ready writes.
  The first such event and every 64th thereafter in each row start a sample.
  When `worker_data_writev_max_iovecs` is 1, staging reports `WritevDisabled`
  even when it exhausts ready writes; `sqes` still increments, but
  `queue_empty` and `empty_samples` do not, so zero empty samples does not
  establish that no empty decisions occurred.
- contiguous_ns_hist measures elapsed wall time from the staging callback
  to successful enqueue of the next deferred group whose first DATA byte matches
  the prior SQE's exclusive end. A leading FRONTIER counts as a gap.
  The first successor consumes the sample.
  A discontinuity (including a frontier hole) increments offset_gap instead.
  Time includes intervening submission, CQE processing and placement work.
  It measures availability in WorkerCore, not producer completion time.
  A sample can span a measurement boundary or remain open at shutdown.
- Divide backlog sums by empty_samples. unplaced_sum covers admitted tickets
  without placement. incoming_sum counts published tickets awaiting drain,
  buffered_sum counts tickets in the placement ring and pending_extent_sum
  counts logical tickets awaiting extent processing. Each packed unit
  contributes its exclusive ticket end minus its ticket start. This backlog can
  include work ready for the next drain. unpublished_estimate_sum accumulates
  max(0, unplaced − incoming − buffered) per sample. Concurrent publication
  makes it an estimate that includes preparation and handoff.
- head_buffered, tail_held and no_unplaced count overlapping observations
  of the next placement slot, an armed tail hold and zero unplaced tickets.
  These are supporting signals, not mutually exclusive causes.

## Coalescing deadlines

deadline_overshoot_hist and deadline_overshoot_ns cover only releases
classified DeadlineExpired. The measured excess is elapsed defer time minus
the configured wait, floored at zero. Divide the sum by the histogram count
when nonzero. Target, inflight-zero and other releases may win the decision
even after the deadline and are excluded. Compare against
worker_writev_coalesce_release_deadline_expired. Concurrent snapshots may
straddle an update. Use uninstrumented Release runs for performance decisions.
