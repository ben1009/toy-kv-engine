# R6b-1 linked FRONTIER and DATASYNC

Set `TOYKV_WAL_V8_LINK_FRONTIER_SYNC=1` to test a single logical durability
cycle with two adjacent io_uring SQEs. Unset or zero keeps sequential submission.
The experiment requires V8 worker durability, deferred placement and direct
FRONTIER writes. Other paths stay sequential. Use window one, io_uring fsync
and no critical path or durability cycle tracing.

The objective is to remove the worker round trip between a FRONTIER write and
its sync. Both CQEs still exist. Kernel wakeups and CPU savings require measurement.

## Ordering and failure handling

- The existing coordinator selects the continuous completed DATA prefix.
  With two available slots the worker sets IO_LINK on the write and follows
  it with DATASYNC. One available slot uses sequential submission.
- Both physical tags use the write token with distinct kinds. If a submit
  accepts only the head, the worker stops with ambiguous ownership. Retrying
  the tail separately could lose ordering. This follows the existing fatal
  submit path, which can retain buffers for the lifetime of the process.
- The worker retains the first completion including any owned buffer. Once
  both arrive it presents the write first. Only a full write authorizes a
  logical sync token. Only successful sync completion can advance durability.
  Short writes and terminal errors fail the cycle. Interrupted writes retry
  with a fresh token and discard the old tail. Interrupted syncs retry alone.
- The disk format and recovery rules stay unchanged. The linked path observes
  the after-frontier-write crash hook after collecting both CQEs, so that hook
  cannot isolate the physical interval between the two operations.

## Validation and measurement

Local debug smoke tests on the V8 parallel async point workload observed
0 linked submissions out of 1,378 sync SQEs with the switch off and 1,616
out of 1,616 with it on. These counts check activation only.

For an isolated Z3 comparison interleave the same uninstrumented release
binary built with `--no-default-features` with the switch off and on. Compare
TPS, tail latency, worker CPU per operation and low-concurrency behavior.
Keep all packing, batching and ring settings fixed. Run bench attribution
separately. Compare deltas of `worker_linked_fsync_sqe_count` and
`worker_fsync_sqe_count`, submit calls, syncs per operation and tickets per
sync. The FRONTIER timer includes waiting for both CQEs and the logical fsync
timer measures replay. Neither isolates device service time in linked mode.
