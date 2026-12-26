# V8 Native Async worker CPU attribution

Baseline `2dc522e3d2cf1efef7d572174c18259531384e24` includes the
[#879 sweep](z3-v8-step3-pr878-writev-coalesce-sweep-20261226/README.md).
The last production change was #878 at `a85f5944`. Keep coalescing off.

## Collect and interpret

Build write-perf with `--locked --release --features bench` on Linux.
Set `TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY=64` for an approximately
1/64 sample. One selects every loop. Missing, invalid or zero disables
collection. A deterministic xorshift stream samples whole iterations to
avoid a fixed stride through periodic work. Each sampled iteration uses
thread-local counters and publishes one coherent cumulative copy at exit.
No per-ticket atomics are added. The feature is absent from ordinary builds.

Use `wal_pipeline.wal_io_start.worker_cpu` and `wal_io_end.worker_cpu`.
Require stable WAL metadata, identical worker IDs and sampling rates,
no new clock errors and positive sampled work. Never subtract across
rotation. For rotating PITR retain final-worker snapshots separately,
without claiming a full-window breakdown. The start and end snapshots
cover completed samples only. An in-progress iteration is published later.
`loop_iterations` counts all iterations through the last published sample.
`work`, `cpu_ns`, `wall_ns` and `stages` cover only valid sampled iterations.
The work counts can differ across lifecycle steps because a ticket can
span many iterations.

* Sum the exclusive stage CPU deltas and check equality with the total
  thread CPU delta. Divide each by the total for CPU share.
* Divide stage CPU and calls by sampled retired tickets for ns and calls
  per Point Put. A batch ticket can contain multiple operations.
  Calls measure scope entries, including empty passes. Other is residual
  bookkeeping with no call count.
* `wal_pipeline.worker_cpu_ns_per` divides total sampled CPU by retired
  tickets, placed physical frames, built WriteGroups, submitted DATA SQEs,
  reaped CQEs of all kinds, published durability groups and sampled loops.
  Missing denominators yield null. These ratios cannot be added together.
* Wall time includes blocking. CPU includes clock and bookkeeping costs
  inside scopes. Sample selection and snapshot publication lie outside the
  timed interval. Lower sampling rates reduce run-wide perturbation while
  individual sampled iterations still pay clock costs. Compare a bench run
  with sampling disabled, a sampled run, and release with and without perf.
  Only unprofiled release supplies throughput scores.

Group enqueue calls include both command and deferred attempts. The work
counter advances only after successful WorkerCore insertion. Blocking
receive ends its poll scope before the command is handled.

Each sampled buffer retirement reads the thread CPU clock twice. For a
cheap pool return, clock overhead may dominate the measured cost even at
1/64 sampling. Cross-check recycle, wakeup, completion and retirement with
independent worker perf stacks before ranking optimizations.

## Code paths and hypotheses

| Stage | Work to examine in perf |
| --- | --- |
| command_drain, incoming_reorder | Channel polling and deferred queue ingestion. Each popped ticket is validated and indexed into a bounded slot array. The combined scope avoids two extra clock reads per ticket. |
| placement, encode, stamp | Contiguous policy scans, reservation, page assembly and placement callbacks. Existing codec clock reads split out packed encoding and solo encoding or offset stamping. |
| extent, group_build, group_enqueue | Pending and new extent checks, frontier offset collection, conversion to WriteBuffers and insertion into WorkerCore. Check temporary vectors and map growth. |
| sqe_stage, ring_submit | Ready offset search, request and group lookups, iovec assembly, SQ push, submit and accepted-prefix accounting. Staging can revisit entries on partial submission. |
| cq_reap, completion, buffer_recycle | CQ drain, tag validation, request lookup, coalesced completion fan-out, group updates and buffer retirement. Recycles count retirement attempts including non-poolable buffers. Empty CQ polls count drains returning no CQEs. |
| digest, durability | Worker-local ordered fold including ring reads. Remaining readiness scans, cycle selection, FRONTIER and fsync completions, coordinator publication and credit accounting stay in durability. |
| retirement | Resource range validation and mutation under the ticket lock, off-lock release, then a second guard pass with ordered removals. Check SmallVec spills above inline capacity and repeated tree traversals. |
| wakeup, poll, other | Publication notifications and segment-driver dispatch, blocking command receive or progress wait including eventfd handling, and remaining loop control. Wakeups count dispatched segment-driver Wakers. |

These are candidate costs. Grouped physical writes still require logical
ticket retirement. Compare 256 B and 1 KiB at C512/T12 and corroborate
with independent worker stacks before choosing an optimization.
