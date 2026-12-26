# Z3 single-SSD V8 worker CPU attribution · 2026-12-26

**Investigate reservation retirement first.** At C512/T12, sampled retirement
cost 651 ns per retired 1 KiB ticket and 643 ns at 256 B. This stayed nearly
flat while physical frames per sampled retired ticket fell from 0.34 to 0.13.
Release perf independently placed `flush_durable_batch` among the leading
worker symbols. No high-concurrency stage reached 20%. The experiment does
not establish single-core saturation, SSD saturation or a need for sharding.

## Throughput and perturbation

Each cell ran once. A is the unprofiled release score. B attaches perf to
the same binary. C enables bench with the sampler off. D samples about one
loop in 64. Diagnostics are directional. Runs were ordered A, C, D within
each workload, followed by a separate B pass, so drift can affect comparisons.

| Workload | A TPS | A P99 / P99.9 ms | B vs A | C vs A | D vs C |
| --- | ---: | ---: | ---: | ---: | ---: |
| C16 T8 1 KiB | 69,520 | 0.50 / 0.79 | −3.6% | −6.7% | −0.6% |
| C512 T8 1 KiB | 237,086 | 4.60 / 5.61 | −7.3% | −4.2% | +1.9% |
| C512 T12 1 KiB | 265,669 | 4.29 / 5.67 | −14.1% | −8.1% | +0.6% |
| C512 T12 256 B | 299,146 | 3.53 / 4.52 | −6.2% | −13.7% | +1.0% |
| C1024 T12 W1024 1 KiB | 278,049 | 6.64 / 8.76 | −7.7% | −14.7% | +1.5% |
| PITR C512 T8 1 KiB | 227,250 | 5.43 / 38.35 | −4.2% | −3.7% | +0.1% |

[All runs](runs.csv) include process CPU, latency and RSS where available.
Device bytes/op uses whole-process diskstats and includes setup and close.
It is omitted with warmup. B omits RSS. All thread snapshots were marked
incomplete or unavailable, so no thread utilization estimate is used.
Only A is suitable as a baseline.

## Where the sampled time went

[Exclusive stages](stages.csv) and [sample counts and ratios](ratios.csv)
use the [worker accounting definitions](../v8-worker-cpu-attribution.md).
The C512/T12 1 KiB sample covered 1,004 loops, 8,261 retired tickets,
2,817 frames, 636 WriteGroups, 636 DATA SQEs and 180 durability groups.
Exclusive durations sum to 44,585,788 ns of CPU over 46,757,702 sampled
wall ns. Scope calls can include empty passes.

| Stage | 1 KiB CPU | ns/ticket | calls/ticket | 256 B CPU |
| --- | ---: | ---: | ---: | ---: |
| placement | 14.51% | 783.2 | 0.079 | 12.25% |
| retirement | 12.07% | 651.3 | 0.044 | 12.96% |
| other | 11.55% | 623.1 | — | 15.73% |
| ring_submit | 10.14% | 547.1 | 0.119 | 10.25% |
| completion | 8.50% | 458.9 | 0.122 | 7.95% |
| encode | 7.91% | 426.8 | 0.340 | 3.32% |
| durability | 7.70% | 415.6 | 0.166 | 9.62% |
| wakeup | 5.34% | 288.4 | 0.044 | 6.19% |
| digest | 5.02% | 271.0 | 0.024 | 5.13% |
| sqe_stage | 3.06% | 165.3 | 0.122 | 2.82% |
| buffer_recycle | 3.04% | 164.3 | 0.415 | 1.62% |
| extent | 2.75% | 148.5 | 0.158 | 2.46% |
| command_drain | 2.66% | 143.3 | 0.122 | 2.91% |
| incoming_reorder | 1.97% | 106.5 | 0.079 | 2.16% |
| group_enqueue | 1.28% | 69.0 | 0.077 | 1.39% |
| group_build | 1.05% | 56.6 | 0.077 | 1.28% |
| cq_reap | 1.01% | 54.6 | 0.122 | 1.28% |
| poll | 0.41% | 22.3 | 0.034 | 0.69% |
| stamp | 0.02% | 1.2 | 0.001 | 0.01% |

**Sampled CPU is inflated.** At 265,669 TPS a single fully occupied core
has 3.76 µs per operation. Even D at 245,746 TPS has a whole-run ceiling
of 4.07 µs. D measured 5.40 µs per retired ticket inside selected loops.
The ratio includes timer overhead and work crossing loop boundaries.
For 256 B, sampled loops ingested 9,015 tickets and retired 10,521.
The small D/C throughput difference does not calibrate individual scopes.
Buffer recycling alone reads the clock twice per retired buffer.
The residual includes transitions between scopes and diagnostic overhead.
The data cannot precisely allocate a production 3–4 µs budget.

## Independent Release evidence

Unprivileged perf was unavailable. The follow-up used sudo only for
`perf record` attached to the benchmark PID. The benchmark ran as tester.
User-space cpu-clock sampling at 397 Hz used 8 KiB DWARF stacks for
approximately 0.25–1.85 s after launch, or 3–10.5 s for rotating PITR.
These are interior process-time windows. They do not exactly match the
internal counters, and they exclude kernel CPU such as io_uring submission.

[Perf symbol groups](perf.csv) renormalize rounded self weights from
`perf report --stdio --no-children --comms wal-io-worker` by the sum
of displayed worker weights. They are approximate symbol matches, not
exclusive stages. The six reports recorded zero lost samples, but only
195/372 and 130/408 worker records had any frames at C512/T12 for 1 KiB
and 256 B. Local SVG flame graphs label missing stacks. Partial unwinds
limit caller attribution. Use the symbol report for ranking.

* Retirement-related symbol matches accounted for about 12.1% and 11.4%
  of worker user weight. The flush symbol alone contributed 7.4% and 7.3%.
  Inlining may include ledger work within that symbol.
* RequestId matches contributed 2.4% and 1.7%. This covers only part of
  completion and also includes other request lookups. Group construction
  and enqueue together were 2.3% and 2.7% in D.
* Tokio matches were 5.7% and 7.4%. D dispatched one segment Waker per
  retired ticket in both cells. Wakeup warrants a separate measurement.
* Allocator matches were 5.6% and 6.6%. Many call sites allocate or free.
  These samples cannot be assigned exclusively to buffer recycling.

## Next experiment

Follow the V8 [resource pass](../../../../kv-engine/src/wal/v8/leader.rs)
into [shared reservation accounting](../../../../kv-engine/src/wal/v7/admission.rs).
The resource pass validates then mutates a ticket range. It releases the
ticket lock before retiring reservations. The flush helper builds another
SmallVec of IDs and credits, then marks operations finished and clears them.
The owner and ledger hold locks while the ledger looks up each reservation,
checks the charge, reads the retained charge again and may remove the entry.
Guard retirement later revisits the ticket range.

After review, isolate the ID/credit repack in one A/B experiment. First
measure actual owner batch lengths and spills beyond 16. A durability
group may contain several owner batches. Preserve all validation, partial
failure accounting, credit release and publication ordering. Repeat C16
and both C512/T12 cells and check release CPU/op, throughput and tails.
No defaults or production behavior changed in this report.

## Provenance

* Commit `a9e829702974a68f2456af8da1cf30c639590e75` (#880). Clean detached
  checkout, locked release builds with debug level 1 and stripping disabled.
  A/B used `--no-default-features`, C/D used `--features bench`.
* Z3 highmem 16 highlssd, Xeon Platinum 8481C, affinity 0–15. One bundled
  NVMe namespace at `/dev/nvme1n1`, ext4 rw,noatime, kernel 7.0.0-1022-gcp.
  All runs reported V8 flags 1 and P4. Bench end snapshots reported direct
  DATA and FRONTIER, buffered sync handle and coalescing target zero.
* Adapted [#879 runner](../z3-v8-step3-pr878-writev-coalesce-sweep-20261226/run_pr878_z3.py).
  Pure WAL used 2 s without warmup, 1 GiB segments and 2 GiB SST target.
  PITR hard-link archive used 2 s warmup and 10 s measurement with 512 MiB
  segments and SST target. Both PITR bench arms changed handles. Their
  final snapshots are excluded from window deltas.
* Verified 18/18 primary and 6/6 perf results with paired metadata,
  matching source and binary hashes, successful exits and archive SHA-256.
  Terraform teardown and empty resource inventories were verified.
  Rebuild CSVs with `python3 summarize.py /path/to/worker-cpu-z3` from
  the extracted local archive. Raw results and flame graphs remain local.

| Artifact | SHA-256 |
| --- | --- |
| Release | `534a4a33151f39d8c6a36b7ae5d96e819a0379e9c5f531c67f395fe2712a7f1e` |
| Bench | `47d55eba342ac637e629442ea8d099dde60318f16896f9a6faeb652621f9fee0` |
| Main runner | `8f4c9f22c5aece42f93bf649f99d66d70ce165d8321decc023138363bb0bbcb0` |
| Perf runner | `2c2bc19652bf7c8d189318acff9dd844a6932b92a4e7580f6857f99ab80c0678` |
| Archive | `a8f601d2b67d80af429d4b7f0b3f1d8ba7439fc6b96f727151868445ac1f69a2` |
