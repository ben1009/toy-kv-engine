# RFC 041 MVCC cache padding on Z3, 2026-12-29

PR #950 showed no clear throughput gain or reduction in process CPU per
operation. T12 P99 improved in all four pairs. Keep T10 as the throughput
baseline and treat the latency result as a signal for replication. The
experiment did not measure cache invalidations or isolate individual fields.

## Release

A is the parent a0c60896 and B is the squash merge c6a628ef. The comparison
uses the same design as #949. Each row reports arithmetic means of four runs,
including means of run quantiles. Changes use B / A minus one.

| Threads | Metric | A | B | Change | B wins |
|---|---|---:|---:|---:|---:|
| 10 | TPS | 407886 | 405598 | -0.56% | 2/4 |
| 10 | Process µs/op | 25.652 | 25.768 | +0.46% | 1/4 |
| 10 | P99 ms | 3.977 | 3.924 | -1.33% | 3/4 |
| 10 | P99.9 ms | 4.662 | 4.567 | -2.05% | 3/4 |
| 12 | TPS | 390381 | 391942 | +0.40% | 2/4 |
| 12 | Process µs/op | 28.960 | 28.977 | +0.06% | 2/4 |
| 12 | P99 ms | 4.207 | 3.959 | -5.89% | 4/4 |
| 12 | P99.9 ms | 6.181 | 5.675 | -8.18% | 2/4 |

T12 trailed T10 by 4.29% in A and 3.37% in B. B still used about 12.5%
more process CPU per operation at T12. Its involuntary context switches
averaged 94,060 at T12 versus 41,162 at T10. Scheduling interference remains
a hypothesis. Four short pairs cannot establish equivalence or exclude
regressions. At T12 the P99.9 mean hides increases in rounds 1 and 2.

| Threads | Arm | WAL worker CPU sum | Device write MiB/s | Average QD |
|---|---|---:|---:|---:|
| 10 | A | 175.55% | 1435.1 | 2.84 |
| 10 | B | 175.73% | 1431.2 | 2.87 |
| 12 | A | 172.18% | 1348.4 | 2.50 |
| 12 | B | 171.83% | 1350.2 | 2.51 |

## Diagnostic observations

Separate bench builds, mutex sampling every 64, one run per cell and arm.
Sequencer estimates are from the lock_mvcc_sequencer columns in runs.csv.
Wait is an aggregate over competing threads and may overlap.

| Threads | Arm | TPS | Est. hold µs/op | Contended | Est. wait ms |
|---|---|---:|---:|---:|---:|
| 10 | A | 372347 | 1.991 | 24.216% | 712.813 |
| 10 | B | 372944 | 1.911 | 21.485% | 572.611 |
| 12 | A | 354508 | 2.117 | 23.314% | 768.976 |
| 12 | B | 362382 | 2.030 | 22.424% | 684.877 |

Lower sampled contention does not establish false sharing as a bottleneck.
Padding leaves contention on each shared variable intact and increases
structure size. Test per-lane admission separately before changing affinity.

## Reproduction and verification

Single z3-highmem-16-highlssd, CPUs 0–15, /dev/nvme1n1 ext4 rw,noatime.
C1024, 1 KiB, two lanes, W512 per lane, P4 total, 1 GiB per lane, zero
warmup and two seconds measured. Release used --no-default-features and
AB/BA/AB/BA per thread count. Diagnostics used --features bench.
No source patch. See plan.json for order and builds.json for binary digests.
The runner takes --base-sha and --head-sha from summary.json on a disposable
host with an empty results directory.

The off-repo pad.tgz archive passed SHA-256 verification after transfer and
retention. Digest 15f50ebd7a3f952a65d1edf64a4bbd7897e422214c0da52abcbf455f12508927.
Verified successful completion and remote exit, all 20 planned result and
metadata pairs, source and binary identities, and recomputed TPS, process
CPU per operation, P99 and P99.9 from the raw results.

Preflight initially rejected a stale SSH source. The isolated network passed
a fresh ingress audit and preflight with the verified /32 before VM creation.
From apply start 10:15:42 UTC to cleanup verification 10:28:50 UTC on
2026-12-29, the elapsed time at USD 2.60/hour models USD 0.57. The guard
was 45 minutes and USD 2. Actual billing was not checked. Terraform destroyed
five resources and state was empty. Fresh inventory checks found no remaining
experiment VM, disk, firewall, network, subnet or route.

## Next experiment design — per-lane admission

In mvcc.rs, write_v8_multi_lane_point_async_with_hook takes the global
write_lock after credit, preparation and precheck. It rechecks routing, orders
recorded_at and commit_ts, arms cancellation and admits the lane ticket
before unlocking. Frame finish and durability already happen outside.

A candidate is to serialize each lane before global timestamp assignment,
then release the global sequencer before owner admission. Taking the lane
lock only after assigning timestamps could reverse ticket order within a
lane. Never wait for lane ownership under the global lock. Before moving the
boundary, audit blocking point and batch writers, rotation and close for
the same ordering rule. Any global barrier that assumes all timestamped
writes already have tickets must drain these reservations first.

Test by pausing lane 0 between timestamp assignment and ticket allocation.
Lane 1 must be able to admit while global publication stays behind the gap.
A second lane 0 writer must preserve order. Exercise reroute before reservation,
retirement on clean admission failure, poison on ambiguous failure, cancellation,
and recovery with a durable higher timestamp. Check recorded_at monotonicity
and global prefix visibility across all paths. Keep coordinator completion,
affinity and lane counts fixed for the first comparison.
