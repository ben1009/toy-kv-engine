# V8 PITR maintenance on Z3 after #907 and #908

At C512 with 1 KiB values, the two changes together improved throughput
by **5.58%** in the short run and **12.07%** in rotating PITR. All three
pairs improved in both workloads. At C1024/W512 throughput **fell 4.43%**
and process CPU per operation rose in every pair. Investigate oversubscribed
admission before using this build to size additional WAL lanes for RFC 041.
No production defaults changed.

## Release results

A is #906 at `603c143a`, rebuilt on the same host as B, #908 at `1feefcb0`
including #907. These comparisons cannot separate the effects of the two PRs.
Arithmetic means of three runs per arm from [runs.csv](runs.csv).
Changes use the ratio of means. Paired changes follow execution rounds.

| Workload | A TPS | B TPS | Change | B vs A by round (%) | Process µs/op A → B | Worker ns/op A → B |
|---|---:|---:|---:|---|---|---|
| C512 1 KiB T12 | 272,428 | 287,630 | +5.58% | +3.11, +5.56, +8.20 | 41.06 → 39.29 | 3293 → 3191 |
| C512 256 B T12 | 311,642 | 308,817 | −0.91% | +4.45, −4.03, −2.86 | 35.85 → 35.23 | 2940 → 2959 |
| C1024 1 KiB T12 | 184,462 | 176,291 | −4.43% | −5.10, −5.36, −2.84 | 52.98 → 53.82 | 4729 → 4865 |
| C16 1 KiB T8 | 71,944 | 73,053 | +1.54% | +2.37, +0.07, +2.19 | 43.68 → 40.50 | 8146 → 7874 |
| PITR C512 1 KiB T8 | 227,946 | 255,455 | +12.07% | +11.88, +13.19, +11.14 | 41.67 → 39.20 | unavailable |

| Same workload order | P99 ms A → B | Change | P99.9 ms A → B | Change |
|---|---|---:|---|---:|
| C512 1 KiB | 4.183 → 2.934 | −29.86% | 5.619 → 3.673 | −34.64% |
| C512 256 B | 3.508 → 3.141 | −10.46% | 4.676 → 3.943 | −15.68% |
| C1024 1 KiB | 8.743 → 8.255 | −5.58% | 12.148 → 10.058 | −17.20% |
| C16 1 KiB | 0.503 → 0.481 | −4.31% | 0.721 → 0.712 | −1.24% |
| PITR C512 1 KiB | 5.478 → 4.435 | −19.05% | 38.963 → 39.280 | +0.81% |

The 256 B throughput sign varied across rounds despite repeatable P99
improvement. PITR P99.9 remains near 39 ms. All six PITR worker snapshots
were incomplete across rotation, so worker costs are omitted. Other worker
costs use sampled thread CPU divided by run throughput. At C512 1 KiB,
device writes averaged 676 → 697 MiB/s and QD 1.20 → 1.21. These are
whole-run diskstats including setup and drain.

## Peak memory regression

B used more peak RSS in **all nine T12 Release pairs**, including the
two 256 B rounds where it completed fewer operations. In those rounds, B wrote more bytes in round 2 and fewer in round 3.
The largest increase was 546.81 MiB (+115.30%). Account for this memory
cost alongside the throughput and latency gains. Values below are means of
three process high-water marks (wait4 ru_maxrss), in MiB.

| Release workload | A | B | B − A | Change |
|---|---:|---:|---:|---:|
| C512 1 KiB T12 | 726.18 | 1008.94 | +282.75 | +38.94% |
| C512 256 B T12 | 474.24 | 1021.05 | +546.81 | +115.30% |
| C1024 1 KiB T12 | 633.59 | 968.79 | +335.21 | +52.91% |
| C16 1 KiB T8 | 207.89 | 210.57 | +2.68 | +1.29% |
| PITR C512 1 KiB T8 | 1413.46 | 1504.63 | +91.17 | +6.45% |

Deltas use unrounded means. Separate single-run 1 KiB diagnostics also
rose at C512 (670.48 → 752.05 MiB) and C1024 (682.73 → 785.47 MiB).
Peak RSS alone cannot distinguish live objects, allocator retention or a
leak. The T8 workloads differ in more than thread count. Compare #906,
#907 and #908 at matched work with allocator statistics before attributing
the regression to either change.

## Attribution

One [bench diagnostic](diag_counters.json) per arm and concurrency, 1 KiB T12.
CPU and mutex sampling intervals were 64. Timings overlap and cannot be
added to process CPU. Tickets/sync approximates measured ops divided by fsync SQEs.
The placed-ticket counter is absent, so drain boundaries can affect this ratio.

| Metric | C512 A → B | C1024 A → B |
|---|---|---|
| Frames/DATA SQE | 3.205 → 3.317 | 1.764 → 1.760 |
| Tickets/sync | 40.37 → 43.15 | 22.50 → 22.26 |
| Event-sampled inflight tickets | 98.38 → 104.71 | 61.03 → 62.28 |
| Sequencer wait µs | 1.78 → 1.96 | 5.26 → 6.33 |
| Sequencer hold µs | 1.80 → 1.85 | 3.32 → 3.61 |

At C1024, grant-to-poll fell from 117.81 to 82.08 µs but grants per
drained op rose from 0.962 to nearly 1.000. Aggregate credit wait divided
by drained ops rose from 2.51 to 2.93 ms. C512 had zero queued grants.
Faster post-write checks could change producer arrival timing. The measurements
cannot attribute the regression to any particular mutex. A targeted follow-up
should measure credit polling and admission lock wait separately at fixed W512,
with C512 and C1024 controls, before changing grant policy.

[Whole-process perf](perf_self.json) retains the top 150 self rows per run
(397 Hz cpu-clock:u, 1.6 s, one run per arm per cell, zero reported lost
samples). Selected Tokio worker self percentages follow.

| Symbol | C512 A → B | C1024 A → B |
|---|---|---|
| maybe_queue_pitr_maintenance | 2.19 → 1.49 | 1.70 → 0.90 |
| pitr_segment_of | 0.92 → absent | 0.86 → absent |
| PitrState clone | 0.62 → absent | 0.30 → absent |
| RawMutex lock_slow | 3.37 → 4.09 | 6.95 → 7.69 |

Absent means absent from the full self report. The maintenance slow path
still appears on B. The cache rejects outstanding obligations by design.
There are no hit or miss counters in this experiment to identify the reason.
These sample shares do not measure absolute CPU savings.

## Reproduction and verification

[Plan](plan.json), [builds](builds.json), [host](host-metadata.json),
[summary](summary.json), [exit](remote-exit.json), [runner](run_p1ab_ab_z3.py).
The archived runner retains its inherited R6a docstring. The actual source
SHAs are arguments recorded in the plan. No patch. One Z3 highmem 16 highlssd
with CPUs 0–15 and one Local SSD at /dev/nvme1n1, ext4 rw,noatime.
V8 parallel wal_async_point, W512 P4, latency sampled every tenth operation.
The oversubscribed cell replaces the short C512 T8 cell. Short cells use
1 GiB segments, no warmup and 2 s measured. Rotating PITR uses 512 MiB
segments, hard links, 2 s warmup and 10 s measured. Release pairs A–B, B–A,
A–B used --no-default-features. Four bench and four perf runs are excluded.

All 38 result/metadata pairs matched the plan and builds. All CSV fields
were recomputed. All diagnostic start/end snapshots had 21 stages summing
to sampled CPU and zero clock errors. Both perf reports succeeded for each
profile. Raw archive and checksum retained off-repo in
`bench-results/p1ab-z3-20261227`. Verified p1ab.tgz SHA-256
`3712e4a712a9b69ce442353e2a03451f792f32fe58b154cb1edd8462e8ff3826`
before teardown.

Terraform apply started at 2026-12-27T13:16:45Z. By 2026-12-27T13:28:56Z, Terraform
state was empty and inventories confirmed removal of the instance, boot
disk, SSH rule, subnet, network and routes. The 45-minute deadline and
estimated USD 2 admission limit were unchanged. No billing total was measured.
