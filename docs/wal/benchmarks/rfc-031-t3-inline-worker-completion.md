# RFC 031 T3 — Point8 Worker inline completion qualification

The candidate removed most of the measured completion-queue delay and missed the scored Point8 P99 gate. The paired P99 change was +1.45% against a required decrease of at least 15%. Keep the prototype on the experiment branch and retain the report.

Source commit `27ec6a84fa111da66a987c1b81f24041ff770aa2` with isolated diagnostic patch SHA-256 `0c3c0248ac21b2bc5fd99439424cc2eb0a1e46d1035c79ff013221c43f68f14b`. The control and candidate ran the same binary on one GCP C4 host with two 375 GB Local SSD devices in RAID0, mounted as ext4 with `noatime`. Both used V8 Parallel with the Worker backend and progress ring enabled. Each run used eight synchronous writers, 80,000 puts, 1 KiB values, and a fresh database. Candidate and control order alternated between rounds. There were ten scoring pairs with the trace and Worker cycle diagnostics disabled and three independently instrumented pairs.

| Metric | Control median | Inline median | Paired change | Gate |
| --- | ---: | ---: | ---: | --- |
| P99 (µs) | 697.40 | 700.92 | +1.45% | −15% or better · fail |
| P999 (µs) | 964.27 | 921.45 | -5.05% | No regression · pass |
| Throughput (puts/s) | 36,554.13 | 36,448.99 | +0.36% | At most 2% regression · pass |
| Process CPU/put (µs) | 42.14 | 41.57 | -1.98% | No regression · pass |
| Tickets/sync | 7.82 | 7.83 | +0.04% | Comparable |

Absolute columns are arm medians. Changes are medians of within-round ratios. Only one of ten scoring pairs met the 15% P99 target. Individual paired P99 changes ranged from −48.02% to +7.00%.

Candidate scoring-arm median counters per run were 74,218 attempts, 1,216 applied groups, 1,350 applied tickets, 2,080 lock fallbacks, and 70,874 ineligible fallbacks. The validator checked the counter partition on every candidate run and zero counts on every control run. The median applied-ticket count was 1.69% of the 80,000 puts. Each counter is summarized independently.

## Same-ticket diagnostics

The trace sampled 1 in 16 tickets and joined each to its API latency and FRONTIER group. Every run provided 5,000 complete matches. Inline applied 126 of the 150 candidate tickets in the slowest 1% of sampled puts across the three trials. Trace throughput versus the corresponding scoring runs changed by -0.28% for control and +0.12% for inline (paired medians).

| Diagnostic | Control | Inline |
| --- | ---: | ---: |
| Slowest 1% CQE → ready cursor median (µs) | 199.70 | 2.10 |
| Slowest 1% completion dispatch → apply median (µs) | 197.99 | 0.45 |
| Slowest 1% ready cursor → group selection median (µs) | 96.25 | 220.60 |
| Slowest 1% CQE → group selection median (µs) | 302.44 | 256.51 |
| Worker completion cycle CPU median (µs) | 4.77 | 4.51 |
| Worker completion cycle wall P99 (µs) | 20.68 | 15.77 |
| CQEs per completion cycle | 3.06 | 3.10 |

Diagnostic columns report medians across three runs. Completion dispatch marks the common routing point before either inline apply or queue submission. Worker timing samples the CQE processing cycle through completion delivery and progress notification. It covers completion-cycle CPU and wall time.

The ready cursor moved earlier while much of the wait remained before group selection. The median CQE-to-group-selection interval fell by about 46 µs, compared with about 198 µs for CQE-to-ready. Each arm selects its own slowest 1% of sampled puts, and each stage has an independent median. These measurements describe where time was spent within each arm. Scored P99 determines acceptance.

## Offline analysis of the preceding durability group

The archive passed SHA-256 verification and validation of the 26 run records. This analysis uses the six trace runs. In each run, rank the 5,000 sampled puts by API entry-to-return latency and take the slowest 50. Find the immediately preceding group by matching its exclusive end ticket to the sampled ticket's group start. All 150 tail samples per arm matched. Each arm has its own tail cohort.

| Slowest 1% interval (µs) | Control | Inline |
| --- | ---: | ---: |
| Previous durable publish → group selection | 138.80 | 122.63 |
| DATA CQE → previous durable publish (signed) | 158.12 | 151.52 |
| Admission → DATA CQE | 236.68 | 243.94 |
| Later of ready cursor and previous durable publish → group selection | 96.25 | 102.36 |

Columns are medians of the three trial-level medians. A positive signed interval means the preceding group was still unpublished at CQE. This happened for 132/150 control samples and 139/150 inline samples. CQE landed during the preceding group's fdatasync for 30/150 control and 43/150 inline samples.

There is still a measurable post-publication interval. After requiring both the sampled ticket's ready cursor and the previous group's durable publication, the remaining gap was at least 100 µs in 62/150 control and 82/150 inline samples. The group selection marker fires after ready-prefix coalescing. This gap includes policy and progress waits for the group, so it provides no isolated estimate of driver handoff overhead. The admission-to-CQE interval is large in both arms and combines producer, submission and DATA I/O time.

The experiment supports ending RFC 031 performance work at this point. A ready cursor advance improved a local interval, and the scored P99 gate still failed. The remaining trace data supplies no isolated driver handoff effect that would justify another candidate. Retain progress ring, the existing coalescing policy, the Worker default, and Adaptive as an explicit option.

## Archive

The local archive is `bench-results/rfc031-t3/rfc031-t3.tar.gz` (SHA-256 `730cb10896a004a175d891ae81a950e94277bb1d75956c4291c49bab9c1a3e64`). The archive checksum, all 26 run records and effective backends, completion counters, and the remote exit record were verified before cloud cleanup. The post-cleanup inventory confirmed removal of the VM, boot disk, SSH rule, route, subnet, and VPC.
