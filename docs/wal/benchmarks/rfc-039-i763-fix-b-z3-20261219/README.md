# RFC 039 / #763 — V8 FIFO Credit grants on one Z3 SSD

At P16, Fix B won every overload pair. C256/W128 reached **203,454 TPS** and
C512/W256 reached **234,192 TPS**. The latter reached 98.3% of the contemporaneous
C512/W512 throughput. The controls leave open questions about tail latency and
blocking writer performance.

## Formal Release results

Each arrow goes from Fix A to Fix A + B. Values are arithmetic means of 20
independent runs per arm, including the mean of per-run percentiles.
Wins count pairs with higher B throughput. Process TPS includes startup and
shutdown. NVMe bandwidth and average queue depth use the same process interval,
with sector and weighted I/O time deltas from /proc/diskstats.

| Cell | A → B TPS | Change | B wins | Process TPS | CPU µs/put | P99 µs | P99.9 µs | NVMe MiB/s | Queue depth |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| c256_w128_p16 | 103,827 → 203,454 | +95.96% | 20 | 92,310 → 164,265 | 36.37 → 35.23 | 2,795.3 → 2,034.9 | 3,018.5 → 2,420.4 | 825.9 → 1,353.3 | 1.72 → 1.30 |
| c512_w256_p16 | 100,525 → 234,192 | +132.97% | 20 | 89,422 → 182,091 | 37.15 → 32.05 | 5,521.3 → 4,236.6 | 5,722.0 → 4,949.1 | 802.0 → 1,482.7 | 1.69 → 1.26 |
| c512_w512_p16 | 238,090 → 238,143 | +0.02% | 11 | 183,436 → 183,474 | 31.26 → 31.23 | 4,394.0 → 4,426.7 | 5,064.3 → 5,144.1 | 1,489.2 → 1,489.0 | 1.33 → 1.34 |
| c1_w128_p16 | 9,807 → 9,727 | -0.81% | 11 | 9,389 → 9,316 | 62.69 → 63.20 | 186.9 → 189.7 | 226.4 → 230.2 | 153.3 → 152.1 | 0.40 → 0.40 |
| mixed_w128_p16 | 172,466 → 172,461 | -0.003% | 13 | 148,354 → 148,473 | 16.92 → 16.96 | 536.0 → 534.7 | 766.5 → 1,391.8 | 724.4 → 724.7 | 0.83 → 0.83 |
| batch64_w128_p16 | 1,039,172 → 1,039,188 | +0.002% | 9 | 731,509 → 733,330 | 4.95 → 4.96 | 1,374.1 → 1,370.9 | 1,992.0 → 2,572.0 | 1,562.4 → 1,565.9 | 0.97 → 0.97 |
| blocking_async_w128_p16 | 104,736 → 199,113 | +90.11% | 20 | 93,105 → 161,344 | 36.23 → 35.85 | 2,852.7 → 2,187.5 | 3,073.4 → 2,647.2 | 832.0 → 1,331.5 | 1.72 → 1.30 |

### Controls and fairness

- At C512/W512 throughput held steady, while mean P99.9 rose 1.6%. C1 TPS
  fell 0.81% and mean P99.9 rose 1.7%. B won 11 of 20 TPS pairs in each case.
- Mixed and Batch64 had nearly flat throughput. Mean P99.9 rose **81.6%** and
  **29.1%**. Mixed B repetition 17 reached 13.64 ms, and Batch64 B repetition
  18 reached 21.29 ms. Across runs, median P99.9 moved from 761 to 777 µs
  and 1,509 to 1,531 µs respectively. B had higher P99.9 in 8 and 9 pairs
  respectively. All samples are retained. The cause of the spikes is unresolved.
- With 254 async tasks and two blocking writers, aggregate throughput increased
  90.11%. All 40 blocking writers per arm finished 500 puts each. Their median
  time from benchmark start to completion increased from **114 to 434 ms**.
  The longest individual blocking put rose from **1.47 to 3.34 ms**. Both classes
  made progress, but the blocking slowdown fails the mixed fairness performance
  goal. The finite workload cannot establish indefinite starvation freedom.
  Blocking writers finished before the end of the run, so the aggregate includes
  an async-only tail.

## Diagnostic Release results

One instrumented run per cell and arm. Interpret these as mechanism evidence
separately from formal scores. KV/sync divides operations by WAL syncs, including
multiple entries per batch. Inflight is event-sampled admission occupancy.
Credit time divides total async acquisition time, including fast paths, by
all puts. Synchronous workloads have no async samples. SQE and writev counts
are worker DATA end counters minus start counters.

| Cell | Arm | TPS | KV/sync | Inflight | Credit µs/put | SQEs | writev | eventfd |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| c256_w128_p16 | base | 86,084 | 8.58 | 16.09 | 2729.64 | 105025 | 19054 | 35251 |
| c256_w128_p16 | fix_b | 190,834 | 48.14 | 88.72 | 319.02 | 29190 | 23541 | 1577 |
| c512_w256_p16 | base | 84,143 | 8.28 | 15.77 | 5828.64 | 107002 | 17598 | 40099 |
| c512_w256_p16 | fix_b | 214,862 | 65.57 | 140.03 | 65.56 | 25099 | 20784 | 1180 |
| c512_w512_p16 | base | 233,123 | 69.45 | 144.62 | 0.23 | 25939 | 21565 | 1250 |
| c512_w512_p16 | fix_b | 221,147 | 75.07 | 187.41 | 0.21 | 23850 | 19987 | 1198 |
| c1_w128_p16 | base | 8,282 | 1.00 | 0.50 | 0.14 | 20000 | 0 | 1 |
| c1_w128_p16 | fix_b | 8,440 | 1.00 | 0.50 | 0.16 | 20000 | 0 | 0 |
| mixed_w128_p16 | base | 160,086 | 18.89 | 10.39 | — | 20580 | 11285 | 8817 |
| mixed_w128_p16 | fix_b | 160,110 | 18.78 | 10.36 | — | 20779 | 11329 | 8778 |
| batch64_w128_p16 | base | 977,139 | 477.97 | 9.02 | — | 4195 | 3285 | 2425 |
| batch64_w128_p16 | fix_b | 995,956 | 479.76 | 8.98 | — | 4177 | 3249 | 2412 |
| blocking_async_w128_p16 | base | 87,650 | 8.48 | 15.74 | 2663.85 | 105134 | 19312 | 34195 |
| blocking_async_w128_p16 | fix_b | 190,703 | 43.45 | 83.62 | 224.81 | 29689 | 23473 | 1677 |

### Credit grants in B

Only queued requests produce grants. Mean batch size divides grants by nonempty
grant passes. Unclaimed counts are sampled immediately after each such pass.
Grant-to-poll covers claimed async grants. Credits and admitted tickets share
the same event sampling points. Their gap also includes claimed credits awaiting
admission. Zero batches leave grant averages undefined.

| B cell | Batches | Grants | Mean / max batch | Mean / peak unclaimed | Grant to poll µs | Credits | Admitted | Gap |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| c256_w128_p16 | 2317 | 104719 | 45.20 / 123 | 56.16 / 123 | 171.56 | 120.52 | 88.72 | 31.80 |
| c512_w256_p16 | 270 | 14444 | 53.50 / 256 | 71.94 / 256 | 418.78 | 152.57 | 140.03 | 12.55 |
| c512_w512_p16 | 0 | 0 | — / 0 | — / 0 | — | 189.05 | 187.41 | 1.64 |
| c1_w128_p16 | 0 | 0 | — / 0 | — / 0 | — | 0.50 | 0.50 | 0.00 |
| mixed_w128_p16 | 0 | 0 | — / 0 | — / 0 | — | 11.56 | 10.36 | 1.20 |
| batch64_w128_p16 | 0 | 0 | — / 0 | — / 0 | — | 10.42 | 8.98 | 1.44 |
| blocking_async_w128_p16 | 1998 | 77506 | 38.79 / 104 | 55.32 / 117 | 210.00 | 111.37 | 83.62 | 27.75 |

In overload, groups grew from about eight entries to 48 and 66. Fewer DATA
SQEs and eventfd writes accompanied the larger groups. The C512/W256 device
write rate reached 99.6% of the C512/W512 control. This supports the serial
refill hypothesis. Neither the hardware bandwidth limit nor the individual
contributions of scheduling and batching were isolated.

## Reproduction and limits

- A uses `44e48e00e139297dc9574ebe431afdf6182f8b46`. B uses
  `3878e33e4dbf15cc7aea0b893b989e70a99b2622`. See [builds.json](builds.json)
  for commit, source patch and binary hashes. The runner
  [scripts/run_fix_b_ab.py](scripts/run_fix_b_ab.py) and exact source patches
  ([scripts/base-formal.patch](scripts/base-formal.patch),
  [scripts/base.patch](scripts/base.patch),
  [scripts/fix_b-formal.patch](scripts/fix_b-formal.patch), and
  [scripts/fix_b.patch](scripts/fix_b.patch)) are archived alongside the results.
  Both arms include the same optional blocking workload in write-perf. The A
  diagnostic patch samples the inflight histogram. B includes its own bench
  counters.
- One z3-highmem-16-highlssd in us-east1-b, CPUs 0–15, eight Tokio workers.
  After building, the runner dismantled the temporary RAID and formatted
  /dev/nvme1n1 alone as ext4 with lazy inode and journal initialization disabled.
  PITR V8, parallel WAL, Native Async, Direct Tokio, 1,024-byte values, P16.
- Formal builds used `--release --no-default-features`. Diagnostic builds
  used `--release --features bench`. Odd pairs ran AB, even pairs BA.
  A 1.6M point attempt failed before measurement due to the single-segment
  1 GiB WAL cap. The verified matrix uses 128K puts per process, 20K for C1
  and 640K for Batch64. C1 and Batch64 sampled every request, others every
  tenth. Mixed uses 14 synchronous point and two batch writers with 16 entries
  per batch. Batch64 uses 16 threads.
- Each formal cell accumulated 10.7–41.4 seconds per arm over separate short
  processes. This limits inference about sustained throughput, thermal
  behavior and rare tail events. Neither overload cell is a matched C=W
  comparison at the same window.
- [runs.csv](runs.csv) includes blocking worker tuples of task index, puts,
  first and last completion in µs from start, and maximum put duration in ns.
  [diag.csv](diag.csv) includes raw grant counters and histogram bins for
  0, 1, 2–3, 4–7 and successive powers of two up to 256–511 and 512+.
  [summary.json](summary.json), [plan.json](plan.json) and
  [remote-exit.json](remote-exit.json) cover 280 formal and 14 diagnostic runs.
  All 294 result and metadata pairs were verified against the schedule.
  The retained raw archive SHA-256 is
  `4e90099905af426ac35447c8c59543e41258e57966f1873e115e0cc389431040`.

After checksum and run validation, Terraform destroyed the temporary environment.
GCP inventories confirmed removal of the VM, boot disk, SSH rule, VPC, subnet
and routes.
