# R6c-1 · Short DATA writev waits on a single Z3 SSD

**Keep the default disabled.** Neither candidate met the 2% C512 1 KiB throughput screen. Both lost throughput in every C16 pair despite lower median tail latency. This closes the short-wait screen without promoting a candidate to PITR or T8 qualification.

## Release results

Each entry is the median of three runs for that metric. Δ compares arm medians within the cell. The last column compares each run with A in the same repetition. Latencies are milliseconds, worker cost is estimated ns/op, and QD is device weighted I/O time divided by process wall time.

| Cell | Arm | TPS | Δ | P99 | P99.9 | Worker | QD | Paired TPS Δ (%) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| C512 1 KiB T12 | A | 268,876 | — | 4.007 | 5.462 | 3376 | 1.223 | — |
| | B | 271,935 | +1.14% | 4.174 | 5.708 | 3321 | 1.068 | +1.93, −1.66, +1.14 |
| | C | 270,121 | +0.46% | 3.999 | 5.210 | 3367 | 1.063 | +0.71, −1.10, +0.46 |
| C512 256 B T12 | A | 304,983 | — | 3.522 | 4.685 | 3023 | 1.121 | — |
| | B | 290,673 | −4.69% | 3.571 | 4.759 | 3151 | 0.965 | −4.69, +5.49, −5.76 |
| | C | 299,549 | −1.78% | 3.475 | 4.612 | 3057 | 0.908 | +1.41, +3.80, −3.38 |
| C16 1 KiB T8 | A | 70,982 | — | 0.510 | 0.697 | 8267 | 1.272 | — |
| | B | 68,650 | −3.29% | 0.503 | 0.655 | 8389 | 1.149 | −3.46, −2.96, −4.20 |
| | C | 68,206 | −3.91% | 0.500 | 0.646 | 8292 | 1.125 | −2.70, −3.91, −3.48 |

C512 results vary by repetition. In particular, C at 256 B won two pairs while its median fell. Three repetitions support screening only. Worker CPU uses thread snapshots near 0.25 and 1.85 seconds divided by whole-run throughput. All Release snapshots were complete. See [runs.csv](runs.csv) for individual latency maxima, process CPU and bandwidth.

## Diagnostic evidence

One bench run per arm and C512 cell with CPU and mutex sampling every 64. DATA and sync counts are per 1,000 measured operations. Frames include packed and solo DATA. Tickets per sync below use (packed tickets + solo frames) / fsync for these single-frame point writes. The archived runner's CSV uses ops / fsync as a proxy because the unsampled placed-ticket count was unavailable. Measurement and drain boundaries differ.

| Size | Arm | DATA | Frames/SQE | Sync | Tickets/sync | Defers | Mean µs | Target % | Expired % | Inflight zero % | Completion ns/CQE |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 KiB | A | 107.95 | 3.225 | 23.94 | 41.84 | 0 | — | — | — | — | 2231 |
| | B | 96.16 | 3.673 | 26.10 | 38.39 | 27981 | 16.85 | 16.20 | 77.64 | 5.37 | 2628 |
| | C | 84.58 | 4.144 | 24.72 | 40.53 | 21878 | 19.36 | 21.42 | 71.64 | 6.25 | 2798 |
| 256 B | A | 143.11 | 1.182 | 27.44 | 36.50 | 0 | — | — | — | — | 1571 |
| | B | 104.47 | 1.806 | 28.05 | 35.72 | 48362 | 14.21 | 0.74 | 90.46 | 7.88 | 2115 |
| | C | 97.95 | 1.934 | 28.51 | 35.14 | 44133 | 16.51 | 0.85 | 88.91 | 9.17 | 2153 |

Release reasons use defer starts as denominator. Other releases include no pending admission. Flush/stop counts were zero during measurement, which excludes close. Elapsed defer time includes work between polls and can overlap I/O. A 2 µs deadline therefore does not guarantee service in 2 µs. At 256 B fewer than 1% reached four frames before another release condition won.

C reduced DATA SQEs per 1,000 operations by 21.6% and 31.6% respectively. Both sizes required more syncs per operation. Sampled ring-submit CPU per retired ticket at 256 B fell from 499 to 353 ns with C, while completion rose from 336 to 342 ns and durability from 484 to 492 ns. At 1 KiB completion rose from 375 to 397 ns. These ratios divide sampled stage CPU by sampled retired tickets. All 21 stages summed to sampled CPU with zero clock errors. [Counters](diag_counters.json) include both CPU snapshots and WAL deltas.

This repeats the [earlier sweep](../z3-v8-step3-pr878-writev-coalesce-sweep-20261226/README.md) observation that larger DATA batches need not improve group commit. Lower QD alone cannot establish device starvation. Holding the source fixed isolates the policy comparison but cannot establish why [R6a](../z3-v8-step3-pr892-r6a-ab-20261227/README.md) changed batch sizes. Next, measure the time to the next contiguous placed frame by durability state and distinguish unprepared tickets from prepared work awaiting placement before testing another wait policy.

## Reproduction and verification

- One Z3 highmem 16 highlssd host in us-east1-b, Xeon Platinum 8481C, CPUs 0–15, kernel 7.0.0-1022-gcp. Only /dev/nvme1n1 mounted for testing, ext4 rw,noatime. [Host](host-metadata.json).
- [Runner](run_r6c1.py) with `--source-sha b5d6af3b4b98a4a8979bda7943f5d9f726941a77`, clean detached checkout, no patches. Shared [builds](builds.json) across all arms. Release uses `--release --no-default-features` without profiling. Diagnostics use `--release --features bench`. Build keys retain the baseline prefix.
- [Plan](plan.json) rotates ABC, BCA, CAB for each Release cell. A/B/C set `TOYKV_WAL_V8_DATA_WRITEV_COALESCE_TARGET` and `TOYKV_WAL_V8_DATA_WRITEV_COALESCE_MAX_WAIT_US` to 0/0, 4/2 and 4/5 respectively. Pure WAL async points, 1 GiB segment, no warmup, two seconds measured, latency sampled every ten operations. Parallel Worker, W512, P4, packed header flag 1. No production changes.
- [Summary](summary.json) and [remote exit](remote-exit.json) agree on 33/33. The [archive checksum](r6c1.tgz.sha256) passed locally. All planned IDs matched paired result and metadata files, successful return codes, source and binary digests, environment and CPU affinity. The original tarball and checksum are retained off-repository.
- The isolated network passed ingress audit and the runner preflight. The 45-minute lifetime at the estimated USD 2.60/hour gave a USD 1.95 admission estimate under the USD 2 ceiling. After archive verification Terraform state was empty and fresh inventory queries found no experiment VM, boot disk, SSH rule, subnet, VPC or route.
