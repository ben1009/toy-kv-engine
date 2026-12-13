# RFC 037 M1b matched-throughput and kernel diagnostics on GCP, 2026-12-13

**At matched throughput (300, 450, and 600 MiB/s at QD=4), `RWF_DSYNC` (Arm C) simultaneously reduced CPU/GiB by 37.5%–46.7%, durable I/O P99 by 9.7%–72.3%, and end-to-end P99 by 41.2%–98.6% compared with `io_uring WRITE + FSYNC` (Arm B).** Kernel tracing (`trace-cmd`) showed that Arm C eliminated all per-group `io-wq` enqueues (`0` vs `16,448`) and `ext4_sync_file_enter` calls (`1` setup sync vs `16,449`) without adding extra `jbd2` commits or block-layer flush flags.

## Environment, calibration, and qualification

All 72 runs ran on a disposable `us-central1-a` `c4-standard-16-lssd` host running Linux `7.0.0-1021-gcp` with two 375 GiB NVMe Local SSDs (`nvme0n1`, `nvme1n1`) on `/dev/md127` RAID0 (`ext4`, `rw,noatime,stripe=256`), using the same release binary (`durability-perf` with `bench` feature) built from commit `58ad9d0f1ca9d641de14fd95a411fa60f9bef57a`.

- **CPU & schedstat calibration**: `/proc/sys/kernel/sched_schedstats` was `0` by default on the host; enabling it (`1`) and running a 2.000 s busy-burn yielded `process_time = 1.998 s`, `/proc/stat = 2.05 s`, and `/proc/schedstat = 2.047 s`. Across all 45 M1b runs, `host_sched_cpu_seconds_per_gib` tracked `process_cpu_seconds_per_gib` within ~1% (`host_sched_cpu_status: "ok"`).
- **Qualification (9/9 passed, QD=4, 16 KiB × 1 GiB, immediate mode)**: `scheduled_durable_mib_per_sec` stayed within 0.004% of target across all three rates (`299.99–300.00`, `449.99–450.00`, `599.99–600.00 MiB/s`) with zero readback, token, or I/O errors.

## M1b matched-throughput performance (45 runs, QD=4, immediate mode)

Five rounds rotated arm order within each target rate (`[a,b,c]`, `[b,c,a]`, `[c,a,b]`, `[a,c,b]`, `[b,a,c]`). Values are five-round medians; paired C/B changes are medians of within-round percentages `100 × (C / B − 1)`.

| Target (MiB/s) | Arm | Sched MiB/s | Proc CPU (s/GiB) | Schedstat CPU (s/GiB) | E2E P99 (µs) | Queue P99 / Max (µs) | Durable P99 (µs) | Dev QD | OOO Ratio |
| ---: | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| 300 | A | 300.00 | 0.984 | 0.985 | 2,698.2 | 2,496.2 / 6,058.1 | 221.3 | 0.630 | 0.0239 |
| 300 | B | 300.00 | 2.466 | 2.484 | 3,552.6 | 3,345.8 / 6,670.9 | 185.6 | 0.625 | 0.0002 |
| 300 | C | 300.00 | 1.529 | 1.533 | 51.2 | 2.9 / 48.1 | 49.8 | 0.548 | 0.0000 |
| 450 | A | 450.00 | 4.735 | 4.736 | 23,989.3 | 23,852.5 / 28,310.3 | 243.1 | 1.016 | 0.0268 |
| 450 | B | 449.99 | 2.005 | 2.005 | 27,738.2 | 27,600.8 / 31,769.2 | 260.2 | 0.913 | 0.0014 |
| 450 | C | 450.00 | 1.239 | 1.244 | 14,784.8 | 14,647.3 / 16,831.1 | 179.1 | 0.906 | 0.0007 |
| 600 | A | 600.00 | 3.912 | 3.912 | 30,270.9 | 30,196.8 / 30,753.8 | 393.6 | 1.662 | 0.0785 |
| 600 | B | 599.98 | 1.582 | 1.583 | 44,268.3 | 44,165.4 / 46,519.5 | 291.3 | 1.138 | 0.0045 |
| 600 | C | 599.99 | 0.864 | 0.869 | 8,342.4 | 8,239.6 / 11,786.6 | 189.5 | 1.315 | 0.0054 |

| Target (MiB/s) | C/B Proc CPU | C/B Schedstat CPU | C/B E2E P99 | C/B Durable P99 |
| ---: | ---: | ---: | ---: | ---: |
| 300 | -37.84% | -37.45% | -98.56% | -72.32% |
| 450 | -39.77% | -39.53% | -52.16% | -9.65% |
| 600 | -46.68% | -46.60% | -41.16% | -12.99% |

## `cq-batch` sensitivity (6 runs, QD=4)

| Target (MiB/s) | Arm B Submit Syscalls | Arm C Submit Syscalls | B / C Proc CPU (s/GiB) | C/B Proc CPU | B / C Schedstat CPU (s/GiB) | C/B Schedstat CPU |
| ---: | ---: | ---: | --- | ---: | --- | ---: |
| 300 | 99,124 | 65,533 | 2.477 / 1.537 | -37.93% | 2.484 / 1.541 | -37.94% |
| 450 | 84,177 | 64,018 | 1.975 / 1.251 | -36.66% | 1.982 / 1.257 | -36.55% |
| 600 | 68,861 | 48,008 | 1.396 / 0.740 | -46.99% | 1.404 / 0.744 | -46.96% |

Even when `cq-batch` reduced Arm B's submission syscalls, Arm C's 36.7%–47.0% CPU reduction persisted, confirming that the CPU savings come from avoiding `io-wq` Fsync execution rather than syscall count.

## Kernel trace diagnostics (12 runs, 256 MiB = 16,384 measured + 64 warm-up groups)

Three unpaced rounds per `(QD, Arm)` wrapped with `trace-cmd record`. Values are three-round medians.

| QD | Arm | Durable P99 (µs) | `io_uring_submit_req` | `io_uring_queue_async_work` | `io-wq` worker events | `ext4_sync_file_enter` | `jbd2_start_commit` / `flushing` | `block_rq_issue` RWBS |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| 2 | B | 82.1 | 32,896 | 16,448 | 32,896 | 16,449 | 1 / 1 | RS: 16448, WS: 32896, WSM: 3 |
| 2 | C | 310.8 | 16,448 | 0 | 0 | 1 | 1 / 1 | RS: 16448, WS: 32896, WSM: 3 |
| 4 | B | 375.0 | 32,896 | 16,448 | 32,896 | 16,449 | 1 / 1 | RS: 16448, WS: 32896, WSM: 3 |
| 4 | C | 450.2 | 16,448 | 0 | 0 | 1 | 1 / 1 | RS: 16448, WS: 32896, WSM: 3 |

## Data, provenance, and next step

[Runs](runs.csv) contains all 72 runs, [Comparisons](comparisons.csv) contains the paired 5-round M1b medians, and [Traces](traces.csv) contains the 12 `trace-cmd` summaries. Next step: **M2** (4 KiB initialized overwrites and 4/16 KiB unwritten-extent B/C comparison) before any WAL protocol proposal.

| Artifact | Commit | SHA-256 |
| --- | --- | --- |
| durability-perf | 58ad9d0f1ca9d641de14fd95a411fa60f9bef57a | 8b84deef0066e1992aceab88b140ae9a00a593900b8655f0225adb09cff56e8e |
| rfc037-m1b-results.tar.gz | — | 526e9c05ee7f35d1bcd81dde41e6a3910870848d7d263f56a063afe64f5d3272 |
