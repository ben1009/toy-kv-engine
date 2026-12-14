# RFC 038 M2b & M2c — `batch16` Kernel Trace and 2×2 Factorial Study on GCP (2026-12-14)

This report records the 64-run GCP evaluation of **M2b** (`batch16` `trace-cmd` kernel diagnostics across all 4 arms) and **M2c** (60-run 2×2 factorial comparing durability primitive × DATA submission order across `point8`, `point32`, and `batch16`) for [RFC 038](../../../../rfcs/038-native-async-dsync-wal.md) at `main` commit `48b042505dc24d038b6f27324d14350cd9730b8c` (after PR #705).

## Executive Summary

- **M2b shows strong correlation between the `batch16` `RWF_DSYNC` regression and JBD2/WSM amplification (`5.07×` `jbd2_start_commit`, `5.04×` `WSM`)**:
  - Under `batch16` (`320,000` ops / `20,000` batches), `RWF_DSYNC` (`C`) eliminates **93.1%** of `io-wq` worker events (`2,769 -> 190`) and **92.6%** of `ext4_sync_file_enter` (`1,413 -> 104`) compared to `io_uring` `fsync` (`B`), and `worker_fsync_sqe_count` drops from `1,310` to `0`.
  - However, `C` increases `jbd2_start_commit` from `1,385` to **7,023** (**+407.1%**, `5.07×` `B`) and metadata-sync block writes (`rwbs=WSM`) from `2,809` to **14,161** (**+404.1%**, `5.04×` `B`). Arm `D` (`rwf_dsync` + `ticket_prefix`) shows the same pattern (`jbd2_start_commit = 6,770`, `WSM = 13,648`).
- **M2c attributes the `point32` throughput regression to `Ready Order`, while tail-latency regressions remain**:
  - On `point32` (`writers=32`), **`D` (`rwf_dsync` + `ticket_prefix`) beats `C` (`rwf_dsync` + `any_ready_ticket`) across all 4 metrics in 5/5 reps**: **+5.04%** throughput (`[+3.63%, +7.25%]`), **-2.40%** CPU/op, **-3.62%** `P99`, and **-12.14%** `P99.9`.
  - `D vs A` (`rwf_dsync` + `ticket_prefix` vs `io_uring` + `ticket_prefix`) is **+0.26%** throughput (`[-0.80%, +0.87%]`, 3/5) and **-0.49%** CPU/op (5/5), attributing the `-4.55%` `point32` throughput regression in `C vs A` to `any_ready_ticket` rather than `RWF_DSYNC`; however, `RWF_DSYNC` still exhibits tail-latency regression on `point32` (`D vs A`: `P99 +8.04%`, `P99.9 +16.66%`) and `point8` (`D vs A`: `P99 +15.41%`, `P99.9 +86.85%`), so `RWF_DSYNC` is not ready for default promotion.
- **On `point8` (`writers=8`), `RWF_DSYNC` improves both throughput and CPU**:
  - `C vs B`: **+8.85%** throughput (`5/5` wins), **-4.77%** CPU/op (`5/5` wins).
  - `D vs A`: **+6.13%** throughput (`5/5` wins), **-4.91%** CPU/op (`5/5` wins).
- **On `batch16` (`writers=16`, `wal_batch_size=16`), both `C` and `D` regress**:
  - `C vs B`: **-17.86%** throughput (`0/5` wins), **+52.49%** `P99`.
  - `D vs A`: **-16.70%** throughput (`0/5` wins), **+69.57%** `P99`.

## Environment & Methodology

- **Host**: GCP `c4-standard-16-lssd` (`us-central1-a`), 16 vCPUs (`Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`, 8 cores × 2 threads), Linux `7.0.0-1021-gcp`.
- **Storage**: `/dev/md127` mounted at `/mnt/test-ssd` (`ext4 rw,noatime,stripe=256`).
- **Source & Binary**:
  - `main` commit: `48b042505dc24d038b6f27324d14350cd9730b8c`
  - `write-perf` SHA-256: `ec3a53c475a3e7ad2820cdeb6a9ffa5e9ac7fba22377a4a9bc163d29be9a07ac`
- **Common `write-perf` flags**:
  `--compaction none --wal --pitr --pitr-format v8 --expected-v8-data-backend worker --wal-io-mode parallel --latency-sample-every 10 --value-size 1024`
- **2×2 Factorial Arms (explicitly set and verified via `result.json`)**:
  - **Arm A (`io_uring` + `ticket_prefix`)**: `TOYKV_BENCH_V8_WORKER_FSYNC_MODE=io_uring`, `TOYKV_BENCH_V8_DATA_SUBMIT_ORDER=ordered`
  - **Arm B (`io_uring` + `any_ready_ticket`)**: `TOYKV_BENCH_V8_WORKER_FSYNC_MODE=io_uring`, `TOYKV_BENCH_V8_DATA_SUBMIT_ORDER=ready`
  - **Arm C (`rwf_dsync` + `any_ready_ticket`)**: `TOYKV_BENCH_V8_WORKER_FSYNC_MODE=rwf_dsync`, `TOYKV_BENCH_V8_DATA_SUBMIT_ORDER=ready`
  - **Arm D (`rwf_dsync` + `ticket_prefix`)**: `TOYKV_BENCH_V8_WORKER_FSYNC_MODE=rwf_dsync`, `TOYKV_BENCH_V8_DATA_SUBMIT_ORDER=ordered`
- **Effective Config & Counter Verification**:
  - All 64 runs verified `wal_io_start.worker_fsync_mode == wal_io_end.worker_fsync_mode` and matched `v8_data_submit_order` (`16/16` per arm).
  - Zero WAL inode rotations occurred across all 64 runs (`wal_io_start.data.inode == wal_io_end.data.inode`).
  - Worker SQE/CQE counters are computed as `wal_io_end - wal_io_start`: `A/B` report `worker_fsync_sqe_count == frontier_writes` and `0` DSYNC CQEs; `C/D` report `0` `worker_fsync_sqe_count`, `worker_data_dsync_cqe_count == 80,000` (`point8`) / `100,000` (`point32`) / `40,000` (`batch16` `m2c`) / `20,000` (`batch16` `m2b`), and `worker_frontier_dsync_cqe_count == frontier_writes`.

## Per-Arm Medians (60 `m2c_abcd` Runs)

| Workload | Arm | Throughput (ops/s) | CPU/op (µs) | P50 (ms) | P99 (ms) | P99.9 (ms) | Frontiers | `fdatasync` (ms) | `frontier_write` (ms) | Inflight Max |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point8` | A | 32,380.1 | 38.68 | 0.214 | 0.694 | 1.020 | 11,506 | 571.1 | 474.3 | 8 |
| `point8` | B | 32,079.6 | 39.51 | 0.215 | 0.708 | 1.173 | 11,530 | 620.0 | 486.5 | 8 |
| `point8` | C | 34,571.1 | 37.39 | 0.184 | 0.712 | 1.373 | 10,651 | 0.0 | 652.3 | 8 |
| `point8` | D | 34,513.3 | 36.87 | 0.184 | 0.773 | 1.745 | 10,699 | 0.0 | 641.2 | 8 |
| `point32` | A | 72,418.0 | 60.77 | 0.378 | 1.121 | 1.351 | 9,097 | 391.8 | 412.4 | 29 |
| `point32` | B | 69,077.0 | 62.53 | 0.402 | 1.133 | 1.448 | 8,993 | 399.5 | 437.1 | 32 |
| `point32` | C | 69,293.6 | 61.72 | 0.390 | 1.261 | 1.842 | 9,425 | 0.0 | 634.4 | 32 |
| `point32` | D | 72,310.1 | 60.24 | 0.366 | 1.215 | 1.541 | 9,719 | 0.0 | 596.9 | 30 |
| `batch16` | A | 393,385.2 | 7.24 | 0.626 | 1.067 | 2.005 | 2,629 | 345.4 | 130.8 | 9 |
| `batch16` | B | 407,223.8 | 7.09 | 0.610 | 1.059 | 1.842 | 2,680 | 351.7 | 128.1 | 16 |
| `batch16` | C | 337,557.0 | 7.36 | 0.738 | 1.535 | 2.043 | 2,596 | 0.0 | 381.6 | 16 |
| `batch16` | D | 328,034.8 | 7.36 | 0.752 | 1.727 | 2.501 | 2,613 | 0.0 | 398.2 | 11 |

## Paired Comparisons (5 Reps Each)

Values are paired per-rep percentage deltas: `median [min, max] (wins/5)`. Higher is better for throughput; lower is better for CPU/op, `P99`, and `P99.9`.

| Workload | Pair | Throughput | CPU/op | P99 | P99.9 |
| --- | --- | --- | --- | --- | --- |
| `point8` | `B vs A` | -2.42% [-7.04%, +4.73%] (1/5) | +1.95% [+1.33%, +3.15%] (0/5) | +2.22% [-1.18%, +22.18%] (1/5) | +12.00% [-17.02%, +888.34%] (1/5) |
| `point8` | `C vs B` | +8.85% [+2.80%, +16.97%] (5/5) | -4.77% [-6.79%, -3.79%] (5/5) | -0.98% [-11.97%, +7.35%] (3/5) | +8.70% [-84.42%, +76.79%] (2/5) |
| `point8` | `D vs A` | +6.13% [+3.24%, +12.31%] (5/5) | -4.91% [-5.98%, -4.46%] (5/5) | +15.41% [-0.72%, +18.70%] (1/5) | +86.85% [-22.28%, +91.87%] (1/5) |
| `point8` | `D vs C` | -0.28% [-5.05%, +7.24%] (1/5) | -2.75% [-3.15%, +0.23%] (4/5) | +6.56% [-3.15%, +19.59%] (1/5) | +24.58% [-47.02%, +69.24%] (1/5) |
| `point8` | `C vs A` | +7.29% [+4.73%, +8.73%] (5/5) | -3.26% [-4.98%, -1.76%] (5/5) | +2.52% [-3.32%, +8.31%] (2/5) | +34.63% [+12.14%, +54.02%] (0/5) |
| `point32` | `B vs A` | -4.38% [-5.69%, -3.39%] (0/5) | +2.90% [+1.44%, +3.61%] (0/5) | +1.32% [-1.17%, +6.20%] (2/5) | +2.52% [-7.16%, +21.59%] (2/5) |
| `point32` | `C vs B` | -0.18% [-2.65%, +1.37%] (2/5) | -1.41% [-1.59%, -0.09%] (5/5) | +10.58% [+6.87%, +16.29%] (0/5) | +28.56% [+13.32%, +72.48%] (0/5) |
| `point32` | `D vs A` | +0.26% [-0.80%, +0.87%] (3/5) | -0.49% [-1.29%, -0.06%] (5/5) | +8.04% [+6.52%, +10.86%] (0/5) | +16.66% [-1.28%, +17.73%] (1/5) |
| `point32` | `D vs C` | +5.04% [+3.63%, +7.25%] (5/5) | -2.40% [-2.82%, -1.42%] (5/5) | -3.62% [-7.56%, -1.07%] (5/5) | -12.14% [-43.93%, -3.68%] (5/5) |
| `point32` | `C vs A` | -4.55% [-6.12%, -3.61%] (0/5) | +1.51% [+1.36%, +1.97%] (0/5) | +14.92% [+8.28%, +16.88%] (0/5) | +27.74% [+18.10%, +109.72%] (0/5) |
| `batch16` | `B vs A` | +2.88% [+1.80%, +4.47%] (5/5) | -0.94% [-4.64%, +1.09%] (4/5) | +6.67% [-17.50%, +7.00%] (1/5) | -5.77% [-57.05%, +58.83%] (3/5) |
| `batch16` | `C vs B` | -17.86% [-18.56%, -15.69%] (0/5) | +3.02% [+1.83%, +4.66%] (0/5) | +52.49% [-3.58%, +69.06%] (1/5) | +50.75% [-32.69%, +62.87%] (1/5) |
| `batch16` | `D vs A` | -16.70% [-18.09%, -14.86%] (0/5) | +2.02% [-0.74%, +3.15%] (1/5) | +69.57% [+36.12%, +78.24%] (0/5) | +4.94% [-2.74%, +88.08%] (1/5) |
| `batch16` | `D vs C` | -1.64% [-5.42%, -1.03%] (0/5) | +0.20% [-0.69%, +1.66%] (2/5) | +4.17% [-3.56%, +84.58%] (1/5) | +23.44% [-33.43%, +75.91%] (2/5) |
| `batch16` | `C vs A` | -14.19% [-17.09%, -13.26%] (0/5) | +2.03% [-1.76%, +2.94%] (1/5) | +34.08% [-3.43%, +80.33%] (1/5) | +6.92% [-35.57%, +57.63%] (2/5) |

## M2b Kernel Diagnostics (`trace-cmd`, `batch16`, 320,000 Ops / 20,000 Batches)

| Run ID | Arm | Throughput (ops/s) | Puts / Frontier | `FsyncSQE` | `DataDsync` | `FrDsync` | `io_uring_queue_async_work` | `io-wq` worker events | `ext4_sync_file_enter` | `jbd2_start_commit` | `rwbs=WS` | `rwbs=WSM` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `m2b-61-batch16-a` | A | 366,863.0 | 237.7 | 1,346 | 0 | 0 | 1,682 | 3,028 | 1,449 | 1,421 | 15,686 | 2,880 |
| `m2b-62-batch16-b` | B | 382,161.0 | 244.3 | 1,310 | 0 | 0 | 1,455 | 2,769 | 1,413 | 1,385 | 19,945 | 2,809 |
| `m2b-63-batch16-c` | C | 317,095.0 | 236.7 | 0 | 20,000 | 1,352 | 185 | 190 | 104 | 7,023 | 19,581 | 14,161 |
| `m2b-64-batch16-d` | D | 299,819.9 | 230.7 | 0 | 20,000 | 1,387 | 401 | 411 | 104 | 6,770 | 15,742 | 13,648 |

### Caveats & Next Steps

- **Kernel trace capture boundaries & completeness limits**:
  - Each arm has only a single `trace-cmd` run (`n = 1`), and `trace-cmd` runs are overhead-bearing diagnostics rather than unprofiled throughput baselines.
  - In [`traces.csv`](traces.csv), `block_rq_issue` and `block_rq_complete` counts differ by 10.3%–15.2% (`A`: `18,567` vs `16,506`; `B`: `22,755` vs `19,298`; `C`: `33,743` vs `28,670`; `D`: `29,391` vs `26,350`), indicating capture-window boundaries, request coalescing/splitting, or incomplete event pairing; trace counts should be interpreted as strong directional evidence rather than a complete accounting of all physical device flushes.
- **Next Steps**:
  1. **M4a (`SlidingInitialize` vs `Fallocate` on `batch16`)**: Evaluate existing `SlidingInitialize` against `Fallocate` across `Fsync` and `RWF_DSYNC` (4-arm `E/F/G/H` study, 20 runs + kernel trace) to test whether eliminating extent conversion recovers `batch16` `RWF_DSYNC` performance, accounting for full initialization CPU, write amplification, and SSD bandwidth.
  2. **M4b (Sustained & rotation cost)**: Measure steady-state sustained writes and segment rotation overhead with initialization active.
  3. **M2d (Conditional cross-`WriteGroup` coalescing)**: Only if `batch16` still regresses after M4a/M4b, evaluate contiguous DATA SQE coalescing (`writev` + `RWF_DSYNC`).

## Provenance

- Local archive: `bench-results/rfc038-m2bc-gcp-20261214/rfc038-m2bc-results.tar.gz` (git-ignored)
- Archive SHA-256: `f7898e5978c002e1d688cc20c97ac55175e45dbc18ac2aad52c59e52a9f51a3c` (`sha256sum -c` verified `OK`; `64/64` `returncode == 0`, `4/4` `report_returncode == 0`)
- Data files in this directory:
  - [`runs.csv`](runs.csv) — all 64 runs (`60` `m2c_abcd` + `4` `kernel_diag`)
  - [`comparisons.csv`](comparisons.csv) — paired per-rep medians, `[min, max]` spreads, and win counts
  - [`traces.csv`](traces.csv) — `trace-cmd` kernel diagnostic summary for `m2b-61`..`m2b-64`
