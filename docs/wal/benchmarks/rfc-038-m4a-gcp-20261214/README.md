# RFC 038 M4a — `SlidingInitialize` vs `SlidingPointLookahead` on `batch16` (2026-12-14)

This report records the 24-run GCP evaluation (`20` `m4a_efgh` runs + `4` `trace-cmd` kernel diagnostic runs) of [RFC 038](../../../../rfcs/038-native-async-dsync-wal.md) **M4a** at `main` commit `9719a3c2dc2a642ed333a7daa9f3417b692e881a`.

## Executive Summary

- **`SlidingInitialize` cuts `RWF_DSYNC` `jbd2_start_commit` and `WSM` writes by ~61%, but severely degrades `batch16` throughput**:
  - In `trace-cmd` (`batch16`, `320,000` ops / `20,000` batches), `H` (`rwf_dsync` + `sliding-initialize`) reduces `jbd2_start_commit` from `6,898` (`F`) to `2,692` (**-61.0%**) and `rwbs=WSM` writes from `13,956` (`F`) to `5,447` (**-61.0%**). Note that `H` (`2,692`) remains above `G` (`1,460`), consistent with `SlidingInitialize` zero-writing without syncing initialization metadata ahead of `RWF_DSYNC`.
  - Despite lower JBD2 commits, `batch16` throughput drops sharply with `SlidingInitialize`: **`G vs E` `-38.27%`** (`[-38.48%, -36.05%]`, `0/5` wins), **`H vs F` `-26.53%`** (`[-26.74%, -26.10%]`, `0/5` wins), and **`H vs E` `-39.53%`** (`[-39.92%, -37.46%]`, `0/5` wins).
- **Root-cause signals from runtime and block-device counters**:
  1. **~2× device write amplification**: Median device write volume (`md127`) rises from `846.8 MiB` (`E`) to `1,660.6 MiB` (`G`) and `1,699.1 MiB` (`H`), with `device_qd_estimate` rising from `0.97` (`E`) / `1.45` (`F`) to `1.97` (`G`) / `2.76` (`H`).
  2. **Foreground lookahead blocking**: With a `1 MiB` window, `wait_calls` jumps from `0` (`E`/`F`) to `28,354` (`3,807.8 ms` cumulative wait in `G`) and `29,371` (`5,063.9 ms` in `H`), halving `batch16` frontier coalescing (`2,712` frontiers in `E` -> `5,398` in `G`, `5,244` in `H`).
- **Implication**: Because inline `SlidingInitialize` at `1 MiB` doubles SSD write volume and stalls DATA submission, **cross-`WriteGroup` DATA SQE coalescing (`M2d`)** (or off-hot-path segment pre-initialization) is the next candidate to address `batch16` `RWF_DSYNC` amplification.

## Environment & Methodology

- **Host**: GCP `c4-standard-16-lssd` (`us-central1-a`), 16 vCPUs (`Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`, 8 cores × 2 threads), Linux `7.0.0-1021-gcp`.
- **Storage**: `/dev/md127` mounted at `/mnt/test-ssd` (`ext4 rw,noatime,stripe=256`).
- **Source & Binary**:
  - `main` commit: `9719a3c2dc2a642ed333a7daa9f3417b692e881a`
  - `write-perf` SHA-256: `ec3a53c475a3e7ad2820cdeb6a9ffa5e9ac7fba22377a4a9bc163d29be9a07ac`
- **Common `write-perf` flags**:
  `--bench wal_batch_concurrent --threads 16 --wal-batch-size 16 --value-size 1024 --compaction none --wal --pitr --pitr-format v8 --expected-v8-data-backend worker --wal-io-mode parallel --latency-sample-every 10` (`640,000` ops for `m4a_efgh`, `320,000` ops for `kernel_diag`).
- **Arms (all with `TOYKV_BENCH_V8_DATA_SUBMIT_ORDER=ready` and `TOYKV_BENCH_V8_EXTENT_PREP_BYTES=1048576`)**:
  - **Config note**: `TOYKV_BENCH_V8_EXTENT_PREP=sliding-fallocate` (`FallocateOnly`) is rejected by `v8 embedded worker durability requires non-blocking extent preparation` (`leader.rs:14322`), so Arms **E** and **F** used `sliding-point-lookahead` (`1 MiB` window, `0.0 MiB` initialized on `batch16`), matching the M2c `batch16` baseline.
  - **Arm E**: `TOYKV_BENCH_V8_WORKER_FSYNC_MODE=io_uring`, `TOYKV_BENCH_V8_EXTENT_PREP=sliding-point-lookahead`
  - **Arm F**: `TOYKV_BENCH_V8_WORKER_FSYNC_MODE=rwf_dsync`, `TOYKV_BENCH_V8_EXTENT_PREP=sliding-point-lookahead`
  - **Arm G**: `TOYKV_BENCH_V8_WORKER_FSYNC_MODE=io_uring`, `TOYKV_BENCH_V8_EXTENT_PREP=sliding-initialize`
  - **Arm H**: `TOYKV_BENCH_V8_WORKER_FSYNC_MODE=rwf_dsync`, `TOYKV_BENCH_V8_EXTENT_PREP=sliding-initialize`

## Per-Arm Medians (`20` `m4a_efgh` Runs, `batch16`, `640,000` Ops)

| Arm | Mode / Prep | TP (ops/s) | CPU/op (µs) | P50 (ms) | P99 (ms) | P99.9 (ms) | Frontiers | `fdatasync` (ms) | `frontier_write` (ms) | `Alloc` / `Init` (MiB) | `Wait` Calls / Time (ms) | Dev Write (MiB) | Dev QD |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| E | `io_uring` / `point-lookahead` | 418,878.6 | 6.94 | 0.601 | 0.939 | 1.261 | 2,712 | 352.5 | 111.3 | 792.0 / 0.0 | 0 / 0.0 | 846.8 | 0.97 |
| F | `rwf_dsync` / `point-lookahead` | 344,011.9 | 7.14 | 0.734 | 1.032 | 1.629 | 2,592 | 0.0 | 362.9 | 792.0 / 0.0 | 0 / 0.0 | 1,037.0 | 1.45 |
| G | `io_uring` / `sliding-initialize` | 258,850.6 | 7.46 | 0.938 | 1.926 | 2.188 | 5,398 | 574.1 | 553.0 | 803.0 / 802.4 | 28,354 / 3,807.8 | 1,660.6 | 1.97 |
| H | `rwf_dsync` / `sliding-initialize` | 253,081.6 | 7.55 | 0.926 | 2.068 | 2.263 | 5,244 | 0.0 | 875.1 | 802.0 / 801.8 | 29,371 / 5,063.9 | 1,699.1 | 2.76 |

## Paired Comparisons (`5` Reps Each)

Values are paired per-rep percentage deltas: `median [min, max] (wins/5)`. Higher is better for throughput; lower is better for CPU/op, `P99`, and `P99.9`.

| Pair | Throughput | CPU/op | P99 | P99.9 |
| --- | --- | --- | --- | --- |
| `F vs E` | -17.91% [-18.70%, -14.64%] (0/5) | +2.86% [+1.45%, +4.38%] (0/5) | +5.09% [-23.40%, +39.66%] (1/5) | +21.47% [-19.23%, +63.18%] (1/5) |
| `G vs E` | -38.27% [-38.48%, -36.05%] (0/5) | +7.50% [+4.43%, +9.28%] (0/5) | +103.97% [+45.54%, +125.54%] (0/5) | +73.50% [+4.72%, +156.56%] (0/5) |
| `H vs G` | -2.23% [-2.39%, -1.71%] (0/5) | +0.81% [+0.04%, +4.22%] (0/5) | +6.01% [+5.72%, +17.56%] (0/5) | +5.48% [-17.74%, +18.09%] (1/5) |
| `H vs F` | -26.53% [-26.74%, -26.10%] (0/5) | +5.80% [+3.75%, +8.29%] (0/5) | +99.21% [+71.68%, +115.27%] (0/5) | +37.43% [+30.43%, +68.68%] (0/5) |
| `H vs E` | -39.53% [-39.92%, -37.46%] (0/5) | +8.83% [+7.45%, +9.86%] (0/5) | +126.22% [+57.18%, +139.78%] (0/5) | +104.89% [+11.01%, +123.51%] (0/5) |

## Kernel Diagnostics (`trace-cmd`, `batch16`, `320,000` Ops / `20,000` Batches)

| Run ID | Arm | TP (ops/s) | `Init` (MiB) | `io_uring_queue_async_work` | `io-wq` worker events | `ext4_sync_file_enter` | `jbd2_start_commit` | `rwbs=WS` | `rwbs=WSM` | `block_rq_issue` | `block_rq_complete` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `m4a-21-batch16-e` | E | 399,458.1 | 0.0 | 1,483 | 2,835 | 1,450 | 1,423 | 19,855 | 2,883 | 22,739 | 19,136 |
| `m4a-22-batch16-f` | F | 305,798.7 | 0.0 | 193 | 197 | 105 | 6,898 | 19,505 | 13,956 | 33,462 | 27,876 |
| `m4a-23-batch16-g` | G | 258,595.2 | 401.2 | 3,182 | 5,878 | 2,794 | 1,460 | 22,770 | 2,960 | 25,731 | 24,782 |
| `m4a-24-batch16-h` | H | 252,990.6 | 400.9 | 447 | 452 | 105 | 2,692 | 22,426 | 5,447 | 27,874 | 25,636 |

### Caveats

- Each arm has only a single `trace-cmd` run (`n = 1`), and `trace-cmd` runs are overhead-bearing diagnostics rather than unprofiled throughput baselines.
- In [`traces.csv`](traces.csv), `block_rq_issue` and `block_rq_complete` counts differ (`E`: `22,739` vs `19,136`; `F`: `33,462` vs `27,876`; `G`: `25,731` vs `24,782`; `H`: `27,874` vs `25,636`), reflecting capture-window boundaries, request coalescing/splitting, or incomplete event pairing; trace counts should be interpreted as directional evidence rather than a complete accounting of all physical device flushes.

## Provenance

- Local archive: `bench-results/rfc038-m4a-gcp-20261214/rfc038-m4a-results.tar.gz` (git-ignored)
- Archive SHA-256: `2d8ad09b77c9785f540ec48db8327f9834cf56da73f1c19dbc91e126d7758e59` (`sha256sum -c` verified `OK`; `24/24` `returncode == 0`, `4/4` `report_returncode == 0`)
- Data files in this directory:
  - [`runs.csv`](runs.csv) — all 24 runs (`20` `m4a_efgh` + `4` `kernel_diag`)
  - [`comparisons.csv`](comparisons.csv) — paired per-rep medians, `[min, max]` spreads, and win counts
  - [`traces.csv`](traces.csv) — `trace-cmd` kernel diagnostic summary for `m4a-21`..`m4a-24`
