# RFC 038 M1 — Native Async `RWF_DSYNC` WAL 78-Run A/B/C Study on GCP (2026-12-14)

This report records the 78-run GCP evaluation of the [RFC 038](../../../rfcs/038-native-async-dsync-wal.md) M1 Native Async `RWF_DSYNC` WAL durability protocol (merged opt-in in PR #703 at commit `3cb45bbd57f355d08dd59d4e4c26d1098e379a4a`).

## Executive Summary

- **Low-concurrency point writes gain substantially from `RWF_DSYNC` (`C` vs `B`)**:
  - `point1` (`writers=1`): **+23.90%** median throughput (`[+20.57%, +29.45%]`, 5/5 wins), **-26.67%** process CPU/op (`[-31.46%, -22.30%]`, 5/5 wins), though tail latency regresses (`P99 +29.73%`, `P99.9 +71.67%`).
  - `point8` (`writers=8`): **+8.71%** median throughput (`[+4.17%, +9.95%]`, 5/5 wins), **-5.18%** process CPU/op (`[-7.49%, -4.53%]`, 5/5 wins), and lower `P99.9` (`-13.77%`).
- **High-concurrency point writes converge at device/filesystem saturation**:
  - `point16` (`writers=16`): `C` vs `B` is **+2.05%** throughput (`[+0.59%, +11.01%]`, 5/5 wins) with **+3.57%** CPU/op.
  - `point32` (`writers=32`): `C` vs `B` is flat (**+0.18%** throughput, **+0.05%** CPU/op), while `any_ready_ticket` (`B`) trails `ticket_prefix` (`A`) by **-3.89%** throughput (`[-5.06%, -3.08%]`, 0/5 wins).
- **Batched writes (`batch16`, `writers=16`, `wal_batch_size=16`) regress under `RWF_DSYNC`**:
  - `C` vs `B`: **-17.77%** median throughput (`[-19.50%, -16.78%]`, 0/5 wins) and **+70.11%** `P99` (`0/5` wins).
  - `C` vs `A`: **-15.54%** median throughput (`[-18.02%, -14.20%]`, 0/5 wins) and **+53.50%** `P99` (`0/5` wins).
- **Kernel diagnostics (`trace-cmd` on `point16`) explain the trade-off**:
  - `RWF_DSYNC` eliminates **98.4%** of `io_uring_queue_async_work` (`10,429 -> 164`) and **99.2%** of `io-wq` worker events (`20,770 -> 166`) compared to `B`, and cuts `ext4_sync_file_enter` by **99.0%** (`10,416 -> 104`).
  - However, `RWF_DSYNC` increases `jbd2_start_commit` by **+62.1%** (`1,624 -> 2,632`) and metadata-sync block writes (`rwbs=WSM`) by **+61.9%** (`3,286 -> 5,321`). In `batch16`, where `io_uring` `fsync` already amortizes durability across ~241 writes per frontier (`2,653` frontiers for `640,000` ops), per-DATA `RWF_DSYNC` + `frontier_write` overhead (`382.9 ms` vs `110.4 ms` in `B`) outweighs eliminating `fdatasync`.

## Environment & Methodology

- **Host**: GCP `c4-standard-16-lssd` (`us-central1-a`), 16 vCPUs (`Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`, 8 cores × 2 threads), Linux `7.0.0-1021-gcp #23~24.04.1-Ubuntu SMP PREEMPT Wed Dec 2 17:45:10 UTC 2026 x86_64`.
- **Storage**: `/dev/md127` mounted at `/mnt/test-ssd` (`ext4 rw,noatime,stripe=256`).
- **Source & Binary**:
  - `main` commit: `3cb45bbd57f355d08dd59d4e4c26d1098e379a4a`
  - `write-perf` SHA-256: `0fc393a777b6412aa939047a758a2a5e378d3975cf453924776a0827a114a42a`
- **Common `write-perf` flags**:
  `--compaction none --wal --pitr --pitr-format v8 --expected-v8-data-backend worker --wal-io-mode parallel --latency-sample-every 10 --value-size 1024`
- **Common V8 Worker Settings**:
  - `worker_durability_enabled = true`
  - `worker_durability_state_mode = "worker_local"`
  - `worker_coordinator_retry_mode = "event_driven"`
  - `worker_coalesce_mode = "dynamic"` (env `short` mapped to `dynamic`)
  - `O_DIRECT` enabled for both `data` and `frontier` writes; sliding extent preparation (`sliding-point-lookahead`, `1 MiB` window, `128 KiB` initialization chunk) active.
- **Arms**:
  - **Arm A (`ticket_prefix` + `io_uring`)**: `KV_ENGINE_WAL_V8_DATA_SUBMIT_ORDER=ticket_prefix`, `KV_ENGINE_WAL_V8_DURABILITY_MODE=io_uring`
  - **Arm B (`any_ready_ticket` + `io_uring`)**: `KV_ENGINE_WAL_V8_DATA_SUBMIT_ORDER=any_ready_ticket`, `KV_ENGINE_WAL_V8_DURABILITY_MODE=io_uring`
  - **Arm C (`any_ready_ticket` + `rwf_dsync`)**: `KV_ENGINE_WAL_V8_DATA_SUBMIT_ORDER=any_ready_ticket`, `KV_ENGINE_WAL_V8_DURABILITY_MODE=rwf_dsync`
- **Matrix (78 runs total, 78/78 `returncode=0`)**:
  - `m1_abc`: 5 workloads (`point1` `40k` ops, `point8` `80k` ops, `point16` `100k` ops, `point32` `100k` ops, `batch16` `640k` ops at `wal_batch_size=16`) × 3 arms × 5 reps = 75 runs.
  - `kernel_diag`: `point16` (`80k` ops) × 3 arms × 1 rep under `trace-cmd` = 3 runs (`kdiag-76`..`kdiag-78`).

## Per-Arm Medians (75 `m1_abc` Runs)

| Workload | Arm | Throughput (ops/s) | CPU/op (µs) | P50 (ms) | P99 (ms) | P99.9 (ms) | Frontiers | `fdatasync` (ms) | `frontier_write` (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point1` | A | 6,530.9 | 72.87 | 0.145 | 0.479 | 1.014 | 40,000 | 1,321.7 | 1,443.4 |
| `point1` | B | 6,577.9 | 71.73 | 0.144 | 0.526 | 0.857 | 40,000 | 1,336.9 | 1,418.0 |
| `point1` | C | 8,289.0 | 52.88 | 0.111 | 0.714 | 1.436 | 40,000 | 0.0 | 1,544.5 |
| `point8` | A | 32,891.9 | 39.04 | 0.213 | 0.669 | 0.924 | 11,382 | 571.2 | 429.2 |
| `point8` | B | 33,338.4 | 39.80 | 0.212 | 0.662 | 1.087 | 11,365 | 552.4 | 432.6 |
| `point8` | C | 35,454.4 | 37.71 | 0.182 | 0.662 | 0.868 | 10,669 | 0.0 | 617.1 |
| `point16` | A | 54,660.0 | 45.25 | 0.250 | 0.840 | 1.307 | 12,899 | 531.7 | 536.6 |
| `point16` | B | 54,334.6 | 45.54 | 0.254 | 0.844 | 1.038 | 12,945 | 541.5 | 541.4 |
| `point16` | C | 55,447.9 | 47.17 | 0.234 | 0.830 | 1.246 | 12,942 | 0.0 | 757.1 |
| `point32` | A | 72,625.0 | 60.84 | 0.377 | 1.131 | 1.378 | 9,135 | 391.5 | 411.2 |
| `point32` | B | 69,801.2 | 62.23 | 0.396 | 1.118 | 1.399 | 8,977 | 394.2 | 429.2 |
| `point32` | C | 70,159.3 | 62.22 | 0.391 | 1.172 | 1.471 | 9,446 | 0.0 | 620.1 |
| `batch16` | A | 401,722.5 | 7.16 | 0.621 | 0.966 | 1.908 | 2,639 | 346.1 | 117.0 |
| `batch16` | B | 412,582.9 | 7.07 | 0.607 | 0.967 | 1.910 | 2,653 | 345.5 | 110.4 |
| `batch16` | C | 338,288.7 | 7.25 | 0.736 | 1.645 | 2.135 | 2,592 | 0.0 | 382.9 |

## Paired Comparisons (5 Reps Each)

Values are paired per-rep percentage deltas: `median [min, max] (wins/5)`. Higher is better for throughput; lower is better for CPU/op, `P99`, and `P99.9`.

| Workload | Pair | Throughput | CPU/op | P99 | P99.9 |
| --- | --- | --- | --- | --- | --- |
| `point1` | `B vs A` | +1.45% [-0.01%, +3.87%] (4/5) | -1.33% [-4.71%, -0.76%] (5/5) | +5.13% [-0.88%, +12.33%] (1/5) | -8.82% [-20.07%, +3.24%] (4/5) |
| `point1` | `C vs B` | +23.90% [+20.57%, +29.45%] (5/5) | -26.67% [-31.46%, -22.30%] (5/5) | +29.73% [+20.47%, +56.06%] (0/5) | +71.67% [+39.50%, +107.73%] (0/5) |
| `point1` | `C vs A` | +25.23% [+23.99%, +29.44%] (5/5) | -27.54% [-34.69%, -25.49%] (5/5) | +23.66% [+18.30%, +67.20%] (0/5) | +61.97% [+25.55%, +66.11%] (0/5) |
| `point8` | `B vs A` | +0.26% [-0.06%, +2.15%] (4/5) | +2.47% [+1.95%, +3.01%] (0/5) | -1.43% [-4.74%, +0.26%] (4/5) | -0.06% [-3.65%, +23.86%] (3/5) |
| `point8` | `C vs B` | +8.71% [+4.17%, +9.95%] (5/5) | -5.18% [-7.49%, -4.53%] (5/5) | -0.08% [-5.89%, +5.79%] (3/5) | -13.77% [-25.00%, +2.13%] (3/5) |
| `point8` | `C vs A` | +9.37% [+4.46%, +11.04%] (5/5) | -3.25% [-5.17%, -2.18%] (5/5) | -1.26% [-7.95%, +2.53%] (4/5) | -5.89% [-17.50%, +21.74%] (4/5) |
| `point16` | `B vs A` | -2.04% [-6.52%, +0.28%] (2/5) | +0.67% [-0.76%, +2.49%] (2/5) | +1.23% [-5.09%, +9.17%] (2/5) | -0.24% [-30.08%, +15.80%] (3/5) |
| `point16` | `C vs B` | +2.05% [+0.59%, +11.01%] (5/5) | +3.57% [+2.73%, +5.40%] (0/5) | -0.29% [-7.76%, +2.64%] (3/5) | +20.11% [-9.91%, +43.82%] (1/5) |
| `point16` | `C vs A` | +1.95% [-0.54%, +3.77%] (4/5) | +5.00% [+3.32%, +6.15%] (0/5) | -1.53% [-5.56%, +6.17%] (3/5) | -17.80% [-26.15%, +37.16%] (3/5) |
| `point32` | `B vs A` | -3.89% [-5.06%, -3.08%] (0/5) | +2.44% [+1.45%, +3.21%] (0/5) | -0.73% [-3.83%, +2.38%] (3/5) | +0.37% [-17.61%, +25.49%] (2/5) |
| `point32` | `C vs B` | +0.18% [-0.81%, +1.55%] (3/5) | +0.05% [-0.81%, +0.41%] (2/5) | +6.01% [+3.61%, +10.22%] (0/5) | +7.59% [+2.01%, +36.44%] (0/5) |
| `point32` | `C vs A` | -3.59% [-5.06%, -2.90%] (0/5) | +2.33% [+1.78%, +2.95%] (0/5) | +6.45% [+1.15%, +7.90%] (0/5) | +7.25% [-15.96%, +19.50%] (1/5) |
| `batch16` | `B vs A` | +2.30% [+1.30%, +4.28%] (5/5) | -1.20% [-1.82%, +1.39%] (4/5) | -3.63% [-5.39%, +2.40%] (3/5) | +7.79% [-7.95%, +23.47%] (2/5) |
| `batch16` | `C vs B` | -17.77% [-19.50%, -16.78%] (0/5) | +1.80% [+0.72%, +4.00%] (0/5) | +70.11% [+65.24%, +75.29%] (0/5) | +9.78% [-17.50%, +35.67%] (2/5) |
| `batch16` | `C vs A` | -15.54% [-18.02%, -14.20%] (0/5) | +0.91% [-0.49%, +3.22%] (1/5) | +53.50% [+46.60%, +72.09%] (0/5) | +21.45% [-3.54%, +44.57%] (2/5) |

## Kernel Diagnostics (`trace-cmd`, `point16`, 80,000 Ops)

| Run ID | Arm | Throughput (ops/s) | CPU/op (µs) | `io_uring_submit_req` | `io_uring_queue_async_work` | `io-wq` worker events | `ext4_sync_file_enter` | `jbd2_start_commit` | `rwbs=WS` | `rwbs=WSM` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `kdiag-76-point16-a` | A | 49,335.3 | 44.30 | 100,442 | 10,378 | 20,626 | 10,324 | 1,665 | 64,214 | 3,368 |
| `kdiag-77-point16-b` | B | 50,219.5 | 46.05 | 100,626 | 10,429 | 20,770 | 10,416 | 1,624 | 65,379 | 3,286 |
| `kdiag-78-point16-c` | C | 53,203.4 | 47.04 | 90,253 | 164 | 166 | 104 | 2,632 | 63,442 | 5,321 |

### Caveats & Root-Cause Attribution

- **Diagnostics are overhead-bearing**: `kdiag` runs execute under `trace-cmd` recording and are not unprofiled throughput baselines.
- **Why `RWF_DSYNC` helps at low QD (`point1`/`point8`)**: Eliminating `io_uring_queue_async_work` (-98.4%), `io-wq` worker hops (-99.2%), and `ext4_sync_file_enter` (-99.0%) removes per-frontier `fdatasync` scheduling overhead (`1,336.9 ms -> 0 ms` at `point1`, `552.4 ms -> 0 ms` at `point8`).
- **Why `RWF_DSYNC` loses on `batch16` and flattens at `point32`**:
  1. **JBD2 metadata sync amplification**: `jbd2_start_commit` rises **+62.1%** (`1,624 -> 2,632`) and `WSM` block writes rise **+61.9%** (`3,286 -> 5,321`) on `ext4` even with sliding lookahead initialization, because per-DATA `RWF_DSYNC` triggers more frequent journal/metadata syncs than coalesced `fdatasync`.
  2. **Group-commit amortization in `batch16`**: `A` and `B` amortize `fdatasync` across ~241 ops per frontier (`2,653` frontiers for `640,000` ops, `345.5 ms` total `fdatasync`), whereas `C` pays `RWF_DSYNC` on every DATA SQE plus `382.9 ms` on `frontier_write` (`3.47x` `B`'s `110.4 ms`), reducing `batch16` throughput by **-17.77%** and increasing `P99` by **+70.11%**.
  3. **In-flight group saturation**: At `point32` (`inflight_groups_max=32`) and `batch16` (`inflight_groups_max=16`), `A` achieves `inflight_groups_max=30` and `10` respectively, whereas `B` and `C` hit `32` and `16`. Under `point32` saturation, `any_ready_ticket` (`B`) loses **-3.89%** throughput vs `ticket_prefix` (`A`).

## Provenance

- Local archive: `bench-results/rfc038-m1-gcp-20261214/rfc038-m1-results.tar.gz` (git-ignored)
- Archive SHA-256: `b88d4fe024d53a41f2403f1e8205bebe4f6c64c756960d28eee2ee8e38098f79` (`sha256sum -c` verified `OK`; `78/78` `returncode == 0`, `3/3` `report_returncode == 0`)
- Data files in this directory:
  - [`runs.csv`](runs.csv) — all 78 runs (`75` `m1_abc` + `3` `kernel_diag`)
  - [`comparisons.csv`](comparisons.csv) — paired per-rep medians, `[min, max]` spreads, and win counts
  - [`traces.csv`](traces.csv) — `trace-cmd` kernel diagnostic summary for `kdiag-76`..`kdiag-78`
