# RFC 034 U4.1b Worker-Local Durability State A/B Benchmark (GCP `c4-standard-16-lssd`, 2026-12-06)

## Decision & U4.1b Acceptance Evaluation

- **Shared `DATA Apply` and `Ready Snapshot` coordinator lock contention is completely eliminated**:
  - Across all 6 workloads in `Worker-local Event 5 µs`, `data_apply_busy_count == 0`, `ready_snapshot_busy_count == 0`, and `pending_data_groups_max == 0`.
  - Mean `data_cqe_to_apply` dropped from `608.3 ns – 164.2 µs` (`Coord Event 5 µs`) down to `71.7 – 331.1 ns`, and `Retry Wait/Sync` dropped by `80–99%` (`Point w=16`: `13.68 -> 1.59 µs`, `Point w=32`: `34.72 -> 6.94 µs`, `Async C16`: `9.13 -> 0.59 µs`, `Batch16`: `31.20 -> 0.14 µs`, `Batch64`: `32.04 -> 2.81 µs`).
- **Throughput & CPU/put vs `Coord Event 5 µs`** (percentages are paired per-repetition median deltas; parenthetical values are 5-repetition absolute medians):
  - `Point w=32`: **+5.80%** paired median throughput (5/5 reps improved; 5-rep absolute medians `64,653.5` vs `61,136.7` puts/s), P99 **-4.89%**.
  - `Point w=16`: **+1.14%** paired median throughput (5/5 reps improved; 5-rep absolute medians `49,209.0` vs `48,298.9` puts/s); `Point w=1`: **+0.91%** (3/5 reps improved; 5-rep absolute medians `6,636.0` vs `6,587.9` puts/s, paired P99 **-2.77%**).
  - `Async C16`: **-0.27%** paired median throughput (2/5 reps improved; no consistent throughput gain despite 5-rep absolute medians `52,415.3` vs `52,067.1` puts/s), paired P99 **-1.80%**.
  - CPU/put improves across all 6 workloads (**-1.26% to -4.64%** paired vs `Coord Event 5 µs`, and **-0.76% to -10.57%** paired vs `Segment`).
- **Batch16/64 RFC 034 Acceptance Evaluation (Not Yet Passed)**:
  - RFC 034 requires `Batch16` and `Batch64` throughput drop `<= 3%` against **both** `Coord Event 5 µs` and `Segment`:
    - `Batch16 vs Coord Event 5 µs`: **+1.22%** throughput (**PASS**), **-3.79%** CPU/put (**PASS**).
    - `Batch16 vs Segment`: **-4.71%** throughput (**FAIL**, exceeds `<= 3%` drop limit), **-3.52%** CPU/put (**PASS**).
    - `Batch64 vs Coord Event 5 µs`: **-0.26%** throughput (**PASS**), **-1.46%** CPU/put (**PASS**).
    - `Batch64 vs Segment`: **+0.17%** throughput (**PASS**), **-0.76%** CPU/put (**PASS**).
  - U4.1b is directionally validated (worker-local architecture retained; lower CPU/put across all 6 workloads), while full RFC 034 performance acceptance is not yet met.
- **Remaining Gaps & Next Steps (U4.2 + U4.4)**:
  - `Worker-local Event 5 µs` still trails `Segment` by **-8.53%** on `Point w=1`, **-9.39%** on `Point w=16`, **-3.79%** on `Point w=32`, and **-8.14%** on `Async C16`.
  - For `Point w=16/32` and `Async C16`, contention is now concentrated in `frontier_prepare_busy_count` (`1,409` on `Point w=16`, `3,315` on `Point w=32`, `574` on `Async C16`), which is targeted by **U4.2** (minimizing the `AllocatorState` critical section in `try_reserve_frontier_with_validated_prefix()`).
  - For `Point w=1`, `data_apply_busy_count == 0`, `ready_snapshot_busy_count == 0`, `frontier_prepare_busy_count == 0`, and `coalesce_wait == 0` across all 5 repetitions, yet `Point w=1` still trails `Segment` by **-8.53%**. Further Coordinator lock reduction (U4.2) is not expected to close this gap; independent **U4.4** diagnosis (`io_uring` `fsync` vs synchronous `fdatasync`, worker event-loop scheduling, and wakeup overhead) is needed alongside U4.2.
  - Keep `worker_durability_state_mode=worker_local` behind `feature = "bench"` until full acceptance passes.

## Method & Provenance

- **Host & Storage**: Single GCP `c4-standard-16-lssd` VM (`us-central1-a`, 16 vCPUs, two 375 GiB NVMe Local SSDs in RAID0 `/dev/md127`, `ext4`).
- **Source & Binary**:
  - `main` commit: `096e50c71d464b49769b2d69ca213878b794a765`
  - `write-perf` SHA-256: `b5fe95c2b08dd6231ba8ad0c014a29de28fbe3ea7b3dc8b055857f3add6f03b9`
- **Observed I/O Metadata** (`wal_io_stable: true`, identical start/end across all 90 runs):
  - `data`: `o_direct = true`, `device = 2431`
  - `frontier`: `o_direct = true`, `device = 2431`
  - `sync`: `o_direct = false`, `device = 2431`
  - `coalesce_ready_target = 8`
  - `worker_coalesce_mode = "dynamic"` across all arms
  - `worker_durability_state_mode` verified per arm (`coordinator` for `Segment` and `Coord Event 5 µs`, `worker_local` for `Worker-local Event 5 µs`)
- **Experimental Design**:
  - 3 arms × 6 workloads (`Point w=1`, `Point w=16`, `Point w=32`, `Async C16` with `tokio_threads=2`, `Batch16 w=16`, `Batch64 w=16`; `num=100,000`, `latency_sample_every=10` for point/async) × 5 counterbalanced repetitions = **90 runs**.
  - Both `Unified` arms ran with `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1` and `TOYKV_BENCH_V8_WORKER_COORDINATOR_RETRY_MODE=event_driven` (`5 µs`); `Segment` ran with `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1` (`worker_durability_enabled = false`, `dedicated_durability_driver_enabled = true`).
- **Verification & Archive Retention**:
  - **Local archive retention & checksum**: The transferred raw benchmark bundle (`results.tar.gz`, 3,869,052 bytes) and checksum metadata (`bundle-metadata.json`, `artifact-collection.json`) are retained locally (untracked, outside git per repository policy) at `bench-results/gcp-wal-20261206T172620Z/collection-attempt-01/` with verified SHA-256 `f1a801f46b5ac92aed58c755b29511055d60061e691610f104147945b41053d7`. All 90 runs' paired summary metrics and per-workload contention maxima are reproduced in full in this report for repository-side audit.
  - **Suite & run-level verification** (`verify_v8_u4_1b_results_directory`: `verified: true`, `planned: 90`, `observed: 90`, `errors: []`):
    - `benchmark-plan.json`: validated against `v8-u4-1b-worker-local-ab` (`runs: 90`, `repetitions: 5`, `writers: [1, 16, 32]`, `tokio_threads: 2`, 3 arms × 6 workloads).
    - `summary.json`: `complete: true`, `runs_planned: 90`, `runs_started: 90`, `runs_completed: 90`.
    - `remote-exit.json`: `failed: false`, `runs_started: 90`, `runs_attempted: 90`.
    - **Per-run files**: All 90 planned run directories (`r{1..5}-w{1,16,32}-{point,async_point_c16,batch16,batch64}-{u4_1b_segment_dyn,u4_1b_coord_event_5us,u4_1b_worker_local_event_5us}`) contain a successful `result.json` (`ops: 100000`, `wal_io_stable: true`, verified `worker_durability_state_mode`, retry, and critical-path config) and matching `run-metadata.json` (`exit_code: 0`).
  - **Cloud teardown**: The benchmark VM, temporary SSH firewall rule, and temporary isolated Terraform VPC/subnet were destroyed and verified absent after local verification passed.

## 5-Repetition Absolute Medians (90 Runs)

| Workload | Arm | Throughput (puts/s) | CPU (µs/put) | P50 (ms) | P99 (ms) | Syncs | Puts/Sync | Avg Sync Int (µs) | Retry Wait/Sync (µs) | `ppoll` avg / p50 / p95 (µs) | `fsync` start->cqe (µs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| `Point w=1` | `Segment` | 7,182.3 | 77.00 | 0.132 | 0.465 | 100,000 | 1.00 | 139.2 | — | — | — |
| `Point w=1` | `Coord Event 5 µs` | 6,587.9 | 73.50 | 0.145 | 0.473 | 100,000 | 1.00 | 151.8 | 0.02 | `32.3 / 32.8 / 41.0` | 31.7 |
| `Point w=1` | `Worker-local Event 5 µs` | 6,636.0 | 72.57 | 0.144 | 0.466 | 100,000 | 1.00 | 150.7 | 0.00 | `32.0 / 32.8 / 41.0` | 31.3 |
| `Point w=16` | `Segment` | 54,875.4 | 54.82 | 0.252 | 0.791 | 11,757 | 8.51 | 154.6 | — | — | — |
| `Point w=16` | `Coord Event 5 µs` | 48,298.9 | 50.32 | 0.280 | 0.889 | 12,067 | 8.29 | 171.1 | 13.68 | `15.6 / 8.2 / 41.0` | 39.5 |
| `Point w=16` | `Worker-local Event 5 µs` | 49,209.0 | 48.67 | 0.273 | 0.908 | 12,074 | 8.28 | 168.2 | 1.59 | `18.0 / 10.2 / 49.2` | 40.3 |
| `Point w=32` | `Segment` | 66,905.6 | 73.33 | 0.426 | 1.184 | 8,711 | 11.48 | 170.6 | — | — | — |
| `Point w=32` | `Coord Event 5 µs` | 61,136.7 | 69.08 | 0.465 | 1.237 | 7,618 | 13.13 | 215.0 | 34.72 | `13.4 / 7.2 / 41.0` | 40.4 |
| `Point w=32` | `Worker-local Event 5 µs` | 64,653.5 | 65.75 | 0.432 | 1.188 | 7,898 | 12.66 | 194.9 | 6.94 | `15.4 / 8.2 / 49.2` | 39.0 |
| `Async C16` | `Segment` | 57,025.8 | 53.55 | 0.244 | 0.773 | 11,996 | 8.34 | 146.2 | — | — | — |
| `Async C16` | `Coord Event 5 µs` | 52,067.1 | 50.92 | 0.263 | 0.813 | 12,506 | 8.00 | 153.2 | 9.13 | `16.1 / 8.2 / 49.2` | 41.4 |
| `Async C16` | `Worker-local Event 5 µs` | 52,415.3 | 49.20 | 0.261 | 0.798 | 12,444 | 8.04 | 153.3 | 0.59 | `17.8 / 10.2 / 49.2` | 42.6 |
| `Batch16 w=16` | `Segment` | 414,767.2 | 7.66 | — | — | 551 | 181.49 | 437.6 | — | — | — |
| `Batch16 w=16` | `Coord Event 5 µs` | 384,803.3 | 7.75 | — | — | 409 | 244.50 | 638.0 | 31.20 | `32.5 / 32.8 / 131.1` | 131.0 |
| `Batch16 w=16` | `Worker-local Event 5 µs` | 393,189.7 | 7.42 | — | — | 413 | 242.13 | 619.2 | 0.14 | `37.9 / 41.0 / 131.1` | 130.3 |
| `Batch64 w=16` | `Segment` | 627,649.2 | 4.69 | — | — | 196 | 510.20 | 812.9 | — | — | — |
| `Batch64 w=16` | `Coord Event 5 µs` | 630,602.8 | 4.61 | — | — | 190 | 526.32 | 827.7 | 32.04 | `78.9 / 41.0 / 393.2` | 242.2 |
| `Batch64 w=16` | `Worker-local Event 5 µs` | 628,773.7 | 4.62 | — | — | 193 | 518.13 | 816.9 | 2.81 | `86.4 / 49.2 / 393.2` | 238.9 |

## Paired Per-Repetition Median Deltas

| Workload | Arm | Throughput vs `Segment` | CPU/put vs `Segment` | P99 vs `Segment` | Throughput vs `Coord Event 5 µs` | CPU/put vs `Coord Event 5 µs` | P99 vs `Coord Event 5 µs` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `Point w=1` | `Coord Event 5 µs` | -8.27% | -4.01% | +4.37% | — | — | — |
| `Point w=1` | `Worker-local Event 5 µs` | -8.53% | -5.50% | -3.84% | +0.91% | -1.26% | -2.77% |
| `Point w=16` | `Coord Event 5 µs` | -11.04% | -8.04% | +12.18% | — | — | — |
| `Point w=16` | `Worker-local Event 5 µs` | -9.39% | -10.57% | +11.77% | +1.14% | -2.75% | +1.21% |
| `Point w=32` | `Coord Event 5 µs` | -8.65% | -5.77% | +5.94% | — | — | — |
| `Point w=32` | `Worker-local Event 5 µs` | -3.79% | -10.26% | -1.02% | +5.80% | -4.64% | -4.89% |
| `Async C16` | `Coord Event 5 µs` | -8.11% | -4.82% | +7.21% | — | — | — |
| `Async C16` | `Worker-local Event 5 µs` | -8.14% | -8.14% | +5.11% | -0.27% | -3.33% | -1.80% |
| `Batch16 w=16` | `Coord Event 5 µs` | -7.69% | +1.28% | — | — | — | — |
| `Batch16 w=16` | `Worker-local Event 5 µs` | -4.71% | -3.52% | — | +1.22% | -3.79% | — |
| `Batch64 w=16` | `Coord Event 5 µs` | +0.20% | -1.32% | — | — | — | — |
| `Batch64 w=16` | `Worker-local Event 5 µs` | +0.17% | -0.76% | — | -0.26% | -1.46% | — |

## Coordinator Retry & Critical-Path Breakdown (5-Rep Medians, Unified Arms)

Note: `data_cqe_to_apply` timing boundaries differ slightly between `Coord` and `Worker-local` modes, so the raw ratio should not be treated as a strict apples-to-apples speedup.

| Workload / Arm | Retry Episodes | Busy (`data`/`ready`/`prep`) | `pending_data_groups_max` | `data_cqe_to_apply` avg / p99 (ns) | `retry_deadline_hit_count` | `ppoll_retry_timeout_count` | Coalesce Wait/Sync (µs) |
| --- | ---: | --- | ---: | --- | ---: | ---: | ---: |
| `Point w=1 Coord Event 5 µs` | 401 | `0 / 401 / 0` | 1 | `608.3 / 1791` | 6 | 0 | 0.0 |
| `Point w=1 Worker-local Event 5 µs` | 0 | `0 / 0 / 0` | 0 | `71.7 / 255` | 0 | 0 | 0.0 |
| `Point w=16 Coord Event 5 µs` | 9,313 | `4924 / 9385 / 1488` | 16 | `38735.1 / 229375` | 600 | 13 | 30.5 |
| `Point w=16 Worker-local Event 5 µs` | 1,158 | `0 / 0 / 1409` | 0 | `143.2 / 767` | 27 | 1 | 31.8 |
| `Point w=32 Coord Event 5 µs` | 7,502 | `7311 / 8447 / 2293` | 27 | `59063.6 / 262143` | 1,114 | 17 | 24.6 |
| `Point w=32 Worker-local Event 5 µs` | 2,198 | `0 / 0 / 3315` | 0 | `154.7 / 767` | 95 | 3 | 27.0 |
| `Async C16 Coord Event 5 µs` | 6,223 | `2424 / 6731 / 627` | 16 | `29762.8 / 196607` | 429 | 7 | 28.6 |
| `Async C16 Worker-local Event 5 µs` | 494 | `0 / 0 / 574` | 0 | `132.8 / 639` | 10 | 0 | 27.9 |
| `Batch16 w=16 Coord Event 5 µs` | 607 | `281 / 612 / 3` | 6 | `7422.8 / 114687` | 42 | 6 | 247.9 |
| `Batch16 w=16 Worker-local Event 5 µs` | 2 | `0 / 0 / 2` | 0 | `234.5 / 1023` | 0 | 0 | 239.8 |
| `Batch64 w=16 Coord Event 5 µs` | 128 | `142 / 121 / 8` | 6 | `164168.4 / 1286335` | 14 | 16 | 210.3 |
| `Batch64 w=16 Worker-local Event 5 µs` | 13 | `0 / 0 / 18` | 0 | `331.1 / 6143` | 5 | 3 | 206.4 |

## Per-Workload Contention Maxima (All 5 Repetitions)

| Workload | Arm | Max `data_apply_busy` | Max `ready_snapshot_busy` | Max `frontier_prepare_busy` | Max `pending_data_groups_max` | Max `retry_episode_count` |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `Point w=1` | `Coord` | 0 | 600 | 0 | 1 | 599 |
| `Point w=1` | `Worker-local` | 0 | 0 | 0 | 0 | 0 |
| `Point w=16` | `Coord` | 5,116 | 9,537 | 1,512 | 16 | 9,510 |
| `Point w=16` | `Worker-local` | 0 | 0 | 1,520 | 0 | 1,227 |
| `Point w=32` | `Coord` | 7,534 | 8,797 | 2,378 | 30 | 7,527 |
| `Point w=32` | `Worker-local` | 0 | 0 | 3,407 | 0 | 2,223 |
| `Async C16` | `Coord` | 2,581 | 6,945 | 691 | 16 | 6,355 |
| `Async C16` | `Worker-local` | 0 | 0 | 651 | 0 | 549 |
| `Batch16 w=16` | `Coord` | 313 | 645 | 5 | 7 | 651 |
| `Batch16 w=16` | `Worker-local` | 0 | 0 | 5 | 0 | 4 |
| `Batch64 w=16` | `Coord` | 148 | 141 | 9 | 7 | 137 |
| `Batch64 w=16` | `Worker-local` | 0 | 0 | 42 | 0 | 20 |

## Per-Repetition Paired Summary (All 90 Runs)

| Workload | Rep | `Segment` (puts/s) | `Coord` (puts/s) | `Worker-local` (puts/s) | `Worker-local` vs `Coord` | `Worker-local` vs `Segment` | CPU/put `Seg / Coord / WL` (µs) | `WL` `da/rs/fp/pdg_max` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| `Point w=1` | 1 | 7,182.3 | 6,568.4 | 6,557.6 | -0.16% | -8.70% | `76.35 / 74.22 / 72.15` | `0/0/0/0` |
| `Point w=1` | 2 | 6,977.1 | 6,593.1 | 6,653.1 | +0.91% | -4.64% | `77.22 / 73.50 / 72.57` | `0/0/0/0` |
| `Point w=1` | 3 | 7,125.9 | 6,587.9 | 6,505.8 | -1.25% | -8.70% | `78.20 / 72.94 / 74.45` | `0/0/0/0` |
| `Point w=1` | 4 | 7,206.6 | 6,610.7 | 6,739.8 | +1.95% | -6.48% | `76.21 / 73.16 / 72.00` | `0/0/0/0` |
| `Point w=1` | 5 | 7,255.0 | 6,572.2 | 6,636.0 | +0.97% | -8.53% | `77.00 / 74.22 / 73.44` | `0/0/0/0` |
| `Point w=16` | 1 | 52,678.2 | 47,193.1 | 47,732.6 | +1.14% | -9.39% | `54.82 / 50.90 / 48.22` | `0/0/1351/0` |
| `Point w=16` | 2 | 51,912.4 | 46,923.8 | 48,049.4 | +2.40% | -7.44% | `54.08 / 49.76 / 48.67` | `0/0/1464/0` |
| `Point w=16` | 3 | 55,338.3 | 49,115.2 | 49,209.0 | +0.19% | -11.08% | `54.67 / 50.27 / 48.89` | `0/0/1337/0` |
| `Point w=16` | 4 | 55,118.1 | 49,034.5 | 49,549.7 | +1.05% | -10.10% | `54.90 / 50.32 / 49.12` | `0/0/1520/0` |
| `Point w=16` | 5 | 54,875.4 | 48,298.9 | 49,755.7 | +3.02% | -9.33% | `55.47 / 50.86 / 48.42` | `0/0/1409/0` |
| `Point w=32` | 1 | 65,617.5 | 60,223.7 | 63,717.1 | +5.80% | -2.90% | `73.58 / 68.29 / 65.43` | `0/0/3407/0` |
| `Point w=32` | 2 | 66,060.7 | 61,136.7 | 62,992.9 | +3.04% | -4.64% | `73.58 / 69.08 / 66.02` | `0/0/3315/0` |
| `Point w=32` | 3 | 66,905.6 | 61,046.6 | 64,986.3 | +6.45% | -2.87% | `73.33 / 69.10 / 65.89` | `0/0/3377/0` |
| `Point w=32` | 4 | 67,671.3 | 61,379.8 | 65,107.0 | +6.07% | -3.79% | `73.09 / 69.03 / 65.60` | `0/0/3231/0` |
| `Point w=32` | 5 | 67,234.5 | 61,421.4 | 64,653.5 | +5.26% | -3.84% | `73.32 / 69.16 / 65.75` | `0/0/3313/0` |
| `Async C16` | 1 | 55,151.9 | 50,879.9 | 50,663.1 | -0.43% | -8.14% | `53.50 / 50.92 / 49.04` | `0/0/472/0` |
| `Async C16` | 2 | 55,363.2 | 50,892.8 | 52,431.7 | +3.02% | -5.30% | `53.55 / 50.42 / 49.19` | `0/0/550/0` |
| `Async C16` | 3 | 57,025.8 | 52,067.1 | 52,415.3 | +0.67% | -8.09% | `53.33 / 51.21 / 49.50` | `0/0/651/0` |
| `Async C16` | 4 | 57,108.9 | 52,474.8 | 52,332.7 | -0.27% | -8.36% | `53.79 / 50.91 / 49.47` | `0/0/622/0` |
| `Async C16` | 5 | 57,503.2 | 52,719.3 | 52,552.2 | -0.32% | -8.61% | `53.80 / 51.61 / 49.20` | `0/0/574/0` |
| `Batch16 w=16` | 1 | 413,144.5 | 381,372.1 | 386,027.1 | +1.22% | -6.56% | `7.66 / 7.75 / 7.39` | `0/0/2/0` |
| `Batch16 w=16` | 2 | 422,011.8 | 388,980.7 | 393,189.7 | +1.08% | -6.83% | `7.61 / 7.71 / 7.46` | `0/0/1/0` |
| `Batch16 w=16` | 3 | 415,873.1 | 371,033.2 | 396,291.9 | +6.81% | -4.71% | `7.88 / 7.80 / 7.42` | `0/0/5/0` |
| `Batch16 w=16` | 4 | 378,354.4 | 392,546.4 | 392,766.8 | +0.06% | +3.81% | `8.09 / 7.51 / 7.37` | `0/0/2/0` |
| `Batch16 w=16` | 5 | 414,767.2 | 384,803.3 | 395,836.7 | +2.87% | -4.56% | `7.62 / 7.79 / 7.49` | `0/0/0/0` |
| `Batch64 w=16` | 1 | 632,062.6 | 633,343.9 | 628,773.7 | -0.72% | -0.52% | `4.64 / 4.61 / 4.47` | `0/0/18/0` |
| `Batch64 w=16` | 2 | 633,026.9 | 635,915.8 | 634,253.7 | -0.26% | +0.19% | `4.69 / 4.78 / 4.67` | `0/0/25/0` |
| `Batch64 w=16` | 3 | 627,638.8 | 630,602.8 | 626,410.5 | -0.66% | -0.20% | `4.72 / 4.64 / 4.73` | `0/0/15/0` |
| `Batch64 w=16` | 4 | 627,649.2 | 627,664.9 | 628,729.6 | +0.17% | +0.17% | `4.66 / 4.59 / 4.62` | `0/0/42/0` |
| `Batch64 w=16` | 5 | 625,757.6 | 623,893.8 | 630,846.4 | +1.11% | +0.81% | `4.72 / 4.59 / 4.52` | `0/0/14/0` |
