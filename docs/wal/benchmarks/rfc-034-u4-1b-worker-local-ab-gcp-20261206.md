# RFC 034 U4.1b Worker-Local Durability State A/B Benchmark (GCP `c4-standard-16-lssd`, 2026-12-06)

## Decision & U4.1b Acceptance Evaluation

- **Shared `DATA Apply` and `Ready Snapshot` coordinator lock contention is completely eliminated**:
  - Across all 6 workloads in `Worker-local Event 5 µs`, `data_apply_busy_count == 0`, `ready_snapshot_busy_count == 0`, and `pending_data_groups_max == 0`.
  - Mean `data_cqe_to_apply` dropped from `608.3 ns – 164.2 µs` (`Coord Event 5 µs`) down to `71.7 – 331.1 ns`, and `Retry Wait/Sync` dropped by `80–99%` (`Point w=16`: `13.68 -> 1.59 µs`, `Point w=32`: `34.72 -> 6.94 µs`, `Async C16`: `9.13 -> 0.59 µs`, `Batch16`: `31.20 -> 0.14 µs`, `Batch64`: `32.04 -> 2.81 µs`).
- **Throughput & CPU/put vs `Coord Event 5 µs`**:
  - `Point w=32` improves **+5.80%** (`64,653.5` vs `61,136.7` puts/s, P99 **-4.89%**).
  - `Point w=16` improves **+1.14%** (`49,209.0` vs `48,298.9` puts/s), `Point w=1` improves **+0.91%** (`6,636.0` vs `6,587.9` puts/s, P99 **-2.77%**), and `Async C16` is **-0.27%** (`52,415.3` vs `52,067.1` puts/s, P99 **-1.80%**).
  - CPU/put improves across all 6 workloads (**-1.26% to -4.64%** vs `Coord Event 5 µs`, and **-0.76% to -10.57%** vs `Segment`).
- **Batch16/64 Non-Regression Criteria (Passed)**:
  - `Batch16 w=16`: **+1.22%** throughput, **-3.79%** CPU/put vs `Coord Event 5 µs` (criterion: throughput drop `<= 3%`, CPU/put increase `<= +3%`).
  - `Batch64 w=16`: **-0.26%** throughput, **-1.46%** CPU/put vs `Coord Event 5 µs` (criterion: throughput drop `<= 3%`, CPU/put increase `<= +3%`).
- **Remaining Gap vs `Segment` & Next Step (U4.2)**:
  - `Worker-local Event 5 µs` still trails `Segment` by **-8.53%** on `Point w=1`, **-9.39%** on `Point w=16`, **-3.79%** on `Point w=32`, and **-8.14%** on `Async C16`.
  - Three remaining bottlenecks explain the gap: `frontier_prepare_busy_count` (`1,409` on `Point w=16`, `3,315` on `Point w=32`, `574` on `Async C16` — targeted by **U4.2** non-blocking FRONTIER reservation/publication), `io_uring` `fsync` start-to-CQE latency (`39.0–42.6 µs`), and coalescing wait (`27.0–31.8 µs/sync`).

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
- **Verification**: All 90 planned runs completed (`summary.json` `complete: true`, `remote-exit.json` `failed: false`, `runs_started: 90`, `runs_completed: 90`, bundle SHA-256 `f1a801f46b5ac92aed58c755b29511055d60061e691610f104147945b41053d7` verified).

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
