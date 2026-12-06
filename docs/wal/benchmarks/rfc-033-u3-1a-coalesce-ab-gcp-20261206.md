# RFC 033 U3.1a Same-Host GCP Coalescing A/B — Unified Worker Coalescing Isolation (2026-12-06)

## Decision & Attribution Summary

This 80-run same-host A/B experiment evaluates **RFC 033 Stage U3.1a** (`TOYKV_BENCH_V8_WORKER_COALESCE` added in PR #638) on `main` (`71f8cf150be94c804822d4c5167d9949e31e78c0`) on `c4-standard-16-lssd`:

- **Active coalescing wait is ruled out as the primary bottleneck**:
  - Disabling active coalescing (`arm_c_unified_off`) improves throughput over `Unified Dynamic` (`arm_b_unified_dynamic`) by only **+3.00%** on `Point w=16` (**+4.58%** paired gap recovery vs `Segment Driver`), **+2.20%** on `Point w=32` (**+4.93%** gap recovery), and **+5.03%** on `Async C16` (**+7.52%** gap recovery).
  - Fixing the coalescing budget at `100us` (`arm_d_unified_100us`) is essentially flat vs `Unified Dynamic` (**-0.43%** on `Point w=16`, **+0.05%** on `Point w=32`, **+0.60%** on `Async C16`).
  - On `Point w=1` (no concurrent batching), all three Unified arms perform identically (~6,571–6,582 puts/s, **-8.24% to -8.29%** vs `Segment Driver`), confirming the ~13 µs single-put overhead (`140.8 → 153.5 µs/cycle`).
- **Cycle-time diagnostic**:
  - Turning coalescing `off` increases sync count (`7,510 → 9,264` on `Point w=16`; `7,542 → 9,589` on `Async C16`) and reduces average cycle interval (`duration_seconds / sync_count`) by **-20.98%** on `Point w=16` (`407.2 → 322.5 µs`) and **-25.81%** on `Async C16` (`404.3 → 301.4 µs`).
  - However, even with `off`, the average cycle interval remains **~1.9–2.6×** that of `Segment Driver` (`+98.19%` on `Point w=16`, `+163.41%` on `Point w=32`, `+88.31%` on `Async C16`).
- **Next Step**: Keep `worker_durability_enabled = false` by default and proceed to **U3.1b (Critical Path Diagnostics)** and **U3.1c (Fsync / DATA Pipeline A/B)** to attribute the remaining ~143–297 µs/cycle gap across `DATA CQE → Apply`, `FRONTIER Write`, `io_uring Fsync`, and `IoWorker` scheduling.

## Method & Provenance

- **Host & Storage**: Single GCP `c4-standard-16-lssd` VM (`us-central1-a`, 16 vCPUs, two 375 GiB NVMe Local SSDs in RAID0 `/dev/md127`, ext4).
- **Source & Binary**:
  - `main` commit: `71f8cf150be94c804822d4c5167d9949e31e78c0` (no source patch).
  - `write-perf` SHA-256: `14089d80b875a184040d042774cc884b9445adc2c025f676dd90455ddef741f6`.
- **Observed I/O & Effective Config Metadata** (`wal_io_stable: true`, identical start/end across all 80 runs):
  - `data`: `o_direct = true`, `frontier`: `o_direct = true`, `sync`: `o_direct = false` (shared device/inode).
  - `progress_ring_enabled = true`, `progress_cursor_enabled = true`, `cursor_direct_completion_enabled = true`, `coalesce_ready_target = 8`, `sliding_extent_preparation.mode = "sliding-point-lookahead"`.
  - Effective `dedicated_durability_driver_enabled`, `worker_durability_enabled`, and `worker_coalesce_mode` verified on both `wal_io_start` and `wal_io_end` for every run.
- **Matrix (80 runs = 4 workloads × 4 arms × 5 counterbalanced repetitions)**:
  - Fresh database per run, `NoCompaction`, 2 GiB `--target-sst-size`, V8 Parallel Worker, 1 KiB values, 100,000 operations/run, 1-in-10 latency sampling.
  - **Workloads**: `Point w=1`, `Point w=16`, `Point w=32` (`wal_concurrent`), and `Async C16` (`wal_async_point`, `--tokio-threads 4`, `TOYKV_BENCH_V8_NATIVE_PREP_PERMITS=4`).
  - **Arms**:
    - `arm_a_segment_dynamic`: `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`, `TOYKV_WAL_V8_WORKER_DURABILITY=0`, `TOYKV_BENCH_V8_WORKER_COALESCE=dynamic`
    - `arm_b_unified_dynamic`: `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=0`, `TOYKV_WAL_V8_WORKER_DURABILITY=1`, `TOYKV_BENCH_V8_WORKER_COALESCE=dynamic`
    - `arm_c_unified_off`: `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=0`, `TOYKV_WAL_V8_WORKER_DURABILITY=1`, `TOYKV_BENCH_V8_WORKER_COALESCE=off`
    - `arm_d_unified_100us`: `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=0`, `TOYKV_WAL_V8_WORKER_DURABILITY=1`, `TOYKV_BENCH_V8_WORKER_COALESCE=100us`
  - Note: An initial SSH session disconnected after 43/80 runs (`exit 255`); the complete 80-run suite was re-executed cleanly under `nohup` on the same retained VM and verified (`80/80` runs, archive SHA-256 verified) before teardown.
  - All paired deltas below are medians of the 5 per-repetition ratios.

## Absolute Medians (5-Rep Medians)

| Workload | Arm | Puts/s | CPU µs/put | P50 ms | P99 ms | Syncs | Puts/sync | Avg Cycle µs | Vol ctx |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Point w=1` | `arm_a_segment_dynamic` | **7,175.2** | 77.32 | **0.132** | **0.439** | 100,000 | 1.00 | **140.8** | — |
| `Point w=1` | `arm_b_unified_dynamic` | 6,575.8 | **71.10** | 0.143 | 0.464 | 100,000 | 1.00 | 153.5 | — |
| `Point w=1` | `arm_c_unified_off` | 6,571.3 | 71.19 | 0.143 | 0.474 | 100,000 | 1.00 | 153.6 | — |
| `Point w=1` | `arm_d_unified_100us` | 6,582.1 | 71.53 | 0.143 | 0.456 | 100,000 | 1.00 | 153.7 | — |
| `Point w=16` | `arm_a_segment_dynamic` | **55,474.0** | **53.90** | **0.248** | **0.782** | 11,790 | 8.48 | **162.2** | — |
| `Point w=16` | `arm_b_unified_dynamic` | 33,983.6 | 55.23 | 0.460 | 1.045 | 7,510 | 13.32 | 407.2 | — |
| `Point w=16` | `arm_c_unified_off` | 34,990.2 | 54.28 | 0.449 | 1.027 | 9,264 | 10.79 | 322.5 | — |
| `Point w=16` | `arm_d_unified_100us` | 33,869.6 | 54.64 | 0.460 | 1.018 | 7,464 | 13.40 | 411.1 | — |
| `Point w=32` | `arm_a_segment_dynamic` | **67,801.5** | 72.43 | **0.421** | **1.193** | 8,741 | 11.44 | **183.7** | — |
| `Point w=32` | `arm_b_unified_dynamic` | 46,722.4 | 69.22 | 0.666 | 1.384 | 4,120 | 24.27 | 558.2 | — |
| `Point w=32` | `arm_c_unified_off` | 47,840.8 | **68.50** | 0.650 | 1.369 | 4,681 | 21.36 | 480.3 | — |
| `Point w=32` | `arm_d_unified_100us` | 46,744.5 | 69.22 | 0.661 | 1.373 | 4,071 | 24.56 | 557.3 | — |
| `Async C16` | `arm_a_segment_dynamic` | **57,250.7** | 63.15 | **0.243** | **0.760** | 12,075 | 8.28 | **158.0** | 364,308 |
| `Async C16` | `arm_b_unified_dynamic` | 34,417.6 | **57.58** | 0.459 | 0.873 | 7,542 | 13.26 | 404.3 | **327,865** |
| `Async C16` | `arm_c_unified_off` | 36,228.4 | 58.43 | 0.448 | 0.859 | 9,589 | 10.43 | 301.4 | 336,941 |
| `Async C16` | `arm_d_unified_100us` | 34,527.5 | 57.66 | 0.459 | 0.869 | 7,623 | 13.12 | 396.9 | 329,766 |

## Paired Per-Repetition Median Deltas

| Workload | `Dynamic` vs `Segment` Tput | `Off` vs `Dynamic` Tput | `Off` vs `Segment` Tput | `100us` vs `Dynamic` Tput | `Off` Gap Recovery | `Off` vs `Dynamic` CPU/put | `Off` vs `Dynamic` P99 | `Off` vs `Dynamic` Cycle | `Off` vs `Segment` Cycle |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Point w=1` | -8.29% | -0.70% | -8.24% | +0.10% | -8.69% | +0.26% | +2.07% | +0.69% | +8.92% |
| `Point w=16` | -38.76% | +3.00% | -36.87% | -0.43% | +4.58% | -1.72% | -1.69% | -20.98% | +98.19% |
| `Point w=32` | -30.84% | +2.20% | -29.32% | +0.05% | +4.93% | -0.93% | -1.48% | -12.96% | +163.41% |
| `Async C16` | -40.06% | +5.03% | -36.72% | +0.60% | +7.52% | +1.35% | -2.41% | -25.81% | +88.31% |
