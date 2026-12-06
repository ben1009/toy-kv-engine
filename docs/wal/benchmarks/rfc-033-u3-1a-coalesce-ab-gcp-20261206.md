# RFC 033 U3.1a Same-Host GCP Coalescing A/B — Unified Worker Coalescing Isolation (2026-12-06)

## Decision & Attribution Summary

This 80-run same-host A/B experiment evaluates **RFC 033 Stage U3.1a** (`TOYKV_BENCH_V8_WORKER_COALESCE` added in PR #638) on `main` (`71f8cf150be94c804822d4c5167d9949e31e78c0`) on `c4-standard-16-lssd`:

- **Disabling active coalescing yields minimal net throughput recovery (though its direct critical-path share is not yet isolated)**:
  - Disabling active coalescing (`arm_c_unified_off`) improves throughput over `Unified Dynamic` (`arm_b_unified_dynamic`) by only **+3.00%** on `Point w=16` (**+4.58%** paired gap recovery vs `Segment Driver`), **+2.20%** on `Point w=32` (**+4.93%** gap recovery), and **+5.03%** on `Async C16` (**+7.52%** gap recovery).
  - Fixing the coalescing budget at `100us` (`arm_d_unified_100us`) is essentially flat vs `Unified Dynamic` (**-0.43%** on `Point w=16`, **+0.05%** on `Point w=32`, **+0.60%** on `Async C16`).
  - On `Point w=1` (no concurrent batching), all three Unified arms perform identically (~6,571–6,582 puts/s, **-8.24% to -8.29%** vs `Segment Driver`), showing ~13 µs single-put overhead (`139.4 → 152.1 µs` average sync completion interval).
  - Turning coalescing `off` increases sync count by **+23.4%** on `Point w=16` (`7,510 → 9,264`) and **+27.1%** on `Async C16` (`7,542 → 9,589`). Two conclusions must therefore be kept distinct:
    - **Verified**: tuning or disabling active coalescing wait alone does not recover the throughput regression, because the additional syncs largely offset removing the active wait.
    - **Not yet isolated**: the exact share of active coalescing wait itself on the critical path vs `DATA CQE → Apply`, the `200 µs` coordinator retry backoff, and `io_uring Fsync`.
- **Remaining Sync-Interval Gap**:
  - Using the `write-perf` measurement window (`measure_elapsed_ms * 1000 / sync_count`, which is the average sync completion interval rather than single-fsync latency), turning coalescing `off` shortens the average sync completion interval by **-20.88%** on `Point w=16` (`391.3 → 309.6 µs`), **-13.35%** on `Point w=32` (`519.8 → 446.6 µs`), and **-25.54%** on `Async C16` (`385.8 → 287.9 µs`).
  - However, even with `off`, the average sync completion interval remains **2.00–2.65×** that of `Segment Driver` (`+102.82%` on `Point w=16`, `+165.00%` on `Point w=32`, `+100.01%` on `Async C16`).
- **Next Step**: Keep `worker_durability_enabled = false` by default and proceed to **U3.1b (Critical Path Diagnostics)** — instrumenting P0 targets `DATA CQE → Apply` (deferred application while a durability op is active), `200 µs` coordinator retry backoff, and `io_uring Fsync` submit-to-CQE — followed by **U3.1c (Fsync / DATA Pipeline A/B)**.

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
  - All paired deltas below are medians of the 5 per-repetition ratios. `Avg Sync Interval µs` is computed as `measure_elapsed_ms * 1000 / sync_count` from the same `write-perf` measurement window (average sync completion interval, not single-fsync latency).

## Absolute Medians (5-Rep Medians)

| Workload | Arm | Puts/s | CPU µs/put | P50 ms | P99 ms | Syncs | Puts/sync | Avg Sync Interval µs | Vol ctx |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Point w=1` | `arm_a_segment_dynamic` | **7,175.2** | 77.32 | **0.132** | **0.439** | 100,000 | 1.00 | **139.4** | — |
| `Point w=1` | `arm_b_unified_dynamic` | 6,575.8 | **71.10** | 0.143 | 0.464 | 100,000 | 1.00 | 152.1 | — |
| `Point w=1` | `arm_c_unified_off` | 6,571.3 | 71.19 | 0.143 | 0.474 | 100,000 | 1.00 | 152.2 | — |
| `Point w=1` | `arm_d_unified_100us` | 6,582.1 | 71.53 | 0.143 | 0.456 | 100,000 | 1.00 | 151.9 | — |
| `Point w=16` | `arm_a_segment_dynamic` | **55,474.0** | **53.90** | **0.248** | **0.782** | 11,790 | 8.48 | **152.5** | — |
| `Point w=16` | `arm_b_unified_dynamic` | 33,983.6 | 55.23 | 0.460 | 1.045 | 7,510 | 13.32 | 391.3 | — |
| `Point w=16` | `arm_c_unified_off` | 34,990.2 | 54.28 | 0.449 | 1.027 | 9,264 | 10.79 | 309.6 | — |
| `Point w=16` | `arm_d_unified_100us` | 33,869.6 | 54.64 | 0.460 | 1.018 | 7,464 | 13.40 | 395.4 | — |
| `Point w=32` | `arm_a_segment_dynamic` | **67,801.5** | 72.43 | **0.421** | **1.193** | 8,741 | 11.44 | **167.8** | — |
| `Point w=32` | `arm_b_unified_dynamic` | 46,722.4 | 69.22 | 0.666 | 1.384 | 4,120 | 24.27 | 519.8 | — |
| `Point w=32` | `arm_c_unified_off` | 47,840.8 | **68.50** | 0.650 | 1.369 | 4,681 | 21.36 | 446.6 | — |
| `Point w=32` | `arm_d_unified_100us` | 46,744.5 | 69.22 | 0.661 | 1.373 | 4,071 | 24.56 | 522.6 | — |
| `Async C16` | `arm_a_segment_dynamic` | **57,250.7** | 63.15 | **0.243** | **0.760** | 12,075 | 8.28 | **144.4** | 364,308 |
| `Async C16` | `arm_b_unified_dynamic` | 34,417.6 | **57.58** | 0.459 | 0.873 | 7,542 | 13.26 | 385.8 | **327,865** |
| `Async C16` | `arm_c_unified_off` | 36,228.4 | 58.43 | 0.448 | 0.859 | 9,589 | 10.43 | 287.9 | 336,941 |
| `Async C16` | `arm_d_unified_100us` | 34,527.5 | 57.66 | 0.459 | 0.869 | 7,623 | 13.12 | 379.9 | 329,766 |

## Paired Per-Repetition Median Deltas

| Workload | `Dynamic` vs `Segment` Tput | `Off` vs `Dynamic` Tput | `Off` vs `Segment` Tput | `100us` vs `Dynamic` Tput | `Off` Gap Recovery | `Off` vs `Dynamic` CPU/put | `Off` vs `Dynamic` P99 | `Off` vs `Dynamic` Sync Int. | `Off` vs `Segment` Sync Int. |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Point w=1` | -8.29% | -0.70% | -8.24% | +0.10% | -8.69% | +0.26% | +2.07% | +0.71% | +8.98% |
| `Point w=16` | -38.76% | +3.00% | -36.87% | -0.43% | +4.58% | -1.72% | -1.69% | -20.88% | +102.82% |
| `Point w=32` | -30.84% | +2.20% | -29.32% | +0.05% | +4.93% | -0.93% | -1.48% | -13.35% | +165.00% |
| `Async C16` | -40.06% | +5.03% | -36.72% | +0.60% | +7.52% | +1.35% | -2.41% | -25.54% | +100.01% |
