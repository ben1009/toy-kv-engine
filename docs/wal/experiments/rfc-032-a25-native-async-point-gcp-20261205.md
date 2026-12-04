# RFC 032 A2.5 Native Async Point Put Screening — 2026-12-05

## Decision

Native Async Point Put (Arm D) successfully decouples durability waiting from the blocking executor pool, collapsing blocking-slot occupancy from **59.72 / 66** (Arm C) to **1.00 / 3** at 64 concurrent writers while reducing CPU/put by **-18.67%** (`101.52 → 82.56 µs`) and voluntary context switches by **-18.92%** (`6.69 → 5.42 / put`).

However, throughput in Arm D is capped at **~25.2k–25.4k puts/s** at both 16 and 64 concurrent writers (`-47.18%` and `-57.80%` vs Arm C) because the single `native_preparation_permit` is held across blocking dispatch, preparation, admission, and DATA submission (`~39 µs/put`, growing wait time to `349.52 µs/put` at `c=16` and `2,222.74 µs/put` at `c=64`). Proceed to **Stage A3** to remove or shard that admission/preparation serialization before running the full qualification matrix.

## Method

- **Host & Storage**: Single GCP `c4-standard-16-lssd` VM (16 vCPUs, two 375 GiB NVMe Local SSDs in RAID0 `/dev/md127`, ext4 `rw,noatime,stripe=256`, Linux `7.0.0-1018-gcp`).
- **Source & Provenance**: PR #625 commit `e6a7bf3e8e1202a4a92da9b56eace5e7f69a1609` plus the isolated `kv-engine/` benchmark harness patch (SHA-256 `2aa598f185adbb9a3ff0cfa97e78fb33a78b1e4e1f0922f16394e6f4d46dd77f`).
- **Workload**: Fresh database per run, `NoCompaction`, 2 GiB `--target-sst-size`, V8 Parallel Worker, 4 Tokio worker threads (`--tokio-threads 4`), 1 KiB values, 100,000 `put_async` operations per run, 1-in-10 latency sampling, 3 counterbalanced repetitions per cell (36 scored runs total).
- **Arms**:
  - **Arm A (`arm_a_blocking_batch`)**: Caller-owned durability driver, `TOYKV_BENCH_V8_ASYNC_POINT_MODE=default` (original `mvcc_write_batch` blocking path).
  - **Arm B (`arm_b_blocking_point_caller`)**: Caller-owned durability driver, `TOYKV_BENCH_V8_ASYNC_POINT_MODE=blocking_point` (`put_admitted` Point fast path).
  - **Arm C (`arm_c_blocking_point_segment`)**: Segment-owned durability driver (`TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`), `TOYKV_BENCH_V8_ASYNC_POINT_MODE=blocking_point`.
  - **Arm D (`arm_d_native_async_point`)**: Segment-owned durability driver (`TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`), `TOYKV_BENCH_V8_ASYNC_POINT_MODE=default` (Native Async Point Put).
- **Attribution & metric notes**:
  - Arm C releases `native_preparation_permit` before entering the blocking pool, whereas Arm D holds it across blocking dispatch, preparation, admission, and DATA submission.
  - `Acquire-time active avg / peak` (`blocking_executor.avg_active_on_acquire` and `peak_active`) reflects active blocking slots sampled at slot acquisition time, not time-weighted average occupancy.
  - `DATA t/grp` is the actual DATA submission group size computed from `100,000 / sum(v8_data_group_size_*_count)` (Arm D submitted 100.0% size-1 DATA groups at `c=16` and `c=64`, corroborating single-permit serialization). `Tickets/sync` is `puts_per_sync`.

## Results (Per-Cell Medians, 3 Reps)

| Concurrency | Arm | Puts/s | CPU µs/put | P50 µs | P99 µs | P999 µs | Acquire-time active avg / peak | PrepWait µs/put | Vol / Invol ctx/put | DATA t/grp | Tickets/sync |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | A: Blocking Batch | 3,849.7 | 92.10 | 255.2 | 417.7 | 799.6 | 1.02 / 3 | 0.12 | 8.02 / 0.00 | 1.00 | 1.00 |
| 1 | B: Blocking Point (Caller) | 6,302.0 | 84.12 | 147.4 | 596.6 | 1,026.7 | 1.01 / 3 | 0.31 | 7.13 / 0.00 | 1.00 | 1.00 |
| 1 | C: Blocking Point (Segment) | 5,563.2 | 106.46 | 167.2 | 670.7 | 1,121.4 | 1.01 / 3 | 0.26 | 9.42 / 0.00 | 1.00 | 1.00 |
| 1 | D: Native Async Point | 5,845.0 | 123.62 | 159.6 | 467.9 | 1,024.0 | 1.01 / 3 | 0.18 | 10.37 / 0.00 | 1.00 | 1.00 |
| 16 | A: Blocking Batch | 34,834.6 | 84.66 | 445.8 | 745.7 | 1,821.7 | 11.73 / 18 | 2.79 | 5.12 / 0.09 | 1.09 | 10.26 |
| 16 | B: Blocking Point (Caller) | 47,814.3 | 83.59 | 299.4 | 810.6 | 1,775.9 | 13.04 / 18 | 2.09 | 5.05 / 0.12 | 1.16 | 8.18 |
| 16 | C: Blocking Point (Segment) | 47,622.1 | 85.36 | 293.4 | 801.4 | 4,281.8 | 12.97 / 18 | 2.63 | 5.20 / 0.14 | 1.16 | 8.26 |
| 16 | D: Native Async Point | 25,156.2 | 83.20 | 621.5 | 1,159.8 | 2,917.6 | **1.00 / 3** | **349.52** | 5.45 / 0.01 | 1.00 | 4.90 |
| 64 | A: Blocking Batch | 48,712.6 | 98.75 | 1,229.2 | 3,523.9 | 5,089.3 | 56.32 / 66 | 11.79 | 6.95 / 0.28 | 1.17 | 20.03 |
| 64 | B: Blocking Point (Caller) | 59,893.4 | 102.34 | 966.5 | 3,288.8 | 5,097.6 | 59.67 / 66 | 5.97 | 6.71 / 0.25 | 1.21 | 11.01 |
| 64 | C: Blocking Point (Segment) | 60,301.0 | 101.52 | 958.5 | 3,152.0 | 5,228.4 | 59.72 / 66 | 4.92 | 6.69 / 0.26 | 1.21 | 10.87 |
| 64 | D: Native Async Point | 25,445.0 | **82.56** | 2,508.6 | 3,101.0 | 5,770.7 | **1.00 / 3** | **2,222.74** | **5.42 / 0.01** | 1.00 | 5.05 |

### Factor Attribution Deltas

*Deltas below compare per-cell medians across the 3 counterbalanced repetitions (not per-repetition paired median deltas).*

| Concurrency | Comparison | Throughput | CPU µs/put | P99 | Vol ctx/put |
| ---: | :--- | ---: | ---: | ---: | ---: |
| 1 | B vs A (Point fast path) | +63.70% | -8.66% | +42.81% | -11.21% |
| 1 | C vs B (Segment driver) | -11.72% | +26.56% | +12.42% | +32.16% |
| 1 | D vs C (Native Async) | +5.06% | +16.12% | -30.24% | +10.15% |
| 1 | D vs A (Overall) | +51.83% | +34.23% | +12.00% | +29.25% |
| 16 | B vs A (Point fast path) | +37.26% | -1.26% | +8.71% | -1.29% |
| 16 | C vs B (Segment driver) | -0.40% | +2.12% | -1.14% | +2.93% |
| 16 | D vs C (Native Async) | -47.18% | -2.53% | +44.72% | +4.70% |
| 16 | D vs A (Overall) | -27.78% | -1.72% | +55.53% | +6.38% |
| 64 | B vs A (Point fast path) | +22.95% | +3.64% | -6.67% | -3.40% |
| 64 | C vs B (Segment driver) | +0.68% | -0.81% | -4.16% | -0.36% |
| 64 | D vs C (Native Async) | -57.80% | -18.67% | -1.62% | -18.92% |
| 64 | D vs A (Overall) | -47.77% | -16.39% | -12.00% | -21.96% |

Arm A closely matches the earlier RFC 032 A0 blocking-async baseline on the same machine class (`c=1`: 3,850 vs 3,761; `c=16`: 34,835 vs 34,873; `c=64`: 48,713 vs 52,988 puts/s).

## Verification & Cleanup

- All 36 runs completed with `exit_code == 0`, exact per-arm path counters (`100,000`), and `wal_io_stable == true`.
- The local archive checksum (`2a08171ba23314db91baee1f63259bf6e1ffa5fbf0da356186a05ea31206a41b`) and `verify_v8_a25_async_point_screening_results_directory` (`verified: true`, `planned: 36`, `observed: 36`) passed before teardown.
- The disposable VM, boot disk, temporary SSH firewall rule, isolated subnet, and isolated VPC were deleted and verified absent (`bench-results/rfc032-a25-screening-us-central1-b-20261204T170645Z/`, untracked).
