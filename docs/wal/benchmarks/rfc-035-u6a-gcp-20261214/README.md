# RFC 035 U6a — Native Async Critical-Path Attribution (40-Run GCP, 2026-12-14)

Parent RFC: [RFC 035 — Native Async Durability Pipeline & Production Default](../../../../rfcs/035-native-async-durability-pipeline-and-default.md)

## 1. Experiment Scope & Provenance

- **Commit**: `fc50ddcdf4f1cc66b439114bd4fb0a6b118f006f` (`main` after PR #711 squash merge)
- **Diagnostic Binary (`write-perf --release --features bench`) SHA-256**: `6702ee8818085cdff4b74bc246e300e1f35960e92e1a786ec066c5b546900567`
- **Result Archive SHA-256**: `9025fb89f99f086807ab47b3bea192f749841cb63f8a069931bcd036c7724284` (`40/40` runs `complete: true`, `failed: false`)
- **Host / Kernel**: `c4-standard-16-lssd` (16 vCPUs), `Linux rfc035-u6a-host 7.0.0-1021-gcp #23~24.04.1-Ubuntu SMP PREEMPT Wed Dec  2 17:45:10 UTC 2026 x86_64 x86_64 x86_64 GNU/Linux`
- **Storage**: 2× 375 GiB NVMe Local SSD RAID0 (`/dev/md127`, `ext4`, `rw,noatime,stripe=256`) at `/mnt/test-ssd`, `kernel.sched_schedstats = 1`
- **Configuration**: Unpinned deployment (`TOYKV_BENCH_*` unset), `--value-size 1024 --compaction none --wal --pitr --pitr-format v8 --wal-io-mode parallel --latency-sample-every 10 --wal-durability-cycle-trace`:
  - `v8_segment`: `TOYKV_WAL_V8_DURABILITY_MODE=segment`
  - `v8_native`: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`
- **Workloads (40 runs, 5 counterbalanced reps)**: `point1` (1 thread, 40k), `point8` (8 threads, 80k), `point16` (16 threads, 100k), `async_c16` (`wal_async_point`, 16 tasks, `--tokio-threads 4`, 100k). All 40 runs recorded `invalid_cycle_order_count = 0` and `valid_trace_match_ratio = 1.000`. Note: these are instrumented diagnostic runs (`--wal-durability-cycle-trace`), not unprofiled throughput baselines.

## 2. Critical-Path Stage Comparison (`v8_segment` → `v8_native`, 5-Rep Medians, µs)

| Stage | `point1` (`Seg` → `Nat`) | `point8` (`Seg` → `Nat`) | `point16` (`Seg` → `Nat`) | `async_c16` (`Seg` → `Nat`) |
| --- | ---: | ---: | ---: | ---: |
| `t0_first_to_t1_observed` (DATA CQE → eligible) | 12.90 → **0.21** | 24.49 → 24.01 | 61.43 → **45.83** | 45.22 → 45.64 |
| `wait_coalesce` | 0.00 → 0.00 | 44.99 → **7.99** | 32.34 → **11.22** | 24.48 → **12.41** |
| `wait_prev_cycle_observed` (mean / P99) | 0.00 → 0.00 | 0.00 → **5.29 / 299.3** | 0.00 → **8.67 / 368.0** | 0.00 → **8.94 / 374.2** |
| `extent_prepare` (mean / P99) | 0.50 → 0.03 | 0.62 → **4.14 / 261.8** | 2.92 → **7.15 / 261.1** | 2.67 → **7.41 / 261.8** |
| `t2_to_t3` (select → FRONTIER submit) | 4.70 → 3.98 | 4.83 → 8.32 | 9.03 → 11.99 | 7.74 → 12.35 |
| `t3_to_t4` (FRONTIER write) | 34.50 → **37.20** | 39.58 → **45.29** | 38.04 → **45.11** | 37.53 → **45.63** |
| `t4_to_t5` (FRONTIER CQE → Fsync submit) | 0.31 → 0.42 | 0.24 → 1.21 | 0.32 → 2.26 | 0.27 → 2.20 |
| **`t5_to_t6` (`fdatasync` vs `io_uring Fsync`)** | **6.32 → 33.90** | **21.29 → 42.57** | **24.55 → 39.17** | **24.28 → 42.39** |
| `t6_to_t7` (Durability CQE → publish) | 2.26 → 3.89 | 4.98 → 5.27 | 6.46 → 6.57 | 6.17 → 7.02 |
| `t7_to_t8` (Publish → caller resume) | 15.05 → 14.95 | 33.44 → 33.91 | 35.33 → **43.57** | 33.88 → 34.85 |
| `prev_t7_to_t3` (inter-cycle gap) | 101.15 → **82.54** | 162.78 → **34.79** | 81.70 → **36.33** | 73.41 → **41.80** |

## 3. Group Size, Write Amplification & In-Flight Depth (`v8_segment` → `v8_native`)

| Metric | `point1` | `point8` | `point16` | `async_c16` |
| --- | ---: | ---: | ---: | ---: |
| `commit_groups` (`= sync_count = frontier_writes`) | 40,000 → 40,000 | 10,420 → **18,971 (+82.1%)** | 11,696 → **14,565 (+24.5%)** | 11,764 → **13,557 (+15.2%)** |
| `frontier_bytes` (MiB) | 156.25 → 156.25 | 40.70 → **74.11 (+33.4 MiB)** | 45.69 → **56.89 (+11.2 MiB)** | 45.95 → **52.96 (+7.0 MiB)** |
| `v8_data_group_size_1_count` | 40,000 → 40,000 | 69,965 → 75,403 | 83,190 → 85,125 | 84,280 → 87,093 |
| `dev_write_bytes` (MiB) | 657.1 → 668.0 | 717.9 → **790.5 (+10.1%)** | 877.8 → 918.6 (+4.6%) | 890.6 → 903.2 (+1.4%) |
| `inflight_groups_max` / `outstanding_write_sqes_max` | 1 / 1 → 1 / 1 | 8 / 8 → 8 / 8 | 16 / 16 → 16 / 16 | 16 / 16 → 16 / 16 |
| `dev_qd_estimate` | 0.487 → 0.447 | 1.355 → 1.401 | 1.945 → 1.931 | 1.982 → 1.921 |
| `ready_tickets_at_fsync_cqe_mean` | 0.00 | 1.67 | 4.39 | 4.45 |
| `empty_queue_on_fsync_cqe_pct` | 100.0% | 8.73% | 1.82% | 1.76% |

## 4. Attributed Root Causes

1. **`io_uring` `IORING_OP_FSYNC` (`t5_to_t6`) is `+15` to `+28 µs` slower per cycle than `fdatasync()`**:
   On `point1` (identical `40,000` cycles, `inflight = 1`, zero contention), `v8_native` is faster on `t0_to_t1` (`0.21` vs `12.90 µs`) and `prev_t7_to_t3` (`82.5` vs `101.2 µs`), yet `t5_to_t6` (`33.90` vs `6.32 µs` via `io-wq`) + `t3_to_t4` (`+2.7 µs`) + `t6_to_t7` (`+1.6 µs`) adds `~32 µs` per cycle. The same `t5_to_t6` penalty (`39.2–42.6 µs` vs `21.3–24.6 µs`) persists across `point8`, `point16`, and `async_c16`.
2. **`Short` coalescing nearly doubles `FRONTIER` / `Fsync` cycles on `point8` (`+82.1%`), explaining the `+10.1%` device write amplification**:
   `v8_segment` coalesces for `44.99 µs` (`point8`) / `32.34 µs` (`point16`), forming `10,420` / `11,696` groups. `v8_native` (`Short`) coalesces for `7.99 µs` / `11.22 µs`, forming `18,971` / `14,565` groups — adding `+33.4 MiB` of 4 KiB `FRONTIER` writes on `point8` and triggering 82% more `io_uring Fsync` operations.
3. **`P99` tail regression (`+24%` to `+33%`) comes from `wait_prev_cycle_observed` + `extent_prepare` + `t5_to_t6`**:
   On `point8/16/async_c16`, `wait_prev_cycle_observed` P99 reaches `299–374 µs` (`extent_prepare` P99 `261 µs`), compounded by `t4_to_t5` (`1.2–2.3 µs`, `13 µs` P99) and `t5_to_t6` (`187–341 µs` P99).

## 5. Artifacts

- [`runs.csv`](runs.csv) — all 40 diagnostic runs
- [`stage_medians.csv`](stage_medians.csv) — 5-rep medians per `(workload, arm)`
