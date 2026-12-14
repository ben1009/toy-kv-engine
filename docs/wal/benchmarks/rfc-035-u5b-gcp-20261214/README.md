# RFC 035 U5b — Productionized V8 Native Async Same-Host GCP Qualification (204 Runs, 2026-12-14)

Parent RFC: [RFC 035 — Native Async Durability Pipeline & Production Default](../../../../rfcs/035-native-async-durability-pipeline-and-default.md)

## 1. Experiment Scope & Provenance

- **Commit**: `0e21b70695c4e75938d05f218bdc7a2a4c017ff0` (`main` after PR #710 U5a productionization)
- **Production Binary (`write-perf` non-`bench` Release) SHA-256**: `e47ae59fb2616f2d6f796c673e2dcad48fef89646f67f7005fb29cbf8d7a9c56` (used for all 200 unprofiled runs)
- **Diagnostic Binary (`write-perf --features bench` Release) SHA-256**: `6702ee8818085cdff4b74bc246e300e1f35960e92e1a786ec066c5b546900567` (used only for the 4 `group3_point32_seq_diag` runs)
- **Result Archive SHA-256**: `dae4cba75aaf5db2a9f3c25b0b107f3c8c85d42f6d2d652cb67885a6e2b8e269` (`204/204` runs `complete: true`, `failed: false`)
- **Host / Kernel**: `c4-standard-16-lssd` (16 vCPUs), `Linux rfc035-u5b-host 7.0.0-1021-gcp #23~24.04.1-Ubuntu SMP PREEMPT Wed Dec  2 17:45:10 UTC 2026 x86_64 x86_64 x86_64 GNU/Linux`
- **Storage**: 2× 375 GiB NVMe Local SSD RAID0 (`/dev/md127`, `ext4`, `rw,noatime,stripe=256`) at `/mnt/test-ssd`, `kernel.sched_schedstats = 1`
- **Deployment Mode**: Unpinned production configuration (`TOYKV_BENCH_*` unset; `1024` B values, `--compaction none --wal --pitr --wal-io-mode parallel --latency-sample-every 10`):
  - `v7`: `--pitr-format v7`
  - `v8_caller`: `--pitr-format v8`, `TOYKV_WAL_V8_DURABILITY_MODE=caller`
  - `v8_segment`: `--pitr-format v8`, `TOYKV_WAL_V8_DURABILITY_MODE=segment`
  - `v8_native`: `--pitr-format v8`, `TOYKV_WAL_V8_DURABILITY_MODE=native_async` (`WorkerLocal` + `Short` + `EventDriven` 5 µs + `W1F1`)
- **Suites (204 runs total)**:
  - `group1_sync_mixed` (140 runs, non-`bench` Release): `point1` (40k), `point8` (80k), `point16` (100k), `point32` (100k), `batch16` (640k), `batch64` (640k), `mixed` (`wal_mixed_point_batch`, 16 threads, 2 batch threads, batch size 16, 100k) × 4 arms (`v7`, `v8_caller`, `v8_segment`, `v8_native`) × 5 counterbalanced reps.
  - `group2_async` (60 runs, non-`bench` Release): `async_c16/c32/c64/c128` (`wal_async_point`, `--tokio-threads 4`, 100k each) × 3 V8 arms (`v8_caller`, `v8_segment`, `v8_native`) × 5 counterbalanced reps.
  - `group3_point32_seq_diag` (4 runs, `--features bench` Release): `point32` (100k) × `v8_segment` & `v8_native` × 2 counterbalanced reps with `--wal-cpu-attribution-sample-every 64 --mutex-lock-sample-every 64`.

## 2. Group 1 & Group 2 Arm Medians (Non-`bench` Release, Diagnostics OFF)

| Workload | `v7` (TP / CPU / P99) | `v8_caller` (TP / CPU / P99) | `v8_segment` (TP / CPU / P99) | `v8_native` (TP / CPU / P99) |
| --- | --- | --- | --- | --- |
| `point1` | 6,266.4/s / 71.54 µs / **0.267 ms** | **8,608.9/s** / **50.49 µs** / 0.426 ms | 7,189.9/s / 77.00 µs / 0.548 ms | 6,457.2/s / 68.71 µs / 0.539 ms |
| `point8` | 34,348.9/s / 35.72 µs / **0.617 ms** | **38,751.4/s** / 35.34 µs / 0.690 ms | 36,968.5/s / 40.50 µs / 0.683 ms | 32,660.9/s / **34.55 µs** / 0.894 ms |
| `point16` | 48,670.6/s / 50.27 µs / 0.771 ms | 56,271.4/s / 45.49 µs / 0.737 ms | **59,508.4/s** / 46.46 µs / **0.723 ms** | 55,182.5/s / **40.07 µs** / 0.909 ms |
| `point32` | 67,503.5/s / 62.60 µs / **1.032 ms** | 75,621.8/s / 63.54 µs / 1.036 ms | **75,849.3/s** / 64.03 µs / 1.059 ms | 74,924.6/s / **56.21 µs** / 1.154 ms |
| `batch16` | 262,377.4/s / 7.56 µs / 2.349 ms | 424,962.6/s / 6.95 µs / 1.097 ms | 436,238.4/s / 6.88 µs / **0.994 ms** | **462,505.6/s** / **6.11 µs** / 1.139 ms |
| `batch64` | **619,950.0/s** / 4.65 µs / 3.021 ms | 617,737.2/s / 4.32 µs / 2.782 ms | 617,216.8/s / 4.27 µs / **2.727 ms** | 613,893.9/s / **4.16 µs** / 2.762 ms |
| `mixed` | 113,780.0/s / 21.59 µs / 0.963 ms | 112,499.7/s / 21.27 µs / **0.894 ms** | **114,532.3/s** / 21.54 µs / 0.935 ms | 113,785.0/s / **17.65 µs** / 1.026 ms |
| `async_c16` | — | 35,853.9/s / 78.82 µs / 0.698 ms | **62,699.0/s** / 52.00 µs / **0.676 ms** | 55,163.7/s / **48.51 µs** / 0.876 ms |
| `async_c32` | — | 53,922.4/s / 85.48 µs / **1.011 ms** | **79,146.0/s** / 55.14 µs / 1.307 ms | 77,131.5/s / **51.17 µs** / 1.349 ms |
| `async_c64` | — | 57,281.8/s / 85.48 µs / 3.069 ms | **79,363.9/s** / 57.73 µs / **1.737 ms** | 76,930.2/s / **54.24 µs** / 1.898 ms |
| `async_c128` | — | 55,589.7/s / 90.17 µs / 7.992 ms | **79,253.7/s** / 57.66 µs / **2.509 ms** | 77,100.8/s / **54.38 µs** / 2.623 ms |

## 3. RFC 035 Exit Gate Evaluation (`v8_native` vs `v8_segment`, Paired Medians)

Gate thresholds: `Point` / `Mixed` / `Async` TP `≥ -2%`, `Batch16` / `Batch64` TP `≥ -3%`, `P99` `≤ +5%`, `CPU/put` preserved, `P99.9` per-rep outlier inspection.

| Workload | Paired TP Δ (Wins) | TP Gate | Paired CPU/put Δ (Wins) | Paired P99 Δ (Wins) | P99 Gate | Paired P99.9 Δ |
| --- | --- | --- | --- | --- | --- | --- |
| `point1` | -9.36% (0/5) | **FAIL** | **-10.31%** (5/5) | +9.51% (2/5) | **FAIL** | +1.68% |
| `point8` | -11.81% (0/5) | **FAIL** | **-14.41%** (5/5) | +33.33% (0/5) | **FAIL** | +11.70% |
| `point16` | -7.27% (0/5) | **FAIL** | **-13.98%** (5/5) | +23.74% (0/5) | **FAIL** | +14.84% |
| `point32` | -1.32% (0/5) | PASS | **-12.31%** (5/5) | +12.05% (0/5) | **FAIL** | -7.41% |
| `batch16` | **+6.20%** (5/5) | PASS | **-11.73%** (5/5) | +14.61% (0/5) | **FAIL** | +27.47% |
| `batch64` | -0.54% (0/5) | PASS | **-4.07%** (5/5) | +0.41% (2/5) | PASS | -14.37% |
| `mixed` | -0.64% (2/5) | PASS | **-18.16%** (5/5) | +11.89% (0/5) | **FAIL** | -16.45% |
| `async_c16` | -11.73% (0/5) | **FAIL** | **-7.33%** (5/5) | +29.84% (0/5) | **FAIL** | +5.16% |
| `async_c32` | -2.72% (0/5) | **FAIL** | **-6.95%** (5/5) | +3.24% (1/5) | PASS | +0.70% |
| `async_c64` | -3.43% (0/5) | **FAIL** | **-6.09%** (5/5) | +4.89% (1/5) | PASS | +12.12% |
| `async_c128` | -2.72% (0/5) | **FAIL** | **-6.10%** (5/5) | +4.30% (1/5) | PASS | +22.58% |

### Per-Rep `P99.9` Inspection
- `batch16` (ms): `v8_segment=[2.161, 1.139, 1.408, 2.012, 1.812]`, `v8_native=[1.321, 2.286, 1.966, 1.778, 2.309]`
- `async_c128` (ms): `v8_segment=[2.732, 2.674, 2.888, 2.768, 2.914]`, `v8_native=[3.349, 2.811, 3.623, 6.281, 2.873]` (rep 3 `6.281 ms` tail outlier in `v8_native`).

## 4. `v8_native` vs `v8_caller` and `v7` (Paired Medians)

| Workload | `v8_native` vs `v8_caller` (TP / CPU / P99) | `v8_native` vs `v7` (TP / CPU / P99) |
| --- | --- | --- |
| `point1` | -25.65% / +36.13% / +31.58% | +4.00% / -0.35% / +95.47% |
| `point8` | -13.75% / -2.13% / +30.16% | -5.38% / -4.35% / +40.72% |
| `point16` | -2.54% / -11.92% / +21.94% | +13.44% / -20.13% / +16.91% |
| `point32` | -0.97% / -11.65% / +13.67% | +10.99% / -10.46% / +11.40% |
| `batch16` | +8.56% / -12.68% / +11.44% | +76.57% / -19.18% / -51.63% |
| `batch64` | -0.66% / -3.69% / -0.19% | -0.97% / -11.18% / -8.63% |
| `mixed` | +2.27% / -17.10% / +13.58% | -0.09% / -17.91% / +2.66% |
| `async_c16` | **+54.25%** / **-38.72%** / +24.72% | — |
| `async_c32` | **+42.68%** / **-40.16%** / +32.69% | — |
| `async_c64` | **+34.32%** / **-36.48%** / **-39.75%** | — |
| `async_c128` | **+38.94%** / **-39.65%** / **-67.17%** | — |

## 5. Group 3: Point32 `mvcc_sequencer` Hold CPU (`diag-s64`, 2-Rep Mean)

| Arm | `sequencer_wait_wall` (µs) | `sequencer_hold_cpu` (µs) | `commit_setup_cpu` (µs) | `admission_cpu` (µs) | `frame_finish_cpu` (µs) | `producer_total_cpu` (µs) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `v8_segment` | 105.300 | 13.134 | 0.821 | 10.254 | 10.092 | 37.076 |
| `v8_native` | 90.347 | 12.447 | 0.756 | 9.776 | 9.754 | 35.497 |

## 6. Conclusion & Decision

1. **CPU efficiency holds in non-`bench` Release**: `v8_native` wins `CPU/put` `5/5` on all 11 workloads (`-4.07%` to `-18.16%` vs `v8_segment`, and `-36.48%` to `-40.16%` vs `v8_caller` on `AsyncC16–C128`).
2. **Default switch (`U5c`) remains blocked**: `v8_native` passes both TP and P99 gates vs `v8_segment` only on `batch64`, while failing TP on `point1/8/16` and `async_c16/32/64/128` and failing P99 on `point1/8/16/32`, `batch16`, `mixed`, and `async_c16`.
3. **Production default unchanged**: Keep `V8 Caller` (current default) and `V8 Segment` (explicit fallback) unchanged; `V8 Native Async` remains opt-in (`TOYKV_WAL_V8_DURABILITY_MODE=native_async`).
4. **Artifacts**:
   - [`runs.csv`](runs.csv) — all 204 runs
   - [`comparisons.csv`](comparisons.csv) — 5-rep paired comparisons
   - [`seq_diag.csv`](seq_diag.csv) — 4-run `Point32` `diag-s64` attribution breakdown
