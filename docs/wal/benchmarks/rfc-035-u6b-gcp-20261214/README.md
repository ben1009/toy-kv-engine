# RFC 035 U6b — Event-Driven `ExtentPending` A/B Verification (40-Run GCP, 2026-12-14)

Parent RFC: [RFC 035 — Native Async Durability Pipeline & Production Default](../../../../rfcs/035-native-async-durability-pipeline-and-default.md)

## 1. Experiment Scope & Provenance

- **Commit**: `60be9781a0a918b33b1abacd88d08fee0fc2d6e2` (`main` after PR #715 squash merge)
- **Diagnostic Binary (`write-perf --release --features bench`) SHA-256**: `9661c934a43a02aec5e9772dcbe704f30783b830142377c8a6579fff0c35b213`
- **Result Archive SHA-256**: `873c10ccdce4745cfae788942221813dfe577b070ce99e1d5128820a2aa248fc` (`40/40` runs `complete: true`, `failed: false`)
- **Host / Kernel**: `c4-standard-16-lssd` (16 vCPUs, Intel Xeon 6985P-C @ 2.30 GHz), `Linux rfc035-u6b-host 7.0.0-1021-gcp #23~24.04.1-Ubuntu SMP PREEMPT Wed Dec  2 17:45:10 UTC 2026 x86_64 x86_64 x86_64 GNU/Linux`
- **Storage**: 2× 375 GiB NVMe Local SSD RAID0 (`/dev/md127`, `ext4`, `rw,noatime,stripe=256`) at `/mnt/test-ssd`, `kernel.sched_schedstats = 1`
- **Configuration**: Unpinned deployment, `--value-size 1024 --compaction none --wal --pitr --pitr-format v8 --wal-io-mode parallel --latency-sample-every 10 --wal-durability-cycle-trace`:
  - `timer`: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_BENCH_V8_EXTENT_PENDING_RETRY_MODE=timer`
  - `event_driven`: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_BENCH_V8_EXTENT_PENDING_RETRY_MODE=event_driven`
- **Workloads (40 runs, 5 counterbalanced reps)**: `point1` (1 thread, 40k), `point8` (8 threads, 80k), `point16` (16 threads, 100k), `async_c16` (`wal_async_point`, 16 tasks, `--tokio-threads 4`, 100k). All 40 runs recorded `invalid_cycle_order_count = 0`, `valid_trace_match_ratio = 1.000`, `dropped_samples = 0`, `bg_failure_wake_count = 0`, and `synchronous_extent_prepare_count = 0`. Note: these are instrumented diagnostic runs (`--wal-durability-cycle-trace`), not unprofiled throughput baselines.

## 2. A/B Performance & Tail Latency (`timer` vs `event_driven`, 5-Rep Medians & Paired Medians)

| Workload | Arm | TPS (ops/s) | CPU/put (µs) | API P99 (µs) | API P99.9 (µs) | `extent_prepare` P99 (µs) | Puts/Fsync |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `point1` | `timer` | 6,222.2 | 73.61 | 661.0 | 1,066.7 | 0.00 *(max 270.0)* | 1.00 |
| `point1` | `event_driven` | 6,300.6 **(+0.31%, 4/5)** | 73.86 **(-0.40%, 3/5)** | 604.4 **(-9.76%, 5/5)** | 1,052.9 (+5.59%, 2/5) | 0.00 *(max 1.9)* | 1.00 |
| `point8` | `timer` | 33,045.0 | 37.93 | 848.5 | 1,355.4 | 262.50 | 4.17 |
| `point8` | `event_driven` | 34,108.4 (-0.03%, 2/5) | 38.05 (-0.25%, 3/5) | 692.0 **(-17.54%, 4/5)** | 1,203.5 (-6.72%, 3/5) | **35.61 (-86.45%, 5/5)** | 4.21 (+0.63%, 4/5) |
| `point16` | `timer` | 53,573.7 | 44.63 | 886.0 | 1,387.1 | 260.62 | 6.83 |
| `point16` | `event_driven` | 55,358.2 **(+4.28%, 5/5)** | 44.36 **(-0.56%, 4/5)** | 782.2 **(-12.67%, 5/5)** | 1,306.8 **(-10.32%, 4/5)** | **109.01 (-58.28%, 5/5)** | 6.90 (+0.53%, 4/5) |
| `async_c16` | `timer` | 54,864.7 | 54.75 | 863.4 | 1,612.4 | 262.32 | 7.37 |
| `async_c16` | `event_driven` | 55,829.0 **(+1.36%, 5/5)** | 55.14 (+0.44%, 2/5) | 794.0 **(-11.57%, 5/5)** | 1,495.6 **(-23.96%, 3/5)** | **110.15 (-58.01%, 5/5)** | 7.38 (+0.11%, 3/5) |

## 3. `ExtentPending` Diagnostics Breakdown (`timer` vs `event_driven`, 5-Rep Medians)

| Workload | Arm | Entered | Lock / BG | Wakes | Timer Fallback | `bg_pending_to_ready` p50 / p99 (µs) | `bg_ready_to_retry` p50 / p99 (µs) | `lock_wait_to_retry` p50 / p99 (µs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point1` | `timer` | 8 | 8 / 0 | 0 | 8 | 0.0 / 0.0 | 0.0 / 0.0 | 267.7 / 268.6 |
| `point1` | `event_driven` | 7 | 7 / 0 | 7 | **0** | 0.0 / 0.0 | 0.0 / 0.0 | **4.5 / 4.7** |
| `point8` | `timer` | 287 | 39 / 248 | 0 | 287 | 30.4 / 214.8 | 229.9 / 271.3 | 266.3 / 272.8 |
| `point8` | `event_driven` | 284 | 30 / 254 | 288 | **0** | 36.9 / 134.6 | **20.1 / 46.4** | **5.9 / 13.7** |
| `point16` | `timer` | 426 | 116 / 313 | 0 | 426 | 90.4 / 217.3 | 144.6 / 271.3 | 265.4 / 274.1 |
| `point16` | `event_driven` | 421 | 76 / 328 | 432 | **2** | 88.1 / 247.2 | **19.9 / 48.1** | **9.6 / 27.0** |
| `async_c16` | `timer` | 402 | 92 / 310 | 0 | 402 | 82.5 / 201.4 | 167.1 / 270.6 | 265.9 / 275.1 |
| `async_c16` | `event_driven` | 398 | 75 / 328 | 409 | **2** | 82.5 / 225.1 | **21.3 / 48.9** | **9.9 / 34.6** |

## 4. Key Findings & Caveats

1. **Eliminates the `~261 µs` `extent_prepare` P99 bottleneck**: `extent_prepare` P99 drops from `260.6–262.5 µs` (`timer`) to `35.61 µs` (`point8`, `-86.45%`, 5/5), `109.01 µs` (`point16`, `-58.28%`, 5/5), and `110.15 µs` (`async_c16`, `-58.01%`, 5/5). `point1` hits `ExtentPending` only 7–8 times across 40k ops (all lock contention), where `extent_prepare` max drops from `270.0 µs` to `1.9 µs`.
2. **Timer fallbacks drop to near zero without CPU regression**: `timer_fallback_count` falls from `8–426` to `0` (`point1`, `point8`) and `2` (`point16`, `async_c16`). `bg_ready_to_retry` P99 drops from `~271 µs` to `46.4–48.9 µs`, and `lock_wait_to_retry` P99 drops from `~273 µs` to `4.7–34.6 µs`. API P99 improves by `9.76%–17.54%` across all four workloads (`19/20` pairs), `point16` throughput rises `+4.28%` (`5/5`), `async_c16` rises `+1.36%` (`5/5`), and `CPU/put` remains flat (`-0.56%` to `+0.44%`).
3. **Synchronous `NeedsPreparation` fallback and fragmentation unchanged**: `synchronous_extent_prepare_count` was `0` across all 40 runs, `dropped_samples` was `0` across all 40 runs, and `point8` group commit (`4.17 → 4.21` puts/Fsync) remains essentially unchanged as expected (because `EventDriven` only removes the 200 µs polling sleep during `ExtentPending`).
4. **Scope & status**: `Timer` remains the default in `TOYKV_BENCH_V8_EXTENT_PENDING_RETRY_MODE` until promoted, and unprofiled production (`--no-default-features` / non-`--wal-durability-cycle-trace`) qualification against `v8_segment` should follow after deciding promotion and addressing remaining `mvcc_sequencer` / `Short` coalescing bottlenecks.

## 5. Artifacts

- [`runs.csv`](runs.csv) — all 40 diagnostic runs
- [`summary_medians.csv`](summary_medians.csv) — 5-rep medians per `(workload, arm)`
