# RFC 039 M1a.0b Sequencer Lock Handoff Attribution — 50-Run GCP Diagnostic Report

- **Date**: 2026-12-14
- **Commit**: `290d8e185d36de060f2548c6489e1ab4c49e7611`
- **Host / Storage**: GCP `c4-standard-16-lssd` (16 vCPUs, 2× 375 GiB NVMe Local SSD RAID0 `ext4` on `/dev/md127`, `rw,noatime,stripe=256`, `kernel.sched_schedstats=1`)
- **Workloads**:
  - `point32`: `wal_concurrent`, 32 OS writer threads, 100,000 puts/run, 1024 B values, `compaction=none`, `pitr-format=v8`, `wal-io-mode=parallel`, `TOYKV_WAL_V8_DURABILITY_MODE=native_async`
  - `async_c32`: `wal_async_point`, 32 async tasks on 4 Tokio worker threads, 100,000 puts/run, 1024 B values, `compaction=none`, `pitr-format=v8`, `wal-io-mode=parallel`, `TOYKV_WAL_V8_DURABILITY_MODE=native_async`
- **Design**: 2 workloads × 5 arms × 5 counterbalanced reps (cyclic Latin-square order) = **50 runs** (`complete: true`, `50/50`)
- **Binaries**:
  - Production (`--no-default-features --release`): SHA-256 `bb60ece352e3c2a90f3fa90d9b138399a5b723c429059b77b5dbffd28fb6b229`
  - Bench (`--features bench --release`): SHA-256 `ba1cef5d59f18e6cc80860918894598bf7360fc7d8d26bf7fe887119448d613b`
- **Verified Archive**: `rfc039-m1a0b-results.tar.gz` SHA-256 `62628331561b285fe71c78cc221169c087529d3cb000108f424703840f3cdaa8`

## 1. Per-Arm Medians & Paired Deltas (5 Reps Each)

### `Point32` (`wal_concurrent`, 32 OS Threads)

| Arm | Throughput (ops/s) | CPU/put (µs) | P99 (ms) | P99.9 (ms) | Device QD | Write (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A (`--no-default-features`, unprofiled) | 75,205.0 | 56.175 | 1.139 | 1.441 | 2.42 | 886.3 |
| B (`--features bench`, trace off) | 73,120.0 | 60.999 | 1.076 | 2.171 | 2.90 | 912.2 |
| C (`--features bench`, `cap=1024`) | 73,667.1 | 61.002 | 1.090 | 1.581 | 2.27 | 897.5 |
| D (`--features bench`, `cap=4096`) | 74,262.0 | 60.704 | 1.062 | 1.372 | 2.26 | 894.5 |
| E (`--features bench`, `--mutex-lock-sample-every 64`) | 73,592.4 | 61.099 | 1.066 | 1.494 | 2.30 | 894.9 |

| Paired Comparison | Throughput (wins) | CPU/put | P99 | P99.9 |
| --- | ---: | ---: | ---: | ---: |
| B − A (Bench build overhead) | -1.78% (1/5) | +8.33% | -6.36% | +31.81% |
| C − B (`cap=1024` trace) | -0.69% (2/5) | +0.34% | +1.25% | -17.35% |
| D − B (`cap=4096` trace) | +1.30% (4/5) | -0.47% | -3.70% | -36.81% |
| E − B (`--mutex-lock-sample-every 64`) | +0.65% (3/5) | +0.73% | -1.47% | -28.00% |

### `Async C32` (`wal_async_point`, 32 Tasks / 4 Tokio Threads)

| Arm | Throughput (ops/s) | CPU/put (µs) | P99 (ms) | P99.9 (ms) | Device QD | Write (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A (`--no-default-features`, unprofiled) | 76,954.9 | 51.225 | 1.282 | 1.548 | 4.32 | 869.3 |
| B (`--features bench`, trace off) | 76,253.6 | 55.222 | 1.267 | 2.078 | 3.28 | 874.4 |
| C (`--features bench`, `cap=1024`) | 76,377.6 | 55.290 | 1.232 | 1.761 | 3.20 | 873.3 |
| D (`--features bench`, `cap=4096`) | 76,643.6 | 55.166 | 1.231 | 1.805 | 3.87 | 872.8 |
| E (`--features bench`, `--mutex-lock-sample-every 64`) | 76,494.0 | 55.488 | 1.230 | 2.010 | 4.41 | 871.4 |

| Paired Comparison | Throughput (wins) | CPU/put | P99 | P99.9 |
| --- | ---: | ---: | ---: | ---: |
| B − A (Bench build overhead) | -0.91% (1/5) | +7.79% | -0.49% | +19.16% |
| C − B (`cap=1024` trace) | +0.16% (3/5) | -0.20% | -1.89% | -15.22% |
| D − B (`cap=4096` trace) | +0.23% (3/5) | +0.17% | -1.61% | -11.87% |
| E − B (`--mutex-lock-sample-every 64`) | +0.23% (4/5) | +0.33% | -2.94% | -27.99% |

## 2. Sequencer Handoff Timeline Trace (Exact Time Closure Verified 5/5 Reps)

All 20 traced runs satisfy `hold_wall_total_ns + gap_with_waiters_total_ns + gap_without_waiters_total_ns == trace_window_elapsed_ns` exactly.

| Metric (5-rep medians) | `Point32` C (`cap=1024`) | `Point32` D (`cap=4096`) | `Async C32` C (`cap=1024`) | `Async C32` D (`cap=4096`) |
| --- | ---: | ---: | ---: | ---: |
| `full_hold_wall` mean / p50 / p99 (µs) | 5.927 / 2.606 / 52.046 | 5.776 / 2.659 / 54.500 | 2.682 / 1.876 / 13.997 | 2.681 / 1.854 / 14.410 |
| `trace_record_wall` mean / p50 / p99 (µs) | 0.170 / 0.108 / 1.083 | 0.201 / 0.106 / 2.075 | 0.128 / 0.107 / 0.680 | 0.162 / 0.097 / 1.970 |
| Business hold (`full_hold - trace_record`, µs) | 5.757 | 5.574 | 2.544 | 2.530 |
| `gap_with_waiters` mean / p50 / p99 (µs) | 5.632 / 3.647 / 21.860 | 5.485 / 3.577 / 21.147 | 2.818 / 0.880 / 16.748 | 2.849 / 0.855 / 18.407 |
| `gap_idle` mean (µs) | 35.803 | 37.123 | 15.496 | 16.215 |
| **Hold Share** (`hold_wall_total / window`) | **44.90%** | **43.21%** | **21.46%** | **20.68%** |
| **Handoff Share** (`gap_with_waiters_total / window`) | **37.77%** | **37.99%** | **9.53%** | **10.03%** |
| **Idle Share** (`gap_without_waiters_total / window`) | **18.37%** | **17.98%** | **69.23%** | **69.22%** |
| `pending_waiters_on_release` mean / p50 / p99 | 9.76 / 10.0 / 22.0 | 9.27 / 9.0 / 22.0 | 0.59 / 0.0 / 3.0 | 0.60 / 0.0 / 3.0 |
| `pending_waiters_on_release` nonzero % | 93.75% | 93.70% | 43.95% | 44.60% |
| `owner_cpu_change_rate` | 99.80% | 99.71% | 92.19% | 92.24% |
| `trace_window_ops_per_sec` vs full-run TPS | 74,387 vs 73,667 | 74,194 vs 74,262 | 80,221 vs 76,378 | 77,225 vs 76,644 |

## 3. Arm E Mutex Diagnostics (`--mutex-lock-sample-every 64`, 5-Rep Medians)

### `Point32`

| Mutex | Acquisitions | Contended % | Wait Mean (µs) | Wait P99 UB (µs) | Hold Mean (µs) | Hold P99 UB (µs) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `resource_ledger` | 6,909 | 0.0% | 0.080 | 1.0 | 0.400 | 2.0 |
| `resource_ledger_admission` | 100,432 | 0.0% | 0.120 | 1.0 | 0.348 | 2.0 |
| `resource_ledger_retire` | 10,559 | 0.0% | 0.071 | 0.5 | 2.836 | 16.4 |
| `reservation_owner` | 7,341 | 11.1% | 0.402 | 16.4 | 1.166 | 8.2 |
| `reservation_owner_admission` | 100,000 | 3.0% | 0.218 | 4.1 | 1.203 | 8.2 |
| `reservation_owner_retire` | 10,559 | 4.8% | 0.131 | 2.0 | 3.570 | 16.4 |
| `v8_extent_state` | 126,076 | 1.9% | 0.107 | 1.0 | 0.239 | 2.0 |
| `v8_extent_preparation` | 432 | 0.0% | 0.110 | 0.5 | 752.782 | 1048.6 |
| `mvcc_publication` | 210,265 | 19.1% | 0.721 | 32.8 | 0.984 | 16.4 |
| `mvcc_sequencer` | 100,000 | 67.5% | 92.359 | 1048.6 | 9.336 | 65.5 |
| `v8_coordinator_state_admission` | 100,000 | 16.9% | 2.206 | 65.5 | 1.569 | 16.4 |
| `v8_frontier_allocator_admission` | 100,000 | 0.2% | 0.098 | 1.0 | 0.190 | 2.0 |
| `v8_ticket_resources_producer` | 105,484 | 3.6% | 0.143 | 2.0 | 0.458 | 4.1 |
| `v8_ticket_resources_retire` | 21,118 | 1.5% | 0.070 | 1.0 | 1.045 | 8.2 |
| `v8_data_submission` | 100,000 | 6.2% | 0.741 | 32.8 | 0.832 | 8.2 |

### `Async C32`

| Mutex | Acquisitions | Contended % | Wait Mean (µs) | Wait P99 UB (µs) | Hold Mean (µs) | Hold P99 UB (µs) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `resource_ledger` | 6,773 | 0.0% | 0.054 | 0.5 | 0.341 | 2.0 |
| `resource_ledger_admission` | 100,424 | 0.0% | 0.094 | 0.5 | 0.301 | 2.0 |
| `resource_ledger_retire` | 8,391 | 0.0% | 0.072 | 0.5 | 3.019 | 16.4 |
| `reservation_owner` | 7,197 | 7.5% | 0.218 | 8.2 | 1.010 | 8.2 |
| `reservation_owner_admission` | 100,000 | 2.1% | 0.139 | 2.0 | 1.057 | 8.2 |
| `reservation_owner_retire` | 8,391 | 3.8% | 0.090 | 2.0 | 3.774 | 32.8 |
| `v8_extent_state` | 127,562 | 1.9% | 0.096 | 1.0 | 0.223 | 2.0 |
| `v8_extent_preparation` | 424 | 0.0% | 0.127 | 0.3 | 852.197 | 1048.6 |
| `mvcc_sequencer` | 100,000 | 34.7% | 2.940 | 65.5 | 4.587 | 32.8 |
| `v8_coordinator_state_admission` | 100,000 | 8.2% | 0.242 | 4.1 | 1.151 | 8.2 |
| `v8_frontier_allocator_admission` | 100,000 | 0.2% | 0.077 | 0.5 | 0.168 | 2.0 |
| `v8_ticket_resources_producer` | 100,000 | 2.8% | 0.138 | 1.0 | 0.387 | 2.0 |
| `v8_ticket_resources_retire` | 16,782 | 1.1% | 0.061 | 0.5 | 1.000 | 8.2 |
| `v8_data_submission` | 100,000 | 5.2% | 0.534 | 16.4 | 0.716 | 8.2 |

## 4. Diagnostic Conclusions & Measurement Caveats

1. **`Point32` is Handoff + Hold limited (`~37.8%–38.0%` Handoff Share)**: With 32 OS threads, `pending_waiters_on_release` averages `9.3–9.8` (`93.7%` nonzero), `owner_cpu_change_rate` is `99.7%–99.8%`, and `gap_with_waiters` averages `5.49–5.63 µs` — nearly equal to business hold (`~5.57–5.76 µs`). This provides empirical evidence supporting **M3a Caller-led Batch Admission** prototyping.
2. **`Async C32` is `69.2%` Idle (`Handoff Share = 9.5%–10.0%`)**: With 32 async tasks on 4 Tokio worker threads, `pending_waiters_on_release` averages `0.59–0.60` (`p50 = 0.0`, `44%` nonzero), while Arm E still observes `34.7%` sequencer contention (`2.940 µs` mean wait). The high idle share indicates insufficient registered lock-waiter supply at `MvccSequencer` between bursts, without by itself proving Tokio thread scheduling is the sole cause — candidate causes include Tokio worker count, durable wait, MVCC publication, and `v8_native_preparation` permit limits. A dedicated Async supply diagnostic (sweeping Tokio worker threads `2/4/8/12` with per-thread CPU and WAL ready/inflight attribution) is tracked separately from `Point32` Batch Admission.
3. **`v8_extent_state` contention is negligible**: Only `1.9%` contention, `0.10–0.11 µs` mean wait, and `0.22–0.24 µs` mean hold across both workloads.
4. **Measurement caveats & outliers**:
   - `SequencerLockGuard::drop()` updates `last_unlock_instant` and `window_last_unlock` immediately before `drop(self.guard.take())`, so a few instructions still execute between `unlock_instant` and the actual mutex release.
   - `inter_acquire_mean_ns` includes the pre-window interval before `events[0]`, unlike the window-closed gap sums (`events[1..]`).
   - `trace_record_wall_ns` measures drop-side recording overhead and excludes acquire-side `pending_waiters` atomics and `sched_getcpu()`.
   - `pending_waiters` counts threads entering `lock()`, not whether those threads are OS-runnable; `owner_cpu_change_rate` measures cross-CPU handoff between adjacent lock owners rather than per-thread CPU migration, and does not directly quantify cache-line bounce cost.
   - In `Async C32` `cap=1024`, one rep had `trace_window_ops_per_sec` `+23.14%` above full-run throughput; `cap=4096` (where `Point32` window TPS differed from full-run TPS by `-0.02%` median) is recommended as the primary trace window size going forward.
   - `mutex_summary.csv` records 5-rep medians for Arm E rather than per-rep raw mutex rows.
