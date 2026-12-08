# RFC 034 U4.3b-2a: Off-lock Reservation Retirement — 120-Run GCP A/B (2026-12-08)

- **PR**: #666 (`perf/rfc-034-u4-3b-2a-off-lock-reservation-retirement`)
- **Base (`main`)**: `ae412e7f6d13e5d00f54aeb051712d3155ef793c` (binary SHA-256 `98d717d305b72066a00485ce63d9a34be2f182ed92ba2f0b6ebdc54fcac0cb46`)
- **Head (PR #666)**: `91f3f8cf364d36eec6d0d2cfb4d90f15bdf85741` (binary SHA-256 `5590b93e0db16a0263a7384f49f0cc0e22747f16e4b5695337ac4e4fb71cc84f`)
- **Local Result Archive**: `u43b2a-ab-120.tar.gz` (`174,886` bytes, SHA-256 verified)
- **Result**: `complete: true`, `120/120` planned runs completed (`remote-exit.json`: `failed: false`, `runs_started: 120`)

---

## 1. Environment & Qualification

- **Instance**: GCP `c4-standard-16-lssd` (`walbench-u43b2a`), 16 vCPUs (`Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`, 8 cores × 2 threads, 1 NUMA node)
- **OS / Kernel**: Ubuntu 24.04.5 LTS, Linux `7.0.0-1021-gcp`
- **Storage**: 2 × 375 GiB Local NVMe SSDs (`nvme0n1`, `nvme1n1`) in RAID0 (`/dev/md127`, 512K chunk, ext4 mounted at `/mnt/gcp-wal-bench` with `rw,relatime,discard,stripe=256`)
- **I/O Configuration (all runs)**: `wal_format_version=8`, `wal_io_mode=parallel`, `v8_data_backend=worker`, `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `worker_fsync_mode=io_uring`, `wal_io_stable=true`

### Qualification Gate (Base Segment, `num=100,000`)

| Workload | Throughput (puts/s) | CPU/put (μs) | Syncs | `wal_io_stable` |
| --- | ---: | ---: | ---: | --- |
| `qual-w16` | 50,255.2 | 54.58 | 11,809 | `true` |
| `qual-w32` | 65,785.2 | 72.94 | 9,143 | `true` |

---

## 2. Experiment Design & Arm Flags

5 interleaved repetitions (rotated arm order per repetition) × 4 workloads × 6 arms = **120 runs** (`num=100,000`, `value_size=1024`, `compaction=none`, `wal=true`, `latency_sample_every=10`).

### Per-Arm Durability Driver Flags (from `run-metadata.json`)

| Arm | Build | `worker_durability_state_mode` | `worker_coalesce_mode` | `worker_fsync_mode` | `worker_critical_path_enabled` | `mutex_lock_sample_every` |
| --- | --- | --- | --- | --- | --- | ---: |
| `u4_3b2a_base_segment` (`Seg Base`) | Base | `coordinator` | `dynamic` | `io_uring` | `false` | `null` |
| `u4_3b2a_head_segment` (`Seg Head`) | Head | `coordinator` | `dynamic` | `io_uring` | `false` | `null` |
| `u4_3b2a_base_short` (`Short Base`) | Base | `worker_local` | `short` | `io_uring` | `false` | `null` |
| `u4_3b2a_head_short` (`Short Head`) | Head | `worker_local` | `short` | `io_uring` | `false` | `null` |
| `u4_3b2a_base_short_diag` (`Diag Base`) | Base | `worker_local` | `short` | `io_uring` | `true` | `16` |
| `u4_3b2a_head_short_diag` (`Diag Head`) | Head | `worker_local` | `short` | `io_uring` | `true` | `16` |

### Workloads & Metric Definitions

- `w8-point`: 8 concurrent point threads
- `w16-point`: 16 concurrent point threads
- `w16-batch16`: 16 concurrent batch threads (`batch_size=16`)
- `w10-mixed_p8_b2`: `wal_mixed_point_batch` (8 point + 2 batch16 threads sharing `num=100,000` atomic entry quota)
- **Sync Interval**: Average wall-clock interval between sync completions (`1e6 * (ops / puts_per_second) / sync_count` in μs).
- **`Puts/Sync`**: Evaluated jointly with **Sync Interval** and tail latency (**P95** / **P99** / **P99.9**).
- **Paired Percentages**: All `X vs Y` comparisons report the median across 5 interleaved repetitions of `(X - Y) / Y`, followed by `(raw_wins/5)`.

---

## 3. Per-Workload Medians (5 Repetitions)

| Workload | Arm | Throughput (puts/s) | CPU/put (μs) | P50 (ms) | P95 (ms) | P99 (ms) | P99.9 (ms) | Syncs | Puts/Sync | Sync Interval (μs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w8-point` | `Seg Base` | 33,827.7 | 47.71 | 0.208 | 0.413 | 0.733 | 1.323 | 12,998 | 7.69 | 227.5 |
| `w8-point` | `Seg Head` | 33,694.3 | 47.73 | 0.209 | 0.414 | 0.722 | 1.408 | 13,068 | 7.65 | 227.1 |
| `w8-point` | `Short Base` | 32,793.1 | 39.38 | 0.198 | 0.483 | 0.818 | 1.400 | 24,469 | 4.09 | 125.4 |
| `w8-point` | `Short Head` | 33,590.0 | 39.15 | 0.196 | 0.476 | 0.818 | 1.202 | 24,478 | 4.09 | 121.9 |
| `w8-point` | `Diag Base` | 33,735.1 | 39.75 | 0.195 | 0.472 | 0.829 | 1.210 | 24,753 | 4.04 | 119.4 |
| `w8-point` | `Diag Head` | 33,650.0 | 40.01 | 0.197 | 0.470 | 0.825 | 1.396 | 24,713 | 4.05 | 120.0 |
| `w16-point` | `Seg Base` | 53,942.5 | 55.21 | 0.251 | 0.590 | 0.808 | 1.954 | 11,852 | 8.44 | 156.3 |
| `w16-point` | `Seg Head` | 54,864.5 | 54.98 | 0.249 | 0.582 | 0.800 | 2.126 | 11,881 | 8.42 | 153.4 |
| `w16-point` | `Short Base` | 52,239.3 | 47.69 | 0.253 | 0.687 | 0.892 | 1.806 | 14,810 | 6.75 | 128.7 |
| `w16-point` | `Short Head` | 52,676.0 | 46.45 | 0.251 | 0.671 | 0.889 | 1.506 | 14,719 | 6.79 | 128.6 |
| `w16-point` | `Diag Base` | 50,215.8 | 48.99 | 0.261 | 0.702 | 0.966 | 1.294 | 14,747 | 6.78 | 134.9 |
| `w16-point` | `Diag Head` | 51,442.8 | 48.39 | 0.257 | 0.681 | 0.898 | 1.274 | 14,653 | 6.82 | 132.7 |
| `w16-batch16` | `Seg Base` | 412,436.3 | 7.64 | 0.603 | 0.927 | 1.332 | 1.401 | 577 | 173.31 | 423.7 |
| `w16-batch16` | `Seg Head` | 418,850.6 | 7.61 | 0.578 | 0.922 | 1.812 | 1.996 | 576 | 173.61 | 421.1 |
| `w16-batch16` | `Short Base` | 440,035.7 | 6.80 | 0.537 | 0.944 | 1.721 | 1.863 | 892 | 112.11 | 254.8 |
| `w16-batch16` | `Short Head` | 451,748.3 | 6.90 | 0.521 | 0.819 | 0.946 | 1.048 | 897 | 111.48 | 245.5 |
| `w16-batch16` | `Diag Base` | 436,237.3 | 6.89 | 0.540 | 0.905 | 1.138 | 1.293 | 888 | 112.61 | 255.8 |
| `w16-batch16` | `Diag Head` | 452,658.6 | 6.96 | 0.525 | 0.841 | 1.089 | 1.200 | 893 | 111.98 | 248.5 |
| `w10-mixed_p8_b2` | `Seg Base` | 109,209.4 | 15.94 | 0.356 | 0.551 | 0.822 | 1.489 | 2,863 | 34.93 | 320.7 |
| `w10-mixed_p8_b2` | `Seg Head` | 109,398.0 | 15.82 | 0.359 | 0.533 | 0.839 | 1.681 | 2,878 | 34.75 | 320.0 |
| `w10-mixed_p8_b2` | `Short Base` | 106,671.0 | 14.19 | 0.344 | 0.655 | 0.976 | 1.659 | 5,330 | 18.76 | 176.2 |
| `w10-mixed_p8_b2` | `Short Head` | 107,997.0 | 13.97 | 0.341 | 0.632 | 0.861 | 1.309 | 5,345 | 18.71 | 173.8 |
| `w10-mixed_p8_b2` | `Diag Base` | 105,178.5 | 14.37 | 0.349 | 0.623 | 0.891 | 1.407 | 5,355 | 18.67 | 177.1 |
| `w10-mixed_p8_b2` | `Diag Head` | 105,623.8 | 14.44 | 0.352 | 0.638 | 0.910 | 1.783 | 5,372 | 18.62 | 177.8 |

---

## 4. Paired Comparisons (`X vs Y`, Median % & `wins/5`)

| Workload | Comparison | Throughput | CPU/put | P50 | P95 | P99 | P99.9 | Sync Interval |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w8-point` | `Seg Head vs Base` | -0.50% (2/5) | -0.09% (3/5) | +0.57% (2/5) | +1.71% (2/5)* | +1.24% (2/5) | +6.43% (1/5) | +0.23% (2/5) |
| `w8-point` | `Short Head vs Base` | +2.94% (3/5) | -1.25% (3/5) | +0.22% (2/5) | -2.77% (4/5) | -1.27% (4/5) | -6.29% (3/5) | -2.74% (3/5) |
| `w8-point` | `Diag Head vs Base` | -0.88% (2/5) | +0.57% (2/5) | +0.11% (1/5) | -3.50% (3/5) | -0.68% (3/5) | +14.20% (2/5) | +0.44% (2/5) |
| `w8-point` | `Head Short vs Seg` | +1.29% (3/5) | **-18.22%** (5/5) | **-7.12%** (5/5) | +11.65% (1/5) | +10.51% (1/5) | -10.16% (3/5) | **-47.34%** (5/5) |
| `w16-point` | `Seg Head vs Base` | +0.62% (3/5) | -0.46% (3/5) | -0.74% (4/5) | -1.65% (3/5) | -1.66% (3/5) | +7.31% (1/5) | -0.86% (3/5) |
| `w16-point` | `Short Head vs Base` | -0.24% (2/5) | -2.30% (4/5) | -0.18% (3/5) | -0.74% (3/5) | -0.28% (3/5) | -9.83% (3/5) | +0.56% (2/5) |
| `w16-point` | `Diag Head vs Base` | +1.13% (4/5) | -0.11% (3/5) | **-1.35%** (5/5) | -0.30% (3/5) | +0.03% (2/5) | -3.48% (3/5) | -0.38% (4/5) |
| `w16-point` | `Head Short vs Seg` | -3.99% (0/5) | **-15.76%** (5/5) | +0.80% (2/5) | +15.39% (0/5) | +11.07% (1/5) | -29.19% (4/5) | **-15.75%** (5/5) |
| `w16-batch16` | `Seg Head vs Base` | +0.62% (3/5) | -2.14% (4/5) | -1.58% (4/5) | -2.88% (3/5) | +36.09% (1/5) | +42.48% (1/5) | +0.25% (2/5) |
| `w16-batch16` | `Short Head vs Base` | **+3.41%** (5/5) | -0.29% (3/5) | -2.44% (4/5) | -14.31% (4/5) | **-28.37%** (5/5) | -37.09% (4/5) | **-3.63%** (5/5) |
| `w16-batch16` | `Diag Head vs Base` | **+3.76%** (5/5) | -0.02% (3/5) | **-2.63%** (5/5) | -2.19% (4/5) | -21.36% (3/5) | -25.27% (3/5) | -3.30% (4/5) |
| `w16-batch16` | `Head Short vs Seg` | **+8.52%** (5/5) | **-9.30%** (5/5) | -9.32% (4/5) | **-9.84%** (5/5) | -41.77% (4/5) | -46.45% (4/5) | **-39.94%** (5/5) |
| `w10-mixed_p8_b2` | `Seg Head vs Base` | +0.24% (3/5) | -0.35% (3/5) | +1.23% (1/5) | -1.22% (4/5) | -1.74% (4/5) | +23.97% (1/5) | -0.22% (3/5) |
| `w10-mixed_p8_b2` | `Short Head vs Base` | +1.06% (3/5) | -0.97% (3/5) | -1.04% (3/5) | -4.05% (3/5) | +1.09% (2/5) | -16.61% (4/5) | -0.80% (4/5) |
| `w10-mixed_p8_b2` | `Diag Head vs Base` | -0.70% (2/5) | +0.47% (1/5) | +1.04% (2/5) | +2.76% (1/5) | +2.14% (1/5) | +15.35% (2/5) | -0.32% (3/5) |
| `w10-mixed_p8_b2` | `Head Short vs Seg` | -1.28% (2/5) | **-11.09%** (5/5) | -2.91% (4/5) | +14.93% (0/5) | +10.33% (1/5) | -32.17% (4/5) | **-45.79%** (5/5) |

*\*Precision note*: `w8-point` `Seg Head vs Base` P95 raw wins = `2/5`, displayed at 3 decimals = `1/5` (1 tie).

---

## 5. Mixed Workload (`w10-mixed_p8_b2`) Split Metrics

### Split Medians (5 Repetitions)

| Arm | Point Ops | Point Rate (ops/s) | Point P50 (ms) | Point P95 (ms) | Point P99 (ms) | Batch Entries | Batch Rate (entries/s) | Batch P50 (ms) | Batch P95 (ms) | Batch P99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Seg Base` | 20,440 | 22,299.5 | 0.354 | 0.541 | 0.817 | 79,560 | 86,913.2 | 0.362 | 0.579 | 0.822 |
| `Seg Head` | 20,400 | 22,309.9 | 0.358 | 0.530 | 0.821 | 79,600 | 87,091.7 | 0.361 | 0.559 | 0.854 |
| `Short Base` | 21,185 | 22,637.1 | 0.341 | 0.628 | 0.927 | 78,815 | 84,022.6 | 0.355 | 0.687 | 1.047 |
| `Short Head` | 21,165 | 22,742.0 | 0.339 | 0.621 | 0.846 | 78,835 | 85,255.0 | 0.354 | 0.659 | 0.997 |
| `Diag Base` | 21,131 | 22,227.1 | 0.347 | 0.617 | 0.890 | 78,869 | 83,032.1 | 0.357 | 0.650 | 0.884 |
| `Diag Head` | 21,088 | 22,273.9 | 0.350 | 0.633 | 0.897 | 78,912 | 83,349.9 | 0.357 | 0.667 | 0.951 |

### Split Paired Comparisons (`X vs Y`, Median % & `wins/5`)

| Comparison | Point Rate | Point P50 | Point P95 | Point P99 | Batch Rate | Batch P50 | Batch P95 | Batch P99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Seg Head vs Base` | +0.05% (3/5) | +1.47% (1/5) | -3.56% (4/5) | -2.14% (4/5) | +0.29% (3/5) | +0.74% (2/5) | +1.80% (2/5) | -1.98% (3/5) |
| `Short Head vs Base` | +0.41% (4/5) | -0.75% (3/5) | -0.76% (3/5) | +2.65% (2/5) | +1.03% (3/5) | -0.15% (3/5) | -11.26% (4/5) | -0.90% (3/5) |
| `Diag Head vs Base` | -0.23% (2/5) | +1.02% (2/5) | +2.12% (1/5) | +0.70% (2/5) | -0.82% (2/5) | -0.46% (3/5) | +1.05% (1/5) | +14.92% (1/5) |
| `Head Short vs Seg` | +1.95% (3/5) | -3.55% (4/5) | +14.58% (0/5) | +13.28% (1/5) | -2.11% (1/5) | -0.74% (3/5) | +11.64% (1/5) | +1.53% (1/5) |

*Methodology note*: With `num=100,000` and `latency_sample_every=10`, Batch yields `492–499` samples per run (Point yields `2,042–2,135`), and Point/Batch threads contend on a shared atomic entry quota.

---

## 6. Diagnostic Breakdown (`Diag Base` vs `Diag Head`)

Diagnostic arms enabled `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1` and `--mutex-lock-sample-every 16` (all 40 diagnostic runs verified non-zero counts).

### Worker Critical Path Publication Breakdown (Per-Sync Average μs, 5-Rep Medians)

| Workload | Arm | `publish_total` | `publish_retire_resources` | `publish_retire_guards` | `publish_mark_durable` | `publish_coordinator_lock_wait` | `publish_coordinator_state_update` | `publish_coordinator_wake` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w8-point` | `Diag Base` | 12.25 | 4.89 | 0.56 | 0.06 | 0.58 | 1.47 | 2.76 |
| `w8-point` | `Diag Head` | 12.30 (+0.44%, 2/5) | 4.80 (-0.34%, 4/5) | **0.48 (-13.43%, 5/5)** | 0.06 | 0.60 | 1.48 | 2.92 |
| `w16-point` | `Diag Base` | 16.95 | 8.25 | 1.80 | 0.06 | 0.53 | 1.36 | 3.34 |
| `w16-point` | `Diag Head` | 16.60 (-3.15%, 4/5) | 8.19 (-1.14%, 4/5) | **1.14 (-36.29%, 5/5)** | 0.06 | 0.71 | 1.41 | 3.34 |
| `w16-batch16` | `Diag Base` | 18.06 | 6.91 | 2.03 | 0.07 | 1.43 | 2.12 | 3.69 |
| `w16-batch16` | `Diag Head` | 17.77 (-0.46%, 4/5) | 6.89 (+2.32%, 2/5) | **1.68 (-18.17%, 5/5)** | 0.07 | 1.13 | 2.09 | 3.79 |
| `w10-mixed_p8_b2` | `Diag Base` | 12.46 | 5.01 | 0.75 | 0.06 | 0.49 | 1.40 | 2.96 |
| `w10-mixed_p8_b2` | `Diag Head` | 12.41 (-0.22%, 3/5) | 5.03 (+1.10%, 0/5) | **0.58 (-22.09%, 5/5)** | 0.06 | 0.50 | 1.42 | 2.88 |

### Mutex Lock Diagnostics (`ReservationOwner` & `ResourceLedger`, 5-Rep Medians)

| Workload | Arm | `ReservationOwner` Acq | `ReservationOwner` Contended (est.) | `ReservationOwner` Wait (ms) | `ReservationOwner` Hold (ms) | `ResourceLedger` Acq | `ResourceLedger` Wait (ms) | `ResourceLedger` Hold (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w8-point` | `Diag Base` | 324,254 | 8,801 | 46.86 | 295.70 | 324,254 | 29.43 | 111.83 |
| `w8-point` | `Diag Head` | 324,227 | 8,769 | 37.38 | 292.29 | 324,227 | 28.06 | 110.72 |
| `w16-point` | `Diag Base` | 314,260 | 16,405 | 75.11 | 327.79 | 314,260 | 30.47 | 110.79 |
| `w16-point` | `Diag Head` | 314,165 | 20,232 | 56.98 | 341.25 | 314,165 | 30.30 | 116.29 |
| `w16-batch16` | `Diag Base` | 25,913 | 1,754 | 5.15 | 17.57 | 32,169 | 3.26 | 9.19 |
| `w16-batch16` | `Diag Head` | 25,916 | 1,752 | 7.52 | 17.98 | 32,172 | 3.06 | 8.95 |
| `w10-mixed_p8_b2` | `Diag Base` | 88,358 | 2,481 | 9.24 | 73.10 | 93,288 | 7.94 | 28.83 |
| `w10-mixed_p8_b2` | `Diag Head` | 88,207 | 2,691 | 10.41 | 79.64 | 93,139 | 7.65 | 30.49 |

*Instrumentation limitation*: `ticket_resources` internal lock-hold time (`lock_hold_wall_ns` / `lock_hold_cpu_ns`) is not collected on Worker-local because `WalV8WorkerDurabilityHandler::finish_publish` calls `retire_frontier_resources_from(..., sample=false, ...)` and `ticket_resources` is not a `MutexLockKind` in `mutex_diagnostics.rs`.

---

## 7. Key Findings & Conclusions

1. **`Short` improves `Batch16` while `Segment` `Batch16` shows an unconfirmed tail-latency risk**:
   - `Segment` (`Head vs Base`) is throughput-neutral across all 4 workloads (`-0.50%` to `+0.62%`), **however** `w16-batch16` `Seg Head vs Base` shows elevated tail latency (`P99 +36.09% (1/5)`, `P99.9 +42.48% (1/5)`). Because Batch latency sample counts are limited (`1/10` sampling on `6,250` batch requests per run), treat this as an **unconfirmed production-default tail-latency risk** to re-verify in the next A/B rather than claiming zero regressions.
   - `Short` (`Head vs Base`) improves **`w16-batch16`** across all 5 repetitions (`+3.41% (5/5)` unprofiled, `+3.76% (5/5)` diag; **`-28.37%` P99 (5/5)**, `-37.09%` P99.9) and beats `Head Segment` by **`+8.52% (5/5)`** (`-9.30%` CPU/put, `-9.84%` P95).
   - `Short` (`Head vs Base`) is neutral-to-slightly-positive on `w8-point` (`+2.94% (3/5)`), `w16-point` (`-0.24% (2/5)`, `-2.30%` CPU/put), and `w10-mixed_p8_b2` (`+1.06% (3/5)`). Note that the smaller `Head Short vs Seg` gap on `w10-mixed_p8_b2` (`-1.28% (2/5)` vs `-15.23%` in #665) reflects host/run baseline differences (`Short Base` `106,671.0 puts/s` was already close to `Seg Base` `109,209.4 puts/s`), whereas the same-VM A/B gain from #666 is `+1.06% (3/5)`.
2. **Diagnostics confirm why `publish_retire_resources` did not shrink yet — and show `publish_retire_guards` improvement consistent with reduced lock contention**:
   - Total instrumented `ReservationOwner` and `ResourceLedger` acquisitions across all call sites remain unchanged (`~324k` on `w8-point`, `~314k` on `w16-point`, `~88k–93k` on `w10-mixed_p8_b2`), and `publish_retire_resources` stays at `4.80–8.19 μs/sync` because retirement still acquires `Owner` + `Ledger` once per ticket.
   - **`publish_retire_guards` drops by `13.43%`–`36.29%` (`5/5` across all 4 workloads)**. This observation is **consistent with** reduced `ticket_resources` lock contention after moving `retire_durable` off-lock, though causality is not directly proven because `ticket_resources` lock hold/wait is not instrumented.
3. **Next Step**: Keep `Segment` as the production default and `Short` as the bench-only Native Async candidate baseline; merge PR #666 (`U4.3b-2a`) after CI and proceed to **U4.3b-2b (Owner-level Batch Retirement)** (`retire_durable_batch()` / `finish_durable_batches()` on the same-owner consolidated fast path), re-checking `Segment` `Batch16` tail latency in the next GCP A/B.
