# RFC 034 U4.3b-2b: Owner-Level Batch Retirement — 120-Run GCP A/B (2026-12-08)

- **PR**: #668 (`perf/rfc-034-u4-3b-2b-owner-batch-retirement`)
- **Base (`main`)**: `91be01eb5d96871ad39f867ad54b958a244fb6a0` (binary SHA-256 `0cf76290815f49a43de351bebdd5d04342eab5c8fb2a428a459ca15de094f5e5`)
- **Head (PR #668, frozen)**: `5dc33b86828233fba74a7f9d1608c7ed76cf639e` (binary SHA-256 `48820694e03f7495a6940f2da185d4cc93f9bbbfbd8dc438cedf992d71766d43`)
- **Local Result Archive**: `u43b2b-ab-120.tar.gz` (`178,543` bytes, SHA-256 verified)
- **Result**: `complete: true`, `120/120` planned runs completed (`remote-exit.json`: `failed: false`, `runs_started: 120`)

---

## 1. Environment & Qualification

- **Instance**: GCP `c4-standard-16-lssd` (`walbench-u43b2b`), 16 vCPUs (`Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`, 8 cores × 2 threads, 1 NUMA node)
- **OS / Kernel**: Ubuntu 24.04.5 LTS, Linux `7.0.0-1021-gcp`
- **Storage**: 2 × 375 GiB Local NVMe SSDs (`nvme0n1`, `nvme1n1`) in RAID0 (`/dev/md127`, 512K chunk, ext4 mounted at `/mnt/gcp-wal-bench` with `rw,relatime,discard,stripe=256`)
- **I/O Configuration (all runs)**: `wal_format_version=8`, `wal_io_mode=parallel`, `v8_data_backend=worker`, `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `worker_fsync_mode=io_uring`, `wal_io_stable=true`

### Qualification Gate (Base Segment, `num=100,000`)

| Workload | Throughput (puts/s) | CPU/put (μs) | Syncs | `wal_io_stable` |
| --- | ---: | ---: | ---: | --- |
| `qual-w16` | 51,426.7 | 55.09 | 11,825 | `true` |
| `qual-w32` | 65,319.2 | 72.80 | 9,114 | `true` |

---

## 2. Experiment Design & Arm Flags

5 interleaved repetitions (rotated arm order per repetition) × 4 workloads × 6 arms = **120 runs** (`num=100,000`, `value_size=1024`, `compaction=none`, `wal=true`, `latency_sample_every=10`).

### Per-Arm Durability Driver Flags (from `run-metadata.json`)

| Arm | Build | `worker_durability_state_mode` | `worker_coalesce_mode` | `worker_fsync_mode` | `worker_critical_path_enabled` | `mutex_lock_sample_every` |
| --- | --- | --- | --- | --- | --- | ---: |
| `u4_3b2b_base_segment` (`Seg Base`) | Base | `coordinator` | `dynamic` | `io_uring` | `false` | `null` |
| `u4_3b2b_head_segment` (`Seg Head`) | Head | `coordinator` | `dynamic` | `io_uring` | `false` | `null` |
| `u4_3b2b_base_short` (`Short Base`) | Base | `worker_local` | `short` | `io_uring` | `false` | `null` |
| `u4_3b2b_head_short` (`Short Head`) | Head | `worker_local` | `short` | `io_uring` | `false` | `null` |
| `u4_3b2b_base_short_diag` (`Diag Base`) | Base | `worker_local` | `short` | `io_uring` | `true` | `16` |
| `u4_3b2b_head_short_diag` (`Diag Head`) | Head | `worker_local` | `short` | `io_uring` | `true` | `16` |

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
| `w8-point` | `Seg Base` | 33,678.9 | 47.85 | 0.212 | 0.395 | 0.709 | 1.577 | 12,986 | 7.70 | 228.0 |
| `w8-point` | `Seg Head` | 33,242.6 | 48.08 | 0.211 | 0.437 | 0.764 | 1.325 | 13,005 | 7.69 | 231.0 |
| `w8-point` | `Short Base` | 33,408.2 | 38.96 | 0.197 | 0.462 | 0.801 | 1.215 | 24,515 | 4.08 | 121.9 |
| `w8-point` | `Short Head` | 33,456.1 | 39.10 | 0.197 | 0.506 | 0.903 | 1.416 | 24,575 | 4.07 | 122.2 |
| `w8-point` | `Diag Base` | 31,498.5 | 40.54 | 0.200 | 0.516 | 0.921 | 1.393 | 24,703 | 4.05 | 128.3 |
| `w8-point` | `Diag Head` | 33,423.6 | 39.80 | 0.198 | 0.489 | 0.877 | 1.246 | 24,738 | 4.04 | 120.8 |
| `w16-point` | `Seg Base` | 54,129.1 | 55.16 | 0.256 | 0.578 | 0.794 | 1.610 | 11,926 | 8.39 | 154.9 |
| `w16-point` | `Seg Head` | 54,020.9 | 55.73 | 0.254 | 0.582 | 0.803 | 1.341 | 11,868 | 8.43 | 155.5 |
| `w16-point` | `Short Base` | 51,804.5 | 46.90 | 0.255 | 0.678 | 0.919 | 1.574 | 14,683 | 6.81 | 132.1 |
| `w16-point` | `Short Head` | 52,030.3 | 47.25 | 0.256 | 0.683 | 0.932 | 1.558 | 14,888 | 6.72 | 129.0 |
| `w16-point` | `Diag Base` | 49,767.8 | 48.07 | 0.263 | 0.694 | 0.957 | 1.462 | 14,666 | 6.82 | 137.2 |
| `w16-point` | `Diag Head` | 50,398.4 | 48.50 | 0.262 | 0.685 | 0.942 | 1.647 | 14,874 | 6.72 | 133.8 |
| `w16-batch16` | `Seg Base` | 413,070.9 | 7.63 | 0.594 | 0.880 | 1.206 | 1.337 | 555 | 180.18 | 432.5 |
| `w16-batch16` | `Seg Head` | 411,525.8 | 7.57 | 0.593 | 0.895 | 1.242 | 1.439 | 567 | 176.37 | 428.6 |
| `w16-batch16` | `Short Base` | 438,938.5 | 6.88 | 0.523 | 0.907 | 1.608 | 2.021 | 896 | 111.61 | 256.3 |
| `w16-batch16` | `Short Head` | 461,025.4 | 6.80 | 0.512 | 0.844 | 1.037 | 1.111 | 886 | 112.87 | 243.4 |
| `w16-batch16` | `Diag Base` | 449,812.4 | 6.86 | 0.523 | 0.874 | 1.319 | 1.440 | 885 | 112.99 | 251.2 |
| `w16-batch16` | `Diag Head` | 455,420.3 | 6.88 | 0.521 | 0.789 | 1.047 | 1.285 | 890 | 112.36 | 248.7 |
| `w10-mixed_p8_b2` | `Seg Base` | 107,231.7 | 15.98 | 0.362 | 0.598 | 0.815 | 1.914 | 2,875 | 34.78 | 325.2 |
| `w10-mixed_p8_b2` | `Seg Head` | 107,839.8 | 15.80 | 0.357 | 0.641 | 0.861 | 1.556 | 2,832 | 35.31 | 327.4 |
| `w10-mixed_p8_b2` | `Short Base` | 104,870.1 | 13.92 | 0.352 | 0.658 | 0.917 | 1.302 | 5,328 | 18.77 | 179.0 |
| `w10-mixed_p8_b2` | `Short Head` | 103,910.2 | 14.06 | 0.350 | 0.685 | 0.960 | 1.784 | 5,361 | 18.65 | 179.6 |
| `w10-mixed_p8_b2` | `Diag Base` | 99,837.6 | 14.24 | 0.358 | 0.700 | 1.022 | 1.365 | 5,358 | 18.66 | 186.0 |
| `w10-mixed_p8_b2` | `Diag Head` | 103,832.5 | 14.34 | 0.353 | 0.684 | 1.001 | 1.862 | 5,356 | 18.67 | 179.8 |

---

## 4. Paired Comparisons (`X vs Y`, Median % & `wins/5`)

| Workload | Comparison | Throughput | CPU/put | P50 | P95 | P99 | P99.9 | Sync Interval |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w8-point` | `Seg Head vs Base` | -1.41% (1/5) | +0.47% (1/5) | -0.61% (4/5)* | +9.59% (1/5) | +8.68% (1/5) | +10.70% (2/5) | +1.53% (1/5) |
| `w8-point` | `Short Head vs Base` | +0.62% (3/5) | -0.75% (3/5) | +0.34% (2/5) | +6.16% (2/5) | +12.64% (2/5) | +26.70% (1/5) | -0.51% (3/5) |
| `w8-point` | `Diag Head vs Base` | +3.74% (3/5) | -0.30% (4/5) | -1.89% (3/5) | -3.27% (4/5) | -3.47% (4/5) | +4.54% (2/5) | -3.72% (3/5) |
| `w8-point` | `Head Short vs Seg` | +1.29% (4/5) | **-18.52%** (5/5) | **-6.37%** (5/5) | +9.21% (1/5) | +14.02% (1/5) | -2.93% (3/5) | **-47.88%** (5/5) |
| `w16-point` | `Seg Head vs Base` | -1.04% (2/5) | +0.93% (2/5) | +0.23% (2/5) | -0.06% (3/5)* | +1.23% (1/5) | -23.65% (3/5) | +1.25% (2/5) |
| `w16-point` | `Short Head vs Base` | +1.17% (3/5) | +0.79% (0/5) | +0.07% (2/5) | -1.32% (3/5) | -1.82% (3/5) | -1.03% (3/5) | -1.93% (3/5) |
| `w16-point` | `Diag Head vs Base` | +1.44% (4/5) | +0.80% (1/5) | -1.07% (4/5) | -0.50% (3/5) | **-1.17%** (5/5) | +7.33% (1/5) | -2.41% (4/5) |
| `w16-point` | `Head Short vs Seg` | -4.48% (0/5) | **-14.67%** (5/5) | +1.30% (2/5) | +16.33% (0/5) | +11.61% (0/5) | +17.38% (2/5) | **-16.36%** (5/5) |
| `w16-batch16` | `Seg Head vs Base` | +1.04% (3/5) | **-0.22%** (5/5)* | -0.16% (4/5) | +3.01% (2/5) | -7.27% (3/5) | -4.05% (3/5) | -5.04% (4/5) |
| `w16-batch16` | `Short Head vs Base` | +0.85% (3/5) | -1.13% (4/5) | -0.93% (3/5) | +0.54% (2/5) | -31.35% (4/5) | **-30.01%** (5/5) | -0.40% (4/5) |
| `w16-batch16` | `Diag Head vs Base` | +1.14% (4/5) | +0.60% (1/5) | +0.01% (2/5) | -8.50% (4/5) | -21.37% (4/5) | -11.15% (4/5) | -1.01% (4/5) |
| `w16-batch16` | `Head Short vs Seg` | **+10.27%** (5/5) | **-10.20%** (5/5) | **-9.44%** (5/5) | +0.12% (2/5) | -15.06% (4/5) | -22.80% (4/5) | **-40.40%** (5/5) |
| `w10-mixed_p8_b2` | `Seg Head vs Base` | +1.55% (4/5) | -1.16% (4/5) | -0.17% (3/5)* | +7.19% (2/5) | +5.09% (1/5) | +4.91% (2/5) | +2.15% (2/5) |
| `w10-mixed_p8_b2` | `Short Head vs Base` | +1.53% (3/5) | +0.57% (2/5) | -1.44% (3/5) | +2.25% (2/5) | +2.29% (2/5) | +12.90% (1/5) | -1.18% (3/5) |
| `w10-mixed_p8_b2` | `Diag Head vs Base` | -2.10% (1/5) | +0.65% (2/5) | +1.96% (2/5) | +5.97% (2/5) | +6.13% (2/5) | +0.17% (2/5) | +2.19% (1/5) |
| `w10-mixed_p8_b2` | `Head Short vs Seg` | -3.57% (1/5) | **-11.69%** (5/5) | -0.42% (3/5) | +7.40% (1/5) | +9.67% (0/5) | -9.29% (3/5) | **-45.39%** (5/5) |

*\*Precision notes*: `w8-point` `Seg Head vs Base` P50 raw wins = `4/5` (displayed `3/5`); `w16-point` `Seg Head vs Base` P95 raw wins = `3/5` (displayed `2/5`); `w16-batch16` `Seg Head vs Base` CPU/put raw wins = `5/5` (displayed `4/5`); `w10-mixed_p8_b2` `Seg Head vs Base` P50 raw wins = `3/5` (displayed `2/5`).

---

## 5. Mixed Workload (`w10-mixed_p8_b2`) Split Metrics

### Split Medians (5 Repetitions)

| Arm | Point Ops | Point Rate (ops/s) | Point P50 (ms) | Point P95 (ms) | Point P99 (ms) | Batch Entries | Batch Rate (entries/s) | Batch P50 (ms) | Batch P95 (ms) | Batch P99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Seg Base` | 20,452 | 21,968.6 | 0.361 | 0.575 | 0.802 | 79,548 | 85,263.2 | 0.370 | 0.632 | 0.840 |
| `Seg Head` | 20,397 | 22,000.4 | 0.356 | 0.637 | 0.860 | 79,603 | 85,839.4 | 0.360 | 0.655 | 0.883 |
| `Short Base` | 21,141 | 22,170.6 | 0.350 | 0.647 | 0.916 | 78,859 | 82,718.5 | 0.357 | 0.720 | 0.961 |
| `Short Head` | 21,141 | 21,967.6 | 0.348 | 0.681 | 0.952 | 78,859 | 82,012.3 | 0.360 | 0.685 | 0.960 |
| `Diag Base` | 21,142 | 21,229.5 | 0.355 | 0.689 | 1.008 | 78,858 | 78,746.7 | 0.370 | 0.775 | 1.044 |
| `Diag Head` | 21,072 | 21,863.0 | 0.350 | 0.658 | 1.001 | 78,928 | 81,969.5 | 0.366 | 0.728 | 0.962 |

### Split Paired Comparisons (`X vs Y`, Median % & `wins/5`)

| Comparison | Point Rate | Point P50 | Point P95 | Point P99 | Batch Rate | Batch P50 | Batch P95 | Batch P99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Seg Head vs Base` | +1.27% (4/5) | +0.69% (2/5) | +8.35% (2/5) | +4.34% (1/5) | +1.62% (4/5) | **-3.35%** (5/5) | +0.10% (2/5) | +9.49% (2/5) |
| `Short Head vs Base` | +1.32% (3/5) | -1.26% (3/5) | +1.64% (2/5) | +0.19% (2/5) | +1.59% (3/5) | -1.08% (3/5) | -6.75% (3/5) | -1.25% (3/5) |
| `Diag Head vs Base` | -2.50% (1/5) | +1.71% (2/5) | +5.93% (2/5) | +6.61% (2/5) | -2.00% (1/5) | +0.49% (2/5) | +5.78% (2/5) | +0.73% (2/5) |
| `Head Short vs Seg` | +0.32% (3/5) | -0.71% (3/5) | +8.42% (1/5) | +10.58% (0/5) | -4.46% (0/5) | +1.41% (1/5) | +6.58% (0/5) | +8.06% (0/5) |

*Methodology note*: With `num=100,000` and `latency_sample_every=10`, Batch yields `493–499` samples per run (Point yields `2,039–2,133`), and Point/Batch threads contend on a shared atomic entry quota.

---

## 6. Diagnostic Breakdown (`Diag Base` vs `Diag Head`)

Diagnostic arms enabled `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1` and `--mutex-lock-sample-every 16` (all 40 diagnostic runs verified non-zero counts).

### Worker Critical Path Publication Breakdown (Per-Sync Average μs, 5-Rep Medians)

| Workload | Arm | `publish_total` | `publish_retire_resources` | `publish_retire_guards` | `publish_mark_durable` | `publish_coordinator_lock_wait` | `publish_coordinator_state_update` | `publish_coordinator_wake` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w8-point` | `Diag Base` | 12.21 | 4.84 | 0.47 | 0.06 | 0.56 | 1.41 | 2.87 |
| `w8-point` | `Diag Head` | **11.82 (-2.93%, 5/5)** | **4.43 (-8.58%, 5/5)** | 0.47 (+0.94%, 2/5) | 0.06 | 0.59 | 1.43 | 2.88 |
| `w16-point` | `Diag Base` | 16.41 | 7.89 | 1.13 | 0.07 | 0.67 | 1.38 | 3.42 |
| `w16-point` | `Diag Head` | **15.17 (-8.54%, 5/5)** | **6.60 (-15.91%, 5/5)** | **1.11 (-2.16%, 5/5)** | 0.07 | 0.72 | 1.41 | 3.32 |
| `w16-batch16` | `Diag Base` | 17.78 | 6.81 | 1.69 | 0.07 | 1.32 | 2.02 | 3.70 |
| `w16-batch16` | `Diag Head` | **16.59 (-6.49%, 5/5)** | **5.81 (-14.77%, 5/5)** | 1.66 (-1.07%, 3/5) | 0.07 | 1.39 | 1.87 | 3.69 |
| `w10-mixed_p8_b2` | `Diag Base` | 12.47 | 5.07 | 0.57 | 0.06 | 0.49 | 1.35 | 3.06 |
| `w10-mixed_p8_b2` | `Diag Head` | **11.95 (-3.80%, 5/5)** | **4.45 (-11.28%, 5/5)** | 0.57 (-1.25%, 3/5) | 0.06 | 0.51 | 1.35 | 2.99 |

### Mutex Lock Diagnostics (`ReservationOwner` & `ResourceLedger`, 5-Rep Medians)

| Workload | Arm | `ReservationOwner` Acq (Paired Δ) | `ReservationOwner` Contended (est.) | `ReservationOwner` Wait (ms) | `ReservationOwner` Hold (ms) | `ResourceLedger` Acq (Paired Δ) | `ResourceLedger` Wait (ms) | `ResourceLedger` Hold (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w8-point` | `Diag Base` | 324,199 | 8,850 | 34.29 | 298.90 | 324,199 | 28.92 | 110.36 |
| `w8-point` | `Diag Head` | **248,968 (-23.21%, 5/5)** | 8,226 | 72.82 | 245.47 | **248,968 (-23.21%, 5/5)** | 22.42 | 118.64 |
| `w16-point` | `Diag Base` | 314,200 | 19,813 | 52.27 | 326.37 | 314,200 | 29.54 | 110.89 |
| `w16-point` | `Diag Head` | **229,284 (-27.03%, 5/5)** | 14,568 | 52.55 | 269.16 | **229,284 (-27.03%, 5/5)** | 24.28 | 118.98 |
| `w16-batch16` | `Diag Base` | 25,918 | 1,624 | 6.72 | 18.35 | 32,174 | 3.01 | 9.59 |
| `w16-batch16` | `Diag Head` | **20,532 (-20.74%, 5/5)** | 1,529 | 7.40 | 13.28 | **26,788 (-16.71%, 5/5)** | 2.46 | 9.55 |
| `w10-mixed_p8_b2` | `Diag Base` | 88,394 | 2,914 | 17.77 | 72.89 | 93,323 | 7.81 | 29.29 |
| `w10-mixed_p8_b2` | `Diag Head` | **67,545 (-23.52%, 5/5)** | 2,387 | 14.23 | 61.47 | **72,478 (-22.28%, 5/5)** | 6.35 | 30.34 |

### Instrumentation & Retirement Path Note

- **Fast-path vs Pinned-fallback counts**: On `Seg Base` and `Seg Head` across all 4 workloads (`20/20` runs each), `retire_durable_pinned_fallback_count` is `0` across every run, and `retire_durable_fast_path_count` covers all retired batch reservations (`100,000` on `w8-point` and `w16-point`, `6,256` on `w16-batch16`, and `25,324–25,465` on `w10-mixed_p8_b2`). On `worker_local` (`Short` / `Diag`), `WalV8WorkerDurabilityHandler::finish_publish` invokes `retire_frontier_resources_from(..., sample=false, ...)`, so `retire_durable_fast_path_count` and `retire_durable_pinned_fallback_count` read `0`, and flush-batch counts are not separately instrumented.
- **Per-acquisition hold-time tradeoff**: Dividing median total hold time by median acquisition count across all instrumented call sites yields an approximate per-lock hold increase on `Diag Head vs Base`: `ReservationOwner` rises from `0.92 → 0.99 μs` (`w8-point`) and `1.04 → 1.17 μs` (`w16-point`), and `ResourceLedger` rises from `0.34 → 0.48 μs` (`w8-point`) and `0.35 → 0.52 μs` (`w16-point`), with `ReservationOwner` total wait rising on `w8-point` (`34.29 → 72.82 ms`). (These are aggregate-median ratios rather than independently sampled per-lock distributions.)

---

## 7. Key Findings & Conclusions

1. **Owner-level batch retirement cuts lock acquisitions as predicted and consistently reduces `publish_retire_resources` across every workload**:
   - `ReservationOwner` acquisitions drop by **-20.74% to -27.03% (5/5)** and `ResourceLedger` acquisitions drop by **-16.71% to -27.03% (5/5)** across all four workloads, closely matching the pre-run group-size estimate (`~20.7%–27.1%`).
   - `publish_retire_resources` drops **5/5** on every workload: `-8.58%` (`4.84 → 4.43 μs`) on `w8-point`, `-15.91%` (`7.89 → 6.60 μs`) on `w16-point`, `-14.77%` (`6.81 → 5.81 μs`) on `w16-batch16`, and `-11.28%` (`5.07 → 4.45 μs`) on `w10-mixed_p8_b2`. `publish_total` also drops **5/5** on every workload (`-2.93%` to `-8.54%`).
   - However, `publish_retire_resources` (`4.43–6.60 μs`) did not reach the suggested `≤3–4 μs` target: because `ReservationOwner` / `ResourceLedger` acquisition counts aggregate all call sites (including producer admission and other non-retirement paths), the remaining `~73%–79%` of total acquisitions cannot be attributed directly to retirement. Instead, while batching eliminated `20.7%–27.0%` of total lock acquisitions and waiter notifications, per-lock critical sections lengthened because batch retirement still updates per-reservation `HashMap` entries and global resource accounting inside the lock, limiting `publish_retire_resources` savings to `-8.58%`–`-15.91%`.
2. **End-to-end throughput and CPU/put are largely neutral, with a `w8-point` tail-latency regression signal**:
   - Across unprofiled `Seg` and `Short` (`Head vs Base`), throughput changes stay within `-1.41%` to `+1.55%` and CPU/put within `-1.16%` to `+0.93%`.
   - **`w8-point` tail-latency risk**: Both `Short Head vs Base` (`P99 +12.64% (2/5)`, `P99.9 +26.70% (1/5)`) and `Seg Head vs Base` (`P95 +9.59% (1/5)`, `P99 +8.68% (1/5)`) show elevated tail latency on `w8-point`, coinciding with longer per-lock critical sections and higher `ReservationOwner` wait (`34.29 → 72.82 ms`).
   - On `w16-batch16`, `Seg Head vs Base` shows `P99 -7.27% (3/5)` and `P99.9 -4.05% (3/5)` (the #666 elevated tail-latency risk did not reproduce), while `Short Head vs Base` improves `P99 -31.35% (4/5)` and `P99.9 -30.01% (5/5)`.
3. **Production Default & Next Step**: Close U4.3b Resource Retirement optimization, keep `Segment` as the production default and `Short` as the bench-only Native Async candidate baseline, merge PR #668, and move next to **U4.6 Global Allocator / Admission Critical Path** diagnostics to investigate producer-side serialization and shared-lock contention.
