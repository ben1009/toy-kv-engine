# RFC 034: Short Coalesce Policy — 75-Run GCP Verification (2026-12-08)

- **PR**: #665 (`bench/rfc-034-short-coalesce-policy`)
- **Base / Commit**: `46de5e234cacc2317e074720c995216d95a67c5a` (built on merged PR #664 `75706ac362290fce895b651b96687932fcca9ae4`)
- **Binary SHA-256**: `27258e87e1026ca5ac1eb97052c1931026937c2aa10606bc73ba5714bdb9b999`
- **Local Result Archive**: `short75-coalesce-75.tar.gz` (`68,089` bytes, SHA-256 `cc20ae5c34aa22a3791c1f243559e12dab1f41607a84df2c8ef01376d29fcdcd`)
- **Result**: `complete: true`, `75/75` planned runs completed (`remote-exit.json`: `failed: false`, `runs_started: 75`)

---

## 1. Environment & Qualification

- **Instance**: GCP VM (`walbench-short75`), 16 vCPUs (`Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`, 8 cores × 2 threads, 1 NUMA node)
- **OS / Kernel**: Ubuntu 24.04.5 LTS, Linux `7.0.0-1021-gcp`
- **Storage**: 2 × 375 GiB Local NVMe SSDs (`nvme0n1`, `nvme1n1`) in RAID0 (`/dev/md127`, 512K chunk, ext4 mounted at `/mnt/gcp-wal-bench` with `rw,relatime,discard,stripe=256`)
- **I/O Configuration (all runs)**: `wal_format_version=8`, `wal_io_mode=parallel`, `v8_data_backend=worker`, `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `worker_fsync_mode=io_uring`, `worker_critical_path_enabled=false`, `wal_io_stable=true`

### Qualification Gate (Baseline `w16` / `w32`)

| Workload | Throughput (puts/s) | CPU/put (μs) | Syncs | `wal_io_stable` |
| --- | ---: | ---: | ---: | --- |
| `qual-w16` | 46,204.2 | 54.83 | 11,684 | `true` |
| `qual-w32` | 67,538.9 | 71.22 | 9,144 | `true` |

---

## 2. Experiment Design & Arm Flags

5 interleaved repetitions × 5 workloads × 3 arms = **75 runs** (`num=100,000`, `value_size=1024`, `compaction=none`, `wal=true`, `latency_sample_every=10`).

### Per-Arm Durability Driver Flags (from `run-metadata.json`)

| Arm | `worker_durability_state_mode` | `worker_coalesce_mode` | `coalesce_ready_target` | `coalesce_target_policy` | `worker_fsync_mode` | `worker_critical_path_enabled` |
| --- | --- | --- | ---: | --- | --- | --- |
| **A: `short75_wl_dynamic`** (`Dynamic`) | `worker_local` | `dynamic` | `8` | `point_only` | `io_uring` | `false` |
| **B: `short75_wl_short`** (`Short`) | `worker_local` | `short` | `8` | `point_only` | `io_uring` | `false` |
| **C: `short75_segment`** (`Segment`) | `coordinator` | `dynamic` | `8` | `point_only` | `io_uring` | `false` |

`Short` (`WalV8WorkerCoalesceMode::Short`) uses a single atomic read of `admitted_ticket_end` and `has_outstanding_batch_tickets_atomic()` in the scheduler's `Idle` branch to select a fixed coalescing deadline without lengthening on late arrivals:
- No more admitted tickets → `0 μs`
- Point only (`!has_batch`) → `10 μs` (with `PointOnly(8)` ready target active)
- Outstanding batch ticket (`has_batch`) → `25 μs` (with `PointOnly(8)` ready target disabled)

### Workloads

- `w8-point`: 8 concurrent point writer threads
- `w16-point`: 16 concurrent point writer threads
- `w32-point`: 32 concurrent point writer threads
- `w16-batch16`: 16 concurrent writer threads, `batch_size=16`
- `w10-mixed_p8_b2`: `wal_mixed_point_batch` with 8 point threads + 2 batch threads (`batch_size=16`), recording both aggregate metrics and split `mixed_wal` (`point_latency`, `batch_latency`) metrics

### Metric Definitions

- **Sync Interval**: Average wall-clock interval between sync completions (`measured_duration / sync_count`, i.e. `1e6 * (ops / puts_per_second) / sync_count` in μs).
- **`Puts/Sync`**: Average operations committed per sync (`ops / sync_count`). Must be evaluated jointly with **Sync Interval** and tail latency (**P99** / **P99.9**) rather than in isolation, because waiting longer increases `Puts/Sync` while stretching `Sync Interval` and potentially hurting throughput.
- **Paired Percentages**: All comparisons `X vs Y` are reported as the median across the 5 interleaved repetitions of `(X - Y) / Y`, followed by `(raw_wins/5)`.

---

## 3. Per-Workload Medians (5 Repetitions)

| Workload | Arm | Throughput (puts/s) | CPU/put (μs) | P50 (ms) | P95 (ms) | P99 (ms) | P99.9 (ms) | Syncs | Puts/Sync | Sync Interval (μs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w8-point` | `Dynamic` | 28,334.7 | 40.51 | 0.219 | 0.608 | 1.009 | 1.766 | 14,451 | 6.92 | 244.2 |
| `w8-point` | `Short` | 29,924.8 | 38.02 | 0.197 | 0.626 | 1.069 | 1.576 | 24,312 | 4.11 | 137.1 |
| `w8-point` | `Segment` | 32,239.5 | 46.85 | 0.209 | 0.492 | 0.787 | 1.565 | 13,005 | 7.69 | 238.8 |
| `w16-point` | `Dynamic` | 47,728.1 | 46.35 | 0.264 | 0.703 | 1.068 | 2.029 | 12,727 | 7.86 | 165.0 |
| `w16-point` | `Short` | 47,287.6 | 46.39 | 0.262 | 0.736 | 1.100 | 1.775 | 14,587 | 6.86 | 145.0 |
| `w16-point` | `Segment` | 51,212.9 | 54.06 | 0.257 | 0.627 | 0.854 | 1.821 | 11,820 | 8.46 | 165.2 |
| `w32-point` | `Dynamic` | 68,786.3 | 63.05 | 0.400 | 0.905 | 1.190 | 1.846 | 9,122 | 10.96 | 158.3 |
| `w32-point` | `Short` | 69,822.5 | 62.29 | 0.387 | 0.931 | 1.196 | 1.948 | 10,441 | 9.58 | 137.5 |
| `w32-point` | `Segment` | 68,677.8 | 70.57 | 0.409 | 0.884 | 1.185 | 2.029 | 9,002 | 11.11 | 161.7 |
| `w16-batch16` | `Dynamic` | 398,442.5 | 7.15 | 0.605 | 0.877 | 1.249 | 1.446 | 434 | 230.41 | 581.0 |
| `w16-batch16` | `Short` | 442,488.3 | 6.85 | 0.539 | 0.984 | 1.447 | 1.537 | 896 | 111.61 | 251.8 |
| `w16-batch16` | `Segment` | 422,890.2 | 7.52 | 0.558 | 0.928 | 1.959 | 2.172 | 606 | 165.02 | 382.3 |
| `w10-mixed_p8_b2` | `Dynamic` | 88,921.1 | 13.86 | 0.370 | 0.930 | 1.172 | 1.902 | 3,341 | 29.93 | 338.8 |
| `w10-mixed_p8_b2` | `Short` | 89,517.9 | 13.63 | 0.363 | 0.936 | 1.284 | 2.005 | 5,345 | 18.71 | 207.8 |
| `w10-mixed_p8_b2` | `Segment` | 105,603.7 | 15.43 | 0.350 | 0.630 | 0.865 | 1.697 | 2,826 | 35.39 | 329.7 |

---

## 4. Paired Comparisons (`X vs Y`, Median % & `wins/5`)

| Workload | Comparison | Throughput | CPU/put | P50 | P99 | P99.9 | Puts/Sync | Sync Interval |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w8-point` | `Short vs Dynamic` | **+5.10%** (4/5) | **-6.14%** (5/5) | **-10.47%** (5/5) | +12.15% (2/5) | -8.27% (3/5) | -40.38% (0/5) | **-42.88%** (5/5) |
| `w8-point` | `Short vs Segment` | -7.36% (0/5) | **-18.43%** (5/5) | **-5.16%** (5/5) | +27.60% (0/5) | -1.07% (3/5) | -46.43% (0/5) | **-42.45%** (5/5) |
| `w8-point` | `Dynamic vs Segment` | -12.28% (0/5) | **-13.16%** (5/5) | +5.12% (0/5) | +17.76% (0/5) | +6.81% (2/5) | -10.07% (0/5) | +2.52% (1/5) |
| `w16-point` | `Short vs Dynamic` | -1.83% (2/5) | -0.83% (3/5) | -0.48% (3/5) | +7.60% (2/5) | -5.38% (4/5) | -12.28% (0/5) | **-10.60%** (5/5) |
| `w16-point` | `Short vs Segment` | -4.97% (0/5) | **-13.95%** (5/5) | +2.24% (2/5) | +7.01% (1/5) | -7.94% (3/5) | -19.14% (0/5) | **-15.09%** (5/5) |
| `w16-point` | `Dynamic vs Segment` | -6.75% (1/5) | **-13.23%** (5/5) | +2.24% (0/5) | +19.69% (1/5) | +16.80% (2/5) | -7.57% (0/5) | -0.88% (3/5) |
| `w32-point` | `Short vs Dynamic` | **+1.28%** (3/5) | **-1.27%** (5/5) | **-3.02%** (4/5) | +2.91% (2/5) | -10.80% (3/5) | -12.61% (0/5) | **-12.65%** (5/5) |
| `w32-point` | `Short vs Segment` | **+1.08%** (4/5) | **-12.15%** (5/5) | **-5.60%** (5/5) | -0.50% (3/5) | -7.09% (3/5) | -13.73% (0/5) | **-14.97%** (5/5) |
| `w32-point` | `Dynamic vs Segment` | -0.18% (2/5) | **-10.39%** (5/5) | -2.37% (5/5) | -3.74% (4/5) | -3.21% (3/5) | -1.32% (0/5) | -0.83% (4/5) |
| `w16-batch16` | `Short vs Dynamic` | **+9.67%** (4/5) | **-5.29%** (5/5) | **-10.58%** (4/5) | +23.34% (2/5) | +10.28% (2/5) | -51.56% (0/5) | **-55.12%** (5/5) |
| `w16-batch16` | `Short vs Segment` | **+2.57%** (4/5) | **-10.09%** (5/5) | -6.23% (3/5) | **-24.02%** (4/5) | **-20.69%** (4/5) | -32.37% (0/5) | **-29.35%** (5/5) |
| `w16-batch16` | `Dynamic vs Segment` | -6.57% (0/5) | -4.42% (5/5) | +9.15% (0/5) | -36.21% (3/5) | -22.54% (3/5) | +39.95% (5/5) | +49.64% (0/5) |
| `w10-mixed_p8_b2` | `Short vs Dynamic` | -0.18% (2/5) | **-1.65%** (5/5) | **-3.51%** (5/5) | +2.81% (1/5) | -1.76% (3/5) | -37.55% (0/5) | **-36.76%** (5/5) |
| `w10-mixed_p8_b2` | `Short vs Segment` | -15.23% (0/5) | **-11.48%** (5/5) | +2.50% (1/5) | +31.77% (0/5) | +31.87% (1/5) | -47.21% (0/5) | **-38.94%** (5/5) |
| `w10-mixed_p8_b2` | `Dynamic vs Segment` | -13.52% (0/5) | **-10.31%** (5/5) | +7.39% (0/5) | +29.48% (0/5) | +18.87% (1/5) | -15.34% (0/5) | +2.76% (2/5) |

---

## 5. Mixed Workload (`w10-mixed_p8_b2`) Split Metrics

### Split Medians (5 Repetitions)

| Arm | Point Ops | Point Rate (ops/s) | Point P50 (ms) | Point P95 (ms) | Point P99 (ms) | Point P99.9 (ms) | Batch Entries | Batch Rate (entries/s) | Batch P50 (ms) | Batch P95 (ms) | Batch P99 (ms) | Batch P99.9 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Dynamic` | 20,390 | 18,131.0 | 0.368 | 0.942 | 1.168 | 1.900 | 79,610 | 70,790.1 | 0.374 | 0.900 | 1.200 | 1.926 |
| `Short` | 21,150 | 18,954.5 | 0.361 | 0.936 | 1.260 | 2.002 | 78,850 | 70,563.4 | 0.374 | 0.958 | 1.274 | 1.993 |
| `Segment` | 20,400 | 21,538.9 | 0.349 | 0.627 | 0.861 | 1.697 | 79,600 | 84,064.8 | 0.355 | 0.688 | 0.941 | 1.761 |

### Split Paired Comparisons (`X vs Y`, Median % & `wins/5`)

| Comparison | Point Rate | Point P50 | Point P95 | Point P99 | Point P99.9 | Batch Rate | Batch P50 | Batch P95 | Batch P99 | Batch P99.9 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Short vs Dynamic` | **+3.50%** (4/5) | **-4.17%** (5/5) | -0.64% (3/5) | +2.30% (1/5) | +5.36% (2/5) | -1.12% (2/5) | -2.57% (4/5)* | +4.08% (2/5) | +2.67% (2/5) | -1.81% (3/5) |
| `Short vs Segment` | -12.00% (0/5) | +2.05% (1/5) | +35.59% (0/5) | +37.65% (0/5) | +60.41% (1/5) | -16.06% (0/5) | +5.32% (1/5) | +35.01% (0/5) | +22.54% (0/5) | +16.95% (2/5) |
| `Dynamic vs Segment` | -13.71% (0/5) | +7.15% (0/5) | +35.56% (0/5) | +34.56% (0/5) | +18.87% (1/5) | -13.48% (0/5) | +7.20% (0/5) | +29.71% (0/5) | +21.58% (0/5) | -6.25% (3/5) |

*\*Precision note*: On repetition 1 of `Short vs Dynamic`, Batch P50 is `0.373533 ms` vs `0.374056 ms` (raw win `4/5`, both round to `0.374 ms` at 3 decimals so displayed comparison is `3/5` with 1 tie).

**Methodology caveats**:
1. **P99.9 sample size**: With `num=100,000` and `latency_sample_every=10`, Batch requests yield only `493–499` latency samples per run (Point yields `2,039–2,122`), so Batch P99.9 sits near the sample maximum and should not be treated as a stable tail-latency indicator.
2. **Closed-loop shared quota**: Point and Batch threads contend on a single shared atomic counter for total entries (`num=100,000`), so the fixed `8:2` thread split models a closed-loop contending workload rather than a strictly fixed Point/Batch request ratio (actual Point vs Batch counts vary slightly across arms).

---

## 6. Key Findings & Conclusions

1. **`Short` reproduces fixed-budget gains over `Dynamic` without a sweep or new locks**:
   - **`w8-point`**: `+5.10%` throughput (`4/5`), `-6.14%` CPU/put (`5/5`), `-10.47%` P50 (`5/5`), `-42.88%` Sync Interval (`5/5`).
   - **`w32-point`**: `+1.28%` throughput (`3/5`) over `Dynamic` and **`+1.08%` (`4/5`) over `Segment`** (`-12.15%` CPU/put, `-5.60%` P50, `-0.50%` P99).
   - **`w16-batch16`**: **`+9.67%` (`4/5`) over `Dynamic`** (`-10.58%` P50, `-55.12%` Sync Interval) and **`+2.57%` (`4/5`) over `Segment`** (`-10.09%` CPU/put, **`-24.02%` P99**, **`-20.69%` P99.9**).
   - **`w16-point`** shows a slight throughput regression vs `Dynamic` (`-1.83%`, `2/5`) while keeping lower Sync Interval (`-10.60%`, `5/5`) and P99.9 (`-5.38%`, `4/5`).
2. **Mixed workload (`w10-mixed_p8_b2`) isolates the remaining gap vs `Segment`**:
   - Relative to `Dynamic`, `Short` lifts Point throughput (`+3.50%`, `4/5`) and cuts Point P50 (`-4.17%`, `5/5`) with only `+2.30%` Point P99 and `-1.12%` Batch rate.
   - However, **both** `WorkerLocal` arms (`Dynamic` `-13.52% (0/5)`, `Short` `-15.23% (0/5)`) still trail `Segment` (`105,603.7 puts/s`) under mixed traffic, with elevated Point P99 (`+34.56%` / `+37.65%`) and Batch P99 (`+21.58%` / `+22.54%`) vs `Segment`.
3. **Next Step**: Keep `Segment` as the production default and `Short` as the bench-only Native Async candidate baseline; proceed to **U4.3b-2 (Resource Retirement)** to reduce the remaining per-sync publication overhead before revisiting mixed/point-vs-segment gaps.
