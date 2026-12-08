# RFC 034 Point Group Formation: 140-run Cross-Workload Universality GCP report (2026-12-08)

Follow-up to the [50-run Coalesce Budget Sweep GCP report](rfc-034-point-group-formation-coalesce-50-gcp-20261208.md), evaluating `Dynamic`, `10us`, and `25us` (`Worker-local io_uring`) against `Segment` across all 7 workloads (`Point w=1, 8, 16, 32, 64`, `Async C32`, and `Batch16 w=16`) on merged `main`.

## Provenance and Environment

- **Source commit (`main`, PR #663 merged)**: `ecb22817e869eb577668e98d957ea4a7eeb2d2e3` (`write-perf` SHA-256: `2b6251f5eb492f1e9f2587a20952451bbe64b9366d11c7066e8fc27d9fbd3571`, `--features bench`)
- **Local raw archive**: `bench-results/gcp-wal-gf140-coalesce-20261208/gf140-coalesce-140.tar.gz` (105,528 bytes), SHA-256 `d69e5bba86bb557fef5019c7efde39b83b10d072f0c6b6f23d1870c5ddaf634a`. The transferred archive checksum passed `sha256sum -c` verification against `bench-results/gcp-wal-gf140-coalesce-20261208/gf140-coalesce-140.tar.gz.sha256`, and both the archive and checksum metadata are retained locally.
- **GCP VM & Storage**: `c4-standard-16-lssd` (`us-central1-b`, 16 vCPUs, `Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`), image `ubuntu-2404-noble-amd64-v20261205` (Ubuntu 24.04.5 LTS, kernel `7.0.0-1021-gcp`), `50 GB hyperdisk-balanced` boot disk, data volume on 2 x 375 GiB NVMe Local SSDs in RAID0 `/dev/md127` (512K chunk, `ext4`, `mount -o discard`).
- **Observed I/O and coalescing metadata (all 140 runs)**: `wal_io_stable=true`, `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `worker_fsync_mode=io_uring`, `worker_critical_path_enabled=false`, `coalesce_ready_target=8`, `coalesce_target_policy=point_only`. Per-arm durability driver and coalescing modes (verified in `wal_io_start`):
  - `A`: `gf140_wl_dynamic` (`worker_durability_enabled=true`, `dedicated_durability_driver_enabled=false`, `worker_durability_state_mode=worker_local`, `worker_coalesce_mode=dynamic`)
  - `B`: `gf140_wl_10us` (`worker_durability_enabled=true`, `dedicated_durability_driver_enabled=false`, `worker_durability_state_mode=worker_local`, `worker_coalesce_mode=10us`)
  - `C`: `gf140_wl_25us` (`worker_durability_enabled=true`, `dedicated_durability_driver_enabled=false`, `worker_durability_state_mode=worker_local`, `worker_coalesce_mode=25us`)
  - `D`: `gf140_segment` (`dedicated_durability_driver_enabled=true`, `worker_durability_enabled=false`, `worker_durability_state_mode=coordinator`, `worker_coalesce_mode=dynamic`)

## 1. SSD qualification gate

`Segment`, unprofiled, `num=100,000`:

| Workload | puts/s | CPU/put (us) | Syncs | wal_io_stable |
|---|---:|---:|---:|---|
| Point w=16 | 55,067.9 | 56.95 | 11,982 | true |
| Point w=32 | 59,205.0 | 72.71 | 9,008 | true |

Both qualification workloads passed (`Point w=16 >= 45,000`, `Point w=32 >= 58,000`, `wal_io_stable=true`).

## 2. Benchmark plan and verification

Suite `v8-point-group-formation-universality-140`: **7 workloads (`Point w=1`, `Point w=8`, `Point w=16`, `Point w=32`, `Point w=64`, `Async C32`, `Batch16 w=16`) x 4 arms (`A: Dynamic`, `B: 10us`, `C: 25us`, `D: Segment`) x 5 counterbalanced repetitions = 140 planned runs** (`num=100,000`, `value_size=1024`, `target_sst_size=2147483648`, `compaction=none`, `latency_sample_every=10`, `--wal --pitr --pitr-format v8 --wal-io-mode parallel`; `Point` uses `wal_concurrent --threads 1/8/16/32/64`; `Async C32` uses `wal_async_point --threads 32 --tokio-threads 2`; `Batch16 w=16` uses `wal_batch_concurrent --threads 16 --wal-batch-size 16`).

Pre-teardown verification passed locally: `summary.json` reports `complete=true` with `runs_planned=140`, `runs_started=140`, and `runs_completed=140`; `remote-exit.json` reports `failed=false` and `runs_started=140`; and all 140 planned run IDs in `benchmark-plan.json` have a valid `result.json` (`exit_code=0`, `wal_io_stable=true`, `params.threads` matching `1/8/16/32/64/32/16`, `params.batch_size=16` for `Batch16 w=16`, `worker_coalesce_mode` matching the arm's expected setting, `coalesce_ready_target=8`, and `coalesce_target_policy=point_only`) and matching `run-metadata.json`.

## 3. Median throughput, CPU/put, latency, and sync metrics

| Workload | Arm | puts/s | CPU/put (us) | P50 (ms) | P95 (ms) | P99 (ms) | P99.9 (ms) | Syncs | Puts/Sync | Sync Interval (us) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Point w=1 | A Dynamic | 6,703.0 | 71.20 | 0.142 | 0.162 | 0.441 | 0.953 | 100,000 | 1.00 | 149.2 |
| Point w=1 | B 10us | 6,654.0 | 71.36 | 0.142 | 0.163 | 0.481 | 0.912 | 100,000 | 1.00 | 150.3 |
| Point w=1 | C 25us | 6,645.2 | **70.88** | 0.143 | 0.163 | 0.450 | 0.957 | 100,000 | 1.00 | 150.5 |
| Point w=1 | D Segment | **7,384.2** | 77.14 | **0.130** | **0.148** | **0.394** | **0.692** | 100,000 | 1.00 | **135.4** |
| Point w=8 | A Dynamic | 32,077.9 | 40.95 | 0.218 | 0.430 | 0.697 | 1.170 | 14,119 | 7.08 | 221.1 |
| Point w=8 | B 10us | 35,198.6 | **38.99** | **0.189** | 0.441 | 0.790 | 1.161 | 24,487 | 4.08 | **115.9** |
| Point w=8 | C 25us | 34,362.1 | 39.95 | 0.199 | 0.421 | 0.691 | **1.062** | 22,922 | 4.36 | 126.6 |
| Point w=8 | D Segment | **35,333.2** | 48.07 | 0.204 | **0.369** | **0.642** | 1.254 | 13,013 | 7.68 | 218.2 |
| Point w=16 | A Dynamic | 52,929.9 | 47.98 | 0.257 | 0.633 | 0.830 | 1.822 | 12,879 | 7.76 | 146.8 |
| Point w=16 | B 10us | 54,510.4 | 47.23 | 0.247 | 0.653 | 0.861 | 1.254 | 14,860 | 6.73 | **123.3** |
| Point w=16 | C 25us | 53,582.5 | **47.07** | 0.249 | 0.646 | 0.853 | 1.507 | 13,923 | 7.18 | 133.7 |
| Point w=16 | D Segment | **55,813.1** | 55.08 | **0.246** | **0.566** | **0.783** | **1.180** | 11,894 | 8.41 | 150.7 |
| Point w=32 | A Dynamic | **68,094.5** | 64.15 | 0.405 | 0.922 | 1.206 | 2.043 | 9,219 | 10.85 | 159.3 |
| Point w=32 | B 10us | 67,906.2 | **63.45** | **0.400** | 0.961 | 1.243 | 2.379 | 10,689 | 9.36 | **137.6** |
| Point w=32 | C 25us | 67,846.9 | 63.90 | 0.405 | 0.941 | 1.201 | 1.856 | 9,947 | 10.05 | 148.2 |
| Point w=32 | D Segment | 67,334.3 | 71.88 | 0.420 | **0.904** | **1.181** | **1.847** | 9,108 | 10.98 | 163.1 |
| Point w=64 | A Dynamic | 64,264.7 | 64.82 | 0.868 | **2.130** | **2.988** | **4.326** | 9,781 | 10.22 | 158.6 |
| Point w=64 | B 10us | **64,745.2** | **63.99** | **0.861** | 2.203 | 3.141 | 5.017 | 11,723 | 8.53 | **132.0** |
| Point w=64 | C 25us | 64,565.9 | 64.33 | 0.869 | 2.161 | 3.101 | 4.805 | 10,762 | 9.29 | 143.9 |
| Point w=64 | D Segment | 63,232.5 | 71.95 | 0.903 | 2.183 | 3.104 | 5.078 | 9,666 | 10.35 | 163.3 |
| Async C32 | A Dynamic | 76,540.8 | 47.27 | 0.339 | **0.860** | 1.154 | 1.838 | 7,879 | 12.69 | 165.7 |
| Async C32 | B 10us | 76,427.6 | **47.23** | 0.342 | 0.864 | **1.140** | **1.682** | 8,378 | 11.94 | **156.3** |
| Async C32 | C 25us | 76,553.8 | 47.35 | 0.338 | 0.869 | **1.140** | 1.917 | 8,143 | 12.28 | 160.3 |
| Async C32 | D Segment | **77,936.1** | 50.33 | **0.336** | 0.952 | 1.273 | 1.979 | 8,188 | 12.21 | 156.7 |
| Batch16 w=16 | A Dynamic | 399,200.4 | 7.26 | 0.613 | **0.798** | 1.363 | 1.452 | 420 | 238.10 | 589.2 |
| Batch16 w=16 | B 10us | 443,435.5 | 6.95 | 0.540 | 0.841 | 1.136 | 1.185 | 936 | 106.84 | **239.1** |
| Batch16 w=16 | C 25us | **453,626.7** | **6.85** | **0.528** | 0.826 | **0.990** | **1.146** | 904 | 110.62 | 244.3 |
| Batch16 w=16 | D Segment | 428,983.0 | 7.60 | 0.571 | 0.839 | 1.301 | 1.470 | 591 | 169.20 | 392.4 |

## 4. Paired per-repetition medians (`wins/5`)

Higher is better for Throughput and Puts/Sync; lower is better for CPU/put, P50, P99, P99.9, and Sync Interval.

| Workload | Comparison | Throughput | CPU/put | P50 Latency | P99 Latency | P99.9 Latency | Puts/Sync | Sync Interval |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Point w=1 | 10us vs Dyn | -0.25% (1/5) | +0.21% (2/5) | -0.30% (3/5) | +11.70% (2/5) | -2.53% (4/5) | +0.00% (0/5) | +0.25% (1/5) |
| Point w=1 | 25us vs Dyn | +0.08% (3/5) | +0.23% (2/5) | -0.31% (3/5) | +1.45% (1/5) | +0.42% (2/5) | +0.00% (0/5) | -0.08% (3/5) |
| Point w=1 | 10us vs Seg | -9.86% (0/5) | -7.37% (4/5) | +10.35% (0/5) | +25.64% (1/5) | +25.00% (0/5) | +0.00% (0/5) | +10.94% (0/5) |
| Point w=1 | 25us vs Seg | -9.98% (0/5) | -7.30% (4/5) | +11.15% (0/5) | +12.54% (1/5) | +29.09% (0/5) | +0.00% (0/5) | +11.08% (0/5) |
| Point w=1 | Dyn vs Seg | -9.98% (0/5) | -7.51% (5/5) | +9.58% (0/5) | +14.34% (1/5) | +27.09% (0/5) | +0.00% (0/5) | +11.08% (0/5) |
| Point w=8 | 10us vs Dyn | **+9.99% (5/5)** | **-4.65% (5/5)** | **-12.56% (5/5)** | +15.01% (0/5) | -0.84% (3/5) | -42.38% (0/5) | -47.74% (5/5) |
| Point w=8 | 25us vs Dyn | +7.21% (5/5) | -2.14% (5/5) | -9.00% (5/5) | +2.14% (2/5) | -4.39% (3/5) | -38.26% (0/5) | -43.07% (5/5) |
| Point w=8 | 10us vs Seg | **-0.08% (2/5)** | **-18.39% (5/5)** | **-7.03% (5/5)** | +20.01% (0/5) | -19.18% (3/5) | -46.91% (0/5) | -46.83% (5/5) |
| Point w=8 | 25us vs Seg | -1.18% (0/5) | -16.64% (5/5) | -2.73% (5/5) | +7.27% (1/5) | -11.27% (3/5) | -43.15% (0/5) | -42.47% (5/5) |
| Point w=8 | Dyn vs Seg | -8.66% (0/5) | -14.82% (5/5) | +6.89% (0/5) | +6.54% (1/5) | +3.15% (2/5) | -7.86% (0/5) | +0.90% (2/5) |
| Point w=16 | 10us vs Dyn | **+2.93% (5/5)** | -1.24% (5/5) | **-4.79% (5/5)** | +3.06% (0/5) | -16.34% (3/5) | -13.42% (0/5) | -15.95% (5/5) |
| Point w=16 | 25us vs Dyn | +1.14% (5/5) | -1.88% (5/5) | -3.35% (5/5) | +4.27% (1/5) | +14.55% (2/5) | -7.35% (0/5) | -9.05% (5/5) |
| Point w=16 | 10us vs Seg | -2.28% (0/5) | **-14.15% (5/5)** | +0.23% (2/5) | +9.11% (0/5) | +6.20% (2/5) | -19.99% (0/5) | -17.92% (5/5) |
| Point w=16 | 25us vs Seg | -4.29% (0/5) | -14.54% (5/5) | +1.08% (0/5) | +10.02% (0/5) | +36.69% (0/5) | -14.56% (0/5) | -10.99% (5/5) |
| Point w=16 | Dyn vs Seg | -5.37% (0/5) | -13.68% (5/5) | +4.25% (0/5) | +5.24% (0/5) | +19.33% (1/5) | -7.51% (0/5) | -2.30% (5/5) |
| Point w=32 | 10us vs Dyn | -0.33% (1/5) | -1.31% (5/5) | -1.32% (5/5) | +2.96% (1/5) | +14.72% (2/5) | -13.99% (0/5) | -13.62% (5/5) |
| Point w=32 | 25us vs Dyn | -0.35% (1/5) | -0.30% (4/5) | -0.14% (3/5) | +0.47% (1/5) | -7.48% (3/5) | -7.23% (0/5) | -7.14% (5/5) |
| Point w=32 | 10us vs Seg | **+0.84% (5/5)** | **-11.85% (5/5)** | **-4.80% (5/5)** | +9.39% (1/5) | +31.76% (0/5) | -14.80% (0/5) | -15.26% (5/5) |
| Point w=32 | 25us vs Seg | +0.62% (4/5) | -11.10% (5/5) | -4.78% (5/5) | +1.71% (1/5) | -0.45% (3/5) | -8.43% (0/5) | -9.08% (5/5) |
| Point w=32 | Dyn vs Seg | +1.17% (5/5) | -10.73% (5/5) | -3.79% (5/5) | +0.55% (2/5) | +13.18% (2/5) | -1.31% (0/5) | -2.34% (5/5) |
| Point w=64 | 10us vs Dyn | +0.80% (3/5) | -1.21% (5/5) | -1.73% (5/5) | +3.47% (1/5) | +15.78% (0/5) | -16.30% (0/5) | -16.37% (5/5) |
| Point w=64 | 25us vs Dyn | +0.41% (4/5) | -0.83% (3/5) | -1.28% (3/5) | +4.47% (1/5) | +11.85% (1/5) | -9.03% (0/5) | -9.40% (5/5) |
| Point w=64 | 10us vs Seg | **+2.14% (5/5)** | **-11.15% (5/5)** | **-4.61% (5/5)** | +1.17% (2/5) | -1.83% (3/5) | -17.62% (0/5) | -19.30% (5/5) |
| Point w=64 | 25us vs Seg | +2.05% (5/5) | -10.48% (5/5) | -3.92% (5/5) | -0.29% (3/5) | -4.35% (4/5) | -10.07% (0/5) | -11.67% (5/5) |
| Point w=64 | Dyn vs Seg | +1.63% (5/5) | -9.92% (5/5) | -3.11% (5/5) | -3.33% (5/5) | -14.49% (4/5) | -1.12% (0/5) | -2.88% (5/5) |
| Async C32 | 10us vs Dyn | -0.25% (0/5) | -0.26% (4/5) | +1.05% (1/5) | -2.33% (4/5) | -10.00% (3/5) | -5.82% (0/5) | -5.14% (5/5) |
| Async C32 | 25us vs Dyn | -0.20% (1/5) | +0.04% (2/5) | +0.27% (2/5) | -0.94% (3/5) | +3.83% (0/5) | -3.26% (0/5) | -3.06% (5/5) |
| Async C32 | 10us vs Seg | -2.11% (0/5) | -5.45% (5/5) | +1.04% (1/5) | -11.11% (5/5) | -19.46% (4/5) | -2.30% (0/5) | -0.16% (4/5) |
| Async C32 | 25us vs Seg | -1.77% (0/5) | -5.80% (5/5) | -0.10% (3/5) | -8.71% (4/5) | +0.24% (2/5) | +0.37% (3/5) | +2.15% (0/5) |
| Async C32 | Dyn vs Seg | -1.69% (0/5) | -6.08% (5/5) | +0.03% (2/5) | -9.34% (5/5) | -7.12% (4/5) | +3.74% (5/5) | +5.25% (0/5) |
| Batch16 w=16 | 10us vs Dyn | **+11.16% (5/5)** | -4.27% (5/5) | **-11.63% (5/5)** | -16.61% (4/5) | -18.38% (4/5) | -55.31% (0/5) | -59.37% (5/5) |
| Batch16 w=16 | 25us vs Dyn | **+13.81% (5/5)** | **-5.32% (5/5)** | **-13.95% (5/5)** | **-31.05% (4/5)** | **-27.03% (4/5)** | -53.41% (0/5) | -58.33% (5/5) |
| Batch16 w=16 | 10us vs Seg | **+4.48% (5/5)** | **-9.65% (5/5)** | **-5.39% (5/5)** | **-30.92% (4/5)** | **-33.64% (4/5)** | -36.94% (0/5) | -39.00% (5/5) |
| Batch16 w=16 | 25us vs Seg | **+5.84% (5/5)** | **-9.89% (5/5)** | **-7.22% (5/5)** | **-29.81% (5/5)** | -21.20% (4/5) | -34.29% (0/5) | -37.51% (5/5) |
| Batch16 w=16 | Dyn vs Seg | -6.69% (0/5) | -5.60% (5/5) | +7.41% (0/5) | +21.52% (2/5) | +12.98% (2/5) | +40.71% (5/5) | +50.13% (0/5) |

Win counts (`wins/5`) use unrounded JSON float values; pairs where raw precision differs from displayed rounding:
- `Point w=1` `10us vs Dyn` `p50`: `3/5` raw vs `2/5` at displayed precision.
- `Point w=1` `25us vs Dyn` `p50`: `3/5` raw vs `1/5` at displayed precision.
- `Point w=32` `25us vs Dyn` `p50`: `3/5` raw vs `2/5` at displayed precision.
- `Async C32` `25us vs Seg` `p50`: `3/5` raw vs `2/5` at displayed precision.

## 5. Per-repetition raw results (all 140 runs)

<details>
<summary>Per-repetition throughput (puts/s) and P50 / P99 / Puts/Sync across all 140 runs</summary>

### Point w=1

| Rep | A `Dynamic` (puts/s \| P50 \| P99 \| Puts/Sync) | B `10us` | C `25us` | D `Segment` |
|---:|---:|---:|---:|---:|
| 1 | 6,639.8 (0.143 / 0.441 / 1.00) | 6,654.0 (0.142 / 0.434 / 1.00) | 6,645.2 (0.143 / 0.450 / 1.00) | 7,381.8 (0.128 / 0.465 / 1.00) |
| 2 | 6,647.5 (0.141 / 0.500 / 1.00) | 6,630.7 (0.143 / 0.435 / 1.00) | 6,534.7 (0.145 / 0.507 / 1.00) | 7,384.2 (0.130 / 0.406 / 1.00) |
| 3 | 6,712.4 (0.142 / 0.427 / 1.00) | 6,709.1 (0.142 / 0.481 / 1.00) | 6,728.9 (0.142 / 0.401 / 1.00) | 7,401.5 (0.130 / 0.373 / 1.00) |
| 4 | 6,703.0 (0.142 / 0.440 / 1.00) | 6,677.6 (0.141 / 0.495 / 1.00) | 6,803.7 (0.141 / 0.443 / 1.00) | 7,238.9 (0.131 / 0.394 / 1.00) |
| 5 | 6,875.7 (0.139 / 0.527 / 1.00) | 6,572.1 (0.142 / 0.588 / 1.00) | 6,505.0 (0.143 / 0.671 / 1.00) | 7,884.9 (0.120 / 0.381 / 1.00) |

### Point w=8

| Rep | A `Dynamic` (puts/s \| P50 \| P99 \| Puts/Sync) | B `10us` | C `25us` | D `Segment` |
|---:|---:|---:|---:|---:|
| 1 | 31,589.8 (0.220 / 0.702 / 7.08) | 35,649.8 (0.189 / 0.735 / 4.09) | 34,208.8 (0.198 / 0.722 / 4.36) | 34,569.3 (0.206 / 0.675 / 7.68) |
| 2 | 32,002.3 (0.218 / 0.666 / 7.08) | 35,198.6 (0.189 / 0.793 / 4.07) | 34,944.5 (0.198 / 0.691 / 4.37) | 35,363.1 (0.204 / 0.625 / 7.68) |
| 3 | 32,355.9 (0.217 / 0.704 / 7.00) | 35,097.6 (0.189 / 0.810 / 4.07) | 34,188.8 (0.202 / 0.703 / 4.36) | 35,422.6 (0.203 / 0.634 / 7.67) |
| 4 | 32,248.0 (0.218 / 0.670 / 7.09) | 35,191.9 (0.191 / 0.790 / 4.08) | 34,572.1 (0.199 / 0.685 / 4.38) | 34,633.2 (0.206 / 0.687 / 7.69) |
| 5 | 32,077.9 (0.218 / 0.697 / 7.13) | 35,304.7 (0.191 / 0.770 / 4.10) | 34,362.1 (0.200 / 0.688 / 4.35) | 35,333.2 (0.203 / 0.642 / 7.71) |

### Point w=16

| Rep | A `Dynamic` (puts/s \| P50 \| P99 \| Puts/Sync) | B `10us` | C `25us` | D `Segment` |
|---:|---:|---:|---:|---:|
| 1 | 52,929.9 (0.256 / 0.842 / 7.76) | 54,005.7 (0.247 / 0.855 / 6.78) | 53,238.4 (0.248 / 0.853 / 7.20) | 55,913.2 (0.246 / 0.783 / 8.39) |
| 2 | 53,061.3 (0.259 / 0.846 / 7.75) | 54,539.7 (0.245 / 0.862 / 6.71) | 54,112.0 (0.249 / 0.839 / 7.18) | 55,443.6 (0.248 / 0.804 / 8.39) |
| 3 | 52,768.9 (0.257 / 0.820 / 7.78) | 54,313.9 (0.248 / 0.861 / 6.73) | 54,357.5 (0.248 / 0.855 / 7.16) | 55,813.1 (0.246 / 0.773 / 8.41) |
| 4 | 52,977.8 (0.255 / 0.809 / 7.79) | 54,791.7 (0.243 / 0.865 / 6.76) | 53,582.5 (0.250 / 0.852 / 7.17) | 55,982.2 (0.246 / 0.774 / 8.41) |
| 5 | 52,753.8 (0.260 / 0.830 / 7.75) | 54,510.4 (0.247 / 0.856 / 6.69) | 53,239.4 (0.251 / 0.870 / 7.18) | 55,783.9 (0.245 / 0.789 / 8.41) |

### Point w=32

| Rep | A `Dynamic` (puts/s \| P50 \| P99 \| Puts/Sync) | B `10us` | C `25us` | D `Segment` |
|---:|---:|---:|---:|---:|
| 1 | 68,094.5 (0.406 / 1.216 / 10.76) | 67,868.3 (0.401 / 1.343 / 9.25) | 67,774.2 (0.406 / 1.220 / 10.04) | 67,304.1 (0.421 / 1.143 / 11.06) |
| 2 | 68,086.7 (0.403 / 1.206 / 10.85) | 67,834.7 (0.401 / 1.190 / 9.38) | 67,846.9 (0.407 / 1.200 / 10.06) | 67,462.7 (0.419 / 1.225 / 11.00) |
| 3 | 68,066.1 (0.403 / 1.207 / 10.89) | 67,995.8 (0.400 / 1.243 / 9.36) | 67,870.5 (0.397 / 1.264 / 10.05) | 67,898.4 (0.419 / 1.123 / 10.98) |
| 4 | 68,197.8 (0.405 / 1.179 / 10.82) | 67,906.2 (0.398 / 1.292 / 9.30) | 68,206.7 (0.400 / 1.201 / 10.05) | 67,334.3 (0.420 / 1.181 / 10.96) |
| 5 | 68,199.2 (0.405 / 1.192 / 10.93) | 68,584.2 (0.398 / 1.213 / 9.54) | 67,694.8 (0.405 / 1.198 / 10.06) | 67,279.6 (0.427 / 1.186 / 10.97) |

### Point w=64

| Rep | A `Dynamic` (puts/s \| P50 \| P99 \| Puts/Sync) | B `10us` | C `25us` | D `Segment` |
|---:|---:|---:|---:|---:|
| 1 | 64,233.4 (0.878 / 3.064 / 10.18) | 64,745.2 (0.857 / 3.141 / 8.59) | 64,585.1 (0.863 / 3.051 / 9.39) | 63,953.8 (0.894 / 3.104 / 10.44) |
| 2 | 64,933.3 (0.868 / 2.965 / 10.25) | 64,587.9 (0.861 / 3.068 / 8.52) | 63,955.3 (0.875 / 3.101 / 9.28) | 63,232.5 (0.903 / 3.134 / 10.35) |
| 3 | 64,539.9 (0.867 / 2.988 / 10.22) | 65,202.8 (0.848 / 3.147 / 8.58) | 64,804.8 (0.853 / 3.175 / 9.30) | 63,502.3 (0.895 / 3.090 / 10.32) |
| 4 | 63,905.6 (0.881 / 3.085 / 10.18) | 64,833.3 (0.866 / 3.084 / 8.52) | 64,565.9 (0.870 / 3.211 / 9.29) | 63,129.8 (0.905 / 3.143 / 10.30) |
| 5 | 64,264.7 (0.868 / 2.945 / 10.24) | 63,931.2 (0.864 / 3.177 / 8.53) | 64,269.2 (0.869 / 3.076 / 9.25) | 62,637.7 (0.915 / 3.085 / 10.36) |

### Async C32

| Rep | A `Dynamic` (puts/s \| P50 \| P99 \| Puts/Sync) | B `10us` | C `25us` | D `Segment` |
|---:|---:|---:|---:|---:|
| 1 | 76,519.2 (0.338 / 1.180 / 12.73) | 76,496.1 (0.342 / 1.143 / 11.94) | 76,351.9 (0.340 / 1.205 / 12.28) | 78,148.8 (0.336 / 1.198 / 12.21) |
| 2 | 76,780.7 (0.336 / 1.222 / 12.65) | 76,229.1 (0.343 / 1.135 / 11.91) | 76,629.3 (0.337 / 1.166 / 12.24) | 77,897.9 (0.336 / 1.277 / 12.19) |
| 3 | 76,487.5 (0.340 / 1.109 / 12.73) | 76,100.0 (0.344 / 1.152 / 12.05) | 76,335.4 (0.342 / 1.133 / 12.33) | 77,581.2 (0.342 / 1.232 / 12.35) |
| 4 | 76,540.8 (0.344 / 1.154 / 12.63) | 76,477.0 (0.341 / 1.128 / 11.90) | 76,637.4 (0.338 / 1.136 / 12.29) | 78,477.5 (0.346 / 1.273 / 12.32) |
| 5 | 76,616.1 (0.339 / 1.151 / 12.69) | 76,427.6 (0.340 / 1.140 / 12.04) | 76,553.8 (0.335 / 1.140 / 12.27) | 77,936.1 (0.336 / 1.294 / 12.21) |

### Batch16 w=16

| Rep | A `Dynamic` (puts/s \| P50 \| P99 \| Puts/Sync) | B `10us` | C `25us` | D `Segment` |
|---:|---:|---:|---:|---:|
| 1 | 398,587.6 (0.613 / 1.298 / 238.10) | 443,054.2 (0.552 / 1.993 / 105.93) | 453,626.7 (0.541 / 0.895 / 110.62) | 433,310.6 (0.566 / 1.043 / 169.20) |
| 2 | 399,200.4 (0.618 / 1.582 / 227.27) | 457,555.3 (0.546 / 0.899 / 106.84) | 455,896.5 (0.527 / 0.864 / 110.01) | 427,811.7 (0.568 / 1.301 / 170.07) |
| 3 | 407,019.2 (0.608 / 1.363 / 239.81) | 443,435.5 (0.540 / 1.136 / 106.16) | 450,599.8 (0.543 / 1.104 / 110.62) | 428,983.0 (0.571 / 1.777 / 168.35) |
| 4 | 402,196.7 (0.613 / 1.291 / 233.10) | 441,694.3 (0.533 / 1.143 / 108.46) | 447,439.4 (0.528 / 1.608 / 112.61) | 422,738.7 (0.576 / 2.291 / 169.78) |
| 5 | 396,210.1 (0.616 / 2.351 / 239.81) | 453,621.6 (0.539 / 0.861 / 107.18) | 457,420.1 (0.506 / 0.990 / 111.73) | 432,110.6 (0.573 / 0.994 / 168.92) |

</details>

## 6. Conclusions and next steps

Note that `Sync Interval` measures the average wall-clock interval between sync completions (`duration / sync_count`) rather than direct per-group coalescing wait time, and larger `Puts/Sync` is not unconditionally better — it must be evaluated jointly with `Sync Interval` and tail latency (`P99` / `P99.9`).

1. **`10us` generalizes across multi-writer Point workloads and closes or beats `Segment` on throughput and CPU/put**:
   - **`Point w=8`**: `10us` (`35,198.6 puts/s`) gains `+9.99%` (`5/5` wins) over `Dynamic` (`32,077.9 puts/s`) and reaches virtual parity with `Segment` (`35,333.2 puts/s`, `-0.08%`, `2/5` wins) while using `-18.39%` (`5/5`) less `CPU/put` and `-7.03%` (`5/5`) lower `P50`, with `+20.01%` (`0/5`) higher `P99` (`0.790` vs `0.642 ms`).
   - **`Point w=16`**: `10us` (`54,510.4 puts/s`) gains `+2.93%` (`5/5`) over `Dynamic` (`52,929.9 puts/s`), narrowing the gap to `Segment` (`55,813.1 puts/s`) from `-5.37%` (`Dyn vs Seg`) to `-2.28%` (`0/5`) with `-14.15%` (`5/5`) lower `CPU/put` and `+9.11%` (`0/5`) higher `P99`.
   - **`Point w=32` & `Point w=64`**: `10us` beats `Segment` on throughput (`+0.84%`, `5/5` at `w=32`; `+2.14%`, `5/5` at `w=64`), `CPU/put` (`-11.85%` / `-11.15%`, `5/5`), and `P50` (`-4.80%` / `-4.61%`, `5/5`), though `Point w=32` `10us` `P99.9` regressed `+31.76%` (`0/5` wins) vs `Segment`.
2. **`Batch16 w=16` sees the largest gain from replacing `Dynamic` with a short budget (`10us` or `25us`)**: Under `Dynamic`, `Batch16` sync latencies (`>= 100 us`) are inferred from `coalesce_budget_from_last_sync()` and the observed `589.2 us` `Sync Interval` to have frequently triggered the `400 us` coalescing step (not directly counted in this unprofiled matrix), leaving `Dynamic` (`399,200.4 puts/s`) `-6.69%` behind `Segment` (`428,983.0 puts/s`). Both `10us` (`443,435.5 puts/s`, `+11.16%` vs `Dynamic`, `+4.48%` vs `Segment`, `5/5`) and `25us` (`453,626.7 puts/s`, `+13.81%` vs `Dynamic`, `+5.84%` vs `Segment`, `5/5`) beat `Segment` across throughput, `CPU/put` (`-9.65%` / `-9.89%`), `P50` (`-5.39%` / `-7.22%`), `P99` (`-30.92%` / `-29.81%`), and `P99.9` (`-33.64%` / `-21.20%`).
3. **`Point w=1` and `Async C32` are insensitive to the coalescing wait budget**: `10us` and `25us` stay within `±0.25%` of `Dynamic` on both `Point w=1` (`Puts/Sync=1.00`, `-9.86%` / `-9.98%` vs `Segment`) and `Async C32` (`-2.11%` / `-1.77%` vs `Segment`), confirming those remaining gaps lie outside coalescing wait time.
4. **Next steps** (keeping `Segment` as the production default durability driver for now):
   - **Short Coalesce Policy (candidate)**: Evaluate a simple class-based policy (`Point` `10 us`, `Batch` `25 us`, with immediate submit for singleton / ready-target satisfied) instead of a complex feedback controller, using `Point w=8` `P99` and `Point w=32` `P99.9` as explicit acceptance gates.
   - **U4.3b-2 Resource Retirement**: Batch `retire_frontier_resources_from()`.
   - **`Point w=1` I/O Critical Path & Point Tail Latency**: Address the remaining `-9.86%` single-writer gap and `Point w=8`/`w=32` tail latency.
