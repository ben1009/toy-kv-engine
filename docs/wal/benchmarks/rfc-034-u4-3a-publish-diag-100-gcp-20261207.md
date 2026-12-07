# RFC 034 U4.3a: 100-run Publication & CQ ring-wait diagnostic GCP report (2026-12-07)

Follow-up to the [U4.5 165-run full-workload `sync_fdatasync` report](rfc-034-u4-5-fdatasync-full-165-gcp-20261207.md), using the U4.3a instrumentation merged in PR #658 to decompose `finish_publish` and measure `io_uring` CQ ring arrivals during `sync_fdatasync` and `finish_publish`.

## Provenance and Environment

- **Source commit**: `228e3cd80423a5e043e8495f843ef2b8c914f035` (`main`, after PR #658)
- **`write-perf` SHA-256**: `b73b1fa4bbeceab8167b36e8ed064dfa8e490394a72955831247379b8be97cc7` (`--features bench`)
- **Local raw archive**: `bench-results/gcp-wal-u4-3a-diag-100-20261207/u4-3a-diag-100.tar.gz` (152,125 bytes), SHA-256 `8bc11626c73e7f6aeaa19ca0b0df3a197840ded25a293ef44b0d94e05920a1b2`. The transferred archive checksum passed `sha256sum -c` verification against `bench-results/gcp-wal-u4-3a-diag-100-20261207/u4-3a-diag-100.tar.gz.sha256`, and both the archive and checksum metadata are retained locally.
- **GCP VM & Storage**: `c4-standard-16-lssd` (`us-central1-b`, 16 vCPUs, `Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`), image `ubuntu-2404-noble-amd64-v20261205` (Ubuntu 24.04.5 LTS, kernel `7.0.0-1021-gcp`), `50 GB hyperdisk-balanced` boot disk, data volume on 2 x 375 GiB NVMe Local SSDs in RAID0 `/dev/md127` (512K chunk, `ext4`, `mount -o discard`).
- **Observed I/O metadata (all 100 runs)**: `wal_io_stable=true`, `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `worker_coalesce_mode=dynamic`. Per-arm modes:
  - `A`: `u4_4_segment` (`coordinator`, `io_uring`, `worker_critical_path_enabled=false`)
  - `B`: `u4_4_wl_iouring_off` (`worker_local`, `io_uring`, `worker_critical_path_enabled=false`)
  - `C`: `u4_4_wl_fdatasync_off` (`worker_local`, `sync_fdatasync`, `worker_critical_path_enabled=false`)
  - `D`: `u4_4_wl_iouring_on` (`worker_local`, `io_uring`, `worker_critical_path_enabled=true`) — diagnostic arm
  - `E`: `u4_4_wl_fdatasync_on` (`worker_local`, `sync_fdatasync`, `worker_critical_path_enabled=true`) — diagnostic arm

## 1. SSD qualification gate

`Segment`, unprofiled, `num=100,000`:

| Workload | puts/s | CPU/put (us) | Syncs | wal_io_stable |
|---|---:|---:|---:|---|
| Point w=16 | 49,360.7 | 52.77 | 11,709 | true |
| Point w=32 | 66,716.0 | 73.12 | 8,705 | true |

Both qualification workloads passed (`Point w=16 >= 45,000`, `Point w=32 >= 58,000`, `wal_io_stable=true`).

## 2. Benchmark plan and verification

Suite `v8-u4-3a-publish-diag-100`: **4 targeted workloads x 5 arms x 5 counterbalanced repetitions = 100 planned runs** (`num=100,000`, `value_size=1024`, `target_sst_size=2147483648`, `compaction=none`, `latency_sample_every=10`, `--wal --pitr --pitr-format v8 --wal-io-mode parallel`; `Async C32` uses `--tokio-threads 2`; `Batch16 w=16` uses `--wal-batch-size 16`).

Pre-teardown verification passed locally: `summary.json` reports `complete=true` with `runs_planned=100`, `runs_started=100`, and `runs_completed=100`; `remote-exit.json` reports `failed=false` and `runs_started=100`; all 100 planned run IDs in `benchmark-plan.json` have a valid `result.json` (`exit_code=0`, `wal_io_stable=true`) and matching `run-metadata.json`; and all 40 diagnostic runs (`D` and `E`) report `publish_attribution_overflow_count=0` and `publish_attribution_overflow_ns=0`.

## 3. Median throughput, CPU/put, latency, and sync metrics

> **Note**: Arms `D` and `E` have `worker_critical_path_enabled=true` diagnostic instrumentation active and are reported here alongside unprofiled arms `A`–`C` for instrumentation-overhead transparency; they are not unprofiled throughput scores.

| Workload | Arm | puts/s | CPU/put (us) | P50 (ms) | P95 (ms) | P99 (ms) | P99.9 (ms) | Syncs | Puts/Sync | Sync Interval (us) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Point w=8 | A Segment | 33,425.7 | 47.77 | 0.210 | 0.404 | 0.733 | 1.345 | 13,005 | 7.69 | 230.0 |
| Point w=8 | B io_uring OFF | 31,713.3 | 43.45 | 0.218 | 0.459 | 0.786 | 1.434 | 12,991 | 7.70 | 242.2 |
| Point w=8 | C fdatasync OFF | 34,729.7 | 40.75 | 0.192 | 0.448 | 0.802 | 1.577 | 12,909 | 7.75 | 223.0 |
| Point w=8 | D io_uring ON | 31,350.2 | 43.78 | 0.222 | 0.471 | 0.808 | 1.566 | 12,977 | 7.71 | 245.6 |
| Point w=8 | E fdatasync ON | 34,558.7 | 41.07 | 0.192 | 0.462 | 0.768 | 1.616 | 12,912 | 7.74 | 224.1 |
| Point w=16 | A Segment | 54,291.7 | 55.10 | 0.251 | 0.579 | 0.807 | 1.747 | 11,795 | 8.48 | 156.2 |
| Point w=16 | B io_uring OFF | 47,475.1 | 48.55 | 0.275 | 0.695 | 0.995 | 1.639 | 12,053 | 8.30 | 174.6 |
| Point w=16 | C fdatasync OFF | 52,067.8 | 47.15 | 0.243 | 0.688 | 0.943 | 1.810 | 11,837 | 8.45 | 161.9 |
| Point w=16 | D io_uring ON | 47,703.5 | 48.71 | 0.276 | 0.690 | 0.970 | 1.512 | 12,043 | 8.30 | 174.1 |
| Point w=16 | E fdatasync ON | 51,400.3 | 47.38 | 0.247 | 0.684 | 0.938 | 1.576 | 11,847 | 8.44 | 164.2 |
| Async C32 | A Segment | 77,281.9 | 50.73 | 0.341 | 0.968 | 1.262 | 2.313 | 8,144 | 12.28 | 158.9 |
| Async C32 | B io_uring OFF | 75,951.9 | 47.51 | 0.342 | 0.860 | 1.158 | 2.558 | 7,855 | 12.73 | 167.1 |
| Async C32 | C fdatasync OFF | 75,846.8 | 46.11 | 0.329 | 0.952 | 1.263 | 1.860 | 8,070 | 12.39 | 163.4 |
| Async C32 | D io_uring ON | 75,775.8 | 47.51 | 0.341 | 0.876 | 1.169 | 2.023 | 7,893 | 12.67 | 167.7 |
| Async C32 | E fdatasync ON | 75,887.7 | 46.03 | 0.327 | 0.956 | 1.293 | 2.132 | 8,122 | 12.31 | 162.2 |
| Batch16 w=16 | A Segment | 414,922.2 | 7.51 | 0.587 | 0.960 | 1.401 | 1.513 | 546 | 183.15 | 438.9 |
| Batch16 w=16 | B io_uring OFF | 389,400.5 | 7.20 | 0.628 | 0.873 | 1.410 | 1.537 | 416 | 240.38 | 611.3 |
| Batch16 w=16 | C fdatasync OFF | 404,867.8 | 7.04 | 0.595 | 1.019 | 1.322 | 1.412 | 523 | 191.20 | 479.6 |
| Batch16 w=16 | D io_uring ON | 386,824.0 | 7.18 | 0.634 | 0.957 | 1.252 | 1.326 | 419 | 238.66 | 622.9 |
| Batch16 w=16 | E fdatasync ON | 399,191.5 | 7.08 | 0.597 | 0.995 | 1.578 | 1.744 | 506 | 197.63 | 501.5 |

## 4. Paired per-repetition medians (`wins/5`)

Lower is better for CPU/put, P50, and P99; higher is better for throughput. `D vs B` and `E vs C` measure diagnostic instrumentation overhead.

| Workload | Comparison | Throughput | CPU/put | P50 Latency | P99 Latency |
|---|---|---:|---:|---:|---:|
| Point w=8 | C vs B | +10.14% (5/5) | -6.33% (5/5) | -12.22% (5/5) | +2.10% (2/5) |
| Point w=8 | C vs A | +4.62% (5/5) | -14.70% (5/5) | -7.84% (5/5) | +11.34% (1/5) |
| Point w=8 | B vs A | -5.20% (0/5) | -8.80% (5/5) | +5.20% (0/5) | +7.09% (0/5) |
| Point w=8 | D vs B | -1.07% (0/5) | +1.17% (2/5) | +1.55% (0/5) | +2.62% (2/5) |
| Point w=8 | E vs C | -2.01% (2/5) | +0.76% (0/5) | +1.04% (2/5) | +1.93% (2/5) |
| Point w=16 | C vs B | +9.67% (5/5) | -1.63% (5/5) | -11.14% (5/5) | -4.51% (5/5) |
| Point w=16 | C vs A | -4.03% (0/5) | -13.71% (5/5) | -4.08% (4/5) | +16.51% (0/5) |
| Point w=16 | B vs A | -12.49% (0/5) | -11.88% (5/5) | +9.44% (0/5) | +17.51% (0/5) |
| Point w=16 | D vs B | +0.09% (3/5) | +0.92% (1/5) | +0.20% (1/5) | -1.44% (3/5) |
| Point w=16 | E vs C | -2.88% (2/5) | -0.44% (3/5) | +2.15% (1/5) | -4.97% (3/5) |
| Async C32 | C vs B | -0.18% (1/5) | -3.05% (5/5) | -3.48% (5/5) | +9.80% (0/5) |
| Async C32 | C vs A | -1.51% (0/5) | -8.91% (5/5) | -3.75% (5/5) | +1.36% (2/5) |
| Async C32 | B vs A | -1.21% (0/5) | -6.12% (5/5) | -0.21% (3/5) | -8.13% (5/5) |
| Async C32 | D vs B | -0.23% (2/5) | +0.55% (2/5) | +0.05% (2/5) | +0.79% (1/5) |
| Async C32 | E vs C | -0.16% (2/5) | +0.01% (1/5) | -0.97% (3/5) | +1.00% (1/5) |
| Batch16 w=16 | C vs B | +1.48% (3/5) | -2.39% (5/5) | -4.13% (5/5) | +38.00% (2/5) |
| Batch16 w=16 | C vs A | -2.87% (1/5) | -7.11% (5/5) | +4.22% (2/5) | +2.51% (2/5) |
| Batch16 w=16 | B vs A | -4.29% (0/5) | -3.75% (5/5) | +8.10% (0/5) | +2.13% (2/5) |
| Batch16 w=16 | D vs B | -2.16% (2/5) | +0.16% (2/5) | +0.28% (2/5) | -3.01% (3/5) |
| Batch16 w=16 | E vs C | +1.43% (3/5) | +1.34% (1/5) | +0.34% (2/5) | -1.01% (3/5) |

Win counts (`wins/5`) use unrounded JSON float values; zero pairs differed between raw precision and displayed rounding across all 20 comparisons.

## 5. U4.3a Publication 8-stage breakdown & CQ ring-wait diagnostics (`D` vs `E`)

All values are 5-repetition medians of per-run histogram means (`total_ns / count / 1000.0`, in `us`), except CQ snapshot counts which are 5-repetition medians of integer counts. All 40 `D` and `E` runs had `publish_attribution_overflow_count=0` and `publish_attribution_overflow_ns=0`.

### Publication 8-stage breakdown (us)

| Workload | Arm | `publish_lock_wait` | `publish_retire_resources` | `publish_coordinator_lock_wait` | `publish_coordinator_state_update` | `publish_coordinator_wake` | `publish_mark_durable` | `publish_retire_guards` | `publish_post_guards` | `publish_unattributed` | `publish_total` |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Point w=8 | D io_uring ON | 0.20 | 5.62 | 0.30 | 1.01 | 3.01 | 0.05 | **16.99** | 1.52 | 1.19 | **30.03** |
| Point w=8 | E fdatasync ON | 0.06 | 5.31 | 0.29 | 0.92 | 2.91 | 0.05 | **15.19** | 1.58 | 0.87 | **27.34** |
| Point w=16 | D io_uring ON | 0.15 | 7.56 | 0.47 | 1.40 | 3.50 | 0.06 | **14.08** | 2.51 | 1.29 | **30.94** |
| Point w=16 | E fdatasync ON | 0.09 | 6.73 | 0.43 | 1.23 | 3.45 | 0.06 | **13.67** | 2.82 | 1.00 | **29.23** |
| Async C32 | D io_uring ON | 0.10 | **11.96** | 0.52 | 1.59 | 2.53 | 0.08 | 4.66 | 4.09 | 1.17 | **26.75** |
| Async C32 | E fdatasync ON | 0.08 | **10.64** | 0.51 | 1.45 | 2.47 | 0.07 | 4.47 | 3.98 | 1.05 | **24.63** |
| Batch16 w=16 | D io_uring ON | 0.15 | 8.50 | 0.45 | 1.61 | 4.20 | 0.06 | **47.91** | 2.51 | 1.43 | **66.86** |
| Batch16 w=16 | E fdatasync ON | 0.17 | 7.14 | 0.41 | 1.47 | 3.74 | 0.06 | **36.14** | 2.51 | 1.38 | **52.98** |

### Durability cycle & CQ ring snapshots (`D` vs `E`)

| Workload | Arm | `fsync_submit_syscall` (us) | `fsync_submit_return_to_cqe` (us) | `fsync_submit_start_to_cqe` (us) | `frontier_submit_to_cqe` (us) | `coalesce_wait` (us) | `worker_ppoll_wait` (us) | `cq_pending_before_fdatasync` | `cq_arrived_during_fdatasync` (syncs, blk_avg, blk_p95) | `cq_arrived_during_publish` |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|---:|
| Point w=8 | D io_uring ON | 1.3 | 44.2 | 45.5 | 40.5 | 58.0 | 22.2 | 0 | 0 (0, 0.0us, p95 0.0us) | 223 |
| Point w=8 | E fdatasync ON | 18.6 | 0.0 | 18.6 | 42.4 | 57.8 | 19.9 | 5 | 833 (356, 156.8us, p95 458.8us) | 35 |
| Point w=16 | D io_uring ON | 2.0 | 39.1 | 41.0 | 45.1 | 56.4 | 19.4 | 0 | 0 (0, 0.0us, p95 0.0us) | 13,438 |
| Point w=16 | E fdatasync ON | 17.9 | 0.0 | 17.9 | 44.6 | 64.7 | 17.5 | 191 | 2,968 (1,193, 75.5us, p95 163.8us) | 8,553 |
| Async C32 | D io_uring ON | 3.2 | 39.9 | 43.2 | 46.7 | 47.2 | 16.2 | 0 | 0 (0, 0.0us, p95 0.0us) | 18,856 |
| Async C32 | E fdatasync ON | 22.9 | 0.0 | 22.9 | 51.0 | 55.4 | 16.2 | 740 | 5,230 (1,416, 79.8us, p95 327.7us) | 15,594 |
| Batch16 w=16 | D io_uring ON | 1.5 | 129.8 | 131.2 | 49.5 | 254.8 | 38.9 | 0 | 0 (0, 0.0us, p95 0.0us) | 28 |
| Batch16 w=16 | E fdatasync ON | 111.0 | 0.0 | 111.0 | 47.0 | 201.2 | 28.7 | 5 | 242 (88, 113.4us, p95 131.1us) | 1 |

## 6. Per-repetition raw results (all 100 runs)

<details>
<summary>Per-repetition throughput (puts/s) and P50 / P99 latency (ms) across all 4 workloads</summary>

### Point w=8

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF | D io_uring ON | E fdatasync ON |
|---:|---:|---:|---:|---:|---:|
| 1 | 33,425.7 (0.210 / 0.733) | 31,688.9 (0.221 / 0.761) | 33,714.9 (0.194 / 0.925) | 31,350.2 (0.221 / 0.792) | 36,431.7 (0.190 / 0.715) |
| 2 | 35,056.9 (0.204 / 0.634) | 32,190.1 (0.216 / 0.786) | 36,678.1 (0.188 / 0.754) | 30,930.1 (0.223 / 0.810) | 34,558.7 (0.192 / 0.768) |
| 3 | 33,206.3 (0.213 / 0.733) | 31,713.3 (0.218 / 0.797) | 35,631.2 (0.191 / 0.817) | 31,469.9 (0.222 / 0.818) | 33,057.3 (0.195 / 0.972) |
| 4 | 34,275.4 (0.205 / 0.737) | 32,184.5 (0.217 / 0.785) | 34,291.6 (0.192 / 0.802) | 32,152.4 (0.220 / 0.774) | 35,903.8 (0.190 / 0.763) |
| 5 | 32,144.9 (0.214 / 0.764) | 31,533.5 (0.219 / 0.819) | 34,729.7 (0.192 / 0.754) | 31,022.0 (0.222 / 0.808) | 34,032.2 (0.194 / 0.855) |

### Point w=16

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF | D io_uring ON | E fdatasync ON |
|---:|---:|---:|---:|---:|---:|
| 1 | 52,491.6 (0.253 / 0.874) | 46,779.1 (0.277 / 1.018) | 52,307.6 (0.242 / 0.987) | 46,821.2 (0.277 / 0.970) | 50,481.8 (0.248 / 0.938) |
| 2 | 54,251.6 (0.254 / 0.807) | 47,475.1 (0.274 / 0.995) | 52,067.8 (0.243 / 0.943) | 47,703.5 (0.274 / 0.980) | 52,390.5 (0.245 / 0.874) |
| 3 | 54,291.7 (0.250 / 0.796) | 46,728.8 (0.277 / 1.036) | 49,760.4 (0.252 / 0.976) | 47,724.0 (0.276 / 0.919) | 51,883.0 (0.247 / 0.888) |
| 4 | 54,738.2 (0.250 / 0.813) | 47,878.5 (0.275 / 0.956) | 52,922.8 (0.239 / 0.913) | 45,823.2 (0.283 / 1.050) | 51,400.3 (0.247 / 0.951) |
| 5 | 54,444.3 (0.251 / 0.777) | 48,832.2 (0.272 / 0.914) | 51,734.8 (0.245 / 0.906) | 48,560.1 (0.275 / 0.948) | 49,804.0 (0.251 / 0.969) |

### Async C32

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF | D io_uring ON | E fdatasync ON |
|---:|---:|---:|---:|---:|---:|
| 1 | 76,923.7 (0.348 / 1.251) | 76,295.1 (0.345 / 1.114) | 75,846.8 (0.332 / 1.248) | 75,285.3 (0.347 / 1.158) | 76,337.6 (0.327 / 1.284) |
| 2 | 78,247.3 (0.334 / 1.290) | 75,618.7 (0.340 / 1.261) | 75,598.4 (0.328 / 1.355) | 76,395.9 (0.340 / 1.183) | 75,887.7 (0.325 / 1.293) |
| 3 | 77,281.9 (0.341 / 1.246) | 76,770.9 (0.340 / 1.151) | 76,002.5 (0.329 / 1.263) | 75,295.1 (0.345 / 1.232) | 75,683.9 (0.331 / 1.276) |
| 4 | 77,873.9 (0.339 / 1.277) | 75,729.1 (0.342 / 1.158) | 76,698.5 (0.326 / 1.247) | 76,284.6 (0.337 / 1.167) | 76,575.4 (0.319 / 1.311) |
| 5 | 76,882.0 (0.348 / 1.262) | 75,951.9 (0.345 / 1.160) | 75,818.2 (0.334 / 1.300) | 75,775.8 (0.341 / 1.169) | 75,638.2 (0.335 / 1.313) |

### Batch16 w=16

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF | D io_uring ON | E fdatasync ON |
|---:|---:|---:|---:|---:|---:|
| 1 | 410,846.2 (0.591 / 1.101) | 385,459.7 (0.623 / 1.410) | 412,483.1 (0.577 / 1.128) | 366,903.3 (0.651 / 2.427) | 399,191.5 (0.599 / 1.117) |
| 2 | 417,277.2 (0.571 / 1.157) | 399,379.6 (0.628 / 0.979) | 405,308.6 (0.595 / 1.443) | 400,166.4 (0.614 / 0.949) | 394,822.7 (0.606 / 1.600) |
| 3 | 416,567.6 (0.587 / 1.476) | 382,488.5 (0.634 / 1.699) | 374,530.3 (0.614 / 2.350) | 386,824.0 (0.636 / 1.001) | 401,492.4 (0.588 / 1.578) |
| 4 | 414,922.2 (0.593 / 1.401) | 398,957.5 (0.608 / 1.431) | 404,867.8 (0.583 / 1.153) | 387,238.4 (0.634 / 1.268) | 410,647.6 (0.585 / 1.111) |
| 5 | 403,246.3 (0.587 / 3.567) | 389,400.5 (0.637 / 0.958) | 385,711.2 (0.613 / 1.322) | 380,972.1 (0.634 / 1.252) | 392,663.8 (0.597 / 1.763) |

</details>

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:0c12204375042e6b8758714871723cb791e943825d41fd83fbb090ee7e16cc9f -->

## 7. Conclusions and next steps

1. **Guard and resource retirement are the largest measured stages of `finish_publish` (~61–85% of `publish_total`)**:
   - Across all four workloads, `publish_coordinator_lock_wait` is `0.29–0.52 us` and covers only the coordinator lock acquisition during publication; `publish_coordinator_state_update` is `0.92–1.61 us`. The wait for the second acquisition, in `retire_frontier_guards_from`, is included in `publish_retire_guards` and is not measured separately. These results do not rule out contention during guard retirement.
   - On **Batch16 w=16**, `publish_total` reaches `66.86 us` (`D`) / `52.98 us` (`E`), of which `publish_retire_guards` alone takes **`47.91 us`** (`D`) / **`36.14 us`** (`E`) and `publish_retire_resources` takes `8.50 us` / `7.14 us` (~82–84% combined). The D/E event means for publication and coalescing (`coalesce_wait`: `254.8 us` in `D`, `201.2 us` in `E`) point to plausible contributors to the longer sync intervals (`622.9 / 501.5 us` in diagnostic arms `D`/`E`, and `611.3 / 479.6 us` in unprofiled arms `B`/`C`, vs `Segment 438.9 us`). Without comparable per-sync coalescing and publication breakdowns across the arms, these event means cannot explain how much each stage contributes to the gap versus Segment.
   - On **Point w=8** and **Point w=16**, `publish_retire_guards` (`13.67–16.99 us`) + `publish_retire_resources` (`5.31–7.56 us`) account for ~70–75% of the `27.34–30.94 us` `publish_total`.
   - On **Async C32**, `publish_retire_resources` (`11.96 us` `D` / `10.64 us` `E`) is the largest single stage, followed by `publish_retire_guards` (`4.66 / 4.47 us`), `publish_post_guards` (`4.09 / 3.98 us`), and `publish_coordinator_wake` (`2.53 / 2.47 us`), with `publish_retire_guards` + `publish_retire_resources` accounting for ~61–62% (`62.1%` in `D`, `61.3%` in `E`).
2. **CQ ring arrivals during `sync_fdatasync` and `finish_publish`**:
   - During the `sync_fdatasync` blocking window (`E`), CQ ring snapshots observed `833` arrivals (`Point w=8`, `356` syncs, `blk_avg=156.8 us`), `2,968` (`Point w=16`, `1,193` syncs, `blk_avg=75.5 us`), `5,230` (`Async C32`, `1,416` syncs, `blk_avg=79.8 us`), and `242` (`Batch16 w=16`, `88` syncs, `blk_avg=113.4 us`).
   - At higher concurrency (`Point w=16`, `Async C32`), `8,553–18,856` CQEs also arrived during `finish_publish`, demonstrating CQ ring backlog accumulation during `finish_publish` (without establishing direct causality for CQE wait duration or P99 tail regressions).
3. **Next step (U4.3b)**:
   - Measure coordinator lock wait during guard retirement separately to assess whether splitting `PublicationState` locks would help. Investigate batching per-guard and per-resource retirement and revisit `Batch16` coalescing.
   - Re-evaluate CQ ring backlog during `sync_fdatasync` / `finish_publish` once `publish_total` is reduced.

<!-- /coderabbit-ai-generated:v1 -->

## 8. Teardown

The VM (`walbench-u43a`), SSH firewall rule (`walbench-ssh-u43a`), isolated VPC (`walbench-u3-vpc`), subnet (`walbench-u3-subnet`), and routes were destroyed and verified absent (`Listed 0 items`).
