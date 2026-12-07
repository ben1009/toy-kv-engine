# RFC 034 U4.3b-1: 120-run Guard Retirement A/B GCP report (2026-12-07)

Follow-up to the [U4.3a 100-run Publication & CQ ring-wait diagnostic report](rfc-034-u4-3a-publish-diag-100-gcp-20261207.md), validating PR #660 (`retire_frontier_guards_from()` lock-free monotonic `durable_ticket_end_atomic` fast path + batch extraction with off-lock disarm/drop) on a single `c4-standard-16-lssd` VM across both `Segment` and `Worker-local io_uring`.

## Provenance and Environment

- **Base commit (`main`)**: `dcc5ac7dad64c574ff173dcced2c6db3e8de549c` (`write-perf-base` SHA-256: `84bd3b3fa791a852b556b86ce8482a1656aa089f4e44c133ad8635aa2a7bd04e`, `--features bench`)
- **Head commit (PR #660)**: `3015c5dd3e50768b0ff5be5eefe18f4fcbf35358` (`write-perf-head` SHA-256: `c0447af24eb3b7a2bc6cc38559786616650166f63c4d5b0e49a8aca0b436a604`, `--features bench`)
- **Local raw archive**: `bench-results/gcp-wal-u4-3b1-ab-120-20261207/u4-3b1-ab-120.tar.gz` (142,324 bytes), SHA-256 `7913cdfeb1c8932a480916027a14097e9d8732e691791d076fdd8b8692915fe3`. The transferred archive checksum passed `sha256sum -c` verification against `bench-results/gcp-wal-u4-3b1-ab-120-20261207/u4-3b1-ab-120.tar.gz.sha256`, and both the archive and checksum metadata are retained locally.
- **GCP VM & Storage**: `c4-standard-16-lssd` (`us-central1-b`, 16 vCPUs, `Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`), image `ubuntu-2404-noble-amd64-v20261205` (Ubuntu 24.04.5 LTS, kernel `7.0.0-1021-gcp`), `50 GB hyperdisk-balanced` boot disk, data volume on 2 x 375 GiB NVMe Local SSDs in RAID0 `/dev/md127` (512K chunk, `ext4`, `mount -o discard`).
- **Observed I/O metadata (all 120 runs)**: `wal_io_stable=true`, `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `worker_coalesce_mode=dynamic`. Per-arm modes:
  - `A`: `u4_3b1_base_segment` (`Base`, `coordinator`, `io_uring`, `worker_critical_path_enabled=false`)
  - `B`: `u4_3b1_head_segment` (`Head`, `coordinator`, `io_uring`, `worker_critical_path_enabled=false`)
  - `C`: `u4_3b1_base_wl_off` (`Base`, `worker_local`, `io_uring`, `worker_critical_path_enabled=false`)
  - `D`: `u4_3b1_head_wl_off` (`Head`, `worker_local`, `io_uring`, `worker_critical_path_enabled=false`)
  - `E`: `u4_3b1_base_wl_on` (`Base`, `worker_local`, `io_uring`, `worker_critical_path_enabled=true`) — diagnostic arm
  - `F`: `u4_3b1_head_wl_on` (`Head`, `worker_local`, `io_uring`, `worker_critical_path_enabled=true`) — diagnostic arm

## 1. SSD qualification gate

`Base Segment`, unprofiled, `num=100,000`:

| Workload | puts/s | CPU/put (us) | Syncs | wal_io_stable |
|---|---:|---:|---:|---|
| Point w=16 | 52,010.0 | 54.81 | 11,746 | true |
| Point w=32 | 65,973.7 | 71.80 | 8,739 | true |

Both qualification workloads passed (`Point w=16 >= 45,000`, `Point w=32 >= 58,000`, `wal_io_stable=true`).

## 2. Benchmark plan and verification

Suite `v8-u4-3b1-ab-120`: **4 workloads x 6 arms x 5 counterbalanced repetitions = 120 planned runs** (`num=100,000`, `value_size=1024`, `target_sst_size=2147483648`, `compaction=none`, `latency_sample_every=10`, `--wal --pitr --pitr-format v8 --wal-io-mode parallel`; `Point w=8`/`w=16` use `--threads 8`/`16`; `Batch16 w=16` uses `--threads 16 --wal-batch-size 16`).

> **Workload caveat (`Async (C4)`)**: The `wal_async_point` runner passed `--clients 32 --tokio-threads 2` rather than `--threads 32`, so `write-perf` fell back to its default `params.threads=4`. Those 30 runs therefore represent `Async (C4)` (~19k puts/s), not `Async C32` (~76k puts/s).

Pre-teardown verification passed locally: `summary.json` reports `complete=true` with `runs_planned=120`, `runs_started=120`, and `runs_completed=120`; `remote-exit.json` reports `failed=false` and `runs_started=120`; all 120 planned run IDs in `benchmark-plan.json` have a valid `result.json` (`exit_code=0`, `wal_io_stable=true`) and matching `run-metadata.json`; and all 40 diagnostic runs (`E` and `F`) report `publish_attribution_overflow_count=0` and `publish_attribution_overflow_ns=0`.

## 3. Median throughput, CPU/put, latency, and sync metrics

> **Note**: Arms `E` and `F` have `worker_critical_path_enabled=true` diagnostic instrumentation active and are reported here for instrumentation-overhead transparency; they are not unprofiled throughput scores.

| Workload | Arm | puts/s | CPU/put (us) | P50 (ms) | P95 (ms) | P99 (ms) | P99.9 (ms) | Syncs | Puts/Sync | Sync Interval (us) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Point w=8 | A Base Seg | 34,108.1 | 48.27 | 0.206 | 0.399 | 0.721 | 1.511 | 13,016 | 7.68 | 225.0 |
| Point w=8 | B Head Seg | 33,904.0 | 48.46 | 0.209 | 0.391 | 0.721 | 1.421 | 12,990 | 7.70 | 227.7 |
| Point w=8 | C Base WL OFF | 31,654.8 | 43.71 | 0.220 | 0.470 | 0.782 | 1.419 | 12,969 | 7.71 | 244.4 |
| Point w=8 | D Head WL OFF | 31,503.4 | 42.71 | 0.222 | 0.456 | 0.765 | 1.362 | 13,042 | 7.67 | 243.1 |
| Point w=8 | E Base WL ON | 31,609.6 | 43.84 | 0.221 | 0.436 | 0.777 | 1.429 | 12,986 | 7.70 | 243.6 |
| Point w=8 | F Head WL ON | 31,412.3 | 43.28 | 0.221 | 0.460 | 0.780 | 1.456 | 13,051 | 7.66 | 243.8 |
| Point w=16 | A Base Seg | 55,701.0 | 54.23 | 0.243 | 0.562 | 0.766 | 1.280 | 11,802 | 8.47 | 152.3 |
| Point w=16 | B Head Seg | 55,156.3 | 55.02 | 0.247 | 0.569 | 0.782 | 1.356 | 11,840 | 8.45 | 152.6 |
| Point w=16 | C Base WL OFF | 49,595.0 | 48.41 | 0.270 | 0.675 | 0.938 | 1.463 | 12,103 | 8.26 | 166.9 |
| Point w=16 | D Head WL OFF | 49,375.9 | 48.55 | 0.270 | 0.672 | 0.911 | 1.359 | 12,200 | 8.20 | 166.1 |
| Point w=16 | E Base WL ON | 48,301.9 | 48.74 | 0.277 | 0.668 | 0.900 | 1.258 | 12,086 | 8.27 | 171.2 |
| Point w=16 | F Head WL ON | 48,330.0 | 48.28 | 0.275 | 0.677 | 0.925 | 1.540 | 12,178 | 8.21 | 170.0 |
| Async (C4) | A Base Seg | 19,050.3 | 58.20 | 0.176 | 0.333 | 0.560 | 0.934 | 25,500 | 3.92 | 206.8 |
| Async (C4) | B Head Seg | 19,415.7 | 60.01 | 0.175 | 0.333 | 0.579 | 0.923 | 25,451 | 3.93 | 202.5 |
| Async (C4) | C Base WL OFF | 18,551.9 | 53.48 | 0.180 | 0.408 | 0.656 | 1.134 | 26,459 | 3.78 | 201.5 |
| Async (C4) | D Head WL OFF | 18,919.2 | 53.83 | 0.181 | 0.372 | 0.648 | 1.149 | 26,394 | 3.79 | 200.1 |
| Async (C4) | E Base WL ON | 18,913.2 | 54.31 | 0.181 | 0.409 | 0.641 | 1.173 | 26,746 | 3.74 | 199.0 |
| Async (C4) | F Head WL ON | 18,369.5 | 54.51 | 0.184 | 0.380 | 0.669 | 1.153 | 26,538 | 3.77 | 203.9 |
| Batch16 w=16 | A Base Seg | 418,279.2 | 7.59 | 0.586 | 0.905 | 1.459 | 1.781 | 557 | 179.53 | 440.7 |
| Batch16 w=16 | B Head Seg | 412,616.9 | 7.49 | 0.587 | 0.992 | 1.375 | 1.509 | 576 | 173.61 | 422.6 |
| Batch16 w=16 | C Base WL OFF | 395,216.5 | 7.26 | 0.625 | 0.842 | 1.187 | 1.284 | 420 | 238.10 | 603.9 |
| Batch16 w=16 | D Head WL OFF | 389,234.4 | 7.20 | 0.627 | 0.892 | 1.450 | 1.559 | 423 | 236.41 | 622.1 |
| Batch16 w=16 | E Base WL ON | 392,679.3 | 7.30 | 0.634 | 0.882 | 1.425 | 1.558 | 419 | 238.66 | 619.6 |
| Batch16 w=16 | F Head WL ON | 392,693.0 | 7.26 | 0.624 | 0.842 | 1.320 | 1.504 | 419 | 238.66 | 608.9 |

## 4. Paired per-repetition medians (`wins/5`)

Lower is better for CPU/put, P50, P99, and Sync Interval; higher is better for throughput.

| Workload | Comparison | Throughput | CPU/put | P50 Latency | P99 Latency | Sync Interval |
|---|---|---:|---:|---:|---:|---:|
| Point w=8 | B vs A | +0.19% (3/5) | +0.41% (1/5) | +0.48% (2/5) | -1.36% (3/5) | -0.27% (3/5) |
| Point w=8 | D vs C | +0.22% (3/5) | -2.29% (5/5) | +1.30% (2/5) | +1.24% (2/5) | -0.78% (3/5) |
| Point w=8 | D vs B | -7.08% (0/5) | -11.45% (5/5) | +5.70% (0/5) | +9.46% (0/5) | +6.89% (0/5) |
| Point w=8 | E vs C | +0.15% (4/5) | +0.27% (2/5) | +0.86% (1/5) | +1.14% (2/5) | -0.08% (4/5) |
| Point w=8 | F vs D | -0.67% (1/5) | +0.95% (0/5) | +0.30% (2/5) | +1.22% (2/5) | +0.84% (1/5) |
| Point w=16 | B vs A | -0.93% (2/5) | +1.51% (0/5) | +1.73% (2/5) | +0.98% (2/5) | +0.62% (2/5) |
| Point w=16 | D vs C | -0.71% (1/5) | -0.31% (3/5) | +0.72% (1/5) | -2.76% (3/5) | -0.21% (3/5) |
| Point w=16 | D vs B | -11.34% (0/5) | -11.77% (5/5) | +9.42% (0/5) | +16.51% (0/5) | +9.46% (0/5) |
| Point w=16 | E vs C | -2.31% (1/5) | +1.04% (2/5) | +2.01% (0/5) | -4.36% (5/5) | +2.52% (1/5) |
| Point w=16 | F vs D | -1.74% (1/5) | -0.55% (4/5) | +2.00% (0/5) | +1.05% (2/5) | +2.39% (1/5) |
| Async (C4) | B vs A | +1.84% (3/5) | +2.79% (1/5) | -0.84% (3/5) | +2.99% (1/5) | -2.08% (3/5) |
| Async (C4) | D vs C | +1.27% (4/5) | +0.77% (0/5) | -0.21% (3/5) | +0.03% (2/5) | -1.27% (4/5) |
| Async (C4) | D vs B | -1.94% (0/5) | -10.39% (5/5) | +3.50% (1/5) | +9.93% (0/5) | -1.97% (5/5) |
| Async (C4) | E vs C | +0.71% (3/5) | +0.78% (1/5) | -0.31% (3/5) | -2.91% (4/5) | -0.89% (4/5) |
| Async (C4) | F vs D | -2.56% (1/5) | +1.50% (0/5) | +1.43% (1/5) | +1.32% (2/5) | +1.88% (1/5) |
| Batch16 w=16 | B vs A | -0.72% (2/5) | +0.07% (2/5) | +1.26% (2/5) | -9.49% (4/5) | -0.17% (3/5) |
| Batch16 w=16 | D vs C | -0.24% (2/5) | +0.09% (2/5) | +0.25% (2/5) | +8.83% (2/5) | +1.34% (2/5) |
| Batch16 w=16 | D vs B | -4.91% (0/5) | -5.17% (5/5) | +8.38% (0/5) | +4.11% (2/5) | +47.26% (0/5) |
| Batch16 w=16 | E vs C | -0.86% (2/5) | +0.60% (2/5) | +0.78% (2/5) | -2.67% (3/5) | +4.00% (2/5) |
| Batch16 w=16 | F vs D | +0.55% (3/5) | +0.56% (1/5) | +0.05% (2/5) | -8.26% (3/5) | -0.44% (3/5) |

Win counts (`wins/5`) use unrounded JSON float values; pairs where raw precision differs from displayed rounding:
- `Point w=8` `B vs A` `p50`: `2/5` raw vs `1/5` at displayed precision.
- `Async (C4)` `D vs C` `p50`: `3/5` raw vs `1/5` at displayed precision.
- `Async (C4)` `D vs B` `p50`: `1/5` raw vs `0/5` at displayed precision.
- `Async (C4)` `D vs B` `sync_int_us`: `5/5` raw vs `4/5` at displayed precision.
- `Async (C4)` `E vs C` `p50`: `3/5` raw vs `2/5` at displayed precision.
- `Async (C4)` `F vs D` `p50`: `1/5` raw vs `0/5` at displayed precision.
- `Batch16 w=16` `D vs C` `p99`: `2/5` raw vs `1/5` at displayed precision.
- `Batch16 w=16` `E vs C` `p50`: `2/5` raw vs `1/5` at displayed precision.

## 5. Publication 8-stage breakdown (`E Base WL ON` vs `F Head WL ON`, us)

All values are 5-repetition medians of per-run histogram means (`total_ns / count / 1000.0`, in `us`). All 40 `E` and `F` runs had `publish_attribution_overflow_count=0` and `publish_attribution_overflow_ns=0`.

| Workload | Arm | `publish_lock_wait` | `publish_retire_resources` | `publish_coordinator_lock_wait` | `publish_coordinator_state_update` | `publish_coordinator_wake` | `publish_mark_durable` | `publish_retire_guards` | `publish_post_guards` | `publish_unattributed` | `publish_total` | `coalesce_wait` | `frontier_submit_to_cqe` | `fsync_submit_start_to_cqe` |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Point w=8 | E Base WL ON | 0.20 | 5.78 | 0.31 | 1.04 | 3.19 | 0.05 | **17.17** | **1.53** | 1.23 | 30.43 | 56.0 | 39.1 | 44.2 |
| Point w=8 | F Head WL ON | 0.20 | 5.72 | 0.31 | 1.06 | 3.10 | 0.05 | **0.36** | **16.07** | 1.18 | 28.07 | 56.0 | 40.7 | 42.2 |
| Point w=16 | E Base WL ON | 0.16 | 7.60 | 0.45 | 1.40 | 3.51 | 0.06 | **14.06** | **2.56** | 1.31 | 31.01 | 56.1 | 43.1 | 40.0 |
| Point w=16 | F Head WL ON | 0.17 | 7.73 | 0.49 | 1.45 | 3.35 | 0.06 | **1.64** | **12.09** | 1.31 | 28.29 | 57.4 | 42.7 | 40.9 |
| Async (C4) | E Base WL ON | 0.20 | 3.29 | 0.31 | 0.95 | 0.54 | 0.06 | 0.36 | 2.65 | 1.19 | 9.34 | 37.4 | 40.1 | 43.5 |
| Async (C4) | F Head WL ON | 0.21 | 3.29 | 0.33 | 1.01 | 0.53 | 0.06 | 0.30 | 2.71 | 1.24 | 9.70 | 38.4 | 39.6 | 46.6 |
| Batch16 w=16 | E Base WL ON | 0.13 | 8.72 | 0.29 | 1.55 | 4.15 | 0.07 | **45.45** | **2.40** | 1.40 | 64.79 | 251.6 | 45.0 | 131.6 |
| Batch16 w=16 | F Head WL ON | 0.16 | 8.51 | 0.40 | 1.61 | 4.15 | 0.08 | **1.14** | **42.26** | 1.42 | 59.49 | 247.5 | 48.1 | 129.4 |

## 6. Per-repetition raw results (all 120 runs)

<details>
<summary>Per-repetition throughput (puts/s) and P50 / P99 latency (ms) across all 4 workloads</summary>

### Point w=8

| Rep | A Base Seg (puts/s \| P50 \| P99) | B Head Seg | C Base WL OFF | D Head WL OFF | E Base WL ON | F Head WL ON |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 34,066.9 (0.210 / 0.646) | 35,042.9 (0.205 / 0.630) | 32,111.7 (0.222 / 0.782) | 31,457.3 (0.227 / 0.762) | 32,643.0 (0.218 / 0.777) | 31,412.3 (0.225 / 0.755) |
| 2 | 34,108.1 (0.204 / 0.745) | 33,904.0 (0.209 / 0.721) | 31,435.5 (0.219 / 0.752) | 31,503.4 (0.222 / 0.789) | 31,440.4 (0.221 / 0.803) | 31,291.0 (0.222 / 0.807) |
| 3 | 34,420.0 (0.205 / 0.731) | 34,484.9 (0.205 / 0.721) | 32,296.9 (0.219 / 0.747) | 32,582.1 (0.216 / 0.763) | 31,609.6 (0.223 / 0.756) | 31,977.7 (0.221 / 0.772) |
| 4 | 33,318.9 (0.208 / 0.721) | 33,757.5 (0.209 / 0.757) | 31,046.9 (0.220 / 0.811) | 31,574.6 (0.218 / 0.765) | 31,109.5 (0.220 / 0.842) | 30,547.9 (0.219 / 0.911) |
| 5 | 34,713.8 (0.206 / 0.633) | 33,494.6 (0.211 / 0.724) | 31,654.8 (0.220 / 0.795) | 31,071.9 (0.223 / 0.805) | 31,703.1 (0.225 / 0.740) | 32,182.7 (0.217 / 0.780) |

### Point w=16

| Rep | A Base Seg (puts/s \| P50 \| P99) | B Head Seg | C Base WL OFF | D Head WL OFF | E Base WL ON | F Head WL ON |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 56,538.5 (0.239 / 0.755) | 55,141.3 (0.249 / 0.783) | 49,658.1 (0.268 / 0.937) | 49,397.3 (0.270 / 0.911) | 48,301.9 (0.277 / 0.888) | 48,539.6 (0.275 / 0.908) |
| 2 | 55,555.8 (0.243 / 0.798) | 54,714.3 (0.250 / 0.782) | 49,853.1 (0.267 / 0.938) | 49,375.9 (0.269 / 0.898) | 48,702.9 (0.272 / 0.912) | 48,265.4 (0.275 / 0.947) |
| 3 | 55,701.0 (0.246 / 0.766) | 55,774.7 (0.245 / 0.786) | 48,938.2 (0.270 / 0.982) | 49,434.5 (0.269 / 0.916) | 49,371.6 (0.271 / 0.900) | 48,330.0 (0.276 / 0.925) |
| 4 | 54,916.5 (0.249 / 0.795) | 55,156.3 (0.247 / 0.776) | 48,672.5 (0.271 / 0.993) | 47,174.9 (0.273 / 1.033) | 47,765.1 (0.277 / 0.949) | 47,953.6 (0.274 / 0.970) |
| 5 | 56,064.4 (0.243 / 0.765) | 55,540.8 (0.247 / 0.772) | 49,595.0 (0.270 / 0.890) | 49,244.1 (0.271 / 0.907) | 48,233.2 (0.277 / 0.887) | 48,566.0 (0.275 / 0.921) |

### Async (C4)

| Rep | A Base Seg (puts/s \| P50 \| P99) | B Head Seg | C Base WL OFF | D Head WL OFF | E Base WL ON | F Head WL ON |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 19,050.3 (0.176 / 0.555) | 19,415.7 (0.175 / 0.571) | 18,871.5 (0.179 / 0.681) | 18,907.8 (0.182 / 0.619) | 18,213.7 (0.182 / 0.661) | 18,336.3 (0.184 / 0.669) |
| 2 | 18,844.6 (0.180 / 0.593) | 19,747.4 (0.173 / 0.497) | 19,189.7 (0.180 / 0.629) | 18,994.5 (0.181 / 0.634) | 19,096.0 (0.180 / 0.638) | 19,114.9 (0.181 / 0.642) |
| 3 | 19,638.2 (0.171 / 0.551) | 19,023.7 (0.180 / 0.579) | 18,369.9 (0.180 / 0.652) | 18,919.2 (0.180 / 0.652) | 19,377.5 (0.176 / 0.623) | 18,369.5 (0.183 / 0.669) |
| 4 | 19,627.0 (0.170 / 0.560) | 19,549.4 (0.173 / 0.594) | 18,551.9 (0.183 / 0.666) | 19,169.5 (0.179 / 0.648) | 18,683.4 (0.183 / 0.641) | 18,678.9 (0.184 / 0.627) |
| 5 | 18,274.8 (0.183 / 0.625) | 18,610.1 (0.182 / 0.627) | 18,304.4 (0.182 / 0.656) | 18,536.1 (0.182 / 0.689) | 18,913.2 (0.181 / 0.647) | 18,312.2 (0.184 / 0.677) |

### Batch16 w=16

| Rep | A Base Seg (puts/s \| P50 \| P99) | B Head Seg | C Base WL OFF | D Head WL OFF | E Base WL ON | F Head WL ON |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 388,997.9 (0.623 / 2.675) | 412,616.9 (0.565 / 2.141) | 397,365.2 (0.618 / 1.187) | 396,423.1 (0.623 / 1.292) | 392,679.3 (0.638 / 1.591) | 398,605.6 (0.630 / 1.320) |
| 2 | 418,673.8 (0.580 / 1.459) | 406,635.2 (0.603 / 1.375) | 395,216.5 (0.621 / 1.069) | 397,938.8 (0.616 / 1.450) | 405,621.9 (0.621 / 1.041) | 395,042.3 (0.616 / 1.234) |
| 3 | 418,279.2 (0.563 / 1.440) | 415,247.2 (0.585 / 1.304) | 374,331.3 (0.637 / 2.341) | 389,234.4 (0.634 / 1.656) | 379,392.2 (0.634 / 1.350) | 392,693.0 (0.621 / 1.519) |
| 4 | 422,951.6 (0.586 / 1.048) | 406,614.1 (0.593 / 1.116) | 397,618.9 (0.625 / 0.954) | 386,630.4 (0.627 / 0.954) | 394,203.9 (0.630 / 1.431) | 374,263.9 (0.638 / 1.730) |
| 5 | 406,900.2 (0.611 / 2.080) | 414,287.5 (0.587 / 1.724) | 384,897.6 (0.635 / 1.573) | 377,101.2 (0.640 / 1.795) | 351,940.4 (0.671 / 1.425) | 387,798.5 (0.624 / 0.902) |

</details>

## 7. Conclusions and next steps

1. **`publish_retire_guards` dropped 88.3%–97.9%**, exceeding all stage targets:
   - `Point w=8`: `17.17 -> 0.36 us` (`-97.9%`, target `<= 8 us`)
   - `Point w=16`: `14.06 -> 1.64 us` (`-88.3%`, target `<= 8 us`)
   - `Batch16 w=16`: `45.45 -> 1.14 us` (`-97.5%`, target `<= 20 us`)
2. **Why `publish_total` only fell 7.7%–8.8% and unprofiled throughput stayed near flat**:
   - At the end of `finish_publish` (`kv-engine/src/wal/v8/leader.rs`), `publish_post_guards` includes `coordinator.wake_segment_driver_waiters()`, which acquires `coordinator.inner.state.lock()`.
   - Before PR #660, `retire_frontier_guards_from()` took 14–45 us while newly-woken producers contended on `state.lock()`. After PR #660 cut `retire_frontier_guards_from()` to 0.36–1.64 us, `wake_segment_driver_waiters()` ran immediately afterward and is consistent with absorbing that `state.lock()` contention (`publish_post_guards` rose from `1.53 / 2.56 / 2.40 us` to `16.07 / 12.09 / 42.26 us`), though `wake_segment_driver_waiters()` lock wait itself was not separately instrumented in this run.
   - As a result, unprofiled `D vs C` throughput stayed within noise (`+0.22%` `Point w=8`, `-0.71%` `Point w=16`, `-0.24%` `Batch16 w=16`), with `Point w=8` CPU/put improving `-2.29%` (`5/5`) and `Batch16` P99 showing a `+8.83%` (`2/5`) regression signal.
3. **Next steps**:
   - Merge PR #660 (validates `retire_frontier_guards_from()` reduction with no material throughput regression observed).
   - **P0 — `wake_segment_driver_waiters()` pending-wake atomic fast path**: Worker-local mode also enables `segment_driver_wakes` (`enable_segment_driver()`) for async waiters (`DurabilityStateGuard::drop`), so wake dispatch cannot be skipped by mode. Instead, add a `segment_driver_wakes_pending: AtomicBool` fast path (set under `state.lock()` on enqueue, drained and cleared under `state.lock()`, preserving concurrent enqueue/poison/close wake safety) so sync Point and Batch workloads with no pending async wakers avoid re-acquiring `state.lock()` at the end of `finish_publish`.
   - **P0 — Runner concurrency validation & `Async C32`**: Add a fail-fast assertion on observed `params.threads` in benchmark runners and re-measure `Async C32` (`--threads 32`) alongside the Wake Fast Path GCP validation before proceeding to **U4.3b-2** (`retire_frontier_resources_from()` batching).

## 8. Teardown

The VM (`walbench-u43b1`), SSH firewall rule (`walbench-ssh-u43b1`), isolated VPC (`walbench-u3-vpc`), subnet (`walbench-u3-subnet`), and routes were destroyed and verified absent (`Listed 0 items`).
