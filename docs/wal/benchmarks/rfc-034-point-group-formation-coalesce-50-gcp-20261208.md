# RFC 034 Point Group Formation: 50-run Coalesce Budget Sweep GCP report (2026-12-08)

Follow-up to the [30-run Coalesce Mode GCP report](rfc-034-point-group-formation-coalesce-30-gcp-20261208.md), adding bench-only `10us`, `25us`, and `50us` values to `TOYKV_BENCH_V8_WORKER_COALESCE` alongside `off` and `100us` to locate the optimal coalescing wait window on `Point w=8` and `Point w=16`.

## Provenance and Environment

- **Source commit (`bench/rfc-034-coalesce-10-25-50us`)**: `72fae415e97b26506c1186d32a959b3ab293b884` (`write-perf` SHA-256: `2b6251f5eb492f1e9f2587a20952451bbe64b9366d11c7066e8fc27d9fbd3571`, `--features bench`)
- **Local raw archive**: `bench-results/gcp-wal-gf50-coalesce-20261208/gf50-coalesce-50.tar.gz` (39,507 bytes), SHA-256 `e93aa09b014948e42e9d10c34345459ab9d612becc91780ec822382598cf343e`. The transferred archive checksum passed `sha256sum -c` verification against `bench-results/gcp-wal-gf50-coalesce-20261208/gf50-coalesce-50.tar.gz.sha256`, and both the archive and checksum metadata are retained locally.
- **GCP VM & Storage**: `c4-standard-16-lssd` (`us-central1-b`, 16 vCPUs, `Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`), image `ubuntu-2404-noble-amd64-v20261205` (Ubuntu 24.04.5 LTS, kernel `7.0.0-1021-gcp`), `50 GB hyperdisk-balanced` boot disk, data volume on 2 x 375 GiB NVMe Local SSDs in RAID0 `/dev/md127` (512K chunk, `ext4`, `mount -o discard`).
- **Observed I/O and coalescing metadata (all 50 runs)**: `wal_io_stable=true`, `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `worker_durability_state_mode=worker_local`, `worker_fsync_mode=io_uring`, `worker_critical_path_enabled=false`, `coalesce_ready_target=8`, `coalesce_target_policy=point_only`. Per-arm `TOYKV_BENCH_V8_WORKER_COALESCE`:
  - `A`: `gf50_wl_off` (`worker_coalesce_mode=off`)
  - `B`: `gf50_wl_10us` (`worker_coalesce_mode=10us`)
  - `C`: `gf50_wl_25us` (`worker_coalesce_mode=25us`)
  - `D`: `gf50_wl_50us` (`worker_coalesce_mode=50us`)
  - `E`: `gf50_wl_100us` (`worker_coalesce_mode=100us`)

## 1. SSD qualification gate

`Segment`, unprofiled, `num=100,000`:

| Workload | puts/s | CPU/put (us) | Syncs | wal_io_stable |
|---|---:|---:|---:|---|
| Point w=16 | 54,454.2 | 55.42 | 11,911 | true |
| Point w=32 | 61,082.8 | 72.18 | 9,189 | true |

Both qualification workloads passed (`Point w=16 >= 45,000`, `Point w=32 >= 58,000`, `wal_io_stable=true`).

## 2. Benchmark plan and verification

Suite `v8-point-group-formation-coalesce-50`: **2 workloads (`Point w=8`, `Point w=16`) x 5 arms (`A: off`, `B: 10us`, `C: 25us`, `D: 50us`, `E: 100us`) x 5 counterbalanced Latin-square repetitions = 50 planned runs** (`--bench wal_concurrent`, `--threads 8`/`16`, `num=100,000`, `value_size=1024`, `target_sst_size=2147483648`, `compaction=none`, `latency_sample_every=10`, `--wal --pitr --pitr-format v8 --wal-io-mode parallel`).

Pre-teardown verification passed locally: `summary.json` reports `complete=true` with `runs_planned=50`, `runs_started=50`, and `runs_completed=50`; `remote-exit.json` reports `failed=false` and `runs_started=50`; and all 50 planned run IDs in `benchmark-plan.json` have a valid `result.json` (`exit_code=0`, `wal_io_stable=true`, `params.threads` matching `8`/`16`, `worker_coalesce_mode` matching the arm's expected setting, `coalesce_ready_target=8`, and `coalesce_target_policy=point_only`) and matching `run-metadata.json`.

## 3. Median throughput, CPU/put, latency, and sync metrics

| Workload | Arm | puts/s | CPU/put (us) | P50 (ms) | P95 (ms) | P99 (ms) | P99.9 (ms) | Syncs | Puts/Sync | Sync Interval (us) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Point w=8 | A `off` | 32,802.0 | 39.84 | 0.213 | 0.493 | 0.750 | 1.345 | 30,536 | 3.27 | 99.8 |
| Point w=8 | B `10us` | **34,432.7** | **38.67** | **0.192** | 0.473 | 0.796 | 1.327 | 24,440 | 4.09 | 119.4 |
| Point w=8 | C `25us` | 33,668.9 | 39.41 | 0.200 | 0.450 | 0.742 | 1.399 | 22,943 | 4.36 | 129.1 |
| Point w=8 | D `50us` | 31,930.0 | 40.87 | 0.215 | 0.450 | 0.766 | **1.180** | 17,875 | 5.59 | 175.2 |
| Point w=8 | E `100us` | 31,828.5 | 41.25 | 0.219 | **0.441** | **0.690** | 1.351 | 14,436 | 6.93 | 217.6 |
| Point w=16 | A `off` | 52,393.1 | **46.50** | 0.259 | 0.671 | 0.876 | 1.507 | 17,694 | 5.65 | 107.8 |
| Point w=16 | B `10us` | **53,723.4** | 47.22 | **0.247** | 0.663 | 0.889 | 1.469 | 14,844 | 6.74 | 124.6 |
| Point w=16 | C `25us` | 53,297.1 | 46.77 | 0.250 | 0.644 | 0.860 | 1.741 | 13,915 | 7.19 | 134.9 |
| Point w=16 | D `50us` | 52,896.9 | 47.36 | 0.252 | 0.647 | 0.864 | **1.321** | 13,368 | 7.48 | 141.4 |
| Point w=16 | E `100us` | 52,534.4 | 48.03 | 0.256 | **0.635** | **0.858** | 1.599 | 12,883 | 7.76 | 147.3 |

## 4. Paired per-repetition medians (`wins/5`)

Higher is better for Throughput and Puts/Sync; lower is better for CPU/put, P50, P99, P99.9, and Sync Interval. All `wins/5` counts match at both raw JSON float precision and displayed rounding.

| Workload | Comparison | Throughput | CPU/put | P50 Latency | P99 Latency | P99.9 Latency | Puts/Sync | Sync Interval |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Point w=8 | `10us` vs `off` | **+4.22% (5/5)** | **-3.16% (5/5)** | **-10.47% (5/5)** | +6.91% (1/5) | -2.99% (4/5) | +24.61% (5/5) | +19.63% (0/5) |
| Point w=8 | `25us` vs `off` | +2.62% (5/5) | -1.59% (5/5) | -5.89% (5/5) | -2.56% (4/5) | +6.29% (2/5) | +33.10% (5/5) | +29.74% (0/5) |
| Point w=8 | `50us` vs `off` | -1.90% (1/5) | +1.84% (0/5) | +0.26% (1/5) | +2.23% (2/5) | -12.26% (4/5) | +70.67% (5/5) | +75.12% (0/5) |
| Point w=8 | `100us` vs `off` | -2.80% (0/5) | +3.82% (0/5) | +2.84% (0/5) | -9.37% (4/5) | +9.16% (2/5) | +111.30% (5/5) | +116.75% (0/5) |
| Point w=8 | `10us` vs `100us` | **+7.22% (5/5)** | **-6.29% (5/5)** | **-12.40% (5/5)** | +15.31% (0/5) | -6.30% (3/5) | -41.02% (0/5) | -44.85% (5/5) |
| Point w=8 | `25us` vs `100us` | +5.46% (5/5) | -4.77% (5/5) | -9.16% (5/5) | +7.52% (1/5) | -5.91% (3/5) | -37.24% (0/5) | -40.79% (5/5) |
| Point w=8 | `50us` vs `100us` | +1.05% (3/5) | -1.57% (5/5) | -1.99% (5/5) | +13.66% (1/5) | -1.46% (4/5) | -19.00% (0/5) | -19.04% (5/5) |
| Point w=16 | `10us` vs `off` | **+3.31% (5/5)** | +1.43% (0/5) | **-4.94% (5/5)** | +3.46% (1/5) | +6.41% (2/5) | +19.30% (5/5) | +15.11% (0/5) |
| Point w=16 | `25us` vs `off` | +1.74% (5/5) | +0.61% (1/5) | -3.23% (5/5) | +1.09% (2/5) | +26.14% (2/5) | +26.96% (5/5) | +24.57% (0/5) |
| Point w=16 | `50us` vs `off` | +1.30% (4/5) | +1.06% (0/5) | -2.62% (5/5) | -1.35% (4/5) | -8.44% (4/5) | +32.46% (5/5) | +30.79% (0/5) |
| Point w=16 | `100us` vs `off` | -0.20% (2/5) | +3.14% (0/5) | -1.12% (3/5) | +3.07% (2/5) | +1.39% (2/5) | +37.43% (5/5) | +37.71% (0/5) |
| Point w=16 | `10us` vs `100us` | **+3.85% (5/5)** | -1.67% (5/5) | **-4.21% (5/5)** | +3.97% (2/5) | -2.22% (3/5) | -13.30% (0/5) | -16.41% (5/5) |
| Point w=16 | `25us` vs `100us` | +1.95% (5/5) | -2.52% (5/5) | -3.32% (5/5) | +0.58% (1/5) | +24.41% (2/5) | -7.42% (0/5) | -8.38% (5/5) |
| Point w=16 | `50us` vs `100us` | +0.69% (5/5) | -1.62% (5/5) | -1.73% (5/5) | -3.88% (3/5) | -14.43% (4/5) | -3.49% (0/5) | -4.18% (5/5) |

## 5. Per-repetition raw results (all 50 runs)

<details>
<summary>Per-repetition throughput (puts/s) and P50 / P99 / Puts/Sync across all 50 runs</summary>

### Point w=8

| Rep | A `off` (puts/s \| P50 \| P99 \| Puts/Sync) | B `10us` | C `25us` | D `50us` | E `100us` |
|---:|---:|---:|---:|---:|---:|
| 1 | 33,053.1 (0.214 / 0.761 / 3.27) | 34,447.6 (0.192 / 0.796 / 4.11) | 33,404.2 (0.202 / 0.742 / 4.43) | 31,853.3 (0.215 / 0.875 / 5.59) | 32,127.3 (0.219 / 0.690 / 6.86) |
| 2 | 33,729.6 (0.211 / 0.727 / 3.27) | 34,091.0 (0.194 / 0.790 / 4.09) | 33,751.4 (0.199 / 0.804 / 4.35) | 31,174.4 (0.218 / 0.860 / 5.56) | 32,005.1 (0.219 / 0.684 / 6.97) |
| 3 | 32,650.1 (0.213 / 0.743 / 3.28) | 34,432.7 (0.190 / 0.796 / 4.09) | 33,504.8 (0.202 / 0.707 / 4.36) | 32,729.8 (0.213 / 0.686 / 5.60) | 31,828.5 (0.218 / 0.746 / 6.93) |
| 4 | 32,485.2 (0.214 / 0.819 / 3.31) | 33,747.7 (0.193 / 0.799 / 4.12) | 33,668.9 (0.199 / 0.810 / 4.29) | 31,930.0 (0.215 / 0.712 / 5.59) | 31,598.7 (0.220 / 0.712 / 6.84) |
| 5 | 32,802.0 (0.213 / 0.750 / 3.27) | 35,467.6 (0.191 / 0.801 / 4.08) | 33,754.8 (0.200 / 0.700 / 4.36) | 32,177.6 (0.212 / 0.766 / 5.63) | 31,434.6 (0.223 / 0.674 / 6.95) |

### Point w=16

| Rep | A `off` (puts/s \| P50 \| P99 \| Puts/Sync) | B `10us` | C `25us` | D `50us` | E `100us` |
|---:|---:|---:|---:|---:|---:|
| 1 | 52,153.9 (0.260 / 0.884 / 5.66) | 54,092.1 (0.246 / 0.889 / 6.74) | 53,711.2 (0.248 / 0.854 / 7.19) | 52,833.5 (0.253 / 0.864 / 7.50) | 51,655.9 (0.256 / 0.916 / 7.77) |
| 2 | 52,427.8 (0.259 / 0.825 / 5.65) | 53,713.6 (0.249 / 0.854 / 6.75) | 53,297.1 (0.251 / 0.878 / 7.16) | 53,683.3 (0.251 / 0.817 / 7.47) | 53,226.1 (0.256 / 0.858 / 7.79) |
| 3 | 52,393.1 (0.259 / 0.876 / 5.63) | 53,723.4 (0.247 / 0.944 / 6.74) | 53,072.0 (0.250 / 0.885 / 7.19) | 53,314.1 (0.252 / 0.836 / 7.49) | 52,959.7 (0.256 / 0.870 / 7.76) |
| 4 | 51,916.3 (0.260 / 0.893 / 5.65) | 53,636.1 (0.247 / 0.890 / 6.68) | 52,878.1 (0.252 / 0.849 / 7.16) | 51,716.7 (0.255 / 0.881 / 7.45) | 51,427.5 (0.262 / 0.848 / 7.72) |
| 5 | 52,640.7 (0.256 / 0.829 / 5.63) | 54,554.5 (0.243 / 0.889 / 6.72) | 53,559.2 (0.248 / 0.860 / 7.23) | 52,896.9 (0.251 / 0.877 / 7.48) | 52,534.4 (0.257 / 0.855 / 7.74) |

</details>

## 6. Conclusions and next steps

Note that `Sync Interval` measures the average wall-clock interval between sync completions (`duration / sync_count`) rather than direct per-group coalescing wait time.

1. **`10us` is the best among tested budgets for throughput and P50 across both `Point w=8` and `Point w=16`**:
   - On **`Point w=8`**, `10us` (`34,432.7 puts/s`) beats both `off` (`+4.22%`, `5/5` wins) and `100us` (`+7.22%`, `5/5` wins), while reducing `CPU/put` to `38.67 us` (`-3.16%` vs `off`, `-6.29%` vs `100us`, `5/5` wins) and `P50` to `0.192 ms` (`-10.47%` vs `off`, `-12.40%` vs `100us`, `5/5` wins). Its trade-off is higher `P99` (`0.796 ms`, `+6.91%` vs `off`, `+15.31%` vs `100us`).
   - On **`Point w=16`**, `10us` (`53,723.4 puts/s`) also beats both `off` (`+3.31%`, `5/5` wins) and `100us` (`+3.85%`, `5/5` wins), with `0.247 ms` `P50` (`-4.94%` vs `off`, `-4.21%` vs `100us`, `5/5` wins) and `-1.67%` `CPU/put` vs `100us` (`5/5` wins).
   - Scope note: this 50-run sweep did not include a direct `Dynamic` arm or a full `Segment` A/B comparison, so it does not by itself authorize changing the production default.
2. **`25us` trades lower `Point w=8` `P99` for lower throughput and higher `Point w=16` `P99.9`**: `25us` delivers `+2.62%` (`5/5`) over `off` / `+5.46%` (`5/5`) over `100us` on `Point w=8` (`33,668.9 puts/s`) and `+1.74%` (`5/5`) over `off` / `+1.95%` (`5/5`) over `100us` on `Point w=16` (`53,297.1 puts/s`), with lower `Point w=8` `P99` than `10us` (`0.742 ms` vs `0.796 ms`), but `Point w=16` `P99.9` was higher (`1.741 ms` median vs `1.469 ms` on `10us`; `+26.14%` vs `off`, `+24.41%` vs `100us`, `2/5` wins).
3. **`50us` and `100us` over-wait on `Point w=8`**: Increasing the budget beyond `25us` sharply raises `Sync Interval` (`129.1 -> 175.2 -> 217.6 us`) and `CPU/put` (`39.41 -> 40.87 -> 41.25 us`) while cutting `Point w=8` throughput (`33,668.9 -> 31,930.0 -> 31,828.5 puts/s`), even as `Puts/Sync` rises (`4.36 -> 5.59 -> 6.93`).
4. **Next steps**:
   - **140-run cross-workload universality validation (P0)**: Evaluate `Dynamic`, `10us`, `25us`, and `Segment` across `Point w=1, 8, 16, 32, 64`, `Async C32`, and `Batch16 w=16` (5 counterbalanced repetitions = 140 runs) before designing any adaptive algorithm or changing production defaults.
   - **U4.3b-2 Resource Retirement**: Proceed as an independent slice after validating short-budget generality.
