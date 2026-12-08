# RFC 034 Point Group Formation: 30-run Coalesce Mode GCP report (2026-12-08)

Follow-up to the [U4.3b-1 120-run Wake Fast Path A/B GCP report](rfc-034-u4-3b1-wake-ab-120-gcp-20261208.md), isolating the effect of `TOYKV_BENCH_V8_WORKER_COALESCE` (`dynamic`, `off`, `100us`) on `Point w=8` and `Point w=16` group formation (`Puts/Sync`, `Sync Interval`, throughput, `CPU/put`, and tail latency) on merged `main` without modifying production code.

## Provenance and Environment

- **Source commit (`main`, PR #661 merged)**: `52be2eac048748a51f63bed4643b48514bba01da` (`write-perf` SHA-256: `03bbe0f7621c2b2e7dfc42e05c92c167d3a6a60d971fe57fd520166a060155db`, `--features bench`)
- **Local raw archive**: `bench-results/gcp-wal-gf30-coalesce-20261208/gf30-coalesce-30.tar.gz` (25,618 bytes), SHA-256 `b8acd82ddcaa533d738488ff18273c7e3ee8792277bf9df0207a8370791bbb18`. The transferred archive checksum passed `sha256sum -c` verification against `bench-results/gcp-wal-gf30-coalesce-20261208/gf30-coalesce-30.tar.gz.sha256`, and both the archive and checksum metadata are retained locally.
- **GCP VM & Storage**: `c4-standard-16-lssd` (`us-central1-b`, 16 vCPUs, `Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`), image `ubuntu-2404-noble-amd64-v20261205` (Ubuntu 24.04.5 LTS, kernel `7.0.0-1021-gcp`), `50 GB hyperdisk-balanced` boot disk, data volume on 2 x 375 GiB NVMe Local SSDs in RAID0 `/dev/md127` (512K chunk, `ext4`, `mount -o discard`).
- **Observed I/O metadata (all 30 runs)**: `wal_io_stable=true`, `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `worker_durability_state_mode=worker_local`, `worker_fsync_mode=io_uring`, `worker_critical_path_enabled=false`, `coalesce_ready_target=8`, `coalesce_target_policy=point_only` (both `wal_io_start` and `wal_io_end`; `coalesce_ready_target_hits=0` and `coalesce_target_eligible_cycles=0` across all 30 runs). Per-arm `TOYKV_BENCH_V8_WORKER_COALESCE`:
  - `A`: `gf30_wl_dynamic` (`worker_coalesce_mode=dynamic`)
  - `B`: `gf30_wl_off` (`worker_coalesce_mode=off`)
  - `C`: `gf30_wl_100us` (`worker_coalesce_mode=100us`)

## 1. SSD qualification gate

`Segment`, unprofiled, `num=100,000`:

| Workload | puts/s | CPU/put (us) | Syncs | wal_io_stable |
|---|---:|---:|---:|---|
| Point w=16 | 50,630.6 | 56.31 | 11,898 | true |
| Point w=32 | 63,783.9 | 75.94 | 9,135 | true |

Both qualification workloads passed (`Point w=16 >= 45,000`, `Point w=32 >= 58,000`, `wal_io_stable=true`).

## 2. Benchmark plan and verification

Suite `v8-point-group-formation-coalesce-30`: **2 workloads (`Point w=8`, `Point w=16`) x 3 arms (`A: dynamic`, `B: off`, `C: 100us`) x 5 counterbalanced repetitions = 30 planned runs** (`--bench wal_concurrent`, `--threads 8`/`16`, `num=100,000`, `value_size=1024`, `target_sst_size=2147483648`, `compaction=none`, `latency_sample_every=10`, `--wal --pitr --pitr-format v8 --wal-io-mode parallel`).

Pre-teardown verification passed locally: `summary.json` reports `complete=true` with `runs_planned=30`, `runs_started=30`, and `runs_completed=30`; `remote-exit.json` reports `failed=false` and `runs_started=30`; and all 30 planned run IDs in `benchmark-plan.json` have a valid `result.json` (`exit_code=0`, `wal_io_stable=true`, `params.threads` matching `8`/`16`, and `worker_coalesce_mode` matching the arm's expected setting) and matching `run-metadata.json`.

## 3. Median throughput, CPU/put, latency, and sync metrics

| Workload | Arm | puts/s | CPU/put (us) | P50 (ms) | P95 (ms) | P99 (ms) | P99.9 (ms) | Syncs | Puts/Sync | Sync Interval (us) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Point w=8 | A Dynamic | 31,320.7 | 41.70 | 0.223 | 0.437 | 0.704 | 1.264 | 14,257 | 7.01 | 223.6 |
| Point w=8 | B Off | **33,205.6** | **39.88** | **0.213** | 0.449 | 0.755 | 1.235 | 30,345 | 3.30 | **99.5** |
| Point w=8 | C 100us | 30,964.6 | 41.62 | 0.225 | 0.431 | 0.738 | 1.350 | 14,591 | 6.85 | 220.6 |
| Point w=16 | A Dynamic | **51,742.7** | 47.65 | **0.264** | 0.641 | 0.857 | 1.296 | 12,883 | 7.76 | 150.2 |
| Point w=16 | B Off | 50,824.9 | **46.89** | 0.268 | 0.684 | 0.904 | 1.251 | 17,705 | 5.65 | **111.1** |
| Point w=16 | C 100us | 51,709.0 | 48.33 | 0.265 | 0.647 | 0.839 | 1.772 | 12,916 | 7.74 | 150.1 |

## 4. Paired per-repetition medians (`wins/5`)

Higher is better for Throughput and Puts/Sync; lower is better for CPU/put, P50, P99, P99.9, and Sync Interval.

| Workload | Comparison | Throughput | CPU/put | P50 Latency | P99 Latency | P99.9 Latency | Puts/Sync | Sync Interval |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Point w=8 | B (Off) vs A (Dynamic) | **+6.10% (5/5)** | **-4.63% (5/5)** | **-4.45% (5/5)** | +5.41% (0/5) | -9.76% (3/5) | -53.22% (0/5) | -55.39% (5/5) |
| Point w=8 | C (100us) vs A (Dynamic) | -0.61% (2/5) | -0.02% (3/5) | +0.24% (1/5) | +2.61% (0/5) | -1.16% (3/5) | -1.86% (0/5) | -2.23% (5/5) |
| Point w=8 | C (100us) vs B (Off) | -5.40% (0/5) | +4.08% (0/5) | +5.15% (0/5) | -2.66% (4/5) | +2.07% (2/5) | +108.24% (5/5) | +120.31% (0/5) |
| Point w=16 | B (Off) vs A (Dynamic) | -1.79% (0/5) | -1.48% (4/5) | +1.19% (0/5) | +2.91% (0/5) | -5.91% (4/5) | -27.26% (0/5) | -26.18% (5/5) |
| Point w=16 | C (100us) vs A (Dynamic) | -0.54% (1/5) | +0.91% (2/5) | -0.36% (3/5) | -1.02% (4/5) | +20.83% (2/5) | -0.14% (2/5) | +0.81% (2/5) |
| Point w=16 | C (100us) vs B (Off) | +1.61% (5/5) | +2.67% (0/5) | -1.35% (4/5) | -3.82% (5/5) | +0.99% (2/5) | +37.20% (5/5) | +35.03% (0/5) |

Win counts (`wins/5`) use unrounded JSON float values; pairs where raw precision differs from displayed rounding:
- `Point w=8` `C vs A` `p50`: `1/5` raw vs `0/5` at displayed precision.
- `Point w=16` `C vs A` `puts_per_sync`: `2/5` raw vs `1/5` at displayed precision.

## 5. Per-repetition raw results (all 30 runs)

<details>
<summary>Per-repetition throughput (puts/s) and P50 / P99 / Puts/Sync across all 30 runs</summary>

### Point w=8

| Rep | A Dynamic (puts/s \| P50 \| P99 \| Puts/Sync) | B Off | C 100us |
|---:|---:|---:|---:|
| 1 | 31,041.0 (0.222 / 0.698 / 7.06) | 33,205.6 (0.213 / 0.730 / 3.30) | 31,900.5 (0.224 / 0.711 / 6.97) |
| 2 | 31,049.4 (0.223 / 0.720 / 7.04) | 33,514.0 (0.213 / 0.755 / 3.27) | 30,859.9 (0.225 / 0.739 / 6.81) |
| 3 | 31,320.7 (0.224 / 0.704 / 6.98) | 33,232.6 (0.214 / 0.742 / 3.31) | 31,438.2 (0.225 / 0.706 / 6.85) |
| 4 | 31,369.7 (0.223 / 0.702 / 7.01) | 32,425.7 (0.220 / 0.781 / 3.28) | 30,673.2 (0.223 / 0.790 / 6.83) |
| 5 | 31,437.7 (0.225 / 0.707 / 7.01) | 32,842.7 (0.213 / 0.782 / 3.31) | 30,964.6 (0.225 / 0.738 / 6.89) |

### Point w=16

| Rep | A Dynamic (puts/s \| P50 \| P99 \| Puts/Sync) | B Off | C 100us |
|---:|---:|---:|---:|
| 1 | 51,988.8 (0.266 / 0.842 / 7.74) | 50,405.1 (0.269 / 0.867 / 5.67) | 51,709.0 (0.265 / 0.833 / 7.77) |
| 2 | 51,742.7 (0.264 / 0.867 / 7.77) | 51,089.8 (0.268 / 0.904 / 5.67) | 51,333.4 (0.263 / 0.870 / 7.77) |
| 3 | 51,389.1 (0.265 / 0.857 / 7.77) | 50,824.9 (0.267 / 0.868 / 5.65) | 52,323.7 (0.263 / 0.836 / 7.74) |
| 4 | 51,502.1 (0.264 / 0.887 / 7.76) | 50,581.8 (0.271 / 0.909 / 5.62) | 51,396.0 (0.267 / 0.842 / 7.71) |
| 5 | 52,297.3 (0.264 / 0.845 / 7.75) | 51,219.4 (0.264 / 0.916 / 5.64) | 51,742.0 (0.266 / 0.839 / 7.74) |

</details>

## 6. Conclusions and next steps

1. **`dynamic` matched `100us` on throughput/sync cadence here, but is not equivalent across all workloads or extreme tail**: `C (100us)` vs `A (dynamic)` shows `-0.61%` throughput (`2/5` wins) on `Point w=8` and `-0.54%` (`1/5` wins) on `Point w=16`, with nearly identical `Puts/Sync` (`6.85` vs `7.01` at `w=8`; `7.74` vs `7.76` at `w=16`) and `Sync Interval` (`220.6` vs `223.6 us` at `w=8`; `150.1` vs `150.2 us` at `w=16`). However, `Point w=16` `P99.9` median was higher for `C (100us)` than `A (dynamic)` (`1.772 ms` vs `1.296 ms`; paired `+20.83%`, `2/5` wins). Overall, this alignment on throughput/`Puts/Sync` reflects `coalesce_budget_from_last_sync()` selecting `100 us` when `last_sync_latency < 100 us`, and does **not** imply `dynamic` equals `100us` under heavier sync latencies (where `last_sync_latency >= 100 us` switches `dynamic` to `400 us`).
2. **`off` reveals a sharp `w=8` vs `w=16` trade-off (`Puts/Sync` must be weighed against `Sync Interval` and `P99`)**:
   - Larger `Puts/Sync` is not unconditionally better; throughput scales approximately with `(Puts/Sync) / Sync Interval` while tail latency constrains aggressive uncoalesced flushing. Note that `Sync Interval` measures the average wall-clock interval between sync completions (`duration / sync_count`) rather than direct per-group coalescing wait time.
   - On **`Point w=8`**, disabling coalescing (`off`) cuts `Sync Interval` by `-55.39%` (`223.6 -> 99.5 us`). Even though `Puts/Sync` drops by `-53.22%` (`7.01 -> 3.30`, `30,345` vs `14,257` syncs), throughput rises **`+6.10%` (`5/5` wins, `33,205.6` puts/s)** and `CPU/put` drops **`-4.63%` (`5/5` wins, `39.88 us`)** with `-4.45%` P50 (`5/5`), at the cost of `+5.41%` P99 (`0/5`).
   - On **`Point w=16`**, disabling coalescing (`off`) trims `Sync Interval` by `-26.18%` (`150.2 -> 111.1 us`) while reducing `Puts/Sync` by `-27.26%` (`7.76 -> 5.65`), resulting in `-1.79%` throughput (`0/5` wins) and `+2.91%` P99 (`0/5` wins) despite `-1.48%` `CPU/put` (`4/5`).
3. **Next steps**:
   - **50-run intermediate coalesce budget sweep (P0)**: Add bench-only `10us`, `25us`, and `50us` values alongside `off` and `100us` on `Point w=8` and `Point w=16` (5 repetitions each = 50 runs), keeping `coalesce_ready_target=8` / `point_only` fixed and recorded, to locate the optimal wait window before designing an adaptive group-formation policy.
   - **U4.3b-2 Resource Retirement (independent slice)**: Batch `retire_frontier_resources_from()` once the Point Group Formation window is characterized, keeping `Puts/Sync` in acceptance checks.
