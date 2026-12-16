# RFC 039 M7b.5 Experiment 1: Tokio Worker Sweep (24 Non-`bench` Release Runs + 4 Diagnostic Runs, `c4-standard-24-lssd`, 2026-12-16)

## Verdict & Key Findings

**In 24 unprofiled non-`bench` Release runs at `Async C128, W=128, P=16` (`c4-standard-24-lssd` pinned to 16 vCPUs via `taskset -c 0-15` on 4× Local SSD RAID-0, commit `a8c5d857`), increasing Tokio workers from `4 -> 8` recovers ~10K TPS on `armC_async_adm` (`85,184.9 -> 95,442.7 ops/s`, `+12.0%`), raises active CPU cores from `2.91 -> 3.77`, and narrows the paired gap vs `armB_default` from `-34.41%` to `-27.11%` (with NVMe `QD` matching `armB` at `4.65` vs `4.46`). However, scaling past `tokio = 8` (`12, 16`) regresses throughput (`89.9K` / `87.3K`) while `CPU/put` climbs (`37.17 -> 58.90 µs`). Thus, 4 Tokio workers explained only ~10K TPS of the gap; ~35.5K TPS (`-27.11%`) remains missing at `tokio = 8`, pointing to Preparation Permits (`P=16`) or Sequencer/Bounded-Bypass scheduling.**

1. **`armC_async_adm` scaling across Tokio workers (`4 -> 8 -> 12 -> 16`)**:
   - `tokio = 4 -> 8`: `bench_s` TPS rises `+12.0%` (`85,184.9 -> 95,442.7 ops/s`), `P99` improves (`3.485 -> 3.046 ms`), `QD` rises (`3.84 -> 4.65`), and active `elapsed_s` CPU cores rise (`2.91 -> 3.77` cores).
   - `tokio = 8 -> 12 -> 16`: `bench_s` TPS drops (`95,442.7 -> 89,914.3 -> 87,258.0 ops/s`) while `CPU/put` increases monotonically (`37.17 -> 45.93 -> 54.53 -> 58.90 µs`), narrowing the CPU savings vs `armB_default` from `-40.45%` (`tokio=4`) to `-25.72%` (`tokio=16`).
2. **`armB_default` (Mutex + Blocking Pool) across Tokio workers**:
   - Peaks at `tokio = 4` (`133,042.0 ops/s`, `62.66 µs` CPU/put, `8.34 / 7.15` `bench_s / elapsed_s` cores) and edges down slightly at `tokio = 8..16` (`128.2K–130.9K`, `76.55–79.65 µs` CPU/put).
3. **Separate `bench` diagnostic pass (`armC_async_adm`, `Async C128 W128 P16`)**:
   - `tokio = 4`: `83,828.6 ops/s`, `4,184` commit groups
   - `tokio = 8`: `93,851.2 ops/s`, `3,826` commit groups
   - `tokio = 12`: `91,630.0 ops/s`, `4,279` commit groups
   - `tokio = 16`: `87,597.0 ops/s`, `4,522` commit groups

---

## Test Setup & Provenance

- **Commit**: `a8c5d8575109262f3995a5545b1d58d576b3b2c9` (PR #749)
- **Arms**:
  - `armB_default`: `--no-default-features` (default Mutex + Blocking Pool)
  - `armC_async_adm`: `--no-default-features --features async-admission`
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs, 4× 375 GiB Local SSDs in RAID-0 `/dev/md/test-ssd`, `ext4` mounted at `/mnt/test-ssd`, `us-east1-b`)
- **CPU pinning**: `taskset -c 0-15` (16 vCPUs)
- **Binary**: non-`bench` Release (verified `wal_runtime_counters_available: false` in all 24 formal run JSONs)
- **Fixed Workload**: `wal_async_point`, `--threads 128`, `--tokio-threads {4, 8, 12, 16}`, `--pitr-format v8 --wal --pitr --wal-io-mode parallel --value-size 1024 --compaction none --num 100000 --latency-sample-every 10 --output json`, `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`.
- **Raw archive verification**: `28/28` completed (`summary.json`: `complete: true`, `planned_runs: 28`, `completed_runs: 28`, `failed_runs: 0`; `remote-exit.json`: `failed: false`, `runs_started: 28`), archive SHA-256 `be199a9da026962cd3efd4389972efc32521b80abd939a85e28d0956bfcbcbfb`.

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 24 formal non-`bench` run records and `/proc/diskstats` metrics
- [`summary_medians.csv`](summary_medians.csv) — 8-cell 3-rep medians plus 4 paired `C_vs_B` deltas

---

## 8-Cell Medians (3 Reps Each, Non-`bench` Release, `Async C128 W128 P16`)

| `tokio` | Arm | TPS `bench_s` | TPS `elapsed_s` | CPU/put (µs) | Cores `bn / el` | P99 (ms) | P99.9 (ms) | BW `bn / el` (MiB/s) | `QD_bn` |
| :---: | :--- | ---: | ---: | ---: | :---: | ---: | ---: | :---: | ---: |
| 4 | `armB_default` | **133,042.0** | **114,696.2** | 62.66 | `8.34 / 7.15` | **1.935** | **2.740** | `1108.7 / 955.8` | 4.47 |
| 4 | `armC_async_adm` | 85,184.9 | 77,170.3 | **37.17** | `3.20 / 2.91` | 3.485 | 6.338 | `712.0 / 645.0` | 3.84 |
| 8 | `armB_default` | 130,939.3 | 111,093.5 | 76.55 | `9.87 / 8.46` | 2.104 | 3.328 | `1091.3 / 925.9` | 4.46 |
| 8 | `armC_async_adm` | **95,442.7** | **83,813.5** | 45.93 | `4.34 / 3.77` | **3.046** | 4.540 | `797.6 / 700.4` | **4.65** |
| 12 | `armB_default` | 128,215.1 | 110,174.7 | 78.74 | `10.10 / 8.68` | 2.122 | 3.529 | `1070.1 / 919.5` | 4.57 |
| 12 | `armC_async_adm` | 89,914.3 | 80,850.6 | 54.53 | `4.90 / 4.41` | 3.352 | **4.154** | `755.4 / 679.2` | 4.34 |
| 16 | `armB_default` | 128,710.7 | 110,883.3 | 79.65 | `10.26 / 8.83` | 2.035 | 2.528 | `1072.2 / 923.7` | 4.21 |
| 16 | `armC_async_adm` | 87,258.0 | 78,152.7 | 58.90 | `5.16 / 4.60` | 3.297 | 4.928 | `734.8 / 658.1` | 4.19 |

---

## Paired `C_async_adm` vs `B_default` Deltas (Median of 3 Reps)

| `tokio` | TPS `bench_s` | Wins | CPU/put | P99 | P99.9 | QD |
| :---: | ---: | :---: | ---: | ---: | ---: | ---: |
| 4 | -34.41% | 0/3 | -40.45% | +75.48% | +59.46% | -15.56% |
| 8 | **-27.11%** | 0/3 | -39.21% | +47.35% | +54.38% | +3.19% |
| 12 | -30.19% | 0/3 | -31.05% | +58.70% | +17.72% | -2.84% |
| 16 | -32.09% | 0/3 | -25.72% | +61.99% | +94.94% | -1.79% |
