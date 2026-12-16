# RFC 039 M7b.5 Experiment 2: Preparation Permit Sweep (18 Non-`bench` Release Runs + 3 Diagnostic Runs, `c4-standard-24-lssd`, 2026-12-16)

## Verdict & Key Findings

**In 18 unprofiled non-`bench` Release runs at `tokio = 8, Async C128, W=128` (`c4-standard-24-lssd` pinned to 16 vCPUs via `taskset -c 0-15` on 4× Local SSD RAID-0, commit `a8c5d857`), increasing `TOYKV_WAL_V8_NATIVE_PREP_PERMITS` from `16 -> 32 -> 64` does NOT recover `armC_async_adm` throughput (`96,720.9 -> 95,868.0 -> 88,730.9 ops/s`, `-28.87% -> -26.65% -> -33.45%` vs `armB_default`, `0/3` wins at every `P`) and worsens `P99` (`2.985 -> 3.137 -> 3.313 ms`). Preparation Permits (`P=16`) are therefore NOT the primary bottleneck.**

1. **Preparation Permit scaling (`P = 16 -> 32 -> 64` at `tokio = 8`)**:
   - `armC_async_adm`: `96,720.9` (`P=16`) → `95,868.0` (`P=32`) → `88,730.9` (`P=64`), with `CPU/put` nearly flat (`45.38 -> 45.47 -> 46.40 µs`, still `-36.89%` to `-38.13%` lower than `armB_default`), while `QD` drops (`4.65 -> 4.35 -> 3.99`).
   - `armB_default`: remains flat across `P = 16 / 32 / 64` (`134,269.4 / 130,701.9 / 133,193.7 ops/s`, `73.68 / 73.67 / 74.45 µs` CPU/put).
2. **NVMe device metrics (`wlat` and `writes/op`)**:
   - Per-write NVMe completion latency (`nvme_write_ticks_ms / nvme_writes_completed`) is virtually identical between `armB_default` (`0.055–0.060 ms`) and `armC_async_adm` (`0.059–0.062 ms`).
   - However, `armC_async_adm` issues more NVMe write completions per op (`0.76–0.77` vs `0.63` on `armB_default`).
3. **Separate `bench` diagnostic pass (`armC_async_adm`, `tokio = 8`)**:
   - `P = 16`: `98,905.4 ops/s`, `4,041` commit groups (`69` solo)
   - `P = 32`: `93,616.2 ops/s`, `4,113` commit groups (`64` solo)
   - `P = 64`: `85,812.8 ops/s`, `4,012` commit groups (`78` solo)
4. **Implication for next diagnostic step**:
   - Having ruled out both Tokio worker starvation (`tokio = 8` recovers only ~10K TPS) and `P = 16` Preparation Permits (`P = 32/64` add 0 gain), the remaining ~27% gap points directly to **New Sequencer (`Atomic` + `Bounded Bypass`) vs Original Blocking Pool removal**. Isolate them next (New Sequencer + Original Blocking Pool, and Bounded Bypass `{2, 8, 16}` with Handoff Gap attribution).

---

## Test Setup & Provenance

- **Commit**: `a8c5d8575109262f3995a5545b1d58d576b3b2c9` (PR #749)
- **Arms**:
  - `armB_default`: `--no-default-features`
  - `armC_async_adm`: `--no-default-features --features async-admission`
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs, 4× 375 GiB Local SSDs in RAID-0 `/dev/md/test-ssd`, `ext4` mounted at `/mnt/test-ssd`, `us-east1-b`)
- **CPU pinning**: `taskset -c 0-15` (16 vCPUs)
- **Binary**: non-`bench` Release (verified `wal_runtime_counters_available: false` and `v8_native_prep_permits == P` in all 18 formal run JSONs)
- **Fixed Workload**: `wal_async_point`, `--threads 128`, `--tokio-threads 8`, `--pitr-format v8 --wal --pitr --wal-io-mode parallel --value-size 1024 --compaction none --num 100000 --latency-sample-every 10 --output json`, `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS ∈ {16, 32, 64}`.
- **Raw archive verification**: `21/21` completed (`summary.json`: `complete: true`, `planned_runs: 21`, `completed_runs: 21`, `failed_runs: 0`; `remote-exit.json`: `failed: false`, `runs_started: 21`), archive SHA-256 `5a29858bd02075d42653d028cfb5f46a4b8ff9646727387bb29cdc260e383a1d`.

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 18 formal non-`bench` run records and `/proc/diskstats` metrics
- [`summary_medians.csv`](summary_medians.csv) — 6-cell 3-rep medians plus 3 paired `C_vs_B` deltas

---

## 6-Cell Medians (3 Reps Each, Non-`bench` Release, `tokio=8 Async C128 W128`)

| `P` | Arm | TPS `bench_s` | TPS `elapsed_s` | CPU/put (µs) | Cores `bn / el` | P99 (ms) | BW `bn / el` (MiB/s) | `QD_bn` | `wlat` (ms) | `writes/op` |
| :---: | :--- | ---: | ---: | ---: | :---: | ---: | :---: | ---: | ---: | ---: |
| 16 | `armB_default` | **134,269.4** | **113,698.1** | 73.68 | `9.89 / 8.38` | **1.958** | `1114.6 / 943.8` | 4.67 | 0.055 | 0.63 |
| 16 | `armC_async_adm` | 96,720.9 | 86,058.4 | **45.38** | `4.39 / 3.90` | 2.985 | `805.1 / 716.3` | 4.65 | 0.062 | 0.77 |
| 32 | `armB_default` | 130,701.9 | 111,341.7 | 73.67 | `9.63 / 8.07` | 1.978 | `1086.4 / 925.5` | 4.98 | 0.060 | 0.63 |
| 32 | `armC_async_adm` | 95,868.0 | 82,774.7 | 45.47 | `4.38 / 3.79` | 3.137 | `798.2 / 689.2` | 4.35 | 0.060 | 0.76 |
| 64 | `armB_default` | 133,193.7 | 107,900.1 | 74.45 | `9.82 / 7.94` | 1.974 | `1104.8 / 895.0` | 4.56 | 0.056 | 0.63 |
| 64 | `armC_async_adm` | 88,730.9 | 77,088.9 | 46.40 | `4.12 / 3.59` | 3.313 | `737.1 / 640.4` | 3.99 | 0.059 | 0.76 |

---

## Paired `C_async_adm` vs `B_default` Deltas (Median of 3 Reps)

| `P` | TPS `bench_s` | Wins | CPU/put | P99 | P99.9 | QD |
| :---: | ---: | :---: | ---: | ---: | ---: | ---: |
| 16 | -28.87% | 0/3 | -38.13% | +52.44% | +87.27% | +2.11% |
| 32 | -26.65% | 0/3 | -36.89% | +58.61% | +50.10% | -10.78% |
| 64 | -33.45% | 0/3 | -36.98% | +69.29% | +75.93% | -13.50% |
