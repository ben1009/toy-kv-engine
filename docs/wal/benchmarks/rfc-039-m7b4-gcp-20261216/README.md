# RFC 039 M7b.4: Non-Blocking Admission A/B/C Verification (75 Non-`bench` Release Runs + 2 Diagnostic Runs, `c4-standard-24-lssd`, 2026-12-16)

## Verdict & Key Findings

**In 75 unprofiled non-`bench` Release runs (`c4-standard-24-lssd` pinned to 16 vCPUs via `taskset -c 0-15` on 4× Local SSD RAID-0, `MaxBatch=1`), PR #749's default Mutex path (`armB_default`, `a8c5d857`) is performance-neutral against the pre-PR baseline (`armA_base`, `5b942fb4`), while the experimental `async-admission` feature (`armC_async_adm`) cuts `CPU/put` by `-31.41%` to `-46.71%` but suffers severe high-concurrency throughput regression (`-14.36%` at `C64` and `-34.42%` at `C128`, `0/5` wins) and `+53.84%` / `+74.47%` `P99` latency regression. Do NOT enable `async-admission` by default.**

1. **Default Mutex Path (`armB_default` vs `armA_base`, `--no-default-features`)**:
   - Throughput (`bench_s` TPS) and `CPU/put` remain within noise across all 5 workloads: `-0.06%` (`C16`), `+0.19%` (`C32`), `+0.94%` (`C64`), `-0.53%` (`C128`), and `-0.14%` (`point32`).
   - Confirms that the M7b.4 refactoring (atomic sequencer fast path, reclamation isolation, credit lifecycle fix, and extent lock/slack fixes) introduces zero regression when `async-admission` is disabled.

2. **Experimental `async-admission` (`armC_async_adm` vs `armB_default`)**:
   - **CPU efficiency**: `CPU/put` drops dramatically across all async concurrencies (`-31.41%` at `C16`, `-44.14%` at `C32`, `-46.71%` at `C64`, `-39.61%` at `C128`) and `-3.33%` on `point32`.
   - **Low-concurrency TPS (`C16`, `C32`)**: `+2.16%` (`4/5` wins) at `C16` (`54,948.0 -> 55,617.2 ops/s`) and `-0.26%` (`2/5` wins) at `C32`, though `P99` increases `+9.96%` and `+26.51%`.
   - **High-concurrency collapse (`C64`, `C128`)**: `bench_s` TPS drops **`-14.36%`** at `C64` (`113,248.0 -> 96,723.2 ops/s`, `0/5` wins) and **`-34.42%`** at `C128` (`131,917.1 -> 86,364.7 ops/s`, `0/5` wins), `P99` rises **`+53.84%`** (`C64`) and **`+74.47%`** (`C128`), NVMe `QD` falls (`2.98 -> 2.67` and `4.54 -> 3.74`), and `point32` regresses `-3.86%` (`0/5` wins).
   - **Separate diagnostic `bench` runs (`async_c128_w128_p16`)**: `diag_armB_default` achieved `128,543.2 ops/s` (`65.70 µs` CPU/put, `3,465` commit groups), whereas `diag_armC_async_adm` achieved `86,354.2 ops/s` (`39.48 µs` CPU/put, `3,908` commit groups, `3,908` fsyncs, `71,872` worker eventfd notifications), indicating smaller average batch coalescing and higher sync/wakeup serialization under `async-admission` at high concurrency.

---

## Test Setup & Provenance

- **Arms**:
  - `armA_base`: `5b942fb4446cc943974cccd5386da0ae07ba35ab` (`--no-default-features`)
  - `armB_default`: `a8c5d8575109262f3995a5545b1d58d576b3b2c9` (`--no-default-features`)
  - `armC_async_adm`: `a8c5d8575109262f3995a5545b1d58d576b3b2c9` (`--no-default-features --features async-admission`)
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs, 4× 375 GiB Local SSDs in RAID-0 `/dev/md/test-ssd`, `ext4` mounted at `/mnt/test-ssd`, `us-east1-b`)
- **CPU pinning**: `taskset -c 0-15` (16 vCPUs)
- **Binary**: non-`bench` Release (`cargo build --release --no-default-features ... --package kv-engine --bin write-perf`, verified `wal_runtime_counters_available: false` in all 75 formal run JSONs)
- **WAL & Engine Config**: `--pitr-format v8 --wal --pitr --wal-io-mode parallel --value-size 1024 --compaction none --num 100000 --latency-sample-every 10 --output json`, `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`
- **Formal Matrix (75 runs = 5 workloads × 3 arms × 5 reps, counterbalanced A/B/C order)**:
  - `async_c16_w128_p16`: `wal_async_point`, `--threads 16 --tokio-threads 4`, `W=128`, `P=16`
  - `async_c32_w128_p16`: `wal_async_point`, `--threads 32 --tokio-threads 4`, `W=128`, `P=16`
  - `async_c64_w128_p16`: `wal_async_point`, `--threads 64 --tokio-threads 4`, `W=128`, `P=16`
  - `async_c128_w128_p16`: `wal_async_point`, `--threads 128 --tokio-threads 4`, `W=128`, `P=16`
  - `point32_w32_p4`: `wal_concurrent`, `--threads 32`, `W=32`, `P=4`
- **Separate Diagnostic Pass (2 runs)**: `diag_armB_default` (`--features bench`) and `diag_armC_async_adm` (`--features bench,async-admission`) at `async_c128_w128_p16`.
- **Raw archive verification**: `77/77` completed (`summary.json`: `complete: true`, `planned_runs: 77`, `completed_runs: 77`, `failed_runs: 0`; `remote-exit.json`: `failed: false`, `runs_started: 77`), archive SHA-256 `90f1b43ec3f13aa8675a07b8d0b42eeb4577946fc3583a218c4463e2debaa2bc`.

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 75 formal non-`bench` run records and `/proc/diskstats` metrics (`nvme0n1`–`nvme3n1` aggregated)
- [`summary_medians.csv`](summary_medians.csv) — 15-cell 5-rep medians plus 15 paired deltas (`B_vs_A`, `C_vs_B`, `C_vs_A`)

---

## 15-Cell Medians (5 Reps Each, Non-`bench` Release)

Values are 5-rep medians from [`summary_medians.csv`](summary_medians.csv). `BW bn / el` is `nvme_write_mib` divided by `bench_s` (`ops / ops_per_sec`) and `elapsed_s`, respectively.

| Workload | Config | Arm | TPS `bench_s` (ops/s) | TPS `elapsed_s` (ops/s) | CPU/put (µs) | P99 (ms) | P99.9 (ms) | BW `bn / el` (MiB/s) | `QD_bn` |
| :--- | :---: | :--- | ---: | ---: | ---: | ---: | ---: | :---: | ---: |
| `async_c16_w128_p16` | `W128 / P16` | `armA_base` | 55,010.3 | 50,369.9 | 51.22 | **0.787** | 2.515 | `495.3 / 453.5` | 1.27 |
| `async_c16_w128_p16` | `W128 / P16` | `armB_default` | 54,948.0 | 50,432.3 | 50.70 | 0.807 | 1.880 | `495.3 / 454.5` | 1.29 |
| `async_c16_w128_p16` | `W128 / P16` | `armC_async_adm` | **55,617.2** | **51,632.1** | **34.77** | 0.886 | **1.502** | `508.6 / 472.2` | 1.38 |
| `async_c32_w128_p16` | `W128 / P16` | `armA_base` | 84,941.3 | 74,297.3 | 57.16 | 0.901 | 1.586 | `740.7 / 647.9` | 1.89 |
| `async_c32_w128_p16` | `W128 / P16` | `armB_default` | 84,952.6 | 74,859.0 | 57.50 | **0.891** | **1.551** | `739.4 / 651.7` | 1.87 |
| `async_c32_w128_p16` | `W128 / P16` | `armC_async_adm` | **85,010.2** | **75,651.5** | **32.26** | 1.113 | 1.891 | `744.3 / 662.4` | 1.84 |
| `async_c64_w128_p16` | `W128 / P16` | `armA_base` | 112,727.0 | **95,223.4** | 61.80 | **1.177** | **1.761** | `955.1 / 806.8` | 3.00 |
| `async_c64_w128_p16` | `W128 / P16` | `armB_default` | **113,248.0** | 94,986.8 | 61.21 | 1.180 | 1.812 | `958.0 / 803.5` | 2.98 |
| `async_c64_w128_p16` | `W128 / P16` | `armC_async_adm` | 96,723.2 | 84,051.1 | **32.62** | 1.779 | 2.929 | `817.7 / 710.6` | 2.67 |
| `async_c128_w128_p16` | `W128 / P16` | `armA_base` | **132,950.5** | **112,448.2** | 62.50 | **1.910** | **2.430** | `1103.8 / 933.7` | 4.44 |
| `async_c128_w128_p16` | `W128 / P16` | `armB_default` | 131,917.1 | 108,569.1 | 62.48 | 1.927 | 2.605 | `1096.3 / 901.7` | 4.54 |
| `async_c128_w128_p16` | `W128 / P16` | `armC_async_adm` | 86,364.7 | 75,508.3 | **38.19** | 3.375 | 6.253 | `724.0 / 633.0` | 3.74 |
| `point32_w32_p4` | `W32 / P4` | `armA_base` | **75,112.9** | **68,838.5** | 60.05 | 1.019 | 2.347 | `665.3 / 609.7` | 1.81 |
| `point32_w32_p4` | `W32 / P4` | `armB_default` | 74,811.1 | 67,460.5 | 59.63 | **1.015** | 2.017 | `660.8 / 595.7` | 1.86 |
| `point32_w32_p4` | `W32 / P4` | `armC_async_adm` | 72,257.2 | 66,695.2 | **57.54** | 1.065 | **1.564** | `644.3 / 594.8` | 1.92 |

---

## Paired Deltas (Median of Per-Rep Deltas across `rep0..rep4`)

| Comparison | Workload | TPS `bench_s` | Wins | CPU/put | P99 | P99.9 |
| :--- | :--- | ---: | :---: | ---: | ---: | ---: |
| `B_default` vs `A_base` | `async_c16_w128_p16` | -0.06% | 1/5 | -0.80% | +2.45% | -50.51% |
| `B_default` vs `A_base` | `async_c32_w128_p16` | +0.19% | 3/5 | +0.61% | -1.46% | +19.50% |
| `B_default` vs `A_base` | `async_c64_w128_p16` | +0.94% | 3/5 | -0.85% | +0.39% | +28.33% |
| `B_default` vs `A_base` | `async_c128_w128_p16` | -0.53% | 0/5 | -0.24% | +1.40% | +2.54% |
| `B_default` vs `A_base` | `point32_w32_p4` | -0.14% | 2/5 | -0.13% | +0.01% | -14.04% |
| `C_async_adm` vs `B_default` | `async_c16_w128_p16` | +2.16% | 4/5 | -31.41% | +9.96% | -2.56% |
| `C_async_adm` vs `B_default` | `async_c32_w128_p16` | -0.26% | 2/5 | -44.14% | +26.51% | +24.52% |
| `C_async_adm` vs `B_default` | `async_c64_w128_p16` | **-14.36%** | 0/5 | -46.71% | +53.84% | +34.34% |
| `C_async_adm` vs `B_default` | `async_c128_w128_p16` | **-34.42%** | 0/5 | -39.61% | +74.47% | +93.82% |
| `C_async_adm` vs `B_default` | `point32_w32_p4` | **-3.86%** | 0/5 | -3.33% | +5.73% | -21.91% |
| `C_async_adm` vs `A_base` | `async_c16_w128_p16` | +1.44% | 3/5 | -31.72% | +12.47% | -49.87% |
| `C_async_adm` vs `A_base` | `async_c32_w128_p16` | +0.26% | 3/5 | -43.18% | +25.13% | +61.67% |
| `C_async_adm` vs `A_base` | `async_c64_w128_p16` | **-12.40%** | 0/5 | -47.41% | +53.44% | +51.78% |
| `C_async_adm` vs `A_base` | `async_c128_w128_p16` | **-35.42%** | 0/5 | -39.91% | +79.05% | +157.27% |
| `C_async_adm` vs `A_base` | `point32_w32_p4` | **-3.55%** | 0/5 | -4.55% | +4.95% | -8.33% |
