# RFC 039 M7c A/B Verification: Direct Tokio Point Producer (`Mutex + Tokio Task` vs `Mutex + Blocking Pool`, 50 Non-`bench` Release Runs + 2 Diagnostic Runs, `c4-standard-24-lssd`, 2026-12-16)

## Verdict & Key Findings

**In 50 unprofiled non-`bench` Release runs on frozen commit `0433aadc` (`c4-standard-24-lssd` pinned to 16 vCPUs via `taskset -c 0-15` on 4× Local SSD RAID-0, zero VM-only patches), `armB_mutex_tokio` (`TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`) wins decisively at `Async C16` (`+30.47%` TPS, `5/5` wins, `-32.12% CPU/put`) and leads at `Async C32` (`+4.16%` TPS, `3/5` wins, `-44.01% CPU/put`), but plateaus at ~90K TPS at `Async C64` (`-13.86%`, `0/5` wins) and `Async C128` (`-28.02%`, `90,367.1` vs `127,584.0 ops/s`, `0/5` wins, `P99 +73.58%`). `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT` must remain `false` by default.**

1. **Why `armB_mutex_tokio` plateaued at ~90K TPS (from the separate `bench` diagnostic pass)**:
   - `diag_armB_mutex_tokio_bench` recorded **`slow_wal_io_dispatches = 19,921` out of `100,000` puts** (~20% of all puts!) routed through the single-permit, single-thread `wal-slow-io` OS worker (`WalIoWorker`), capping active CPU utilization at `3.98` cores (`armB`) vs `9.42` cores (`armA`) at `Async C128`.
   - Per-put producer phase averages on `diag_armB_mutex_tokio_bench` (`91,997.8 ops/s`, `47.11 µs CPU/put`): `prep_us = 2.15`, `seq_wait_us = 5.08`, `seq_hold_us = 1.60`, `data_submit_us = 6.35`, `producer_submit_completion_gap_us = 10.86`.
2. **Low/mid-concurrency & sync results**:
   - `Async C16`: TPS **`+30.47%`** (`37,785.4 -> 48,545.8 ops/s`, `5/5` wins), `CPU/put` **`-32.12%`** (`49.80 -> 33.65 µs`), `P99` **`-3.65%`** (`1.306 -> 1.258 ms`).
   - `Async C32`: TPS **`+4.16%`** (`74,756.3 -> 77,864.9 ops/s`, `3/5` wins), `CPU/put` **`-44.01%`** (`62.41 -> 35.19 µs`).
   - `point32` (`W=32, P=4`): neutral (`+0.38%` TPS, `3/5` wins, `+0.30% CPU/put`).
3. **Implication for next step**:
   - Eliminate the `19,921` `pending_extent` / `slow_wal_io_dispatches` round-trips hitting the single-permit `WalIoWorker` (e.g., lookahead / preallocated extent coverage so the hot path does not stall every ~5th put on `wal-slow-io`), then re-test M7c against the `>= 134K TPS`, `<= 38 µs CPU/put`, `<= 1.8 ms P99` promotion gate.

---

## Test Setup & Provenance

- **Commit**: `0433aadc92288afd0e246e814dfd57e6d8e7c244` (PR #754, zero VM-only patches)
- **Arms (same binary, switched via `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT`)**:
  - `armA_mutex_blocking`: `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=0` (`Mutex` sequencer + `Blocking Pool`)
  - `armB_mutex_tokio`: `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1` (`Mutex` sequencer + `Direct Tokio`)
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs, 4× 375 GiB Local SSDs in RAID-0 `/dev/md/test-ssd`, `ext4` mounted at `/mnt/test-ssd`, `us-east1-b`)
- **CPU pinning**: `taskset -c 0-15` (16 vCPUs)
- **Binary**:
  - Formal 50 runs: non-`bench` Release (`--no-default-features`, verified `wal_runtime_counters_available: false` and `v8_native_direct_tokio_point` matching each arm in all 50 run JSONs)
  - Separate 2 diagnostic runs: `bench` Release (`--features bench`, verified `wal_runtime_counters_available: true`)
- **Workloads (5 counterbalanced reps each = 50 formal runs)**:
  - `async_c16`, `async_c32`, `async_c64`, `async_c128`: `wal_async_point`, `--threads {16, 32, 64, 128}`, `--tokio-threads 8`, `W=128`, `P=16`
  - `point32`: `wal_concurrent`, `--threads 32`, `W=32`, `P=4`
  - Common flags: `--pitr-format v8 --wal --pitr --wal-io-mode parallel --value-size 1024 --compaction none --num 100000 --latency-sample-every 10 --output json`, `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`.
- **Raw archive verification**: `52/52` completed (`summary.json`: `complete: true`, `planned_runs: 52`, `completed_runs: 52`, `failed_runs: 0`; `remote-exit.json`: `failed: false`, `runs_started: 52`), archive SHA-256 `8a68119c5cfb21540a97e1f5f45d25fe6e174bd0e9b1b71d45de300f8ff7e1ba`.

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 50 formal non-`bench` run records and `/proc/diskstats` metrics
- [`summary_medians.csv`](summary_medians.csv) — 10-cell 5-rep medians plus 5 paired `B_vs_A` deltas

---

## 5-Workload Medians (5 Reps Each, Non-`bench` Release)

| Workload | Arm | TPS `bench_s` | TPS `elapsed_s` | CPU/put (µs) | Cores `bn / el` | P99 (ms) | P99.9 (ms) | BW `bn / el` (MiB/s) | `QD_bn` | `wlat` (ms) | `writes/op` | `KiB/write` |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | :---: | ---: | ---: | ---: | ---: |
| `async_c16` | `armA_mutex_blocking` | 37,785.4 | 36,115.9 | 49.80 | `1.90 / 1.81` | 1.306 | 2.283 | `341.0 / 326.0` | 1.98 | 0.067 | 0.800 | 11.61 |
| `async_c16` | `armB_mutex_tokio` | **48,545.8** | **45,455.6** | **33.65** | `1.63 / 1.53` | **1.258** | 3.117 | `442.4 / 414.2` | 1.61 | 0.039 | 0.852 | 10.94 |
| `async_c32` | `armA_mutex_blocking` | 74,756.3 | 67,635.1 | 62.41 | `4.68 / 4.20` | **1.250** | **2.457** | `650.9 / 588.9` | 2.33 | 0.044 | 0.705 | 12.66 |
| `async_c32` | `armB_mutex_tokio` | **77,864.9** | **70,532.1** | **35.19** | `2.74 / 2.50` | 1.342 | 3.528 | `675.2 / 611.6` | 2.18 | 0.040 | 0.687 | 12.94 |
| `async_c64` | `armA_mutex_blocking` | **104,899.1** | **89,331.1** | 72.02 | `7.56 / 6.50` | **1.451** | **2.114** | `892.3 / 759.9` | 3.18 | 0.049 | 0.635 | 13.71 |
| `async_c64` | `armB_mutex_tokio` | 89,417.3 | 80,172.1 | **40.64** | `3.72 / 3.34` | 2.194 | 2.652 | `754.7 / 676.7` | 2.92 | 0.049 | 0.664 | 13.02 |
| `async_c128` | `armA_mutex_blocking` | **127,584.0** | **108,676.9** | 73.95 | `9.42 / 8.11` | **2.171** | **3.243** | `1061.4 / 904.1` | 5.05 | 0.062 | 0.642 | 13.26 |
| `async_c128` | `armB_mutex_tokio` | 90,367.1 | 81,458.8 | **44.06** | `3.98 / 3.58` | 3.762 | 5.788 | `750.3 / 676.4` | 4.25 | 0.065 | 0.703 | 12.07 |
| `point32` | `armA_mutex_blocking` | 70,074.8 | 65,103.6 | 58.73 | `4.12 / 3.82` | 1.188 | 1.852 | `618.7 / 574.8` | 2.14 | 0.042 | 0.752 | 12.03 |
| `point32` | `armB_mutex_tokio` | **71,090.6** | **65,320.2** | 59.00 | `4.16 / 3.86` | 1.214 | 2.082 | `627.7 / 576.7` | 2.11 | 0.040 | 0.752 | 12.06 |

---

## Paired `B_mutex_tokio` vs `A_mutex_blocking` Deltas (Median of 5 Counterbalanced Reps)

| Workload | TPS `bench_s` | Wins | CPU/put | P99 | P99.9 | QD |
| :--- | ---: | :---: | ---: | ---: | ---: | ---: |
| `async_c16` | +30.47% | 5/5 | -32.12% | -3.65% | +61.84% | -18.48% |
| `async_c32` | +4.16% | 3/5 | -44.01% | +7.38% | +24.58% | -6.49% |
| `async_c64` | -13.86% | 0/5 | -42.50% | +49.96% | +32.06% | -8.13% |
| `async_c128` | -28.02% | 0/5 | -41.29% | +73.58% | +101.60% | -15.84% |
| `point32` | +0.38% | 3/5 | +0.30% | +1.03% | +12.42% | -3.93% |

---

## Separate `bench` Diagnostic Pass (`Async C128, tokio=8, W=128, P=16`)

- `diag_armA_mutex_blocking_bench`: `131,409.6 ops/s`, `74.29 µs` CPU/put, `2.087 ms` P99
- `diag_armB_mutex_tokio_bench`: `91,997.8 ops/s`, `47.11 µs` CPU/put, `3.821 ms` P99
  - `direct_tokio_point: count=100000 prep_us=2.15 seq_wait_us=5.08 seq_hold_us=1.60 data_submit_us=6.35 producer_submit_completion_gap_us=10.86 slow_wal_io_dispatches=19921`
