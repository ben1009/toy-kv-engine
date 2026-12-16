# RFC 039 M7c A/B v2 Verification: Extent-Wait Coalescing (`Mutex + Tokio Task` vs `Mutex + Blocking Pool`, 50 Non-`bench` Release Runs + 4 Diagnostic Runs, `c4-standard-24-lssd`, 2026-12-16)

## Verdict & Key Findings

**In 50 unprofiled non-`bench` Release runs on commit `c86f2b5b` (`c4-standard-24-lssd` pinned to 16 vCPUs via `taskset -c 0-15` on 4× Local SSD RAID-0, zero VM-only patches), coalescing concurrent extent-readiness waits lifted `armB_mutex_tokio` (`TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`) to win `Async C16` (`+6.50%`, `5/5` wins), `Async C32` (`+4.31%`, `5/5` wins), and `Async C64` (`+0.98%`, `4/5` wins), while narrowing `Async C128` to `-4.35%` (`127,207.5` vs `133,179.9 ops/s`, `el=108,098.1` vs `109,073.9 ops/s`) with `-47.89% CPU/put` (`39.05 µs`) and `-12.92% P99` (`1.745 ms`, passing the `<= 1.8 ms` P99 gate). In the separate 4-run `bench` diagnostic pass (`--features bench`), slow WAL I/O dispatches dropped by 96.2% (`19,921 -> 753` on `Async C128`). `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT` remains `false` by default until `Async C128` clears `>= 134K TPS`.**

1. **Effect of async extent-wait coalescing (from the separate `bench` diagnostic pass)**:
   - `diag_armB_mutex_tokio_bench` (`121,219.1 ops/s`, `43.91 µs CPU/put`, `1.925 ms P99`): `reclaim_dispatches = 0`, `extent_miss_dispatches = 753` (down 96.2% from `19,921`), `extent_coalesced_waits = 15,184`, `prep_us = 2.62`, `seq_wait_us = 6.50`, `seq_hold_us = 1.80`, `data_submit_us = 6.71`, `producer_submit_completion_gap_us = 8.24`.
   - `diag_armB_mutex_tokio_lookahead_bench` (`TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`): `125,008.3 ops/s` (`+3.8K` over default `bench`), `42.88 µs CPU/put`, `1.914 ms P99`, `reclaim_dispatches = 0`, `extent_miss_dispatches = 749`, `extent_coalesced_waits = 15,693`.
2. **CPU & tail-latency gains across `Async C16–C128`**:
   - `CPU/put` drops **`-37.38%` to `-48.91%`** across `C16–C128` (`33.22–39.05 µs` vs `53.55–74.98 µs`).
   - `P99.9` drops **`-10.92%` to `-37.56%`** across `C16–C128`, and `Async C128` `P99` improves **`-12.92%`** (`2.004 -> 1.745 ms`).
   - `point32` (`W=32, P=4`): neutral (`-0.76%` TPS, `2/5` wins, `+0.07% CPU/put`).
3. **Remaining gap (`127.2K` vs `>= 134K TPS`)**:
   - `15,184` puts at `Async C128` still coalesced behind `256 KiB` extent `fallocate` boundaries; keeping a larger prepared extent window ahead of the write frontier is the direct next step to eliminate those waits and clear `>= 134K TPS`.

---

## Test Setup & Provenance

- **Commit**: `c86f2b5bf815a348e13c1a3b89e39d65ff667a0a` (PR #754, zero VM-only patches)
- **Arms (same binary, switched via `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT`)**:
  - `armA_mutex_blocking`: `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=0` (`Mutex` sequencer + `Blocking Pool`)
  - `armB_mutex_tokio`: `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1` (`Mutex` sequencer + `Direct Tokio`)
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs, 4× 375 GiB Local SSDs in RAID-0 `/dev/md/test-ssd`, `ext4` mounted at `/mnt/test-ssd`, `us-east1-b`)
- **CPU pinning**: `taskset -c 0-15` (16 vCPUs)
- **Binary**:
  - Formal 50 runs: non-`bench` Release (`--no-default-features`, verified `wal_runtime_counters_available: false` and `v8_native_direct_tokio_point` matching each arm in all 50 run JSONs)
  - Separate 4 diagnostic runs: `bench` Release (`--features bench`, verified `wal_runtime_counters_available: true`)
- **Workloads (5 counterbalanced reps each = 50 formal runs)**:
  - `async_c16`, `async_c32`, `async_c64`, `async_c128`: `wal_async_point`, `--threads {16, 32, 64, 128}`, `--tokio-threads 8`, `W=128`, `P=16`
  - `point32`: `wal_concurrent`, `--threads 32`, `W=32`, `P=4`
  - Common flags: `--pitr-format v8 --wal --pitr --wal-io-mode parallel --value-size 1024 --compaction none --num 100000 --latency-sample-every 10 --output json`, `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`.
- **Raw archive verification**: `54/54` completed (`summary.json`: `complete: true`, `planned_runs: 54`, `completed_runs: 54`, `failed_runs: 0`; `remote-exit.json`: `failed: false`, `runs_started: 54`), archive SHA-256 `4d5edb93aa2214a2e97d170b9cd3516e82812485b1b306f18c02f926eb50a39e`.

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 50 formal non-`bench` run records and `/proc/diskstats` metrics
- [`summary_medians.csv`](summary_medians.csv) — 10-cell 5-rep medians plus 5 paired `B_vs_A` deltas

---

## 5-Workload Medians (5 Reps Each, Non-`bench` Release)

| Workload | Arm | TPS `bench_s` | TPS `elapsed_s` | CPU/put (µs) | Cores `bn / el` | P99 (ms) | P99.9 (ms) | BW `bn / el` (MiB/s) | `QD_bn` | `wlat` (ms) | `writes/op` | `KiB/write` |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | :---: | ---: | ---: | ---: | ---: |
| `async_c16` | `armA_mutex_blocking` | 54,391.4 | 50,811.4 | 53.55 | `2.95 / 2.76` | 0.777 | 1.810 | `498.2 / 465.3` | 1.32 | 0.031 | 0.795 | 11.76 |
| `async_c16` | `armB_mutex_tokio` | **57,861.2** | **53,710.4** | **33.22** | `1.92 / 1.78` | **0.756** | **1.148** | `525.3 / 488.6` | 1.40 | 0.028 | 0.848 | 11.00 |
| `async_c32` | `armA_mutex_blocking` | 85,123.2 | 76,466.1 | 65.03 | `5.56 / 4.92` | **0.866** | 1.697 | `743.3 / 668.4` | 1.84 | 0.031 | 0.703 | 12.73 |
| `async_c32` | `armB_mutex_tokio` | **88,363.9** | **79,143.5** | **33.38** | `2.97 / 2.67` | 0.881 | **1.405** | `776.2 / 690.2` | 2.06 | 0.035 | 0.666 | 13.41 |
| `async_c64` | `armA_mutex_blocking` | 114,505.0 | 99,714.2 | 72.43 | `8.31 / 7.19` | 1.145 | 1.534 | `971.4 / 845.5` | 2.85 | 0.040 | 0.626 | 13.97 |
| `async_c64` | `armB_mutex_tokio` | **115,945.9** | **100,281.4** | **37.01** | `4.30 / 3.74` | **1.107** | **1.508** | `981.8 / 849.0` | 3.17 | 0.046 | 0.602 | 14.41 |
| `async_c128` | `armA_mutex_blocking` | **133,179.9** | **109,073.9** | 74.98 | `10.05 / 8.26` | 2.004 | 3.257 | `1105.9 / 907.0` | 4.59 | 0.054 | 0.638 | 13.34 |
| `async_c128` | `armB_mutex_tokio` | 127,207.5 | 108,098.1 | **39.05** | `4.97 / 4.18` | **1.745** | **2.156** | `1053.5 / 893.9` | 4.66 | 0.062 | **0.587** | **14.44** |
| `point32` | `armA_mutex_blocking` | **75,468.3** | 68,854.5 | **60.19** | `4.53 / 4.12` | 1.000 | 1.420 | `667.4 / 610.7` | 1.81 | 0.032 | 0.752 | 12.01 |
| `point32` | `armB_mutex_tokio` | 75,107.4 | **69,033.4** | 60.40 | `4.54 / 4.19` | **0.985** | **1.375** | `664.4 / 608.7` | 1.82 | 0.032 | 0.753 | 12.04 |

---

## Paired `B_mutex_tokio` vs `A_mutex_blocking` Deltas (Median of 5 Counterbalanced Reps)

| Workload | TPS `bench_s` | Wins | CPU/put | P99 | P99.9 | QD |
| :--- | ---: | :---: | ---: | ---: | ---: | ---: |
| `async_c16` | +6.50% | 5/5 | -37.38% | -1.39% | -37.56% | +5.56% |
| `async_c32` | +4.31% | 5/5 | -48.34% | +0.37% | -33.97% | +12.44% |
| `async_c64` | +0.98% | 4/5 | -48.91% | -3.98% | -10.92% | +11.15% |
| `async_c128` | -4.35% | 1/5 | -47.89% | -12.92% | -25.51% | +0.94% |
| `point32` | -0.76% | 2/5 | +0.07% | -0.11% | +0.26% | -1.10% |

---

## Separate `bench` Diagnostic Pass (`Async C128, tokio=8, W=128, P=16`)

- `diag_armA_mutex_blocking_bench`: `131,223.1 ops/s`, `76.02 µs` CPU/put, `1.982 ms` P99
- `diag_armB_mutex_tokio_bench`: `121,219.1 ops/s`, `43.91 µs` CPU/put, `1.925 ms` P99
  - `direct_tokio_point: count=100000 prep_us=2.62 seq_wait_us=6.50 seq_hold_us=1.80 data_submit_us=6.71 producer_submit_completion_gap_us=8.24 reclaim_dispatches=0 extent_miss_dispatches=753 extent_coalesced_waits=15184`
- `diag_armA_mutex_blocking_lookahead_bench` (`TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`): `129,157.6 ops/s`, `77.74 µs` CPU/put, `2.004 ms` P99
- `diag_armB_mutex_tokio_lookahead_bench` (`TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`): `125,008.3 ops/s`, `42.88 µs` CPU/put, `1.914 ms` P99
  - `direct_tokio_point: count=100000 prep_us=2.55 seq_wait_us=6.19 seq_hold_us=1.80 data_submit_us=6.55 producer_submit_completion_gap_us=7.99 reclaim_dispatches=0 extent_miss_dispatches=749 extent_coalesced_waits=15693`
