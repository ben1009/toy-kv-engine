# RFC 039 M7c A/B v3 Verification: Proactive Extent Lookahead & Window Sweep (25 Non-`bench` Release Runs + 5 Diagnostic Runs, `c4-standard-24-lssd`, 2026-12-16)

## Verdict & Key Findings

**In 25 unprofiled non-`bench` Release runs on commit `3e3f6425` (`Async C128, tokio=8, W=128, P=16` on `c4-standard-24-lssd` pinned to 16 vCPUs via `taskset -c 0-15` on 4× Local SSD RAID-0, zero VM-only patches), enabling proactive lock-free extent lookahead (`TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`) brought `Direct Tokio` (`TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`) to throughput parity with `Blocking Pool` (`+0.37%` paired TPS at `1M`, `-0.16%` at `2M`, and `+0.86%` to `+2.24%` elapsed TPS) while retaining `-50.80%` to `-51.31% CPU/put` (`36.45–36.63 µs` vs `74.76 µs`) and `-13.19%` to `-14.71% P99` (`1.738–1.809 ms` vs `2.042 ms`). In the separate 5-run `bench` diagnostic pass (`--features bench`), proactive lookahead virtually eliminated extent-readiness stalls (`extent_miss_dispatches`: `440 -> 3`, `extent_coalesced_waits`: `9,652 -> 55–125`, `extent_wait_us`: `20.03 -> 0.28–1.18`). `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT` remains `false` by default because absolute `Async C128` median TPS (`125.9K–128.9K`, vs `129.6K` blocking baseline on this host) is still below the `>= 134K TPS` promotion gate.**

1. **Effect of proactive lock-free extent lookahead (from the separate `bench` diagnostic pass)**:
   - `diag_armB_tokio_1m_bench` (`LA=0, 1M`): `122,951.9 ops/s`, `40.78 µs CPU/put`, `1.876 ms P99`, `extent_miss_dispatches=440`, `extent_coalesced_waits=9652`, `extent_wait_us=20.03`.
   - `diag_armC_tokio_1m_la_bench` (`LA=1, 1M`): `126,369.3 ops/s`, `41.62 µs CPU/put`, `1.816 ms P99`, `extent_miss_dispatches=3`, `extent_coalesced_waits=55`, `extent_wait_us=0.28`.
   - `diag_armD_tokio_2m_la_bench` (`LA=1, 2M`): `126,134.6 ops/s`, `42.19 µs CPU/put`, `2.022 ms P99`, `extent_miss_dispatches=3`, `extent_coalesced_waits=125`, `extent_wait_us=1.18`.
   - `diag_armE_tokio_4m_la_bench` (`LA=1, 4M`): `130,607.1 ops/s`, `39.35 µs CPU/put`, `1.878 ms P99`, `extent_miss_dispatches=3`, `extent_coalesced_waits=125`, `extent_wait_us=0.48`.
2. **Formal 5-arm comparison (`Async C128, tokio=8, W=128, P=16`)**:
   - `armC_tokio_1m_la` (`1024 KiB` window): `125,899.7 ops/s` (`+0.37%` paired, `3/5` wins, `el=108,671.3` / `+0.86%`), `36.45 µs CPU/put` (`-51.31%`), `1.738 ms P99` (`-14.71%`), `2.201 ms P99.9` (`-17.26%`).
   - `armD_tokio_2m_la` (`2048 KiB` window): `128,917.5 ops/s` (`-0.16%` paired, `2/5` wins, `el=111,258.2` / `+2.24%`), `36.63 µs CPU/put` (`-50.80%`), `1.809 ms P99` (`-13.19%`), `2.227 ms P99.9` (`-37.00%`).
   - `armE_tokio_4m_la` (`4096 KiB` window): `125,557.5 ops/s` (`-0.88%` paired, `2/5` wins, `el=108,848.0` / `+0.37%`), `36.33 µs CPU/put` (`-51.47%`), `1.894 ms P99` (`-6.60%`), `2.322 ms P99.9` (`-6.03%`).
3. **Why `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT` stays opt-in**:
   - Proactive lookahead closed the blocking-vs-tokio gap at `Async C128` while halving CPU/put and cutting tail latency, and `1M–2M` (`1024–2048 KiB`) outperformed `4M` on P99/P99.9. However, both `armA_blocking_1m` (`129.6K`) and `armC/armD` (`125.9K–128.9K`) remained below `134K TPS` on this run, so default promotion waits on M7b.6 / further throughput headroom.
4. **Why `armB_tokio_1m` recorded ~22% fewer physical NVMe bytes (`~646 MiB` vs `~828–832 MiB`)**:
   - All five arms wrote identical logical WAL bytes (`390.62 MiB` across `100,000` 4 KiB frames in the `bench` diagnostic pass). On commit `3e3f6425`, `maybe_queue_proactive_lookahead()` fired even under `PointOnlyLookahead` (`EXTENT_LOOKAHEAD=0`), queuing `end + 1 MiB` before admission so the background preallocator's `insert_if_absent(..., WalV8ExtentPolicy::FallocateOnly)` stamped roughly half of future 1 MiB windows as `FallocateOnly` (skipping zero-initialization writes). In `armA_blocking_1m` (blocking path) and `armC/D/E` (`EXTENT_LOOKAHEAD=1`, unconditional `Lookahead`), 100% of extents were zero-initialized; `maybe_queue_proactive_lookahead()` has since been restricted to `!self.strategy.is_point_only()`.

---

## Test Setup & Provenance

- **Commit**: `3e3f6425d65776cd79a90bb21910d5c289764f3c` (PR #754, zero VM-only patches)
- **Workload**: `wal_async_point`, `--threads 128`, `--tokio-threads 8`, `W=128`, `P=16`, `--pitr-format v8 --wal --pitr --wal-io-mode parallel --value-size 1024 --compaction none --num 100000 --latency-sample-every 10 --output json`, `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, 5 counterbalanced reps per arm (`25` formal runs)
- **Arms (same binary, switched via env)**:
  - `armA_blocking_1m`: `DIRECT_TOKIO=0`, `EXTENT_LOOKAHEAD=0`, `EXTENT_WINDOW_KIB=1024`
  - `armB_tokio_1m`: `DIRECT_TOKIO=1`, `EXTENT_LOOKAHEAD=0`, `EXTENT_WINDOW_KIB=1024`
  - `armC_tokio_1m_la`: `DIRECT_TOKIO=1`, `EXTENT_LOOKAHEAD=1`, `EXTENT_WINDOW_KIB=1024`
  - `armD_tokio_2m_la`: `DIRECT_TOKIO=1`, `EXTENT_LOOKAHEAD=1`, `EXTENT_WINDOW_KIB=2048`
  - `armE_tokio_4m_la`: `DIRECT_TOKIO=1`, `EXTENT_LOOKAHEAD=1`, `EXTENT_WINDOW_KIB=4096`
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs, 4× 375 GiB Local SSDs in RAID-0 `md127`, `ext4` mounted at `/mnt/test-ssd`, `us-east1-b`), pinned via `taskset -c 0-15` (16 vCPUs)
- **Binary**:
  - Formal 25 runs: non-`bench` Release (`--no-default-features`, verified `wal_runtime_counters_available: false` in all 25 run JSONs)
  - Separate 5 diagnostic runs: `bench` Release (`--features bench`, verified `wal_runtime_counters_available: true`)
- **Raw archive verification**: `30/30` completed (`summary.json`: `complete: true`, `planned_runs: 30`, `completed_runs: 30`, `failed_runs: 0`; `remote-exit.json`: `failed: false`, `runs_started: 30`), archive SHA-256 `09f82bcca25a4fa55f2d6609378a7e83f2a52742e3cc827c05f1842581039b38`.

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 25 formal non-`bench` run records and `/proc/diskstats` metrics
- [`summary_medians.csv`](summary_medians.csv) — 5-arm 5-rep medians plus 4 paired `vs_armA_blocking_1m` deltas

---

## 5-Arm Medians (`Async C128`, 5 Reps Each, Non-`bench` Release)

| Arm | TPS `bench_s` | TPS `elapsed_s` | CPU/put (µs) | Cores `bn / el` | P99 (ms) | P99.9 (ms) | BW `bn / el` (MiB/s) | `QD_bn` | `wlat` (ms) | `writes/op` | `KiB/write` |
| :--- | ---: | ---: | ---: | :---: | ---: | ---: | :---: | ---: | ---: | ---: | ---: |
| `armA_blocking_1m` | **129,573.0** | 108,985.0 | 74.76 | `9.66 / 8.20` | 2.042 | 3.885 | `1077.6 / 906.4` | 4.81 | 0.057 | 0.642 | 13.32 |
| `armB_tokio_1m` | 122,911.4 | 106,466.6 | 36.94 | `4.55 / 3.95` | 1.803 | 2.438 | `793.1 / 688.0` | 3.94 | 0.062 | 0.524 | 12.75 |
| `armC_tokio_1m_la` | 125,899.7 | 108,671.3 | 36.45 | `4.68 / 4.03` | **1.738** | **2.201** | `1068.5 / 919.2` | 3.85 | 0.063 | 0.470 | 18.07 |
| `armD_tokio_2m_la` | 128,917.5 | **111,258.2** | 36.63 | `4.72 / 4.08` | 1.809 | 2.227 | `1070.7 / 923.3` | 3.54 | 0.060 | 0.453 | 18.73 |
| `armE_tokio_4m_la` | 125,557.5 | 108,848.0 | **36.33** | `4.67 / 4.01` | 1.894 | 2.322 | `1038.2 / 900.0` | 3.59 | 0.063 | **0.441** | **19.27** |

---

## Paired Deltas vs `armA_blocking_1m` (Median of 5 Counterbalanced Reps)

| Arm | TPS `bench_s` | TPS `elapsed_s` | Wins | CPU/put | P99 | P99.9 | `QD_bn` |
| :--- | ---: | ---: | :---: | ---: | ---: | ---: | ---: |
| `armB_tokio_1m` | -2.32% | -0.20% | 1/5 | -50.64% | -16.07% | -27.09% | -19.37% |
| `armC_tokio_1m_la` | +0.37% | +0.86% | 3/5 | -51.31% | -14.71% | -17.26% | -22.58% |
| `armD_tokio_2m_la` | -0.16% | +2.24% | 2/5 | -50.80% | -13.19% | -37.00% | -25.37% |
| `armE_tokio_4m_la` | -0.88% | +0.37% | 2/5 | -51.47% | -6.60% | -6.03% | -25.42% |

---

## Separate `bench` Diagnostic Pass (`Async C128, tokio=8, W=128, P=16`)

- `diag_armA_blocking_1m_bench`: `123,080.0 ops/s`, `77.42 µs` CPU/put, `2.096 ms` P99
- `diag_armB_tokio_1m_bench`: `122,951.9 ops/s`, `40.78 µs` CPU/put, `1.876 ms` P99
  - `direct_tokio_point: count=100000 prep_us=2.46 seq_wait_us=5.66 seq_hold_us=1.72 data_submit_us=5.84 producer_submit_completion_gap_us=8.13 reclaim_dispatches=0 extent_miss_dispatches=440 extent_coalesced_waits=9652 extent_wait_us=20.03`
- `diag_armC_tokio_1m_la_bench`: `126,369.3 ops/s`, `41.62 µs` CPU/put, `1.816 ms` P99
  - `direct_tokio_point: count=100000 prep_us=2.69 seq_wait_us=5.51 seq_hold_us=1.75 data_submit_us=5.85 producer_submit_completion_gap_us=7.91 reclaim_dispatches=0 extent_miss_dispatches=3 extent_coalesced_waits=55 extent_wait_us=0.28`
- `diag_armD_tokio_2m_la_bench`: `126,134.6 ops/s`, `42.19 µs` CPU/put, `2.022 ms` P99
  - `direct_tokio_point: count=100000 prep_us=2.71 seq_wait_us=6.23 seq_hold_us=1.84 data_submit_us=5.97 producer_submit_completion_gap_us=7.92 reclaim_dispatches=0 extent_miss_dispatches=3 extent_coalesced_waits=125 extent_wait_us=1.18`
- `diag_armE_tokio_4m_la_bench`: `130,607.1 ops/s`, `39.35 µs` CPU/put, `1.878 ms` P99
  - `direct_tokio_point: count=100000 prep_us=2.43 seq_wait_us=5.14 seq_hold_us=1.64 data_submit_us=5.53 producer_submit_completion_gap_us=7.65 reclaim_dispatches=0 extent_miss_dispatches=3 extent_coalesced_waits=125 extent_wait_us=0.48`
