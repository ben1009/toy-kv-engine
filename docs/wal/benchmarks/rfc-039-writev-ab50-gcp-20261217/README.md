# RFC 039 Formal A/B Qualification: `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS=8` vs `1` (50 Non-`bench` Release Runs, `c4-standard-24-lssd`, 2026-12-17)

## Verdict & Key Findings

**In 50 unprofiled non-`bench` Release runs on commit `70cf69fb` (5 workloads × 2 arms × 5 counterbalanced reps on `c4-standard-24-lssd` pinned to 16 vCPUs via `taskset -c 0-15` on 4× Local SSD RAID-0, zero VM-only patches), enabling `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS=8` on `Direct Tokio Mutex` lifted `async_c128` throughput from `125,072.5 -> 158,408.9 ops/s` (`+24.87%` paired, `5/5` wins; `elapsed_s` `106,595.6 -> 132,332.6`, `+20.65%`), well above the `>= 134K TPS` promotion target. All five concurrency tiers (`C1–C128`) showed positive paired throughput (`21/25` wins overall) with `point_c1` showing `+1.96%` TPS (`4/5` wins) and `-1.61%` CPU/put. However, `async_c128` P99.9 regressed in `4/5` paired reps (`+30.16%`, `+24.47%`, `+24.04%`, `+14.18%`, `-17.79%`; cell medians `2.519 -> 3.135 ms`, `+24.04%` paired), and this 50-run matrix covered `Direct Tokio Point` only.**

1. **Formal 5-workload comparison (`armB_wv8` vs `armA_wv1`, non-`bench` Release)**:
   - `point_c1`: `5,713.0 -> 5,936.2 ops/s` (`+1.96%` paired, `4/5` wins, `el +2.07%`), `86.44 -> 85.33 µs` CPU/put (`-1.61%`), `0.689 -> 0.721 ms` P99 (`-0.51%` paired), `1.181 -> 1.154 ms` P99.9 (`-2.16%`).
   - `point_c8`: `34,076.9 -> 34,851.4 ops/s` (`+2.27%` paired, `3/5` wins, `el +1.90%`), `38.66 -> 38.58 µs` CPU/put (`-0.23%`), `0.721 -> 0.670 ms` P99 (`-9.44%`), `111,399 -> 97,737` NVMe writes (`-12.26%`, `KiB/write` `9.22 -> 10.50`, `+13.92%`).
   - `point_c16`: `58,423.9 -> 59,880.7 ops/s` (`+2.49%` paired, `4/5` wins, `el +0.47%`), `33.37 -> 33.05 µs` CPU/put (`-0.85%`), `85,383 -> 72,401` NVMe writes (`-15.20%`, `KiB/write` `11.10 -> 13.09`, `+17.98%`).
   - `point_c32`: `89,663.8 -> 93,705.1 ops/s` (`+5.29%` paired, `5/5` wins, `el +4.82%`), `33.93 -> 33.70 µs` CPU/put (`-1.12%`), `1.785 -> 1.377 ms` P99.9 (`-30.87%`), `66,068 -> 54,627` NVMe writes (`-17.59%`, `KiB/write` `13.66 -> 16.46`, `+20.92%`).
   - `async_c128`: `125,072.5 -> 158,408.9 ops/s` (`+24.87%` paired, `5/5` wins, `el +20.65%`), `37.00 -> 35.78 µs` CPU/put (`-1.90%`), `1.830 -> 1.623 ms` P99 (`-7.54%`), `2.519 -> 3.135 ms` P99.9 (`+24.04%` paired), `45,811 -> 31,844` NVMe writes (`-31.66%`), `18.58 -> 26.79 KiB/write` (`+46.80%`), `3.12 -> 1.86` `QD_bn` (`-40.11%`).
2. **Tail latency & promotion guardrails**:
   - `async_c128` P99.9 regressed in `4/5` paired reps (`+30.16%`, `+24.47%`, `+24.04%`, `+14.18%`, `-17.79%`; cell medians `2.519 -> 3.135 ms`, `+24.04%` paired), and `point_c16` P99.9 also rose in `4/5` paired reps (`+3.94%` paired median, with `+228.08%` and `+87.52%` outliers in `runs.csv`), while `point_c32` P99.9 improved `-30.87%` (`1.785 -> 1.377 ms`).
   - Because this 50-run matrix covered `Direct Tokio Point` only, default promotion of `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS=8` (restricted to `worker_durability_enabled && IoUring` fsync, keeping `RWF_DSYNC` at `1`) requires a minimal guardrail pass across `Blocking Pool`, `Batch16`, `Batch64`, `Mixed`, and a longer `async_c128` run (plus follow-up tail-latency tracking for `point_c16` if needed) before evaluating `P=16/32/64`.

---

## Test Setup & Provenance

- **Commit**: `70cf69fb62d204d2123b779bd8dfb783ec327a44` (PR #762, zero VM-only patches)
- **Workload**: `wal_async_point`, `--path /mnt/test-ssd/work/db`, `--tokio-threads 8`, `--pitr-format v8 --wal --pitr --wal-io-mode parallel --value-size 1024 --compaction none --num 100000 --latency-sample-every 10 --output json`
- **Common env**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`, `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`, `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=0`, `TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`, `TOYKV_WAL_V8_EXTENT_WINDOW_KIB=1024`
- **Workloads**: `point_c1` (`--threads 1`), `point_c8` (`--threads 8`), `point_c16` (`--threads 16`), `point_c32` (`--threads 32`), `async_c128` (`--threads 128`), 5 counterbalanced reps per arm (`50` formal runs)
- **Arms (same binary, switched via env)**:
  - `armA_wv1`: `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS=1`
  - `armB_wv8`: `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS=8`
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs, Intel Granite Rapids, Ubuntu 24.04, 4× 375 GiB Local SSDs in RAID-0, `ext4` mounted at `/mnt/test-ssd`, `us-east1-b`), pinned via `taskset -c 0-15` (16 vCPUs)
- **Binary**: non-`bench` Release (`--no-default-features`, verified `wal_runtime_counters_available: false` in all 50 run JSONs)
- **Raw archive verification**: `50/50` completed (`summary.json`: `complete: true`, `planned_runs: 50`, `completed_runs: 50`, `failed_runs: 0`; `remote-exit.json`: `failed: false`, `runs_started: 50`), archive SHA-256 `cd84459efbf461af4494fce20dfa87db0d8772960fd1aa9985b848439d2ac95f`.
- **Cloud cleanup**: All 5 temporary Terraform-managed GCP resources were destroyed and verified absent (`Listed 0 items` / `[]`).

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 50 formal non-`bench` run records and `/proc/diskstats` metrics
- [`summary_medians.csv`](summary_medians.csv) — 10 workload×arm 5-rep medians plus 5 paired `armB_wv8_vs_A` deltas

---

## Formal Medians (50 Non-`bench` Release Runs, 5 Reps Each)

| Workload | Arm | TPS `bench_s` | TPS `elapsed_s` | CPU/put (µs) | P99 (ms) | P99.9 (ms) | NVMe Writes | `KiB/write` | `QD_bn` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point_c1` | `armA_wv1` | 5,713.0 | 5,664.8 | 86.44 | **0.689** | 1.181 | 212,671 | **7.81** | 0.43 |
| `point_c1` | `armB_wv8` | **5,936.2** | **5,884.1** | **85.33** | 0.721 | **1.154** | **211,766** | 7.80 | 0.43 |
| `point_c8` | `armA_wv1` | 34,076.9 | 32,651.1 | 38.66 | 0.721 | **1.256** | 111,399 | 9.22 | 1.17 |
| `point_c8` | `armB_wv8` | **34,851.4** | **33,271.6** | **38.58** | **0.670** | 1.383 | **97,737** | **10.50** | **1.03** |
| `point_c16` | `armA_wv1` | 58,423.9 | 54,375.5 | 33.37 | **0.712** | **1.252** | 85,383 | 11.10 | 1.54 |
| `point_c16` | `armB_wv8` | **59,880.7** | **54,974.6** | **33.05** | 0.719 | 1.275 | **72,401** | **13.09** | **1.27** |
| `point_c32` | `armA_wv1` | 89,663.8 | 78,931.8 | 33.93 | **0.805** | 1.785 | 66,068 | 13.66 | 1.95 |
| `point_c32` | `armB_wv8` | **93,705.1** | **81,773.6** | **33.70** | 0.814 | **1.377** | **54,627** | **16.46** | **1.52** |
| `async_c128` | `armA_wv1` | 125,072.5 | 106,595.6 | 37.00 | 1.830 | **2.519** | 45,811 | 18.58 | 3.12 |
| `async_c128` | `armB_wv8` | **158,408.9** | **132,332.6** | **35.78** | **1.623** | 3.135 | **31,844** | **26.79** | **1.86** |

---

## Paired Deltas: `armB_wv8` vs `armA_wv1` (Median of 5 Counterbalanced Reps)

| Workload | TPS `bench_s` | Wins | TPS `elapsed_s` | CPU/put | P99 | P99.9 | NVMe Writes | `KiB/write` | `QD_bn` |
| :--- | ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point_c1` | +1.96% | 4/5 | +2.07% | -1.61% | -0.51% | -2.16% | -0.23% | -0.16% | -3.87% |
| `point_c8` | +2.27% | 3/5 | +1.90% | -0.23% | -9.44% | -1.00% | -12.26% | +13.92% | -10.50% |
| `point_c16` | +2.49% | 4/5 | +0.47% | -0.85% | +1.16% | +3.94% | -15.20% | +17.98% | -21.44% |
| `point_c32` | +5.29% | 5/5 | +4.82% | -1.12% | +0.76% | -30.87% | -17.59% | +20.92% | -22.41% |
| `async_c128` | +24.87% | 5/5 | +20.65% | -1.90% | -7.54% | +24.04% | -31.66% | +46.80% | -40.11% |

---

## Follow-up / Next Steps

- Promote `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS` default to `8` when `worker_durability_enabled && IoUring` fsync is active (keeping `RWF_DSYNC`, `SyncFdatasync`, and non-worker-durability at `1`).
- Evaluate `TOYKV_WAL_V8_NATIVE_PREP_PERMITS` (`P=16 / 32 / 64`) on top of `writev=8`.
