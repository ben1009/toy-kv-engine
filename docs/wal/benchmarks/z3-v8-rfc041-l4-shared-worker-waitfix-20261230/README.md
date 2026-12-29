# RFC 041 Z3 Independent Dual-SSD Shared WAL Worker Busy-Spin Fix A/B Report (2026-12-30)

**Verdict: PR #958's corrected root-cause diagnosis is 100% confirmed. Removing `lane.durability_handler.has_pending_deferred_data()` from `run_shared_worker_loop`'s pre-wait `commands_pending` check (`TOYKV_WAL_V8_SHARED_WAIT_CHECK_DEFERRED=0`) cut `D`'s unsampled `wait_immediate_command` count by `92.1%` (`658,274 → 51,692`), total worker loops by `68.5%` (`619,188 → 194,935`, `Full Loops/Tkt: 0.7618 → 0.2462`), Worker CPU/op by `8.4%` (`4.492 → 4.115 µs/op`, `−3.0%` below `2L_2W`), Process CPU/op to `25.111 µs` (lowest recorded, `−2.0%` vs `2L_2W`), IOPS/op to `0.1896` (`−37.2%` vs `2L_2W`), and SSD utilization to `57.1% / 55.4%`. However, taking the `ppoll()` wait path instead of returning early via `ImmediateCommand` (`ppoll_returns = wait_cmd + wait_ring_cqe + wait_both + wait_timeout`: `4,171 → 51,870`, `12.4×`, counting `ppoll()` return events rather than proven blocking sleeps) traded `−1.25%` peak Release TPS (`422,196 → 416,919 TPS`, `1/4` wins vs `D_OLD`; still `+1.71%` and `3/4` wins vs `2L_2W`) and `+1.8%` P99 (`3.97 → 4.04 ms`, while P99.9 improved `4.76 → 4.65 ms`). On `C` (no `H4` hold), `C_FIX` vs `C_OLD` was within noise (`−0.24%` TPS, `−0.008 µs` Worker CPU/op, `wait_immediate_command: 43,260 → 37,898`).**

## Experimental Setup & Verification Metadata

- **Base commit**: `8b41eccf7cf82b21a4efc6f942dc3d3f445f3b09` (`main`, post-PR #957).
- **Source patch**: [shared-worker-waitfix.patch](shared-worker-waitfix.patch) (SHA-256 `b8bbbf90a355b4aefb3d1b92801c84995e2db50d1ddc491816927d9c3fab5e7e`) — adds `TOYKV_WAL_V8_SHARED_WAIT_CHECK_DEFERRED` runtime toggle (`1` = old predicate including `has_pending_deferred_data()`, `0` = fixed predicate checking only `commands.is_empty()`, matching single-lane `run_worker_loop`) and 6 unsampled `worker_wait_*` counters (`#[cfg(feature = "bench")]`) recorded once per OS worker thread (`lanes[0]`). This PR adds documentation/artifacts only (no changes to `main`).
- **Local verification before GCP**:
  - `cargo clippy --package kv-engine --all-targets --no-default-features -- -D warnings` and `--features bench -- -D warnings` passed.
  - 5/5 targeted `cargo nextest` tests passed with `TOYKV_WAL_V8_SHARED_WAIT_CHECK_DEFERRED=0`.
  - Local NVMe `write-perf` `--features bench` smoke verified `D_OLD → D_FIX` dropped `wait_immediate_command` `244,281 → 1,973` (`−99.2%`) and `C_OLD → C_FIX` dropped `19,996 → 3,373` (`−83.1%`).
- **Binaries** (reused per suite, see [builds.json](builds.json)):
  - `release` (`--no-default-features --locked --release`, `55.36 s`): SHA-256 `b442f91480b5415a86765bf22642692bdd84d7486455d7de9f60d4514c66ac81`
  - `bench` (`--features bench --locked --release`, `41.47 s`): SHA-256 `8201ddcc1bfcabec3ed54aa603ec8746f5b2a7ebb5d1bc50e4f41ae98a8fb982`
- **Host / Storage / Toolchain** (see [host-metadata.json](host-metadata.json)): `z3-highmem-16-highlssd` (`us-east1-b`, 16 vCPUs), kernel `7.0.0-1022-gcp` (`x86_64`), `rustc 1.101.0 (4fe83d837 2026-12-22)`.
  - `ssd0`: `/dev/nvme1n1` (`ext4 rw,noatime`, `st_dev = 66310`) mounted at `/mnt/ssd0`
  - `ssd1`: `/dev/nvme2n1` (`ext4 rw,noatime`, `st_dev = 66309`) mounted at `/mnt/ssd1`
- **Matrix (30 ToyKV runs + 2 `fio` parity checks)**: fixed `2SSD` (`l00[,l02] → ssd0`, `l01[,l03] → ssd1`), `T = 10`, `W_total = 1024`, `C = 1024`, `P = 4`, `1 KiB` values, `1 GiB` segment / `2 GiB` target SST, `2 s` steady window (`warmup = 0`), `latency-sample-every = 10`, CPUs `0–15`:
  - **A (`2L_2W`)**: `LANES=2, WORKERS=2` (reference)
  - **C_OLD (`4L_2W_OLD`)**: `LANES=4, WORKERS=2, CHECK_DEFERRED=1`
  - **C_FIX (`4L_2W_FIX`)**: `LANES=4, WORKERS=2, CHECK_DEFERRED=0`
  - **D_OLD (`4L_2W_H4_OLD`)**: `LANES=4, WORKERS=2, H4, CHECK_DEFERRED=1`
  - **D_FIX (`4L_2W_H4_FIX`)**: `LANES=4, WORKERS=2, H4, CHECK_DEFERRED=0`
  - **Suites**: `release` (`4` rotated rounds × `5` arms = `20` runs), `bench_nosamp` (`1` round × `5` arms = `5` runs), `bench_cpu64` (`1` round × `5` arms = `5` runs, `TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY=64`).
- **Telemetry window & loop-rate definitions**:
  - `/proc` thread-tick and diskstats snapshots lie inside `sample_start_offset_s = 0.6648–0.6669 s`, `sample_end_offset_s = 1.6777–1.6833 s`, `sample_dt_s = 1.0126–1.0165 s` (estimated within the `2.0 s` steady window, not synchronized to an explicit `write-perf` start signal).
  - `wait_*` counters in `bench_nosamp` and `bench_cpu64` are exact unsampled full-population deltas recorded once per OS worker thread (`lanes[0]`). Both `Full Loops/Tkt` (`loop_iterations / lane_tickets`) and `Sampled Loops/Tkt` (`sampled_loops / sampled_retired_tickets`) are reported.
- **Off-repo archive verification**: `waitfix.tgz` SHA-256 `1f8cd8c1fde1560a883571f185c7f66284b41d0273563eb9d91f6dcc883b5bf2` (`OK`), [summary.json](summary.json) `complete: true, export_complete: true` (`30/30`), [remote-exit.json](remote-exit.json) `failed: false, export_complete: true` (`30/30`), all 30 `{result.json, run-metadata.json}` pairs verified (`rc = 0`, exact binary/patch SHA-256, exact `wal_io_worker_count == workers`, exact per-lane `st_dev` placement, `len(wal_lane_io_end) == lanes` on all 10 `bench_*` runs, and `active_cpu_samplers == workers` with `clock_errors == 0` on all 5 `bench_cpu64` runs).
- **Cloud cleanup**: Terraform state empty (`5 destroyed`); `instances`, `disks`, `firewall-rules`, `networks`, `subnets`, and `routes` all verified `absent`.

## `fio` Parity Micro-Check (`4 jobs, 16 KiB, direct=1, fdatasync=1, 5s`)

| Disk | Write MiB/s | Write IOPS | Write `clat` mean / p99 (µs) | `fdatasync` mean / p99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| **`ssd0`** (`/dev/nvme1n1`) | 1,256.61 | 80,422.9 | 32.08 / 125.44 | 17.12 / 112.13 |
| **`ssd1`** (`/dev/nvme2n1`) | 1,338.62 | 85,671.9 | 33.11 / 124.42 | 12.98 / 90.62 |

## Release Results (4-Round Rotated Means & Paired Wins)

| Arm | Label | TPS | Proc CPU (µs) | Worker CPU (`/proc`, µs) | Worker % | Tokio % | P50 / P99 / P99.9 (ms) | `B/op` | IOPS/op | Util 0/1 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| **A** | `2L_2W` | 409,891.5 | 25.627 | 4.2411 | 173.8% | 848.5% | 2.42 / **3.96** / **4.53** | 3,707.5 | 0.3018 | 72.1 / 69.9% |
| **C_OLD** | `4L_2W_OLD` | 414,109.4 | 25.681 | 4.3975 | 182.1% | 850.6% | 2.39 / 4.19 / 4.88 | 3,980.1 | 0.3180 | 67.9 / 70.5% |
| **C_FIX** | `4L_2W_FIX` | 413,099.1 | 25.682 | 4.3895 | 181.3% | 849.5% | 2.40 / 4.21 / 4.99 | 3,942.6 | 0.3142 | 67.7 / 70.7% |
| **D_OLD** | `4L_2W_H4_OLD` | **422,196.4** | 25.253 | 4.4920 | 189.6% | **855.2%** | **2.35** / 3.97 / 4.76 | **3,287.8** | 0.1962 | 61.4 / 60.7% |
| **D_FIX** | `4L_2W_H4_FIX` | 416,918.6 | **25.111** | **4.1147** | **171.5%** | 853.3% | 2.38 / 4.04 / 4.65 | 3,320.2 | **0.1896** | **57.1 / 55.4%** |

Per-round paired deltas:
- **`C_FIX` vs `C_OLD`**: mean `−0.24%` (`1/4`), rounds `[−0.95, +2.24, −1.66, −0.56]%`
- **`D_FIX` vs `D_OLD`**: mean `−1.25%` (`1/4`), rounds `[−1.49, −1.40, −2.42, +0.31]%`
- **`C_FIX` vs `A`**: mean `+0.78%` (`2/4`), rounds `[+0.23, +3.04, −0.09, −0.02]%`
- **`D_OLD` vs `A`**: mean `+3.00%` (`4/4`), rounds `[+3.36, +4.37, +2.13, +2.17]%`
- **`D_FIX` vs `A`**: mean `+1.71%` (`3/4`), rounds `[+1.83, +2.91, −0.34, +2.48]%`

## Unsampled Wake-Reason Counts (`bench_nosamp`) & Loop Rates (`bench_cpu64`)

`bench_cpu64` TPS perturbation vs `bench_nosamp`: `A −0.25%`, `C_OLD −1.42%`, `C_FIX −0.06%`, `D_OLD +2.75%`, `D_FIX −2.04%`.

| Arm | `wait_imm_cmd` | `wait_imm_dl` | `wait_cmd` | `wait_ring_cqe` | `wait_both` | `wait_timeout` | `ppoll_returns` | `Loops` (`cpu64`) | `Full Loops/Tkt` | `Sampled Loops/Tkt` | `Solo%` | `F/DSqe` | `Writev==1` | `Ops/Sync` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **A** | 79,762 | 78 | 13,663 | 8,867 | 4,017 | 6 | 26,553 | 249,995 | 0.3210 | 0.2421 | 6.55% | 2.010 | 54.7% | 20.27 |
| **C_OLD** | 43,260 | 83 | 4,703 | 5,826 | 1,707 | 11 | 12,247 | 166,233 | 0.2124 | 0.1790 | 9.63% | 2.255 | 48.8% | 16.19 |
| **C_FIX** | 37,898 | 107 | 6,187 | 6,179 | 2,233 | 11 | 14,610 | **164,917** | **0.2089** | 0.1757 | 10.10% | 2.258 | 49.9% | 16.17 |
| **D_OLD** | 658,274 | 1 | 2,258 | 1,662 | 251 | 0 | 4,171 | 619,188 | 0.7618 | 0.2974 | **3.86%** | 2.969 | 2.8% | **25.08** |
| **D_FIX** | **51,692** | 266 | 31,876 | 11,917 | 7,946 | 131 | 51,870 | **194,935** | **0.2462** | **0.1730** | 4.22% | **3.079** | **2.4%** | 24.98 |

## 21-Stage Exclusive Worker CPU Breakdown (`D_OLD` vs `D_FIX` vs `A`)

Normalized `µs` scales 1-round `bench_cpu64` stage shares ([stages.csv](stages.csv)) onto 4-round `release` `/proc` worker CPU/op (`A = 4.241 µs`, `C_OLD = 4.397 µs`, `C_FIX = 4.389 µs`, `D_OLD = 4.492 µs`, `D_FIX = 4.115 µs`). Because normalized values sum to 100% by construction, this table describes observed cost distribution rather than independently proving causation.

| Stage | **A (µs)** | **C_OLD (µs)** | **C_FIX (µs)** | **D_OLD (µs)** | **D_FIX (µs)** | **D_FIX − D_OLD** | **D_FIX − A** |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `durability` | 0.464 | 0.558 | 0.572 | 0.696 | 0.503 | **−0.193** | +0.039 |
| `loop_glue` | 0.443 | 0.393 | 0.395 | 0.582 | 0.405 | **−0.177** | −0.038 |
| `completion` | 0.292 | 0.284 | 0.287 | 0.346 | 0.245 | **−0.101** | −0.047 |
| `other` | 0.136 | 0.106 | 0.107 | 0.175 | 0.106 | **−0.068** | −0.030 |
| `deferred_poll_glue` | 0.234 | 0.247 | 0.237 | 0.307 | 0.243 | **−0.063** | +0.009 |
| `buffer_recycle` | 0.102 | 0.099 | 0.102 | 0.125 | 0.091 | −0.034 | −0.011 |
| `command_drain` | 0.116 | 0.147 | 0.146 | 0.185 | 0.152 | −0.032 | +0.036 |
| `digest` | 0.148 | 0.170 | 0.176 | 0.241 | 0.213 | −0.028 | +0.065 |
| `cq_reap` | 0.071 | 0.048 | 0.049 | 0.073 | 0.048 | −0.025 | −0.023 |
| `incoming_reorder` | 0.084 | 0.088 | 0.084 | 0.126 | 0.104 | −0.022 | +0.020 |
| `sqe_stage` | 0.116 | 0.104 | 0.104 | 0.119 | 0.098 | −0.021 | −0.018 |
| `extent` | 0.132 | 0.135 | 0.131 | 0.144 | 0.137 | −0.007 | +0.004 |
| `stamp` | 0.010 | 0.019 | 0.017 | 0.005 | 0.007 | +0.002 | −0.003 |
| `group_enqueue` | 0.054 | 0.056 | 0.054 | 0.031 | 0.041 | +0.010 | −0.012 |
| `group_build` | 0.059 | 0.063 | 0.060 | 0.033 | 0.045 | +0.012 | −0.014 |
| `retirement` | 0.389 | 0.430 | 0.439 | 0.399 | 0.415 | +0.016 | +0.025 |
| `poll` | 0.051 | 0.022 | 0.027 | 0.042 | 0.058 | +0.016 | +0.007 |
| `wakeup` | 0.211 | 0.208 | 0.228 | 0.186 | 0.203 | +0.017 | −0.008 |
| `encode` | 0.222 | 0.241 | 0.229 | 0.153 | 0.238 | +0.085 | +0.016 |
| `ring_submit` | 0.473 | 0.501 | 0.490 | 0.250 | 0.363 | +0.113 | −0.109 |
| `placement` | 0.436 | 0.480 | 0.456 | 0.275 | 0.398 | +0.123 | −0.037 |
| **SUM** | **4.241** | **4.397** | **4.389** | **4.492** | **4.115** | **−0.377** | **−0.126** |

## Scope Caveats & Next Direction

1. **Scope**: Single Z3 VM, `2 s` steady window (`warmup = 0`), `4` Release rounds and `1` round each for `bench_nosamp`/`bench_cpu64`.
2. **Design decision for productionization**: `D_FIX` is clearly the cleaner, more efficient default behavior (saving `8.4%` Worker CPU, `0.6%` Process CPU, `4–5 pp` SSD util, and `92.1%` wasted `ImmediateCommand` loops while still beating `2L_2W` by `+1.71%` TPS, `−37.2%` IOPS/op, and `−10.4%` `B/op`). `D_OLD`'s extra `+1.27%` peak TPS comes strictly from opportunistic busy-spinning (`ppoll_returns = wait_cmd + wait_ring_cqe + wait_both + wait_timeout`: `4,171` vs `51,870`; note this counts poll-based wait returns, since an already-ready descriptor returns immediately without blocking), which burns `+18.1 pp` of extra worker CPU core time — if ultra-saturated peak TPS is ever prioritized over CPU efficiency, a short bounded spin-before-`ppoll` (e.g., `5–10 µs`) can be tested separately rather than keeping the accidental `has_pending_deferred_data()` busy-spin bug.
3. **Productionization wakeup-race & test-isolation requirements**: Before merging shared workers into `main`, add a deterministic wakeup-race test covering a new ticket arriving between the last deferred-DATA check and entering `wait_for_worker_progress` (verifying `WorkerCommand::Wake` + `eventfd` never misses a wake), and assert per-engine distinct `ThreadId`s instead of process-global `/proc` `wal-io-worker` thread counts so parallel `cargo test --lib` (as in `safety.yml`) remains isolated.
4. **Archived artifacts**: [builds.json](builds.json), [fio_summary.json](fio_summary.json), [host-metadata.json](host-metadata.json), [lane_summary.json](lane_summary.json), [plan.json](plan.json), [remote-exit.json](remote-exit.json), [run_waitfix_z3.py](run_waitfix_z3.py), [runs.csv](runs.csv), [shared-worker-waitfix.patch](shared-worker-waitfix.patch), [split_ssds.sh](split_ssds.sh), [stages.csv](stages.csv), and [summary.json](summary.json).
