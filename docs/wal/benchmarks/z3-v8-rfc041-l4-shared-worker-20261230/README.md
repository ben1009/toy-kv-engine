# RFC 041 Z3 Independent Dual-SSD Shared WAL Worker (`4L+2W`) Report (2026-12-30)

**Verdict: Decoupling WAL Lane count from Worker OS thread count (`4L+2W`) completely eliminated the `4L+4W` scaling deficit and surpassed `2L+2W` on independent dual-SSD Z3 storage. With default placement/sync, `C` (`4L_2W`) achieved `412,475.0 TPS` (`+6.89%` vs `B` `4L_4W`, `4/4` wins; `+0.17%` vs `A` `2L_2W`, `3/4` wins), cutting worker CPU/op by `36.3%` (`6.943 → 4.422 µs/op`) and reducing full-population `Loops/Tkt` from `0.6207` (`B`) and `0.3138` (`A`) down to `0.2065`. Combining `4L+2W` with `H4` L1/L2/L3 micro-batching (`D`: `4L_2W_H4`) reached `422,159.3 TPS` (`+2.52%` vs `A`, `4/4` wins; `+9.40%` vs `B`, `4/4` wins; `+2.35%` vs `C`, `4/4` wins), delivering the lowest Process CPU/op (`25.273 µs`), lowest P50 (`2.35 ms`), lowest write amplification (`3,282.9 B/op`, `−11.4%` vs `A`), lowest IOPS/op (`0.1936`, `−36.0%` vs `A`), and lowest SSD utilization (`61.1% / 59.7%`).**

## Experimental Setup & Verification Metadata

- **Base commit**: `8846d475b3d73803dce70d11923af30535c3706c` (`main`, post-PR #956).
- **Source patch**: [shared-worker.patch](shared-worker.patch) (SHA-256 `001328d2ebcb3d0ed1af9830afab0bd3aa37c0e2e795f4c48f2c9e06c7485d7f`) — builds on the PR #957 diagnostic + optional L1/L2 micro-batch patch (`l1l2-batch.patch`) and adds opt-in `TOYKV_WAL_V8_WORKERS=<W>` (`1 <= W <= L`, defaulting to `L`). This PR adds documentation/artifacts only (no changes to `main`).
  - Shared-worker design: each OS thread (`wal-io-worker`) owns one `io_uring` (sized `(256 * lanes_per_worker).min(1024)`), one shared `eventfd` wakeup, and registered file slots for its lanes (`Worker 0 → [l00, l02]` on `ssd0`; `Worker 1 → [l01, l03]` on `ssd1`). Each lane retains independent `WorkerCore`, `DurabilityCqeHandler`, ticket cursor, BLAKE3 prefix digest, `FRONTIER`, and `.wal` file. `user_data` packs `(kind: 2b, slot_idx: 6b, token: 56b)`.
  - Shutdown safety: `SharedWorkerThreadJoin` joins the OS thread only when the last sibling lane closes.
- **Local verification before GCP**:
  - `cargo clippy --package kv-engine --all-targets --no-default-features -- -D warnings` and `--features bench -- -D warnings` passed.
  - 5/5 targeted `cargo nextest` tests passed (`resolve_wal_v8_worker_count_validates_bounds`, `shared_sqe_user_data_round_trips_and_checks_bounds`, `multi_lane_v8_wal_rejects_invalid_lane_sets`, `multi_lane_v8_engine_enable_write_reopen_and_recover`, and `multi_lane_v8_shared_workers_enable_write_reopen_and_recover`).
  - Local NVMe `write-perf` `--features bench` smoke verified `wal_io_worker_count == 2`, `len(wal_lane_io_end) == 4`, active CPU samplers on `[0, 1]`, `clock_errors == 0`, and non-zero tickets on all 4 lanes.
- **Binaries** (reused per suite, see [builds.json](builds.json)):
  - `release` (`--no-default-features --locked --release`, `55.46 s`): SHA-256 `67312596bb984466726bcf89530fa77f31e7c907a036814c68c018e685568336`
  - `bench` (`--features bench --locked --release`, `40.91 s`): SHA-256 `67c4bbc2529e049915d634e90fa76e61c52ff43f1e6e3f40b8bebdd3ee5f0b8d`
- **Host / Storage / Toolchain** (see [host-metadata.json](host-metadata.json)): `z3-highmem-16-highlssd` (`us-east1-b`, 16 vCPUs), kernel `7.0.0-1022-gcp` (`x86_64`), `rustc 1.101.0 (4fe83d837 2026-12-22)`.
  - `ssd0`: `/dev/nvme1n1` (`ext4 rw,noatime`, `st_dev = 66309`) mounted at `/mnt/ssd0`
  - `ssd1`: `/dev/nvme2n1` (`ext4 rw,noatime`, `st_dev = 66310`) mounted at `/mnt/ssd1`
  - Split script: [split_ssds.sh](split_ssds.sh)
- **Matrix (24 ToyKV runs + 2 `fio` parity checks)**: fixed `2SSD` (`l00[,l02] → ssd0`, `l01[,l03] → ssd1`), `T = 10`, `W_total = 1024`, `C = 1024`, `P = 4`, `1 KiB` values, `1 GiB` segment / `2 GiB` target SST, `2 s` steady window (`warmup = 0`), `latency-sample-every = 10`, CPUs `0–15`:
  - **A (`2L_2W`)**: `LANES=2, WORKERS=2, W_per_lane=512` (default placement/sync)
  - **B (`4L_4W`)**: `LANES=4, WORKERS=4, W_per_lane=256` (default placement/sync)
  - **C (`4L_2W`)**: `LANES=4, WORKERS=2, W_per_lane=256` (default placement/sync)
  - **D (`4L_2W_H4`)**: `LANES=4, WORKERS=2, W_per_lane=256` + `TOYKV_WAL_V8_PLACEMENT_BATCH_MIN_TICKETS=6`, `TOYKV_WAL_V8_PLACEMENT_BATCH_MAX_WAIT_US=100`, `TOYKV_WAL_V8_COALESCING=point-target20`, `TOYKV_WAL_V8_WORKER_COALESCE_US=200`
  - **Suites**: `release` (`4` Latin-square rotated rounds × `4` arms = `16` runs), `bench_nosamp` (`1` round × `4` arms = `4` runs), `bench_cpu64` (`1` round × `4` arms = `4` runs, `TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY=64`).
- **Telemetry window & loop-rate definitions**:
  - `/proc` thread-tick and diskstats snapshots are estimated to lie within the `2.0 s` steady window (anchored by `t_start >= 0.65 s` and live worker counts, not synchronized to an explicit `write-perf` measurement-start signal). Across all 24 runs: `sample_start_offset_s = 0.6650–0.6672 s`, `sample_end_offset_s = 1.6778–1.6845 s`, `sample_dt_s = 1.0125–1.0179 s`.
  - Both **`Full Loops/Tkt` (`loop_iterations / lane_tickets`)** and **`Sampled Loops/Tkt` (`sampled_loops / sampled_retired_tickets`)** are reported below. In shared-worker runs (`C`, `D`), exactly one CPU sampler attaches to each OS worker thread (`lane 0` and `lane 1`, so `active_cpu_samplers == workers`) to avoid double-counting loops or stage CPU across sibling lanes. As disclosed in PR #957, sampler `clock_gettime` reads (`241–259 ns` each, `27.4–39.7` reads/loop) elongate sampled iterations and bias `sampled_retired_tickets` upward (most strongly on `D`, where `lane_tickets / sampled_retired_tickets = 23.02` vs `loop_iterations / sampled_loops = 62.46`). **`Full Loops/Tkt` is the unbiased loop-rate metric.**
- **Off-repo archive verification**: `shared-worker.tgz` SHA-256 `7d58cf143b3147a93f5d5c695e71117f5b8cd520910e4ad8f92fb28e54996973` (`OK`), [summary.json](summary.json) `complete: true, export_complete: true` (`24/24`), [remote-exit.json](remote-exit.json) `failed: false, export_complete: true` (`24/24`), all 24 `{result.json, run-metadata.json}` pairs verified (`rc = 0`, exact binary/patch SHA-256, exact `wal_io_worker_count == workers`, exact per-lane `st_dev` placement, `len(wal_lane_io_end) == lanes` on all 8 `bench_*` runs, and `active_cpu_samplers == workers` with `clock_errors == 0` on all 4 `bench_cpu64` runs).
- **Cloud cleanup**: Terraform state empty (`5 destroyed`); `instances`, `disks`, `firewall-rules`, `networks`, `subnets`, and `routes` all verified `absent`.

## `fio` Parity Micro-Check (`4 jobs, 16 KiB, direct=1, fdatasync=1, 5s`)

| Disk | Write MiB/s | Write IOPS | Write `clat` mean / p99 (µs) | `fdatasync` mean / p99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| **`ssd0`** (`/dev/nvme1n1`) | 1,227.43 | 78,555.5 | 33.61 / 124.42 | 16.56 / 109.06 |
| **`ssd1`** (`/dev/nvme2n1`) | 1,338.86 | 85,686.7 | 32.51 / 124.42 | 13.53 / 102.91 |

Raw output is in [fio_summary.json](fio_summary.json).

## Release Results (4-Round Latin-Square Means & Paired Wins)

| Arm | Label | `L / W` | TPS | vs `A` (wins) | vs `B` (wins) | Proc CPU (µs) | Worker CPU (`/proc`, µs) | Worker % | Tokio % | P50 / P99 / P99.9 (ms) | `B/op` | IOPS/op | Util 0/1 |
| --- | --- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| **A** | `2L_2W` | `2 / 2` | 411,778.3 | — | +6.71% | 25.510 | **4.2665** | 175.7% | 846.9% | 2.41 / **3.92** / **4.54** | 3,704.5 | 0.3024 | 74.3 / 74.4% |
| **B** | `4L_4W` | `4 / 4` | 385,888.0 | −6.29% (0/4) | — | 29.457 | 6.9425 | 267.9% | 827.5% | 2.56 / 4.37 / 5.01 | 4,547.9 | 0.4624 | 82.7 / 84.4% |
| **C** | `4L_2W` | `4 / 2` | **412,475.0** | **+0.17% (3/4)** | **+6.89% (4/4)** | 25.819 | 4.4224 | 182.4% | 852.4% | 2.40 / 4.23 / 4.98 | 4,017.7 | 0.3277 | 73.1 / 73.6% |
| **D** | `4L_2W_H4` | `4 / 2` | **422,159.3** | **+2.52% (4/4)** | **+9.40% (4/4)** | **25.273** | 4.4722 | 188.8% | **856.0%** | **2.35** / 4.01 / 4.70 | **3,282.9** | **0.1936** | **61.1 / 59.7%** |

Per-round paired deltas:
- **`B` vs `A`**: `[−7.73, −6.12, −5.38, −5.91]%` (`0/4`)
- **`C` vs `A`**: `[+0.48, +0.40, −0.38, +0.18]%` (`3/4`)
- **`C` vs `B`**: `[+8.89, +6.95, +5.29, +6.47]%` (`4/4`)
- **`D` vs `A`**: `[+3.47, +1.36, +2.21, +3.04]%` (`4/4`)
- **`D` vs `B`**: `[+12.14, +7.97, +8.02, +9.51]%` (`4/4`)
- **`D` vs `C`**: `[+2.98, +0.95, +2.60, +2.85]%` (`4/4`)

## Diagnostics Matrix (`bench_nosamp` + `bench_cpu64`, 1 Round Each)

`bench_cpu64` TPS perturbation vs `bench_nosamp`: `A −0.67%`, `B +1.77%`, `C +1.74%`, `D +1.62%`.

| Arm | `Solo Frame` | `F/Tkt` | `Rec/Page` | `F/Data SQE` | `Writev==1` | `DSqe/T` | `TSqe/T` | `Ops/Sync` | `Samplers` | `Loops` | `Full Loops/Tkt` | `Sampled Loops/Tkt` | `ECQ%` | `Idle%` | `Stamp` (ns/t) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **A** (`2L_2W`) | 6.27% | 0.3732 | 2.679 | 2.031 | 53.6% | 0.1837 | 0.2816 | 20.42 | 2 | 247,095 | 0.3138 | 0.2318 | 25.6% | 18.3% | 26.31 |
| **B** (`4L_4W`) | 20.34% | 0.4365 | 2.291 | 1.373 | 77.1% | 0.3179 | 0.5015 | 10.89 | 4 | 460,289 | 0.6207 | 0.4558 | 31.0% | 21.0% | 113.73 |
| **C** (`4L_2W`) | 10.48% | 0.3811 | 2.624 | 2.235 | 50.4% | 0.1705 | 0.2964 | 15.88 | 2 | **164,118** | **0.2065** | **0.1733** | **16.8%** | **13.0%** | 45.78 |
| **D** (`4L_2W_H4`) | **3.82%** | **0.3497** | **2.860** | **2.927** | **2.9%** | **0.1194** | **0.1996** | **24.92** | 2 | 616,816 | 0.7652 | 0.2820 | 33.5% | 19.8% | **14.33** |

## 21-Stage Exclusive Worker CPU Breakdown (`A` vs `B` vs `C` vs `D`)

Normalized `µs` scales 1-round `bench_cpu64` stage shares ([stages.csv](stages.csv)) onto 4-round `release` `/proc` worker CPU/op (`A = 4.267 µs`, `B = 6.942 µs`, `C = 4.422 µs`, `D = 4.472 µs`). Because normalized values sum to 100% by construction, this table describes observed cost distribution rather than independently proving causation.

| Stage | **A (µs)** | **B (µs)** | **C (µs)** | **D (µs)** | **C − B (µs)** | **D − A (µs)** |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `loop_glue` | 0.451 | 0.848 | **0.389** | 0.573 | **−0.459** | +0.122 |
| `ring_submit` | 0.477 | 0.828 | 0.491 | **0.249** | **−0.337** | **−0.227** |
| `durability` | 0.471 | 0.856 | 0.578 | 0.681 | **−0.278** | +0.210 |
| `deferred_poll_glue` | 0.237 | 0.422 | 0.247 | 0.314 | −0.175 | +0.077 |
| `completion` | 0.294 | 0.455 | 0.290 | 0.349 | −0.165 | +0.055 |
| `other` | 0.139 | 0.269 | 0.105 | 0.170 | −0.163 | +0.031 |
| `placement` | 0.431 | 0.621 | 0.474 | **0.279** | −0.148 | **−0.152** |
| `poll` | 0.044 | 0.167 | **0.021** | 0.036 | −0.147 | −0.008 |
| `sqe_stage` | 0.115 | 0.205 | 0.105 | 0.118 | −0.100 | +0.003 |
| `cq_reap` | 0.070 | 0.139 | **0.047** | 0.072 | −0.092 | +0.003 |
| `retirement` | 0.411 | 0.523 | 0.432 | 0.397 | −0.091 | −0.013 |
| `extent` | 0.128 | 0.216 | 0.136 | 0.143 | −0.080 | +0.015 |
| `wakeup` | 0.210 | 0.277 | 0.219 | 0.193 | −0.058 | −0.017 |
| `group_build` | 0.059 | 0.107 | 0.063 | **0.033** | −0.044 | −0.025 |
| `incoming_reorder` | 0.081 | 0.132 | 0.088 | 0.131 | −0.044 | +0.050 |
| `command_drain` | 0.116 | 0.189 | 0.146 | 0.183 | −0.043 | +0.067 |
| `group_enqueue` | 0.053 | 0.096 | 0.055 | **0.030** | −0.040 | −0.023 |
| `stamp` | 0.009 | 0.038 | 0.020 | **0.005** | −0.019 | −0.004 |
| `buffer_recycle` | 0.103 | 0.118 | 0.103 | 0.123 | −0.015 | +0.020 |
| `encode` | 0.218 | 0.251 | 0.240 | **0.153** | −0.011 | −0.065 |
| `digest` | 0.151 | 0.183 | 0.174 | 0.237 | −0.009 | +0.086 |
| **SUM** | **4.267** | **6.942** | **4.422** | **4.472** | **−2.520** | **+0.206** |

## Scope Caveats & Next Direction

1. **Scope**: Single Z3 VM, `2 s` steady window (`warmup = 0`), `4` Release rounds and `1` round each for `bench_nosamp`/`bench_cpu64`.
2. **Next optimization opportunity on `D` (`4L_2W_H4`)**: While `C` cut worker loops from `460,289` (`B`) down to `164,118` (`Full Loops/Tkt = 0.2065`), `D` spun `616,816` loops (`Full Loops/Tkt = 0.7652`) — `3.76×` more than `C`. Note that `poll_deferred_data_groups` already sets `self.deferred_retry_after = Some(hold_deadline)` (merged into `next_durability_deadline()`) and returns `Ok((Vec::new(), false))`. Instead, the busy-spin suspect is `run_shared_worker_loop`'s pre-wait `commands_pending` predicate including `lane.durability_handler.has_pending_deferred_data()`: held tickets remain in the deferred queue, so that predicate stays `true` and `wait_for_worker_progress` returns `ImmediateCommand` immediately without calling `ppoll()`. Distinguishing "queue non-empty" from "immediately runnable work" (and counting `ImmediateCommand` wakes) in an isolated A/B is the cleanest follow-up before deciding production defaults.
3. **Productionization**: `shared-worker.patch` is isolated from `main` for this benchmark. Next steps are fixing the pre-wait check, adding crash/rebase/error-isolation/wakeup-race tests for shared workers, and evaluating `4L+2W` (+ optional bounded pre-placement batching) across higher thread counts and sustained compaction workloads.
4. **Archived artifacts**: [builds.json](builds.json), [fio_summary.json](fio_summary.json), [host-metadata.json](host-metadata.json), [lane_summary.json](lane_summary.json), [plan.json](plan.json), [remote-exit.json](remote-exit.json), [run_shared_worker_z3.py](run_shared_worker_z3.py), [runs.csv](runs.csv), [shared-worker.patch](shared-worker.patch), [split_ssds.sh](split_ssds.sh), [stages.csv](stages.csv), and [summary.json](summary.json).
