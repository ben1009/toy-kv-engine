# RFC 041 Z3 Independent Dual-SSD `L4` L1/L2 Micro-Batch Recovery Report (2026-12-29)

**Verdict: Increasing per-lane supply (`W=2048, C=2048`) did NOT restore `L4` L1/L2 micro-batching (`Solo Frame` stayed `19.21% → 19.05% / 18.36%`, `Frames/Data SQE` stayed `1.409 → 1.407 / 1.504`, full `Loops/Tkt` stayed `0.6301 → 0.6187 / 0.6056` [sampled `0.5035 → 0.5092 / 0.4893`]) while inflating P99 latency `+64%` (`4.38 → 7.20 ms`). In contrast, bounded pre-placement DATA aggregation (`H1`–`H4`) surpassed every L1/L2 target (`H4`: `Solo Frame 5.08% < 8%`, `Frames/Data SQE 2.503 ≥ 2.0`, `Writev == 1: 2.4%`, `Ops/Sync 22.50`, `B/op 3,368` [−8.8% vs `A`], `IOPS/op 0.2113` [−28.0% vs `A`]), recovering `+4.38%` TPS over `B` (`3/3` wins; closing `65.5%` of the `L4`-vs-`L2` gap) and improving P99 (`4.38 → 4.09 ms`). However, `H4` (`400,687 TPS`) still trailed `A` (`409,545 TPS`, `−2.16%`, `0/3`), missing the `Loops/Tkt` parity (full `0.5483` vs `0.3209`, `1.71×`; sampled `0.4034` vs `0.2157`, `1.87×`) and `TPS > 412k` criteria. Normalized 21-stage CPU shares (scaling `bench_cpu64` shares onto 3-round `release` `/proc` worker CPU/op; summing to 100% by construction, 1 round each for `bench_nosamp`/`bench_cpu64`) show `ring_submit`, `placement`, `stamp`, `group_build`/`group_enqueue`, `retirement`, and `wakeup` all within `±0.05 µs` of `L2`, pointing to loop/poll overhead (`loop_glue +0.368 µs`, `poll +0.340 µs` [10×, `empty_cq_poll 51.5%`], `durability +0.201 µs`, `deferred_poll_glue +0.135 µs`, `other +0.127 µs`) as the leading remaining hypothesis.**

## Experimental Setup & Verification Metadata

- **Base commit**: `bbc39212efaccad28bd03496b1e0b1c25ccad295` (`main`, post-PR #955).
- **Source patch**: [l1l2-batch.patch](l1l2-batch.patch) (SHA-256 `b6fb5f7902067b7340a7ba33bd68a25d63cbc00e4dcb22b9dbf61f9a9b2929c0`) — combines the per-lane diagnostics from PR #956 with opt-in bounded pre-placement DATA aggregation (`TOYKV_WAL_V8_PLACEMENT_BATCH_MIN_TICKETS`, `TOYKV_WAL_V8_PLACEMENT_BATCH_MAX_WAIT_US`). This PR adds documentation/artifacts only (no changes to `main`); the isolated patch keeps default non-`bench` behavior unchanged when its experimental env vars are unset while gating per-lane diagnostics behind `#[cfg(feature = "bench")]`.
- **Binaries** (reused per suite, see [builds.json](builds.json)):
  - `release` (`--no-default-features --locked --release`, `54.82 s`): SHA-256 `cbab7ab91d8d2bffd2ab1db01ee7fb64447bcab3ce67430c1c242a4ee13f36eb`
  - `bench` (`--features bench --locked --release`, `40.51 s`): SHA-256 `25947c0b5406d14d0c5c813095cac8dd62f889975fd7a347f051c7444e8d2acc`
- **Host / Storage / Toolchain** (see [host-metadata.json](host-metadata.json)): `z3-highmem-16-highlssd` (`us-east1-b`, 16 vCPUs), kernel `7.0.0-1022-gcp` (`x86_64`), `rustc 1.101.0 (4fe83d837 2026-12-22)`.
  - `ssd0`: `/dev/nvme1n1` (`ext4 rw,noatime`, `st_dev = 66310`) mounted at `/mnt/ssd0`
  - `ssd1`: `/dev/nvme2n1` (`ext4 rw,noatime`, `st_dev = 66309`) mounted at `/mnt/ssd1`
  - Split script: [split_ssds.sh](split_ssds.sh) (stops RAID0, zeroes superblocks, formats and mounts both disks independently).
- **Matrix (45 ToyKV runs + 2 `fio` parity checks)**: fixed `2SSD` (`l00[,l02] → ssd0`, `l01[,l03] → ssd1`), `P = 4`, 1 KiB values, 1 GiB segment / 2 GiB target SST, `2 s` steady window (`warmup = 0`), `latency-sample-every = 10`, CPUs `0–15`:
  - **Shared references**: **A (`L2_W1024_C1024_T10`)**, **B (`L4_W1024_C1024_T10`)**.
  - **Experiment 1 (Supply scaling, default placement/sync)**: **A2 (`L2_W2048_C2048_T10`)**, **S1 (`L4_W2048_C2048_T10`)**, **S2 (`L4_W2048_C2048_T12`)**.
  - **Experiment 2 (Bounded pre-placement DATA hold on `L4, W=1024, C=1024, T=10`)**: **H1 (`MIN=6, WAIT=50µs`)**, **H2 (`MIN=6, WAIT=100µs`)**, **H3 (`MIN=9, WAIT=150µs`)**, **H4 (`MIN=6, WAIT=100µs` + `point-target20, 200µs` L3 sync)**.
  - **Suites**: `release` (`3` rotated rounds × `9` arms = `27` runs), `bench_nosamp` (`1` round × `9` arms = `9` runs, no `--profile`/sampler), `bench_cpu64` (`1` round × `9` arms = `9` runs, `TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY=64`).
- **Sampling & ratio definitions** (incorporating PR #955 and PR #956 review fixes):
  - **Telemetry window**: `/proc` thread-tick and diskstats snapshots are estimated to lie within the `2.0 s` steady window (anchored by `t_start >= 0.65 s` and live worker counts, not synchronized to an explicit `write-perf` measurement-start signal). Across all 45 runs: `sample_start_offset_s = 0.6650–0.6677 s`, `sample_end_offset_s = 1.6778–1.6872 s`, `sample_dt_s = 1.0128–1.0199 s`.
  - **Matching populations**: all lane-counter ratios (`frames_per_ticket`, `solo_ticket_pct`, `data_sqe_per_ticket`, `total_sqe_per_ticket`, `cqe_per_ticket`, `unsamp_*_cpu_ns_per_op`) divide by `lane_tickets = packed_tickets + solo_frames`; drain-inclusive sync ratios (`ops_per_sync`, `fsync_per_1k_ops`) divide by `ops_total_including_drain`; `agg_bytes_per_op` uses rate-over-rate `(agg_mib_s × 1024²) / tps`.
  - **Loop-rate definitions & observer effect (`bench_cpu64`)**: `runs.csv` retains `sampled_loops / sampled_retired_tickets` as `loops_per_ticket` for continuity with PR #956, while also recording both full-population counters (`loop_iterations` and `lane_tickets`). `lane_tickets` (`packed_tickets + solo_frames`) is the exact steady-window delta (`wal_lane_io_end − wal_lane_io_start` summed across all lanes). `loop_iterations` increments on every `run_worker_loop` iteration in `Sampler::select_loop()` using xorshift64 random selection (`p ≈ 1/64`) and is published to `cpu_sink` only when a sampled iteration completes, so publication lag at start/end snapshots is variable (not bounded by 64 loops) and snapshot endpoints may differ slightly from the exact `lane_tickets` delta window. While `loop_iterations / sampled_loops` is `62.97–63.33` (unbiased `1/64` selection), `lane_tickets / sampled_retired_tickets` is `42.46–51.98` (and `fsync_sqes / sampled_durability_groups` is `43.14–53.43`). Each sampled iteration performs `25.0–30.3` sampler `clock_gettime(CLOCK_THREAD_CPUTIME_ID)` reads at `240–268 ns` each (plus `1.8–3.9` auxiliary reads), adding `~6.1–8.1 µs` inside that single iteration and allowing more in-flight kernel `FSYNC` CQEs to complete before `cq_reap`. This biases `sampled_retired_tickets` upward by `21–49%` relative to `1/64` selection. Therefore **`Full Loops/Tkt` (`loop_iterations / lane_tickets`)** is the preferred loop-rate metric (`B/A = 1.96×`, `H4/A = 1.71×`), while **`Sampled Loops/Tkt` (`sampled_loops / sampled_retired_tickets`)** is reported alongside it (`B/A = 2.33×`, `H4/A = 1.87×`). Raw `runs.csv` is unchanged.
  - **Interrupted-export safety**: [run_l1l2_z3.py](run_l1l2_z3.py) catches `BaseException` and sets `export_complete: true` only after `runs.csv`, `stages.csv`, and `lane_summary.json` are written.
- **Off-repo archive verification**: `l1l2.tgz` SHA-256 `03d1c08afa8cd440bfd7120dd3e8c8bf2d3bedbcf3a6b8e654f6b82cd09f27d2` (`OK`), [summary.json](summary.json) `complete: true, export_complete: true` (`45/45`), [remote-exit.json](remote-exit.json) `failed: false, export_complete: true` (`45/45`), all 45 `{result.json, run-metadata.json}` pairs verified (`rc = 0`, exact binary/patch SHA-256, exact per-lane `st_dev` placement, `wal_io_worker_count == lanes`, `len(wal_lane_io_end) == lanes` on all 18 `bench_*` runs, and `clock_errors == 0` with `sampled_loops > 0` on all 9 `bench_cpu64` runs).
- **Cloud cleanup**: Terraform state empty (`5 destroyed`); `instances`, `disks`, `firewall-rules`, `networks`, `networks subnets`, and `routes` all verified absent.

## `fio` Parity Micro-Check (`4 jobs, 16 KiB, direct=1, fdatasync=1, 5s`)

| Disk | Write MiB/s | Write IOPS | Write `clat` mean / p99 (µs) | `fdatasync` mean / p99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| **`ssd0`** (`/dev/nvme1n1`) | 1,250.91 | 80,058.0 | 33.15 / 124.42 | 16.13 / 108.03 |
| **`ssd1`** (`/dev/nvme2n1`) | 1,440.00 | 92,160.0 | 29.12 / 56.06 | 13.75 / 107.01 |

Raw output is in [fio_summary.json](fio_summary.json).

## Release Results (3-Round Means & Paired Wins)

| Arm | Label | TPS | vs `A` (wins) | vs `B` (wins) | Proc CPU (µs) | Worker CPU (`/proc`, µs) | Worker % | Tokio % | P50 / P99 / P99.9 (ms) | `B/op` | IOPS/op | Util 0/1 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| **A** | `L2_W1024_C1024_T10` | **409,545.2** | — | +6.69% | 25.564 | **4.2189** | 172.8% | 848.3% | 2.42 / 3.95 / 4.50 | 3,695.2 | 0.2936 | 74.3 / 73.8% |
| **B** | `L4_W1024_C1024_T10` | 383,878.3 | −6.27% (0/3) | — | 29.555 | 7.0727 | 271.5% | 822.3% | 2.57 / 4.38 / 5.17 | 4,559.7 | 0.4663 | 84.9 / 85.4% |
| **A2** | `L2_W2048_C2048_T10` | **416,478.9** | +1.69% (3/3) | +8.49% (3/3) | **25.283** | **4.2170** | 175.6% | 847.5% | 4.86 / 6.52 / 7.31 | 3,704.3 | 0.3022 | 75.4 / 75.1% |
| **S1** | `L4_W2048_C2048_T10` | 391,861.9 | −4.32% (0/3) | +2.08% (3/3) | 28.686 | 6.5995 | 258.6% | 825.6% | 5.17 / 7.20 / 7.99 | 4,386.1 | 0.4317 | 81.7 / 81.0% |
| **S2** | `L4_W2048_C2048_T12` | 368,904.0 | −9.92% (0/3) | −3.90% (0/3) | 32.393 | 7.2486 | 267.4% | **890.3%** | 5.51 / 7.07 / 8.31 | 4,471.3 | 0.4329 | 81.0 / 81.7% |
| **H1** | `L4_P6_W50` | 393,571.3 | −3.90% (0/3) | +2.53% (3/3) | 28.763 | 6.6288 | 260.9% | 833.6% | 2.52 / 4.36 / 5.14 | 3,733.3 | 0.2577 | 68.9 / 69.0% |
| **H2** | `L4_P6_W100` | 397,472.8 | −2.95% (0/3) | +3.54% (3/3) | 28.439 | 6.4515 | 256.4% | 837.9% | 2.49 / 4.27 / 4.93 | 3,672.2 | 0.2458 | 66.3 / 68.4% |
| **H3** | `L4_P9_W150` | 398,061.1 | −2.80% (0/3) | +3.69% (3/3) | 28.259 | 6.1971 | 246.6% | 843.3% | 2.49 / 4.29 / 4.99 | 3,595.5 | **0.2016** | 64.8 / 61.9% |
| **H4** | `L4_P6_W100_L3` | **400,686.8** | **−2.16% (0/3)** | **+4.38% (3/3)** | **27.702** | **6.0465** | **242.3%** | 839.2% | **2.47 / 4.09 / 4.59** | **3,368.4** | 0.2113 | **66.7 / 61.2%** |

Per-round deltas (vs `A` / vs `B`): `B`: `[−5.61, −5.70, −7.48]%` · `A2`: `[+2.95, +1.83, +0.31]%` / `[+9.06, +7.99, +8.42]%` · `S1`: `[−3.96, −3.39, −5.58]%` / `[+1.74, +2.45, +2.05]%` · `S2`: `[−10.32, −8.36, −11.07]%` / `[−5.00, −2.81, −3.88]%` · `H1`: `[−3.70, −3.63, −4.37]%` / `[+2.02, +2.20, +3.36]%` · `H2`: `[−2.36, −3.14, −3.35]%` / `[+3.44, +2.72, +4.47]%` · `H3`: `[−1.81, −2.25, −4.34]%` / `[+4.02, +3.66, +3.40]%` · `H4`: `[−1.64, −1.77, −3.07]%` / `[+4.21, +4.17, +4.77]%`.

## Acceptance Matrix (`bench_nosamp` + `bench_cpu64`, 1 Round Each)

`bench_cpu64` TPS perturbation vs `bench_nosamp` ranged from `−1.86%` (`H1`) to `+1.74%` (`H3`).

| Arm | `Solo Frame` (`<8%`) | `F/Tkt` | `Rec/Page` | `F/Data SQE` (`≥2.0`) | `Writev==1` | `DSqe/T` | `TSqe/T` | `Ops/Sync` | `Full Loops/Tkt` (`loop_iterations / lane_tickets`) | `Sampled Loops/Tkt` (`~0.22`) | `ECQ%` | `Idle%` | `Stamp` (ns/t) | `bench_cpu64` vs `nosamp` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **A** | 6.54% | 0.3735 | 2.678 | 2.077 | 54.1% | 0.1798 | 0.2773 | 20.49 | 0.3209 | 0.2157 | 23.0% | 7.1% | 28.1 | −0.53% |
| **B** | 19.21% | 0.4303 | 2.324 | 1.409 | 75.2% | 0.3053 | 0.4838 | 11.20 | 0.6301 | 0.5035 | 31.1% | 17.8% | 106.5 | −0.49% |
| **A2** | 6.17% | 0.3723 | 2.686 | 2.062 | 51.4% | 0.1806 | 0.2802 | 20.04 | 0.3174 | 0.2360 | 24.3% | 6.6% | 26.2 | +0.76% |
| **S1** | 19.05% (FAIL) | 0.4301 | 2.325 | 1.407 (FAIL) | 75.2% | 0.3056 | 0.4839 | 11.22 | 0.6187 (FAIL) | 0.5092 (FAIL) | 31.1% | 17.0% | 106.3 | −0.91% |
| **S2** | 18.36% (FAIL) | 0.4221 | 2.369 | 1.504 (FAIL) | 71.8% | 0.2806 | 0.4642 | 10.88 | 0.6056 (FAIL) | 0.4893 (FAIL) | 33.5% | 20.7% | 104.2 | −1.55% |
| **H1** | **5.37% (PASS)** | 0.3567 | 2.804 | **2.550 (PASS)** | 6.7% | 0.1399 | 0.2942 | 12.95 | 0.6058 (FAIL) | 0.4285 (FAIL) | 43.7% | 21.6% | 23.2 | −1.86% |
| **H2** | **5.02% (PASS)** | 0.3535 | 2.829 | **2.594 (PASS)** | 2.6% | 0.1363 | 0.2892 | 13.07 | 0.5829 (FAIL) | 0.4100 (FAIL) | 45.3% | 20.6% | 21.4 | −0.69% |
| **H3** | **3.73% (PASS)** | 0.3481 | 2.872 | **3.531 (PASS)** | **1.7%** | **0.0986** | 0.2484 | 13.35 | 0.5635 (FAIL) | 0.4011 (FAIL) | 50.2% | 20.3% | **15.8** | +1.74% |
| **H4** | **5.08% (PASS)** | 0.3536 | 2.828 | **2.503 (PASS)** | 2.4% | 0.1413 | **0.2301** | **22.50** | 0.5483 (FAIL) | 0.4034 (FAIL) | **51.5%** | 54.1% | 21.3 | +1.01% |

## 21-Stage Exclusive Worker CPU Breakdown (`A` vs `B` vs `H3` vs `H4`)

Normalized `µs` scales 1-round `bench_cpu64` stage shares ([stages.csv](stages.csv)) onto 3-round `release` `/proc` worker CPU/op (`A = 4.219 µs`, `B = 7.073 µs`, `H3 = 6.197 µs`, `H4 = 6.046 µs`). Because normalized values sum to 100% by construction, this table describes observed cost distribution rather than independently proving causation.

| Stage | **A (µs)** | **B (µs)** | **H3 (µs)** | **H4 (µs)** | **H4 − A (µs)** | **H4 − B (µs)** |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `loop_glue` | 0.425 | 0.879 | 0.826 | 0.793 | **+0.368** | −0.085 |
| `poll` | 0.037 | 0.183 | 0.385 | 0.377 | **+0.340** | +0.194 |
| `durability` | 0.470 | 0.867 | 0.832 | 0.670 | **+0.201** | −0.197 |
| `deferred_poll_glue` | 0.230 | 0.429 | 0.326 | 0.365 | **+0.135** | −0.064 |
| `other` | 0.135 | 0.296 | 0.283 | 0.263 | **+0.127** | −0.033 |
| `command_drain` | 0.109 | 0.196 | 0.193 | 0.188 | +0.079 | −0.009 |
| `digest` | 0.151 | 0.176 | 0.197 | 0.229 | +0.078 | +0.053 |
| `completion` | 0.284 | 0.466 | 0.354 | 0.361 | +0.077 | −0.104 |
| `incoming_reorder` | 0.084 | 0.134 | 0.143 | 0.158 | +0.074 | +0.024 |
| `extent` | 0.125 | 0.217 | 0.164 | 0.189 | +0.064 | −0.028 |
| `sqe_stage` | 0.110 | 0.208 | 0.169 | 0.174 | +0.064 | −0.033 |
| `cq_reap` | 0.068 | 0.149 | 0.132 | 0.125 | +0.057 | −0.024 |
| `ring_submit` | 0.457 | 0.859 | 0.510 | 0.506 | +0.049 | **−0.353** |
| `encode` | 0.213 | 0.248 | 0.247 | 0.257 | +0.044 | +0.009 |
| `placement` | 0.430 | 0.626 | 0.406 | 0.465 | +0.035 | **−0.161** |
| `wakeup` | 0.215 | 0.261 | 0.277 | 0.230 | +0.015 | −0.031 |
| `retirement` | 0.451 | 0.516 | 0.564 | 0.463 | +0.012 | −0.053 |
| `group_enqueue` | 0.052 | 0.096 | 0.041 | 0.058 | +0.006 | −0.038 |
| `group_build` | 0.058 | 0.107 | 0.050 | 0.063 | +0.004 | −0.044 |
| `buffer_recycle` | 0.104 | 0.122 | 0.092 | 0.102 | −0.002 | −0.020 |
| `stamp` | 0.009 | 0.038 | 0.008 | 0.010 | +0.001 | −0.028 |
| **SUM** | **4.219** | **7.073** | **6.197** | **6.046** | **+1.828** | **−1.026** |

## Scope Caveats & Next Direction

1. **Scope**: Single Z3 VM, `2 s` steady window (`warmup = 0`), `3` Release rounds and `1` round each for `bench_nosamp`/`bench_cpu64`.
2. **Next direction**: Pre-placement batching already moved `H4` ahead of `L2` on every I/O metric while bringing `ring_submit`, `placement`, `stamp`, `group_build`/`group_enqueue`, `retirement`, and `wakeup` to near-parity with `L2`. The top remaining `H4 − A` items are loop/poll/durability overhead (`loop_glue +0.368 µs`, `poll +0.340 µs`, `durability +0.201 µs`, `deferred_poll_glue +0.135 µs`, `other +0.127 µs`; `+1.171 µs`, or `64%` of `+1.828 µs`). Next work should target reducing worker event-loop wakeups / timer-driven `poll` frequency (or consolidating multiple lanes/rings per worker) rather than tuning batch sizes further.
3. **Archived artifacts**: [builds.json](builds.json), [fio_summary.json](fio_summary.json), [host-metadata.json](host-metadata.json), [l1l2-batch.patch](l1l2-batch.patch), [lane_summary.json](lane_summary.json), [plan.json](plan.json), [remote-exit.json](remote-exit.json), [run_l1l2_z3.py](run_l1l2_z3.py), [runs.csv](runs.csv), [split_ssds.sh](split_ssds.sh), [stages.csv](stages.csv), and [summary.json](summary.json).
