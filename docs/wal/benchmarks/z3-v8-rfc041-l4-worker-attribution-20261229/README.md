# RFC 041 Z3 Independent Dual-SSD `L2` vs `L4` Worker Full-Phase Attribution Report (2026-12-29)

**Verdict: Even after restoring Layer-3 group-commit batching (`D`: `ops/sync 20.20` vs `A`: `20.24`), `L4` still suffers severe micro-batch collapse in Layer-1 page packing (`solo_frame 6.83% → 19.39% / 21.24%`, `frames/ticket +18.5%`) and Layer-2 `writev` coalescing (`writev_len == 1`: `55.2% → 75.5% / 80.1%`, `data_sqe/ticket +83.2%`). Per-ticket worker loop count more than doubles (`loops/ticket 0.2181 → 0.4508`, `2.07×`), accounting for the observed stage-share distribution of the `+2.581 µs/op` (`D − A`) and `+2.779 µs/op` (`B − A`) `wal_io_worker` CPU/op gap. Because normalized stage `µs` values scale `bench_cpu64` shares onto `release` worker CPU/op (and sum to 100% by construction, with 2 rounds per suite/arm), this breakdown identifies L1/L2 micro-batch collapse and doubled loop frequency as the leading causal hypothesis rather than independently proving causation; `retirement` (`+0.015 µs`) and `wakeup` (`+0.004 µs`) remain essentially flat.**

Sampling perturbation was negligible: `bench_cpu64` differed from `bench_nosamp` by only **`+0.65%` (`A`)**, **`−0.13%` (`B`)**, and **`+0.22%` (`D`)**, with `clock_errors == 0` across all lanes and `other` at just `3.23%–4.11%` of worker CPU.

## Experimental Setup & Verification Metadata

- **Base commit**: `3e7840524ae21ef251012c002cfdad10d69e1d33` (`main`, post-PR #954).
- **Source patch**: [worker-attr.patch](worker-attr.patch) (SHA-256 `6c03b0d2c0f3c06f0c28a00f62f339755340f51a31d2ec55df0537a5307a3813`) — combines the PR #955 `l4gc.patch` flags (`--wal-v8-lane-dirs`, `point-target<1..=64>`, `TOYKV_WAL_V8_WORKER_COALESCE_US`) with `#[cfg(feature = "bench")]`-only per-lane `wal_lane_io_start`/`wal_lane_io_end` snapshots and `empty_work_loops` accounting. This PR adds documentation/artifacts only (no changes to `main`); the isolated `worker-attr.patch` keeps default non-`bench` behavior unchanged when its experimental env vars are unset, while gating the new per-lane diagnostics behind `#[cfg(feature = "bench")]`.
- **Binaries** (reused per suite, see [builds.json](builds.json)):
  - `release` (`--no-default-features --locked --release`, `54.73 s`): SHA-256 `2b81dea6b28c8afffe7496d514d519751478f786816c4ee14b490532abf5eb6a`
  - `bench` (`--features bench --locked --release`, `40.56 s`): SHA-256 `bdf7fcf0aafbf81b9e821deac5ab2733ea1c3365c3608097ecb7b02baa4c1f6e`
- **Host / Storage / Toolchain** (see [host-metadata.json](host-metadata.json)): `z3-highmem-16-highlssd` (`us-east1-b`, 16 vCPUs), kernel `7.0.0-1022-gcp` (`x86_64`), `rustc 1.101.0 (4fe83d837 2026-12-22)`.
  - `ssd0`: `/dev/nvme1n1` (`ext4 rw,noatime`, `st_dev = 66310`) mounted at `/mnt/ssd0`
  - `ssd1`: `/dev/nvme2n1` (`ext4 rw,noatime`, `st_dev = 66309`) mounted at `/mnt/ssd1`
  - Split script: [split_ssds.sh](split_ssds.sh) (stops RAID0, zeroes superblocks, formats and mounts both disks independently).
- **Matrix (18 ToyKV runs + 2 `fio` parity checks)**: fixed `2SSD` (`l00[,l02] → ssd0`, `l01[,l03] → ssd1`), `T = 10`, `W_total = 1024`, `P = 4`, `C = 1024`, 1 KiB values, 1 GiB segment / 2 GiB target SST, `2 s` steady window (`warmup = 0`), `latency-sample-every = 10`, CPUs `0–15`.
  - **Arms**: **A (`L2_2SSD_base`)** (`L=2, W/lane=512`), **B (`L4_2SSD_base`)** (`L=4, W/lane=256`), **D (`L4_T20_W200`)** (`L=4, W/lane=256, point-target20, 200 µs` bounded wait).
  - **Suites** (2 Latin-square rounds × 3 arms = 6 runs each): `release` (`--no-default-features`), `bench_nosamp` (`--features bench`, no `--profile`, no CPU sampler), `bench_cpu64` (`--features bench`, no `--profile`, `TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY=64`).
- **Sampling & ratio definitions** (incorporating PR #955 review fixes):
  - **Telemetry window**: `/proc` thread-tick and diskstats snapshots are estimated to lie within the `2.0 s` steady window (anchored by `t_start >= 0.65 s` and live worker counts, not synchronized to an explicit `write-perf` measurement-start signal). Across all 18 runs: `sample_start_offset_s = 0.6650–0.6683 s`, `sample_end_offset_s = 1.6783–1.6855 s`, `sample_dt_s = 1.0129–1.0179 s`.
  - **Drain-inclusive ratios**: `ops_total_including_drain` is used as the denominator for all drain-inclusive `wal_pipeline` ratios (`ops_per_sync`, `fsync_per_1k_ops`, `frames_per_ticket`, `sqe_per_ticket`, `cqe_per_ticket`, etc.); `ops_per_sec` remains measurement-window throughput.
  - **Device write amplification**: `agg_bytes_per_op` uses rate-over-rate `(agg_mib_s × 1024²) / tps`.
- **Off-repo archive verification**: `worker-attr.tgz` SHA-256 `b2f8471b55294d5b9d963e3ed12793153fc8bde49c1b73de7f86e702e5cb0a49` (`OK`), [summary.json](summary.json) `complete: true` (`18/18`), [remote-exit.json](remote-exit.json) `failed: false` (`18/18`), all 18 `{result.json, run-metadata.json}` pairs verified (`rc = 0`, exact binary/patch SHA-256, exact per-lane `st_dev` placement, `wal_io_worker_count == lanes`, `len(wal_lane_io_end) == lanes` on all 12 `bench_*` runs, and `clock_errors == 0` with `sampled_loops > 0` on all 6 `bench_cpu64` runs).
- **Cloud cleanup**: Terraform state empty (`5 destroyed`); `instances`, `disks`, `firewall-rules`, `networks`, `networks subnets`, and `routes` all verified absent.

## `fio` Parity Micro-Check (`4 jobs, 16 KiB, direct=1, fdatasync=1, 5s`)

| Disk | Write MiB/s | Write IOPS | Write `clat` mean / p99 (µs) | `fdatasync` mean / p99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| **`ssd0`** (`/dev/nvme1n1`) | 1,512.39 | 96,792.6 | 29.13 / 60.16 | 11.63 / 99.84 |
| **`ssd1`** (`/dev/nvme2n1`) | 1,518.76 | 97,200.6 | 29.66 / 64.26 | 10.88 / 91.65 |

Raw output is in [fio_summary.json](fio_summary.json).

## Perturbation & Baseline (2-Round Means)

| Arm | Suite | TPS | vs `release` / `nosamp` | Proc CPU/op (µs) | Worker CPU/op (`/proc`, µs) | Worker % | Tokio % | P99 (ms) | `B/op` | IOPS/op |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **A (`L2_base`)** | `release` | **411,850.3** | — | **25.401** | **4.2027** | 173.09% | 837.92% | 3.926 | 3,655.5 | 0.2928 |
| **A (`L2_base`)** | `bench_nosamp` | 384,868.9 | −6.55% vs rel | 27.957 | 4.7043 | 181.05% | 869.25% | 4.055 | 3,601.1 | 0.2581 |
| **A (`L2_base`)** | `bench_cpu64` | 387,356.7 | **+0.65%** vs nosamp | 27.832 | 4.7263 | 183.08% | 870.01% | 4.013 | 3,585.7 | 0.2549 |
| **B (`L4_base`)** | `release` | 384,848.4 | — | 29.389 | 6.9817 | 268.66% | 822.72% | 4.419 | 4,556.2 | 0.4645 |
| **B (`L4_base`)** | `bench_nosamp` | 366,361.8 | −4.80% vs rel | 32.001 | 7.8106 | 286.16% | 844.70% | 4.529 | 4,375.1 | 0.4203 |
| **B (`L4_base`)** | `bench_cpu64` | 365,898.6 | **−0.13%** vs nosamp | 31.945 | 7.9322 | 290.19% | 841.54% | 4.498 | 4,355.1 | 0.4178 |
| **D (`L4_T20_W200`)** | `release` | 388,294.5 | — | 28.890 | 6.7833 | 263.38% | 827.57% | 4.227 | 4,292.5 | 0.4464 |
| **D (`L4_T20_W200`)** | `bench_nosamp` | 366,349.8 | −5.65% vs rel | 31.529 | 7.6909 | 281.75% | 845.27% | 4.377 | 4,168.4 | 0.4185 |
| **D (`L4_T20_W200`)** | `bench_cpu64` | 367,149.7 | **+0.22%** vs nosamp | 31.323 | 7.6543 | 281.00% | 839.56% | 4.271 | 4,096.2 | 0.4037 |

## Three-Layer Batching, Writev, SQE/CQE & Arrival (`bench_nosamp`, 2-Round Means)

| Layer / Metric | **A (`L2_base`)** | **B (`L4_base`)** | **D (`L4_T20_W200`)** | **D vs A** |
| --- | ---: | ---: | ---: | ---: |
| **L3 Group Commit**: `ops/sync` | 20.245 | 11.181 | **20.198** | −0.2% |
| **L3 Group Commit**: `fsync/1k ops` | 49.397 | 89.444 | **49.512** | +0.2% |
| **L1 Page Packing**: `records/packed_page` | 2.788 | 2.636 | 2.588 | −7.2% |
| **L1 Page Packing**: `records/data_page` | **2.666** | 2.319 | **2.251** | **−15.6%** |
| **L1 Page Packing**: `frames/ticket` | **0.3752** | 0.4315 | **0.4446** | **+18.5%** |
| **L1 Page Packing**: `solo_frame_pct` | **6.83%** | 19.39% | **21.24%** | **3.1×** |
| **L1 Page Packing**: `solo_ticket_pct` | **2.56%** | 8.36% | **9.44%** | **3.7×** |
| **L2 Writev**: `frames/data_sqe` | **2.025** | 1.405 | **1.309** | **−35.3%** |
| **L2 Writev**: `frames/writev` | **3.284** | 2.656 | **2.554** | **−22.2%** |
| **L2 Writev**: `writev_len == 1` share | **55.2%** | 75.5% | **80.1%** | **+24.9 pp** |
| **L2 Writev**: `data_sqe/ticket` | **0.1854** | 0.3070 | **0.3397** | **+83.2%** |
| **SQE / CQE**: `total_sqe/ticket` | **0.2842** | 0.4859 | **0.4387** | **+54.4%** |
| **SQE / CQE**: `cqe/ticket` | **0.2842** | 0.4860 | **0.4387** | **+54.4%** |
| Queue arrival: `admitted_not_ready_mean` | **3.143** | 1.609 | **1.548** | **−50.7%** |
| Queue arrival: `arrival.idle` share | **7.1%** | 17.7% | **58.2%** | +51.1 pp |
| Queue arrival: `inflight_zero_submits_pct` | 20.90% | 19.62% | 10.69% | −10.21 pp |
| `hol_blocked_polls` / `extent_pending_stalls` | 1,126 / 597 | 2,260 / 715 | 2,391 / 710 | 2.1× / 1.2× |
| `allocator_busy_retries` | 1,010.5 | 1,005.5 | 901.0 | −10.8% |
| Unsampled `placement` CPU (ns/op) | 692.9 | 942.3 | 959.0 | +38.4% |
| Unsampled `stamp` CPU (ns/op) | 29.1 | 108.2 | **118.3** | **4.06×** |
| Unsampled `packed_encode` CPU (ns/op) | 427.0 | 477.1 | 473.4 | +10.9% |

- **`submit_queue_empty` accounted for `100.0%` of DATA submits** across all three arms (`submit_max_iovecs`: `17.5 / 6.0 / 2.5`; `submit_offset_gap`: `30.0 / 47.0 / 36.0`; `submit_max_bytes`: `0`).
- Holding sync longer in `D` shifted DATA staging from `arrival.inflight` into `arrival.idle` (`17.7% → 58.2%`; `A` was `7.1%`), slightly *worsening* L1/L2 fragmentation relative to `B` (`solo_frame 19.39% → 21.24%`, `writev_len == 1`: `75.5% → 80.1%`, `data_sqe/ticket 0.3070 → 0.3397`). Full per-lane histograms and arrival counters are in [lane_summary.json](lane_summary.json).

## Worker Loop Efficiency & Per-Lane Load Balance (`bench_cpu64` & `bench_nosamp`)

| Metric | **A (`L2_base`)** | **B (`L4_base`)** | **D (`L4_T20_W200`)** | **D vs A** |
| --- | ---: | ---: | ---: | ---: |
| `loop_iterations` (mean / 2 s) | 246,940.5 | 447,918.5 | 435,917.5 | +76.5% |
| **`loops_per_ticket`** | **0.2181** | 0.4503 | **0.4508** | **2.07×** |
| `tickets_placed_per_loop` | **3.520** | 1.883 | **1.959** | −44.3% |
| `tickets_retired_per_loop` | **4.587** | 2.221 | **2.219** | −51.6% |
| `empty_cq_poll_pct` | 24.02% | 31.37% | 32.73% | +8.71 pp |
| `empty_work_loop_pct` | 17.63% | 21.17% | 17.71% | +0.08 pp |
| `clock_read_ns_calibrated_max` (ns) | 241.5 | 265.5 | 260.5 | — |
| Per-lane tickets `max/min` (`bench_nosamp`) | `1.01–1.06×` | `1.33–1.34×` | `1.47–1.48×` | `T=10` maps `3+3+2+2` across 4 lanes |
| Per-lane sampled CPU `max/min` (`bench_cpu64`) | `1.01–1.02×` | `1.30–1.31×` | `1.11–1.24×` | — |

Note on `T = 10` skew: 10 Tokio worker threads assign `3+3+2+2` producers across 4 lanes (`1.50×` theoretical skew), matching the observed `1.33–1.48×` ticket skew. However, PR #954 already showed `L4` trailed `L2` by `−5.23%` even at `T = 12` (evenly divisible by 4), so thread skew is secondary to micro-batch dilution.

## Full 21-Stage Exclusive Worker CPU Breakdown (`bench_cpu64`, Sorted by `D − A`)

Normalized `µs` = pooled `stage share_pct × release /proc Worker CPU/op` (`A = 4.2027 µs`, `B = 6.9817 µs`, `D = 6.7833 µs`). Raw `ns` is the 2-round mean `ns_per_retired_ticket` from [stages.csv](stages.csv).

| Stage | **A % / raw ns / µs** | **B % / raw ns / µs** | **D % / raw ns / µs** | **D − A (µs)** | **B − A (µs)** |
| --- | ---: | ---: | ---: | ---: | ---: |
| `loop_glue` | 10.24% / 667.2 / 0.430 | 12.25% / 1,423.8 / 0.855 | 12.27% / 1,404.0 / 0.832 | **+0.402** | +0.425 |
| `ring_submit` | 10.96% / 713.6 / 0.460 | 11.75% / 1,365.7 / 0.820 | 11.36% / 1,299.5 / 0.771 | **+0.310** | +0.360 |
| `durability` | 11.30% / 735.9 / 0.475 | 12.26% / 1,424.9 / 0.856 | 10.40% / 1,189.3 / 0.705 | **+0.231** | +0.381 |
| `placement` | 10.12% / 659.5 / 0.425 | 8.99% / 1,045.7 / 0.628 | 9.50% / 1,087.2 / 0.645 | **+0.220** | +0.203 |
| `deferred_poll_glue` | 5.43% / 353.9 / 0.228 | 5.85% / 680.1 / 0.408 | 6.46% / 739.0 / 0.438 | **+0.210** | +0.180 |
| `poll` | 0.93% / 60.8 / 0.039 | 2.53% / 294.3 / 0.177 | 3.45% / 395.4 / 0.234 | **+0.195** | +0.138 |
| `completion` | 6.68% / 435.2 / 0.281 | 6.51% / 757.0 / 0.455 | 6.48% / 741.2 / 0.440 | **+0.159** | +0.174 |
| `other` | 3.23% / 210.2 / 0.136 | 4.11% / 477.4 / 0.287 | 4.09% / 468.2 / 0.278 | **+0.142** | +0.151 |
| `extent` | 2.98% / 194.4 / 0.125 | 3.07% / 357.2 / 0.214 | 3.45% / 395.1 / 0.234 | **+0.109** | +0.089 |
| `sqe_stage` | 2.60% / 169.5 / 0.109 | 2.88% / 334.5 / 0.201 | 3.06% / 350.1 / 0.208 | **+0.098** | +0.092 |
| `digest` | 3.53% / 230.0 / 0.149 | 2.58% / 300.2 / 0.180 | 3.41% / 390.3 / 0.231 | +0.083 | +0.032 |
| `command_drain` | 2.60% / 169.4 / 0.109 | 2.76% / 321.0 / 0.193 | 2.80% / 320.4 / 0.190 | +0.081 | +0.084 |
| `cq_reap` | 1.62% / 105.9 / 0.068 | 1.99% / 231.4 / 0.139 | 2.02% / 231.3 / 0.137 | +0.069 | +0.071 |
| `incoming_reorder` | 1.98% / 129.2 / 0.083 | 1.88% / 218.3 / 0.131 | 2.08% / 238.3 / 0.141 | +0.058 | +0.048 |
| `group_enqueue` | 1.23% / 80.5 / 0.052 | 1.38% / 161.0 / 0.097 | 1.51% / 172.8 / 0.102 | +0.051 | +0.045 |
| `group_build` | 1.38% / 89.7 / 0.058 | 1.51% / 175.2 / 0.105 | 1.59% / 181.8 / 0.108 | +0.050 | +0.047 |
| `encode` | 5.17% / 336.8 / 0.217 | 3.67% / 426.8 / 0.256 | 3.81% / 435.7 / 0.258 | +0.041 | +0.039 |
| `stamp` | 0.19% / 12.5 / 0.008 | 0.50% / 57.9 / 0.035 | 0.54% / 62.2 / 0.037 | +0.029 | +0.027 |
| `buffer_recycle` | 2.35% / 152.8 / 0.099 | 1.72% / 199.4 / 0.120 | 1.82% / 207.8 / 0.123 | +0.025 | +0.021 |
| `retirement` | 10.32% / 671.7 / 0.434 | 7.83% / 910.2 / 0.547 | 6.62% / 756.8 / 0.449 | +0.015 | +0.113 |
| `wakeup` | 5.16% / 336.2 / 0.217 | 3.99% / 463.6 / 0.278 | 3.26% / 372.7 / 0.221 | +0.004 | +0.061 |
| **SUM** | **4.203 µs** | **6.982 µs** | **6.783 µs** | **+2.581 µs** | **+2.779 µs** |

## Scope Caveats & Next Direction

1. **Scope**: Single Z3 VM, `2 s` steady window (`warmup = 0`), `2` rounds per suite/arm, `T = 10` fixed. Normalized stage `µs` values scale `bench_cpu64` stage shares onto unprofiled `release` `/proc` worker CPU/op and therefore assume relative stage shares are stable across the ~5–6% `bench`-vs-`release` overhead.
2. **Next experiment**: Rather than tuning Layer-3 sync waiting further, test Layer-1 + Layer-2 micro-batch recovery under `L4` (e.g., bounded DATA / page-packing hold or higher per-lane offered concurrency `W_total = 2048, C = 2048`) targeting `solo_frame < 8%`, `frames/data_sqe >= 2.0`, and `loops/ticket ~0.22`.
3. **Archived artifacts**: [builds.json](builds.json), [fio_summary.json](fio_summary.json), [host-metadata.json](host-metadata.json), [lane_summary.json](lane_summary.json), [plan.json](plan.json), [remote-exit.json](remote-exit.json), [run_worker_attr_z3.py](run_worker_attr_z3.py), [runs.csv](runs.csv), [split_ssds.sh](split_ssds.sh), [stages.csv](stages.csv), [summary.json](summary.json), and [worker-attr.patch](worker-attr.patch).
