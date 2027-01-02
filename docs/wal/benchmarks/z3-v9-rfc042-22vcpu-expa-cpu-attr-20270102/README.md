# RFC 042 Z3 22-vCPU 3-SSD V9 Experiment A: Foreground CPU Attribution (`T=10/16/20`, `4L2W`, `C=3`)

This report diagnoses why scaling Tokio runtime threads from `T=10` to `T=16` and `T=20` reduces throughput and sharply inflates foreground (`tokio-rt-worker`) CPU/op on `z3-highmem-22-highlssd` (3 independent NVMe Local SSDs, `4L2W`, `P=4`, `C=1024`, `TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=3`, H4 off).

All 24 planned runs executed cleanly on a single pinned commit (`04a7a95b46e7a127514be984962f425e93cea1d9`) with verified `fio` gate and strict provenance (`wal_format_version=9`, `v8_header_flags=3`, `archive_telemetry.max_concurrency=3`, zero V8 incremental seal/aux threads). **Production defaults (`PitrWriterFormat::V8`, `wal_v8_lane_count=1`) remain unchanged.**

> **Diagnostic & exit note**: Diagnostic phases (`bench_*`, `perf_*`) are separated from unprofiled `release` controls (`rel_*`) and must not be reported as unprofiled throughput scores. All 24/24 runs completed and exported (`export_complete: true`, `non_ok_runs: []`); SSH dropped right before the runner's final stdout `print()`, so `summary.json`/`remote-exit.json` record `BrokenPipeError(32, 'Broken pipe')` (`complete: false` / `failed: true`) after all CSV/JSON/perf outputs were written. The tarball (`z3-v9-expa-cpu-attr.tgz`) was created immediately afterward on the VM and passed SHA-256 verification locally.

## Executive Summary

Experiment A reproduces the PR #1004 `T=10 -> T=20` regression cleanly on uninstrumented Release controls:

- **`rel_hotpath_2s`** (`0s+2s`, no compaction): **`421,366 -> 368,379 -> 348,750 TPS` (`-17.23%`)**, Tokio CPU/op **`20.16 -> 30.88 -> 35.28 µs/op` (`+15.12 µs/op`, `+74.99%`)**, P99 **`4.27 -> 5.87 -> 6.52 ms`**.
- **`rel_full_45s`** (`3s+45s`, leveled compaction + V9 archive `C=3`): **`332,882 -> 309,059 -> 300,706 TPS` (`-9.67%`)**, Tokio CPU/op **`26.78 -> 35.07 -> 37.22 µs/op` (`+10.43 µs/op`, `+38.96%`)**, P99 **`6.90 -> 8.07 -> 8.11 ms`**.

**Root cause (supported by full-window `perf stat`, `/proc` telemetry, and `mutex_lock_summary.csv`; early-window producer subtraction is an estimate only)**:
From `T=10` to `T=20`, Tokio CPU/op jumps **`+15.12 µs/op` (hotpath)** / **`+10.43 µs/op` (full_45s)** on unprofiled Release controls. Comparing full-window Tokio CPU/op against the early-window `WalCpuAttributionObservation` mean yields an **estimate** that roughly **90.5% (hotpath) / 83.4% (full_45s)** of the extra CPU falls *outside* the producer scope (see P0 Section 1 for the 4,096-sample retention cap disclosure). Independently of that subtraction, full-window telemetry points consistently to a **lock-contention + kernel scheduler/wakeup + cross-core migration storm**, not BLAKE3 or WAL serialization work:

1. **Kernel scheduler, wakeup & CPU migration amplification (P0, largest contributor)**:
   - `perf stat` `context-switches/op`: `0.502 -> 1.019 -> 1.743` (`3.47x`, `perf_hotpath_10s`); `0.545 -> 1.162 -> 1.420` (`2.61x`, `perf_full_30s`).
   - `perf stat` `cpu-migrations/op`: **`0.0025 -> 0.0216 -> 0.1737` (`69.5x`, `912 -> 52,160/s`, hotpath)**; **`0.0081 -> 0.0560 -> 0.1709` (`21.1x`, `2,689 -> 50,836/s`, full_30s)**.
   - Unprofiled `/proc` Tokio `nonvol_cs/op`: **`0.003 -> 0.035 -> 0.192` (`64x`, hotpath)**; **`0.012 -> 0.118 -> 0.341` (`28.4x`, full_45s)** as 20 Tokio workers + 2 WAL workers + 3 V9 archive threads + background LSM threads oversubscribe 22 vCPUs.
   - `perf record` kernel share on Tokio threads grows from **`11.14% -> 18.79% -> 26.12%`** (`perf_hotpath_10s`), led by `finish_task_switch` (`0.87 -> 3.76 µs/op`, `+2.88 µs/op`), `_raw_spin_unlock_irqrestore` (`0.94 -> 3.65 µs/op`, `+2.71 µs/op`), `__pv_queued_spin_lock_slowpath` (`0.07 -> 0.83 µs/op`, `+0.76 µs/op`), and `__schedule` (`0.52 -> 1.24 µs/op`, `+0.71 µs/op`).
2. **Mutex slow-path contention (P0)**:
   - Uninstrumented + instrumented lock slow paths in `perf_hotpath_10s`: `parking_lot::RawMutex::lock_slow` (`0.61 -> 1.94 µs/op`, `+1.33 µs/op`), `std::sys::sync::mutex::futex::Mutex::lock_contended` (`0.30 -> 0.95 µs/op`, `+0.65 µs/op`), and `parking_lot_core::WordLock::lock_slow` (`0.03 -> 0.66 µs/op`, `+0.63 µs/op`) — `+2.61 µs/op` combined (`+1.69 µs/op` in `perf_full_30s`).
   - In `mutex_lock_summary.csv` (`bench_full_45s`), wait time growth `T10 -> T20` is led by `reservation_owner_admission` (`503.9 -> 799.8 ns/op`, `+295.9 ns/op`), `resource_ledger_admission` (`348.1 -> 460.3 ns/op`, `+112.2 ns/op`), `v8_ticket_resources_producer` (`146.8 -> 215.1 ns/op`, `+68.3 ns/op`), and `mvcc_sequencer` (`238.5 -> 297.0 ns/op`, `+58.5 ns/op`).
3. **Producer-side WAL encoding & secondary factors (P1)**:
   - Inside `WalCpuAttributionObservation`, `producer_total_cpu_ns` increases by only **`+1.62 µs/op`** (`20.41 -> 22.03 µs/op`, hotpath) and **`+1.93 µs/op`** (`20.57 -> 22.50 µs/op`, full_45s).
   - `blake3` compression stays nearly flat (`1.21 -> 1.39 µs/op`, `+0.18 µs/op` hotpath; `1.40 -> 1.58 µs/op`, `+0.18 µs/op` full_30s); `crossbeam_skiplist::search_pos` grows mildly (`1.04 -> 1.37 µs/op`, `+0.34 µs/op` hotpath; `1.29 -> 1.53 µs/op`, `+0.24 µs/op` full_30s).
   - WAL batching efficiency degrades modestly (`avg_tickets_per_group`: `16.09 -> 12.58` hotpath, `15.76 -> 14.12` full_45s), increasing `fdatasync_ns/op` (`3.17 -> 4.52 µs/op` hotpath; `3.55 -> 4.60 µs/op` full_45s).

## Environment & Provenance

| Item | Value |
| --- | --- |
| Machine type / zone | `z3-highmem-22-highlssd` / `us-east1-b` (22 vCPUs, 11 physical cores, 3 independent NVMe SSDs) |
| CPU model / kernel | `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz` / `7.0.0-1022-gcp` |
| Rust compiler | `rustc 1.102.0-nightly (75a3786af 2026-11-30)` |
| Base commit | `04a7a95b46e7a127514be984962f425e93cea1d9` |
| `release` binary patch | `v9-22vcpu-cli.patch` (`a89a83c23660b9b79b54010be6709e64e88a6fafc174b3b89294a7b8a503fbb9`, `--no-default-features`) |
| `bench` binary patch | `v9-22vcpu-cli-expa-bench.patch` (`6ddd95c98b8faee8a74aaa173e2fda31bef6b2af9fa82e8e26b10bc4e129f515`, `--features bench`, `debug=true`, `strip=false`, `-C force-frame-pointers=yes`) |
| `release` / `bench` bin SHA-256 | `f03d8aa1...f72e9` / `a4e9eb7e...643d4` (see `builds.json`) |
| Fixed workload params | `4L2W`, `W/lane=256` (`W_total=1024`), `P=4`, `C=1024`, 1 KiB values, 1 GiB/lane segment, 2 GiB target SST, `memtable_limit=8`, 20 GiB spool, H4 off, `archive_max_concurrency=3` on `ssd2`, `latency_sample_every=16` |
| Upfront 3-SSD `fio` gate | **PASS** (`ssd0=1336.21 MiB/s / 15.93 µs`, `ssd1=1324.13 MiB/s / 15.22 µs`, `ssd2=1348.61 MiB/s / 15.13 µs`, `bw_diff=1.82%`) |
| Archive tarball SHA-256 | `342bbfd8c5b6252160ac3d2ed37aaedb8cc8dbcf85ff707cd3866628aae336bd` (`z3-v9-expa-cpu-attr.tgz`) |

> **Virtualized PMU & `perf record` attach disclosure**: On Z3 Sapphire Rapids VMs, hardware PMU events (`cycles`, `instructions`, `cache-references`, `cache-misses`, `LLC-loads`, `LLC-load-misses`) are not exposed to `perf stat`. Supported events probed and collected: `task-clock,cpu-clock,context-switches,cpu-migrations,page-faults`.
>
> `perf record -F 499 -e cpu-clock -g --call-graph fp` reported `23K–72K` samples and `0` lost samples per run, with **0 attach warnings** on all three `perf_hotpath_10s` runs (`T10`, `T16`, `T20`) and `perf_full_30s_r1_T16`, but logged **5 ignored open failures each** on `perf_full_30s_r1_T10` (`pids 32769, 32772, 32775, 32777, 32782`) and `perf_full_30s_r1_T20` (`pids 34533, 34534, 34535, 34536, 34728`). Because the archive does not map failed PIDs to thread names, the unattached threads are not identified directly, but in `perf_full_30s_r1_T20` `wal-io-worker` drops to `0.18%` flat (`1.94%` inclusive) vs `4.54%` flat (`10.53%` inclusive) at `T16` and `6.39%` flat (`13.44%` inclusive) at `T10`, even though `/proc` `thread_telemetry.csv` shows similar worker CPU across all three (`163.68%` / `145.69%` / `143.03%`, ~10% of process CPU). Missing worker samples inflate remaining threads' percentages (and therefore converted `µs/op`) by roughly ~10% in `perf_full_30s_r1_T20`. Headline conclusions rely primarily on the clean `perf_hotpath_10s` captures (0 attach failures), `/proc` telemetry, `perf stat`, and `mutex_lock_summary.csv`.

> **Patch provenance note**: `v9-22vcpu-cli.patch` modifies both `kv-engine/src/bin/write-perf.rs` and `kv-engine/src/lsm_storage.rs` (adding V9 backlog sampling and archive-worker initialization, identical to Experiment B). `v9-22vcpu-cli-expa-bench.patch` extends `v9-22vcpu-cli.patch` solely in `kv-engine/src/bin/write-perf.rs` to allow `PitrFormatArg::V9` alongside `V8` in CLI validation checks (`--mutex-lock-sample-every`, `--wal-cpu-attribution-sample-every` with `wal_async_point`, `--producer-stage-probe`, `--commit-order-trace-limit`, and `validate_v8_extent_preparation`), with no additional `lsm_storage.rs` changes beyond `v9-22vcpu-cli.patch`.

> **Post-experiment runner updates**: After the archived `.tgz` was produced, `run_z3_v9_expa_cpu_attr.py` was hardened for future runs with: (1) adaptive `--wal-cpu-attribution-sample-every` (`256` for 2 s hotpath, `4096` for 45 s full), (2) separate per-build patch flags (`--bench-patch-path` / `--bench-patch-sha256`) with clean git reset between builds, (3) `perf-result.json` persistence and reload on `--resume` plus fail-closed `perf_summary.json` completeness validation, and (4) replacing prior failed rows for the same `run_id` on retry. The archived raw `.tgz` and CSV/JSON results reflect the original experiment run unchanged.

## Unprofiled Release Controls vs Diagnostic Perturbation

### Phase Means (`runs.csv`, `summary.json`)

| Phase | Build | Arm | Runs | TPS | P50 (ms) | P99 (ms) | P99.9 (ms) | Max (ms) | Proc CPU (µs/op) | Tokio (µs/op) | Worker (µs/op) | Archive (µs/op) | Util (%) | WA |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `rel_hotpath_2s` | release | T10 | 2 | 421,366 | 2.35 | 4.27 | 5.14 | 7.60 | 25.23 | 20.16 | 4.24 | 0.00 | 48.2 | 3.77 |
| `rel_hotpath_2s` | release | T16 | 2 | 368,379 | 2.57 | 5.87 | 6.94 | 9.45 | 37.01 | 30.88 | 4.88 | 0.00 | 61.8 | 4.02 |
| `rel_hotpath_2s` | release | T20 | 2 | 348,750 | 2.71 | 6.52 | 7.88 | 9.58 | 41.61 | 35.28 | 5.09 | 0.00 | 65.9 | 4.01 |
| `rel_full_45s` | release | T10 | 2 | 332,882 | 2.74 | 6.90 | 58.28 | 133.20 | 38.32 | 26.78 | 4.85 | 4.99 | 58.1 | 6.71 |
| `rel_full_45s` | release | T16 | 2 | 309,059 | 2.87 | 8.07 | 34.74 | 111.96 | 47.66 | 35.07 | 5.18 | 5.38 | 67.0 | 6.68 |
| `rel_full_45s` | release | T20 | 2 | 300,706 | 3.05 | 8.11 | 41.59 | 96.43 | 49.99 | 37.22 | 5.26 | 5.49 | 68.3 | 6.71 |
| `bench_hotpath_2s` | bench+diag | T10 | 1 | 385,927 | 2.56 | 4.27 | 5.12 | 7.48 | 27.98 | 22.47 | 4.84 | 0.00 | 49.1 | 3.55 |
| `bench_hotpath_2s` | bench+diag | T16 | 1 | 362,693 | 2.65 | 6.01 | 8.09 | 10.14 | 38.84 | 32.37 | 5.16 | 0.00 | 63.9 | 3.68 |
| `bench_hotpath_2s` | bench+diag | T20 | 1 | 316,122 | 3.01 | 6.80 | 8.10 | 9.32 | 46.71 | 39.59 | 5.81 | 0.00 | 67.1 | 3.88 |
| `bench_full_45s` | bench+diag | T10 | 1 | 319,283 | 2.93 | 7.10 | 46.69 | 111.91 | 40.90 | 28.93 | 5.36 | 5.23 | 60.0 | 6.45 |
| `bench_full_45s` | bench+diag | T16 | 1 | 288,845 | 3.12 | 8.45 | 40.67 | 93.64 | 50.84 | 37.55 | 5.82 | 5.29 | 66.7 | 6.50 |
| `bench_full_45s` | bench+diag | T20 | 1 | 278,402 | 3.37 | 8.45 | 32.80 | 130.51 | 53.60 | 40.55 | 6.06 | 5.16 | 68.2 | 6.49 |
| `perf_hotpath_10s` | bench+perf | T10 | 1 | 367,596 | 2.68 | 5.08 | 6.51 | 16.91 | 31.82 | 23.29 | 4.96 | 2.64 | 53.0 | 4.51 |
| `perf_hotpath_10s` | bench+perf | T16 | 1 | 348,770 | 2.63 | 6.97 | 9.25 | 18.56 | 41.74 | 32.86 | 5.17 | 2.53 | 66.0 | 4.45 |
| `perf_hotpath_10s` | bench+perf | T20 | 1 | 300,220 | 3.10 | 7.74 | 10.07 | 18.76 | 49.41 | 40.10 | 5.86 | 1.89 | 67.1 | 4.46 |
| `perf_full_30s` | bench+perf | T10 | 1 | 330,686 | 2.94 | 6.37 | 15.06 | 55.48 | 39.80 | 27.36 | 4.95 | 2.67 | 59.9 | 6.16 |
| `perf_full_30s` | bench+perf | T16 | 1 | 299,630 | 3.04 | 8.13 | 12.86 | 80.30 | 50.55 | 37.26 | 4.86 | 3.39 | 68.9 | 6.22 |
| `perf_full_30s` | bench+perf | T20 | 1 | 297,430 | 3.16 | 8.11 | 13.80 | 86.11 | 52.62 | 39.58 | 4.81 | 3.14 | 71.1 | 6.16 |

### Diagnostic Perturbation vs Unprofiled Release

| Comparison | Arm | TPS Δ | P99 Δ | Proc CPU/op Δ | Tokio CPU/op Δ | Note |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `bench_hotpath_2s` vs `rel_hotpath_2s` | T10 | -8.41% | +0.05% | +10.91% | +11.46% | Same duration (2 s) |
| `bench_hotpath_2s` vs `rel_hotpath_2s` | T16 | -1.54% | +2.35% | +4.94% | +4.83% | Same duration (2 s) |
| `bench_hotpath_2s` vs `rel_hotpath_2s` | T20 | -9.36% | +4.22% | +12.27% | +12.23% | Same duration (2 s) |
| `bench_full_45s` vs `rel_full_45s` | T10 | -4.09% | +2.94% | +6.74% | +8.01% | Same duration (45 s) |
| `bench_full_45s` vs `rel_full_45s` | T16 | -6.54% | +4.73% | +6.66% | +7.07% | Same duration (45 s) |
| `bench_full_45s` vs `rel_full_45s` | T20 | -7.42% | +4.09% | +7.23% | +8.95% | Same duration (45 s) |
| `perf_hotpath_10s` vs `rel_hotpath_2s` | T10 / T16 / T20 | -12.76% / -5.32% / -13.92% | +19.00% / +18.81% / +18.66% | +26.13% / +12.77% / +18.76% | +15.51% / +6.40% / +13.67% | Sub-window differs: 10 s run (`perf_delay=1 s`, `stat=2 s`, `record=4 s`) triggers V9 archive (`1.89–2.64 µs/op`) vs pure 2 s (`0.00`) |
| `perf_full_30s` vs `rel_full_45s` | T10 / T16 / T20 | -0.66% / -3.05% / -1.09% | -7.62% / +0.67% / -0.05% | +3.85% / +6.07% / +5.27% | +2.18% / +6.25% / +6.34% | Sub-window differs: 30 s run (`perf_delay=6 s`, `stat=4 s`, `record=10 s`) vs 45 s |

Do not equate `perf_hotpath_10s` or `perf_full_30s` captures 1:1 with the 2 s / 45 s unprofiled controls because both total run duration and `perf stat`/`perf record` capture windows differ (`perf_hotpath_10s` already triggers V9 archiving). All diagnostic phases still preserve the exact monotonic `T10 > T16 > T20` TPS ordering and Tokio CPU/op ramp of unprofiled Release, with same-duration `bench_full_45s` overhead bounded to `+6.7%–+7.2%` CPU/op.

## P0 Attribution: Where the Extra Tokio CPU Goes

### 1. Inside vs Outside `WalCpuAttributionObservation` (Early-Window Estimate Only)

> **Sampling coverage caveat**: The producer sampler keeps only the first `4,096` selected observations and drops the rest (`kv-engine/src/mem_table.rs:2903-2921`). At `--wal-cpu-attribution-sample-every 64`, the retained samples cover only the first `~0.68–0.94 s` of each run — **1.8%–2.1%** of `bench_full_45s` and **33.9%–41.4%** of `bench_hotpath_2s`. Subtracting that early-window mean from the full-window Tokio CPU/op below is therefore an **estimate**, not full-run attribution. Future runs use `sample_every=256` (2 s) and `4096` (45 s) in the updated runner.

| Run | Kept | Dropped | Retained % | Measure Window | Est. Covered Window |
| --- | ---: | ---: | ---: | ---: | ---: |
| `bench_hotpath_2s_r1_T10` | 4,096 | 7,982 | 33.91% | 2.0 s | ~0.68 s (34.0%) |
| `bench_hotpath_2s_r1_T16` | 4,096 | 7,266 | 36.05% | 2.0 s | ~0.72 s (36.1%) |
| `bench_hotpath_2s_r1_T20` | 4,096 | 5,809 | 41.35% | 2.0 s | ~0.83 s (41.5%) |
| `bench_full_45s_r1_T10` | 4,096 | 220,547 | 1.82% | 45.0 s | ~0.82 s (1.8%) |
| `bench_full_45s_r1_T16` | 4,096 | 199,125 | 2.02% | 45.0 s | ~0.91 s (2.0%) |
| `bench_full_45s_r1_T20` | 4,096 | 191,782 | 2.09% | 45.0 s | ~0.94 s (2.1%) |

| Phase | Metric (µs/op) | T10 | T16 | T20 | Δ (`T20 - T10`) | Est. Share of Tokio Δ |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `bench_hotpath_2s` | `tokio_cpu_us_per_op` (full window) | 22.47 | 32.37 | 39.59 | **+17.12** | 100.0% |
| `bench_hotpath_2s` | `producer_total_cpu_us` (early ~0.68–0.83 s) | 20.41 | 21.34 | 22.03 | +1.62 | ~9.5% (est.) |
| `bench_hotpath_2s` | **Residual outside producer scope** | 2.06 | 11.03 | 17.56 | **+15.50** | **~90.5% (est.)** |
| `bench_full_45s` | `tokio_cpu_us_per_op` (full window) | 28.93 | 37.55 | 40.55 | **+11.62** | 100.0% |
| `bench_full_45s` | `producer_total_cpu_us` (early ~0.82–0.94 s) | 20.57 | 22.25 | 22.50 | +1.93 | ~16.6% (est.) |
| `bench_full_45s` | **Residual outside producer scope** | 8.36 | 15.30 | 18.05 | **+9.69** | **~83.4% (est.)** |

Selected producer substages (`wal_pipeline_summary.csv`, `4,096` completed samples/run, `0.0%` combiner delegate):

| Substage CPU (ns/op) | Hotpath `T10 / T16 / T20` | Hotpath Δ | Full 45 s `T10 / T16 / T20` | Full Δ |
| --- | --- | ---: | --- | ---: |
| `admission_cpu_ns` | 4,700 / 5,043 / 5,324 | +624 | 4,660 / 5,220 / 5,336 | +676 |
| `sequencer_hold_cpu_ns` | 3,561 / 3,739 / 3,896 | +335 | 3,495 / 3,860 / 3,894 | +399 |
| `commit_setup_cpu_ns` | 2,827 / 2,952 / 3,087 | +260 | 2,771 / 3,074 / 3,083 | +311 |
| `frame_finish_cpu_ns` | 4,820 / 4,974 / 5,095 | +275 | 4,853 / 5,052 / 5,132 | +279 |
| `admit_coordinator_enter_and_alloc_lock_cpu_ns` | 589 / 644 / 667 | +77 | 569 / 657 / 686 | +116 |
| `admit_deferred_alloc_cpu_ns` | 452 / 486 / 520 | +68 | 438 / 506 / 516 | +78 |
| `admit_ticket_publish_and_signal_cpu_ns` | 647 / 701 / 731 | +84 | 656 / 715 / 720 | +64 |
| `sequencer_wait_cpu_ns` | 474 / 512 / 540 | +66 | 492 / 528 / 563 | +72 |
| `lane_admission_wait_cpu_ns` | 598 / 602 / 644 | +47 | 604 / 679 / 661 | +57 |

### 2. Context Switches & CPU Migrations (`/proc` & `perf stat`)

| Source | Phase / Metric | T10 | T16 | T20 | Ratio (`T20 / T10`) |
| --- | --- | ---: | ---: | ---: | ---: |
| `/proc` | `rel_hotpath_2s` Tokio `vol_cs/op` | 0.366 | 0.953 | 1.275 | **3.48x** |
| `/proc` | `rel_hotpath_2s` Tokio `nonvol_cs/op` | 0.003 | 0.035 | 0.192 | **64.0x** |
| `/proc` | `rel_full_45s` Tokio `vol_cs/op` | 0.416 | 0.872 | 0.997 | **2.40x** |
| `/proc` | `rel_full_45s` Tokio `nonvol_cs/op` | 0.012 | 0.118 | 0.341 | **28.4x** |
| `perf stat` | `perf_hotpath_10s` `context-switches/op` | 0.502 | 1.019 | 1.743 | **3.47x** |
| `perf stat` | `perf_hotpath_10s` `cpu-migrations/op` | 0.0025 | 0.0216 | 0.1737 | **69.5x** |
| `perf stat` | `perf_full_30s` `context-switches/op` | 0.545 | 1.162 | 1.420 | **2.61x** |
| `perf stat` | `perf_full_30s` `cpu-migrations/op` | 0.0081 | 0.0560 | 0.1709 | **21.1x** |

Raw `perf stat` rates: `perf_hotpath_10s` `context-switches` jumped from `184,620/s -> 523,300/s` and `cpu-migrations` from `912/s -> 52,160/s`; `perf_full_30s` `context-switches` jumped from `180,226/s -> 422,392/s` and `cpu-migrations` from `2,689/s -> 50,836/s`.

### 3. Mutex Lock Contention (`mutex_lock_summary.csv`, `bench_full_45s` ranked by wait Δ)

| Lock | Acq/op (`T10/T20`) | Contended % (`T10/T16/T20`) | Est. Wait ns/op (`T10/T16/T20`) | Wait Δ (ns/op) | Est. Hold ns/op (`T10/T16/T20`) | Wait P99 ns (`T10/T20`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `reservation_owner_admission` | 1.08 / 1.08 | 8.05 / 7.30 / 6.90 | 503.9 / 594.1 / 799.8 | **+295.9** | 1,528.9 / 1,794.8 / 1,868.8 | 16,384 / 32,768 |
| `resource_ledger_admission` | 1.08 / 1.08 | 9.00 / 9.58 / 9.18 | 348.1 / 402.8 / 460.3 | **+112.2** | 348.9 / 380.9 / 349.7 | 16,384 / 16,384 |
| `v8_ticket_resources_producer` | 1.08 / 1.08 | 3.69 / 2.92 / 2.86 | 146.8 / 169.1 / 215.1 | **+68.3** | 445.1 / 489.6 / 486.2 | 2,048 / 2,048 |
| `mvcc_sequencer` | 1.08 / 1.08 | 6.21 / 7.23 / 6.57 | 238.5 / 288.9 / 297.0 | **+58.5** | 395.4 / 462.3 / 446.3 | 4,096 / 4,096 |
| `reservation_owner_retire` | 0.07 / 0.08 | 6.44 / 5.75 / 5.67 | 23.0 / 40.2 / 53.3 | +30.3 | 308.6 / 345.9 / 362.0 | 16,384 / 32,768 |
| `v8_extent_state` | 0.04 / 0.04 | 0.31 / 0.64 / 1.01 | 3.1 / 6.2 / 24.2 | +21.1 | 23.9 / 41.2 / 35.3 | 256 / 512 |
| `reservation_owner` | 0.03 / 0.03 | 8.02 / 7.23 / 7.70 | 14.4 / 15.3 / 26.9 | +12.5 | 36.9 / 44.3 / 46.6 | 32,768 / 32,768 |
| `resource_ledger_retire` | 0.07 / 0.08 | 9.65 / 9.95 / 9.18 | 16.7 / 20.6 / 28.1 | +11.4 | 227.9 / 256.2 / 262.1 | 4,096 / 16,384 |
| `v8_coordinator_state_admission` | 1.08 / 1.08 | 6.83 / 5.69 / 5.48 | 264.1 / 255.1 / 273.5 | +9.4 | 1,041.2 / 1,156.2 / 1,193.2 | 4,096 / 2,048 |
| `v8_ticket_resources_retire` | 0.14 / 0.15 | 1.69 / 1.73 / 1.75 | 12.7 / 16.1 / 17.9 | +5.2 | 167.4 / 188.7 / 199.6 | 512 / 512 |
| `resource_ledger` | 0.03 / 0.03 | 9.04 / 10.01 / 9.09 | 6.3 / 15.8 / 8.8 | +2.5 | 10.2 / 13.6 / 12.7 | 4,096 / 4,096 |
| `v8_extent_preparation` | 0.00 / 0.00 | 0.00 / 0.00 / 0.00 | 0.2 / 0.2 / 0.2 | 0.0 | 1,311.2 / 1,637.1 / 1,524.1 | 256 / 256 |
| `mvcc_publication` | 0.00 / 0.00 | 0.00 / 0.00 / 0.00 | 0.0 / 0.0 / 0.0 | 0.0 | 0.0 / 0.0 / 0.0 | — |
| `v8_data_submission` | 0.00 / 0.00 | 0.00 / 0.00 / 0.00 | 0.0 / 0.0 / 0.0 | 0.0 | 0.0 / 0.0 / 0.0 | — |
| `v8_frontier_allocator_admission` | 1.08 / 1.08 | 0.58 / 0.52 / 0.56 | 100.8 / 93.6 / 95.6 | -5.2 | 214.7 / 231.8 / 240.0 | 256 / 256 |

In `bench_hotpath_2s`, `mvcc_sequencer` (`199.0 -> 280.4 ns/op`, `+81.4 ns/op`) and `v8_ticket_resources_producer` (`101.8 -> 137.8 ns/op`, `+36.0 ns/op`) lead wait growth while `reservation_owner_admission` (`515.6 -> 401.7 ns/op`) stays heavily contended (`5.7%–8.6%`). Note that `mutex_lock_summary.csv` records *only* the 15 instrumented `parking_lot` locks; `perf record` reveals additional contention on uninstrumented `std::sync::Mutex` (`futex::Mutex::lock_contended`).

## P1 Attribution: `perf record` Symbol Breakdown & WAL Batching

### 1. Tokio Thread Symbols (`perf record -F 499 -e cpu-clock`, converted to µs/op = `% × proc_cpu_us_per_op`)

| Domain / Symbol | `perf_hotpath_10s` (`T10/T16/T20` µs/op) | Hotpath Δ | `perf_full_30s` (`T10*/T16/T20*` µs/op) | Full Δ* |
| --- | ---: | ---: | ---: | ---: |
| `[k]` `finish_task_switch.isra.0` | 0.87 / 2.02 / 3.76 | **+2.88** | 0.90 / 2.17 / 3.24 | **+2.34** |
| `[k]` `_raw_spin_unlock_irqrestore` | 0.94 / 2.06 / 3.65 | **+2.71** | 1.43 / 2.47 / 3.26 | **+1.82** |
| `[k]` `__pv_queued_spin_lock_slowpath` | 0.07 / 0.63 / 0.83 | **+0.76** | 0.10 / 0.77 / 1.33 | **+1.23** |
| `[.]` `parking_lot::RawMutex::lock_slow` | 0.61 / 1.24 / 1.94 | **+1.33** | 0.70 / 1.25 / 1.19 | +0.50 |
| `[.]` `std::sys::sync::mutex::futex::Mutex::lock_contended` | 0.30 / 0.93 / 0.95 | **+0.65** | 0.40 / 0.88 / 1.34 | **+0.94** |
| `[k]` `__schedule` | 0.52 / 0.97 / 1.24 | **+0.71** | 0.51 / 0.88 / 0.79 | +0.28 |
| `[.]` `parking_lot_core::WordLock::lock_slow` | 0.03 / 0.32 / 0.66 | **+0.63** | 0.00 / 0.19 / 0.25 | +0.25 |
| `[.]` `tokio::sync::notify::NotifiedProject::poll_notified` | 0.53 / 0.95 / 0.99 | +0.46 | 0.62 / 0.95 / 1.18 | **+0.55** |
| `[.]` `write_point_put_native_owned` | 0.81 / 1.10 / 1.21 | +0.40 | 0.74 / 1.01 / 1.24 | +0.50 |
| `[.]` `publish_commit_ts_async` | 0.34 / 0.53 / 0.79 | +0.45 | 0.36 / 0.61 / 0.57 | +0.21 |
| `[.]` `crossbeam_skiplist::SkipList::search_pos` | 1.04 / 1.24 / 1.37 | +0.34 | 1.29 / 1.34 / 1.53 | +0.24 |
| `[.]` `_blake3_compress_in_place_avx512` | 1.21 / 1.46 / 1.39 | +0.18 | 1.40 / 1.36 / 1.58 | +0.18 |
| `[.]` `malloc` | 0.42 / 0.64 / 0.59 | +0.17 | 0.51 / 0.58 / 0.76 | +0.25 |
| `[.]` `crc32fast::baseline::update_fast_16` | 0.25 / 0.28 / 0.36 | +0.11 | 0.50 / 0.46 / 0.54 | +0.04 |
| `[.]` `std::sys::env::unix::getenv` | 0.10 / 0.16 / 0.12 | +0.02 | 0.14 / 0.17 / 0.21 | +0.06 |
| `[.]` `__sched_yield` | 0.12 / 0.20 / 0.34 | +0.22 | 0.10 / 0.22 / 0.23 | +0.13 |

`*` `perf_full_30s_r1_T10` and `perf_full_30s_r1_T20` each logged 5 ignored thread-attach open failures in `perf record` (in T20, `wal-io-worker` fell to `0.18%` flat / `1.94%` inclusive vs `4.54%` / `10.53%` at T16 despite similar `/proc` worker CPU), so their percentages and converted `µs/op` values are **likely inflated** (~10% at T20). All three `perf_hotpath_10s` captures and `perf_full_30s_r1_T16` had 0 attach warnings. Capture sub-windows: `perf_hotpath_10s` (`delay=1 s`, `stat=2 s`, `record=4 s` inside 10 s), `perf_full_30s` (`delay=6 s`, `stat=4 s`, `record=10 s` inside 30 s).

Kernel vs userspace DSO share on `tokio-rt-worker*` (% of all process samples, `perf_hotpath_10s` — 0 attach warnings):
- `T10`: userspace bin `38.52%`, kernel **`11.14%`**, libc `8.05%`, vdso `1.46%`
- `T16`: userspace bin `40.23%`, kernel **`18.79%`**, libc `8.70%`, vdso `1.26%`
- `T20`: userspace bin `38.18%`, kernel **`26.12%`**, libc `7.68%`, vdso `1.18%`

Two secondary observations worth checking in follow-up work:
- `std::sys::env::unix::getenv` accounts for `0.25%–0.39%` (`0.10–0.21 µs/op`) on Tokio threads.
- `sha2::sha256::x86::digest_blocks` appears at `1.50%–1.91%` (`0.76–0.97 µs/op`) on `tokio-rt-worker` in `perf_full_30s` (consistent with async/blocking tasks running on Tokio workers during flush/rotation/archive paths).

### 2. WAL Worker Batching & Wait Counters (`runs/bench_*/result.json`)

| Phase | Arm | `commit_groups` | `commit_buffers` | Avg Tickets/Group | Solo Groups | `memtable_insert_ns/op` | `fdatasync_ns/op` | `credit_wait` / `win_full` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bench_hotpath_2s` | T10 | 48,067 | 773,577 | 16.09 | 1,208 | 3,134.3 | 3,166.2 | 0 / 0 |
| `bench_hotpath_2s` | T16 | 51,399 | 727,618 | 14.16 | 1,044 | 3,532.6 | 3,869.6 | 0 / 0 |
| `bench_hotpath_2s` | T20 | 50,396 | 634,226 | 12.58 | 1,082 | 3,710.1 | 4,522.0 | 0 / 0 |
| `bench_full_45s` | T10 | 911,865 | 14,370,122 | 15.76 | 33,226 | 4,103.3 | 3,548.8 | 0 / 0 |
| `bench_full_45s` | T16 | 865,628 | 13,000,171 | 15.02 | 30,192 | 4,532.9 | 4,376.6 | 0 / 0 |
| `bench_full_45s` | T20 | 887,681 | 12,530,167 | 14.12 | 27,323 | 4,632.5 | 4,597.1 | 0 / 0 |

(`retire_owner_switches=0` and `retire_durable_pinned_fallback_count=0` on all 6 runs; `v8_data_group_size_*` counters remained 0 in this V9 worker configuration.)

## Evidence-Backed Next Priorities

1. **Right-size foreground runtime threads (`T=10` or core-budgeted pool)**: Avoid oversubscribing `22 vCPUs` with `T=16–20` Tokio threads alongside WAL workers, V9 archive threads, and background LSM threads; CPU migrations jump `21x–70x` and involuntary context switches jump `28x–64x` with net negative TPS.
2. **Reduce `reservation_owner_admission` / `resource_ledger_admission` and uninstrumented `std::sync::Mutex` contention**: These are the top two instrumented mutex wait escalators (`+295.9` and `+112.2 ns/op` in `bench_full_45s`), and `std::sys::sync::mutex::futex::Mutex::lock_contended` grows even more sharply in `perf` (`+0.94 µs/op` full_30s, `+0.65 µs/op` hotpath).
3. **Cache env lookups (`std::sys::env::unix::getenv`) off the hot path** and audit `tokio::sync::notify::NotifiedProject::poll_notified` + wakeup coalescing to reduce voluntary context switches (`0.37 -> 1.28/op`).
4. **Keep V8/V9 WAL serialization (`blake3`) and `crossbeam_skiplist` lower priority than lock/wakeup reduction** — they grow only `+0.18` and `+0.24–0.34 µs/op` across `T10 -> T20`.

## Archived Artifacts

- Summary & metadata: `summary.json`, `remote-exit.json`, `host-metadata.json`, `fio_summary.json`, `builds.json`, `plan.json`
- Tabular data: `runs.csv`, `thread_telemetry.csv`, `mutex_lock_summary.csv`, `wal_pipeline_summary.csv`, `perf_summary.json`
- `perf` reports: `perf_perf_{hotpath_10s,full_30s}_r1_T{10,16,20}_{stat,self,children,comm}.txt`
- Reproducibility & raw archive: `run_z3_v9_expa_cpu_attr.py`, `split_ssds_3.sh`, `v9-22vcpu-cli.patch`, `v9-22vcpu-cli-expa-bench.patch`, `z3-v9-expa-cpu-attr.tgz`, `z3-v9-expa-cpu-attr.tgz.sha256`
