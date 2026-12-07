# RFC 034 U4.4 `io_uring` `Fsync` vs Synchronous `fdatasync` Diagnostic A/B Benchmark (GCP `c4-standard-16-lssd`, 2026-12-07)

## Diagnostic Summary & Key Findings

This 100-run bench-only experiment (`TOYKV_BENCH_V8_WORKER_FSYNC_MODE=io_uring|sync_fdatasync`, `#[cfg(feature = "bench")]` from [PR #652](https://github.com/ben1009/toy-kv-engine/pull/652)) isolates how much of the remaining `Worker-local` vs `Segment` throughput gap comes from `io_uring` `opcode::Fsync` (`FsyncFlags::DATASYNC`) vs synchronous `fdatasync` and from `worker_critical_path` instrumentation overhead.

> **Diagnostic-only note:** Synchronous `fdatasync` blocks the I/O worker event loop and is **not** proposed as a production replacement; this experiment diagnoses the `Point w=1` and per-sync latency bottleneck.

1. **`Point w=1` throughput improves dramatically with synchronous `fdatasync` execution (`+25.59%` vs `io_uring`, `+20.51%` vs `Segment`):**
   - `C (WL fdatasync OFF)` achieved **8,092.9 puts/s** vs `B (WL io_uring OFF)` **6,444.1 puts/s** (**+25.59%** paired, 5/5 reps improved) and **-27.04%** CPU/put (`53.74` vs `72.82 µs/put`).
   - `C (WL fdatasync OFF)` also outperformed `A (Segment OFF)` **6,724.3 puts/s** by **+20.51%** (5/5 reps improved, **-30.84%** CPU/put).
   - `fsync_submit_start_to_cqe` on `Point w=1` dropped from **31.4 µs** (`D`, `io_uring`: `1.3 µs` submit syscall + `30.1 µs` submit-return-to-CQE) to **5.1 µs** (`E`, `sync_fdatasync`), a **-26.3 µs/sync** saving (measured on the instrumented `D`/`E` arms) that is a major contributor to the `Point w=1` gap (`B vs A`: **-4.53%** -> `C vs A`: **+20.51%**). Separating how much of that `30.1 µs` comes from kernel `io-wq` scheduling, device flush, and CQE reap/wakeup requires kernel tracepoint attribution (**U4.4b**).
2. **`Point w=16`, `Point w=32`, and `Async C16` show elevated sync latency on this VM (~120–178 µs/sync; high-concurrency conclusions deferred):**
   - Compared to U4.2 (`fsync` `~39–40 µs`, `Segment` `55.6k–66.4k puts/s` on a different VM), this VM exhibited 3–4.5× higher `fsync` start->cqe (`123.2 µs` on `Point w=16`, `178.1 µs` on `Point w=32`, `120.3 µs` on `Async C16` in `D`) and a 55–61% lower `Segment` baseline (`25.2k–26.1k puts/s`, not a code regression). A likely hypothesis is host/NVMe-level sync latency interference masking concurrency differences, though this is not confirmed without device-level traces.
   - In Repetition 5, all 5 arms recovered on `Point w=32` (`~34.6k–35.3k puts/s`) and `Async C16` (`~33.7k–34.1k puts/s`), whereas `Point w=16` exhibited intra-repetition drift (`A: 25,227`, `B: 24,719`, `C: 24,795`, `D: 28,224`, `E: 33,769 puts/s`).
   - Under these elevated sync latencies, `C vs B` throughput was near parity (`Point w=16`: **+0.85%**, 5/5; `Point w=32`: **-0.17%**, 2/5; `Async C16`: **+0.36%**, 3/5), while `sync_fdatasync` still saved **23–32 µs/sync** (`E` vs `D`: `97.3 vs 123.2 µs` on `Point w=16`, `146.0 vs 178.1 µs` on `Point w=32`, `97.0 vs 120.3 µs` on `Async C16`) and **-2.45% to -6.26%** CPU/put (`C vs B`).
   - `Worker-local` (`B` and `C`) stayed within **-0.65% to -2.26%** of `Segment` (`A`) across `Point w=16`, `Point w=32`, and `Async C16` while using **-6.43% to -12.76%** less CPU/put. Final high-concurrency conclusions are deferred until a clean-SSD rerun.
3. **`worker_critical_path` instrumentation overhead (`D vs B`, `E vs C`) is minor:**
   - `Point w=1`: `D vs B` **-1.71%** throughput (`+1.38%` CPU/put), `E vs C` **-3.15%** (`+3.03%` CPU/put).
   - `Point w=16`, `Point w=32`, `Async C16`: **-0.17% to +0.86%** throughput (`+0.20%` to `+2.17%` CPU/put, except `D vs B` `Point w=16` `-0.53%` CPU).
4. **Next Steps:**
   - **U4.4b (P0 — immediate):** Attribute the `30.1 µs` `Submit Return -> CQE` gap via eBPF / kernel tracepoints (kernel `io-wq` scheduling, `fsync` execution, kernel completion, worker CQE reap/wakeup) before attempting `SQPOLL` or `IOPOLL`.
   - **Clean-SSD qualification & high-concurrency rerun (P0):** Gate new GCP VMs with a short `Segment` qualification check matching U4.2 historical baselines (`~55k–66k puts/s` at `w=16/32`) before running high-concurrency A/B.
   - **Adaptive Hybrid durability (conditional, post-clean-SSD validation):** Evaluate low-concurrency `sync_fdatasync` + high-concurrency `io_uring` only after confirming clean-SSD high-concurrency behavior.
   - **U4.6 (parallel)** global allocator evaluation and **U4.3 (parallel)** `CoordinatorState` publication split-phase attribution on `main`.

## Method & Provenance

- **Host & Storage**: Single GCP `c4-standard-16-lssd` VM (`us-central1-b`, 16 vCPUs, two 375 GiB NVMe Local SSDs in RAID0 `/dev/md127`, `ext4`).
- **Source & Binary**:
  - `main` commit: `4ad3704b54fb626ba4e01005beb4fa7130eb8a57` + U4.4 patch (`fa287e3a9606ee8d35d57c581f0fcb917b6d643d8277e3fdcdf5d4f5e06cf760`, merged as `8d49f65a`)
  - `write-perf` SHA-256: `2d8ac1faae9b8fb3da6b7bd327915494dad3d48f80464abeb767fdd3f3e32b1a`
- **Observed I/O Metadata** (`wal_io_stable: true` per run between start and end; the observed I/O settings below matched across all 100 runs):
  - `data`: `o_direct = true`
  - `frontier`: `o_direct = true`
  - `sync`: `o_direct = false`
  - `format_version = 8`
  - `worker_coalesce_mode = "dynamic"` across all arms
  - `worker_durability_state_mode` verified per arm (`coordinator` for `A`; `worker_local` for `B`, `C`, `D`, `E`)
  - `worker_fsync_mode` verified per arm (`io_uring` for `A`, `B`, `D`; `sync_fdatasync` for `C`, `E`)
  - `worker_critical_path_enabled` verified per arm (`false` for `A`, `B`, `C`; `true` for `D`, `E`)
- **Experimental Design**:
  - 5 arms × 4 workloads (`Point w=1`, `Point w=16`, `Point w=32`, `Async C16` with `tokio_threads=2`; `num=100,000`, `latency_sample_every=10`) × 5 counterbalanced repetitions = **100 runs**.
  - Arm `A` ran with `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`; Arms `B`–`E` ran with `TOYKV_BENCH_V8_WORKER_COORDINATOR_RETRY_MODE=event_driven` (`5 µs`) and `TOYKV_BENCH_V8_WORKER_DURABILITY_STATE_MODE=worker_local`.
- **Verification & Archive Retention**:
  - **Local archive retention & checksum**: The transferred raw benchmark bundle (`results-100.tar.gz`, 4,303,364 bytes) is retained locally (untracked, outside git per repository policy) at `bench-results/gcp-wal-20261207T083855Z/collection-attempt-01/results-100.tar.gz` with verified SHA-256 `21e81dc86a0d7f910e23745f13222ff76379dcf421530d3fa9815c0568903745`.
  - **Suite & run-level verification** (`verify_v8_u4_4_results_directory`: `verified: true`, `planned: 100`, `observed: 100`, `errors: []`):
    - `summary.json`: `complete: true`, `results_len: 100`.
    - `remote-exit.json`: `failed: false`, `runs_started: 100`, `runs_attempted: 100`.
    - **Per-run files**: All 100 planned run directories (`r{1..5}-{w1-point,w16-point,w32-point,w16-async_point_c16}-{u4_4_segment,u4_4_wl_iouring_off,u4_4_wl_fdatasync_off,u4_4_wl_iouring_on,u4_4_wl_fdatasync_on}`) contain a successful `result.json` (`ops: 100000`, `wal_io_stable: true`) and matching `run-metadata.json`.
  - **Cloud teardown**: The benchmark VM, temporary SSH firewall rule, and temporary isolated Terraform VPC/subnet were destroyed and verified absent (`instances`, `firewall-rules`, `networks`, `subnets`, and `routes` filtered for `walbench` all empty) after local verification passed.

## 5-Repetition Absolute Medians (100 Runs)

| Workload | Arm | Throughput (puts/s) | CPU (µs/put) | P50 (ms) | P99 (ms) | Syncs | Puts/Sync | Avg Sync Int (µs) | `fsync` start->cqe (µs) | `ppoll` avg (µs) | `data_cqe_to_apply` avg (ns) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Point w=1` | `A (Segment OFF)` | 6,724.3 | 77.58 | 0.133 | 0.583 | 100,000 | 1.00 | 150.6 | — | — | — |
| `Point w=1` | `B (WL io_uring OFF)` | 6,444.1 | 72.82 | 0.143 | 0.504 | 100,000 | 1.00 | 156.7 | — | — | — |
| `Point w=1` | `C (WL fdatasync OFF)` | 8,092.9 | 53.74 | 0.112 | 0.486 | 100,000 | 1.00 | 125.5 | — | — | — |
| `Point w=1` | `D (WL io_uring ON)` | 6,370.6 | 73.68 | 0.143 | 0.554 | 100,000 | 1.00 | 157.0 | 31.4 | 34.0 | 73.0 |
| `Point w=1` | `E (WL fdatasync ON)` | 7,874.7 | 54.87 | 0.113 | 0.491 | 100,000 | 1.00 | 127.0 | 5.1 | 36.3 | 68.2 |
| `Point w=16` | `A (Segment OFF)` | 25,176.0 | 55.25 | 0.372 | 4.160 | 11,659 | 8.58 | 352.1 | — | — | — |
| `Point w=16` | `B (WL io_uring OFF)` | 24,718.5 | 49.72 | 0.375 | 4.336 | 11,981 | 8.35 | 350.7 | — | — | — |
| `Point w=16` | `C (WL fdatasync OFF)` | 24,942.5 | 48.36 | 0.383 | 3.980 | 11,784 | 8.49 | 353.4 | — | — | — |
| `Point w=16` | `D (WL io_uring ON)` | 24,843.8 | 50.00 | 0.377 | 4.211 | 12,024 | 8.32 | 335.1 | 123.2 | 47.1 | 138.9 |
| `Point w=16` | `E (WL fdatasync ON)` | 24,916.9 | 49.10 | 0.382 | 4.047 | 11,826 | 8.46 | 339.6 | 97.3 | 36.3 | 123.1 |
| `Point w=32` | `A (Segment OFF)` | 26,104.8 | 69.06 | 0.835 | 4.961 | 7,746 | 12.91 | 515.5 | — | — | — |
| `Point w=32` | `B (WL io_uring OFF)` | 25,551.6 | 62.89 | 0.844 | 5.001 | 7,563 | 13.22 | 539.1 | — | — | — |
| `Point w=32` | `C (WL fdatasync OFF)` | 25,598.2 | 61.46 | 0.865 | 5.173 | 7,719 | 12.96 | 528.8 | — | — | — |
| `Point w=32` | `D (WL io_uring ON)` | 25,574.8 | 63.70 | 0.837 | 5.008 | 7,546 | 13.25 | 518.2 | 178.1 | 54.9 | 144.2 |
| `Point w=32` | `E (WL fdatasync ON)` | 25,557.9 | 61.89 | 0.871 | 5.057 | 7,718 | 12.96 | 506.9 | 146.0 | 42.6 | 126.9 |
| `Async C16` | `A (Segment OFF)` | 25,241.9 | 54.54 | 0.356 | 4.305 | 12,085 | 8.27 | 345.0 | — | — | — |
| `Async C16` | `B (WL io_uring OFF)` | 24,913.5 | 50.30 | 0.374 | 3.976 | 12,523 | 7.99 | 334.0 | — | — | — |
| `Async C16` | `C (WL fdatasync OFF)` | 25,003.0 | 47.23 | 0.397 | 4.043 | 12,308 | 8.12 | 336.9 | — | — | — |
| `Async C16` | `D (WL io_uring ON)` | 24,964.7 | 50.72 | 0.377 | 4.034 | 12,530 | 7.98 | 318.4 | 120.3 | 46.7 | 129.0 |
| `Async C16` | `E (WL fdatasync ON)` | 25,073.5 | 47.64 | 0.391 | 4.123 | 12,298 | 8.13 | 322.6 | 97.0 | 38.6 | 117.8 |

## Paired Per-Repetition Median Deltas

Percentages are 5-repetition medians of per-repetition paired relative deltas (positive means higher throughput, higher CPU/put, or higher P99); parenthetical counts show how many of the 5 repetitions had higher throughput for the candidate arm.

| Workload | Comparison | Throughput (wins) | CPU/put | P99 |
| --- | --- | ---: | ---: | ---: |
| `Point w=1` | `C vs B` (`fdatasync` vs `io_uring`, CP OFF) | +25.59% (5/5) | -27.04% | -5.70% |
| `Point w=1` | `D vs B` (`CP ON vs OFF`, `io_uring`) | -1.71% (2/5) | +1.38% | +14.61% |
| `Point w=1` | `E vs C` (`CP ON vs OFF`, `fdatasync`) | -3.15% (1/5) | +3.03% | +3.78% |
| `Point w=1` | `B vs A` (`WL io_uring OFF` vs `Segment`) | -4.53% (0/5) | -6.13% | -13.55% |
| `Point w=1` | `C vs A` (`WL fdatasync OFF` vs `Segment`) | +20.51% (5/5) | -30.84% | -13.99% |
| `Point w=1` | `E vs D` (`fdatasync` vs `io_uring`, CP ON) | +24.15% (5/5) | -24.95% | -12.81% |
| `Point w=16` | `C vs B` (`fdatasync` vs `io_uring`, CP OFF) | +0.85% (5/5) | -2.73% | -4.94% |
| `Point w=16` | `D vs B` (`CP ON vs OFF`, `io_uring`) | +0.86% (4/5) | -0.53% | -4.93% |
| `Point w=16` | `E vs C` (`CP ON vs OFF`, `fdatasync`) | -0.09% (2/5) | +2.17% | +2.31% |
| `Point w=16` | `B vs A` (`WL io_uring OFF` vs `Segment`) | -2.02% (0/5) | -10.13% | +5.75% |
| `Point w=16` | `C vs A` (`WL fdatasync OFF` vs `Segment`) | -0.93% (0/5) | -12.76% | -5.27% |
| `Point w=16` | `E vs D` (`fdatasync` vs `io_uring`, CP ON) | +0.52% (4/5) | -1.80% | -7.06% |
| `Point w=32` | `C vs B` (`fdatasync` vs `io_uring`, CP OFF) | -0.17% (2/5) | -2.45% | +3.45% |
| `Point w=32` | `D vs B` (`CP ON vs OFF`, `io_uring`) | -0.00% (2/5) | +1.08% | -0.04% |
| `Point w=32` | `E vs C` (`CP ON vs OFF`, `fdatasync`) | +0.09% (3/5) | +0.20% | -3.71% |
| `Point w=32` | `B vs A` (`WL io_uring OFF` vs `Segment`) | -2.26% (0/5) | -8.49% | -0.85% |
| `Point w=32` | `C vs A` (`WL fdatasync OFF` vs `Segment`) | -2.05% (0/5) | -10.73% | +5.78% |
| `Point w=32` | `E vs D` (`fdatasync` vs `io_uring`, CP ON) | -0.07% (2/5) | -2.85% | +1.04% |
| `Async C16` | `C vs B` (`fdatasync` vs `io_uring`, CP OFF) | +0.36% (3/5) | -6.26% | +1.83% |
| `Async C16` | `D vs B` (`CP ON vs OFF`, `io_uring`) | +0.07% (3/5) | +0.25% | -0.29% |
| `Async C16` | `E vs C` (`CP ON vs OFF`, `fdatasync`) | -0.17% (2/5) | +1.51% | +0.31% |
| `Async C16` | `B vs A` (`WL io_uring OFF` vs `Segment`) | -0.65% (0/5) | -6.43% | -4.25% |
| `Async C16` | `C vs A` (`WL fdatasync OFF` vs `Segment`) | -1.04% (1/5) | -11.97% | -4.99% |
| `Async C16` | `E vs D` (`fdatasync` vs `io_uring`, CP ON) | +0.35% (3/5) | -5.54% | +2.72% |

## `D` (`io_uring ON`) vs `E` (`sync_fdatasync ON`) Critical-Path Breakdown (5-Repetition Medians)

Note: In `sync_fdatasync` mode (`E`), synthetic CQE timing records the full blocking `fdatasync` wall time in `fsync_submit_syscall`, and `fsync_submit_return_to_cqe` is `0.0`. Note also that `fsync_submit_start_to_cqe` ends at different points in the two modes: `sync_fdatasync` (`E`) ends immediately when `fdatasync()` returns, whereas `io_uring` (`D`) ends when the worker reaps the CQE, so `io_uring` values can include completion-reap/wakeup delay not present in the synchronous call.

| Workload | Arm | `fsync_submit_syscall` (µs) | `fsync_submit_return_to_cqe` (µs) | `fsync_submit_start_to_cqe` (µs) | `ppoll` avg / p50 / p95 (µs) | `data_cqe_to_apply` avg / p99 (ns) | `frontier_prepare_busy` | `Retry Wait/Sync` (µs) |
| --- | --- | ---: | ---: | ---: | --- | --- | ---: | ---: |
| `Point w=1` | `D (io_uring ON)` | 1.3 | 30.1 | 31.4 | `34.0 / 32.8 / 49.2` | `73.0 / 255` | 0 | 0.000 |
| `Point w=1` | `E (fdatasync ON)` | 5.1 | 0.0 | 5.1 | `36.3 / 32.8 / 57.3` | `68.2 / 191` | 0 | 0.000 |
| `Point w=16` | `D (io_uring ON)` | 2.0 | 121.1 | 123.2 | `47.1 / 12.3 / 163.8` | `138.9 / 639` | 109 | 0.132 |
| `Point w=16` | `E (fdatasync ON)` | 97.3 | 0.0 | 97.3 | `36.3 / 12.3 / 163.8` | `123.1 / 639` | 122 | 0.138 |
| `Point w=32` | `D (io_uring ON)` | 2.9 | 175.0 | 178.1 | `54.9 / 10.2 / 262.1` | `144.2 / 639` | 137 | 0.378 |
| `Point w=32` | `E (fdatasync ON)` | 146.0 | 0.0 | 146.0 | `42.6 / 10.2 / 262.1` | `126.9 / 639` | 171 | 0.479 |
| `Async C16` | `D (io_uring ON)` | 1.9 | 118.3 | 120.3 | `46.7 / 12.3 / 163.8` | `129.0 / 639` | 62 | 0.077 |
| `Async C16` | `E (fdatasync ON)` | 97.0 | 0.0 | 97.0 | `38.6 / 10.2 / 196.6` | `117.8 / 511` | 66 | 0.084 |

## Per-Repetition 5-Arm Summary (All 100 Runs)

| Workload | Rep | A `Seg` (puts/s) | B `io_uring OFF` (puts/s) | C `fdatasync OFF` (puts/s) | D `io_uring ON` (puts/s) | E `fdatasync ON` (puts/s) | `C vs B` | `C vs A` | `B vs A` | CPU/put `A / B / C` (µs) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `Point w=1` | 1 | 6,757.6 | 6,580.6 | 8,143.3 | 6,279.9 | 7,846.2 | +23.75% | +20.51% | -2.62% | `76.58 / 74.09 / 53.84` |
| `Point w=1` | 2 | 6,566.0 | 6,189.0 | 7,913.3 | 6,370.6 | 7,956.0 | +27.86% | +20.52% | -5.74% | `77.12 / 72.52 / 52.91` |
| `Point w=1` | 3 | 6,648.8 | 6,444.1 | 8,092.9 | 6,305.2 | 7,407.7 | +25.59% | +21.72% | -3.08% | `78.09 / 72.57 / 54.01` |
| `Point w=1` | 4 | 6,815.5 | 6,506.7 | 8,130.6 | 6,395.2 | 7,874.7 | +24.96% | +19.30% | -4.53% | `78.39 / 72.95 / 52.30` |
| `Point w=1` | 5 | 6,724.3 | 6,199.9 | 7,987.8 | 6,410.8 | 7,958.9 | +28.84% | +18.79% | -7.80% | `77.58 / 72.82 / 53.74` |
| `Point w=16` | 1 | 25,176.0 | 24,495.4 | 24,942.5 | 24,727.7 | 24,714.3 | +1.83% | -0.93% | -2.70% | `54.88 / 49.32 / 47.97` |
| `Point w=16` | 2 | 25,240.6 | 24,632.2 | 24,961.7 | 24,844.4 | 24,911.1 | +1.34% | -1.10% | -2.41% | `55.25 / 49.33 / 48.36` |
| `Point w=16` | 3 | 25,078.0 | 24,785.6 | 24,996.6 | 24,843.8 | 24,973.9 | +0.85% | -0.32% | -1.17% | `55.58 / 50.44 / 48.44` |
| `Point w=16` | 4 | 25,113.1 | 24,860.7 | 24,915.5 | 24,767.5 | 24,916.9 | +0.22% | -0.79% | -1.00% | `55.21 / 49.72 / 47.73` |
| `Point w=16` | 5 | 25,227.1 | 24,718.5 | 24,794.5 | 28,224.0 | 33,768.6 | +0.31% | -1.71% | -2.02% | `55.87 / 49.97 / 48.74` |
| `Point w=32` | 1 | 26,345.6 | 25,551.6 | 25,619.8 | 25,466.9 | 25,486.7 | +0.27% | -2.75% | -3.01% | `67.68 / 62.89 / 61.21` |
| `Point w=32` | 2 | 26,094.7 | 25,504.8 | 25,188.3 | 25,504.5 | 25,561.4 | -1.24% | -3.47% | -2.26% | `68.81 / 63.03 / 61.70` |
| `Point w=32` | 3 | 26,020.5 | 25,578.7 | 25,534.0 | 25,574.8 | 25,555.8 | -0.17% | -1.87% | -1.70% | `69.74 / 62.64 / 61.46` |
| `Point w=32` | 4 | 26,104.8 | 25,505.1 | 25,598.2 | 25,594.1 | 25,557.9 | +0.37% | -1.94% | -2.30% | `69.06 / 62.79 / 61.17` |
| `Point w=32` | 5 | 35,326.4 | 34,673.8 | 34,603.7 | 34,703.3 | 34,672.3 | -0.20% | -2.05% | -1.85% | `71.64 / 65.56 / 63.96` |
| `Async C16` | 1 | 25,284.5 | 24,854.9 | 25,002.9 | 24,872.6 | 24,960.5 | +0.60% | -1.11% | -1.70% | `53.51 / 50.86 / 47.23` |
| `Async C16` | 2 | 25,207.2 | 24,723.1 | 25,243.9 | 24,964.7 | 25,199.7 | +2.11% | +0.15% | -1.92% | `53.31 / 50.30 / 46.93` |
| `Async C16` | 3 | 25,241.9 | 25,077.5 | 24,978.6 | 24,892.1 | 25,073.5 | -0.39% | -1.04% | -0.65% | `54.54 / 51.03 / 48.09` |
| `Async C16` | 4 | 25,011.0 | 24,913.5 | 25,003.0 | 25,016.2 | 24,882.1 | +0.36% | -0.03% | -0.39% | `54.58 / 50.15 / 47.28` |
| `Async C16` | 5 | 34,063.1 | 33,859.0 | 33,695.3 | 33,806.4 | 33,749.9 | -0.48% | -1.08% | -0.60% | `54.59 / 49.93 / 46.80` |
