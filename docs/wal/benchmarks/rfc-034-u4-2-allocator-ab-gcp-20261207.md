# RFC 034 U4.2 Allocator-State Split A/B Benchmark (GCP `c4-standard-16-lssd`, 2026-12-07)

## Decision & U4.2 Acceptance Evaluation

**Architectural validation PASS; RFC 034 performance acceptance FAIL (not yet met).** Splitting `FrontierAllocatorState` from `CoordinatorState` (`PR #650`) succeeded in cutting `frontier_prepare_busy_count` by 68–94% without regressing `Segment`, but reducing allocator lock contention did not improve throughput, confirming that FRONTIER reservation lock contention is no longer the primary throughput bottleneck in `Worker-local` mode (Coordinator publication lock contention remains unmeasured until U4.3 split-phase attribution).

| Acceptance Criterion | Result | Observed Evidence |
| --- | --- | --- |
| `Point w=16` `frontier_prepare_busy_count` `-90%` | **PASS** | `1,425 -> 102` (**-92.5%** paired; `Retry Wait/Sync`: `1.579 -> 0.126 µs`, **-92.1%**) |
| `Point w=32` `frontier_prepare_busy_count` `-90%` | **PASS** | `3,052 -> 177` (**-94.0%** paired; `Retry Wait/Sync`: `6.618 -> 0.417 µs`, **-93.6%**) |
| `Async C16` `frontier_prepare_busy_count` `-90%` | **FAIL** | `539 -> 119` (**-77.9%** paired; `Retry Wait/Sync`: `0.587 -> 0.303 µs`, **-48.4%**) |
| `Segment` non-regression (`U4.2 Seg` vs `U4.1b Seg`) | **PASS** | Paired throughput `-1.08%` to `+2.11%` across all 6 workloads |
| `Point w=32 >= Segment` (`U4.2 WL` vs `U4.2 Seg`) | **FAIL** | **-4.10%** paired (`63,692.2` vs `66,417.3` puts/s, 1/5 reps improved) |
| `Batch16 vs Segment` `<= 3%` drop (`U4.2 WL` vs `U4.2 Seg`) | **FAIL** | **-6.30%** paired (`392,501.2` vs `420,392.6` puts/s, 0/5 reps improved; trails in all 5 reps) |
| `Batch64 vs Segment` `<= 3%` drop (`U4.2 WL` vs `U4.2 Seg`) | **PASS** | **+0.20%** paired (`629,912.9` vs `628,686.9` puts/s, 4/5 reps improved) |

- **`frontier_prepare_busy_count` contention**:
  - `Batch16 w=16`: `3 -> 0` (**-87.5%** paired across the 4 non-zero baseline repetitions; Rep 3 is `0 -> 0`).
  - `Batch64 w=16`: `33 -> 9` (**-67.7%** paired).
  - `data_apply_busy_count == 0`, `ready_snapshot_busy_count == 0`, and `pending_data_groups_max == 0` across all 60 Worker-local runs (`U4.1b` and `U4.2`).
- **Throughput & `Segment` parity (`U4.2 Worker-local`)**:
  - Reducing `frontier_prepare_busy_count` did not translate into higher throughput (`U4.2 Worker-local` vs `U4.1b Worker-local` paired median throughput is flat at **-0.54% to +0.35%** across all 6 workloads).
  - `Point w=1` (`-9.57%`), `Point w=16` (`-9.34%`), `Point w=32` (`-4.10%`), `Async C16` (`-7.88%`), and `Batch16 w=16` (`-6.30%`, trailing in all 5 repetitions) still lag `U4.2 Segment`, while `U4.2 Worker-local` maintains **-2.16% to -11.32%** lower CPU/put than `U4.2 Segment` across all 6 workloads.
- **Conclusion & Next Steps**:
  - **U4.2 (`PR #650`)**: Retain and merge; keep `worker_durability_state_mode=worker_local` behind `feature = "bench"` until full RFC 034 acceptance passes.
  - **U4.4 (P0 — immediate)**: Diagnose `io_uring` `fsync` vs synchronous `fdatasync` latency, worker event-loop scheduling/wakeup overhead, and sync-interval/coalescing differences, including a control arm with `worker_critical_path` diagnostics disabled to isolate instrumentation overhead.
  - **U4.6 (P1 — parallel)**: Evaluate Rust global allocator impact.
  - **U4.3 (P1 — measure first)**: Split-measure publication sub-phases (`CoordinatorState` publication lock wait, ticket resource retirement, Progress Ring retirement, quota release, waiter notification) before modifying publication.
  - **Lock-free Progress Ring (P2)**: Deferred.

## Method & Provenance

- **Host & Storage**: Single GCP `c4-standard-16-lssd` VM (`us-central1-b`, 16 vCPUs, two 375 GiB NVMe Local SSDs in RAID0 `/dev/md127`, `ext4`).
- **Source & Binaries**:
  - Baseline (`U4.1b`, `main`): `560f35177f1cb582332b191535885279ad0c9e20` (`write-perf` SHA-256: `c7ef1f436167426cd675d637f0396df93f3795471bbd93790974e6ea0039ca79`)
  - Candidate (`U4.2`, `PR #650`): `2fdd5bd374af7c205f26d1e00681b0cf6eedccf9` (`write-perf` SHA-256: `1a154ce6848283b5e1594cffdd4738b57b0be75a907b955124be958e7c6b75d9`)
  - Source patch SHA-256: `a07d5243afddba86c40976cb787cd3a753ee53780b2eb539af68accfb3949e9c`
- **Observed I/O Metadata** (`wal_io_stable: true` per run between start and end; the observed I/O settings below matched across all 120 runs):
  - `data`: `o_direct = true`
  - `frontier`: `o_direct = true`
  - `sync`: `o_direct = false`
  - `format_version = 8`
  - `worker_coalesce_mode = "dynamic"` across all arms
  - `worker_durability_state_mode` verified per arm (`coordinator` for `U4.1b Segment` and `U4.2 Segment`, `worker_local` for `U4.1b Worker-local` and `U4.2 Worker-local`)
- **Experimental Design**:
  - 4 arms × 6 workloads (`Point w=1`, `Point w=16`, `Point w=32`, `Async C16` with `tokio_threads=2`, `Batch16 w=16`, `Batch64 w=16`; `num=100,000`, `latency_sample_every=10` for point/async) × 5 counterbalanced repetitions = **120 runs**.
  - Both `Worker-local` arms ran with `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1` and `TOYKV_BENCH_V8_WORKER_COORDINATOR_RETRY_MODE=event_driven` (`5 µs`); both `Segment` arms ran with `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1` (`worker_durability_enabled = false`, `dedicated_durability_driver_enabled = true`).
- **Verification & Archive Retention**:
  - **Local archive retention & checksum**: The transferred raw benchmark bundle (`results.tar.gz`, 8,334,708 bytes) is retained locally (untracked, outside git per repository policy) at `bench-results/gcp-wal-20261207T035518Z/collection-attempt-01/results.tar.gz` with verified SHA-256 `6535cc13c55381fb88e07d084c1ab5b180054951f25e0c6f835984e3c1dead07`.
  - **Suite & run-level verification** (`verify_v8_u4_2_results_directory`: `verified: true`, `planned: 120`, `observed: 120`, `errors: []`):
    - `summary.json`: `complete: true`, `results_len: 120`.
    - `remote-exit.json`: `failed: false`, `runs_started: 120`, `runs_attempted: 120`.
    - **Per-run files**: All 120 planned run directories (`r{1..5}-{w1-point,w16-point,w32-point,w16-async_point_c16,w16-batch16,w16-batch64}-{u4_2_u41b_segment,u4_2_u41b_worker_local,u4_2_u42_segment,u4_2_u42_worker_local}`) contain a successful `result.json` (`ops: 100000`, `wal_io_stable: true`) and matching `run-metadata.json`.
  - **Cloud teardown**: The benchmark VM, temporary SSH firewall rule, and temporary isolated Terraform VPC/subnet were destroyed and verified absent (`instances`, `firewall-rules`, `networks`, `subnets`, and `routes` filtered for `walbench` all empty) after local verification passed.

## 5-Repetition Absolute Medians (120 Runs)

| Workload | Arm | Throughput (puts/s) | CPU (µs/put) | P50 (ms) | P99 (ms) | Syncs | Puts/Sync | Avg Sync Int (µs) | Retry Wait/Sync (µs) | `ppoll` avg / p50 / p95 (µs) | `fsync` start->cqe (µs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| `Point w=1` | `U4.1b Segment` | 7,168.5 | 75.61 | 0.130 | 0.464 | 100,000 | 1.00 | 141.3 | — | — | — |
| `Point w=1` | `U4.1b Worker-local` | 6,664.8 | 73.31 | 0.142 | 0.473 | 100,000 | 1.00 | 150.0 | 0.000 | `32.5 / 32.8 / 41.0` | 31.4 |
| `Point w=1` | `U4.2 Segment` | 7,213.9 | 77.65 | 0.130 | 0.424 | 100,000 | 1.00 | 140.1 | — | — | — |
| `Point w=1` | `U4.2 Worker-local` | 6,623.7 | 73.49 | 0.142 | 0.434 | 100,000 | 1.00 | 151.0 | 0.000 | `32.2 / 32.8 / 41.0` | 30.8 |
| `Point w=16` | `U4.1b Segment` | 55,696.0 | 54.79 | 0.250 | 0.764 | 11,811 | 8.47 | 164.1 | — | — | — |
| `Point w=16` | `U4.1b Worker-local` | 49,965.5 | 48.24 | 0.271 | 0.879 | 12,064 | 8.29 | 165.7 | 1.579 | `17.5 / 10.2 / 49.2` | 39.4 |
| `Point w=16` | `U4.2 Segment` | 55,560.6 | 54.58 | 0.250 | 0.789 | 11,814 | 8.46 | 165.9 | — | — | — |
| `Point w=16` | `U4.2 Worker-local` | 49,887.9 | 48.91 | 0.272 | 0.887 | 12,081 | 8.28 | 165.5 | 0.126 | `17.7 / 10.2 / 49.2` | 39.9 |
| `Point w=32` | `U4.1b Segment` | 67,678.7 | 72.24 | 0.419 | 1.228 | 8,675 | 11.53 | 185.8 | — | — | — |
| `Point w=32` | `U4.1b Worker-local` | 64,842.7 | 64.47 | 0.432 | 1.195 | 7,828 | 12.77 | 196.9 | 6.618 | `15.3 / 8.2 / 49.2` | 38.8 |
| `Point w=32` | `U4.2 Segment` | 66,417.3 | 72.21 | 0.423 | 1.194 | 8,631 | 11.59 | 193.9 | — | — | — |
| `Point w=32` | `U4.2 Worker-local` | 63,692.2 | 64.15 | 0.437 | 1.217 | 8,145 | 12.28 | 192.6 | 0.417 | `16.1 / 8.2 / 49.2` | 39.4 |
| `Async C16` | `U4.1b Segment` | 58,003.2 | 53.06 | 0.240 | 0.735 | 12,048 | 8.30 | 160.4 | — | — | — |
| `Async C16` | `U4.1b Worker-local` | 52,985.6 | 49.17 | 0.258 | 0.797 | 12,470 | 8.02 | 151.2 | 0.587 | `17.5 / 10.2 / 49.2` | 41.2 |
| `Async C16` | `U4.2 Segment` | 57,580.8 | 53.46 | 0.241 | 0.741 | 12,044 | 8.30 | 158.4 | — | — | — |
| `Async C16` | `U4.2 Worker-local` | 52,878.7 | 49.23 | 0.258 | 0.783 | 12,475 | 8.02 | 151.5 | 0.303 | `17.5 / 10.2 / 49.2` | 41.1 |
| `Batch16 w=16` | `U4.1b Segment` | 423,623.0 | 7.72 | — | — | 591 | 169.20 | 579.0 | — | — | — |
| `Batch16 w=16` | `U4.1b Worker-local` | 398,236.3 | 7.48 | — | — | 412 | 242.72 | 612.4 | 0.103 | `37.1 / 41.0 / 131.1` | 126.9 |
| `Batch16 w=16` | `U4.2 Segment` | 420,392.6 | 7.69 | — | — | 583 | 171.53 | 637.6 | — | — | — |
| `Batch16 w=16` | `U4.2 Worker-local` | 392,501.2 | 7.47 | — | — | 413 | 242.13 | 618.3 | 0.000 | `37.7 / 41.0 / 131.1` | 132.0 |
| `Batch64 w=16` | `U4.1b Segment` | 628,017.8 | 4.72 | — | — | 201 | 497.51 | 1360.7 | — | — | — |
| `Batch64 w=16` | `U4.1b Worker-local` | 630,763.9 | 4.65 | — | — | 195 | 512.82 | 811.8 | 7.426 | `84.8 / 49.2 / 393.2` | 252.5 |
| `Batch64 w=16` | `U4.2 Segment` | 628,686.9 | 4.73 | — | — | 196 | 510.20 | 1378.6 | — | — | — |
| `Batch64 w=16` | `U4.2 Worker-local` | 629,912.9 | 4.63 | — | — | 199 | 502.51 | 793.3 | 1.937 | `84.2 / 49.2 / 393.2` | 271.3 |

## Paired Per-Repetition Median Deltas

Percentages are 5-repetition medians of per-repetition paired relative deltas (positive means higher throughput, higher CPU/put, or higher P99); parenthetical counts show how many of the 5 repetitions had higher throughput for the candidate arm.

| Workload | Comparison | Throughput (wins) | CPU/put | P99 |
| --- | --- | ---: | ---: | ---: |
| `Point w=1` | D vs B (`U4.2 WL` vs `U4.1b WL`) | +0.06% (3/5) | +0.44% | -5.21% |
| `Point w=1` | D vs C (`U4.2 WL` vs `U4.2 Seg`) | -9.57% (0/5) | -5.35% | +2.20% |
| `Point w=1` | C vs A (`U4.2 Seg` vs `U4.1b Seg`) | +2.11% (4/5) | +0.35% | -0.10% |
| `Point w=16` | D vs B (`U4.2 WL` vs `U4.1b WL`) | -0.36% (2/5) | +1.50% | +1.08% |
| `Point w=16` | D vs C (`U4.2 WL` vs `U4.2 Seg`) | -9.34% (0/5) | -10.41% | +10.42% |
| `Point w=16` | C vs A (`U4.2 Seg` vs `U4.1b Seg`) | -1.08% (2/5) | -0.27% | +3.37% |
| `Point w=32` | D vs B (`U4.2 WL` vs `U4.1b WL`) | -0.54% (1/5) | -0.37% | +1.81% |
| `Point w=32` | D vs C (`U4.2 WL` vs `U4.2 Seg`) | -4.10% (1/5) | -11.32% | +0.40% |
| `Point w=32` | C vs A (`U4.2 Seg` vs `U4.1b Seg`) | +0.19% (3/5) | +0.15% | +1.40% |
| `Async C16` | D vs B (`U4.2 WL` vs `U4.1b WL`) | +0.35% (4/5) | +0.19% | -2.73% |
| `Async C16` | D vs C (`U4.2 WL` vs `U4.2 Seg`) | -7.88% (0/5) | -7.85% | +5.63% |
| `Async C16` | C vs A (`U4.2 Seg` vs `U4.1b Seg`) | -1.03% (1/5) | +0.64% | +1.04% |
| `Batch16 w=16` | D vs B (`U4.2 WL` vs `U4.1b WL`) | -0.07% (2/5) | -0.66% | — |
| `Batch16 w=16` | D vs C (`U4.2 WL` vs `U4.2 Seg`) | -6.30% (0/5) | -2.87% | — |
| `Batch16 w=16` | C vs A (`U4.2 Seg` vs `U4.1b Seg`) | -0.76% (1/5) | -0.39% | — |
| `Batch64 w=16` | D vs B (`U4.2 WL` vs `U4.1b WL`) | -0.53% (1/5) | -0.39% | — |
| `Batch64 w=16` | D vs C (`U4.2 WL` vs `U4.2 Seg`) | +0.20% (4/5) | -2.16% | — |
| `Batch64 w=16` | C vs A (`U4.2 Seg` vs `U4.1b Seg`) | +0.48% (3/5) | +0.55% | — |

## Worker-Local Retry & Critical-Path Breakdown (5-Repetition Medians)

Note: `Publish Lock Wait/Sync` (`publish_lock_wait_ns`) only measures acquiring `frontier.lock()` and does **not** include the subsequent `CoordinatorState` lock acquisition inside `publish_durable_frontier_with_validated_prefix()`. Therefore, the `0.1–0.3 µs/sync` values below do not rule out publication-side lock contention (which requires split-phase measurement in U4.3).

| Workload / Arm | Retry Episodes | Busy (`data`/`ready`/`prep`) | `pending_data_groups_max` | `data_cqe_to_apply` avg / p99 (ns) | `retry_deadline_hit_count` | `ppoll_retry_timeout_count` | Coalesce Wait/Sync (µs) | Publish Lock Wait/Sync (µs) |
| --- | ---: | --- | ---: | --- | ---: | ---: | ---: | ---: |
| `Point w=1 U4.1b WL` | 0 | `0 / 0 / 0` | 0 | `73.7 / 255` | 0 | 0 | 0.0 | 0.261 |
| `Point w=1 U4.2 WL` | 0 | `0 / 0 / 0` | 0 | `72.0 / 255` | 0 | 0 | 0.0 | 0.282 |
| `Point w=16 U4.1b WL` | 1,166 | `0 / 0 / 1425` | 0 | `146.0 / 767` | 32 | 5 | 30.8 | 0.147 |
| `Point w=16 U4.2 WL` | 97 | `0 / 0 / 102` | 0 | `142.8 / 767` | 7 | 4 | 31.3 | 0.160 |
| `Point w=32 U4.1b WL` | 2,057 | `0 / 0 / 3052` | 0 | `163.6 / 895` | 82 | 3 | 25.2 | 0.118 |
| `Point w=32 U4.2 WL` | 160 | `0 / 0 / 177` | 0 | `159.7 / 767` | 5 | 0 | 22.5 | 0.140 |
| `Async C16 U4.1b WL` | 461 | `0 / 0 / 539` | 0 | `130.4 / 639` | 12 | 1 | 27.7 | 0.157 |
| `Async C16 U4.2 WL` | 84 | `0 / 0 / 119` | 0 | `132.7 / 639` | 42 | 36 | 28.0 | 0.175 |
| `Batch16 w=16 U4.1b WL` | 2 | `0 / 0 / 3` | 0 | `244.8 / 1279` | 0 | 0 | 245.9 | 0.124 |
| `Batch16 w=16 U4.2 WL` | 0 | `0 / 0 / 0` | 0 | `222.7 / 895` | 0 | 0 | 240.3 | 0.135 |
| `Batch64 w=16 U4.1b WL` | 17 | `0 / 0 / 33` | 0 | `314.1 / 3071` | 15 | 7 | 204.4 | 0.117 |
| `Batch64 w=16 U4.2 WL` | 4 | `0 / 0 / 9` | 0 | `298.9 / 3071` | 6 | 1 | 193.4 | 0.125 |

## Per-Workload Contention Maxima (All 5 Repetitions)

| Workload | Arm | Max `data_apply_busy` | Max `ready_snapshot_busy` | Max `frontier_prepare_busy` | Max `pending_data_groups_max` | Max `retry_episode_count` |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `Point w=1` | `U4.1b WL` | 0 | 0 | 0 | 0 | 0 |
| `Point w=1` | `U4.2 WL` | 0 | 0 | 0 | 0 | 0 |
| `Point w=16` | `U4.1b WL` | 0 | 0 | 1,495 | 0 | 1,186 |
| `Point w=16` | `U4.2 WL` | 0 | 0 | 143 | 0 | 118 |
| `Point w=32` | `U4.1b WL` | 0 | 0 | 3,154 | 0 | 2,121 |
| `Point w=32` | `U4.2 WL` | 0 | 0 | 196 | 0 | 182 |
| `Async C16` | `U4.1b WL` | 0 | 0 | 593 | 0 | 500 |
| `Async C16` | `U4.2 WL` | 0 | 0 | 149 | 0 | 101 |
| `Batch16 w=16` | `U4.1b WL` | 0 | 0 | 4 | 0 | 3 |
| `Batch16 w=16` | `U4.2 WL` | 0 | 0 | 3 | 0 | 2 |
| `Batch64 w=16` | `U4.1b WL` | 0 | 0 | 52 | 0 | 20 |
| `Batch64 w=16` | `U4.2 WL` | 0 | 0 | 21 | 0 | 9 |

## Per-Repetition Paired Summary (All 120 Runs)

| Workload | Rep | A `U4.1b Seg` (puts/s) | B `U4.1b WL` (puts/s) | C `U4.2 Seg` (puts/s) | D `U4.2 WL` (puts/s) | D vs B | D vs C | C vs A | CPU/put `A / B / C / D` (µs) | `fp_busy` `B -> D` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| `Point w=1` | 1 | 7,331.5 | 6,664.8 | 7,213.9 | 6,668.9 | +0.06% | -7.56% | -1.60% | `75.61 / 73.46 / 77.73 / 72.59` | `0 -> 0` |
| `Point w=1` | 2 | 7,168.5 | 6,391.5 | 7,405.2 | 6,696.1 | +4.77% | -9.57% | +3.30% | `75.36 / 73.31 / 75.62 / 73.63` | `0 -> 0` |
| `Point w=1` | 3 | 7,395.1 | 6,680.5 | 7,551.2 | 6,579.5 | -1.51% | -12.87% | +2.11% | `74.53 / 73.40 / 75.43 / 73.49` | `0 -> 0` |
| `Point w=1` | 4 | 7,103.9 | 6,430.1 | 7,170.1 | 6,623.7 | +3.01% | -7.62% | +0.93% | `77.90 / 72.25 / 77.65 / 73.50` | `0 -> 0` |
| `Point w=1` | 5 | 6,761.6 | 6,745.5 | 7,122.8 | 6,422.0 | -4.80% | -9.84% | +5.34% | `77.74 / 70.51 / 77.99 / 72.93` | `0 -> 0` |
| `Point w=16` | 1 | 55,696.1 | 50,661.2 | 56,496.9 | 50,314.0 | -0.69% | -10.94% | +1.44% | `55.57 / 48.63 / 54.20 / 48.94` | `1495 -> 131` |
| `Point w=16` | 2 | 56,166.6 | 49,965.5 | 55,560.6 | 50,373.6 | +0.82% | -9.34% | -1.08% | `54.19 / 48.25 / 54.67 / 48.98` | `1431 -> 94` |
| `Point w=16` | 3 | 54,856.0 | 49,750.8 | 55,570.5 | 49,887.9 | +0.28% | -10.23% | +1.30% | `55.11 / 48.24 / 54.58 / 48.87` | `1425 -> 102` |
| `Point w=16` | 4 | 52,967.4 | 48,074.1 | 51,646.2 | 47,898.8 | -0.36% | -7.26% | -2.49% | `54.47 / 47.78 / 54.33 / 48.86` | `1269 -> 143` |
| `Point w=16` | 5 | 55,696.0 | 50,041.1 | 53,057.9 | 49,856.9 | -0.37% | -6.03% | -4.74% | `54.79 / 47.69 / 54.71 / 48.91` | `1338 -> 100` |
| `Point w=32` | 1 | 67,861.4 | 65,086.6 | 67,990.4 | 64,741.7 | -0.53% | -4.78% | +0.19% | `72.24 / 64.47 / 72.34 / 64.15` | `2926 -> 177` |
| `Point w=32` | 2 | 68,449.2 | 65,649.7 | 67,520.6 | 65,297.2 | -0.54% | -3.29% | -1.36% | `72.03 / 64.75 / 72.51 / 64.76` | `3141 -> 142` |
| `Point w=32` | 3 | 65,473.2 | 62,870.0 | 66,169.5 | 62,032.1 | -1.33% | -6.25% | +1.06% | `71.74 / 64.25 / 72.21 / 64.01` | `2942 -> 177` |
| `Point w=32` | 4 | 66,136.0 | 63,099.1 | 66,417.3 | 63,692.2 | +0.94% | -4.10% | +0.43% | `72.35 / 64.78 / 71.85 / 64.63` | `3052 -> 136` |
| `Point w=32` | 5 | 67,678.7 | 64,842.7 | 62,220.4 | 62,502.1 | -3.61% | +0.45% | -8.06% | `72.29 / 64.23 / 72.13 / 63.93` | `3154 -> 196` |
| `Async C16` | 1 | 59,064.1 | 53,388.7 | 57,991.3 | 53,437.1 | +0.09% | -7.85% | -1.82% | `52.81 / 48.83 / 54.25 / 49.35` | `525 -> 145` |
| `Async C16` | 2 | 58,046.3 | 52,985.6 | 58,366.5 | 53,173.0 | +0.35% | -8.90% | +0.55% | `53.06 / 48.90 / 53.39 / 49.22` | `539 -> 119` |
| `Async C16` | 3 | 56,947.6 | 51,296.0 | 55,723.2 | 51,929.4 | +1.23% | -6.81% | -2.15% | `53.00 / 49.25 / 53.12 / 49.17` | `502 -> 67` |
| `Async C16` | 4 | 58,003.2 | 53,501.6 | 57,580.8 | 52,520.0 | -1.83% | -8.79% | -0.73% | `53.52 / 49.17 / 53.46 / 49.26` | `569 -> 149` |
| `Async C16` | 5 | 58,001.0 | 52,002.9 | 57,403.6 | 52,878.7 | +1.68% | -7.88% | -1.03% | `53.13 / 49.19 / 53.74 / 49.23` | `593 -> 91` |
| `Batch16 w=16` | 1 | 427,603.2 | 399,345.2 | 422,895.8 | 390,452.8 | -2.23% | -7.67% | -1.10% | `7.72 / 7.46 / 7.69 / 7.47` | `1 -> 0` |
| `Batch16 w=16` | 2 | 439,798.3 | 402,767.4 | 446,370.7 | 402,492.2 | -0.07% | -9.83% | +1.49% | `7.68 / 7.48 / 7.73 / 7.43` | `3 -> 0` |
| `Batch16 w=16` | 3 | 420,811.9 | 389,971.2 | 418,899.2 | 392,501.2 | +0.65% | -6.30% | -0.45% | `7.74 / 7.52 / 7.69 / 7.47` | `0 -> 0` |
| `Batch16 w=16` | 4 | 423,623.0 | 398,236.3 | 420,392.6 | 397,354.3 | -0.22% | -5.48% | -0.76% | `7.78 / 7.45 / 7.79 / 7.50` | `4 -> 3` |
| `Batch16 w=16` | 5 | 417,709.4 | 373,938.0 | 411,328.2 | 390,074.9 | +4.32% | -5.17% | -1.53% | `7.62 / 7.50 / 7.56 / 7.37` | `4 -> 1` |
| `Batch64 w=16` | 1 | 633,484.2 | 633,573.3 | 628,686.9 | 629,912.9 | -0.58% | +0.20% | -0.76% | `4.75 / 4.65 / 4.79 / 4.63` | `33 -> 21` |
| `Batch64 w=16` | 2 | 628,017.8 | 630,763.9 | 632,428.1 | 570,769.5 | -9.51% | -9.75% | +0.70% | `4.67 / 4.61 / 4.69 / 4.70` | `33 -> 8` |
| `Batch64 w=16` | 3 | 623,585.3 | 629,642.4 | 630,309.9 | 633,214.1 | +0.57% | +0.46% | +1.08% | `4.74 / 4.67 / 4.73 / 4.63` | `9 -> 7` |
| `Batch64 w=16` | 4 | 629,802.2 | 633,720.8 | 628,588.7 | 630,373.2 | -0.53% | +0.28% | -0.19% | `4.70 / 4.76 / 4.71 / 4.66` | `52 -> 9` |
| `Batch64 w=16` | 5 | 624,213.2 | 629,425.8 | 627,178.6 | 627,690.1 | -0.28% | +0.08% | +0.48% | `4.72 / 4.55 / 4.81 / 4.59` | `31 -> 10` |
