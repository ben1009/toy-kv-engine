# RFC 033 U3.1c-1 Coordinator Retry Backoff A/B Benchmark (GCP `c4-standard-16-lssd`, 2026-12-06)

## Decision & Causal Confirmation

- **Causal bottleneck confirmed**: Reducing `TOYKV_BENCH_V8_WORKER_COORDINATOR_RETRY_US` from `200 µs` to `5 µs` (keeping `ExtentPending` at `200 µs`, `worker_coalesce_mode = dynamic`, `io_uring` fsync, and the DATA pipeline unchanged) recovered the majority of the multi-writer throughput regression without increasing P99 latency and keeping CPU/put below `Segment` across all workloads (CPU/put dropped on `Point w=16`/`w=32` and rose `+4.06%` on `Async C16` vs `Unified 200 µs`, while remaining `-5.22%` below `Segment`):
  - `Point w=16` (`5 µs`): **+40.35%** throughput vs `Unified 200 µs` (`47,272.8` vs `33,761.5` puts/s; `-14.52%` vs `Segment` `55,445.5` puts/s), **-10.09%** CPU/put (`-8.27%` vs `Segment`), **-10.25%** P99.
  - `Point w=32` (`5 µs`): **+30.12%** throughput vs `Unified 200 µs` (`61,022.0` vs `46,727.1` puts/s; `-9.83%` vs `Segment` `67,410.0` puts/s), **-2.97%** CPU/put (`-7.50%` vs `Segment`), **-13.92%** P99 (`-0.19%` vs `Segment`).
  - `Async C16` (`5 µs`): **+49.43%** throughput vs `Unified 200 µs` (`52,288.4` vs `35,020.1` puts/s; `-9.34%` vs `Segment` `57,411.2` puts/s), **+4.06%** CPU/put vs `Unified 200 µs` (`-5.22%` vs `Segment`), **-7.41%** P99.
- **Why `5 µs` still leaves a ~9–15% gap vs `Segment`**:
  - Even with a `5 µs` retry budget, `Retry Wait/Sync` remains `24.0 µs` (`Point w=16`), `56.7 µs` (`Point w=32`), and `17.5 µs` (`Async C16`), with `10,077` / `11,239` / `8,628` `retry_deadline_hit_count` and actual `ppoll` wait averages of `16.3–18.6 µs` (`p50 = 10.2 µs`, `p95 = 49.2–57.3 µs`).
  - `fsync` start-to-CQE latency (`40.3–41.8 µs` at `5 µs`) is also `~16–18 µs` higher than `Segment` synchronous `fdatasync` (`23.9–24.5 µs`).
- **Next step (U3.1c-2)**: Replace fixed-timer coordinator retry polling with **event-driven wakeup** when the contended coordinator lock is released or durability-relevant progress advances (retaining a fallback timer), avoiding both `5 µs` timer wakeups and blocking `lock()`.

## Method & Provenance

- **Host & Storage**: Single GCP `c4-standard-16-lssd` VM (`us-central1-a`, 16 vCPUs, two 375 GiB NVMe Local SSDs in RAID0 `/dev/md127`, `ext4`).
- **Source & Binary**:
  - `main` commit: `bb76f853bffa9c8969a7ed9c5d2c70297ab04cc2`
  - `write-perf` SHA-256: `9a8084ad21ce3601e2cfffb0160a0ced465180aaef6c3e1d2f95b92a65faf3fd`
- **Observed I/O Metadata** (`wal_io_stable: true`, identical start/end across all 100 runs):
  - `data`: `o_direct = true`
  - `frontier`: `o_direct = true`
  - `sync`: `o_direct = false`
  - `coalesce_ready_target = 8`
  - `worker_coalesce_mode = "dynamic"` across all arms
  - `worker_coordinator_retry_us` verified per arm (`200`, `50`, `20`, `5`)
- **Experimental Design**:
  - 5 arms × 4 workloads (`Point w=1`, `Point w=16`, `Point w=32`, `Async C16`, `num=100,000`, `batch_entries=1`, `latency_sample_every=10`) × 5 interleaved repetitions = **100 runs**.
  - All 4 `Unified` arms ran with `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1`; `Segment` ran with `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1` (`worker_durability_enabled = false`).
- **Verification**: All 100 planned runs completed (`summary.json` `complete: true`, `remote-exit.json` `failed: false`, `runs_started: 100`, `runs_completed: 100`, bundle SHA-256 `49cd9ec17a1a27b8ebbc85f2c6b4853252e695a795e495c204c18c1095344f68` verified).

## 5-Repetition Absolute Medians (100 Runs)

Average sync completion interval is computed as `measure_elapsed_ms * 1000 / sync_count`.

| Workload | Arm | Throughput (puts/s) | CPU (µs/put) | P50 (ms) | P99 (ms) | Syncs | Puts/Sync | Avg Sync Interval (µs) | Retry Wait/Sync (µs) | `ppoll` avg / p50 / p95 (µs) | `fsync` start->cqe (µs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| `Point w=1` | `Segment` | 7,201.2 | 76.91 | 0.131 | 0.439 | 100,000 | 1.00 | 138.9 | — | — | — |
| `Point w=1` | `Unified 200 µs` | 6,472.2 | 72.37 | 0.144 | 0.491 | 100,000 | 1.00 | 154.5 | 3.4 | `33.0 / 32.8 / 41.0` | 31.6 |
| `Point w=1` | `Unified 50 µs` | 6,598.7 | 73.55 | 0.144 | 0.456 | 100,000 | 1.00 | 151.5 | 1.1 | `32.1 / 32.8 / 41.0` | 31.2 |
| `Point w=1` | `Unified 20 µs` | 6,583.9 | 73.71 | 0.144 | 0.482 | 100,000 | 1.00 | 151.9 | 0.9 | `32.1 / 32.8 / 41.0` | 31.4 |
| `Point w=1` | `Unified 5 µs` | 6,705.9 | 71.64 | 0.143 | 0.483 | 100,000 | 1.00 | 149.1 | 0.2 | `31.9 / 32.8 / 41.0` | 31.1 |
| `Point w=16` | `Segment` | 55,445.5 | 53.69 | 0.247 | 0.758 | 11,766 | 8.50 | 153.3 | — | — | — |
| `Point w=16` | `Unified 200 µs` | 33,761.5 | 55.24 | 0.462 | 1.008 | 7,390 | 13.53 | 401.0 | 202.7 | `28.4 / 14.3 / 163.8` | 46.9 |
| `Point w=16` | `Unified 50 µs` | 45,466.7 | 52.56 | 0.306 | 0.945 | 10,308 | 9.70 | 213.1 | 53.1 | `19.4 / 12.3 / 49.2` | 42.3 |
| `Point w=16` | `Unified 20 µs` | 46,457.1 | 50.95 | 0.294 | 0.906 | 11,284 | 8.86 | 191.8 | 35.5 | `19.2 / 12.3 / 49.2` | 40.8 |
| `Point w=16` | `Unified 5 µs` | 47,272.8 | 49.26 | 0.287 | 0.895 | 11,801 | 8.47 | 179.1 | 24.0 | `18.6 / 10.2 / 49.2` | 41.6 |
| `Point w=32` | `Segment` | 67,410.0 | 73.16 | 0.421 | 1.167 | 8,692 | 11.50 | 170.7 | — | — | — |
| `Point w=32` | `Unified 200 µs` | 46,727.1 | 69.31 | 0.666 | 1.328 | 4,013 | 24.92 | 533.4 | 305.6 | `21.9 / 12.3 / 98.3` | 48.9 |
| `Point w=32` | `Unified 50 µs` | 56,979.1 | 68.41 | 0.511 | 1.184 | 5,863 | 17.06 | 299.5 | 114.7 | `17.6 / 10.2 / 57.3` | 43.5 |
| `Point w=32` | `Unified 20 µs` | 58,917.0 | 68.01 | 0.490 | 1.193 | 6,639 | 15.06 | 256.2 | 81.7 | `17.3 / 10.2 / 57.3` | 40.7 |
| `Point w=32` | `Unified 5 µs` | 61,022.0 | 67.50 | 0.468 | 1.165 | 7,217 | 13.86 | 226.9 | 56.7 | `16.3 / 10.2 / 57.3` | 40.3 |
| `Async C16` | `Segment` | 57,411.2 | 52.67 | 0.241 | 0.765 | 11,996 | 8.34 | 145.2 | — | — | — |
| `Async C16` | `Unified 200 µs` | 35,020.1 | 48.06 | 0.458 | 0.863 | 7,614 | 13.13 | 376.6 | 190.2 | `28.2 / 12.3 / 163.8` | 50.6 |
| `Async C16` | `Unified 50 µs` | 49,395.3 | 49.43 | 0.286 | 0.823 | 10,915 | 9.16 | 185.7 | 42.0 | `17.9 / 10.2 / 49.2` | 45.7 |
| `Async C16` | `Unified 20 µs` | 51,275.1 | 49.99 | 0.271 | 0.811 | 12,135 | 8.24 | 160.7 | 25.8 | `17.2 / 10.2 / 49.2` | 43.7 |
| `Async C16` | `Unified 5 µs` | 52,288.4 | 49.96 | 0.265 | 0.813 | 12,403 | 8.06 | 154.3 | 17.5 | `17.1 / 10.2 / 49.2` | 41.8 |

## Paired Per-Repetition Median Deltas

| Workload | Arm | Throughput vs `200 µs` | CPU/put vs `200 µs` | P99 vs `200 µs` | Throughput vs `Segment` | CPU/put vs `Segment` | P99 vs `Segment` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `Point w=1` | `Unified 200 µs` | +0.00% | +0.00% | +0.00% | -9.93% | -5.91% | +12.02% |
| `Point w=1` | `Unified 50 µs` | +1.51% | +1.01% | -5.98% | -8.21% | -4.79% | +11.67% |
| `Point w=1` | `Unified 20 µs` | +1.43% | +2.12% | -2.21% | -8.64% | -3.87% | +7.59% |
| `Point w=1` | `Unified 5 µs` | +3.69% | -0.90% | -4.32% | -7.13% | -6.59% | +10.19% |
| `Point w=16` | `Unified 200 µs` | +0.00% | +0.00% | +0.00% | -39.33% | +2.53% | +33.04% |
| `Point w=16` | `Unified 50 µs` | +34.38% | -4.85% | -5.63% | -18.47% | -1.37% | +20.73% |
| `Point w=16` | `Unified 20 µs` | +37.52% | -7.56% | -10.27% | -16.34% | -4.85% | +19.64% |
| `Point w=16` | `Unified 5 µs` | +40.35% | -10.09% | -10.25% | -14.52% | -8.27% | +18.08% |
| `Point w=32` | `Unified 200 µs` | +0.00% | +0.00% | +0.00% | -30.70% | -5.34% | +15.90% |
| `Point w=32` | `Unified 50 µs` | +21.64% | -1.86% | -10.03% | -15.72% | -6.61% | +0.16% |
| `Point w=32` | `Unified 20 µs` | +26.09% | -2.33% | -10.73% | -12.42% | -6.86% | +0.83% |
| `Point w=32` | `Unified 5 µs` | +30.12% | -2.97% | -13.92% | -9.83% | -7.50% | -0.19% |
| `Async C16` | `Unified 200 µs` | +0.00% | +0.00% | +0.00% | -39.19% | -8.92% | +13.20% |
| `Async C16` | `Unified 50 µs` | +41.03% | +2.91% | -5.24% | -14.24% | -6.13% | +7.51% |
| `Async C16` | `Unified 20 µs` | +46.84% | +4.34% | -5.99% | -10.59% | -5.84% | +6.48% |
| `Async C16` | `Unified 5 µs` | +49.43% | +4.06% | -7.41% | -9.34% | -5.22% | +4.77% |

## Coordinator Retry & `ppoll` Breakdown (5-Rep Medians, Unified Arms)

| Workload / Arm | Retry Episodes | Busy (`data`/`ready`/`prep`) | `retry_deadline_hit_count` | `ppoll_retry_timeout_count` | `ppoll_wake_timeout_count` | Coalesce Wait/Sync (µs) |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| `Point w=1 200 µs` | 1,267 | `0 / 1267 / 0` | 1,267 | 1,263 | 1,282 | 0.0 |
| `Point w=1 50 µs` | 1,321 | `0 / 1321 / 0` | 1,321 | 432 | 466 | 0.0 |
| `Point w=1 20 µs` | 1,601 | `0 / 1601 / 0` | 1,601 | 23 | 50 | 0.0 |
| `Point w=1 5 µs` | 1,267 | `0 / 1267 / 0` | 1,267 | 18 | 49 | 0.0 |
| `Point w=16 200 µs` | 5,326 | `2794 / 4235 / 223` | 5,358 | 4,567 | 4,675 | 53.9 |
| `Point w=16 50 µs` | 6,188 | `3453 / 4567 / 729` | 7,021 | 431 | 657 | 35.4 |
| `Point w=16 20 µs` | 6,799 | `3860 / 5150 / 961` | 8,228 | 121 | 411 | 32.1 |
| `Point w=16 5 µs` | 7,624 | `4252 / 6459 / 1276` | 10,077 | 174 | 532 | 31.4 |
| `Point w=32 200 µs` | 3,375 | `5165 / 2634 / 519` | 3,952 | 1,771 | 1,861 | 55.9 |
| `Point w=32 50 µs` | 4,788 | `5953 / 3952 / 1515` | 7,277 | 298 | 452 | 37.6 |
| `Point w=32 20 µs` | 5,482 | `6344 / 4931 / 2003` | 9,077 | 368 | 525 | 27.5 |
| `Point w=32 5 µs` | 6,249 | `6426 / 6469 / 2300` | 11,239 | 335 | 507 | 23.1 |
| `Async C16 200 µs` | 5,099 | `3518 / 4258 / 102` | 5,129 | 4,773 | 4,848 | 37.2 |
| `Async C16 50 µs` | 4,843 | `2912 / 4353 / 303` | 5,538 | 596 | 748 | 23.2 |
| `Async C16 20 µs` | 5,239 | `2715 / 5124 / 488` | 6,619 | 142 | 289 | 24.2 |
| `Async C16 5 µs` | 6,035 | `2473 / 6632 / 827` | 8,628 | 119 | 258 | 26.7 |
