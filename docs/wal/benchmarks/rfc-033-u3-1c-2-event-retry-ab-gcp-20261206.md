# RFC 033 U3.1c-2 Event-Driven Coordinator Retry A/B Benchmark (GCP `c4-standard-16-lssd`, 2026-12-06)

## Decision & 97% Target Evaluation

- **Event-driven unlock wakeup works reliably**:
  - `Event 200 µs` (`TOYKV_BENCH_V8_WORKER_COORDINATOR_RETRY_MODE=event_driven`, `200 µs` fallback) shows a small observed gap vs `Event 5 µs` in this 5-repetition run (`-0.02%` on `Point w=16`, `-0.94%` on `Point w=32`, `-0.37%` on `Async C16`; 5 repetitions do not establish strict statistical equivalence). Meanwhile, `ppoll_retry_timeout_count` drops from `176 / 352 / 117` (`Timer 5 µs`) to `7 / 2 / 1` (`Event 200 µs`) and `retry_deadline_hit_count` drops from `10,226 / 11,170 / 8,567` to `7 / 6 / 2`, indicating the wakeup mechanism drives nearly all retries without waiting for the `200 µs` fallback.
- **Event-driven vs `Timer 5 µs`**:
  - `Event 5 µs` improves throughput over `Timer 5 µs` by **+3.49%** on `Point w=16` (`48,509.1` vs `46,742.4` puts/s), **+1.94%** on `Point w=32` (`61,845.3` vs `59,794.2` puts/s), and **+1.57%** on `Async C16` (`52,143.8` vs `51,882.6` puts/s), cutting `Retry Wait/Sync` by `40–48%` (`24.0 -> 13.9 µs`, `57.0 -> 34.2 µs`, `17.4 -> 9.0 µs`) while preserving **-4.92% to -8.18%** CPU/put savings vs `Segment`.
- **97% Segment target assessment (not met, evaluated against this run's same-VM `Segment` baseline)**:
  - `Point w=16`: `48,509.1` puts/s vs `>= 53,034` (`54,674.0 × 0.97`, `-10.62%` paired vs `Segment`).
  - `Point w=32`: `61,845.3` puts/s vs `>= 64,966` (`66,975.4 × 0.97`, `-8.21%` paired vs `Segment`).
  - `Async C16`: `52,143.8` puts/s vs `>= 55,558` (`57,275.9 × 0.97`, `-7.78%` paired vs `Segment`).
- **Conclusion & Next Step (RFC 034)**:
  - Event-driven wakeup eliminates timer-polling stalls (`ppoll_retry_timeout_count` ~0), but three overlapping contributors remain: shared `CoordinatorState` mutex contention (`9,262` / `7,418` / `6,051` retry episodes, `13.9 / 34.2 / 9.0 µs/sync`), `~16–17 µs` higher `io_uring` `fsync` start-to-CQE latency (`40.1–41.2 µs` vs `Segment` `23.7–25.2 µs`), and `24.8–30.9 µs/sync` coalescing wait. Because these stages can overlap in wall time, they cannot be summed directly, and `Point w=1` still trails `Segment` by `-7.71%` despite near-zero retry wait.
  - This confirms that **RFC 034 Worker-owned Durability State** (removing the shared coordinator lock from the worker critical path) plus an independent `io_uring` `fsync` vs synchronous `fdatasync` diagnostic is the right next step rather than further tuning shared-lock retry wakeups.

## Method & Provenance

- **Host & Storage**: Single GCP `c4-standard-16-lssd` VM (`us-central1-a`, 16 vCPUs, two 375 GiB NVMe Local SSDs in RAID0 `/dev/md127`, `ext4`).
- **Source & Binary**:
  - `main` commit: `734b1707f3210aac0a1ab2146787e9f10969716a`
  - `write-perf` SHA-256: `ce10dd15442bb971fd5e12c84d72dcbaec6e4dbcbe17504a9df8e119674bb7bd`
- **Observed I/O Metadata** (`wal_io_stable: true`, identical start/end across all 80 runs):
  - `data`: `o_direct = true`
  - `frontier`: `o_direct = true`
  - `sync`: `o_direct = false`
  - `coalesce_ready_target = 8`
  - `worker_coalesce_mode = "dynamic"` across all arms
  - `worker_coordinator_retry_mode` and `worker_coordinator_retry_us` verified per arm (`timer`/`200`, `timer`/`5`, `event_driven`/`5`, `event_driven`/`200`)
- **Experimental Design**:
  - 4 arms × 4 workloads (`Point w=1`, `Point w=16`, `Point w=32`, `Async C16`, `num=100,000`, `batch_entries=1`, `latency_sample_every=10`) × 5 interleaved repetitions = **80 runs**.
  - All 3 `Unified` arms ran with `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1`; `Segment` ran with `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1` (`worker_durability_enabled = false`, `dedicated_durability_driver_enabled = true`).
- **Verification**: All 80 planned runs completed (`summary.json` `complete: true`, `remote-exit.json` `failed: false`, `runs_started: 80`, `runs_completed: 80`, bundle SHA-256 `0de14807f62cd0a4c49e5901cbbcdf52d183bfd425bb6979766d342638a3b1e8` verified).

## 5-Repetition Absolute Medians (80 Runs)

Average sync completion interval is computed as `measure_elapsed_ms * 1000 / sync_count`.

| Workload | Arm | Throughput (puts/s) | CPU (µs/put) | P50 (ms) | P99 (ms) | Syncs | Puts/Sync | Avg Sync Int (µs) | Retry Wait/Sync (µs) | `ppoll` avg / p50 / p95 (µs) | `fsync` start->cqe (µs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| `Point w=1` | `Segment` | 7,133.1 | 77.57 | 0.132 | 0.474 | 100,000 | 1.00 | 140.2 | — | — | — |
| `Point w=1` | `Timer 5 µs` | 6,565.5 | 72.19 | 0.144 | 0.520 | 100,000 | 1.00 | 152.3 | 0.2 | `32.2 / 32.8 / 41.0` | 31.1 |
| `Point w=1` | `Event 5 µs` | 6,565.3 | 73.07 | 0.144 | 0.484 | 100,000 | 1.00 | 152.3 | 0.0 | `32.4 / 32.8 / 41.0` | 31.9 |
| `Point w=1` | `Event 200 µs` | 6,612.5 | 73.45 | 0.144 | 0.487 | 100,000 | 1.00 | 151.2 | 0.0 | `32.0 / 32.8 / 41.0` | 31.3 |
| `Point w=16` | `Segment` | 54,674.0 | 54.77 | 0.250 | 0.802 | 11,743 | 8.52 | 155.1 | — | — | — |
| `Point w=16` | `Timer 5 µs` | 46,742.4 | 49.90 | 0.290 | 0.914 | 11,757 | 8.51 | 182.0 | 24.0 | `19.0 / 12.3 / 57.3` | 41.0 |
| `Point w=16` | `Event 5 µs` | 48,509.1 | 50.25 | 0.278 | 0.883 | 12,046 | 8.30 | 170.5 | 13.9 | `15.6 / 8.2 / 49.2` | 40.1 |
| `Point w=16` | `Event 200 µs` | 48,462.4 | 50.13 | 0.278 | 0.895 | 12,035 | 8.31 | 170.8 | 14.0 | `15.6 / 8.2 / 49.2` | 39.6 |
| `Point w=32` | `Segment` | 66,975.4 | 72.56 | 0.424 | 1.226 | 8,612 | 11.61 | 172.2 | — | — | — |
| `Point w=32` | `Timer 5 µs` | 59,794.2 | 68.03 | 0.475 | 1.193 | 7,205 | 13.88 | 232.1 | 57.0 | `16.5 / 10.2 / 57.3` | 41.4 |
| `Point w=32` | `Event 5 µs` | 61,845.3 | 68.94 | 0.463 | 1.191 | 7,611 | 13.14 | 212.4 | 34.2 | `13.5 / 7.2 / 49.2` | 40.5 |
| `Point w=32` | `Event 200 µs` | 61,212.8 | 68.98 | 0.467 | 1.222 | 7,580 | 13.19 | 215.5 | 36.3 | `13.5 / 7.2 / 49.2` | 40.0 |
| `Async C16` | `Segment` | 57,275.9 | 53.49 | 0.240 | 0.771 | 12,005 | 8.33 | 145.2 | — | — | — |
| `Async C16` | `Timer 5 µs` | 51,882.6 | 50.75 | 0.267 | 0.817 | 12,412 | 8.06 | 155.3 | 17.4 | `17.3 / 10.2 / 49.2` | 42.4 |
| `Async C16` | `Event 5 µs` | 52,143.8 | 50.99 | 0.263 | 0.799 | 12,499 | 8.00 | 152.9 | 9.0 | `16.2 / 8.2 / 49.2` | 41.2 |
| `Async C16` | `Event 200 µs` | 52,451.0 | 50.97 | 0.265 | 0.798 | 12,514 | 7.99 | 152.1 | 9.3 | `16.1 / 8.2 / 49.2` | 41.4 |

## Paired Per-Repetition Median Deltas

| Workload | Arm | Throughput vs `Segment` | CPU/put vs `Segment` | P99 vs `Segment` | Throughput vs `Timer 5 µs` | CPU/put vs `Timer 5 µs` | P99 vs `Timer 5 µs` | Throughput vs `Event 5 µs` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Point w=1` | `Timer 5 µs` | -7.16% | -5.48% | +10.27% | +0.00% | +0.00% | +0.00% | -0.44% |
| `Point w=1` | `Event 5 µs` | -7.71% | -5.68% | +2.16% | +0.44% | -0.21% | +2.73% | +0.00% |
| `Point w=1` | `Event 200 µs` | -7.30% | -6.19% | +1.73% | +0.73% | +1.74% | -10.39% | +0.72% |
| `Point w=16` | `Timer 5 µs` | -13.64% | -9.44% | +13.45% | +0.00% | +0.00% | +0.00% | -3.38% |
| `Point w=16` | `Event 5 µs` | -10.62% | -8.18% | +12.12% | +3.49% | +1.60% | +0.25% | +0.00% |
| `Point w=16` | `Event 200 µs` | -10.29% | -8.45% | +10.26% | +3.88% | +0.64% | -2.16% | -0.02% |
| `Point w=32` | `Timer 5 µs` | -10.72% | -6.27% | -2.06% | +0.00% | +0.00% | +0.00% | -1.91% |
| `Point w=32` | `Event 5 µs` | -8.21% | -5.83% | -0.29% | +1.94% | +0.88% | +0.01% | +0.00% |
| `Point w=32` | `Event 200 µs` | -9.21% | -5.03% | +3.01% | +2.05% | +1.67% | +1.22% | -0.94% |
| `Async C16` | `Timer 5 µs` | -9.21% | -4.94% | +8.59% | +0.00% | +0.00% | +0.00% | -1.55% |
| `Async C16` | `Event 5 µs` | -7.78% | -4.92% | +4.52% | +1.57% | -0.55% | -2.18% | +0.00% |
| `Async C16` | `Event 200 µs` | -7.83% | -4.46% | +5.36% | +1.51% | +0.50% | -1.85% | -0.37% |

## Coordinator Retry & `ppoll` Breakdown (5-Rep Medians, Unified Arms)

| Workload / Arm | Retry Episodes | Busy (`data`/`ready`/`prep`) | `retry_deadline_hit_count` | `ppoll_retry_timeout_count` | `ppoll_wake_timeout_count` | Coalesce Wait/Sync (µs) |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| `Point w=1 Timer 5 µs` | 1,252 | `0 / 1252 / 0` | 1,252 | 20 | 41 | 0.0 |
| `Point w=1 Event 5 µs` | 431 | `0 / 432 / 0` | 2 | 0 | 15 | 0.0 |
| `Point w=1 Event 200 µs` | 518 | `0 / 519 / 0` | 0 | 0 | 20 | 0.0 |
| `Point w=16 Timer 5 µs` | 7,719 | `4202 / 6602 / 1142` | 10,226 | 176 | 534 | 32.0 |
| `Point w=16 Event 5 µs` | 9,262 | `5012 / 9166 / 1515` | 540 | 11 | 398 | 30.9 |
| `Point w=16 Event 200 µs` | 9,197 | `4878 / 8765 / 1500` | 7 | 7 | 395 | 30.9 |
| `Point w=32 Timer 5 µs` | 6,276 | `6674 / 6480 / 2257` | 11,170 | 352 | 501 | 23.1 |
| `Point w=32 Event 5 µs` | 7,418 | `7045 / 8414 / 2408` | 1,075 | 23 | 208 | 24.8 |
| `Point w=32 Event 200 µs` | 7,415 | `7320 / 7915 / 2298` | 6 | 2 | 190 | 24.6 |
| `Async C16 Timer 5 µs` | 5,976 | `2510 / 6541 / 885` | 8,567 | 117 | 264 | 27.4 |
| `Async C16 Event 5 µs` | 6,051 | `2189 / 6410 / 703` | 392 | 8 | 194 | 28.6 |
| `Async C16 Event 200 µs` | 6,205 | `2263 / 6392 / 633` | 2 | 1 | 206 | 28.3 |
