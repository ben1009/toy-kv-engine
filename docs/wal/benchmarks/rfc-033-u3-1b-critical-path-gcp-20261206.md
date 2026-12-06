# RFC 033 U3.1b Critical-Path Attribution Benchmark (GCP `c4-standard-16-lssd`, 2026-12-06)

## Decision & Attribution Summary

- **Coordinator retry is the leading bottleneck candidate**: Cumulative `200 µs` coordinator retry backoff (`coordinator_retry_wait_ns`) normalized per sync is comparable in magnitude to the remaining average sync-interval gap between `Unified Off` and `Segment` (`153.8 µs/sync` vs `170.0 µs` gap on `Point w=16`, `259.1 µs/sync` vs `296.0 µs` gap on `Point w=32`, and `149.0 µs/sync` vs `166.5 µs` gap on `Async C16`). Because stage metrics can overlap, causal confirmation awaits the U3.1c-1 intervention experiment.
- **Why retries trigger**: Coordinator retry waits are driven by `data_apply_busy_count` and `ready_snapshot_busy_count` (and, to a lesser extent, `frontier_prepare_busy_count`), indicating contention/pipeline stalls when applying DATA completions and snapshotting the ready prefix before advancing FRONTIER durability.
- **Secondary contributors**:
  - `fsync` start-to-CQE latency on the `io_uring` path (`43.3–47.1 µs` average in `Unified Off`, `47.6–53.1 µs` in `Unified Dyn`) is higher than `Segment` synchronous `fdatasync` (`23.9–25.0 µs` average on multi-writer workloads), though its `20–25 µs` delta is small compared to the `149–259 µs/sync` retry backoff.
  - `FRONTIER` write submit-to-CQE averages `38.6–40.1 µs`, and `publish` total averages `40.3–80.7 µs` on `Point w=16`/`w=32` (`17.9–18.7 µs` on `Async C16`).
- **Profiling overhead validated (U3.1b-1)**: Enabling `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1` stays within the acceptance thresholds across all 30 overhead-check runs (`<= 1.60%` throughput delta, `<= +0.25%` CPU/put delta, `<= +0.86%` P99 latency delta).
- **Measurement caveats**:
  - Stage metrics in the critical-path breakdown can overlap in wall time and are **not additive**; they should not be summed directly to reconstruct total cycle duration.
  - `retry_deadline_hit_count` counts entries into the state machine where the retry deadline has already expired, which differs from `ppoll_retry_timeout_count` (actual `ppoll` wakeups caused by the retry timer expiring).

## Method & Provenance

- **Host & Storage**: Single GCP `c4-standard-16-lssd` VM (`us-central1-a`, 16 vCPUs, two 375 GiB NVMe Local SSDs in RAID0 `/dev/md127`, `ext4`).
- **Source & Binary**:
  - `main` commit: `2b6435def94829bb90169920b663bac2b4601c92`
  - `write-perf` SHA-256: `3a2294bfcf948917bdb230e784ecfede4abf3154070ea25fa6a19e003cda7f08`
- **Observed I/O Metadata** (`wal_io_stable: true`, identical start/end across all 90 runs):
  - `data`: `o_direct = true`
  - `frontier`: `o_direct = true`
  - `sync`: `o_direct = false`
  - `coalesce_ready_target = 8`
- **Experimental Design**:
  - **U3.1b-1 (30 runs)**: Paired `Profiling Off` vs `Profiling On` (`TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1`) across `Point w=1`, `Point w=16`, and `Async C16` (5 interleaved repetitions each).
  - **U3.1b-2 (60 runs)**: `Segment` vs `Unified Dyn` (`worker_coalesce_mode = dynamic`) vs `Unified Off` (`worker_coalesce_mode = off`) with `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1` across `Point w=1`, `Point w=16`, `Point w=32`, and `Async C16` (5 interleaved repetitions each).
- **Verification**: All 90 planned runs completed (`summary.json` `complete: true`, `remote-exit.json` `failed: false`, `runs_started: 90`, `runs_completed: 90`, bundle SHA-256 `e0ba2ffcaaf8e2ce2e9ec971976d77a157d7b8d846ee1ea3851a31257e2fc9fa` verified).

## U3.1b-1: Profiling Overhead Check (30 Runs, Paired Medians `On` vs `Off`)

Acceptance criteria: throughput regression `<= 2%`, CPU/put increase `<= 3%`, P99 regression `<= 5%`.

| Workload | Off Throughput (puts/s) | On Throughput (puts/s) | Throughput Delta | Off CPU (µs/put) | On CPU (µs/put) | CPU Delta | Off P99 (ms) | On P99 (ms) | P99 Delta |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Point w=1` | 6,561.3 | 6,572.4 | +0.17% | 71.85 | 71.66 | -0.61% | 0.464 | 0.464 | -6.56% |
| `Point w=16` | 34,171.5 | 33,661.7 | -1.60% | 54.89 | 55.34 | +0.25% | 1.018 | 1.036 | +0.70% |
| `Async C16` | 34,500.0 | 34,136.4 | -1.16% | 57.71 | 57.53 | -0.32% | 0.863 | 0.872 | +0.86% |

## U3.1b-2: Throughput & Sync Interval (60 Runs, 5-Rep Medians)

Average sync completion interval is computed as `measure_elapsed_ms * 1000 / sync_count`.

| Workload | Arm | Throughput (puts/s) | CPU (µs/put) | P50 (ms) | P99 (ms) | Syncs | Puts/Sync | Avg Sync Interval (µs) | Avg `fdatasync` (µs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Point w=1` | `Segment` | 7,284.5 | 76.43 | 0.131 | 0.433 | 100,000 | 1.00 | 137.3 | 5.0 |
| `Point w=1` | `Unified Dyn` | 6,498.9 | 72.89 | 0.144 | 0.531 | 100,000 | 1.00 | 153.9 | 33.5 |
| `Point w=1` | `Unified Off` | 6,420.9 | 73.56 | 0.144 | 0.477 | 100,000 | 1.00 | 155.7 | 32.4 |
| `Point w=16` | `Segment` | 55,695.0 | 53.65 | 0.247 | 0.775 | 11,750 | 8.51 | 153.0 | 25.0 |
| `Point w=16` | `Unified Dyn` | 33,607.6 | 55.54 | 0.464 | 1.018 | 7,362 | 13.58 | 403.7 | 48.7 |
| `Point w=16` | `Unified Off` | 34,499.7 | 55.03 | 0.454 | 1.032 | 8,980 | 11.14 | 323.0 | 45.1 |
| `Point w=32` | `Segment` | 67,512.2 | 73.05 | 0.419 | 1.197 | 8,696 | 11.50 | 170.0 | 24.5 |
| `Point w=32` | `Unified Dyn` | 46,833.6 | 69.54 | 0.663 | 1.381 | 4,035 | 24.78 | 530.2 | 50.6 |
| `Point w=32` | `Unified Off` | 46,973.4 | 69.58 | 0.664 | 1.325 | 4,563 | 21.92 | 466.0 | 49.5 |
| `Async C16` | `Segment` | 56,666.4 | 63.51 | 0.244 | 0.750 | 12,046 | 8.30 | 146.0 | 23.9 |
| `Async C16` | `Unified Dyn` | 33,959.7 | 57.74 | 0.464 | 0.875 | 7,411 | 13.49 | 398.8 | 54.1 |
| `Async C16` | `Unified Off` | 35,404.5 | 58.58 | 0.454 | 0.870 | 9,021 | 11.09 | 312.5 | 48.5 |

## U3.1b-2: Critical-Path Breakdown (5-Rep Medians, Unified Arms)

All latency figures are in microseconds (`µs`).

### Coordinator Retry, Coalescing & Extent Pending

| Workload / Arm | Retry Wait/Sync (µs) | Retry Episodes | Total Retries (`data`/`ready`/`prep`) | `retry_deadline_hit_count` | `ppoll_retry_timeout_count` | Coalesce Wait/Sync (µs) | Coalesce Count | `ppoll_coalesce_timeout_count` | `extent_pending` |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `Point w=1 Dyn` | 3.8 | 1,398 | — (`0/1398/0`) | 1,398 | 1,397 | 0.0 | — | — | 32 |
| `Point w=16 Dyn` | 204.6 | 5,368 | 7,267 (`2734/4303/216`) | 5,408 | 4,606 | 53.6 | 2,056 | 12 | 135 |
| `Point w=16 Off` | 153.8 | 4,903 | 6,684 (`2541/3647/504`) | 4,937 | 4,178 | 0.0 | — | — | 261 |
| `Point w=32 Dyn` | 302.2 | 3,373 | 8,103 (`4941/2613/518`) | 3,970 | 1,749 | 59.7 | 790 | 7 | 157 |
| `Point w=32 Off` | 259.1 | 3,254 | 7,939 (`4875/2342/704`) | 3,818 | 1,718 | 0.0 | — | — | 214 |
| `Async C16 Dyn` | 204.9 | 5,318 | 8,510 (`4015/4405/112`) | 5,356 | 4,999 | 42.5 | 1,567 | 7 | 82 |
| `Async C16 Off` | 149.0 | 4,712 | 7,455 (`3494/3670/349`) | 4,745 | 4,415 | 0.0 | — | — | 170 |

### Stage Latencies, SQE Submit, Publication & `ppoll` Wakeup Profile

| Workload / Arm | `data_cqe_to_apply` avg / p50 / p95 / p99 (µs) | `max_pending` (`during_fsync` / `active`) | `frontier` sub->cqe avg / p50 / p95 / p99 (µs) | `fsync` syscall / ret->cqe / start->cqe avg (µs) | `fsync` start->cqe p50 / p95 / p99 (µs) | `publish` lock / durable / total (µs) | `sqe_submit` p50 / p95 / p99 (µs) | `ppoll` (`ring`/`cmd`/`both`/`to`/`imm_cmd`/`imm_dl`) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `Point w=1 Dyn` | `0.5` / `0.4` / `0.8` / `1.8` | `1` (`0` / `0`) | `35.2` / `41.0` / `49.2` / `49.2` | `1.3` / `31.5` / `32.7` | `32.8` / `41.0` / `196.6` | `0.3` / `4.5` / `10.7` | `1.5` / `5.1` / `10.2` | `299998/651/0/1411/4/0` |
| `Point w=16 Dyn` | `15.6` / `5.1` / `98.3` / `229.4` | `16` (`4601` / `8117`) | `39.2` / `41.0` / `57.3` / `81.9` | `1.6` / `46.0` / `47.6` | `32.8` / `163.8` / `196.6` | `0.2` / `15.2` / `47.8` | `3.1` / `12.3` / `24.6` | `25885/19291/947/4710/11944/10` |
| `Point w=16 Off` | `23.8` / `6.1` / `131.1` / `229.4` | `16` (`11200` / `19647`) | `40.1` / `41.0` / `65.5` / `81.9` | `1.8` / `41.5` / `43.3` | `32.8` / `163.8` / `196.6` | `0.2` / `13.6` / `40.3` | `3.1` / `12.3` / `24.6` | `25943/19252/1221/4320/11860/6` |
| `Point w=32 Dyn` | `22.2` / `6.1` / `163.8` / `262.1` | `28` (`5171` / `9450`) | `38.6` / `41.0` / `65.5` / `98.3` | `1.9` / `46.8` / `48.7` | `28.7` / `163.8` / `196.6` | `0.2` / `25.4` / `80.7` | `3.1` / `14.3` / `24.6` | `15970/19435/1028/1837/9591/21` |
| `Point w=32 Off` | `25.8` / `6.1` / `163.8` / `262.1` | `30` (`8313` / `13920`) | `40.0` / `41.0` / `81.9` / `98.3` | `2.2` / `44.8` / `47.1` | `28.7` / `163.8` / `196.6` | `0.2` / `23.5` / `73.4` | `3.6` / `14.3` / `24.6` | `16000/19066/1143/1802/9444/18` |
| `Async C16 Dyn` | `15.2` / `6.1` / `81.9` / `196.6` | `16` (`6890` / `8850`) | `39.0` / `41.0` / `57.3` / `81.9` | `1.6` / `51.6` / `53.1` | `32.8` / `163.8` / `196.6` | `0.1` / `13.0` / `18.7` | `3.1` / `10.2` / `20.5` | `26553/17334/828/5101/14855/3` |
| `Async C16 Off` | `23.1` / `7.2` / `114.7` / `196.6` | `16` (`11920` / `20259`) | `40.0` / `41.0` / `65.5` / `81.9` | `1.9` / `45.3` / `47.1` | `32.8` / `163.8` / `196.6` | `0.1` / `12.2` / `17.9` | `3.1` / `10.2` / `20.5` | `26161/17869/1255/4484/14278/2` |

## Next Step (U3.1c)

Target the `200 µs` coordinator retry backoff (`data_apply_busy_count` and `ready_snapshot_busy_count`) so the unified worker avoids stalling for `200 µs` timers when DATA completions or ready-prefix snapshots contend with the coordinator.
