# RFC 039 M7b.6 Verification: Opt-In Async Batched Point Sequencer (50 Non-`bench` Release Runs + 10 Diagnostic Runs, `c4-standard-24-lssd`, 2026-12-17)

## Verdict & Key Findings

**In 50 unprofiled non-`bench` Release runs on commit `56fe305c` (5 workloads × 2 arms × 5 counterbalanced reps on `c4-standard-24-lssd` pinned to 16 vCPUs via `taskset -c 0-15` on 4× Local SSD RAID-0, zero VM-only patches), enabling the M7b.6 opt-in batched point sequencer (`TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=1`, `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER_MAX=16`) amortized sequencer lock time as designed (`async_c128` `seq_hold_us` `-63%`: `1.57 -> 0.58 µs`; `seq_wait_us`: `4.37 -> 0.04 µs` in the separate `bench` pass), but did not translate into clear end-to-end throughput gains (`point_c32` `-5.99%` TPS / `+6.83%` CPU; `async_c128` `+2.09%` `bench_s` TPS / `-0.23%` `elapsed_s` TPS / `+5.07%` CPU, still below the `>= 134K TPS` promotion target). The overhead/regression stems from two distinct factors whose exact individual contribution shares cannot yet be isolated from this dataset: (1) `oneshot`, leader handoff, and Tokio task scheduling overhead, and (2) shifted DATA submission arrival order and degraded lower-layer I/O merging efficiency (`nvme_writes_completed` `45,438 -> 86,912`, `KiB/write` `18.48 -> 9.88 KiB`, `QD` `3.43 -> 7.53` at `async_c128`; `fallback_out_of_order_count` `14,074 -> 55,398`). `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER` therefore remains `false` by default.**

1. **Formal 5-workload comparison (`armB_batch_seq16` vs `armA_direct_mutex`, non-`bench` Release)**:
   - `point_c1`: `5,163.5 -> 5,370.7 ops/s` (`+2.61%` paired, `5/5` wins), `85.36 -> 84.95 µs` CPU/put (`+0.67%` paired), `0.892 -> 0.895 ms` P99 (`+3.62%` paired).
   - `point_c8`: `30,791.4 -> 31,254.5 ops/s` (`+2.05%` paired, `4/5` wins), `38.19 -> 39.26 µs` CPU/put (`+3.32%`), `1.121 -> 1.055 ms` P99 (`-5.84%`).
   - `point_c16`: `52,938.3 -> 54,763.1 ops/s` (`+3.23%` paired, `3/5` wins), `33.08 -> 34.54 µs` CPU/put (`+4.64%`), `1.093 -> 1.000 ms` P99 (`-9.14%`), `1.360 -> 1.867 ms` P99.9 (`+41.38%`).
   - `point_c32`: `86,392.5 -> 79,727.6 ops/s` (`-5.99%` paired, `1/5` wins), `33.69 -> 35.99 µs` CPU/put (`+6.83%`), `1.045 -> 1.191 ms` P99 (`+17.25%`).
   - `async_c128`: `125,263.6 -> 129,353.3 ops/s` (`+2.09%` paired, `5/5` wins, `el` `-0.23%`), `36.88 -> 38.80 µs` CPU/put (`+5.07%`), `1.866 -> 1.768 ms` P99 (`-5.33%`), `nvme_qd_bench` `3.43 -> 7.53` (`+120.62%`).
2. **Diagnostic lock amortization vs queue/handoff cost (separate 10-run `--features bench` pass)**:
   - Under `point_c32`, `seq_wait_us` dropped `3.08 -> 0.08 µs` and `seq_hold_us` dropped `1.38 -> 0.83 µs`, while `batch_size_avg=1.83` (`singleton_ratio=0.736`) incurred `queue_wait_us=12.68` and `17,993` leader handoffs across `54,711` batches.
   - Under `async_c128`, `seq_wait_us` dropped `4.37 -> 0.04 µs` and `seq_hold_us` dropped `1.57 -> 0.58 µs`, while `batch_size_avg=3.76` (`singleton_ratio=0.581`) incurred `queue_wait_us=35.88` and `11,879` leader handoffs across `26,580` batches.
3. **Why `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER` stays opt-in**:
   - The batched sequencer achieves its structural goal of collapsing serialized Mutex wait/hold time, but two factors offset the savings (`+3.32%` to `+6.83%` CPU/put across `c8–c128`, leaving `point_c32` slower and `async_c128` below `134K TPS`):
     1. **`oneshot`, leader handoff, and Tokio task scheduling overhead** across batched replies.
     2. **DATA submission arrival-order shift and reduced lower-layer I/O merging efficiency**: under `async_c128`, `nvme_writes_completed` rose `45,438 -> 86,912` (`writes/op` `0.460 -> 0.863`), `KiB/write` shrank `18.48 -> 9.88 KiB`, and `nvme_qd_bench` doubled (`3.43 -> 7.53`) at nearly identical total bytes written (`~830 -> ~833 MiB`). The relative contribution share of (1) vs (2) cannot yet be isolated from this dataset.
   - Note also that at `~121K TPS` diagnostic throughput, `seq_hold_us = 1.57 µs` represents only `~19%` sequencer lock utilization, so the global sequencer lock may not be the immediate throughput ceiling.
   - Before any future default promotion, V8 also requires async `RotationRequired` wait and bounded retry (tracked in Issue #758).

---

## Test Setup & Provenance

- **Commit**: `56fe305c36fefd421941333b7568a0aa3b2efc3e` (PR #757, zero VM-only patches)
- **Workload**: `wal_async_point`, `--path /mnt/test-ssd/work/db`, `--tokio-threads 8`, `W=128`, `P=16`, `--pitr-format v8 --wal --pitr --wal-io-mode parallel --value-size 1024 --compaction none --num 100000 --latency-sample-every 10 --output json`
- **Common env**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`, `TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`, `TOYKV_WAL_V8_EXTENT_WINDOW_KIB=1024`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`
- **Workloads**: `point_c1` (`--threads 1`), `point_c8` (`--threads 8`), `point_c16` (`--threads 16`), `point_c32` (`--threads 32`), `async_c128` (`--threads 128`), 5 counterbalanced reps per arm (`50` formal runs)
- **Arms (same binary, switched via env)**:
  - `armA_direct_mutex`: `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=0`, `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER_MAX=16`
  - `armB_batch_seq16`: `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=1`, `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER_MAX=16`
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs, Intel Granite Rapids, Ubuntu 24.04, 4× 375 GiB Local SSDs in RAID-0, `ext4` mounted at `/mnt/test-ssd`, `us-east1-b`), pinned via `taskset -c 0-15` (16 vCPUs)
- **Binary**:
  - Formal 50 runs: non-`bench` Release (`--no-default-features`, verified `wal_runtime_counters_available: false` in all 50 run JSONs)
  - Separate 10 diagnostic runs: `bench` Release (`--features bench`, verified `wal_runtime_counters_available: true` in all 10 run JSONs)
- **Raw archive verification**: `60/60` completed (`summary.json`: `complete: true`, `planned_runs: 60`, `completed_runs: 60`, `failed_runs: 0`; `remote-exit.json`: `failed: false`, `runs_started: 60`), archive SHA-256 `031a57269382f964355bbcc1ecd63a971dec2342a85357c384d5a5d69615c2b1`.
- **Cloud cleanup**: Temporary Terraform-managed GCP resources (5 resources) were destroyed and verified absent (`Listed 0 items`).

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 50 formal non-`bench` run records and `/proc/diskstats` metrics
- [`summary_medians.csv`](summary_medians.csv) — 10 workload×arm 5-rep medians plus 5 paired `armB_batch_seq16_vs_A` deltas

---

## Formal Medians (50 Non-`bench` Release Runs, 5 Reps Each)

| Workload | Arm | TPS `bench_s` | TPS `elapsed_s` | CPU/put (µs) | Cores `bn / el` | P99 (ms) | P99.9 (ms) | BW `bn / el` (MiB/s) | `QD_bn` | `wlat` (ms) | `writes/op` | `KiB/write` |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | :---: | ---: | ---: | ---: | ---: |
| `point_c1` | `armA_direct_mutex` | 5,163.5 | 5,123.0 | 85.36 | `0.44 / 0.44` | 0.892 | 1.328 | `83.7 / 83.0` | 0.49 | 0.045 | 2.123 | 7.80 |
| `point_c1` | `armB_batch_seq16` | **5,370.7** | **5,326.7** | **84.95** | `0.46 / 0.45` | 0.895 | **1.292** | `87.4 / 86.7` | 0.48 | 0.043 | 2.123 | 7.81 |
| `point_c8` | `armA_direct_mutex` | 30,791.4 | 29,407.5 | **38.19** | `1.17 / 1.12` | 1.121 | **1.637** | `308.2 / 295.4` | 1.35 | 0.039 | 1.118 | 9.15 |
| `point_c8` | `armB_batch_seq16` | **31,254.5** | **29,966.4** | 39.26 | `1.24 / 1.18` | **1.055** | 1.646 | `315.5 / 302.5` | 1.33 | 0.037 | 1.150 | 8.94 |
| `point_c16` | `armA_direct_mutex` | 52,938.3 | 48,801.2 | **33.08** | `1.75 / 1.61` | 1.093 | **1.360** | `489.7 / 451.4` | 1.61 | 0.035 | 0.859 | 11.03 |
| `point_c16` | `armB_batch_seq16` | **54,763.1** | **50,998.7** | 34.54 | `1.90 / 1.77` | **1.000** | 1.867 | `508.2 / 473.3` | 1.69 | 0.033 | 0.921 | 10.32 |
| `point_c32` | `armA_direct_mutex` | **86,392.5** | **77,922.6** | **33.69** | `2.91 / 2.62` | **1.045** | **1.622** | `758.9 / 684.5` | 2.03 | 0.035 | 0.670 | 13.42 |
| `point_c32` | `armB_batch_seq16` | 79,727.6 | 71,275.7 | 35.99 | `2.87 / 2.55` | 1.191 | 1.978 | `700.1 / 626.8` | 2.71 | 0.042 | 0.813 | 11.08 |
| `async_c128` | `armA_direct_mutex` | 125,263.6 | 107,932.3 | **36.88** | `4.65 / 4.01` | 1.866 | **2.621** | `1039.8 / 896.1` | 3.43 | 0.059 | 0.460 | 18.48 |
| `async_c128` | `armB_batch_seq16` | **129,353.3** | **111,516.3** | 38.80 | `5.05 / 4.33` | **1.768** | 2.863 | `1076.3 / 929.0` | 7.53 | 0.067 | 0.863 | 9.88 |

---

## Paired Deltas: `armB_batch_seq16` vs `armA_direct_mutex` (Median of 5 Counterbalanced Reps)

| Workload | TPS `bench_s` | TPS `elapsed_s` | Wins | CPU/put | P99 | P99.9 | `QD_bn` |
| :--- | ---: | ---: | :---: | ---: | ---: | ---: | ---: |
| `point_c1` | +2.61% | +2.59% | 5/5 | +0.67% | +3.62% | -2.62% | -3.84% |
| `point_c8` | +2.05% | +0.90% | 4/5 | +3.32% | -5.84% | +3.23% | +0.29% |
| `point_c16` | +3.23% | +4.45% | 3/5 | +4.64% | -9.14% | +41.38% | +5.03% |
| `point_c32` | -5.99% | -6.53% | 1/5 | +6.83% | +17.25% | +24.94% | +31.26% |
| `async_c128` | +2.09% | -0.23% | 5/5 | +5.07% | -5.33% | +9.22% | +120.62% |

---

## Separate `bench` Diagnostic Pass (10 `--features bench` Runs)

> Note: These 10 `--features bench` runs are diagnostic only and must not be reported as unprofiled throughput scores.

| Run | TPS `bench_s` | CPU/put (µs) | P99 (ms) | `seq_wait_us` | `seq_hold_us` | `batch_size_avg` | `singleton_ratio` | `queue_wait_us` | `leader_handoffs` |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_point_c1_armA_direct_mutex_bench` | 5,384.3 | 89.88 | 0.896 | 0.07 | 0.91 | — | — | — | — |
| `diag_point_c1_armB_batch_seq16_bench` | 5,520.9 | 90.37 | 0.869 | 0.06 | 0.84 | 1.00 | 1.000 | 0.00 | 0 |
| `diag_point_c8_armA_direct_mutex_bench` | 29,713.3 | 42.67 | 1.333 | 0.18 | 0.94 | — | — | — | — |
| `diag_point_c8_armB_batch_seq16_bench` | 29,214.2 | 44.20 | 1.158 | 0.10 | 0.94 | 1.04 | 0.969 | 1.06 | 9,497 |
| `diag_point_c16_armA_direct_mutex_bench` | 53,492.9 | 37.39 | 0.998 | 0.66 | 1.08 | — | — | — | — |
| `diag_point_c16_armB_batch_seq16_bench` | 48,434.8 | 38.60 | 1.213 | 0.10 | 0.93 | 1.21 | 0.869 | 3.65 | 17,833 |
| `diag_point_c32_armA_direct_mutex_bench` | 79,431.4 | 38.15 | 1.260 | 3.08 | 1.38 | — | — | — | — |
| `diag_point_c32_armB_batch_seq16_bench` | 81,520.2 | 39.63 | 1.156 | 0.08 | 0.83 | 1.83 | 0.736 | 12.68 | 17,993 |
| `diag_async_c128_armA_direct_mutex_bench` | 121,345.2 | 40.77 | 2.010 | 4.37 | 1.57 | — | — | — | — |
| `diag_async_c128_armB_batch_seq16_bench` | 119,509.4 | 41.80 | 2.108 | 0.04 | 0.58 | 3.76 | 0.581 | 35.88 | 11,879 |

### `wal_pipeline` DATA Submission & I/O Coalescing Counters (`diag_point_c32` & `diag_async_c128`)

Both arms run with `v8_data_submit_order=ticket_prefix` and `coalesce_ready_target=8` (`v8_data_group_size_9_16_count=0`, `17_plus=0`).

| Metric | `diag_point_c32` (`armA` / `armB`) | `diag_async_c128` (`armA` / `armB`) |
| :--- | :---: | :---: |
| `worker_data_sqes_submitted` | `100,000 / 100,000` | `100,000 / 100,000` |
| `worker_data_writev_max_iovecs` | `1 / 1` | `1 / 1` |
| `worker_fsync_sqe_count` (`commit_groups`) | `8,092 / 8,312` | `3,029 / 3,161` |
| `ordered_single_frame_submit_count` | `84,787 / 52,743` | `77,649 / 19,476` |
| `fallback_out_of_order_count` | `9,193 / 30,274` | `14,074 / 55,398` |
| `fallback_pending_nonempty_count` | `6,020 / 16,983` | `8,277 / 25,126` |
| `v8_data_group_size_1` | `85,105 / 56,821` | `78,309 / 27,928` |
| `v8_data_group_size_2 / 3_4 / 5_8` | `3,937 / 1,358 / 434` vs `6,656 / 4,327 / 2,417` | `4,687 / 2,093 / 897` vs `6,818 / 5,703 / 5,851` |
| `worker_eventfd_notifications` | `90,807 / 69,726` | `85,926 / 44,602` |
| `worker_eventfd_writes` | `14,093 / 16,144` | `4,940 / 6,699` |
| `nvme_writes_completed` | `67,120 / 82,011` | `45,438 / 86,912` |

### Verbatim `stderr` Counter Lines

- `diag_point_c1_armA_direct_mutex_bench`:
  - `direct_tokio_point: count=100000 prep_us=1.98 seq_wait_us=0.07 seq_hold_us=0.91 data_submit_us=5.64 producer_submit_completion_gap_us=185.72 reclaim_dispatches=0 extent_miss_dispatches=1 extent_coalesced_waits=0 extent_wait_us=0.00`
- `diag_point_c1_armB_batch_seq16_bench`:
  - `direct_tokio_point: count=100000 prep_us=1.86 seq_wait_us=0.06 seq_hold_us=0.84 data_submit_us=5.47 producer_submit_completion_gap_us=181.12 reclaim_dispatches=0 extent_miss_dispatches=1 extent_coalesced_waits=0 extent_wait_us=0.00`
  - `direct_tokio_batch_sequencer: batches=100000 batch_size_avg=1.00 batch_size_max=1 singleton_ratio=1.000 queue_wait_us=0.00 leader_handoffs=0`
- `diag_point_c8_armA_direct_mutex_bench`:
  - `direct_tokio_point: count=100000 prep_us=1.45 seq_wait_us=0.18 seq_hold_us=0.94 data_submit_us=4.47 producer_submit_completion_gap_us=33.65 reclaim_dispatches=0 extent_miss_dispatches=1 extent_coalesced_waits=7 extent_wait_us=0.03`
- `diag_point_c8_armB_batch_seq16_bench`:
  - `direct_tokio_point: count=100000 prep_us=1.46 seq_wait_us=0.10 seq_hold_us=0.94 data_submit_us=4.57 producer_submit_completion_gap_us=34.23 reclaim_dispatches=0 extent_miss_dispatches=1 extent_coalesced_waits=7 extent_wait_us=0.02`
  - `direct_tokio_batch_sequencer: batches=96513 batch_size_avg=1.04 batch_size_max=7 singleton_ratio=0.969 queue_wait_us=1.06 leader_handoffs=9497`
- `diag_point_c16_armA_direct_mutex_bench`:
  - `direct_tokio_point: count=100000 prep_us=1.64 seq_wait_us=0.66 seq_hold_us=1.08 data_submit_us=4.56 producer_submit_completion_gap_us=18.69 reclaim_dispatches=0 extent_miss_dispatches=1 extent_coalesced_waits=7 extent_wait_us=0.02`
- `diag_point_c16_armB_batch_seq16_bench`:
  - `direct_tokio_point: count=100000 prep_us=1.64 seq_wait_us=0.10 seq_hold_us=0.93 data_submit_us=4.69 producer_submit_completion_gap_us=20.64 reclaim_dispatches=0 extent_miss_dispatches=1 extent_coalesced_waits=15 extent_wait_us=0.06`
  - `direct_tokio_batch_sequencer: batches=82916 batch_size_avg=1.21 batch_size_max=15 singleton_ratio=0.869 queue_wait_us=3.65 leader_handoffs=17833`
- `diag_point_c32_armA_direct_mutex_bench`:
  - `direct_tokio_point: count=100000 prep_us=2.02 seq_wait_us=3.08 seq_hold_us=1.38 data_submit_us=5.28 producer_submit_completion_gap_us=12.59 reclaim_dispatches=0 extent_miss_dispatches=1 extent_coalesced_waits=20 extent_wait_us=0.02`
- `diag_point_c32_armB_batch_seq16_bench`:
  - `direct_tokio_point: count=100000 prep_us=2.04 seq_wait_us=0.08 seq_hold_us=0.83 data_submit_us=5.51 producer_submit_completion_gap_us=12.26 reclaim_dispatches=0 extent_miss_dispatches=1 extent_coalesced_waits=31 extent_wait_us=0.09`
  - `direct_tokio_batch_sequencer: batches=54711 batch_size_avg=1.83 batch_size_max=16 singleton_ratio=0.736 queue_wait_us=12.68 leader_handoffs=17993`
- `diag_async_c128_armA_direct_mutex_bench`:
  - `direct_tokio_point: count=100000 prep_us=2.34 seq_wait_us=4.37 seq_hold_us=1.57 data_submit_us=5.68 producer_submit_completion_gap_us=8.24 reclaim_dispatches=0 extent_miss_dispatches=2 extent_coalesced_waits=51 extent_wait_us=0.24`
- `diag_async_c128_armB_batch_seq16_bench`:
  - `direct_tokio_point: count=100000 prep_us=2.56 seq_wait_us=0.04 seq_hold_us=0.58 data_submit_us=6.03 producer_submit_completion_gap_us=8.36 reclaim_dispatches=0 extent_miss_dispatches=2 extent_coalesced_waits=24 extent_wait_us=0.04`
  - `direct_tokio_batch_sequencer: batches=26580 batch_size_avg=3.76 batch_size_max=16 singleton_ratio=0.581 queue_wait_us=35.88 leader_handoffs=11879`

---

## Follow-up / Next Steps

- Keep `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER` opt-in (`false` by default) from PR #757, and track V8 `RotationRequired` async rotation wait and bounded retry in Issue #758 before any default promotion.
- **P0**: Audit DATA request submission order, SQE batching, `writev` coalescing (`worker_data_writev_max_iovecs=1`), Worker wakeup (`worker_eventfd_writes`), and lower-layer I/O merging behavior.
- **P1**: After the P0 audit, evaluate increasing Native Preparation Permits (`P=16 -> 32, 64`) to test pipeline supply headroom.
- **P2**: Only if needed after P0/P1, evaluate lower-overhead sequencing without per-request `oneshot` and leader handoff.
