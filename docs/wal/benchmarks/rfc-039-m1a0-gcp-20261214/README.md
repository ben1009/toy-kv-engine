# RFC 039 M1a.0 Sequencer CPU Attribution Closure — 25-Run GCP Diagnostic Report

- **Date**: 2026-12-14
- **Commit**: `96d03e950dee3fdbe8314f003ad60d4ebf7613fb`
- **Host / Storage**: GCP `c4-standard-16-lssd` (16 vCPUs, 2× 375 GiB NVMe Local SSD RAID0 `ext4` on `/dev/md127`, `rw,noatime,stripe=256`, `kernel.sched_schedstats=1`)
- **Workload**: `Point32` (`wal_concurrent`, 32 writer threads, 100,000 puts/run, 1024 B values, `compaction=none`, `pitr-format=v8`, `wal-io-mode=parallel`, `TOYKV_WAL_V8_DURABILITY_MODE=native_async`)
- **Design**: 5 arms × 5 counterbalanced reps (cyclic Latin-square order) = **25 runs** (`complete: true`, `25/25`)
- **Binaries**:
  - Production (`--no-default-features --release`): SHA-256 `e03605c4d88599b3d6d46ea64adac86b3cbe80f4a3488ed103387428fc90665a`
  - Bench (`--features bench --release`): SHA-256 `0ad36f5c74a76b9b351cc58aaeb382b0173ec89229c284955caba00e482d4b9b`
- **Verified Archive**: `rfc039-m1a0-results.tar.gz` SHA-256 `37b92ecf9360f7aa4f0fab191f69c95d0d8b732d44476b1732f814f88d05a91d`

## 1. Per-Arm Medians (5 Reps)

| Arm | Throughput (ops/s) | Process CPU/put (µs) | P99 (ms) | P99.9 (ms) | `seq_hold_cpu` (µs) | `seq_wait_wall` (µs) | Device QD | Write (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A (`--no-default-features`, unprofiled) | 74,776.0 | 55.807 | 1.166 | 1.727 | — | — | 3.93 | 903.0 |
| B (`--features bench`, no sampling) | 74,189.1 | 60.812 | 1.049 | 1.390 | — | — | 2.31 | 892.6 |
| C (`--features bench`, outer-only `1/64`) | 73,142.7 | 61.577 | 1.080 | 1.433 | 4.238 | 81.52 | 2.31 | 895.5 |
| D (`--features bench`, full `1/64`) | 72,311.3 | 61.445 | 1.123 | 1.584 | 11.659 | 83.04 | 2.27 | 894.9 |
| E (`--features bench`, hit-rate diag) | 73,084.8 | 61.178 | 1.065 | 1.686 | — | — | 2.32 | 892.5 |

## 2. Paired Comparisons (Median of 5 Per-Rep Paired Deltas)

| Comparison | Throughput (wins) | Process CPU/put | P99 | P99.9 | `seq_hold_cpu` Δ |
| --- | ---: | ---: | ---: | ---: | ---: |
| B − A (Bench build overhead) | +0.35% (3/5) | +9.06% | -10.18% | -5.88% | — |
| C − B (Outer-only `1/64` sampling) | -1.97% (1/5) | +1.16% | +3.60% | +3.92% | — |
| D − C (Nested substage timers) | -2.22% (1/5) | -0.12% | +4.93% | +22.07% | +7.418 µs |
| E − B (Hit-rate counters) | -0.77% (2/5) | +0.64% | -0.37% | +12.35% | — |

## 3. Closure of `sequencer_hold_cpu`: Outer-Only (Arm C) vs Full Attribution (Arm D)

| Rep | Arm C Outer-Only `seq_hold_cpu` (µs) | Arm D Full `seq_hold_cpu` (µs) | Nested Timer Overhead (D − C, µs) |
| --- | ---: | ---: | ---: |
| Rep 0 | 4.394 | 11.420 | +7.026 |
| Rep 1 | 4.238 | 11.656 | +7.418 |
| Rep 2 | 4.095 | 11.659 | +7.564 |
| Rep 3 | 4.213 | 11.888 | +7.675 |
| Rep 4 | 4.465 | 11.857 | +7.391 |

- **Median `D − C` `seq_hold_cpu` delta**: **+7.418 µs** (~63.6% of Arm D's `11.659 µs` `seq_hold_cpu`) reflects nested substage instrumentation overhead from `WalCpuPhaseTimer` / `AdmissionSubstageTimer` (including `CLOCK_THREAD_CPUTIME_ID` syscalls, TLS lookups, per-substage stat updates, and diagnostic bookkeeping), rather than production work.
- **Conditional capacity estimates (`hold_wall = 6.237 µs`)**: Under outer-only `1/64` sampling, interior `seq_hold_cpu` is **4.238 µs** and interior `seq_hold_wall` is **6.237 µs** (vs **13.691 µs** in Arm D). Conditional capacity estimates are `1 / 4.238 µs ≈ 236K ops/s` (CPU) and `1 / 6.237 µs ≈ 160K ops/s` (wall); neither is a true sequencer throughput ceiling. Arm C's actual `73,142.7 ops/s` corresponds to a `13.67 µs` mean inter-op interval (`~7.43 µs` beyond the `6.24 µs` interior hold wall) while `sequencer_wait_wall` remains **81.52 µs**.
- **Superseded target & next step**: `B − A` shows `+9.06%` Process CPU/put from `--features bench`, confirming formal performance qualification must remain on `--no-default-features --release`. Because interior critical-section CPU is already `4.238 µs`, RFC 039's original `<= 8.0 µs` target is superseded; the next step is **M1a.0b (Sequencer Lock Handoff Attribution)** using `--mutex-lock-sample-every 64` before deciding on Quota Reservation pre-allocation (`M1a.1`).

### Arm D Full Substage Breakdown (Medians Across 5 Reps)

| Substage | Mean CPU (µs) |
| --- | ---: |
| `sequencer_hold_cpu` (total) | 11.659 |
| `commit_setup_cpu` | 0.767 |
| `admission_cpu` (outer Admission) | 9.714 |
| `admit_reserve_resources_cpu` | 1.152 |
| `admit_data_buffer_acquire_cpu` | 0.572 |
| `admit_coordinator_enter_and_alloc_lock_cpu` | 1.158 |
| `admit_register_callback_cpu` | 0.422 |
| `admit_ticket_publish_and_signal_cpu` | 0.713 |
| `admit_ticket_resources_cpu` | 0.054 |
| `admit_frame_job_construct_cpu` | 0.338 |
| `admit_wal_finish_cpu` | 0.381 |
| Inner `admission_cpu` residual | 4.832 |
| Outer `sequencer_hold_cpu` residual | 1.298 |

## 4. Arm E Hit-Rate Counters (Medians Across 5 Reps, 100,000 Writes/Run)

| Counter (`TOYKV_BENCH_V8_SEQ_HIT_RATE_DIAG=1`) | Median Count |
| --- | ---: |
| `point_buf_prealloc_hit_count` | 94551 |
| `point_buf_prealloc_permit_exhausted_count` | 5449 |
| `point_buf_prealloc_ineligible_count` | 0 |
| `in_lock_data_buf_alloc_count` | 5449 |
| `in_lock_data_buf_prealloc_used_count` | 94551 |
| `extent_policy_fast_path_hit_count` | 98382 |
| `extent_policy_slow_path_lookahead_count` | 1618 |
| `extent_policy_slow_path_fallocate_only_count` | 0 |

- Point buffer preallocation succeeded on **94.55%** of writes (`94,551` hits vs `5,449` permit-exhausted in-lock fallbacks, `0` ineligible).
- Extent policy registration hit the lock-free `last_lookahead_extent_start` fast path on **98.38%** of writes (`98,382` hits vs `1,618` `Lookahead` slow-path calls, `0` `FallocateOnly`).

## 5. Measurement Caveats & Outliers

1. **`hold_timer` scope**: `hold_timer` starts after `sequencer_wait`'s `phase_timer.finish()` in `admit_v8_point_put`, measuring critical-section interior work rather than total mutex lock-to-unlock duration; Arm C is compared directly against same-batch Arm D rather than historical `12.447 µs` U5b numbers.
2. **In-lock allocation counter scope**: `in_lock_data_buf_alloc_count` is recorded in `reserve_and_allocate_batch_resources()`, which is valid for `Point32` where callers hold `MvccSequencer`, but is not a general assertion that all callers hold the lock.
3. **Remaining `--features bench` baseline counters in Arm C**: Legacy `point_buffer_preallocation_{attempts,hits,fallbacks}` atomics still run under `--features bench` in Arm C (`outer_only`), so Arm C is low-intrusion rather than zero-overhead.
4. **Per-run outliers**:
   - **Arm D (`full` `1/64`) Rep 0**: `P99.9` spiked to **5.435 ms** (`device_qd = 4.122`, vs 1.386–2.030 ms on Reps 1–4).
   - **Arm A (`prod`) Rep 0 & Rep 3**: Rep 0 throughput dropped to **69,429.3 ops/s** (`device_qd = 5.565`, vs 73,641.8–75,264.6 ops/s on Reps 1–4), and Rep 3 `P99.9` reached **4.007 ms** (`device_qd = 4.947`).
