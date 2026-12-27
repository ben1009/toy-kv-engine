# R7b `WalWakeOffloader` on one Z3 SSD

**Disable wake offloading by default (`DEFAULT_WAKE_OFFLOAD_THRESHOLD = 0`).**
[PR #904](https://github.com/ben1009/toy-kv-engine/pull/904) (`e645d1af`) added
a lazily spawned `"wal-waker"` thread to offload batches of more than 4 async
`Waker::wake()` calls from `wal-io-worker`.

On the single Z3 SSD release matrix (same binary toggled via
`TOYKV_WAL_V8_WAKE_OFFLOAD_THRESHOLD=0` vs `4`), offloading regressed
throughput on 4 of 5 cells: **`c512_256b_t12` fell −4.36% (0/3 wins)** with
Worker ns/op +4.56%, `bytes/op` +8.52%, `cpu_us/op` +5.21%, and Peak RSS
+5.68% (all 0/3 wins); **`c16_1k` fell −4.33% (0/3 wins)**; and
**`c512_1k_t8` fell −1.49% (0/3 wins)**. `c512_1k_t12` stayed flat (+0.20%,
2/3 wins) and PITR Max latency improved −17.69% (3/3 wins) despite mean TPS
dipping −0.64% (0/3 wins). This PR resets `DEFAULT_WAKE_OFFLOAD_THRESHOLD` to
`0` (inline wakeup), adds a self-join guard in `WalWakeOffloader::drop`, and
keeps the environment variable as an opt-in experiment control.

## Release results

Arm A (`TOYKV_WAL_V8_WAKE_OFFLOAD_THRESHOLD=0`, inline) and Arm B (`4`,
offload) ran on the exact same uninstrumented release binary built from
`e645d1afa1d5d35466875dabaee6b9d8ebc6cf91` with no source patch. Each cell ran
three interleaved pairs: A/B, B/A, A/B. Percentages compare arithmetic means
across three runs. Latencies are means of run percentiles, not pooled
percentiles.

| Cell | A TPS (`=0`) | B TPS (`=4`) | TPS Δ | Paired TPS Δ (%) | Worker ns/op A → B | P99 ms A → B | P99.9 ms A → B |
|---|---:|---:|---:|---|---|---|---|
| C512 256 B T12 | 314,145 | 300,438 | −4.36% | −6.68, −1.45, −4.93 | 2,915 → 3,047 | 3.50 → 3.60 | 4.68 → 4.75 |
| C512 1 KiB T12 | 270,827 | 271,377 | +0.20% | −2.68, +2.39, +0.95 | 3,320 → 3,320 | 4.27 → 4.27 | 5.55 → 5.63 |
| C512 1 KiB T8 | 247,823 | 244,135 | −1.49% | −1.48, −2.07, −0.92 | 3,553 → 3,623 | 4.48 → 4.61 | 5.46 → 5.79 |
| C16 1 KiB T8 | 70,425 | 67,376 | −4.33% | −3.97, −3.29, −5.71 | 8,203 → 8,236 | 0.50 → 0.51 | 0.85 → 0.82 |
| PITR C512 1 KiB T8 | 228,931 | 227,467 | −0.64% | −0.96, −0.31, −0.65 | omitted | 5.52 → 5.53 | 42.75 → 39.45 |

- `c512_256b_t12`: TPS fell 4.36% (0/3 wins; A `[314.1k, 311.3k, 317.1k]` vs B
  `[293.1k, 306.8k, 301.4k]`). P50 rose 4.93% (0/3), P99 rose 2.84% (0/3),
  P99.9 rose 1.46% (1/3), Max rose 4.57% (0/3), `cpu_us/op` rose 5.21% (0/3,
  `35.58 → 37.44`), Worker ns/op rose 4.56% (0/3), Worker CPU stayed flat
  (`91.55% → 91.53%`), `bytes/op` rose 8.52% (0/3, `1,617.23 → 1,754.97`), and
  Peak RSS rose 5.68% (0/3, `458.68 → 484.72 MiB`).
- `c512_1k_t12`: TPS rose 0.20% (2/3 wins), Worker ns/op stayed flat (0.00%,
  2/3 wins), Worker CPU rose 0.20% (`89.90% → 90.08%`), P50 rose 0.46% (1/3),
  P99 rose 0.04% (2/3), P99.9 rose 1.43% (2/3), Max rose 20.75% (1/3,
  `7.16 → 8.65 ms`), `bytes/op` rose 0.90% (1/3, `3,193.76 → 3,222.53`), and
  `cpu_us/op` rose 1.84% (1/3, `40.99 → 41.74`).
- `c512_1k_t8`: TPS fell 1.49% (0/3 wins), Worker ns/op rose 1.98% (0/3), P50
  rose 2.09% (0/3), P99 rose 2.87% (0/3), P99.9 rose 6.06% (0/3), Max rose
  13.18% (0/3, `6.70 → 7.59 ms`), `bytes/op` rose 1.34% (0/3), `cpu_us/op` rose
  2.19% (0/3), and Peak RSS fell 1.46% (3/3).
- `c16_1k`: TPS fell 4.33% (0/3 wins), P50 rose 5.71% (0/3), P99 rose 1.59%
  (1/3), P99.9 fell 3.01% (1/3), Max rose 23.84% (1/3), `bytes/op` rose 0.98%
  (0/3), `cpu_us/op` rose 2.31% (0/3), Worker CPU fell 3.95% (3/3,
  `57.77% → 55.49%`), and Peak RSS fell 3.87% (3/3).
- `pitr_c512_1k_512m_t8`: TPS fell 0.64% (0/3 wins), P50 rose 1.05% (1/3), P99
  rose 0.18% (2/3), P99.9 fell 7.71% (2/3), Max fell 17.69% (3/3,
  `57.23 → 47.10 ms`), `cpu_us/op` rose 1.96% (0/3), and Peak RSS rose 1.83%
  (0/3, `1,384.43 → 1,409.79 MiB`). Rotation can make PITR worker snapshots
  incomplete, so PITR worker CPU and warmup-inclusive `bytes/op` are omitted.
- `wal-waker` never appeared in the top-10 threads by CPU% (`top_threads`) in
  any of the 30 release runs. Mean `all_threads_cpu_sum_pct` shifted A → B:
  `1,107.63% → 1,129.91%` (`c512_1k_t12`), `1,120.05% → 1,125.96%`
  (`c512_256b_t12`), `895.46% → 900.88%` (`c512_1k_t8`), `310.06% → 304.04%`
  (`c16_1k`), and `769.12% → 776.92%` (`pitr_c512_1k_512m_t8`, incomplete due
  to rotation).

## Diagnostic and `perf` breakdown

One separate bench run per arm and payload at C512 T12, with worker CPU
sampling every 64 loops. Counter snapshots may include drain work outside the
throughput interval. A single diagnostic run per arm cannot establish
causality, though the batching shifts align with the release regressions.

| Payload | Arm | Ops | TPS | Worker ns/op | Loops | `wall_ns/sampled` (µs) | DATA SQEs (/1k) | Frames/SQE | Syncs (/1k) | Tickets/group | Tickets/packed frame | Frames (/1k) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 KiB | A | 487,857 | 243,840.6 | 3,856.62 | 83,124 | 41.08 | 54,648 (112.02) | 3.1176 | 11,932 (24.46) | 40.9683 | 2.8855 | 349.22 |
| 1 KiB | B | 482,916 | 241,379.1 | 3,894.29 | 90,451 | 39.36 | 59,742 (123.71) | 2.8331 | 12,801 (26.51) | 37.8002 | 2.8743 | 350.48 |
| 256 B | A | 532,799 | 266,280.3 | 3,531.99 | 109,934 | 33.79 | 74,408 (139.65) | 1.1940 | 14,502 (27.22) | 36.8064 | 6.0634 | 166.75 |
| 256 B | B | 516,672 | 258,325.2 | 3,688.37 | 121,121 | 32.57 | 81,505 (157.75) | 1.1378 | 15,367 (29.74) | 33.6773 | 5.6331 | 179.49 |

Key sampled worker CPU stages (`ns/sampled_loop`, A → B):

| Payload | `wakeup` | `placement` | `retirement` | `completion` | `ring_submit` | `durability` | `loop_glue` |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 KiB | 2,247 → 1,552 (−30.9%) | 5,321 → 5,097 | 4,161 → 4,018 | 2,752 → 2,748 | 4,043 → 3,959 | 3,296 → 3,293 | 3,075 → 3,109 |
| 256 B | 2,007 → 1,362 (−32.1%) | 3,800 → 3,717 | 3,787 → 3,616 | 2,065 → 2,098 | 3,366 → 3,347 | 3,204 → 3,153 | 3,107 → 3,134 |

Four separate release `perf` runs (`cpu-clock`, user + kernel, excluded from
scoring, zero reported lost samples) profiled `wal-io-worker`. Shares below are
normalized within each run's resolved `wal-io-worker` self symbol sum (raw
worker self share of total process samples: `9.30%` user `6.28%` → `8.89%` user
`6.08%` on 1 KiB; `8.68%` user `6.44%` → `8.69%` user `5.85%` on 256 B):

| Symbol / Category | `c512_1k_t12` (A → B) | `c512_256b_t12` (A → B) |
|---|---|---|
| Kernel share of worker self | 32.47% → 31.61% | 25.81% → 32.68% |
| `push_remote_task` (all / user) | 0.43% / 0.64% → 0.00% / 0.00% | 1.73% / 2.33% → 0.00% / 0.00% |
| `transition_to_notified_by_val` (all / user) | 1.40% / 2.07% → 0.00% / 0.00% | 1.50% / 2.02% → 0.00% / 0.00% |
| `wake_segment_driver_waiters` (all) | 0.22% → 0.00% | 0.23% → 0.00% |
| `parking_lot` (all / user) | 0.43% / 0.64% → 0.00% / 0.00% | 0.23% / 0.31% → 1.15% / 1.71% |
| `raw_mutex` (all / user) | 0.43% / 0.64% → 0.00% / 0.00% | 0.23% / 0.31% → 0.92% / 1.37% |
| `finish_task_switch` | 6.13% → 5.17% | 2.30% → 4.03% |
| `futex` (all) | 2.90% → 2.92% | 4.84% → 2.07% |
| `flush_durable_batch` | 3.76% → 6.07% | 5.88% → 5.98% |
| `try_read_progress_ring_*` | 1.18% → 1.80% | 1.73% → 1.96% |

The diagnostic and `perf` evidence points to two effects consistent with the
release regressions:

1. **Premature draining / batching collapse** (seen earlier in R4 and R6a):
   saving ~0.64–0.70 µs/sampled loop in `wakeup` increased loop iterations by
   +8.81% (1 KiB) and +10.18% (256 B), driving `DATA SQE/1k` up +10.44% /
   +12.96%, `fsync/1k` up +8.38% / +9.26%, and cutting `tickets/group` by
   −7.73% / −8.50%. On 256 B, packing density also dropped from `6.0634` to
   `5.6331` tickets per packed frame (+7.64% frames/1k), matching the +8.52%
   release `bytes/op` jump.
2. **Offloader mutex contention on 256 B**: `push_remote_task` and
   `transition_to_notified_by_val` disappeared from `wal-io-worker`, but
   `parking_lot` grew from `0.23% → 1.15%` (`RawMutex::lock_slow` 0.46%,
   `RawMutex::unlock_slow` 0.46%, `lock_bucket_pair` 0.23%) and kernel share
   rose from `25.81% → 32.68%` (`finish_task_switch` `2.30% → 4.03%`).

## Reproduction, verification, and cleanup

- Z3 highmem 16 highlssd, Xeon Platinum 8481C, CPUs 0–15, kernel
  `7.0.0-1022-gcp`. One Local NVMe `/dev/nvme1n1`, `ext4 rw,noatime`. See
  [host metadata](host-metadata.json).
- V8 parallel packed WAL, W512, P4, writev 16, `v8_header_flags = 1`. Pure WAL
  measured 2 s without warmup, 1 GiB segments. PITR used 2 s warmup, 10 s
  measured, 512 MiB segments and hard links. Single source SHA
  `e645d1afa1d5d35466875dabaee6b9d8ebc6cf91`, no source patch; Arm A sets
  `TOYKV_WAL_V8_WAKE_OFFLOAD_THRESHOLD=0`, Arm B sets `4`. See
  [plan](plan.json) and [build hashes](builds.json).
- 30 release, 4 diagnostic, and 4 perf runs. On the initial pass (37/38),
  `perf_c512_1k_t12_a_r1` hit `perf_rc=-15` (SIGTERM right at the 2 s
  `write-perf` boundary under a 1.6 s capture window). Only
  `perf_c512_1k_t12_a_r1` was re-run once on the same VM and binary with a
  1.4 s capture window (`perf_rc=0`, non-empty reports, zero lost samples);
  all 30 release, 4 diagnostic, and 3 other perf runs were untouched.
- Retained off-repo archive `step3-r7b-ab-z3-results.tar.gz` SHA-256
  `44ef0e3f26e33f26126c6e9365121c1f3c2b70b8c11591180268df744295263b`. All 38/38
  result and metadata pairs, [summary](summary.json) (`complete: true`,
  `failed: false`, `runs_started: 38`, `retried_runs: ["perf_c512_1k_t12_a_r1"]`),
  [CSV](runs.csv), 4/4 diagnostic runs (`wal_io_stable: true`,
  `clock_errors: 0`, exact 21-stage sums, see [raw counters](diag_counters.json)),
  and 4/4 non-empty perf reports with zero lost samples were verified before
  teardown.
- After verification, Terraform destroyed 5 managed resources and 5/5 `gcloud`
  inventory checks confirmed absence of the VM, boot disk, SSH rule, VPC, and
  subnet.
- **Next step**: proceed to R6a-2 (`groups` scan reduction) and/or the
  Single-WAL Multi-Worker RFC, since R4, R6a, and R7b consistently show that
  shaving isolated single-worker loop overhead hits premature-drain batching
  collapse.
