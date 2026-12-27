# R7a lock-free `TicketProgressRing` on one Z3 SSD

**Retain R7a on `main`.** [PR #902](https://github.com/ben1009/toy-kv-engine/pull/902)
(`4d47f592`) replaced per-ticket `Mutex` locks in `TicketProgressRing` with a
pure-atomic seqlock + state bitfield aligned to two 64-byte cache lines (`128 B`
per cell), removed the `retirement_scratch` lock/buffer via two-pass retirement,
and switched `worker_durability.rs` hot reads to lightweight partial readers.

On the single Z3 SSD release matrix, `c512_256b_t12` throughput rose **+6.61%
(3/3 wins, mean 307,239 TPS, peak 311.9k)** with P50 −6.61%, P99 −5.34%, P99.9
−10.96%, Worker ns/op −6.59%, `bytes/op` −4.71%, and Peak RSS −6.18% (all 3/3
wins). PITR Max latency improved −9.61% (3/3 wins). 1 KiB release throughput
remained flat (−0.24% at T12, −0.18% at T8, +0.07% at C16), with slight
`bytes/op` (+0.78%/+0.93%) and P99.9 upticks on 1 KiB pure WAL.

## Release results

Arm A (`b9bff7ffc6fe4bdc3bbeb6c7ea644be0a6e29970`) and Arm B
(`4d47f59267c7388a181945a5248cba9cde3abf8e`, merged PR #902) used separate
uninstrumented release builds with no source patch. Each cell ran three
interleaved pairs: A/B, B/A, A/B. Percentages compare arithmetic means across
three runs. Latencies are means of run percentiles, not pooled percentiles.

| Cell | A TPS | B TPS | TPS Δ | Paired TPS Δ (%) | Worker ns/op A → B | P99 ms A → B | P99.9 ms A → B |
|---|---:|---:|---:|---|---|---|---|
| C512 256 B T12 | 288,178 | 307,239 | +6.61% | +7.92, +3.67, +8.27 | 3,213 → 3,001 | 3.75 → 3.55 | 5.21 → 4.64 |
| C512 1 KiB T12 | 270,223 | 269,568 | −0.24% | +1.00, +0.10, −1.78 | 3,366 → 3,342 | 4.06 → 4.18 | 5.31 → 5.55 |
| C512 1 KiB T8 | 242,841 | 242,408 | −0.18% | +1.75, −2.34, +0.06 | 3,643 → 3,642 | 4.47 → 4.56 | 5.69 → 6.07 |
| C16 1 KiB T8 | 71,401 | 71,453 | +0.07% | −0.24, −0.33, +0.79 | 8,266 → 8,203 | 0.49 → 0.50 | 0.66 → 0.66 |
| PITR C512 1 KiB T8 | 227,253 | 227,957 | +0.31% | −0.20, +1.13, +0.01 | omitted | 5.48 → 5.49 | 39.41 → 38.53 |

- `c512_256b_t12`: TPS rose 6.61% (3/3 wins, A `[287.5k, 288.9k, 288.1k]` vs B
  `[310.3k, 299.5k, 311.9k]`). P50 fell 6.61% (3/3), P99 fell 5.34% (3/3),
  P99.9 fell 10.96% (3/3), Max fell 3.80% (1/3), `cpu_us/op` fell 4.67% (3/3,
  `38.08 → 36.30`), Worker ns/op fell 6.59% (3/3), Worker CPU fell 0.45% (3/3,
  `92.58% → 92.17%`), `bytes/op` fell 4.71% (3/3, `1,757.49 → 1,674.68`), and
  Peak RSS fell 6.18% (3/3, `511.41 → 479.79 MiB`).
- `c512_1k_t12`: TPS fell 0.24% (2/3 wins), Worker ns/op fell 0.72% (2/3 wins),
  and Worker CPU fell 0.95% (3/3 wins, `90.94% → 90.08%`). P50 fell 0.39% (2/3),
  P99 rose 2.93% (1/3), P99.9 rose 4.43% (0/3), Max rose 11.62% (1/3), and
  `bytes/op` rose 0.78% (0/3, `3,165.78 → 3,190.54`).
- `c512_1k_t8`: TPS fell 0.18% (2/3 wins), Worker ns/op fell 0.03% (2/3 wins),
  P99 rose 1.96% (2/3), P99.9 rose 6.63% (1/3), and `bytes/op` rose 0.93% (0/3,
  `3,354.15 → 3,385.22`).
- `c16_1k`: TPS rose 0.07% (1/3 wins), Worker ns/op fell 0.75% (3/3 wins), P99
  rose 1.64% (0/3), P99.9 rose 0.63% (1/3), and `bytes/op` rose 0.55% (0/3,
  `5,559.99 → 5,590.56`).
- `pitr_c512_1k_512m_t8`: TPS rose 0.31% (2/3 wins), P99 rose 0.31% (1/3),
  P99.9 fell 2.23% (2/3), Max fell 9.61% (3/3, `55.18 → 49.88 ms`), and Peak
  RSS fell 1.64% (2/3, `1,396.26 → 1,373.32 MiB`). Rotation can make PITR worker
  snapshots incomplete, so PITR worker CPU and warmup-inclusive `bytes/op` are
  omitted.

## Diagnostic and `perf` breakdown

One separate bench run per arm and payload at C512 T12, with worker CPU sampling
every 64 loops. Counter snapshots may include drain work outside the throughput
interval. One run per arm cannot establish causality.

| Payload | Arm | Ops | TPS | Worker ns/op | `wall_ns/sampled` (µs) | DATA SQEs (/1k) | Frames/SQE | Syncs (/1k) | Tickets/group | `retire_ns/ticket` | `completion_ns/cqe` |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 KiB | A | 473,701 | 236,783.9 | 3,971.55 | 41.15 | 54,905 (115.91) | 3.0156 | 11,969 (25.27) | 39.5773 | 575.21 | 2,164.80 |
| 1 KiB | B | 488,108 | 243,938.2 | 3,880.90 | 39.82 | 53,894 (110.41) | 3.1573 | 12,146 (24.88) | 40.1867 | 543.16 | 2,132.69 |
| 256 B | A | 519,173 | 259,470.6 | 3,672.86 | 34.68 | 73,585 (141.74) | 1.1815 | 14,345 (27.63) | 36.1919 | 544.52 | 1,599.37 |
| 256 B | B | 520,067 | 259,918.6 | 3,666.53 | 33.53 | 77,558 (149.13) | 1.1650 | 14,582 (28.04) | 35.6650 | 547.93 | 1,462.63 |

Key sampled worker CPU stages (`ns/sampled_loop`, A → B):

| Payload | `digest` | `completion` | `durability` | `wakeup` | `placement` |
|---|---:|---:|---:|---:|---:|
| 1 KiB | 1,948 → 1,784 (−8.40%) | 2,978 → 2,745 (−7.82%) | 3,483 → 3,225 (−7.40%) | 2,289 → 2,145 (−6.28%) | 5,221 → 5,244 (+0.44%) |
| 256 B | 1,853 → 1,635 (−11.78%) | 2,435 → 2,202 (−9.54%) | 3,429 → 3,268 (−4.70%) | 2,142 → 2,071 (−3.33%) | 3,764 → 3,785 (+0.54%) |

Four separate release `perf` runs (`cpu-clock:u`, user-only, excluded from
scoring, zero reported lost samples) profiled `wal-io-worker`. Shares below are
normalized within each run's resolved `wal-io-worker` symbol sum (`7.80% → 7.57%`
on 1 KiB, `7.26% → 7.30%` on 256 B of total process samples):

| Symbol | `c512_1k_t12` (A → B) | `c512_256b_t12` (A → B) |
|---|---|---|
| `TicketProgressRing::update_placed_cell` | 2.18% → 0.00% (−2.18 pp) | 1.65% → 0.00% (−1.65 pp) |
| `TicketProgressRing::retire_prefix` | 1.54% → 0.66% (−0.88 pp) | 1.65% → 1.10% (−0.56 pp) |
| `flush_durable_batch` | 5.90% → 4.23% (−1.67 pp) | 10.88% → 7.12% (−3.76 pp) |
| `parking_lot::RawMutex::unlock_slow` / `WordLock::lock_slow` | 0.90% → 0.26% / 0.26% → 0.00% | 0.55% → 0.55% / — |
| `try_read_progress_ring_*` | 3.08% → 3.30% | 1.93% → 3.70% |
| `push_remote_task` + `transition_to_notified_by_val` | 2.82% → 2.51% | 2.21% → 4.38% |

With `TicketProgressRing` locks eliminated, wakeup overhead
(`push_remote_task` + `transition_to_notified_by_val` at `4.38%` of resolved
`wal-io-worker` user-only samples on 256 B; `wakeup` at `5.66%–6.44%` of
sampled worker CPU) stands out as the next self-contained single-worker target.

## Reproduction, verification, and cleanup

- Z3 highmem 16 highlssd, Xeon Platinum 8481C, CPUs 0–15, kernel
  `7.0.0-1022-gcp`. One Local NVMe `/dev/nvme1n1`, `ext4 rw,noatime`. See
  [host metadata](host-metadata.json).
- V8 parallel packed WAL, W512, P4, writev 16, `v8_header_flags = 1`. Pure WAL
  measured 2 s without warmup, 1 GiB segments. PITR used 2 s warmup, 10 s
  measured, 512 MiB segments and hard links. Arm A SHA
  `b9bff7ffc6fe4bdc3bbeb6c7ea644be0a6e29970`; Arm B SHA
  `4d47f59267c7388a181945a5248cba9cde3abf8e`; no source patch. See
  [plan](plan.json) and [build hashes](builds.json).
- 30 release, 4 diagnostic and 4 perf runs. Retained off-repo archive
  `step3-r7a-ab-z3-results.tar.gz` SHA-256
  `2d935ca043dbc764c571d21465d65b1152a9f69bf877b95bde28715b311d23b4`. All 38/38
  result and metadata pairs, [summary](summary.json) (`complete: true`),
  [remote exit](remote-exit.json) (`failed: false`, `runs_started: 38`),
  [CSV](runs.csv), 4/4 diagnostic runs (`wal_io_stable: true`,
  `clock_errors: 0`, exact 21-stage sums, see [raw counters](diag_counters.json)),
  and 4/4 nonempty perf reports with zero lost samples were verified before
  teardown.
- After verification, Terraform destroyed 5 managed resources and 5/5 `gcloud`
  inventory checks confirmed absence of the VM, boot disk, SSH rule, VPC, and
  subnet.
- **Next step**: proceed to R7b (Wakeup slimming/offloading) and/or R6a-2
  (`groups` scan reduction), alongside single-WAL multi-worker evaluation.
