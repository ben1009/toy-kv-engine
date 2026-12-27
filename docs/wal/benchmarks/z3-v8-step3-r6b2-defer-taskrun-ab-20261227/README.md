# R6b-2 `DEFER_TASKRUN` on one Z3 SSD

**Do not adopt `DEFER_TASKRUN` as default.** In this 38-run A/B comparison built on
`4d950a89` ([PR #900](https://github.com/ben1009/toy-kv-engine/pull/900)), enabling
`TOYKV_WAL_IO_URING_DEFER_TASKRUN=1` (with `IO_LINK` fixed off) reduced
within-worker `finish_task_switch` and total kernel self share on 1 KiB, but did
not deliver consistent release throughput gains. Keep the experimental `worker.rs`
patch off-repo and do not open a code PR for it.

## Release results

A and B used the same uninstrumented release executable built from
`4d950a89055f7e9db841662347996249a665f808` plus the isolated off-repo patch
(SHA-256 `810a2eeffdfb10a6a530e63de72b586f980c552db8263660870baa4085497324`). Only
`TOYKV_WAL_IO_URING_DEFER_TASKRUN` changed from `0` to `1` within each pair;
`IO_LINK` remained off. Each cell ran A/B, B/A, A/B. Percentages compare arithmetic
means across three runs. Latencies are means of run percentiles, not pooled
percentiles.

| Cell | A TPS | B TPS | TPS Δ | Paired TPS Δ (%) | Worker ns/op A → B | P99 ms A → B | P99.9 ms A → B |
|---|---:|---:|---:|---|---|---|---|
| C512 1 KiB T12 | 274,204 | 271,368 | −1.03% | −0.16, −0.78, −2.14 | 3,286 → 3,328 | 4.0261 → 3.8501 | 5.4346 → 5.5677 |
| C512 256 B T12 | 285,157 | 292,167 | +2.46% | +7.09, −0.30, +0.51 | 3,240 → 3,137 | 3.8218 → 3.7607 | 4.9022 → 5.0667 |
| C512 1 KiB T8 | 243,377 | 241,356 | −0.83% | −2.12, −1.38, +1.01 | 3,643 → 3,640 | 4.4349 → 4.5049 | 5.6147 → 5.5358 |
| C16 1 KiB T8 | 69,370 | 69,257 | −0.16% | −0.80, +1.41, −1.06 | 8,330 → 8,132 | 0.5483 → 0.5451 | 0.8663 → 0.8683 |
| PITR C512 1 KiB T8 | 226,301 | 226,570 | +0.12% | +0.99, −1.03, +0.40 | omitted | 5.5731 → 5.5751 | 39.4325 → 40.3925 |

- `c512_1k_t12`: TPS fell 1.03% (0/3 wins) and Worker ns/op rose 1.28% (1/3 wins).
  P99 improved 4.37% (3/3 wins), while P99.9 rose 2.45% (1/3 wins) and Max rose
  10.40% (1/3 wins).
- `c512_256b_t12`: TPS rose 2.46% (2/3 wins), driven by pair 1
  (`288,311.9 → 308,754.8`); pairs 2 and 3 were nearly tied
  (`284,831.0 → 283,970.0` and `282,327.0 → 283,777.6`). Worker ns/op fell 3.15%
  (3/3 wins), P99 fell 1.60% (2/3 wins), P99.9 rose 3.36% (1/3 wins), and
  `bytes/op` fell 3.37% (2/3 wins).
- `c512_1k_t8`: TPS fell 0.83% (1/3 wins), Worker ns/op fell 0.09% (1/3 wins),
  P99 rose 1.58% (1/3 wins), and P99.9 fell 1.41% (2/3 wins).
- `c16_1k`: TPS fell 0.16% (1/3 wins), Worker ns/op fell 2.38% (3/3 wins), P99
  fell 0.58% (2/3 wins), P99.9 rose 0.23% (2/3 wins), and `bytes/op` rose 1.20%
  (0/3 wins, `5,571.22 → 5,638.02`).
- `pitr_c512_1k_512m_t8`: TPS rose 0.12% (2/3 wins), P99 rose 0.04% (1/3 wins),
  P99.9 rose 2.43% (0/3 wins), Max fell 3.49% (2/3 wins, `59.65 → 57.57 ms`), and
  Peak RSS fell 2.25% (3/3 wins, `1,387.95 → 1,356.73 MiB`). Rotation can make PITR
  worker snapshots incomplete, so PITR worker CPU and warmup-inclusive `bytes/op`
  are omitted.

## Diagnostic and `perf` breakdown

One separate bench run per arm and payload at C512 T12, with worker CPU sampling
every 64 loops. `Tickets/sync` uses deltas of packed tickets plus solo deferred
data frames divided by `fsync` SQEs for these single-frame point workloads.
Counter snapshots may include drain work outside the throughput interval. One run
per arm cannot establish causality.

| Payload | Arm | Ops | DATA SQEs/1k | Frames/SQE | Syncs/1k | Tickets/sync | `bytes/op` | Loop iters | `wall_ns/sampled` (µs) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 KiB | A | 475,207 | 116.88 | 2.9922 | 25.20 | 39.7706 | 3,181.39 | 83,124 | 41.50 |
| 1 KiB | B | 483,430 | 105.21 | 3.3093 | 24.84 | 40.3388 | 3,162.49 | 78,374 | 38.57 |
| 256 B | A | 539,351 | 133.56 | 1.2112 | 24.73 | 40.5109 | 1,587.07 | 104,595 | 34.74 |
| 256 B | B | 505,016 | 154.84 | 1.1514 | 26.84 | 37.3257 | 1,746.57 | 112,509 | 34.05 |

Sampled worker CPU shares (`A → B`):

| Payload | `ring_submit` | `cq_reap` | `poll` | `durability` | `retire` | `wakeup` |
|---|---:|---:|---:|---:|---:|---:|
| 1 KiB | 10.38% → 11.61% | 1.23% → 1.39% | 0.48% → 0.60% | 8.71% → 8.02% | 10.38% → 8.65% | 5.94% → 5.11% |
| 256 B | 10.29% → 11.12% | 1.52% → 1.58% | 0.70% → 0.71% | 9.37% → 10.24% | 10.58% → 11.49% | 6.36% → 6.51% |

Four separate release `perf` runs (excluded from throughput scoring, zero reported
lost samples) profiled `wal-io-worker`. Because `perf-worker-self.txt` retains the
process-wide denominator, the resolved `wal-io-worker` symbol sum is only
`8.6%–9.1%` of total process samples; the table below reports both raw share and
share normalized within `wal-io-worker`:

| Payload | Resolved worker raw sum (A → B) | Kernel self raw (A → B) | Kernel self normalized (A → B) | `finish_task_switch.isra.0` raw / normalized (A → B) | `do_syscall_64` raw / normalized (A → B) |
|---|---|---|---|---|---|
| 1 KiB | 9.14% → 8.78% | 2.86% → 2.40% | 31.29% → 27.33% (−3.96 pp) | 0.70% → 0.40% / 7.66% → 4.56% | 0.11% → 0.04% / 1.20% → 0.46% |
| 256 B | 8.69% → 8.61% | 2.53% → 2.46% | 29.11% → 28.57% (−0.54 pp) | 0.43% → 0.42% / 4.95% → 4.88% | 0.06% → 0.13% / 0.69% → 1.51% |

Although `DEFER_TASKRUN` lowered `finish_task_switch` and total kernel share on
1 KiB, `ring_submit` and `poll` shares rose on both payloads, and release
throughput did not improve consistently.

## Reproduction, verification, and cleanup

- Z3 highmem 16 highlssd, Xeon Platinum 8481C, CPUs 0–15, kernel
  `7.0.0-1022-gcp`. One Local NVMe `/dev/nvme1n1`, `ext4 rw,noatime`. See
  [host metadata](host-metadata.json).
- V8 parallel packed WAL, W512, P4, writev 16, `v8_header_flags = 1`. Pure WAL
  measured 2 s without warmup, 1 GiB segments. PITR used 2 s warmup, 10 s
  measured, 512 MiB segments and hard links. See [plan](plan.json) and
  [build hashes](builds.json).
- Experimental off-repo patch details: explicit non-blocking
  `IORING_ENTER_GETEVENTS` (working around `io-uring 0.6.4` ignoring
  `IORING_SQ_TASKRUN`) and checking the wait deadline before pushing
  `PollAdd(eventfd)` to prevent an unsubmitted `PollAdd` from poisoning the V8
  coordinator. Base SHA `4d950a89055f7e9db841662347996249a665f808`; off-repo
  patch SHA-256 `810a2eeffdfb10a6a530e63de72b586f980c552db8263660870baa4085497324`.
- 30 release, 4 diagnostic and 4 perf runs. Retained off-repo archive
  `step3-r6b2-ab-z3-results.tar.gz` SHA-256
  `55b2f6b76f50f3709276dc62db5f4f9648539d07e0e09f856365d50fdfdd5a22`. All 38/38
  result and metadata pairs, [summary](summary.json) (`complete: true`,
  `failed: false`, `runs_started: 38`), [CSV](runs.csv), 4/4 diagnostic runs
  (`wal_io_stable: true`, `clock_errors: 0`, exact 21-stage sums, see
  [raw counters](diag_counters.json)), and 4/4 nonempty perf reports were
  verified before teardown.
- After verification, Terraform destroyed 5 managed resources and 5/5 `gcloud`
  inventory checks confirmed absence of the VM, boot disk, SSH rule, VPC, and
  subnet.
- **Next step**: keep `DEFER_TASKRUN` out of `main` and move on to R7 (Progress
  Ring per-ticket Mutex and Wakeup overhead) or R6a-2 (`groups` scan reduction),
  alongside single-WAL multi-worker evaluation.
