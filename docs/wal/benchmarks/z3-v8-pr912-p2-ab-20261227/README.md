# Combined V8 producer & PITR maintenance A/B on Z3 (#908 vs #910 + #911 + #912)

Stacking [PR #910](https://github.com/ben1009/toy-kv-engine/pull/910) (pinned
reclaimable source cache),
[PR #911](https://github.com/ben1009/toy-kv-engine/pull/911) (P2-1
`InlineOrDetach` eliminating per-op `tokio::spawn`), and
[PR #912](https://github.com/ben1009/toy-kv-engine/pull/912) (P2-2 zero-copy
borrowed point put & lazy `NativeAdmission`) delivered strong throughput and
process CPU gains across every non-oversubscribed workload on one Z3 Local NVMe
SSD, while latency and Peak RSS were mixed across workloads (large reductions
on T12 pure WAL, small Peak RSS increases on C16 and PITR, and slight PITR tail
upticks):

- **`c512_1k_t12` broke 309k mean / 313.1k peak TPS** (+5.98%, 3/3 wins),
  process CPU/op −9.70% (3/3), Worker ns/op −4.78% (3/3, first time under
  3,000 ns/op on 1 KiB at 2,978 ns/op), P99 −8.47% (3/3), and Peak RSS
  −18.69% (3/3).
- **`c512_256b_t12` rose +3.27% (3/3)** to 313,777 TPS mean / 315.7k peak,
  process CPU/op −8.48% (3/3), P99 −9.16% (3/3), P99.9 −13.56% (3/3), and
  **Peak RSS fell −64.51% (3/3)** (`999.45 → 354.70 MiB`, −644.75 MiB).
- **`pitr_c512_1k_512m_t8` (10 s rotating PITR) rose +5.73% (3/3)** to
  269,682 TPS mean / 270.7k peak (+18.3% vs `#906`'s 227,946 TPS in separate
  run [#909](../z3-v8-pr908-p1-ab-20261227/README.md)), process CPU/op −6.53%
  (3/3), and P50 −6.93% (3/3).
- **`c16_1k` rose +3.08% (3/3)** with process CPU/op −9.41% (3/3), P99
  −3.15% (3/3), and Max −21.45% (3/3).
- **`c1024_w512_1k_t12` (`C > W` oversubscribed)** cut Peak RSS −50.34%
  (3/3, `985.43 → 489.37 MiB`), process CPU/op −5.49% (3/3), P99 −1.68%
  (3/3), and P99.9 −4.57% (3/3), while TPS dipped −2.81% (0/3,
  `185,641 → 180,416`) as `tokio-rt-worker` `RawMutex::lock_slow` rose from
  5.94% to 8.87% raw (+2.93 pp). Because `perf_self.json` contains flat
  self-time rows without caller chains and `diag_counters.json` lacks a
  dedicated credit-wait counter, this rise is an unverified inference consistent
  with P3 (Credit Admission decoupling) or another `parking_lot::Mutex` on the
  hot path; a caller-attributed profile is needed to confirm the lock owner.

These combined comparisons cannot separate the individual contributions of
#910, #911, and #912. No production defaults changed in this report PR.

## Release results

Arm A is `#908` at `1feefcb00a0bc50d18ac6b11aad20525fd9930b0`, rebuilt on the
same host as Arm B, `main` at `e103697672f227fe77d669c97d23fff34ebd4f7c`
(stacking #910, #911, and #912). Arithmetic means of three interleaved pairs
(A/B, B/A, A/B) from [runs.csv](runs.csv). Percentages compare arithmetic means;
paired changes follow execution rounds. Latencies are means of run
percentiles, not pooled percentiles.

| Workload | A TPS (`#908`) | B TPS (`#910–#912`) | Change (B wins) | Paired Δ (%) | Process µs/op A → B | Worker ns/op A → B |
|---|---:|---:|---|---|---|---:|
| C512 1 KiB T12 | 292,144 | 309,614 | +5.98% (3/3) | +5.76, +7.49, +4.70 | 38.87 → 35.10 (−9.70%) | 3,127 → 2,978 (−4.78%) |
| C512 256 B T12 | 303,841 | 313,777 | +3.27% (3/3) | +1.33, +4.42, +4.09 | 35.74 → 32.71 (−8.48%) | 3,020 → 2,932 (−2.93%) |
| C1024 W512 1 KiB T12 | 185,641 | 180,416 | −2.81% (0/3) | −5.74, −0.30, −2.37 | 51.97 → 49.11 (−5.49%) | 4,679 → 4,723 (+0.95%) |
| C16 1 KiB T8 | 72,578 | 74,811 | +3.08% (3/3) | +2.09, +3.78, +3.38 | 40.68 → 36.85 (−9.41%) | 7,933 → 7,749 (−2.31%) |
| PITR C512 1 KiB T8 | 255,071 | 269,682 | +5.73% (3/3) | +5.18, +5.01, +7.01 | 39.30 → 36.74 (−6.53%) | omitted |

Per-round throughput (TPS):
- `c512_1k_t12`: A `[290,517.3, 291,301.3, 294,614.2]` vs B `[307,240.0, 313,128.3, 308,474.5]`.
- `c512_256b_t12`: A `[305,841.0, 302,368.3, 303,312.3]` vs B `[309,899.9, 315,719.4, 315,711.2]`.
- `pitr_c512_1k_512m_t8`: A `[256,139.1, 256,063.7, 253,008.7]` vs B `[269,415.4, 268,881.7, 270,747.4]`.

All six PITR worker snapshots were incomplete across segment rotation, so PITR
worker CPU and warmup-inclusive `bytes/op` are omitted. For non-PITR workloads,
`worker_cpu_ns_per_op` divides the runner's `0.25–1.85 s` `Popen`-relative
thread CPU sample by the run's 2 s measured TPS, so the numerator and
denominator cover different intervals and are directional rather than strictly
aligned per-op costs.

## Latency and peak RSS (`wait4 ru_maxrss`, MiB)

| Workload | P50 ms A → B | P99 ms A → B | P99.9 ms A → B | Max ms A → B | Peak RSS MiB A → B (B wins) | `#906` ref RSS (`#909`) |
|---|---|---|---|---|---|---:|
| C512 1 KiB T12 | 1.720 → 1.639 (−4.67%) | 2.915 → 2.668 (−8.47%) | 3.535 → 3.652 (+3.33%) | 5.085 → 5.242 (+3.08%) | 994.59 → 808.70 (−18.69%, 3/3) | 726.18 |
| C512 256 B T12 | 1.640 → 1.609 (−1.86%) | 3.164 → 2.875 (−9.16%) | 4.063 → 3.512 (−13.56%) | 5.214 → 4.332 (−16.91%) | 999.45 → 354.70 (−64.51%, 3/3) | 474.24 |
| C1024 W512 1 KiB T12 | 5.426 → 5.606 (+3.32%) | 7.622 → 7.494 (−1.68%) | 8.992 → 8.581 (−4.57%) | 10.805 → 10.040 (−7.08%) | 985.43 → 489.37 (−50.34%, 3/3) | 633.59 |
| C16 1 KiB T8 | 0.195 → 0.188 (−3.19%) | 0.489 → 0.474 (−3.15%) | 0.673 → 0.659 (−2.09%) | 1.107 → 0.870 (−21.45%) | 209.62 → 214.67 (+2.41%, 0/3) | 207.89 |
| PITR C512 1 KiB T8 | 1.847 → 1.719 (−6.93%) | 4.322 → 4.372 (+1.16%) | 39.742 → 41.534 (+4.51%) | 53.910 → 64.504 (+19.65%) | 1,482.61 → 1,529.22 (+3.14%, 0/3) | 1,413.46 |

The `#906` RSS column is a separate-run reference from
[#909](../z3-v8-pr908-p1-ab-20261227/README.md), not a paired measurement in
this run. Removing per-op `tokio::spawn` and short-lived heap allocations
eliminated the T12 peak RSS spike seen on `#908`, bringing both `c512_256b_t12`
and `c1024_w512_1k_t12` well below `#906`'s reference values.

Other release means (A → B):
- `bytes/op`: C512 1 KiB `3,136.47 → 3,127.01` (−0.30%, 2/3), C512 256 B `1,659.14 → 1,692.57` (+2.01%, 0/3), C1024 `3,518.05 → 3,596.15` (+2.22%, 0/3), C16 `5,421.24 → 5,347.86` (−1.35%, 3/3).
- Whole-run `dev_bw_mib_s` / `dev_avg_qd`: C512 1 KiB `699.02 → 707.79` / `1.19 → 1.14`; C512 256 B `385.80 → 409.23` / `1.14 → 1.21`; C1024 `526.68 → 515.18` / `1.24 → 1.24`; C16 `347.83 → 353.15` / `1.25 → 1.28`; PITR `934.63 → 989.22` / `4.60 → 4.70`.
- Mean `tokio_worker_cpu_sum_pct`: C512 1 KiB `901.33% → 846.79%`, C512 256 B `889.69% → 825.57%`, C1024 `763.06% → 684.50%`, C16 `167.10% → 141.92%`, PITR `727.77% → 710.82%` (incomplete due to rotation).

## Diagnostic and `perf` breakdown

One [bench diagnostic](diag_counters.json) per arm and concurrency at 1 KiB
T12, with worker CPU sampling every 64 loops. Counter snapshots may include
drain work outside the throughput interval. One run per arm cannot establish
causality.

| Metric | C512 A → B | C1024 A → B |
|---|---|---|
| Diag TPS | 252,348 → 261,066 (+3.45%) | 158,570 → 159,376 (+0.51%) |
| Process µs/op | 42.94 → 39.59 (−7.82%) | 58.32 → 54.97 (−5.74%) |
| Worker ns/op | 3,750.77 → 3,602.54 (−3.95%) | 5,695.90 → 5,667.73 (−0.49%) |
| Peak RSS (MiB) | 735.57 → 689.33 (−6.29%) | 771.16 → 438.64 (−43.12%) |
| Frames / DATA SQE | 3.366 → 3.515 (+4.45%) | 1.800 → 1.819 (+1.08%) |
| Tickets / group | 45.119 → 44.959 (−0.35%) | 22.942 → 22.428 (−2.24%) |
| `fsync_sqe_count` | 11,190 → 11,618 (+3.82%) | 13,830 → 14,219 (+2.81%) |
| `inflight_tickets_mean` | 108.14 → 108.88 | 65.40 → 65.14 |
| `completion_ns_per_cqe` | 2,106.91 → 2,140.46 (+1.59%) | 1,632.95 → 1,579.70 (−3.26%) |
| `retire_ns_per_ticket` | 537.42 → 540.12 (+0.50%) | 601.83 → 591.28 (−1.75%) |

[Whole-process perf](perf_self.json) retains the top 150 self rows per run
(397 Hz `cpu-clock:u`, 1.4 s capture window, one run per arm per cell, zero
reported lost samples). Selected `tokio-rt-worker` raw self percentages
(`A=80.95% → B=78.93%` on C512; `A=80.75% → B=78.28%` on C1024):

| Symbol (`tokio-rt-worker`) | C512 A → B (raw) | C1024 A → B (raw) |
|---|---:|---:|
| `bind_inner` (Tokio task bind) | 1.51% → 0.00% | 1.29% → 0.00% |
| `ShardedList` (Tokio task list) | 0.60% → 0.00% | 0.43% → 0.00% |
| `spawn` | 0.33% → 0.00% | 0.09% → 0.00% |
| `pitr_maintenance` | 1.34% → 0.04% | 0.75% → 0.03% |
| `malloc` + `realloc` | 4.05% → 3.57% | 3.18% → 2.92% |
| `cfree` | 0.95% → 1.18% | 0.92% → 0.79% |
| `RawMutex::lock_slow` | 3.81% → 4.51% | 5.94% → 8.87% |
| `write_v8_point_direct_tokio` | 1.59% → 0.02% | 1.24% → 0.00% |
| `InlineOrDetach` (inlined frame) | 0.00% → 2.51% | 0.00% → 1.98% |

On `wal-io-worker` (raw self sum `6.91% → 7.44%` on C512; `8.79% → 8.66%` on
C1024), `push_remote_task` fell `0.19% → 0.07%` (C512) and `0.17% → 0.09%`
(C1024), and `transition_to_notified_by_val` fell `0.10% → 0.07%` (C512) and
`0.34% → 0.03%` (C1024).

## Reproduction, verification, and cleanup

- Z3 highmem 16 highlssd, Xeon Platinum 8481C, CPUs 0–15, kernel
  `7.0.0-1022-gcp`. One Local NVMe `/dev/nvme1n1`, `ext4 rw,noatime`. See
  [host metadata](host-metadata.json).
- V8 parallel packed WAL, W512, P4, writev 16, `v8_header_flags = 1`. Pure WAL
  measured 2 s without warmup, 1 GiB segments. PITR used 2 s warmup, 10 s
  measured, 512 MiB segments and hard links. Arm A SHA
  `1feefcb00a0bc50d18ac6b11aad20525fd9930b0`; Arm B SHA
  `e103697672f227fe77d669c97d23fff34ebd4f7c`; no source patch. See
  [plan](plan.json), [build hashes](builds.json), and
  [runner](run_p2_ab_z3.py).
- 30 release, 4 diagnostic, and 4 perf runs completed on the first pass with
  zero retries. Retained off-repo archive `p2-ab-z3-results.tar.gz` SHA-256
  `bd3822d1199a120da1b350187d1c87fcf7c2edbd776a8bf41fcf8e645d519602`. All 38/38
  result and metadata pairs, [summary](summary.json) (`complete: true`),
  [remote exit](remote-exit.json) (`failed: false`, `runs_started: 38`),
  [CSV](runs.csv), 4/4 diagnostic runs (`wal_io_stable: true`,
  `clock_errors: 0`, exact 21-stage sums, see [raw counters](diag_counters.json)),
  and 4/4 non-empty perf reports (`perf_ok: true`, zero lost samples) were
  verified before teardown.
- After verification, Terraform destroyed 5 managed resources and 5/5 `gcloud`
  inventory checks confirmed absence of the VM, boot disk, SSH rule, VPC, and
  subnet.
- **Next step**: evaluate **P3 (Credit Admission decoupling)** alongside a
  caller-attributed profile to confirm the owner of the `C1024/W512`
  `RawMutex::lock_slow` rise (8.87% raw / 11.33% normalized within
  `tokio-rt-worker`), and check whether `DeferredBatchPublish` single-entry
  `Vec` removal is worthwhile.
