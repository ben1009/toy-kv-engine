# RFC 041 Z3 4L+2W Adaptive H4 Five-Arm Decoupled A/B on c4-standard-16-lssd (2026-12-30)

Follow-up Z3 verification for #963 (`feat(wal): add per-lane adaptive gating for H4 micro-batching and coalescing`), decoupling adaptive L1/L2 placement holding (`C`) and adaptive L3 worker coalescing (`D`) against off (`A`), static H4 (`B`), and combined adaptive (`E`) on fixed `4L_2W`.

**Verdict: Keep production defaults unchanged.**
- **Low-concurrency throughput protection PASSES** (target: `<= 3%` TPS regression vs `A`): `E` vs `A` is `-2.32%` at `C=1` and `+2.08%` at `C=16` (compared with static `B` at `-53.16%` and `-37.71%`). Note that `E` at `C=1` had a `+29.77%` paired-median P99 increase (round 4 reached `0.802 ms`), so low-concurrency tail latency still requires re-verification in the next A/B.
- **High-concurrency gain retention FAILS** (target: `>= 90%` of static `B`'s incremental TPS gain over `A`): `E` retains only `13.6% (per-round: 12.7%, 12.1%, 14.6%, 18.8%)` at `C=128` and `3.4% (per-round: 2.3%, 7.6%, 1.9%, 4.5%)` at `C=1024`.

## Build & Harness Provenance

- Base commit: `316ffbb70703e9d488b302640cdfc8bcf90a48bd` (post-#963 `main`)
- Harness-only patch: [`write-perf-lane-dirs.patch`](write-perf-lane-dirs.patch) (4 lines in `kv-engine/src/bin/write-perf.rs` adding `--wal-v8-lane-dirs`; **zero** engine/WAL source changes)
  - Canonical patch SHA-256: `5f9a260bc6ed08ef772e82e3abb42b0e9f9f00c01eb26faf9ce4a46c0fd75f7a`
- Binary: `write-perf` (`cargo build --locked --release --no-default-features --bin write-perf`)
  - Binary SHA-256: `b4cc42a54680e7375643796910f293d1e072f165e93ffbb4eca771a9b33e4af3`
  - Toolchain: `rustc 1.102.0-nightly (75a3786af 2026-11-30)`
- Archive checksum: `z3-adaptive-h4-ab.tgz` SHA-256 `efb023edf7e3806c0c04dc0fad4ede654a34d815c9344afad67602e7b6ef3985` (80/80 validated locally before teardown)
- Runner: [`run_adaptive_h4_ab.py`](run_adaptive_h4_ab.py), SSD splitter: [`split_ssds.sh`](split_ssds.sh)

## Environment & Device Baseline

- Host: `c4-standard-16-lssd` in `us-central1-a` (16 vCPUs, kernel `7.0.0-1022-gcp`, `ext4 rw,noatime`)
- Dual independent NVMe Local SSDs (even lanes on `ssd0`, odd lanes on `ssd1`):
  - `ssd0` (`/dev/nvme0n1`, `st_dev=66310`): `fio` `bs=16k numjobs=4 direct=1 fdatasync=1 sync` -> `182.0 MiB/s`, `11,648.3 IOPS`, write clat mean `95.37 µs` (p99 `342.02 µs`), `fdatasync` mean `246.85 µs` (p99 `440.32 µs`)
  - `ssd1` (`/dev/nvme1n1`, `st_dev=66309`): `185.37 MiB/s`, `11,863.4 IOPS`, write clat mean `99.22 µs` (p99 `362.5 µs`), `fdatasync` mean `236.91 µs` (p99 `423.94 µs`)
- Hardware scope: this `c4-standard-16-lssd` host matches the ~215k TPS / ~240 µs `fdatasync` regime of #962 rather than earlier ~415k TPS captures. All comparisons below are strictly same-host counterbalanced pairs.
- Sampling methodology (estimated per-op rates): `Worker CPU (µs/op)`, `B/op`, and `IOPS/op` are **estimates** computed by dividing each mid-run `/proc` + `/proc/diskstats` sampling-window rate (`sample_dt_s ≈ 1.0 s` inside `2 s` runs) by the full-run `ops_per_sec` reported by `write-perf`. Runs used `--warmup-secs 0` (no warmup window), so mid-window instantaneous rates and full-run averages are not strictly identical.
- Common workload flags: `--bench wal_async_point --pitr --pitr-format v8 --wal --wal-io-mode parallel --compaction none --memtable-limit 8 --value-size 1024 --tokio-threads 10 --warmup-secs 0 --measurement-secs 2`, `lanes=4`, `workers=2`, `W_total=1024` (`256`/lane), `P_total=4`, `v8_header_flags=3` (`PACKED_DATA | MULTI_LANE`), `v8_data_backend="worker"`.
- Counterbalanced round orders (all 4 suites): `r1=(A,B,C,D,E)`, `r2=(B,D,A,E,C)`, `r3=(E,C,D,B,A)`, `r4=(D,E,B,A,C)`.

## Arms

| Arm | Label | Placement Hold (`MIN_TICKETS / MAX_WAIT_US / ADAPTIVE_MIN_INFLIGHT`) | L3 Coalesce (`COALESCING / WORKER_COALESCE_US / ADAPTIVE_MIN_INFLIGHT`) |
| --- | --- | --- | --- |
| A | `4L_2W_off` | off | Short (default) |
| B | `4L_2W_static` | `6 / 100 / 0` (always) | `point-target20 / 200 / 0` (always) |
| C | `4L_2W_adapt_place` | `6 / 100 / 16` | Short (default) |
| D | `4L_2W_adapt_coal` | off | `point-target20 / 200 / 16` |
| E | `4L_2W_adapt_both` | `6 / 100 / 16` | `point-target20 / 200 / 16` |

## Results Summary (Means Across 4 Rounds; Median Also Shown for TPS)

> `Worker CPU (µs/op)`, `B/op`, and `IOPS/op` are mid-run window rates divided by full-run `ops_per_sec` (estimated, `--warmup-secs 0`).

### `c1` (`C=1`, `latency_sample_every=1`, `target_sst_size=2 GiB`)

| Arm | Label | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | `4L_2W_off` | 4 | 6,358.0 | 6,360.6 | 74.428 | 42.1865 | 0.147 | 0.347 | 0.909 | 17,199.0 | 2.1660 | 40.8 | 22.7 / 15.0 |
| B | `4L_2W_static` | 4 | 2,947.5 | 2,969.7 | 81.058 | 48.8045 | 0.326 | 0.805 | 1.270 | 16,870.5 | 2.1368 | 34.7 | 11.1 / 11.4 |
| C | `4L_2W_adapt_place` | 4 | 6,349.0 | 6,365.9 | 74.281 | 41.4974 | 0.147 | 0.389 | 0.922 | 17,145.9 | 2.1506 | 41.1 | 17.8 / 17.5 |
| D | `4L_2W_adapt_coal` | 4 | 6,444.8 | 6,467.2 | 73.600 | 39.3051 | 0.147 | 0.360 | 0.687 | 17,125.6 | 2.1575 | 41.1 | 19.2 / 18.2 |
| E | `4L_2W_adapt_both` | 4 | 6,239.1 | 6,287.3 | 74.177 | 42.6201 | 0.149 | 0.512 | 0.994 | 17,077.3 | 2.1472 | 40.7 | 18.0 / 18.4 |

### `c16` (`C=16`, `latency_sample_every=1`, `target_sst_size=2 GiB`)

| Arm | Label | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | `4L_2W_off` | 4 | 67,831.7 | 67,408.6 | 34.323 | 14.1425 | 0.199 | 0.929 | 2.141 | 8,316.1 | 1.0256 | 153.9 | 50.9 / 67.7 |
| B | `4L_2W_static` | 4 | 42,276.3 | 42,230.9 | 29.453 | 13.3852 | 0.358 | 0.766 | 1.380 | 5,357.2 | 0.5090 | 108.0 | 24.7 / 23.1 |
| C | `4L_2W_adapt_place` | 4 | 68,084.8 | 68,125.5 | 34.400 | 14.4580 | 0.200 | 0.851 | 2.043 | 8,557.2 | 1.0554 | 156.0 | 57.6 / 60.9 |
| D | `4L_2W_adapt_coal` | 4 | 68,406.5 | 68,451.0 | 34.448 | 14.7518 | 0.200 | 0.804 | 1.935 | 8,674.7 | 1.0692 | 155.8 | 61.5 / 60.5 |
| E | `4L_2W_adapt_both` | 4 | 68,926.8 | 68,800.5 | 34.309 | 14.6822 | 0.199 | 0.790 | 1.955 | 8,564.6 | 1.0566 | 157.2 | 60.2 / 59.1 |

### `c128` (`C=128`, `latency_sample_every=10`, `target_sst_size=4 GiB`)

| Arm | Label | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | `4L_2W_off` | 4 | 136,682.4 | 136,957.5 | 30.307 | 5.7811 | 0.538 | 3.722 | 7.425 | 5,124.6 | 0.5317 | 282.4 | 61.5 / 71.3 |
| B | `4L_2W_static` | 4 | 193,765.4 | 193,833.5 | 30.122 | 5.5490 | 0.526 | 2.584 | 3.447 | 3,611.6 | 0.2404 | 386.7 | 44.2 / 59.0 |
| C | `4L_2W_adapt_place` | 4 | 140,436.5 | 140,219.6 | 29.508 | 5.6802 | 0.523 | 3.683 | 5.082 | 4,992.7 | 0.4993 | 288.6 | 73.3 / 64.9 |
| D | `4L_2W_adapt_coal` | 4 | 143,755.7 | 143,775.9 | 29.922 | 5.5835 | 0.543 | 3.643 | 5.163 | 4,880.5 | 0.4982 | 295.1 | 71.2 / 67.9 |
| E | `4L_2W_adapt_both` | 4 | 145,009.3 | 145,127.2 | 29.869 | 5.6033 | 0.542 | 3.642 | 5.125 | 4,836.4 | 0.4744 | 298.2 | 68.0 / 69.6 |

### `c1024` (`C=1024`, `latency_sample_every=10`, `target_sst_size=4 GiB`)

| Arm | Label | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | `4L_2W_off` | 4 | 154,876.2 | 155,351.0 | 33.925 | 4.8541 | 6.817 | 11.657 | 12.660 | 4,537.4 | 0.4671 | 326.2 | 93.2 / 91.6 |
| B | `4L_2W_static` | 4 | 214,671.3 | 214,652.9 | 31.242 | 4.4278 | 4.895 | 9.987 | 11.205 | 3,272.1 | 0.1958 | 435.0 | 81.4 / 77.8 |
| C | `4L_2W_adapt_place` | 4 | 158,307.5 | 158,179.0 | 33.849 | 4.8104 | 6.600 | 11.390 | 13.607 | 4,432.6 | 0.4148 | 332.8 | 93.8 / 92.5 |
| D | `4L_2W_adapt_coal` | 4 | 153,541.1 | 153,647.1 | 34.902 | 4.9450 | 6.902 | 11.508 | 13.592 | 4,576.4 | 0.4806 | 324.2 | 93.6 / 91.9 |
| E | `4L_2W_adapt_both` | 4 | 157,352.4 | 157,467.4 | 34.200 | 4.8576 | 6.717 | 11.643 | 12.579 | 4,462.2 | 0.4261 | 331.3 | 93.9 / 92.0 |

## Paired Median Deltas vs `A` (`4L_2W_off`)

| Suite | Comparison | TPS (wins) | Proc CPU | Worker CPU | B/op | IOPS/op | P99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `c1` | `B` vs `A` | `-53.16%` (0/4) | `+9.94%` | `+15.52%` | `-2.30%` | `-0.86%` | `+123.65%` |
| `c1` | `C` vs `A` | `+1.06%` (3/4) | `-0.28%` | `-1.35%` | `-0.42%` | `-0.81%` | `+5.73%` |
| `c1` | `D` vs `A` | `+1.04%` (2/4) | `-0.62%` | `-6.89%` | `-0.94%` | `-1.37%` | `+0.87%` |
| `c1` | `E` vs `A` | `-2.32%` (1/4) | `+0.18%` | `+4.10%` | `-1.16%` | `-0.49%` | `+29.77%` |
| `c16` | `B` vs `A` | `-37.71%` (0/4) | `-13.87%` | `-4.77%` | `-35.43%` | `-50.36%` | `-15.51%` |
| `c16` | `C` vs `A` | `+0.11%` (2/4) | `+0.31%` | `+1.51%` | `+3.35%` | `+3.40%` | `-4.65%` |
| `c16` | `D` vs `A` | `+1.42%` (3/4) | `+0.46%` | `+4.70%` | `+3.93%` | `+3.90%` | `-20.69%` |
| `c16` | `E` vs `A` | `+2.08%` (2/4) | `+0.05%` | `+3.41%` | `+3.70%` | `+3.58%` | `-16.41%` |
| `c128` | `B` vs `A` | `+41.49%` (4/4) | `-0.38%` | `-4.13%` | `-29.49%` | `-54.86%` | `-31.18%` |
| `c128` | `C` vs `A` | `+2.78%` (4/4) | `-2.61%` | `-1.50%` | `-2.69%` | `-6.16%` | `-1.50%` |
| `c128` | `D` vs `A` | `+5.05%` (4/4) | `-1.49%` | `-3.62%` | `-4.94%` | `-6.84%` | `-3.25%` |
| `c128` | `E` vs `A` | `+5.64%` (4/4) | `-2.13%` | `-3.12%` | `-5.45%` | `-10.61%` | `-0.71%` |
| `c1024` | `B` vs `A` | `+38.17%` (4/4) | `-7.40%` | `-9.06%` | `-27.65%` | `-57.96%` | `-15.21%` |
| `c1024` | `C` vs `A` | `+1.67%` (4/4) | `-0.34%` | `-0.98%` | `-1.67%` | `-10.64%` | `-2.82%` |
| `c1024` | `D` vs `A` | `-0.65%` (1/4) | `+2.56%` | `+1.54%` | `+0.66%` | `+2.72%` | `-1.65%` |
| `c1024` | `E` vs `A` | `+1.27%` (4/4) | `+1.51%` | `-0.63%` | `-1.37%` | `-8.09%` | `-0.55%` |

## Retention of Static H4 (`B`) Gain Over `A`

| Suite | `E` Retention `(E - A) / (B - A)` | Gate | Status |
| --- | --- | --- | --- |
| `c128` | 13.6% (per-round: 12.7%, 12.1%, 14.6%, 18.8%) | `>= 90%` | FAIL |
| `c1024` | 3.4% (per-round: 2.3%, 7.6%, 1.9%, 4.5%) | `>= 90%` | FAIL |

## Low-Concurrency Protection vs `A`

| Suite | `E` vs `A` TPS | TPS Gate | Status | `E` vs `A` P99 (paired median) |
| --- | ---: | --- | --- | ---: |
| `c1` | `-2.32%` | `>= -3.00%` | PASS (TPS) | `+29.77%` (round 4: `0.802 ms`; re-verify) |
| `c16` | `+2.08%` | `>= -3.00%` | PASS (TPS) | `-16.41%` |

## Root-Cause Analysis

1. **High-confidence hypothesis from code inspection (`kv-engine/src/wal/v8/leader.rs`, `poll_deferred_data_groups`, lines 16891–16895):**
   Adaptive Placement Hold checks `lane_inflight >= min_inflight && more_admitted_for_placement`, where `more_admitted_for_placement` requires `admitted_ticket_end > head_ticket + contiguous`. Because the gap between ticket admission and lock-free `SegQueue::push` is only a few microseconds, `more_admitted_for_placement` may rapidly flip `false` whenever the currently admitted tickets have landed in the queue, releasing small fragmented frames immediately instead of holding up to `100 µs` for subsequent Tokio arrivals (unlike static `B`, which ignores `more_admitted_for_placement` and packs `B/op` down from `4,537` to `3,272` at `C=1024` and `5,125` to `3,612` at `C=128`). Because this uninstrumented capture did not record per-condition rejection counts, how much of the loss came from `more_admitted_for_placement` versus `lane_inflight < 16` remains a hypothesis to verify in the next single-variable A/B with dedicated placement-gate diagnostics.
2. **Decoupled L3 coalescing observation (`D`):**
   Without L1/L2 placement packing, adaptive L3 worker coalescing alone (`D`) improves `C=128` by `+5.05%` (where SSDs are ~68% utilized) and regresses slightly (`-0.65%`) at `C=1024` (where SSDs are ~93% utilized by fragmented `4,576 B/op` writes), consistent with #955/#956.
3. **Hypothesis to test next:**
   Confirm in a follow-up A/B whether dropping `more_admitted_for_placement` from the adaptive placement hold condition (gating placement hold solely on `lane_inflight >= min_inflight`) restores `>= 90%` of static `B`'s gain at `C=128` and `C=1024` while keeping `C=1` and `C=16` within `<= 3%` of `A`. Also check whether `lane_inflight` dips below `16` during steady bursts under `P_TOTAL=4`.
