# RFC 041 Z3 4L+2W Symmetric Dual-SSD Adaptive H4 Curve Sweep on c4-standard-16-lssd (2026-12-30)

Same-host symmetric dual-SSD curve sweep across **6 arms × 7 concurrency levels** (`C1, C16, C32, C64, C128, C512, C1024`), fixed `4L_2W`, **168 uninstrumented Release runs** (4 counterbalanced rounds) plus **35 separate `bench` diagnostic runs** recording `wal_pipeline.v8_placement_gate_diagnostics`. **Zero Rust engine/WAL source changes** from `main` (`89fd9439`).

**Verdict: Keep production defaults unchanged pending review of the threshold trade-off below.**
- **`c1` paired-median TPS vs `A`:** `B` -52.74% (0/4), `C` -1.62% (2/4), `D` -0.27% (2/4), `E` +0.26% (2/4), `F` +2.51% (3/4)
- **`c16` paired-median TPS vs `A`:** `B` -35.88% (0/4), `C` +2.04% (3/4), `D` -12.19% (0/4), `E` -6.78% (0/4), `F` -23.68% (0/4)
- **`c32` paired-median TPS vs `A`:** `B` -20.47% (0/4), `C` +2.21% (4/4), `D` -8.43% (0/4), `E` +4.47% (4/4), `F` -12.88% (0/4)
- **`c128` paired-median TPS vs `A`:** `B` +39.69% (4/4), `C` +10.32% (4/4), `D` +21.47% (4/4), `E` +16.45% (4/4), `F` +27.84% (4/4)
- **`c1024` paired-median TPS vs `A`:** `B` +35.84% (4/4), `C` +23.68% (4/4), `D` +30.65% (4/4), `E` +28.15% (4/4), `F` +34.54% (4/4)

## Build & Harness Provenance

- Source commit (`main`, post-#966): `89fd9439dcff841092034c9cfa1f86dfb85a3a26` (zero engine/WAL edits; harness patch only)
- Harness-only patch: [`write-perf-lane-dirs.patch`](write-perf-lane-dirs.patch) (canonical `git diff --no-ext-diff --no-textconv --full-index --binary` SHA-256 `722c630daef2580bc45e192d37642efd97871ec64b776dd6471dd130b4702cd1`)
- Compiler: `rustc 1.102.0-nightly (75a3786af 2026-11-30)`
- `release_main` (all 168 formal runs across Arms `A`–`F`): `--no-default-features`, binary SHA-256 `9210eb89442588e8f4ac5515a8f5cbb0f004df6a0a40e6860dbe040ea4558d12`
- `bench_main` (35 separate diagnostic runs only, `TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS=0`): `--no-default-features --features bench`, binary SHA-256 `68d04d553c56f2c869b7cfd41f3e1bde1ca6a399eb079e7349ee420d46d4c7b0`
- Archive checksum: `z3-curve-sweep.tgz` SHA-256 `7dde684ae7eaec4cac4663598a6ad9fb00368834c71045ae36f62171c2236314` (203/203 verified, `complete=true`, `failed=false`, all 35 diagnostic closures verified)
- Runner: [`run_curve_sweep.py`](run_curve_sweep.py), SSD splitter: [`split_ssds.sh`](split_ssds.sh)

## Environment & Verified Symmetric Dual-SSD Baseline

- Host: `c4-standard-16-lssd` in `us-central1-a` (16 vCPUs, kernel `7.0.0-1022-gcp`, `ext4 rw,noatime`)
- `ssd0` (`/dev/nvme0n1`, `st_dev=66309`): `183.55 MiB/s`, `11747.1 IOPS`, write clat mean `106.79 µs` (p99 `407.55 µs`), `fdatasync` mean **`232.54 µs`** (p99 `440.32 µs`)
- `ssd1` (`/dev/nvme1n1`, `st_dev=66310`): `186.99 MiB/s`, `11967.6 IOPS`, write clat mean `100.96 µs` (p99 `346.11 µs`), `fdatasync` mean **`232.11 µs`** (p99 `501.76 µs`)
- Upfront `fio` symmetry gate (`bs=16k numjobs=4 direct=1 fdatasync=1 sync runtime=5s`): `bw_diff_ratio = 0.0184` (**1.84%**, limit `<= 20%`), `fsync_diff_ratio = 0.0018` (**0.18%**, limit `<= 25%`), `symmetric = true`
- Sampling methodology (estimated per-op rates): `Worker CPU (µs/op)`, `B/op`, and `IOPS/op` are **estimates** computed by dividing each mid-run `/proc` + `/proc/diskstats` sampling-window rate (`sample_dt_s ≈ 1.0 s` inside `2 s` runs) by the full-run `ops_per_sec` reported by `write-perf`. Runs used `--warmup-secs 0` (no warmup window).
- Common workload flags: `--bench wal_async_point --pitr --pitr-format v8 --wal --wal-io-mode parallel --compaction none --memtable-limit 8 --value-size 1024 --tokio-threads 10 --warmup-secs 0 --measurement-secs 2`, `lanes=4`, `workers=2`, `W_total=1024` (`256`/lane), `P_total=4`, `v8_header_flags=3` (`PACKED_DATA | MULTI_LANE`), `v8_data_backend="worker"`.
- Counterbalanced round orders (all 7 suites): `r1=(A,B,C,D,E,F)`, `r2=(F,D,B,E,A,C)`, `r3=(C,E,A,F,B,D)`, `r4=(D,A,F,C,E,B)`.
- Outlier disclosure (rounds `>10%` below the median of the other 3 rounds; paired-median comparisons stay anchored to the non-outlier rounds): `c1_4l_2w_p8_c16_r2_E` (5,335.4 TPS, P99=0.444 ms vs other-3 median 6,244.9 TPS, `-14.6%`); `c16_4l_2w_p16_c16_r4_C` (49,789.6 TPS, P99=1.772 ms vs other-3 median 67,828.0 TPS, `-26.6%`); `c16_4l_2w_p8_c16_r4_E` (53,936.5 TPS, P99=0.878 ms vs other-3 median 60,661.4 TPS, `-11.1%`); `c32_4l_2w_static_r4_B` (50,657.2 TPS, P99=3.552 ms vs other-3 median 73,725.1 TPS, `-31.3%`); `c64_4l_2w_static_r2_B` (91,683.1 TPS, P99=5.099 ms vs other-3 median 128,859.2 TPS, `-28.9%`); `c64_4l_2w_p8_c16_r2_E` (107,875.0 TPS, P99=3.413 ms vs other-3 median 136,877.2 TPS, `-21.2%`); `c64_4l_2w_p4_c8_r3_F` (67,663.2 TPS, P99=6.996 ms vs other-3 median 134,391.5 TPS, `-49.7%`); `c1024_4l_2w_p8_c16_r4_E` (155,734.1 TPS, P99=39.634 ms vs other-3 median 199,107.8 TPS, `-21.8%`).

## Arms

| Arm | Label | Placement Hold (`MIN_TICKETS / MAX_WAIT_US / ADAPTIVE_MIN_INFLIGHT`) | L3 Coalesce (`COALESCING / WORKER_COALESCE_US / ADAPTIVE_MIN_INFLIGHT`) |
| --- | --- | --- | --- |
| A | `4L_2W_off` | off | Short (default) |
| B | `4L_2W_static` | `6 / 100 / 0` (always) | `point-target20 / 200 / 0` (always) |
| C | `4L_2W_p16_c16` | `6 / 100 / 16` | `point-target20 / 200 / 16` |
| D | `4L_2W_p8_c8` | `6 / 100 / 8` | `point-target20 / 200 / 8` |
| E | `4L_2W_p8_c16` | `6 / 100 / 8` | `point-target20 / 200 / 16` |
| F | `4L_2W_p4_c8` | `6 / 100 / 4` | `point-target20 / 200 / 8` |

## Curve Summary: Paired Median Deltas vs `A` (`4L_2W_off`)

### Paired Median TPS % vs `A` (wins out of 4)

| Suite | `B` (`static`) | `C` (`p16_c16`) | `D` (`p8_c8`) | `E` (`p8_c16`) | `F` (`p4_c8`) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `c1` (C=1) | `-52.74%` (0/4) | `-1.62%` (2/4) | `-0.27%` (2/4) | `+0.26%` (2/4) | `+2.51%` (3/4) |
| `c16` (C=16) | `-35.88%` (0/4) | `+2.04%` (3/4) | `-12.19%` (0/4) | `-6.78%` (0/4) | `-23.68%` (0/4) |
| `c32` (C=32) | `-20.47%` (0/4) | `+2.21%` (4/4) | `-8.43%` (0/4) | `+4.47%` (4/4) | `-12.88%` (0/4) |
| `c64` (C=64) | `+8.41%` (3/4) | `+7.28%` (4/4) | `+13.24%` (4/4) | `+14.46%` (3/4) | `+12.87%` (3/4) |
| `c128` (C=128) | `+39.69%` (4/4) | `+10.32%` (4/4) | `+21.47%` (4/4) | `+16.45%` (4/4) | `+27.84%` (4/4) |
| `c512` (C=512) | `+39.32%` (4/4) | `+19.97%` (4/4) | `+31.07%` (4/4) | `+26.47%` (4/4) | `+35.17%` (4/4) |
| `c1024` (C=1024) | `+35.84%` (4/4) | `+23.68%` (4/4) | `+30.65%` (4/4) | `+28.15%` (4/4) | `+34.54%` (4/4) |

### Paired Median P99 % vs `A` (negative is faster)

| Suite | `B` (`static`) | `C` (`p16_c16`) | `D` (`p8_c8`) | `E` (`p8_c16`) | `F` (`p4_c8`) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `c1` (C=1) | `+70.84%` | `-8.75%` | `-24.82%` | `-25.92%` | `+4.70%` |
| `c16` (C=16) | `+2.55%` | `+6.98%` | `-7.11%` | `+4.85%` | `+7.28%` |
| `c32` (C=32) | `-57.85%` | `-1.79%` | `-60.95%` | `-49.34%` | `-57.04%` |
| `c64` (C=64) | `-64.05%` | `-18.06%` | `-66.29%` | `-27.49%` | `-64.01%` |
| `c128` (C=128) | `-31.10%` | `-10.53%` | `-17.56%` | `-15.92%` | `-24.08%` |
| `c512` (C=512) | `-15.00%` | `-13.78%` | `-15.79%` | `-12.76%` | `-15.68%` |
| `c1024` (C=1024) | `-2.83%` | `-10.05%` | `-9.93%` | `-9.76%` | `-10.90%` |

### Paired Median B/op % vs `A` (negative reduces write amplification)

| Suite | `B` (`static`) | `C` (`p16_c16`) | `D` (`p8_c8`) | `E` (`p8_c16`) | `F` (`p4_c8`) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `c1` (C=1) | `-2.43%` | `+1.55%` | `+0.81%` | `+3.37%` | `+0.28%` |
| `c16` (C=16) | `-36.26%` | `+1.96%` | `-0.54%` | `-2.12%` | `-10.41%` |
| `c32` (C=32) | `-39.61%` | `-0.73%` | `-14.13%` | `-4.76%` | `-19.60%` |
| `c64` (C=64) | `-35.78%` | `-6.13%` | `-19.43%` | `-11.44%` | `-22.80%` |
| `c128` (C=128) | `-28.66%` | `-9.85%` | `-17.85%` | `-14.32%` | `-22.21%` |
| `c512` (C=512) | `-28.93%` | `-16.49%` | `-23.83%` | `-20.90%` | `-26.13%` |
| `c1024` (C=1024) | `-26.30%` | `-19.00%` | `-23.43%` | `-21.86%` | `-25.93%` |

### Retention of Static H4 (`B - A`) TPS Gain

| Suite | Median `B - A` (TPS) | `C` (`p16_c16`) | `D` (`p8_c8`) | `E` (`p8_c16`) | `F` (`p4_c8`) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `c1` (C=1) | `-3,159.4` | N/A (`B <= A`) | N/A (`B <= A`) | N/A (`B <= A`) | N/A (`B <= A`) |
| `c16` (C=16) | `-23,461.3` | N/A (`B <= A`) | N/A (`B <= A`) | N/A (`B <= A`) | N/A (`B <= A`) |
| `c32` (C=32) | `-18,987.5` | N/A (`B <= A`) | N/A (`B <= A`) | N/A (`B <= A`) | N/A (`B <= A`) |
| `c64` (C=64) | `+10,011.9` | N/A (r2: `-26,876.1` TPS; use TPS delta above) | N/A (r2: `-26,876.1` TPS; use TPS delta above) | N/A (r2: `-26,876.1` TPS; use TPS delta above) | N/A (r2: `-26,876.1` TPS; use TPS delta above) |
| `c128` (C=128) | `+55,146.5` | `26.0%` | `55.2%` | `41.4%` | `70.1%` |
| `c512` (C=512) | `+58,226.3` | `52.3%` | `79.7%` | `67.2%` | `89.4%` |
| `c1024` (C=1024) | `+55,748.8` | `63.4%` | `79.3%` | `73.5%` | `94.3%` |

> **`c64` retention denominator note:** Because r2: `-26,876.1` TPS had a negative denominator (`B < A`), `c64` retention % is omitted to avoid misreading. For example, for `F` (`p4_c8`), excluding the negative-denominator round yields `156.5%` (3-round positive-denominator median), whereas computing the median across all 4 rounds yields `49.9%`. Judge `c64` by the direct TPS delta tables above.

## Single-Variable Threshold Isolation

Directly addresses the PR #966 attribution note by changing **one threshold at a time**:

### `E` (`p8_c16`) vs `C` (`p16_c16`) — Placement `8` vs `16` at fixed Coalesce `16`

| Suite | TPS (wins) | Proc CPU | Worker CPU | B/op | IOPS/op | P99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `c1` | `-0.20%` (2/4) | `-0.69%` | `+1.96%` | `+1.70%` | `+1.70%` | `-7.76%` |
| `c16` | `-8.42%` (1/4) | `+2.39%` | `+4.53%` | `-1.85%` | `-4.00%` | `-9.60%` |
| `c32` | `+2.21%` (4/4) | `+2.97%` | `+15.55%` | `-4.32%` | `-9.95%` | `-50.02%` |
| `c64` | `+7.33%` (3/4) | `+0.71%` | `+4.07%` | `-5.76%` | `-16.11%` | `-9.74%` |
| `c128` | `+5.88%` (4/4) | `+1.13%` | `+2.19%` | `-5.28%` | `-13.89%` | `-6.66%` |
| `c512` | `+4.96%` (4/4) | `-1.43%` | `+0.43%` | `-4.72%` | `-13.92%` | `+0.14%` |
| `c1024` | `+3.69%` (3/4) | `+0.22%` | `-0.24%` | `-3.68%` | `-9.92%` | `+0.42%` |

### `D` (`p8_c8`) vs `E` (`p8_c16`) — Coalesce `8` vs `16` at fixed Placement `8`

| Suite | TPS (wins) | Proc CPU | Worker CPU | B/op | IOPS/op | P99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `c1` | `+4.15%` (3/4) | `-1.44%` | `-5.18%` | `-2.69%` | `-2.85%` | `-2.79%` |
| `c16` | `-6.61%` (1/4) | `-4.08%` | `-1.56%` | `-0.12%` | `+1.14%` | `-6.66%` |
| `c32` | `-12.47%` (0/4) | `-1.51%` | `-3.37%` | `-9.13%` | `-9.28%` | `-23.97%` |
| `c64` | `-0.11%` (2/4) | `-2.37%` | `-5.71%` | `-7.80%` | `-9.29%` | `-56.00%` |
| `c128` | `+4.62%` (4/4) | `+0.30%` | `-0.94%` | `-4.37%` | `-6.46%` | `-3.53%` |
| `c512` | `+3.97%` (4/4) | `-2.95%` | `-5.42%` | `-3.71%` | `-7.49%` | `-3.06%` |
| `c1024` | `+1.74%` (3/4) | `+0.72%` | `+0.48%` | `-1.71%` | `-4.59%` | `+0.95%` |

### `F` (`p4_c8`) vs `D` (`p8_c8`) — Placement `4` vs `8` at fixed Coalesce `8`

| Suite | TPS (wins) | Proc CPU | Worker CPU | B/op | IOPS/op | P99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `c1` | `+2.64%` (4/4) | `-0.53%` | `-0.33%` | `+0.78%` | `+1.29%` | `+27.81%` |
| `c16` | `-13.70%` (0/4) | `+7.76%` | `+12.06%` | `-9.37%` | `-15.20%` | `+15.31%` |
| `c32` | `-5.34%` (0/4) | `+2.08%` | `+5.65%` | `-6.52%` | `-15.14%` | `+11.80%` |
| `c64` | `+0.84%` (3/4) | `+0.08%` | `+1.31%` | `-3.18%` | `-12.67%` | `+1.68%` |
| `c128` | `+4.72%` (4/4) | `-0.25%` | `-2.08%` | `-4.77%` | `-12.86%` | `-8.26%` |
| `c512` | `+2.99%` (4/4) | `-1.94%` | `-0.70%` | `-3.26%` | `-7.80%` | `+0.95%` |
| `c1024` | `+2.97%` (4/4) | `-1.74%` | `-0.78%` | `-2.90%` | `-7.04%` | `-0.55%` |

## Dedicated `C=16` Analysis (PR #966 Asymmetric Anomaly Follow-Up)

On the asymmetric PR #966 host (`ssd0` ~2.7× slower), static `B` beat `A` at `C=16` by `+11.48%` while `D` (`p16_c16` in that run's naming) dropped `-11.30%` (0/4) despite only 6 diagnostic holds. Below are the symmetric-host `C=16` formal deltas and diagnostic hold counts:

| Arm | Label | Formal TPS vs `A` (wins) | Formal P99 vs `A` | Formal B/op vs `A` | Diag `hold_starts` | Diag `timeout` (%) | Diag `inflight_dropped` | Diag `reject_inflight_below_min` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| B | `4L_2W_static` | `-35.88%` (0/4) | `+2.55%` | `-36.26%` | 22,019 | 16,673 (75.7%) | 0 | 0 |
| C | `4L_2W_p16_c16` | `+2.04%` (3/4) | `+6.98%` | `+1.96%` | 19 | 10 (52.6%) | 9 | 88,190 |
| D | `4L_2W_p8_c8` | `-12.19%` (0/4) | `-7.11%` | `-0.54%` | 5,025 | 1,956 (38.9%) | 2,492 | 70,042 |
| E | `4L_2W_p8_c16` | `-6.78%` (0/4) | `+4.85%` | `-2.12%` | 6,787 | 1,651 (24.3%) | 4,223 | 70,631 |
| F | `4L_2W_p4_c8` | `-23.68%` (0/4) | `+7.28%` | `-10.41%` | 18,451 | 10,105 (54.8%) | 5,013 | 29,579 |

## Per-Suite Formal Results (168 Uninstrumented Release Runs)

> `Worker CPU (µs/op)`, `B/op`, and `IOPS/op` are mid-run window rates divided by full-run `ops_per_sec` (estimated, `--warmup-secs 0`).

### `c1` (C=1, `latency_sample_every=1`, `target_sst_size=2 GiB`)

| Arm | Label | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | `4L_2W_off` | 4 | 5,992.8 | 5,989.1 | 75.364 | 42.7057 | 0.149 | 0.495 | 1.184 | 17,051.0 | 2.1236 | 40.3 | 19.1 / 18.3 |
| B | `4L_2W_static` | 4 | 2,840.9 | 2,840.6 | 77.657 | 47.2571 | 0.328 | 0.841 | 1.199 | 16,705.4 | 2.1077 | 34.4 | 11.9 / 11.4 |
| C | `4L_2W_p16_c16` | 4 | 5,958.8 | 5,978.8 | 75.845 | 43.4993 | 0.153 | 0.404 | 0.949 | 17,230.0 | 2.1726 | 40.2 | 20.4 / 22.1 |
| D | `4L_2W_p8_c8` | 4 | 6,049.6 | 5,999.5 | 75.065 | 41.4000 | 0.154 | 0.376 | 0.943 | 17,020.8 | 2.1534 | 40.2 | 18.3 / 19.5 |
| E | `4L_2W_p8_c16` | 4 | 5,891.1 | 5,982.2 | 75.746 | 43.0370 | 0.151 | 0.394 | 0.873 | 17,357.3 | 2.1814 | 40.3 | 21.2 / 20.9 |
| F | `4L_2W_p4_c8` | 4 | 6,211.9 | 6,157.3 | 74.899 | 41.9628 | 0.149 | 0.481 | 0.960 | 17,421.2 | 2.1723 | 40.6 | 20.9 / 16.2 |

### `c16` (C=16, `latency_sample_every=1`, `target_sst_size=2 GiB`)

| Arm | Label | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | `4L_2W_off` | 4 | 65,404.4 | 65,381.5 | 34.059 | 14.4065 | 0.205 | 0.724 | 1.866 | 8,413.0 | 1.0362 | 150.6 | 65.0 / 59.9 |
| B | `4L_2W_static` | 4 | 41,857.2 | 41,794.1 | 29.679 | 13.5623 | 0.362 | 0.760 | 1.281 | 5,425.4 | 0.5193 | 107.6 | 25.5 / 23.6 |
| C | `4L_2W_p16_c16` | 4 | 63,144.3 | 66,726.1 | 34.545 | 14.8956 | 0.204 | 0.784 | 1.906 | 8,606.5 | 1.0618 | 152.8 | 60.2 / 62.8 |
| D | `4L_2W_p8_c8` | 4 | 57,597.3 | 58,033.2 | 33.795 | 15.4017 | 0.241 | 0.672 | 1.147 | 8,362.0 | 1.0214 | 135.8 | 54.9 / 51.1 |
| E | `4L_2W_p8_c16` | 4 | 59,215.3 | 59,651.4 | 35.179 | 15.7749 | 0.235 | 0.722 | 1.732 | 8,367.0 | 1.0040 | 139.7 | 60.1 / 55.9 |
| F | `4L_2W_p4_c8` | 4 | 49,351.9 | 49,376.3 | 36.321 | 17.3648 | 0.307 | 0.775 | 1.299 | 7,591.3 | 0.8669 | 120.4 | 48.1 / 47.0 |

### `c32` (C=32, `latency_sample_every=1`, `target_sst_size=2 GiB`)

| Arm | Label | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | `4L_2W_off` | 4 | 93,234.1 | 93,286.3 | 30.956 | 10.3627 | 0.236 | 1.949 | 2.797 | 7,308.6 | 0.8796 | 203.7 | 65.1 / 69.3 |
| B | `4L_2W_static` | 4 | 68,678.9 | 73,704.6 | 27.823 | 9.8257 | 0.410 | 0.841 | 1.542 | 4,435.5 | 0.3702 | 165.9 | 40.3 / 41.0 |
| C | `4L_2W_p16_c16` | 4 | 95,700.8 | 95,703.5 | 30.915 | 10.1936 | 0.236 | 1.929 | 2.938 | 7,248.4 | 0.8679 | 206.3 | 63.2 / 66.0 |
| D | `4L_2W_p8_c8` | 4 | 86,152.6 | 86,028.1 | 31.489 | 11.3723 | 0.359 | 0.733 | 1.243 | 6,274.1 | 0.7058 | 189.3 | 50.1 / 51.5 |
| E | `4L_2W_p8_c16` | 4 | 98,200.0 | 97,685.9 | 31.834 | 11.7233 | 0.285 | 0.964 | 1.989 | 6,904.5 | 0.7780 | 211.3 | 67.8 / 68.4 |
| F | `4L_2W_p4_c8` | 4 | 81,338.0 | 81,683.2 | 31.986 | 12.0148 | 0.374 | 0.859 | 1.627 | 5,876.2 | 0.5996 | 180.3 | 53.0 / 52.9 |

### `c64` (C=64, `latency_sample_every=10`, `target_sst_size=4 GiB`)

| Arm | Label | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | `4L_2W_off` | 4 | 116,141.2 | 118,799.7 | 29.457 | 7.1741 | 0.320 | 2.827 | 4.024 | 5,864.2 | 0.6614 | 247.8 | 73.0 / 68.9 |
| B | `4L_2W_static` | 4 | 119,505.4 | 128,533.2 | 28.240 | 6.9525 | 0.478 | 1.017 | 3.061 | 3,776.1 | 0.2706 | 265.1 | 46.8 / 46.5 |
| C | `4L_2W_p16_c16` | 4 | 126,933.1 | 126,787.7 | 29.957 | 7.7207 | 0.394 | 2.284 | 3.633 | 5,473.6 | 0.5884 | 261.4 | 62.6 / 66.9 |
| D | `4L_2W_p8_c8` | 4 | 134,751.3 | 134,642.6 | 29.206 | 7.5139 | 0.459 | 0.943 | 3.377 | 4,737.6 | 0.4473 | 276.3 | 55.9 / 54.9 |
| E | `4L_2W_p8_c16` | 4 | 129,319.6 | 136,075.7 | 29.914 | 7.9655 | 0.394 | 2.131 | 3.946 | 5,144.8 | 0.4936 | 279.0 | 65.4 / 63.6 |
| F | `4L_2W_p4_c8` | 4 | 118,343.9 | 134,102.6 | 29.153 | 7.6127 | 0.461 | 0.999 | 3.153 | 4,539.5 | 0.3871 | 277.2 | 57.0 / 55.4 |

### `c128` (C=128, `latency_sample_every=10`, `target_sst_size=4 GiB`)

| Arm | Label | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | `4L_2W_off` | 4 | 138,883.6 | 138,799.3 | 29.323 | 5.6690 | 0.535 | 3.789 | 4.873 | 5,063.6 | 0.5278 | 285.1 | 72.6 / 65.5 |
| B | `4L_2W_static` | 4 | 194,034.8 | 194,146.0 | 30.038 | 5.5449 | 0.530 | 2.577 | 3.363 | 3,610.8 | 0.2422 | 386.4 | 55.5 / 56.2 |
| C | `4L_2W_p16_c16` | 4 | 153,055.5 | 153,090.5 | 29.411 | 5.6867 | 0.537 | 3.432 | 4.763 | 4,578.1 | 0.4183 | 311.8 | 66.6 / 67.3 |
| D | `4L_2W_p8_c8` | 4 | 168,246.6 | 169,572.8 | 29.809 | 5.7831 | 0.543 | 3.124 | 4.346 | 4,137.6 | 0.3352 | 341.1 | 65.2 / 64.4 |
| E | `4L_2W_p8_c16` | 4 | 161,900.1 | 161,960.9 | 29.718 | 5.7916 | 0.524 | 3.184 | 4.434 | 4,337.6 | 0.3593 | 326.8 | 69.4 / 60.4 |
| F | `4L_2W_p4_c8` | 4 | 177,368.2 | 177,440.7 | 29.840 | 5.7147 | 0.531 | 2.843 | 3.865 | 3,954.6 | 0.2934 | 354.6 | 62.4 / 60.5 |

### `c512` (C=512, `latency_sample_every=10`, `target_sst_size=4 GiB`)

| Arm | Label | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | `4L_2W_off` | 4 | 147,537.1 | 148,071.0 | 31.550 | 5.0141 | 3.594 | 8.362 | 9.882 | 4,736.5 | 0.4917 | 308.2 | 79.9 / 76.0 |
| B | `4L_2W_static` | 4 | 205,513.0 | 206,092.2 | 28.790 | 4.4661 | 1.969 | 7.080 | 8.564 | 3,370.8 | 0.2099 | 414.5 | 66.6 / 66.2 |
| C | `4L_2W_p16_c16` | 4 | 177,761.9 | 177,726.5 | 30.256 | 4.7265 | 2.803 | 7.221 | 8.994 | 3,950.6 | 0.3116 | 361.4 | 77.1 / 78.0 |
| D | `4L_2W_p8_c8` | 4 | 194,045.3 | 194,020.5 | 29.014 | 4.5175 | 2.295 | 7.073 | 8.487 | 3,614.8 | 0.2487 | 391.8 | 72.1 / 69.8 |
| E | `4L_2W_p8_c16` | 4 | 186,701.7 | 186,742.0 | 29.645 | 4.7467 | 2.562 | 7.277 | 8.890 | 3,759.6 | 0.2691 | 377.6 | 73.8 / 76.7 |
| F | `4L_2W_p4_c8` | 4 | 199,990.9 | 199,827.6 | 28.634 | 4.5032 | 2.134 | 7.018 | 8.710 | 3,497.1 | 0.2288 | 403.2 | 70.5 / 69.9 |

### `c1024` (C=1024, `latency_sample_every=10`, `target_sst_size=4 GiB`)

| Arm | Label | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | `4L_2W_off` | 4 | 155,095.4 | 155,071.2 | 33.672 | 4.7713 | 6.867 | 11.482 | 12.368 | 4,529.9 | 0.4656 | 326.0 | 94.6 / 93.0 |
| B | `4L_2W_static` | 4 | 210,875.6 | 211,340.6 | 30.814 | 4.4280 | 4.936 | 11.165 | 13.468 | 3,327.3 | 0.1979 | 426.6 | 85.1 / 79.8 |
| C | `4L_2W_p16_c16` | 4 | 191,296.7 | 191,525.3 | 31.521 | 4.5075 | 5.461 | 10.364 | 11.395 | 3,673.7 | 0.2646 | 393.1 | 91.3 / 90.1 |
| D | `4L_2W_p8_c8` | 4 | 200,809.1 | 202,047.4 | 31.705 | 4.5137 | 5.187 | 10.223 | 11.304 | 3,478.1 | 0.2252 | 408.6 | 89.0 / 88.2 |
| E | `4L_2W_p8_c16` | 4 | 188,406.3 | 198,587.2 | 31.391 | 4.5122 | 5.237 | 10.331 | 11.417 | 3,538.6 | 0.2384 | 406.7 | 90.8 / 89.6 |
| F | `4L_2W_p4_c8` | 4 | 208,381.6 | 208,054.6 | 31.226 | 4.4833 | 5.045 | 10.244 | 11.382 | 3,362.1 | 0.2096 | 421.6 | 86.0 / 83.6 |

## Placement-Gate Diagnostics (35 Separate `bench_main` Runs)

> Collected separately using `bench_main` (`--features bench`, `TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS=0`). Throughput values below are **diagnostic only** and must not be mixed with the 168 uninstrumented Release scores above.

| Run ID | TPS (`bench`) | `hold_starts` | `no_more_admitted` (%) | `deadline_expired` (%) | `threshold_met` | `inflight_dropped` | `outer_blocked` | `reject_inflight_below_min` | Mean wait (µs) | `starts - releases` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c1_4l_2w_static_B` | 2,800.3 | 5,605 | 5,605 (100.0%) | 5,605 (100.0%) | 0 | 0 | 0 | 0 | 165.6 | 0 |
| `diag_c1_4l_2w_p16_c16_C` | 5,525.6 | 0 | 0 (0.0%) | 0 (0.0%) | 0 | 0 | 0 | 11,059 | 0.0 | 0 |
| `diag_c1_4l_2w_p8_c8_D` | 5,731.7 | 0 | 0 (0.0%) | 0 (0.0%) | 0 | 0 | 0 | 11,471 | 0.0 | 0 |
| `diag_c1_4l_2w_p8_c16_E` | 5,562.3 | 0 | 0 (0.0%) | 0 (0.0%) | 0 | 0 | 0 | 11,132 | 0.0 | 0 |
| `diag_c1_4l_2w_p4_c8_F` | 6,052.9 | 0 | 0 (0.0%) | 0 (0.0%) | 0 | 0 | 0 | 12,114 | 0.0 | 0 |
| `diag_c16_4l_2w_static_B` | 41,341.5 | 22,019 | 18,462 (83.8%) | 16,673 (75.7%) | 5,346 | 0 | 0 | 0 | 124.1 | 0 |
| `diag_c16_4l_2w_p16_c16_C` | 62,463.1 | 19 | 16 (84.2%) | 10 (52.6%) | 0 | 9 | 0 | 88,190 | 100.1 | 0 |
| `diag_c16_4l_2w_p8_c8_D` | 57,493.6 | 5,025 | 3,837 (76.4%) | 1,956 (38.9%) | 577 | 2,492 | 0 | 70,042 | 81.1 | 0 |
| `diag_c16_4l_2w_p8_c16_E` | 58,884.1 | 6,787 | 5,154 (75.9%) | 1,651 (24.3%) | 913 | 4,223 | 0 | 70,631 | 69.6 | 0 |
| `diag_c16_4l_2w_p4_c8_F` | 48,825.1 | 18,451 | 14,589 (79.1%) | 10,105 (54.8%) | 3,333 | 5,013 | 0 | 29,579 | 90.2 | 0 |
| `diag_c32_4l_2w_static_B` | 74,275.0 | 29,746 | 23,959 (80.5%) | 15,021 (50.5%) | 14,725 | 0 | 0 | 0 | 93.6 | 0 |
| `diag_c32_4l_2w_p16_c16_C` | 97,919.7 | 995 | 710 (71.4%) | 227 (22.8%) | 198 | 570 | 0 | 113,889 | 62.6 | 0 |
| `diag_c32_4l_2w_p8_c8_D` | 85,114.2 | 14,134 | 10,481 (74.2%) | 6,878 (48.7%) | 3,702 | 3,554 | 0 | 65,274 | 84.4 | 0 |
| `diag_c32_4l_2w_p8_c16_E` | 99,761.8 | 20,916 | 15,694 (75.0%) | 4,423 (21.1%) | 6,958 | 9,535 | 0 | 77,519 | 64.5 | 0 |
| `diag_c32_4l_2w_p4_c8_F` | 82,781.2 | 27,763 | 20,268 (73.0%) | 13,642 (49.1%) | 11,043 | 3,078 | 0 | 30,446 | 80.9 | 0 |
| `diag_c64_4l_2w_static_B` | 132,581.0 | 39,192 | 28,841 (73.6%) | 13,892 (35.4%) | 25,300 | 0 | 0 | 0 | 76.4 | 0 |
| `diag_c64_4l_2w_p16_c16_C` | 132,270.4 | 9,493 | 7,263 (76.5%) | 2,835 (29.9%) | 2,870 | 3,788 | 0 | 86,511 | 69.7 | 0 |
| `diag_c64_4l_2w_p8_c8_D` | 136,541.4 | 27,158 | 17,932 (66.0%) | 10,094 (37.2%) | 14,235 | 2,829 | 0 | 51,046 | 71.9 | 0 |
| `diag_c64_4l_2w_p8_c16_E` | 137,298.5 | 31,064 | 21,868 (70.4%) | 8,016 (25.8%) | 16,586 | 6,462 | 0 | 48,386 | 64.3 | 0 |
| `diag_c64_4l_2w_p4_c8_F` | 136,220.4 | 35,910 | 24,323 (67.7%) | 11,385 (31.7%) | 22,072 | 2,453 | 0 | 25,330 | 68.3 | 0 |
| `diag_c128_4l_2w_static_B` | 195,584.8 | 49,256 | 35,035 (71.1%) | 11,760 (23.9%) | 37,496 | 0 | 0 | 0 | 64.8 | 0 |
| `diag_c128_4l_2w_p16_c16_C` | 156,919.2 | 19,337 | 12,787 (66.1%) | 3,383 (17.5%) | 12,050 | 3,904 | 0 | 58,384 | 56.6 | 0 |
| `diag_c128_4l_2w_p8_c8_D` | 172,478.3 | 36,713 | 24,318 (66.2%) | 6,477 (17.6%) | 26,586 | 3,650 | 0 | 32,096 | 57.0 | 0 |
| `diag_c128_4l_2w_p8_c16_E` | 164,545.5 | 32,510 | 21,279 (65.5%) | 5,503 (16.9%) | 23,142 | 3,865 | 0 | 31,460 | 55.8 | 0 |
| `diag_c128_4l_2w_p4_c8_F` | 180,026.3 | 42,947 | 29,239 (68.1%) | 8,266 (19.2%) | 32,086 | 2,595 | 0 | 13,925 | 59.0 | 0 |
| `diag_c512_4l_2w_static_B` | 206,372.1 | 47,744 | 30,058 (63.0%) | 6,401 (13.4%) | 41,343 | 0 | 0 | 0 | 52.5 | 0 |
| `diag_c512_4l_2w_p16_c16_C` | 181,860.3 | 32,821 | 18,979 (57.8%) | 3,104 (9.5%) | 27,799 | 1,918 | 0 | 35,989 | 46.2 | 0 |
| `diag_c512_4l_2w_p8_c8_D` | 195,111.1 | 42,345 | 25,645 (60.6%) | 4,137 (9.8%) | 36,776 | 1,432 | 0 | 15,354 | 48.4 | 0 |
| `diag_c512_4l_2w_p8_c16_E` | 189,032.1 | 40,538 | 24,758 (61.1%) | 3,921 (9.7%) | 34,805 | 1,812 | 0 | 16,229 | 49.1 | 0 |
| `diag_c512_4l_2w_p4_c8_F` | 200,397.4 | 45,656 | 28,148 (61.7%) | 5,087 (11.1%) | 39,756 | 813 | 0 | 5,683 | 50.5 | 0 |
| `diag_c1024_4l_2w_static_B` | 215,248.3 | 50,565 | 32,466 (64.2%) | 7,486 (14.8%) | 43,079 | 0 | 0 | 0 | 55.2 | 0 |
| `diag_c1024_4l_2w_p16_c16_C` | 192,732.3 | 36,600 | 21,971 (60.0%) | 3,995 (10.9%) | 31,441 | 1,164 | 0 | 29,245 | 50.2 | 0 |
| `diag_c1024_4l_2w_p8_c8_D` | 204,003.6 | 45,125 | 28,684 (63.6%) | 5,374 (11.9%) | 38,519 | 1,232 | 0 | 12,300 | 53.6 | 0 |
| `diag_c1024_4l_2w_p8_c16_E` | 200,197.0 | 42,734 | 26,844 (62.8%) | 4,580 (10.7%) | 36,597 | 1,557 | 0 | 12,808 | 52.1 | 0 |
| `diag_c1024_4l_2w_p4_c8_F` | 210,235.8 | 47,096 | 30,233 (64.2%) | 5,951 (12.6%) | 40,442 | 703 | 0 | 3,998 | 54.6 | 0 |

## Key Findings & Takeaways

1. **Concurrency inflection band (`C32`–`C64`):** Static H4 (`B`) hurts low/moderate concurrency (`C1`: `-52.74%`, `C16`: `-35.88%`, `C32`: `-20.47%`), is positive at `C64` (`+8.41%`, though round 2 had `B < A`), and delivers `+35.84%` to `+39.69%` across `C128`–`C1024`. Intermediate concurrencies between `C32` and `C64` were not measured.
2. **Symmetric resolution of PR #966's `C=16` anomaly:** On symmetric dual SSDs (`bw_diff=1.84%`, `fsync_diff=0.18%`), `C=16` is not IOPS-bound (`B` drops `-35.88%`), and `C` (`p16_c16`, only `19` diagnostic holds) achieves `+2.04%` (3/4) — no regression. Regressions at `C=16` for `E` (`-6.78%`), `D` (`-12.19%`), and `F` (`-23.68%`) track directly with their rising hold starts (`6,787` / `5,025` / `18,451`) and/or lower Coalesce threshold (`8` vs `16`).
3. **Threshold trade-off (`C` vs `E` vs `D` vs `F`):**
   - `E` (`p8_c16`) keeps Coalesce at `16`, avoiding `D`'s `C=32` regression (`+4.47%` 4/4 vs `-8.43%` 0/4; `D vs E = -12.47%` 0/4) and nearly halving `D`'s `C=16` drop (`-6.78%` vs `-12.19%`, still `0/4` at `C=16`), while retaining `73.5%` of `B - A` at `C=1024` (`+28.15%`).
   - `C` (`p16_c16`) is the only arm that avoided low-concurrency throughput regression across all 7 concurrency levels (`C1: -1.62%`, `C16: +2.04%`, `C32: +2.21%`, `C64..C1024: +7.28%..+23.68%`), retaining `63.4%` at `C=1024`.
   - `F` (`p4_c8`) reaches `94.3%` retention at `C=1024` (`+34.54%`) and `89.4%` at `C=512`, at the cost of `-23.68%` at `C=16` and `-12.88%` at `C=32` (and showed a `-49.7%` round-3 outlier at `C=64`).
4. **Default recommendation:** Keep production defaults unchanged. Only `C` (`p16_c16`) avoided low-concurrency regression (`E` regressed `-6.78%` `0/4` at `C=16`); next step is a per-lane dual-threshold hysteresis experiment (e.g., enter `High` at `inflight >= 16`, exit `Low` at `inflight <= 4`).

## Notes

1. All 203 runs passed strict WAL metadata validation (`v8_header_flags=3`, `v8_data_backend="worker"`, distinct `st_dev` placement for even/odd lanes).
2. All 35 diagnostic runs closed `hold_starts - sum(releases) == 0`.
3. `v8_placement_gate_diagnostics` uses active-memtable counters; all runs used multi-lane `1 GiB` non-rotating segments with `--warmup-secs 0`.
