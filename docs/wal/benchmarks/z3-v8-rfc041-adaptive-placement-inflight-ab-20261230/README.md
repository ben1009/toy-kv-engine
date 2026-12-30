# RFC 041 Z3 4L+2W PR #965 Inflight-Only Adaptive H4 Verification on c4-standard-16-lssd (2026-12-30)

Same-host Z3 verification for #965 (`feat(wal): gate adaptive placement hold solely on lane inflight and add bench diagnostics`), comparing off (`A`), static H4 (`B`), #963 dual-condition gating (`C`, `release_old`), and #965 inflight-only gating at thresholds `16` (`D`) and `8` (`E`) on fixed `4L_2W`, plus 12 **separate** `bench` diagnostic runs recording `wal_pipeline.v8_placement_gate_diagnostics`.

**Verdict: Keep production defaults unchanged pending a symmetric-SSD confirmation run.**
- **High-concurrency gain recovery is dramatic vs #963:**
  - `C=1024`: `C` (`#963 dual16`) retained only **`8.5%`** of `B - A`, whereas `D` (`#965 inf16`) jumped to **`88.3%`** (`+43.86%` TPS vs `A`, `4/4`) and `E` (`#965 inf8`) reached **`94.7%`** (`+47.59%` TPS vs `A`, `4/4`, meeting `>= 90%`).
  - `C=128`: `C` retained **`15.9%`**, whereas `D` jumped to **`59.3%`** (`+22.20%` TPS vs `A`, `4/4`) and `E` reached **`72.8%`** (`+27.34%` TPS vs `A`, `4/4`).
- **Low-concurrency `C=1` bypass is clean:** `D` and `E` both recorded **`0` hold starts** in diagnostics (`D`: `+0.75%` TPS, `-3.06%` P99; `E`: `+3.45%` TPS, `+13.92%` P99; re-verify `E` P99 on a symmetric host).
- **Root-cause hypothesis confirmed by diagnostics:** Across `c128` and `c1024`, **`63.4%–66.0%`** of adaptive hold starts occurred with **no** `more_admitted_for_placement` (`hold_starts_without_more_admitted / hold_starts`), directly confirming why #963's second condition shut down holding. All 12 diagnostic runs satisfy the mutual-exclusion invariant `hold_starts - sum(releases) == 0`.
- **Important environment caveat (`ssd0` strongly asymmetric):** On this VM, `ssd0` measured ~2.7× slower than `ssd1` (`62.67` vs `183.69 MiB/s`, `4,010.6` vs `11,756.2 IOPS`, `fdatasync` mean `656.44` vs `241.11 µs`). Consequently `c1024` capped near `~114k TPS` with `ssd0` at `95–99%` util and `ssd1` at `20–38%`, and even `c16` became IOPS-bound on `ssd0` (static `B` beat `A` by `+11.48%` at `c16`, while `D`/`E` were `-11.30%`/`-3.21%`). Re-run on a symmetric dual-SSD host before considering default promotion.

## Build & Harness Provenance

- Harness-only patch: [`write-perf-lane-dirs.patch`](write-perf-lane-dirs.patch) (4 lines in `kv-engine/src/bin/write-perf.rs` adding `--wal-v8-lane-dirs`; **zero** engine/WAL source changes). Note: because #965 added 5 lines to `write-perf.rs`, the canonical `git diff --full-index` blob `index` hash line changed between `316ffbb7` and `026a8d94` while the patch body (excluding `index`) is byte-identical.
- 3 pinned binaries (all built on the VM with `rustc 1.102.0-nightly (75a3786af 2026-11-30)`):
  - `release_old` (Arm `C`): `316ffbb70703e9d488b302640cdfc8bcf90a48bd` (post-#963 `main`), `--no-default-features`, patch SHA-256 `5f9a260bc6ed08ef772e82e3abb42b0e9f9f00c01eb26faf9ce4a46c0fd75f7a`, binary SHA-256 `b4cc42a54680e7375643796910f293d1e072f165e93ffbb4eca771a9b33e4af3`
  - `release_new` (Arms `A`, `B`, `D`, `E`): `026a8d940a9fe9959b74a8ed540605e153ed7dd9` (post-#965 `main`), `--no-default-features`, patch SHA-256 `722c630daef2580bc45e192d37642efd97871ec64b776dd6471dd130b4702cd1`, binary SHA-256 `9210eb89442588e8f4ac5515a8f5cbb0f004df6a0a40e6860dbe040ea4558d12`
  - `bench_new` (12 diagnostic runs only): `026a8d940a9fe9959b74a8ed540605e153ed7dd9` (post-#965 `main`), `--no-default-features --features bench`, patch SHA-256 `722c630daef2580bc45e192d37642efd97871ec64b776dd6471dd130b4702cd1`, binary SHA-256 `68d04d553c56f2c869b7cfd41f3e1bde1ca6a399eb079e7349ee420d46d4c7b0`
- Archive checksum: `z3-pr965-ab.tgz` SHA-256 `47fd906a954a3de0fcc58a2a2a3bdf17d3d307e8f769440fa81c23d22e263646` (92/92 validated locally before teardown)
- Runner: [`run_pr965_ab.py`](run_pr965_ab.py), SSD splitter: [`split_ssds.sh`](split_ssds.sh)

## Environment & Device Baseline

- Host: `c4-standard-16-lssd` in `us-central1-a` (16 vCPUs, kernel `7.0.0-1022-gcp`, `ext4 rw,noatime`)
- Dual independent NVMe Local SSDs (even lanes on `ssd0`, odd lanes on `ssd1`):
  - `ssd0` (`/dev/nvme0n1`, `st_dev=66310`): `fio` `bs=16k numjobs=4 direct=1 fdatasync=1 sync` -> `62.67 MiB/s`, `4,010.6 IOPS`, write clat mean `339.86 µs` (p99 `921.6 µs`), `fdatasync` mean `656.44 µs` (p99 `995.33 µs`) — **degraded/asymmetric device**
  - `ssd1` (`/dev/nvme1n1`, `st_dev=66309`): `183.69 MiB/s`, `11,756.2 IOPS`, write clat mean `97.99 µs` (p99 `350.21 µs`), `fdatasync` mean `241.11 µs` (p99 `432.13 µs`)
- Sampling methodology (estimated per-op rates): `Worker CPU (µs/op)`, `B/op`, and `IOPS/op` are **estimates** computed by dividing each mid-run `/proc` + `/proc/diskstats` sampling-window rate (`sample_dt_s ≈ 1.0 s` inside `2 s` runs) by the full-run `ops_per_sec` reported by `write-perf`. Runs used `--warmup-secs 0` (no warmup window).
- Outlier disclosure: `c1024_4l_2w_off_r1_A` recorded `56,004.8 TPS` (`P50=18.91 ms`, `P99=30.91 ms`), whereas rounds 2–4 for `A` were `75,550.9 / 76,470.1 / 78,586.9 TPS`; this inflated `r1`'s `C` retention (`42.9%`) and lowered `A`'s mean slightly, while paired-median metrics remain anchored to rounds 2–4.
- Common workload flags: `--bench wal_async_point --pitr --pitr-format v8 --wal --wal-io-mode parallel --compaction none --memtable-limit 8 --value-size 1024 --tokio-threads 10 --warmup-secs 0 --measurement-secs 2`, `lanes=4`, `workers=2`, `W_total=1024` (`256`/lane), `P_total=4`, `v8_header_flags=3` (`PACKED_DATA | MULTI_LANE`), `v8_data_backend="worker"`.
- Counterbalanced round orders (all 4 suites): `r1=(A,B,C,D,E)`, `r2=(B,D,A,E,C)`, `r3=(E,C,D,B,A)`, `r4=(D,E,B,A,C)`.

## Arms

| Arm | Label | Build | Placement Hold (`MIN_TICKETS / MAX_WAIT_US / ADAPTIVE_MIN_INFLIGHT`) | L3 Coalesce (`COALESCING / WORKER_COALESCE_US / ADAPTIVE_MIN_INFLIGHT`) |
| --- | --- | --- | --- | --- |
| A | `4L_2W_off` | `release_new` | off | Short (default) |
| B | `4L_2W_static` | `release_new` | `6 / 100 / 0` (always) | `point-target20 / 200 / 0` (always) |
| C | `4L_2W_pr963_dual16` | `release_old` | `6 / 100 / 16` (#963 dual-condition) | `point-target20 / 200 / 16` |
| D | `4L_2W_pr965_inf16` | `release_new` | `6 / 100 / 16` (#965 inflight-only) | `point-target20 / 200 / 16` |
| E | `4L_2W_pr965_inf8` | `release_new` | `6 / 100 / 8` (#965 inflight-only) | `point-target20 / 200 / 8` |

## Formal Results (80 Uninstrumented Release Runs)

> `Worker CPU (µs/op)`, `B/op`, and `IOPS/op` are mid-run window rates divided by full-run `ops_per_sec` (estimated, `--warmup-secs 0`). All comparisons are same-host counterbalanced pairs on the asymmetric `ssd0`/`ssd1` VM described above.

### `c1` (`C=1`, `latency_sample_every=1`, `target_sst_size=2 GiB`)

| Arm | Label | Build | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | `4L_2W_off` | `release_new` | 4 | 5,890.9 | 5,948.7 | 73.601 | 41.6258 | 0.147 | 0.623 | 2.909 | 17,377.0 | 2.1890 | 39.9 | 21.5 / 19.7 |
| B | `4L_2W_static` | `release_new` | 4 | 2,891.2 | 2,884.0 | 78.312 | 49.6952 | 0.322 | 0.911 | 2.745 | 17,482.9 | 2.1963 | 34.4 | 9.7 / 12.0 |
| C | `4L_2W_pr963_dual16` | `release_old` | 4 | 5,759.8 | 5,770.5 | 75.322 | 40.9153 | 0.150 | 0.585 | 2.868 | 17,356.2 | 2.1732 | 39.8 | 24.5 / 19.8 |
| D | `4L_2W_pr965_inf16` | `release_new` | 4 | 5,860.6 | 5,924.0 | 75.344 | 44.4946 | 0.148 | 0.636 | 2.591 | 17,526.2 | 2.2084 | 39.9 | 22.0 / 20.0 |
| E | `4L_2W_pr965_inf8` | `release_new` | 4 | 5,979.9 | 6,031.2 | 72.274 | 40.3258 | 0.144 | 0.712 | 2.890 | 17,279.7 | 2.1675 | 40.1 | 27.7 / 16.4 |

### `c16` (`C=16`, `latency_sample_every=1`, `target_sst_size=2 GiB`)

| Arm | Label | Build | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | `4L_2W_off` | `release_new` | 4 | 30,803.4 | 30,390.3 | 32.728 | 14.6633 | 0.232 | 5.975 | 7.479 | 8,567.3 | 1.0573 | 86.7 | 81.1 / 30.0 |
| B | `4L_2W_static` | `release_new` | 4 | 33,798.7 | 33,841.9 | 29.626 | 13.8808 | 0.363 | 3.317 | 6.742 | 5,478.4 | 0.5212 | 92.5 | 39.8 / 20.7 |
| C | `4L_2W_pr963_dual16` | `release_old` | 4 | 29,957.9 | 28,213.2 | 32.630 | 13.7496 | 0.268 | 5.753 | 7.809 | 8,035.6 | 0.9934 | 84.0 | 82.6 / 25.6 |
| D | `4L_2W_pr965_inf16` | `release_new` | 4 | 27,162.1 | 27,366.3 | 32.574 | 14.6867 | 0.273 | 6.279 | 8.921 | 8,657.6 | 1.0750 | 80.5 | 83.0 / 23.2 |
| E | `4L_2W_pr965_inf8` | `release_new` | 4 | 30,009.6 | 30,208.2 | 32.578 | 14.4589 | 0.287 | 5.546 | 7.900 | 7,936.1 | 0.9658 | 85.0 | 79.2 / 25.3 |

### `c128` (`C=128`, `latency_sample_every=10`, `target_sst_size=4 GiB`)

| Arm | Label | Build | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | `4L_2W_off` | `release_new` | 4 | 47,994.3 | 48,051.1 | 29.588 | 6.3027 | 1.466 | 11.481 | 14.539 | 5,196.8 | 0.5649 | 118.3 | 98.8 / 20.6 |
| B | `4L_2W_static` | `release_new` | 4 | 66,139.7 | 66,133.4 | 28.170 | 5.5489 | 1.008 | 8.915 | 14.387 | 3,673.3 | 0.2457 | 151.7 | 87.2 / 18.3 |
| C | `4L_2W_pr963_dual16` | `release_old` | 4 | 50,731.7 | 50,831.7 | 29.171 | 6.2071 | 1.393 | 11.015 | 16.187 | 4,920.9 | 0.4980 | 123.5 | 97.9 / 17.2 |
| D | `4L_2W_pr965_inf16` | `release_new` | 4 | 58,721.5 | 58,719.7 | 28.713 | 6.4184 | 1.043 | 10.348 | 12.931 | 4,547.9 | 0.4207 | 138.1 | 89.7 / 18.8 |
| E | `4L_2W_pr965_inf8` | `release_new` | 4 | 61,212.0 | 61,307.3 | 28.512 | 5.9960 | 1.036 | 10.376 | 15.403 | 4,183.5 | 0.3455 | 141.9 | 95.4 / 19.7 |

### `c1024` (`C=1024`, `latency_sample_every=10`, `target_sst_size=4 GiB`)

| Arm | Label | Build | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | `4L_2W_off` | `release_new` | 4 | 71,653.2 | 76,010.5 | 39.118 | 5.3861 | 14.882 | 25.874 | 26.951 | 4,906.2 | 0.5124 | 171.4 | 98.6 / 24.5 |
| B | `4L_2W_static` | `release_new` | 4 | 114,250.8 | 114,369.7 | 35.067 | 4.8138 | 9.234 | 21.018 | 22.563 | 3,374.3 | 0.2046 | 248.7 | 95.5 / 27.6 |
| C | `4L_2W_pr963_dual16` | `release_old` | 4 | 79,711.8 | 79,816.2 | 38.679 | 5.3120 | 13.233 | 23.154 | 24.327 | 4,755.4 | 0.4716 | 186.9 | 98.8 / 27.5 |
| D | `4L_2W_pr965_inf16` | `release_new` | 4 | 109,426.3 | 109,513.4 | 35.767 | 4.8904 | 9.684 | 18.854 | 20.274 | 4,002.9 | 0.3130 | 240.5 | 98.3 / 34.8 |
| E | `4L_2W_pr965_inf8` | `release_new` | 4 | 112,228.0 | 112,267.3 | 36.049 | 4.9443 | 9.389 | 21.047 | 22.339 | 3,681.3 | 0.2576 | 245.1 | 97.1 / 31.7 |

## Paired Median Deltas vs `A` (`4L_2W_off`)

| Suite | Comparison | TPS (wins) | Proc CPU | Worker CPU | B/op | IOPS/op | P99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `c1` | `B` vs `A` | `-51.28%` (0/4) | `+5.58%` | `+18.83%` | `+0.64%` | `+0.32%` | `+41.40%` |
| `c1` | `C` vs `A` | `-2.61%` (1/4) | `+1.57%` | `-1.83%` | `+0.56%` | `-0.53%` | `-6.53%` |
| `c1` | `D` vs `A` | `+0.75%` (2/4) | `+2.83%` | `+4.65%` | `+0.31%` | `+0.60%` | `-3.06%` |
| `c1` | `E` vs `A` | `+3.45%` (3/4) | `-1.53%` | `-3.42%` | `-0.19%` | `-1.22%` | `+13.92%` |
| `c16` | `B` vs `A` | `+11.48%` (4/4) | `-9.56%` | `-3.20%` | `-36.32%` | `-51.24%` | `-43.90%` |
| `c16` | `C` vs `A` | `-7.33%` (1/4) | `+0.08%` | `-3.86%` | `-9.98%` | `-10.02%` | `+1.09%` |
| `c16` | `D` vs `A` | `-11.30%` (0/4) | `-0.59%` | `+0.16%` | `-0.10%` | `+0.52%` | `+3.32%` |
| `c16` | `E` vs `A` | `-3.21%` (2/4) | `-0.51%` | `-0.98%` | `-6.18%` | `-6.69%` | `-5.43%` |
| `c128` | `B` vs `A` | `+37.53%` (4/4) | `-3.97%` | `-12.14%` | `-29.30%` | `-56.63%` | `-22.17%` |
| `c128` | `C` vs `A` | `+5.98%` (4/4) | `-1.25%` | `-1.71%` | `-5.30%` | `-12.15%` | `-4.10%` |
| `c128` | `D` vs `A` | `+22.20%` (4/4) | `-3.19%` | `+2.03%` | `-12.28%` | `-25.30%` | `-8.66%` |
| `c128` | `E` vs `A` | `+27.34%` (4/4) | `-3.26%` | `-4.99%` | `-19.52%` | `-38.78%` | `-10.02%` |
| `c1024` | `B` vs `A` | `+52.21%` (4/4) | `-10.94%` | `-10.30%` | `-31.75%` | `-60.37%` | `-18.99%` |
| `c1024` | `C` vs `A` | `+4.42%` (4/4) | `-1.85%` | `-2.16%` | `-2.84%` | `-7.72%` | `-10.38%` |
| `c1024` | `D` vs `A` | `+43.86%` (4/4) | `-10.08%` | `-8.51%` | `-18.65%` | `-38.87%` | `-25.38%` |
| `c1024` | `E` vs `A` | `+47.59%` (4/4) | `-8.16%` | `-9.48%` | `-24.84%` | `-49.50%` | `-17.14%` |

## Retention of Static H4 (`B`) Gain Over `A`

| Suite | `C` (`#963 dual16`) | `D` (`#965 inf16`) | `E` (`#965 inf8`) |
| --- | --- | --- | --- |
| `c128` | `15.9%` (per-round: 15.8%, 17.3%, 16.1%, 11.1%) | `59.3%` (per-round: 59.6%, 60.2%, 57.7%, 58.9%) | `72.8%` (per-round: 71.6%, 74.1%, 73.1%, 72.6%) |
| `c1024` | `8.5%` (per-round: 42.9%, 8.5%, 8.4%, 3.7%) | `88.3%` (per-round: 95.1%, 87.8%, 80.2%, 88.9%) | `94.7%` (per-round: 100.7%, 88.8%, 93.6%, 95.7%) |

## Placement-Gate Diagnostics (12 Separate `bench_new` Runs)

> Collected separately using `bench_new` (`--features bench`, `TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS=0`). Throughput values below are **diagnostic only** and must not be mixed with the 80 uninstrumented Release scores above.

| Run ID | TPS (`bench`) | `hold_starts` | `no_more_admitted` (%) | `deadline_expired` / releases (%) | `threshold_met` | `inflight_dropped` | `outer_blocked` | `reject_inflight_below_min` | Mean wait (µs) | `starts - releases` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c1_4l_2w_static_B` | 2,856.3 | 5,717 | 5,717 (100.0%) | 5,717 / 5,717 (100.0%) | 0 | 0 | 0 | 0 | 166.0 | 0 |
| `diag_c1_4l_2w_pr965_inf16_D` | 5,861.8 | 0 | 0 (0.0%) | 0 / 0 (0.0%) | 0 | 0 | 0 | 11,732 | 0.0 | 0 |
| `diag_c1_4l_2w_pr965_inf8_E` | 5,866.6 | 0 | 0 (0.0%) | 0 / 0 (0.0%) | 0 | 0 | 0 | 11,741 | 0.0 | 0 |
| `diag_c16_4l_2w_static_B` | 37,444.8 | 20,445 | 17,183 (84.0%) | 15,788 / 20,445 (77.2%) | 4,657 | 0 | 0 | 0 | 125.7 | 0 |
| `diag_c16_4l_2w_pr965_inf16_D` | 34,887.3 | 6 | 5 (83.3%) | 5 / 6 (83.3%) | 0 | 1 | 0 | 48,130 | 133.2 | 0 |
| `diag_c16_4l_2w_pr965_inf8_E` | 41,375.3 | 4,134 | 3,140 (76.0%) | 1,817 / 4,134 (44.0%) | 630 | 1,687 | 0 | 48,300 | 87.9 | 0 |
| `diag_c128_4l_2w_static_B` | 91,803.5 | 23,066 | 16,305 (70.7%) | 6,162 / 23,066 (26.7%) | 16,904 | 0 | 0 | 0 | 67.0 | 0 |
| `diag_c128_4l_2w_pr965_inf16_D` | 77,804.2 | 10,283 | 6,733 (65.5%) | 2,933 / 10,283 (28.5%) | 6,174 | 1,176 | 0 | 29,405 | 66.2 | 0 |
| `diag_c128_4l_2w_pr965_inf8_E` | 82,884.8 | 17,201 | 10,902 (63.4%) | 3,897 / 17,201 (22.7%) | 12,179 | 1,125 | 0 | 17,413 | 58.8 | 0 |
| `diag_c1024_4l_2w_static_B` | 113,252.9 | 26,722 | 18,386 (68.8%) | 4,970 / 26,722 (18.6%) | 21,752 | 0 | 0 | 0 | 62.7 | 0 |
| `diag_c1024_4l_2w_pr965_inf16_D` | 109,509.9 | 20,444 | 13,106 (64.1%) | 2,576 / 20,444 (12.6%) | 16,908 | 960 | 0 | 23,910 | 55.3 | 0 |
| `diag_c1024_4l_2w_pr965_inf8_E` | 109,998.8 | 24,666 | 16,279 (66.0%) | 3,151 / 24,666 (12.8%) | 20,488 | 1,027 | 0 | 10,936 | 56.2 | 0 |

## Key Findings & Next Steps

1. **Removing `more_admitted_for_placement` unlocks the H4 benefit:** `63.4%–66.0%` of adaptive hold starts at `C=128`/`C=1024` occurred with no `more_admitted_for_placement`, explaining why `C` (`#963`) stalled at `8.5%`–`15.9%` retention while `D` (`inf16`) and `E` (`inf8`) recovered `59.3%`–`94.7%`.
2. **Threshold `8` (`E`) vs `16` (`D`):** Lowering the inflight threshold from `16` to `8` cut `reject_inflight_below_min` by more than half at `C=1024` (`23,910 -> 10,936`) and by 41% at `C=128` (`29,405 -> 17,413`), raising `C=1024` retention from `88.3%` to `94.7%` and `C=128` retention from `59.3%` to `72.8%`. Both kept `C=1` completely free of placement holds (`0` starts).
3. **Symmetric-SSD confirmation needed:** Because `ssd0` on this VM was ~2.7× slower than `ssd1` (`656 µs` vs `241 µs` `fdatasync`), `C=16` was IOPS-limited on `ssd0` (static `B` beat `A` by `+11.48%`). Run one symmetric dual-SSD confirmation pass comparing `A`, `B`, `D`, and `E` (plus `C=1` P99 check) before deciding on default promotion.
4. **Counter scope note:** `v8_placement_gate_diagnostics` uses active-memtable counters; all runs here used multi-lane `1 GiB` non-rotating segments with `--warmup-secs 0`.
