# PR #1011 Z3 22-vCPU 3-SSD MVCC Async Publication A/B Benchmark

This controlled same-host 32-run A/B benchmark isolates PR #1011 (`A = 3aee5a9c` pre-#1011 vs `B = 503928bb` post-#1011; both include #1012 and #1009, with `git diff --stat 3aee5a9c..503928bb` touching only `kv-engine/src/mvcc.rs`) on `z3-highmem-22-highlssd` (22 SMT vCPUs across 11 physical cores, 3 independent NVMe Local SSDs, `4L2W`, `P=4`, `C=1024`, `1 KiB` values, `TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=3`, H4 off, default OS scheduling).

It measures both unprofiled Release throughput/latency across 3 interleaved rounds and exact `[measure_start, measure_end]` async MVCC publication counters for **both** Arm A and Arm B (`locks/call`, `repeat_lock/calls`, `spurious_wakeups/calls`), the `mvcc_publish_commit_ts` stage probe, `perf stat` counters, and `mvcc_publication` mutex wait/hold time. **Production defaults (`PitrWriterFormat::V8`, `wal_v8_lane_count=1`) are unchanged.**

## Executive Summary

1. **Unprofiled Release A/B (3 interleaved rounds each — 12/12 wins for Arm B)**:
   - **`rel_hotpath_2s`**:
     - `T=10`: **`+3.73%`** (`428,555 -> 444,529 TPS`, 3/3 wins, P99 `−6.33%`, Max `−16.26%`, Proc CPU `−4.13%`, Tokio CPU `−4.67%`).
     - `T=20`: **`+20.76%`** (`314,478 -> 379,771 TPS`, 3/3 wins, P99 `−23.11%`, Max `−17.64%`, Proc CPU `−16.73%`, Tokio CPU `−17.05%`).
   - **`rel_full_45s`**:
     - `T=10`: **`+2.06%`** (`340,928 -> 347,947 TPS`, 3/3 wins, P99 `−0.20%`, P99.9 `+4.36%` [`46.645 -> 48.679 ms`, higher in 2/3 rounds — to watch], Max `−11.94%`, Proc CPU `−1.67%`, Tokio CPU `−2.29%`; note 45 s T10 runs end with ~7.4 GiB unarchived WAL, so steady-state throughput still needs a 180 s check).
     - `T=20`: **`+5.54%`** (`292,799 -> 309,007 TPS`, 3/3 wins, P99 `−3.62%`, Max `−15.27%`, Proc CPU `−7.85%`, Tokio CPU `−9.23%`).
2. **Slow-path single-lock registration (`notified()` captured under `self.publication`, no `enable()` nesting) beat fixed-distribution estimates across all 4 diagnostic pairs**:
   - **`locks / call`**:
     - `bench_hotpath_2s`: `T=10` `3.0535 -> 2.1729` (**−28.8%**), `T=20` `3.2383 -> 2.2060` (**−31.9%**).
     - `bench_full_45s`: `T=10` `3.1749 -> 2.2701` (**−28.5%** vs 2.29 estimate), `T=20` `3.3413 -> 2.3788` (**−28.8%** vs 2.41 estimate).
   - **`spurious_wakeups / calls`** dropped across all 4 pairs (`−5.1%` to `−28.6%`), consistent with deferring `notified()` into `self.publication`; however, broadcasts occurring during lock wait were not separately instrumented, so the full reduction cannot be attributed solely to that mechanism.
   - **Aggregate `mvcc_publication` hold time per op decreased** across all 4 pairs (`bench_full_45s`: `T=10` `1,809.8 -> 1,578.0 ns/op`, **−12.8%**; `T=20` `5,282.9 -> 4,667.5 ns/op`, **−11.6%**), driven by `~29%` fewer lock acquisitions. Approximate **per-acquisition** hold time (`est_hold_ns_per_op / acq_per_op`) increased (`bench_hotpath_2s`: `466 -> 534 ns` T10, `2,092 -> 2,164 ns` T20; `bench_full_45s`: `528 -> 644 ns` T10, `1,472 -> 1,821 ns` T20), which may reflect both added work per acquisition and the changed mix of lock operations.
3. **`mvcc_publication` remains the #1 mutex hotspot**:
   - Under `bench_full_45s B_T20`, `mvcc_publication` reports **`23,102.9 ns/op` wait (`54.30%` contended, `hold=4,667.5 ns/op`)** — **28.0×** higher wait and **7.8×** higher contention than #2 `reservation_owner_admission` (`826.0 ns/op`, `6.98%`).
4. **Next step**: Proceed to **PR 2 of 3 — per-`commit_ts` targeted async wakeup** in `LsmMvccInner` to eliminate global `async_publication_changed.notify_waiters()` thundering herds, ahead of atomic frontier checks (PR 3) or `WalV8AsyncDurabilityWaiter`.

> **Diagnostic caveats**:
> 1. `bench` runs enable `mutex_diagnostics`, stage probing, WAL CPU attribution, and `perf stat`; do not report `bench` TPS as unprofiled throughput scores.
> 2. `mutex_lock_summary.csv` is cumulative across warmup, measurement window, and post-deadline drain, whereas `mvcc_async_pub_summary.csv` is exact `[measure_start, measure_end]` delta.
> 3. Run 30 (`bench_full_45s_r1_B_T10`) completed with `rc=0` on the initial pass, but `perf stat` transiently reported `<not supported>` for `cpu-clock`/`context-switches`/`cpu-migrations`/`page-faults`. Its single run directory and `perf_stat` file were removed and runs 30–32 were cleanly completed via `--resume` after SHA-256 verification of all 4 binaries. All 29 prior runs (including all 24 Release runs) were untouched.

## Environment & Provenance

| Item | Value |
| --- | --- |
| Machine / zone | `z3-highmem-22-highlssd` / `us-east1-b` (22 vCPUs, 11 physical cores, 3 independent NVMe SSDs) |
| CPU / kernel | `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz` / `7.0.0-1022-gcp` |
| Rust compiler | `rustc 1.102.0-nightly (75a3786af 2026-11-30)` for all 4 builds (via `rust-toolchain`; host default outside checkout: `rustc 1.101.0 (4fe83d837 2026-12-22)`) |
| Arm A base commit (pre-#1011, with #1012) | `3aee5a9c10e31a0ae2c8a50279d42094cb38894d` |
| Arm B base commit (post-#1011, with #1012) | `503928bbcb8819ee47940f9509a5e19c1950bc8a` |
| Shared Release CLI patch (`release_a`, `release_b`) | `v9-22vcpu-cli.patch` (`e7b65e559b1c0aa673504528d84e18998fb2c83a95a67f5671ce02cc973883a5`) |
| Shared Bench CLI patch (`bench_a`, `bench_b`) | `v9-22vcpu-cli-bench.patch` (`ea84339efcde5c0e6bfbff78374e74c41c7521763ad72325e7821177578346fb`) |
| Fixed workload config | `4L2W` (`W/lane=256`, `W_total=1024`), `P=4`, `C=1024`, `1 KiB`, `1 GiB/lane` segment, `2 GiB` SST, `memtable_limit=8`, `20 GiB` spool, `Archive C=3`, H4 off, default OS scheduling |
| Upfront 3-SSD `fio` gate | **PASS** (`ssd0=1335.74 MiB/s / 17.2 µs`, `ssd1=1283.79 MiB/s / 15.94 µs`, `ssd2=1245.03 MiB/s / 18.29 µs`, `bw_diff_ratio=0.0679`) |
| Archive tarball SHA-256 | `2bff17aaf8e23889592a8b792f7381eac201df7ae3a94c20888256e7ebb81295` (`z3-v9-pr1011-ab.tgz`, `complete: true`, `failed: false`, 32/32 ok) |

Note: Both arms share identical CLI patches (`v9-22vcpu-cli.patch` / `v9-22vcpu-cli-bench.patch`, matching the PR #1009 Arm B patches from `docs/wal/benchmarks/z3-v9-pr1009-mvcc-pub-ab-20270102/`), and both arms emit exact window-scoped `async_counters` on `bench` runs.

Note: Post-experiment, `run_z3_v9_pr1011_ab.py` was hardened to validate `perf stat` exit code, positive elapsed duration, and non-null values for every requested counter (distinguishing `None` from valid `0`). The historical benchmark archive is unaltered. Additionally, `v9-22vcpu-cli*.patch:155` arms repository cleanup after `create_backup` without ownership verification; this archived runner avoids that race via unique run paths and `--no-cleanup`, and the historical patches are preserved unchanged for provenance (fix with ownership-aware bootstrap when carrying the patches forward).

## Unprofiled Release Controls (`rel_hotpath_2s`, `rel_full_45s`)

| Phase | Arm | Runs | TPS | Raw Round TPS | P50 (ms) | P99 (ms) | P99.9 (ms) | Max (ms) | Proc CPU (µs/op) | Tokio (µs/op) | Worker (µs/op) | WA |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `rel_hotpath_2s` | `A_T10` | 3 | 428,555 | `[428612, 423360, 433693]` | 2.290 | 4.230 | 5.658 | 7.479 | 24.997 | 20.024 | 4.199 | 3.730 |
| `rel_hotpath_2s` | `B_T10` | 3 | **444,529** | `[451256, 439176, 443154]` | 2.208 | 3.962 | 5.306 | 6.263 | 23.963 | 19.090 | 4.092 | 3.634 |
| `rel_hotpath_2s` | `A_T20` | 3 | 314,478 | `[287966, 307001, 348468]` | 2.986 | 7.341 | 9.002 | 10.985 | 44.482 | 37.657 | 5.516 | 4.249 |
| `rel_hotpath_2s` | `B_T20` | 3 | **379,771** | `[393410, 367112, 378793]` | 2.523 | 5.644 | 7.080 | 9.047 | 37.041 | 31.238 | 4.759 | 3.840 |
| `rel_full_45s` | `A_T10` | 3 | 340,928 | `[337515, 340358, 344912]` | 2.658 | 6.957 | 46.645 | 146.968 | 37.785 | 26.364 | 4.745 | 6.672 |
| `rel_full_45s` | `B_T10` | 3 | **347,947** | `[347556, 349222, 347064]` | 2.590 | 6.943 | 48.679 | 129.414 | 37.153 | 25.760 | 4.665 | 6.609 |
| `rel_full_45s` | `A_T20` | 3 | 292,799 | `[298945, 287122, 292330]` | 3.115 | 8.225 | 39.181 | 112.704 | 51.056 | 38.011 | 5.403 | 6.825 |
| `rel_full_45s` | `B_T20` | 3 | **309,007** | `[307747, 312383, 306889]` | 2.964 | 7.927 | 38.823 | 95.496 | 47.045 | 34.504 | 5.160 | 6.618 |

### Pairwise A/B Deltas (B vs A)

| Phase | `T` | TPS Δ | P99 Δ | Max Δ | Proc CPU/op Δ | Tokio CPU/op Δ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `rel_hotpath_2s` | 10 | **+3.73% (+15,974)** | −6.33% | −16.26% | −4.13% (−1.033 µs/op) | −4.67% (−0.934 µs/op) |
| `rel_hotpath_2s` | 20 | **+20.76% (+65,293)** | −23.11% | −17.64% | −16.73% (−7.441 µs/op) | −17.05% (−6.419 µs/op) |
| `rel_full_45s` | 10 | **+2.06% (+7,019)** | −0.20% | −11.94% | −1.67% (−0.632 µs/op) | −2.29% (−0.604 µs/op) |
| `rel_full_45s` | 20 | **+5.54% (+16,207)** | −3.62% | −15.27% | −7.85% (−4.010 µs/op) | −9.23% (−3.507 µs/op) |

### Release Tokio Context Switches (`thread_telemetry.csv`)

| Phase | Arm | `vol_cs/op` | `nonvol_cs/op` |
| --- | --- | ---: | ---: |
| `rel_hotpath_2s` | `A_T10` | 0.3430 | 0.0020 |
| `rel_hotpath_2s` | `B_T10` | 0.3440 | 0.0018 |
| `rel_hotpath_2s` | `A_T20` | 1.5431 | 0.2065 |
| `rel_hotpath_2s` | `B_T20` | 1.1462 | 0.1549 |
| `rel_full_45s` | `A_T10` | 0.3984 | 0.0119 |
| `rel_full_45s` | `B_T10` | 0.3907 | 0.0127 |
| `rel_full_45s` | `A_T20` | 1.1112 | 0.3836 |
| `rel_full_45s` | `B_T20` | 0.9489 | 0.2971 |

## Bench Diagnostics (Not Unprofiled Throughput Scores)

### Exact Window-Scoped Async MVCC Publication Counters (Both Arms)

| Phase | Arm | `calls` | `fast_path_in_order` (%) | `already_published` | `slow_path` (%) | `locks / call` | `repeat_lock / calls` | `notif_waits / call` | `spurious_wakeups / calls` (count) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bench_hotpath_2s` | `A_T10` | 767,552 | 100,733 (13.12%) | 0 | 666,819 (86.88%) | 3.0535 | 2.0535 | 1.1857 | 0.3179 (243,980) |
| `bench_hotpath_2s` | `B_T10` | 799,104 | 102,673 (12.85%) | 0 | 696,431 (87.15%) | **2.1729** | **1.1729** | 1.1733 | **0.3018** (241,175) |
| `bench_hotpath_2s` | `A_T20` | 581,936 | 42,581 (7.32%) | 0 | 539,355 (92.68%) | 3.2383 | 2.2383 | 1.3121 | 0.3941 (229,355) |
| `bench_hotpath_2s` | `B_T20` | 712,998 | 53,550 (7.51%) | 0 | 659,448 (92.49%) | **2.2060** | **1.2060** | 1.2061 | **0.2812** (200,510) |
| `bench_full_45s` | `A_T10` | 14,256,923 | 1,723,550 (12.09%) | 0 | 12,533,373 (87.91%) | 3.1749 | 2.1749 | 1.2958 | 0.4175 (5,952,959) |
| `bench_full_45s` | `B_T10` | 14,664,749 | 1,745,157 (11.90%) | 0 | 12,919,592 (88.10%) | **2.2701** | **1.2701** | 1.2701 | **0.3891** (5,706,412) |
| `bench_full_45s` | `A_T20` | 12,621,982 | 857,006 (6.79%) | 0 | 11,764,976 (93.21%) | 3.3413 | 2.3413 | 1.4092 | 0.4880 (6,159,202) |
| `bench_full_45s` | `B_T20` | 13,210,711 | 886,754 (6.71%) | 0 | 12,323,957 (93.29%) | **2.3788** | **1.3788** | 1.3788 | **0.4459** (5,890,664) |

### `mvcc_publish_commit_ts` Stage Probe, Producer Attribution (`0` Dropped), and `perf stat`

| Run ID | TPS | `probe_mean` (ms) | `probe_p50` (ms) | `probe_p99` (ms) | Tokio (µs/op) | Producer (µs/op) | Outside (µs/op) | `cs/op` | `mig/op` | Avg Tickets/Group |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bench_hotpath_2s_r1_A_T10` | 383,019 | 0.742 | 0.604 | 2.712 | 22.60 | 21.41 | 1.19 | 0.4675 | 0.00204 | 15.92 |
| `bench_hotpath_2s_r1_B_T10` | 398,995 | 0.706 | 0.583 | 2.713 | 21.51 | 21.03 | 0.48 | 0.4568 | 0.00232 | 16.85 |
| `bench_hotpath_2s_r1_A_T20` | 290,214 | 1.453 | 1.092 | 5.471 | 41.53 | 22.70 | 18.83 | 1.8859 | 0.20181 | 11.72 |
| `bench_hotpath_2s_r1_B_T20` | 355,830 | 0.818 | 0.565 | 3.689 | 34.17 | 23.16 | 11.02 | 1.3723 | 0.15556 | 15.13 |
| `bench_full_45s_r1_A_T10` | 316,789 | 1.013 | 0.761 | 4.578 | 29.14 | 23.98 | 5.16 | 0.6841 | 0.00811 | 16.13 |
| `bench_full_45s_r1_B_T10` | 325,850 | 0.958 | 0.706 | 4.567 | 27.89 | 24.48 | 3.41 | 0.6659 | 0.00788 | 17.18 |
| `bench_full_45s_r1_A_T20` | 280,461 | 1.103 | 0.707 | 5.064 | 41.48 | 24.10 | 17.38 | 1.5881 | 0.19895 | 14.45 |
| `bench_full_45s_r1_B_T20` | 293,540 | 0.951 | 0.549 | 5.142 | 37.78 | 24.44 | 13.33 | 1.4170 | 0.19542 | 15.78 |

### Mutex Lock Contention (`mutex_lock_summary.csv`, Cumulative Warmup + Window + Drain)

| Phase | Lock | `A_T10` (wait / cont% / hold) | `B_T10` (wait / cont% / hold) | `A_T20` (wait / cont% / hold) | `B_T20` (wait / cont% / hold) |
| --- | --- | --- | --- | --- | --- |
| `bench_hotpath_2s` | `mvcc_publication` | 3,140.8 ns / 30.74% (`hold=1,428.0 ns`) | **2,494.2 ns / 31.24%** (`hold=1,162.1 ns`) | 31,312.1 ns / 60.90% (`hold=6,798.8 ns`) | **21,973.0 ns / 61.55%** (`hold=4,790.0 ns`) |
| `bench_hotpath_2s` | `reservation_owner_admission` | 480.3 ns / 8.08% (`hold=1,331.5 ns`) | 557.0 ns / 8.53% (`hold=1,357.3 ns`) | 446.0 ns / 5.47% (`hold=1,488.7 ns`) | 465.0 ns / 6.60% (`hold=1,450.7 ns`) |
| `bench_hotpath_2s` | `resource_ledger_admission` | 327.1 ns / 9.82% (`hold=315.8 ns`) | 332.5 ns / 10.53% (`hold=319.8 ns`) | 328.4 ns / 9.61% (`hold=357.3 ns`) | 341.0 ns / 9.90% (`hold=317.4 ns`) |
| `bench_hotpath_2s` | `v8_coordinator_state_admission` | 193.0 ns / 6.48% (`hold=928.0 ns`) | 224.3 ns / 6.64% (`hold=933.1 ns`) | 207.7 ns / 4.65% (`hold=1,042.5 ns`) | 198.7 ns / 4.95% (`hold=1,006.3 ns`) |
| `bench_hotpath_2s` | `mvcc_sequencer` | 132.4 ns / 5.74% (`hold=282.1 ns`) | 142.2 ns / 5.71% (`hold=288.4 ns`) | 170.2 ns / 6.39% (`hold=331.0 ns`) | 187.4 ns / 7.25% (`hold=338.9 ns`) |
| `bench_full_45s` | `mvcc_publication` | 4,351.7 ns / 32.16% (`hold=1,809.8 ns`) | **3,715.2 ns / 32.71%** (`hold=1,578.0 ns`) | 25,591.9 ns / 50.92% (`hold=5,282.9 ns`) | **23,102.9 ns / 54.30%** (`hold=4,667.5 ns`) |
| `bench_full_45s` | `reservation_owner_admission` | 527.1 ns / 7.77% (`hold=1,571.0 ns`) | 537.7 ns / 8.06% (`hold=1,566.5 ns`) | 799.9 ns / 6.61% (`hold=1,861.7 ns`) | 826.0 ns / 6.98% (`hold=1,869.6 ns`) |
| `bench_full_45s` | `resource_ledger_admission` | 366.3 ns / 9.62% (`hold=372.2 ns`) | 353.6 ns / 9.31% (`hold=371.3 ns`) | 437.6 ns / 9.26% (`hold=379.9 ns`) | 465.7 ns / 9.28% (`hold=372.9 ns`) |
| `bench_full_45s` | `v8_coordinator_state_admission` | 255.4 ns / 6.39% (`hold=994.8 ns`) | 282.1 ns / 6.77% (`hold=994.3 ns`) | 300.5 ns / 5.05% (`hold=1,107.6 ns`) | 293.1 ns / 5.51% (`hold=1,141.9 ns`) |
| `bench_full_45s` | `mvcc_sequencer` | 122.7 ns / 5.12% (`hold=309.1 ns`) | 134.5 ns / 5.43% (`hold=321.1 ns`) | 145.6 ns / 5.29% (`hold=326.2 ns`) | 159.3 ns / 5.66% (`hold=340.4 ns`) |

## Archived Artifacts

- Summary & metadata: `summary.json`, `remote-exit.json`, `host-metadata.json`, `fio_summary.json`, `builds.json`, `plan.json`
- Tabular data: `runs.csv`, `thread_telemetry.csv`, `mutex_lock_summary.csv`, `mvcc_async_pub_summary.csv`, `wal_pipeline_summary.csv`, `perf_stat_summary.csv`
- `perf stat` captures: `perf_stat_bench_{hotpath_2s,full_45s}_r1_{A,B}_T{10,20}.txt` (8 files)
- Reproducibility & raw archive: `run_z3_v9_pr1011_ab.py`, `split_ssds_3.sh`, `v9-22vcpu-cli.patch`, `v9-22vcpu-cli-bench.patch`, `z3-v9-pr1011-ab.tgz`, `z3-v9-pr1011-ab.tgz.sha256`
