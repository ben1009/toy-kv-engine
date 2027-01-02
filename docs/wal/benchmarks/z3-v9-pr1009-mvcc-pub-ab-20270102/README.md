# PR #1009 Z3 22-vCPU 3-SSD MVCC Async Publication A/B Benchmark

This controlled same-host 32-run A/B benchmark isolates PR #1009 (`A = 7fb74e3b` pre-#1009 vs `B = 606f36c7` post-#1009, with no other optimizations stacked) on `z3-highmem-22-highlssd` (22 SMT vCPUs across 11 physical cores, 3 independent NVMe Local SSDs, `4L2W`, `P=4`, `C=1024`, `1 KiB` values, `TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=3`, H4 off, default OS scheduling).

It measures both unprofiled Release throughput/latency across 3 interleaved rounds and PR #1009's exact `[measure_start, measure_end]` async MVCC publication counters (`fast_path_in_order`, `repeat_lock_acquisitions`, `spurious_wakeups`), the `mvcc_publish_commit_ts` stage probe, and newly visible `mvcc_publication` mutex contention. **Production defaults (`PitrWriterFormat::V8`, `wal_v8_lane_count=1`) are unchanged.**

## Executive Summary

1. **Unprofiled Release A/B (3 interleaved rounds each)**:
   - **`rel_hotpath_2s`**: `T=10` improved **`+2.11%`** (`415,704 -> 424,467 TPS`, P99 `−2.09%`, Proc CPU `−1.77%`). `T=20` was **`−4.28%`** (`317,258 -> 303,693 TPS`, P99 `+4.53%`), with high run-to-run variance on 2 s windows (`A_T20`: `[304,638, 301,733, 345,404]`; `B_T20`: `[282,390, 302,925, 325,764]`).
   - **`rel_full_45s`**: `T=10` improved **`+1.56%`** (`333,261 -> 338,458 TPS`, P99 `−0.68%`, Proc CPU `−1.18%`). `T=20` improved **`+3.03%`** (`284,607 -> 293,225 TPS`, P99 `−3.79%`, Proc CPU `−2.62%`, Tokio `vol_cs/op` `1.1651 -> 1.0811`, `nonvol_cs/op` `0.3966 -> 0.3684`).
2. **The three decision metrics (Arm B `bench`, exact `[measure_start, measure_end]` delta, excluding warmup and drain) explain why the fast path alone yields modest gains**:
   - **`fast_path_in_order / calls`**: **`12.87%`** (`T=10` 2 s), **`7.34%`** (`T=20` 2 s), **`12.10%`** (`T=10` 45 s), **`6.65%`** (`T=20` 45 s); `fast_path_already_published = 0` across all 4 runs. **`87.1%–93.4%`** of calls still enter the slow path.
   - **`repeat_lock_acquisitions / calls`**: **`2.053×`** (`T=10` 2 s), **`2.235×`** (`T=20` 2 s), **`2.166×`** (`T=10` 45 s), **`2.341×`** (`T=20` 45 s) — totaling **`3.05–3.34` locks/call** (`29.5M–31.2M` repeat lock acquisitions per 45 s run).
   - **`spurious_wakeups / calls`** (ineffective logical notifications observed upon re-checking under `self.publication`, not OS thread wakeups): **`0.3116`** (`T=10` 2 s), **`0.3907`** (`T=20` 2 s), **`0.4088`** (`T=10` 45 s, `5.89M`), **`0.4841`** (`T=20` 45 s, `6.10M`).
3. **Newly exposed #1 mutex hotspot — `mvcc_publication`**:
   - Prior to PR #1009, `publish_commit_ts_async` called raw `self.publication.lock()`, so `mvcc_publication` reported `acq=0` in Arm A and earlier experiments.
   - Routing it through `mutex_diagnostics::lock` on Arm B exposes severe convoy contention:
     - `bench_hotpath_2s`: `T=10` `3,581 ns/op` wait (`34.69%` contended) → `T=20` **`29,206 ns/op`** (`60.59%` contended, `wait_p99 = 131.1 µs`).
     - `bench_full_45s`: `T=10` `3,866 ns/op` wait (`29.57%` contended) → `T=20` **`27,744 ns/op`** (`53.42%` contended, `wait_p99 = 131.1 µs`) — **35.5×** higher wait and **8.1×** higher contention than `reservation_owner_admission` (`781 ns/op`, `6.59%`).
4. **Next step**: Prioritize **per-`commit_ts` targeted async wakeup** in `LsmMvccInner` (replacing global `async_publication_changed.notify_waiters()` broadcasts and evaluating ways to cut slow-path lock round-trips) ahead of `WalV8AsyncDurabilityWaiter`.

> **Diagnostic caveats**:
> 1. `mutex_lock_diagnostics` is cumulative across warmup, measurement window, and post-deadline drain (explaining `3.41–3.58 acq/op` on `bench_full_45s` vs the window-scoped `3.17–3.34 locks/call` in `async_counters`).
> 2. `bench` Arm B incurs extra instrumentation overhead relative to `bench` Arm A because Arm B newly routes `3.06–3.58` `mvcc_publication` acquisitions/op through `mutex_diagnostics::lock` (Arm A reported `acq=0`). Do not interpret `bench` TPS differences as unprofiled throughput regressions.

## Environment & Provenance

| Item | Value |
| --- | --- |
| Machine / zone | `z3-highmem-22-highlssd` / `us-east1-b` (22 vCPUs, 11 physical cores, 3 independent NVMe SSDs) |
| CPU / kernel | `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz` / `7.0.0-1022-gcp` |
| Rust compiler | `rustc 1.102.0-nightly (75a3786af 2026-11-30)` for all 4 builds (via `rust-toolchain`; host default outside checkout: `rustc 1.101.0 (4fe83d837 2026-12-22)`) |
| Arm A base commit (pre-#1009) | `7fb74e3b886bfaa1e0ad4c191459965a1d5441f8` |
| Arm B base commit (post-#1009) | `606f36c70c34d452079daa9d2d84455b1142776b` |
| `release_a` patch | `v9-22vcpu-cli-a.patch` (`a89a83c23660b9b79b54010be6709e64e88a6fafc174b3b89294a7b8a503fbb9`) |
| `bench_a` patch | `v9-22vcpu-cli-bench-a.patch` (`6ddd95c98b8faee8a74aaa173e2fda31bef6b2af9fa82e8e26b10bc4e129f515`) |
| `release_b` patch | `v9-22vcpu-cli-b.patch` (`e7b65e559b1c0aa673504528d84e18998fb2c83a95a67f5671ce02cc973883a5`) |
| `bench_b` patch | `v9-22vcpu-cli-bench-b.patch` (`ea84339efcde5c0e6bfbff78374e74c41c7521763ad72325e7821177578346fb`) |
| Fixed workload config | `4L2W` (`W/lane=256`, `W_total=1024`), `P=4`, `C=1024`, `1 KiB`, `1 GiB/lane` segment, `2 GiB` SST, `memtable_limit=8`, `20 GiB` spool, `Archive C=3`, H4 off, default OS scheduling |
| Upfront 3-SSD `fio` gate | **PASS** (`ssd0=1368.9 MiB/s / 14.61 µs`, `ssd1=1361.14 MiB/s / 14.38 µs`, `ssd2=1350.09 MiB/s / 14.19 µs`, `bw_diff=1.37%`) |
| Archive tarball SHA-256 | `c02a1062dd79fe026cdb72aaf12bdacd8462848815d7e9d676892f1b3a531ec9` (`z3-v9-pr1009-ab.tgz`, `complete: true`, `failed: false`, 32/32 ok) |

Note: Arm B patches (`*-b.patch`) are minimal rebases of the Arm A CLI patches across PR #1009's `mvcc_async_pub_start` context in `write-perf.rs`, keeping `mvcc_async_pub_start` immediately before `phase.store(1, Ordering::Release)` and `mvcc_async_pub_end` immediately after `phase.store(2, Ordering::Release)`.

Note: Post-experiment, two defensive fixes were applied to `run_z3_v9_pr1009_ab.py` (6-tuple return on post-startup `spool_overflow` and binary SHA-256 verification on `--resume`). All 32 benchmark runs completed cleanly without overflow or resume, so the historical archive is unaltered.

## Unprofiled Release Controls (`rel_hotpath_2s`, `rel_full_45s`)

| Phase | Arm | Runs | TPS | Raw Round TPS | P50 (ms) | P99 (ms) | P99.9 (ms) | Max (ms) | Proc CPU (µs/op) | Tokio (µs/op) | Worker (µs/op) | WA |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `rel_hotpath_2s` | `A_T10` | 3 | 415,704 | `[413726, 409826, 423559]` | 2.373 | 4.352 | 5.618 | 7.158 | 25.676 | 20.558 | 4.355 | 3.795 |
| `rel_hotpath_2s` | `B_T10` | 3 | **424,467** | `[417394, 427226, 428779]` | 2.311 | 4.261 | 5.374 | 7.452 | 25.221 | 20.185 | 4.256 | 3.752 |
| `rel_hotpath_2s` | `A_T20` | 3 | 317,258 | `[304638, 301733, 345404]` | 2.946 | 7.356 | 8.726 | 10.095 | 44.373 | 37.603 | 5.484 | 4.240 |
| `rel_hotpath_2s` | `B_T20` | 3 | 303,693 | `[282390, 302925, 325764]` | 3.071 | 7.689 | 9.277 | 10.824 | 45.232 | 38.220 | 5.680 | 4.312 |
| `rel_full_45s` | `A_T10` | 3 | 333,261 | `[331242, 330585, 337958]` | 2.725 | 7.002 | 52.223 | 137.652 | 38.614 | 26.935 | 4.835 | 6.793 |
| `rel_full_45s` | `B_T10` | 3 | **338,458** | `[334493, 341388, 339492]` | 2.675 | 6.955 | 48.318 | 150.939 | 38.158 | 26.617 | 4.775 | 6.714 |
| `rel_full_45s` | `A_T20` | 3 | 284,607 | `[283015, 289847, 280957]` | 3.201 | 8.522 | 38.567 | 89.167 | 52.772 | 39.492 | 5.525 | 6.927 |
| `rel_full_45s` | `B_T20` | 3 | **293,225** | `[289962, 297129, 292583]` | 3.110 | 8.199 | 36.418 | 102.159 | 51.389 | 38.377 | 5.383 | 6.815 |

### Pairwise A/B Deltas (B vs A)

| Phase | `T` | TPS Δ | P99 Δ | Proc CPU/op Δ | Tokio CPU/op Δ |
| --- | ---: | ---: | ---: | ---: | ---: |
| `rel_hotpath_2s` | 10 | **+2.11% (+8,763)** | −2.09% | −1.77% (−0.455 µs/op) | −0.374 µs/op |
| `rel_hotpath_2s` | 20 | −4.28% (−13,565) | +4.53% | +1.94% (+0.859 µs/op) | +0.618 µs/op |
| `rel_full_45s` | 10 | **+1.56% (+5,196)** | −0.68% | −1.18% (−0.457 µs/op) | −0.318 µs/op |
| `rel_full_45s` | 20 | **+3.03% (+8,618)** | −3.79% | −2.62% (−1.383 µs/op) | −1.114 µs/op |

### Release Tokio Context Switches (`thread_telemetry.csv`)

| Phase | Arm | `vol_cs/op` | `nonvol_cs/op` |
| --- | --- | ---: | ---: |
| `rel_hotpath_2s` | `A_T10` | 0.3712 | 0.0010 |
| `rel_hotpath_2s` | `B_T10` | 0.3474 | 0.0023 |
| `rel_hotpath_2s` | `A_T20` | 1.5096 | 0.2041 |
| `rel_hotpath_2s` | `B_T20` | 1.6257 | 0.2034 |
| `rel_full_45s` | `A_T10` | 0.4166 | 0.0114 |
| `rel_full_45s` | `B_T10` | 0.4004 | 0.0108 |
| `rel_full_45s` | `A_T20` | 1.1651 | 0.3966 |
| `rel_full_45s` | `B_T20` | 1.0811 | 0.3684 |

## Bench Diagnostics (Not Unprofiled Throughput Scores)

### Exact Window-Scoped Async MVCC Publication Counters (Arm B)

| Phase | Arm | `calls` | `fast_path_in_order` (%) | `already_published` | `slow_path` (%) | `locks / call` | `repeat_lock / calls` | `notif_waits / call` | `spurious_wakeups / calls` (count) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bench_hotpath_2s` | `B_T10` | 744,645 | 95,820 (**12.87%**) | 0 | 648,825 (87.13%) | 3.0527 | **2.0527** | 1.1819 | **0.3116** (232,008) |
| `bench_hotpath_2s` | `B_T20` | 603,451 | 44,300 (**7.34%**) | 0 | 559,151 (92.66%) | 3.2347 | **2.2347** | 1.3087 | **0.3907** (235,758) |
| `bench_full_45s` | `B_T10` | 14,402,440 | 1,742,699 (**12.10%**) | 0 | 12,659,741 (87.90%) | 3.1660 | **2.1660** | 1.2870 | **0.4088** (5,888,105) |
| `bench_full_45s` | `B_T20` | 12,597,555 | 837,757 (**6.65%**) | 0 | 11,759,798 (93.35%) | 3.3405 | **2.3405** | 1.4070 | **0.4841** (6,098,620) |

### `mvcc_publish_commit_ts` Stage Probe, Producer Attribution (`0` Dropped), and `perf stat`

| Run ID | TPS | `probe_mean` (ms) | `probe_p50` (ms) | `probe_p99` (ms) | Tokio (µs/op) | Producer (µs/op) | Outside (µs/op) | `cs/op` | `mig/op` | Avg Tickets/Group |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bench_hotpath_2s_r1_A_T10` | 390,847 | 0.786 | 0.677 | 2.560 | 22.16 | 21.08 | 1.09 | 0.4576 | 0.00210 | 16.87 |
| `bench_hotpath_2s_r1_B_T10` | 371,710 | 0.829 | 0.672 | 2.949 | 23.12 | 21.44 | 1.67 | 0.4981 | 0.00225 | 15.06 |
| `bench_hotpath_2s_r1_A_T20` | 343,529 | 0.897 | 0.623 | 4.306 | 36.94 | 22.97 | 13.97 | 1.4241 | 0.13870 | 14.60 |
| `bench_hotpath_2s_r1_B_T20` | 300,949 | 1.398 | 0.994 | 5.338 | 40.72 | 22.87 | 17.84 | 1.7941 | 0.18536 | 12.40 |
| `bench_full_45s_r1_A_T10` | 323,692 | 1.021 | 0.763 | 4.363 | 28.57 | 24.30 | 4.27 | 0.6698 | 0.00796 | 16.86 |
| `bench_full_45s_r1_B_T10` | 320,017 | 1.003 | 0.748 | 4.263 | 29.00 | 24.15 | 4.85 | 0.6672 | 0.00740 | 16.27 |
| `bench_full_45s_r1_A_T20` | 280,947 | 1.081 | 0.649 | 5.374 | 41.54 | 24.39 | 17.15 | 1.5463 | 0.18899 | 14.60 |
| `bench_full_45s_r1_B_T20` | 279,915 | 1.127 | 0.720 | 5.293 | 41.56 | 23.94 | 17.62 | 1.6408 | 0.21571 | 14.41 |

### Mutex Lock Contention (`mutex_lock_summary.csv`, Cumulative Warmup + Window + Drain)

| Phase | Lock | `A_T10` (wait / cont%) | `B_T10` (wait / cont%) | `A_T20` (wait / cont%) | `B_T20` (wait / cont%) |
| --- | --- | --- | --- | --- | --- |
| `bench_hotpath_2s` | `mvcc_publication` | not instrumented (`acq=0`) | **3,580.6 ns / 34.69%** (`hold=1,556.5 ns`) | not instrumented (`acq=0`) | **29,205.5 ns / 60.59%** (`hold=6,522.2 ns`) |
| `bench_hotpath_2s` | `reservation_owner_admission` | 445.1 ns / 8.09% | 374.1 ns / 7.47% | 484.5 ns / 5.89% | 427.4 ns / 5.32% |
| `bench_hotpath_2s` | `resource_ledger_admission` | 307.0 ns / 9.70% | 273.2 ns / 9.73% | 352.8 ns / 10.14% | 319.2 ns / 9.29% |
| `bench_hotpath_2s` | `mvcc_sequencer` | 135.9 ns / 5.64% | 130.1 ns / 5.66% | 173.7 ns / 6.99% | 149.1 ns / 6.35% |
| `bench_full_45s` | `mvcc_publication` | not instrumented (`acq=0`) | **3,865.6 ns / 29.57%** (`hold=1,678.3 ns`) | not instrumented (`acq=0`) | **27,744.0 ns / 53.42%** (`hold=5,703.0 ns`) |
| `bench_full_45s` | `reservation_owner_admission` | 554.6 ns / 7.94% | 512.9 ns / 7.44% | 846.3 ns / 6.77% | 780.8 ns / 6.59% |
| `bench_full_45s` | `resource_ledger_admission` | 355.7 ns / 9.18% | 328.1 ns / 8.64% | 484.8 ns / 9.31% | 443.6 ns / 9.24% |
| `bench_full_45s` | `mvcc_sequencer` | 141.1 ns / 5.25% | 111.4 ns / 5.06% | 169.8 ns / 5.81% | 124.2 ns / 4.80% |

## Archived Artifacts

- Summary & metadata: `summary.json`, `remote-exit.json`, `host-metadata.json`, `fio_summary.json`, `builds.json`, `plan.json`
- Tabular data: `runs.csv`, `thread_telemetry.csv`, `mutex_lock_summary.csv`, `mvcc_async_pub_summary.csv`, `wal_pipeline_summary.csv`, `perf_stat_summary.csv`
- `perf stat` captures: `perf_stat_bench_{hotpath_2s,full_45s}_r1_{A,B}_T{10,20}.txt` (8 files)
- Reproducibility & raw archive: `run_z3_v9_pr1009_ab.py`, `split_ssds_3.sh`, `v9-22vcpu-cli-a.patch`, `v9-22vcpu-cli-bench-a.patch`, `v9-22vcpu-cli-b.patch`, `v9-22vcpu-cli-bench-b.patch`, `z3-v9-pr1009-ab.tgz`, `z3-v9-pr1009-ab.tgz.sha256`
