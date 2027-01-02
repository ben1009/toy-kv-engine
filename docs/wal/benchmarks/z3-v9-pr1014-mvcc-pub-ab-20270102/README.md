# PR #1014 Z3 22-vCPU 3-SSD MVCC Targeted Async Wakeup A/B Benchmark

This controlled same-host 32-run A/B benchmark isolates PR #1014 (`A = bb515427` pre-#1014 vs `B = 08408988` post-#1014; `git diff --stat bb515427..08408988` touches only `kv-engine/src/mvcc.rs`, `+550 / -244`) on `z3-highmem-22-highlssd` (22 SMT vCPUs across 11 physical cores, 3 independent NVMe Local SSDs, `4L2W`, `P=4`, `C=1024`, `1 KiB` values, `TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=3`, H4 off, default OS scheduling).

PR #1014 replaced `tokio::sync::Notify::notify_waiters()` with an ordered per-`commit_ts` async waiter map (`parked_async_publishers: BTreeMap<u64, Waker>`), popping only covered/poisoned waiters on frontier advancement or poison and executing both `Waker::wake()` and removed/replaced `Waker::drop()` strictly outside `self.publication`. **Production defaults (`PitrWriterFormat::V8`, `wal_v8_lane_count=1`) are unchanged.**

## Executive Summary

1. **Algorithmic counter targets hit 100%, but unprofiled Release mean TPS was lower on 4/4 cells (1/12 round wins total; `rel_full_45s T=10` was essentially flat at `−0.28%`)**:
   - **`spurious_wakeups`** dropped to **exact `0` (`0.000000`)** across all 4 Arm B `bench` runs (eliminating **6,136,140** wasted wakeups at `T=10` 45 s and **6,464,384** at `T=20` 45 s).
   - **`locks / call`** matched the theoretical projection:
     - `bench_hotpath_2s`: `T=10` `2.1600 -> 1.8991` (**−12.1%**), `T=20` `2.2654 -> 1.9290` (**−14.8%**).
     - `bench_full_45s`: `T=10` `2.2947 -> 1.9027` (**−17.1%** vs ~1.88 target), `T=20` `2.4158 -> 1.9329` (**−20.0%** vs ~1.93 target).
   - **Unprofiled Release A/B (3 interleaved rounds each — 1/12 wins for Arm B)**:
     - `rel_hotpath_2s T=10`: **`−1.47%`** (`446,923 -> 440,368 TPS`, 0/3 wins, P99 `+5.31%`, P99.9 `−7.95%`, Max `−14.48%`, Proc CPU `+0.04%`, Tokio CPU `−0.20%`).
     - `rel_hotpath_2s T=20`: **`−8.83%`** (`390,886 -> 356,371 TPS`, 0/3 wins, P99 `+23.45%`, P99.9 `+23.09%`, Max `+13.82%`, Proc CPU `+4.81%`, Tokio CPU `+3.92%`, Tokio `vol_cs/op` `+21.1%`).
     - `rel_full_45s T=10`: **`−0.28%`** (`348,878 -> 347,913 TPS`, 1/3 wins, P99 `−6.15%`, P99.9 `+1.69%` [`51.750 -> 52.623 ms`], Max `+9.42%`, Proc CPU `−0.97%`, Tokio CPU `−1.34%`).
     - `rel_full_45s T=20`: **`−3.83%`** (`311,963 -> 300,008 TPS`, 0/3 wins, P99 `−1.98%`, P99.9 `−2.42%`, Max `+16.02%`, Proc CPU `+1.93%`, Tokio CPU `+1.23%`, Tokio `vol_cs/op` `+15.7%`).
2. **Aggregate `mvcc_publication` hold time, contention, and stage-probe latency rose across all 4 diagnostic pairs**:
   - Even with both `Waker::wake()` and `Waker::drop()` executed strictly outside `self.publication`, **aggregate `mvcc_publication` hold time per op rose across all 4 pairs** (`+3.5%` [`1,190.7 -> 1,232.8 ns`], `+13.7%` [`4,202.6 -> 4,776.7 ns`], `+6.7%` [`1,457.5 -> 1,554.5 ns`], `+2.4%` [`4,214.3 -> 4,314.2 ns`]), and contention percentage rose across all 4 pairs (`31.50% -> 34.91%`, `57.65% -> 60.34%`, `30.56% -> 35.32%`, `51.99% -> 52.06%`).
   - **`mvcc_publish_commit_ts` mean stage-probe latency increased across all 4 pairs**: `2 s T=10` `0.685 -> 0.810 ms` (**+18.2%**), `2 s T=20` `0.579 -> 0.807 ms` (**+39.4%**), `45 s T=10` `0.905 -> 0.963 ms` (**+6.4%**), and `45 s T=20` `0.804 -> 0.896 ms` (**+11.4%**).
   - Approximate **per-acquisition** hold time (`est_hold_ns_per_op / acq_per_op`) also rose (`549.7 -> 647.5 ns` 2 s `T=10`, `1,849.7 -> 2,468.6 ns` 2 s `T=20`, `587.9 -> 754.6 ns` 45 s `T=10`, `1,617.2 -> 2,057.3 ns` 45 s `T=20`), **but this ratio is affected by the smaller acquisition denominator/mix**: removing short spurious re-locks raises the average even if the remaining critical sections were unchanged (for example, at `45 s T=20`, dividing Arm A's `4,214.3 ns/op` by Arm B's `2.097 acq/op` already yields ~`2,010 ns`).
   - `fast_path_in_order` also fell (`12.77% -> 10.04%` at 2 s `T=10`, `11.88% -> 9.73%` at 45 s `T=10`). Mutex overhead alone does not explain the full regression (notably at `45 s T=20`, where aggregate `wait/op` edged down `20,818.8 -> 20,624.4 ns` while Release TPS still dropped `−3.83%`). Candidate contributors include `BTreeMap<u64, Waker>` node allocation, traversal, and `pop_first()` rebalancing (versus `tokio::sync::Notify`'s stack-pinned intrusive waiter node), `cx.waker().clone()` under lock, `SmallVec<[Waker; 16]>` collection/spill, and altered Tokio scheduling/arrival order; exact sub-component shares are not separated without a flamegraph.
   - At `T=20`, Tokio voluntary context switches also jumped (`1.0708 -> 1.2970/op`, `+21.1%` on 2 s; `0.9470 -> 1.0956/op`, `+15.7%` on 45 s), while `perf stat` `cs/op` rose `1.251 -> 1.3665` (2 s) and `1.3321 -> 1.3534` (45 s) and `mig/op` rose `0.14186 -> 0.16719` (2 s) and `0.18656 -> 0.20781` (45 s).
3. **Decision & next steps (no PR 3 started yet)**:
   - Because PR #1014 posted lower mean Release TPS on 4/4 cells (`−1.47%` at `T=10` 2 s, `−8.83%` at `T=20` 2 s, `−0.28%` at `T=10` 45 s, `−3.83%` at `T=20` 45 s; 1/12 round wins) and increased aggregate `mvcc_publication` hold time per op across all 4 diagnostic pairs, retaining the `BTreeMap<u64, Waker>` implementation is not justified.
   - Revert PR #1014 back to PR #1011's `tokio::sync::Notify` (`bb515427`), defer any O(1) waiter ring, and proceed directly to **Atomic Frontier completion fast path** (evaluated on unprofiled Release TPS and aggregate `mvcc_publication` hold/wait per op).

> **Diagnostic caveats**:
> 1. `bench` runs enable `mutex_diagnostics`, stage probing, WAL CPU attribution, and `perf stat`; do not report `bench` TPS as unprofiled throughput scores.
> 2. `mutex_lock_summary.csv` is cumulative across warmup, measurement window, and post-deadline drain, whereas `mvcc_async_pub_summary.csv` is exact `[measure_start, measure_end]` delta.
> 3. `rel_full_45s` runs end with `3,545.6–7,184.8 MiB` unarchived WAL (`T=10`, 1–2 pending generations) and `4,049.4–4,081.5 MiB` (`T=20`, 1 pending generation); 45 s results do not certify 180 s steady-state archive equilibrium.
> 4. All 32/32 runs completed on the initial pass with zero retries, zero resume, zero `<not supported>` `perf stat` fields, and `0` dropped WAL producer attribution samples.
> 5. As noted in PR #1013, the shared `v9-22vcpu-cli*.patch:155` calls `claim_pitr_repository()` before `create_backup()` without ownership verification, so cleanup is already armed even if backup creation fails; this runner avoids that race via unique run paths and `--no-cleanup`, and the historical patches are preserved unchanged for provenance.

## Environment & Provenance

| Item | Value |
| --- | --- |
| Machine / zone | `z3-highmem-22-highlssd` / `us-east1-b` (22 vCPUs, 11 physical cores, 3 independent NVMe SSDs) |
| CPU / kernel | `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz` / `7.0.0-1022-gcp` |
| Rust compiler | `rustc 1.102.0-nightly (75a3786af 2026-11-30)` for all 4 builds (via `rust-toolchain`; host default outside checkout: `rustc 1.101.0 (4fe83d837 2026-12-22)`) |
| Arm A base commit (pre-#1014, PR #1013 HEAD) | `bb515427ec4b6b9a829a900aaf7a6eeb1cd4f7a7` |
| Arm B base commit (post-#1014) | `084089884c7a7e106669ff692b6d21cda845f6aa` |
| Shared Release CLI patch (`release_a`, `release_b`) | `v9-22vcpu-cli.patch` (`e7b65e559b1c0aa673504528d84e18998fb2c83a95a67f5671ce02cc973883a5`) |
| Shared Bench CLI patch (`bench_a`, `bench_b`) | `v9-22vcpu-cli-bench.patch` (`ea84339efcde5c0e6bfbff78374e74c41c7521763ad72325e7821177578346fb`) |
| Fixed workload config | `4L2W` (`W/lane=256`, `W_total=1024`), `P=4`, `C=1024`, `1 KiB`, `1 GiB/lane` segment, `2 GiB` SST, `memtable_limit=8`, `20 GiB` spool, `Archive C=3`, H4 off, default OS scheduling |
| Upfront 3-SSD `fio` gate | **PASS** (`ssd0=1258.46 MiB/s / 17.83 µs`, `ssd1=1239.74 MiB/s / 18.98 µs`, `ssd2=1366.50 MiB/s / 14.51 µs`, `bw_diff_ratio=0.0928`) |
| Archive tarball SHA-256 | `8cf737d100b8ac70fd3c349c340643d4348361d21518e5b698abe6bb5c96c3e4` (`z3-v9-pr1014-ab.tgz`, `complete: true`, `failed: false`, 32/32 ok) |

## Unprofiled Release Controls (`rel_hotpath_2s`, `rel_full_45s`)

| Phase | Arm | Runs | TPS | Raw Round TPS | P50 (ms) | P99 (ms) | P99.9 (ms) | Raw Round P99.9 (ms) | Max (ms) | Proc CPU (µs/op) | Tokio (µs/op) | Worker (µs/op) | WA |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| `rel_hotpath_2s` | `A_T10` | 3 | **446,923** | `[444690, 447229, 448852]` | 2.186 | 3.874 | 5.552 | `[5.132, 5.699, 5.826]` | 7.229 | 24.001 | 19.118 | 4.085 | 3.655 |
| `rel_hotpath_2s` | `B_T10` | 3 | 440,368 | `[442051, 437570, 441484]` | 2.231 | 4.080 | 5.111 | `[4.353, 5.249, 5.732]` | 6.182 | 24.011 | 19.079 | 4.134 | 3.672 |
| `rel_hotpath_2s` | `A_T20` | 3 | **390,886** | `[395328, 378029, 399301]` | 2.487 | 5.247 | 6.537 | `[6.059, 7.264, 6.289]` | 8.675 | 36.196 | 30.467 | 4.648 | 3.789 |
| `rel_hotpath_2s` | `B_T20` | 3 | 356,371 | `[359924, 356762, 352426]` | 2.649 | 6.477 | 8.046 | `[7.864, 7.954, 8.321]` | 9.875 | 37.936 | 31.662 | 5.005 | 3.994 |
| `rel_full_45s` | `A_T10` | 3 | **348,878** | `[349717, 350044, 346873]` | 2.574 | 6.909 | 51.750 | `[54.617, 42.308, 58.326]` | 130.940 | 37.020 | 25.666 | 4.647 | 6.596 |
| `rel_full_45s` | `B_T10` | 3 | 347,913 | `[346971, 348892, 347876]` | 2.632 | 6.485 | 52.623 | `[59.412, 47.639, 50.819]` | 143.268 | 36.663 | 25.323 | 4.640 | 6.581 |
| `rel_full_45s` | `A_T20` | 3 | **311,963** | `[312204, 311890, 311795]` | 2.936 | 7.897 | 34.823 | `[33.928, 33.765, 36.776]` | 85.755 | 46.747 | 34.324 | 5.110 | 6.583 |
| `rel_full_45s` | `B_T20` | 3 | 300,008 | `[300023, 299916, 300086]` | 3.081 | 7.741 | 33.979 | `[35.209, 34.794, 31.934]` | 99.491 | 47.651 | 34.745 | 5.349 | 6.750 |

### Pairwise A/B Deltas (B vs A)

| Phase | `T` | TPS Δ (wins) | P99 Δ | P99.9 Δ | Max Δ | Proc CPU/op Δ | Tokio CPU/op Δ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `rel_hotpath_2s` | 10 | **−1.47% (−6,555, 0/3)** | +5.31% | −7.95% | −14.48% | +0.04% (+0.009 µs/op) | −0.20% (−0.039 µs/op) |
| `rel_hotpath_2s` | 20 | **−8.83% (−34,515, 0/3)** | +23.45% | +23.09% | +13.82% | +4.81% (+1.740 µs/op) | +3.92% (+1.195 µs/op) |
| `rel_full_45s` | 10 | **−0.28% (−965, 1/3)** | −6.15% | +1.69% | +9.42% | −0.97% (−0.357 µs/op) | −1.34% (−0.343 µs/op) |
| `rel_full_45s` | 20 | **−3.83% (−11,955, 0/3)** | −1.98% | −2.42% | +16.02% | +1.93% (+0.904 µs/op) | +1.23% (+0.421 µs/op) |

### Release Tokio Context Switches (`thread_telemetry.csv`)

| Phase | Arm | `vol_cs/op` | `nonvol_cs/op` |
| --- | --- | ---: | ---: |
| `rel_hotpath_2s` | `A_T10` | 0.3292 | 0.0018 |
| `rel_hotpath_2s` | `B_T10` | 0.3325 | 0.0016 |
| `rel_hotpath_2s` | `A_T20` | 1.0708 | 0.1501 |
| `rel_hotpath_2s` | `B_T20` | 1.2970 | 0.1496 |
| `rel_full_45s` | `A_T10` | 0.3889 | 0.0126 |
| `rel_full_45s` | `B_T10` | 0.3877 | 0.0117 |
| `rel_full_45s` | `A_T20` | 0.9470 | 0.2992 |
| `rel_full_45s` | `B_T20` | 1.0956 | 0.2949 |

## Bench Diagnostics (Not Unprofiled Throughput Scores)

### Exact Window-Scoped Async MVCC Publication Counters (Both Arms)

| Phase | Arm | `calls` | `fast_path_in_order` (%) | `already_published` | `slow_path` (%) | `locks / call` | `repeat_lock / calls` | `notif_waits / call` | `spurious_wakeups / calls` (count) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bench_hotpath_2s` | `A_T10` | 802,853 | 102,507 (12.77%) | 0 | 700,346 (87.23%) | 2.1600 | 1.1600 | 1.1602 | 0.287900 (231,141) |
| `bench_hotpath_2s` | `B_T10` | 789,969 | 79,334 (10.04%) | 0 | 710,635 (89.96%) | **1.8991** | **0.8991** | 0.8996 | **0.000000** (0) |
| `bench_hotpath_2s` | `A_T20` | 725,618 | 57,356 (7.90%) | 0 | 668,262 (92.10%) | 2.2654 | 1.2654 | 1.2655 | 0.344500 (249,998) |
| `bench_hotpath_2s` | `B_T20` | 706,319 | 49,914 (7.07%) | 0 | 656,405 (92.93%) | **1.9290** | **0.9290** | 0.9293 | **0.000000** (0) |
| `bench_full_45s` | `A_T10` | 14,839,073 | 1,762,720 (11.88%) | 0 | 13,076,353 (88.12%) | 2.2947 | 1.2947 | 1.2947 | 0.413500 (6,136,140) |
| `bench_full_45s` | `B_T10` | 14,892,323 | 1,449,201 (9.73%) | 0 | 13,443,122 (90.27%) | **1.9027** | **0.9027** | 0.9027 | **0.000000** (0) |
| `bench_full_45s` | `A_T20` | 13,353,354 | 912,130 (6.83%) | 0 | 12,441,224 (93.17%) | 2.4158 | 1.4158 | 1.4158 | 0.484100 (6,464,384) |
| `bench_full_45s` | `B_T20` | 13,203,436 | 885,625 (6.71%) | 0 | 12,317,811 (93.29%) | **1.9329** | **0.9329** | 0.9329 | **0.000000** (0) |

### `mvcc_publish_commit_ts` Stage Probe, Producer Attribution (`0` Dropped), and `perf stat`

| Run ID | TPS | `probe_mean` (ms) | `probe_p50` (ms) | `probe_p99` (ms) | Tokio (µs/op) | Producer (µs/op) | Outside (µs/op) | `cs/op` | `mig/op` | Avg Tickets/Group |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bench_hotpath_2s_r1_A_T10` | 400,867 | 0.685 | 0.562 | 2.411 | 21.67 | 21.27 | 0.41 | 0.4426 | 0.00218 | 16.68 |
| `bench_hotpath_2s_r1_B_T10` | 394,457 | 0.810 | 0.688 | 2.842 | 21.54 | 21.50 | 0.04 | 0.4446 | 0.00275 | 16.23 |
| `bench_hotpath_2s_r1_A_T20` | 362,198 | 0.579 | 0.408 | 2.809 | 33.11 | 23.20 | 9.91 | 1.251 | 0.14186 | 16.13 |
| `bench_hotpath_2s_r1_B_T20` | 352,464 | 0.807 | 0.568 | 3.838 | 34.00 | 23.08 | 10.92 | 1.3665 | 0.16719 | 15.06 |
| `bench_full_45s_r1_A_T10` | 329,208 | 0.905 | 0.646 | 4.544 | 27.95 | 24.45 | 3.51 | 0.666 | 0.00759 | 17.30 |
| `bench_full_45s_r1_B_T10` | 330,898 | 0.963 | 0.712 | 3.953 | 27.63 | 24.18 | 3.45 | 0.6458 | 0.00754 | 17.29 |
| `bench_full_45s_r1_A_T20` | 296,719 | 0.804 | 0.495 | 4.742 | 37.08 | 24.33 | 12.75 | 1.3321 | 0.18656 | 16.31 |
| `bench_full_45s_r1_B_T20` | 293,384 | 0.896 | 0.536 | 4.490 | 36.95 | 24.38 | 12.57 | 1.3534 | 0.20781 | 15.97 |

### Mutex Lock Contention (`mutex_lock_summary.csv`, Cumulative Warmup + Window + Drain)

| Phase | Lock | `A_T10` (wait / cont% / hold / acq / `hold/acq`) | `B_T10` (wait / cont% / hold / acq / `hold/acq`) | `A_T20` (wait / cont% / hold / acq / `hold/acq`) | `B_T20` (wait / cont% / hold / acq / `hold/acq`) |
| --- | --- | --- | --- | --- | --- |
| `bench_hotpath_2s` | `mvcc_publication` | 2,461.0 ns / 31.50% / 1,190.7 ns / 2.166 / **549.7 ns** | 2,610.8 ns / 34.91% / 1,232.8 ns / 1.904 / **647.5 ns** (+17.8%) | 19,124.1 ns / 57.65% / 4,202.6 ns / 2.272 / **1,849.7 ns** | 21,061.3 ns / 60.34% / 4,776.7 ns / 1.935 / **2,468.6 ns** (+33.5%) |
| `bench_hotpath_2s` | `reservation_owner_admission` | 475.0 ns / 8.45% / 1,374.5 ns / 1.002 / 1,371.8 ns | 438.9 ns / 7.90% / 1,251.1 ns / 1.002 / 1,248.6 ns | 519.5 ns / 6.76% / 1,550.0 ns / 1.003 / 1,545.4 ns | 496.4 ns / 6.90% / 1,520.1 ns / 1.003 / 1,515.6 ns |
| `bench_hotpath_2s` | `resource_ledger_admission` | 336.7 ns / 10.70% / 333.1 ns / 1.004 / 331.8 ns | 255.3 ns / 9.56% / 303.8 ns / 1.004 / 302.6 ns | 376.1 ns / 9.71% / 333.8 ns / 1.005 / 332.1 ns | 349.7 ns / 10.31% / 319.0 ns / 1.005 / 317.4 ns |
| `bench_hotpath_2s` | `v8_coordinator_state_admission` | 229.0 ns / 5.46% / 917.5 ns / 1.002 / 915.7 ns | 224.3 ns / 5.86% / 935.1 ns / 1.002 / 933.2 ns | 243.0 ns / 5.55% / 1,049.8 ns / 1.003 / 1,046.7 ns | 221.4 ns / 5.00% / 1,058.5 ns / 1.003 / 1,055.3 ns |
| `bench_full_45s` | `mvcc_publication` | 3,350.7 ns / 30.56% / 1,457.5 ns / 2.479 / **587.9 ns** | 3,654.6 ns / 35.32% / 1,554.5 ns / 2.060 / **754.6 ns** (+28.4%) | 20,818.8 ns / 51.99% / 4,214.3 ns / 2.606 / **1,617.2 ns** | 20,624.4 ns / 52.06% / 4,314.2 ns / 2.097 / **2,057.3 ns** (+27.2%) |
| `bench_full_45s` | `reservation_owner_admission` | 522.8 ns / 7.60% / 1,482.6 ns / 1.085 / 1,366.5 ns | 566.8 ns / 8.09% / 1,571.0 ns / 1.084 / 1,449.3 ns | 826.1 ns / 7.10% / 1,859.4 ns / 1.086 / 1,712.2 ns | 803.0 ns / 6.77% / 1,843.1 ns / 1.086 / 1,697.1 ns |
| `bench_full_45s` | `resource_ledger_admission` | 321.5 ns / 8.51% / 327.1 ns / 1.087 / 300.9 ns | 374.0 ns / 9.21% / 354.6 ns / 1.085 / 326.8 ns | 453.7 ns / 9.50% / 360.0 ns / 1.088 / 330.9 ns | 428.0 ns / 8.80% / 336.3 ns / 1.088 / 309.1 ns |
| `bench_full_45s` | `v8_coordinator_state_admission` | 279.8 ns / 6.80% / 1,007.4 ns / 1.085 / 928.5 ns | 264.9 ns / 6.77% / 1,022.4 ns / 1.083 / 944.0 ns | 305.5 ns / 5.66% / 1,172.9 ns / 1.085 / 1,081.0 ns | 283.1 ns / 5.58% / 1,141.4 ns / 1.085 / 1,052.0 ns |

Notice that `reservation_owner_admission`, `resource_ledger_admission`, and `v8_coordinator_state_admission` stayed essentially flat across Arms A and B, indicating that the observed aggregate `hold/op` increases (`+2.4%` to `+13.7%`) and acquisition-mix-affected `hold/acq` shifts occur in `mvcc_publication` rather than in the other tracked mutexes.

## Verified GCP Cleanup

After local SHA-256 verification and full archive validation (`32/32` ok, `8/8` valid `perf stat`, `0` dropped WAL producer samples), `terraform destroy` destroyed all 5 temporary resources (VM, lifetime anchor, SSH firewall rule, subnet, isolated VPC). Follow-up `gcloud` absence audit returned `instances=[]`, `disks=[]`, `fws=[]`, `subnets=[]`, and `nets=[]`.
