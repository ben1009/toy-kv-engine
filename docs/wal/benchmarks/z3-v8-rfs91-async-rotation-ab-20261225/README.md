# Z3 Single-SSD A/B/C Verification: RFS9.1 vs RFS8 (PR #864)

Same-host 30-run counterbalanced A/B/C verification comparing:
- **Arm A (RFS8 baseline)**: `36b9420a30b3058e13bfa3a85b1074300bbad237` (pre-#861 `main`, zero-env default)
- **Arm B (RFS9.1 zero-env default)**: `80e637a040ad034a1f9e33517eb58a49c8ca4a08` (PR #864 merged, async rotation on open-engine admitted retries + single-flight rotation coalescing + proactive flush + `ArchiveTransferMode::Auto` [`FICLONE` with copy fallback] + V8 `write_batch` auto-rotation)
- **Arm C (RFS9.1 + `hard_link`)**: `80e637a040ad034a1f9e33517eb58a49c8ca4a08` with `TOYKV_PITR_ARCHIVE_TRANSFER_MODE=hard_link`

All runs executed on a single NVMe Local SSD (`/dev/nvme1n1`, `ext4`, `rw,noatime`) on a GCP `z3-highmem-16-highlssd` host in `us-east1-b` (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, Linux `7.0.0-1022-gcp`, 125.8 GiB RAM, `rustc 1.102.0-nightly (75a3786af 2026-11-30)`), using 512 MiB WAL segments, 512 MiB target SST size, C512, 8 Tokio workers, `memtable_limit=8`, and `compaction=none`.

> **Verdict — RFS9.1 (`80e637a0`) Completely Fixes the PR #863 Sync-Archive Regression:**
> - Across all **74/74** diagnostic and sustained-30s rotation events (Arm A: 8/8, Arm B: 32/32, Arm C: 34/34), **`archive_async_enqueued = True`** with **`0` synchronous fallbacks** (vs `37/44` synchronous fallbacks on Arms B/C in PR #863). Every event enqueued at queue depth **`1/4`** with max backpressure wait **`0.0010 ms`**, and **`74/74`** incremental-seal hits (`0` quota pauses, `0` fallbacks).
> - On formal `1 KiB`, **Arm B** lifts TPS **`+7.76%` (3/3)** to **`204,481`**, cuts P99 **`−22.73%`**, Max **`−60.04%`**, and Peak RSS **`−32.53%`**. **Arm C (`hard_link`)** pushes further to **`212,728` TPS (`+12.10%` vs RFS8, 3/3; `+4.03%` vs Arm B, 3/3)**, P99 **`5.00 ms` (`−38.52%` vs RFS8, `-20.44%` vs Arm B)**, Max **`237.02 ms` (`−64.63%`)**, Device BW **`782.34 MiB/s` (`−12.68%` vs RFS8, `-22.99%` vs Arm B)**, and Device avg QD **`3.18` (`−40.99%` vs RFS8, `-50.03%` vs Arm B)**.
> - On formal `256 B`, proactive flush cuts Peak RSS by **`−44.43%` (Arm B)** and **`−44.46%` (Arm C)** (~1.26 GiB saved) while keeping TPS within **`−2.32%` (Arm B)** / **`−1.56%` (Arm C)** of RFS8 (which did not flush during the 10s diag window and held ~2.8 GiB in RAM). Arm C beats Arm B **`3/3`** on TPS (`+0.78%`), P99 (`-6.37%`), BW (`-26.89%`), and QD (`-47.64%`), and beats RFS8 on P99 (`−3.78%`).

## Summary of Formal Results (Suite A, 10s steady, `--no-default-features`, 3 counterbalanced reps)

| Metric | 1 KiB A (RFS8) | 1 KiB B (RFS9.1) | 1 KiB C (`hard_link`) | 256 B A (RFS8) | 256 B B (RFS9.1) | 256 B C (`hard_link`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TPS (mean) | 189,758 | 204,481 (+7.76%, 3/3) | 212,728 (+12.10%, 3/3) | 256,337 | 250,397 (-2.32%, 0/3) | 252,341 (-1.56%, 0/3) |
| P99 latency (ms) | 8.14 | 6.29 (-22.73%, 3/3) | 5.00 (-38.52%, 3/3) | 3.94 | 4.05 (+2.76%, 1/3) | 3.79 (-3.78%, 3/3) |
| P99.9 latency (ms) | 87.70 | 107.14 (+22.16%, 1/3) | 110.76 (+26.30%, 1/3) | 6.02 | 9.12 (+51.65%, 0/3) | 7.53 (+25.17%, 0/3) |
| Max latency (ms) | 670.07 | 267.73 (-60.04%, 3/3) | 237.02 (-64.63%, 3/3) | 149.26 | 213.59 (+43.10%, 0/3) | 217.88 (+45.97%, 0/3) |
| Drain elapsed (ms) | 3.40 | 7.01 (+106.24%, 0/3) | 6.43 (+89.20%, 0/3) | 2.34 | 2.26 (-3.38%, 2/3) | 2.07 (-11.45%, 3/3) |
| Peak RSS (MiB) | 2,128.62 | 1,436.24 (-32.53%, 3/3) | 1,448.22 (-31.96%, 3/3) | 2,830.77 | 1,573.13 (-44.43%, 3/3) | 1,572.17 (-44.46%, 3/3) |
| Device write BW (MiB/s) | 895.99 | 1015.93 (+13.39%, 0/3) | 782.34 (-12.68%, 3/3) | 384.84 | 421.42 (+9.50%, 0/3) | 308.08 (-19.95%, 3/3) |
| Device avg QD | 5.38 | 6.36 (+18.07%, 0/3) | 3.18 (-40.99%, 3/3) | 2.32 | 2.91 (+25.10%, 0/3) | 1.52 (-34.50%, 3/3) |
| `v8-pitr-archive` CPU (%) | 34.71% | 40.09% (+15.48%, 0/3) | 32.01% (-7.80%, 3/3) | 25.52% | 19.04% (-25.39%, 3/3) | 14.74% (-42.26%, 3/3) |
| `wal-io-worker` CPU (%, surviving thread) | 24.81% | 20.64% (-16.81%, 2/3) | 22.51% (-9.30%, 2/3) | 82.03% | 39.02% (-52.43%, 3/3) | 38.09% (-53.57%, 3/3) |
| Tokio workers CPU sum (%) | 568.39% | 623.79% (+9.75%, 0/3) | 645.28% (+13.53%, 0/3) | 645.01% | 676.70% (+4.91%, 0/3) | 679.82% (+5.40%, 0/3) |

### Per-Rep Formal Breakdown (Suite A)

| Cell | Rep | Arm A TPS / P99 / Max (ms) / RSS (MiB) | Arm B TPS / P99 / Max (ms) / RSS (MiB) | Arm C TPS / P99 / Max (ms) / RSS (MiB) |
| --- | ---: | ---: | ---: | ---: |
| `c512_1k_512m` | 1 | 188,853 / 8.20 / 667.5 / 2,183 | 201,562 / 6.68 / 272.1 / 1,433 | 214,788 / 4.61 / 232.0 / 1,453 |
| `c512_1k_512m` | 2 | 193,841 / 7.55 / 670.1 / 2,068 | 204,516 / 6.10 / 309.4 / 1,417 | 211,432 / 5.16 / 189.1 / 1,437 |
| `c512_1k_512m` | 3 | 186,579 / 8.67 / 672.6 / 2,135 | 207,365 / 6.09 / 221.7 / 1,459 | 211,963 / 5.24 / 290.0 / 1,455 |
| `c512_256b_512m` | 1 | 255,389 / 3.99 / 151.0 / 2,789 | 247,862 / 4.20 / 215.3 / 1,576 | 251,158 / 3.87 / 220.0 / 1,540 |
| `c512_256b_512m` | 2 | 256,042 / 3.89 / 149.0 / 2,869 | 251,326 / 4.06 / 221.7 / 1,588 | 251,407 / 3.78 / 216.5 / 1,621 |
| `c512_256b_512m` | 3 | 257,582 / 3.94 / 147.8 / 2,834 | 252,003 / 3.88 / 203.8 / 1,555 | 254,459 / 3.72 / 217.2 / 1,556 |

> **Measurement-window note:** TPS and latency cover the 10s steady window (`elapsed_s`). `Device write BW` and `Device avg QD` cover full child-process wall time (`wall_s`, including warmup and drain). `Peak RSS` is from `os.wait4()`. Thread CPU percentages come from a separate snapshot window (`ticks0 = 0` for lazily spawned threads); `compute_thread_stats` iterates only threads present in the `t1` `/proc/<pid>/task` snapshot, so per-segment threads replaced during WAL rotation (`wal-io-worker`, `v8-inc-seal`) reflect surviving-thread ticks rather than cumulative CPU across exited segment workers and should not be compared across arms with differing rotation timing.

## Comparison vs Prior PR #863 (RFS9) Formal Means

| Workload | Arm | RFS9 TPS | RFS9.1 TPS | RFS9 Max (ms) | RFS9.1 Max (ms) | RFS9 Peak RSS (MiB) | RFS9.1 Peak RSS (MiB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `c512_1k_512m` | A (RFS8 ref) | 192,366 | 189,758 | 663.7 | 670.1 | 2,129.5 | 2,128.6 |
| `c512_1k_512m` | B (zero-env) | 125,132 | **204,481** | 4527.3 | **267.7** | 1,998.9 | **1,436.2** |
| `c512_1k_512m` | C (`hard_link`) | 124,140 | **212,728** | 5586.3 | **237.0** | 1,960.9 | **1,448.2** |
| `c512_256b_512m` | A (RFS8 ref) | 256,945 | 256,337 | 148.1 | 149.3 | 2,826.8 | 2,830.8 |
| `c512_256b_512m` | B (zero-env) | 217,291 | **250,397** | 3921.3 | **213.6** | 2,293.5 | **1,573.1** |
| `c512_256b_512m` | C (`hard_link`) | 231,045 | **252,341** | 2987.8 | **217.9** | 2,107.4 | **1,572.2** |

*(Cross-host comparison shown for context only; RFS8 vs RFS9.1 deltas above are same-host counterbalanced.)*

## Diagnostic Results (Suite B, 10s, `--features bench`, `n=1`)

| Metric | 1 KiB A | 1 KiB B | 1 KiB C | 256 B A | 256 B B | 256 B C |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TPS | 185,705 | 200,538 | 203,450 | 236,229 | 232,698 | 234,264 |
| P99 (ms) | 7.60 | 6.45 | 4.60 | 4.08 | 3.83 | 3.59 |
| P99.9 (ms) | 68.52 | 67.18 | 71.54 | 6.82 | 7.12 | 7.88 |
| Max (ms) | 665.57 | 149.41 | 196.36 | 133.01 | 170.62 | 185.12 |
| Drain elapsed (ms) | 2.56 | 2.41 | 60.06 | 2.05 | 2.42 | 2.54 |
| Peak RSS (MiB) | 2,130.48 | 1,451.85 | 1,480.20 | 2,792.64 | 1,610.25 | 1,607.19 |
| Device write BW (MiB/s) | 872.46 | 968.40 | 741.73 | 399.53 | 424.50 | 313.32 |
| Device avg QD | 5.17 | 5.88 | 3.07 | 2.44 | 2.89 | 1.44 |
| `v8-pitr-archive` CPU (%) | 34.36% | 34.62% | 29.30% | 28.36% | 19.71% | 14.65% |
| `wal-io-worker` CPU (%, surviving thread) | 32.09% | 18.91% | 21.97% | 86.96% | 39.82% | 41.55% |
| Rotations (`async=True / False`) | 5T / 0F | 5T / 0F | 6T / 0F | 3T / 0F | 3T / 0F | 3T / 0F |
| Archive queue depth at enqueue | 1/4 | 1/4 | 1/4 | 1/4 | 1/4 | 1/4 |
| Archive backpressure max (ms) | 0.0004 | 0.0007 | 0.0007 | 0.0005 | 0.0006 | 0.0007 |
| Completed-only archive mean (ms; done/inf) | 652.5 (5/0) | 655.8 (5/0) | 498.8 (5/1) | 729.7 (3/0) | 748.4 (3/0) | 561.1 (3/0) |
| `pitr_barrier_lock_wait` (count / max ms) | 5 / 0.000 | 5 / 0.001 | 7 / 136.218 | 3 / 0.000 | 4 / 132.576 | 4 / 126.203 |
| `pitr_admission_stopped` total (ms) | 321.6 | 407.2 | 561.0 | 361.9 | 423.2 | 418.2 |
| `v8_seal_prepare` total (ms) | 168.2 | 233.6 | 373.9 | 177.9 | 197.3 | 193.9 |
| `v8_seal_install_successor` total (ms) | 17.8 | 36.2 | 28.3 | 4.7 | 20.0 | 24.4 |
| `pitr_archive_total` (ms / count) | 3508.2 (6) | 3654.8 (6) | 2569.3 (6) | 2189.1 (3) | 2245.2 (3) | 1683.4 (3) |
| `archive_read_source` (ms) | 64.2 | 67.0 | 65.5 | 96.4 | 135.8 | 132.1 |
| `archive_verify_objects` (ms) | 89.1 | 91.8 | 97.7 | 150.7 | 174.4 | 159.7 |
| `archive_stage_and_sync` (ms) | 3354.9 | 3495.8 | 2405.9 | 1941.9 | 1933.8 | 1390.1 |
| `flush_total` (ms / count) | 2989.4 (6) | 4413.0 (8) | 4675.7 (8) | 0.0 (0) | 1535.2 (4) | 1661.5 (4) |
| `flush_build_sst` (ms / count) | 2979.8 (4) | 4318.1 (6) | 4502.8 (6) | 0.0 (0) | 1531.3 (2) | 1656.6 (2) |
| `flush_wait_state_lock` max (ms) | 0.294 | 85.802 | 117.084 | 0.000 | 0.018 | 0.344 |
| `flush_wait_flush_lock` max (ms) | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 |

> **In-flight tail event note:** In `diag_c512_1k_512m_c_r1`, rotation event `segment_id=8` started at `9,867.20 ms` and remained in-flight when the 10s measurement window ended (`archive_clipped_ms = 0.0`). The completed-only archive mean (`498.8 ms`) excludes that 1 in-flight event and averages the 5 completed segments.

## Sustained 30s Diagnostic Results (Suite C, `--features bench`, Arms B & C)

| Metric | 1 KiB B (RFS9.1) | 1 KiB C (`hard_link`) | 256 B B (RFS9.1) | 256 B C (`hard_link`) |
| --- | ---: | ---: | ---: | ---: |
| TPS | 195,622 | 202,480 | 231,873 | 232,242 |
| P99 (ms) | 6.60 | 4.85 | 3.98 | 3.62 |
| P99.9 (ms) | 81.48 | 72.70 | 7.07 | 6.71 |
| Max (ms) | 197.13 | 252.61 | 184.50 | 190.20 |
| Drain elapsed (ms) | 2.81 | 3.04 | 3.16 | 2.58 |
| Peak RSS (MiB) | 1,718.52 | 1,768.93 | 1,850.78 | 1,755.69 |
| Device write BW (MiB/s) | 1004.77 | 780.65 | 447.46 | 330.62 |
| Device avg QD | 6.34 | 3.29 | 3.15 | 1.78 |
| `v8-pitr-archive` CPU (%) | 36.26% | 27.02% | 19.02% | 14.77% |
| `wal-io-worker` CPU (%, surviving thread) | 9.73% | 6.21% | 17.63% | 20.24% |
| Rotations (`async=True / False`) | 16T / 0F | 17T / 0F | 8T / 0F | 8T / 0F |
| Archive queue depth at enqueue | 1/4 | 1/4 | 1/4 | 1/4 |
| Archive backpressure max (ms) | 0.0007 | 0.0010 | 0.0006 | 0.0006 |
| Completed-only archive mean (ms; done/inf) | 650.6 (16/0) | 480.3 (17/0) | 748.0 (8/0) | 572.6 (8/0) |
| `pitr_barrier_lock_wait` (count / max ms) | 18 / 171.441 | 18 / 64.881 | 9 / 134.118 | 10 / 148.699 |
| `pitr_admission_stopped` total (ms) | 1639.4 | 1713.8 | 1180.7 | 1177.2 |
| `v8_seal_prepare` total (ms) | 1019.8 | 1066.2 | 559.7 | 552.5 |
| `v8_seal_install_successor` total (ms) | 168.6 | 164.5 | 36.6 | 50.1 |
| `pitr_archive_total` (ms / count) | 10852.7 (17) | 8219.6 (18) | 5983.7 (8) | 4581.1 (8) |
| `archive_read_source` (ms) | 210.1 | 225.4 | 379.5 | 363.7 |
| `archive_verify_objects` (ms) | 277.6 | 300.2 | 510.9 | 487.5 |
| `archive_stage_and_sync` (ms) | 10364.5 | 7693.5 | 5083.1 | 3719.3 |
| `flush_total` (ms / count) | 12278.9 (19) | 12673.3 (19) | 5904.4 (9) | 5985.9 (10) |
| `flush_build_sst` (ms / count) | 12253.2 (17) | 12645.0 (17) | 5886.3 (7) | 5967.9 (8) |
| `flush_wait_state_lock` max (ms) | 0.353 | 0.387 | 1.859 | 0.328 |
| `flush_wait_flush_lock` max (ms) | 0.001 | 0.008 | 0.000 | 0.001 |

In sustained 30s runs, `hard_link` (Arm C) reduced completed-only per-segment archive duration by **`-26.2%`** on `1 KiB` (`650.6 ms` → `480.3 ms`, 16 vs 17 completed segments) and **`-23.4%`** on `256 B` (`748.0 ms` → `572.6 ms`, 8 vs 8 completed segments), with **zero** in-flight `0.0 ms` tail events, **zero** sync fallbacks, and queue depth **`1/4`** on every rotation.

## Suite D: `batch64_t16_512m` (Arm B, `--no-default-features`, 768,000 ops, 512 MiB segment)

Both runs completed cleanly with automatic V8 segment rotation retry:

| Run ID | TPS | Avg (ms) | P99 (ms) | P99.9 (ms) | Max (ms) | CPU/op (µs) | Peak RSS (MiB) | Dev BW (MiB/s) | Dev Avg QD | Wall (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `batch_batch64_t16_512m_b_r1` | 601,093.1 | 1.37 | 1.80 | 3.78 | 622.23 | 6.489 | 1,014.76 | 766.72 | 5.77 | 2.42 |
| `batch_batch64_t16_512m_b_r2` | 601,760.2 | 2.41 | 1.75 | 624.70 | 624.82 | 6.448 | 1,014.56 | 767.40 | 5.98 | 2.42 |

## Key Observations & Follow-Up

1. **Sync-archive fallback fully eliminated:** 74/74 rotations across Suites B & C enqueued asynchronously at queue depth `1/4` (max backpressure wait `0.0010 ms`).
2. **Proactive flush trade-off (1 KiB win, 256 B RSS drop):** On `1 KiB`, freeing memtables earlier lifted throughput `+7.76%` (Arm B) / `+12.10%` (Arm C) and cut Max latency by `−60.0%` / `−64.6%` while lowering Peak RSS by `~32%`. On `256 B`, RFS8 avoided flushing entirely during the 10s diag window (`flush_total_count=0`, RSS `2,793 MiB`), whereas RFS9.1 flushed 2 SSTs (`~1.5–1.6 s`) and dropped Peak RSS by `44.5%` (`1,572 MiB`) at a `−1.56%` TPS cost (Arm C) with lower P99 (`3.79` vs `3.94 ms`).
3. **`hard_link` archive mode clearly outperforms default copy/auto on single-SSD Z3:** Across both formal cells, Arm C beat Arm B `3/3` on TPS, lowered P99 (`−20.4%` on `1 KiB`, `−6.4%` on `256 B`), cut device write bandwidth by `−23.0%` (`1 KiB`) / `−26.9%` (`256 B`), and halved device average QD (`−50.0%` / `−47.6%`). Note: single-SSD `FICLONE` is not supported on ext4 (falls back to copy in Arm B); `hard_link` avoids copying the 512 MiB WAL segment into the same-filesystem archive directory while preserving SHA-256 verification and `renameat2(RENAME_NOREPLACE)`.
4. **Remaining 1 KiB tail:** In runs with concurrent rotation waiters, `pitr_barrier_lock_wait_max_ms` reaches `64.9–171.4 ms` (`64.9–309.7 ms` total across a run); `P99.9` on `1 KiB` moved from `87.70 ms` (RFS8) to `107.14–110.77 ms` (RFS9.1) even as `Max` fell from `670.07 ms` to `237.02–267.73 ms`.

## Artifacts & Verification

- `runs.csv` — 30 verified run summaries (LF line endings, 0 mismatches vs `result.json`).
- `rotation_events.csv` — 74 rotation events (LF line endings; 74/74 `archive_async_enqueued = True`, 74/74 `incremental_seal_hit = True`).
- `builds.json` — exact commit SHAs, feature flags, build times, and binary SHA-256 digests.
- `summary.json` — `complete: true`, `planned_runs: 30`, `completed_runs: 30`.
- `run_rfs91_ab_z3.py` — benchmark runner script used for this experiment.
- Local archive SHA-256: `57b2e0ad43944926f5f6c4cda35bc7bfb464c72299f887fe59ec32645e6e941b`.
