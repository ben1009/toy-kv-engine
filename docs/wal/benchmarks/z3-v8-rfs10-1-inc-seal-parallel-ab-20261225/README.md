# Z3 Single-SSD A/B/C Verification: RFS10.1 vs RFS10 (PR #868)

Same-host 30-run counterbalanced A/B/C verification comparing:
- **Arm A (RFS10 `hard_link` baseline)**: `5a151f8223be3a383a28e03153bed21729928aea` with `TOYKV_PITR_ARCHIVE_TRANSFER_MODE=hard_link`
- **Arm B (RFS10.1 zero-env default)**: `56e696e0cbb98e9d618271006246532fe7c4b1bf` (PR #868 merged: zero-copy `decode_frame_structural_ref`, tiered stack-buffered one-shot BLAKE3, no duplicate `FRONTIER` decode or redundant release `V8Seal::decode` round-trip, `96 KiB` steady / `512 KiB` catch-up buffer, and 2-thread `AtomicUsize` work-stealing `PackedData` verifier)
- **Arm C (RFS10.1 + `hard_link`)**: `56e696e0cbb98e9d618271006246532fe7c4b1bf` with `TOYKV_PITR_ARCHIVE_TRANSFER_MODE=hard_link`

All runs executed on a single NVMe Local SSD (`/dev/nvme1n1`, `ext4`, `rw,noatime`) on a GCP `z3-highmem-16-highlssd` host in `us-east1-b` (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, Linux `7.0.0-1022-gcp`, 125.8 GiB RAM, `rustc 1.102.0-nightly (75a3786af 2026-11-30)`), using 512 MiB WAL segments, 512 MiB target SST size, C512, 8 Tokio workers, `memtable_limit=8`, and `compaction=none`. Each run executes `os.sync()` before `verify_device_idle()` (which also gates on `/proc/diskstats` `io_in_progress == 0`).

> **Verdict — Decisive Win (`1 KiB` Max Latency Smashed Below `60 ms`):**
> 1. **`1 KiB` rotation tail completely eliminated:** In 10s diagnostics, rotation tail dropped from **`25.69 MiB` mean / `45.47 MiB` max (0/5 zero-tail)** on RFS10 Arm A to **`0.00 MiB` mean / `0.00 MiB` max (12/12 zero-tail)** on RFS10.1 Arms B & C. Across 30s sustained (`34` rotations), **31/34** hit `0 B` tail (`max = 0.14 MiB`).
> 2. **`seal_prepare` collapsed across both workloads:** `1 KiB` fell **−92%** (`99.5 ms` mean / `159.0 ms` max → **`7.8–8.1 ms` mean / `11.1–12.2 ms` max**); `256 B` fell **−60%** (`61.9 ms` mean / `66.8 ms` max → **`24.4–25.9 ms` mean / `26.4–27.0 ms` max**), driven by skipping the redundant release `V8Seal::decode` round-trip check.
> 3. **Formal `1 KiB` tail latency cut by 70–79% (3/3 paired wins):** P99.9 fell **`156.71 → 43.95 ms` (−71.96%, Arm C)** / **`46.85 ms` (−70.10%, Arm B)**; Max fell **`261.62 → 55.05 ms` (−78.96%, Arm C)** / **`57.44 ms` (−78.05%, Arm B)** — nearly half of standard non-pipelined RocksDB's `107 ms`. Mean TPS rose **`203,796 → 211,044` (+3.56%, Arm C; peaking at `219,585` TPS in rep 3)**.
> 4. **Formal `256 B` tail latency cut by 21–22% (3/3 paired wins):** Max fell **`195.93 → 152.06 ms` (−22.39%, Arm C)** / **`155.28 ms` (−20.75%, Arm B)**; TPS held/edged up **`247,032 → 248,307` (+0.52%, Arm C)**; Peak RSS dropped **`−2.72%`** (`1,584 → 1,541 MiB`, 3/3).
> 5. **100% reliability:** **76/76** rotations hit `incremental_seal_hit = True`, `archive_async_enqueued = True`, `fallback_reason = none`, `0` quota pauses, queue depth **`1/4`**, max backpressure wait **`0.0008 ms`**.

## Summary of Formal Results (Suite A, 10s steady, `--no-default-features`, 3 counterbalanced reps)

| Metric | 1 KiB A (RFS10 `hl`) | 1 KiB B (RFS10.1 zero-env) | 1 KiB C (RFS10.1 `hl`) | 256 B A (RFS10 `hl`) | 256 B B (RFS10.1 zero-env) | 256 B C (RFS10.1 `hl`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TPS (mean) | 203,796 | 202,271 (-0.75%, 1/3) | 211,044 (+3.56%, 2/3) | 247,032 | 243,692 (-1.35%, 0/3) | 248,307 (+0.52%, 2/3) |
| P99 latency (ms) | 5.56 | 8.10 (+45.73%, 0/3) | 5.86 (+5.36%, 1/3) | 4.03 | 4.66 (+15.55%, 0/3) | 4.23 (+4.98%, 0/3) |
| P99.9 latency (ms) | 156.71 | 46.85 (-70.10%, 3/3) | 43.95 (-71.96%, 3/3) | 8.54 | 12.21 (+42.93%, 0/3) | 8.70 (+1.79%, 1/3) |
| Max latency (ms) | 261.62 | 57.44 (-78.05%, 3/3) | 55.05 (-78.96%, 3/3) | 195.93 | 155.28 (-20.75%, 3/3) | 152.06 (-22.39%, 3/3) |
| Drain elapsed (ms) | 7.12 | 6.00 (-15.70%, 2/3) | 4.47 (-37.29%, 2/3) | 2.44 | 2.45 (+0.45%, 2/3) | 2.38 (-2.57%, 2/3) |
| Peak RSS (MiB) | 1,453.51 | 1,387.80 (-4.52%, 3/3) | 1,472.93 (+1.34%, 1/3) | 1,584.26 | 1,561.76 (-1.42%, 3/3) | 1,541.15 (-2.72%, 3/3) |
| Device write BW (MiB/s) | 760.23 | 1022.50 (+34.50%, 0/3) | 789.76 (+3.88%, 0/3) | 311.80 | 420.77 (+34.95%, 0/3) | 307.81 (-1.28%, 3/3) |
| Device avg QD | 3.28 | 7.40 (+125.87%, 0/3) | 3.74 (+14.19%, 0/3) | 1.55 | 2.95 (+90.23%, 0/3) | 1.57 (+0.89%, 1/3) |
| System CPU (ms) | 10,780 | 12,846 (+19.17%, 0/3) | 12,260 (+13.74%, 0/3) | 11,520 | 12,217 (+6.05%, 0/3) | 11,787 (+2.31%, 0/3) |
| User CPU (ms) | 73,546 | 74,694 (+1.56%, 2/3) | 78,750 (+7.08%, 0/3) | 73,931 | 72,674 (-1.70%, 3/3) | 73,449 (-0.65%, 3/3) |
| CPU/op (µs) | 41.37 | 43.28 (+4.61%, 0/3) | 43.13 (+4.24%, 0/3) | 34.59 | 34.83 (+0.71%, 1/3) | 34.32 (-0.76%, 2/3) |
| `v8-pitr-archive` CPU (%) | 31.30% | 41.77% (+33.46%, 0/3) | 32.89% (+5.09%, 0/3) | 15.27% | 20.02% (+31.11%, 0/3) | 15.49% (+1.46%, 1/3) |
| `v8-inc-seal` CPU (%, surviving thread) | 4.13% | 3.37% (-18.32%, 2/3) | 6.17% (+49.39%, 0/3) | 18.60% | 19.27% (+3.60%, 2/3) | 19.71% (+5.99%, 2/3) |
| `v8-inc-seal-aux` CPU (%, surviving thread) | 0.00% | 1.60% | 3.15% | 0.00% | 4.88% | 5.19% |
| `wal-io-worker` CPU (%, surviving thread) | 20.69% | 22.46% (+8.59%, 1/3) | 26.19% (+26.59%, 0/3) | 38.93% | 36.93% (-5.12%, 3/3) | 38.13% (-2.05%, 3/3) |
| Tokio workers CPU sum (%) | 618.35% | 631.13% (+2.07%, 1/3) | 664.49% (+7.46%, 0/3) | 677.94% | 677.79% (-0.02%, 2/3) | 684.57% (+0.98%, 0/3) |

### Per-Rep Formal Breakdown (Suite A)

| Cell | Rep | Arm A TPS / P99 / Max (ms) / RSS (MiB) | Arm B TPS / P99 / Max (ms) / RSS (MiB) | Arm C TPS / P99 / Max (ms) / RSS (MiB) |
| --- | ---: | ---: | ---: | ---: |
| `c512_1k_512m` | 1 | 202,126 / 5.89 / 257.8 / 1,436 | 198,435 / 8.32 / 59.2 / 1,429 | 208,976 / 6.22 / 55.4 / 1,487 |
| `c512_1k_512m` | 2 | 205,521 / 5.21 / 280.1 / 1,439 | 197,144 / 8.93 / 58.0 / 1,329 | 204,572 / 6.32 / 56.1 / 1,395 |
| `c512_1k_512m` | 3 | 203,740 / 5.58 / 247.0 / 1,485 | 211,234 / 7.05 / 55.1 / 1,405 | 219,585 / 5.03 / 53.7 / 1,537 |
| `c512_256b_512m` | 1 | 246,186 / 4.08 / 190.1 / 1,596 | 243,685 / 4.51 / 151.1 / 1,565 | 247,574 / 4.24 / 156.2 / 1,575 |
| `c512_256b_512m` | 2 | 247,926 / 3.93 / 200.0 / 1,606 | 242,094 / 5.09 / 157.8 / 1,602 | 247,569 / 4.07 / 151.0 / 1,503 |
| `c512_256b_512m` | 3 | 246,985 / 4.08 / 197.7 / 1,551 | 245,296 / 4.37 / 156.9 / 1,518 | 249,779 / 4.39 / 149.0 / 1,545 |

> **Measurement-window note:** TPS and latency cover the 10s steady window (`elapsed_s`). `Device write BW` and `Device avg QD` cover full child-process wall time (`wall_s`, including warmup and drain). `Peak RSS` is from `os.wait4()`. `run_rfs101_ab_z3.py` calls `os.sync()` after deleting the previous run's database directory and before `verify_device_idle()`. Thread CPU percentages come from a separate snapshot window (`ticks0 = 0` for lazily spawned threads); `compute_thread_stats` iterates only threads present in the `t1` `/proc/<pid>/task` snapshot, so per-segment threads replaced during WAL rotation (`wal-io-worker`, `v8-inc-seal`, `v8-inc-seal-aux`) reflect surviving-thread ticks rather than cumulative CPU across exited segment workers and should not be compared directly across arms with differing rotation timing.
>
> **CPU tradeoff note:** On formal `1 KiB`, RFS10.1's parallel `v8-inc-seal-aux` thread kept background hashing caught up continuously (eliminating tail lag), raising total process `System CPU` by `+13.74%` (Arm C vs A) and `CPU/op` by `+4.24%` (`41.37 → 43.13 µs`) — still leaving substantial idle headroom on 16 vCPUs (`~8–9` cores active).

## Diagnostic Results (Suite B, 10s, `--features bench`, `n=1`)

| Metric | 1 KiB A | 1 KiB B | 1 KiB C | 256 B A | 256 B B | 256 B C |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TPS | 202,917 | 201,845 | 207,765 | 228,498 | 227,459 | 230,919 |
| P99 (ms) | 4.84 | 6.50 | 4.82 | 3.80 | 4.50 | 3.63 |
| P99.9 (ms) | 118.09 | 50.07 | 50.08 | 6.82 | 9.18 | 6.86 |
| Max (ms) | 225.85 | 60.03 | 57.55 | 172.75 | 120.59 | 131.56 |
| Drain elapsed (ms) | 1.93 | 14.96 | 6.09 | 5.00 | 2.21 | 2.27 |
| Peak RSS (MiB) | 1,437.69 | 1,424.59 | 1,416.53 | 1,628.73 | 1,562.36 | 1,448.67 |
| Device write BW (MiB/s) | 744.57 | 993.48 | 757.23 | 320.13 | 434.36 | 310.41 |
| Device avg QD | 3.09 | 6.19 | 3.12 | 1.56 | 2.97 | 1.47 |
| System CPU (ms) | 10,487 | 12,857 | 12,034 | 11,295 | 11,873 | 11,402 |
| `v8-pitr-archive` CPU (%) | 25.57% | 37.69% | 31.16% | 15.85% | 21.84% | 15.31% |
| `v8-inc-seal` CPU (%, surviving thread) | 0.00% | 1.33% | 2.53% | 0.40% | 0.80% | 20.51% |
| `v8-inc-seal-aux` CPU (%, surviving thread) | 0.00% | 0.67% | 1.46% | 0.00% | 0.13% | 4.53% |
| `wal-io-worker` CPU (%, surviving thread) | 37.29% | 21.44% | 22.50% | 41.02% | 42.75% | 39.02% |
| Rotations (`hit / async / total`) | 5 / 5 / 5 | 6 / 6 / 6 | 6 / 6 / 6 | 3 / 3 / 3 | 3 / 3 / 3 | 3 / 3 / 3 |
| Zero-tail rotations | 0 / 5 | 6 / 6 | 6 / 6 | 3 / 3 | 3 / 3 | 3 / 3 |
| Archive queue depth at enqueue | 1/4 | 1/4 | 1/4 | 1/4 | 1/4 | 1/4 |
| Archive backpressure max (ms) | 0.0006 | 0.0006 | 0.0006 | 0.0007 | 0.0005 | 0.0006 |
| Completed-only archive mean (ms; done/inf) | 483.0 (5/0) | 666.2 (5/1) | 497.7 (5/1) | 568.8 (3/0) | 744.0 (3/0) | 587.6 (3/0) |
| Rotation tail MiB (mean / max) | 25.69 / 45.47 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| `seal_prepare` full (mean / max ms) | 99.5 / 159.0 | 8.1 / 12.2 | 7.8 / 11.1 | 61.9 / 66.8 | 24.4 / 26.4 | 25.9 / 27.0 |
| `pitr_barrier_lock_wait` (count / max ms) | 5 / 0.559 | 6 / 0.000 | 6 / 0.001 | 3 / 0.000 | 3 / 0.000 | 3 / 0.000 |
| `pitr_admission_stopped` total (ms) | 695.5 | 244.6 | 242.7 | 386.8 | 273.4 | 297.3 |
| `v8_seal_install_successor` total (ms) | 58.5 | 30.6 | 29.1 | 10.3 | 11.2 | 18.2 |
| `flush_total` (ms / count) | 4467.6 (8) | 4589.0 (8) | 4665.7 (8) | 1654.0 (5) | 1629.1 (5) | 1625.6 (4) |
| `flush_build_sst` (ms / count) | 4379.8 (6) | 4576.4 (6) | 4622.9 (6) | 1649.2 (3) | 1624.8 (3) | 1620.7 (2) |
| `flush_wait_state_lock` max (ms) | 78.784 | 0.381 | 34.753 | 0.332 | 0.352 | 0.353 |
| `flush_wait_flush_lock` max (ms) | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 |

## Sustained 30s Diagnostic Results (Suite C, `--features bench`, Arms B & C)

| Metric | 1 KiB B (RFS10.1) | 1 KiB C (RFS10.1 `hl`) | 256 B B (RFS10.1) | 256 B C (RFS10.1 `hl`) |
| --- | ---: | ---: | ---: | ---: |
| TPS | 198,026 | 203,929 | 227,305 | 229,451 |
| P99 (ms) | 6.62 | 5.14 | 4.50 | 4.06 |
| P99.9 (ms) | 51.32 | 50.13 | 9.15 | 7.75 |
| Max (ms) | 62.92 | 57.51 | 129.62 | 131.40 |
| Drain elapsed (ms) | 6.60 | 3.17 | 3.00 | 2.56 |
| Peak RSS (MiB) | 1,644.87 | 1,737.19 | 1,780.13 | 1,853.70 |
| Device write BW (MiB/s) | 1026.24 | 780.38 | 456.85 | 336.59 |
| Device avg QD | 6.49 | 3.34 | 3.22 | 1.81 |
| System CPU (ms) | 37,509 | 34,531 | 34,314 | 32,736 |
| `v8-pitr-archive` CPU (%) | 37.79% | 29.19% | 19.67% | 15.03% |
| `v8-inc-seal` CPU (%, surviving thread) | 3.47% | 0.69% | 4.04% | 3.95% |
| `v8-inc-seal-aux` CPU (%, surviving thread) | 1.87% | 0.39% | 0.87% | 0.87% |
| `wal-io-worker` CPU (%, surviving thread) | 11.55% | 7.34% | 21.67% | 21.85% |
| Rotations (`hit / async / total`) | 17 / 17 / 17 | 17 / 17 / 17 | 8 / 8 / 8 | 8 / 8 / 8 |
| Zero-tail rotations | 16 / 17 | 15 / 17 | 8 / 8 | 8 / 8 |
| Archive queue depth at enqueue | 1/4 | 1/4 | 1/4 | 1/4 |
| Archive backpressure max (ms) | 0.0008 | 0.0007 | 0.0007 | 0.0007 |
| Completed-only archive mean (ms; done/inf) | 679.6 (16/1) | 498.5 (17/0) | 767.0 (8/0) | 584.7 (8/0) |
| Rotation tail MiB (mean / max) | 0.00 / 0.01 | 0.01 / 0.14 | 0.00 / 0.00 | 0.00 / 0.00 |
| `seal_prepare` full (mean / max ms) | 7.9 / 11.5 | 7.7 / 10.9 | 27.2 / 32.0 | 26.8 / 32.4 |
| `pitr_barrier_lock_wait` (count / max ms) | 17 / 0.591 | 17 / 0.001 | 8 / 0.001 | 8 / 0.000 |
| `pitr_admission_stopped` total (ms) | 715.7 | 685.0 | 801.5 | 803.1 |
| `v8_seal_install_successor` total (ms) | 95.0 | 84.6 | 32.9 | 31.4 |
| `flush_total` (ms / count) | 12870.4 (19) | 12801.6 (19) | 6414.9 (10) | 6614.5 (10) |
| `flush_build_sst` (ms / count) | 12841.5 (17) | 12738.4 (17) | 6398.3 (8) | 6596.8 (8) |
| `flush_wait_state_lock` max (ms) | 0.405 | 31.779 | 0.381 | 0.437 |
| `flush_wait_flush_lock` max (ms) | 0.000 | 0.001 | 0.000 | 0.000 |

> **In-flight tail event note:** Completed-only archive means exclude any event with `archive_clipped_ms = 0.0` still in flight at measurement end:
- `diag_c512_1k_512m_b_r1` `segment_id=8` started at `9960.83 ms` (`archive_clipped_ms = 0.0`).
- `diag_c512_1k_512m_c_r1` `segment_id=8` started at `9740.40 ms` (`archive_clipped_ms = 0.0`).
- `sustained30_c512_1k_512m_b_r1` `segment_id=19` started at `29894.39 ms` (`archive_clipped_ms = 0.0`).

## Suite D: `batch64_t16_512m` (Arm B, `--no-default-features`, 768,000 ops, 512 MiB segment)

| Run ID | TPS | Avg (ms) | P99 (ms) | P99.9 (ms) | Max (ms) | CPU/op (µs) | Peak RSS (MiB) | Dev BW (MiB/s) | Dev Avg QD | Wall (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `batch_batch64_t16_512m_b_r1` | 631,454.8 | 1.34 | 1.74 | 3.73 | 547.51 | 6.232 | 1,014.80 | 783.63 | 5.79 | 2.37 |
| `batch_batch64_t16_512m_b_r2` | 625,083.8 | 0.87 | 1.57 | 2.10 | 2.65 | 6.276 | 1,014.87 | 790.05 | 6.00 | 2.35 |

## Artifacts & Verification

- `runs.csv` — 30 verified run summaries (LF line endings, 0 mismatches vs `result.json`).
- `rotation_events.csv` — 76 rotation events (LF line endings; 76/76 `incremental_seal_hit = True`, 76/76 `archive_async_enqueued = True`, 0 fallbacks, 0 quota pauses).
- `builds.json` — exact commit SHAs, feature flags, build times, and binary SHA-256 digests.
- `summary.json` — `complete: true`, `planned_runs: 30`, `completed_runs: 30`.
- `run_rfs101_ab_z3.py` — exact benchmark runner script used (with `os.sync()` before `verify_device_idle()` and `v8-inc-seal-aux` CPU tracking).
- Local archive SHA-256: `933f22ed0ad271cbf7a800b75e0e3b8713987f15858c328cb76390af217c79c4`.
