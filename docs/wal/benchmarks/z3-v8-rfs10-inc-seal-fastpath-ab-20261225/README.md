# Z3 Single-SSD A/B/C Verification: RFS10 vs RFS9.1 (PR #866)

Same-host 30-run counterbalanced A/B/C verification comparing:
- **Arm A (RFS9.1 `hard_link` baseline)**: `80e637a040ad034a1f9e33517eb58a49c8ca4a08` with `TOYKV_PITR_ARCHIVE_TRANSFER_MODE=hard_link`
- **Arm B (RFS10 zero-env default)**: `5a151f8223be3a383a28e03153bed21729928aea` (PR #866 merged: zero-alloc `validate_wal_entry_stream`, `BoundedFileReader` + dynamic `BufReader`, 1 ms poll, buffer-reuse, and single-flight barrier dedup)
- **Arm C (RFS10 + `hard_link`)**: `5a151f8223be3a383a28e03153bed21729928aea` with `TOYKV_PITR_ARCHIVE_TRANSFER_MODE=hard_link`

All runs executed on a single NVMe Local SSD (`/dev/nvme1n1`, `ext4`, `rw,noatime`) on a GCP `z3-highmem-16-highlssd` host in `us-east1-b` (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, Linux `7.0.0-1022-gcp`, 125.8 GiB RAM, `rustc 1.102.0-nightly (75a3786af 2026-11-30)`), using 512 MiB WAL segments, 512 MiB target SST size, C512, 8 Tokio workers, `memtable_limit=8`, and `compaction=none`. `verify_device_idle` additionally gated on `/proc/diskstats` `io_in_progress == 0`.

> **Verdict — Mixed Outcome (Barrier Dedup & `BoundedFileReader` Verified; `1 KiB` Tail Lag Appears Compute/Hash-Bound):**
> 1. **100% incremental-seal hit rate & 0 fallbacks:** **73/73** rotations (Arm A: 8/8, Arm B: 32/32, Arm C: 33/33) recorded `incremental_seal_hit = True`, `archive_async_enqueued = True`, `fallback_reason = none`, `0` quota pauses, queue depth **`1/4`**, and max backpressure wait **`0.0039 ms`**.
> 2. **Barrier contention completely eliminated:** Across all **65/65** RFS10 rotations (Suites B & C), `pitr_barrier_lock_wait_max_ms` was **`<= 0.004 ms`** (`0.0 ms` total) — vs **`129.142 ms`** on RFS9.1 Arm A (`diag_c512_256b_512m_a_r1`).
> 3. **Key hypothesis — `1 KiB` `v8-inc-seal` lag appears compute/hash-bound (not I/O or allocation bound):** Even with zero-alloc `validate_wal_entry_stream` and bounded `BufReader`, `1 KiB` effective tail-scan throughput — derived from `rotation_events.csv` as `incremental_seal_rotation_tail_bytes / (seal_prepare_full_ms - ~17 ms zero-tail encode baseline)`, where `~16.4–18.0 ms` was observed on `0`-byte tail `1 KiB` rotations in `sustained30_c512_1k_512m_b_r1` — remained pinned at **`~303–340 MiB/s`** in **both** RFS9.1 (`diag_c512_1k_512m_a_r1`: `308–347 MiB/s`, max tail `48.42 MiB`) and RFS10 (`diag_c512_1k_512m_c_r1`: `303–334 MiB/s`, max tail `64.38 MiB`). Meanwhile `256 B` (which writes at ~130 MiB/s, well below 325 MiB/s) had **`0` bytes** tail lag across all 22/22 RFS10 rotations. Because `rotation_events.csv` does not include per-scan background worker durations or a CPU profile, per-frame cryptographic checks (`decode_frame_structural`, `wal_hasher`, `WalV8EntryHasher`, `advance_prefix`) are the leading hypothesis for this ceiling and should be confirmed with a `perf` CPU profile or per-phase scanner timer before optimizing.
> 4. **1 ms `BufReader` alloc/release churn check:** On formal `1 KiB` Arm C vs Arm A, `process_cpu_system_ms` actually dropped **`−4.35%`** (`10,498` vs `10,976 ms`) and `cpu_us_per_op` dropped **`−2.66%`** (`40.61` vs `41.72 µs`). On formal `256 B` Arm C vs Arm A, `process_cpu_system_ms` rose **`+4.21%`** (`11,656` vs `11,186 ms`).

## Summary of Formal Results (Suite A, 10s steady, `--no-default-features`, 3 counterbalanced reps)

| Metric | 1 KiB A (RFS9.1 `hl`) | 1 KiB B (RFS10 zero-env) | 1 KiB C (RFS10 `hl`) | 256 B A (RFS9.1 `hl`) | 256 B B (RFS10 zero-env) | 256 B C (RFS10 `hl`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TPS (mean) | 205,162 | 200,648 (-2.20%, 0/3) | 204,972 (-0.09%, 2/3) | 249,048 | 241,034 (-3.22%, 0/3) | 246,923 (-0.85%, 1/3) |
| P99 latency (ms) | 5.34 | 6.55 (+22.74%, 0/3) | 5.09 (-4.58%, 2/3) | 3.89 | 4.59 (+17.90%, 0/3) | 4.08 (+4.83%, 1/3) |
| P99.9 latency (ms) | 141.94 | 134.14 (-5.50%, 1/3) | 181.51 (+27.87%, 0/3) | 8.17 | 13.17 (+61.17%, 1/3) | 8.50 (+4.01%, 1/3) |
| Max latency (ms) | 295.03 | 291.58 (-1.17%, 2/3) | 350.87 (+18.93%, 0/3) | 215.93 | 202.08 (-6.41%, 3/3) | 201.10 (-6.87%, 3/3) |
| Drain elapsed (ms) | 4.98 | 30.84 (+519.76%, 2/3) | 5.64 (+13.30%, 1/3) | 2.17 | 2.30 (+6.33%, 0/3) | 2.29 (+5.62%, 0/3) |
| Peak RSS (MiB) | 1,439.17 | 1,402.61 (-2.54%, 3/3) | 1,405.88 (-2.31%, 3/3) | 1,603.89 | 1,529.74 (-4.62%, 3/3) | 1,618.52 (+0.91%, 1/3) |
| Device write BW (MiB/s) | 758.96 | 973.34 (+28.25%, 0/3) | 746.11 (-1.69%, 3/3) | 306.60 | 422.29 (+37.73%, 0/3) | 309.32 (+0.89%, 0/3) |
| Device avg QD | 3.10 | 6.00 (+93.22%, 0/3) | 3.11 (+0.15%, 1/3) | 1.50 | 2.87 (+91.26%, 0/3) | 1.50 (+0.09%, 1/3) |
| System CPU (ms) | 10,976 | 11,624 (+5.91%, 1/3) | 10,498 (-4.35%, 2/3) | 11,186 | 11,985 (+7.15%, 0/3) | 11,656 (+4.21%, 0/3) |
| User CPU (ms) | 74,623 | 72,106 (-3.37%, 3/3) | 72,739 (-2.52%, 3/3) | 73,933 | 72,658 (-1.72%, 3/3) | 73,387 (-0.74%, 3/3) |
| CPU/op (µs) | 41.72 | 41.72 (+0.02%, 1/3) | 40.61 (-2.66%, 3/3) | 34.17 | 35.12 (+2.75%, 0/3) | 34.44 (+0.78%, 1/3) |
| `v8-pitr-archive` CPU (%) | 30.72% | 35.43% (+15.33%, 0/3) | 28.46% (-7.36%, 3/3) | 14.87% | 19.48% (+31.02%, 0/3) | 15.27% (+2.69%, 0/3) |
| `v8-inc-seal` CPU (%, surviving thread) | 4.13% | 0.22% (-94.67%, 3/3) | 1.55% (-62.39%, 3/3) | 29.12% | 27.30% (-6.25%, 3/3) | 27.21% (-6.56%, 3/3) |
| `wal-io-worker` CPU (%, surviving thread) | 20.20% | 23.08% (+14.29%, 2/3) | 18.42% (-8.80%, 3/3) | 37.87% | 37.82% (-0.12%, 1/3) | 37.95% (+0.22%, 1/3) |
| Tokio workers CPU sum (%) | 623.39% | 607.24% (-2.59%, 2/3) | 609.99% (-2.15%, 3/3) | 679.43% | 671.64% (-1.15%, 3/3) | 678.59% (-0.12%, 2/3) |

### Per-Rep Formal Breakdown (Suite A)

| Cell | Rep | Arm A TPS / P99 / Max (ms) / RSS (MiB) | Arm B TPS / P99 / Max (ms) / RSS (MiB) | Arm C TPS / P99 / Max (ms) / RSS (MiB) |
| --- | ---: | ---: | ---: | ---: |
| `c512_1k_512m` | 1 | 202,708 / 5.34 / 306.8 / 1,478 | 201,871 / 6.36 / 270.6 / 1,428 | 203,614 / 4.80 / 339.2 / 1,387 |
| `c512_1k_512m` | 2 | 206,233 / 5.31 / 278.6 / 1,403 | 200,473 / 6.81 / 274.1 / 1,381 | 208,204 / 4.95 / 340.9 / 1,396 |
| `c512_1k_512m` | 3 | 206,546 / 5.37 / 299.7 / 1,436 | 199,599 / 6.48 / 330.0 / 1,399 | 203,098 / 5.53 / 372.5 / 1,435 |
| `c512_256b_512m` | 1 | 249,574 / 4.02 / 215.2 / 1,617 | 243,741 / 4.62 / 196.5 / 1,488 | 248,937 / 3.93 / 195.6 / 1,610 |
| `c512_256b_512m` | 2 | 250,164 / 3.80 / 208.1 / 1,608 | 242,028 / 4.38 / 202.5 / 1,519 | 243,757 / 4.31 / 204.6 / 1,609 |
| `c512_256b_512m` | 3 | 247,405 / 3.86 / 224.5 / 1,587 | 237,334 / 4.76 / 207.3 / 1,582 | 248,074 / 4.00 / 203.2 / 1,636 |

> **Measurement-window note:** TPS and latency cover the 10s steady window (`elapsed_s`). `Device write BW` and `Device avg QD` cover full child-process wall time (`wall_s`, including warmup and drain). `Peak RSS` is from `os.wait4()`. Thread CPU percentages come from a separate snapshot window (`ticks0 = 0` for lazily spawned threads); `compute_thread_stats` iterates only threads present in the `t1` `/proc/<pid>/task` snapshot, so per-segment threads replaced during WAL rotation (`wal-io-worker`, `v8-inc-seal`) reflect surviving-thread ticks rather than cumulative CPU across exited segment workers and should not be compared across arms with differing rotation timing. Additionally, `run_rfs10_ab_z3.py` (archived verbatim for provenance) did not call `os.sync()` after deleting the previous run's database directory and before `verify_device_idle()`, so delayed ext4 unlink metadata writeback could spill into the next run's device-level `Device write BW` / `Device avg QD`; future runners will call `os.sync()` before the idle gate.

## Diagnostic Results (Suite B, 10s, `--features bench`, `n=1`)

| Metric | 1 KiB A | 1 KiB B | 1 KiB C | 256 B A | 256 B B | 256 B C |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TPS | 199,975 | 195,898 | 199,767 | 233,131 | 222,393 | 227,957 |
| P99 (ms) | 4.85 | 5.77 | 4.73 | 3.56 | 4.27 | 3.67 |
| P99.9 (ms) | 91.98 | 196.44 | 149.69 | 7.26 | 7.42 | 7.28 |
| Max (ms) | 191.74 | 251.56 | 249.51 | 178.72 | 176.01 | 176.16 |
| Drain elapsed (ms) | 2.18 | 2.73 | 2.50 | 2.45 | 2.19 | 2.32 |
| Peak RSS (MiB) | 1,445.07 | 1,406.85 | 1,480.42 | 1,532.32 | 1,553.32 | 1,536.88 |
| Device write BW (MiB/s) | 737.03 | 948.29 | 728.22 | 309.75 | 420.65 | 313.39 |
| Device avg QD | 3.00 | 5.83 | 3.02 | 1.44 | 2.85 | 1.45 |
| System CPU (ms) | 11,042 | 11,164 | 10,604 | 10,655 | 12,142 | 11,584 |
| `v8-pitr-archive` CPU (%) | 25.97% | 34.89% | 25.97% | 14.78% | 19.44% | 15.05% |
| `v8-inc-seal` CPU (%, surviving thread) | 22.51% | 16.91% | 18.24% | 29.70% | 26.90% | 28.23% |
| `wal-io-worker` CPU (%, surviving thread) | 19.18% | 35.42% | 18.24% | 40.35% | 39.68% | 40.75% |
| Rotations (`hit / async / total`) | 5 / 5 / 5 | 5 / 5 / 5 | 5 / 5 / 5 | 3 / 3 / 3 | 3 / 3 / 3 | 3 / 3 / 3 |
| Archive queue depth at enqueue | 1/4 | 1/4 | 1/4 | 1/4 | 1/4 | 1/4 |
| Archive backpressure max (ms) | 0.0032 | 0.0010 | 0.0006 | 0.0006 | 0.0006 | 0.0006 |
| Completed-only archive mean (ms; done/inf) | 487.1 (5/0) | 670.6 (5/0) | 485.9 (5/0) | 568.8 (3/0) | 756.9 (3/0) | 574.0 (3/0) |
| Rotation tail MiB (mean / max) | 25.27 / 48.42 | 37.94 / 46.88 | 34.33 / 64.38 | 0.30 / 0.84 | 0.00 / 0.00 | 0.00 / 0.00 |
| `seal_prepare` full (mean / max ms) | 96.2 / 156.4 | 136.0 / 160.8 | 125.8 / 214.7 | 66.4 / 70.2 | 63.9 / 70.0 | 62.3 / 65.9 |
| `pitr_barrier_lock_wait` (count / max ms) | 5 / 0.001 | 5 / 0.001 | 5 / 0.004 | 4 / 129.142 | 3 / 0.000 | 3 / 0.000 |
| `pitr_admission_stopped` total (ms) | 654.5 | 896.0 | 830.6 | 423.5 | 404.3 | 406.9 |
| `v8_seal_install_successor` total (ms) | 34.7 | 75.7 | 61.2 | 19.5 | 14.1 | 23.9 |
| `flush_total` (ms / count) | 4724.6 (8) | 4127.8 (8) | 4523.1 (8) | 1695.7 (4) | 1561.0 (4) | 1534.1 (4) |
| `flush_build_sst` (ms / count) | 4377.0 (6) | 4120.9 (6) | 4271.8 (6) | 1690.2 (2) | 1556.6 (2) | 1529.3 (2) |
| `flush_wait_state_lock` max (ms) | 172.281 | 0.055 | 243.154 | 0.394 | 0.000 | 0.387 |
| `flush_wait_flush_lock` max (ms) | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 |

## Sustained 30s Diagnostic Results (Suite C, `--features bench`, Arms B & C)

| Metric | 1 KiB B (RFS10) | 1 KiB C (RFS10 `hl`) | 256 B B (RFS10) | 256 B C (RFS10 `hl`) |
| --- | ---: | ---: | ---: | ---: |
| TPS | 194,599 | 199,813 | 224,935 | 225,355 |
| P99 (ms) | 6.50 | 5.19 | 4.67 | 3.77 |
| P99.9 (ms) | 65.88 | 96.86 | 7.81 | 6.96 |
| Max (ms) | 182.58 | 216.22 | 179.51 | 174.18 |
| Drain elapsed (ms) | 2.99 | 5.85 | 3.23 | 2.82 |
| Peak RSS (MiB) | 1,792.21 | 1,736.12 | 1,815.36 | 1,610.35 |
| Device write BW (MiB/s) | 1004.07 | 764.44 | 455.57 | 330.86 |
| Device avg QD | 6.33 | 3.30 | 3.24 | 1.76 |
| System CPU (ms) | 34,527 | 31,811 | 34,299 | 32,983 |
| `v8-pitr-archive` CPU (%) | 37.39% | 27.49% | 19.32% | 14.90% |
| `v8-inc-seal` CPU (%, surviving thread) | 3.34% | 5.47% | 5.25% | 4.04% |
| `wal-io-worker` CPU (%, surviving thread) | 9.55% | 11.55% | 20.97% | 19.50% |
| Rotations (`hit / async / total`) | 16 / 16 / 16 | 17 / 17 / 17 | 8 / 8 / 8 | 8 / 8 / 8 |
| Archive queue depth at enqueue | 1/4 | 1/4 | 1/4 | 1/4 |
| Archive backpressure max (ms) | 0.0039 | 0.0007 | 0.0006 | 0.0006 |
| Completed-only archive mean (ms; done/inf) | 668.4 (16/0) | 491.6 (16/1) | 756.2 (8/0) | 578.2 (8/0) |
| Rotation tail MiB (mean / max) | 12.99 / 30.17 | 14.04 / 38.70 | 0.00 / 0.00 | 0.00 / 0.00 |
| `seal_prepare` full (mean / max ms) | 59.6 / 114.3 | 63.9 / 141.8 | 66.3 / 70.7 | 66.1 / 69.5 |
| `pitr_barrier_lock_wait` (count / max ms) | 16 / 0.001 | 17 / 0.001 | 8 / 0.001 | 8 / 0.000 |
| `pitr_admission_stopped` total (ms) | 1552.1 | 1711.0 | 1107.1 | 1114.4 |
| `v8_seal_install_successor` total (ms) | 147.4 | 151.4 | 30.2 | 33.7 |
| `flush_total` (ms / count) | 12413.6 (19) | 12861.2 (19) | 6164.3 (10) | 5842.7 (10) |
| `flush_build_sst` (ms / count) | 12270.7 (17) | 12602.1 (17) | 6145.6 (8) | 5826.6 (8) |
| `flush_wait_state_lock` max (ms) | 120.332 | 147.167 | 0.438 | 0.402 |
| `flush_wait_flush_lock` max (ms) | 0.001 | 0.000 | 0.000 | 0.001 |

> **In-flight tail event note:** Completed-only archive means exclude any event with `archive_clipped_ms = 0.0` still in flight at measurement end:
- `sustained30_c512_1k_512m_c_r1` `segment_id=19` started at `29723.64 ms` (`archive_clipped_ms = 0.0`).

## Suite D: `batch64_t16_512m` (Arm B, `--no-default-features`, 768,000 ops, 512 MiB segment)

| Run ID | TPS | Avg (ms) | P99 (ms) | P99.9 (ms) | Max (ms) | CPU/op (µs) | Peak RSS (MiB) | Dev BW (MiB/s) | Dev Avg QD | Wall (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `batch_batch64_t16_512m_b_r1` | 609,796.6 | 0.87 | 1.75 | 3.52 | 3.75 | 6.216 | 1,014.56 | 788.51 | 6.08 | 2.36 |
| `batch_batch64_t16_512m_b_r2` | 616,657.7 | 1.84 | 1.73 | 575.56 | 575.92 | 6.284 | 1,015.12 | 786.94 | 5.94 | 2.36 |

## Artifacts & Verification

- `runs.csv` — 30 verified run summaries (LF line endings, 0 mismatches vs `result.json`).
- `rotation_events.csv` — 73 rotation events (LF line endings; 73/73 `incremental_seal_hit = True`, 73/73 `archive_async_enqueued = True`, 0 fallbacks, 0 quota pauses).
- `builds.json` — exact commit SHAs, feature flags, build times, and binary SHA-256 digests.
- `summary.json` — `complete: true`, `planned_runs: 30`, `completed_runs: 30`.
- `run_rfs10_ab_z3.py` — benchmark runner script used for this experiment (with `verify_device_idle` gated on `io_in_progress == 0`).
- Local archive SHA-256: `faa2c6c0334b890c671dde3e3b81395621f4c478d4684e05457e41b97dd13f90`.
