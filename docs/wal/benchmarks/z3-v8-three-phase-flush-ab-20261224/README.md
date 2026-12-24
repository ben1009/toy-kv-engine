# Z3 Single-SSD A/B Verification: Three-Phase Memtable Flush Decoupling (PR #848 / RFS4)

Date: 2026-12-24
Same-host counterbalanced A/B on a single GCP Z3 NVMe Local SSD (`512 MiB` PITR V8 segments, `512 MiB` target SST size, `10s` steady-state measurement window + `30s` sustained-write runs after `2s` warmup, two clean detached checkouts at exact merged `main` SHAs, zero source patches, both arms running true zero-env production defaults).

- **Arm A (RFS3 baseline)**: `84421c6240c4cfb3c9b72834a4ace3a4d38442a4` (merged PR #847 / RFS3)
- **Arm B (RFS4 3-phase flush)**: `fb9c39744b6bc23f242e5f91dad9b4841ab28ead` (merged PR #848 / RFS4)
- **Environment variables**: zero `TOYKV_*` variables on both arms.

## Executive Summary

Three-phase memtable flush decoupling (**RFS4**) succeeded in removing `state_lock` serialization from memtable flushes — cutting **`flush_wait_state_lock` max from `5,525.6 ms` (RFS3 in PR #846 `docs/wal/benchmarks/z3-v8-async-archive-ab-20261224/`) to `0.0 ms` (10s diag) / `1.371 ms` (30s `1 KiB`) / `22.307 ms` (30s `256 B`)**, and moving file hashing and file/directory sync out of Phase 3 (`flush_manifest_and_publish` dropped from `610.9 ms` to `0.603 ms`, reflecting the moved Hash/Sync work rather than Manifest serialization itself getting ~1,013× faster) — **but `C512 / 1 KiB` throughput stayed flat at `~94.0K TPS` (+0.13%) and Max latency rose from `6,328.3 ms` to `8,201.5 ms` (+29.6%)**.

The diagnostic and 30-second sustained suites directly explain why (note: formal completed only 2 counterbalanced pairs, `n=2`, and the 30s sustained runs are single RFS4 runs, so these results are not yet sufficient to prove SSD saturation or long-term archive stability):

1. **The `5.5–8.2 s` tail stall shifted directly onto `flush_lock` (thundering herd)**:
   - Under `C512`, when `SourceSpoolLimit` triggers on V8 Point Put, writers enter `kv-engine/src/lsm_storage/native_write.rs:321–350`, call `retry_after_capacity_error_admitted()`, and dispatch `flush_immutable_for_source_spool_pressure()` (`kv-engine/src/lsm_storage.rs:21412`, `21529`), which enters `force_flush_next_imm_memtable()` and blocks on `self.flush_lock.lock()` (`kv-engine/src/lsm_storage.rs:24910`).
   - Each writer that acquires `flush_lock` builds the next pending immutable memtable before returning, causing back-to-back ~`1.4–2.1 s` SST builds and queueing all 512 writers behind one lock:
     - `diag_c512_1k_512m_b_r1` (10s): `514` `flush_wait_flush_lock` waits, **`5,502.3 ms` max**, `3` SST builds (`5,027.1 ms` total, `1,862.6 ms` max), `0.0 ms` `state_lock` max.
     - `sustained30_c512_1k_512m_b_r1` (30s): `1,026` waits (two waves of ~512 writers), **`8,139.6 ms` max**, `8` SST builds (`14,365.1 ms` total, `2,066.6 ms` max), `1.371 ms` `state_lock` max.
     - `sustained30_c512_256b_512m_b_r1` (30s): `514` waits (one wave once the first flush fired), **`7,006.7 ms` max**, `4` SST builds (`5,235.7 ms` total, `1,432.7 ms` max), `22.307 ms` `state_lock` max.
2. **Single-threaded archive CPU saturation increased on `C512 / 1 KiB`**:
   - In formal `1 KiB` runs, `v8-pitr-archive` CPU jumped from **`72.39%` (RFS3) to `95.03%` (RFS4, +31.3%)**, saturating a full core (`91.96%` in 30s `1 KiB`, `85.56%` in 30s `256 B`).
   - Aggregate NVMe write bandwidth climbed **`423.8 → 520.4 MiB/s` (+22.8%)**, average queue depth nearly doubled (**`20.24 → 36.75`, +81.6%**), and peak RSS grew **`4,408.1 → 5,201.6 MiB` (+18.0%)**.
3. **`C512 / 256 B` (10s, zero flushes) showed slight gains with no regression**:
   - Formal TPS rose **`245,388.8 → 249,021.7` (+1.48%, 2/2 wins)**, P99.9 dropped **`46.244 → 27.232 ms` (−41.1%)**, and Max stayed flat (**`154.3 → 155.9 ms`**, +1.1%).
   - In the 30-second sustained `256 B` run (whole 30 s run average: **`174,471.2` TPS**, no separate post-flush window TPS was recorded), memtable flushes fired (`4` SST builds, `5,235.7 ms` total) and Max latency reached **`7,128.9 ms`** (`flush_lock` max `7,006.7 ms`).
4. **Archive queue stayed bounded under 30s sustained writes, aided by `flush_lock` pauses**:
   - `sustained30_c512_1k_512m_b_r1`: `9` rotations, archive `3.37–3.58 s` per `512 MiB` segment, queue depth stayed at **`1–3/4`** (never hit `4/4`). Inter-rotation gaps widened to `4.7–5.8 s` during `flush_lock` stalls (`2.8s → 8.6s`, `17.0s → 21.7s`, `21.7s → 27.3s`), giving `v8-pitr-archive` time to drain.
   - `sustained30_c512_256b_512m_b_r1`: `7` rotations, archive `4.08–4.54 s` per `512 MiB` segment, queue depth stayed at **`1–2/4`**, with a **`7.9 s` inter-rotation gap** (`7.9s → 15.9s`) coinciding with the first flush storm.
   - All `25` rotation events across the diagnostic and sustained suites recorded `archive_async_enqueued=True`, `incremental_seal_hit=True`, `incremental_seal_quota_pause_count=0`, `incremental_seal_fallback_reason=none`, and `archive_backpressure_wait_ms` between `0.000258 ms` and `0.000568 ms`.
5. **P1 reliability bug uncovered in both RFS3 `1 KiB` failures**:
   - `formal_c512_1k_512m_a_r3` (rep 3, Arm A) and `diag_c512_1k_512m_a_r1` (Arm A) both exited `rc=1` with:
     `Error: v8 source-spool capacity is exhausted — Caused by: v7 source spool limit exceeded`.
   - Code inspection pinpointed the sole occurrence in the repository at **`kv-engine/src/lsm_storage.rs:21419`**: once `imm_memtables` drains to empty, if `image_owner.source_spool_generation_changed(generation)` has not yet flipped while `v8-pitr-archive` is still archiving a sealed segment, the path fails immediately instead of waiting on the in-flight background archive worker to release spool capacity.

### Formal Throughput & Latency (8 completed runs, `--no-default-features`, 2 complete counterbalanced reps)

> **Incomplete rep 3 disclosure**: The planned 12-run formal suite stopped on run 9 (`formal_c512_1k_512m_a_r3`, RFS3) due to the `v8 source-spool capacity is exhausted` failure at `kv-engine/src/lsm_storage.rs:21419`. Averages below cover the **2 complete counterbalanced pairs** (`r1` and `r2`, `n=2` per cell/arm).

| Cell (`512 MiB` Segment) | Arm | `n` | Mean TPS | Reps (TPS) | Delta | Mean P99 (ms) | Mean P99.9 (ms) | Mean Max (ms) | Mean Drain (ms) | Mean NVMe BW (MiB/s) | Mean Avg QD | Mean Peak RSS (MiB) | `v8-pitr-archive` CPU % |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `C512 / 1 KiB` | A (RFS3) | 2 | 93,930.2 | 94,783 / 93,078 | — | 6.035 | 177.575 | 6,328.3 | 675.9 | 423.8 | 20.24 | 4,408.1 | 72.39% |
| `C512 / 1 KiB` | B (RFS4) | 2 | 94,049.5 | 93,598 / 94,501 | +0.13% (1/2) | 4.595 (−23.9%) | 237.561 (+33.8%) | 8,201.5 (+29.6%) | 2,708.1 (+300.7%) | 520.4 (+22.8%) | 36.75 (+81.6%) | 5,201.6 (+18.0%) | 95.03% (+31.3%) |
| `C512 / 256 B` | A (RFS3) | 2 | 245,388.8 | 245,885 / 244,893 | — | 3.993 | 46.244 | 154.3 | 1.9 | 334.1 | 12.79 | 3,229.4 | 0.00% |
| `C512 / 256 B` | B (RFS4) | 2 | 249,021.7 | 249,438 / 248,606 | +1.48% (2/2) | 4.186 (+4.8%) | 27.232 (−41.1%) | 155.9 (+1.1%) | 2.1 (+10.4%) | 339.6 (+1.7%) | 14.46 (+13.1%) | 3,274.1 (+1.4%) | 0.00% |

### Diagnostic (10s) & Sustained (30s) Summary (`--features bench`, 6 runs)

The 6-run diagnostic/sustained suite was launched in a separate runner (`run_rfs4_diag_z3.py`) reusing the exact prebuilt `--features bench` binaries verified by SHA-256 from `builds.json` (zero rebuilds). Per-run failures were recorded without aborting subsequent runs.

| Run ID | Arm | Cell | Window | Status | TPS | P99 (ms) | P99.9 (ms) | Max (ms) | Drain (ms) | `rot_ev` | `state_lock` (n / max ms) | `flush_lock` (n / max ms) | `build_sst` (n / total ms) | `manifest_pub` (n / total ms) | `arch_cpu` | BW (MiB/s) | Avg QD | Peak RSS (MiB) |
| --- | --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| `diag_c512_1k_512m_a_r1` | A | `1 KiB` | 10s | `FAILED (rc=1)` | — | — | — | — | — | — | — | — | — | — | 71.92% | 483.7 | 26.35 | — |
| `diag_c512_1k_512m_b_r1` | B | `1 KiB` | 10s | `OK` | 96,367.5 | 4.213 | 102.828 | 8,059.7 | 2,792.6 | 3 | 7 / 0.000 | **514 / 5,502.3** | 3 / 5,027.1 | 2 / 0.603 | **94.95%** | 503.4 | 37.13 | 4,871.4 |
| `diag_c512_256b_512m_b_r1` | B | `256 B` | 10s | `OK` | 231,323.1 | 3.701 | 51.889 | 138.7 | 42.9 | 3 | 0 / 0.000 | 0 / 0.0 | 0 / 0.0 | 0 / 0.0 | 0.00% | 352.0 | 14.37 | 2,163.8 |
| `diag_c512_256b_512m_a_r1` | A | `256 B` | 10s | `OK` | 233,449.2 | 3.730 | 53.127 | 133.8 | 2.3 | 3 | 0 / 0.000 | — | 0 / 0.0 | 0 / 0.0 | 0.00% | 343.7 | 14.72 | 2,230.4 |
| `sustained30_c512_1k_512m_b_r1` | B | `1 KiB` | 30s | `OK` | 99,177.1 | 6.202 | 145.010 | 8,193.2 | 2.2 | 9 | 1,034 / 1.371 | **1,026 / 8,139.6** | 8 / 14,365.1 | 8 / 2.299 | **91.96%** | 539.4 | 38.90 | 6,554.5 |
| `sustained30_c512_256b_512m_b_r1` | B | `256 B` | 30s | `OK` | 174,471.2 | 5.712 | 42.167 | 7,128.9 | 1.8 | 7 | 518 / 22.307 | **514 / 7,006.7** | 4 / 5,235.7 | 4 / 1.065 | **85.56%** | 343.4 | 19.32 | 3,436.0 |

`diag_c512_1k_512m_a_r1` failed at `wall=13.1351s` with `Error: v8 source-spool capacity is exhausted — Caused by: v7 source spool limit exceeded`.

### Comparison to RFS3 PR #846 Diagnostic Baseline (`docs/wal/benchmarks/z3-v8-async-archive-ab-20261224/`, `C512 / 1 KiB`, 10s)

| Metric | RFS3 (`PR #846` `z3-v8-async-archive-ab-20261224` `diag_c512_1k_512m_b_r1`) | RFS4 (`diag_c512_1k_512m_b_r1`) | Effect |
| --- | ---: | ---: | --- |
| `flush_wait_state_lock` max | 5,525.6 ms | **0.000 ms** | Eliminated |
| `flush_wait_flush_lock` max | N/A | **5,502.3 ms** (514 waits) | Stall relocated to `flush_lock` |
| `flush_manifest_and_publish` total | 610.9 ms (2 calls, incl. Hash/Sync) | **0.603 ms** (2 calls, excl. Hash/Sync) | Hash/Sync moved to Phase 2 |
| `flush_build_sst` total | 4,454.8 ms (3 calls) | 5,027.1 ms (3 calls) | Slightly slower under archive contention |
| `v8-pitr-archive` CPU | 71.38% | **94.95%** | Single archive core saturated |

## Full Formal Run Matrix (`formal-runs.csv`)

| Run ID | Arm | Value | TPS | P99 (ms) | P99.9 (ms) | Max (ms) | Drain (ms) | NVMe BW (MiB/s) | Avg QD | Peak RSS (MiB) | `arch_cpu` | `wal_cpu` | `tokio_sum` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `formal_c512_1k_512m_a_r1` | A | 1024 B | 94,782.7 | 6.768 | 66.531 | 6,295.3 | 575.5 | 426.7 | 20.85 | 4,394.3 | 73.52% | 0.00% | 273.7% |
| `formal_c512_1k_512m_b_r1` | B | 1024 B | 93,598.1 | 5.341 | 158.390 | 8,169.8 | 2,595.6 | 520.6 | 37.09 | 5,223.8 | 94.96% | 0.00% | 269.6% |
| `formal_c512_256b_512m_a_r1` | A | 256 B | 245,885.0 | 4.013 | 41.056 | 150.6 | 1.9 | 346.4 | 11.78 | 3,201.0 | 0.00% | 5.06% | 632.0% |
| `formal_c512_256b_512m_b_r1` | B | 256 B | 249,437.6 | 4.224 | 28.932 | 158.6 | 2.1 | 343.9 | 14.34 | 3,322.5 | 0.00% | 5.99% | 636.7% |
| `formal_c512_1k_512m_b_r2` | B | 1024 B | 94,500.8 | 3.849 | 316.732 | 8,233.1 | 2,820.7 | 520.3 | 36.40 | 5,179.3 | 95.10% | 0.67% | 270.5% |
| `formal_c512_1k_512m_a_r2` | A | 1024 B | 93,077.6 | 5.303 | 288.619 | 6,361.4 | 776.4 | 421.0 | 19.62 | 4,421.8 | 71.26% | 0.93% | 272.5% |
| `formal_c512_256b_512m_b_r2` | B | 256 B | 248,605.7 | 4.148 | 25.532 | 153.3 | 2.2 | 335.4 | 14.58 | 3,225.8 | 0.00% | 5.59% | 635.0% |
| `formal_c512_256b_512m_a_r2` | A | 256 B | 244,892.6 | 3.972 | 51.431 | 158.0 | 1.9 | 321.8 | 13.80 | 3,257.8 | 0.00% | 6.79% | 626.2% |

Run 9 (`formal_c512_1k_512m_a_r3`, RFS3) failed with `rc=1` (`v8 source-spool capacity is exhausted`).

## Rotation Event Timeline (`rotation_events.csv`, 25 Events)

| Run ID | Seg Transition | Started Offset (ms) | `adm_stop` Clipped (ms) | `seal_prep` Full (ms) | `inst_succ` Full (ms) | `archive` Clipped (ms) | `inc_seal` BG Scanned (MiB) | `inc_seal` Tail (MiB) | Async Enqueued | Queue Depth | Backpressure Wait (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `diag_c512_1k_512m_b_r1` | `3 → 4` | 1,193.2 | 78.0 | 49.4 | 1.45 | 3,393.7 | 507.3 | 4.32 | `True` | 2 | 0.000338 |
| `diag_c512_1k_512m_b_r1` | `4 → 5` | 2,807.9 | 58.0 | 29.7 | 1.41 | 3,349.3 | 507.5 | 3.77 | `True` | 3 | 0.000454 |
| `diag_c512_1k_512m_b_r1` | `5 → 6` | 8,137.0 | 49.5 | 22.9 | 1.74 | 0.0 | 511.9 | 0.12 | `True` | 2 | 0.000258 |
| `diag_c512_256b_512m_b_r1` | `2 → 3` | 1,191.2 | 133.1 | 65.4 | 1.72 | 4,519.4 | 511.5 | 0.00 | `True` | 1 | 0.000424 |
| `diag_c512_256b_512m_b_r1` | `3 → 4` | 4,408.4 | 120.2 | 58.5 | 1.51 | 0.0 | 511.7 | 0.00 | `True` | 2 | 0.000334 |
| `diag_c512_256b_512m_b_r1` | `4 → 5` | 7,749.6 | 112.9 | 53.0 | 1.49 | 0.0 | 511.5 | 0.26 | `True` | 2 | 0.000427 |
| `diag_c512_256b_512m_a_r1` | `2 → 3` | 1,128.1 | 129.7 | 63.2 | 1.73 | 4,755.6 | 511.5 | 0.21 | `True` | 1 | 0.000477 |
| `diag_c512_256b_512m_a_r1` | `3 → 4` | 4,435.3 | 125.5 | 63.0 | 1.69 | 0.0 | 511.0 | 0.63 | `True` | 2 | 0.000563 |
| `diag_c512_256b_512m_a_r1` | `4 → 5` | 7,842.8 | 108.4 | 48.3 | 1.54 | 0.0 | 511.6 | 0.00 | `True` | 2 | 0.000482 |
| `sustained30_c512_1k_512m_b_r1` | `3 → 4` | 1,113.9 | 174.1 | 145.3 | 1.62 | 3,452.0 | 467.0 | 44.24 | `True` | 2 | 0.000422 |
| `sustained30_c512_1k_512m_b_r1` | `4 → 5` | 2,826.9 | 54.4 | 25.7 | 1.39 | 3,455.7 | 508.0 | 3.28 | `True` | 3 | 0.000448 |
| `sustained30_c512_1k_512m_b_r1` | `5 → 6` | 8,639.7 | 41.2 | 14.7 | 1.62 | 3,378.9 | 512.0 | 0.00 | `True` | 2 | 0.000418 |
| `sustained30_c512_1k_512m_b_r1` | `6 → 7` | 13,799.7 | 34.5 | 10.0 | 2.30 | 3,578.6 | 511.2 | 0.00 | `True` | 1 | 0.000352 |
| `sustained30_c512_1k_512m_b_r1` | `7 → 8` | 15,329.4 | 185.3 | 155.7 | 1.84 | 3,432.0 | 461.1 | 50.15 | `True` | 2 | 0.000336 |
| `sustained30_c512_1k_512m_b_r1` | `8 → 9` | 16,995.6 | 192.6 | 161.7 | 2.91 | 3,369.7 | 462.8 | 48.32 | `True` | 3 | 0.000314 |
| `sustained30_c512_1k_512m_b_r1` | `9 → 10` | 21,673.6 | 43.4 | 15.5 | 1.77 | 3,523.6 | 511.9 | 0.09 | `True` | 2 | 0.000268 |
| `sustained30_c512_1k_512m_b_r1` | `10 → 11` | 27,340.8 | 38.8 | 12.0 | 2.92 | 0.0 | 511.2 | 0.00 | `True` | 2 | 0.000466 |
| `sustained30_c512_1k_512m_b_r1` | `11 → 12` | 29,060.8 | 150.1 | 120.0 | 2.19 | 0.0 | 480.2 | 31.06 | `True` | 2 | 0.000381 |
| `sustained30_c512_256b_512m_b_r1` | `2 → 3` | 1,361.9 | 135.5 | 65.0 | 1.94 | 4,544.7 | 511.1 | 0.00 | `True` | 1 | 0.000568 |
| `sustained30_c512_256b_512m_b_r1` | `3 → 4` | 4,561.1 | 120.1 | 57.4 | 1.91 | 4,328.2 | 511.6 | 0.00 | `True` | 2 | 0.000435 |
| `sustained30_c512_256b_512m_b_r1` | `4 → 5` | 7,906.9 | 117.3 | 58.3 | 1.33 | 4,079.8 | 511.4 | 0.29 | `True` | 2 | 0.000357 |
| `sustained30_c512_256b_512m_b_r1` | `5 → 6` | 15,851.7 | 92.9 | 41.4 | 1.66 | 4,112.2 | 512.0 | 0.03 | `True` | 1 | 0.000361 |
| `sustained30_c512_256b_512m_b_r1` | `6 → 7` | 20,846.6 | 98.6 | 49.0 | 1.87 | 4,370.5 | 510.9 | 0.74 | `True` | 1 | 0.000359 |
| `sustained30_c512_256b_512m_b_r1` | `7 → 8` | 24,219.8 | 130.9 | 64.3 | 2.09 | 4,480.4 | 511.4 | 0.03 | `True` | 2 | 0.000362 |
| `sustained30_c512_256b_512m_b_r1` | `8 → 9` | 27,711.6 | 117.9 | 52.5 | 1.95 | 0.0 | 511.1 | 0.00 | `True` | 2 | 0.000356 |

Note: every row had `incremental_seal_hit=True`, `incremental_seal_quota_pause_count=0`, and `incremental_seal_fallback_reason=none`.

## Recommended Next Steps

1. **Fix the P1 `v8 source-spool capacity is exhausted` premature failure (`kv-engine/src/lsm_storage.rs:21419`)** — wait for the in-flight background archive worker when sealed segments are still pending reclamation instead of immediately failing after `imm_memtables` drains.
2. **Eliminate the `flush_lock` thundering herd (`kv-engine/src/lsm_storage/native_write.rs:321–350`, `kv-engine/src/lsm_storage.rs:21412`, `21529`, `24910`)** — coalesce concurrent `SourceSpoolLimit` flush triggers onto a single-flight background flush worker so writers asynchronously wait for quota release instead of serializing through `flush_lock`.
3. **Address single-threaded `v8-pitr-archive` CPU saturation** (`92–95%` on `1 KiB`, `85.6%` on 30s `256 B`) before attempting to raise sustained `1 KiB` throughput past `~100K TPS` or re-running a longer sustained test without `flush_lock` throttling.

## Environment & Methodology

- **Host**: GCP `z3-highmem-16-highlssd` (`us-east1-b`), 16 vCPUs (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`), ~125.8 GiB RAM, kernel `7.0.0-1022-gcp`.
- **Storage**: Single NVMe Local SSD `/dev/nvme1n1` (`ext4`, `rw,noatime`, 2.9 TiB) mounted at `/mnt/test-ssd` (reconfigured from default 2-disk RAID0 before cloning/building).
- **Binaries** (recorded in [`builds.json`](builds.json)):
  - `a_release` (`84421c62`, `--no-default-features`): `c2b66af0ed701b8ec813c6e82c81cfbcbb639efbc1936260f85c3546e13e651c`
  - `a_bench` (`84421c62`, `--features bench`): `3cca0046d2a00453b6781debb056a8da8d173d144abbffc8db6067599b92f8eb`
  - `b_release` (`fb9c3974`, `--no-default-features`): `cc5921533d5193b4f37013d5672f7df3a433ad7b0064e295f45de5dadd683e74`
  - `b_bench` (`fb9c3974`, `--features bench`): `b95d827c6fd2ac9cea71429d200d590696e3e44d561a1d9656b6fd392adbf97b`
- **Common `write-perf` arguments**:
  `--bench wal_async_point --threads 512 --value-size <V> --pitr --pitr-format v8 --wal --wal-io-mode parallel --compaction none --memtable-limit 8 --tokio-threads 8 --pitr-max-segment-bytes 536870912 --target-sst-size 536870912 --timed-steady --warmup-secs 2 --measurement-secs <10|30> --latency-sample-every 10 --output json`
- **Accounting notes**:
  - `cpu_us_per_op` is blank because `--timed-steady` does not emit that field.
  - `archive_clipped_ms` is clipped to the measurement window and recorded only after the archive call returns (`0.0` indicates no completed per-event duration at the snapshot, not zero queued or active archive work).
  - `v8_pitr_archive_cpu_pct` was sampled between `t0+3.0s` and `t0+10.5s` for `10s` runs (`t0+5.0s` to `t0+28.0s` for `30s` runs) via `/proc/<pid>/task`; `0.0%` on 10s `256 B` reflects the lazily spawned thread not spanning both snapshot timestamps.
  - Per-segment WAL SQE counter deltas are omitted whenever `rotation_event_count > 0` because counters reset on segment rotation.
  - `diag_c512_256b_512m_a_r1` reports blank `flush_wait_flush_lock` fields because Arm A (`84421c62`, RFS3) predates `StallPhaseId::FlushWaitFlushLock`.

## Artifact Verification & GCP Cleanup

- **Formal archive**: `bench-results/rfs4-ab-z3-20261224/rfs4-ab-z3-results.tar.gz`
  - SHA-256: `0506b18b4bc44098735b93db493f81769822905c6e20e34ce3f3122a632f28e5`
  - Completeness: `sha256sum -c` passed; `8` clean formal runs (`result.json` + `run-metadata.json`, `rc=0`) + run 9 (`run-metadata.json` + `stderr.log`, `rc=1`, `v8 source-spool capacity is exhausted`). `summary.json` reports `complete: false` (`completed_runs: 8`, `planned_runs: 18`); `remote-exit.json` reports `failed: true`, `runs_started: 9`.
- **Diagnostic + sustained archive**: `bench-results/rfs4-ab-z3-20261224/rfs4-diag-z3-results.tar.gz`
  - SHA-256: `0a57b3599baa7d329c861906ce955d4e515335dc481e110e81497d9effae44d5`
  - Completeness: `sha256sum -c` passed; `summary.json` reports `complete: true` (`planned_runs: 6`, `completed_runs: 6`, `succeeded_runs: 5`, `failed_runs: 1`, `rotation_events_count: 25`); `remote-exit.json` reports `failed: false`, `runs_started: 6`; every succeeded run has valid paired `result.json` + `run-metadata.json`.
- **GCP teardown**: `terraform destroy` removed all 5 temporary resources (VM, lifetime anchor, `/32` SSH firewall rule, subnet, isolated VPC) after local verification passed. All 6 `gcloud` list checks (`instances`, `disks`, `firewall-rules`, `networks`, `subnets`, `routes`) returned `[]`.
