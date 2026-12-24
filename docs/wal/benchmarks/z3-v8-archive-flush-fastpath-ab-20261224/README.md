# Z3 Single-SSD A/B Verification: Single-Pass Live V8 Archive, In-Memory SST SHA-256, and Async MemTable Drop (PR #853 / RFS6)

Date: 2026-12-24
Same-host counterbalanced A/B on a single GCP Z3 NVMe Local SSD (`512 MiB` PITR V8 segments, `512 MiB` target SST size, `10s` steady-state measurement window + `30s` sustained-write runs after `2s` warmup, two clean detached checkouts at exact merged `main` SHAs, zero source patches, both arms running true zero-env production defaults).

- **Arm A (RFS5 baseline)**: `19a4f2f04cb12464e969dde89836d251587cd46e` (merged PR #851 / RFS5)
- **Arm B (RFS6 archive + flush fast path)**: `d5d9b513384c2ae118bdc00f34336fc79f0457f6` (merged PR #853 / RFS6)
- **Environment variables**: zero `TOYKV_*` variables on both arms.

## Executive Summary

Single-pass live V8 archiving, in-memory SST SHA-256, and background `MemTableDropWorker` (**RFS6**) removed the single-core `v8-pitr-archive` ceiling and eliminated the unattributed `flush_total - flush_build_sst` gap:

1. **`v8-pitr-archive` single-core CPU saturation broken**:
   - Formal `C512 / 1 KiB` archive CPU dropped **`94.91% → 38.58%` (−59.3%)**; P99.9 fell **`281.545 → 115.741 ms` (−58.9%)**, Max fell **`2,104.2 → 1,793.3 ms` (−14.8%)**, Drain fell **`67.0 → 4.0 ms` (−94.0%)**, TPS rose **`150,467.6 → 155,906.0` (+3.6%)**, and NVMe BW climbed **`596.5 → 698.5 MiB/s` (+17.1%)**.
   - Per-segment archive time fell **−65% to −74%**: `3,474.6 ms → 1,104.4–1,401.5 ms` (`1 KiB`) and `4,666.1 ms → 1,183.4–1,323.6 ms` (`256 B`).
   - Across all **`27` Arm B (RFS6)** rotation events, `archive_queue_depth_at_enqueue` stayed **`1/4`** (`bp_wait_max = 0.0007 ms`), down from `2–3/4` (`1 KiB`) and `1–2/4` (`256 B`) across the `7` Arm A (RFS5) events.
2. **Large 30s sustained gains** (single RFS6 runs vs RFS5 PR #852 `docs/wal/benchmarks/z3-v8-single-flight-flush-ab-20261224/`):
   - `C512 / 1 KiB` (30s): **`114,404.4 → 160,333.0 TPS` (+40.1%)**, P99.9 **`391.2 → 97.0 ms` (−75.2%)**, Max **`2,179.1 → 1,757.6 ms` (−19.3%)**, `arch_cpu` **`92.91% → 43.35%`**, NVMe BW **`556.3 → 813.9 MiB/s` (+46.3%)**.
   - `C512 / 256 B` (30s): **`181,558.5 → 198,821.5 TPS` (+9.5%)**, Max **`1,809.7 → 1,516.9 ms` (−16.2%)**, `arch_cpu` **`88.43% → 22.45%` (−74.6%)**, `state_lock` max **`181.2 → 0.0 ms`**.
3. **Async `MemTableDropWorker` erased the unattributed flush tail**:
   - `flush_drop_memtable` totaled **`4.28 ms`** (`12` drops, `0.64 ms` max) in 30s `1 KiB` and **`1.69 ms`** (`4` drops, `0.72 ms` max) in 30s `256 B`.
   - `flush_total - flush_build_sst` collapsed from `4.27 s` (`1 KiB`) / `7.80 s` (`256 B`) in RFS5 to **`44 ms` / `16 ms`**.
   - `v8_seal_persist_active_boundary` max dropped **`376.6 → 27.9 ms`** (`1 KiB`) and **`781.5 → 0.27 ms`** (`256 B`).
4. **`C512 / 256 B` (10s formal, zero flushes)**: TPS shifted **`249,373.9 → 241,550.2` (−3.1%)** alongside higher NVMe overlap (`QD 13.86 → 22.91`, `BW 340.6 → 377.6 MiB/s`) as faster archive writes overlapped more aggressively inside the 10s window; P99.9 improved **`43.584 → 39.118 ms` (−10.2%)**, Max flat (`149.8 → 148.0 ms`).
5. **Remaining bottlenecks point beyond `sha2` `asm` (SHA-NI is already active via `cpufeatures`)**:
   - `sha2 = "0.10"` already dispatches to SHA-NI on x86_64 (`flush_hash_sst` at `~266 ms` for `~380 MiB` `1 KiB` SSTs ≈ `1.4–1.5 GiB/s`, consistent with Sapphire Rapids SHA-NI rather than software SHA-256).
   - Non-hash `flush_build_sst` accounts for **`~86%`** (`~1,667 ms` avg) of the `1,933 ms` per-SST flush time (`25.13 s` / `84%` duty cycle across 13 flushes in 30s `1 KiB`).
   - `archive_read_source` takes **`~711–765 ms` per `512 MiB` segment** (~60% of archive time), roughly half of which is likely the `512 MiB` `Vec<u8>` allocation / page-fault / copy overhead beyond SHA-NI hashing itself.

### Formal Throughput & Latency (12 completed runs, `--no-default-features`, 3 complete counterbalanced pairs)

| Cell (`512 MiB` Segment) | Arm | `n` | Mean TPS | Reps (TPS) | Delta | Mean P99 (ms) | Mean P99.9 (ms) | Mean Max (ms) | Mean Drain (ms) | Mean NVMe BW (MiB/s) | Mean Avg QD | Mean Peak RSS (MiB) | `v8-pitr-archive` CPU % |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `C512 / 1 KiB` | A (RFS5) | 3 | 150,467.6 | 146,702 / 150,062 / 154,638 | — | 7.097 | 281.545 | 2,104.2 | 67.0 | 596.5 | 32.59 | 4,236.6 | 94.91% |
| `C512 / 1 KiB` | B (RFS6) | 3 | 155,906.0 | 158,561 / 155,282 / 153,875 | +3.61% (2/3) | 9.053 (+27.6%) | 115.741 (-58.9%) | 1,793.3 (-14.8%) | 4.0 (-94.0%) | 698.5 (+17.1%) | 49.74 (+52.6%) | 4,032.0 (-4.8%) | 38.58% |
| `C512 / 256 B` | A (RFS5) | 3 | 249,373.9 | 250,407 / 247,912 / 249,803 | — | 3.964 | 43.584 | 149.8 | 2.3 | 340.6 | 13.86 | 3,358.4 | 0.00% |
| `C512 / 256 B` | B (RFS6) | 3 | 241,550.2 | 244,896 / 240,141 / 239,614 | -3.14% (0/3) | 6.002 (+51.4%) | 39.118 (-10.2%) | 148.0 (-1.2%) | 2.0 (-13.7%) | 377.6 (+10.9%) | 22.91 (+65.3%) | 3,071.6 (-8.5%) | 0.00% |

### Diagnostic (10s) & Sustained (30s) Summary (`--features bench`, 6 runs)

| Run ID | Arm | Cell | Win | TPS | P99 (ms) | P99.9 (ms) | Max (ms) | `arch_cpu` | `arch_total` (n / tot / max ms) | `read_src` (tot / max) | `verify` (tot / max) | `stage_sync` (tot / max) | `flush_hash_sst` (n / tot / max) | `drop_mt` (tot / max) | `pitr_reclaim` (tot / max) | BW (MiB/s) | QD |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- | --- | --- | --- | --- | ---: | ---: |
| `diag_c512_1k_512m_a_r1` | A | `1 KiB` | 10s | 142,135.9 | 7.211 | 255.736 | 2,053.4 | 95.09% | 3 / 10,000.4 / 3,474.6 | — / — | — / — | — / — | — / — / — | — / — | — / — | 583.7 | 33.11 |
| `diag_c512_1k_512m_b_r1` | B | `1 KiB` | 10s | 145,297.4 | 9.355 | 110.742 | 1,794.5 | 37.56% | 5 / 4,941.2 / 1,204.2 | 3,211.7 / 746.6 | 72.5 / 23.8 | 1,546.0 / 429.7 | 2 / 539.4 / 271.4 | 0.66 / 0.36 | 3.15 / 1.65 | 672.2 | 47.19 |
| `diag_c512_256b_512m_b_r1` | B | `256 B` | 10s | 220,850.4 | 6.928 | 69.040 | 138.1 | 0.00% | 3 / 3,677.3 / 1,247.7 | 2,266.7 / 773.4 | 164.2 / 63.6 | 1,166.6 / 415.3 | 0 / 0.0 / 0.0 | 0.00 / 0.00 | 0.00 / 0.00 | 386.7 | 22.13 |
| `diag_c512_256b_512m_a_r1` | A | `256 B` | 10s | 227,745.3 | 4.458 | 8.971 | 137.0 | 0.00% | 2 / 8,520.0 / 4,666.1 | — / — | — / — | — / — | — / — / — | — / — | — / — | 346.7 | 15.01 |
| `sustained30_c512_1k_512m_b_r1` | B | `1 KiB` | 30s | 160,333.0 | 10.499 | 97.006 | 1,757.6 | 43.35% | 14 / 16,613.7 / 1,401.5 | 9,951.2 / 801.5 | 249.7 / 23.5 | 6,077.9 / 585.6 | 13 / 3,460.5 / 274.2 | 4.28 / 0.64 | 20.26 / 4.33 | 813.9 | 68.99 |
| `sustained30_c512_256b_512m_b_r1` | B | `256 B` | 30s | 198,821.5 | 6.658 | 52.675 | 1,516.9 | 22.45% | 7 / 8,718.6 / 1,323.6 | 5,356.3 / 788.8 | 382.4 / 60.1 | 2,776.8 / 464.2 | 4 / 640.7 / 167.7 | 1.69 / 0.72 | 12.27 / 4.21 | 367.6 | 24.80 |

## Full Formal Run Matrix (`runs.csv`)

| Run ID | Arm | Value | TPS | P99 (ms) | P99.9 (ms) | Max (ms) | Drain (ms) | NVMe BW (MiB/s) | Avg QD | Peak RSS (MiB) | `arch_cpu` | `wal_cpu` | `tokio_sum` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `formal_c512_1k_512m_a_r1` | A | 1024 B | 146,702.0 | 7.419 | 453.201 | 2,161.8 | 2.6 | 581.1 | 33.90 | 4,383.4 | 94.69% | 0.67% | 432.7% |
| `formal_c512_1k_512m_b_r1` | B | 1024 B | 158,560.7 | 8.231 | 130.358 | 1,773.7 | 2.6 | 718.0 | 51.34 | 3,902.5 | 38.62% | 0.00% | 468.9% |
| `formal_c512_256b_512m_a_r1` | A | 256 B | 250,406.9 | 4.080 | 30.803 | 146.5 | 2.8 | 350.4 | 13.96 | 3,368.9 | 0.00% | 2.80% | 639.2% |
| `formal_c512_256b_512m_b_r1` | B | 256 B | 244,895.7 | 6.817 | 28.875 | 151.3 | 1.7 | 378.9 | 23.54 | 3,083.4 | 0.00% | 3.86% | 622.0% |
| `formal_c512_1k_512m_b_r2` | B | 1024 B | 155,282.0 | 9.057 | 126.020 | 1,804.9 | 6.6 | 679.3 | 50.72 | 3,840.4 | 38.62% | 0.00% | 469.7% |
| `formal_c512_1k_512m_a_r2` | A | 1024 B | 150,062.3 | 6.860 | 206.770 | 2,056.0 | 195.9 | 609.5 | 32.12 | 3,915.4 | 95.10% | 0.00% | 438.6% |
| `formal_c512_256b_512m_b_r2` | B | 256 B | 240,140.6 | 6.795 | 31.138 | 145.4 | 2.2 | 380.1 | 23.81 | 3,009.6 | 0.00% | 2.80% | 619.6% |
| `formal_c512_256b_512m_a_r2` | A | 256 B | 247,912.1 | 3.954 | 51.813 | 147.9 | 2.0 | 343.0 | 13.43 | 3,332.6 | 0.00% | 3.46% | 634.2% |
| `formal_c512_1k_512m_a_r3` | A | 1024 B | 154,638.4 | 7.014 | 184.664 | 2,094.7 | 2.5 | 599.0 | 31.76 | 4,411.0 | 94.95% | 1.73% | 448.9% |
| `formal_c512_1k_512m_b_r3` | B | 1024 B | 153,875.2 | 9.872 | 90.845 | 1,801.4 | 2.8 | 698.0 | 47.16 | 4,353.2 | 38.49% | 0.00% | 466.3% |
| `formal_c512_256b_512m_a_r3` | A | 256 B | 249,802.8 | 3.860 | 48.137 | 154.9 | 2.2 | 328.4 | 14.19 | 3,373.6 | 0.00% | 3.60% | 626.5% |
| `formal_c512_256b_512m_b_r3` | B | 256 B | 239,614.3 | 4.394 | 57.342 | 147.4 | 2.1 | 373.8 | 21.39 | 3,121.6 | 0.00% | 2.93% | 611.5% |

## Rotation Event Timeline (`rotation_events.csv`, 34 Events)

| Run ID | Seg Transition | Started Offset (ms) | `adm_stop` Clipped (ms) | `seal_prep` Full (ms) | `inst_succ` Full (ms) | `archive` Clipped (ms) | `inc_seal` BG Scanned (MiB) | `inc_seal` Tail (MiB) | Async Enqueued | Queue Depth | Backpressure Wait (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `diag_c512_1k_512m_a_r1` | `3 → 4` | 1,108.6 | 216.5 | 187.6 | 1.50 | 3,474.6 | 453.7 | 57.51 | `True` | 2 | 0.000357 |
| `diag_c512_1k_512m_a_r1` | `4 → 5` | 2,847.9 | 250.4 | 158.6 | 8.39 | 0.0 | 470.7 | 40.49 | `True` | 3 | 0.000454 |
| `diag_c512_1k_512m_a_r1` | `5 → 6` | 6,889.4 | 55.0 | 26.5 | 1.55 | 0.0 | 508.5 | 0.45 | `True` | 2 | 0.000465 |
| `diag_c512_1k_512m_a_r1` | `6 → 7` | 9,424.9 | 46.0 | 17.5 | 1.51 | 0.0 | 508.9 | 0.13 | `True` | 3 | 0.000240 |
| `diag_c512_1k_512m_b_r1` | `3 → 4` | 1,333.7 | 104.4 | 75.5 | 1.57 | 1,116.9 | 493.4 | 17.89 | `True` | 1 | 0.000499 |
| `diag_c512_1k_512m_b_r1` | `4 → 5` | 3,174.5 | 117.6 | 89.0 | 1.45 | 1,204.2 | 490.1 | 21.07 | `True` | 1 | 0.000493 |
| `diag_c512_1k_512m_b_r1` | `5 → 6` | 7,001.9 | 59.7 | 25.0 | 8.00 | 1,133.8 | 508.9 | 0.09 | `True` | 1 | 0.000376 |
| `diag_c512_1k_512m_b_r1` | `6 → 7` | 9,202.7 | 51.7 | 19.0 | 5.81 | 0.0 | 508.5 | 0.50 | `True` | 1 | 0.000343 |
| `diag_c512_256b_512m_b_r1` | `2 → 3` | 1,314.4 | 131.8 | 62.5 | 1.79 | 1,228.0 | 511.7 | 0.00 | `True` | 1 | 0.000417 |
| `diag_c512_256b_512m_b_r1` | `3 → 4` | 4,679.2 | 118.2 | 57.9 | 1.66 | 1,201.6 | 511.4 | 0.00 | `True` | 1 | 0.000486 |
| `diag_c512_256b_512m_b_r1` | `4 → 5` | 8,051.9 | 107.1 | 48.0 | 1.52 | 1,247.7 | 511.6 | 0.00 | `True` | 1 | 0.000357 |
| `diag_c512_256b_512m_a_r1` | `2 → 3` | 1,348.1 | 132.7 | 63.7 | 1.80 | 4,666.1 | 511.7 | 0.00 | `True` | 1 | 0.000383 |
| `diag_c512_256b_512m_a_r1` | `3 → 4` | 4,519.9 | 116.5 | 57.1 | 1.65 | 0.0 | 511.6 | 0.00 | `True` | 2 | 0.000498 |
| `diag_c512_256b_512m_a_r1` | `4 → 5` | 7,815.3 | 104.0 | 47.0 | 1.61 | 0.0 | 511.6 | 0.06 | `True` | 2 | 0.000400 |
| `sustained30_c512_1k_512m_b_r1` | `3 → 4` | 1,329.5 | 57.6 | 29.1 | 1.52 | 1,104.4 | 511.0 | 0.52 | `True` | 1 | 0.000577 |
| `sustained30_c512_1k_512m_b_r1` | `4 → 5` | 3,128.9 | 108.8 | 80.3 | 1.41 | 1,225.0 | 490.7 | 21.00 | `True` | 1 | 0.000521 |
| `sustained30_c512_1k_512m_b_r1` | `5 → 6` | 6,926.7 | 64.6 | 30.9 | 6.78 | 1,200.2 | 508.7 | 0.30 | `True` | 1 | 0.000486 |
| `sustained30_c512_1k_512m_b_r1` | `6 → 7` | 9,125.9 | 60.6 | 26.0 | 7.69 | 1,266.3 | 508.8 | 0.19 | `True` | 1 | 0.000512 |
| `sustained30_c512_1k_512m_b_r1` | `7 → 8` | 11,298.7 | 50.5 | 16.7 | 6.74 | 1,218.9 | 509.0 | 0.00 | `True` | 1 | 0.000328 |
| `sustained30_c512_1k_512m_b_r1` | `8 → 9` | 13,301.7 | 62.0 | 26.6 | 7.89 | 1,401.5 | 511.0 | 0.00 | `True` | 1 | 0.000343 |
| `sustained30_c512_1k_512m_b_r1` | `9 → 10` | 15,293.8 | 63.8 | 28.3 | 8.02 | 1,267.2 | 510.7 | 0.18 | `True` | 1 | 0.000368 |
| `sustained30_c512_1k_512m_b_r1` | `10 → 11` | 17,398.4 | 58.7 | 22.8 | 8.05 | 1,278.7 | 511.3 | 0.00 | `True` | 1 | 0.000560 |
| `sustained30_c512_1k_512m_b_r1` | `11 → 12` | 19,574.2 | 47.8 | 18.3 | 1.70 | 1,222.0 | 510.1 | 0.00 | `True` | 1 | 0.000630 |
| `sustained30_c512_1k_512m_b_r1` | `12 → 13` | 21,603.1 | 55.6 | 26.6 | 1.58 | 1,154.7 | 510.0 | 1.32 | `True` | 1 | 0.000433 |
| `sustained30_c512_1k_512m_b_r1` | `13 → 14` | 23,712.3 | 55.8 | 25.6 | 1.54 | 1,128.5 | 511.3 | 0.00 | `True` | 1 | 0.000501 |
| `sustained30_c512_1k_512m_b_r1` | `14 → 15` | 25,794.7 | 69.0 | 39.9 | 1.72 | 1,156.8 | 506.6 | 4.61 | `True` | 1 | 0.000371 |
| `sustained30_c512_1k_512m_b_r1` | `15 → 16` | 27,879.5 | 144.3 | 17.9 | 29.67 | 1,200.3 | 509.4 | 0.00 | `True` | 1 | 0.000370 |
| `sustained30_c512_256b_512m_b_r1` | `2 → 3` | 1,155.5 | 129.2 | 61.9 | 1.76 | 1,282.7 | 511.5 | 0.00 | `True` | 1 | 0.000454 |
| `sustained30_c512_256b_512m_b_r1` | `3 → 4` | 4,683.4 | 122.8 | 61.6 | 1.62 | 1,190.5 | 511.4 | 0.00 | `True` | 1 | 0.000446 |
| `sustained30_c512_256b_512m_b_r1` | `4 → 5` | 8,056.7 | 108.8 | 49.6 | 1.49 | 1,183.4 | 511.6 | 0.01 | `True` | 1 | 0.000421 |
| `sustained30_c512_256b_512m_b_r1` | `5 → 6` | 14,132.1 | 145.3 | 63.2 | 17.61 | 1,323.6 | 508.7 | 0.03 | `True` | 1 | 0.000728 |
| `sustained30_c512_256b_512m_b_r1` | `6 → 7` | 19,004.2 | 146.9 | 69.6 | 3.22 | 1,266.2 | 510.8 | 0.00 | `True` | 1 | 0.000475 |
| `sustained30_c512_256b_512m_b_r1` | `7 → 8` | 22,805.7 | 144.0 | 70.9 | 1.76 | 1,250.1 | 510.5 | 0.59 | `True` | 1 | 0.000458 |
| `sustained30_c512_256b_512m_b_r1` | `8 → 9` | 26,507.4 | 134.8 | 65.5 | 1.50 | 1,222.1 | 511.3 | 0.31 | `True` | 1 | 0.000408 |

Note: every row had `incremental_seal_hit=True`, `incremental_seal_quota_pause_count=0`, and `incremental_seal_fallback_reason=none`.

## Recommended Next Steps (RFS7)

1. **Break down and stream non-hash `flush_build_sst`**: `13` flushes consumed `25.13 s` (`84%` single-core duty cycle) in 30s `1 KiB`; excluding `flush_hash_sst` (`~266 ms`, `14%`), `~1,667 ms` (`86%`) per SST goes to encoding + writing + `sync_all`. Streaming SST block writes with incremental SHA-256 avoids allocating and flushing a single `512 MiB` buffer.
2. **Stream live V8 archiving with a fixed 4–8 MiB buffer**: `sha2 = "0.10"` already dispatches to SHA-NI via `cpufeatures`, so `archive_read_source` (`711–765 ms` / `512 MiB`) includes substantial `Vec<u8>` allocation/page-fault/copy overhead. Streaming read → SHA-256 update → staging write (deleting the staging file on digest mismatch) can cut both archive latency and ~`512 MiB` peak RSS.
3. **Add `sync_file_range(SYNC_FILE_RANGE_WRITE)` writeback pacing (16–32 MiB)**: faster archiving raised NVMe QD by `+53%–+65%` (`32.6 → 49.7`, `13.9 → 22.9`), coinciding with `C512 / 256 B` 10s formal −3.1% TPS and higher P99 (`3.96 → 6.00 ms` on `256 B`, `7.10 → 9.05 ms` on `1 KiB`). Paced writeback during streaming SST/archive writes should smooth dirty-page bursts.

## Environment & Methodology

- **Host**: GCP `z3-highmem-16-highlssd` (`us-east1-b`), 16 vCPUs (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`), ~125.8 GiB RAM, kernel `7.0.0-1022-gcp`.
- **Storage**: Single NVMe Local SSD `/dev/nvme1n1` (`ext4`, `rw,noatime`, 2.9 TiB) mounted at `/mnt/test-ssd` (reconfigured from default 2-disk RAID0 before cloning/building).
- **Binaries** (recorded in [`builds.json`](builds.json)):
  - `a_release` (`19a4f2f0`, `--no-default-features`): `9343e98d5e5f07ee935baa6818544561a59d4c74777fdffcb06a4746c3e1bec0`
  - `a_bench` (`19a4f2f0`, `--features bench`): `7b617fc37ff83626a4918cfae317de2accdc038f3a2f45a52aae45fb6bc62a48`
  - `b_release` (`d5d9b513`, `--no-default-features`): `d5f16ccfb113d8cc3d210ebf014d5750161c7533d525ce28055b9db3854acf62`
  - `b_bench` (`d5d9b513`, `--features bench`): `db2cd87423f10d752f79e9c2c633c806d2b7fbe2a638498cd0b66f8f1547ebdd`
- **Common `write-perf` arguments**:
  `--bench wal_async_point --threads 512 --value-size <V> --pitr --pitr-format v8 --wal --wal-io-mode parallel --compaction none --memtable-limit 8 --tokio-threads 8 --pitr-max-segment-bytes 536870912 --target-sst-size 536870912 --timed-steady --warmup-secs 2 --measurement-secs <10|30> --latency-sample-every 10 --output json`
- **Accounting notes**:
  - Arm A (`19a4f2f0`, RFS5) predates the 6 new stall phases (`flush_hash_sst`, `flush_drop_memtable`, `flush_pitr_reclaim`, `archive_read_source`, `archive_verify_objects`, `archive_stage_and_sync`), so those cells show `—` for Arm A.
  - `archive_clipped_ms` is clipped to the measurement window and recorded only after the archive call returns.
  - `v8_pitr_archive_cpu_pct` was sampled between `t0+3.0s` and `t0+10.5s` for `10s` runs (`t0+5.0s` to `t0+28.0s` for `30s` runs) via `/proc/<pid>/task`; `0.0%` on 10s `256 B` reflects the lazily spawned thread not spanning both snapshot timestamps.

## Artifact Verification & GCP Cleanup

- **Archive**: `bench-results/rfs6-ab-z3-20261224/rfs6-ab-z3-results.tar.gz`
  - SHA-256: `7bab48138346a854eb0d5a776fd60502753620dc802a773d3185820db6919bbe`
  - Completeness: `sha256sum -c` passed; `summary.json` reports `complete: true` (`planned_runs: 18`, `completed_runs: 18`, `rotation_events_count: 34`); `remote-exit.json` reports `failed: false`, `runs_started: 18`; every run directory contains valid paired `result.json` + `run-metadata.json` (`rc=0`).
- **GCP teardown**: `terraform destroy` removed all 5 temporary resources (VM, lifetime anchor, `/32` SSH firewall rule, subnet, isolated VPC) after local verification passed. All 5 `gcloud compute` checks (`instances`, `disks`, `firewall-rules`, `networks subnets`, `networks`) returned `[]`.
