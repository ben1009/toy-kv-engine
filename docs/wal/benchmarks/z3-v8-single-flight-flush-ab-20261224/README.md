# Z3 Single-SSD A/B Verification: Single-Flight Flush & Async V8 Source-Spool Wait (PR #851 / RFS5)

Date: 2026-12-24
Same-host counterbalanced A/B on a single GCP Z3 NVMe Local SSD (`512 MiB` PITR V8 segments, `512 MiB` target SST size, `10s` steady-state measurement window + `30s` sustained-write runs after `2s` warmup, two clean detached checkouts at exact merged `main` SHAs, zero source patches, both arms running true zero-env production defaults).

- **Arm A (RFS4 baseline)**: `d9bb7914482479f9ea5b91f8f0d22bba591dd8f9` (merged PR #849 / RFS4)
- **Arm B (RFS5 single-flight flush)**: `19a4f2f04cb12464e969dde89836d251587cd46e` (merged PR #851 / RFS5)
- **Environment variables**: zero `TOYKV_*` variables on both arms.

## Executive Summary

Single-flight background flush and async V8 source-spool wait (**RFS5**) completely eliminated the `flush_lock` thundering herd introduced in RFS4 — cutting **`flush_wait_flush_lock` max from `5,430.5 ms` (`514` waits) to `0.0 ms`** across the 10s diagnostic and both 30s sustained runs — and delivered a **+60.0% formal throughput gain on `C512 / 1 KiB` (`94,453.9 → 151,112.9 TPS`, 3/3 paired wins)** while cutting Max latency by **−74.2% (`8,307.6 → 2,145.1 ms`)**, Drain time by **−99.9% (`2,930.0 → 2.4 ms`)**, and Peak RSS by **−19.1% (`5,195.5 → 4,204.7 MiB`)**.

1. **`flush_lock` thundering herd eliminated**:
   - `diag_c512_1k_512m_a_r1` (RFS4, 10s): `514` waits, **`5,430.5 ms` max**, `11.2 ms` `state_lock` max.
   - `diag_c512_1k_512m_b_r1` (RFS5, 10s): `5` waits, **`0.0 ms` max**, `0.0 ms` `state_lock` max.
   - `sustained30_c512_1k_512m_b_r1` (RFS5, 30s): `12` waits, **`0.0 ms` max**, `2.5 ms` `state_lock` max.
   - `sustained30_c512_256b_512m_b_r1` (RFS5, 30s): `8` waits, **`0.0 ms` max**, `181.2 ms` `state_lock` max.
2. **30s sustained throughput improved with much lower Max latency** (single RFS5 runs compared to RFS4 PR #849 `docs/wal/benchmarks/z3-v8-three-phase-flush-ab-20261224/`):
   - `C512 / 1 KiB` (30s): `99,177.1 → 114,404.4 TPS` (**+15.4%**), Max `8,193.2 → 2,179.1 ms` (**−73.4%**), `10` SST builds (`19,086.2 ms` total, `2,170.0 ms` max).
   - `C512 / 256 B` (30s): `174,471.2 → 181,558.5 TPS` (**+4.1%**), Max `7,128.9 → 1,809.7 ms` (**−74.6%**), `6` SST builds (`9,273.5 ms` total, `1,683.3 ms` max).
3. **`C512 / 256 B` (10s, zero flushes) remained flat on TPS with halved P99.9**:
   - Formal TPS `247,736.6 → 248,344.5` (+0.25%), P99.9 `48.408 → 23.689 ms` (**−51.1%**), Max `150.1 → 152.7 ms`.
4. **Archive queue stayed bounded, but single-core `v8-pitr-archive` CPU remains saturated**:
   - Across all `30` rotation events, `archive_queue_depth_at_enqueue` stayed **`1–3/4`** (never hit `4/4`), `archive_backpressure_wait_ms` max was **`0.0008 ms`**, and every event recorded `incremental_seal_hit=True`, `incremental_seal_quota_pause_count=0`, and `incremental_seal_fallback_reason=none`.
   - Even without `flush_lock` stalls, `v8-pitr-archive` remained pinned at **`92.9%–95.2%`** on `1 KiB` (`3.47–3.82 s` per `512 MiB` segment) and **`88.4%`** on 30s `256 B` (`4.40–4.85 s` per segment).
   - The remaining `~1.81–2.18 s` Max latency floor now tracks single-flush **`flush_build_sst` max (`1.68–2.34 s`)**.

### Formal Throughput & Latency (12 completed runs, `--no-default-features`, 3 complete counterbalanced pairs)

| Cell (`512 MiB` Segment) | Arm | `n` | Mean TPS | Reps (TPS) | Delta | Mean P99 (ms) | Mean P99.9 (ms) | Mean Max (ms) | Mean Drain (ms) | Mean NVMe BW (MiB/s) | Mean Avg QD | Mean Peak RSS (MiB) | `v8-pitr-archive` CPU % |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `C512 / 1 KiB` | A (RFS4) | 3 | 94,453.9 | 94,593 / 93,350 / 95,418 | — | 4.970 | 296.024 | 8,307.6 | 2,930.0 | 508.8 | 36.57 | 5,195.5 | 94.96% |
| `C512 / 1 KiB` | B (RFS5) | 3 | 151,112.9 | 150,712 / 156,202 / 146,424 | +59.99% (3/3) | 6.905 (+38.9%) | 224.912 (-24.0%) | 2,145.1 (-74.2%) | 2.4 (-99.9%) | 597.9 (+17.5%) | 32.15 (-12.1%) | 4,204.7 (-19.1%) | 94.82% |
| `C512 / 256 B` | A (RFS4) | 3 | 247,736.6 | 244,992 / 249,614 / 248,604 | — | 3.997 | 48.408 | 150.1 | 13.8 | 336.1 | 12.01 | 3,222.8 | 0.00% |
| `C512 / 256 B` | B (RFS5) | 3 | 248,344.5 | 253,053 / 244,157 / 247,823 | +0.25% (1/3) | 4.225 (+5.7%) | 23.689 (-51.1%) | 152.7 (+1.7%) | 2.1 (-84.9%) | 325.1 (-3.3%) | 13.19 (+9.8%) | 3,441.1 (+6.8%) | 0.00% |

### Diagnostic (10s) & Sustained (30s) Summary (`--features bench`, 6 runs)

| Run ID | Arm | Cell | Window | TPS | P99 (ms) | P99.9 (ms) | Max (ms) | Drain (ms) | `rot_ev` | `state_lock` (n / max ms) | `flush_lock` (n / max ms) | `build_sst` (n / total / max ms) | `arch_cpu` | BW (MiB/s) | Avg QD | Peak RSS (MiB) |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- | ---: | ---: | ---: | ---: |
| `diag_c512_1k_512m_a_r1` | A | `1 KiB` | 10s | 96,783.7 | 5.916 | 75.871 | 8,089.3 | 2929.7 | 3 | 7 / 11.218 | 514 / 5,430.5 | 3 / 4,917.2 / 1,918.5 | 93.61% | 507.0 | 36.36 | 4,934.5 |
| `diag_c512_1k_512m_b_r1` | B | `1 KiB` | 10s | 140,771.7 | 7.457 | 161.837 | 2,125.1 | 2.7 | 4 | 7 / 0.000 | 5 / 0.0 | 3 / 4,919.9 / 2,337.9 | 94.96% | 567.1 | 33.40 | 4,313.1 |
| `diag_c512_256b_512m_b_r1` | B | `256 B` | 10s | 226,734.6 | 4.642 | 8.818 | 134.2 | 2.0 | 3 | 0 / 0.000 | 0 / 0.0 | 0 / 0.0 / 0.0 | 0.00% | 344.4 | 14.93 | 3,404.1 |
| `diag_c512_256b_512m_a_r1` | A | `256 B` | 10s | 234,156.0 | 6.223 | 9.837 | 138.1 | 5.3 | 3 | 0 / 0.000 | 0 / 0.0 | 0 / 0.0 / 0.0 | 0.00% | 354.4 | 16.16 | 2,196.4 |
| `sustained30_c512_1k_512m_b_r1` | B | `1 KiB` | 30s | 114,404.4 | 7.923 | 391.194 | 2,179.1 | 39.9 | 10 | 22 / 2.479 | 12 / 0.0 | 10 / 19,086.2 / 2,170.0 | 92.91% | 556.3 | 38.55 | 4,695.3 |
| `sustained30_c512_256b_512m_b_r1` | B | `256 B` | 30s | 181,558.5 | 7.043 | 67.832 | 1,809.7 | 3.8 | 7 | 14 / 181.152 | 8 / 0.0 | 6 / 9,273.5 / 1,683.3 | 88.43% | 377.9 | 22.88 | 4,400.9 |

## Full Formal Run Matrix (`runs.csv`)

| Run ID | Arm | Value | TPS | P99 (ms) | P99.9 (ms) | Max (ms) | Drain (ms) | NVMe BW (MiB/s) | Avg QD | Peak RSS (MiB) | `arch_cpu` | `wal_cpu` | `tokio_sum` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `formal_c512_1k_512m_a_r1` | A | 1024 B | 94,592.9 | 3.997 | 286.187 | 8,236.0 | 2919.5 | 506.8 | 34.51 | 5,184.9 | 94.95% | 0.53% | 271.3% |
| `formal_c512_1k_512m_b_r1` | B | 1024 B | 150,712.3 | 6.716 | 312.786 | 2,114.5 | 2.4 | 598.6 | 33.36 | 3,939.2 | 94.96% | 0.40% | 438.2% |
| `formal_c512_256b_512m_a_r1` | A | 256 B | 244,991.7 | 4.214 | 63.169 | 145.4 | 37.1 | 349.5 | 12.88 | 3,205.2 | 0.00% | 2.66% | 636.0% |
| `formal_c512_256b_512m_b_r1` | B | 256 B | 253,053.0 | 4.227 | 9.517 | 155.9 | 2.3 | 323.7 | 13.05 | 3,522.9 | 0.00% | 5.59% | 635.5% |
| `formal_c512_1k_512m_b_r2` | B | 1024 B | 156,202.1 | 6.840 | 192.288 | 2,089.2 | 2.4 | 621.8 | 35.02 | 4,430.9 | 94.29% | 0.93% | 450.3% |
| `formal_c512_1k_512m_a_r2` | A | 1024 B | 93,350.5 | 6.685 | 249.877 | 8,611.2 | 3021.2 | 507.6 | 37.71 | 5,155.7 | 94.83% | 0.53% | 270.2% |
| `formal_c512_256b_512m_b_r2` | B | 256 B | 244,157.3 | 3.950 | 51.637 | 149.7 | 1.9 | 325.3 | 12.13 | 3,445.2 | 0.00% | 4.93% | 632.6% |
| `formal_c512_256b_512m_a_r2` | A | 256 B | 249,614.0 | 3.833 | 41.086 | 152.6 | 2.1 | 324.3 | 11.25 | 3,289.9 | 0.00% | 4.93% | 627.8% |
| `formal_c512_1k_512m_a_r3` | A | 1024 B | 95,418.2 | 4.228 | 352.009 | 8,075.7 | 2849.2 | 512.0 | 37.49 | 5,245.9 | 95.09% | 1.60% | 276.4% |
| `formal_c512_1k_512m_b_r3` | B | 1024 B | 146,424.4 | 7.158 | 169.661 | 2,231.7 | 2.4 | 573.2 | 28.07 | 4,244.1 | 95.22% | 1.73% | 455.6% |
| `formal_c512_256b_512m_a_r3` | A | 256 B | 248,604.0 | 3.945 | 40.971 | 152.2 | 2.3 | 334.6 | 11.91 | 3,173.5 | 0.00% | 4.79% | 630.2% |
| `formal_c512_256b_512m_b_r3` | B | 256 B | 247,823.2 | 4.498 | 9.914 | 152.3 | 2.1 | 326.1 | 14.39 | 3,355.2 | 0.00% | 3.06% | 628.8% |

## Rotation Event Timeline (`rotation_events.csv`, 30 Events)

| Run ID | Seg Transition | Started Offset (ms) | `adm_stop` Clipped (ms) | `seal_prep` Full (ms) | `inst_succ` Full (ms) | `archive` Clipped (ms) | `inc_seal` BG Scanned (MiB) | `inc_seal` Tail (MiB) | Async Enqueued | Queue Depth | Backpressure Wait (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `diag_c512_1k_512m_a_r1` | `3 → 4` | 1,144.0 | 180.4 | 150.7 | 1.55 | 3,471.8 | 468.9 | 41.51 | `True` | 2 | 0.000546 |
| `diag_c512_1k_512m_a_r1` | `4 → 5` | 3,051.6 | 72.4 | 43.1 | 1.40 | 3,339.2 | 509.0 | 0.80 | `True` | 3 | 0.000327 |
| `diag_c512_1k_512m_a_r1` | `5 → 6` | 7,879.8 | 52.8 | 25.2 | 1.81 | 0.0 | 512.0 | 0.00 | `True` | 2 | 0.000428 |
| `diag_c512_1k_512m_b_r1` | `3 → 4` | 1,142.9 | 159.6 | 130.9 | 1.49 | 3,546.3 | 476.9 | 34.42 | `True` | 2 | 0.000571 |
| `diag_c512_1k_512m_b_r1` | `4 → 5` | 2,840.5 | 110.7 | 81.8 | 1.59 | 0.0 | 491.9 | 19.36 | `True` | 3 | 0.000377 |
| `diag_c512_1k_512m_b_r1` | `5 → 6` | 7,089.6 | 54.1 | 25.6 | 1.70 | 0.0 | 509.0 | 0.00 | `True` | 2 | 0.000407 |
| `diag_c512_1k_512m_b_r1` | `6 → 7` | 9,569.6 | 47.5 | 18.4 | 1.62 | 0.0 | 508.8 | 0.20 | `True` | 3 | 0.000405 |
| `diag_c512_256b_512m_b_r1` | `2 → 3` | 1,238.1 | 129.0 | 61.9 | 1.77 | 4,681.9 | 511.6 | 0.00 | `True` | 1 | 0.000827 |
| `diag_c512_256b_512m_b_r1` | `3 → 4` | 4,379.3 | 117.1 | 58.1 | 1.66 | 0.0 | 511.7 | 0.00 | `True` | 2 | 0.000428 |
| `diag_c512_256b_512m_b_r1` | `4 → 5` | 7,650.2 | 110.6 | 54.7 | 1.46 | 0.0 | 511.5 | 0.00 | `True` | 2 | 0.000382 |
| `diag_c512_256b_512m_a_r1` | `2 → 3` | 1,124.4 | 133.8 | 65.0 | 1.72 | 4,549.0 | 511.5 | 0.00 | `True` | 1 | 0.000368 |
| `diag_c512_256b_512m_a_r1` | `3 → 4` | 4,268.0 | 122.7 | 62.0 | 1.54 | 0.0 | 511.5 | 0.02 | `True` | 2 | 0.000429 |
| `diag_c512_256b_512m_a_r1` | `4 → 5` | 7,534.6 | 119.0 | 59.3 | 1.60 | 0.0 | 511.6 | 0.08 | `True` | 2 | 0.000385 |
| `sustained30_c512_1k_512m_b_r1` | `3 → 4` | 1,230.6 | 187.2 | 158.6 | 1.43 | 3,506.1 | 467.5 | 43.86 | `True` | 2 | 0.000491 |
| `sustained30_c512_1k_512m_b_r1` | `4 → 5` | 2,943.6 | 250.9 | 222.0 | 1.67 | 3,824.0 | 445.9 | 65.41 | `True` | 3 | 0.000405 |
| `sustained30_c512_1k_512m_b_r1` | `5 → 6` | 7,307.4 | 47.0 | 18.4 | 1.49 | 3,729.7 | 508.8 | 0.15 | `True` | 2 | 0.000356 |
| `sustained30_c512_1k_512m_b_r1` | `6 → 7` | 9,556.3 | 47.1 | 18.3 | 1.62 | 3,622.7 | 509.0 | 0.04 | `True` | 3 | 0.000352 |
| `sustained30_c512_1k_512m_b_r1` | `7 → 8` | 11,774.9 | 65.7 | 35.9 | 1.50 | 3,702.1 | 508.6 | 0.43 | `True` | 3 | 0.000441 |
| `sustained30_c512_1k_512m_b_r1` | `8 → 9` | 14,853.5 | 46.9 | 18.5 | 1.63 | 3,609.5 | 509.0 | 0.00 | `True` | 3 | 0.000436 |
| `sustained30_c512_1k_512m_b_r1` | `9 → 10` | 18,497.6 | 334.2 | 26.0 | 1.60 | 3,474.4 | 509.0 | 0.00 | `True` | 3 | 0.000284 |
| `sustained30_c512_1k_512m_b_r1` | `10 → 11` | 22,180.7 | 48.2 | 19.2 | 1.52 | 0.0 | 508.9 | 0.13 | `True` | 3 | 0.000289 |
| `sustained30_c512_1k_512m_b_r1` | `11 → 12` | 26,111.0 | 56.2 | 27.2 | 1.65 | 0.0 | 508.5 | 0.50 | `True` | 3 | 0.000389 |
| `sustained30_c512_1k_512m_b_r1` | `12 → 13` | 29,603.6 | 397.8 | 25.3 | 1.65 | 0.0 | 509.0 | 0.00 | `True` | 3 | 0.000416 |
| `sustained30_c512_256b_512m_b_r1` | `2 → 3` | 1,112.6 | 127.5 | 62.5 | 1.84 | 4,767.4 | 511.6 | 0.00 | `True` | 1 | 0.000477 |
| `sustained30_c512_256b_512m_b_r1` | `3 → 4` | 4,284.2 | 120.6 | 61.1 | 1.49 | 4,403.1 | 511.6 | 0.00 | `True` | 2 | 0.000356 |
| `sustained30_c512_256b_512m_b_r1` | `4 → 5` | 7,637.5 | 112.4 | 54.7 | 1.39 | 4,412.9 | 511.8 | 0.02 | `True` | 2 | 0.000508 |
| `sustained30_c512_256b_512m_b_r1` | `5 → 6` | 14,646.6 | 181.2 | 59.4 | 1.57 | 4,620.2 | 512.0 | 0.00 | `True` | 2 | 0.000396 |
| `sustained30_c512_256b_512m_b_r1` | `6 → 7` | 18,401.2 | 128.9 | 63.1 | 1.54 | 4,845.4 | 511.1 | 0.00 | `True` | 2 | 0.000447 |
| `sustained30_c512_256b_512m_b_r1` | `7 → 8` | 22,461.6 | 129.4 | 62.6 | 1.92 | 0.0 | 511.5 | 0.12 | `True` | 2 | 0.000397 |
| `sustained30_c512_256b_512m_b_r1` | `8 → 9` | 26,626.8 | 899.6 | 58.8 | 1.62 | 0.0 | 511.1 | 0.00 | `True` | 2 | 0.000306 |

Note: every row had `incremental_seal_hit=True`, `incremental_seal_quota_pause_count=0`, and `incremental_seal_fallback_reason=none`.

## Recommended Next Steps (RFS6)

1. **Profile and optimize `v8-pitr-archive` single-core CPU saturation**: even without `flush_lock` stalls, `v8-pitr-archive` remains pinned at `92.9%–95.2%` on `1 KiB` (`3.47–3.82 s` per `512 MiB` segment) and `88.4%` on 30s `256 B` (`4.40–4.85 s` per segment). This is the primary ceiling on sustained write throughput.
2. **Profile and reduce single-flush `flush_build_sst` latency**: `1.68–2.34 s` per `512 MiB` SST build now directly sets the `~1.81–2.18 s` Max latency floor under sustained writes.

## Environment & Methodology

- **Host**: GCP `z3-highmem-16-highlssd` (`us-east1-b`), 16 vCPUs (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`), ~125.8 GiB RAM, kernel `7.0.0-1022-gcp`.
- **Storage**: Single NVMe Local SSD `/dev/nvme1n1` (`ext4`, `rw,noatime`, 2.9 TiB) mounted at `/mnt/test-ssd` (reconfigured from default 2-disk RAID0 before cloning/building).
- **Binaries** (recorded in [`builds.json`](builds.json)):
  - `a_release` (`d9bb7914`, `--no-default-features`): `2f44a845cad9fce14068b6b00177482f1f7402b7f822fc249d0ba0e4418bc14a`
  - `a_bench` (`d9bb7914`, `--features bench`): `4a2e4e0014b375ca9cb86a0f3a8b6b57bc04191ab016c39bb4c0877d1814ee2f`
  - `b_release` (`19a4f2f0`, `--no-default-features`): `deb4d2608dfad175de3f0bb872feb0dca87cea8bab56ba5eef446d56f57ace80`
  - `b_bench` (`19a4f2f0`, `--features bench`): `d97ee91854ed5079028fa53ba63423437f864145f9a501b702ae009498288b62`
- **Common `write-perf` arguments**:
  `--bench wal_async_point --threads 512 --value-size <V> --pitr --pitr-format v8 --wal --wal-io-mode parallel --compaction none --memtable-limit 8 --tokio-threads 8 --pitr-max-segment-bytes 536870912 --target-sst-size 536870912 --timed-steady --warmup-secs 2 --measurement-secs <10|30> --latency-sample-every 10 --output json`
- **Accounting notes**:
  - `cpu_us_per_op` is blank because `--timed-steady` does not emit that field.
  - `archive_clipped_ms` is clipped to the measurement window and recorded only after the archive call returns (`0.0` indicates no completed per-event duration at the snapshot, not zero queued or active archive work).
  - `v8_pitr_archive_cpu_pct` was sampled between `t0+3.0s` and `t0+10.5s` for `10s` runs (`t0+5.0s` to `t0+28.0s` for `30s` runs) via `/proc/<pid>/task`; `0.0%` on 10s `256 B` reflects the lazily spawned thread not spanning both snapshot timestamps.
  - Per-segment WAL SQE counter deltas are omitted whenever `rotation_event_count > 0` because counters reset on segment rotation.

## Artifact Verification & GCP Cleanup

- **Archive**: `bench-results/rfs5-ab-z3-20261224/rfs5-ab-z3-results.tar.gz`
  - SHA-256: `cef30d18f6011738297ebca9ec21480e8084cb01d5e913b91d36a7e1620cbb45`
  - Completeness: `sha256sum -c` passed; `summary.json` reports `complete: true` (`planned_runs: 18`, `completed_runs: 18`, `rotation_events_count: 30`); `remote-exit.json` reports `failed: false`, `runs_started: 18`; every run directory contains valid paired `result.json` + `run-metadata.json` (`rc=0`).
- **GCP teardown**: `terraform destroy` removed all 5 temporary resources (VM, lifetime anchor, `/32` SSH firewall rule, subnet, isolated VPC) after local verification passed. All 5 `gcloud compute` checks (`instances`, `disks`, `firewall-rules`, `networks subnets`, `networks`) returned `[]`.
