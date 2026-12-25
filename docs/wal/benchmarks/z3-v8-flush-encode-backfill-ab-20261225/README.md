# Z3 Single-SSD A/B Verification: RFS8 vs RFS7 (PR #857)

Same-host 18-run counterbalanced A/B verification comparing:
- **Arm A (RFS7 baseline)**: `ec4d4df5e1a3ce85c94da3fa3874701491381f93` (PR #855)
- **Arm B (RFS8 flush encode, backfill cap, & coalesced 256 KiB SHA-256)**: `914a91bbdb2aa81852ab1d6ba19747fcfeb47dca` (PR #857)

Both arms run true zero-env production defaults on a single NVMe Local SSD (`/dev/nvme1n1`, `ext4`, `rw,noatime`) on a `z3-highmem-16-highlssd` host in `us-east1-b` (512 MiB WAL segments, 512 MiB target SST size, C512, 8 Tokio workers, `memtable_limit=8`, `compaction=none`).

## Summary of Formal Results (10s steady, `--no-default-features`, 3 reps interleaved)

| Metric | 1 KiB A (RFS7) | 1 KiB B (RFS8) | 1 KiB Delta | 256 B A (RFS7) | 256 B B (RFS8) | 256 B Delta |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TPS (mean) | 178,576 | **188,346** | **+5.47%** (3/3 wins) | 254,286 | **256,742** | **+0.97%** (2/3 wins) |
| P99 latency (ms) | 7.52 | 8.42 | +11.99% (0/3 wins) | 3.92 | **3.85** | **−1.74%** (3/3 wins) |
| P99.9 latency (ms) | 117.37 | **88.63** | **−24.48%** (3/3 wins) | 5.76 | **5.64** | **−2.00%** (2/3 wins) |
| Max latency (ms) | 1,139.28 | **668.08** | **−41.36%** (3/3 wins) | 153.02 | 158.50 | +3.58% (1/3 wins) |
| Drain elapsed (ms) | 2.98 | 3.61 | +21.17% | 2.23 | 2.20 | −1.32% |
| Peak RSS (MiB) | 3,418.06 | **2,137.28** | **−37.47%** (−1,281 MiB) | 2,781.01 | 2,819.67 | +1.39% (+39 MiB) |
| Device write BW (MiB/s) | 870.59 | **910.47** | **+4.58%** | 381.27 | 382.60 | +0.35% |
| Device avg QD | 5.60 | 5.62 | +0.46% | 2.34 | 2.34 | +0.07% |
| `v8-pitr-archive` CPU (%) | 34.85% | **34.36%** | −1.40% | 24.33% | 26.06% | +7.13% |
| Tokio workers CPU sum (%) | 554.19% | 568.41% | +2.57% | 645.63% | 648.83% | +0.50% |

> **Measurement-window note:** TPS and latency cover the 10s steady window (`elapsed_s`). `Device write BW` and `Device avg QD` cover the full child-process wall time (`wall_s`, including warmup and drain). `Peak RSS` is a process-level high-water mark (`os.wait4()`). Thread CPU percentages come from a separate snapshot interval inside the run; `run_rfs8_ab_z3.py` includes threads created during that snapshot window (`ticks0 = 0`), so 10s `256 B` accurately captures lazily spawned `v8-pitr-archive` CPU (`24.33%` / `26.06%`).

## Diagnostic Results (10s, `--features bench`, 1 rep each)

All per-span averages below are **window-clipped span averages** computed using each phase's own recorded span count.

| Metric | 1 KiB A (RFS7) | 1 KiB B (RFS8) | 256 B A (RFS7) | 256 B B (RFS8) |
| --- | ---: | ---: | ---: | ---: |
| TPS | 171,215 | **181,255** | 234,603 | 233,851 |
| P99 (ms) | 7.74 | 8.10 | 4.05 | **3.99** |
| P99.9 (ms) | 65.47 | 73.61 | 6.62 | **6.18** |
| Max (ms) | 1,140.51 | **676.64** (−40.7%) | 133.78 | **131.73** |
| Peak RSS (MiB) | 3,570.86 | **2,133.33** (−40.3%) | 2,742.74 | 2,763.69 |
| `flush_total` (ms) | 5,519.40 (7 spans) | **2,941.31** (6 spans) | 0.00 | 0.00 |
| `flush_build_sst` (ms) | 5,510.40 (5 spans, 1,102.08/span) | **2,931.57** (4 spans, **732.89/span**) | 0.00 | 0.00 |
| `flush_encode_sst` (ms) | 4,785.68 (5 spans, 957.14/span) | **2,761.50** (4 spans, **690.37/span**) | 0.00 | 0.00 |
| `flush_hash_sst` (ms)\* | 1,157.79 (4 spans, 289.45/span) | **1,083.75** (4 spans, **270.94/span**) | 0.00 | 0.00 |
| `flush_build_trailer` (ms) | — | 115.74 (4 spans, 28.94/span) | — | 0.00 |
| `flush_sync_sst` (ms) | 12.22 (4 spans, 3.06/span) | 14.21 (4 spans, 3.55/span) | 0.00 | 0.00 |
| `flush_backfill_cache` (ms) | — | 37.50 (4 spans, 9.38/span) | — | 0.00 |
| `flush_manifest_and_publish` (ms) | 0.71 | 1.30 | 0.00 | 0.00 |
| `flush_drop_memtable` max (ms) | 0.75 | 0.53 | 0.00 | 0.00 |
| `flush_wait_state_lock` max (ms) | 0.42 | 0.35 | 0.00 | 0.00 |
| `flush_wait_flush_lock` max (ms) | 0.00 | 0.00 | 0.00 | 0.00 |
| `archive_read_source` (ms) | 64.83 | 62.42 | 108.67 | 95.21 |
| `archive_verify_objects` (ms) | 96.66 | 86.01 | 162.30 | 153.97 |
| `archive_stage_and_sync` (ms) | 3,050.75 | 3,411.14 | 1,941.54 | 1,880.35 |
| `pitr_archive_total` (ms) | 3,212.38 (6 spans) | 3,559.71 (6 spans) | 2,212.61 (3 spans) | **2,129.64** (3 spans) |
| `v8-pitr-archive` CPU (%) | 33.96% | 34.36% | 28.10% | 27.83% |

\* `flush_hash_sst` in RFS8 measures all streaming `Sha256::update` + `finalize` calls across the entire SST (`flush_encode_sst`, the trailer write, and any `<= 256 KiB` tail flushed inside `StreamingSstWriter::finish`), so it spans parts of both `flush_encode_sst` and `flush_build_trailer`/`finish()` and must not be added to or purely subtracted from `flush_encode_sst`.

## Sustained 30s Diagnostic Results (Arm B RFS8 only, `--features bench`)

| Metric | `1 KiB` (30s) | `256 B` (30s) |
| --- | ---: | ---: |
| TPS | **176,020** | 198,556 |
| P99 (ms) | 8.26 | 6.91 |
| P99.9 (ms) | 76.40 | 15.88 |
| Max (ms) | **678.78** | **611.20** |
| Drain elapsed (ms) | 5.67 | 3.44 |
| Peak RSS (MiB) | 2,576.35 | 3,125.59 |
| Device write BW (MiB/s) | **904.63** | 428.86 |
| Device avg QD | 5.83 | 2.92 |
| `v8-pitr-archive` CPU (%) | 32.79% | 18.76% |
| Rotation events | 15 | 8 |
| `flush_build_sst` total (ms) | 10,054.93 (14 spans, **718.21 ms/span**) | 4,311.10 (6 spans, **718.52 ms/span**) |
| `flush_encode_sst` total (ms) | 9,507.08 (14 spans, **679.08 ms/span**) | 4,092.09 (6 spans, **682.01 ms/span**) |
| `flush_hash_sst` total (ms)\* | 3,532.18 (13 spans, **271.71 ms/span**) | 954.06 (6 spans, **159.01 ms/span**) |
| `flush_build_trailer` total (ms) | 342.39 (14 spans, **24.46 ms/span**) | 139.59 (6 spans, **23.27 ms/span**) |
| `flush_sync_sst` total (ms) | 50.03 (13 spans, **3.85 ms/span**) | 16.74 (6 spans, **2.79 ms/span**) |
| `flush_backfill_cache` total (ms) | 148.18 (13 spans, **11.40 ms/span**) | 59.06 (6 spans, **9.84 ms/span**) |
| `flush_manifest_and_publish` total (ms) | 4.97 | 2.67 |
| `flush_drop_memtable` max (ms) | 0.53 | 0.96 |
| `archive_read_source` total (ms) | 195.80 | 285.59 |
| `archive_verify_objects` total (ms) | 271.68 | 438.93 |
| `archive_stage_and_sync` total (ms) | 9,478.43 | 5,038.60 |
| `pitr_archive_total` total (ms) | 9,946.34 (16 spans, 621.65 ms/span; **664.56 ms/seg** across 14 archived rotation events\*\*) | 5,766.12 (8 spans, 720.77 ms/span; **732.80 ms/seg** across 7 archived rotation events\*\*) |

\*\* Both 30s sustained runs had one late rotation event that started near the 30s cutoff without completing an archive inside the window (`seg 17 → 18` at `29,668.6 ms` on `1 KiB` and `seg 9 → 10` at `29,239.2 ms` on `256 B`, both with `archive_clipped_ms = 0.0`). Excluding that incomplete terminal event gives **664.56 ms/seg** (`9,303.90 ms / 14`) on `1 KiB` and **732.80 ms/seg** (`5,129.60 ms / 7`) on `256 B`.

Across **all 39 rotation events** (8 Arm A, 31 Arm B), `archive_queue_depth_at_enqueue` stayed `1/4` (`bp_wait_max = 0.0005 ms`).

## Key Takeaways

1. **Full flush ledger closed (<0.1% unexplained)**: In 30s `1 KiB`, `flush_encode_sst` (`9,507.08 ms`) + `flush_build_trailer` (`342.39 ms`) + `flush_sync_sst` (`50.03 ms`) + `flush_backfill_cache` (`148.18 ms`) = `10,047.68 ms` vs `flush_build_sst = 10,054.93 ms` (**7.25 ms / <0.1% residual** across 14 flushes, down from `~2.68 s` unattributed in RFS7).
2. **`flush_build_sst` dropped −33.9% (`1,085.7 → 718.2 ms/span`), slashing `1 KiB` Max latency −41.4% (`1,139 → 668 ms`) and `256 B` 30s Max −47.0% (`1,153 → 611 ms`)**: Capping backfill collection at `block_cache_capacity` (8,192 blocks) also cut `1 KiB` Peak RSS by **−1,281 MiB (−37.5%, 3,418 → 2,137 MiB)** while raising `1 KiB` formal TPS to **188,346 TPS (+5.47%, 3/3 wins)**.
3. **Coalesced 256 KiB SHA-256 returned hashing to baseline (`271.71 ms/span` on `1 KiB`, `159.01 ms/span` on `256 B`)**, removing the `~10–17 ms/SST` per-block call overhead from RFS7.
4. **Remaining bottleneck if pushing past 190k–200k TPS**: `flush_build_sst` (`~718 ms/span`, driven by `flush_encode_sst` at `~679 ms/span` including ~272 ms SHA-256 + ~407 ms skiplist scan & block encoding) and `v8-pitr-archive` (`~665 ms/seg`, single-threaded 512 MiB SHA-256 + copy) are now balanced at roughly ~1/3 CPU duty each (`flush` 33.5% vs `archive` 32.8% in 30s `1 KiB`). End-to-end `1 KiB` TPS has progressed from **~36k (pre-RFS1 / RFS0 baseline, #842)** to **188.3k (3/3 wins, peak 191.3k)**.

## Artifacts & Verification

- `run_rfs8_ab_z3.py` — executed benchmark runner (`STALL_PHASE_NAMES` includes `flush_build_trailer` and `flush_backfill_cache`; thread CPU sampling handles lazy thread creation)
- `runs.csv` — all 18 run records (LF line endings)
- `rotation_events.csv` — all 39 rotation events (LF line endings)
- `builds.json` — exact checkout SHAs and binary SHA-256s
- `summary.json` — `complete: true`, `planned_runs: 18`, `completed_runs: 18`
- Local retained archive SHA-256: `d1639532ea3952daa8ecd509d5f4f14cf8ba6a2e2415bffe025a29ed4a5a8a7a`
