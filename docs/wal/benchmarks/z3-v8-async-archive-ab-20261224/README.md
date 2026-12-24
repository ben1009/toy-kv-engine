# Z3 Single-SSD A/B Verification: Decoupled V8 Background Archiving (PR #846 / RFS3)

Date: 2026-12-24
Same-host counterbalanced A/B on a single GCP Z3 NVMe Local SSD (`512 MiB` PITR V8 segments, `512 MiB` target SST size, `10s` steady-state measurement window after `2s` warmup, single pinned clean checkout, zero source patches).

- **Source commit**: `084af9fa11fdf4f52e3d526aa3bb4a62a3bb8e9e` (merged PR #846)
- **Arm A (OFF)**: `TOYKV_PITR_V8_ASYNC_ARCHIVE=0`
- **Arm B (ON)**: zero-env (default production configuration)

## Executive Summary

Decoupling V8 background archiving from WAL rotation (**RFS3**) eliminated serialized archive stalls on subsequent rotations (`archive_backpressure_wait_ms <= 0.0005 ms` on every async enqueue), delivering **+28.15% TPS (3/3 paired wins)** and **−90.86% Max latency** on `C512 / 256 B` — though **`C512 / 256 B` P99.9 regressed +308.2% across all 3 reps (`6.542 ms → 26.701 ms`)** alongside +6.2% P99 — while exposing **memtable flush / `state_lock` serialization + concurrent archive contention** as the remaining bottleneck on `C512 / 1 KiB`.

### Formal Throughput & Latency (12 runs, `--no-default-features`, 3 interleaved counterbalanced reps)

| Cell (`512 MiB` Segment) | Arm | Mean TPS | Reps (TPS) | Delta | Mean P99 (ms) | Mean P99.9 (ms) | Mean Max (ms) | Mean Drain (ms) | Mean NVMe BW (MiB/s) | Mean Peak RSS (MiB) |
| --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `C512 / 1 KiB` | A (OFF) | 92,883.4 | 89,453 / 95,000 / 94,197 | — | 4.099 | 2,236.2 | 6,011.2 | 4,208.1 | 397.3 | 4,105.3 |
| `C512 / 1 KiB` | B (ON) | 92,821.6 | 90,339 / 91,068 / 97,057 | −0.07% (2/3) | 5.722 | **205.6** (−90.8%) | 6,449.8 (+7.3%) | **786.4** (−81.3%) | **419.6** (+5.6%) | 4,342.6 (+5.8%) |
| `C512 / 256 B` | A (OFF) | 193,245.6 | 192,214 / 194,708 / 192,815 | — | 3.894 | 6.542 | 1,718.7 | 713.3 | 259.3 | 2,953.9 |
| `C512 / 256 B` | B (ON) | **247,637.4** | 245,494 / 250,480 / 246,938 | **+28.15% (3/3)** | 4.136 (+6.2%) | 26.701 (+308.2%) | **157.1** (−90.9%) | **2.0** (−99.7%) | **334.0** (+28.8%) | 3,255.5 (+10.2%) |

### Key Diagnostic Findings (`--features bench`, 4 runs)

| Run ID | Arm | Cell | `rot_ev` | `adm_stop` (ms) | `seal_prep` (ms) | `inst_succ` (ms) | `flush_build_sst` (count / total ms) | `flush_manifest_and_publish` (count / total ms) | `flush_wait_state_lock` max (ms) | `v8-pitr-archive` CPU % |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- | --- | ---: | ---: |
| `diag_c512_1k_512m_a_r1` | A | `1 KiB` | 2 | 97.1 | 40.7 | 2.9 | 1 / 1,510.2 | 1 / 95.3 | 1,605.5 | 0.0% |
| `diag_c512_1k_512m_b_r1` | B | `1 KiB` | 2 | 158.6 | 100.8 | 3.3 | **3 / 4,454.8** | **2 / 610.9** | **5,525.6** | **71.4%** |
| `diag_c512_256b_512m_a_r1` | A | `256 B` | 2 | 240.5 | 113.0 | 3.3 | 0 / 0.0 | 0 / 0.0 | 0.0 | 0.0% |
| `diag_c512_256b_512m_b_r1` | B | `256 B` | 3 | 395.7 | 197.2 | 5.1 | 0 / 0.0 | 0 / 0.0 | 0.0 | 0.0% |

1. **RFS3 decoupling worked as designed on both workloads**:
   - All 5 Arm B rotations in the diagnostic suite set `archive_async_enqueued=True` with `archive_backpressure_wait_ms` between `0.000352 ms` and `0.000498 ms`.
   - On `C512 / 256 B`, zero memtable flushes fired inside the 10-second window. Arm B completed 3 rotations (`t = 1,338 ms`, `4,521 ms`, `7,908 ms`; queue depth `1 → 2 → 2`), eliminated the `~1.7 s` rotation/archive tail stall (**Max `1,718.7 ms → 157.1 ms`**, **Drain `713.3 ms → 2.0 ms`**), and raised mean formal TPS by **+28.15%** (`193.2K → 247.6K`, 3/3 paired wins). **Caveat — P99.9 regression across all 3 reps**: `C512 / 256 B` P99.9 rose **+308.2%** (`6.542 ms → 26.701 ms`; per-rep: `5.530 → 32.893 ms`, `6.498 → 37.728 ms`, `7.598 → 9.481 ms`) alongside +6.2% P99 (`3.894 → 4.136 ms`), reflecting increased concurrent background archive + foreground write pressure even without memtable flushes.
   - On `C512 / 1 KiB`, `P99.9` dropped **−90.8%** (`2,236.2 ms → 205.6 ms`) and `Drain` dropped **−81.3%** (`4,208.1 ms → 786.4 ms`).
2. **Why `C512 / 1 KiB` stayed flat at `92.8K` TPS with `6.45 s` Max latency**:
   - `diag_c512_1k_512m_b_r1` triggered **3 SST builds (`4,454.8 ms` total, `1.55 s` max)** plus **2 manifest/publish calls (`610.9 ms` total)** vs only **1 SST build (`1,510.2 ms`)** and **1 manifest/publish (`95.3 ms`)** in Arm A.
   - `diag_c512_1k_512m_b_r1` recorded `514` `flush_wait_state_lock` wait events (up to **`5,525.6 ms`** max wait, vs `1,605.5 ms` in Arm A), matching the observed `6,339.7 ms` Max latency; this event count alone does not prove all 512 distinct clients blocked simultaneously.
   - Simultaneously, `v8-pitr-archive` consumed **`67.79–72.45%`** CPU on `C512 / 1 KiB` Arm B (`71.38%` in diag) while archiving `512 MiB` segments sequentially at ~`144 MiB/s` (`3,543.7 ms` clipped).
   - `diag_c512_1k_512m_b_r1` also reached `archive_queue_depth_at_enqueue = 3` (one slot below `max_queue_len = 4`) at `t = 2,780 ms` (only `1,645 ms` after the previous rotation).
   - **Sustained-capacity caveat**: this **10-second measurement window cannot prove sustained Archive throughput**. Because the archive queue already reached `3/4` at `t = 2.78 s` on `1 KiB`, a longer `30–60 s` sustained-write run (after RFS4 flush decoupling) is required to determine whether the archive queue stabilizes or grows continuously and whether SSD bandwidth, queue depth, and latency approach device limits.
   - **Next bottleneck to investigate for `1 KiB` sustained writes**: (a) **RFS4** — 3-phase memtable flush decoupling so SST construction, vLog writes, hashing, and file sync run outside `state_lock`, and (b) single-threaded archive throughput (~`144 MiB/s`, ~`71%` CPU) under concurrent flush I/O.

## Rotation Event Timeline (Diagnostic Suite)

| Run ID | Seg Transition | Started Offset (ms) | `adm_stop` Clipped (ms) | `seal_prep` Full (ms) | `inst_succ` Full (ms) | `archive` Clipped (ms) | `inc_seal` BG Scanned | `inc_seal` Tail | Async Enqueued | Queue Depth | Backpressure Wait (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `diag_c512_1k_512m_a_r1` | `3 → 4` | 3,280.0 | 53.5 | 25.1 | 1.46 | 3,572.3 | 512.0 MiB | 0 B | `False` | 0 | 0.000 |
| `diag_c512_1k_512m_a_r1` | `4 → 5` | 6,929.4 | 43.6 | 15.6 | 1.42 | 3,028.2 | 512.0 MiB | 0 B | `False` | 0 | 0.000 |
| `diag_c512_1k_512m_b_r1` | `3 → 4` | 1,135.3 | 85.7 | 57.1 | 1.68 | 3,543.7 | 500.1 MiB | 11.2 MiB | `True` | 2 | 0.000441 |
| `diag_c512_1k_512m_b_r1` | `4 → 5` | 2,780.4 | 72.9 | 43.7 | 1.65 | 0.0 | 506.9 MiB | 4.4 MiB | `True` | 3 | 0.000413 |
| `diag_c512_256b_512m_b_r1` | `2 → 3` | 1,337.7 | 135.6 | 64.7 | 1.78 | 4,767.4 | 511.2 MiB | 0 B | `True` | 1 | 0.000435 |
| `diag_c512_256b_512m_b_r1` | `3 → 4` | 4,520.5 | 126.3 | 62.1 | 1.69 | 0.0 | 511.5 MiB | 172 KiB | `True` | 2 | 0.000498 |
| `diag_c512_256b_512m_b_r1` | `4 → 5` | 7,908.3 | 133.8 | 70.4 | 1.64 | 0.0 | 510.9 MiB | 224 KiB | `True` | 2 | 0.000352 |
| `diag_c512_256b_512m_a_r1` | `2 → 3` | 1,047.5 | 128.5 | 63.0 | 1.72 | 4,551.6 | 511.1 MiB | 0 B | `False` | 0 | 0.000 |
| `diag_c512_256b_512m_a_r1` | `3 → 4` | 5,730.0 | 112.0 | 50.0 | 1.56 | 4,159.2 | 512.0 MiB | 0 B | `False` | 0 | 0.000 |

## Environment & Methodology

- **Host**: GCP `z3-highmem-16-highlssd` (`us-east1-b`), 16 vCPUs (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`), ~125.8 GiB RAM, kernel `7.0.0-1022-gcp`.
- **Storage**: Single NVMe Local SSD `/dev/nvme1n1` (`ext4`, `rw,noatime`, 2.9 TiB) mounted at `/mnt/test-ssd` (reconfigured from default 2-disk RAID0 before cloning/building).
- **Toolchain**: repo-pinned `nightly-2026-12-01` (`1.102.0-nightly (75a3786af 2026-11-30)`).
- **Common `write-perf` arguments**:
  `--bench wal_async_point --threads 512 --value-size <V> --pitr --pitr-format v8 --wal --wal-io-mode parallel --compaction none --memtable-limit 8 --tokio-threads 8 --pitr-max-segment-bytes 536870912 --target-sst-size 536870912 --timed-steady --warmup-secs 2 --measurement-secs 10 --latency-sample-every 10 --output json`
- **Accounting notes**:
  - `cpu_us_per_op` is blank in `runs.csv` because this `--timed-steady` build mode did not emit that field.
  - `archive_clipped_ms` is clipped to the 10-second measurement window and records a segment's duration only after its archive call returns (aggregate `pitr_archive_total_total_ms` also includes in-flight archive spans; e.g., on `diag_c512_256b_512m_b_r1`, aggregate total is `8,532.9 ms` while per-event durations sum to `4,767.4 ms`). A value of `0.0` means no completed per-event duration was recorded at the snapshot; the event value alone cannot distinguish queued work from an active, unfinished archive.
  - `v8_pitr_archive_cpu_pct` was sampled between `t0+3.0s` and `t0+10.5s` via `/proc/<pid>/task`; `0.0%` on `256 B` Arm B reflects that the lazily spawned `v8-pitr-archive` thread was either not running continuously across both snapshot timestamps or started after `t0+3.0s` (not zero archive CPU).
  - `v8_inc_seal_cpu_pct` reported `0.0%` for the same snapshot reason (per-segment thread respawns across rotations).
  - Per-segment WAL SQE counter deltas are omitted whenever `rotation_event_count > 0` because counters reset on segment rotation.

## Full Run Matrix (12 Formal + 4 Diagnostic, Counterbalanced)

| Run ID | Suite | Arm | Value | TPS | P99 (ms) | P99.9 (ms) | Max (ms) | Drain (ms) | NVMe BW (MiB/s) | Peak RSS (MiB) | `v8-pitr-archive` CPU % | `rot_ev` |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `formal_c512_1k_512m_a_r1` | formal | A | 1024 B | 89,452.9 | 4.058 | 2,292.1 | 6,090.9 | 4,176.5 | 398.4 | 4,107.7 | 0.0% | — |
| `formal_c512_1k_512m_b_r1` | formal | B | 1024 B | 90,339.4 | 7.637 | 217.4 | 6,520.2 | 753.1 | 422.8 | 4,316.9 | 67.8% | — |
| `formal_c512_256b_512m_a_r1` | formal | A | 256 B | 192,214.2 | 3.867 | 5.530 | 1,550.0 | 547.3 | 262.0 | 2,936.5 | 0.0% | — |
| `formal_c512_256b_512m_b_r1` | formal | B | 256 B | 245,493.7 | 4.092 | 32.893 | 157.7 | 2.2 | 336.9 | 3,223.6 | 0.0% | — |
| `formal_c512_1k_512m_b_r2` | formal | B | 1024 B | 91,068.2 | 5.425 | 211.7 | 6,414.7 | 685.9 | 421.7 | 4,314.5 | 71.9% | — |
| `formal_c512_1k_512m_a_r2` | formal | A | 1024 B | 95,000.2 | 3.992 | 2,353.2 | 6,032.9 | 4,486.9 | 390.7 | 4,078.8 | 0.0% | — |
| `formal_c512_256b_512m_b_r2` | formal | B | 256 B | 250,480.1 | 3.912 | 37.728 | 159.6 | 2.0 | 333.0 | 3,323.4 | 0.0% | — |
| `formal_c512_256b_512m_a_r2` | formal | A | 256 B | 194,707.7 | 3.881 | 6.498 | 1,798.5 | 848.3 | 255.2 | 2,956.9 | 0.0% | — |
| `formal_c512_1k_512m_a_r3` | formal | A | 1024 B | 94,197.2 | 4.247 | 2,063.2 | 5,909.7 | 3,960.8 | 402.8 | 4,129.3 | 0.0% | — |
| `formal_c512_1k_512m_b_r3` | formal | B | 1024 B | 97,057.3 | 4.104 | 187.6 | 6,414.5 | 920.3 | 414.2 | 4,396.4 | 72.5% | — |
| `formal_c512_256b_512m_a_r3` | formal | A | 256 B | 192,814.9 | 3.934 | 7.598 | 1,807.7 | 744.1 | 260.9 | 2,968.2 | 0.0% | — |
| `formal_c512_256b_512m_b_r3` | formal | B | 256 B | 246,938.5 | 4.404 | 9.481 | 154.0 | 1.9 | 332.2 | 3,219.3 | 0.0% | — |
| `diag_c512_1k_512m_a_r1` | diag | A | 1024 B | 92,542.0 | 4.198 | 2,196.0 | 5,890.9 | 4,283.6 | 396.4 | 3,768.3 | 0.0% | 2 |
| `diag_c512_1k_512m_b_r1` | diag | B | 1024 B | 93,968.4 | 5.255 | 88.6 | 6,339.7 | 811.4 | 415.5 | 4,112.0 | 71.4% | 2 |
| `diag_c512_256b_512m_b_r1` | diag | B | 256 B | 237,172.2 | 4.134 | 11.128 | 140.8 | 1.8 | 333.4 | 2,209.2 | 0.0% | 3 |
| `diag_c512_256b_512m_a_r1` | diag | A | 256 B | 179,571.1 | 3.433 | 4.562 | 1,624.7 | 492.1 | 261.9 | 1,977.6 | 0.0% | 2 |

Complete per-run metrics and phase breakdowns are recorded in [`runs.csv`](runs.csv); per-rotation timelines are recorded in [`rotation_events.csv`](rotation_events.csv).

## Artifact Verification & GCP Cleanup

- **Local archive**: `bench-results/rfs3-ab-z3-20261224/rfs3-ab-z3-results.tar.gz`, SHA-256:
  `6f86d6bf16ca9d24bf2c75908b61f11e264c6cddbf1da0ec545f6a8feec86fc0`
- **Completeness check**: `sha256sum -c` passed; `summary.json` reports `complete: true` (`16/16`); `remote-exit.json` reports `failed: false` (`runs_started: 16`); all 16 runs have valid paired `result.json` + `run-metadata.json` with `rc: 0`.
- **GCP teardown**: `terraform destroy` destroyed all 5 resources (VM, lifetime anchor, `/32` SSH firewall rule, subnet, isolated VPC) after local verification passed. All 6 `gcloud` list checks (`instances`, `disks`, `firewall-rules`, `networks`, `subnets`, `routes`) returned `[]`.
