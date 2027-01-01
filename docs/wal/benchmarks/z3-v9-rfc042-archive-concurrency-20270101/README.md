# RFC 042 Z3 Dual-SSD V9 Archive Concurrency Sweep & 180 s Backlog Validation

Same-host, single-variable experiment on `z3-highmem-16-highlssd` (`us-east1-b`) evaluating:

1. `TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY` = `1`, `2`, `4` against V8 incremental seal (`v8_inc_on`) under identical `4L2W` full-pipeline parameters (`1 GiB`/lane segments, `2 GiB` target SST, `memtable_limit=8`, `20 GiB` spool, `leveled` compaction, archive on `ssd1`, `3 s + 45 s`, uninstrumented Release).
2. A **180 s sustained backlog validation** on the winning V9 arm (`v9_c2`) using a lock-free, in-memory 1 Hz sampler (`KvEngine::pitr_v9_backlog_sample()`) with zero disk I/O and no `BackupRepository::open` or `pitr_barrier_lock` contention during the measurement window.
3. A **1-pair `bench` diagnostic** (`v8_inc_on` vs `v9_c2`, strictly separated from Release scores) confirming Rotation Max `< 10 ms` at `max_concurrency=2`.

Production defaults (`PitrWriterFormat::V8`, `wal_v8_lane_count = 1`) remain **unchanged**.

## Executive Verdict: PR 8 Default-Promotion Gates

| # | Gate | Threshold | Observed (`v9_c2`) | Verdict |
|---|---|---:|---:|---|
| 1 | Sustained TPS | `>= 310,000` | `288,404` (45 s mean) / `262,920` (180 s) | **FAIL** |
| 2 | P99 latency | `<= V8` (`7.839 ms`) | `8.074 ms` (+0.235 ms / +3.00%, 45 s mean) | **FAIL** (narrow miss) |
| 3 | Rotation Max | `< 10.0 ms` | **`8.240 ms`** (6/6 in-window; V8 `174.245 ms`) | **PASS** |
| 4 | Archive backlog sustainability (180 s) | No sustained growth | Steady-state `archive_lag_slope = -1.198 MiB/s`, `source_spool_slope = -0.377 MiB/s`, spool peak `42.46%` of `20 GiB`, `23` gens / `82.538 GiB` archived | **PASS** |

**Recommendation:** **Keep `PitrWriterFormat::V8` as the production default for now** (Gates 1 and 2 are not yet met). However, V9 streaming archive sustainability is now **confirmed** at `max_concurrency=2`, and lowering `max_concurrency` from `4` to `2` eliminates **83.7%** of the P99 regression observed in [PR #999](../z3-v9-rfc042-pr7-qualification-20270101/README.md) (`+18.46%` -> `+3.00%` vs V8) while reducing P99.9 by `41.51%`, Max latency by `52.59%`, background CPU by `36.61%`, NVMe reads by `33.82%`, and Rotation Max by `21.1x`.

## Environment & Provenance

- **Base commit:** `d8b6fee59d9194db16c7c89c27693a68ed27c52e` (`main`, post-PR #999)
- **Isolated benchmark patch:** [`v9-conc-sweep-cli.patch`](v9-conc-sweep-cli.patch) (SHA-256 `2ab118446803130bdf84a44e656991b5d2712ae0a94809fccf3cbf6b4864a4e1`)
- **Verified raw archive:** [`z3-v9-conc-sweep.tgz`](z3-v9-conc-sweep.tgz) ([`z3-v9-conc-sweep.tgz.sha256`](z3-v9-conc-sweep.tgz.sha256): `267125dd52b688a08f457eeab2195d2c1213f83a85ad89107b5eb5b24cbab697`)
- **Machine:** `z3-highmem-16-highlssd` (`us-east1-b`), `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, kernel `7.0.0-1022-gcp`, `rustc 1.101.0 (4fe83d837 2026-12-22)`
- **Storage:** Dual independent NVMe Local SSDs formatted `ext4 rw,noatime` (`/dev/nvme1n1` `st_dev=66309` at `/mnt/ssd0`, `/dev/nvme2n1` `st_dev=66310` at `/mnt/ssd1`; no RAID)
- **Upfront `fio` baseline** ([`fio_summary.json`](fio_summary.json), `PASSED`, bw diff `3.60%`):
  - `ssd0`: `1,347.78 MiB/s`, `86,257.9 IOPS`, `fdatasync_mean = 16.66 us` (`p99 = 124.42 us`)
  - `ssd1`: `1,398.11 MiB/s`, `89,479.1 IOPS`, `fdatasync_mean = 15.13 us` (`p99 = 121.34 us`)
- **Fixed workload parameters across all runs:** `4L2W`, `W/lane=256`, `P=4`, `tokio_threads=10`, `C=1024`, `1 KiB` values, H4 off (`TOYKV_WAL_V8_INLINE_PAGE_PACKING=0`), `1 GiB`/lane segment, `2 GiB` target SST, `memtable_limit=8`, `20 GiB` spool, `leveled` compaction, archive on `ssd1`, `warmup=3 s`, `latency_sample_every=16`.

## Phase 1: Single-Variable Archive Concurrency Sweep (45 s, Release)

In Attempt 1 (`runs/p1_r1_v9_c1`, preserved inside [`z3-v9-conc-sweep.tgz`](z3-v9-conc-sweep.tgz) under `attempt1_c1_overflow/`), `v9_c1` (`max_concurrency=1`) exhausted the `20 GiB` spool and exited with `rc=1: Error: v7 source spool limit exceeded` within the 45 s run. (For reference, Attempt 1 `p1_r1_v8_inc_on` scored `272,916.97 TPS`, `P99 = 7.811 ms`, `43.674 us/op`.)

Attempt 2 reused the same VM, verified `fio_summary.json`, and SHA-256-verified prebuilt binaries to run 3 counterbalanced rounds across `v8_inc_on`, `v9_c2`, and `v9_c4` (9 scored Release runs):
- Round 1: `v8_inc_on`, `v9_c2`, `v9_c4`
- Round 2: `v9_c4`, `v9_c2`, `v8_inc_on`
- Round 3: `v9_c2`, `v8_inc_on`, `v9_c4`

### 3-Round Mean Summary

| Arm | `max_conc` | TPS | vs V8 | CPU (`us/op`) | P50 (`ms`) | P99 (`ms`) | vs V8 | P99.9 (`ms`) | Max (`ms`) | BG CPU (`us/op`) | NVMe Read (`MiB/s`) | NVMe Write (`MiB/s`) | Device WA | Archive `rchar`/`read_bytes` (`MiB/s`) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `v8_inc_on` | 1 (cached) | 271,156 | — | 43.943 | 3.411 | **7.839** | — | 52.397 | 180.785 | 8.424 | 753.17 | 1,749.99 | 6.476 | 466.36 / 1.80 |
| `v9_c1` | 1 | **OVERFLOW** | — | — | — | — | — | — | — | — | — | — | — | `20 GiB` spool exceeded (`< 45 s`) |
| **`v9_c2`** | **2** | **288,404** | **+6.36%** | 40.691 | 3.156 | **8.074** | **+3.00%** | **30.646** | **85.702** | **5.340** | **498.42** | 1,894.09 | 6.590 | 495.48 / 495.61 |
| `v9_c4` | 4 | 288,214 | +6.29% | **40.156** | **3.092** | 9.286 | +18.46% | 35.596 | 115.609 | 5.445 | 500.82 | 1,886.15 | 6.567 | 498.47 / 498.60 |

Note: For `v8_inc_on`, BG CPU = `inc_seal (6.112) + archive (2.312) = 8.424 us/op`. For `v9_c2` and `v9_c4`, `inc_seal` threads are `0` and BG CPU is solely `v9_archive` (`5.340` / `5.445 us/op`, `−36.61%` / `−35.36%` vs V8). Peak `v9_archive` threads matched `1 + max_concurrency` (`3` for `v9_c2`, `5` for `v9_c4`).

### Per-Round Paired Results

| Round | `v8_inc_on` TPS (P99) | `v9_c2` TPS (P99) | `v9_c4` TPS (P99) |
|---|---:|---:|---:|
| R1 | 270,908 (7.89 ms) | 288,613 (8.07 ms) | 285,990 (9.00 ms) |
| R2 | 269,949 (7.75 ms) | 289,054 (8.06 ms) | 290,536 (9.41 ms) |
| R3 | 272,611 (7.87 ms) | 287,544 (8.09 ms) | 288,115 (9.45 ms) |

**Finding:** Lowering V9 archive concurrency from `4` to `2` completely confirmed the burst-contention hypothesis from PR #999:
- `c=1` cannot sustain cold single-threaded verify+archive at 4L2W rates and overflows the `20 GiB` spool within 45 s.
- `c=2` achieves essentially identical TPS to `c=4` (`288,404` vs `288,214`, `+0.07%`) while cutting P99 from `9.286 ms` (`+18.46%` vs V8) down to **`8.074 ms` (`+3.00%` vs V8)**, P99.9 from `35.60 ms` to **`30.65 ms`**, and Max latency from `115.61 ms` to **`85.70 ms`**.
- `v9_c2` was selected deterministically for Phases 2 and 3 (highest mean TPS among clean arms; neither V9 arm beat `v8_inc_on` mean P99 `7.839 ms`).

## Phase 2: 180 s Sustained Backlog Validation (`v9_c2`, Release)

Run `p2_sustained_180s_v9_c2` ran for `3 s warmup + 180 s measure` with the in-memory 1 Hz sampler enabled ([`sustained_180s_backlog_timeline.csv`](sustained_180s_backlog_timeline.csv), `182` samples spanning `0.9 ms` to `180,000.9 ms`).

- **Throughput & latency over 180 s:** `262,919.95 TPS`, `44.642 us/op`, `P50 = 3.295 ms`, `P99 = 9.527 ms`, `P99.9 = 74.675 ms`, `Max = 126.487 ms`.
- **Storage activity:** `agg_read = 473.40 MiB/s` (`ssd0: 237.77`, `ssd1: 235.63`), `agg_write = 1,901.42 MiB/s` (`ssd0: 928.54`, `ssd1: 972.88`), `device_wa = 7.257`, final `sst_count = 23` (vs `6.590` WA over 45 s; compaction load ramped up as SSTs accumulated over 180 s, explaining the lower 180 s average TPS and higher P99 relative to the 45 s Phase 1 runs).
- **Archive totals:** **`23` generations / `92` segments / `82.538 GiB` (`88,624,250,880 B`) archived** with `max_concurrency_observed = [2]` and zero overflow.

### 1 Hz Backlog Timeline Summary

| Metric | Min | Median | Max | End (`180 s`) | OLS Slope `[0, 180 s]` | OLS Slope `[30, 180 s]` |
|---|---:|---:|---:|---:|---:|---:|
| `sealed_unarchived_wal` (`MiB`) | 0.00 | 3,670.82 | 7,326.53 | 3,714.62 | −0.605 /s | **−1.102 /s** |
| `source_spool` (`MiB`) | 2,174.38 | 6,580.82 | **8,696.79** (`42.46%` of `20 GiB`) | 7,457.36 | +2.211 /s | **−0.377 /s** |
| `archive_lag` (`MiB`) | 2,167.48 | 5,279.01 | 7,379.58 | 3,737.88 | −0.947 /s | **−1.198 /s** |
| `pending_generations` | 0 | 1 | 2 | 1 | — | — |
| `oldest_unarchived_generation_age_ms` | 3.73 | 3,469.52 | 7,208.18 | 40.96 | — | — |
| `archive_throughput_mib_s` | 0.00 | 274.21 | 278.88 | 270.63 | — | — |

### Steady-State Half Comparison (`[30, 105 s)` vs `[105, 180 s]`)

| Metric | First Half Mean | Second Half Mean | Delta |
|---|---:|---:|---:|
| `sealed_unarchived_wal` (`MiB`) | 3,437.43 | 3,348.31 | **−89.12** |
| `source_spool` (`MiB`) | 6,678.25 | 6,689.55 | +11.30 |
| `archive_lag` (`MiB`) | 5,190.24 | 5,146.24 | **−44.00** |
| `pending_generations` | 0.933 | 0.909 | **−0.024** |

All three steady-state backlog slopes are negative, `pending_generations` stayed bounded at `0–2`, and `source_spool` never exceeded `42.46%` of the `20 GiB` budget over 180 s / 82.5 GiB of archived WAL.

## Phase 3: `bench` Rotation-Pause Diagnostic (45 s, Strictly Separated)

Run with `--features bench` (`p3_diag_v8_inc_on` vs `p3_diag_v9_c2`); excluded from Release throughput scores. All events fell cleanly inside the measurement window (`0` cross-window excluded).

| Run | In-Window Events | `adm_stopped` P50 (`ms`) | P95 (`ms`) | P99 (`ms`) | Max (`ms`) | `truncate_sync` P50 | `create_successor` P50 | `persist_manifest` P50 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `p3_diag_v8_inc_on` | 5 | 165.504 | 172.582 | 173.913 | 174.245 | 0.593 | 2.741 | 0.957 |
| **`p3_diag_v9_c2`** | **6** | **7.758** | **8.212** | **8.234** | **8.240** | 0.512 | 3.224 | 0.517 |

`v9_c2` passes the `< 10 ms` Rotation Max gate at **`8.240 ms`** (`21.1x` lower than V8's `174.245 ms`).

## Runner Fix Found During Execution

During provisioning, the `lsblk -nrpo NAME,MOUNTPOINT,TYPE "$dev"` check in PR #999's `split_ssds.sh` collapsed an empty `MOUNTPOINT` column and falsely parsed `disk` as a mountpoint (`device/partition /dev/nvme1n1 on /dev/nvme1n1 is still mounted at disk`). The archived [`split_ssds.sh`](split_ssds.sh) fixes this by parsing `lsblk -J -p -o NAME,TYPE,MOUNTPOINT,MOUNTPOINTS` as JSON in Python.

## Artifacts

- [`summary.json`](summary.json), [`remote-exit.json`](remote-exit.json), [`host-metadata.json`](host-metadata.json), [`fio_summary.json`](fio_summary.json), [`builds.json`](builds.json), [`plan.json`](plan.json)
- [`runs.csv`](runs.csv), [`thread_telemetry.csv`](thread_telemetry.csv), [`rotation_events.csv`](rotation_events.csv), [`sustained_180s_backlog_timeline.csv`](sustained_180s_backlog_timeline.csv)
- [`run_z3_v9_conc_sweep.py`](run_z3_v9_conc_sweep.py), [`split_ssds.sh`](split_ssds.sh), [`v9-conc-sweep-cli.patch`](v9-conc-sweep-cli.patch)
- [`z3-v9-conc-sweep.tgz`](z3-v9-conc-sweep.tgz), [`z3-v9-conc-sweep.tgz.sha256`](z3-v9-conc-sweep.tgz.sha256)
