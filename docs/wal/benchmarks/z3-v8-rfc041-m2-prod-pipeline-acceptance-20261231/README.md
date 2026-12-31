# RFC 041 M2 Full-Production-Pipeline Z3 Acceptance (`1L1W` vs `2L2W` vs `4L2W` vs `4L4W`, 2026-12-31)

Same-host, full-production-pipeline Z3 acceptance comparing **`1L1W`**, **`2L2W`**, **`4L2W`**, and **`4L4W`** with coordinated rotation, MemTable freeze/flush, leveled compaction, background archiving, and WAL reclamation active across **4 phases (60 runs + 2 `fio` baseline checks)** on a verified **`z3-highmem-16-highlssd`** host in **`us-east1-b`**. Engine commit: **`ecb2f90f9def283bd3835ce2e9b7bc0f8706d38a`** (post-PR #980, RFC 041 M2 complete). Production defaults (`1L1W`, H4 disabled) remain unchanged.

## Executive Verdict

- **Keep production defaults frozen at `1L1W` (H4 disabled).** Full-production-pipeline testing uncovered a **~5× sustained throughput collapse** on Multi-Lane (`2L2W`/`4L2W`/`4L4W`) compared to `1L1W` (**`45.1k–50.3k` TPS vs `239.0k` TPS**, `-78.9%..-81.1%`, `0/4` wins on Dual-SSD; identical collapse on Single-SSD).
- **The root cause is NOT Multi-Lane write-path overhead.** During non-stalled intervals, Multi-Lane is **~20%–28% lower latency at P50** than `1L1W` at `C=1024` (`2.66–2.98 ms` vs `3.71 ms`, ~`344k–385k` active-window TPS vs ~`276k`), and **+10.5%..+14.5%** faster in `4L2W vs 2L2W` and `4L2W vs 4L4W` intra-Multi-Lane comparisons.
- **Instead, every Multi-Lane configuration suffers periodic `~2.0–2.27 s` global write freezes** (`p99.9 = 2,100–2,240 ms`, `ssd0/ssd1 util = 13.1%–16.4%`, `1.87–5.84 s` spent in `rfs_flush_wait_state_lock` out of a 10 s run) because `seal_rotate_v8_multi_lane_locked` lacks background incremental sealing and holds `state_lock` + `active_memtable_lock.write()` while synchronously sealing all `256 MiB` of WAL across all lanes.
- **Among Multi-Lane topologies, `4L2W` consistently beats both `2L2W` (`+6.9%` Dual, `+7.3%` Single, `7/7` wins) and `4L4W` (`+11.5%` Dual, `+12.1%` Single, `7/7` wins)** with lower worker CPU (`-35.9%` vs `4L4W`) and lower device WA (`-12.1%` vs `4L4W`).

## Build, Hardware & Verification Provenance

- **Machine / Zone (guest-metadata verified, no C4 fallback):** `z3-highmem-16-highlssd` in `us-east1-b` (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs pinned `0..15`, kernel `7.0.0-1022-gcp`, `x86_64`).
- **Storage:** Independent NVMe Local SSDs (`ext4 rw,noatime`, RAID disabled): `ssd0` = `/dev/nvme1n1` (`st_dev=66310`), `ssd1` = `/dev/nvme2n1` (`st_dev=66309`).
- **Rust toolchain (both builds, via `rust-toolchain`):** `rustc 1.102.0-nightly (75a3786af 2026-11-30)`.
- **Source commit & CLI-only patch:** `ecb2f90f9def283bd3835ce2e9b7bc0f8706d38a` + [`main-prod-pipeline-cli.patch`](main-prod-pipeline-cli.patch) (SHA-256 `9563f919317440c9084243ebd276a673efbed739db7edfb642f3ea912c3f9133`; adds only `--wal-v8-lane-dirs` and `--pitr-repository` to `write-perf.rs`, zero engine changes).
- **Binaries (`builds.json`):**
  - `release` (`--no-default-features`): SHA-256 `16edba3b387366008f36af8dcc2ba612c61e9dca469c79e5a0252a6bf9e890e0` (`47.82 s`)
  - `bench` (`--no-default-features --features bench`): SHA-256 `113310feee4a2d4556d68fcc2cca2d5da455c4c1a56582410acf6bd252a455db` (`43.46 s`)
- **Off-host archive:** `z3-m2-prod-pipeline.tgz` verified via `sha256sum -c OK` (`4fa3b29a85ae248f5d8caeff5f0d2c31d4fd506919add1d24593fb915892606c`), `summary.json` `complete=true` (`60/60`), `remote-exit.json` `failed=false` (`runs_started=60`), all `60/60` `{result.json, run-metadata.json}` pairs verified (`rc=0`).
- **GCP teardown:** `terraform destroy` destroyed all `5` temporary resources (`instance`, `lifetime`, `ssh firewall`, `subnet`, `network`); `instances`, `disks`, `firewall-rules`, `networks`, `subnets`, and `routes` were all verified `absent`.

## Upfront `fio` Baseline Gate (`4 jobs, 16 KiB, direct=1, fdatasync=1, 5 s`)

| Disk | Write MiB/s | Write IOPS | Write `clat` mean / p99 (µs) | `fdatasync` mean / p99 (µs) | Gate |
| --- | ---: | ---: | ---: | ---: | --- |
| `ssd0` (`/dev/nvme1n1`) | 1,227.91 | 78,586.1 | 33.84 / 70.14 | 16.30 / 118.27 | PASS |
| `ssd1` (`/dev/nvme2n1`) | 1,201.48 | 76,894.6 | 33.44 / 125.44 | 17.96 / 120.32 | PASS |

BW asymmetry: **`2.15%`** (threshold `<= 15%`).

## Experimental Configuration

- Common args: `write-perf --bench wal_async_point --pitr --pitr-format v8 --wal --wal-io-mode parallel --compaction leveled --timed-steady --no-cleanup --value-size 1024 --target-sst-size 33554432 --memtable-limit 4 --tokio-threads 10 --pitr-max-unarchived-bytes 2147483648 --latency-sample-every 16`
- Fixed aggregate WAL generation budget: **`256 MiB`** across all lanes (`1L`: `256 MiB`, `2L`: `128 MiB/lane`, `4L`: `64 MiB/lane`).
- Uniform global `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=4` across all 4 arms (`v8_native_preparation` is a global semaphore inside `LsmMvccInner`).
- `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS`: `1024` (`1L`), `512` (`2L`), `256` (`4L`). H4 disabled (production default).
- Telemetry: 50 ms incremental `/proc/<pid>/task/*/stat` + `/proc/<pid>/stat` + `/proc/diskstats` sampling strictly inside the steady-state window (`warmup + 0.5 s` to `warmup + measure - 0.5 s`), capturing dynamically spawned/retired `wal-io-worker` threads across rotations. `device_wa = agg_bytes_per_op / 1045.0` (21-byte key + 1,024-byte value).

## Phase 1 — Dual-SSD Sustained Full Pipeline (`C=1024`, `warmup=3s`, `measure=10s`, 4 Rotated Rounds, Release)

DB on `ssd0`, Archive repository on `ssd1`, Multi-Lane WAL striped `lane0 → ssd0`, `lane1 → ssd1` (odd lanes on `ssd1`).

| Arm | TPS (mean) | TPS (med) | Proc / Worker / Tokio / Other (µs/op) | P50 / P99 / P99.9 / Max (ms) | `B/op` | IOPS/op | `device_wa` | SSD0 / SSD1 Util % | SSD0 / SSD1 `await` (ms) | `archW` / `archG` | `SST` | `remW` | `brRet` | RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `1L1W` (`A`) | 238,989.9 | 240,540.3 | 44.75 / 3.12 / 33.63 / 7.79 | 3.71 / 14.02 / 28.03 / 380.44 | 6,412.1 | 0.1442 | 6.14 | 68.0% / 6.5% | 0.355 / 1.261 | 39.5 / 39.5 | 57.8 | 0.0 | 9,689.0 | 2,472.7 |
| `2L2W` (`B`) | 46,714.1 | 47,173.0 | 49.85 / 4.93 / 42.91 / 3.98 | 2.75 / 532.85 / 2,240.13 / 2,242.76 | 6,619.3 | 0.3225 | 6.33 | 13.1% / 14.3% | 0.086 / 0.171 | 18.0 / 9.0 | 3.0 | 6.0 | 0.0 | 911.4 |
| `4L2W` (`C`) | 50,323.5 | 50,272.2 | 48.54 / 5.18 / 42.20 / 4.44 | 2.66 / 9.46 / 2,100.28 / 2,102.20 | 7,390.3 | 0.3457 | 7.07 | 14.1% / 14.4% | 0.097 / 0.196 | 42.0 / 10.0 | 3.0 | 16.0 | 0.0 | 828.8 |
| `4L4W` (`D`) | 45,078.5 | 45,080.2 | 54.68 / 8.11 / 44.82 / 5.43 | 2.98 / 11.44 / 2,141.78 / 2,143.65 | 8,410.3 | 0.5184 | 8.05 | 16.4% / 16.3% | 0.066 / 0.147 | 42.0 / 10.0 | 3.0 | 16.0 | 0.0 | 734.7 |

### Phase 1 Per-Round Paired Deltas

| Comparison | TPS (med) | TPS (mean) | Wins | P50 (med) | Proc CPU (med) | Worker CPU (med) | `device_wa` (med) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `2L2W vs 1L1W` | `-80.40%` | `-80.46%` | 0/4 | `-26.25%` | `+10.71%` | `+54.81%` | `+1.62%` |
| `4L2W vs 1L1W` | `-78.97%` | `-78.94%` | 0/4 | `-28.30%` | `+8.68%` | `+65.74%` | `+15.14%` |
| `4L4W vs 1L1W` | `-81.14%` | `-81.13%` | 0/4 | `-19.78%` | `+22.05%` | `+159.75%` | `+31.25%` |
| `4L2W vs 2L2W` | `+6.88%` | `+7.80%` | 4/4 | `-2.91%` | `-2.21%` | `+7.06%` | `+13.09%` |
| `4L2W vs 4L4W` | `+11.52%` | `+11.65%` | 4/4 | `-10.54%` | `-10.87%` | `-35.94%` | `-12.07%` |

## Phase 2 — Single-SSD Sustained Full Pipeline (`C=1024`, `warmup=3s`, `measure=10s`, 3 Rotated Rounds, Release)

DB, Archive repository, and all WAL lanes reside on `ssd0`.

| Arm | TPS (mean) | TPS (med) | Proc / Worker / Tokio / Other (µs/op) | P50 / P99 / P99.9 / Max (ms) | `B/op` | IOPS/op | `device_wa` | SSD0 Util % | SSD0 `await` (ms) | `archW` / `archG` | `SST` | `remW`* | `brRet` | RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `1L1W` (`A1`) | 233,479.2 | 232,776.5 | 44.92 / 3.19 / 33.79 / 7.85 | 3.70 / 15.36 / 26.00 / 195.59 | 6,419.4 | 0.1502 | 6.14 | 70.3% | 0.549 | 38.0 / 38.0 | 57.0 | 0.0 | 6,838.0 | 2,465.0 |
| `2L2W` (`B1`) | 46,671.5 | 47,264.6 | 50.02 / 4.96 / 42.88 / 4.01 | 2.77 / 711.68 / 2,250.82 / 2,252.66 | 6,568.5 | 0.3268 | 6.29 | 21.6% | 0.200 | 18.0 / 9.0 | 3.0 | 3.0* | 0.0 | 894.5 |
| `4L2W` (`C1`) | 49,933.7 | 50,306.2 | 48.83 / 5.27 / 42.39 / 4.48 | 2.69 / 13.86 / 2,045.53 / 2,048.04 | 7,452.1 | 0.3520 | 7.13 | 22.4% | 0.218 | 42.0 / 10.0 | 3.0 | 8.0* | 0.0 | 818.9 |
| `4L4W` (`D1`) | 44,940.9 | 44,866.2 | 55.03 / 8.08 / 44.80 / 5.64 | 3.03 / 2,012.11 / 2,181.08 / 2,182.93 | 8,443.0 | 0.5211 | 8.08 | 23.6% | 0.174 | 42.0 / 10.0 | 3.0 | 8.0* | 0.0 | 731.0 |

\* *Runner audit note:* On `single_ssd`, `audit_storage` checked `lane0` instead of `lane1` for odd lanes (both reside on `ssd0`), under-reporting `remW` by 50% (`dual_ssd` counts `6/16` are exact).

Dual-SSD vs Single-SSD (mean TPS): `1L1W` **`+2.36%`**, `2L2W` **`+0.09%`**, `4L2W` **`+0.78%`**, `4L4W` **`+0.31%`**. The identical collapse across Dual- and Single-SSD rules out storage bandwidth contention.

### Phase 2 Per-Round Paired Deltas

| Comparison | TPS (med) | TPS (mean) | Wins | P50 (med) | Proc CPU (med) | Worker CPU (med) | `device_wa` (med) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `2L2W vs 1L1W` | `-79.70%` | `-80.00%` | 0/3 | `-25.51%` | `+9.66%` | `+49.99%` | `+0.73%` |
| `4L2W vs 1L1W` | `-78.29%` | `-78.61%` | 0/3 | `-27.15%` | `+7.67%` | `+65.97%` | `+16.31%` |
| `4L4W vs 1L1W` | `-80.63%` | `-80.75%` | 0/3 | `-18.83%` | `+22.16%` | `+153.21%` | `+31.51%` |
| `4L2W vs 2L2W` | `+7.25%` | `+7.04%` | 3/3 | `-2.96%` | `-2.29%` | `+6.71%` | `+15.47%` |
| `4L2W vs 4L4W` | `+12.13%` | `+11.11%` | 3/3 | `-11.21%` | `-11.12%` | `-34.30%` | `-11.28%` |

## Phase 3 — Dual-SSD Concurrency Curve (`warmup=2s`, `measure=6s`, 2 Rotated Rounds, Release)

| `C` | Arm | TPS (mean) | vs `1L1W` (med) | P50 / P99 / P99.9 / Max (ms) | Proc / Worker (µs/op) | `device_wa` | SSD0 / SSD1 Util % | `archW` | `SST` |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | `1L1W` | 69,859.7 | baseline | 0.19 / 0.53 / 1.63 / 6.27 | 44.76 / 8.50 | 8.41 | 74.5% / 3.2% | 14.0 | 3.0 |
| 16 | `2L2W` | 24,946.5 | `-64.29%` | 0.16 / 0.43 / 1.43 / 2,279.50 | 64.43 / 15.23 | 12.43 | 23.2% / 23.3% | 10.0 | 0.0 |
| 16 | `4L2W` | 23,529.5 | `-66.32%` | 0.17 / 0.49 / 1.43 / 1,962.19 | 71.46 / 13.77 | 12.53 | 17.9% / 21.1% | 26.0 | 1.0 |
| 16 | `4L4W` | 22,785.5 | `-67.39%` | 0.17 / 0.49 / 2.43 / 2,022.49 | 78.89 / 14.92 | 10.81 | 16.5% / 18.6% | 24.0 | 1.0 |
| 128 | `1L1W` | 194,147.2 | baseline | 0.59 / 1.78 / 8.16 / 14.14 | 45.66 / 3.82 | 6.48 | 75.8% / 5.9% | 22.0 | 24.0 |
| 128 | `2L2W` | 46,267.3 | `-76.17%` | 0.44 / 1.17 / 3.25 / 2,344.85 | 49.75 / 6.32 | 7.18 | 16.9% / 18.3% | 10.0 | 1.0 |
| 128 | `4L2W` | 52,964.2 | `-72.72%` | 0.47 / 1.33 / 2,035.33 / 2,075.05 | 47.87 / 5.37 | 6.26 | 15.1% / 16.6% | 26.0 | 1.0 |
| 128 | `4L4W` | 47,779.7 | `-75.39%` | 0.47 / 2.24 / 2,049.00 / 2,075.38 | 56.05 / 8.61 | 7.36 | 17.2% / 18.6% | 26.0 | 1.0 |
| 512 | `1L1W` | 254,931.4 | baseline | 1.81 / 6.77 / 14.98 / 23.68 | 42.66 / 3.11 | 6.06 | 70.6% / 7.0% | 26.0 | 28.0 |
| 512 | `2L2W` | 52,545.5 | `-79.39%` | 1.30 / 4.61 / 2,239.49 / 2,240.70 | 45.57 / 5.06 | 5.96 | 15.4% / 15.8% | 10.0 | 1.0 |
| 512 | `4L2W` | 57,922.0 | `-77.28%` | 1.36 / 4.40 / 2,006.54 / 2,007.88 | 45.32 / 3.96 | 5.18 | 13.6% / 13.5% | 26.0 | 1.0 |
| 512 | `4L4W` | 50,854.3 | `-80.05%` | 1.45 / 4.99 / 1,994.24 / 1,995.66 | 51.27 / 7.01 | 6.81 | 16.6% / 16.3% | 26.0 | 1.0 |

Notice the `~2.0–2.34 s` `max_ms` appears even at **`C=16`** on every single Multi-Lane arm (versus `6.27 ms` on `1L1W`), confirming a fixed-cost rotation freeze rather than concurrency contention.

## Phase 4 — Stall & WAL Diagnostics (`bench` build, `C=1024`, `warmup=3s`, `measure=10s`, 1 Round)

| Layout | Arm | TPS | P50 / P99 / P99.9 / Max (ms) | `ops/sync` | `fsync/1k` | `rot_ev` | `adm_stop` (ms) | `flush_wait_state_lock` (ms / n) | `flush_build_sst` (ms / n) | `archive_total` (ms / n) | `archW` | `SST` | `remW` | `brRet` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Dual | `1L1W` | 210,238.4 | 4.25 / 14.01 / 24.89 / 582.98 | 50.59 | 19.77 | 12 | 108.29 | 585.26 / 24 | 5,180.29 / 13 | 3,990.61 / 13 | 36 | 51 | 0 | 7,086 |
| Dual | `2L2W` | 50,567.0 | 2.94 / 8.41 / 2,208.91 / 2,210.70 | 21.20 | 47.16 | 0 | 0.00 | **1,873.99 / 5** | 737.19 / 2 | 1,167.30 / 7 | 18 | 3 | 6 | 0 |
| Dual | `4L2W` | 63,645.4 | 2.84 / 9.10 / 1,978.18 / 1,981.66 | 17.10 | 58.48 | 0 | 0.00 | **5,842.12 / 8** | 1,229.48 / 4 | 1,565.86 / 20 | 50 | 17 | 16 | 0 |
| Dual | `4L4W` | 53,450.2 | 3.07 / 1,971.85 / 2,121.36 / 2,123.12 | 11.36 | 88.02 | 0 | 0.00 | **2,076.87 / 7** | 951.56 / 4 | 1,549.95 / 19 | 46 | 4 | 12 | 0 |
| Single | `1L1W` | 205,961.1 | 4.24 / 15.19 / 28.64 / 420.23 | 53.17 | 18.81 | 11 | 108.09 | 445.99 / 23 | 5,174.05 / 12 | 4,240.50 / 12 | 34 | 50 | 0 | 5,238 |
| Single | `2L2W` | 50,321.9 | 2.94 / 17.09 / 2,316.99 / 2,319.58 | 23.34 | 42.84 | 0 | 0.00 | **5,026.65 / 5** | 749.94 / 2 | 1,083.29 / 6 | 18 | 3 | 3* | 0 |
| Single | `4L2W` | 54,367.8 | 2.82 / 10.67 / 2,151.25 / 2,152.59 | 17.70 | 56.50 | 0 | 0.00 | **4,009.07 / 6** | 977.35 / 3 | 1,289.71 / 16 | 42 | 3 | 8* | 0 |
| Single | `4L4W` | 46,981.4 | 3.13 / 9.31 / 2,229.98 / 2,234.31 | 11.91 | 84.00 | 0 | 0.00 | **1,984.24 / 6** | 883.00 / 3 | 1,361.40 / 16 | 42 | 3 | 8* | 0 |

## Root-Cause Analysis (Verified Against Source)

1. **Primary — Synchronous Full-WAL Sealing Under `state_lock` (`~2.0–2.27 s` Global Freeze):**
   - Single-lane `prepare_v8_pitr_seal_for_active_wal` (`kv-engine/src/lsm_storage.rs:29370`) consumes the background incremental seal state, completing 12 rotations in **`108.29 ms` total (`~9.0 ms/rot`)**.
   - Multi-lane `seal_rotate_v8_multi_lane_locked` (`kv-engine/src/lsm_storage.rs:10813–11680`) has **no background incremental sealing**. On every coordinated rotation it stops commit admission, acquires `state_lock` + `active_memtable_lock.write()`, and synchronously/sequentially reads, decodes, CRC32-verifies, and SHA-256 hashes all `256 MiB` of WAL across all lanes via `build_v8_seal_from_reader`, truncates/fsyncs every lane, installs `.seal` sidecars, persists two Manifest records, creates/installs empty successor images, and spawns new workers — freezing all writers and starving `flush_immutable_for_source_spool_pressure` on `state_lock` for **`1.87–5.84 s`** out of a 10 s run.
   - `pitr_barrier_retry_count = 0` on Multi-Lane because Multi-Lane waits inside `wait_for_active_multi_lane_rotation_async` on `MultiLaneRotationFlight` instead of surfacing a retryable barrier error to `write-perf`.
2. **Secondary — Proactive Source-Spool Flush Gap:**
   - `should_proactively_flush_for_pitr_source_spool` and `notify_active_source_spool_work_finished` (`kv-engine/src/lsm_storage.rs:25400–25438`) inspect `memtable.wal_v8_reservation_owner()`, which returns `None` for multi-lane memtables. Consequently, Multi-Lane does not proactively flush immutable memtables below `num_memtable_limit`, leaving 3 generations (`sst=3`, `remW=6` for 2L / `16` for 4L) unflushed.
3. **Observability Gap:**
   - `seal_rotate_v8_multi_lane_locked` does not record `rotation_flush_stall` phase spans (`rfs_rotation_events = 0` and `adm_stop = 0.00 ms` across all Multi-Lane diagnostic runs).

## Recommended Next Steps

1. **Multi-Lane Incremental Sealing & Shorter Critical Section:** Implement per-lane background incremental sealing (matching single-lane `V8IncrementalSeal`) and move non-manifest per-lane seal/fsync/successor work off `state_lock` where safe; add `rotation_flush_stall` spans to `seal_rotate_v8_multi_lane_locked`.
2. **Wire Multi-Lane Shared Ledger into Proactive Flush:** Update `should_proactively_flush_for_pitr_source_spool` and `notify_active_source_spool_work_finished` to query the shared retained-resource ledger on multi-lane memtables.
3. **Re-run This Exact Z3 Full-Production-Pipeline Matrix** (fixing the `single_ssd` odd-lane check in `audit_storage`) to confirm Multi-Lane translates its `~20%–28%` P50 advantage into sustained throughput before revisiting production defaults.
