# RFC 041 M2 Full-Production-Pipeline Z3 Acceptance (`1L1W` vs `2L2W` vs `4L2W` vs `4L4W`, 2026-12-31)

Same-host, full-production-pipeline Z3 acceptance comparing **`1L1W`**, **`2L2W`**, **`4L2W`**, and **`4L4W`** with coordinated rotation, MemTable freeze/flush, leveled compaction, background archiving, and WAL reclamation active across **4 phases (60 runs + 2 `fio` baseline checks)** on a verified **`z3-highmem-16-highlssd`** host in **`us-east1-b`**. Engine commit: **`ecb2f90f9def283bd3835ce2e9b7bc0f8706d38a`** (post-PR #980, RFC 041 M2 complete). Production defaults (`1L1W`, H4 disabled) remain unchanged.

## Executive Verdict

- **Keep production defaults frozen at `1L1W` (H4 disabled).** Full-production-pipeline testing uncovered a **~5× sustained throughput collapse** on Multi-Lane (`2L2W`/`4L2W`/`4L4W`) compared to `1L1W` (**`45.1k–50.3k` TPS vs `239.0k` TPS**, `-78.9%..-81.1%`, `0/4` wins on Dual-SSD; identical collapse on Single-SSD).
- **Lower steady-state P50 latency alongside multi-second tail freezes:** At `C=1024`, Multi-Lane achieves **19.8%–28.3% lower P50 latency** than `1L1W` (`2.66–2.98 ms` vs `3.71 ms`, `-19.78%..-28.30%` Dual / `-18.83%..-27.15%` Single), while suffering periodic `~2.0–2.27 s` stalls. This points to periodic rotation stalls as the leading cause of the sustained throughput collapse rather than steady-state latency alone, though non-stalled write-path differences are not ruled out by P50.
- **Leading suspect for the global freezes:** Every Multi-Lane configuration exhibits periodic `~2.0–2.27 s` pauses (`p99.9 = 2,100–2,240 ms`, `ssd0/ssd1 util = 13.1%–16.4%`, and `1.87–5.84 s` spent in `rfs_flush_wait_state_lock` out of a 10 s run). Because `rfs_flush_wait_state_lock` measures background flush-thread wait on `state_lock` rather than direct writer-stall duration, it provides **strong indirect evidence** pointing to synchronous full-WAL sealing in `seal_rotate_v8_multi_lane_locked` as the leading suspect pending per-phase Multi-Lane rotation timing instrumentation.
- **Intra-Multi-Lane topology comparison (`4L2W` vs `2L2W` / `4L4W`):** At `C=1024`, `4L2W` beats `2L2W` by **`+6.88%` Dual (`4/4` wins) / `+7.25%` Single (`3/3` wins)** and beats `4L4W` by **`+11.52%` Dual (`4/4`) / `+12.13%` Single (`3/3`)**, with lower worker CPU (`-35.94%` Dual / `-34.30%` Single vs `4L4W`) and lower device WA (`-12.07%` Dual / `-11.28%` Single vs `4L4W`). Across the Phase 3 Dual-SSD concurrency sweep (`2` rounds each), `4L2W vs 2L2W` is `-5.67%` (`0/2`) at `C=16`, `+14.48%` (`2/2`) at `C=128`, and `+10.54%` (`2/2`) at `C=512`; `4L2W vs 4L4W` is `+3.27%` (`2/2`) at `C=16`, `+10.85%` (`2/2`) at `C=128`, and `+13.98%` (`2/2`) at `C=512`.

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
- Telemetry: 50 ms incremental `/proc/<pid>/task/*/stat` + `/proc/<pid>/stat` + `/proc/diskstats` sampling inside the interior steady-state window (`warmup + 0.5 s` to `warmup + measure - 0.5 s`, i.e., `~9 s` for 10 s runs and `~5 s` for 6 s runs), capturing dynamically spawned/retired `wal-io-worker` threads across rotations. `Worker/Tokio/Other CPU/op`, `B/op`, `IOPS/op`, and `device_wa = agg_bytes_per_op / 1045.0` (21-byte key + 1,024-byte value) divide those interior-window rates by full-window `tps` (`10 s` / `6 s`); see [Measurement Caveats, Runner Bugs & Provenance](#measurement-caveats-runner-bugs--provenance) for stall-induced rate bias.

## Phase 1 — Dual-SSD Sustained Full Pipeline (`C=1024`, `warmup=3s`, `measure=10s`, 4 Rotated Rounds, Release)

DB on `ssd0`, Archive repository on `ssd1`, Multi-Lane WAL striped `lane0 → ssd0`, `lane1 → ssd1` (odd lanes on `ssd1`).

| Arm | TPS (mean) | TPS (med) | Proc / Worker / Tokio / Other (µs/op) | P50 / P99 / P99.9 / Max (ms) | `B/op` | IOPS/op | `device_wa` | SSD0 / SSD1 Util % | SSD0 / SSD1 `await` (ms) | `SST` | `remW` | `brRet` | RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `1L1W` (`A`) | 238,989.9 | 240,540.3 | 44.75 / 3.12 / 33.63 / 7.79 | 3.71 / 14.02 / 28.03 / 380.44 | 6,412.1 | 0.1442 | 6.14 | 68.0% / 6.5% | 0.355 / 1.261 | 57.8 | 0.0 | 9,689.0 | 2,472.7 |
| `2L2W` (`B`) | 46,714.1 | 47,173.0 | 49.85 / 4.93 / 42.91 / 3.98 | 2.75 / 532.85 / 2,240.13 / 2,242.76 | 6,619.3 | 0.3225 | 6.33 | 13.1% / 14.3% | 0.086 / 0.171 | 3.0 | 6.0 | 0.0 | 911.4 |
| `4L2W` (`C`) | 50,323.5 | 50,272.2 | 48.54 / 5.18 / 42.20 / 4.44 | 2.66 / 9.46 / 2,100.28 / 2,102.20 | 7,390.3 | 0.3457 | 7.07 | 14.1% / 14.4% | 0.097 / 0.196 | 3.0 | 16.0 | 0.0 | 828.8 |
| `4L4W` (`D`) | 45,078.5 | 45,080.2 | 54.68 / 8.11 / 44.82 / 5.43 | 2.98 / 11.44 / 2,141.78 / 2,143.65 | 8,410.3 | 0.5184 | 8.05 | 16.4% / 16.3% | 0.066 / 0.147 | 3.0 | 16.0 | 0.0 | 734.7 |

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

| Arm | TPS (mean) | TPS (med) | Proc / Worker / Tokio / Other (µs/op) | P50 / P99 / P99.9 / Max (ms) | `B/op` | IOPS/op | `device_wa` | SSD0 Util % | SSD0 `await` (ms) | `SST` | `remW`* | `brRet` | RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `1L1W` (`A1`) | 233,479.2 | 232,776.5 | 44.92 / 3.19 / 33.79 / 7.85 | 3.70 / 15.36 / 26.00 / 195.59 | 6,419.4 | 0.1502 | 6.14 | 70.3% | 0.549 | 57.0 | 0.0 | 6,838.0 | 2,465.0 |
| `2L2W` (`B1`) | 46,671.5 | 47,264.6 | 50.02 / 4.96 / 42.88 / 4.01 | 2.77 / 711.68 / 2,250.82 / 2,252.66 | 6,568.5 | 0.3268 | 6.29 | 21.6% | 0.200 | 3.0 | 3.0* | 0.0 | 894.5 |
| `4L2W` (`C1`) | 49,933.7 | 50,306.2 | 48.83 / 5.27 / 42.39 / 4.48 | 2.69 / 13.86 / 2,045.53 / 2,048.04 | 7,452.1 | 0.3520 | 7.13 | 22.4% | 0.218 | 3.0 | 8.0* | 0.0 | 818.9 |
| `4L4W` (`D1`) | 44,940.9 | 44,866.2 | 55.03 / 8.08 / 44.80 / 5.64 | 3.03 / 2,012.11 / 2,181.08 / 2,182.93 | 8,443.0 | 0.5211 | 8.08 | 23.6% | 0.174 | 3.0 | 8.0* | 0.0 | 731.0 |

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

| `C` | Arm | TPS (mean) | vs `1L1W` (med) | P50 / P99 / P99.9 / Max (ms) | Proc / Worker (µs/op) | `device_wa` | SSD0 / SSD1 Util % | `SST` |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | `1L1W` | 69,859.7 | baseline | 0.19 / 0.53 / 1.63 / 6.27 | 44.76 / 8.50 | 8.41 | 74.5% / 3.2% | 3.0 |
| 16 | `2L2W` | 24,946.5 | `-64.29%` | 0.16 / 0.43 / 1.43 / 2,279.50 | 64.43 / 15.23 | 12.43 | 23.2% / 23.3% | 0.0 |
| 16 | `4L2W` | 23,529.5 | `-66.32%` | 0.17 / 0.49 / 1.43 / 1,962.19 | 71.46 / 13.77 | 12.53 | 17.9% / 21.1% | 1.0 |
| 16 | `4L4W` | 22,785.5 | `-67.39%` | 0.17 / 0.49 / 2.43 / 2,022.49 | 78.89 / 14.92 | 10.81 | 16.5% / 18.6% | 1.0 |
| 128 | `1L1W` | 194,147.2 | baseline | 0.59 / 1.78 / 8.16 / 14.14 | 45.66 / 3.82 | 6.48 | 75.8% / 5.9% | 24.0 |
| 128 | `2L2W` | 46,267.3 | `-76.17%` | 0.44 / 1.17 / 3.25 / 2,344.85 | 49.75 / 6.32 | 7.18 | 16.9% / 18.3% | 1.0 |
| 128 | `4L2W` | 52,964.2 | `-72.72%` | 0.47 / 1.33 / 2,035.33 / 2,075.05 | 47.87 / 5.37 | 6.26 | 15.1% / 16.6% | 1.0 |
| 128 | `4L4W` | 47,779.7 | `-75.39%` | 0.47 / 2.24 / 2,049.00 / 2,075.38 | 56.05 / 8.61 | 7.36 | 17.2% / 18.6% | 1.0 |
| 512 | `1L1W` | 254,931.4 | baseline | 1.81 / 6.77 / 14.98 / 23.68 | 42.66 / 3.11 | 6.06 | 70.6% / 7.0% | 28.0 |
| 512 | `2L2W` | 52,545.5 | `-79.39%` | 1.30 / 4.61 / 2,239.49 / 2,240.70 | 45.57 / 5.06 | 5.96 | 15.4% / 15.8% | 1.0 |
| 512 | `4L2W` | 57,922.0 | `-77.28%` | 1.36 / 4.40 / 2,006.54 / 2,007.88 | 45.32 / 3.96 | 5.18 | 13.6% / 13.5% | 1.0 |
| 512 | `4L4W` | 50,854.3 | `-80.05%` | 1.45 / 4.99 / 1,994.24 / 1,995.66 | 51.27 / 7.01 | 6.81 | 16.6% / 16.3% | 1.0 |

Notice the `~2.0–2.34 s` `max_ms` appears even at **`C=16`** on every single Multi-Lane arm (versus `6.27 ms` on `1L1W`), confirming a fixed-cost rotation freeze rather than concurrency contention.

## Phase 4 — Stall & WAL Diagnostics (`bench` build, `C=1024`, `warmup=3s`, `measure=10s`, 1 Round)

| Layout | Arm | TPS | P50 / P99 / P99.9 / Max (ms) | `ops/sync` | `fsync/1k` | `rot_ev` | `adm_stop` (ms) | `flush_wait_state_lock` (ms / n) | `flush_build_sst` (ms / n) | `archive_total` (ms / n) | `SST` | `remW` | `brRet` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Dual | `1L1W` | 210,238.4 | 4.25 / 14.01 / 24.89 / 582.98 | 50.59 | 19.77 | 12 | 108.29 | 585.26 / 24 | 5,180.29 / 13 | 3,990.61 / 13 | 51 | 0 | 7,086 |
| Dual | `2L2W` | 50,567.0 | 2.94 / 8.41 / 2,208.91 / 2,210.70 | 21.20 | 47.16 | 0 | 0.00 | **1,873.99 / 5** | 737.19 / 2 | 1,167.30 / 7 | 3 | 6 | 0 |
| Dual | `4L2W` | 63,645.4 | 2.84 / 9.10 / 1,978.18 / 1,981.66 | 17.10 | 58.48 | 0 | 0.00 | **5,842.12 / 8** | 1,229.48 / 4 | 1,565.86 / 20 | 17 | 16 | 0 |
| Dual | `4L4W` | 53,450.2 | 3.07 / 1,971.85 / 2,121.36 / 2,123.12 | 11.36 | 88.02 | 0 | 0.00 | **2,076.87 / 7** | 951.56 / 4 | 1,549.95 / 19 | 4 | 12 | 0 |
| Single | `1L1W` | 205,961.1 | 4.24 / 15.19 / 28.64 / 420.23 | 53.17 | 18.81 | 11 | 108.09 | 445.99 / 23 | 5,174.05 / 12 | 4,240.50 / 12 | 50 | 0 | 5,238 |
| Single | `2L2W` | 50,321.9 | 2.94 / 17.09 / 2,316.99 / 2,319.58 | 23.34 | 42.84 | 0 | 0.00 | **5,026.65 / 5** | 749.94 / 2 | 1,083.29 / 6 | 3 | 3* | 0 |
| Single | `4L2W` | 54,367.8 | 2.82 / 10.67 / 2,151.25 / 2,152.59 | 17.70 | 56.50 | 0 | 0.00 | **4,009.07 / 6** | 977.35 / 3 | 1,289.71 / 16 | 3 | 8* | 0 |
| Single | `4L4W` | 46,981.4 | 3.13 / 9.31 / 2,229.98 / 2,234.31 | 11.91 | 84.00 | 0 | 0.00 | **1,984.24 / 6** | 883.00 / 3 | 1,361.40 / 16 | 3 | 8* | 0 |

## Root-Cause Analysis (Leading Suspect & Verified Code Facts)

1. **Primary Leading Suspect — Synchronous Full-WAL Sealing Under `state_lock` (`~2.0–2.27 s` Global Freeze):**
   - Single-lane `prepare_v8_pitr_seal_for_active_wal` (`kv-engine/src/lsm_storage.rs:29370`) consumes the background incremental seal state, completing 12 rotations in **`108.29 ms` total (`~9.0 ms/rot`)**.
   - Multi-lane `seal_rotate_v8_multi_lane_locked` (`kv-engine/src/lsm_storage.rs:10813–11680`) has **no background incremental sealing**. On every coordinated rotation it stops commit admission, acquires `state_lock` + `active_memtable_lock.write()`, and synchronously/sequentially reads, decodes, CRC32-verifies, and SHA-256 hashes all `256 MiB` of WAL across all lanes via `build_v8_seal_from_reader`, truncates/fsyncs every lane, installs `.seal` sidecars, persists two Manifest records, creates/installs empty successor images, and spawns new workers.
   - `rfs_flush_wait_state_lock` (`1.87–5.84 s` out of a 10 s run) measures **background flush-thread wait on `state_lock`**, not direct writer-stall duration. It provides strong indirect evidence pointing to `seal_rotate_v8_multi_lane_locked` as the leading suspect, but per-phase Multi-Lane rotation timing instrumentation is required to attribute exact stall duration across `stop admission + drain`, per-lane seal read/decode/verify/hash, `truncate/fsync`, Manifest persistence, and successor WAL creation + worker startup.
   - `pitr_barrier_retry_count = 0` on Multi-Lane because Multi-Lane waits inside `wait_for_active_multi_lane_rotation_async` on `MultiLaneRotationFlight` instead of surfacing a retryable barrier error to `write-perf`.
2. **Open Observation — Low SST Count & Retained Generations (`sst=3`, `remW=6/16`):**
   - Contrary to an earlier draft of this report, Multi-Lane memtables **do** store Lane 0's `reservation_owner` (`kv-engine/src/mem_table.rs:6222,6283`), and the accessor returns that owner (`kv-engine/src/mem_table.rs:6501–6504`). `should_proactively_flush_for_pitr_source_spool` (`kv-engine/src/lsm_storage.rs:25411–25420`) already queries the shared multi-lane `retained_resources` ledger via that owner (`kv-engine/src/wal/v7/admission.rs:457–458`).
   - The observed low SST count (`sst=3`) and retained WAL files (`remW=6` for 2L / `16` for 4L on Dual-SSD) therefore remain an open observation to verify alongside rotation phase instrumentation (e.g., whether `state_lock` starvation or actual flush/watermark conditions kept generations unflushed).
3. **Observability Gap:**
   - `seal_rotate_v8_multi_lane_locked` does not record `rotation_flush_stall` phase spans (`rfs_rotation_events = 0` and `adm_stop = 0.00 ms` across all Multi-Lane diagnostic runs).

## Measurement Caveats, Runner Bugs & Provenance

`runs.csv`, `run_z3_m2_prod_pipeline.py`, and `split_ssds.sh` are preserved verbatim to match the executed 2026-12-31 GCP run. The following bugs and caveats apply to the archived outputs and must be fixed before the next Z3 re-verification run:

1. **Invalid `archived_wal_count` / `archived_generations` in `runs.csv`:** `run_z3_m2_prod_pipeline.py:598` counted all non-`.tmp` files under `repo/wal/`, which stores **both** WAL (`prepared.wal_name`) and `.seal` (`prepared.seal_name`) objects (`kv-engine/src/pitr/archive.rs:389–398`), and computed `archived_generations = arch_wal_count // lanes`. Those columns therefore double-count WAL + `.seal` objects and have been omitted from the summary tables above. Phase 4 `archive_total` count (from `rfs_pitr_archive_total_count`) is exact. Future runners must separate WAL vs `.seal` objects and query the PITR catalog for complete archived generations.
2. **`single_ssd` odd-lane audit undercount:** `run_z3_m2_prod_pipeline.py:621` selected `lane0` for all lanes under `single_ssd`, whereas the engine still distributes lanes round-robin across `lane0` and `lane1` directories (`kv-engine/src/wal/v8/multi_lane.rs:158–167`, both residing on `ssd0`). This under-reported `remaining_active_wal_count` (`remW`) by 50% on `single_ssd` (`3/8` vs `6/16` exact on `dual_ssd`) and left odd-lane `placed_wal_st_devs` empty. Future runners must select `expected_dir` by lane parity (`lane_id % 2`) independently of SSD layout while keeping `expected_st_dev` layout-dependent.
3. **Telemetry interior-window vs full-window `tps` rate mismatch:** `run_z3_m2_prod_pipeline.py:860–864` computes `worker_cpu_us_per_op`, `tokio_cpu_us_per_op`, `other_cpu_us_per_op`, `agg_bytes_per_op`, `agg_iops_per_op`, and `device_wa` by dividing rates sampled over the interior telemetry window (`~9 s` for 10 s runs, `~5 s` for 6 s runs) by full-window `tps` (`10 s` / `6 s`). When periodic `~2 s` stalls fall unevenly across interior vs boundary intervals, these per-op ratios can be noticeably biased; treat them as approximate estimates rather than exact window-matched ratios. Future runners must align numerator and denominator over the exact same measurement interval.
4. **Archived `split_ssds.sh` Local SSD identity verification:** `split_ssds.sh` is preserved verbatim to match the executed GCP run (this Z3 VM had only the 50 GiB boot disk plus the two bundled Local NVMe SSDs verified via `lsblk`). Future runners must resolve and verify both Local SSDs by trusted device identity (e.g., `/dev/disk/by-id/google-local-nvme-ssd-*`) before any destructive `wipefs` / `mkfs.ext4` call rather than relying only on non-root NVMe names and a count of two.

## Recommended Next Steps

1. **Archive This Baseline Report (PR #981):** Keep production defaults frozen (`1L1W`, H4 disabled) with corrected caveats, framing, and exact paired statistics.
2. **Add Multi-Lane Rotation Phase Timing Instrumentation (next PR):** Instrument `seal_rotate_v8_multi_lane_locked` (`stop admission + drain`, per-lane seal read/decode/verify/hash, `truncate/fsync`, Manifest persist, successor WAL creation + worker startup) and investigate what drives the observed `sst=3` / retained-generation behavior.
3. **Multi-Lane Background Incremental Sealing (following PR):** If synchronous sealing is confirmed dominant, implement per-lane background incremental sealing (reusing single-lane `V8IncrementalSeal`) and shorten the `state_lock` critical section.
4. **Z3 Re-Verification (verification PR):** Re-run this full-production-pipeline matrix with a fixed runner (WAL vs `.seal` separation + PITR catalog archived-generation query, lane-parity `audit_storage` on `single_ssd`, aligned telemetry/operation intervals, and `/dev/disk/by-id/google-local-nvme-ssd-*` validation in `split_ssds.sh`) before revisiting production defaults.
