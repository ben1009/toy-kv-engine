# RFC 040 Follow-Up: Client Saturation (`C128`–`C2048`) and Single-SSD Headroom Attribution (GCP Z3)

## Summary

Following the closure of RFC 040 (`main` at `92e7c9232e29d7c89ce4a85c23ee0aa9e46c8805`), this report measures the **frozen zero-env production defaults** (`NativeAsync`, `WorkerLocal`, `Short`, `EventDriven` 5 µs retry, `W=512`, `P=4`, `PointOnlyLookahead`, `writev=16`, `drain_cap=Some(0)`, Deferred Placement + 4 KiB Page Packing + GF(2) CRC32 Delta) with **zero production engine code changes**:

1. **Suite 4 (Pure-WAL, 1 GiB single segment, 0 rotations/flushes, 30 formal + 6 diag)**:
   - Peak single-SSD throughput is reached at **`C512`**: **`299,995.0 TPS`** (`256B`, `1,084.2 B/op`, `P99=3.22 ms`) and **`269,676.6 TPS`** (`1 KiB`, `3,030.8 B/op`, `P99=3.11 ms`).
   - Above `W=512`, throughput **drops sharply**: `C2048` falls **`-31.2%`** (`256B`) and **`-27.2%`** (`1 KiB`) relative to `C512`.
   - **Two bottlenecks are now cleanly separated**:
     - **`wal-io-worker` single-core ceiling (`88.8%–93.8%` CPU)** and **`tokio-rt-worker` saturation (`683.9%–692.5%` across 8 threads, max `86.8%–88.7%` per thread)** at `C512`.
     - **Credit-gate queueing and window-occupancy collapse above `W=512`**: at `C1024`/`C2048`, `native_credit_wait` explodes from **`0.24 µs` → `1,192.58 µs` → `7,114.76 µs`**, window occupancy falls (`occ_mean` `260.89 → 74.76` for `1 KiB` and `103.99 → 58.66` for `256B`), `avg_group_size` shrinks (`68.13 → 27.93` and `41.82 → 22.81`), and `sync_count` nearly doubles (`3,767 → 6,762`). This points to **Admission/Credit scheduling efficiency and single-core `wal-io-worker` saturation**; current evidence does not isolate FIFO itself as the sole root cause.
   - Throughout the entire curve, the NVMe SSD is heavily under-utilized (**`device_avg_qd = 0.44–0.76`**, **`245.5–604.6 MiB/s`**).
2. **Suite 1 (10-second sustained steady-state with `512 MiB` PITR rotation + flush, 30 formal + 6 diag)**:
   - Under continuous 10s writes with `512 MiB` segment rotation and flush enabled, sustained TPS drops to **`30K–76K TPS`**, with **~`5.8 s` P99.9 spikes** at `c1024_256b`, `c512_1k`, and `c1024_1k` (`wal_io_stable: false` on diagnostic sample `02-diag-c512_1k`).
3. **Suite 3 (`fio-3.36` raw single-SSD headroom, 30 runs)**:
   - `4 KiB` async `QD=16`: **`367,487.5 IOPS`** (`1,435.51 MiB/s`, `clat_mean=40.98 µs`).
   - `4 KiB` + `fdatasync` `QD=16`: **`239,544.1 IOPS`** (`935.73 MiB/s`, `clat_mean=39.35 µs`, `sync=23.56 µs`).
   - `16 KiB` + `fdatasync` `QD=16..128`: **`163,846.8 IOPS`** (`2,560.49 MiB/s`, `sync=27.76–70.31 µs`).
   - `64 KiB` + `fdatasync` `QD=4..128`: **`40,961.6 IOPS`** (`2,560.36 MiB/s`, `sync=10.42–13.93 µs`).

---

## Environment and Provenance

- **Host**: GCP `z3-highmem-16-highlssd` (16 vCPUs, Intel Sapphire Rapids), Linux, **single NVMe SSD** (`/dev/nvme1n1`, `ext4`, `rw,noatime`).
- **Source commit**: `92e7c9232e29d7c89ce4a85c23ee0aa9e46c8805`.
- **Benchmark-only patch**: `scripts/write-perf-steady-duration.patch` (adds explicit timed steady-state measurement for `wal_async_point` in `kv-engine/src/bin/write-perf.rs` only; SHA-256 `34b9d6c8979879942e9f2256fb13c06030560c296b7d02c4afde4a0021f1cffe`). Suite 4 additionally bumped `max_segment_bytes` in `write-perf.rs` from `512 MiB` to `1024 MiB` so each 1s run stayed in a single segment with zero rotations.
- **Configuration**: Zero `TOYKV_*` environment variables on all formal and diagnostic runs; `--pitr-format v8 --wal --pitr --wal-io-mode parallel --compaction none --tokio-threads 8 --latency-sample-every 10`. Every formal run verified `v8_header_flags == 1`.
- **Verified archives (retained locally)**:
  - Suites 1–3 (`rfc040-sat-ssd-z3-results.tar.gz`): `sha256sum = 4b6208f1f83ab9720610ce8fcdd187cb0a724072e0e16fa88a69d57993056f12` (`30 formal + 6 diag + 30 fio`, `complete: true`, `failed: false`).
  - Suite 4 (`rfc040-sat-pure-wal-z3-results.tar.gz`): `sha256sum = 10cfa4784142ec73dd7b8bf15c5cd158cba29897135a8ff76618603fa637bf74` (`30 formal + 6 diag`, `complete: true`, `failed: false`).
- **GCP cleanup verification**: All 5 temporary Terraform resources destroyed (`Destroy complete! Resources: 5 destroyed.`), and all 6 `gcloud ... list` checks (`instances`, `disks`, `firewall-rules`, `networks`, `subnets`, `routes`) returned `[]`.

---

## Suite 4: Pure-WAL Client Saturation (`1 GiB` Single Segment, 3-Rep Means)

Measured with `--target-sst-size 2147483648 --memtable-limit 8 --warmup-secs 0 --measurement-secs 1` and direct `os.sched_setaffinity(0, 0..16)` in `preexec_fn`. Full per-run data: `pure-wal/formal_runs.csv`.

| Cell | TPS | P50 µs | P99 µs | P99.9 µs | B/op | CPU µs/put | vCPUs | QD | BW MiB/s | Peak RSS MiB* |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `c128_256b` | 241,845.9 | 510.2 | 1,067.3 | 1,275.5 | 1,550.0 | 28.04 | 6.78 | 0.62 | 292.2 | N/A |
| `c256_256b` | 281,927.7 | 878.7 | 1,748.2 | 2,066.8 | 1,201.2 | 26.51 | 7.48 | 0.48 | 258.2 | N/A |
| `c512_256b` | **299,995.0** | 1,677.8 | 3,219.5 | 3,868.3 | **1,084.2** | **25.57** | **7.67** | 0.44 | 245.5 | N/A |
| `c1024_256b` | 247,831.2 | 4,184.6 | 6,900.8 | 8,968.2 | 1,552.0 | 29.31 | 7.26 | 0.67 | 298.7 | N/A |
| `c2048_256b` | 206,384.1 | 9,799.9 | 12,662.5 | 13,813.2 | 1,920.0 | 33.71 | 6.96 | 0.76 | 312.4 | N/A |
| `c128_1k` | 211,058.4 | 574.0 | 1,219.9 | 1,378.3 | 3,461.1 | 30.45 | 6.43 | 0.69 | 576.0 | N/A |
| `c256_1k` | 244,782.8 | 1,038.8 | 1,901.0 | 2,244.9 | 3,216.0 | 29.58 | 7.24 | 0.60 | 604.6 | N/A |
| `c512_1k` | **269,676.6** | 1,889.4 | 3,111.1 | 3,657.4 | **3,030.8** | **28.09** | **7.58** | 0.47 | 604.0 | N/A |
| `c1024_1k` | 230,847.0 | 4,520.6 | 6,974.2 | 8,135.4 | 3,262.2 | 32.10 | 7.41 | 0.60 | 576.1 | N/A |
| `c2048_1k` | 196,261.5 | 10,277.1 | 13,368.9 | 14,585.2 | 3,485.8 | 36.20 | 7.10 | 0.68 | 534.0 | N/A |

\* **Peak RSS omitted in Suite 4**: the initial runner used `resource.getrusage(RUSAGE_CHILDREN)` (cumulative high-water mark across child processes, pinned at `850.59 MiB` from the prior `cargo build`). `peak_rss_mib` is cleared in `pure-wal/formal_runs.csv`, `pure-wal/diag_runs.csv`, and `pure-wal/summary.json`, and `scripts/run_pure_wal_sat_z3.py` is now fixed to use `os.wait4(proc.pid, 0)`.

### Diagnostic Attribution (`--features bench`, `/proc/<pid>/task` `dt ≈ 0.59s`)

Full data: `pure-wal/diag_runs.csv`. All 6 diagnostic runs reported `wal_io_stable: true`. `tokio_worker_cpu_sum_pct` and `tokio_worker_cpu_max_pct` were recomputed from raw `run-metadata.json` (`thread_stats.by_comm["tokio-rt-worker"]` and `thread_stats.top_threads`) after fixing the 15-char Linux thread-name prefix match (`tokio-rt-worker` vs `tokio-runtime-w`), and `worker_data_sqes_submitted` / `worker_fsync_sqe_count` were recomputed from `wal_io_end - wal_io_start` using the exact emitted counter names in both runner scripts.

| Run | TPS | `wal-io-worker` | `tokio-rt-worker` sum (max/thread) | Extent thread | Avg Group | Occ Mean (`W=512`) | Credit Wait µs | Prep Wait µs | `fdatasync` µs | Syncs | Data SQEs | Fsync SQEs | `wal_bpo` | SQE Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `c128_1k` | 195,598 | **88.80%** | 565.24% (71.72%) | 6.83% | 30.42 | 75.53 | 0.24 | 78.28 | 46.00 | 6,440 | 18,517 | 6,440 | 1,513.2 | 12 |
| `c512_1k` | 255,647 | **90.16%** | **683.89% (86.76%)** | 6.80% | **68.13** | **260.89** | 0.24 | 582.80 | 86.84 | **3,767** | **9,264** | **3,767** | **1,409.5** | 7 |
| `c1024_1k` | 203,960 | **91.90%** | 650.12% (85.09%) | 6.81% | 36.43 | 107.48 | **1,192.58** | 1,176.63 | 50.61 | 5,643 | 15,573 | 5,641 | 1,470.4 | 21 |
| `c2048_1k` | 185,683 | **91.75%** | 626.94% (79.85%) | 5.10% | 27.93 | 74.76 | **7,114.76** | 1,138.85 | 40.54 | 6,762 | 20,298 | 6,755 | 1,525.6 | 10 |
| `c512_256b` | 273,722 | **93.81%** | **692.47% (88.69%)** | 1.71% | **41.82** | **103.99** | 0.21 | 802.23 | 37.35 | **6,571** | **16,053** | **6,571** | **479.2** | 8 |
| `c2048_256b` | 184,568 | **90.37%** | 608.72% (76.73%) | 1.71% | 22.81 | 58.66 | **6,997.02** | 972.65 | 27.08 | 8,215 | 26,828 | 8,204 | 707.5 | 12 |

**Key diagnostic insight**:
- At `C512`, `wal-io-worker` is already at **`90.2%–93.8%` of a single core** and the 8 Tokio runtime threads average **`85.5%–86.6%` CPU each** (max single thread **`86.8%–88.7%`**).
- When client concurrency exceeds `W=512`, credit wait jumps **`0.24 µs → 1.19 ms → 7.11 ms`**. Because each put spends milliseconds waiting for a credit and preparation permit before entering the active window, average window occupancy **collapses** (`260.89 → 74.76` for `1 KiB`), shrinking group commit size (`68.13 → 27.93`), increasing `fdatasync` calls (`3,767 → 6,762`), keeping `wal-io-worker` pinned at **`90–92%`**, and pushing TPS down **`27%–31%`**. This points to **Admission/Credit scheduling efficiency and single-core `wal-io-worker` saturation**, though current data does not isolate FIFO itself as the sole root cause.

---

## Suite 1: 10-Second Sustained Steady-State (`512 MiB` PITR Rotation + Flush)

Measured with `--target-sst-size 536870912 --memtable-limit 8 --warmup-secs 2 --measurement-secs 10`. Full data: `sustained-10s/formal_runs.csv`.

| Cell | TPS | P50 µs | P99 µs | P99.9 µs | B/op | vCPUs | QD | BW MiB/s | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `c128_256b` | 61,892.7 | 502.9 | 1,129.8 | 1,366.2 | 3,693.6 | 2.71 | 4.46 | 149.0 | 2,714.2 |
| `c256_256b` | 72,388.8 | 915.0 | 1,830.4 | 2,248.8 | 2,931.7 | 2.99 | 3.20 | 138.6 | 2,915.0 |
| `c512_256b` | 76,238.4 | 1,747.4 | 3,254.0 | 10,710.6 | 2,704.1 | 3.16 | 2.40 | 135.0 | 2,753.5 |
| `c1024_256b` | 63,261.5 | 4,125.5 | 6,351.4 | **5,784,097.9** | 3,605.5 | 3.20 | 4.16 | 148.4 | 2,198.5 |
| `c2048_256b` | 54,362.5 | 9,725.2 | 12,648.2 | **3,387,578.1** | 4,614.3 | 3.09 | 5.04 | 160.4 | 2,759.6 |
| `c128_1k` | 30,005.0 | 596.7 | 1,264.1 | 1,465.1 | 10,452.2 | 2.02 | 2.19 | 193.0 | 1,546.0 |
| `c256_1k` | 32,493.3 | 1,073.1 | 2,016.1 | 2,526.0 | 9,757.3 | 2.21 | 2.23 | 193.5 | 1,615.6 |
| `c512_1k` | 35,239.1 | 1,888.3 | 3,140.0 | **5,839,215.8** | 9,129.6 | 2.49 | 1.97 | 194.5 | 1,711.5 |
| `c1024_1k` | 32,202.3 | 4,567.6 | 6,843.9 | **5,828,428.4** | 9,738.5 | 2.90 | 1.93 | 191.8 | 1,729.7 |
| `c2048_1k` | 30,499.1 | 10,037.6 | 12,695.1 | 13,974.0 | 10,258.8 | 2.88 | 2.64 | 191.7 | 1,923.9 |

### Suite 1 Diagnostic Summary (`sustained-10s/diag_runs.csv`, recomputed from raw `result.json` & `run-metadata.json`)

All 6 runs report `wal_io_stable: false` (segment rotation occurred during the run), so `wal_io_end - wal_io_start` worker deltas are intentionally left blank. Notably, `raw_by_comm["tokio-rt-worker"]` shows one thread pinned at `91.3%–99.4%` alongside 8 threads at `20%–36%`.

| Run | TPS | Avg Group | Credit Wait µs | Prep Wait µs | `fdatasync` µs | Syncs | `wal_bpo` | `tokio-rt-worker` sum (max/thread) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `01-diag-c128_1k` | 51,154 | 29.91 | 0.22 | 84.63 | 46.14 | 27,966 | 2,480.8 | 251.3% (91.3%) |
| `02-diag-c512_1k` | 63,956 | 66.39 | 0.20 | 526.34 | 85.77 | 15,144 | 2,214.3 | 320.1% (91.7%) |
| `03-diag-c1024_1k` | 55,068 | 38.42 | 794.45 | 1,084.73 | 53.07 | 23,251 | 2,364.5 | 379.5% (92.3%) |
| `04-diag-c2048_1k` | 50,229 | 28.62 | 6,201.44 | 1,492.06 | 41.61 | 29,006 | 2,481.8 | 367.7% (91.3%) |
| `05-diag-c512_256b` | 72,519 | 36.85 | 0.23 | 844.87 | 32.63 | 47,481 | 735.5 | 275.0% (95.8%) |
| `06-diag-c2048_256b` | 52,497 | 21.04 | 6,840.80 | 1,344.11 | 26.00 | 51,685 | 1,203.6 | 374.5% (99.4%) |

Notes:
- **Worker CPU sampling**: In Suite 1 (`sustained-10s/diag_runs.csv`), `wal_io_worker_cpu_pct` was `0.0%` because `taskset` `execve`s in place and the sampled `wal-io-worker` thread had been rotated/replaced across segment rotations (not because `taskset` wrapped `write-perf`).
- **Measurement-window accounting**: `measure_elapsed_ms` ranged from **`10,233.9 ms` to `16,906.6 ms`** (15/30 runs exceeded 12 s, including all `256B` runs) because `write-perf`'s timed mode includes post-deadline in-flight task drain in `measure_elapsed_ms`. Future sustained-stall attribution runs should record the fixed 10 s measurement window and post-deadline drain duration separately to avoid conflating steady-state throughput with stall recovery time.
- **Device BW/QD window**: `/proc/diskstats` deltas span the full process lifetime (startup, warmup, measurement, and teardown), so `device_nvme_mib_per_s` and `device_avg_qd` are whole-process averages rather than strictly measurement-window averages.
- **Warmup inclusion & historical patch**: In Suite 1, `reset_write_profile()` ran before the 2 s warmup, so `wal_pipeline` counters and wait distributions include warmup. `scripts/write-perf-steady-duration.patch` is retained verbatim for reproducibility of this experiment (SHA-256 `34b9d6c8979879942e9f2256fb13c06030560c296b7d02c4afde4a0021f1cffe`); its known harness limitations (unupdated test `HarnessConfig` struct literals, unconditional 512 MiB PITR override scope, and warmup inclusion in `wal_pipeline`) will be addressed in a clean harness for the Rotation/Flush Stall Attribution stage.

---

## Suite 3: Single-SSD Headroom (`fio-3.36`, `O_DIRECT`, `io_uring`)

Full 30-run table: `sustained-10s/fio_runs.csv`. Key saturation points:

| Block Size | Mode | `iodepth` | IOPS | BW MiB/s | `clat` Mean µs | `sync` Mean µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `4k` | `async` | 1 | 33,154.4 | 129.51 | 27.28 | — |
| `4k` | `async` | 16 | **367,487.5** | **1,435.51** | 40.98 | — |
| `4k` | `fdatasync` | 1 | 31,465.3 | 122.91 | 20.03 | 8.35 |
| `4k` | `fdatasync` | 16 | **239,544.1** | **935.73** | 39.35 | 23.56 |
| `4k` | `fdatasync` | 64 | 227,752.6 | 889.68 | 145.87 | 131.02 |
| `16k` | `async` | 16 | 163,846.2 | 2,560.15 | 94.00 | — |
| `16k` | `fdatasync` | 16 | **163,844.4** | **2,560.10** | 65.01 | 27.76 |
| `16k` | `fdatasync` | 64 | **163,846.8** | **2,560.30** | 315.74 | 70.31 |
| `64k` | `fdatasync` | 4 | **40,961.6** | **2,560.13** | 81.17 | 10.42 |
| `64k` | `fdatasync` | 16 | 40,960.2 | 2,560.21 | 370.21 | 13.93 |

---

## Implications and Recommended Next Steps

1. **The single SSD is NOT the bottleneck**: for `4 KiB` writes, raw `fio` peaks at **`1,435.51 MiB/s` / `367,487.5 IOPS` (async, `QD=16`)** and **`935.73 MiB/s` / `239,544.1 IOPS` (`fdatasync`, `QD=16`)**; the **`2,560 MiB/s`** figure is the `16 KiB` / `64 KiB` larger-block ceiling. In Suite 4, `wal` writes reach `245.5–604.6 MiB/s` at `QD=0.44–0.76` (whole-process average). Note that `fio` uses a different durability protocol than V8 WAL, so the bandwidth ratio does not translate linearly to a TPS multiplier.
2. **Rotation / Flush stall attribution (highest priority)**:
   - Under continuous writes beyond 1 segment, `512 MiB` PITR rotation + flush collapses throughput from `300K → 76.2K TPS` (`-74.6%`, `256B`) and `269.7K → 35.2K TPS` (`-86.9%`, `1 KiB`), with **`~5.8 s` P99.9 stalls**. Break down Seal, Rotation, Flush, PITR barrier, and Admission retry durations to locate the exact source of the multi-second stalls.
3. **Fix sustained throughput and multi-second tail latency** based on the attribution results.
4. **Optimize Admission/Credit scheduling and `wal-io-worker` single-core hotspots**:
   - Reduce `wal-io-worker` per-ticket CPU (currently `90.2%–93.8%` of 1 core at `C512`) and investigate credit-gate window-occupancy collapse when `concurrency > W`.
   - On the producer side, `tokio-rt-worker` uses `684%–692%` across 8 threads (max `86.8%–88.7%` per thread) at `C512`.
5. **Only after (1)–(4), consider raising `W` or sharding WAL workers** — increasing client concurrency alone currently reduces throughput above `C512`.
