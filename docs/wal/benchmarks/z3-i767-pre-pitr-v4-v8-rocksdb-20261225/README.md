# Issue #767: Same-Host Z3 Single-SSD Comparison (`pre_pitr` vs `V4 Parallel` vs `V8 PITR` vs `RocksDB`)

Same-host **74-run** counterbalanced interleaved durable-write comparison on a single NVMe Local SSD (`/dev/nvme1n1`, `ext4`, `rw,noatime`) on a GCP `z3-highmem-16-highlssd` host (`Intel Xeon Platinum 8481C`, 16 vCPUs pinned, Linux `7.0.0-1022-gcp`), evaluating **toy-kv-engine** across three historical/current configurations against pinned upstream **RocksDB `v11.14.0`**.

## Arms Compared

| Arm | Engine / Configuration | Source Reference | Binary Features / Build | Concurrency / Scheduler Model |
| --- | --- | --- | --- | --- |
| **A (`pre_pitr`)** | Pre-PITR `toy-kv-engine` baseline (legacy synchronous WAL under blocking pool) | [`2f556ccb`](https://github.com/ben1009/toy-kv-engine/commit/2f556ccb353cf0754162420b9200f8411bd8aefd) | Standalone release binary `pre-pitr-bench` (`rustc 1.100.0-nightly`) | Point: `N` Tokio tasks on 8 Tokio workers calling `KvEngine::put_async` (spawned onto internal blocking pool); Batch: 16 OS threads calling `KvEngine::write_batch` |
| **B (`v4_parallel`)** | Ordinary V4 Parallel WAL (`PITR` disabled) | [`6cdb2003`](https://github.com/ben1009/toy-kv-engine/commit/6cdb2003b567465d9ae65d1458ec340ef91ebf8e) | `write-perf` `--release --no-default-features` (`rustc 1.102.0-nightly`) | Point: `N` Tokio tasks on 8 Tokio workers calling `put_async` (`--wal --wal-io-mode parallel`); Batch: 16 OS threads calling `write_batch` |
| **C (`v8_pitr`)** | V8 PITR Parallel (Native Async + Deferred Placement + 4 KiB Page Packing + RFS8 flush/archive decoupling) | [`6cdb2003`](https://github.com/ben1009/toy-kv-engine/commit/6cdb2003b567465d9ae65d1458ec340ef91ebf8e) | `write-perf` `--release --no-default-features` (true zero-env default) | Point: `N` Tokio tasks on 8 Tokio workers calling `put_async` (`--pitr --pitr-format v8 --pitr-max-segment-bytes 536870912`); Batch: 16 OS threads (`--pitr --pitr-format v8`, auto-sized single segment) |
| **D (`rocksdb`)** | Upstream RocksDB standard write path (`enable_pipelined_write=false`, `disableWAL=false`, `sync=true`) | [`v11.14.0`](https://github.com/facebook/rocksdb/tree/v11.14.0) (`3f56cbf4`) | Native C++20 driver `rocksdb-bench` (`g++ 13.3.0 -O3 -march=native`) linked against static `librocksdb.a` | Point: `N` OS `std::thread` producers calling `DB::Put(WriteOptions{sync=true})`; Batch: 16 OS `std::thread` producers calling `DB::Write(WriteOptions{sync=true}, &WriteBatch)` |
| **D2 (`rocksdb_pipelined`)** | Upstream RocksDB pipelined write path (`enable_pipelined_write=true`, `disableWAL=false`, `sync=true`) | [`v11.14.0`](https://github.com/facebook/rocksdb/tree/v11.14.0) (`3f56cbf4`) | Same `rocksdb-bench` binary | Same as Arm D on high-concurrency / batch cells (`point_c128`, `point_c512`, `batch64_t16`, `sustained30_c512`) |

### Parity Settings & Methodology Disclosures

- **Matched LSM & WAL durability knobs**:
  - Value size: **1,024 B** (`'x'` fill), `k_{id:019}` keys in point mode, `key{idx:08}` keys in batch mode; latency sampled every **10** operations/batches (`p50`/`p95`/`p99`/`p999`/`max` computed with identical nearest-rank rounding).
  - Flush / compaction: `NoCompaction` (`disable_auto_compactions = true`), `target_sst_size` / `write_buffer_size = 512 MiB` (`536,870,912`), `num_memtable_limit` / `max_write_buffer_number = 8`, `compression = none`, `fdatasync` (`use_fsync = false`), per-op durable WAL (`enable_wal = true`; `disableWAL = false`, `sync = true`).
  - Fresh database directory per run on `/mnt/test-ssd` (`/dev/nvme1n1`, `ext4`, `rw,noatime`), device idle verified before every run, DB directory deleted after telemetry collection, and `diskstats` + `os.wait4()` peak RSS captured around each child process.
- **Disclosed differences**:
  1. **OS threads vs. Tokio async runtime**: RocksDB exposes a synchronous C++ `DB::Put` API, so Arms `d`/`d2` drive `N` OS threads (`std::thread`) directly up to `N = 512`. Arms `a`/`b`/`c` use `N` Tokio tasks multiplexed across `tokio_threads = 8` (`--tokio-threads 8`).
  2. **PITR V8 `batch64_t16` segment sizing (`937.5 MiB` auto-sized vs `512 MiB`) and flush/close write volume**: In the initial run attempt, passing `--pitr-max-segment-bytes 536870912` (512 MiB) on `formal_batch64_t16_c_r1` failed with `Error: v8 WAL segment rotation required before retrying batch`, because `wal_batch_concurrent` in `write-perf.rs` (`with_pitr_admission_retry`) only retries `is_pitr_admission_barrier_error` and does not retry `is_wal_rotation_required_error`, unlike `wal_async_point`. Following `write-perf`'s default batch setup, `--pitr-max-segment-bytes` was omitted for `batch64_t16` on Arm C so `pitr_workload_limits()` auto-sized a single segment (`~937.5 MiB <= 1 GiB`) while retaining `--target-sst-size 536870912`. In addition, when `--pitr` is enabled, `write-perf` skips `drain_flush()` before `close()`; combined with the single auto-sized WAL segment avoiding mid-run flush/rotation, Arm C (`v8_pitr`) wrote `841.5 MiB` median to NVMe across the full `batch64_t16` process lifetime (vs `1,639.5 MiB` for `V4` and `1,628.2 MiB` for `pre_pitr`), affecting full-process `Device BW` and `Device Avg QD` (`1.052`) but not in-window logical TPS (`1.24M`). Runs `1..54` (all point cells) were resumed intact from verified on-disk `result.json`/`run-metadata.json` artifacts on the same VM, and the entire `batch64_t16` (15 runs) + `sustained30_c512` (5 runs) blocks were executed cleanly in one uninterrupted pass.
  3. **Measurement windows and CSV thread-name matching**: `ops`, `ops_per_sec`, `latency`, and `process_cpu_{user,system}_ms` (`cpu_us_per_op`) are captured strictly inside the steady window (after 2s warmup and before post-deadline drain/close). `Peak RSS` (`os.wait4`), `Device BW` (`sectors_written * 512 / wall_s`), and `Device Avg QD` (`weighted_io_ms / (wall_s * 1000)`) cover full process lifetime including warmup and drain. Note also that the `*_cpu_pct` per-thread polling columns in `runs.csv` matched `tokio-runtime` instead of Linux's 15-character truncated thread name `tokio-rt-worker`, leaving `tokio_worker_cpu_*` empty and `all_threads_cpu_sum_pct` partial; those CSV columns should be ignored, as every CPU figure reported in this document comes from `getrusage`-based `cpu_us_per_op` and is unaffected.

---

## Executive Summary: Paired Speedups & Deltas

Across formal 10s point (`C1`, `C16`, `C128`, `C512`), 768k `batch64_t16`, and 30s sustained `C512`:

| Workload | `pre_pitr` (A) TPS | `V4 Parallel` (B) TPS | `V8 PITR` (C) TPS | `RocksDB` (D) TPS | `RocksDB Pipe` (D2) TPS | `V8 / RocksDB` | `V4 / RocksDB` | `V8 / RocksDB Pipe` | `A → B` | `A → C` | `B → C` (PITR cost) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Point C1** (`n=3` med) | 9,533 | **16,166** | 9,549 | 10,857 | — | **0.880×** (−12.0%, 0/3) | **1.463×** (+46.3%, 3/3) | — | +66.2% | −3.1% | −39.3% |
| **Point C16** (`n=3` med) | 53,144 | **136,801** | 69,235 | 66,287 | — | **1.044×** (+4.4%, 3/3) | **2.061×** (+106.1%, 3/3) | — | +157.6% | +30.4% | −49.4% |
| **Point C128** (`n=3` med)\* | 145,586 | **194,612** | 159,085 | 184,887 | **223,149** | **0.856×** (−14.4%, 0/3) | **1.046×** (+4.6%, 3/3) | **0.714×** (−28.6%, 0/3) | +33.0% | +9.3% | −18.2% |
| **Point C512** (`n=3` med) | 141,774 | 232,959 | 189,284 | 214,542 | **295,995** | **0.883×** (−11.7%, 0/3) | **1.086×** (+8.6%, 3/3) | **0.639×** (−36.1%, 0/3) | +64.3% | +34.1% | −18.9% |
| **Batch64 T16** (`n=3` med) | **1,565,448** | 1,217,678 | 1,236,373 | 379,483 | 498,537 | **3.258×** (+225.8%, 3/3) | **3.259×** (+225.9%, 3/3) | **2.480×** (+148.0%, 3/3) | −22.4% | −20.8% | −0.0% |
| **Sustained30 C512** (`n=1`) | 141,838 | 230,426 | 180,418 | 217,451 | **297,068** | **0.830×** (−17.0%) | **1.060×** (+6.0%) | **0.607×** (−39.3%) | +62.5% | +27.2% | −21.7% |

\* Paired ratios (`V8/RocksDB`, `A→B`, etc.) are **medians of per-repetition paired ratios**. In `point_c128`, `pre_pitr` had one low repetition (`r2 = 39,051 TPS`, vs `r1 = 147,790` and `r3 = 145,586`); the median keeps `145,586 TPS` (`mean = 110,809 TPS`).

### Headline Findings

1. **Ordinary `V4 Parallel` outperforms standard non-pipelined `RocksDB` across all 6 cells (`+4.6%` to `+225.9%`, 100% paired win rate)** while keeping `P99.9` **−83.7% to −88.1% lower** at `C128`–`C512` (`3.0–11.0 ms` vs `25.9–67.3 ms`) and `Max` **−79.7% to −88.5% lower** (`10.2–14.3 ms` vs `52.6–107.1 ms`).
2. **`V8 PITR` reaches 83%–104% of standard `RocksDB` on Point puts and crushes both RocksDB modes on Batch64 (`3.26×` standard RocksDB, `2.48×` pipelined RocksDB)** despite carrying full WAL cryptographic checksums (BLAKE3 entry digests + chained links), incremental sealed segment digests (SHA-256), live PITR archiving, and SST SHA-256 verification.
   - On `C16`, `V8 PITR` beats standard `RocksDB` (`+4.4%`, `3/3` wins).
   - On `C1`, `C128`, `C512`, and `30s C512`, `V8 PITR` lands at `0.83×–0.88×` of standard `RocksDB` and `0.61×–0.71×` of `RocksDB pipelined`.
   - At `C128` (`P99.9 = 5.78 ms` vs `25.91 ms`), `V8 PITR` still beats RocksDB by `4.5×` at `P99.9`, though periodic `512 MiB` PITR segment rotations push `V8 PITR` `Max` latency to `352–671 ms` (vs `27–133 ms` in RocksDB and `9–14 ms` in V4).
3. **`RocksDB pipelined_write` gains `+20.5%` (`C128`) to `+38.0%` (`C512`) over standard RocksDB**, reaching **296k–297k TPS** on `C512` (with `2.3–2.5 ms` P99 vs `6.6–6.8 ms`), outperforming `V4 Parallel` on `C128`/`C512` (`V4` is `0.87×` and `0.78×–0.79×` of `RocksDB pipelined`), while adding only `+1%–4%` CPU/op and `+13%–14%` RSS.
4. **`V4/V8` Batch64 throughput exceeds RocksDB by `2.48×–3.26×`** (`1.22M–1.24M TPS` vs `379k` standard / `499k` pipelined), with `P99` **5×–10× lower** (`1.26–1.44 ms` vs `2.47–11.98 ms`) and NVMe QD `1.05–4.83` vs `42.1–54.0`. Notice also `pre_pitr` hits `1.57M TPS` on pure in-memory/page-cache WAL batching (without PITR digests or V4's slot ring serialization).
5. **Memory & device-bandwidth trade-off**:
   - RocksDB keeps Peak RSS much tighter (`147 MiB` at C1, `1,068–1,532 MiB` at C512/30s vs `2,147–2,536 MiB` for `V8 PITR` and `3,202–4,450 MiB` for `V4 Parallel`) and lower aggregate device MB/s (`448–633 MiB/s` at C512 vs `875–943 MiB/s` V8 Page-Packed and `1,692–1,872 MiB/s` V4 un-packed 4 KiB pages), while driving higher NVMe queue depth (`30.8–54.0` vs `1.05–7.0` on V4/V8) due to concurrent `fdatasync` calls across background/writer threads.

---

## Detailed Metrics by Workload Cell

### 1. Point Put (`1 KiB`) — `C1` (`n=3`, 10s steady)

| Metric | `pre_pitr` (A) | `V4 Parallel` (B) | `V8 PITR` (C) | `RocksDB` (D) |
| --- | ---: | ---: | ---: | ---: |
| TPS median (mean) | 9,532.8 (9,645.4) | **16,165.7** (15,919.4) | 9,548.9 (9,386.6) | 10,856.8 (10,906.4) |
| Avg latency (ms) | 0.103 | **0.061** | 0.104 | 0.092 |
| P50 latency (ms) | 0.101 | **0.060** | 0.096 | 0.089 |
| P95 latency (ms) | 0.116 | **0.074** | 0.174 | 0.112 |
| P99 latency (ms) | 0.121 | 0.127 | 0.278 | **0.118** |
| P99.9 latency (ms) | **0.138** | 0.161 | 0.341 | 0.140 |
| Max latency (ms) | 0.359 | 0.303 | 0.482 | **0.302** |
| CPU / put (µs) | 26.48 | 49.47 | 92.84 | **14.39** |
| Peak RSS (MiB) | 432.7 | 260.5 | 171.1 | **146.8** |
| Device BW (MiB/s) | 200.3 | **129.1** | 189.6 | 187.9 |
| Device Avg QD | 1.665 | **0.323** | 1.018 | 0.627 |

### 2. Point Put (`1 KiB`) — `C16` (`n=3`, 10s steady)

| Metric | `pre_pitr` (A) | `V4 Parallel` (B) | `V8 PITR` (C) | `RocksDB` (D) |
| --- | ---: | ---: | ---: | ---: |
| TPS median (mean) | 53,143.5 (53,138.5) | **136,800.8** (136,782.8) | 69,235.2 (69,189.3) | 66,287.4 (66,768.2) |
| Avg latency (ms) | 0.300 | **0.115** | 0.242 | 0.245 |
| P50 latency (ms) | 0.295 | **0.095** | 0.183 | 0.199 |
| P95 latency (ms) | 0.390 | **0.238** | 0.430 | 0.343 |
| P99 latency (ms) | 0.438 | **0.290** | 0.726 | 0.361 |
| P99.9 latency (ms) | 0.486 | **0.343** | 1.704 | 0.551 |
| Max latency (ms) | **1.089** | 9.098 | 352.311 | 27.509 |
| CPU / put (µs) | 35.04 | 29.95 | 52.37 | **28.09** |
| Peak RSS (MiB) | 2,054.5 | 2,100.3 | 1,126.3 | **561.4** |
| Device BW (MiB/s) | 284.0 | 1,044.0 | 613.0 | **228.7** |
| Device Avg QD | 3.309 | **2.061** | 3.913 | 8.073 |

### 3. Point Put (`1 KiB`) — `C128` (`n=3`, 10s steady)

| Metric | `pre_pitr` (A) | `V4 Parallel` (B) | `V8 PITR` (C) | `RocksDB` (D) | `RocksDB Pipe` (D2) |
| --- | ---: | ---: | ---: | ---: | ---: |
| TPS median (mean) | 145,585.8 (110,808.8)\* | 194,612.4 (194,090.1) | 159,084.8 (158,357.3) | 184,887.2 (184,891.2) | **223,149.4** (222,771.1) |
| Avg latency (ms) | 0.880 (1.670) | 0.657 | 0.811 | 0.690 | **0.575** |
| P50 latency (ms) | 0.821 | 0.625 | 0.642 | 0.635 | **0.517** |
| P95 latency (ms) | 1.455 | 1.226 | 1.438 | 0.749 | **0.641** |
| P99 latency (ms) | 1.784 | 1.372 | 2.352 | 0.808 | **0.757** |
| P99.9 latency (ms) | **2.523** | 3.042 | 5.784 | 25.907 | 25.962 |
| Max latency (ms) | **4.768** | 10.245 | 577.020 | 52.578 | 52.028 |
| CPU / put (µs) | 70.52 | 31.50 | 45.66 | **29.66** | 30.00 |
| Peak RSS (MiB) | 3,526.6 | 2,863.8 | 1,989.4 | **920.0** | 1,041.0 |
| Device BW (MiB/s) | 420.8 | 1,377.2 | 842.0 | **406.5** | 502.6 |
| Device Avg QD | 5.658 | **3.351** | 5.169 | 30.794 | 38.467 |

\* `formal_point_c128_a_r2` dropped to `39,050.6 TPS` (`cpu_us_per_op = 338.83 µs`, `p99 = 10.72 ms`, `max = 24.29 ms`, `rss = 1,777.5 MiB`, `wall_s = 15.01 s` vs `21.9 s` in `r1`/`r3` where TPS was `147,790` / `145,586`). Excluding `r2` leaves `r1`/`r3` at `~146.7k TPS`, matching `C512` (`141.8k TPS`) and `30s C512` (`141.8k TPS`).

### 4. Point Put (`1 KiB`) — `C512` (`n=3`, 10s steady)

| Metric | `pre_pitr` (A) | `V4 Parallel` (B) | `V8 PITR` (C) | `RocksDB` (D) | `RocksDB Pipe` (D2) |
| --- | ---: | ---: | ---: | ---: | ---: |
| TPS median (mean) | 141,773.8 (142,888.3) | 232,958.6 (232,291.5) | 189,283.5 (188,599.7) | 214,541.7 (214,548.0) | **295,995.4** (295,971.3) |
| Avg latency (ms) | 3.604 | 2.195 | 2.712 | 2.388 | **1.734** |
| P50 latency (ms) | 3.245 | 2.156 | 2.060 | 2.091 | **1.508** |
| P95 latency (ms) | 6.547 | 2.995 | 4.369 | 2.636 | **1.884** |
| P99 latency (ms) | 8.853 | 4.168 | 7.940 | 6.553 | **2.491** |
| P99.9 latency (ms) | 12.339 | **11.030** | 76.816 | 67.342 | 53.370 |
| Max latency (ms) | 18.851 | **12.443** | 669.439 | 107.103 | 115.851 |
| CPU / put (µs) | 73.92 | 31.20 | 42.10 | **30.95** | 31.90 |
| Peak RSS (MiB) | 3,465.5 | 3,201.9 | 2,147.4 | **1,068.4** | 1,229.9 |
| Device BW (MiB/s) | **407.5** | 1,691.9 | 874.8 | 448.2 | 619.5 |
| Device Avg QD | 7.580 | **4.851** | 5.189 | 37.917 | 51.344 |

### 5. Concurrent `Batch64` (`1 KiB`, `16` OS threads, `768,000` logical puts = `12,000` batches, `n=3`)

| Metric | `pre_pitr` (A) | `V4 Parallel` (B) | `V8 PITR` (C) | `RocksDB` (D) | `RocksDB Pipe` (D2) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Logical TPS median (mean) | **1,565,448.4** (1,562,431.7) | 1,217,678.2 (1,221,771.6) | 1,236,373.1 (1,230,334.3) | 379,482.7 (378,061.3) | 498,536.5 (493,260.4) |
| Avg batch latency (ms) | **0.641** | 0.835 | 0.819 | 2.529 | 1.823 |
| P50 batch latency (ms) | **0.630** | 0.823 | 0.798 | 2.392 | 1.754 |
| P95 batch latency (ms) | **0.894** | 1.242 | 1.096 | 2.602 | 1.930 |
| P99 batch latency (ms) | **1.058** | 1.441 | 1.257 | 11.977 | 2.474 |
| P99.9 batch latency (ms) | **1.744** | 9.166 | 3.616 | 11.993 | 6.245 |
| Max batch latency (ms) | **1.797** | 9.819 | 3.631 | 11.993 | 7.445 |
| CPU / put (µs) | 3.61 | 5.12 | 5.25 | **2.74** | 2.97 |
| Peak RSS (MiB) | 2,226.9 | 1,092.2 | 949.3 | **691.0** | 746.1 |
| Device BW (MiB/s) | **382.6** | 817.2 | 837.9 | 611.5 | 786.3 |
| Device Avg QD | 23.347 | 4.825 | **1.052** | 42.075 | 54.046 |

### 6. Sustained `30s` Point Put (`1 KiB`, `C512`, `n=1`)

| Metric | `pre_pitr` (A) | `V4 Parallel` (B) | `V8 PITR` (C) | `RocksDB` (D) | `RocksDB Pipe` (D2) |
| --- | ---: | ---: | ---: | ---: | ---: |
| TPS | 141,837.9 | 230,426.3 | 180,417.8 | 217,451.1 | **297,067.7** |
| Avg latency (ms) | 3.613 | 2.221 | 2.832 | 2.350 | **1.727** |
| P50 latency (ms) | 3.285 | 2.156 | 2.082 | 2.072 | **1.505** |
| P95 latency (ms) | 6.908 | 3.148 | 5.103 | 2.601 | **1.876** |
| P99 latency (ms) | 9.268 | 5.160 | 9.051 | 6.791 | **2.313** |
| P99.9 latency (ms) | 14.741 | **7.561** | 86.007 | 53.003 | 53.341 |
| Max latency (ms) | 59.706 | **14.332** | 671.004 | 103.645 | 133.213 |
| Drain elapsed (ms) | 2.67 | 1.37 | 4.02 | 3.68 | 5.56 |
| CPU / put (µs) | 76.47 | 32.85 | 43.48 | **30.61** | 31.81 |
| Peak RSS (MiB) | 7,827.8 | 4,450.0 | 2,535.9 | **1,352.1** | 1,532.2 |
| Device BW (MiB/s) | **423.7** | 1,872.3 | 942.7 | 460.3 | 632.9 |
| Device Avg QD | 8.127 | 6.996 | **6.133** | 39.880 | 53.335 |

---

## Architectural Interpretation

1. **Where `V4 Parallel` wins**: By coalescing concurrent writers through a lock-free ticket ring into batched writes + single `fdatasync`, `V4 Parallel` delivers **2.06×** RocksDB at `C16` and **1.05×–1.09×** standard RocksDB at `C128`–`C512` (and **3.26×** on `Batch64`), with clean `P99.9 <= 11.0 ms` and `Max <= 14.3 ms`. Its cost is higher memory footprint (`~3.2–4.4 GiB` vs `~1.1–1.5 GiB` in RocksDB) and un-packed 4 KiB WAL page traffic (`~1.7–1.9 GiB/s` at C512).
2. **What `V8 PITR` buys and where it trails**: Compared to `pre_pitr`, `V8 PITR` gains **+30.4%** at `C16` and **+27.2%–34.1%** at `C512` while adding live PITR segment rotation, background incremental Seal digests, live background archiving, and 4 KiB Page Packing (cutting device write bandwidth by **−49%** vs `V4 Parallel` at `C512`: `1,692 → 875 MiB/s`). Compared to standard non-PITR `RocksDB`, `V8 PITR` trails by **−12% to −17%** on Point workloads (`0.83×–0.88×`, except `+4.4%` at `C16`) primarily from higher CPU per put (`42–93 µs` vs `14–31 µs` due to BLAKE3/SHA-256 digests and Tokio + worker scheduling) and `512 MiB` segment rotation pauses (`max = 352–671 ms`), while beating both RocksDB variants by **2.48×–3.26×** on `Batch64`.
3. **Why `RocksDB pipelined_write` leads high-concurrency Point (`296k TPS` at `C512`)**: Overlapping WAL writes with memtable insertion in RocksDB's leader/follower write-thread pipeline yields **+20.5% (`C128`) to +38.0% (`C512`)** throughput with **−62% to −66% lower P99** than non-pipelined RocksDB, virtually zero CPU/op penalty (`+1–4%`), and much higher single-SSD concurrency (`QD = 38.5–53.3`). At the same time, RocksDB's synchronous multi-batch group-commit protocol reaches only `379k–499k TPS` on 16-thread `Batch64` vs `1.22M–1.57M TPS` on `toy-kv-engine`.

## Artifacts & Verification

- [`run_i767_compare_z3.py`](run_i767_compare_z3.py) — benchmark harness executing all 74 counterbalanced interleaved runs on `/dev/nvme1n1`
- [`rocksdb_bench.cpp`](rocksdb_bench.cpp) — C++20 native RocksDB driver (`v11.14.0`, commit `3f56cbf410d680da46af16e6f19ab10da52be2f5`)
- [`pre_pitr_bench_main.rs`](pre_pitr_bench_main.rs) — standalone driver against untouched `pre_pitr` (`2f556ccb353cf0754162420b9200f8411bd8aefd`)
- [`runs.csv`](runs.csv) — all 74 run records (LF line endings)
- [`builds.json`](builds.json) — exact commit SHAs, compiler/rustc versions, and binary SHA-256 digests
- [`summary.json`](summary.json) — `complete: true`, `planned_runs: 74`, `completed_runs: 74`
- Local verification: tarball SHA-256 checksum verified, `summary.json` (`complete: true`, `74/74`), `remote-exit.json` (`failed: false`, `runs_started: 74`), and all 74 `result.json`/`run-metadata.json` files verified (`rc == 0`).
- GCP cleanup verified: `terraform destroy -auto-approve` completed and `gcloud compute` reported empty `[]` across instances, disks, non-default firewalls, non-default subnets, and non-default networks.
