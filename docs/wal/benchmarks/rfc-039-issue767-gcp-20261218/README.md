# RFC 039 / Issue #767 Same-Host Durable Write Comparison: Pre-PITR, V4, V8 PITR, and RocksDB `v11.14.0` (140 Non-`bench` Release Runs, `c4-standard-24-lssd`, 2026-12-18)

## Verdict & Key Findings

**In 140 unprofiled non-`bench` Release runs on a single `c4-standard-24-lssd` host (7 workloads × 4 arms × 5 counterbalanced reps pinned to 16 vCPUs via `taskset -c 0-15` on 4× Local SSD RAID-0), current V8 PITR Parallel (`armC_v8`, `writev=8` default) outperforms both Pre-PITR (`armA_pre_pitr`) and upstream RocksDB `v11.14.0` (`armD_rocksdb`) across `C8–C128` Point and `Batch16`/`Batch64` throughput, while V4 (`armB_v4`) leads all four arms at `C1`/`C8` before collapsing under higher concurrency and RocksDB leads V8 in `C1` TPS (`5,841.2` vs `5,642.0 ops/s`), `CPU/put`, Point `P99.9`, and `C128` full-process `elapsed_s`.**

1. **Five distinct comparison questions**:
   - **Ordinary evolution (`B / A`, Current V4 vs Pre-PITR)**: V4 improved low-concurrency Point (`+34.7%` at `C1`, `+86.1%` at `C8`, `+35.0%` at `C16`) via V4 group-commit parallelism, then regressed sharply at `C32` (`-7.9%`), `C128` (`-40.3%`, `59,077.0` vs `98,909.1 ops/s`), `Batch16` (`-65.5%`), and `Batch64` (`-73.3%`) with elevated tail latency (`13.902 ms` P99 / `22.937 ms` P99.9 at `C128`).
   - **Net change since Pre-PITR (`C / A`, Current V8 PITR vs Pre-PITR)**: V8 PITR trailed slightly at `C1` (`-2.3%`, `5,642.0` vs `5,807.9 ops/s`) and beat Pre-PITR everywhere else: `+71.3%` at `C8`, `+69.6%` at `C16`, `+57.2%` at `C32`, `+57.3%` at `C128` (`154,949.2` vs `98,909.1 ops/s`), `+33.2%` at `Batch16`, and `+1.6%` at `Batch64` (`elapsed_s` `436,726.7` vs `194,525.9 ops/s` because Pre-PITR ran `drain_flush` before close).
   - **Current PITR cost/benefit (`C / B`, Current V8 PITR vs Current V4)**: V8 PITR cost `-27.4%` at `C1` and `-8.1%` at `C8`, then pulled ahead by `+25.0%` (`C16`), `+66.7%` (`C32`), `+163.4%` (`C128`), `+279.1%` (`Batch16`), and `+279.5%` (`Batch64`), cutting `C128` P99 from `13.902 -> 1.709 ms` and `Batch64` P99 from `31.228 -> 3.911 ms`.
   - **External competitiveness (`C / D`, Current V8 PITR vs RocksDB `v11.14.0`)**: V8 PITR trailed slightly at `C1` (`-5.0%`, `5,642.0` vs `5,841.2 ops/s`) and beat RocksDB on `bench_s` TPS across `C8` (`+45.9%`), `C16` (`+48.1%`), `C32` (`+38.7%`), `C128` (`+5.6%`, `154,949.2` vs `147,328.9 ops/s`), `Batch16` (`+86.5%`, `436,430.3` vs `232,283.0 ops/s`), and `Batch64` (`+182.3%`, `615,883.8` vs `216,872.8 ops/s`). However, RocksDB achieved lower `CPU/put` across all workloads (`29.08` vs `37.19 µs` at `C128`), lower Point `P99.9` (`1.367` vs `2.726 ms` at `C128`), higher `C128` `elapsed_s` (`143,416.1` vs `127,139.4 ops/s`), and wrote `5.9×` fewer physical bytes at `C128` (`1,490` vs `8,766 B/put`).
   - **Ordinary WAL vs RocksDB (`B / D`, Current V4 vs RocksDB `v11.14.0`)**: V4 beat RocksDB at `C1` (`+33.3%`), `C8` (`+55.4%`), and `C16` (`+19.1%`), and lost at `C32` (`-16.8%`), `C128` (`-60.0%`), `Batch16` (`-50.8%`), and `Batch64` (`-25.6%`).

2. **SSD bandwidth note**:
   - At `point_c128`, `armC_v8` reached `1,293.9 MiB/s` normalized over `bench_s` versus `1,063.2 MiB/s` over full-process `elapsed_s`; at `batch64_t16`, it reached `1,319.4 MiB/s` over `bench_s` versus `937.7 MiB/s` over `elapsed_s` (`armA_pre_pitr` reached `1,338.3 MiB/s` over `bench_s` on `batch64_t16`). Because full-process rates remain lower than `bench_s` rates, these short runs do **not** prove sustained SSD saturation; 1 / 2 / 4 Local SSD hardware scaling will test bandwidth scalability directly.

---

## Test Setup, Provenance & Parity Notes

- **Arm A (`armA_pre_pitr`)**: Commit `2f556ccb353cf0754162420b9200f8411bd8aefd`, built with `rustc 1.100.0-nightly (f7d782a3b 2026-08-19)` (`--release --no-default-features --bin write-perf`), using a harness-only patch to `kv-engine/src/bin/write-perf.rs` ([`pre_pitr_harness.patch`](pre_pitr_harness.patch), SHA-256 `408aba4ff6f8a7b380c57966ad9badb734d09a650bf0e95cc0513b326879ea76`) to record sampled latency (`sample_every=10`, including `p999_ms`) in `wal_concurrent` and `wal_batch_concurrent` with zero engine-logic changes.
- **Arm B (`armB_v4`)**: Commit `ba5b4da2520b857657ed3cf1ef1729ec63d233ef`, built with `rustc 1.102.0-nightly (75a3786af 2026-11-30)` (`--release --no-default-features --bin write-perf`), ordinary V4 Parallel (`--wal --wal-io-mode parallel --compaction none`, PITR disabled).
- **Arm C (`armC_v8`)**: Commit `ba5b4da2520b857657ed3cf1ef1729ec63d233ef`, same binary as Arm B, V8 PITR Parallel (`--tokio-threads 8 --pitr-format v8 --wal --pitr --wal-io-mode parallel --compaction none`), env: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`, `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`, `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=0`, `TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`, `TOYKV_WAL_V8_EXTENT_WINDOW_KIB=1024`, `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS` unset (default `8`).
- **Arm D (`armD_rocksdb`)**: Upstream `facebook/rocksdb` tag `v11.14.0` (commit `3f56cbf410d680da46af16e6f19ab10da52be2f5`), built as static Release (`-DPORTABLE=1 -DROCKSDB_BUILD_SHARED=OFF -DUSE_RTTI=1`) + standalone C++20 driver (`g++ 13.3.0 -O3 -std=c++20`) using `key%08zu` keys, `1024`-byte `'x'` values, `WriteOptions.disableWAL=0`, `WriteOptions.sync=1`, `use_fsync=0` (`fdatasync`), `disable_auto_compactions=1`, `kNoCompression`, `allow_concurrent_memtable_write=1`, `enable_write_thread_adaptive_yield=1`, `enable_pipelined_write=0` (see [`rocksdb_effective_options.txt`](rocksdb_effective_options.txt)).
- **Workloads (5 counterbalanced reps per arm, `140` formal runs)**:
  - Point (`--num 100000`): `point_c1`, `point_c8`, `point_c16`, `point_c32`, `point_c128` (`--latency-sample-every 10`)
  - Batch (`--num 320000`, `--threads 16`): `batch16_t16` (`--wal-batch-size 16`), `batch64_t16` (`--wal-batch-size 64`)
- **Host & diskstats boundary**: GCP `c4-standard-24-lssd` (24 vCPUs, Intel Xeon 6985P-C @ 2.30 GHz, Ubuntu 24.04 / kernel `7.0.0-1021-gcp`, 4× 375 GiB Local SSDs in RAID-0 `md127`, `ext4` at `/mnt/test-ssd`, `us-east1-b`), pinned via `taskset -c 0-15` (16 vCPUs). `/proc/diskstats` sums only the 4 NVMe RAID-0 member devices (`nvme0n1`–`nvme3n1`), excluding `md127` and boot disk `nvme4n1`; `QD_bn = (nvme_time_in_queue_ms / 1000.0) / bench_s`.
- **Parity & caveats**:
  - **Execution model**: Arms A, B, and D use OS writer threads on all workloads; Arm C uses 8 Tokio workers for Point (`wal_async_point`) and 16 OS threads for Batch (`wal_batch_concurrent`).
  - **Memtable sizing & Batch flush asymmetry**: RocksDB uses `write_buffer_size=256 MiB` (`max_write_buffer_number=4`), whereas ToyKV uses its default `target_sst_size=1 MiB, memtable_limit=2`. On `Batch16`/`Batch64`, the workload writes `312.5 MiB` of value bytes (`320,000 × 1024 B`, exceeding RocksDB's `256 MiB` buffer), and RocksDB's NVMe write volume rose from `142.1 MiB` (`point_c128`) to `~635 MiB` (`batch16_t16`/`batch64_t16`), consistent with memtable flushing. Because `rocksdb_bench.cpp` did not record flush counters, exact flush counts cannot be verified from these artifacts, and the `5.9×` `C128` write-amplification gap cannot be attributed solely to PITR.
  - **Protocol parity**: RocksDB `WAL sync=1` does not implement ToyKV's PITR protocol (4 KiB frame alignment, archive/frontier metadata, MVCC timestamps), which contributes to V8's higher physical write amplification (`8,766` vs `1,490 B/put` at `C128`). For historical CRUD-oriented context only (different harness/host/RocksDB `11.0.0`), see [`bench-report-crud-bench-rocksdb.md`](../../../benchmarks/bench-report-crud-bench-rocksdb.md).
  - **CPU accounting**: `CPU/put` in the tables uses `os.wait4` process CPU consistently across all 4 arms (including Arm A, whose `write-perf` lacked `getrusage` fields); in-process `getrusage` values for B/C/D are also preserved in `runs.csv`.
  - **Short run windows, Batch64 sample count & RocksDB Batch QD**: Individual `100K`–`320K` runs complete in `~0.5–18 s` (`bench_s`); sustained compaction-enabled and PITR-archiving runs remain a separate follow-up. On `batch64_t16`, `--latency-sample-every 10` over `~5,000` batches yields only **`512` latency samples** per run across all 4 arms, so `batch64_t16` `P99.9` is effectively `max_ms` and is not statistically reliable. On `Batch16`/`Batch64`, RocksDB queued large concurrent WAL write bursts (`nvme_write_ticks_ms` ~168 s over ~1.4 s, yielding `QD_bn` `123.21` / `114.14` and `7.95` / `24.13 ms` P99).
- **Archive & cloud cleanup**: `140/140` completed (`summary.json`: `complete: true`, `remote-exit.json`: `failed: false`, `runs_started: 140`, `wal_runtime_counters_available: false` on all B/C runs), archive SHA-256 `a805aee0033d240946092a9501a375ae73899272ef7894ee5d9e99d9c9e690e3`. All 5 temporary Terraform-managed GCP resources were destroyed and verified absent (`[]`).

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 140 formal non-`bench` run records and `/proc/diskstats` metrics
- [`summary_medians.csv`](summary_medians.csv) — 28 workload×arm 5-rep medians plus 35 paired ratio rows
- [`rocksdb_effective_options.txt`](rocksdb_effective_options.txt) — effective RocksDB `11.14.0` DB/Write options dump
- [`pre_pitr_harness.patch`](pre_pitr_harness.patch) — immutable harness-only latency patch applied to `2f556ccb` `write-perf.rs`
- [`rocksdb_bench.cpp`](rocksdb_bench.cpp) — standalone C++20 RocksDB `v11.14.0` benchmark driver (archived verbatim as executed)
- [`patch_pre_pitr.py`](patch_pre_pitr.py) — script that generated `pre_pitr_harness.patch` (archived verbatim as executed)
- [`run_issue767.py`](run_issue767.py) — 140-run GCP orchestrator script (archived verbatim as executed)
- [`generate_report.py`](generate_report.py) — CSV/summary generator (archived verbatim as executed; references the original local `RESULTS_DIR`/`OUT_DIR` paths)

---

## Paired TPS Ratios (Median of 5 Counterbalanced Reps)

| Workload | `B / A` (V4 vs Pre-PITR) | `C / A` (V8 vs Pre-PITR) | `C / B` (V8 vs V4) | `C / D` (V8 vs RocksDB) | `B / D` (V4 vs RocksDB) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `point_c1` | 1.347× (+34.71%) | 0.977× (-2.25%) | 0.726× (-27.44%) | 0.951× (-4.95%) | 1.333× (+33.30%) |
| `point_c8` | 1.861× (+86.13%) | 1.713× (+71.26%) | 0.919× (-8.12%) | 1.459× (+45.89%) | 1.554× (+55.36%) |
| `point_c16` | 1.350× (+35.04%) | 1.696× (+69.58%) | 1.250× (+24.96%) | 1.481× (+48.11%) | 1.191× (+19.14%) |
| `point_c32` | 0.921× (-7.87%) | 1.572× (+57.25%) | 1.667× (+66.73%) | 1.387× (+38.70%) | 0.832× (-16.81%) |
| `point_c128` | 0.597× (-40.33%) | **1.573× (+57.35%)** | **2.634× (+163.45%)** | **1.056× (+5.64%)** | 0.400× (-59.98%) |
| `batch16_t16` | 0.345× (-65.53%) | **1.332× (+33.22%)** | **3.791× (+279.14%)** | **1.865× (+86.54%)** | 0.493× (-50.75%) |
| `batch64_t16` | 0.267× (-73.29%) | **1.016× (+1.61%)** | **3.795× (+279.45%)** | **2.823× (+182.26%)** | 0.744× (-25.61%) |

---

## Formal Medians (140 Non-`bench` Release Runs, 5 Reps Each)

| Workload | Arm | TPS `bench_s` | TPS `elapsed_s` | Batches/s | CPU/put (µs) | P50 (ms) | P95 (ms) | P99 (ms) | P99.9 (ms) | NVMe Writes | Total MiB | B/put | `KiB/write` | `QD_bn` | SSD BW (MiB/s) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point_c1` | `armA_pre_pitr` | 5,807.9 | 5,798.2 | — | **19.27** | 0.152 | 0.297 | 0.496 | 0.869 | 303,718 | 2,230.5 | 23,389 | 7.52 | 0.61 | 132.3 |
| `point_c1` | `armB_v4` | **7,728.0** | **7,697.2** | — | 64.38 | **0.097** | **0.241** | 0.470 | 1.025 | **109,558** | **1,041.7** | **10,923** | **9.74** | 0.49 | 80.5 |
| `point_c1` | `armC_v8` | 5,642.0 | 5,594.3 | — | 86.81 | 0.160 | 0.337 | 0.771 | 1.160 | 211,957 | 1,616.5 | 16,950 | 7.80 | **0.43** | 91.1 |
| `point_c1` | `armD_rocksdb` | 5,841.2 | 5,835.0 | — | 23.07 | 0.151 | 0.288 | **0.426** | **0.650** | 301,631 | 1,966.7 | 20,622 | 6.68 | 0.59 | 113.0 |
| `point_c8` | `armA_pre_pitr` | 19,631.4 | 19,523.3 | — | **21.71** | 0.344 | 0.726 | 1.149 | 2.070 | 76,014 | 910.9 | 9,552 | 12.27 | 0.71 | 178.3 |
| `point_c8` | `armB_v4` | **36,432.5** | **33,152.2** | — | 45.37 | **0.135** | **0.339** | 0.990 | 8.270 | 77,340 | 1,043.1 | 10,938 | **13.82** | 1.47 | **379.7** |
| `point_c8` | `armC_v8` | 33,291.7 | 31,642.3 | — | 38.50 | 0.200 | 0.481 | 0.873 | 1.305 | 95,970 | 1,009.4 | 10,585 | 10.76 | 1.13 | 336.1 |
| `point_c8` | `armD_rocksdb` | 23,011.8 | 22,926.6 | — | 23.85 | 0.255 | 0.560 | **0.695** | **1.148** | **57,530** | **585.1** | **6,135** | 10.41 | **0.47** | 133.7 |
| `point_c16` | `armA_pre_pitr` | 34,898.0 | 32,671.1 | — | **23.12** | 0.409 | 0.722 | 1.311 | 4.202 | 40,272 | 738.0 | 7,738 | **18.77** | 0.66 | 257.5 |
| `point_c16` | `armB_v4` | 47,355.2 | 41,102.2 | — | 60.98 | **0.186** | **0.525** | 7.238 | 11.469 | 74,395 | 1,037.5 | 10,879 | 14.31 | 1.54 | 491.4 |
| `point_c16` | `armC_v8` | **59,174.1** | **54,154.6** | — | 33.64 | 0.232 | 0.528 | 0.745 | 2.005 | 72,157 | 926.0 | 9,710 | 13.17 | 1.34 | **547.5** |
| `point_c16` | `armD_rocksdb` | 40,497.4 | 40,280.5 | — | 26.02 | 0.419 | 0.601 | **0.722** | **0.940** | **31,349** | **299.7** | **3,142** | 9.71 | **0.44** | 123.0 |
| `point_c32` | `armA_pre_pitr` | 58,071.8 | 49,686.8 | — | 30.34 | 0.519 | 0.823 | 1.664 | 5.300 | 22,157 | 644.3 | 6,756 | **29.88** | 0.58 | 374.1 |
| `point_c32` | `armB_v4` | 53,602.1 | 45,276.1 | — | 71.35 | **0.301** | 0.857 | 8.055 | 12.428 | 73,408 | 1,079.5 | 11,320 | 15.06 | 1.39 | 579.1 |
| `point_c32` | `armC_v8` | **89,505.6** | **79,364.9** | — | 34.20 | 0.302 | **0.659** | 0.863 | 1.601 | 55,034 | 881.6 | 9,245 | 16.42 | 1.74 | **789.8** |
| `point_c32` | `armD_rocksdb` | 64,725.1 | 64,118.0 | — | **27.95** | 0.521 | 0.669 | **0.789** | **1.087** | **17,131** | **244.3** | **2,562** | 14.63 | **0.40** | 158.3 |
| `point_c128` | `armA_pre_pitr` | 98,909.1 | 74,981.8 | — | 41.37 | 0.992 | 3.306 | 5.786 | 18.307 | 10,910 | 549.7 | 5,764 | **51.61** | 0.78 | 543.7 |
| `point_c128` | `armB_v4` | 59,077.0 | 48,991.9 | — | 73.10 | 1.021 | 9.903 | 13.902 | 22.937 | 70,853 | 1,085.6 | 11,383 | 15.66 | 1.68 | 641.3 |
| `point_c128` | `armC_v8` | **154,949.2** | 127,139.4 | — | 37.19 | **0.788** | 1.326 | 1.709 | 2.726 | 31,699 | 836.0 | 8,766 | 27.01 | 1.96 | **1,293.9** |
| `point_c128` | `armD_rocksdb` | 147,328.9 | **143,416.1** | — | **29.08** | 0.857 | **1.091** | **1.221** | **1.367** | **5,007** | **142.1** | **1,490** | 29.00 | **0.34** | 208.5 |
| `batch16_t16` | `armA_pre_pitr` | 329,883.9 | 149,304.9 | 20,617.7 | 7.58 | 0.504 | 1.591 | 5.123 | 10.365 | 17,584 | 807.8 | 2,647 | 47.05 | 1.24 | 832.8 |
| `batch16_t16` | `armB_v4` | 114,308.6 | 81,120.2 | 7,144.3 | 15.22 | 0.570 | 8.510 | 12.763 | 23.012 | 34,716 | 1,613.4 | 5,287 | 47.59 | **0.85** | 575.3 |
| `batch16_t16` | `armC_v8` | **436,430.3** | **349,237.5** | **27,276.9** | 6.76 | **0.467** | **1.136** | **1.702** | **3.144** | 16,228 | 833.8 | 2,732 | **52.73** | 1.25 | **1,136.6** |
| `batch16_t16` | `armD_rocksdb` | 232,283.0 | 230,143.2 | 14,517.7 | **5.00** | 0.927 | 1.196 | 7.953 | 9.464 | **13,026** | **634.9** | **2,080** | 49.83 | 123.21 | 461.3 |
| `batch64_t16` | `armA_pre_pitr` | 607,468.1 | 194,525.9 | 9,491.7 | 6.54 | **1.375** | 2.587 | 9.979 | 12.345 | 11,925 | 705.8 | 2,313 | 60.50 | 2.41 | **1,338.3** |
| `batch64_t16` | `armB_v4` | 161,877.3 | 104,243.7 | 2,529.3 | 11.08 | 6.059 | 20.807 | 31.228 | 34.452 | 13,826 | 910.1 | 2,982 | 67.41 | **0.76** | 460.5 |
| `batch64_t16` | `armC_v8` | **615,883.8** | **436,726.7** | **9,623.2** | 4.99 | 1.656 | **2.569** | **3.911** | **4.006** | **9,443** | 686.0 | 2,248 | **74.34** | 1.94 | 1,319.4 |
| `batch64_t16` | `armD_rocksdb` | 216,872.8 | 214,985.3 | 3,388.6 | **3.43** | 3.937 | 5.535 | 24.131 | 33.268 | 13,015 | **635.0** | **2,081** | 49.96 | 114.14 | 430.3 |

---

## Follow-up / Next Steps

- **Priority 1 — Physical write-amplification breakdown**: Attribute V8's `8,766 B/put` at `point_c128` across WAL DATA payload, 4 KiB frame alignment, Frontier frames, SST flush, and filesystem overhead.
- **Priority 2 — 1 / 2 / 4 Local SSD hardware scaling**: Validate whether V8 throughput scales with device bandwidth or hits a software ceiling.
- **Priority 3 — Matched-memtable RocksDB comparison**: Align memtable budgets (`write_buffer_size` / flush behavior) and run sustained compaction-enabled / PITR-archiving comparisons.
