# RFC 039 / Issue #767 Follow-up Acceptance: Matched-Memtable RocksDB, Write-Amplification Attribution, and 1/2/4 Local SSD Scaling (`c4-standard-24-lssd`, 2026-12-18)

## Verdict & Key Findings

**In 146 runs on the frozen `main` baseline (`109529f5`, zero engine patches) on `c4-standard-24-lssd` (`us-east1-b`, `taskset -c 0-15`), all three #767/#768 acceptance questions are resolved:**

1. **Part A — Matched-Memtable (`512 MiB`) V8 vs RocksDB `v11.14.0` (70 formal non-`bench` runs, 0 flushes verified on both engines)**:
   - Raising RocksDB's `write_buffer_size` from `256 MiB` to `512 MiB` (`--write-buffer-size-mib 512`) and setting ToyKV's flush target to `512 MiB` (`--target-sst-size 536870912 --memtable-limit 4`) eliminated `Batch16`/`Batch64` memtable flushes (`flush_count=0` across all 35 RocksDB runs; `sst_cnt=0` across all 35 V8 runs), lifting RocksDB `Batch16`/`Batch64` from `232.3K`/`216.9K` (in #768) to `253.9K`/`249.7K ops/s` (`366.5 MiB` written vs `635 MiB`, `QD_bn` `0.47–0.49`).
   - Even with zero flushes on both engines, **V8 (`--target-sst-size 536870912`) still beats RocksDB `512 MiB` on `bench_s` throughput by `+39.61%` (`C8`), `+39.08%` (`C16`), `+34.72%` (`C32`), `+5.42%` (`C128`), `+71.39%` (`Batch16`), and `+147.61%` (`Batch64`)** (`5/5` wins on `C8–C128` and `Batch16`/`Batch64`), and achieves lower `Batch64` tail latency (`2.997 / 3.912 ms` vs `5.880 / 6.280 ms` on `5,008` exact samples at `sample_every=1`).
   - RocksDB leads V8 at `C1` (`-6.74%` paired `bench_s` TPS for V8 vs RocksDB), `CPU/put` across all workloads (`29.67` vs `37.32 µs` at `C128`), Point `P99.9` (`1.703` vs `2.917 ms` at `C128`), `C128` full-process `elapsed_s` (`144,272.6` vs `129,055.0 ops/s`, `-8.93%` paired median for V8), and physical bytes written (`1,364` vs `8,741 B/put` at `C128`).

2. **Part B — Physical Write-Amplification Attribution (16 `--features bench` diagnostic runs)**:
   - Both `v8_1m` (`1 MiB` SST target) and `v8_512m` (`512 MiB` SST target) had **`sst=0` (0 SST flushes)** on `point_c128`, confirming memtable flushing contributed **0 B** to V8's `~8,757–8,786 B/put` at `C128`.
   - At `point_c128` (`100,000` puts × `1,035 B` = `103.5 MB` logical KV):
     - **4 KiB V8 WAL DATA frame padding**: `commit_bytes = 409,600,000 B` (**`4,096 B/put`**, `3.96×` logical KV).
     - **Frontier frames**: `11.7–12.9 MB` (`2,857–3,150` syncs, **`117–129 B/put`**).
     - **On-disk files total** (`pitr` + `wal` + `manifest`, `sst=0`): `423.7–424.7 MB` (**`4,237–4,247 B/put`**).
     - **User-space Extent Zero Initialization (`sliding_extent_preparation.initialized_bytes`)**: **`422.6–423.6 MB` (`4,226–4,236 B/put`)** across `3,224–3,232` chunks of `128 KiB` zero-writes (`write_all_at`) executed before writing DATA/Frontier frames. **Almost the entire `~2×` physical write amplification comes from this explicit zero-initialization pass**, not `ext4` journaling.
     - **Residual accounting difference (`nvme_write_bytes - on_disk_total_bytes - initialized_bytes`)**: only **`+27.3 to +32.4 MB` (`3.12%–3.69%` of NVMe writes)** at `point_c128`, and **`2.01%–4.04%`** across all 14 V8 diagnostic runs.

3. **Part C — 1 / 2 / 4 Local SSD Hardware Scaling (60 formal non-`bench` runs on `v8_512m`)**:
   - **`4ssd` vs `1ssd` scaled near-linearly across 1 → 4 SSDs**: **`3.999×` (`+299.9%`)** on `point_c128` (`36,652.1 -> 146,578.0 ops/s`; SSD BW `338.1 -> 1,221.1 MiB/s`) and **`4.343×` (`+334.3%`)** on `batch64_t16` (`142,235.3 -> 617,752.3 ops/s`; SSD BW `340.8 -> 1,323.7 MiB/s`). This confirms V8's WAL pipeline scales up to 4 Local SSDs on this host, though it does **not** prove the absence of software bottlenecks beyond 4 SSDs or on faster NVMe devices.
   - **Observed NVMe write inflation & suspected `ext4_lazyinit` confound on `2ssd` and `1ssd`**: `2ssd` showed substantially higher NVMe writes (`1,505.5 MiB` on `point_c128` vs `833.1 MiB` on `4ssd`; `batch64_t16` rep 0–3 wrote `1,200–1,233 MiB` before dropping to `880.7 MiB` in rep 4), capping `2ssd` TPS at `1.26×` (`46,069.4 ops/s`) even while raw `2ssd` NVMe bandwidth doubled to `695.4–713.1 MiB/s`. Because `2ssd` and `1ssd` (`921.7 MiB` on `point_c128`, `766.7 MiB` on `batch64_t16`) were freshly formatted with default `mkfs.ext4` (`lazy_itable_init=1`), this inflation is suspected to come from concurrent background `ext4_lazyinit` activity rather than ToyKV user-space writes.

---

## Test Setup, Provenance & Cleanup

- **ToyKV**: `109529f5716f749ab38142bf01d8a3e5d690d7d1` (`rustc 1.102.0-nightly (75a3786af 2026-11-30)`), zero engine patches. Parts A & C used `--release --no-default-features --bin write-perf` (`wal_runtime_counters_available: false`); Part B used `--release --features bench --bin write-perf` (`wal_runtime_counters_available: true`; diagnostic TPS must not be compared to formal scores).
- **RocksDB**: Upstream `facebook/rocksdb` tag `v11.14.0` (`3f56cbf410d680da46af16e6f19ab10da52be2f5`), `g++ 13.3.0 -O3 -std=c++20`, `--write-buffer-size-mib 512`, `OnFlushCompleted` `EventListener` (see [`rocksdb_effective_options_512m.txt`](rocksdb_effective_options_512m.txt)).
- **V8 Env**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`, `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`, `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=0`, `TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`, `TOYKV_WAL_V8_EXTENT_WINDOW_KIB=1024`, `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS` unset (default `8`).
- **Host, Timing Parity & Archive**: GCP `c4-standard-24-lssd` (`us-east1-b`, `taskset -c 0-15`), `146/146` completed (`summary.json`: `complete: true`, `remote-exit.json`: `failed: false`, `runs_started: 146`), archive SHA-256 `dfa164d3a5cf4dc900254a252ff33bd83c4dcfac9c750f57efb89ae656f54ac7`. Note on timing boundaries: `rocksdb_bench_v2.cpp` starts its `bench_s` timer after a thread barrier (excluding `pthread_create` overhead), whereas ToyKV `write-perf` starts `Instant::now()` before spawning writer threads/tasks (thread/task creation overhead is small relative to `bench_s` and is captured inside `elapsed_s` for both).
- **Cloud cleanup**: All 5 temporary Terraform-managed GCP resources were destroyed and verified absent (`[]` across `instances`, `disks`, `firewall-rules`, `networks`, and `networks subnets`).

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 146 run records and `/proc/diskstats` metrics
- [`part_a_summary.csv`](part_a_summary.csv) — Part A 5-rep medians & `V8 / RocksDB` paired ratios
- [`part_b_write_amp.csv`](part_b_write_amp.csv) — Part B 16 diagnostic write-amplification records
- [`part_c_scaling.csv`](part_c_scaling.csv) — Part C 1/2/4 SSD medians & scaling ratios
- [`rocksdb_effective_options_512m.txt`](rocksdb_effective_options_512m.txt) — effective RocksDB `11.14.0` DB/Write options dump
- [`rocksdb_bench_v2.cpp`](rocksdb_bench_v2.cpp) — RocksDB `v11.14.0` driver with `--write-buffer-size-mib` & `OnFlushCompleted` listener (archived verbatim as executed)
- [`run_followup.py`](run_followup.py) — Part A, B, and C `4ssd` runner (archived verbatim as executed)
- [`run_partC_2_1.py`](run_partC_2_1.py) — Part C `2ssd` and `1ssd` continuation runner after adding `mdadm --zero-superblock --run` (archived verbatim as executed)
- [`generate_report.py`](generate_report.py) — CSV generator (archived verbatim as executed)

---

## Part A: Matched-Memtable (`512 MiB`) V8 vs RocksDB `v11.14.0` (70 Formal Runs, 5 Reps)

| Workload | Arm | TPS `bench_s` | TPS `elapsed_s` | `V8 / RDB` (Wins) | CPU/put (µs) | P99 (ms) | P99.9 (ms) | Samples | NVMe Writes | Total MiB | B/put | `QD_bn` | SSD BW `bench` / `el` |
| :--- | :--- | ---: | ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point_c1` | `v8_512m` | 5,366.1 | 5,331.9 | 0.933× (−6.74%, 0/5) | 87.98 | 0.673 | 0.938 | 10,000 | **212,293** | **1,618.6** | **16,973** | **0.46** | 87.6 / 87.0 |
| `point_c1` | `rocksdb_512m` | **5,681.0** | **5,675.2** | — | **23.73** | **0.446** | **0.612** | 10,000 | 301,244 | 1,764.8 | 18,506 | 0.60 | **100.3 / 100.2** |
| `point_c8` | `v8_512m` | **31,696.4** | **30,415.5** | **1.396× (+39.61%, 5/5)** | 39.05 | 1.008 | 1.457 | 10,000 | 96,807 | 1,012.2 | 10,614 | 1.15 | **321.2 / 308.4** |
| `point_c8` | `rocksdb_512m` | 22,657.4 | 22,566.1 | — | **23.82** | **0.787** | **1.111** | 10,000 | **55,376** | **447.5** | **4,692** | **0.46** | 102.5 / 102.1 |
| `point_c16` | `v8_512m` | **54,933.2** | **51,252.1** | **1.391× (+39.08%, 5/5)** | 34.12 | 0.986 | 1.448 | 10,000 | 72,964 | 925.5 | 9,705 | 1.37 | **509.4 / 475.3** |
| `point_c16` | `rocksdb_512m` | 39,974.8 | 39,712.6 | — | **26.11** | **0.729** | **1.235** | 10,000 | **31,851** | **299.8** | **3,143** | **0.43** | 119.7 / 118.9 |
| `point_c32` | `v8_512m` | **87,926.4** | **79,188.8** | **1.347× (+34.72%, 5/5)** | 34.81 | 1.020 | 1.529 | 10,000 | 55,358 | 880.1 | 9,229 | 1.70 | **773.8 / 696.9** |
| `point_c32` | `rocksdb_512m` | 65,579.4 | 64,944.8 | — | **27.88** | **0.931** | **1.238** | 10,016 | **16,973** | **206.0** | **2,160** | **0.39** | 134.8 / 133.5 |
| `point_c128` | `v8_512m` | **153,613.6** | 129,055.0 | **1.054× (+5.42%, 5/5)** | 37.32 | 1.639 | 2.917 | 10,000 | 31,845 | 833.6 | 8,741 | 1.96 | **1,279.8 / 1,078.2** |
| `point_c128` | `rocksdb_512m` | 148,257.8 | **144,272.6** | — | **29.67** | **1.546** | **1.703** | 10,112 | **5,002** | **130.1** | **1,364** | **0.32** | 192.8 / 187.6 |
| `batch16_t16` | `v8_512m` | **434,915.0** | **351,403.6** | **1.714× (+71.39%, 5/5)** | 6.74 | 1.652 | 2.715 | 2,000 | 16,146 | 832.0 | 2,726 | 1.26 | **1,131.3 / 912.6** |
| `batch16_t16` | `rocksdb_512m` | 253,886.0 | 249,049.5 | — | **4.26** | **1.604** | **1.840** | 2,000 | **10,944** | **366.5** | **1,201** | **0.49** | 290.8 / 285.2 |
| `batch64_t16` | `v8_512m` | **619,194.3** | **452,663.0** | **2.476× (+147.61%, 5/5)** | 5.30 | **2.997** | **3.912** | 5,008 | **9,457** | 685.0 | 2,245 | 1.88 | **1,325.7 / 968.6** |
| `batch64_t16` | `rocksdb_512m` | 249,679.9 | 244,650.9 | — | **2.96** | 5.880 | 6.280 | 5,008 | 11,012 | **366.4** | **1,201** | **0.47** | 285.9 / 280.1 |

---

## Part B: Physical Write-Amplification Attribution (16 Diagnostic Runs)

| Run ID | Ops | Logical KV (MB) | `commit_bytes` (MB) | `frontier_bytes` (MB) | `on_disk` Total (MB) | `initialized_bytes` (MB) | NVMe Writes (MB) | B/put (NVMe) | True Residual (`NVMe - disk - init`) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `partB_point_c1_v8_1m_rep0` | 100,000 | 103.5 | 409.6 | 409.6 | 820.3 | 819.2 | 1690.9 | 16,909 | +51.4 MB (3.04%) |
| `partB_point_c8_v8_1m_rep0` | 100,000 | 103.5 | 409.6 | 96.6 | 508.6 | 507.5 | 1058.9 | 10,589 | +42.8 MB (4.04%) |
| `partB_point_c32_v8_1m_rep0` | 100,000 | 103.5 | 409.6 | 33.2 | 445.7 | 444.6 | 926.0 | 9,260 | +35.7 MB (3.85%) |
| `partB_point_c128_v8_1m_rep0` | 100,000 | 103.5 | 409.6 | 12.1 | 424.7 | 423.6 | 875.7 | 8,757 | +27.3 MB (3.12%) |
| `partB_point_c128_v8_1m_rep1` | 100,000 | 103.5 | 409.6 | 12.9 | 424.7 | 423.6 | 876.3 | 8,763 | +27.9 MB (3.19%) |
| `partB_batch16_t16_v8_1m_rep0` | 320,000 | 331.2 | 409.6 | 11.3 | 422.6 | 421.5 | 872.8 | 2,728 | +28.7 MB (3.29%) |
| `partB_batch64_t16_v8_1m_rep0` | 320,000 | 331.2 | 348.2 | 2.9 | 352.4 | 351.3 | 718.0 | 2,244 | +14.4 MB (2.01%) |
| `partB_point_c1_v8_512m_rep0` | 100,000 | 103.5 | 409.6 | 409.6 | 820.3 | 819.2 | 1691.5 | 16,915 | +52.0 MB (3.07%) |
| `partB_point_c8_v8_512m_rep0` | 100,000 | 103.5 | 409.6 | 96.0 | 508.6 | 507.5 | 1052.2 | 10,522 | +36.1 MB (3.43%) |
| `partB_point_c32_v8_512m_rep0` | 100,000 | 103.5 | 409.6 | 33.0 | 445.7 | 444.6 | 922.1 | 9,221 | +31.8 MB (3.45%) |
| `partB_point_c128_v8_512m_rep0` | 100,000 | 103.5 | 409.6 | 11.7 | 423.7 | 422.6 | 878.6 | 8,786 | +32.4 MB (3.69%) |
| `partB_point_c128_v8_512m_rep1` | 100,000 | 103.5 | 409.6 | 12.7 | 424.7 | 423.6 | 876.5 | 8,765 | +28.2 MB (3.21%) |
| `partB_batch16_t16_v8_512m_rep0` | 320,000 | 331.2 | 409.6 | 11.3 | 422.6 | 421.5 | 874.8 | 2,734 | +30.7 MB (3.5%) |
| `partB_batch64_t16_v8_512m_rep0` | 320,000 | 331.2 | 348.2 | 3.0 | 352.4 | 351.3 | 718.3 | 2,245 | +14.7 MB (2.04%) |
| `partB_point_c128_v4_1m_rep0` | 100,000 | 103.5 | 409.6 | 0.0 | 108.6 | 0.0 | 1131.1 | 11,311 | +1022.4 MB (90.4%) |
| `partB_batch64_t16_v4_1m_rep0` | 320,000 | 331.2 | 348.2 | 0.0 | 345.1 | 0.0 | 948.6 | 2,965 | +603.5 MB (63.62%) |

*(All byte columns in Part B use decimal SI MB `10^6 B` so `logical_kv`, `commit_bytes`, `on_disk`, and `nvme_write_bytes` add up directly.)*

---

## Part C: 1 / 2 / 4 Local SSD Scaling (`v8_512m`, 60 Formal Runs, 5 Reps)

| Workload | `1ssd` TPS (BW `bench` / `el`) | `2ssd` TPS (BW `bench` / `el`) | `4ssd` TPS (BW `bench` / `el`) | `2/1` | `4/1` | `4/2` | `1ssd` MiB | `2ssd` MiB | `4ssd` MiB |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point_c16` | 32,933.7 (337.6 / 324.5) | 40,171.5 (632.8 / 602.0) | 48,746.9 (451.7 / 424.6) | 1.220× | 1.480× | 1.213× | 1,026.6 | 1,575.3 | 926.6 |
| `point_c32` | 34,799.7 (338.0 / 324.1) | 42,351.7 (693.1 / 657.1) | 81,821.8 (720.9 / 653.3) | 1.217× | 2.351× | 1.932× | 972.8 | 1,636.6 | 881.0 |
| `point_c128` | 36,652.1 (338.1 / 323.5) | 46,069.4 (695.4 / 656.8) | **146,578.0** (1,221.1 / 1,037.2) | 1.257× | **3.999×** | 3.182× | 921.7 | 1,505.5 | 833.1 |
| `batch64_t16` | 142,235.3 (340.8 / 314.4) | 188,238.8 (713.1 / 646.2) | **617,752.3** (1,323.7 / 956.2) | 1.323× | **4.343×** | 3.282× | 766.7 | 1,212.3 | 685.6 |

---

## Next Steps

1. **Z3 high-performance SSD baseline**: Run the frozen `main` V8 engine configuration against RocksDB `v11.14.0` on a Z3 Local SSD host to separate hardware-tier gains from software optimization gains.
2. **#763 qualification**: Evaluate existing #763 optimizations (Worker CPU Affinity, prepare parallelism, hot-path allocations, ready-scan elimination).
3. **Extent Zero Initialization A/B**: Isolate and test removing/deferring `initialized_bytes` zero-writes (`write_all_at`) to verify whether halving physical write amplification converts into higher throughput.
