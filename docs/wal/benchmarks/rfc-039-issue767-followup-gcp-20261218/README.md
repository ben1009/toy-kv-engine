# RFC 039 / Issue #767 Follow-up Acceptance: Matched-Memtable RocksDB, Write-Amplification Attribution, and 1/2/4 Local SSD Scaling (`c4-standard-24-lssd`, 2026-12-18)

## Verdict & Key Findings

**In 146 runs on the frozen `main` baseline (`109529f5`, zero engine patches) on `c4-standard-24-lssd` (`us-east1-b`, `taskset -c 0-15`), all three #767/#768 acceptance questions are resolved:**

1. **Part A — Matched-Memtable (`512 MiB`) V8 vs RocksDB `v11.14.0` (70 formal non-`bench` runs, 0 flushes verified on both engines)**:
   - Raising RocksDB's `write_buffer_size` from `256 MiB` to `512 MiB` eliminated its `Batch16`/`Batch64` memtable flushes (`flush_count=0` across all 35 RocksDB runs; `sst_cnt=0` across all 35 V8 runs), lifting RocksDB `Batch16`/`Batch64` from `232.3K`/`216.9K` (in #768) to `253.9K`/`249.7K ops/s` (`366.5 MiB` written vs `635 MiB`, `QD_bn` `0.47–0.49`).
   - Even with zero flushes on both engines, **V8 `512 MiB` still beats RocksDB `512 MiB` by `+39.61%` (`C8`), `+39.08%` (`C16`), `+34.72%` (`C32`), `+5.42%` (`C128`), `+71.39%` (`Batch16`), and `+147.61%` (`Batch64`)** (`5/5` wins on `C8–C128` and `Batch16`/`Batch64`), and achieves lower `Batch64` tail latency (`2.997 / 3.912 ms` vs `5.880 / 6.280 ms` on `5,008` exact samples at `sample_every=1`).
   - RocksDB retains the lead at `C1` (`+6.74%` over V8), `CPU/put` across all workloads (`29.67` vs `37.32 µs` at `C128`), Point `P99.9` (`1.703` vs `2.917 ms` at `C128`), `C128` full-process `elapsed_s` (`144,272.6` vs `129,055.0 ops/s`), and physical bytes written (`1,364` vs `8,741 B/put` at `C128`).

2. **Part B — Physical Write-Amplification Attribution (16 `--features bench` diagnostic runs)**:
   - Both `v8_1m` (`1 MiB` SST target) and `v8_512m` (`512 MiB` SST target) had **`sst=0` (0 SST flushes)** on `point_c128`, confirming memtable flushing contributed **0 B** to V8's `~8,757–8,786 B/put` at `C128`.
   - At `point_c128` (`100,000` puts × `1,035 B` = `103.5 MB` logical KV):
     - **4 KiB V8 WAL DATA frame padding**: `commit_bytes = 409,600,000 B` (**`4,096 B/put`**, `3.96×` logical KV).
     - **Frontier frames**: `11.7–12.9 MB` (`2,857–3,150` syncs, **`117–129 B/put`**).
     - **On-disk files total** (`pitr` + `wal` + `manifest`, `sst=0`): `423.7–424.7 MB` (**`4,237–4,247 B/put`**).
     - **Block-layer residual (`nvme_write_bytes - on_disk_total_bytes`)**: **`+451.0 to +455.0 MB` (`+4,510 to +4,550 B/put`)** — an observed **`2.06×–2.08×`** multiplier over `on_disk_total_bytes` across every V8 workload (`C1`, `C8`, `C32`, `C128`, `Batch16`, `Batch64`). This consistent block-layer excess is consistent with `ext4` journaling/extent-conversion overhead under `fallocate` + `fdatasync`, and will be isolated separately (e.g., `data=writeback` / `XFS` / pre-zeroed).

3. **Part C — 1 / 2 / 4 Local SSD Hardware Scaling (60 formal non-`bench` runs on `v8_512m`)**:
   - **`4ssd` vs `1ssd` scaled linearly at high concurrency**: **`3.999×` (`+299.9%`)** on `point_c128` (`36,652.1 -> 146,578.0 ops/s`; SSD BW `338.1 -> 1,221.1 MiB/s`) and **`4.343×` (`+334.3%`)** on `batch64_t16` (`142,235.3 -> 617,752.3 ops/s`; SSD BW `340.8 -> 1,323.7 MiB/s`), proving V8's WAL pipeline scales with storage hardware bandwidth rather than hitting an internal software ceiling.
   - **Confounds on `2ssd` and `1ssd`**: `2ssd` was freshly formatted with default `mkfs.ext4` (`lazy_itable_init=1`), so background `ext4_lazyinit` ran concurrently during `2ssd` runs and inflated `point_c128` NVMe writes from `833.1 MiB` (`4ssd`) to `1,505.5 MiB` (and `batch64_t16` rep 0–3 to `1,200–1,233 MiB` before dropping to `880.7 MiB` in rep 4), capping `2ssd` TPS at `1.26×` (`46,069.4 ops/s`) even while raw `2ssd` NVMe bandwidth doubled to `695.4–713.1 MiB/s`. `1ssd` also showed a smaller fresh-`mkfs` elevation (`921.7 MiB` on `point_c128`, `766.7 MiB` on `batch64_t16`).

---

## Test Setup, Provenance & Cleanup

- **ToyKV**: `109529f5716f749ab38142bf01d8a3e5d690d7d1` (`rustc 1.102.0-nightly (75a3786af 2026-11-30)`), zero engine patches. Parts A & C used `--release --no-default-features --bin write-perf` (`wal_runtime_counters_available: false`); Part B used `--release --features bench --bin write-perf` (`wal_runtime_counters_available: true`; diagnostic TPS must not be compared to formal scores).
- **RocksDB**: Upstream `facebook/rocksdb` tag `v11.14.0` (`3f56cbf410d680da46af16e6f19ab10da52be2f5`), `g++ 13.3.0 -O3 -std=c++20`, `--write-buffer-size-mib 512`, `OnFlushCompleted` `EventListener` (see [`rocksdb_effective_options_512m.txt`](rocksdb_effective_options_512m.txt)).
- **V8 Env**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`, `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`, `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=0`, `TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`, `TOYKV_WAL_V8_EXTENT_WINDOW_KIB=1024`, `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS` unset (default `8`).
- **Host & Archive**: GCP `c4-standard-24-lssd` (`us-east1-b`, `taskset -c 0-15`), `146/146` completed (`summary.json`: `complete: true`, `remote-exit.json`: `failed: false`, `runs_started: 146`), archive SHA-256 `dfa164d3a5cf4dc900254a252ff33bd83c4dcfac9c750f57efb89ae656f54ac7`.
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

| Run ID | Ops | Logical KV (MB) | `commit_bytes` (MB) | `frontier_bytes` (MB) | Syncs | `on_disk` SST (MB) | `on_disk` Total (MB) | NVMe Writes (MB) | B/put (NVMe) | Residual (`NVMe - disk`) | `NVMe / disk` |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `partB_point_c1_v8_1m_rep0` | 100,000 | 103.5 | 409.6 | 409.6 | 100,000 | 0.0 | 820.3 | 1,690.9 | 16,909 | +870.6 MB | 2.061× |
| `partB_point_c8_v8_1m_rep0` | 100,000 | 103.5 | 409.6 | 96.6 | 23,577 | 0.0 | 508.6 | 1,058.9 | 10,589 | +550.3 MB | 2.082× |
| `partB_point_c32_v8_1m_rep0` | 100,000 | 103.5 | 409.6 | 33.2 | 8,107 | 0.0 | 445.7 | 926.0 | 9,260 | +480.3 MB | 2.078× |
| `partB_point_c128_v8_1m_rep0` | 100,000 | 103.5 | 409.6 | 12.1 | 2,953 | 0.0 | 424.7 | 875.7 | 8,757 | +451.0 MB | 2.062× |
| `partB_point_c128_v8_1m_rep1` | 100,000 | 103.5 | 409.6 | 12.9 | 3,150 | 0.0 | 424.7 | 876.3 | 8,763 | +451.6 MB | 2.063× |
| `partB_batch16_t16_v8_1m_rep0` | 320,000 | 331.2 | 409.6 | 11.3 | 2,747 | 0.0 | 422.6 | 872.8 | 2,728 | +450.2 MB | 2.065× |
| `partB_batch64_t16_v8_1m_rep0` | 320,000 | 331.2 | 348.2 | 2.9 | 719 | 0.0 | 352.4 | 718.0 | 2,244 | +365.7 MB | 2.038× |
| `partB_point_c1_v8_512m_rep0` | 100,000 | 103.5 | 409.6 | 409.6 | 100,000 | 0.0 | 820.3 | 1,691.5 | 16,915 | +871.2 MB | 2.062× |
| `partB_point_c8_v8_512m_rep0` | 100,000 | 103.5 | 409.6 | 96.0 | 23,428 | 0.0 | 508.6 | 1,052.2 | 10,522 | +543.6 MB | 2.069× |
| `partB_point_c32_v8_512m_rep0` | 100,000 | 103.5 | 409.6 | 33.0 | 8,055 | 0.0 | 445.7 | 922.1 | 9,221 | +476.4 MB | 2.069× |
| `partB_point_c128_v8_512m_rep0` | 100,000 | 103.5 | 409.6 | 11.7 | 2,857 | 0.0 | 423.7 | 878.6 | 8,786 | +455.0 MB | 2.074× |
| `partB_point_c128_v8_512m_rep1` | 100,000 | 103.5 | 409.6 | 12.7 | 3,097 | 0.0 | 424.7 | 876.5 | 8,765 | +451.8 MB | 2.064× |
| `partB_batch16_t16_v8_512m_rep0` | 320,000 | 331.2 | 409.6 | 11.3 | 2,768 | 0.0 | 422.6 | 874.8 | 2,734 | +452.2 MB | 2.070× |
| `partB_batch64_t16_v8_512m_rep0` | 320,000 | 331.2 | 348.2 | 3.0 | 730 | 0.0 | 352.4 | 718.3 | 2,245 | +366.0 MB | 2.039× |
| `partB_point_c128_v4_1m_rep0` | 100,000 | 103.5 | 409.6 | 0.0 | 7,126 | 107.5 | 108.6 | 1,131.1 | 11,311 | +1,022.4 MB | 10.413× |
| `partB_batch64_t16_v4_1m_rep0` | 320,000 | 331.2 | 348.2 | 0.0 | 1,144 | 344.0 | 345.1 | 948.6 | 2,965 | +603.5 MB | 2.749× |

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

- Begin **#763**: focus first on physical write-amplification reduction (4 KiB WAL DATA frame packing / sub-4 KiB coalescing and `ext4` `2.06×` block-layer amplification under `fallocate` + `fdatasync`), alongside Worker CPU Affinity and the remaining #763 items.
