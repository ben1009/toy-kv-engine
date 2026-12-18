# RFC 039 Z3 High-Performance SSD Baseline: Frozen V8 PITR Parallel vs RocksDB `v11.14.0` (`z3-highmem-16-highlssd`, 2026-12-18)

## Verdict & Key Findings

**In 36 formal non-`bench` Release runs on `z3-highmem-16-highlssd` (`us-east1-b`, 16 vCPUs, 128 GiB RAM, 2 × 3,000 GiB Titanium NVMe SSDs, `taskset -c 0-15`), ToyKV's frozen `main` V8 baseline (`37258d3c`) was evaluated against matched-memtable (`512 MiB`, 0 flushes) RocksDB `v11.14.0` (`3f56cbf4`) across `2ssd` and `1ssd` configurations before starting Issue #763:**

1. **Single Titanium NVMe SSD no longer bottlenecks `point_c32` or `point_c128`**:
   - On `point_c32`, V8 rose from `87,926.4` ops/s on C4 `4ssd` ([PR #770](https://github.com/ben1009/toy-kv-engine/pull/770)) to **`113,748.0` ops/s** on Z3 `1ssd` (`+29.4%`), with `P99` dropping from `1.020 ms` to **`0.519 ms`**, beating RocksDB by **`+33.83%`** (`3/3` wins; `+29.17%` on `2ssd`).
   - On `point_c128`, V8 stayed nearly flat across Z3 `1ssd` (`148,897.1` ops/s, `1,245.9 MiB/s`), Z3 `2ssd` (`142,769.2` ops/s, `1,193.9 MiB/s`), and C4 `4ssd` (`153,613.6` ops/s), while RocksDB rose from `148,257.8` ops/s (C4 `4ssd`) to **`168,972.3` ops/s** (Z3 `1ssd`, `+14.0%`), putting V8 **`-11.78%`** (`1ssd`) and **`-15.00%`** (`2ssd`) behind RocksDB (`0/3` wins). At `QD_bn = 1.84` on `1ssd`, V8 `point_c128` is **suspected to be software/CPU- or write-amplification-bound** (`34.50 µs` CPU/put and `8,762 B/put` vs RocksDB's `29.67 µs` and `1,364 B/put`), though this is **not yet proven** because these formal non-`bench` runs did not collect CPU profiles or `--features bench` diagnostic counters.
   - On `batch64_t16`, Z3's Titanium NVMe bandwidth unlocked **`987,034.3` ops/s** (`1,338.6 MiB/s` full-process `elapsed_s` SSD BW; `2,112.9 MiB/s` normalized to `bench_s`) on `2ssd` (`+59.4%` over C4 `4ssd`'s `619,194.3` ops/s) and **`909,722.7` ops/s** (`1,271.1 MiB/s` `elapsed_s`; `1,945.2 MiB/s` `bench_s`) on `1ssd`, outperforming RocksDB (`294,679.9` / `300,053.9` ops/s) by **`+234.95%` (`3.35×`)** on `2ssd` and **`+203.19%` (`3.03×`)** on `1ssd`, with **`-58.16%` lower `P99`** and **`-71.43%` lower `P99.9`** (`2ssd`, `5,008` exact samples at `sample_every=1`).

2. **Clean `ext4` formatting (`lazy_itable_init=0,lazy_journal_init=0`) eliminated background `ext4lazyinit` write inflation**:
   - Both `2ssd` (`837.0 MiB` at `point_c128`, `684.9 MiB` at `batch64_t16`) and `1ssd` (`835.6 MiB` at `point_c128`, `684.3 MiB` at `batch64_t16`) matched C4 `4ssd` (`833.6 MiB` / `685.0 MiB`) within `<0.5%`, confirming zero `ext4lazyinit` confound.
   - `2ssd / 1ssd` scaling was `0.954×` (`point_c32`), `0.959×` (`point_c128`), and `1.085×` (`batch64_t16`) for V8 (suspected slight `mdadm` RAID-0 / multi-device overhead when a single Titanium SSD is not saturated — not yet isolated), and `0.982×–1.000×` for RocksDB.

---

## Test Setup, Provenance & Cleanup

- **ToyKV**: `37258d3c5e98037c887804a862dcd511081f8c8e` (`rustc 1.102.0-nightly (75a3786af 2026-11-30)`), `--release --no-default-features --package kv-engine --bin write-perf` (`wal_runtime_counters_available: false`), zero engine patches.
- **RocksDB**: Upstream `facebook/rocksdb` tag `v11.14.0` (`3f56cbf410d680da46af16e6f19ab10da52be2f5`), `g++ (Ubuntu 13.3.0-6ubuntu2~24.04.2) 13.3.0 -O3 -std=c++20`, `--write-buffer-size-mib 512`, `OnFlushCompleted` `EventListener` (see [`rocksdb_effective_options_512m.txt`](rocksdb_effective_options_512m.txt)).
- **Frozen V8 Env**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`, `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`, `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=0`, `TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`, `TOYKV_WAL_V8_EXTENT_WINDOW_KIB=1024`, `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS` unset (default `8`).
- **Host, Storage & Provisioning**: GCP `z3-highmem-16-highlssd` (`us-east1-b`, Intel Xeon Platinum 8481C Sapphire Rapids, 16 vCPUs, 128 GiB RAM, Linux `7.0.0-1021-gcp`, `taskset -c 0-15`), `2 × 3,000 GiB` Titanium NVMe SSDs (`nvme1n1`, `nvme2n1`; `2ssd` via `/dev/md127`, `1ssd` via `/dev/nvme1n1`), both formatted with `mkfs.ext4 -F -q -E lazy_itable_init=0,lazy_journal_init=0` and verified `ext4lazyinit`-free prior to warmup and formal runs. Note: `z3-highmem-16-highlssd` requires `on_host_maintenance = "MIGRATE"` (applied in the temporary Terraform scratch copy only; tracked `infra/` files remain unchanged).
- **Timing, CPU, Bandwidth & Cross-Platform Boundaries**:
  - **Timing-start difference**: `rocksdb_bench_v2.cpp` starts its `bench_s` timer after a thread barrier (excluding `pthread_create` overhead), whereas ToyKV `write-perf` starts `Instant::now()` before spawning writer threads/tasks (thread/task creation overhead is small relative to `bench_s` and is captured inside `elapsed_s` for both).
  - **CPU/put interval difference**: ToyKV `write-perf` reports `process_cpu_*_ms` over the measured workload window, whereas `rocksdb_bench_v2.cpp` reports `getrusage(RUSAGE_SELF)` from process start through percentile calculation; `CPU/put` therefore reflects slightly different process scopes (full-process `wait4` CPU is also archived in `runs.csv`).
  - **SSD bandwidth interval**: `/proc/diskstats` deltas span the full child process (`elapsed_s`), so `SSD BW el` (`nvme_write_mib / elapsed_s`) is the true full-process average, while `SSD BW bench` (`nvme_write_mib / bench_s`) normalizes full-process writes by `bench_s`.
  - **Cross-CPU-platform comparison limit**: `z3-highmem-16-highlssd` (Intel Sapphire Rapids, 16 vCPUs, 128 GiB RAM, Titanium NVMe SSDs) and `c4-standard-24-lssd` (from [PR #770](https://github.com/ben1009/toy-kv-engine/pull/770), `taskset -c 0-15`, different host class/CPU generation and standard Local SSDs) differ in CPU platform, memory, and storage tier; C4 vs Z3 comparisons therefore reflect combined host and storage differences rather than SSD tier alone.
- **Archive & Verification**: `36/36` formal runs completed (`summary.json`: `complete: true`, `remote-exit.json`: `failed: false, runs_started: 36`), `sst_count = 0` across all 36 runs and `flush_count = 0` across all 18 RocksDB runs; archive SHA-256 `9c5ad407559a12567916cb21fca39635e54225e6949e76bd4c7e6e1baa9bbffe`.
- **Cloud cleanup**: All 5 temporary Terraform-managed GCP resources were destroyed and verified absent (`[]` across `instances`, `disks`, `firewall-rules`, `networks`, and `networks subnets`).

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 36 formal run records and `/proc/diskstats` metrics
- [`rocksdb_effective_options_512m.txt`](rocksdb_effective_options_512m.txt) — effective RocksDB `11.14.0` DB/Write options dump
- [`rocksdb_bench_v2.cpp`](rocksdb_bench_v2.cpp) — RocksDB `v11.14.0` driver (`512 MiB` write buffer & `OnFlushCompleted` listener, archived verbatim)
- [`run_z3.py`](run_z3.py) — Z3 benchmark runner (archived verbatim as executed)

---

## Z3 Formal Results (36 Runs, 3-Rep Medians & Paired `V8 / RocksDB`)

| Tier | Workload | Arm | TPS `bench_s` | TPS `elapsed_s` | `V8 / RDB` (Wins) | CPU/put (µs) | P99 (ms) | P99.9 (ms) | Samples | NVMe Writes | Total MiB | B/put | `QD_bn` | SSD BW `bench` / `el` (MiB/s) |
| :--- | :--- | :--- | ---: | ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `2ssd` | `point_c32` | `v8_512m` | **108,459.1** | **95,021.2** | **1.292× (+29.17%, 3/3)** | 34.02 | 0.538 | 0.939 | 10,000 | 48,336 | 884.0 | 9,270 | 1.47 | **959.1 / 840.3** |
| `2ssd` | `point_c32` | `rocksdb_512m` | 83,964.6 | 82,848.0 | — | **28.33** | **0.483** | **0.891** | 10,016 | **18,594** | **210.5** | **2,207** | **1.01** | 176.7 / 174.4 |
| `2ssd` | `point_c128` | `v8_512m` | 142,769.2 | 120,044.4 | 0.850× (−15.00%, 0/3) | 35.14 | 1.450 | **1.596** | 10,000 | 27,176 | 837.0 | 8,777 | 1.57 | **1,193.9 / 1,003.8** |
| `2ssd` | `point_c128` | `rocksdb_512m` | **167,292.1** | **162,429.2** | — | **29.79** | **1.185** | 1.705 | 10,112 | **4,922** | **130.1** | **1,364** | **0.92** | 217.6 / 211.3 |
| `2ssd` | `batch64_t16` | `v8_512m` | **987,034.3** | **625,445.4** | **3.350× (+234.95%, 3/3)** | 4.96 | **1.539** | **1.753** | 5,008 | **8,974** | 684.9 | 2,244 | 1.93 | **2,112.9 / 1,338.6** |
| `2ssd` | `batch64_t16` | `rocksdb_512m` | 294,679.9 | 287,218.2 | — | **3.27** | 3.677 | 5.895 | 5,008 | 11,013 | **366.4** | **1,201** | **1.50** | 337.4 / 328.8 |
| `1ssd` | `point_c32` | `v8_512m` | **113,748.0** | **98,947.6** | **1.338× (+33.83%, 3/3)** | 33.45 | 0.519 | **0.924** | 10,000 | 49,327 | 884.6 | 9,275 | 1.66 | **1,005.2 / 874.4** |
| `1ssd` | `point_c32` | `rocksdb_512m` | 83,935.2 | 82,838.9 | — | **28.26** | **0.495** | 0.932 | 10,016 | **18,360** | **210.7** | **2,209** | **1.00** | 177.2 / 174.9 |
| `1ssd` | `point_c128` | `v8_512m` | 148,897.1 | 124,422.4 | 0.882× (−11.78%, 0/3) | 34.50 | 1.372 | **1.487** | 10,000 | 26,642 | 835.6 | 8,762 | 1.84 | **1,245.9 / 1,041.1** |
| `1ssd` | `point_c128` | `rocksdb_512m` | **168,972.3** | **163,692.0** | — | **29.67** | **1.133** | 1.669 | 10,112 | **4,722** | **130.1** | **1,364** | **0.97** | 219.8 / 212.9 |
| `1ssd` | `batch64_t16` | `v8_512m` | **909,722.7** | **594,443.8** | **3.032× (+203.19%, 3/3)** | 5.07 | **1.587** | **1.881** | 5,008 | **8,754** | 684.3 | 2,242 | 2.83 | **1,945.2 / 1,271.1** |
| `1ssd` | `batch64_t16` | `rocksdb_512m` | 300,053.9 | 292,420.2 | — | **3.27** | 3.645 | 3.946 | 5,008 | 11,223 | **366.4** | **1,201** | **1.58** | 343.5 / 334.8 |

---

## `2ssd / 1ssd` Scaling & Comparison vs C4 `4ssd` (PR #770)

| Workload | Arm | C4 `4ssd` TPS | Z3 `1ssd` TPS | Z3 `2ssd` TPS | Z3 `2ssd / 1ssd` (`bench` / `el`) | Z3 `1ssd / C4 4ssd` | Z3 `2ssd / C4 4ssd` |
| :--- | :--- | ---: | ---: | ---: | :---: | :---: | :---: |
| `point_c32` | `v8_512m` | 87,926.4 | **113,748.0** | 108,459.1 | `0.954×` / `0.960×` | **1.294× (+29.4%)** | 1.234× (+23.4%) |
| `point_c32` | `rocksdb_512m` | 65,579.4 | 83,935.2 | **83,964.6** | `1.000×` / `1.000×` | 1.280× (+28.0%) | **1.280× (+28.0%)** |
| `point_c128` | `v8_512m` | **153,613.6** | 148,897.1 | 142,769.2 | `0.959×` / `0.965×` | 0.969× (−3.1%) | 0.929× (−7.1%) |
| `point_c128` | `rocksdb_512m` | 148,257.8 | **168,972.3** | 167,292.1 | `0.990×` / `0.992×` | **1.140× (+14.0%)** | 1.128× (+12.8%) |
| `batch64_t16` | `v8_512m` | 619,194.3 | 909,722.7 | **987,034.3** | **`1.085×` / `1.052×`** | 1.469× (+46.9%) | **1.594× (+59.4%)** |
| `batch64_t16` | `rocksdb_512m` | 249,679.9 | **300,053.9** | 294,679.9 | `0.982×` / `0.982×` | **1.202× (+20.2%)** | 1.180× (+18.0%) |

---

## Next Steps

1. **Issue #763 qualification**: Evaluate existing #763 optimizations (Worker CPU Affinity, prepare parallelism, hot-path allocations, ready-scan elimination) on this Z3 baseline.
2. **Extent Zero Initialization A/B**: Isolate and test removing/deferring `initialized_bytes` zero-writes (`write_all_at`) to verify whether halving physical write amplification (`8,762 B/put` → `~4,400 B/put`) recovers `point_c128` vs RocksDB.
