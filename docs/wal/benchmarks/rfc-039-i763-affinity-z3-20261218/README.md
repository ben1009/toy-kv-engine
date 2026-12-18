# RFC 039 / Issue #763 P0.2: Worker CPU Affinity Diagnostic A/B (`z3-highmem-16-highlssd`, 2026-12-18)

> **Diagnostic build notice**: All 18 runs in this study used `--release --features bench` (`wal_runtime_counters_available: true`) so both arms share the same diagnostic binary and `TOYKV_BENCH_IO_WORKER_CPU` / `TOYKV_BENCH_IOWQ_AFFINITY` controls. These figures are for **within-build A/B comparison** and must **not** be reported as unprofiled Release scores.

## Verdict & Key Findings

**In 18 counterbalanced diagnostic runs on `z3-highmem-16-highlssd` (`us-east1-b`, `1ssd` clean `ext4`, commit `86683de5`, `taskset -c 0-15`), pinning the WAL I/O worker thread to CPU 0 (`TOYKV_BENCH_IO_WORKER_CPU=0`, `TOYKV_BENCH_IOWQ_AFFINITY=all`) improved single-writer `point_c1` performance but was throughput-neutral at `point_c16` and `point_c128`:**

1. **`point_c1` (single-writer latency-sensitive path)**:
   - Pinning improved `bench_s` throughput by **`+8.97%`** (`9,988.8` → **`10,885.0` ops/s**, `3/3` wins; `elapsed_s` **`+8.85%`**), reduced `CPU/put` by **`-7.93%`** (`64.58` → **`59.14 µs`**), lowered `P50`/`P99`/`P99.9` by **`-7.86%`** / **`-11.92%`** / **`-12.83%`** (`0.199` → `0.181 ms` `P99`, `0.246` → `0.214 ms` `P99.9`), and reduced voluntary context switches (`713,667` → **`621,693`**, `-12.9%`).
2. **`point_c16` and `point_c128` (concurrent paths)**:
   - `point_c16`: **`-0.71%`** paired `bench_s` TPS (`76,134.1` → `75,593.5` ops/s, `1/3` wins), `-3.18%` `CPU/put`, `-4.20%` `P99`, `+2.97%` `P99.9`, and `-28.4%` `worker_eventfd_writes` (`18,195` → `13,019`).
   - `point_c128`: **`+0.03%`** paired `bench_s` TPS (`148,189.0` → `148,649.9` ops/s, `2/3` wins), `-0.89%` `CPU/put`, `+1.93%` `P99`, `+1.35%` `P99.9`, and `vcsw` `85,182` → `90,345`.
3. **Large increase in involuntary context switches (`involuntary_ctx_switches`)**:
   - Pinning caused process-wide `ivcsw` to jump from **`14` → `129,766`** at `point_c1`, **`160` → `41,561`** at `point_c16`, and **`171` → `16,014`** at `point_c128`.
   - **Pinning is not core isolation**: `TOYKV_BENCH_IO_WORKER_CPU=0` pinned only the WAL I/O worker thread to CPU 0, while CPU 0 remained inside `taskset -c 0-15` and `TOYKV_BENCH_IOWQ_AFFINITY=all` for Tokio workers and `io-wq`. This jump is a suspected CPU-0 contention effect (not yet proven without per-thread scheduling telemetry).
4. **Decision**: Keep Worker CPU affinity **`bench`-only / deferred** for now rather than promoting it to a production default, since it does not move the `point_c16` / `point_c128` throughput ceiling on this 16-vCPU Z3 host.

---

## Test Setup, Provenance & Cleanup

- **Commit & Binary**: `86683de5f5d8d310fd7f4cd53178ae854d7b7d24` (`rustc 1.102.0-nightly (75a3786af 2026-11-30)`), `--release --features bench --package kv-engine --bin write-perf` (`wal_runtime_counters_available: true`).
- **Frozen V8 Env**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`, `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`, `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=0`, `TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`, `TOYKV_WAL_V8_EXTENT_WINDOW_KIB=1024`, `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS` unset (default `8`), `--target-sst-size 536870912 --memtable-limit 4`.
- **A/B Variable**:
  - `unpinned`: `TOYKV_BENCH_IO_WORKER_CPU`, `TOYKV_BENCH_IOWQ_AFFINITY`, `TOYKV_BENCH_IOWQ_DEBUG` unset.
  - `pinned`: **combined** setting of `TOYKV_BENCH_IO_WORKER_CPU=0` + `TOYKV_BENCH_IOWQ_AFFINITY=all` + `TOYKV_BENCH_IOWQ_DEBUG=1`, **without** isolating CPU 0 from Tokio worker threads or `io-wq` (confirmed via `"benchmark WAL I/O worker pinned to CPU 0"` on `stderr` in all 9 `pinned` runs and absent in all 9 `unpinned` runs).
- **Host, Storage & Provisioning**: GCP `z3-highmem-16-highlssd` (`us-east1-b`, Intel Xeon Platinum 8481C Sapphire Rapids, 16 vCPUs, 128 GiB RAM, `taskset -c 0-15`), `1ssd` (`/dev/nvme1n1`, `3,000 GiB` Titanium NVMe SSD) formatted with `mkfs.ext4 -F -q -E lazy_itable_init=0,lazy_journal_init=0` and verified `ext4lazyinit`-free prior to warmup and formal runs. Note: `z3-highmem-16-highlssd` requires `on_host_maintenance = "MIGRATE"` (applied in the temporary Terraform scratch copy only; tracked `infra/` files remain unchanged).
- **Measurement Boundaries**: `CPU/put` reflects `write-perf`'s measured workload-window `process_cpu_user_ms + process_cpu_system_ms` (full-process `wait4` CPU is also archived in `runs.csv`). `/proc/diskstats` deltas span the full child process (`elapsed_s`), so `SSD BW el` (`nvme_write_mib / elapsed_s`) is the full-process average while `SSD BW bench` (`nvme_write_mib / bench_s`) normalizes full-process writes by `bench_s`.
- **Archive & Verification**: `18/18` runs completed (`summary.json`: `complete: true`, `remote-exit.json`: `failed: false, runs_started: 18`), `sst_count = 0` across all 18 runs; archive SHA-256 `fde78ce367150be8c3f2ba039ced93bf00dec1a56bcbe4fe6985477fcf36ff98`.
- **Cloud cleanup**: All 5 temporary Terraform-managed GCP resources were destroyed and verified absent (`[]` across `instances`, `disks`, `firewall-rules`, `networks`, and `networks subnets`).

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 18 diagnostic run records, `/proc/diskstats`, context switches, and `worker_eventfd_writes`
- [`run_affinity.py`](run_affinity.py) — benchmark runner (archived verbatim as executed)

---

## Diagnostic Results (18 Runs, 3-Rep Medians & Paired `pinned / unpinned`)

| Workload | Arm | TPS `bench_s` | TPS `elapsed_s` | Paired `pinned / unpinned` (Wins) | CPU/put (µs) | P50 (ms) | P99 (ms) | P99.9 (ms) | NVMe MiB | B/put | `QD_bn` | SSD BW `bench` / `el` (MiB/s) | `vcsw` | `ivcsw` |
| :--- | :--- | ---: | ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point_c1` | `unpinned` | 9,988.8 | 9,878.4 | — | 64.58 | 0.093 | 0.199 | 0.246 | 1,622.5 | 17,013 | 0.97 | 162.1 / 160.3 | 713,667 | **14** |
| `point_c1` | `pinned` | **10,885.0** | **10,752.2** | **+8.97% (3/3)**, `el` +8.85% | **59.14** (−7.93%) | **0.085** (−7.86%) | **0.181** (−11.92%) | **0.214** (−12.83%) | 1,621.3 | 17,001 | 1.08 | 176.1 / 173.9 | **621,693** | 129,766 |
| `point_c16` | `unpinned` | **76,134.1** | **69,320.3** | — | 39.69 | 0.197 | 0.439 | **0.775** | 939.9 | 9,856 | 1.53 | 715.4 / 651.4 | 148,158 | **160** |
| `point_c16` | `pinned` | 75,593.5 | 68,631.0 | −0.71% (1/3), `el` −0.99% | **38.21** (−3.18%) | 0.197 (+0.92%) | **0.404** (−4.20%) | 0.800 (+2.97%) | 932.1 | 9,774 | 1.47 | 705.9 / 640.9 | **138,892** | 41,561 |
| `point_c128` | `unpinned` | 148,189.0 | 123,872.9 | — | 38.66 | **0.866** | **1.415** | **1.524** | 835.7 | 8,762 | 1.82 | 1,239.8 / 1,036.4 | **85,182** | **171** |
| `point_c128` | `pinned` | **148,649.9** | **124,395.2** | +0.03% (2/3), `el` −0.02% | **38.06** (−0.89%) | 0.871 (+0.58%) | 1.420 (+1.93%) | 1.621 (+1.35%) | 840.8 | 8,817 | 1.72 | 1,250.9 / 1,046.8 | 90,345 | 16,014 |
