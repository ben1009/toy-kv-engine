# RFC 039 M3c: 4× SSD Bandwidth Validation (`c4-standard-24-lssd`, 16 vCPUs Pinned, 2026-12-15)

## Verdict & Key Finding

**Strong evidence indicates that SSD write bandwidth on `c4-standard-16-lssd` was an important limiting factor for `Async C32`, whereas `Point32` / `Point64` remain bounded by synchronous closed-loop pipeline latency / concurrency limits rather than sequential SSD write bandwidth.** (Because M3b and M3c ran on different hosts and availability zones, and `fio` measures high-QD direct writes without WAL `fsync` semantics, SSD bandwidth saturation on M3b is not strictly proven.)

- **`fio` direct-write verification** on 4× NVMe Local SSD RAID-0 (`/mnt/test-ssd`) measured **`1,340.64 MiB/s`** (`1 MiB`) and **`1,340.97 MiB/s`** (`16 KiB`, `85,822.2 IOPS`) — ~2× the `660 MiB/s` published `c4-standard-16-lssd` ceiling.
- With compute pinned to **16 vCPUs (`taskset -c 0-7,12-19`, 8 physical cores × 2 SMT)** to match `c4-standard-16-lssd`:
  - **`Async C32`** (`MaxBatch=1`) increased **`+15.46%`** from `77,132` (`c4-16`) to **`89,057 ops/s`**, pushing unified device write rate (`nvme_write_mib / elapsed_s`) from `614.4` to **`700.7 MiB/s`** and cutting `P99` by **`-30.07%`** (`1.297 ms` → `0.907 ms`), though `P99.9` regressed **`+42.43%`** (`1.645 ms` → `2.343 ms`; `MaxBatch=8` improved `P99.9` to `1.481 ms`).
  - **`Point32`** remained flat at **`76,176`** (`MaxBatch=1`) / **`75,445`** (`MaxBatch=8`) ops/s (`625.3` / `613.7 MiB/s`), essentially unchanged from `c4-standard-16-lssd` (`75,029` / `76,456` ops/s; `619.8` / `604.3 MiB/s`).
  - **`Point64`** (`MaxBatch=8` vs `1`) gained **`+5.56%`** (`76,446` vs `72,423`, `5/5` wins) and cut `P99` by **`-48.34%`** (`2.752 ms` → `1.434 ms`) and `P99.9` from `3.913` to `2.102 ms`, yet still plateaued at **`~76.4K ops/s`** (`608.6 MiB/s`).

---

## Test Setup & Provenance

- **Commit**: `5fc1133cad3464dc0bde81af91d6406470e02d15` (`main`, identical binary build to M3b)
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs / 12 physical cores, Intel Granite Rapids, 4× 375 GiB Titanium Local SSDs in RAID-0 `/dev/md127`, `ext4` mounted at `/mnt/test-ssd`, `us-central1-c`)
- **CPU pinning**: `taskset -c 0-7,12-19` (8 physical cores × 2 SMT threads = 16 vCPUs, verified via `lscpu`)
- **Binary**: `cargo build --package kv-engine --bin write-perf --release --no-default-features` (`TOYKV_BENCH_*` unset, `TOYKV_WAL_V8_DURABILITY_MODE=native_async`)
- **Common `write-perf` flags**: `--path /mnt/test-ssd/work/db/<run_id> --value-size 1024 --compaction none --wal --pitr --pitr-format v8 --wal-io-mode parallel --latency-sample-every 10 --output json`
- **Workloads (30 formal runs, counterbalanced `MaxBatch` `1, 8` × 5 reps each)**:
  - `point32`: `--bench wal_concurrent --threads 32 --num 100000`
  - `point64`: `--bench wal_concurrent --threads 64 --num 100000`
  - `async_c32`: `--bench wal_async_point --threads 32 --tokio-threads 4 --num 100000`
- **Raw archive verification**: `30/30` completed (`complete: true`, `failed: false`), SHA-256 `e21ab79654ddec1ebed93371cef04974ec74169d02ea67dccb036fa094f8d121`

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 30 formal run records and `/proc/diskstats` metrics
- [`summary_medians.csv`](summary_medians.csv) — 5-rep medians and paired deltas vs `MaxBatch=1`

---

## `fio` Direct-Write Bandwidth Verification (`/mnt/test-ssd`)

Temporary test file `/mnt/test-ssd/fio-bw-test.bin` (`--ioengine=io_uring --direct=1 --rw=write --numjobs=4 --group_reporting`, deleted immediately after test):

| Profile | Block Size | `iodepth` | `numjobs` | Total Size | Write Bandwidth | Write IOPS | Mean Latency |
| :--- | :---: | :---: | :---: | :---: | ---: | ---: | ---: |
| `seqwrite-1m` | `1 MiB` | `64` | `4` | `4 GiB` | **1,340.64 MiB/s** | 1,340.6 | 167.24 ms |
| `seqwrite-16k` | `16 KiB` | `32` | `4` | `2 GiB` | **1,340.97 MiB/s** | 85,822.2 | 1,484.9 µs |

---

## Formal Performance Results (30 Runs, 16 vCPUs Pinned, 4× SSD)

Values are 5-rep medians; deltas are medians of per-rep paired percentage changes vs `MaxBatch=1`.

| Workload | MaxBatch | TPS (ops/s) | TPS Delta (Wins) | CPU/put (µs) | CPU Delta | P99 (ms) | P99 Delta | P99.9 (ms) | BW (MiB/s) | IOPS | QD | Write (KiB/put) |
| :--- | :---: | ---: | :---: | ---: | :---: | ---: | :---: | ---: | ---: | ---: | ---: | ---: |
| `point32` | 1 | 76,176 | — | 56.03 | — | 1.057 | — | 1.448 | 625.4 | 56,378 | 1.75 | 9.09 |
| `point32` | 8 | 75,445 | `-0.93%` (1/5) | 58.77 | `+4.89%` | 0.975 | `-7.33%` | 1.402 | 613.7 | 55,269 | 1.88 | 9.00 |
| `point64` | 1 | 72,423 | — | 58.49 | — | 2.752 | — | 3.913 | 601.5 | 60,046 | 1.75 | 9.17 |
| `point64` | 8 | 76,446 | `+5.56%` (5/5) | 62.37 | `+6.42%` | 1.434 | `-48.34%` | 2.102 | 608.6 | 52,011 | 1.92 | 8.88 |
| `async_c32` | 1 | **89,057** | — | 51.78 | — | **0.907** | — | 2.343 | **700.7** | 57,367 | 1.76 | 8.94 |
| `async_c32` | 8 | **88,017** | `-1.41%` (2/5) | 53.60 | `+3.60%` | **0.869** | `-3.90%` | 1.481 | **698.2** | 61,307 | 1.86 | 8.96 |

---

## M3b (2× SSD `c4-16`) vs M3c (4× SSD `c4-24`, 16 vCPU Pinned)

Using the unified `nvme_write_mib / elapsed_s` device-accounting window across both studies (note: M3b's README also reported `669.2–672.3 MiB/s` derived from measurement-phase `TPS` rather than total `elapsed_s`):

| Workload | MaxBatch | M3b (`c4-16`) TPS | M3c (`c4-24`) TPS | TPS Change | M3b BW (MiB/s) | M3c BW (MiB/s) | M3b P99 (ms) | M3c P99 (ms) | P99 Change | M3b P99.9 (ms) | M3c P99.9 (ms) | P99.9 Change |
| :--- | :---: | ---: | ---: | :---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: | :---: |
| `point32` | 1 | 75,029 | 76,176 | `+1.53%` | 619.8 | 625.3 | 1.122 | 1.057 | `-5.79%` | 1.412 | 1.448 | `+2.55%` |
| `point32` | 8 | 76,456 | 75,445 | `-1.32%` | 604.3 | 613.7 | 0.982 | 0.975 | `-0.71%` | 1.209 | 1.402 | `+15.96%` |
| `async_c32` | 1 | 77,132 | **89,057** | **`+15.46%`** | 614.4 | **700.7** | 1.297 | **0.907** | **`-30.07%`** | 1.645 | **2.343** | **`+42.43%`** |
| `async_c32` | 8 | 76,869 | **88,017** | **`+14.50%`** | 613.9 | **698.1** | 1.283 | **0.869** | **`-32.27%`** | 1.556 | 1.481 | `-4.82%` |

### Caveats & Scope Boundaries

1. **Cross-host / cross-zone comparison**: M3b (`us-central1-a`) and M3c (`us-central1-c`) ran on separate VMs in different availability zones; `c4-standard-24-lssd` was pinned to 8 physical cores × 2 SMT (`taskset -c 0-7,12-19`) to isolate SSD scaling from vCPU count.
2. **`fio` vs WAL semantics**: `fio` tests high-QD direct writes (`O_DIRECT`) without WAL `fsync` ordering or durability barriers, so `1,341 MiB/s` is a raw device write-bandwidth ceiling rather than an achievable WAL commit rate.
3. **`Async C32` `P99.9` regression**: At `MaxBatch=1`, `Async C32` `P99.9` increased `+42.43%` (`1.645 ms` → `2.343 ms`) despite higher throughput and lower `P99`; `MaxBatch=8` returned `P99.9` to `1.481 ms`.
4. **Short run duration**: Each 100k-put run lasted only `~1.25–1.50 s` (`elapsed_s`), making results sensitive to startup, file initialization, and short-window scheduling variance. Subsequent qualification runs should target `>= 30 s` steady-state windows.

---

## Next Steps (M3d — Ticket Window Scaling)

1. Keep `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1` and `MAX_PARALLEL_INFLIGHT_TICKETS=32` as the production defaults (in M3c, `MaxBatch=8` helped `Point64` recover `+5.56%` TPS and `-48.34%` `P99` without breaking the `~76.4K` ceiling).
2. Run **M3d — Ticket Window Scaling** (`60` runs across `Point32`, `Point64`, `Async C32`, `Async C64` × experimental ticket window `32 / 64 / 128` × `5` reps) on 4× SSD / 16 vCPU / `native_async` / `MaxBatch=1` with longer run durations (`>= 30 s`), capturing Ticket Occupancy, Ticket Full Wait, Durable Wait, Publication Wait, Wakeup Latency, and DATA QD while keeping `32` as the default.
