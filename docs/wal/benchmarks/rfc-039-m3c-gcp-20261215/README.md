# RFC 039 M3c: 4× SSD Bandwidth Validation (`c4-standard-24-lssd`, 16 vCPUs Pinned, 2026-12-15)

## Verdict & Key Finding

**`Async C32` was constrained by the `660 MiB/s` 2-SSD write-bandwidth ceiling on `c4-standard-16-lssd`, whereas `Point32` / `Point64` remain bounded by synchronous closed-loop pipeline latency / concurrency limits rather than disk write bandwidth.**

- **`fio` direct-write verification** on 4× NVMe Local SSD RAID-0 (`/mnt/test-ssd`) measured **`1,340.64 MiB/s`** (`1 MiB`) and **`1,340.97 MiB/s`** (`16 KiB`, `85,822.2 IOPS`) — ~2× the `660 MiB/s` `c4-standard-16-lssd` ceiling.
- With compute pinned to **16 vCPUs (`taskset -c 0-7,12-19`, 8 physical cores × 2 SMT)** to match `c4-standard-16-lssd`:
  - **`Async C32`** (`MaxBatch=1`) jumped **`+15.46%`** from `77,132` (`c4-16`) to **`89,057 ops/s`**, pushing device write rate to **`700.7 MiB/s`** and cutting `P99` by **`-30.07%`** (`1.297 ms` → `0.907 ms`).
  - **`Point32`** remained flat at **`76,176`** (`MaxBatch=1`) / **`75,445`** (`MaxBatch=8`) ops/s (`613.7–625.4 MiB/s`), essentially unchanged from `c4-standard-16-lssd` (`75,029` / `76,456`).
  - **`Point64`** (`MaxBatch=8` vs `1`) gained **`+5.56%`** (`76,446` vs `72,423`, `5/5` wins) and cut `P99` by **`-48.34%`** (`2.752 ms` → `1.434 ms`), yet still plateaued at **`~76.4K ops/s`** (`608.6 MiB/s`).

---

## Test Setup & Provenance

- **Commit**: `5fc1133cad3464dc0bde81af91d6406470e02d15` (`main`, identical binary build to M3b)
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs / 12 physical cores, Intel Granite Rapids, 4× 375 GiB Titanium Local SSDs in RAID-0 `/dev/md127`, `ext4` mounted at `/mnt/test-ssd`, `us-central1-c`)
- **CPU pinning**: `taskset -c 0-7,12-19` (8 physical cores × 2 SMT threads = 16 vCPUs, verified via `lscpu`)
- **Binary**: `cargo build --package kv-engine --bin write-perf --release --no-default-features` (`TOYKV_BENCH_*` unset, `TOYKV_WAL_V8_DURABILITY_MODE=native_async`)
- **Common `write-perf` flags**: `--value-size 1024 --compaction none --wal --pitr --pitr-format v8 --wal-io-mode parallel --latency-sample-every 10 --output json`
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

| Workload | MaxBatch | M3b (`c4-16`, 2× SSD) TPS | M3c (`c4-24`, 4× SSD) TPS | TPS Change | M3b P99 (ms) | M3c P99 (ms) | P99 Change |
| :--- | :---: | ---: | ---: | :---: | ---: | ---: | :---: |
| `point32` | 1 | 75,029 | 76,176 | `+1.53%` | 1.122 | 1.057 | `-5.79%` |
| `point32` | 8 | 76,456 | 75,445 | `-1.32%` | 0.982 | 0.975 | `-0.71%` |
| `async_c32` | 1 | 77,132 | **89,057** | **`+15.46%`** | 1.297 | **0.907** | **`-30.07%`** |
| `async_c32` | 8 | 76,869 | **88,017** | **`+14.50%`** | 1.283 | **0.869** | **`-32.27%`** |

*Cross-host comparisons (`M3b` vs `M3c`) are indicative rather than paired same-host tests; `c4-standard-24-lssd` was pinned to 8 physical cores × 2 SMT (`taskset -c 0-7,12-19`) to isolate SSD scaling from vCPU count.*

---

## Next Steps

1. Keep `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1` as the default (in M3c, `MaxBatch=8` helped `Point64` recover from lock-contention degradation `+5.56%`, `P99 -48.34%`, without breaking the `~76.4K` ceiling).
2. Focus next optimization / attribution on why synchronous `Point32` and `Point64` remain capped at `~76.4K ops/s` (`~610–625 MiB/s`) while `Async C32` reaches `89.1K ops/s` (`700.7 MiB/s`) on the same 16 vCPUs and 4× SSDs (e.g., `MAX_PARALLEL_INFLIGHT_TICKETS=32`, synchronous thread wakeup/publication latency, and closed-loop per-thread cycle time).
