# RFC 039 M3e: Ticket Window × Batch Admission 36-Run Qualification (`c4-standard-24-lssd`, 16 vCPUs Pinned, 2026-12-15)

## Verdict & Key Finding

**At `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128` on 4× Local SSD RAID-0, removing `w=32` ticket-window starvation unlocked `M3a` Batch Admission on synchronous `Point64` (`+17.00%` TPS to `90,898 ops/s`, `5/5` wins, `P99 -38.13%`), whereas `Async C128` (`tokio-threads=4`, `DEFAULT_V8_NATIVE_PREP_PERMITS=4`) peaked at `MaxBatch=1` (`126,212 ops/s`, `912.5 MiB/s` `elapsed_s` / `1,060.2 MiB/s` `bench_s` BW) and regressed `-5.21%` to `-5.45%` (`0/5` wins) at `MaxBatch=4/8` due to shallow sequencer queue depth (`avg_batch_size = 1.56–1.57`).**

- **`Point64` (`w=128`, `--bench wal_concurrent --threads 64`)**:
  - `MaxBatch=4`: **`87,597 ops/s`** (`+13.34%` vs `MaxBatch=1` `77,690 ops/s`, `5/5` wins), cutting `P99` by **`-37.95%`** (`2.391 -> 1.448 ms`) and `P99.9` by **`-45.71%`** (`3.542 -> 1.923 ms`), at `+6.18%` `CPU/put` (`59.56 -> 63.13 µs`).
  - `MaxBatch=8`: **`90,898 ops/s`** (**`+17.00%`**, `5/5` wins), cutting `P99` by **`-38.13%`** (`2.391 -> 1.431 ms`) and `P99.9` by **`-31.27%`** (`3.542 -> 2.068 ms`), at `+9.37%` `CPU/put` (`59.56 -> 64.71 µs`).
  - Diagnostics (`write-perf-bench`): `MaxBatch=8` reached **`avg_batch_size = 6.23`** (`16,055` batches for `100,000` puts, `0` backpressure stops), cutting `fsync` count by `-41.2%` (`10,083 -> 5,930`) and raising `bufs/fsync` from `9.92` to `16.86`.
- **`Async C128` (`w=128`, `--bench wal_async_point --threads 128 --tokio-threads 4`)**:
  - `MaxBatch=1`: **`126,212 ops/s`**, `54.70 µs` `CPU/put`, `P50 1.004 ms`, `P99 1.948 ms`, `P99.9 2.507 ms`, `912.5 MiB/s` `elapsed_s` BW (`1,060.2 MiB/s` `bench_s` BW).
  - `MaxBatch=4` / `MaxBatch=8`: **`119,673`** (`-5.21%`, `0/5` wins) / **`120,325 ops/s`** (`-5.45%`, `0/5` wins), with `+2.48%` / `+1.62%` `CPU/put` and flat `P99` (`-0.64%` / `+1.32%`).
  - Diagnostics (`write-perf-bench`): Constrained by both `DEFAULT_V8_NATIVE_PREP_PERMITS = 4` (`kv-engine/src/mvcc.rs:37`, configurable `1..=64` via `TOYKV_BENCH_V8_NATIVE_PREP_PERMITS` under `--features bench`, capping concurrent Async clients entering Preparation / Blocking Executor / Sequencer Admission to at most 4) and `--tokio-threads 4`, `FlatCombinerQueue` achieved only **`avg_batch_size = 1.56–1.57`** (`0` batches of size `5–8`), adding `14.55–14.59 µs` mean queue wait (`~47.5K` waits) and `5.52–5.56 µs` combiner handoff (`~11.4K` handoffs), lowering inflight occupancy (`53.04 -> 45.16`) and increasing `fsyncs` (`4,736 -> 5,435`).

---

## Test Setup & Provenance

- **Commit**: `5de0e30aa9899f91f5b70192bb9c0f85f231c7f1` (`main` after PR #727 squash-merge)
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs / 12 physical cores, Intel Granite Rapids, 4× 375 GiB Titanium Local SSDs in RAID-0 `/dev/md127`, `ext4` mounted at `/mnt/test-ssd`, `us-central1-c`)
- **CPU pinning**: `taskset -c 0-7,12-19` (8 physical cores × 2 SMT threads = 16 vCPUs, matching `c4-standard-16-lssd`)
- **Binaries**:
  - `write-perf-prod`: `cargo build --release --no-default-features --package kv-engine --bin write-perf` (no `TOYKV_BENCH_*` env vars)
  - `write-perf-bench`: `cargo build --release --features bench --package kv-engine --bin write-perf` (`TOYKV_BENCH_V8_SEQ_HANDOFF_TRACE_CAP=4096`)
- **Fixed WAL env**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX={1,4,8}`
- **Common `write-perf` flags**: `--path <scratch-db> --value-size 1024 --compaction none --wal --pitr --pitr-format v8 --wal-io-mode parallel --latency-sample-every 10 --output json`
- **Run Matrix (36 runs total)**:
  - **30 Formal M3e runs** (`write-perf-prod`): `point64` (`--bench wal_concurrent --threads 64 --num 100000`) and `async_c128` (`--bench wal_async_point --threads 128 --tokio-threads 4 --num 100000`) × cyclic Latin square `MaxBatch = [1, 4, 8]` shifted by `rep % 3` × 5 reps.
  - **6 Diagnostic runs** (`write-perf-bench --wal-sync-diagnostics`): `point64` and `async_c128` × `MaxBatch {1, 4, 8}` × 1 rep.
  - Every run verified `exit_code == 0`, `result.ops == 100000`, and `params.v8_max_inflight_tickets == 128`.
- **Raw archive verification**: `36/36` completed (`summary.json`: `complete: true`, `remote-exit.json`: `failed: false`), archive SHA-256 `bcffb5b6a196b8d6699bf12faec1f38895839b1cf127c67b4c3d8ae6c92a669b`.

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 36 runs and `/proc/diskstats` metrics (`nvme0n1`–`nvme3n1` aggregated)
- [`summary_medians.csv`](summary_medians.csv) — 5-rep medians and paired per-rep deltas vs `MaxBatch=1`
- [`diag_summary.csv`](diag_summary.csv) — all 6 diagnostic runs (`write-perf-bench`)

---

## Formal M3e Performance Results (30 Runs, `write-perf-prod`, `w=128`)

Values are 5-rep medians; deltas are medians of per-rep paired percentage changes vs `MaxBatch=1`. `BW` and `QD` below use `elapsed_s` (matching M3c/M3d's unified accounting window); `runs.csv` and `summary_medians.csv` also report `bench_s = ops / ops_per_sec` columns (`nvme_bw_bench_mibs`, `nvme_qd_bench`).

| Workload | `MaxBatch` | TPS (ops/s) | TPS Delta (Wins) | CPU/put (µs) | CPU Delta | P50 (ms) | P99 (ms) | P99 Delta | P99.9 (ms) | P99.9 Delta | BW (MiB/s) | IOPS | QD | Write (KiB/put) |
| :--- | :---: | ---: | :---: | ---: | :---: | ---: | ---: | :---: | ---: | :---: | ---: | ---: | ---: | ---: |
| `point64` | 1 | 77,690 | — | 59.56 | — | 0.710 | 2.391 | — | 3.542 | — | 631.6 | 61,482 | 1.92 | 9.037 |
| `point64` | 4 | **87,597** | **`+13.34%`** (5/5) | 63.13 | `+6.18%` | 0.657 | **1.448** | `-37.95%` | **1.923** | `-45.71%` | 689.1 | 60,971 | 2.19 | 8.827 |
| `point64` | 8 | **90,898** | **`+17.00%`** (5/5) | 64.71 | `+9.37%` | **0.635** | **1.431** | **`-38.13%`** | 2.068 | `-31.27%` | 681.0 | 61,504 | 2.59 | 8.729 |
| `async_c128` | 1 | **126,212** | — | **54.70** | — | **1.004** | 1.948 | — | 2.507 | — | **912.5** | 64,392 | **2.64** | **8.599** |
| `async_c128` | 4 | 119,673 | `-5.21%` (0/5) | 55.54 | `+2.48%` | 1.082 | 1.936 | `-0.64%` | 2.394 | `-4.16%` | 868.8 | 69,138 | 2.62 | 8.654 |
| `async_c128` | 8 | 120,325 | `-5.45%` (0/5) | 55.53 | `+1.62%` | 1.078 | 1.941 | `+1.32%` | 2.439 | `-6.60%` | 881.6 | 69,811 | 2.58 | 8.649 |

---

## Diagnostic Runs (6 Runs, `write-perf-bench`, `w=128`)

Single-rep (`rep=0`) diagnostic runs are directional only and are reported separately from the unprofiled production runs above:

| Workload | `MaxBatch` | TPS (ops/s) | `avg_occ` | `fsyncs` | `bufs/fsync` | `avg_batch_size` | `batches` | `queue_wait` (mean µs) | `combiner_handoff` (mean µs) | `backpressure_stops` |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point64` | 1 | 68,464 | 20.20 | 10,083 | 9.92 | 1.00 | 100,000 | — | — | — |
| `point64` | 4 | 76,736 | 28.87 | 7,381 | 13.55 | 3.71 | 26,978 | 317.07 (`97,083`) | 9.20 (`24,061`) | 0 |
| `point64` | 8 | 81,220 | 34.41 | 5,930 | 16.86 | **6.23** | 16,055 | 211.10 (`96,233`) | 9.38 (`12,288`) | 0 |
| `async_c128` | 1 | 113,074 | 53.04 | 4,736 | 21.11 | 1.00 | 100,000 | — | — | — |
| `async_c128` | 4 | 109,609 | 45.62 | 5,394 | 18.54 | **1.56** | 63,912 | 14.55 (`47,487`) | 5.52 (`11,399`) | 59 |
| `async_c128` | 8 | 107,806 | 45.16 | 5,435 | 18.40 | **1.57** | 63,885 | 14.59 (`47,534`) | 5.56 (`11,419`) | 49 |

### Caveats & Scope Boundaries

1. **Short `< 2 s` 100k-put run durations**: Each run lasted `0.90–1.57 s` (`elapsed_s`) because V8 segment rotation under sustained load is still deferred; `>= 30 s` steady-state and cross-segment rotation stability remain unverified.
2. **Single-rep tail-latency variance**: Across the 5 formal reps per cell, `CPU/put` stayed tight (`58.73–59.85 µs` for `point64` `b=1`, `64.07–65.15 µs` for `point64` `b=8`, `53.71–54.94 µs` for `async_c128` `b=1`), while single reps exhibited higher `P99.9` (`point64` `b=1` up to `6.338 ms`, `point64` `b=8` up to `4.874 ms`, `async_c128` `b=4` up to `3.685 ms`).
3. **Single-rep diagnostic runs**: The 6 `write-perf-bench` runs are `rep=0` only and carry `--features bench` + `SequencerHandoffTrace` overhead.
4. **Batch Admission does not meet the default-promotion gate; defaults remain `w=32` and `MaxBatch=1`**: Although `Point64` `MaxBatch=8` improved TPS by `+17.00%` and `P99` by `-38.13%`, `CPU/put` regressed `+9.37%` (failing the CPU non-regression gate), and `Async C128` regressed `-5.21%` to `-5.45%` TPS. `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1` and `DEFAULT_PARALLEL_INFLIGHT_TICKETS=32` remain the production defaults, with Batch Admission kept as an opt-in experimental switch.

---

## Next Steps

1. **M3f — Async Supply Scaling (`35` runs, `w=128`, `MaxBatch=1`, `Async C128`, single-factor isolation)**:
   - **Tokio Scaling (`15` formal non-`bench` Release runs)**: Sweep `--tokio-threads {4, 8, 12}` × `5` reps (`prep_permits = 4`).
   - **Preparation Permit Scaling (`20` exploratory `--features bench` runs)**: Sweep `TOYKV_BENCH_V8_NATIVE_PREP_PERMITS {4, 8, 16, 32}` × `5` reps (`--tokio-threads 4`), capturing Blocking Executor `peak_active` / `avg_active_on_acquire`, Preparation Wait, Sequencer Wait, DATA QD, and Group Commit Size (followed by a formal non-`bench` Release configuration if gains are clear).
2. **Long-duration (`>= 30 s`) steady-state & matched-hardware V7/V8 Segment comparison** before promoting `w=128` or any `MaxBatch` change to default.
