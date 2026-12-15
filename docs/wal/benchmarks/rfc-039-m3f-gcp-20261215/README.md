# RFC 039 M3f: Async Supply Scaling & Concurrency Scaling Curve 74-Run Qualification (`c4-standard-24-lssd`, 16 vCPUs Pinned, 2026-12-15)

## Verdict & Key Finding

**Expanding `TOYKV_BENCH_V8_NATIVE_PREP_PERMITS` (`4 -> 16`) eliminated most Preparation Permit queuing (`440.84 -> 162.14 µs/put`, `-63.2%`), boosting `Async C128` (`write-perf-bench`) by `+12.28%` (`113,737 -> 126,507 ops/s`, `5/5` wins) and raising group-commit batching (`21.89 -> 27.23` `bufs/fsync`), whereas scaling Tokio workers (`4 -> 8 -> 12`) at default `prep=4` (`write-perf-prod`) yielded no throughput gain (`+0.26%` / `-1.52%`) at `+12–19%` `CPU/put` cost. On the `N = 1..128` Concurrency Scaling Curve (`prep=16`, `tokio=8`, `write-perf-bench`), throughput scaled `26.12×` (`4,746 -> 123,955 ops/s`) with super-linear doubling jumps at `N=4` (`2.10×`) and `N=32` (`2.14×`), tapering at `N=64` (`1.36×`) and `N=128` (`1.19×`, `1,030.3 MiB/s` `bench_s` BW) as `prep_wait` re-emerged (`15.40 -> 127.55 µs/put`) and SSD write bandwidth approached saturation.**

- **Stage 1 (`write-perf-bench`, `tokio=4`, `c=128`, `w=128`)**:
  - `prep=4 -> 8 -> 16`: TPS climbed **`113,737 -> 120,981 (+6.33%, 5/5) -> 126,507 ops/s (+12.28%, 5/5)`**; `prep_wait` fell `440.84 -> 281.82 -> 162.14 µs/put`, `occ` rose `55.2 -> 63.4`, `fsyncs` dropped `4,568 -> 3,673`, and `bufs/fsync` rose `21.89 -> 27.23`.
  - `prep=32`: further cut `prep_wait` (`87.30 µs/put`) and raised Blocking Executor `be_avg` (`22.41`), but TPS leveled off at `125,450 ops/s` (`+10.87%`, `5/5`).
- **Stage 2a (Formal `write-perf-prod`, `prep=4`, `c=128`, `w=128`)**:
  - `tokio=4 -> 8 -> 12`: `124,195 -> 125,173 (+0.26%, 3/5) -> 122,362 ops/s (-1.52%, 1/5)`, while `CPU/put` climbed from `55.10 µs` (`t=4`) to `61.94 µs` (`t=8`) and `65.66 µs` (`t=12`).
- **Stage 2b (`write-perf-bench`, `prep=16`, `c=128`, `w=128`)**:
  - `tokio=4 -> 8 -> 12`: `121,506 -> 124,969 (+2.94%, 5/5) -> 124,764 ops/s (+3.06%, 4/5)`, with `t=8` peaking at `129,137 ops/s` (`rep0`) and lifting `occ` (`65.4 -> 70.7`) and `bufs/fsync` (`27.99 -> 31.79`), though `t=4` included one `rep2` outlier at `68,460 ops/s`.
- **Stage 3 (`write-perf-bench`, `prep=16`, `tokio=8`, `w=128`, `N = 1..128`)**:
  - `N=1 -> 32`: `4,746 -> 77,041 ops/s` (`16.23×` speedup, `E(32) = 50.7%`), driven by group-commit amortization (`1.00 -> 12.16` `bufs/fsync`) with `prep_wait <= 0.38 µs/put`.
  - `N=64 -> 128`: `104,597 -> 123,955 ops/s` (`22.04× -> 26.12×`, `E(128) = 20.4%`), reaching `31.56` `bufs/fsync`, `occ = 70.9`, `1,030.3 MiB/s` `bench_s` BW (`QD = 3.96`), and `127.55 µs/put` `prep_wait`.

---

## Test Setup & Provenance

- **Commit**: `d2cc176699142038dc64dde3e7fdebb317417e32` (`main` after PR #728 squash-merge)
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs / 12 physical cores, Intel Granite Rapids, 4× 375 GiB Titanium Local SSDs in RAID-0 `/dev/md127`, `ext4` mounted at `/mnt/test-ssd`, `us-central1-c`)
- **CPU pinning**: `taskset -c 0-7,12-19` (8 physical cores × 2 SMT threads = 16 vCPUs, matching `c4-standard-16-lssd`)
- **Binaries**:
  - `write-perf-prod` (Stage 2a): `cargo build --release --no-default-features --package kv-engine --bin write-perf` (no `TOYKV_BENCH_*` env vars)
  - `write-perf-bench` (Stages 1, 2b, 3): `cargo build --release --features bench --package kv-engine --bin write-perf` (`--wal-sync-diagnostics`)
- **Fixed WAL env**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`
- **Common `write-perf` flags**: `--path <scratch-db> --bench wal_async_point --value-size 1024 --compaction none --wal --pitr --pitr-format v8 --wal-io-mode parallel --latency-sample-every 10 --output json`
- **Run Matrix (74 runs total)**:
  - **Stage 1 (20 `bench` runs)**: `--threads 128 --tokio-threads 4 --num 100000`, Latin square `TOYKV_BENCH_V8_NATIVE_PREP_PERMITS = [4, 8, 16, 32]` × 5 reps. Selected `best_p = 16`.
  - **Stage 2a (15 formal `prod` runs)**: `--threads 128 --num 100000`, `prep=4` (default), Latin square `--tokio-threads = [4, 8, 12]` × 5 reps.
  - **Stage 2b (15 `bench` runs)**: `--threads 128 --num 100000`, `TOYKV_BENCH_V8_NATIVE_PREP_PERMITS = 16`, Latin square `--tokio-threads = [4, 8, 12]` × 5 reps. Selected `best_tokio = 8`.
  - **Stage 3 (24 `bench` runs)**: `prep=16`, `--tokio-threads 8`, `--threads {1, 2, 4, 8, 16, 32, 64, 128}` × 3 reps (`--num 25000` for `N=1`, `50000` for `N=2`, `100000` for `N >= 4`).
- **Raw archive verification**: `74/74` completed (`summary.json`: `complete: true`, `remote-exit.json`: `failed: false`), archive SHA-256 `ef34031289a18bab3f5e760e820ec892e76bbdb4255c7eb4de9e0d7bc01160f6`.

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 74 run records, NVMe `/proc/diskstats` metrics, and `bench` pipeline counters
- [`summary_medians.csv`](summary_medians.csv) — per-stage medians, paired deltas, and Stage 3 scaling efficiency metrics

---

## Stage 1: Preparation Permit Screening (20 Runs, `write-perf-bench`, `tokio=4`, `c=128`)

| `prep_permits` | TPS (ops/s) | TPS Delta vs `p=4` (Wins) | CPU/put (µs) | P99 (ms) | P99.9 (ms) | `prep_wait` (µs/put) | `be_peak` | `be_avg` | `occ` | `fsyncs` | `bufs/fsync` |
| :---: | ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 113,737 | — | 59.75 | 2.123 | 2.386 | 440.84 | 60 | 6.29 | 55.2 | 4,568 | 21.89 |
| 8 | 120,981 | `+6.33%` (5/5) | 62.97 | 2.090 | 2.500 | 281.82 | 70 | 9.69 | 60.6 | 4,058 | 24.64 |
| **16** | **126,507** | **`+12.28%`** (5/5) | 62.00 | **2.071** | 2.758 | 162.14 | 77 | 13.61 | **63.4** | **3,673** | **27.23** |
| 32 | 125,450 | `+10.87%` (5/5) | 62.16 | 2.189 | 2.698 | **87.30** | 86 | 22.41 | 61.8 | 3,731 | 26.80 |

---

## Stage 2a & 2b: Tokio Worker Screening (`c=128`, `w=128`)

**Stage 2a — Formal Non-`bench` Release (15 Runs, `write-perf-prod`, `prep=4`)**:

| `--tokio-threads` | TPS (ops/s) | TPS Delta vs `t=4` (Wins) | CPU/put (µs) | P99 (ms) | P99.9 (ms) | BW `el / bn` (MiB/s) | QD `el / bn` |
| :---: | ---: | :---: | ---: | ---: | ---: | :---: | :---: |
| 4 | 124,195 | — | **55.10** | 1.996 | **2.257** | `909.9 / 1,045.3` | `2.84 / 3.33` |
| **8** | **125,173** | `+0.26%` (3/5) | 61.94 | **1.940** | 2.478 | `907.0 / 1,052.3` | `2.76 / 3.23` |
| 12 | 122,362 | `-1.52%` (1/5) | 65.66 | 2.027 | 2.784 | `893.2 / 1,025.9` | `2.61 / 3.09` |

**Stage 2b — `bench` Mode at `prep=16` (15 Runs, `write-perf-bench`)**:

| `--tokio-threads` | TPS (ops/s) | TPS Delta vs `t=4` (Wins) | CPU/put (µs) | P99 (ms) | P99.9 (ms) | `prep_wait` (µs/put) | `be_peak` | `be_avg` | `occ` | `fsyncs` | `bufs/fsync` |
| :---: | ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 121,506 | — | **62.35** | 2.202 | 2.608 | 144.30 | 89 | 13.68 | 65.4 | 3,573 | 27.99 |
| **8** | **124,969** | **`+2.94%`** (5/5) | 70.59 | 2.047 | **2.422** | **123.05** | 82 | 15.61 | 70.7 | 3,146 | 31.79 |
| 12 | 124,764 | `+3.06%` (4/5) | 74.02 | **2.014** | 2.645 | 133.02 | 89 | 16.40 | **71.9** | **3,104** | **32.22** |

---

## Stage 3: Concurrency Scaling Curve (24 Runs, `write-perf-bench`, `prep=16`, `tokio=8`, `w=128`)

`Speedup = TPS(N) / TPS(1)`, `E(N) = TPS(N) / (N × TPS(1))`, `Doubling = TPS(N) / TPS(N/2)`, and adjacent doubling scaling efficiency `S(N/2) = TPS(N) / (2 × TPS(N/2))`. Values are taken directly from [`summary_medians.csv`](summary_medians.csv).

| `N` (Tasks) | TPS (ops/s) | Speedup | `E(N)` | Doubling | `S(N/2)` | CPU/put (µs) | P50 (ms) | P99 (ms) | P99.9 (ms) | BW `el / bn` (MiB/s) | QD `el / bn` | `prep_wait` (µs) | `occ` | `fsyncs` | `bufs/fsync` |
| :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: | ---: |
| 1 | 4,746 | 1.00× | 100.0% | — | — | 122.84 | 0.180 | 1.015 | 1.594 | `75.46 / 76.80` | `0.41 / 0.42` | 0.16 | 0.5 | 25,000 | 1.00 |
| 2 | 6,223 | 1.31× | 65.6% | 1.31× | 65.6% | 85.80 | 0.283 | 1.091 | 1.446 | `97.42 / 98.77` | `0.67 / 0.68` | 0.15 | 1.2 | 33,239 | 1.50 |
| 4 | 13,099 | 2.76× | 69.0% | **2.10×** | **105.2%** | 62.02 | 0.208 | 1.066 | 1.519 | `140.59 / 143.57` | `0.82 / 0.83` | 0.15 | 2.4 | 34,230 | 2.92 |
| 8 | 19,319 | 4.07× | 50.9% | 1.47× | 73.7% | **54.74** | 0.390 | 1.258 | 1.654 | `181.58 / 187.18` | `1.40 / 1.45` | 0.17 | 5.4 | 22,737 | 4.40 |
| 16 | 35,923 | 7.57× | 47.3% | 1.86× | 93.0% | 56.27 | 0.381 | 1.428 | 1.981 | `308.25 / 325.68` | `1.92 / 2.02` | 0.20 | 11.2 | 13,098 | 7.63 |
| 32 | 77,041 | 16.23× | 50.7% | **2.14×** | **107.2%** | 65.00 | 0.342 | 1.193 | 2.181 | `612.46 / 673.61` | `1.85 / 2.07` | 0.38 | 22.0 | 8,222 | 12.16 |
| 64 | 104,597 | 22.04× | 34.4% | 1.36× | 67.9% | 68.21 | 0.542 | 1.429 | 1.989 | `761.37 / 888.84` | `2.39 / 2.79` | 15.40 | 40.2 | 4,857 | 20.59 |
| 128 | **123,955** | **26.12×** | 20.4% | 1.19× | 59.3% | 69.73 | 1.001 | 2.028 | 3.074 | **`886.67 / 1,030.27`** | **`3.35 / 3.96`** | 127.55 | **70.9** | **3,169** | **31.56** |

### Caveats & Scope Boundaries

1. **Stage 3 scaling curve uses `--features bench`, not unprofiled production**: Only Stage 2a used `write-perf-prod` (`--no-default-features`); Stages 1, 2b, and 3 used `write-perf-bench --wal-sync-diagnostics` (`TOYKV_BENCH_V8_NATIVE_PREP_PERMITS` is currently `bench`-gated in `kv-engine/src/mvcc.rs`). Therefore, Stage 3 cannot serve as final proof of unprofiled production scaling and requires non-`bench` Release verification (`M3g`).
2. **Single-rep outliers**:
   - `stage2b_prep_p16_t4_c128_rep2`: dropped to `68,460 ops/s` (vs `119,883–125,526 ops/s` across the other 4 reps) with anomalous CPU (`CPU/put = 184.43 µs`, `System CPU = 14,795.84 ms`, `User CPU = 3,647.51 ms`). Because the 5-rep paired median is insensitive to a single outlier, this anomaly did not materially skew the reported Stage 2b median paired delta.
   - `stage1_prep_p4_t4_c128_rep0`: dropped to `98,627 ops/s` (vs `112,990–114,341 ops/s` across reps `1–4`).
   - `stage3_scale_p16_t8_c16_rep2`: reached `45,827 ops/s` (vs `35,672` / `35,923 ops/s` in reps `0–1`).
3. **Short high-concurrency run durations**: `N >= 32` runs lasted `0.90–1.50 s` (`elapsed_s`) because V8 segment rotation under sustained load is still deferred; `>= 30 s` steady-state stability remains unverified.
4. **Production defaults unchanged**: `DEFAULT_PARALLEL_INFLIGHT_TICKETS=32`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, and `DEFAULT_V8_NATIVE_PREP_PERMITS=4` remain the production defaults.

---

## Next Steps

1. **M3g — Production Concurrency Scaling (`120` non-`bench` Release runs)**: Expose `TOYKV_WAL_V8_NATIVE_PREP_PERMITS` in non-`bench` builds (keeping default `4`), and sweep `Tokio Tasks = {1, 2, 4, 8, 16, 32, 64, 128}` × `Preparation Permits = {4, 8, 16}` × `5` reps (`120` runs) at `Tokio Workers = 4`, `Ticket Window = 128`, `MaxBatch = 1`.
2. **Scaling efficiency target**: Evaluate both cumulative `E(N) = TPS(N) / (N × TPS(1))` and adjacent doubling efficiency `S(N) = TPS(2N) / (2 × TPS(N))` (targeting `S(N) >= 80%` in pre-hardware-saturation regimes), focusing on why per-request cycle time grows past `N=32` (`415 -> 612 -> 1,033 µs`). Keep `w=128` (deferring `w=256`), keep `Tokio Workers = 4`, and do not pursue Hybrid.
