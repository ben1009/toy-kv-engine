# RFC 039 M3g: Production Concurrency Scaling 120-Run Qualification (`c4-standard-24-lssd`, 16 vCPUs Pinned, 2026-12-15)

## Verdict & Key Finding

**In unprofiled non-`bench` Release builds (`write-perf-prod`, `--no-default-features`, `tokio=4`, `w=128`, `MaxBatch=1`), `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16` achieved `26.52×` concurrency scaling (`5,172.3 -> 137,174.4 ops/s` measurement-window TPS; `112,208.3 ops/s` full-process `elapsed_s` TPS; `139,719 ops/s` peak), maintaining adjacent doubling efficiency `S(N) >= 80%` across every step from `C1` to `C32` (`82.0%`, `102.1%`, `88.2%`, `90.5%`, `80.3%`) and delivering `5/5` TPS wins at `C64` (`+4.08%`, `119,358.9 ops/s`, `P99 -3.62%`) and `C128` (`+9.37%`, `137,174.4 ops/s`, `P99 -5.42%`), while `C16` `P99.9` (`+59.42%`), `C128` `P99.9` (`+14.53%`), and `C128` `CPU/put` (`+3.38%`) regressed.**

1. **`C1–C16` (Flat median TPS, but `C16` `P99.9` regresses `+59.42%`; `S(N) >= 80%` up to `C32`)**:
   - `prep_permits=16` vs `4` is flat on median TPS across `C1–C32` (`+1.77%`, `+0.79%`, `-0.74%`, `-0.71%`, `+0.45%`, `+0.08%`), and improves `C1`–`C2` `P99` (`-7.62%` / `-3.81%`). However, `C16` `P99.9` regressed **`+59.42%`** (`1.715 -> 2.712 ms` median) and `C4` `P99` increased `+5.71%`.
   - Removing `--features bench` profiling eliminated the `1->2` (`65.6%`) and `4->8` (`73.7%`) `S(N)` dips observed in M3f: in production Release, `S(N)` exceeds `80%` at every doubling step from `C1` to `C32`.
2. **`C32–C64` (`p=16` improves throughput `5/5` and cuts `P99`)**:
   - `p=8` and `p=16` both win `5/5` reps at `C64` (`+3.93%` to `117,873.0 ops/s` and `+4.08%` to `119,358.9 ops/s`, `P99 -3.62%`), pushing `bench_s` NVMe write bandwidth to **`1,015.50 MiB/s`** (`887.26 MiB/s` `elapsed_s`), while `S(32->64)` is `67.2%` (`64.4%` at `p=4`).
3. **`C64–C128` (`p=16` reaches `137.2K` measurement-window / `112.2K` `elapsed_s` TPS, approaching SSD bandwidth limits)**:
   - `p=16` wins `5/5` reps over `p=4` (`+9.37%`, `125,449.7 -> 137,174.4 ops/s` measurement-window TPS; `P99 -5.42%`; `p=8` wins `5/5`, `+6.12%` to `133,425.0 ops/s`), while `CPU/put` increased **`+3.38%`** (`55.02 -> 56.86 µs`, ~`7.8` equivalent cores out of 16 vCPUs) and `P99.9` regressed **`+14.53%`** (`2.464 -> 2.822 ms`).
   - At `C128` (`p=16`), `bench_s` NVMe write bandwidth reaches **`1,136.65 MiB/s`** (**84.8%** of `fio`'s `1,341 MiB/s` raw `O_DIRECT` ceiling) while `elapsed_s` bandwidth is **`929.77 MiB/s`** (**69.3%**) at `QD(bn) = 4.03`. This indicates the workload is approaching device bandwidth limits, without proving SSD bandwidth is the sole bottleneck (since `fio` omits WAL `fsync` ordering).

---

## Test Setup & Provenance

- **Commit**: `d66c1dc71ed7461d41320da5d49fd3e810ca073d` (`main` after PR #730 squash-merge)
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs / 12 physical cores, Intel Granite Rapids, 4× 375 GiB Titanium Local SSDs in RAID-0 `/dev/md127`, `ext4` mounted at `/mnt/test-ssd`, `us-central1-c`)
- **CPU pinning**: `taskset -c 0-7,12-19` (8 physical cores × 2 SMT threads = 16 vCPUs, matching `c4-standard-16-lssd`)
- **Binary**: `write-perf-prod` (`cargo build --release --no-default-features --package kv-engine --bin write-perf`, zero `TOYKV_BENCH_*` env vars)
- **Fixed WAL env**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS={4,8,16}`
- **Common `write-perf` flags**: `--path <scratch-db> --bench wal_async_point --tokio-threads 4 --value-size 1024 --compaction none --wal --pitr --pitr-format v8 --wal-io-mode parallel --latency-sample-every 10 --output json`
- **Run Matrix (120 formal runs)**:
  - `Tokio Tasks`: `{1, 2, 4, 8, 16, 32, 64, 128}` (`--num 25000` for `N=1`, `50000` for `N=2`, `100000` for `N >= 4`)
  - `Preparation Permits`: `{4, 8, 16}` (cyclic Latin square shifted per rep and concurrency × 5 reps)
  - Every run verified `exit_code == 0`, `result.ops == num`, `params.v8_max_inflight_tickets == 128`, and `params.v8_native_prep_permits == prep_permits`.
- **Raw archive verification**: `120/120` completed (`summary.json`: `complete: true`, `remote-exit.json`: `failed: false`), archive SHA-256 `3cf4726c4a7df59f306b8249e985ef1f3d2cee961dbd07c32ef85feb3dc29ae0`.

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 120 formal run records and `/proc/diskstats` metrics (`nvme0n1`–`nvme3n1` aggregated)
- [`summary_medians.csv`](summary_medians.csv) — 24-cell 5-rep medians, scaling efficiency metrics (`E(N)`, `S(N)`), and paired deltas vs `p=4`

---

## Formal Production Scaling Curves (120 Runs, `write-perf-prod`)

Values are 5-rep medians taken directly from [`summary_medians.csv`](summary_medians.csv); deltas are medians of per-rep paired percentage changes vs `prep_permits = 4`. `Speedup = TPS(N) / TPS(1)`, `E(N) = TPS(N) / (N × TPS(1))`, and adjacent doubling efficiency `S(N/2) = TPS(N) / (2 × TPS(N/2))`. `BW` and `QD` are shown for both `elapsed_s` (`el`) and `bench_s = ops / ops_per_sec` (`bn`).

### `prep_permits = 4` (Default)

| `N` (Tasks) | TPS (ops/s) | Speedup | `E(N)` | `S(N/2)` | CPU/put (µs) | P99 (ms) | P99.9 (ms) | BW `el / bn` (MiB/s) | QD `el / bn` |
| :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | :---: |
| 1 | 5,165.9 | 1.00x | 100.0% | — | 114.63 | 0.906 | 1.442 | `81.83 / 83.45` | `0.38 / 0.38` |
| 2 | 8,480.6 | 1.64x | 82.1% | 82.1% | 76.60 | 0.727 | 1.267 | `114.45 / 117.13` | `0.55 / 0.56` |
| 4 | 17,567.3 | 3.40x | 85.0% | 103.6% | 54.45 | 0.694 | 1.271 | `181.00 / 186.05` | `0.60 / 0.62` |
| 8 | 30,811.2 | 5.96x | 74.6% | 87.7% | 47.90 | 0.875 | 1.323 | `282.62 / 293.57` | `0.93 / 0.96` |
| 16 | 55,626.7 | 10.77x | 67.3% | 90.3% | 48.96 | 0.846 | 1.715 | `465.79 / 505.95` | `1.29 / 1.38` |
| 32 | 88,472.4 | 17.13x | 53.5% | 79.5% | 51.72 | 0.917 | 2.464 | `677.64 / 772.25` | `1.75 / 1.96` |
| 64 | 113,894.0 | 22.05x | 34.4% | 64.4% | 53.86 | 1.177 | 1.775 | `852.42 / 968.91` | `2.40 / 2.79` |
| 128 | 125,449.7 | 24.28x | 19.0% | 55.1% | 55.02 | 2.012 | 2.464 | `887.73 / 1051.27` | `2.69 / 3.11` |

### `prep_permits = 8`

| `N` (Tasks) | TPS (ops/s) | Paired vs `p=4` (Wins) | Speedup | `E(N)` | `S(N/2)` | CPU/put (µs) | P99 (ms) | P99 Delta | P99.9 (ms) | BW `el / bn` (MiB/s) | QD `el / bn` |
| :---: | ---: | :---: | ---: | ---: | ---: | ---: | ---: | :---: | ---: | :---: | :---: |
| 1 | 5,224.4 | +1.13% (3/5) | 1.00x | 100.0% | — | 111.61 | 0.798 | -14.58% | 1.308 | `82.76 / 84.99` | `0.37 / 0.38` |
| 2 | 8,074.2 | -5.45% (2/5) | 1.55x | 77.3% | 77.3% | 79.30 | 0.717 | +1.13% | 1.203 | `115.64 / 118.40` | `0.56 / 0.58` |
| 4 | 17,431.5 | -0.95% (1/5) | 3.34x | 83.4% | 107.9% | 54.70 | 0.722 | +4.35% | 1.169 | `180.69 / 184.51` | `0.63 / 0.64` |
| 8 | 30,196.9 | -1.81% (0/5) | 5.78x | 72.2% | 86.6% | 48.07 | 0.933 | +4.98% | 1.285 | `277.52 / 288.00` | `0.92 / 0.95` |
| 16 | 55,059.8 | -0.67% (2/5) | 10.54x | 65.9% | 91.2% | 49.46 | 0.872 | -0.48% | 2.068 | `462.83 / 497.91` | `1.29 / 1.39` |
| 32 | 88,466.1 | +0.25% (3/5) | 16.93x | 52.9% | 80.3% | 53.51 | 0.912 | -0.55% | 1.361 | `682.68 / 776.67` | `1.72 / 1.94` |
| 64 | 117,873.0 | +3.93% (5/5) | 22.56x | 35.3% | 66.6% | 55.83 | 1.163 | -1.61% | 1.797 | `842.77 / 997.17` | `2.36 / 2.74` |
| 128 | 133,425.0 | +6.12% (5/5) | 25.54x | 20.0% | 56.6% | 57.88 | 1.911 | -4.15% | 2.764 | `917.47 / 1109.30` | `3.23 / 3.90` |

### `prep_permits = 16`

| `N` (Tasks) | TPS (ops/s) | Paired vs `p=4` (Wins) | Speedup | `E(N)` | `S(N/2)` | CPU/put (µs) | P99 (ms) | P99 Delta | P99.9 (ms) | BW `el / bn` (MiB/s) | QD `el / bn` |
| :---: | ---: | :---: | ---: | ---: | ---: | ---: | ---: | :---: | ---: | :---: | :---: |
| 1 | 5,172.3 | +1.77% (4/5) | 1.00x | 100.0% | — | 116.22 | 0.840 | -7.62% | 1.364 | `81.59 / 83.76` | `0.36 / 0.37` |
| 2 | 8,485.9 | +0.79% (3/5) | 1.64x | 82.0% | 82.0% | 74.60 | 0.707 | -3.81% | 1.264 | `111.78 / 114.33` | `0.55 / 0.56` |
| 4 | 17,328.1 | -0.74% (2/5) | 3.35x | 83.8% | 102.1% | 53.71 | 0.704 | +5.71% | 1.214 | `178.32 / 182.11` | `0.60 / 0.62` |
| 8 | 30,580.9 | -0.71% (2/5) | 5.91x | 73.9% | 88.2% | 48.58 | 0.891 | +1.83% | 1.393 | `282.81 / 294.85` | `0.91 / 0.95` |
| 16 | 55,335.3 | +0.45% (3/5) | 10.70x | 66.9% | 90.5% | 49.49 | 0.866 | +1.49% | 2.712 | `461.54 / 501.45` | `1.28 / 1.39` |
| 32 | 88,857.3 | +0.08% (3/5) | 17.18x | 53.7% | 80.3% | 53.39 | 0.920 | +1.20% | 1.616 | `688.39 / 778.93` | `1.73 / 1.92` |
| 64 | **119,358.9** | **+4.08%** (5/5) | 23.08x | 36.1% | 67.2% | 54.95 | **1.118** | -3.62% | 1.667 | `887.26 / 1015.50` | `2.41 / 2.77` |
| 128 | **137,174.4** | **+9.37%** (5/5) | **26.52x** | **20.7%** | 57.5% | 56.86 | **1.873** | -5.42% | 2.822 | **`929.77 / 1136.65`** | **`3.36 / 4.03`** |

---

### Caveats & Scope Boundaries

1. **Single-rep outliers**:
   - `formal_c128_p4_rep1`: dropped to `96,329.35 ops/s` (vs `125,449.7` cell median) with anomalous CPU (`CPU/put = 102.20 µs` vs `55.02 µs`, `System CPU = 6,752.74 ms`, `P99 = 2.051 ms`, `P99.9 = 2.268 ms`).
   - `formal_c2_p4_rep2`: dropped to `7,195.84 ops/s` (vs `8,480.6` cell median, `CPU/put = 85.23 µs` vs `76.60 µs`, `System CPU = 2,275.01 ms`).
   - `formal_c8_p4_rep4`: exhibited a `14.818 ms` `max_ms` latency spike (`P99.9 = 1.618 ms`).
   - 5-rep paired medians reduce sensitivity to single-rep outliers, though a single outlier can still shift paired-median rank order.
2. **Measurement-window vs full-process throughput**: `137,174.4 ops/s` is the `write-perf` measurement-window throughput (`bench_s`); over full-process `elapsed_s` (including open/setup/close), the `C128` `p=16` median throughput is `112,208.3 ops/s`.
3. **Short high-concurrency run durations**: `N >= 16` runs lasted `0.84–2.02 s` (`elapsed_s`) because V8 segment rotation under sustained load is still deferred; `>= 30 s` sustained-write stability remains unverified.
4. **`fio` vs WAL semantics**: `1,341 MiB/s` (`fio`) measures high-QD `O_DIRECT` writes without WAL `fsync` barriers; `1,136.65 MiB/s` (`bench_s`, `84.8%`) and `929.77 MiB/s` (`elapsed_s`, `69.3%`) at `C128` indicate approaching SSD limits rather than strict proof of a sole SSD bottleneck.
5. **Production defaults unchanged**: `DEFAULT_PARALLEL_INFLIGHT_TICKETS=32`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, and `DEFAULT_V8_NATIVE_PREP_PERMITS=4` remain the production defaults (especially given `C16` `P99.9 +59.42%`, `C128` `P99.9 +14.53%`, and `C128` `CPU/put +3.38%` at `p=16`).

---

## Next Steps

1. **P0 — Matched-hardware V7 vs V8 Segment vs Native Async scaling curve**: Run a three-way Concurrency Scaling Curve (`C1..C128`) and synchronous `Point` comparison on `c4-standard-24-lssd` (16 vCPUs pinned, 4× SSD RAID-0).
2. **P1 — Cross-segment sustained writes (`>= 30 s`)**: Implement and validate `>= 30 s` sustained-write / cross-segment rotation stability before promoting `w=128` or `prep_permits=16` to defaults.
3. **P2 — Physical write amplification optimization**: Investigate reducing device write amplification (`8.49 KiB/put` at `C128` and `16.57 KiB/put` at `C1` for `1 KiB` user values).
4. **Deferred**: `Window=256`, `Permit=32`, and `Async FlatCombiner` remain deferred.
