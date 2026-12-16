# RFC 039 M7a: Async Resource Credit A/B Verification (50 Non-`bench` Release Runs, `c4-standard-24-lssd`, 2026-12-16)

## Verdict & Key Findings

**In 50 unprofiled non-`bench` Release runs (`--no-default-features`, `c4-standard-24-lssd` pinned to 16 vCPUs via `taskset -c 0-15` on 4× Local SSD RAID-0, `MaxBatch=1`), RFC 039 M7a (PR #743, `cfb1b4d3`) reduces `CPU/put` at `Async C64`/`C128` and `P99` at `Async C128` under constrained ticket-window backpressure (`W=32, P=4`)—though paired `C64 P99.9` (`+9.22%`) and `C32 CPU/put` (`+0.56%`) increased—while introducing pre-admission credit overhead when the window is unconstrained (`W=128, P=16`) or on synchronous `point32` (`W=32, P=4`). PR #743 is merged into `main` as the architectural foundation for M7b (non-blocking admission), where credit fast-path consolidation will be addressed directly.**

1. **Constrained-window async (`W=32, P=4`)**:
   - Moving ticket/byte credit waiting ahead of the blocking pool and MVCC sequencer kept `bench_s` throughput flat (`-0.29%` paired median at `C32`, `+0.29%` at `C64`, `+0.02%` at `C128`) while reducing `CPU/put` at `C64` (`59.40 -> 55.43 µs`, **`-6.90%`** paired median) and `C128` (`59.12 -> 56.68 µs`, **`-4.15%`** paired median) and improving `C128` tail latency (`P99` `2.103 -> 1.961 ms`, **`-8.21%`** paired median; `P99.9` `2.917 -> 2.810 ms`, `-9.36%` paired median). Note that paired `C32 CPU/put` (`+0.56%`) and `C64 P99.9` (`+9.22%`) increased, and paired percentages are medians of per-rep deltas rather than ratios of the displayed 5-rep cell medians.
2. **Unconstrained-window async (`W=128, P=16`, `Async C128`)**:
   - When the ticket window is not saturated, the extra pre-admission credit acquire/consume path reduced `bench_s` throughput by **`-2.38%`** paired median (`135,871.6 -> 132,634.4 ops/s`, `0/5` wins), added **`+1.90%`** paired median `CPU/put` (`63.78 -> 64.99 µs`), and increased `P99` by **`+5.40%`** paired median (`1.944 -> 2.040 ms`).
3. **Synchronous `point32` (`W=32, P=4`)**:
   - Pre-acquiring resource credit on the synchronous `wal_concurrent` path cost **`+6.55%`** paired median `CPU/put` (`59.12 -> 62.99 µs`) and **`-1.38%`** paired median `bench_s` TPS (`74,773.7 -> 73,016.4 ops/s`, `0/5` wins).

---

## Test Setup & Provenance

- **Arms**:
  - `base`: `main` (`3525e977310863b9b5b1f8c306a1e72b9fc8c87d`)
  - `m7a`: PR #743 (`cfb1b4d3e5775fdacc6d707495bb7cebc930ded8`)
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs, 4× 375 GiB Local SSDs in RAID-0 `/dev/md127`, `ext4` mounted at `/mnt/test-ssd`, `us-east1-b`)
- **CPU pinning**: `taskset -c 0-15` (16 vCPUs)
- **Binary**: non-`bench` Release (`cargo build --release --no-default-features --package kv-engine --bin write-perf`, verified `wal_runtime_counters_available: false` in every run JSON)
- **WAL & Engine Config**: `--pitr-format v8 --wal --pitr --wal-io-mode parallel --value-size 1024 --compaction none --num 100000 --latency-sample-every 10 --output json`, `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`
- **Run Matrix (50 formal runs = 5 workloads × 2 arms × 5 reps, counterbalanced A/B order)**:
  - `async_c32_w32_p4`: `wal_async_point`, `--threads 32 --tokio-threads 4`, `W=32`, `P=4`
  - `async_c64_w32_p4`: `wal_async_point`, `--threads 64 --tokio-threads 4`, `W=32`, `P=4`
  - `async_c128_w32_p4`: `wal_async_point`, `--threads 128 --tokio-threads 4`, `W=32`, `P=4`
  - `async_c128_w128_p16`: `wal_async_point`, `--threads 128 --tokio-threads 4`, `W=128`, `P=16`
  - `point32_w32_p4`: `wal_concurrent`, `--threads 32`, `W=32`, `P=4`
- **Raw archive verification**: `50/50` completed (`summary.json`: `complete: true`, `planned_runs: 50`, `completed_runs: 50`, `failed_runs: 0`; `remote-exit.json`: `failed: false`, `runs_started: 50`), archive SHA-256 `1392413b99629fdd4afa4301a9d8857a5fdea7c578bb29ca1de27e55dcd25bdc`.

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 50 formal run records and `/proc/diskstats` metrics (`nvme0n1`–`nvme3n1` aggregated)
- [`summary_medians.csv`](summary_medians.csv) — 10-cell 5-rep medians plus 5 paired `m7a` vs `base` deltas

---

## 10-Cell Medians (5 Reps Each, Non-`bench` Release)

Values are 5-rep medians from [`summary_medians.csv`](summary_medians.csv). `BW bn / el` is `nvme_write_mib` divided by `bench_s` (`ops / ops_per_sec`) and `elapsed_s` (full process), respectively.

| Workload | Config | Arm | TPS `bench_s` (ops/s) | TPS `elapsed_s` (ops/s) | CPU/put (µs) | P99 (ms) | P99.9 (ms) | BW `bn / el` (MiB/s) | `QD_bn` | `KiB/put` |
| :--- | :---: | :--- | ---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `async_c32_w32_p4` | `W32 / P4` | `base` | **87,168.1** | 76,669.5 | **55.44** | 0.880 | 2.228 | `761.2 / 675.0` | 1.92 | 8.93 |
| `async_c32_w32_p4` | `W32 / P4` | `m7a` | 86,815.2 | **77,381.4** | 55.75 | **0.867** | **2.188** | `760.1 / 679.3` | 1.91 | 8.96 |
| `async_c64_w32_p4` | `W32 / P4` | `base` | 88,589.7 | 77,742.4 | 59.40 | 1.286 | 1.979 | `774.5 / 680.0` | 1.98 | 8.95 |
| `async_c64_w32_p4` | `W32 / P4` | `m7a` | **89,798.9** | **81,096.4** | **55.43** | **1.253** | **1.845** | `785.3 / 708.9` | 1.90 | 8.96 |
| `async_c128_w32_p4` | `W32 / P4` | `base` | **89,464.6** | **80,541.2** | 59.12 | 2.103 | 2.917 | `782.3 / 704.4` | 1.98 | 8.96 |
| `async_c128_w32_p4` | `W32 / P4` | `m7a` | 89,067.1 | 79,853.1 | **56.68** | **1.961** | **2.810** | `779.9 / 700.6` | 1.90 | 8.96 |
| `async_c128_w128_p16` | `W128 / P16` | `base` | **135,871.6** | **116,877.0** | **63.78** | **1.944** | **2.337** | `1132.6 / 974.0` | 4.32 | 8.54 |
| `async_c128_w128_p16` | `W128 / P16` | `m7a` | 132,634.4 | 114,416.5 | 64.99 | 2.040 | 2.418 | `1109.7 / 958.0` | 3.96 | 8.56 |
| `point32_w32_p4` | `W32 / P4` | `base` | **74,773.7** | **69,204.2** | **59.12** | **1.065** | 2.174 | `661.8 / 612.7` | 1.83 | 9.10 |
| `point32_w32_p4` | `W32 / P4` | `m7a` | 73,016.4 | 66,194.5 | 62.99 | 1.076 | **1.908** | `649.7 / 587.9` | 1.79 | 9.10 |

---

## Paired Deltas (`m7a` vs `base`)

All paired deltas are the median of per-rep percentage changes (`(m7a - base) / base * 100`) across matched repetitions `rep0..rep4`.

| Workload | Config | TPS (`bench_s`) Delta (Wins) | CPU/put Delta | P99 Delta | P99.9 Delta |
| :--- | :---: | :---: | ---: | ---: | ---: |
| `async_c32_w32_p4` | `W32 / P4` | `-0.29%` (`2/5`) | `+0.56%` | `-1.52%` | **`-22.86%`** |
| `async_c64_w32_p4` | `W32 / P4` | `+0.29%` (`3/5`) | **`-6.90%`** | `-0.63%` | `+9.22%` |
| `async_c128_w32_p4` | `W32 / P4` | `+0.02%` (`3/5`) | **`-4.15%`** | **`-8.21%`** | **`-9.36%`** |
| `async_c128_w128_p16` | `W128 / P16` | **`-2.38%`** (`0/5`) | `+1.90%` | `+5.40%` | `+7.52%` |
| `point32_w32_p4` | `W32 / P4` | `-1.38%` (`0/5`) | `+6.55%` | `+1.00%` | `-2.55%` |

---

## Scope & Limitations

- This 50-run 100K-op A/B matrix does not cover `Batch16` or `Mixed` Point/Batch workloads, internal lock-wait or ticket-saturation diagnostic counters (excluded to keep the binaries unprofiled non-`bench` Release), or sustained cross-segment rotation (`>= 30 s`).

## Next Steps

1. Proceed directly to **M7b (Non-blocking Admission)** without a standalone Credit fast-path PR: move `Source Spool Reservation` and `Direct Buffer Allocation` out of the MVCC sequencer, implement non-blocking ordered admission, consolidate unnecessary Credit/`State` lock acquisitions, and remove `FlatCombiner`.
2. Follow with **M7c** to remove the hot-path Blocking Executor.
