# RFC 039 M4a: Matched-Hardware Three-Way Comparison (`V7` vs `V8 Segment` vs `V8 Native Async`, 180 Non-`bench` Release Runs, `c4-standard-24-lssd`, 2026-12-15)

## Verdict & Key Finding

**In 180 unprofiled non-`bench` Release runs (`write-perf-prod`, `--no-default-features`, 16 vCPUs pinned on 4× Local SSD RAID-0), `V8 Native Async` (`w=128`, `prep_permits=16`, `MaxBatch=1`) delivered `27.22×` async concurrency scaling (`5,121.3 -> 139,405.2 ops/s` measurement-window TPS; `117,357.1 ops/s` full-process `elapsed_s` TPS; `140,032.5 ops/s` peak), beating `V7` by `+352.30%` (`30,898.5 -> 139,405.2 ops/s`) and `V8 Segment` (`w=32`, `prep_permits=4`) by `+45.71%` (`95,523.8 -> 139,405.2 ops/s`, `5/5` wins, `P99 -26.82%`) at `Async C128`. However, `V8 Native Async` still trails `V8 Segment` across `Async C1–C32` (`-5.11%` to `-15.29%`, `0/5` wins; `P99 +9.77%` to `+31.26%`) and `Point1`/`Point8` (`-12.98%` / `-9.98%`, `0/5` wins), and trails `V7` on `Point8` (`-5.48%`) and `Point64` (`-5.65%`, `0/5` wins).**

1. **Async Concurrency Scaling (`Async C1..C128`)**:
   - **`V7` (`wal_async_point`, `--wal-io-mode parallel`)**: plateaued around `~31.0K ops/s` from `C32` (`30,984.1 ops/s`) through `C128` (`30,898.5 ops/s`, `7.55×` speedup over `C1`, `E(128) = 5.9%`, `CPU/put = 104.9 µs`, `P99 = 5.200 ms`, `284.2 MiB/s` `bench_s`).
   - **`V8 Segment` (`w=32`, `prep_permits=4`)**: led `C1–C32` (`5,719.0 -> 93,440.1 ops/s`) and plateaued around `~95.5K–96.2K ops/s` at `C64–C128` (`96,173.4` / `95,523.8 ops/s`, `16.70×` speedup, `E(128) = 13.0%`, `813.8 MiB/s` `bench_s`).
   - **`V8 Native Async` (`w=128`, `prep_permits=16`)**: trailed `V8 Segment` at `C1–C32` (`-12.36%`, `-15.29%`, `-8.51%`, `-11.49%`, `-6.19%`, `-5.11%`, `0/5` wins; `P99 +9.77%` to `+31.26%`) while reducing `CPU/put` at `C16–C32` (`-5.78%` / `-5.18%`), then pulled ahead decisively at `C64` (`120,919.8 ops/s`, **`+25.83%`** vs `V8 Segment`, `5/5` wins, `P99 -14.99%`, `CPU/put -6.27%`) and `C128` (`139,405.2 ops/s`, **`+45.71%`** vs `V8 Segment`, `5/5` wins, `P99 -26.82%`, `1,155.0 MiB/s` `bench_s` / `975.8 MiB/s` `elapsed_s` NVMe write BW, `QD 4.13 / 3.43`).
2. **Synchronous `Point` Workloads (`Point1`, `Point8`, `Point32`, `Point64`)**:
   - **`Point1` / `Point8`**: `V8 Segment` led (`6,519.8` and `35,490.3 ops/s`), while `V8 Native Async` cut `CPU/put` vs `V8 Segment` (`-6.93%` / `-14.18%`) at lower throughput (`-12.98%` / `-9.98%`, `0/5` wins) and higher `P99` (`+18.86%` / `+8.72%`). Compared to `V7`, `V8 Native Async` was `+1.12%` (`4/5`) on `Point1` and `-5.48%` (`1/5`) on `Point8`.
   - **`Point32`**: `V8 Native Async` led all three arms (`77,716.5 ops/s`, `+17.18%` vs `V7` `5/5`, `+2.66%` vs `V8 Segment` `5/5`, `CPU/put -11.78%`, `P99 -1.83%`).
   - **`Point64`**: `V7` led at `83,443.2 ops/s` (`CPU/put = 64.0 µs`, `P99 = 1.667 ms`), beating both `V8 Segment` (`69,803.2 ops/s`, `P99 = 2.806 ms`) and `V8 Native Async` (`78,872.1 ops/s`, `-5.65%` vs `V7`, `0/5` wins; `+13.23%` vs `V8 Segment`, `5/5` wins, `CPU/put -8.55%`, `P99 -17.08%`).
3. **Production Default Readiness**:
   - `V8 Native Async` (`w=128`, `prep_permits=16`) is not ready to replace `V8 Caller` or `V8 Segment` as the unconditional default yet: it regresses `Async C1–C32` (`-5.11%` to `-15.29%`) and `Point1`/`Point8` (`-12.98%` / `-9.98%`) vs `V8 Segment`, regresses `Point64` (`-5.65%`) vs `V7`, and `>= 30 s` cross-segment sustained-write stability remains unverified.

---

## Test Setup & Provenance

- **Commit**: `6aec26492eebac0cbb29a67cc277f172fd1f7ef3` (`main` after PR #731 merge)
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs / 12 physical cores, Intel Granite Rapids, 4× 375 GiB Titanium Local SSDs in RAID-0 `/dev/md127`, `ext4` mounted at `/mnt/test-ssd`, `us-central1-c`)
- **CPU pinning**: `taskset -c 0-7,12-19` (8 physical cores × 2 SMT threads = 16 vCPUs, matching `c4-standard-16-lssd`)
- **Binary**: `write-perf-prod` (`cargo build --release --no-default-features --package kv-engine --bin write-perf`, zero `TOYKV_BENCH_*` env vars)
- **Arms & Fixed WAL Env**:
  - `v7`: `--pitr-format v7 --wal-io-mode parallel` (no `TOYKV_WAL_V8_*` overrides)
  - `v8_segment`: `--pitr-format v8 --wal-io-mode parallel`, `TOYKV_WAL_V8_DURABILITY_MODE=segment`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=32`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=4`
  - `v8_native`: `--pitr-format v8 --wal-io-mode parallel`, `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`
- **Common `write-perf` flags**: `--path <scratch-db> --threads <N> --value-size 1024 --compaction none --wal --pitr --wal-io-mode parallel --latency-sample-every 10 --output json` (`--threads <N>` sets the workload concurrency `{1..128}`, distinct from `--tokio-threads 4`), with `--bench wal_async_point --tokio-threads 4` for `Async` and `--bench wal_concurrent` for `Point`.
- **Run Matrix (180 formal runs = 12 workloads × 3 arms × 5 reps)**:
  - `Async`: `async_c1` (`--num 25000`), `async_c2` (`50000`), `async_c4`, `async_c8`, `async_c16`, `async_c32`, `async_c64`, `async_c128` (`100000`)
  - `Point`: `point1` (`25000`), `point8`, `point32`, `point64` (`100000`)
  - Every run verified `exit_code == 0`, `result.ops == num`, and expected `wal_format_version` / `v8_native_prep_permits`.
- **Raw archive verification**: `180/180` completed (`summary.json`: `complete: true`, `remote-exit.json`: `failed: false`), archive SHA-256 `cb77bca5891eb1ff8cd9bafe3f3240eb4ca5aa66621341856f96e14983c04395`.

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 180 formal run records and `/proc/diskstats` metrics (`nvme0n1`–`nvme3n1` aggregated)
- [`summary_medians.csv`](summary_medians.csv) — 36-cell 5-rep medians, scaling efficiency metrics (`E(N)`, `S(N/2)`), and paired deltas vs `v7` and `v8_segment`

---

## Async Concurrency Scaling (`Async C1..C128`, 120 Runs)

Values are 5-rep medians taken directly from [`summary_medians.csv`](summary_medians.csv); paired deltas and win counts are medians of per-rep percentage changes (`(arm - base) / base * 100`) comparing matched repetitions (`V8 Native Async` with `w=128, prep=16` vs `V7` and vs `V8 Segment` with `w=32, prep=4`), rather than ratios of the displayed cell medians. `S(N/2) = TPS(N) / (2 × TPS(N/2))`. `BW bn` is `nvme_write_mib / bench_s` (`ops / ops_per_sec`).

| `N` (Tasks) | V7 TPS (ops/s) | Seg TPS (ops/s) | Nat TPS (ops/s) | Nat vs V7 | Nat vs Seg (Wins) | V7/Seg/Nat `S(N/2)` | V7/Seg/Nat CPU (µs) | Nat vs Seg CPU | V7/Seg/Nat P99 (ms) | Nat vs Seg P99 | V7/Seg/Nat BW `bn` (MiB/s) | V7/Seg/Nat `KiB/put` |
| :---: | ---: | ---: | ---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | 4,090.0 | 5,719.0 | 5,121.3 | +21.62% | -12.36% (0/5) | — | 135.3 / 114.7 / 111.8 | -2.75% | 0.478 / 0.850 / 0.953 | +12.09% | 65.2 / 92.1 / 83.2 | 16.32 / 16.57 / 16.65 |
| 2 | 7,477.2 | 9,255.5 | 8,632.2 | +12.70% | -15.29% (0/5) | 91.4% / 80.9% / 84.3% | 114.9 / 73.7 / 71.8 | -1.13% | 1.001 / 0.645 / 0.823 | +31.26% | 90.3 / 119.1 / 114.0 | 12.35 / 13.14 / 13.78 |
| 4 | 13,152.0 | 18,692.1 | 17,072.1 | +29.00% | -8.51% (0/5) | 87.9% / 101.0% / 98.9% | 101.3 / 53.0 / 53.0 | +0.70% | 0.957 / 0.602 / 0.844 | +30.45% | 133.3 / 186.3 / 180.1 | 10.39 / 10.27 / 10.91 |
| 8 | 22,835.2 | 34,049.8 | 30,136.1 | +31.76% | -11.49% (0/5) | 86.8% / 91.1% / 88.3% | 99.0 / 48.4 / 47.3 | -2.06% | 0.850 / 0.687 / 0.881 | +21.44% | 226.6 / 306.8 / 288.9 | 10.16 / 9.22 / 9.82 |
| 16 | 29,251.3 | 59,263.0 | 55,669.1 | +90.66% | -6.19% (0/5) | 64.0% / 87.0% / 92.4% | 101.7 / 51.4 / 48.3 | -5.78% | 1.116 / 0.723 / 0.911 | +24.79% | 272.8 / 528.6 / 503.0 | 9.54 / 9.12 / 9.25 |
| 32 | 30,984.1 | 93,440.1 | 89,147.8 | +189.61% | -5.11% (0/5) | 53.0% / 78.8% / 80.1% | 103.3 / 55.1 / 52.1 | -5.18% | 1.835 / 0.819 / 0.893 | +9.77% | 285.6 / 802.1 / 779.4 | 9.43 / 8.71 / 8.94 |
| 64 | 30,827.4 | 96,173.4 | **120,919.8** | +291.87% | **+25.83% (5/5)** | 49.7% / 51.5% / 67.8% | 104.7 / 57.0 / 53.5 | -6.27% | 3.052 / 1.290 / **1.097** | -14.99% | 284.7 / 820.8 / 1023.3 | 9.42 / 8.64 / 8.66 |
| 128 | 30,898.5 | 95,523.8 | **139,405.2** | **+352.30%** | **+45.71% (5/5)** | 50.1% / 49.7% / 57.6% | 104.9 / 57.4 / 56.6 | -1.20% | 5.200 / 2.597 / **1.847** | -26.82% | 284.2 / 813.8 / **1155.0** | 9.42 / 8.73 / 8.50 |

At `Async C128`, overall speedup vs `C1` (`E(128)`) is `7.55×` (`5.9%`) for `V7`, `16.70×` (`13.0%`) for `V8 Segment`, and `27.22×` (`21.3%`) for `V8 Native Async`, with `elapsed_s` NVMe write bandwidth reaching `277.66`, `708.43`, and `975.79 MiB/s` (`QD_el = 1.014 / 1.993 / 3.427`; `QD_bn = 1.038 / 2.283 / 4.130`).

---

## Synchronous `Point` Comparison (`Point1`, `Point8`, `Point32`, `Point64`, 60 Runs)

| Workload | V7 TPS (ops/s) | Seg TPS (ops/s) | Nat TPS (ops/s) | Nat vs V7 (Wins) | Nat vs Seg (Wins) | V7/Seg/Nat CPU (µs) | Nat vs Seg CPU | V7/Seg/Nat P99 (ms) | Nat vs Seg P99 | V7/Seg/Nat P99.9 (ms) | V7/Seg/Nat BW `bn` (MiB/s) | V7/Seg/Nat `KiB/put` |
| :---: | ---: | ---: | ---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `Point1` | 5,807.9 | **6,519.8** | 5,875.0 | +1.12% (4/5) | -12.98% (0/5) | 71.7 / 79.5 / 73.7 | -6.93% | 0.375 / 0.637 / 0.759 | +18.86% | 0.572 / 1.125 / 1.310 | 92.6 / 106.1 / 94.9 | 16.32 / 16.67 / 16.61 |
| `Point8` | 33,113.7 | **35,490.3** | 31,728.4 | -5.48% (1/5) | -9.98% (0/5) | 36.0 / 40.8 / 34.9 | -14.18% | 0.635 / 0.727 / 0.869 | +8.72% | 1.193 / 1.172 / 1.467 | 300.7 / 318.3 / 310.6 | 9.30 / 9.22 / 10.05 |
| `Point32` | 66,398.8 | 75,632.9 | **77,716.5** | +17.18% (5/5) | +2.66% (5/5) | 60.5 / 62.5 / 55.2 | -11.78% | 1.103 / 1.059 / 1.010 | -1.83% | 1.430 / 1.578 / 1.304 | 559.4 / 642.6 / 689.9 | 8.63 / 8.73 / 9.10 |
| `Point64` | **83,443.2** | 69,803.2 | 78,872.1 | -5.65% (0/5) | +13.23% (5/5) | 64.0 / 64.4 / 58.9 | -8.55% | **1.667** / 2.806 / 2.328 | -17.08% | 3.521 / 3.803 / 2.993 | 687.9 / 598.4 / 699.7 | 8.44 / 8.78 / 9.08 |

---

## Caveats & Scope Boundaries

1. **Asymmetric V8 arm settings (`w=32, prep=4` vs `w=128, prep=16`)**: `V8 Segment` ran at its production defaults (`TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=32`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=4`), whereas `V8 Native Async` ran with the M3g-tuned settings (`w=128`, `prep_permits=16`). `V8 Segment` also enters the native async point-put path (`supports_native_async_point_put()` in `kv-engine/src/wal/v8/leader.rs` enables it for both `segment_driver_enabled` and `worker_durability_enabled`, acquiring `mvcc.v8_native_preparation_permit()` in `kv-engine/src/lsm_storage/native_write.rs`), so both V8 arms are gated by `prep_permits` and `w`. Consequently, the `+45.71%` (`C128`) and `+25.83%` (`C64`) gains reflect the combined effect of the tuned settings (`w=128, prep=16`) and the `WorkerLocal` Native Async architecture rather than the architecture alone.
2. **Measurement-window vs full-process throughput**: `139,405.2 ops/s` is the `write-perf` measurement-window throughput (`bench_s`); over full-process `elapsed_s` (including open/setup/close), the `Async C128` median throughput is `30,176.8 ops/s` (`V7`), `83,153.2 ops/s` (`V8 Segment`), and `117,357.1 ops/s` (`V8 Native Async`).
3. **Short high-concurrency run durations**: `Async C16..C128` and `Point32..Point64` V8 runs lasted `0.83–1.88 s` (`elapsed_s`; `V7` `Async C16..C128` lasted `3.30–3.52 s`) because V8 cross-segment sustained-write support is still deferred; `>= 30 s` stability remains unverified.
4. **Single-rep outliers**:
   - `async_c2_v8_native_rep2` (`7,652.4 ops/s`, `-11.4%` vs cell median `8,632.2`) and `async_c2_v8_native_rep4` (`6,660.6 ops/s`, `-22.8%` vs cell median).
   - `async_c2_v8_segment_rep0` (`10,313.0 ops/s`, `+11.4%` vs cell median `9,255.5`).
   - `max_ms > 10 ms` tail spikes occurred across all five `async_c128_v7` reps (`10.341–11.229 ms`), `async_c32_v7_rep0` (`15.316 ms`), `async_c64_v7_rep3` (`10.439 ms`), and `async_c4_v8_segment_rep0` (`10.458 ms`).
   - Using 5-rep medians mitigates single-rep variance, though `async_c2` paired comparisons remain sensitive to those reps.

---

## Next Steps

1. **P0 — Matched-config architecture comparison (`M4b`, 60 runs)**: Compare 4 arms — `Segment (w=32, p=4)`, `Segment (w=128, p=16)`, `Native Async (w=32, p=4)`, `Native Async (w=128, p=16)` — across `Async C32`, `C64`, `C128` × 5 reps (60 non-`bench` Release runs) to isolate architectural gain from configuration gain; `Window=256`, `Permit=32`, and `Async FlatCombiner` remain deferred.
2. **P1 — Cross-segment sustained writes (`>= 30 s`)**: Validate sustained-write / cross-segment rotation stability before promoting `w=128` or `prep_permits=16` to defaults.
3. **P2 — Architecture convergence & state ownership cleanup**: Simplify and converge the production path without adding new state machines, schedulers, or hybrid modes.
4. **P3 — Low/mid-concurrency `V8 Native Async` gap & `Point64` vs `V7`**: Investigate the `5%–15%` TPS and `P99` gap vs `V8 Segment` across `Async C1–C32` and `Point1`/`Point8`, and `Point64` vs `V7` (`78.9K` vs `83.4K` ops/s).
5. **P4 — Non-blocking Admission**: Evaluate moving async admission off the blocking executor.
6. **P5 — Physical write amplification reduction**: Investigate reducing device write amplification (`8.50 KiB/put` at `Async C128` and `16.65 KiB/put` at `Async C1` for `1 KiB` user values).
