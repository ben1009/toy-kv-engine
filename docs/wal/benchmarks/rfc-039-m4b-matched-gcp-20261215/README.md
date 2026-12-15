# RFC 039 M4b: Matched-Config `V8 Segment` vs `V8 Native Async` Comparison (60 Non-`bench` Release Runs, `c4-standard-24-lssd`, 2026-12-15)

## Verdict & Key Finding

**In 60 unprofiled non-`bench` Release runs (`write-perf-prod`, `--no-default-features`, 16 vCPUs pinned on 4× Local SSD RAID-0, `tokio=4`, `MaxBatch=1`), almost all of M4a's `+45.71%` gain at `Async C128` came from raising `(Window, Permit)` from `(32, 4)` to `(128, 16)`, not from `WorkerLocal` Native Async outperforming `Segment`. Under matched `(128, 16)`, `V8 Segment` reached `138,373.9 ops/s` (`bench_s`; `113,391.5 ops/s` `elapsed_s`), slightly ahead of `V8 Native Async` (`135,340.2 ops/s` `bench_s`; `112,803.2 ops/s` `elapsed_s`; `-2.19%`, `2/5` wins), while `V8 Native Async` consistently reduced `CPU/put` (`-5.05%` to `-6.20%`) and improved `Async C128` tail latency (`P99 -5.65%`, `P99.9 -4.89%`).**

1. **Config Effect (`w=128, p=16` vs `w=32, p=4`)**:
   - Raising `(Window, Permit)` from `(32, 4)` to `(128, 16)` drove large, consistent throughput and tail-latency gains on **both** architectures at `C64` and `C128`:
     - **`V8 Segment`**: `+32.21%` (`5/5` wins, `89.2K -> 119.1K ops/s`, `P99 -15.87%`) at `Async C64`, and `+49.26%` (`5/5` wins, `93.0K -> 138.4K ops/s`, `P99 -19.58%`) at `Async C128`.
     - **`V8 Native Async`**: `+45.23%` (`4/5` wins, `78.4K -> 112.2K ops/s`, `P99 -31.64%`) at `Async C64`, and `+69.36%` (`5/5` wins, `78.9K -> 135.3K ops/s`, `P99 -35.12%`) at `Async C128`.
   - At `Async C32`, `(128, 16)` had modest effect (`+2.08%` for `Segment`, `+4.82%` for `Native Async`) and added `~3.3%–3.5%` `CPU/put`.
2. **Pure Architectural Effect (`V8 Native Async` vs `V8 Segment` at Matched Config)**:
   - **At `(w=32, p=4)`**: `V8 Native Async` trailed `V8 Segment` on throughput across all three concurrencies (`-12.13%` `1/5` at `C32`, `-11.55%` `1/5` at `C64`, `-12.64%` `0/5` at `C128`) and had higher `P99` (`+10.74%` to `+28.00%`), while using `-5.18%` to `-6.08%` less `CPU/put`.
   - **At `(w=128, p=16)`**: the throughput gap narrowed substantially (`-7.62%` `0/5` at `C32`, `-3.88%` `1/5` at `C64`, `-2.19%` `2/5` at `C128`), with `V8 Native Async` still saving `5.05%–6.20%` `CPU/put` and beating `V8 Segment` on `C128` `P99` (`1.947` vs `2.067 ms`, `-5.65%`) and `P99.9` (`2.699` vs `3.012 ms`, `-4.89%`).
3. **Architectural Implication**:
   - `Segment` + `(w=128, p=16)` matches `Native Async` peak throughput (`138.4K` vs `135.3K ops/s`), confirming that `WorkerLocal` Native Async is not yet justified as an unconditional replacement for `Segment` solely on peak TPS. Performance tuning is now frozen pending **P1** (`>= 30 s` cross-segment sustained writes) and **P2** (code-level Architecture Audit & Convergence).

---

## Test Setup & Provenance

- **Commit**: `b7df7c5898639c337c1e138d23199ed3f9d5e073` (`main` after PR #733 merge)
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs / 12 physical cores, Intel Granite Rapids, 4× 375 GiB Titanium Local SSDs in RAID-0 `/dev/md127`, `ext4` mounted at `/mnt/test-ssd`, `us-central1-c`)
- **CPU pinning**: `taskset -c 0-7,12-19` (8 physical cores × 2 SMT threads = 16 vCPUs)
- **Binary**: `write-perf-prod` (`cargo build --release --no-default-features --package kv-engine --bin write-perf`, zero `TOYKV_BENCH_*` env vars)
- **Arms (4 arms, all `--pitr-format v8`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`)**:
  - `seg_w32_p4`: `TOYKV_WAL_V8_DURABILITY_MODE=segment`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=32`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=4`
  - `seg_w128_p16`: `TOYKV_WAL_V8_DURABILITY_MODE=segment`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`
  - `nat_w32_p4`: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=32`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=4`
  - `nat_w128_p16`: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`
- **Common `write-perf` flags**: `--path <scratch-db> --bench wal_async_point --tokio-threads 4 --threads <N> --num 100000 --pitr-format v8 --value-size 1024 --compaction none --wal --pitr --wal-io-mode parallel --latency-sample-every 10 --output json` (`--threads <N>` sets the async task concurrency `{32, 64, 128}`, distinct from `--tokio-threads 4`).
- **Run Matrix (60 formal runs = 3 workloads × 4 arms × 5 reps)**:
  - Workloads: `async_c32`, `async_c64`, `async_c128` (cyclic Latin square arm order shifted per rep and workload, workload order reversed on odd reps).
  - Every run verified `exit_code == 0`, `result.ops == 100000`, `wal_format_version == 8`, and expected `v8_max_inflight_tickets` / `v8_native_prep_permits`.
- **Raw archive verification**: `60/60` completed (`summary.json`: `complete: true`, `remote-exit.json`: `failed: false`), archive SHA-256 `b285eb3ba6a3f3fdd11141c698f5ce684a743dcf861d3b7e6e766255e2db670d`.

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 60 formal run records and `/proc/diskstats` metrics (`nvme0n1`–`nvme3n1` aggregated)
- [`summary_medians.csv`](summary_medians.csv) — 12-cell 5-rep medians plus paired config-effect and architecture-effect deltas

---

## 12-Cell Medians (5 Reps Each, `write-perf-prod`)

Values are 5-rep medians taken directly from [`summary_medians.csv`](summary_medians.csv). `BW bn / el` is `nvme_write_mib` divided by `bench_s` (`ops / ops_per_sec`) and `elapsed_s` (full process), respectively.

| Workload | Arm | TPS `bench_s` (ops/s) | TPS `elapsed_s` (ops/s) | CPU/put (µs) | P99 (ms) | P99.9 (ms) | BW `bn / el` (MiB/s) | `QD_bn` | `KiB/put` |
| :---: | :--- | ---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `Async C32` | `seg_w32_p4` | **89,672.0** | 78,951.5 | 54.89 | **0.971** | **1.641** | `761.7 / 673.8` | 2.34 | 8.73 |
| `Async C32` | `seg_w128_p16` | 88,746.3 | **79,339.9** | 56.96 | 1.095 | 1.685 | `757.4 / 667.9` | 2.20 | 8.71 |
| `Async C32` | `nat_w32_p4` | 79,021.4 | 70,417.6 | **51.51** | 1.177 | 2.229 | `687.5 / 612.6` | 2.26 | 8.93 |
| `Async C32` | `nat_w128_p16` | 81,411.7 | 74,145.5 | 53.27 | 1.108 | 1.664 | `711.5 / 648.0` | 2.18 | 8.95 |
| `Async C64` | `seg_w32_p4` | 89,178.6 | 79,885.0 | 58.48 | 1.481 | 2.411 | `767.0 / 673.9` | 2.31 | 8.75 |
| `Async C64` | `seg_w128_p16` | **119,107.2** | **100,462.1** | 59.01 | **1.276** | **1.935** | `1000.5 / 843.9` | 3.30 | 8.58 |
| `Async C64` | `nat_w32_p4` | 78,371.3 | 69,754.5 | **54.74** | 1.896 | 2.624 | `685.6 / 610.2` | 2.37 | 8.95 |
| `Async C64` | `nat_w128_p16` | 112,167.0 | 95,383.4 | 55.20 | 1.296 | 2.339 | `951.8 / 809.4` | 2.92 | 8.69 |
| `Async C128` | `seg_w32_p4` | 93,039.8 | 81,512.9 | 57.91 | 2.570 | 3.726 | `788.8 / 691.0` | 2.32 | 8.68 |
| `Async C128` | `seg_w128_p16` | **138,373.9** | **113,391.5** | 60.42 | 2.067 | 3.012 | `1133.3 / 928.3` | 4.56 | **8.38** |
| `Async C128` | `nat_w32_p4` | 78,876.5 | 70,239.5 | **55.09** | 2.990 | 3.946 | `698.4 / 621.3` | 2.42 | 8.98 |
| `Async C128` | `nat_w128_p16` | 135,340.2 | 112,803.2 | 57.27 | **1.947** | **2.699** | `1123.0 / 936.6` | 4.25 | 8.50 |

---

## Paired Factor Isolation

All paired deltas are the median of per-rep percentage changes (`(arm - base) / base * 100`) across matched repetitions `rep0..rep4`, rather than ratios of the displayed cell medians.

### Config Effect: `(w=128, p=16)` vs `(w=32, p=4)`

| Workload | Architecture | TPS Delta (Wins) | CPU/put Delta | P99 Delta | P99.9 Delta |
| :---: | :--- | :---: | ---: | ---: | ---: |
| `Async C32` | `V8 Segment` | `+2.08%` (`3/5`) | `+3.28%` | `+7.88%` | `+11.78%` |
| `Async C32` | `V8 Native Async` | `+4.82%` (`4/5`) | `+3.47%` | `-5.83%` | `-23.39%` |
| `Async C64` | `V8 Segment` | **`+32.21%`** (`5/5`) | `+0.48%` | `-15.87%` | `-21.43%` |
| `Async C64` | `V8 Native Async` | **`+45.23%`** (`4/5`) | `+0.96%` | `-31.64%` | `-19.45%` |
| `Async C128` | `V8 Segment` | **`+49.26%`** (`5/5`) | `+4.57%` | `-19.58%` | `-21.98%` |
| `Async C128` | `V8 Native Async` | **`+69.36%`** (`5/5`) | `+3.80%` | `-35.12%` | `-30.56%` |

### Pure Architecture Effect: `V8 Native Async` vs `V8 Segment` (Matched Config)

| Workload | Config | TPS Delta (Wins) | CPU/put Delta | P99 Delta | P99.9 Delta |
| :---: | :--- | :---: | ---: | ---: | ---: |
| `Async C32` | `(w=32, p=4)` | `-12.13%` (`1/5`) | `-5.90%` | `+28.00%` | `+27.48%` |
| `Async C32` | `(w=128, p=16)` | `-7.62%` (`0/5`) | `-5.96%` | `+7.69%` | `+12.86%` |
| `Async C64` | `(w=32, p=4)` | `-11.55%` (`1/5`) | `-6.08%` | `+15.47%` | `+4.50%` |
| `Async C64` | `(w=128, p=16)` | `-3.88%` (`1/5`) | `-6.20%` | `-5.10%` | `+10.19%` |
| `Async C128` | `(w=32, p=4)` | `-12.64%` (`0/5`) | `-5.18%` | `+10.74%` | `+5.82%` |
| `Async C128` | `(w=128, p=16)` | `-2.19%` (`2/5`) | `-5.05%` | `-5.65%` | `-4.89%` |

---

## Caveats & Scope Boundaries

1. **Coupled `(Window, Permit)` adjustment**: `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS` (`32 -> 128`) and `TOYKV_WAL_V8_NATIVE_PREP_PERMITS` (`4 -> 16`) were changed together, so M4b isolates `(w=128, p=16)` vs `(w=32, p=4)` as a combined config bundle rather than separating `w` from `p`.
2. **Short run durations**: All 60 runs lasted `0.85–1.65 s` (`elapsed_s`); `>= 30 s` cross-segment sustained-write stability remains unverified.
3. **Single-rep outlier**: `async_c64_nat_w128_p16_rep1` dropped to `65,210.7 ops/s` (vs `112,167.0 ops/s` cell median) with `194.15 µs` `CPU/put` and `16,253.8 ms` `SysCPU`, accounting for `nat_w128_p16` winning `4/5` (rather than `5/5`) over `nat_w32_p4` at `Async C64`. Other `> 10%` TPS deviations: `async_c64_seg_w128_p16_rep0` (`101,891.6 ops/s`, `max_ms = 17.028 ms`), `async_c32_seg_w32_p4_rep0` (`79,259.0`), `async_c32_seg_w128_p16_rep2` (`79,274.4`), and `async_c64_nat_w32_p4_rep1` (`87,553.8`).

---

## Next Steps (Performance Tuning Frozen)

1. **P1 — Cross-segment sustained writes (`>= 30 s`)**: Validate `>= 30 s` sustained-write / cross-segment rotation stability before changing defaults.
2. **P2 — Code-level Architecture Audit & Convergence**: Audit duplicated state between `Coordinator` and `WorkerLocal`, single ownership of cursors/frontiers, failed experimental paths, sync/async shared code, and state transitions (write, error, cancel, rotation, recovery) before simplifying the production path (no new state machines, schedulers, or hybrid modes).
3. **P3 — Low/mid-concurrency latency & `Point64` vs `V7`**: Address the `5%–15%` low/mid-concurrency gap vs `V8 Segment` and `Point64` vs `V7`.
4. **P4 — Non-blocking Admission**: Evaluate moving async admission off the blocking executor.
5. **P5 — Physical write amplification reduction**: Reduce device write amplification (`8.38–8.98 KiB/put` for `1 KiB` user values).
