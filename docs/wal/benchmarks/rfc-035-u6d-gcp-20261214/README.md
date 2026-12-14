# RFC 035 U6d — Non-Bench Production Verification (110-Run GCP, 2026-12-14)

Parent RFC: [RFC 035 — Native Async Durability Pipeline & Production Default](../../../../rfcs/035-native-async-durability-pipeline-and-default.md)

## 1. Experiment Scope & Provenance

- **Commit**: `aa0ea08aa116598b117c12d9886cef20552d8360` (`main` after PR #717 squash merge, with `EventDriven` `ExtentPending` promoted into non-`bench` `native_async`)
- **Production Binary (`write-perf --release --no-default-features`) SHA-256**: `ee06ff4a9afe3fd9a765951ded8301691fe6d9e74ea56b590019a262a5d60d71`
- **Result Archive SHA-256**: `dda8f03b75d959b1b15cd22149cdc8a3a28a82fe8205330d3a17045ca1cc3275` (`110/110` runs `complete: true`, `failed: false`)
- **Host / Kernel**: `c4-standard-16-lssd` (16 vCPUs, Intel Xeon 6985P-C @ 2.30 GHz), `Linux rfc035-u6d-host 7.0.0-1021-gcp #23~24.04.1-Ubuntu SMP PREEMPT Wed Dec  2 17:45:10 UTC 2026 x86_64 x86_64 x86_64 GNU/Linux`
- **Storage**: 2× 375 GiB NVMe Local SSD RAID0 (`/dev/md127`, `ext4`, `rw,noatime,stripe=256`) at `/mnt/test-ssd`, `kernel.sched_schedstats = 1`
- **Configuration**: Unprofiled production binary (`--no-default-features --release`), unpinned deployment (`TOYKV_BENCH_*` unset), `--value-size 1024 --compaction none --wal --pitr --pitr-format v8 --wal-io-mode parallel --latency-sample-every 10`:
  - `v8_segment`: `TOYKV_WAL_V8_DURABILITY_MODE=segment`
  - `v8_native`: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`
- **Workloads (110 runs, 5 counterbalanced reps × 11 workloads)**: `point1` (1t, 40k), `point8` (8t, 80k), `point16` (16t, 100k), `point32` (32t, 100k), `batch16` (16t, 640k, bs=16), `batch64` (16t, 640k, bs=64), `mixed` (16t, 100k, 2 batch threads bs=16), `async_c16/32/64/128` (`wal_async_point`, `--tokio-threads 4`, 100k).

## 2. Production A/B Results (`v8_native` vs `v8_segment`, 5-Rep Medians & Paired Medians)

| Workload | Seg TPS | Nat TPS | Δ TPS | Seg CPU/put | Nat CPU/put | Δ CPU/put | Seg P99 (µs) | Nat P99 (µs) | Δ P99 | Δ P99.9 | Gate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| `point1` | 7,338.2 | 6,682.8 | -8.46% | 76.62 µs | 69.08 µs | **-8.44%** | 407.2 | 468.0 | +14.95% | +2.97% | FAIL |
| `point8` | 37,813.1 | 35,819.2 | -4.40% | 40.64 µs | 35.21 µs | **-14.02%** | 616.3 | 634.3 | **+2.34%** | +23.88% | FAIL |
| `point16` | 59,406.5 | 57,819.9 | -2.62% | 46.29 µs | 40.27 µs | **-13.01%** | 719.6 | 759.0 | +5.48% | +29.48% | FAIL |
| `point32` | 76,899.9 | 75,266.8 | -2.99% | 63.60 µs | 56.30 µs | **-11.32%** | 1,002.9 | 1,208.2 | +20.27% | +11.76% | FAIL |
| `batch16` | 441,280.6 | 470,010.9 | **+6.69%** | 6.99 µs | 6.11 µs | **-12.01%** | 974.1 | 1,063.4 | +6.44% | +21.22% | FAIL |
| `batch64` | 618,538.3 | 614,962.2 | -0.58% | 4.26 µs | 4.16 µs | **-4.20%** | 2,572.9 | 2,721.5 | +3.59% | +1.57% | **PASS** |
| `mixed` | 114,866.3 | 121,822.5 | **+6.02%** | 22.21 µs | 17.80 µs | **-18.07%** | 864.6 | 846.2 | **-4.96%** | **-15.87%** | **PASS** |
| `async_c16` | 63,726.0 | 59,374.1 | -6.40% | 51.76 µs | 49.06 µs | **-5.58%** | 656.7 | 730.3 | +9.35% | +3.41% | FAIL |
| `async_c32` | 79,589.6 | 77,230.7 | -3.00% | 54.92 µs | 51.49 µs | **-5.98%** | 1,335.2 | 1,264.0 | **-5.33%** | **-10.06%** | FAIL |
| `async_c64` | 79,462.0 | 77,232.0 | -2.72% | 57.66 µs | 54.52 µs | **-5.10%** | 1,913.0 | 1,752.6 | **-5.35%** | **-4.71%** | FAIL |
| `async_c128` | 79,541.1 | 77,186.2 | -2.96% | 57.78 µs | 54.88 µs | **-4.85%** | 2,506.4 | 2,508.2 | **+0.84%** | **-2.40%** | FAIL |

*Gate: `Δ TPS >= -2.0%` (`>= 98%` of `v8_segment` for Point/Mixed/Async) or `Δ TPS >= -3.0%` (`>= 97%` of `v8_segment` for `batch16`/`batch64`), `Δ CPU/put <= 0.0%`, `Δ API P99 <= +5.0%` (`2/11` passing: `batch64`, `mixed`). Note: `batch64` passes on 5-rep medians, though only `2/5` individual pairs (`r2`, `r4`) simultaneously satisfy all three thresholds.*

## 3. Comparison vs U5b, Outliers & Next Steps

1. **Production `EventDriven` `ExtentPending` substantially recovered mid/low-concurrency tail latency and throughput**:
   - `point8`: API P99 delta improved from `+33.33%` (U5b) to `+2.34%`; TPS delta improved from `-11.81%` to `-4.40%`.
   - `point16`: API P99 delta improved from `+23.74%` to `+5.48%`; TPS delta improved from `-7.27%` to `-2.62%`.
   - `async_c16`: API P99 delta improved from `+29.84%` to `+9.35%`; TPS delta improved from `-11.73%` to `-6.40%`.
   - `mixed`: transitioned from FAIL (`-0.64%` TPS, `+11.89%` P99) to **PASS** (`+6.02%` TPS, `-4.96%` P99, `-18.07%` CPU/put).
   - `async_c32` / `async_c64` / `async_c128`: API P99 deltas improved from `+3.24% / +4.89% / +4.30%` to `-5.33% / -5.35% / +0.84%`.
   - *Cross-run caveat*: U5b and U6d were executed on separate disposable GCP VMs/runs, so cross-batch deltas cannot be attributed exclusively to `EventDriven`.
2. **CPU savings remain consistent (`11/11` workloads, `53/55` individual pairs)**: `-4.20%` to `-18.07%` median `CPU/put`. One single-run outlier occurred in `u6d-083-async_c32-r1-v8_native` (`86.02 µs` vs paired `v8_segment` `56.19 µs`, `+53.10%`), whereas reps `r0`/`r2`/`r3`/`r4` ranged from `-5.63%` to `-7.96%`.
3. **Per-rep API P99.9 variance**: Single-rep P99.9 deltas showed wide spread (`point1` `-61.05%` to `+72.31%`; `point8` `-5.29%` to `+41.36%`; `point16` `-60.57%` to `+83.34%` in `r4` `865 → 1,585 µs`; `point32` `+3.45%` to `+52.76%`; `batch16` `-17.76%` to `+99.48%` in `r0` `1,155 → 2,303 µs`; `batch64` `-5.24%` to `+13.21%`; `mixed` `-72.75%` in `r4` to `+73.27%` in `r3`; `async_c16` `-62.26%` to `+33.58%`; `async_c32` `-16.29%` to `+12.31%`; `async_c64` `-12.04%` to `+9.39%`; `async_c128` `-42.96%` to `+29.54%`).
4. **Transition to RFC 039**: With `v8_native` passing `2/11` gates (up from `1/11` in U5b) and high-concurrency Point (`point32`, `async_c32`–`c128`) still plateauing near `~77.2K` vs `~79.5K` ops/s (`-2.72%` to `-3.00%`), `v8_native` remains opt-in while the next focus shifts to **RFC 039** (MVCC sequencer / admission critical-section splitting).

## 4. Artifacts

- [`runs.csv`](runs.csv) — all 110 production runs
- [`summary_medians.csv`](summary_medians.csv) — 5-rep medians and paired deltas per workload
