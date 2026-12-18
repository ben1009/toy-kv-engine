# RFC 039 #763 — Z3 `PointOnlyLookahead` vs `FullLookahead` A/B Benchmark (2026-12-18)

30-run formal non-`bench` Release A/B benchmark on GCP `z3-highmem-16-highlssd` (`us-east1-b`, `1ssd` clean `ext4`), testing whether the production default `PointOnlyLookahead` (`WalV8Profile::Candidate`) preserves Point performance while capturing Batch write-amplification and throughput gains across `C1`, `C32`, `C128`, `Batch64`, and `Mixed`.

## 1. Test Setup & Verification

- **Source commit**: `34f33dc08c5a561e9400845576e2c59ab2e6b29f` (`main`).
- **Archive SHA-256**: `f7dd5bc82a3a621dec4869f7f8c77058dc86833894de6a79d835082d5e0e7499` (`30/30` completed, `failed_runs: 0`).
- **Machine & Storage**: `z3-highmem-16-highlssd` (16 vCPU Intel Sapphire Rapids, 128 GiB RAM, `taskset -c 0-15`, 8 Tokio threads, `1ssd` `/dev/nvme1n1` formatted `ext4` with `lazy_itable_init=0,lazy_journal_init=0`, `ext4lazyinit` verified absent).
- **Shared V8 Baseline**:
  - `TOYKV_WAL_V8_DURABILITY_MODE=native_async`
  - `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`
  - `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`
  - `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`
  - `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`
  - `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=0`
  - `TOYKV_WAL_V8_EXTENT_WINDOW_KIB=1024`
  - `--wal --pitr --pitr-format v8 --wal-io-mode parallel --compaction none --target-sst-size 536870912 --memtable-limit 4 --value-size 1024`
- **Arms**:
  - **Arm A (`full_lookahead`)**: `TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1` (`SlidingLookahead`)
  - **Arm B (`point_only_lookahead`)**: default `WalV8Profile::Candidate` with `TOYKV_WAL_V8_EXTENT_LOOKAHEAD` and `TOYKV_WAL_V8_EXTENT_FALLOCATE_ONLY` unset (`PointOnlyLookahead`)
- **Formal Matrix**: `point_c1` (100K ops), `point_c32` (100K ops), `point_c128` (100K ops), `batch64_t16` (320K ops, batch=64), `mixed_t16_b2` (`wal_mixed_point_batch`, 16 threads, 2 batch threads, batch=16, 100K ops) × 3 counterbalanced reps (`A, B`, `B, A`, `A, B`) using `write-perf-prod` (`--no-default-features`, `wal_runtime_counters_available == false`, `sst_count == 0`).

### Diagnostic Sanity Checks (`--features bench`)

| Check | `sliding_extent_preparation.mode` | `fallocate_calls` | `allocated_bytes` | `initialized_bytes` |
| :--- | :--- | ---: | ---: | ---: |
| `sanity_point_full` (`C16`, 10K) | `sliding-lookahead` | 46 | 48,234,496 | 48,234,496 |
| `sanity_point_ponly` (`C16`, 10K) | `sliding-point-lookahead` | 45 | 47,185,920 | 46,137,344 |
| `sanity_batch_full` (`B64 T4`, 32K) | `sliding-lookahead` | 34 | 35,651,584 | 35,651,584 |
| `sanity_batch_ponly` (`B64 T4`, 32K) | `sliding-point-lookahead` | 34 | 35,651,584 | **0** |

## 2. Formal 30-Run Results (3-Rep Medians & Paired Deltas)

- Paired deltas (`B / A`) are medians of the 3 per-rep paired percentage changes `(B_i - A_i) / A_i`, not ratios of arm medians.
- `QD_bn = nvme_write_ticks_ms / (bench_s * 1000.0)` (cumulative NVMe write ticks from `/proc/diskstats` normalized by the `bench_s` measurement window).

| Workload | Metric | `full_lookahead` | `point_only_lookahead` | Paired Delta (`B / A`) |
| :--- | :--- | ---: | ---: | ---: |
| **point_c1** | TPS (`bench_s` / `el_s`) | 10,568.47 / 10,443.37 | 8,930.16 / 8,841.85 | **-2.41%** / -2.45% |
| | CPU/put (µs) | 59.03 | 68.22 | +1.86% |
| | P99 / P99.9 (ms) | 0.19 / 0.23 | 0.33 / 0.41 | **+58.88% / +63.67%** |
| | NVMe MiB / B/put | 1,622.11 / 17,009.01 | 1,611.88 / 16,901.78 | -0.62% |
| | NVMe writes / `QD_bn` | 212,697 / 0.42 | 211,175 / 0.39 | -0.72% / -2.24% |
| | SSD BW (`bench` / `el` MiB/s) | 171.43 / 169.40 | 143.90 / 142.47 | -3.22% / -3.25% |
| **point_c32** | TPS (`bench_s` / `el_s`) | 113,277.09 / 98,672.69 | 109,279.10 / 95,704.05 | **-3.53%** / -3.21% |
| | CPU/put (µs) | 33.04 | 32.95 | +0.09% |
| | P99 / P99.9 (ms) | 0.50 / 0.87 | 0.66 / 0.94 | **+33.14%** / +8.83% |
| | NVMe MiB / B/put | 884.79 / 9,277.64 | 876.64 / 9,192.24 | -0.99% |
| | NVMe writes / `QD_bn` | 48,524 / 1.32 | 46,189 / 1.24 | -4.89% / -6.16% |
| | SSD BW (`bench` / `el` MiB/s) | 1,003.54 / 874.16 | 960.53 / 839.98 | -4.54% / -4.22% |
| **point_c128** | TPS (`bench_s` / `el_s`) | 148,374.40 / 123,987.62 | 149,892.36 / 125,233.08 | **+1.28%** / +0.91% |
| | CPU/put (µs) | 34.59 | 34.30 | -0.17% |
| | P99 / P99.9 (ms) | 1.36 / 1.49 | 1.38 / 1.54 | +1.17% / +4.05% |
| | NVMe MiB / B/put | 836.48 / 8,771.09 | 832.35 / 8,727.80 | -0.47% |
| | NVMe writes / `QD_bn` | 26,793 / 1.22 | 26,305 / 1.60 | -1.68% / **+31.89%** |
| | SSD BW (`bench` / `el` MiB/s) | 1,241.12 / 1,037.13 | 1,247.63 / 1,042.37 | +0.54% / +0.18% |
| **batch64_t16** | TPS (`bench_s` / `el_s`) | 898,835.54 / 593,922.31 | 1,291,926.95 / 736,936.85 | **+43.39% / +24.08%** |
| | CPU/put (µs) | 4.92 | 4.50 | -9.03% |
| | P99 / P99.9 (ms) | 1.66 / 1.87 | 1.08 / 1.19 | **-35.19% / -36.08%** |
| | NVMe MiB / B/put | 682.43 / 2,236.17 | 352.46 / 1,154.96 | **-48.35%** |
| | NVMe writes / `QD_bn` | 8,653 / 2.00 | 5,880 / 1.29 | -32.40% / -36.92% |
| | SSD BW (`bench` / `el` MiB/s) | 1,918.02 / 1,266.36 | 1,423.00 / 811.70 | -25.93% / -35.90% |
| **mixed_t16_b2** | TPS (`bench_s` / `el_s`) | 172,319.97 / 143,955.58 | 158,034.86 / 134,547.81 | **-7.42%** / -6.46% |
| | CPU/put (µs) | 16.55 | 16.05 | -3.42% |
| | P99 / P99.9 (ms) | 0.59 / 0.76 | 0.60 / 0.83 | +1.11% / +8.97% |
| | NVMe MiB / B/put | 487.13 / 5,107.92 | 408.75 / 4,286.10 | -16.09% |
| | NVMe writes / `QD_bn` | 23,607 / 0.98 | 26,455 / 0.96 | +11.80% / -2.68% |
| | SSD BW (`bench` / `el` MiB/s) | 839.42 / 701.25 | 653.38 / 556.73 | -22.16% / -20.61% |
| | `mixed_wal` point (`ops/s` / P99) | 58,909.30 / 0.57 ms | 52,366.43 / 0.58 ms | **-10.88%** / +2.28% |
| | `mixed_wal` batch (`ent/s` / `req/s` / P99) | 113,410.66 / 7,089.24 / 0.68 ms | 105,806.16 / 6,613.28 / 0.64 ms | **-5.62%** / -5.64% / -5.82% |

## 3. Findings & Measurement Limits

1. **Pure Batch (`batch64_t16`)**: `PointOnlyLookahead` skips zero-init (`initialized_bytes = 0` in `sanity_batch_ponly`) and captures the full Batch improvement: `+43.39%` bench TPS (`+24.08%` elapsed), `-35.19%` P99, and `-48.35%` `B/put`.
2. **Pure Point (`C1`, `C32`, `C128`)**: `point_c128` (`+1.28%` bench TPS) is near parity with `+31.89%` higher `QD_bn`, while `point_c32` drops `-3.53%` (`+33.14%` P99). `point_c1` shows high run-to-run variance across the 3 paired reps (`+0.61%`, `-2.41%`, `-17.52%`), with a sharp tail-rep drop alongside large P99 (`+58.88%`) and P99.9 (`+63.67%`) regressions.
3. **Mixed (`mixed_t16_b2`)**: Total bench TPS drops `-7.42%` (point `-10.88%`, batch `-5.62%`). By inspection of `register_extent_policy`, policy selection is per 1 MiB extent on first touch (or speculative background preparation), rather than per request or per group: once a 1 MiB extent is tagged `FallocateOnly`, subsequent point writes in that extent write to uninitialized space. This is a hypothesis from code inspection pending actual extent-policy hit counters.
4. **Measurement limits**: `point_c128` and `batch64_t16` bench windows are short (~0.25–0.67 s), and only `ext4` was tested (no XFS comparison).

## 4. Archived Files

- [runs.csv](runs.csv)
- [run_pointonly.py](run_pointonly.py)
- [summary.json](summary.json)
- [remote-exit.json](remote-exit.json)
- [host-metadata.json](host-metadata.json)
- [sanity/sanity_point_full_result.json](sanity/sanity_point_full_result.json)
- [sanity/sanity_point_ponly_result.json](sanity/sanity_point_ponly_result.json)
- [sanity/sanity_batch_full_result.json](sanity/sanity_batch_full_result.json)
- [sanity/sanity_batch_ponly_result.json](sanity/sanity_batch_ponly_result.json)
