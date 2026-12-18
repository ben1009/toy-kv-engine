# RFC 039 #763 — Z3 `LookaheadFallocateOnly` vs `SlidingLookahead` A/B Benchmark (2026-12-18)

24-run formal non-`bench` Release A/B benchmark on GCP `z3-highmem-16-highlssd` (`us-east1-b`, `1ssd` clean `ext4`), testing whether eliminating background extent zero-initialization (`TOYKV_WAL_V8_EXTENT_FALLOCATE_ONLY=1`, PR #776) halves physical device writes and allows `point_c128` to break past the ~150K TPS plateau.

## 1. Test Setup & Verification

- **Source commit**: `17c642e38ce7bb4c8841505c04ffcd4dcc835c96` (PR #776, merged to `main` as `1d105900` with `LookaheadFallocateOnly` opt-in).
- **Archive SHA-256**: `4da80dfb55853f317551ad73f794dc88719bc339a744fc865f373a31ecfdd1c3` (`24/24` completed, `failed_runs: 0`).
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
  - **Arm A (`lookahead`)**: `TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1` (`SlidingLookahead`)
  - **Arm B (`fallocate_only`)**: `TOYKV_WAL_V8_EXTENT_FALLOCATE_ONLY=1` (`LookaheadFallocateOnly`)
- **Formal Matrix**: `point_c1` (100K ops), `point_c32` (100K ops), `point_c128` (100K ops), `batch64_t16` (320K ops, batch=64) × 3 counterbalanced reps (`A, B`, `B, A`, `A, B`) using `write-perf-prod` (`--no-default-features`, `wal_runtime_counters_available == false`, `sst_count == 0`).

### Diagnostic Sanity Check (`--features bench`, `sanity_c16`)

| Arm | `sliding_extent_preparation.mode` | `fallocate_calls` | `allocated_bytes` | `initialized_bytes` |
| :--- | :--- | ---: | ---: | ---: |
| `lookahead` | `sliding-lookahead` | 46 | 48,234,496 | 48,234,496 |
| `fallocate_only` | `sliding-lookahead-fallocate` | 45 | 47,185,920 | **0** |

## 2. Formal 24-Run Results (3-Rep Medians & Paired Deltas)

| Workload | Metric | `lookahead` | `fallocate_only` | Paired Delta (`B / A`) |
| :--- | :--- | ---: | ---: | ---: |
| **point_c1** | TPS (`bench_s`) | 9,121.34 | 5,909.62 | **-35.21%** |
| | TPS (`elapsed_s`) | 9,018.34 | 5,871.51 | -34.99% |
| | CPU/put (µs) | 67.17 | 65.10 | -3.08% |
| | P99 / P99.9 (ms) | 0.20 / 0.23 | 0.20 / 0.22 | +1.24% / -4.23% |
| | NVMe MiB / B/put | 1,618.06 / 16,966.62 | 2,416.54 / 25,339.21 | **+49.35%** |
| | NVMe writes / `QD_bn` | 211,905 / 0.39 | 400,249 / 0.46 | +88.88% / +18.07% |
| | SSD BW (`bench` / `el` MiB/s) | 147.59 / 146.13 | 142.81 / 141.89 | -3.24% / -2.90% |
| **point_c32** | TPS (`bench_s`) | 113,941.57 | 92,952.76 | **-18.47%** |
| | TPS (`elapsed_s`) | 99,311.65 | 82,974.40 | -16.45% |
| | CPU/put (µs) | 32.76 | 32.89 | +0.06% |
| | P99 / P99.9 (ms) | 0.51 / 0.96 | 0.52 / 0.64 | +2.71% / -31.38% |
| | NVMe MiB / B/put | 884.25 / 9,272.07 | 553.56 / 5,804.52 | **-37.38%** |
| | NVMe writes / `QD_bn` | 48,928 / 1.32 | 65,673 / 1.22 | +34.37% / -7.17% |
| | SSD BW (`bench` / `el` MiB/s) | 1,006.20 / 877.01 | 514.67 / 459.39 | -48.89% / -47.63% |
| **point_c128** | TPS (`bench_s`) | 148,520.38 | 148,552.07 | **+1.11%** |
| | TPS (`elapsed_s`) | 124,269.02 | 124,496.59 | +0.83% |
| | CPU/put (µs) | 34.41 | 33.65 | -3.04% |
| | P99 / P99.9 (ms) | 1.36 / 1.48 | 1.34 / 1.49 | -2.15% / +0.40% |
| | NVMe MiB / B/put | 836.77 / 8,774.12 | 452.52 / 4,745.05 | **-45.96%** |
| | NVMe writes / `QD_bn` | 26,762 / 1.21 | 25,156 / 1.01 | -6.00% / -17.70% |
| | SSD BW (`bench` / `el` MiB/s) | 1,242.77 / 1,039.84 | 673.97 / 564.83 | -45.36% / -45.51% |
| **batch64_t16** | TPS (`bench_s`) | 910,804.21 | 1,260,827.34 | **+38.43%** |
| | TPS (`elapsed_s`) | 604,004.34 | 743,604.93 | +23.43% |
| | CPU/put (µs) | 5.00 | 4.64 | -6.80% |
| | P99 / P99.9 (ms) | 1.65 / 1.91 | 1.12 / 1.22 | **-32.28% / -35.20%** |
| | NVMe MiB / B/put | 682.87 / 2,237.62 | 353.34 / 1,157.84 | **-48.26%** |
| | NVMe writes / `QD_bn` | 8,646 / 1.97 | 5,822 / 1.28 | -32.66% / -35.41% |
| | SSD BW (`bench` / `el` MiB/s) | 1,943.62 / 1,288.92 | 1,392.20 / 819.86 | -28.37% / -36.12% |

## 3. Findings & Measurement Limits

1. **Physical write amplification nearly halved at high concurrency**: `B/put` dropped `-45.96%` on `point_c128` (`8,774.12 → 4,745.05 B/put`) and `-48.26%` on `batch64_t16` (`2,237.62 → 1,157.84 B/put`).
2. **`point_c128` did NOT break past 150K TPS**: Cutting `point_c128` SSD write bandwidth by `45.36%` (`1,242.77 → 673.97 MiB/s`) and `QD_bn` by `17.70%` left throughput flat (`+1.11%`, `148.5K TPS`). This confirms the ~150K TPS `point_c128` ceiling is **not** caused by SSD write bandwidth or zero-initialization I/O.
3. **Workload split (`ext4` unwritten-extent conversion)**: `batch64_t16` benefits strongly (`+38.43%` bench TPS, `-32.28%` P99), while `point_c1` (`-35.21%`) and `point_c32` (`-18.47%`) regress with `+88.88%` and `+34.37%` more NVMe write requests (consistent with `ext4` unwritten-extent conversion and `jbd2` metadata journal overhead on small 4 KiB writes). Keeping `LookaheadFallocateOnly` **opt-in** is appropriate.
4. **Measurement limits**: `point_c128` and `batch64_t16` bench windows are short (~0.3–0.8 s), and only `ext4` was tested (no XFS comparison).

## 4. Archived Files

- [runs.csv](runs.csv)
- [run_fallocate.py](run_fallocate.py)
- [summary.json](summary.json)
- [remote-exit.json](remote-exit.json)
- [host-metadata.json](host-metadata.json)
- [sanity/sanity_lookahead_result.json](sanity/sanity_lookahead_result.json)
- [sanity/sanity_fallocate_only_result.json](sanity/sanity_fallocate_only_result.json)
