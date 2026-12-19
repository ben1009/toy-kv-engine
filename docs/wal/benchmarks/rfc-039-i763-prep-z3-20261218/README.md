# RFC 039 #763 — Z3 `Prepare Permits` 16 / 32 / 64 A/B Benchmark (2026-12-18)

18-run formal non-`bench` Release sweep (plus 6 separate `--features bench` diagnostic runs) on GCP `z3-highmem-16-highlssd` (`us-east1-b`, `1ssd` clean `ext4`), testing whether increasing `TOYKV_WAL_V8_NATIVE_PREP_PERMITS` (`16` vs `32` vs `64`) improves `point_c32` or `point_c128` throughput with `Ticket Window=128` and `FullLookahead`.

## 1. Test Setup & Verification

- **Source commit**: `21710ddd94f4b1133bef1f2a99ee289073a6118d` (`main`).
- **Archive SHA-256**: `4d62fe0a638f8593b5b21c902491d59df5c73f23c7651d5d1737d7a152e14b10` (`18/18` formal + `6/6` diagnostic, `failed_runs: 0`).
- **Machine & Storage**: `z3-highmem-16-highlssd` (16 vCPU Intel Sapphire Rapids, 128 GiB RAM, `taskset -c 0-15`, 8 Tokio threads, `1ssd` `/dev/nvme1n1` formatted `ext4` with `lazy_itable_init=0,lazy_journal_init=0`, `ext4lazyinit` verified absent).
- **Shared V8 Baseline**:
  - `TOYKV_WAL_V8_DURABILITY_MODE=native_async`
  - `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`
  - `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`
  - `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`
  - `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=0`
  - `TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`
  - `TOYKV_WAL_V8_EXTENT_WINDOW_KIB=1024`
  - `--wal --pitr --pitr-format v8 --wal-io-mode parallel --compaction none --target-sst-size 536870912 --memtable-limit 4 --value-size 1024`
- **Arms**: `p16` (`TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`), `p32` (`32`), `p64` (`64`).
- **Formal Matrix**: `point_c32` (100K ops), `point_c128` (100K ops) × 3 arms × 3 counterbalanced reps (`18` runs, `write-perf-prod`, `--no-default-features`, `wal_runtime_counters_available == false`, `sst_count == 0`).

## 2. Formal 18-Run Results (3-Rep Medians & Paired Deltas)

- Paired deltas (`vs p16`) are medians of the 3 per-rep paired percentage changes `(arm_i - p16_i) / p16_i`, not ratios of arm medians.
- `QD_bn = nvme_write_ticks_ms / (bench_s * 1000.0)` (cumulative NVMe write ticks from `/proc/diskstats` normalized by the `bench_s` measurement window).

| Workload | Metric | `p16` | `p32` (`vs p16`) | `p64` (`vs p16`) |
| :--- | :--- | ---: | ---: | ---: |
| **point_c32** | TPS (`bench_s`) | 113,578.18 | 113,408.85 (`-0.11%`) | 113,311.47 (`-0.23%`) |
| | TPS (`elapsed_s`) | 99,036.44 | 98,746.76 (`+0.01%`) | 98,918.58 (`-0.31%`) |
| | CPU/put (µs) | 33.28 | 33.34 (`+0.26%`) | 33.09 (`-0.54%`) |
| | P99 / P99.9 (ms) | 0.51 / 0.88 | 0.50 (`-1.09%`) / 0.91 (`+3.33%`) | 0.52 (`+3.14%`) / 0.91 (`+2.58%`) |
| | B/put / NVMe writes | 9,278.42 / 48,894 | 9,282.56 (`+0.04%`) / 48,675 (`-0.12%`) | 9,259.25 (`-0.21%`) / 48,128 (`-1.57%`) |
| | `QD_bn` / SSD BW (`bench` MiB/s) | 1.33 / 1,005.13 | 1.30 (`-0.73%`) / 1,003.96 (`-0.07%`) | 1.29 (`-2.64%`) / 1,000.58 (`-0.45%`) |
| **point_c128** | TPS (`bench_s`) | 149,750.21 | 148,442.39 (`-0.87%`) | 148,712.39 (`-0.85%`) |
| | TPS (`elapsed_s`) | 125,245.81 | 124,150.79 (`-0.87%`) | 124,212.73 (`-0.86%`) |
| | CPU/put (µs) | 34.53 | 34.70 (`+0.09%`) | 34.38 (`-0.80%`) |
| | P99 / P99.9 (ms) | 1.36 / 1.50 | 1.37 (`+0.58%`) / 1.47 (`-3.14%`) | 1.36 (`-0.79%`) / 1.45 (`-3.36%`) |
| | B/put / NVMe writes | 8,776.05 / 26,700 | 8,777.97 (`+0.12%`) / 26,742 (`-0.20%`) | 8,767.73 (`-0.11%`) / 26,613 (`-0.81%`) |
| | `QD_bn` / SSD BW (`bench` MiB/s) | 1.24 / 1,251.89 | 1.22 (`-1.23%`) / 1,241.02 (`-0.74%`) | 1.23 (`-0.25%`) / 1,243.47 (`-1.01%`) |

## 3. Diagnostic Group-Commit & Preparation Breakdown (`--features bench`, 100K ops)

The 6 runs below used `write-perf-diag` (`--features bench`, `wal_runtime_counters_available == true`, `sliding-lookahead` with `initialized_bytes > 0`); they are diagnostic counter runs and not formal unprofiled scores.

- `cycle_us = bench_s * 1e6 / sync_count` is the derived mean inter-commit interval across the benchmark window, not a directly measured single-group lifecycle duration; `fdatasync/sync` and `frontier/sync` are recorded stage latencies per sync, not raw SSD device service times.
- `avg_inflight = v8_inflight_tickets_event_sampled_occupancy_sum / v8_inflight_tickets_event_sampled_occupancy_samples` is the event-sampled mean inflight ticket occupancy (recorded once on each ticket admission and once on each durable frontier publication, so `samples = ops + sync_count`), not a time-weighted mean.

| Run | TPS | `prep_wait` /put | `sync_wait` /put | `groups` (`KV/grp`) | `syncs` (`cycle_us`) | `fdatasync` /sync | `frontier` /sync | `avg_inflight` / `max_inflight` | `writev_sqes` | `ooo` | `win_full` |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_point_c32_p16` | 108,158.2 | 208.3 ns | 238.5 µs | 8,364 (`11.96`) | 8,364 (`110.5 µs`) | 37.9 µs | 39.6 µs | `21.86` / 32 | 21,369 | 5,013 | 0 |
| `diag_point_c32_p32` | 105,645.7 | 220.8 ns | 243.7 µs | 8,308 (`12.04`) | 8,308 (`113.9 µs`) | 40.6 µs | 40.3 µs | `21.56` / 32 | 21,018 | 5,472 | 0 |
| `diag_point_c32_p64` | 109,727.4 | 228.8 ns | 235.4 µs | 8,357 (`11.97`) | 8,357 (`109.1 µs`) | 38.9 µs | 39.3 µs | `21.79` / 32 | 21,438 | 5,020 | 0 |
| `diag_point_c128_p16` | 152,760.4 | 225.1 ns | 572.6 µs | 3,231 (`30.95`) | 3,231 (`202.6 µs`) | 77.5 µs | 72.0 µs | `67.92` / 128 | 16,201 | 6,245 | 0 |
| `diag_point_c128_p32` | 147,883.9 | 217.3 ns | 586.4 µs | 3,321 (`30.11`) | 3,321 (`203.6 µs`) | 77.9 µs | 72.1 µs | `67.77` / 128 | 16,049 | 7,105 | 0 |
| `diag_point_c128_p64` | 152,125.0 | 209.6 ns | 568.0 µs | 3,382 (`29.57`) | 3,382 (`194.4 µs`) | 73.4 µs | 69.5 µs | `67.18` / 128 | 16,178 | 6,116 | 0 |

## 4. Conclusions & Measurement Limits

1. **Increasing `Prepare Permits` beyond 16 gives no throughput gain**: `point_c32` (`-0.11%` / `-0.23%`) and `point_c128` (`-0.87%` / `-0.85%`) are flat across `16 / 32 / 64`, and `native_preparation_wait_ns/put` is already negligible (`~208–229 ns/put`). Keep `Prepare Permits = 16`.
2. **Where `point_c128` cycle time goes**: The derived mean inter-commit interval (`bench_s / sync_count`) is `~202.6 µs` for `30.95` KV (`p16`). Recorded stage latencies for `fdatasync` (`77.5 µs`) + `frontier_write` (`72.0 µs`) total `149.5 µs` (~73.8% of the derived interval). Event-sampled mean ticket occupancy is `67.92 / 128` at `p16` (`v8_inflight_tickets_max == 128`, `v8_ticket_window_full_wait_count == 0`), and `wal_sync_wait` averages `572.6 µs/put` at `p16`.
3. **Measurement limits**: `bench_s` windows are short (~0.66–0.88 s), and only `ext4` was tested.

## 5. Archived Files

- [runs.csv](runs.csv)
- [diag.csv](diag.csv)
- [run_prep.py](run_prep.py)
- [summary.json](summary.json)
- [remote-exit.json](remote-exit.json)
- [host-metadata.json](host-metadata.json)
- [diag/](diag)
