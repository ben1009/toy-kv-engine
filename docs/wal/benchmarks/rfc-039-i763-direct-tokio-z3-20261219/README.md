# RFC 039 #763 — Z3 `Direct Tokio` vs `Blocking Pool` A/B Acceptance Benchmark (2026-12-19)

24-run formal non-`bench` Release sweep (plus 8 separate `--features bench` diagnostic runs) on GCP `z3-highmem-16-highlssd` (`us-east1-b`, `1ssd` clean `ext4`), evaluating `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1` (`direct_tokio`) against `0` (`blocking`) with matched `writev=8`, `Ticket Window=128`, `Prepare Permits=16`, and `FullLookahead 1 MiB`.

## 1. Verdict & Promotion-Gate Assessment

**`direct_tokio` clears the `point_c128 >= 134K TPS` gate and outperforms matched `blocking` across all multi-writer workloads (`point_c16`, `point_c32`, `point_c128`) on throughput, CPU/put, and tail latency:**

- **`point_c128`**: `146,713.21` vs `141,627.11` ops/s (`+3.59%` paired, `3/3` wins; `elapsed_s` `123,043.69` vs `119,324.50`, `+3.12%`), **`-50.45%` CPU/put** (`34.65` vs `69.61 µs`), **`-23.37%` P99** (`1.380` vs `1.790 ms`), **`-38.08%` P99.9** (`1.510` vs `2.440 ms`).
- **`point_c32`**: `112,891.44` vs `97,382.81` ops/s (**`+15.43%` paired**, `3/3` wins), **`-41.53%` CPU/put** (`33.06` vs `57.13 µs`), **`-21.19%` P99** (`0.510` vs `0.650 ms`).
- **`point_c16`**: `80,893.49` vs `72,976.25` ops/s (**`+10.86%` paired**, `3/3` wins), **`-32.39%` CPU/put** (`33.85` vs `50.10 µs`), **`-17.82%` P99** (`0.430` vs `0.520 ms`).
- **`point_c1` (20K ops single-writer guardrail)**: Inconclusive due to high run-to-run variance on short `~2s` `ext4` fsync runs. The 3 formal paired TPS deltas were `-6.11%`, `-14.93%`, and `+19.47%` (medians `9,320.78` vs `9,927.09` ops/s, `1/3` wins; CPU/put `-10.32%`, P99 `+4.37%`, P99.9 `-20.83%`). Although the single `bench` diagnostic run (`diag_point_c1`) measured `10,272.80` vs `9,061.30` ops/s (`+13.37%`), a single diagnostic run cannot prove non-regression; longer-window `point_c1` plus `Batch`/`Mixed` guardrails are required before default promotion.

## 2. Test Setup, Verification & Cleanup

- **Source commit**: `ddf1b8daed6193118e8f7e267fbbda6ef5c817a2` (`main`, zero VM-only patches).
- **Archive SHA-256**: `6bab29d89f61810bb240ac40e48726164de39de41a0fe4a8288831a3fc833f1d` (`24/24` formal + `8/8` diagnostic, `failed_runs: 0`, `sst_count: 0` across all runs). All 24/24 formal `result.json` records were verified to report `params.v8_native_direct_tokio_point == (arm == "direct_tokio")` (`0` mismatches). `run_direct_tokio.py` was also updated post-archive to verify `host-metadata.json["cur_commit"] == CUR_COMMIT` before reusing staged binaries and to assert `params.v8_native_direct_tokio_point` in `run_one()`.
- **Machine & Storage**: `z3-highmem-16-highlssd` (`us-east1-b`, 16 vCPU Intel Xeon Platinum 8481C Sapphire Rapids, 128 GiB RAM, `taskset -c 0-15`, 8 Tokio threads, `1ssd` `/dev/nvme1n1` formatted `ext4` with `lazy_itable_init=0,lazy_journal_init=0`, `ext4lazyinit` verified absent).
- **Shared V8 Baseline**:
  - `TOYKV_WAL_V8_DURABILITY_MODE=native_async`
  - `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`
  - `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`
  - `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`
  - `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=0`
  - `TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`
  - `TOYKV_WAL_V8_EXTENT_WINDOW_KIB=1024`
  - `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS` unset (default `8`)
  - `--wal --pitr --pitr-format v8 --wal-io-mode parallel --compaction none --target-sst-size 536870912 --memtable-limit 4 --value-size 1024`
- **Arms (single variable, same binary)**:
  - `blocking`: `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=0`
  - `direct_tokio`: `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`
- **Cloud cleanup**: All 5 temporary Terraform-managed GCP resources were destroyed via `terraform destroy` and verified absent (`[]` across `instances`, `disks`, `firewall-rules`, `networks`, and `subnets`).

## 3. Formal 24-Run Results (3-Rep Medians & Paired Deltas)

- Paired deltas (`vs blocking`) are medians of the 3 per-rep counterbalanced percentage changes `(direct_tokio_i - blocking_i) / blocking_i`, not ratios of arm medians.
- `QD_bn = nvme_write_ticks_ms / (bench_s * 1000.0)` (cumulative NVMe write ticks from `/proc/diskstats` normalized by the `bench_s` measurement window).

| Workload | Metric | `blocking` | `direct_tokio` | Paired (`vs blocking`) | Wins |
| :--- | :--- | ---: | ---: | ---: | :---: |
| **point_c1** | TPS (`bench_s`) | 9,927.09 | 9,320.78 | `-6.11%` | 1/3 |
| *(20K ops)* | TPS (`elapsed_s`) | 9,520.47 | 8,957.30 | `-5.92%` | 1/3 |
| | CPU/put (µs) | 73.74 | 65.50 | `-10.32%` | — |
| | P99 / P99.9 (ms) | 0.180 / 0.280 | 0.190 / 0.220 | `+4.37%` / `-20.83%` | — |
| | B/put / NVMe writes | 16,988.36 / 42,406 | 17,133.57 / 42,710 | `+0.85%` / `+0.71%` | — |
| | `QD_bn` / SSD BW (`bench` MiB/s) | 0.39 / 160.83 | 0.42 / 152.24 | `+8.48%` / `-5.34%` | — |
| **point_c16** | TPS (`bench_s`) | 72,976.25 | 80,893.49 | **`+10.86%`** | **3/3** |
| *(100K ops)* | TPS (`elapsed_s`) | 66,655.32 | 73,327.45 | `+10.12%` | 3/3 |
| | CPU/put (µs) | 50.10 | 33.85 | **`-32.39%`** | — |
| | P99 / P99.9 (ms) | 0.520 / 0.920 | 0.430 / 0.720 | **`-17.82%` / `-21.08%`** | — |
| | B/put / NVMe writes | 9,694.82 / 68,440 | 9,792.51 / 72,640 | `+1.04%` / `+5.50%` | — |
| | `QD_bn` / SSD BW (`bench` MiB/s) | 1.08 / 675.00 | 1.26 / 756.36 | `+16.40%` / `+12.12%` | — |
| **point_c32** | TPS (`bench_s`) | 97,382.81 | 112,891.44 | **`+15.43%`** | **3/3** |
| *(100K ops)* | TPS (`elapsed_s`) | 86,370.72 | 98,588.94 | `+13.66%` | 3/3 |
| | CPU/put (µs) | 57.13 | 33.06 | **`-41.53%`** | — |
| | P99 / P99.9 (ms) | 0.650 / 0.990 | 0.510 / 0.860 | **`-21.19%` / `-10.89%`** | — |
| | B/put / NVMe writes | 9,222.18 / 50,883 | 9,278.01 / 48,923 | `+0.60%` / `-3.85%` | — |
| | `QD_bn` / SSD BW (`bench` MiB/s) | 1.14 / 856.48 | 1.32 / 998.89 | `+16.92%` / `+16.13%` | — |
| **point_c128** | TPS (`bench_s`) | 141,627.11 | 146,713.21 | **`+3.59%`** | **3/3** |
| *(100K ops)* | TPS (`elapsed_s`) | 119,324.50 | 123,043.69 | `+3.12%` | 3/3 |
| | CPU/put (µs) | 69.61 | 34.65 | **`-50.45%`** | — |
| | P99 / P99.9 (ms) | 1.790 / 2.440 | 1.380 / 1.510 | **`-23.37%` / `-38.08%`** | — |
| | B/put / NVMe writes | 8,740.37 / 29,023 | 8,769.54 / 26,790 | `+0.33%` / `-8.20%` | — |
| | `QD_bn` / SSD BW (`bench` MiB/s) | 1.22 / 1,180.53 | 1.24 / 1,227.00 | `+2.40%` / `+3.94%` | — |

## 4. Diagnostic Group-Commit & Ticket Occupancy Breakdown (`--features bench`)

The 8 runs below used `write-perf-diag` (`--features bench`, `wal_runtime_counters_available == true`, `sliding-lookahead` with `initialized_bytes > 0`); they are diagnostic counter runs and not formal unprofiled scores.

- `cycle_us = bench_s * 1e6 / sync_count` is the derived mean inter-commit interval across the benchmark window, not a directly measured single-group lifecycle duration; `fdatasync/sync` and `frontier/sync` are recorded stage latencies per sync, not raw SSD device service times.
- `avg_inflight = v8_inflight_tickets_event_sampled_occupancy_sum / v8_inflight_tickets_event_sampled_occupancy_samples` is the event-sampled mean inflight ticket occupancy (recorded once on each ticket admission and once on each durable frontier publication, so `samples = ops + sync_count`), not a time-weighted mean.

| Run | TPS | `sync_wait` /put | `groups` (`KV/grp`) | `syncs` (`cycle_us`) | `fdatasync` /sync | `frontier` /sync | `avg_inflight` / `max` | `writev_sqes` | `ooo` | `win_full` |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: | ---: |
| `diag_point_c1_blocking` | 9,061.3 | 75.0 µs | 20,000 (`1.00`) | 20,000 (`110.4 µs`) | 13.6 µs | 25.0 µs | `0.50` / 1 | 0 | 0 | 0 |
| `diag_point_c1_direct_tokio` | 10,272.8 | 81.3 µs | 20,000 (`1.00`) | 20,000 (`97.3 µs`) | 13.8 µs | 24.2 µs | `0.50` / 1 | 0 | 0 | 0 |
| `diag_point_c16_blocking` | 68,995.1 | 180.0 µs | 13,835 (`7.23`) | 13,835 (`104.8 µs`) | 30.0 µs | 37.0 µs | `11.31` / 16 | 25,221 | 5,384 | 0 |
| `diag_point_c16_direct_tokio` | 75,702.0 | 176.4 µs | 14,560 (`6.87`) | 14,560 (`90.7 µs`) | 29.2 µs | 34.2 µs | `11.16` / 16 | 25,541 | 3,300 | 0 |
| `diag_point_c32_blocking` | 92,131.9 | 263.3 µs | 8,218 (`12.17`) | 8,218 (`132.1 µs`) | 42.3 µs | 46.4 µs | `21.87` / 32 | 22,526 | 9,727 | 0 |
| `diag_point_c32_direct_tokio` | 107,097.1 | 240.1 µs | 8,371 (`11.95`) | 8,371 (`111.5 µs`) | 39.7 µs | 39.9 µs | `21.68` / 32 | 21,387 | 5,260 | 0 |
| `diag_point_c128_blocking` | 137,298.2 | 546.7 µs | 3,057 (`32.71`) | 3,057 (`238.3 µs`) | 85.3 µs | 73.4 µs | `69.84` / 128 | 18,262 | 28,180 | 0 |
| `diag_point_c128_direct_tokio` | 151,341.0 | 586.6 µs | 3,140 (`31.85`) | 3,140 (`210.4 µs`) | 80.6 µs | 76.0 µs | `69.01` / 128 | 16,089 | 6,385 | 0 |

## 5. Archived Files

- [runs.csv](runs.csv)
- [diag.csv](diag.csv)
- [run_direct_tokio.py](run_direct_tokio.py)
- [summary.json](summary.json)
- [remote-exit.json](remote-exit.json)
- [host-metadata.json](host-metadata.json)
- [diag/](diag)
