# RFC 039 M3b: Caller-Led Natural Batch Admission Evaluation on GCP (`c4-standard-16-lssd`, 2026-12-15)

## Verdict

**Not promoted (keep `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1` as the default).**

On unprofiled `--no-default-features --release` binaries under `TOYKV_WAL_V8_DURABILITY_MODE=native_async`:

- **`Point32` (`MaxBatch=8` vs `MaxBatch=1`)** improved throughput by **`+1.91%`** (5-rep median `76,456` vs `75,029` ops/s, `5/5` paired wins) and reduced tail latency (`P99 -12.68%`, `P99.9 -14.39%`), with `+3.28%` `CPU/put`. This misses the **`>= +15%` TPS** (`>= 85.3K ops/s` vs `74.2K` historical) M3b acceptance gate.
- **`Point1`** (`+2.84%` TPS, `4/5` wins, `+0.27%` CPU/put, `-15.41%` P99) and **`Point8`** (`+4.34%` TPS, `3/5` wins, `+1.69%` CPU/put, `-8.46%` P99) showed no throughput regression.
- **`Async C32`** (`MaxBatch=8` vs `1`) was flat (`-0.57%` TPS, `1/5` wins, `+3.78%` CPU/put, `+0.37%` P99).

Separate `--features bench --release` diagnostics (`10` runs) confirm that natural batch admission worked as designed on `Point32` (`avg_batch_size` `3.46` / `3.39`, `-71%` outer lock acquisitions, `pending_waiters_on_release` reduced from `9.15–10.07` to `0.00`, WAL `fsync` SQEs reduced `-13.3%`, and `avg_data_group_size` increased from `1.22` to `1.81`), but outer sequencer idle time rose to `29.95 µs` (`63.4%` of the trace window), `inflight_groups_max` dropped from `30` to `20`, and `backpressure_stops` reached `1,327–1,365` (`2,510` on `Async C32`). Per the M3b decision tree (`Point32` gain `< 5%`), Coordinator batch allocation is deferred in favor of downstream backpressure and closed-loop request-cycle attribution.

---

## Test Setup & Provenance

- **Commit**: `5fc1133cad3464dc0bde81af91d6406470e02d15` (`main` after PR #724 squash-merge)
- **Host**: GCP `c4-standard-16-lssd` (16 vCPUs, Intel Granite Rapids, 2× NVMe Local SSDs in RAID-0 `/dev/md127`, `ext4` mounted at `/mnt/test-ssd`, `us-central1-a`)
- **Binaries**:
  - Formal 50 runs: `cargo build --package kv-engine --bin write-perf --release --no-default-features` (`TOYKV_BENCH_*` unset)
  - Diagnostic 10 runs: `cargo build --package kv-engine --bin write-perf --release --features bench` (`TOYKV_BENCH_V8_SEQ_HANDOFF_TRACE_CAP=4096` + `--wal-sync-diagnostics`)
- **Common `write-perf` flags**: `--value-size 1024 --compaction none --wal --pitr --pitr-format v8 --wal-io-mode parallel --latency-sample-every 10 --output json`
- **Workload parameters**:
  - `point1`: `--bench wal_concurrent --threads 1 --num 40000` (`MaxBatch` `1, 8`, counterbalanced × 5 reps = 10 runs)
  - `point8`: `--bench wal_concurrent --threads 8 --num 80000` (`MaxBatch` `1, 8`, counterbalanced × 5 reps = 10 runs)
  - `point32`: `--bench wal_concurrent --threads 32 --num 100000` (`MaxBatch` `1, 2, 4, 8`, cyclic Latin square × 5 reps = 20 runs)
  - `async_c32`: `--bench wal_async_point --threads 32 --tokio-threads 4 --num 100000` (`MaxBatch` `1, 8`, counterbalanced × 5 reps = 10 runs)
  - Diagnostic suite: `point32` (`MaxBatch` `1, 2, 4, 8` × 2 reps = 8 runs) + `point8` (`MaxBatch=8`, 1 run) + `async_c32` (`MaxBatch=8`, 1 run)
- **Raw archive verification**: `60/60` completed (`complete: true`, `failed: false`), SHA-256 `571f6b0a57c154e089a62ead5236df6880f3f63bee3ec8addd8abb4943ef4c76`

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 60 formal and diagnostic run records
- [`summary_medians.csv`](summary_medians.csv) — 5-rep formal medians and paired deltas vs `MaxBatch=1`
- [`diag_summary.csv`](diag_summary.csv) — 10-run Sequencer, WAL, and NVMe diagnostic metrics

---

## Formal Performance Results (50 Runs, Non-`bench` Release)

Values are 5-rep medians; deltas are medians of per-rep paired percentage changes vs `MaxBatch=1`.

| Workload | MaxBatch | TPS (ops/s) | TPS Delta (Wins) | CPU/put (µs) | CPU Delta | P99 (ms) | P99 Delta | P99.9 (ms) | P99.9 Delta | NVMe QD | Write (MiB) |
| :--- | :---: | ---: | :---: | ---: | :---: | ---: | :---: | ---: | :---: | ---: | ---: |
| `point1` | 1 | 6,220 | — | 67.88 | — | 0.714 | — | 0.928 | — | 0.454 | 650.1 |
| `point1` | 8 | 6,401 | `+2.84%` (4/5) | 68.06 | `+0.27%` | 0.604 | `-15.41%` | 0.943 | `+8.30%` | 0.453 | 651.4 |
| `point8` | 1 | 31,243 | — | 33.94 | — | 0.878 | — | 1.341 | — | 1.213 | 797.2 |
| `point8` | 8 | 32,296 | `+4.34%` (3/5) | 34.89 | `+1.69%` | 0.940 | `-8.46%` | 1.246 | `-10.12%` | 1.147 | 798.5 |
| `point32` | 1 | 75,029 | — | 56.48 | — | 1.122 | — | 1.412 | — | 1.866 | 892.0 |
| `point32` | 2 | 74,973 | `-0.21%` (2/5) | 56.87 | `+1.10%` | 0.991 | `-15.11%` | 1.237 | `-24.22%` | 1.755 | 894.4 |
| `point32` | 4 | 75,627 | `+0.66%` (4/5) | 58.13 | `+3.09%` | 1.045 | `-5.78%` | 1.398 | `-0.57%` | 1.893 | 884.0 |
| `point32` | 8 | 76,456 | `+1.91%` (5/5) | 58.28 | `+3.28%` | 0.982 | `-12.68%` | 1.209 | `-14.39%` | 1.949 | 879.3 |
| `async_c32` | 1 | 77,132 | — | 50.68 | — | 1.297 | — | 1.645 | — | 2.519 | 867.0 |
| `async_c32` | 8 | 76,869 | `-0.57%` (1/5) | 52.47 | `+3.78%` | 1.283 | `+0.37%` | 1.556 | `+7.03%` | 2.579 | 871.8 |

---

## Three-Layer Diagnostic Results (10 Runs, `--features bench`)

| Run | TPS (ops/s) | Avg Batch | Batches | Queue Wait (µs) | Handoffs / Mean (µs) | BP Stops | Hold Mean (µs) | Waiters on Rel | Gap w/ Waiters (µs) | Idle Gap (µs) | Fsync SQEs | Avg DATA Grp | Inflight Max |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_point32_r0_b1` | 71,687 | 1.00 | 100,000 | 0.00 | 0 / 0.00 | 0 | 6.36 | 10.07 | 5.96 | 39.94 | 10,491 | 1.22 | 30 |
| `diag_point32_r1_b1` | 72,731 | 1.00 | 100,000 | 0.00 | 0 / 0.00 | 0 | 6.18 | 9.15 | 5.62 | 39.59 | 10,508 | 1.23 | 28 |
| `diag_point32_r0_b2` | 69,680 | 1.90 | 52,581 | 125.24 | 45,621 / 9.53 | 758 | 11.67 | 0.00 | 0.00 | 15.48 | 10,790 | 1.28 | 24 |
| `diag_point32_r1_b2` | 69,319 | 1.90 | 52,605 | 122.55 | 45,521 / 9.48 | 773 | 11.58 | 0.00 | 0.00 | 15.61 | 10,724 | 1.28 | 26 |
| `diag_point32_r0_b4` | 73,178 | 2.88 | 34,711 | 71.88 | 21,059 / 8.75 | 1,006 | 16.15 | 0.00 | 0.00 | 23.28 | 9,446 | 1.55 | 21 |
| `diag_point32_r1_b4` | 72,570 | 2.86 | 35,015 | 73.14 | 21,003 / 8.76 | 1,110 | 16.12 | 0.00 | 0.00 | 22.98 | 9,431 | 1.54 | 21 |
| `diag_point32_r0_b8` | 72,232 | 3.46 | 28,929 | 60.87 | 12,434 / 8.56 | 1,327 | 17.31 | 0.00 | 0.00 | 29.95 | 9,107 | 1.81 | 20 |
| `diag_point32_r1_b8` | 72,908 | 3.39 | 29,465 | 59.87 | 12,486 / 8.36 | 1,365 | 16.86 | 0.00 | 0.00 | 29.72 | 9,091 | 1.79 | 20 |
| `diag_point8_r0_b8` | 30,841 | 1.29 | 62,139 | 11.40 | 3,703 / 6.28 | 0 | 2.80 | 0.00 | 0.00 | 36.11 | 19,111 | 1.07 | 8 |
| `diag_async_c32_r0_b8` | 74,377 | 1.41 | 71,016 | 12.86 | 8,901 / 5.69 | 2,510 | 4.07 | 0.00 | 0.00 | 15.03 | 8,586 | 1.26 | 30 |

---

## Analysis & Next Steps

1. **Sequencer lock handoff was genuinely reduced**: On `Point32` (`MaxBatch=8`), `FlatCombinerQueue` batched `3.39–3.46` requests per acquisition (`-71%` outer lock entries), eliminated `pending_waiters_on_release` (`9.15–10.07` → `0.00`), and amortized outer lock hold to `~5.0 µs/req`.
2. **Downstream pipeline & supply evidence**:
   - Despite faster outer sequencing, `Point32` throughput plateaued at `~76.5K ops/s` (`~419 µs` closed-loop per-thread cycle across 32 threads), and the outer sequencer lock was idle for `29.72–29.95 µs` per acquisition (`~63%` of the 4096-event trace window).
   - At `MaxBatch=8`, `inflight_groups_max` fell from `28–30` to `20` and `backpressure_stops` reached `1,327–1,365` (`2,510` on `Async C32`). Combined with `NVMe QD` remaining low (`1.95` on `Point32`, `2.58` on `Async C32`), these observations point to downstream backpressure / closed-loop durability and wakeup latency rather than outer sequencer lock contention as the primary ceiling at `~76K ops/s`.
   - Note that `sequencer_handoff_trace` captures 4,096 post-warmup outer lock acquisitions (`configure_skip = 20000`) and `remaining_inflight_tickets()` backpressure stops are observed only when batching is enabled (`MaxBatch > 1`); full closed-loop stage breakdown (`encode` vs `ticket backpressure` vs `durability wait` vs `publication/resume`) was not directly instrumented in this run.
3. **Next Steps**:
   - Keep `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1` as the default and defer Coordinator batch allocation.
   - Run targeted closed-loop latency & backpressure attribution on `Point32` (accounting for the ~350 µs spent outside `queue_wait` + `admission`) alongside Track 2 Async supply attribution (`--tokio-threads` sweep) on `Async C32`.
