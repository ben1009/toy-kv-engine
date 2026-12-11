# RFC 035 U1a Diagnostics Qualification (36-Run Unified `T0–T8` Trace, 2026-12-11)

This report records the verified 36-run GCP qualification of the unified sampled `T0–T8` durability-cycle trace for [RFC 035](../../../rfcs/035-native-async-durability-pipeline-and-default.md) U1a, comparing `base_off` (`259d918f`), `head_off` (`52ff8134`, trace disabled), and `head_on` (`52ff8134`, `--wal-durability-cycle-trace`).

## Environment and Artifact Verification

- **Machine**: GCP `c4-standard-16-lssd` (`us-central1-c`, 16 vCPU `Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`, 1 socket / 8 cores / 2 threads per core)
- **OS / Kernel**: Ubuntu 24.04, Linux `7.0.0-1021-gcp` (`x86_64`)
- **Storage**: 2 × 375 GiB Local NVMe RAID0 (`/dev/md0`, 512 KiB chunks) formatted `ext4` (`rw,relatime,discard,stripe=256`)
- **Commits**: Base `259d918f` (`main`), Head `52ff8134` (`bench/rfc-035-u1a-diagnostics-qualification`)
- **Host Qualification Sanity**:
  - `qual-w16`: `58,103.3 ops/s`
  - `qual-w32`: `71,071.5 ops/s`
- **Matrix Status**: `36/36` runs completed (`exit_code = 0`, `wal_io_stable = true` across all 36 runs), verified local archive SHA-256 `8d447d109694fc8e9d9ff962a150dd1f6e2f0c2742242eae67ac71648b5e5bd0`

## Gate Summary

- **`Head OFF` vs `Base OFF` (≤ +2.0% CPU/put gate)**: **Pass** across all 4 `(workload, driver)` pairs (`-2.08%` to `-0.33%` CPU/put delta).
- **`Head ON` vs `Head OFF` (≤ +5.0% CPU/put gate)**: **Pass** across all 4 `(workload, driver)` pairs (`-0.77%` to `+1.64%` CPU/put delta).
- **Trace Integrity (all 12 `Head ON` runs)**: **Pass** (`invalid_cycle_order_count = 0`, `invalid_client_resume_order_count = 0`, `dropped_cycles = 0`, `dropped_client_resumes = 0`, `valid_trace_match_ratio = 100.00%`, `t1_to_t2_attribution_overflow_count = 0 (0.00%)`, `missing_t0 = 0`, `missing_head_ticket_inputs_ready = 0`, `missing_t1_observed_ready = 0`).
- **`AsyncC16` Native Path (all 18 `AsyncC16` runs)**: **Pass** (`async_point_native_count = 100,000`, `async_point_blocking_point_count = 0` in 18/18 runs).

## `Head OFF` (`52ff8134`) vs `Base OFF` (`259d918f`) (3-Rep Paired Medians)

| Workload | Driver | Base OFF TP (ops/s) | Head OFF TP (ops/s) | TP Delta | Base OFF CPU/put (µs) | Head OFF CPU/put (µs) | CPU/put Delta | Base OFF P99 (ms) | Head OFF P99 (ms) | P99 Delta | ≤ 2% CPU Gate |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `Point8` | `v8_segment` | 37,034.3 | 36,816.0 | -0.59% | 44.86 | 44.08 | -2.08% | 0.665 | 0.667 | +1.14% | Pass |
| `Point8` | `v8_short` | 35,709.7 | 36,184.4 | +1.35% | 37.37 | 37.36 | -0.35% | 0.778 | 0.777 | +0.84% | Pass |
| `AsyncC16` | `v8_segment` | 61,749.1 | 61,453.9 | -0.48% | 56.16 | 55.92 | -0.33% | 0.729 | 0.724 | -1.10% | Pass |
| `AsyncC16` | `v8_short` | 57,234.9 | 56,178.4 | -1.55% | 53.49 | 53.55 | -0.87% | 0.841 | 0.867 | +3.14% | Pass |

## `Head ON` (`--wal-durability-cycle-trace`) vs `Head OFF` (`52ff8134`) (3-Rep Paired Medians)

| Workload | Driver | Head OFF TP (ops/s) | Head ON TP (ops/s) | TP Delta | Head OFF CPU/put (µs) | Head ON CPU/put (µs) | CPU/put Delta | Head OFF P99 (ms) | Head ON P99 (ms) | P99 Delta | ≤ 5% CPU Gate |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `Point8` | `v8_segment` | 36,816.0 | 36,861.0 | +0.45% | 44.08 | 44.44 | +0.82% | 0.667 | 0.663 | -1.55% | Pass |
| `Point8` | `v8_short` | 36,184.4 | 36,266.6 | +0.89% | 37.36 | 38.04 | +1.64% | 0.777 | 0.783 | +0.75% | Pass |
| `AsyncC16` | `v8_segment` | 61,453.9 | 60,748.8 | -0.72% | 55.92 | 55.71 | -0.77% | 0.724 | 0.715 | -0.61% | Pass |
| `AsyncC16` | `v8_short` | 56,178.4 | 55,856.6 | -0.69% | 53.55 | 53.91 | +0.68% | 0.867 | 0.849 | -2.37% | Pass |

## Initial `T0–T8` Stage Breakdown (`Head ON`, 3-Rep Median `p50 / p99` in µs)

| Stage / Metric | `Point8` `v8_segment` | `Point8` `v8_short` | `AsyncC16` `v8_segment` | `AsyncC16` `v8_short` |
| --- | ---: | ---: | ---: | ---: |
| `t0_first_to_t1_observed` | 17.77 / 190.87 | 3.81 / 133.06 | 32.97 / 220.10 | 41.09 / 176.46 |
| `t0_last_to_t1_observed` | 14.71 / 186.60 | 0.76 / 128.66 | 26.02 / 167.83 | 12.98 / 165.89 |
| `head_ticket_inputs_ready_to_observed_ready` | 17.74 / 190.87 | 3.79 / 132.74 | 32.74 / 220.05 | 40.66 / 174.91 |
| `t1_observed_to_t2` | 39.38 / 170.75 | 0.26 / 298.19 | 0.31 / 172.65 | 4.89 / 364.76 |
| `wait_prev_cycle_from_head_ticket_inputs_ready` | 0.00 / 154.96 | 0.00 / 295.27 | 15.76 / 206.34 | 35.35 / 367.64 |
| `wait_prev_cycle_observed` | 0.00 / 0.00 | 0.00 / 294.19 | 0.00 / 0.00 | 0.00 / 357.58 |
| `prev_cycle_overlap_from_t0` | 0.00 / 154.96 | 0.00 / 296.16 | 16.00 / 207.66 | 35.43 / 369.09 |
| `wait_coalesce` | 39.17 / 170.41 | 0.00 / 63.66 | 0.00 / 172.46 | 3.00 / 77.09 |
| `wait_coordinator_retry` | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| `extent_prepare` | 0.36 / 2.14 | 0.00 / 261.50 | 0.26 / 123.91 | 0.00 / 261.47 |
| `wait_t1_to_t2_residual` | 0.20 / 0.69 | 0.18 / 3.25 | 0.12 / 0.89 | 0.29 / 7.49 |
| `t2_to_t3` | 3.86 / 19.44 | 3.74 / 266.15 | 3.82 / 131.02 | 4.10 / 266.31 |
| `t3_to_t4` | 32.84 / 68.46 | 37.09 / 64.59 | 33.53 / 86.64 | 37.87 / 85.32 |
| `t4_to_t5` | 0.21 / 0.88 | 0.77 / 5.28 | 0.22 / 1.12 | 1.05 / 11.16 |
| `t5_to_t6` | 0.94 / 146.65 | 27.75 / 164.81 | 1.02 / 153.88 | 22.92 / 176.22 |
| `t6_to_t7` | 5.11 / 12.50 | 4.09 / 21.30 | 5.46 / 18.86 | 4.99 / 24.38 |
| `t7_to_t8` | 29.55 / 68.28 | 32.03 / 65.68 | 32.39 / 82.50 | 32.98 / 68.43 |
| `prev_t7_to_t3` | 149.18 / 290.43 | 13.97 / 318.96 | 44.98 / 280.94 | 23.28 / 332.11 |

## Key Diagnostic Takeaways for U1b

1. **`t5_to_t6` (Fsync I/O latency) diverges sharply between drivers**: `v8_short` median `t5_to_t6` is `27.75 µs` on `Point8` (`22.92 µs` on `AsyncC16`) vs `0.94 µs` / `1.02 µs` on `v8_segment`.
2. **Tail cross-cycle overlap (`wait_prev_cycle_from_head_ticket_inputs_ready` / `prev_cycle_overlap_from_t0`)**: Reaches `295–369 µs` at `p99` on `v8_short` (`155–208 µs` on `v8_segment`), with `AsyncC16` also showing non-zero median overlap (`35.35 µs` on `v8_short`, `15.76 µs` on `v8_segment`).
3. **Extent preparation spikes at `p99`**: `extent_prepare` and `t2_to_t3` hit ~`261–266 µs` at `p99` on `v8_short` (`124–131 µs` on `AsyncC16` `v8_segment`).
