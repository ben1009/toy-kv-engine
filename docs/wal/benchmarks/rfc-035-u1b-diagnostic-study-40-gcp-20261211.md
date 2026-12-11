# RFC 035 U1b Diagnostic Study (40-Run GCP Matrix, 2026-12-11)

This report records the verified 40-run GCP diagnostic study for [RFC 035](../../../rfcs/035-native-async-durability-pipeline-and-default.md) U1b on merged `main` (`139b5111`), comparing `v8_segment` and `v8_short` (`worker_local` + `short` coalesce + `event_driven` retry + `io_uring` fsync) across `Point1`, `Point8`, `Point16`, and `AsyncC16` with the unified `--wal-durability-cycle-trace` enabled.

## Environment and Artifact Verification

- **Machine**: GCP `c4-standard-16-lssd` (`us-central1-c`, 16 vCPU `Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`, 1 socket / 8 cores / 2 threads per core)
- **OS / Kernel**: Ubuntu 24.04, Linux `7.0.0-1021-gcp` (`x86_64`)
- **Storage**: 2 × 375 GiB Local NVMe RAID0 (`/dev/md0`, 512 KiB chunks) formatted `ext4` (`rw,relatime,discard,stripe=256`)
- **Source Commit**: `139b5111` (`main`)
- **Host Qualification Sanity**:
  - `qual-w16`: `55,463.2 ops/s`, P99 `0.763 ms`
  - `qual-w32`: `70,218.1 ops/s`, P99 `1.105 ms`
- **Matrix Status**: `40/40` runs completed (`exit_code = 0`, `wal_io_stable = true` across all 40 runs; `Point1` uses `--num 50000` to stay under the 65,536 cycle-record cap; `Point8`, `Point16`, and `AsyncC16` use `--num 100000`), verified local archive SHA-256 `1c4b056e68b7b774b81d21ed77e9ed84ac9735a0457ceddc99ae720d64bff578`

## Trace Integrity and Native Path Coverage (All 40 Runs)

- **Zero drops or ordering anomalies**: `dropped_cycles = 0`, `dropped_client_resumes = 0`, `invalid_cycle_order_count = 0`, `invalid_client_resume_order_count = 0`, `t1_to_t2_attribution_overflow_count = 0`, `missing_t0_cycle_count = 0`, `missing_head_ticket_inputs_ready_cycle_count = 0`, `missing_t1_observed_ready_cycle_count = 0` across all 40 runs.
- **Trace correlation**: `valid_trace_match_ratio = 100.00%` in all 40 runs.
- **`AsyncC16` native path (10/10 runs)**: `async_point_native_count = 100,000`, `async_point_blocking_point_count = 0`.

## End-to-End 5-Rep Paired Medians (`v8_short` vs `v8_segment`)

| Workload | Driver | TP (ops/s) | TP Delta | CPU/put (µs) | CPU/put Delta | P50 (ms) | P95 (ms) | P99 (ms) | P99 Delta | P999 (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Point1` | `v8_segment` | 6,929.0 | — | 79.96 | — | 0.133 | 0.224 | 0.483 | — | 0.993 |
| `Point1` | `v8_short` | 6,370.8 | -8.05% | 72.89 | -8.00% | 0.144 | 0.220 | 0.537 | +17.52% | 0.948 |
| `Point8` | `v8_segment` | 34,593.3 | — | 45.40 | — | 0.202 | 0.432 | 0.770 | — | 1.278 |
| `Point8` | `v8_short` | 32,601.9 | -4.50% | 37.99 | -15.38% | 0.194 | 0.524 | 0.866 | +20.89% | 1.285 |
| `Point16` | `v8_segment` | 55,822.0 | — | 52.37 | — | 0.245 | 0.579 | 0.787 | — | 1.386 |
| `Point16` | `v8_short` | 54,488.0 | -1.69% | 44.57 | -14.49% | 0.242 | 0.682 | 0.900 | +13.87% | 1.365 |
| `AsyncC16` | `v8_segment` | 59,819.5 | — | 57.08 | — | 0.228 | 0.544 | 0.727 | — | 1.481 |
| `AsyncC16` | `v8_short` | 53,812.3 | -10.20% | 55.02 | -4.80% | 0.245 | 0.694 | 0.908 | +25.54% | 1.298 |

## Deep-Dive 1: Fsync (`t5_to_t6`) Latency Distribution (5-Rep Medians, µs)

| Workload | Driver | Mean | P50 | P95 | P99 | Max |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `Point1` | `v8_segment` | 6.30 | 0.77 | 2.10 | 135.73 | 806.64 |
| `Point1` | `v8_short` | 32.47 | 28.81 | 36.27 | 183.36 | 895.24 |
| `Point8` | `v8_segment` | 20.91 | 0.94 | 128.02 | 324.63 | 546.21 |
| `Point8` | `v8_short` | 40.37 | 28.37 | 138.09 | 228.41 | 671.41 |
| `Point16` | `v8_segment` | 25.49 | 1.01 | 126.07 | 153.26 | 501.17 |
| `Point16` | `v8_short` | 36.94 | 22.75 | 143.78 | 187.54 | 570.45 |
| `AsyncC16` | `v8_segment` | 24.49 | 1.01 | 126.57 | 153.98 | 438.40 |
| `AsyncC16` | `v8_short` | 41.12 | 24.17 | 149.38 | 201.54 | 589.26 |

Even in `Point1` (single-writer, zero concurrency, zero overlap), `v8_short` `t5_to_t6` P50 is `28.81 µs` vs `0.77 µs` on `v8_segment` (`37.4×`), and mean is `32.47 µs` vs `6.30 µs` (`+26.17 µs`). Because `v8_short` is faster in non-Fsync stages (notably `t0_first_to_t1_observed` at `0.18 µs` vs `12.47 µs` median), those savings offset roughly half of the `+26.17 µs` mean Fsync gap, leaving an inverse-throughput per-op latency gap of `~12.65 µs` (`156.97 µs` vs `144.32 µs`, `-8.05%` throughput). This confirms the `~22–28 µs` median `io_uring` `FSYNC` Submit→CQE overhead is intrinsic to the per-cycle `io_uring` Fsync path rather than contention.

## Deep-Dive 2: Tickets per Durability Cycle & Group Sizes (5-Rep Medians)

| Workload | Driver | Cycles | Tickets / Cycle | Solo Groups | Data Group Size `1 / 2 / 3-4 / 5-8` |
| --- | --- | ---: | ---: | ---: | --- |
| `Point1` | `v8_segment` | 50,000 | 1.00 | 50,000 | `50,000 / 0 / 0 / 0` |
| `Point1` | `v8_short` | 50,000 | 1.00 | 50,000 | `50,000 / 0 / 0 / 0` |
| `Point8` | `v8_segment` | 13,007 | 7.69 | 174 | `87,639 / 3,178 / 1,313 / 324` |
| `Point8` | `v8_short` | 23,608 | 4.24 | 1,817 | `93,996 / 1,567 / 507 / 206` |
| `Point16` | `v8_segment` | 11,687 | 8.56 | 174 | `83,475 / 3,936 / 1,663 / 514` |
| `Point16` | `v8_short` | 14,583 | 6.86 | 732 | `85,428 / 3,364 / 1,372 / 511` |
| `AsyncC16` | `v8_segment` | 11,689 | 8.56 | 243 | `85,173 / 3,844 / 1,463 / 380` |
| `AsyncC16` | `v8_short` | 13,629 | 7.34 | 291 | `86,887 / 3,266 / 1,145 / 440` |

Higher per-cycle Fsync cost on `v8_short` compounds with more durability cycles (`+81.5%` on `Point8`, `+24.8%` on `Point16`, `+16.6%` on `AsyncC16`), raising estimated amortized Fsync wall time per ticket (`mean t5_to_t6 / tickets_per_cycle`) to `32.47` vs `6.30 µs` (`Point1`), `9.52` vs `2.72 µs` (`Point8`), `5.38` vs `2.98 µs` (`Point16`), and `5.60` vs `2.86 µs` (`AsyncC16`).

## Deep-Dive 3: `T0–T8` Stage Breakdown (`p50 / p95 / p99 / max` in µs, 5-Rep Medians)

### `Point1` & `Point8`

| Stage | `Point1` `v8_segment` | `Point1` `v8_short` | `Point8` `v8_segment` | `Point8` `v8_short` |
| --- | ---: | ---: | ---: | ---: |
| `t0_first_to_t1_observed` | 12.47 / 14.52 / 19.85 / 242.60 | 0.18 / 0.26 / 0.80 / 9.11 | 18.31 / 69.51 / 209.32 / 633.16 | 4.19 / 97.21 / 180.18 / 583.04 |
| `head_ticket_inputs_ready_to_observed_ready` | 12.47 / 14.52 / 19.85 / 242.60 | 0.18 / 0.26 / 0.80 / 9.11 | 18.25 / 69.33 / 206.39 / 633.16 | 4.15 / 97.05 / 179.97 / 583.04 |
| `t1_observed_to_t2` | 0.12 / 0.20 / 0.28 / 8.94 | 0.11 / 0.22 / 0.36 / 8.71 | 40.03 / 118.94 / 171.72 / 361.67 | 0.28 / 47.50 / 293.62 / 777.09 |
| `wait_prev_cycle_from_head_ticket_inputs_ready` | 0.00 / 0.00 / 0.00 / 0.00 | 0.00 / 0.00 / 0.00 / 0.00 | 0.00 / 47.32 / 173.59 / 571.63 | 0.00 / 108.11 / 326.23 / 773.67 |
| `prev_cycle_overlap_from_t0` | 0.00 / 0.00 / 0.00 / 0.00 | 0.00 / 0.00 / 0.00 / 0.00 | 0.00 / 47.32 / 175.29 / 571.63 | 0.00 / 108.52 / 326.39 / 773.67 |
| `wait_coalesce` | 0.00 / 0.00 / 0.00 / 0.00 | 0.00 / 0.00 / 0.00 / 0.00 | 39.72 / 118.68 / 171.41 / 361.34 | 0.00 / 45.12 / 69.20 / 109.32 |
| `wait_coordinator_retry` | 0.00 / 0.00 / 0.00 / 0.00 | 0.00 / 0.00 / 0.00 / 0.00 | 0.00 / 0.00 / 0.00 / 0.00 | 0.00 / 0.00 / 0.00 / 12.09 |
| `extent_prepare` | 0.48 / 0.68 / 1.32 / 9.03 | 0.00 / 0.00 / 0.00 / 269.54 | 0.33 / 1.19 / 2.52 / 132.09 | 0.00 / 0.00 / 253.62 / 528.37 |
| `wait_t1_to_t2_residual` | 0.12 / 0.20 / 0.28 / 8.94 | 0.11 / 0.22 / 0.36 / 8.71 | 0.26 / 0.55 / 0.93 / 14.10 | 0.20 / 0.67 / 3.44 / 78.13 |
| `t2_to_t3` | 4.57 / 4.90 / 11.17 / 25.79 | 3.70 / 4.26 / 16.57 / 273.90 | 4.03 / 13.67 / 19.88 / 136.07 | 3.80 / 8.16 / 259.15 / 534.14 |
| `t3_to_t4` | 31.77 / 41.08 / 117.78 / 336.12 | 33.51 / 42.15 / 93.77 / 434.18 | 33.45 / 53.24 / 158.24 / 335.16 | 37.91 / 134.37 / 189.74 / 359.59 |
| `t4_to_t5` | 0.24 / 0.38 / 0.59 / 7.80 | 0.29 / 0.70 / 1.09 / 12.24 | 0.22 / 0.33 / 0.87 / 8.76 | 0.73 / 4.02 / 7.01 / 22.47 |
| `t5_to_t6` | 0.77 / 2.10 / 135.73 / 806.64 | 28.81 / 36.27 / 183.36 / 895.24 | 0.94 / 128.02 / 324.63 / 546.21 | 28.37 / 138.09 / 228.41 / 671.41 |
| `t6_to_t7` | 2.37 / 3.03 / 5.15 / 25.82 | 2.92 / 6.13 / 7.08 / 25.98 | 5.09 / 6.23 / 12.33 / 28.52 | 4.09 / 11.02 / 21.32 / 53.93 |
| `t7_to_t8` | 13.95 / 19.57 / 26.68 / 167.54 | 15.87 / 20.54 / 24.00 / 150.22 | 31.14 / 56.06 / 74.44 / 256.98 | 33.17 / 52.71 / 68.70 / 446.39 |
| `prev_t7_to_t3` | 96.22 / 112.76 / 242.69 / 737.03 | 78.35 / 92.82 / 231.91 / 830.38 | 155.14 / 243.16 / 305.52 / 729.10 | 13.62 / 141.68 / 313.88 / 618.44 |

### `Point16` & `AsyncC16`

| Stage | `Point16` `v8_segment` | `Point16` `v8_short` | `AsyncC16` `v8_segment` | `AsyncC16` `v8_short` |
| --- | ---: | ---: | ---: | ---: |
| `t0_first_to_t1_observed` | 47.24 / 177.53 / 335.77 / 1079.76 | 42.64 / 114.92 / 191.61 / 573.67 | 33.72 / 131.64 / 232.29 / 814.26 | 42.99 / 117.75 / 206.04 / 639.46 |
| `head_ticket_inputs_ready_to_observed_ready` | 47.01 / 177.22 / 335.77 / 1079.76 | 42.52 / 114.17 / 189.66 / 573.67 | 33.42 / 130.79 / 231.28 / 814.26 | 42.72 / 117.21 / 203.32 / 639.46 |
| `t1_observed_to_t2` | 1.91 / 118.15 / 172.22 / 337.56 | 5.57 / 57.27 / 372.69 / 799.90 | 0.34 / 102.59 / 172.51 / 318.32 | 4.29 / 62.53 / 384.26 / 884.37 |
| `wait_prev_cycle_from_head_ticket_inputs_ready` | 22.92 / 146.56 / 297.09 / 853.68 | 37.11 / 143.33 / 396.04 / 796.98 | 16.83 / 118.37 / 220.97 / 805.48 | 37.00 / 151.58 / 398.27 / 916.59 |
| `prev_cycle_overlap_from_t0` | 23.19 / 146.59 / 297.18 / 853.68 | 37.27 / 143.90 / 396.63 / 796.98 | 16.98 / 119.09 / 222.76 / 805.48 | 37.16 / 153.64 / 400.27 / 916.59 |
| `wait_coalesce` | 1.51 / 117.92 / 172.02 / 337.31 | 3.73 / 49.18 / 74.17 / 109.58 | 0.00 / 102.25 / 172.16 / 318.14 | 2.37 / 53.76 / 77.11 / 115.39 |
| `wait_coordinator_retry` | 0.00 / 0.00 / 0.00 / 0.00 | 0.00 / 0.00 / 0.00 / 28.62 | 0.00 / 0.00 / 0.00 / 0.00 | 0.00 / 0.00 / 0.00 / 35.53 |
| `extent_prepare` | 0.27 / 1.34 / 135.92 / 731.44 | 0.00 / 0.00 / 260.81 / 536.34 | 0.25 / 1.20 / 119.86 / 266.21 | 0.00 / 0.00 / 261.67 / 539.57 |
| `wait_t1_to_t2_residual` | 0.19 / 0.54 / 1.12 / 7.25 | 0.28 / 1.40 / 6.27 / 126.82 | 0.15 / 0.52 / 0.95 / 9.11 | 0.32 / 1.35 / 7.33 / 125.82 |
| `t2_to_t3` | 4.67 / 22.78 / 141.76 / 738.48 | 4.18 / 11.41 / 265.75 / 541.24 | 3.96 / 18.88 / 126.92 / 270.48 | 4.20 / 12.39 / 266.38 / 544.31 |
| `t3_to_t4` | 34.14 / 59.90 / 173.73 / 345.05 | 38.06 / 71.48 / 182.28 / 313.52 | 33.72 / 53.26 / 159.63 / 330.69 | 38.73 / 73.57 / 173.45 / 404.37 |
| `t4_to_t5` | 0.21 / 0.74 / 1.56 / 12.82 | 1.32 / 7.33 / 12.51 / 31.34 | 0.23 / 0.48 / 1.34 / 11.55 | 1.19 / 7.18 / 12.55 / 32.66 |
| `t5_to_t6` | 1.01 / 126.07 / 153.26 / 501.17 | 22.75 / 143.78 / 187.54 / 570.45 | 1.01 / 126.57 / 153.98 / 438.40 | 24.17 / 149.38 / 201.54 / 589.26 |
| `t6_to_t7` | 5.78 / 11.80 / 19.17 / 55.28 | 4.99 / 15.75 / 24.39 / 120.45 | 5.57 / 10.82 / 19.28 / 42.12 | 5.12 / 17.44 / 24.54 / 46.03 |
| `t7_to_t8` | 31.24 / 71.64 / 95.76 / 360.44 | 41.39 / 74.52 / 97.60 / 320.20 | 32.46 / 63.41 / 87.02 / 240.75 | 33.76 / 57.49 / 70.28 / 166.53 |
| `prev_t7_to_t3` | 63.30 / 207.79 / 283.08 / 792.49 | 21.11 / 97.97 / 319.74 / 624.97 | 44.11 / 212.61 / 285.22 / 605.29 | 22.51 / 111.65 / 333.12 / 599.89 |

## Deep-Dive 4: Extent Preparation & Sampled Slowest WAL Waits (Pooled Across 5 Reps, Capped at 50/Run)

| Workload | Driver | Slow Waits (`n`) | With `prev_cycle` | Wait Med / Max (µs) | Cycle Fsync Med (µs) | Prev Cycle Fsync Med (µs) | `prev_wait` Med (µs) | `extent_prepare >= 50 µs` Hit Rate |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `Point1` | `v8_segment` | 170 | 167 / 170 | 857.8 / 1,802.8 | 679.8 | 302.3 | 0.0 | 0 / 170 (0.0%) |
| `Point1` | `v8_short` | 176 | 173 / 176 | 933.7 / 3,008.5 | 283.6 | 39.7 | 0.0 | 4 / 176 (2.3%) |
| `Point8` | `v8_segment` | 250 | 226 / 250 | 1,179.2 / 4,178.2 | 372.9 | 410.3 | 410.6 | 0 / 250 (0.0%) |
| `Point8` | `v8_short` | 250 | 234 / 250 | 1,265.3 / 2,044.4 | 459.5 | 461.6 | 507.9 | 3 / 250 (1.2%) |
| `Point16` | `v8_segment` | 250 | 211 / 250 | 1,232.4 / 2,750.7 | 388.2 | 410.6 | 446.4 | 26 / 250 (10.4%) |
| `Point16` | `v8_short` | 250 | 223 / 250 | 1,265.0 / 1,620.7 | 408.5 | 421.8 | 605.1 | 26 / 250 (10.4%) |
| `AsyncC16` | `v8_segment` | 250 | 214 / 250 | 967.9 / 1,343.1 | 333.5 | 287.2 | 331.7 | 47 / 250 (18.8%) |
| `AsyncC16` | `v8_short` | 250 | 234 / 250 | 1,237.1 / 2,015.2 | 413.5 | 433.7 | 565.4 | 2 / 250 (0.8%) |

## Key Findings for U2 Optimization Prioritization

1. **Per-cycle `io_uring` `FSYNC` overhead (`t5_to_t6`) is the #1 throughput and P50/P99 differentiator**: Even on `Point1` (1 writer, 0 overlap, 0 coalescing), `v8_short` spends `28.81 µs` median (`32.47 µs` mean) in `t5_to_t6` vs `0.77 µs` median (`6.30 µs` mean) on `v8_segment` (`+26.17 µs` mean gap, partially offset by faster non-Fsync stages to yield a `~12.65 µs` inverse-throughput per-op gap and `-8.05%` throughput). Across `Point8`, `Point16`, and `AsyncC16`, `v8_short` maintains `22.75–28.37 µs` median `t5_to_t6` vs `0.94–1.01 µs` on `v8_segment`.
2. **Sampled slowest recorded WAL waits (capped at 50 per run) are dominated by Fsync spikes and predecessor-cycle overlap, not `extent_prepare`**: In `Point8`, `Point16`, and `AsyncC16`, `84–94%` of sampled `slowest_recorded_wal_waits` record a `prev_cycle`—and while having a `prev_cycle` alone does not prove blocking, the observed `prev_wait` medians (`508–605 µs` on `v8_short`, `332–446 µs` on `v8_segment`) show direct predecessor-cycle wait alongside `~300–460 µs` tail Fsyncs in both current (`334–460 µs` median) and predecessor (`287–462 µs` median) cycles. By contrast, `extent_prepare >= 50 µs` appears in only `0.8–1.2%` of sampled slowest waits on `v8_short` (`Point8`, `AsyncC16`) and `10.4%` on `Point16`.
3. **Cross-cycle overlap (`prev_cycle_overlap_from_t0`) is larger on `v8_short` at high concurrency**: `v8_short` median `prev_cycle_overlap_from_t0` is `37.27 µs` (`Point16`) / `37.16 µs` (`AsyncC16`) vs `23.19 µs` / `16.98 µs` on `v8_segment`, and `p99` reaches `396.63 µs` / `400.27 µs` vs `297.18 µs` / `222.76 µs`.
4. **CPU/put advantage of `v8_short` remains clear**: `v8_short` uses `-4.80%` to `-15.38%` less CPU/put than `v8_segment` across all four workloads, confirming the worker-local state machine itself is lighter-weight once Fsync execution and cross-cycle pipeline overlap are addressed.
