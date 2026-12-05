# RFC 032 A3 Parallel Native Async Preparation Screening — 2026-12-05

## Decision

Stage A3 (`v8_native_preparation` bounded permits released immediately after Stage 2 ordered admission, before Stage 3 frame encoding and `io_uring` DATA submission) eliminates the Stage A2.5 single-permit serialization bottleneck and passes all Stage A3 acceptance criteria at `permits = 2, 4, 8`:

- **Concurrency 64 (`C=64`)**: `a3_permits_4` reaches **78,683.0 puts/s** (**+31.16%** vs `blocking_point` at 59,992.1 puts/s, **+211.07%** vs `a25_native` at 25,294.3 puts/s), while reducing CPU/put by **-33.30%** (`104.54 → 69.73 µs`), P99 latency by **-49.71%** (`3,188.6 → 1,603.5 µs`), voluntary context switches by **-44.68%** (`6.73 → 3.72 / put`), and acquire-time blocking slot occupancy from **59.49 / 66** to **5.22 / 33**.
- **Default permit selection**: Keep `DEFAULT_V8_NATIVE_PREP_PERMITS = 4`. `permits = 4` captures 99.2% of `permits = 8` peak throughput at `C=64` (78.7k vs 79.3k) and leads `C=16` (56.7k puts/s, 62.67 µs CPU/put) with lower CPU/put (`69.73` vs `74.38 µs`) and lower blocking slot occupancy (`5.22 / 33` vs `8.96 / 38`) than `permits = 8`.
- **Next step**: Proceed to full-concurrency qualification (including `C=1` and the full matrix) before making Native Async Point Put the default.

## Method

- **Host & Storage**: Single GCP `c4-standard-16-lssd` VM (`us-central1-a`, 16 vCPUs, two 375 GiB NVMe Local SSDs in RAID0 `/dev/md127`, ext4 `rw,noatime,stripe=256`).
- **Source & Provenance**:
  - Candidate (PR #626 HEAD): `10e8c58497094825f3ecab08c79462955ca29487`, `write-perf` SHA-256 `311c99666dc954eb95e190d5d11ff89e63cb9e184f7f83fd3a2e714b9509cd7b`.
  - Baseline (`main`, A2.5): `ca03f3fc692cbac787b6da1081fc321a93c4569a`, `write-perf` SHA-256 `b8b0f05115b57b7dabf50cbac7e21b392d97fc5658b5c891fb9004eaefb22e22`.
  - Isolated A3 screening runner (outside tracked repo, no source patches applied to `kv-engine/`).
- **Workload**: Fresh database per run, `NoCompaction`, 2 GiB `--target-sst-size`, V8 Parallel Worker, 4 Tokio worker threads (`--tokio-threads 4`), 1 KiB values, 100,000 `put_async` operations per run, 1-in-10 latency sampling, 3 counterbalanced repetitions per `(concurrency, arm)` cell across `C=16` and `C=64` (36 scored runs total).
- **Arms**:
  - `blocking_point`: Candidate binary with `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`, `TOYKV_BENCH_V8_ASYNC_POINT_MODE=blocking_point`.
  - `a25_native`: Baseline (`ca03f3fc`) binary with `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`, `TOYKV_BENCH_V8_ASYNC_POINT_MODE=default`.
  - `a3_permits_{1,2,4,8}`: Candidate binary with `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`, `TOYKV_BENCH_V8_ASYNC_POINT_MODE=default`, and `TOYKV_BENCH_V8_NATIVE_PREP_PERMITS={1,2,4,8}`.
- **Metric notes**:
  - `Acquire-time active avg / peak` (`blocking_executor.avg_active_on_acquire` and `peak_active`) reflects active blocking slots sampled at slot acquisition time, not time-weighted average occupancy.
  - `DATA t/grp` is `100,000 / sum(v8_data_group_size_*_count)`. `Tickets/sync` is `puts_per_sync`.

## Results (Per-Cell Medians, 3 Reps)

| Concurrency | Arm | Puts/s | CPU µs/put | P50 µs | P99 µs | P999 µs | Acquire-time active avg / peak | PrepWait µs/put | Vol / Invol ctx/put | DATA t/grp | Tickets/sync |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | `blocking_point` | 47,395.6 | 87.26 | 298.5 | 823.8 | 4,643.5 | 12.87 / 18 | 1.69 | 5.20 / 0.13 | 1.17 | 8.25 |
| 16 | `a25_native` | 24,587.3 | 84.89 | 643.9 | 1,127.6 | 1,752.0 | 1.00 / 3 | 367.98 | 5.49 / 0.01 | 1.00 | 4.73 |
| 16 | `a3_permits_1` | 40,337.6 | 72.08 | 369.8 | 789.7 | 1,997.9 | 1.55 / 9 | 113.73 | 4.68 / 0.04 | 1.01 | 7.46 |
| 16 | `a3_permits_2` | 54,175.7 | 63.72 | 261.6 | 735.1 | 1,445.3 | 2.67 / 15 | 26.60 | 3.68 / 0.08 | 1.09 | 8.10 |
| 16 | `a3_permits_4` | **56,670.8** | **62.67** | **244.7** | 774.6 | 1,597.6 | 3.92 / 16 | 6.40 | **3.62 / 0.09** | 1.14 | 8.33 |
| 16 | `a3_permits_8` | 55,878.6 | 63.95 | 248.7 | 762.3 | 1,490.3 | 4.43 / 16 | 0.58 | 3.75 / 0.10 | 1.12 | 8.28 |
| 64 | `blocking_point` | 59,992.1 | 104.54 | 962.1 | 3,188.6 | 5,062.7 | 59.49 / 66 | 3.45 | 6.73 / 0.28 | 1.23 | 11.07 |
| 64 | `a25_native` | 25,294.3 | 83.16 | 2,513.5 | 3,118.3 | 8,884.3 | 1.00 / 3 | 2,238.89 | 5.41 / 0.01 | 1.00 | 5.03 |
| 64 | `a3_permits_1` | 41,375.3 | 74.10 | 1,478.0 | 2,073.1 | 8,189.7 | 1.58 / 11 | 1,246.73 | 4.69 / 0.04 | 1.01 | 7.72 |
| 64 | `a3_permits_2` | 72,513.4 | **65.69** | 809.0 | **1,550.2** | 4,190.0 | 2.94 / 27 | 557.01 | **3.58 / 0.11** | 1.13 | 10.54 |
| 64 | `a3_permits_4` | 78,683.0 | 69.73 | **711.9** | 1,603.5 | **3,899.3** | 5.22 / 33 | 408.52 | 3.72 / 0.14 | 1.26 | 12.30 |
| 64 | `a3_permits_8` | **79,325.8** | 74.38 | 718.3 | 1,636.8 | 4,354.8 | 8.96 / 38 | 346.23 | 4.26 / 0.19 | 1.29 | 12.60 |

### Paired Per-Repetition Deltas

*Each cell below is the median of the 3 per-repetition paired percentage deltas.*

| Concurrency | Arm | vs `blocking_point` Tput | vs `blocking_point` CPU | vs `blocking_point` P99 | vs `blocking_point` Vol ctx | vs `a25_native` Tput | vs `a25_native` CPU |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | `a25_native` | -48.50% | -3.80% | +35.19% | +4.70% | — | — |
| 16 | `a3_permits_1` | -14.89% | -17.40% | -4.28% | -10.46% | +62.96% | -14.92% |
| 16 | `a3_permits_2` | +14.65% | -26.98% | -11.63% | -29.18% | +119.42% | -24.86% |
| 16 | `a3_permits_4` | **+18.71%** | **-28.18%** | -3.11% | **-31.08%** | +114.72% | **-25.73%** |
| 16 | `a3_permits_8` | +17.05% | -26.88% | -7.46% | -28.18% | +127.27% | -24.38% |
| 64 | `a25_native` | -57.84% | -20.51% | -2.20% | -19.91% | — | — |
| 64 | `a3_permits_1` | -31.39% | -29.93% | -35.81% | -30.84% | +59.39% | -11.85% |
| 64 | `a3_permits_2` | +20.87% | **-37.16%** | **-52.44%** | **-46.84%** | +186.68% | **-21.32%** |
| 64 | `a3_permits_4` | +31.16% | -33.30% | -49.71% | -44.68% | +211.07% | -16.71% |
| 64 | `a3_permits_8` | **+32.07%** | -28.85% | -47.75% | -36.97% | **+212.43%** | -10.85% |

## Verification & Cleanup

- All 36 runs completed with `exit_code == 0`, `wal_io_stable == true`, `data_o_direct == true`, `frontier_o_direct == true`, `sync_o_direct == false`, and `progress_ring_start/end == true`.
- The local archive checksum (`549745a950a711fd3ca03fdc09071e4d4bd9559e50af3b335c87967cb16a4517`, 30,455,331 bytes, 273 files) and `verify_v8_a3_async_point_screening_results_directory` (`verified: true`, `planned: 36`, `observed: 36`) passed before teardown.
- The benchmark VM, temporary SSH firewall rule, and temporary isolated Terraform VPC/subnet were destroyed and verified absent (`cleanup-verified.txt`).
