# RFC 032 Stage A6 Qualification — Native Async Point Put & Sync Guardrail (2026-12-05)

## Decision

At moderate-to-high async concurrency (`C = 32..128`, 4 Tokio executor threads), **Native Async Point Put (`a3_native_p4`)** meets or exceeds all RFC 032 Stage A6 performance targets (with `C = 16` achieving **+16.72%** vs `blocking_point_segment`, **+64.86%** vs `blocking_batch`, and **-28.14%** CPU/put):

- **Throughput**: Sustains **~78,000 puts/s** across `C = 32..128` (**+23.95% to +33.65%** vs `blocking_point_segment`, **+61.39% to +65.16%** vs `blocking_batch`); at `C = 16`, reaches **+16.72%** vs `blocking_point_segment` (**+64.86%** vs `blocking_batch`).
- **CPU efficiency**: Cuts CPU/put by **-28.14% to -33.88%** vs `blocking_point_segment` (`104.69 → 69.82 µs` at `C = 128`) and **-30.31% to -30.97%** vs `blocking_batch`.
- **Tail latency**: Cuts P99 by **-49.95%** at `C = 64` (`3,309.1 → 1,631.2 µs`) and **-60.58%** at `C = 128` (`7,793.8 → 3,014.4 µs`).
- **Blocking pool occupancy**: Holds acquire-time active blocking slots flat at **~3.9–5.2 / 33** across `C = 16..128` (vs **122.2 / 130** for `blocking_point_segment` at `C = 128`).

**Policy recommendation**: **Do not enable the Segment Durability Driver globally by default yet.** While `Batch64` (`w=8/16`) stays within **-0.29% to +0.16%** throughput and **-0.55% to +0.47%** CPU/put (P99 not sampled) and `Sync Point w=16` shows **+2.03%** throughput and **+0.61%** CPU/put with **+6.58%** P99, low-concurrency single-ticket workloads still pay fixed driver-wakeup overhead:

- `Sync Point w=1` (`sync_segment` vs `sync_caller`): **-14.59%** throughput (`8,145.3 → 6,893.2 puts/s`), **+45.98%** CPU/put (`54.07 → 78.93 µs`).
- `Sync Point w=8`: **-6.03%** throughput, **+10.62%** CPU/put.
- `Async Point C=1` (`a3_native_p4` vs `blocking_point_segment`): **+8.14%** throughput (`4,991.7 → 5,463.4 puts/s`), **+11.50%** CPU/put (`110.84 → 124.05 µs`, and **+28.97%** vs `blocking_batch` at `95.07 µs`).

Keep the Segment Durability Driver and Native Async behind the experimental opt-in flag (or gate activation to async-waiter / concurrency `> 1` regimes) until the single-ticket driver-wakeup CPU overhead is resolved.

## Method

- **Host & Storage**: Single GCP `c4-standard-16-lssd` VM (`us-central1-a`, 16 vCPUs, two 375 GiB NVMe Local SSDs in RAID0 `/dev/md127`, ext4).
- **Source & Provenance**:
  - Merged `main` commit: `c97425e7f74a091ade9dcefc468a6ffea58b47a5` (PR #626).
  - `write-perf` SHA-256: `7d5420a65aae3a67a87f984fa0cdd98401b42027c9be9cb93f278924c5c87b24`.
- **Async Point Put Matrix (120 runs)**:
  - Fresh database per run, `NoCompaction`, 2 GiB `--target-sst-size`, V8 Parallel Worker, 4 Tokio worker threads (`--tokio-threads 4`), 1 KiB values, 100,000 `put_async` operations per run, 1-in-10 latency sampling, 5 counterbalanced repetitions across `C = 1, 2, 4, 8, 16, 32, 64, 128`.
  - Arms:
    - `blocking_batch`: `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=0`, `TOYKV_BENCH_V8_ASYNC_POINT_MODE=default`.
    - `blocking_point_segment`: `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`, `TOYKV_BENCH_V8_ASYNC_POINT_MODE=blocking_point`.
    - `a3_native_p4`: `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`, `TOYKV_BENCH_V8_ASYNC_POINT_MODE=default`, `TOYKV_BENCH_V8_NATIVE_PREP_PERMITS=4`.
- **Synchronous Regression Guardrail (30 runs)**:
  - `wal_concurrent` (`point`, `w = 1, 8, 16`, 1-in-10 latency sampling) and `wal_batch_concurrent` (`batch64`, `w = 8, 16`), 100,000 operations per run, 3 counterbalanced repetitions comparing `sync_caller` (`TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=0`) vs `sync_segment` (`TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`).
- **Metric notes**:
  - `Blk avg / peak` (`blocking_executor.avg_active_on_acquire` and `peak_active`) is sampled at slot acquisition time, not time-weighted average occupancy.
  - `DATA t/grp` is `100,000 / sum(v8_data_group_size_*_count)`. `Tickets/sync` is `puts_per_sync`.
  - All paired deltas are medians of the per-repetition ratios (`5` reps for async, `3` reps for sync).

## Async Point Put Results (5-Rep Medians)

| C | Arm | Puts/s | CPU µs/put | P50 µs | P99 µs | P999 µs | Blk avg / peak | PrepWait µs/put | Vol ctx/put | DATA t/grp | Tickets/sync |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | `blocking_batch` | 3,670.4 | 95.07 | 259.1 | 515.5 | 984.4 | 1.02 / 3 | 0.12 | 8.03 | 1.00 | 1.00 |
| 1 | `blocking_point_segment` | 4,991.7 | 110.84 | 178.1 | 809.3 | 1,222.2 | 1.01 / 3 | 0.29 | 9.47 | 1.00 | 1.00 |
| 1 | `a3_native_p4` | **5,463.4** | 124.05 | 163.3 | 674.2 | 1,045.9 | 1.01 / 3 | 0.08 | 10.41 | 1.00 | 1.00 |
| 2 | `blocking_batch` | 6,350.6 | 72.16 | 292.9 | 685.8 | 1,120.3 | 1.55 / 4 | 0.10 | 5.63 | 1.01 | 1.96 |
| 2 | `blocking_point_segment` | 8,182.6 | 77.30 | 192.6 | 644.9 | 1,357.3 | 1.54 / 4 | 0.15 | 6.39 | 1.01 | 1.88 |
| 2 | `a3_native_p4` | **8,455.2** | 82.16 | 179.2 | 659.2 | 1,179.4 | 1.48 / 4 | 0.06 | 6.56 | 1.02 | 1.92 |
| 4 | `blocking_batch` | 11,924.2 | 61.95 | 318.6 | 637.5 | 1,082.3 | 2.60 / 6 | 0.12 | 4.61 | 1.03 | 3.84 |
| 4 | `blocking_point_segment` | 15,711.6 | 63.71 | 209.1 | 746.8 | 1,332.8 | 2.66 / 6 | 0.18 | 4.84 | 1.05 | 3.89 |
| 4 | `a3_native_p4` | **16,533.9** | 62.49 | 187.4 | 726.2 | 1,413.1 | 2.43 / 6 | 0.10 | 4.50 | 1.05 | 3.87 |
| 8 | `blocking_batch` | 21,407.0 | 69.10 | 360.5 | 662.5 | 1,933.0 | 5.05 / 10 | 0.43 | 4.59 | 1.06 | 7.23 |
| 8 | `blocking_point_segment` | 27,325.5 | 68.16 | 251.8 | 787.7 | 1,952.0 | 5.23 / 10 | 0.58 | 4.48 | 1.10 | 7.34 |
| 8 | `a3_native_p4` | **28,081.5** | **56.77** | 235.5 | 876.3 | 1,578.9 | 3.45 / 9 | 3.36 | 3.78 | 1.08 | 7.30 |
| 16 | `blocking_batch` | 33,212.7 | 85.87 | 454.6 | 1,009.9 | 2,261.2 | 11.61 / 18 | 1.80 | 5.15 | 1.09 | 10.31 |
| 16 | `blocking_point_segment` | 47,789.5 | 86.93 | 297.3 | 816.4 | 1,621.3 | 12.87 / 18 | 1.66 | 5.18 | 1.16 | 8.25 |
| 16 | `a3_native_p4` | **55,755.6** | **62.48** | 247.2 | **790.8** | 2,025.3 | 3.91 / 16 | 6.50 | 3.60 | 1.14 | 8.36 |
| 32 | `blocking_batch` | 46,969.2 | 96.95 | 643.6 | 1,241.1 | 4,650.2 | 24.73 / 34 | 6.54 | 6.25 | 1.12 | 19.27 |
| 32 | `blocking_point_segment` | 63,158.9 | 101.25 | 458.2 | 1,194.6 | 2,240.0 | 27.78 / 34 | 4.10 | 6.54 | 1.27 | 11.58 |
| 32 | `a3_native_p4` | **78,359.0** | **67.17** | 347.9 | **1,170.7** | **1,740.9** | 4.72 / 29 | 35.23 | 3.59 | 1.25 | 11.98 |
| 64 | `blocking_batch` | 47,607.1 | 99.10 | 1,252.1 | 3,633.9 | 5,586.4 | 55.94 / 66 | 7.30 | 6.96 | 1.17 | 20.21 |
| 64 | `blocking_point_segment` | 58,484.9 | 103.91 | 967.2 | 3,309.1 | 5,814.6 | 59.59 / 66 | 4.76 | 6.75 | 1.20 | 11.05 |
| 64 | `a3_native_p4` | **77,919.7** | **69.53** | 728.7 | **1,631.2** | **4,103.7** | 5.19 / 33 | 414.02 | 3.70 | 1.25 | 12.43 |
| 128 | `blocking_batch` | 47,917.9 | 100.91 | 2,538.6 | 8,730.6 | 12,678.7 | 118.66 / 130 | 7.07 | 6.97 | 1.17 | 20.49 |
| 128 | `blocking_point_segment` | 58,256.3 | 104.69 | 2,077.8 | 7,793.8 | 14,575.8 | 122.20 / 130 | 3.43 | 6.70 | 1.19 | 10.80 |
| 128 | `a3_native_p4` | **78,031.1** | **69.82** | 1,603.0 | **3,014.4** | **7,449.6** | 5.11 / 32 | 1,229.86 | 3.76 | 1.25 | 12.27 |

### Paired Per-Repetition Deltas (`a3_native_p4`)

| C | vs `blocking_point_segment` Tput | vs `blocking_point_segment` CPU | vs `blocking_point_segment` P99 | vs `blocking_point_segment` Vol ctx | vs `blocking_batch` Tput | vs `blocking_batch` CPU | vs `blocking_batch` P99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | +8.14% | +11.50% | -6.08% | +9.92% | +49.24% | +28.97% | +30.79% |
| 2 | +3.74% | +6.60% | +6.25% | +3.72% | +33.14% | +13.38% | -0.02% |
| 4 | +5.82% | -1.79% | -6.51% | -6.84% | +43.49% | -0.24% | +15.92% |
| 8 | +2.40% | -16.62% | +12.55% | -15.64% | +31.18% | -17.13% | +36.28% |
| 16 | **+16.72%** | **-28.14%** | -4.86% | -30.43% | +64.86% | -27.24% | -16.29% |
| 32 | **+23.95%** | **-33.88%** | -3.29% | -45.09% | +65.16% | -30.72% | -3.28% |
| 64 | **+31.37%** | **-33.24%** | **-49.95%** | -45.56% | +61.39% | -30.31% | -54.30% |
| 128 | **+33.65%** | **-33.51%** | **-60.58%** | -43.98% | +63.34% | -30.97% | -66.41% |

## Synchronous Regression Guardrail (`sync_segment` vs `sync_caller`, 3-Rep Medians)

| Workload | Writers | `sync_caller` Puts/s | `sync_segment` Puts/s | Tput Delta | `sync_caller` CPU µs/put | `sync_segment` CPU µs/put | CPU Delta | `sync_caller` P99 µs | `sync_segment` P99 µs | P99 Delta |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point` | 1 | 8,145.3 | 6,893.2 | **-14.59%** | 54.07 | 78.93 | **+45.98%** | 528.5 | 576.3 | +0.83% |
| `point` | 8 | 33,936.8 | 31,889.2 | **-6.03%** | 42.85 | 47.21 | **+10.62%** | 732.2 | 807.1 | +10.22% |
| `point` | 16 | 53,058.3 | 54,511.4 | +2.03% | 53.38 | 53.69 | +0.61% | 777.0 | 828.1 | +6.58% |
| `batch64` | 8 | 620,473.0 | 622,966.5 | +0.16% | 4.06 | 4.07 | +0.47% | — | — | — |
| `batch64` | 16 | 632,155.9 | 630,297.9 | -0.29% | 4.57 | 4.56 | -0.55% | — | — | — |

## Verification & Cleanup

- All 150 runs completed with `exit_code == 0`, `wal_io_stable == True`, `data_o_direct == True`, `frontier_o_direct == True`, `sync_o_direct == False`, and `progress_ring_start == True && progress_ring_end == True`.
- Local archive SHA-256 (`93da48da1f1093a39f570497e2e0ffbb6b4b8fe2611295d63f0b9b36b12e0013`) and `verify_v8_a6_qualification_results_directory` (`verified: True`, `planned: 150`, `observed: 150`, `errors: []`) passed before teardown.
- The benchmark VM, temporary SSH firewall rule, and temporary isolated Terraform VPC/subnet were destroyed and verified absent (`instances`, `disks`, `firewalls`, `subnets`, `networks` all absent).
