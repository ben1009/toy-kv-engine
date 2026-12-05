# RFC 032 Stage A6 Low-Concurrency Comparison — Caller Driver vs Segment Driver vs Native Async (2026-12-05)

## Decision & Policy Takeaway

This 60-run follow-up isolates the **Segment Durability Driver** overhead at low async concurrency (`C = 1, 2, 4, 8`, 4 Tokio worker threads) on unmodified `main` (`57817a798f8641320dcbd842a6a552f01753e551`), directly comparing `blocking_point_caller`, `blocking_point_segment`, and `a3_native_p4`:

- **Segment Driver overhead is directly isolated at `C = 1..4`**: with identical `blocking_point` dispatch, enabling the Segment Durability Driver (`blocking_point_segment` vs `blocking_point_caller`) costs **-12.40%** throughput, **+25.54%** CPU/put, and **+32.79%** voluntary context switches at `C = 1` (`5,922.5 → 5,174.5 puts/s`, `88.58 → 111.80 µs/put`), tapering to **-4.03% to -4.30%** throughput and **+5.39% to +8.54%** CPU/put at `C = 2..4`, and reaching near throughput parity (**+0.50%**) at `C = 8` (`+3.84%` CPU/put).
- **Crossover sits between `C = 4` and `C = 8`**:
  - Across **`C = 1..4`**, `blocking_point_caller` is the most CPU- and context-switch-efficient arm (`88.58`, `69.49`, `60.14 µs/put`), and leads throughput at `C = 1` (`5,922.5 puts/s`) and `C = 4` (`17,231.8 puts/s`).
  - At **`C = 8`**, `a3_native_p4` cuts CPU/put by **-14.05%** vs `blocking_point_caller` (`66.27 → 57.04 µs/put`) and **-16.97%** vs `blocking_point_segment`, and lowers acquire-time blocking-slot occupancy (`3.48` vs `5.05` / `5.20`), while throughput remains roughly tied (**-1.96%** vs `blocking_point_caller`, with **+20.30%** P99) before `a3_native_p4`'s sustained throughput and tail-latency gains appear at `C = 16..128` (see [RFC 032 Stage A6 Qualification](rfc-032-a6-qualification-gcp-20261205.md)).
- **Opt-in scope**: The `TOYKV_BENCH_*` environment variables used in this comparison are `#[cfg(feature = "bench")]` benchmark-only switches; a production concurrency/async-waiter gate requires separate non-bench implementation.

## Method & Provenance

- **Host & Storage**: Single GCP `c4-standard-16-lssd` VM (`us-central1-a`, 16 vCPUs, two 375 GiB NVMe Local SSDs in RAID0 `/dev/md127`, ext4).
- **Source & Binary**:
  - `main` commit: `57817a798f8641320dcbd842a6a552f01753e551` (no source patch).
  - `write-perf` SHA-256: `7d5420a65aae3a67a87f984fa0cdd98401b42027c9be9cb93f278924c5c87b24`.
- **Scope & Matrix (60 runs)**:
  - Covers `C = 1, 2, 4, 8` with **4 Tokio worker threads (`--tokio-threads 4`)** only (1- and 8-worker configurations were not tested).
  - Fresh database per run, `NoCompaction`, 2 GiB `--target-sst-size`, V8 Parallel Worker, 1 KiB values, 100,000 `put_async` operations per run (`wal_async_point`), 1-in-10 latency sampling (`10,000` samples/run), 5 counterbalanced repetitions per concurrency cell.
  - Arms (bench-only `#[cfg(feature = "bench")]` switches):
    - `blocking_point_caller`: `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=0`, `TOYKV_BENCH_V8_ASYNC_POINT_MODE=blocking_point`.
    - `blocking_point_segment`: `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`, `TOYKV_BENCH_V8_ASYNC_POINT_MODE=blocking_point`.
    - `a3_native_p4`: `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`, `TOYKV_BENCH_V8_ASYNC_POINT_MODE=default`, `TOYKV_BENCH_V8_NATIVE_PREP_PERMITS=4`.
- **Metric notes**:
  - `Blk avg / peak` (`blocking_executor.avg_active_on_acquire` and `peak_active`) is sampled at slot acquisition time, not time-weighted average occupancy.
  - `DATA t/grp` is `100,000 / sum(v8_data_group_size_*_count)`. `Tickets/sync` is `puts_per_sync`.
  - All paired deltas are medians of the 5 per-repetition ratios.

## Absolute Medians (5-Rep Medians)

| C | Arm | Puts/s | CPU µs/put | P50 µs | P99 µs | P999 µs | Blk avg / peak | PrepWait µs/put | Vol ctx/put | DATA t/grp | Tickets/sync |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | `blocking_point_caller` | **5,922.5** | **88.58** | **152.4** | **703.0** | 1,018.2 | 1.01 / 3 | 0.17 | **7.14** | 1.00 | 1.00 |
| 1 | `blocking_point_segment` | 5,174.5 | 111.80 | 176.3 | 730.4 | 1,086.0 | 1.01 / 3 | 0.30 | 9.47 | 1.00 | 1.00 |
| 1 | `a3_native_p4` | 5,497.1 | 123.31 | 163.0 | 754.3 | **1,008.7** | 1.01 / 3 | 0.07 | 10.41 | 1.00 | 1.00 |
| 2 | `blocking_point_caller` | 8,530.1 | **69.49** | 186.9 | 620.5 | 1,082.3 | 1.53 / 4 | 0.15 | **5.21** | 1.01 | 1.98 |
| 2 | `blocking_point_segment` | 8,221.1 | 75.87 | 190.3 | **620.0** | 1,226.5 | 1.54 / 4 | 0.14 | 6.34 | 1.01 | 1.94 |
| 2 | `a3_native_p4` | **8,820.2** | 80.68 | **178.2** | 621.8 | **1,021.8** | 1.50 / 4 | 0.07 | 6.47 | 1.02 | 1.98 |
| 4 | `blocking_point_caller` | **17,231.8** | **60.14** | 203.5 | **590.9** | **1,251.8** | 2.59 / 6 | 0.19 | **4.28** | 1.04 | 3.92 |
| 4 | `blocking_point_segment` | 16,101.9 | 63.48 | 204.1 | 730.2 | 1,355.5 | 2.65 / 6 | 0.17 | 4.85 | 1.05 | 3.88 |
| 4 | `a3_native_p4` | 16,781.0 | 61.79 | **186.0** | 674.0 | 1,267.0 | 2.42 / 6 | 0.10 | 4.57 | 1.05 | 3.87 |
| 8 | `blocking_point_caller` | 29,702.7 | 66.27 | 242.7 | 717.5 | 1,073.8 | 5.05 / 10 | 0.56 | 4.24 | 1.09 | 7.48 |
| 8 | `blocking_point_segment` | **29,822.7** | 68.70 | 241.2 | **695.5** | **1,046.4** | 5.20 / 10 | 0.59 | 4.50 | 1.09 | 7.38 |
| 8 | `a3_native_p4` | 29,090.5 | **57.04** | **236.9** | 883.3 | 1,716.4 | **3.48 / 9** | 3.39 | **3.81** | 1.09 | 7.47 |

## Paired Per-Repetition Deltas

### `blocking_point_segment` vs `blocking_point_caller` (Segment Driver Overhead)

| C | Throughput | CPU/put | P99 | Vol. ctx/put |
| ---: | ---: | ---: | ---: | ---: |
| 1 | **-12.40%** | **+25.54%** | +13.81% | +32.79% |
| 2 | **-4.03%** | **+8.54%** | -1.31% | +22.12% |
| 4 | **-4.30%** | **+5.39%** | +15.81% | +13.45% |
| 8 | +0.50% | +3.84% | -3.07% | +6.14% |

### `a3_native_p4` vs `blocking_point_caller` (Native Async vs Caller Driver Baseline)

| C | Throughput | CPU/put | P99 | Vol. ctx/put |
| ---: | ---: | ---: | ---: | ---: |
| 1 | **-8.06%** | **+40.69%** | +0.74% | +45.84% |
| 2 | +3.28% | **+15.37%** | +0.58% | +24.12% |
| 4 | +1.80% | +2.66% | +3.89% | +6.71% |
| 8 | -1.96% | **-14.05%** | +20.30% | -10.24% |

### `a3_native_p4` vs `blocking_point_segment`

| C | Throughput | CPU/put | P99 | Vol. ctx/put |
| ---: | ---: | ---: | ---: | ---: |
| 1 | +5.95% | +11.47% | +18.02% | +9.83% |
| 2 | +5.55% | +6.08% | -2.30% | +2.09% |
| 4 | +7.06% | -1.62% | -7.69% | -5.45% |
| 8 | -2.46% | **-16.97%** | +25.79% | -14.66% |

## Verification & Cleanup

- **Local archive retention & checksum**: The transferred archive and checksum metadata are retained locally (untracked) at `bench-results/rfc032-a6-lowc-us-central1-a-20261205T051800Z/collected/results.tar.gz` and `results.tar.gz.sha256` (`e4c2a04968e34656d813d532f0bffea452a47696b66a91b16065f48546d33717`); `sha256sum -c results.tar.gz.sha256` passed (`OK`) before teardown.
- **Suite & run-level verification** (executed using an isolated scratch runner kept out of the PR branch; reproducible directly against the retained archive via `sha256sum -c` and the JSON checks below):
  - `summary.json`: `complete: true`, `runs_planned: 60`, `runs_completed: 60`.
  - `remote-exit.json`: `failed: false`, `runs_started: 60`, `runs_attempted: 60`.
  - `benchmark-plan.json`: `suite: "v8-a6-qualification"`, `runs_planned: 60`, `writers: [1, 2, 4, 8]`, `tokio_threads: 4`, `async_arms: ["blocking_point_caller", "blocking_point_segment", "a3_native_p4"]`.
  - **Per-run files**: All 60 planned run directories (`r{1..5}-w{1,2,4,8}-async_point_c{1,2,4,8}-{blocking_point_caller,blocking_point_segment,a3_native_p4}`) contain both a successful `result.json` (`exit_code == 0`, `ops == 100000`, matching `async_point_blocking_point_count` / `async_point_native_count`) and a matching `run-metadata.json`.
  - **I/O & pipeline invariants**: All 60 runs recorded `wal_io_stable == True`, `data_o_direct == True`, `frontier_o_direct == True`, `sync_o_direct == False`, and `progress_ring_start == True && progress_ring_end == True`.
- **Cloud teardown**: The benchmark VM, temporary SSH firewall rule, and temporary isolated Terraform VPC/subnet were destroyed and verified absent (`instances`, `disks`, `firewalls`, `subnets`, `networks` all empty; recorded in `cleanup-verified.txt`).
