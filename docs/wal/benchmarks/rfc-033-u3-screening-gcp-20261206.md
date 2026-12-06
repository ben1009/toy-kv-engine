# RFC 033 U3 Same-Host GCP Screening — Caller Driver vs Segment Driver vs Unified Worker (2026-12-06)

## Decision & U3 Target Evaluation

This 140-run same-host screening evaluates **RFC 033 Stage U2.2c** (`WalV8WorkerDurabilityHandler` embedded inside `IoWorker`) on unmodified `main` (`1d8851a55bfc2bc184da1d338b384cc546c68d6d`) on `c4-standard-16-lssd`:

- **Keep Unified Worker disabled by default (`worker_durability_enabled = false`)**:
  - **CPU/put and context switches improved**: `Unified Worker` reduces CPU/put across nearly every workload (**-5.14% to -11.61%** on `Async C1–C64`, **-8.11% / -8.17%** on `Sync Point w=1/8`) and cuts voluntary context switches by **-9.21% to -13.42%** on `Async C8–C64`.
  - **Mid/high-concurrency Point throughput regressed**: `Unified Worker` loses **-27.70% to -39.26%** throughput vs `Segment Driver` on `Sync Point w=8/16/32` and `Async Point C8/C16/C32/C64`, and **-8.98%** / **-5.64%** at `w=1` / `C=1`.
  - **RFC 033 U3 Stage Target Scorecard**:
    - `Sync Point1` CPU/put vs `Segment Driver`: **-8.11%** (target `≥ 20%` lower — **miss**)
    - `Sync Point1` throughput vs `Caller Driver`: **-24.73%** (target `≤ 5%` regression — **miss**)
    - `Async C1` CPU/put vs `Segment Driver`: **-5.14%** (`122.14 → 115.36 µs/put`; target `≥ 15%` lower — **miss**)
    - `Async C1` throughput vs `Segment Driver`: **-5.64%** (target: no regression — **miss**)
    - `Async C64` throughput vs `Segment Driver`: **-31.52%** (target `≤ 3%` regression — **miss**)
    - `Async C64` P99 vs `Segment Driver`: **+12.03%** (target `≤ 5%` regression — **miss**)
    - `Batch64 w=16` throughput / CPU/put: **+0.89%** / **-0.08%** (target `≤ 5%` regression — **pass**)
- **Primary Diagnostic Signal**: At `w=16/32` and `C=16/32/64`, `Unified Worker` performs roughly **half as many syncs** as `Segment Driver` (`11,733 → 7,608` at `Point w=16`; `8,615 → 4,112` at `Point w=32`; `8,105 → 3,945` at `Async C64`) while doubling `puts/sync` (`12.34 → 25.35` at `Async C64`), yet throughput drops by ~31–39%. This points to per-cycle wall-time overhead in the `IoWorker` durability loop (`io_uring` `opcode::Fsync` (`DATASYNC`) / `WorkerWake` / retry-timer or CQE-reap scheduling) rather than CPU saturation.

## Method & Provenance

- **Host & Storage**: Single GCP `c4-standard-16-lssd` VM (`us-central1-a`, 16 vCPUs, two 375 GiB NVMe Local SSDs in RAID0 `/dev/md127`, ext4).
- **Source & Binary**:
  - `main` commit: `1d8851a55bfc2bc184da1d338b384cc546c68d6d` (no source patch).
  - `write-perf` SHA-256: `855ead56acb477ea3a98d76178a35ec7b39d68f9fa1cfb5cfbde5e9b65fddac6`.
- **Observed I/O Metadata** (`wal_io_stable: true`, identical start/end):
  - `data`: `o_direct = true`, `frontier`: `o_direct = true`, `sync`: `o_direct = false` (shared device/inode).
  - `progress_ring_enabled = true`, `progress_cursor_enabled = true`, `cursor_direct_completion_enabled = true`, `coalesce_ready_target = 8`, `sliding_extent_preparation.mode = "sliding-point-lookahead"`.
- **Matrix (140 runs = 90 Sync + 50 Native Async)**:
  - Fresh database per run, `NoCompaction`, 2 GiB `--target-sst-size`, V8 Parallel Worker, 1 KiB values, 100,000 operations/run, 5 counterbalanced repetitions per cell.
  - **Sync** (`wal_concurrent` / `wal_batch_concurrent`): `Point w=1/8/16/32` (1-in-10 latency sampling) and `Batch16/Batch64 w=16` across:
    - `sync_caller`: `TOYKV_WAL_V8_PROFILE=candidate`, `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=0`, `TOYKV_WAL_V8_WORKER_DURABILITY=0`
    - `sync_segment`: `TOYKV_WAL_V8_PROFILE=candidate`, `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`, `TOYKV_WAL_V8_WORKER_DURABILITY=0`
    - `sync_unified`: `TOYKV_WAL_V8_PROFILE=candidate`, `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=0`, `TOYKV_WAL_V8_WORKER_DURABILITY=1`
  - **Native Async** (`wal_async_point`, `--tokio-threads 4`, `TOYKV_BENCH_V8_NATIVE_PREP_PERMITS=4`, 1-in-10 latency sampling): `C = 1, 8, 16, 32, 64` across:
    - `async_segment_p4`: `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`, `TOYKV_WAL_V8_WORKER_DURABILITY=0`
    - `async_unified_p4`: `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=0`, `TOYKV_WAL_V8_WORKER_DURABILITY=1`
  - All paired deltas below are medians of the 5 per-repetition ratios.

## Absolute Medians (5-Rep Medians)

### Synchronous Workloads

| Workload | Arm | Puts/s | CPU µs/put | P99 ms | Syncs | Puts/sync |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `Point w=1` | `sync_caller` | **8,595.4** | **52.66** | **0.410** | 100,000 | 1.00 |
| `Point w=1` | `sync_segment` | 7,161.4 | 77.44 | 0.435 | 100,000 | 1.00 |
| `Point w=1` | `sync_unified` | 6,554.0 | 71.11 | 0.492 | 100,000 | 1.00 |
| `Point w=8` | `sync_caller` | **37,013.9** | **41.88** | 0.677 | 12,770 | 7.83 |
| `Point w=8` | `sync_segment` | 35,075.7 | 47.01 | **0.647** | 12,982 | 7.70 |
| `Point w=8` | `sync_unified` | 25,412.0 | 42.95 | 0.721 | 12,764 | 7.83 |
| `Point w=16` | `sync_caller` | 54,135.5 | **52.62** | 0.794 | 11,210 | 8.92 |
| `Point w=16` | `sync_segment` | **56,197.2** | 52.83 | **0.767** | 11,733 | 8.52 |
| `Point w=16` | `sync_unified` | 34,577.8 | 53.71 | 1.003 | 7,608 | 13.14 |
| `Point w=32` | `sync_caller` | **68,739.0** | 71.02 | **1.152** | 8,634 | 11.58 |
| `Point w=32` | `sync_segment` | 68,624.6 | 71.40 | 1.174 | 8,615 | 11.61 |
| `Point w=32` | `sync_unified` | 48,349.6 | **67.47** | 1.308 | 4,112 | 24.32 |
| `Batch16 w=16` | `sync_caller` | **421,590.5** | 7.41 | — | 573 | 174.52 |
| `Batch16 w=16` | `sync_segment` | 403,213.9 | 7.52 | — | 552 | 181.16 |
| `Batch16 w=16` | `sync_unified` | 367,894.9 | **7.32** | — | 401 | 249.38 |
| `Batch64 w=16` | `sync_caller` | 630,563.9 | **4.51** | — | 195 | 512.82 |
| `Batch64 w=16` | `sync_segment` | 629,158.1 | **4.51** | — | 196 | 510.20 |
| `Batch64 w=16` | `sync_unified` | **636,043.9** | 4.52 | — | 157 | 636.94 |

### Native Async Workloads (`tokio_threads=4`, `prep_permits=4`)

| C | Arm | Puts/s | CPU µs/put | P99 ms | Vol ctx | Syncs | Puts/sync |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | `async_segment_p4` | **5,937.2** | 122.14 | 0.508 | 1,038,375 | 100,000 | 1.00 |
| 1 | `async_unified_p4` | 5,602.1 | **115.36** | **0.504** | **1,011,819** | 100,000 | 1.00 |
| 8 | `async_segment_p4` | **34,272.9** | 56.86 | **0.641** | 383,539 | 13,297 | 7.52 |
| 8 | `async_unified_p4` | 23,235.6 | **50.26** | 0.700 | **332,229** | 12,960 | 7.72 |
| 16 | `async_segment_p4` | **57,251.9** | 61.66 | **0.739** | 362,135 | 11,999 | 8.33 |
| 16 | `async_unified_p4` | 34,895.7 | **56.04** | 0.859 | **324,637** | 7,680 | 13.02 |
| 32 | `async_segment_p4` | **79,059.0** | 65.72 | 1.140 | 360,520 | 8,294 | 12.06 |
| 32 | `async_unified_p4` | 52,967.2 | **59.46** | **1.129** | **317,574** | 4,141 | 24.15 |
| 64 | `async_segment_p4` | **78,982.5** | 67.91 | **1.700** | 370,416 | 8,105 | 12.34 |
| 64 | `async_unified_p4` | 54,216.0 | **62.11** | 1.907 | **336,302** | 3,945 | 25.35 |

## Paired Per-Repetition Median Deltas

| Workload | `Unified` vs `Segment` Tput | `Unified` vs `Segment` CPU/put | `Unified` vs `Segment` P99 | `Unified` vs `Segment` Vol ctx | `Unified` vs `Caller` Tput | `Unified` vs `Caller` CPU/put |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `Point w=1` | -8.98% | -8.11% | +12.96% | — | -24.73% | +35.04% |
| `Point w=8` | -27.70% | -8.17% | +10.42% | — | -31.34% | +2.33% |
| `Point w=16` | -38.60% | +1.69% | +30.73% | — | -36.06% | +2.25% |
| `Point w=32` | -29.74% | -5.19% | +13.09% | — | -29.84% | -5.06% |
| `Batch16 w=16` | -11.01% | -4.21% | — | — | -12.29% | -1.84% |
| `Batch64 w=16` | +0.89% | -0.08% | — | — | +1.11% | +0.49% |
| `Async C1` | -5.64% | -5.14% | -0.88% | -2.55% | — | — |
| `Async C8` | -32.20% | -11.61% | +9.16% | -13.42% | — | — |
| `Async C16` | -39.26% | -9.51% | +14.85% | -10.43% | — | — |
| `Async C32` | -32.15% | -9.45% | -1.95% | -11.92% | — | — |
| `Async C64` | -31.52% | -8.73% | +12.03% | -9.21% | — | — |
