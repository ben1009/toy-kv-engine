# RFC 035 U3b-1a: Bounded Worker-Local Progress Overlap — GCP Study (2026-12-12)

Same-host paired A/B/C evaluation of **RFC 035 U3b-0 + U3b-1a** (PR #690) on GCP `c4-standard-16-lssd` (`us-central1-c`, 16 vCPUs, 2 bundled NVMe Local SSDs in RAID0 `/dev/md0`), comparing `main` Base against PR #690 Head with `TOYKV_BENCH_V8_WORKER_PREPARE_OVERLAP_BUDGET=0` (OFF control) and `=8` (bounded worker-local progress advance during `FsyncPending`).

## 1. Environment & Provenance

- **Host**: GCP `c4-standard-16-lssd`, `us-central1-c`, RAID0 `/dev/md0` (`512K` chunk, ext4) over `nvme0n1` + `nvme1n1`.
- **Common Native Pinned Configuration**:
  - `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=0`
  - `TOYKV_WAL_V8_WORKER_DURABILITY=1`
  - `TOYKV_BENCH_V8_WORKER_DURABILITY_STATE_MODE=worker_local`
  - `TOYKV_BENCH_V8_WORKER_COALESCE=short`
  - `TOYKV_BENCH_V8_WORKER_COORDINATOR_RETRY_MODE=event_driven` (`5` μs)
  - `TOYKV_BENCH_V8_WORKER_FSYNC_MODE=io_uring`
  - `TOYKV_BENCH_IO_WORKER_CPU=0`
- **Binaries & Commits**:
  - `A_base`: `5916072cca5a4bf0ade43cbfd8f32bbff9dc175b` (`write-perf-base`, SHA-256 `05882004e1ff243a9cf8f8227c293364dedf34c08a93842d9d7e0b812f619440`)
  - `B_head_b0` / `C_head_b8`: `248413b450a1819a0ccc737af77e719621931799` (`write-perf-head`, SHA-256 `9f9e9bcab8e243e68d9e9d1968c5a88bd402509f5fed034b6126c68384c5f69a`)
- **Result Archive**: `rfc035-u3b1a.tar.gz` (SHA-256 `6aad619db9ec065f947f544a2f03c65af924c0580c70534d04497417f3cacef1`).
- **Qualification Gate (`qual`, 2/2, Trace OFF)**: `v8_segment` on `write-perf-base` passed `Point16` at `55,828.2` ops/s (min `45,000`) and `Point32` at `71,741.9` ops/s (min `58,000`).

## 2. Unprofiled 45-Run Matrix (`u3b1a-perf-45`, Trace OFF)

5 counterbalanced repetitions across `A_base`, `B_head_b0` (`BUDGET=0`), and `C_head_b8` (`BUDGET=8`), 100,000 1 KiB puts per run, `--compaction none --wal --pitr --pitr-format v8 --wal-io-mode parallel --latency-sample-every 10`. Values below are **medians across 5 paired reps**.

| Workload | Arm | Throughput (ops/s) | P50 (μs) | P95 (μs) | P99 (μs) | CPU/put (μs) | Tickets/Fsync |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Point16** | `A_base` | 62,662.5 | 208.6 | 652.9 | 834.3 | 42.68 | 6.51 |
| **Point16** | `B_head_b0` | 62,772.3 | 207.8 | 652.0 | 834.5 | 42.47 | 6.52 |
| **Point16** | `C_head_b8` | 62,393.5 | 210.4 | 671.4 | 854.7 | 42.94 | 6.55 |
| **Point32** | `A_base` | 73,681.9 | 355.5 | 995.7 | 1,260.7 | 58.19 | 8.64 |
| **Point32** | `B_head_b0` | 73,662.9 | 353.1 | 993.1 | 1,269.2 | 57.54 | 8.63 |
| **Point32** | `C_head_b8` | 73,664.4 | 356.4 | 990.5 | 1,221.3 | 57.82 | 8.51 |
| **AsyncC64** | `A_base` | 76,314.7 | 689.9 | 1,585.2 | 1,758.1 | 54.65 | 11.54 |
| **AsyncC64** | `B_head_b0` | 76,372.7 | 698.9 | 1,573.5 | 1,783.6 | 54.75 | 11.58 |
| **AsyncC64** | `C_head_b8` | 76,402.6 | 707.4 | 1,549.7 | 1,726.5 | 54.90 | 11.62 |

### Paired Deltas

Values below are the **median of per-repetition paired relative deltas** across `r = 1..5` (`median_r((new_r - old_r) / old_r)`), with `[min..max]` ranges shown in brackets.

| Workload | Comparison | Throughput | P99 | CPU/put | Tickets/Fsync |
| --- | --- | ---: | ---: | ---: | ---: |
| **Point16** | `B_head_b0` vs `A_base` | +0.62% [-0.77%..+1.53%] | -0.46% [-2.71%..+1.68%] | +0.24% [-1.94%..+2.22%] | +0.07% [-0.39%..+0.82%] |
| **Point16** | `C_head_b8` vs `B_head_b0` | -0.82% [-1.17%..+0.19%] | -0.82% [-2.93%..+4.89%] | +1.03% [-2.75%..+2.21%] | +0.41% [-0.41%..+0.76%] |
| **Point32** | `B_head_b0` vs `A_base` | +0.19% [-0.08%..+1.19%] | -1.18% [-1.92%..+2.85%] | -0.83% [-1.12%..-0.37%] | -0.20% [-1.61%..+1.54%] |
| **Point32** | `C_head_b8` vs `B_head_b0` | +0.02% [-0.47%..+0.04%] | -1.57% [-6.87%..-0.70%] | +0.28% [-0.23%..+1.13%] | +0.11% [-1.63%..+1.47%] |
| **AsyncC64** | `B_head_b0` vs `A_base` | +0.03% [-0.29%..+0.10%] | +1.65% [-3.86%..+3.97%] | +0.30% [-1.46%..+2.57%] | +0.28% [-0.05%..+0.76%] |
| **AsyncC64** | `C_head_b8` vs `B_head_b0` | +0.14% [-0.08%..+0.37%] | -3.43% [-4.85%..+2.14%] | +0.22% [-3.08%..+0.99%] | +0.37% [-0.22%..+0.71%] |

## 3. Diagnostic 9-Run Suite (`u3b1a-diag-9`, Diagnostic Only)

> **Note**: Diagnostic runs enable `tracefs` (`io_uring` + `block` events) and `--wal-durability-cycle-trace` at 20,000 ops/run (`overrun=0`, `dropped=0` on all 9 runs, `n=1` rep per cell). These metrics are diagnostic-only and must not be treated as unprofiled throughput scores.

`empty_queue_on_fsync_cqe_pct` measures post-`FSYNC` CQE-batch absence of a contiguous ready prefix and in-flight DATA SQEs (`ready_tickets == 0 && inflight_data_sqes == 0`); it does not rule out out-of-order completed DATA blocked behind a predecessor ticket, admitted-but-unsubmitted DATA, or queued worker commands. Additionally, a contiguous ready prefix does not automatically imply satisfaction of the physical boundary floor.

| Workload | Arm | NVMe QD (TW) | SSD Idle (`QD=0`) | DATA In-flight (TW / P50 / P95 / P99) | Prev T7 → T3 P50 / P95 / Mean (μs) | Post-FSYNC Ready / In-flight / Empty% |
| --- | --- | ---: | ---: | --- | --- | --- |
| **Point16** | `A_base` | 1.210 | 34.86% | 1.801 (0 / 7 / 11) | 23.38 / 112.06 / 41.36 | — |
| **Point16** | `B_head_b0` | 1.185 | 36.39% | 1.717 (0 / 7 / 12) | 23.51 / 103.17 / 40.03 | 3.88 / 2.32 / 3.8% |
| **Point16** | `C_head_b8` | 1.140 | 35.60% | 1.559 (0 / 7 / 11) | 23.08 / 115.08 / 41.03 | 3.99 / 2.25 / 4.4% |
| **Point32** | `A_base` | 1.374 | 36.90% | 2.067 (0 / 8 / 18) | 25.53 / 125.35 / 42.74 | — |
| **Point32** | `B_head_b0` | 1.402 | 37.07% | 2.129 (0 / 8 / 20) | 26.11 / 142.06 / 44.12 | 6.68 / 2.67 / 3.4% |
| **Point32** | `C_head_b8` | 1.429 | 34.08% | 2.075 (0 / 8 / 19) | 24.81 / 116.34 / 41.71 | 6.88 / 2.57 / 2.4% |
| **AsyncC64** | `A_base` | 1.246 | 45.62% | 2.131 (0 / 10 / 18) | 28.95 / 231.82 / 47.27 | — |
| **AsyncC64** | `B_head_b0` | 1.707 | 38.92% | 2.819 (0 / 13 / 21) | 28.84 / 250.21 / 49.65 | 10.47 / 3.27 / 0.4% |
| **AsyncC64** | `C_head_b8` | 1.346 | 45.57% | 2.336 (0 / 11 / 20) | 28.10 / 242.17 / 47.37 | 10.31 / 3.10 / 0.5% |

## 4. Conclusions & Next Steps

1. **Zero OFF-path overhead**: `B_head_b0` (`BUDGET=0`) matches `A_base` within noise (paired throughput `+0.03%` to `+0.62%`, CPU/put `-0.83%` to `+0.30%`), confirming the OFF path is safe to retain.
2. **Throughput flat, high-concurrency P99 slightly improved, QD not improved**: `C_head_b8` (`BUDGET=8`) vs `B_head_b0` shows flat throughput (`-0.82%` on `Point16`, `+0.02%` on `Point32`, `+0.14%` on `AsyncC64`) and slight paired P99 improvement on `Point32` (`-1.57%`, all 5 reps negative `[-6.87%..-0.70%]`) and `AsyncC64` (`-3.43%`). In the single-rep (`n=1`) diagnostic captures, NVMe TW QD moved from `1.185 -> 1.140` (`-3.8%`) on `Point16`, `1.402 -> 1.429` (`+1.9%`) on `Point32`, and dropped from `1.707 -> 1.346` (`-21.1%`, with DATA in-flight `2.819 -> 2.336`, `-17.1%`) on `AsyncC64`. Because diagnostic runs have `n=1` per arm, this does not prove overlap necessarily lowers QD, but it provides no evidence that U3b-1a raises QD or DATA in-flight.
3. **Diagnostic instrumentation gap**: This capture did not record `poll_prepare_next_cycle()` invocation counts, pre-folded ticket counts, or ready-prefix advances during `FsyncPending`, so we cannot separate "little work entered the `FsyncPending` window" from "pre-folded work did not translate into higher I/O concurrency".
4. **Fsync completion already has queued work**: U3b-0 backlog counters in `B_head_b0` show `3.88–10.47` contiguous ready tickets and `2.32–3.27` in-flight DATA SQEs already present when `FSYNC` completes (`empty_queue_on_fsync_cqe_pct` is only `0.4%–3.8%`). Thus, overlapping CPU progress-ring folding alone does not solve device parallelism.
5. **Decision**: Retain U3b-0 backlog diagnostics and U3b-1a behind default-OFF `TOYKV_BENCH_V8_WORKER_PREPARE_OVERLAP_BUDGET=0`, skip U3b-1b (`StagedPrefix`), and proceed to **U3b-2** (in-flight-aware scheduling) and **U3c** (multi-in-flight durability protocol design).
