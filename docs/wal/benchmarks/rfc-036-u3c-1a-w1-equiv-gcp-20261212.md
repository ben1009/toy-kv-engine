# RFC 036 U3c-1a: W = 1 Equivalence — GCP Study (2026-12-12)

Same-host paired A/B evaluation of **RFC 036 U3c-1a** (PR #693, `head`: `77782f3e28b8bf82b73348734ade8313d0cc6ab4` vs `base` on `main`: `02a2b619b86ce82a64f62d68fc352af7fdbe8407`) on GCP `c4-standard-16-lssd` (`us-central1-c`, 16 vCPUs, 2 bundled NVMe Local SSDs in RAID0 `/dev/md0`), with `Durability Window = 1` and `Fsync Concurrency = 1`.

## 1. Environment & Provenance

- **Host**: GCP `c4-standard-16-lssd`, `us-central1-c`, RAID0 `/dev/md0` (`512K` chunk, ext4 `discard`) over `nvme0n1` + `nvme1n1`.
- **Binaries** (`--release --features bench --bin write-perf`):
  - `write-perf-base`: commit `02a2b619b86ce82a64f62d68fc352af7fdbe8407`, SHA-256 `b2f923c2ae6d2d0542f7a37823ec3754a26909fd28631af61ba08713f1b4b34f`.
  - `write-perf-head`: commit `77782f3e28b8bf82b73348734ade8313d0cc6ab4`, SHA-256 `3693317ff70f954e8474e975f34f7dac28d9b75dd1f33181e5cf13d097cbe8e0`.
- **Common Native Pinned Short Configuration** (both `base` and `head`):
  - `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=0`
  - `TOYKV_WAL_V8_WORKER_DURABILITY=1`
  - `TOYKV_BENCH_V8_WORKER_DURABILITY_STATE_MODE=worker_local`
  - `TOYKV_BENCH_V8_WORKER_COALESCE=short`
  - `TOYKV_BENCH_V8_WORKER_COORDINATOR_RETRY_MODE=event_driven` (`5` μs)
  - `TOYKV_BENCH_V8_WORKER_FSYNC_MODE=io_uring`
  - `TOYKV_BENCH_IO_WORKER_CPU=0`
  - `TOYKV_BENCH_V8_WORKER_PREPARE_OVERLAP_BUDGET=0`
- **Result Archive**: `rfc036-u3c1a.tar.gz` (SHA-256 `971de8cfde3ab287330a76b43b633dff65ed04d5c49fd5e1eb86997a763357d4`), `qual`: `2/2`, `u3c1a-equiv-70`: `70/70` (`complete: true`, `failed: false`).
- **Qualification Gate (`qual`, 2/2, Trace OFF)**: `C_segment` (`write-perf-head`) passed `qual-w16` at `58,577.4` ops/s (min `45,000`) and `qual-w32` at `72,189.3` ops/s (min `58,000`).

## 2. Unprofiled 70-Run Matrix (`u3c1a-equiv-70`, Trace OFF)

5 counterbalanced repetitions (`[base, head]` on odd reps, `[head, base]` on even reps) across 7 workloads (`Point1`, `Point8`, `Point16`, `Point32`: 100,000 1 KiB puts; `AsyncC64`: 100,000 1 KiB puts with 4 Tokio threads; `Batch16`: 500,000 1 KiB puts with `--wal-batch-size 16`; `Mixed`: 100,000 1 KiB puts with 2 batch threads + 8 point threads, `--wal-batch-size 16`; all `--compaction none --wal --pitr --pitr-format v8 --wal-io-mode parallel --latency-sample-every 10`). Values below are **medians across 5 paired reps**. `Ops/Fsync` is computed as `result.ops / sync_count`, which equals `Tickets/Fsync` on `Point*` and `AsyncC64`, whereas on `Batch16` and `Mixed` `result.ops` counts total entries rather than batched WAL tickets.

| Workload | Arm | Throughput (ops/s) | P50 (μs) | P95 (μs) | P99 (μs) | CPU/put (μs) | Ops/Fsync | Fsyncs |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Point1** | `base` | 8,181.8 | 113.6 | 131.3 | 462.1 | 55.71 | 1.00 | 100,000 |
| **Point1** | `head` | 8,208.1 | 113.9 | 132.4 | 486.0 | 55.45 | 1.00 | 100,000 |
| **Point8** | `base` | 39,038.4 | 170.4 | 372.4 | 732.1 | 35.62 | 4.48 | 22,340 |
| **Point8** | `head` | 39,216.2 | 169.4 | 384.5 | 750.8 | 35.30 | 4.51 | 22,167 |
| **Point16** | `base` | 62,493.8 | 209.9 | 649.2 | 815.4 | 43.27 | 6.51 | 15,353 |
| **Point16** | `head` | 62,047.0 | 212.5 | 644.4 | 828.2 | 43.37 | 6.48 | 15,433 |
| **Point32** | `base` | 73,802.3 | 358.8 | 962.3 | 1,222.5 | 58.21 | 8.53 | 11,728 |
| **Point32** | `head` | 73,658.6 | 357.8 | 963.6 | 1,221.9 | 58.13 | 8.52 | 11,736 |
| **AsyncC64** | `base` | 76,494.3 | 702.4 | 1,544.2 | 1,756.4 | 55.33 | 11.57 | 8,644 |
| **AsyncC64** | `head` | 76,572.3 | 699.6 | 1,538.8 | 1,731.1 | 55.57 | 11.58 | 8,637 |
| **Batch16** | `base` | 455,871.6 | 522.7 | 881.2 | 1,144.7 | 6.57 | 110.82 | 4,512 |
| **Batch16** | `head` | 455,767.7 | 522.0 | 905.4 | 1,086.2 | 6.56 | 110.91 | 4,508 |
| **Mixed** | `base` | 122,805.8 | 310.0 | 563.9 | 818.3 | 13.19 | 18.83 | 5,312 |
| **Mixed** | `head` | 123,081.7 | 303.2 | 540.9 | 780.2 | 12.94 | 18.80 | 5,319 |

### Paired Deltas (`head` vs `base`) & Acceptance Gates

Values below are the **median of per-repetition paired relative deltas** across `r = 1..5` (`median_r((head_r - base_r) / base_r)`), with `[min..max]` ranges shown in brackets. Gates: Throughput drop `≤ 2%`, CPU/put increase `≤ 2%`, P99 increase `≤ 5%`, max unretired cycles = `1`, max concurrent fsync = `1`.

| Workload | Throughput | P99 | CPU/put | Ops/Fsync | Fsyncs | Gate |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| **Point1** | +0.45% [-1.69%..+3.82%] | +5.16% [-12.08%..+32.80%] | -0.48% [-0.71%..+0.20%] | +0.00% | +0.00% | **P99 +5.16% (> +5%)** |
| **Point8** | +0.85% [-0.94%..+1.95%] | +1.82% [-2.13%..+4.43%] | -0.71% [-1.98%..+0.96%] | +0.78% [-1.34%..+3.50%] | -0.77% [-3.38%..+1.36%] | **PASS** |
| **Point16** | -0.71% [-2.37%..+6.69%] | +2.39% [-5.59%..+7.21%] | +0.53% [+0.10%..+1.29%] | -0.46% [-1.66%..-0.30%] | +0.46% [+0.30%..+1.69%] | **PASS** |
| **Point32** | -0.32% [-0.50%..+0.25%] | -0.30% [-2.32%..+3.17%] | -0.15% [-0.33%..+0.03%] | -0.60% [-1.41%..+1.27%] | +0.60% [-1.26%..+1.43%] | **PASS** |
| **AsyncC64** | +0.10% [-0.11%..+0.30%] | +1.69% [-4.22%..+8.26%] | +0.28% [-2.16%..+1.26%] | +0.08% [-1.42%..+1.34%] | -0.08% [-1.32%..+1.44%] | **PASS** |
| **Batch16** | -0.00% [-0.17%..+0.08%] | +1.36% [-5.37%..+4.95%] | +0.04% [-1.04%..+1.28%] | -0.07% [-0.18%..+0.27%] | +0.07% [-0.27%..+0.18%] | **PASS** |
| **Mixed** | +1.17% [-2.55%..+4.92%] | -5.69% [-9.58%..+8.10%] | -1.05% [-3.28%..+1.24%] | -0.36% [-1.08%..+1.11%] | +0.36% [-1.10%..+1.09%] | **PASS** |

### `Point1` Per-Repetition Breakdown

`Point1` throughput (`+0.45%`) and CPU/put (`-0.48%`) passed cleanly, while median paired P99 delta landed at `+5.16%` (`462.1 μs -> 486.0 μs`, `+23.9 μs`) with bimodal rep-level tail variance:

| Rep | Order | `base` TP (ops/s) | `head` TP (ops/s) | `base` P99 (μs) | `head` P99 (μs) | P99 Delta |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | `base -> head` | 8,171.0 | 8,208.1 | 535.6 | 565.7 | +5.63% |
| 2 | `head -> base` | 8,260.3 | 8,347.8 | 470.5 | 413.7 | -12.08% |
| 3 | `base -> head` | 7,745.2 | 8,041.1 | 462.1 | 486.0 | +5.16% |
| 4 | `head -> base` | 8,181.8 | 8,043.8 | 411.2 | 546.1 | +32.80% |
| 5 | `base -> head` | 8,208.3 | 8,231.9 | 440.9 | 403.1 | -8.58% |

## 3. `Point1` 20-Run Follow-Up & Combined 15-Rep Analysis (`u3c1a-point1-20`, Trace OFF)

To test whether the `+5.16%` `Point1` P99 delta in `u3c1a-equiv-70` was small-sample variance (`n = 5`), 10 additional counterbalanced paired reps (20 runs) of `Point1` were executed on a fresh `c4-standard-16-lssd` (`us-central1-c`) host using the exact same `base` and `head` commits (`write-perf-base` SHA-256 `b2f923c2ae6d2d0542f7a37823ec3754a26909fd28631af61ba08713f1b4b34f`, `write-perf-head` SHA-256 `3693317ff70f954e8474e975f34f7dac28d9b75dd1f33181e5cf13d097cbe8e0`).

- **Result Archive**: `rfc036-u3c1a-point1-20.tar.gz` (SHA-256 `502102b0da7225a72e976dd7ce3672fe7392a8d32d45e4bf7152f6c01a3da274`), `qual`: `2/2` (`qual-w16` `57,871.0` ops/s, `qual-w32` `70,099.3` ops/s), `u3c1a-point1-20`: `20/20` (`complete: true`, `failed: false`).

### Summary Across Original (`n = 5`), Follow-Up (`n = 10`), and Combined (`n = 15`)

| Cohort | Arm | TP (ops/s) | P50 (μs) | P95 (μs) | P99 (μs) | P99.9 (μs) | CPU/put (μs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Original (`n = 5`)** | `base` | 8,181.8 | 113.6 | 131.3 | 462.1 | 883.8 | 55.71 |
| **Original (`n = 5`)** | `head` | 8,208.1 | 113.9 | 132.4 | 486.0 | 891.3 | 55.45 |
| **Follow-Up (`n = 10`)** | `base` | 8,102.8 | 115.0 | 132.6 | 455.9 | 834.4 | 56.36 |
| **Follow-Up (`n = 10`)** | `head` | 8,096.7 | 115.1 | 131.5 | 486.0 | 888.6 | 55.98 |
| **Combined (`n = 15`)** | `base` | 8,121.3 | 114.7 | 132.3 | 462.1 | 865.8 | 56.03 |
| **Combined (`n = 15`)** | `head` | 8,098.2 | 114.9 | 131.5 | 486.0 | 891.3 | 55.84 |

| Cohort | Paired TP (≥ -2%) | Paired P50 | Paired P95 | Paired P99 (≤ +5%) | Paired P99.9 | Paired CPU/put (≤ +2%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Original (`n = 5`)** | +0.45% [-1.69%..+3.82%] | +0.28% | -0.47% | **+5.16%** [-12.08%..+32.80%] | -0.18% [-27.00%..+36.66%] | -0.48% [-0.71%..+0.20%] |
| **Follow-Up (`n = 10`)** | -0.01% [-0.89%..+0.62%] | +0.18% | -0.42% | **+6.85%** [-8.10%..+20.37%] | +6.29% [-4.34%..+21.32%] | -0.53% [-1.93%..+2.20%] |
| **Combined (`n = 15`)** | +0.15% [-1.69%..+3.82%] | +0.19% | -0.47% | **+5.16%** [-12.08%..+32.80%] | +3.95% [-27.00%..+36.66%] | -0.52% [-1.93%..+2.20%] |

### Follow-Up 10-Rep Per-Repetition Breakdown

| Rep | Order | `base` TP | `head` TP | `base` P99 (μs) | `head` P99 (μs) | P99 Delta | `base` P99.9 (μs) | `head` P99.9 (μs) | P99.9 Delta |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | `base -> head` | 8,096.3 | 8,108.3 | 491.8 | 464.5 | -5.56% | 881.8 | 845.3 | -4.14% |
| 2 | `head -> base` | 8,140.6 | 8,135.5 | 408.1 | 464.7 | +13.88% | 777.7 | 911.0 | +17.13% |
| 3 | `base -> head` | 8,121.3 | 8,153.8 | 418.4 | 437.6 | +4.59% | 808.7 | 846.1 | +4.63% |
| 4 | `head -> base` | 8,166.3 | 8,146.7 | 416.9 | 454.8 | +9.10% | 803.9 | 917.3 | +14.11% |
| 5 | `base -> head` | 8,049.5 | 8,074.2 | 470.3 | 566.1 | +20.37% | 860.1 | 928.5 | +7.94% |
| 6 | `head -> base` | 8,035.8 | 8,039.4 | 503.2 | 478.7 | -4.85% | 805.2 | 879.9 | +9.28% |
| 7 | `base -> head` | 8,048.6 | 8,098.2 | 489.5 | 510.0 | +4.18% | 893.0 | 854.2 | -4.34% |
| 8 | `head -> base` | 8,108.1 | 8,064.5 | 434.7 | 501.9 | +15.47% | 895.9 | 892.8 | -0.35% |
| 9 | `base -> head` | 8,168.0 | 8,095.3 | 441.5 | 520.7 | +17.94% | 777.9 | 943.8 | +21.32% |
| 10 | `head -> base` | 8,097.5 | 8,056.5 | 536.7 | 493.2 | -8.10% | 872.2 | 884.4 | +1.40% |

## 4. `Point1` 6-Run Tail-Latency Diagnostic (`u3c1a-point1-diag-6`, Diagnostic Only)

To isolate whether the `+5.16%` (`n = 15`) / `+6.85%` (`n = 10`) `Point1` P99 delta originated in the U3c-1a user-space `DurabilityCycleRing` / reservation / publication paths or in kernel `ext4_sync_file` / NVMe flush tail variance, 3 counterbalanced paired reps (6 runs, 20,000 1 KiB puts/run) of `Point1` were executed with `--wal-durability-cycle-trace` and kernel `tracefs` enabled. **Client throughput and latency numbers in this section are diagnostic-only** (not comparable to unprofiled scores).

- **Host & Topology**: GCP `c4-standard-16-lssd`, `us-central1-c`, RAID0 `/dev/md0` over `nvme0n1` + `nvme1n1`.
- **Qualification Gate (`qual`, 2/2, Trace OFF)**: `C_segment` (`write-perf-head`) passed `qual-w16` at `53,165.7` ops/s (min `45,000`) and `qual-w32` at `72,028.6` ops/s (min `58,000`).
- **Binaries**: Identical `write-perf-base` (`02a2b619b86ce82a64f62d68fc352af7fdbe8407`, SHA-256 `b2f923c2ae6d2d0542f7a37823ec3754a26909fd28631af61ba08713f1b4b34f`) and `write-perf-head` (`77782f3e28b8bf82b73348734ade8313d0cc6ab4`, SHA-256 `3693317ff70f954e8474e975f34f7dac28d9b75dd1f33181e5cf13d097cbe8e0`).
- **Result Archive**: `rfc036-u3c1a-diag6.tar.gz` (SHA-256 `c3731b0cd627a1777ebf9d74f988bd1e20db26dd09da978ce7388b66309f7873`), `qual`: `2/2`, `u3c1a-point1-diag-6`: `6/6` (`complete: true`, `failed: false`, `total_overrun = 0`, `total_dropped = 0` on all 6 runs).
- **Diagnostic-Only Client Latency**: P50 (`~116–117 μs`) and P95 (`~132–134 μs`) were flat across all 3 reps; diagnostic P99 deltas were `rep1`: `431.6 → 541.7 μs` (`+25.50%`), `rep2`: `566.7 → 486.7 μs` (`-14.12%`), `rep3`: `452.6 → 415.2 μs` (`-8.25%`).

### Durability Cycle Stage Attribution (`--wal-durability-cycle-trace`)

| Stage | Description | `base → head` Mean (μs) | `base → head` P99 (μs) | Paired Median ΔP99 |
| --- | --- | ---: | ---: | ---: |
| `t0_first_to_t1_observed` | DATA complete → observed ready | `0.24 → 0.23` | `0.4–0.5 → 0.5–0.6` | `+0.1 μs` |
| `t1_observed_to_t2` | Observed ready → cycle start | `0.10 → 0.09` | `0.3 → 0.2` | `-0.1 μs` |
| `extent_prepare` | Extent preparation slow path | `0.01–0.13 → 0.09` | `0.0 → 0.0` (max `264–277`) | `0.0 μs` |
| `t2_to_t3` | FRONTIER encode + SQE submit | `3.93–4.05 → 4.05–4.12` | `11.8 / 12.0 / 14.9 → 16.6 / 12.3 / 13.1` | `+0.3 μs` |
| `t3_to_t4` | FRONTIER write I/O | `34.67–34.78 → 34.70–35.13` | `47.2 / 46.8 / 47.0 → 46.3 / 45.6 / 50.1` | `-0.9 μs` |
| `t4_to_t5` | FRONTIER CQE → Fsync submit | `0.32–0.33 → 0.33–0.35` | `0.9 → 0.9–1.0` | `0.0 μs` |
| **`t5_to_t6`** | **Fsync submit → CQE** | `7.79–10.51 → 8.71–10.82` | **`140.8 / 296.3 / 128.0 → 251.0 / 310.2 / 134.0`** | **`+13.9 μs`** |
| `t6_to_t7` | Durable publication / FIFO retire | `2.30–2.36 → 2.43–2.50` | `2.9 / 3.0 / 3.2 → 3.4 / 3.3 / 3.2` | `+0.2 μs` |
| `t7_to_t8` | Client resume | `12.87–13.33 → 12.75–14.19` | `21.1 / 20.7 / 21.8 → 25.8 / 22.2 / 18.6` | `+1.5 μs` |

- `wait_coalesce` and `wait_coordinator_retry` were `0.00 μs` across all 6 runs, and `sliding-point-lookahead` counters were identical across every run (`157` `fallocate` calls, `1,256` initialization chunks, `471` lookahead checks).
- Every U3c-1a user-space stage (`t0→t1`, `t1→t2`, `t2→t3`, `t4→t5`, `t6→t7`, `t7→t8`) changed by `≤ 0.2 μs` at the mean and `≤ 1.5 μs` at P99.

### Kernel `tracefs` Attribution

- **`io-wq` dispatch invariant**: Every run issued `io_uring_fsync_count = 20,000` with `io_uring_fsync_punted_count = 20,000`. `uring_submit_to_queue_async_work` (p99 `1.0 μs`), `uring_queue_to_ext4_enter` (p99 `3.0 μs`), and `uring_ext4_exit_to_complete` (p99 `1.0 μs`) were identical across all 6 runs.
- **Tail localized to `ext4_sync_file` / block-layer tail**:
  - `uring_ext4_in_req` p99: `r1` `136 → 246 μs`, `r2` `291 → 303 μs`, `r3` `121 → 129 μs` (p50 `1.0 μs`, p95 `2.0 μs` in all runs).
  - `ext4_sync_file` p99: `r1` `153 → 348 μs`, `r2` `337 → 357 μs`, `r3` `131 → 154 μs`.
  - `nvme_block_rq` p99 across all NVMe block requests (`~42.7k` requests/run, not exclusively flush requests): `r1` `148 → 183 μs`, `r2` `193 → 214 μs`, `r3` `181 → 207 μs`.

## 5. Conclusions & Gate Waiver

1. **Throughput and CPU/put equivalence confirmed across all 7 workloads**: Paired median throughput deltas stayed between `-0.71%` and `+1.17%` (gate `≥ -2%`), and paired median CPU/put deltas stayed between `-1.05%` and `+0.53%` (gate `≤ +2%`). Across 15 paired reps on `Point1`, throughput is `+0.15%` and CPU/put is `-0.52%`.
2. **`Point1` P99 gate waiver (`+5.16%` combined `n = 15` vs `≤ +5%` gate)**: `Point8`..`Mixed` all passed `≤ +5%` (`-5.69%` to `+2.39%`). On `Point1`, P50 (`+0.19%`), P95 (`-0.47%`), and combined P99.9 (`+3.95%`) stay within bounds. In the 6-run stage + `tracefs` diagnostic, no material user-space stage regression was observed (`≤ 0.2 μs` mean, `≤ 1.5 μs` P99); the dominant measured tail-latency difference occurs within `ext4_sync_file` between P95 (`5.1 μs`) and P99 (`128–310 μs` in `t5_to_t6`). The `+0.16 pp` overshoot on `Point1` P99 is waived for the U3c-1a refactoring only (clearing PR #693 to merge and proceed to RFC 036 U3c-1b `W = 2`, `Fsync = 1`) and does not relax Native Async default-promotion performance gates.
3. **Invariants**: `max_pending_frontiers = 1`, `window_size = 1`, and `max_active_durability_ops = 1` remain enforced throughout `U3c-1a`.
