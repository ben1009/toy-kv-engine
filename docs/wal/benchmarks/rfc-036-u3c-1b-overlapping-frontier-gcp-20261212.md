# RFC 036 U3c-1b: Overlapping FRONTIER (W = 2, Fsync = 1) — GCP Study (2026-12-12)

Same-host 108-run (+ 2-run qualification gate) evaluation of **RFC 036 U3c-1b** (PR #694, `head`: `efcccd365b0e14e56be5cdfe7c97febde2e6ccfa` at `W=1` and `W=2` vs `base` on `main` after `#693`: `3a1fd29989fa45a28c11d5ad0baacb65818f5fbe` at `W=1`) on GCP `c4-standard-16-lssd` (`us-central1-c`, 16 vCPUs, 2 bundled NVMe Local SSDs in RAID0 `/dev/md0`), with `Durability Window ∈ {1, 2}` and `Fsync Concurrency = 1`.

## 1. Environment & Provenance

- **Host**: GCP `c4-standard-16-lssd`, `us-central1-c`, RAID0 `/dev/md0` (`512K` chunk, ext4 `discard`) over `nvme0n1` + `nvme1n1`.
- **Binaries** (`--release --features bench --bin write-perf`):
  - `write-perf-base`: commit `3a1fd29989fa45a28c11d5ad0baacb65818f5fbe`, SHA-256 `3693317ff70f954e8474e975f34f7dac28d9b75dd1f33181e5cf13d097cbe8e0`.
  - `write-perf-head`: commit `efcccd365b0e14e56be5cdfe7c97febde2e6ccfa`, SHA-256 `35fec47757d4b4328140bfebc2ee8c57c2178975d8b78dd6f917c48a25e0a935`.
- **Common Native Pinned Short Configuration** (all arms):
  - `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=0`
  - `TOYKV_WAL_V8_WORKER_DURABILITY=1`
  - `TOYKV_BENCH_V8_WORKER_DURABILITY_STATE_MODE=worker_local`
  - `TOYKV_BENCH_V8_WORKER_COALESCE=short`
  - `TOYKV_BENCH_V8_WORKER_COORDINATOR_RETRY_MODE=event_driven` (`5` μs)
  - `TOYKV_BENCH_V8_WORKER_FSYNC_MODE=io_uring`
  - `TOYKV_BENCH_IO_WORKER_CPU=0`
  - `TOYKV_BENCH_V8_WORKER_PREPARE_OVERLAP_BUDGET=0`
  - Arms: `A_base_w1` (`write-perf-base`, `W=1`), `B_head_w1` (`write-perf-head`, `TOYKV_BENCH_V8_WORKER_DURABILITY_WINDOW=1`), `C_head_w2` (`write-perf-head`, `TOYKV_BENCH_V8_WORKER_DURABILITY_WINDOW=2`).
- **Result Archive**: `rfc036-u3c1b.tar.gz` (SHA-256 `ba3c6abab4f28a21a63236c640a631e75c3063b6cf65997b59cca81da0ed1902`), `qual`: `2/2`, `u3c1b-perf-90`: `90/90`, `u3c1b-diag-18`: `18/18` (`complete: true`, `failed: false`, `total_overrun = 0`, `total_dropped = 0` on all 18 diagnostic runs).
- **Qualification Gate (`qual`, 2/2, Trace OFF)**: `C_segment` (`write-perf-head`) passed `qual-w16` at `54,384.5` ops/s (min `45,000`) and `qual-w32` at `69,377.4` ops/s (min `58,000`).

---

## 2. Tier 1: Pipeline Activity (`u3c1b-diag-18`, Diagnostic Only)

3 counterbalanced paired reps (18 runs, 20,000 1 KiB puts/run) comparing `B_head_w1` vs `C_head_w2` on `Point16`, `Point32`, and `AsyncC64` with `--wal-durability-cycle-trace` and kernel `tracefs` enabled. Client throughput and latency from these instrumented runs are diagnostic-only.

- `window_full_pct` uses **active window time** (`DurabilityCycleRing.len >= 1`) as its denominator, not total benchmark wall-clock time.
- `pre_sched_unattributed_wait` (`sched - t1_obs` on overlapped cycles) is a diagnostic sub-interval already included inside `wait_t1_to_t2_residual` (`Residual`); do **not** add it to `Residual`.
- The reported `fsync_turn_wait` values (`7.0–12.9` μs mean) were captured on `efcccd36` (when the endpoint was `t5_at`, including promotion-to-submit time); commit `495ac0e4` narrowed the endpoint to `fsync_turn_promoted_at` for future runs without re-running the 108-run study.

| Workload | Arm | Cycles | Overlapped Cycles | Overlap Ratio | `window_full_pct` | `frontier_overlap` Mean / P99 (μs) | `fsync_turn_wait` Mean / P99 (μs) | `pre_sched` / `Residual` Mean (μs) | `max_unretired` / `max_fsync` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| **Point16** | `B_head_w1` | 3,045 | 0 | 0.0% | 100.0% | 0.00 / 0.0 | 0.00 / 0.0 | 0.00 / 0.83 | 1 / 1 |
| **Point16** | `C_head_w2` | 3,788 | 1,230 | **32.5%** | 23.3% | 5.44 / 70.0 | 6.99 / 124.1 | 14.79 / 15.99 | 2 / 1 |
| **Point32** | `B_head_w1` | 2,270 | 0 | 0.0% | 100.0% | 0.00 / 0.0 | 0.00 / 0.0 | 0.00 / 1.53 | 1 / 1 |
| **Point32** | `C_head_w2` | 2,707 | 930 | **35.2%** | 22.3% | 7.43 / 70.5 | 9.28 / 139.9 | 27.34 / 30.07 | 2 / 1 |
| **AsyncC64** | `B_head_w1` | 1,714 | 0 | 0.0% | 100.0% | 0.00 / 0.0 | 0.00 / 0.0 | 0.00 / 3.54 | 1 / 1 |
| **AsyncC64** | `C_head_w2` | 2,019 | 881 | **44.0%** | 24.3% | 11.80 / 147.0 | 12.94 / 179.4 | 37.12 / 41.61 | 2 / 1 |

**Tier 1 Takeaway**: The `W=2, Fsync=1` pipeline is actively overlapping in production-shaped runs: `32.5%–44.0%` of durability cycles overlap their FRONTIER write with the previous cycle's Fsync (`max_unretired_cycles = 2`, `max_inflight_fsyncs = 1`), reducing `window_full_pct` from `100%` to `22.3%–24.3%`.

---

## 3. Tier 2: Hardware Parallelism (`u3c1b-diag-18`, Kernel `tracefs`)

| Workload | Arm | NVMe Combined QD (`tw_mean`) | SSD Idle (`qd0_pct`) | `io_uring` DATA QD (`tw_mean`) | Post-Fsync Ready Tickets | Post-Fsync In-flight DATA | Empty Queue on Fsync CQE |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Point16** | `B_head_w1` | 1.132 | 42.49% | 1.752 | 3.83 | 2.37 | 3.5% |
| **Point16** | `C_head_w2` | 1.133 | 43.33% | 1.732 | 4.39 | 1.93 | 8.5% |
| **Point32** | `B_head_w1` | 1.399 | 41.82% | 2.290 | 6.77 | 2.67 | 3.0% |
| **Point32** | `C_head_w2` | 1.321 | 46.63% | 2.235 | 7.42 | 2.49 | 4.2% |
| **AsyncC64** | `B_head_w1` | 1.618 | 48.28% | 2.940 | 10.01 | 3.23 | 0.6% |
| **AsyncC64** | `C_head_w2` | 1.853 | 46.31% | 3.332 | 10.48 | 3.11 | 2.9% |

**Tier 2 Takeaway**: Hardware parallelism did **not** break out of the `1–2` NVMe QD regime (`1.13–1.85`), and SSD idle time stayed at `43%–47%`. With `Fsync Concurrency` still capped at `1`, overlapping FRONTIER alone cannot keep both RAID0 NVMe devices saturated; instead, `W=2` dispatches smaller second cycles (`cycles` increased `+18%` to `+24%`), shifting queued work into `WaitingFsyncTurn` (`fsync_turn_wait` `7.0–12.9` μs mean).

---

## 4. Tier 3: Unprofiled Performance (`u3c1b-perf-90`, Trace OFF)

5 counterbalanced repetitions across 6 workloads (`Point1`, `Point8`, `Point16`, `Point32`, `AsyncC64`: 100,000 1 KiB puts; `Batch16`: 500,000 1 KiB puts with `--wal-batch-size 16`). All 90 runs verified `durability_cycle_trace = null`. Values below are medians across the 5 reps.

| Workload | Arm | TP (ops/s) | P50 (μs) | P95 (μs) | P99 (μs) | P99.9 (μs) | CPU/put (μs) | Ops/Fsync | Fsyncs |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Point1** | `A_base_w1` | 7,955.8 | 116.0 | 147.1 | 478.7 | 930.0 | 56.04 | 1.00 | 100,000 |
| **Point1** | `B_head_w1` | 7,999.9 | 115.9 | 136.2 | 484.4 | 835.2 | 56.20 | 1.00 | 100,000 |
| **Point1** | `C_head_w2` | 7,942.8 | 116.4 | 149.4 | 487.3 | 924.6 | 56.70 | 1.00 | 100,000 |
| **Point8** | `A_base_w1` | 37,860.2 | 174.7 | 395.9 | 777.4 | 1,012.1 | 35.87 | 4.46 | 22,438 |
| **Point8** | `B_head_w1` | 38,308.3 | 174.5 | 384.7 | 767.4 | 869.3 | 36.45 | 4.54 | 22,012 |
| **Point8** | `C_head_w2` | 37,340.7 | 180.2 | 400.4 | 729.6 | 894.1 | 38.33 | 4.21 | 23,766 |
| **Point16** | `A_base_w1` | 61,322.2 | 213.6 | 681.6 | 862.6 | 1,017.7 | 43.48 | 6.50 | 15,378 |
| **Point16** | `B_head_w1` | 61,626.6 | 212.0 | 670.9 | 860.9 | 1,048.0 | 43.22 | 6.54 | 15,299 |
| **Point16** | `C_head_w2` | 57,495.0 | 222.7 | 669.7 | 871.0 | 1,510.7 | 46.05 | 5.35 | 18,702 |
| **Point32** | `A_base_w1` | 73,699.1 | 356.3 | 978.2 | 1,202.8 | 1,563.6 | 58.72 | 8.51 | 11,746 |
| **Point32** | `B_head_w1` | 73,518.1 | 357.8 | 988.0 | 1,241.8 | 1,655.3 | 58.77 | 8.56 | 11,684 |
| **Point32** | `C_head_w2` | 72,351.0 | 364.9 | 973.3 | 1,212.9 | 1,634.2 | 59.74 | 7.32 | 13,669 |
| **AsyncC64** | `A_base_w1` | 76,610.0 | 695.7 | 1,534.7 | 1,699.0 | 1,944.7 | 55.99 | 11.57 | 8,640 |
| **AsyncC64** | `B_head_w1` | 76,528.5 | 700.8 | 1,535.0 | 1,736.2 | 2,435.2 | 56.56 | 11.60 | 8,619 |
| **AsyncC64** | `C_head_w2` | 75,292.8 | 728.6 | 1,554.6 | 1,733.3 | 2,271.8 | 56.63 | 9.69 | 10,317 |
| **Batch16** | `A_base_w1` | 453,145.4 | 526.1 | 883.8 | 1,096.4 | 1,614.1 | 6.72 | 110.38 | 4,530 |
| **Batch16** | `B_head_w1` | 454,721.5 | 526.4 | 889.7 | 1,104.1 | 1,664.8 | 6.68 | 110.94 | 4,507 |
| **Batch16** | `C_head_w2` | 442,122.1 | 537.3 | 921.5 | 1,147.6 | 1,349.8 | 6.85 | 91.44 | 5,468 |

### Paired Deltas: `B_head_w1` vs `A_base_w1` (`W=1` Diagnostics OFF Equivalence)

| Workload | Throughput | CPU/put | P99 | P99.9 | Ops/Fsync |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Point1** | +0.50% [-1.81%..+16.98%] | -0.04% [-23.83%..+0.56%] | -0.42% [-7.61%..+23.53%] | +6.31% [-12.84%..+20.51%] | +0.00% |
| **Point8** | +1.38% [-3.06%..+4.98%] | +0.05% [-0.14%..+3.47%] | -1.27% [-4.62%..+3.09%] | -14.28% [-34.79%..+20.45%] | +0.79% |
| **Point16** | -0.14% [-0.65%..+3.14%] | -0.03% [-0.76%..+1.27%] | +0.48% [-7.05%..+2.23%] | +1.56% [-34.97%..+6.48%] | +0.60% |
| **Point32** | +0.00% [-5.44%..+0.51%] | -0.42% [-0.83%..+1.79%] | +1.53% [-2.06%..+16.44%] | +1.21% [-3.98%..+28.81%] | +0.74% |
| **AsyncC64** | -0.20% [-0.98%..+1.38%] | +1.02% [-0.67%..+2.05%] | +0.65% [-15.22%..+7.24%] | +8.06% [-31.77%..+46.50%] | +0.26% |
| **Batch16** | -0.01% [-4.93%..+1.38%] | -1.39% [-1.98%..+0.15%] | -2.92% [-5.24%..+21.93%] | -17.96% [-31.12%..+221.06%] | +1.03% |

**`W=1` Equivalence**: `B_head_w1` matches `A_base_w1` across all 6 workloads (TP `-0.20%` to `+1.38%`, CPU/put `-1.39%` to `+1.02%`, P99 `-2.92%` to `+1.53%`), confirming that the Diagnostics OFF gating and `W=2` state-machine support add zero measurable regression at `W=1`.

### Paired Deltas: `C_head_w2` vs `B_head_w1` (Pure `W=2` Overlap Effect)

| Workload | Throughput | CPU/put | P99 | P99.9 | Ops/Fsync |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Point1** | -0.78% [-14.78%..+1.50%] | +0.49% [-0.03%..+34.22%] | +0.03% [-18.32%..+14.15%] | -9.46% [-17.70%..+23.12%] | +0.00% |
| **Point8** | -0.76% [-4.46%..+0.49%] | +5.17% [+2.46%..+8.05%] | -6.14% [-8.06%..+0.45%] | -5.10% [-12.50%..+55.20%] | -7.59% |
| **Point16** | -6.70% [-9.14%..-1.77%] | +5.65% [+4.89%..+8.00%] | +1.95% [-3.14%..+11.23%] | +12.73% [+0.61%..+44.16%] | -18.47% |
| **Point32** | -1.40% [-8.05%..+3.25%] | +1.60% [+0.49%..+2.54%] | -1.89% [-13.40%..+9.10%] | -1.28% [-16.39%..+579.25%] | -14.42% |
| **AsyncC64** | -1.74% [-3.99%..-0.19%] | +0.19% [-1.63%..+1.21%] | +4.02% [-6.10%..+16.54%] | +12.76% [-35.48%..+556.37%] | -16.41% |
| **Batch16** | -2.74% [-3.45%..+3.59%] | +2.51% [+1.49%..+4.07%] | +3.94% [-12.01%..+6.05%] | +0.10% [-66.04%..+18.70%] | -17.59% |

### Paired Deltas: `C_head_w2` vs `A_base_w1` (`W=2` vs `#693` Baseline)

| Workload | Throughput | CPU/put | P99 | P99.9 | Ops/Fsync |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Point1** | -0.35% [-1.44%..+0.31%] | +0.85% [-0.27%..+2.24%] | +0.90% [-3.07%..+5.46%] | +4.42% [-12.51%..+10.58%] | +0.00% |
| **Point8** | -2.49% [-3.15%..+4.19%] | +7.41% [+3.32%..+7.95%] | -7.34% [-10.47%..-0.82%] | -16.73% [-35.63%..+86.95%] | -6.47% |
| **Point16** | -5.45% [-9.27%..-0.12%] | +5.53% [+4.84%..+9.37%] | +3.42% [-5.23%..+11.76%] | +2.52% [-9.99%..+49.09%] | -17.98% |
| **Point32** | -2.37% [-8.05%..-0.89%] | +2.05% [+1.15%..+2.28%] | +0.84% [-3.91%..+10.76%] | +7.70% [-11.49%..+552.21%] | -13.86% |
| **AsyncC64** | -1.94% [-4.21%..+0.02%] | +1.17% [-0.59%..+1.40%] | +1.81% [-7.81%..+17.30%] | +6.19% [-5.49%..+609.27%] | -16.24% |
| **Batch16** | -2.23% [-3.46%..-1.40%] | +1.64% [+0.27%..+2.94%] | +2.96% [-1.47%..+7.29%] | -2.62% [-31.05%..+186.45%] | -17.11% |

---

## 5. Conclusions & Next Step (U3c-2)

1. **`W=1` Equivalence Confirmed**: `B_head_w1` is performance-equivalent to `#693` (`A_base_w1`) with Diagnostics OFF.
2. **FRONTIER Overlap Verified**: `W=2` (`C_head_w2`) overlaps `32.5%–44.0%` of cycles while enforcing `max_unretired_cycles = 2` and `max_inflight_fsyncs = 1`.
3. **Why `W=2, Fsync=1` Regresses Throughput (`-1.4%` to `-6.7%`)**:
   - Because `Fsync Concurrency` is still `1`, the second cycle's Fsync must wait in `WaitingFsyncTurn` (`fsync_turn_wait` `7.0–12.9` μs mean). NVMe QD stays at `1.13–1.85` with `43%–47%` idle time.
   - Starting the second cycle early splits the batch that would otherwise have coalesced during the first cycle's Fsync (`Ops/Fsync` drops `-7.6%` to `-18.5%`, increasing total Fsyncs by `+14%` to `+22%`), adding CPU/put (`+1.6%` to `+5.7%`) and reducing throughput.
4. **Implication for RFC 036 U3c-2**: Overlapping FRONTIER alone is a necessary structural step, not a standalone win. Enabling concurrent Fsync (`U3c-2`: `W = 2`, `Fsync = 2`) is the next hypothesis to evaluate; whether multiple concurrent Fsync SQEs on the same WAL file achieve effective NVMe-level parallelism—rather than serializing, coalescing, or contending in `ext4`, `jbd2`, or the block flush layer—remains to be proven experimentally.
