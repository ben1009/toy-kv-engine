# RFC 035 U3b-2: In-Flight-Aware Group Commit — GCP Study (2026-12-12)

Same-host paired A/B/C evaluation of **RFC 035 U3b-2** (PR #691, commit `cd7377f7be2b0295433750c38acfb5c78a41b97b`) on GCP `c4-standard-16-lssd` (`us-central1-c`, 16 vCPUs, 2 bundled NVMe Local SSDs in RAID0 `/dev/md0`), comparing `A_short` (`Native Pinned Short`), `B_inflight_aware` (`Native Pinned InflightAware`), and `C_segment` (`V8 Segment`), all with `TOYKV_BENCH_V8_WORKER_PREPARE_OVERLAP_BUDGET=0`.

## 1. Environment & Provenance

- **Host**: GCP `c4-standard-16-lssd`, `us-central1-c`, RAID0 `/dev/md0` (`512K` chunk, ext4 `discard`) over `nvme0n1` + `nvme1n1`.
- **Binary**: `write-perf-head` built from `cd7377f7be2b0295433750c38acfb5c78a41b97b` (`--release --features bench`, SHA-256 `b2f923c2ae6d2d0542f7a37823ec3754a26909fd28631af61ba08713f1b4b34f`).
- **Common Native Pinned Configuration** (`A_short` / `B_inflight_aware`):
  - `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=0`
  - `TOYKV_WAL_V8_WORKER_DURABILITY=1`
  - `TOYKV_BENCH_V8_WORKER_DURABILITY_STATE_MODE=worker_local`
  - `TOYKV_BENCH_V8_WORKER_COALESCE=short` (`A_short`) or `inflight_aware` (`B_inflight_aware`)
  - `TOYKV_BENCH_V8_WORKER_COORDINATOR_RETRY_MODE=event_driven` (`5` μs)
  - `TOYKV_BENCH_V8_WORKER_FSYNC_MODE=io_uring`
  - `TOYKV_BENCH_IO_WORKER_CPU=0`
  - `TOYKV_BENCH_V8_WORKER_PREPARE_OVERLAP_BUDGET=0`
- **Effective Coalesce Target Policy**:
  - `write-perf` defaults to `coalesce_target_policy: point_only(8)` (`coalesce_ready_target = 8`). Under `InflightAware`, `INFLIGHT_AWARE_READY_TARGET = 12` applies only when `coalesce_policy == Disabled`; with `PointOnly(8)` active, pure point workloads (`Point*`, `AsyncC64`) use `target = 8`, whereas `Mixed` with outstanding batch tickets (`has_batch == true`) keeps `target_reached == false` and relies on the `50` μs bounded coalesce / in-flight drain rule.
- **Result Archive**: `rfc035-u3b2.tar.gz` (SHA-256 `b4e34fcee3c5902f559047d3fdc4cc1e8e86c504181e3a714ff65c7941af523e`).
- **Qualification Gate (`qual`, 2/2, Trace OFF)**: `C_segment` passed `qual-w16` at `55,839.3` ops/s (min `45,000`) and `qual-w32` at `71,226.0` ops/s (min `58,000`).

## 2. Unprofiled 90-Run Matrix (`u3b2-perf-90`, Trace OFF)

5 counterbalanced repetitions across `A_short`, `B_inflight_aware`, and `C_segment` (`Point1`, `Point8`, `Point16`, `Point32`, `AsyncC64`, `Mixed`; 100,000 1 KiB puts per run; `--compaction none --wal --pitr --pitr-format v8 --wal-io-mode parallel --latency-sample-every 10`). Values below are **medians across 5 paired reps**. `Ops/Fsync` is computed as `result.ops / sync_count`, which equals `Tickets/Fsync` on `Point*` and `AsyncC64`, whereas on `Mixed` (`--wal-batch-size 16`) `result.ops = 100,000` counts total entries rather than batched WAL tickets.

| Workload | Arm | Throughput (ops/s) | P50 (μs) | P95 (μs) | P99 (μs) | CPU/put (μs) | Ops/Fsync | Fsyncs |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Point1** | `A_short` | 8,080.3 | 113.7 | 137.7 | 559.5 | 55.09 | 1.00 | 100,000 |
| **Point1** | `B_inflight_aware` | 8,141.4 | 114.1 | 138.4 | 456.6 | 55.46 | 1.00 | 100,000 |
| **Point1** | `C_segment` | 7,075.5 | 131.8 | 193.2 | 529.6 | 77.97 | 1.00 | 100,000 |
| **Point8** | `A_short` | 38,293.7 | 172.9 | 383.5 | 760.1 | 34.98 | 4.58 | 21,825 |
| **Point8** | `B_inflight_aware` | 36,688.7 | 184.9 | 391.0 | 745.2 | 36.38 | 6.08 | 16,453 |
| **Point8** | `C_segment` | 35,989.1 | 198.2 | 366.6 | 715.8 | 45.06 | 7.70 | 12,987 |
| **Point16** | `A_short` | 60,706.2 | 210.1 | 688.0 | 914.3 | 42.73 | 6.51 | 15,372 |
| **Point16** | `B_inflight_aware` | 59,693.8 | 216.6 | 667.9 | 915.2 | 43.09 | 7.14 | 14,000 |
| **Point16** | `C_segment` | 56,092.3 | 241.0 | 589.1 | 852.4 | 51.80 | 8.54 | 11,707 |
| **Point32** | `A_short` | 72,523.8 | 357.2 | 1,032.5 | 1,387.2 | 58.14 | 8.40 | 11,901 |
| **Point32** | `B_inflight_aware` | 72,785.1 | 361.3 | 998.2 | 1,314.2 | 58.75 | 9.18 | 10,893 |
| **Point32** | `C_segment` | 69,929.1 | 398.6 | 918.5 | 1,188.4 | 68.25 | 11.37 | 8,797 |
| **AsyncC64** | `A_short` | 75,695.1 | 669.5 | 1,732.4 | 2,073.1 | 55.28 | 11.54 | 8,666 |
| **AsyncC64** | `B_inflight_aware` | 76,224.6 | 661.1 | 1,726.9 | 2,072.1 | 55.51 | 12.37 | 8,087 |
| **AsyncC64** | `C_segment` | 76,780.2 | 679.4 | 1,636.8 | 2,077.1 | 61.15 | 12.81 | 7,804 |
| **Mixed** | `A_short` | 122,498.7 | 311.6 | 593.3 | 825.6 | 12.81 | 18.95 | 5,276 |
| **Mixed** | `B_inflight_aware` | 119,910.2 | 304.4 | 566.5 | 821.1 | 12.93 | 19.92 | 5,019 |
| **Mixed** | `C_segment` | 111,453.8 | 351.5 | 529.6 | 790.0 | 15.18 | 35.61 | 2,808 |

### Paired Deltas (`B_inflight_aware` vs `A_short`)

Values below are the **median of per-repetition paired relative deltas** across `r = 1..5` (`median_r((new_r - old_r) / old_r)`), with `[min..max]` ranges shown in brackets.

| Workload | Throughput | P99 | CPU/put | Ops/Fsync | Fsyncs |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Point1** | +0.27% [-0.29%..+2.17%] | -9.59% [-18.76%..+0.51%] | +0.34% [-0.45%..+1.40%] | +0.00% | +0.00% |
| **Point8** | -4.74% [-10.07%..-2.32%] | -1.92% [-9.74%..+4.82%] | +4.09% [+3.50%..+5.18%] | +31.56% [+30.09%..+37.50%] | -23.99% [-27.27%..-23.13%] |
| **Point16** | -0.32% [-8.98%..+3.87%] | -5.74% [-15.43%..+13.49%] | +1.58% [-0.95%..+2.83%] | +9.37% [+9.25%..+10.64%] | -8.57% [-9.62%..-8.46%] |
| **Point32** | +0.26% [-7.47%..+1.44%] | -3.08% [-10.77%..+60.92%] | +0.99% [+0.36%..+1.15%] | +9.02% [+7.12%..+9.25%] | -8.27% [-8.47%..-6.64%] |
| **AsyncC64** | +0.52% [+0.41%..+1.92%] | -0.12% [-1.38%..+0.85%] | +0.47% [-0.76%..+0.61%] | +7.66% [+7.09%..+7.87%] | -7.11% [-7.29%..-6.62%] |
| **Mixed** | -0.01% [-2.66%..+3.32%] | -0.56% [-20.61%..+11.33%] | +1.12% [+0.58%..+3.50%] | +5.28% [+3.57%..+7.23%] | -5.02% [-6.74%..-3.45%] |

### Paired Deltas (`B_inflight_aware` vs `C_segment`)

| Workload | Throughput | P99 | CPU/put | Ops/Fsync | Fsyncs |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Point1** | +14.13% [+9.68%..+15.95%] | -11.51% [-32.46%..+9.54%] | -28.67% [-29.52%..-25.77%] | +0.00% | +0.00% |
| **Point8** | +1.94% [-1.73%..+10.50%] | +5.93% [-9.72%..+12.04%] | -19.07% [-19.78%..-17.98%] | -21.07% [-22.54%..-18.99%] | +26.69% [+23.44%..+29.09%] |
| **Point16** | +6.42% [+0.48%..+8.95%] | +11.32% [-2.88%..+15.74%] | -16.49% [-18.19%..-15.56%] | -16.59% [-16.77%..-15.81%] | +19.89% [+18.78%..+20.15%] |
| **Point32** | +4.04% [-2.62%..+4.10%] | +11.23% [+7.12%..+56.78%] | -13.91% [-14.34%..-13.17%] | -19.55% [-20.00%..-17.07%] | +24.31% [+20.58%..+25.01%] |
| **AsyncC64** | -0.90% [-1.90%..+0.78%] | -0.24% [-19.56%..+25.52%] | -9.98% [-10.80%..-8.47%] | -3.50% [-4.83%..-2.27%] | +3.63% [+2.32%..+5.07%] |
| **Mixed** | +7.41% [+5.25%..+11.33%] | +5.78% [-2.45%..+9.98%] | -14.77% [-17.04%..-12.15%] | -43.60% [-44.60%..-42.81%] | +77.31% [+74.85%..+80.51%] |

## 3. Diagnostic 18-Run Suite (`u3b2-diag-18`, Diagnostic Only)

> **Note**: Diagnostic runs enable `tracefs` (`io_uring` + `block` events) and `--wal-durability-cycle-trace` at 20,000 ops/run (`overrun=0`, `dropped=0` on all 18 runs, `n=3` paired reps per cell). Values below are medians across 3 reps and must not be treated as unprofiled throughput scores.

| Workload | Arm | NVMe QD (TW) | SSD Idle (`QD=0`) | DATA In-flight (TW) | Post-FSYNC Backlog (Ready / In-flight / Empty%) |
| --- | --- | ---: | ---: | ---: | --- |
| **Point16** | `A_short` | 1.178 | 37.11% | 1.672 | 3.85 / 2.30 / 3.6% |
| **Point16** | `B_inflight_aware` | 1.271 | 35.25% | 1.892 | 3.80 / 2.00 / 4.0% |
| **Point32** | `A_short` | 1.465 | 38.03% | 2.206 | 6.56 / 2.52 / 2.6% |
| **Point32** | `B_inflight_aware` | 1.367 | 40.90% | 2.174 | 6.42 / 2.57 / 2.6% |
| **AsyncC64** | `A_short` | 1.764 | 38.94% | 2.816 | 9.99 / 3.30 / 0.4% |
| **AsyncC64** | `B_inflight_aware` | 1.515 | 38.06% | 2.503 | 10.15 / 3.15 / 0.3% |

## 4. Conclusions & Next Steps

1. **Larger groups (`+5.28%` to `+31.56%` `Ops/Fsync`, `-5.02%` to `-23.99%` `Fsyncs`) did not translate to higher throughput**: `B_inflight_aware` vs `A_short` lowered `Point8` throughput (`-4.74%`, `+4.09%` `CPU/put`) and remained flat on `Point16` (`-0.32%`), `Point32` (`+0.26%`), `AsyncC64` (`+0.52%`), and `Mixed` (`-0.01%`), while median P99 improved slightly (`-0.12%` to `-9.59%`).
2. **Single-cycle group commit tuning did not raise overall NVMe queue depth**: In `u3b2-diag-18`, NVMe TW QD moved from `1.178 -> 1.271` on `Point16`, `1.465 -> 1.367` on `Point32`, and `1.764 -> 1.515` on `AsyncC64`. While `Durability Window = 1` serialization is a leading candidate bottleneck, these single-cycle scheduling results alone do not prove it is the sole bottleneck.
3. **Decision**: Keep `Short` as the `W = 1` baseline, retain `InflightAware` as an opt-in `bench`-only mode, and proceed directly to **RFC 036 (`U3c-1a` -> `U3c-1b`)** to overlap `FRONTIER` / multi-epoch durability I/O across cycles.
