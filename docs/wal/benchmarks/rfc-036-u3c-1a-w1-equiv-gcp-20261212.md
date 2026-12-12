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

## 3. Conclusions

1. **Throughput and CPU/put equivalence confirmed across all 7 workloads**: Paired median throughput deltas stayed between `-0.71%` and `+1.17%` (gate `≥ -2%`), and paired median CPU/put deltas stayed between `-1.05%` and `+0.53%` (gate `≤ +2%`). `Point1` showed no CPU overhead (`-0.48%` CPU/put, `+0.45%` throughput).
2. **P99 passed 6/7 workloads and missed by `0.16` pp on `Point1`**: `Point8`..`Mixed` all passed `≤ +5%` (`-5.69%` to `+2.39%`). `Point1` median paired P99 was `+5.16%` (`462.1 μs -> 486.0 μs`), with 2 of 5 reps faster (`-12.08%`, `-8.58%`) and 1 outlier rep (`+32.80%` in rep 4).
3. **Invariants**: `max_pending_frontiers = 1`, `window_size = 1`, and `max_active_durability_ops = 1` remain enforced throughout `U3c-1a`.
