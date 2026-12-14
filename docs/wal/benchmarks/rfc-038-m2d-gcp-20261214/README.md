# RFC 038 M2d — Contiguous Ready DATA `writev + RWF_DSYNC` Coalescing (GCP, 2026-12-14)

Parent RFC: [RFC 038 — Native Async `RWF_DSYNC` WAL Durability Protocol](../../../../rfcs/038-native-async-dsync-wal.md)

## 1. Experiment Scope & Provenance

- **Commit**: `ca51aad58ea524f05d2458431c2bd75332b3aa97` (main after PR #708 squash merge)
- **Binary (`write-perf --features bench`) SHA-256**: `d0348697eec4baf0c33d748e7b2d7506a8b7dcf21a00c198426cca9377c72df7`
- **Result Archive SHA-256**: `1edbbdf21b06a9905430a88abaf8e3f734ce7ca0cb0c085dffa118dde31a4f90` (`34/34` runs `complete: true`, `failed: false`)
- **Host / Kernel**: `c4-standard-16-lssd` (16 vCPUs, Intel Xeon 6985P-C @ 2.30 GHz), `Linux rfc038-m2d-host 7.0.0-1021-gcp #23~24.04.1-Ubuntu SMP PREEMPT Wed Dec  2 17:45:10 UTC 2026 x86_64 x86_64 x86_64 GNU/Linux`
- **Storage**: 2× NVMe Local SSD RAID0 (`/dev/md127`, `ext4`, `rw,noatime,stripe=256`) at `/mnt/test-ssd`
- **WAL Config**: `TOYKV_WAL_V8_PROFILE=candidate`, `TOYKV_WAL_V8_WORKER_DURABILITY=1`, `worker_local`, `event_driven`, `short`, `TOYKV_BENCH_V8_WORKER_FSYNC_MODE=rwf_dsync`, `TOYKV_BENCH_V8_DATA_SUBMIT_ORDER=ready`, `1024` B values, `--compaction none`
- **Runs (34 total)**:
  - `m2d_batch16` (20 runs): `wal_batch_concurrent`, 16 writers, `wal_batch_size=16`, 640,000 writes (`40,000` DATA buffers), 5 counterbalanced reps across `TOYKV_BENCH_V8_DATA_WRITEV_MAX_IOVECS=1|4|8|16`.
  - `m2d_point1` (10 runs): `wal_concurrent`, 1 writer, 40,000 writes (`40,000` DATA buffers), 5 counterbalanced reps across `TOYKV_BENCH_V8_DATA_WRITEV_MAX_IOVECS=1|8`.
  - `kernel_diag` (4 runs): `wal_batch_concurrent`, 16 writers, `wal_batch_size=16`, 320,000 writes (`20,000` DATA buffers) with `trace-cmd` across `iov1|iov4|iov8|iov16` (single trace per arm; directional evidence, not unprofiled throughput scores).

All 34 runs confirmed `worker_fsync_mode=rwf_dsync`, `data_submit_order=any_ready_ticket`, and `worker_fsync_sqe_count=0`.

## 2. Batch16 Results (5-Rep Medians & Paired Comparisons)

| Arm | Max Iovecs | Throughput (ops/s) | CPU (µs/op) | P50 (µs) | P99 (µs) | P99.9 (µs) | DATA SQEs | Buf/SQE | Writev SQEs / Bufs | FRONTIERs (Put/FR) | Dev QD |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `iov1` | 1 | 338,489.91 | 7.209 | 743.4 | 999.9 | 1476.6 | 40,000 | 1.00 | 0 / 0 | 2,590 (247.1) | 1.524 |
| `iov4` | 4 | 343,338.06 | 7.085 | 728.8 | 1003.0 | 1322.9 | 29,292 | 1.37 | 8,157 / 18,866 | 2,582 (247.9) | 1.312 |
| `iov8` | 8 | 344,328.28 | 7.130 | 731.1 | 980.5 | 1505.3 | 29,206 | 1.37 | 8,091 / 18,863 | 2,572 (248.8) | 1.324 |
| `iov16` | 16 | 344,154.80 | 7.142 | 731.3 | 966.4 | 1368.4 | 29,188 | 1.37 | 8,117 / 18,974 | 2,558 (250.2) | 1.372 |

Note: `m2d-03-batch16-r0-iov8` recorded a single-run `device_qd_estimate` outlier of `23.009` (vs `1.283–1.345` across reps 1–4); this outlier must not be interpreted as improved hardware parallelism.

### Batch16 Paired Comparisons vs `iov1` (5 reps)

| Pair | Throughput Median (Range, Wins) | CPU/op Median (Range, Wins) | P99 Median (Range, Wins) | P99.9 Median (Range, Wins) | DATA SQEs Median (Range) |
| --- | --- | --- | --- | --- | --- |
| `iov4_vs_iov1` | **+1.46%** (`+0.61%` to `+4.87%`, 5/5) | -1.89% (`-3.07%` to `+0.54%`, 4/5) | -1.39% (`-38.13%` to `+6.05%`, 3/5) | +0.20% (`-91.80%` to `+83.07%`, 2/5) | **-26.77%** (`-26.95%` to `-26.53%`) |
| `iov8_vs_iov1` | **+1.45%** (`-1.18%` to `+2.12%`, 4/5) | -0.99% (`-2.41%` to `+0.22%`, 4/5) | -3.01% (`-40.08%` to `+2.97%`, 4/5) | -5.97% (`-87.27%` to `+246.50%`, 3/5) | **-26.99%** (`-27.17%` to `-26.59%`) |
| `iov16_vs_iov1` | **+1.71%** (`-1.25%` to `+5.12%`, 3/5) | -0.61% (`-1.66%` to `+0.78%`, 4/5) | -3.69% (`-15.60%` to `+0.78%`, 4/5) | +0.54% (`-92.30%` to `+47.64%`, 2/5) | **-27.03%** (`-27.34%` to `-26.94%`) |

## 3. Point1 Results (5-Rep Medians & Paired Comparison)

| Arm | Max Iovecs | Throughput (ops/s) | CPU (µs/op) | P50 (µs) | P99 (µs) | P99.9 (µs) | DATA SQEs | Buf/SQE | Writev SQEs / Bufs | Dev QD |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `iov1` | 1 | 8,108.51 | 53.578 | 113.9 | 568.0 | 1089.2 | 40,000 | 1.00 | 0 / 0 | 0.511 |
| `iov8` | 8 | 8,065.93 | 53.902 | 113.8 | 574.0 | 1275.9 | 40,000 | 1.00 | 0 / 0 | 0.501 |

Paired `iov8_vs_iov1` on `point1` (5 reps): throughput **-0.21%** (`-3.03%` to `+1.29%`, 2/5), CPU/op **+0.20%** (`-0.06%` to `+1.29%`, 2/5), P99 **+1.06%**, P99.9 **+7.69%** (`1,089.2 µs` → `1,275.9 µs`, range `-4.54%` to `+30.34%`), DATA SQEs **+0.00%**. The zero-allocation singleton fast path keeps Point1 throughput (`-0.21%`) and CPU (`+0.20%`) flat with `0` writev SQEs, while P99.9 showed a `+7.69%` median increase.

## 4. Batch16 Kernel Trace Diagnostics (320,000 Writes, 1 Trace/Arm)

| Arm | DATA SQEs | Buf/SQE | `io_uring_submit_req` | `io-wq` Worker Events | `ext4_sync_file_enter` | `jbd2_start_commit` | `WS` | `WSM` | `block_rq_issue` | `block_rq_complete` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `iov1` | 20,000 | 1.00 | 21,351 | 185 | 105 | 6,949 | 19,399 | 14,042 | 33,442 | 27,704 |
| `iov4` | 14,608 | 1.37 | 15,918 | 150 | 104 | 6,887 | 16,611 | 13,927 | 30,539 | 26,732 |
| `iov8` | 14,588 | 1.37 | 15,902 | 133 | 105 | 6,848 | 16,605 | 13,837 | 30,443 | 26,723 |
| `iov16` | 14,683 | 1.36 | 15,996 | 136 | 104 | 6,956 | 16,699 | 14,054 | 30,754 | 26,974 |

Trace completeness note: `block_rq_issue` and `block_rq_complete` differ by `12.2%–17.2%` across the 4 traces, which may reflect capture-window / ring-buffer boundary effects.

## 5. Findings & Caveats

1. **Natural contiguous coalescing plateaus at `iov4` (`1.37` buffers/SQE, ~27% fewer DATA SQEs)**:
   Raising `TOYKV_BENCH_V8_DATA_WRITEV_MAX_IOVECS` from `4` to `8` or `16` yields virtually identical coalescing (`29,292` vs `29,206` vs `29,188` DATA SQEs out of `40,000` buffers). The limiting factor is how many contiguous buffers are simultaneously `Ready` in the worker queue without waiting, not the iovec cap.
2. **`jbd2` commits remain unchanged (`~6,900`)**:
   Although coalescing reduces `io_uring_submit_req` by ~25% (`21,351` → `15,902–15,996`) and `WS` block requests by ~14% (`19,399` → `16,605–16,699`), `jbd2_start_commit` (`6,949` → `6,848–6,956`) and `WSM` metadata sync writes (`14,042` → `13,837–14,054`) do not drop meaningfully. Consequently, `batch16` throughput improves by only `+1.45%` to `+1.71%` (`338.5k` → `344.3k` ops/s), remaining ~17% below `io_uring + Fsync` (`~412k–419k` ops/s in M2b/M4a).
3. **RFC 038 route conclusion (200 total GCP runs: M1 78 + M2b/M2c 64 + M4a 24 + M2d 34)**:
   Across 200 GCP runs on `ext4` with uninitialized WAL space and current batch formation, `RWF_DSYNC` + `writev` remains opt-in/experimental and does not satisfy default-promotion criteria. The current RFC 038 `RWF_DSYNC` tuning track is closed in favor of `Async DATA Batch + Group Fsync + OOO Completion + Ordered Publication`.
4. **Artifacts**:
   - [`runs.csv`](runs.csv) — all 34 runs
   - [`comparisons.csv`](comparisons.csv) — 5-rep paired comparisons
   - [`traces.csv`](traces.csv) — 4 Batch16 `trace-cmd` summaries
