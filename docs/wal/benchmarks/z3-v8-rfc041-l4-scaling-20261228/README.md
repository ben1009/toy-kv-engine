# RFC 041 Multi-Lane V8 `L=1 / 2 / 4` Z3 Scaling Report (2026-12-28)

Clean single-NVMe scaling matrix, mutex/publication diagnostics, steady-state
SSD metrics, and `perf` sampling on `main` commit
`d1432f33b289f666669bd1f932af4a77f610d4ad` (immediately after PR #936, which
scaled the default `write-perf` PITR spool budget by lane count).

- **Matrix**: 68 runs total (`60 Release + 5 Diag + 3 Perf`), zero source patches
  (`source_patch_sha256: null`).
- **Archive**: verified off-repo (`l4-scaling-z3.tgz`, 178 KiB, SHA-256
  `a6fea59b7780df1bac99dfb7e033c29660edba01d43ab239d37390ddd1232935`).
- **Scope**: single NVMe (`/dev/nvme1n1`, `ext4 rw,noatime`) on one Z3 host. No
  RocksDB comparison and no production parameter changes.

## Executive Summary

Moving from **`L=1` → `L=2`** improves TPS by **+24.99% to +27.38%** (4/4 wins at
every concurrency). Moving further from **`L=2` → `L=4`** on a **single NVMe
SSD** **does not scale** and regresses below `L=2` at `P=4`:

- **Best `L=4` (`E`: `W=256/lane`, `P=6`) vs `L=2` (`B`: `W=256/lane`, `P=4`)**:
  - `C512`: `360.8k` vs `379.6k` TPS (`-4.96%`), P99 `2.922` vs `2.562 ms`.
  - `C1024`: `379.6k` vs `380.7k` TPS (`-0.28%`), P99 `4.673` vs `4.630 ms`.
  - `C2048`: `386.8k` vs `378.6k` TPS (`+2.16%`), P99 `9.617` vs `9.917 ms`.
- **Two clear bottlenecks explain why `L=4` plateaus on a single SSD**:
  1. **Per-lane batch fragmentation & write amplification**: Splitting a fixed
     write stream across `L` independent lanes shrinks average durable batch size
     nearly linearly (`49.2 → 24.5 → 10.2–12.1` ops/retire batch in `diag`).
     Steady-state SSD write IOPS jumps **4.8×** (`34.6k → 164.9k` at `C1024`),
     SSD write bandwidth climbs **+80%** (`878.0 → 1,577.9 MiB/s`), and
     single-NVMe busy utilization hits **96.7% (`C1024` Arm D) / 97.4% (`C512` Arm D)**
     (indicating the device is continuously busy, not proof of physical bandwidth
     saturation) while `end_WAL_B/op` rises from **`1,487` → `2,228` B/op (+49.8%)**.
  2. **Shared-lock contention**: `resource_ledger_admission` contention rises
     from **`0.09%` (`7/8,094`) → `12.47%` (`1,408/11,290`, `+12.38 pp`)**
     (`est_wait` `42.0 → 390.3 ms`), `resource_ledger_retire` rises from
     **`0.00%` (`0/162`) → `13.99%` (`143/1,022`, `+13.99 pp`)** at Arm `D`,
     and at `P=6` (`E`) shared `mvcc_sequencer` (`write_lock`) contention surges
     to **`45.39%` (`5,115/11,270`, `est_wait` `2,359.9 ms`, `wait_p99 = 65.5 µs`)**.
     Meanwhile, per-lane `v8_coordinator_state_admission` contention *drops*
     (`20.5% → 6.9%–10.7%`).

## Host, Build, and Important Caveats

| Item | Value |
| --- | --- |
| Machine | `z3-highmem-16-highlssd` (16 vCPUs, Intel Xeon Platinum 8481C @ 2.70 GHz, 131,895,672 KiB RAM) |
| Kernel / Perf | `7.0.0-1022-gcp` (`x86_64`), `perf` `7.0.14` |
| Storage | Single NVMe `/dev/nvme1n1` (`ext4 rw,noatime`, mdadm RAID0 stopped prior to format) |
| Source commit | `d1432f33b289f666669bd1f932af4a77f610d4ad` (clean, no patch) |
| `release` binary | `--locked --release --no-default-features --bin write-perf` (`sha256: 405bcaae...`, `54.62 s`) |
| `diag` binary | `--locked --release --features bench --bin write-perf` (`sha256: fe138526...`, `48.29 s`) |
| Toolchain note | `host-metadata.json` captured the default `rustc 1.101.0` before Cargo auto-installed the repo-pinned `nightly-2026-12-01` (`1.102.0-nightly`, `75a3786af 2026-11-30`) during build |
| Workload | `wal_async_point`, `--value-size 1024`, `--tokio-threads 12`, `--pitr-max-segment-bytes 1073741824` (1 GiB), `--target-sst-size 2147483648` (2 GiB), `--latency-sample-every 10`, `--timed-steady --warmup-secs 0 --measurement-secs 2` |
| Cloud lifecycle | Provisioned `2026-12-28T15:54:35Z`, destroyed cleanly after local archive verification (`2026-12-28T16:10:19Z`); all 6 `gcloud` absence checks empty |

### Caveats & Instrumentation Gaps

1. **Incremental `.seal` mismatch (`L=1` vs `L=2/4`)**: Arm `A` (`L=1`) runs with
   incremental `.seal` encoding enabled (`v8_header_flags=1`), while multi-lane
   arms `B..E` (`L=2/4`, `v8_header_flags=3`) do not yet run incremental `.seal`.
   In `diag_c1024_A` this is especially visible (`256.1k` TPS vs `301.5k` Release).
   Do not attribute the entire `B/A` speedup solely to multi-lane I/O.
2. **Shallow DWARF unwind in `perf`**: The Release build without frame pointers
   yielded shallow/truncated caller chains for `RawMutex::lock_slow` and
   `SkipList::search_position` in `perf-lock-callers.txt`. Exact per-lock
   attribution comes from `diag_summary.json` (`mutex_lock_diagnostics`).
3. **Diagnostic field gaps on multi-lane paths**:
   - `wal_commit_groups` / `wal_commit_bytes` in `counters` reported `0` for
     `B..E` (populated only for `A`). Durable batch counts in `diag` below use
     `resource_ledger_retire.acquisition_count`.
   - `mvcc_publication` lock entries and `mvcc_publication_diagnostics` returned
     `0` samples on this path across `A..E`.
   - `direct_tokio_point:` stderr line appeared only for `diag_c1024_A`.
4. **`SSD await` formula caveat**: `ssd_await_ms` in the frozen
   `run_l4_scaling_z3.py` and `runs.csv` was computed as
   `weighted_io_ms / writes_completed`, which includes all I/O types rather than
   Linux's write-specific `write_ticks / writes_completed` (`/proc/diskstats`
   field 11 / field 8, i.e., 0-based `[10]` / `[7]`; `io_ms` is `[12]` and
   `weighted_io_ms` is `[13]`). Treat the reported `Await (ms)` column as a
   mixed-I/O proxy and record `write_ticks / writes_completed` in future
   runners.
5. **NVMe utilization vs saturation**: `SSD Util` (`io_ms / dt_ms`) near
   `96.7%–97.4%` measures device busy time (≥1 in-flight I/O), not necessarily
   physical NVMe bandwidth saturation.
6. **Frozen runner exception cleanup limitation**: `run_l4_scaling_z3.py` is kept
   frozen as exact provenance for the 68 completed runs (all succeeded with
   `rc=0`). Note that on a `perf record` timeout or `diskstats` exception,
   `run_cmd_with_rusage` would not terminate/reap the child processes; future
   runner copies will wrap both subprocesses in exception-safe cleanup.

## Experiment Arms

| Arm | Lanes (`L`) | `W/Lane` | Total `W` | Global `P` | `v8_header_flags` | PITR Budget |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `A` | 1 | 512 | 512 | 4 | 1 | 5 GiB |
| `B` | 2 | 256 | 512 | 4 | 3 | 10 GiB |
| `C` | 4 | 128 | 512 | 4 | 3 | 20 GiB |
| `D` | 4 | 256 | 1024 | 4 | 3 | 20 GiB |
| `E` | 4 | 256 | 1024 | 6 | 3 | 20 GiB |

## Release Matrix Results (60 Runs, 4 Counterbalanced Rounds per Cell)

### `C512` (512 Concurrent Writers)

| Arm | Mean TPS | P50 (ms) | P99 (ms) | P99.9 (ms) | Max (ms) | CPU µs/op | Peak RSS (MiB) | Worker CPU (per lane) | Tokio CPU | SSD MiB/s | SSD IOPS | Avg QD | Await (ms) | SSD Util | End WAL (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `A` | 298,029.0 | 1.707 | 2.658 | 3.477 | 4.393 | 35.87 | 802.3 | 92.0% `[92.0]` | 832.0% | 900.5 | 47,029 | 1.54 | 0.033 | 76.0% | 873.8 |
| `B` | 379,633.9 | 1.281 | 2.562 | 3.328 | 4.679 | 30.08 | 948.2 | 172.6% `[86.5, 86.1]` | 941.2% | 1,337.9 | 114,183 | 2.55 | 0.022 | 90.8% | 1,299.0 |
| `C` | 357,227.8 | 1.369 | 2.694 | 3.571 | 4.707 | 33.53 | 894.6 | 273.5% `[69.4, 68.6, 68.2, 67.2]` | 885.4% | 1,592.2 | 170,720 | 3.79 | 0.022 | 96.5% | 1,551.1 |
| `D` | 355,978.1 | 1.381 | 2.682 | 3.441 | 4.853 | 33.62 | 892.4 | 276.8% `[69.8, 69.4, 68.9, 68.6]` | 879.6% | 1,615.5 | 176,627 | 3.92 | 0.022 | 97.4% | 1,572.3 |
| `E` | 360,818.7 | 1.350 | 2.922 | 3.499 | 4.635 | 32.89 | 905.0 | 260.5% `[66.3, 65.5, 65.0, 63.6]` | 886.4% | 1,557.0 | 159,836 | 3.54 | 0.022 | 96.2% | 1,516.4 |

### `C1024` (1,024 Concurrent Writers)

| Arm | Mean TPS | P50 (ms) | P99 (ms) | P99.9 (ms) | Max (ms) | CPU µs/op | Peak RSS (MiB) | Worker CPU (per lane) | Tokio CPU | SSD MiB/s | SSD IOPS | Avg QD | Await (ms) | SSD Util | End WAL (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `A` | 301,496.0 | 3.338 | 5.048 | 6.271 | 7.728 | 37.69 | 816.3 | 90.9% `[90.9]` | 904.2% | 878.0 | 34,585 | 1.32 | 0.038 | 70.9% | 856.3 |
| `B` | 380,726.2 | 2.595 | 4.630 | 5.944 | 7.350 | 30.15 | 955.2 | 160.8% `[80.8, 80.0]` | 962.8% | 1,256.9 | 83,977 | 1.92 | 0.023 | 83.5% | 1,225.0 |
| `C` | 370,688.7 | 2.566 | 5.361 | 6.377 | 7.862 | 32.49 | 931.3 | 246.9% `[62.1, 61.9, 61.6, 61.3]` | 922.1% | 1,431.0 | 123,989 | 2.78 | 0.022 | 92.8% | 1,397.6 |
| `D` | 361,649.8 | 2.767 | 4.164 | 4.986 | 6.004 | 33.14 | 910.2 | 269.3% `[68.0, 67.4, 67.2, 66.7]` | 889.2% | 1,577.9 | 164,895 | 3.66 | 0.022 | 96.7% | 1,538.6 |
| `E` | 379,648.9 | 2.612 | 4.673 | 5.406 | 6.147 | 31.61 | 955.7 | 259.1% `[66.3, 65.5, 64.4, 63.0]` | 902.9% | 1,576.8 | 156,734 | 3.50 | 0.022 | 95.9% | 1,537.9 |

### `C2048` (2,048 Concurrent Writers)

| Arm | Mean TPS | P50 (ms) | P99 (ms) | P99.9 (ms) | Max (ms) | CPU µs/op | Peak RSS (MiB) | Worker CPU (per lane) | Tokio CPU | SSD MiB/s | SSD IOPS | Avg QD | Await (ms) | SSD Util | End WAL (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `A` | 302,926.3 | 6.683 | 8.242 | 9.125 | 10.876 | 37.69 | 826.8 | 91.3% `[91.3]` | 908.0% | 884.9 | 35,683 | 1.35 | 0.038 | 71.3% | 864.0 |
| `B` | 378,637.6 | 5.335 | 9.917 | 10.935 | 12.783 | 30.09 | 957.5 | 155.2% `[78.0, 77.2]` | 959.7% | 1,229.2 | 76,310 | 1.77 | 0.023 | 81.3% | 1,200.3 |
| `C` | 373,882.7 | 3.833 | 15.747 | 17.359 | 19.195 | 32.21 | 947.9 | 243.3% `[61.3, 61.1, 60.7, 60.2]` | 923.3% | 1,423.0 | 120,243 | 2.72 | 0.023 | 92.7% | 1,391.3 |
| `D` | 370,807.8 | 4.706 | 11.777 | 13.014 | 14.645 | 32.20 | 939.9 | 239.6% `[60.5, 60.1, 60.1, 59.0]` | 918.6% | 1,397.0 | 115,671 | 2.61 | 0.022 | 91.7% | 1,368.1 |
| `E` | 386,825.6 | 4.969 | 9.617 | 11.076 | 12.840 | 31.05 | 979.5 | 245.7% `[64.4, 62.7, 60.5, 58.2]` | 917.1% | 1,524.9 | 136,967 | 3.08 | 0.022 | 93.8% | 1,491.4 |

### Per-Lane Balance & Write Amplification (`C1024` Release)

Per-lane WAL files are well balanced (e.g., `B`: `611.5 / 612.5 MiB`, `C`:
`348.8 / 348.8 / 349.0 / 350.0 MiB`, `D`: `386.3 / 383.0 / 382.8 / 385.5 MiB`,
`E`: `384.8 / 383.0 / 384.3 / 384.8 MiB`, plus `1.0 MiB` bootstrap `00000.wal`).
The problem is **not** lane skew — it is **per-op write amplification**:

| Arm | Mean TPS | SSD B/op | SSD IOs/op | Ops/IO | End `pitr-*.wal` B/op |
| --- | ---: | ---: | ---: | ---: | ---: |
| `A` (`L=1`) | 301,496.0 | 3,054 | 0.115 | 8.72 | 1,487 |
| `B` (`L=2`) | 380,726.2 | 3,462 | 0.221 | 4.53 | 1,685 |
| `C` (`L=4, W128, P4`) | 370,688.7 | 4,048 | 0.334 | 2.99 | 1,974 |
| `D` (`L=4, W256, P4`) | 361,649.8 | 4,575 | 0.456 | 2.19 | 2,228 |
| `E` (`L=4, W256, P6`) | 379,648.9 | 4,355 | 0.413 | 2.42 | 2,121 |

Note: `SSD B/op` uses steady-state `/proc/diskstats` `sectors_written * 512`
divided by `TPS` (includes filesystem metadata/journaling/page-aligned `O_DIRECT`
writes); `End pitr-*.wal B/op` uses final lane WAL file sizes divided by
measured `ops`.

## Paired Ratios (TPS & P99, 4 Rounds per Cell)

| Cell | Pair | Mean Ratio | Δ% | Paired Mean | TPS Wins | P99 Δ% | P99 Lower Wins |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `C512` | `B/A` | 1.2738× | +27.38% | 1.2738× | 4/4 | -3.62% | 4/4 |
| `C512` | `C/A` | 1.1986× | +19.86% | 1.1987× | 4/4 | +1.40% | 2/4 |
| `C512` | `D/A` | 1.1944× | +19.44% | 1.1945× | 4/4 | +0.89% | 2/4 |
| `C512` | `E/A` | 1.2107× | +21.07% | 1.2106× | 4/4 | +9.92% | 0/4 |
| `C512` | `C/B` | 0.9410× | -5.90% | 0.9410× | 0/4 | +5.17% | 1/4 |
| `C512` | `D/C` | 0.9965× | -0.35% | 0.9965× | 2/4 | -0.28% | 3/4 |
| `C512` | `E/D` | 1.0136× | +1.36% | 1.0136× | 4/4 | +8.97% | 0/4 |
| `C1024` | `B/A` | 1.2628× | +26.28% | 1.2635× | 4/4 | -8.15% | 4/4 |
| `C1024` | `C/A` | 1.2295× | +22.95% | 1.2301× | 4/4 | +6.36% | 0/4 |
| `C1024` | `D/A` | 1.1995× | +19.95% | 1.2001× | 4/4 | -17.44% | 4/4 |
| `C1024` | `E/A` | 1.2592× | +25.92% | 1.2598× | 4/4 | -7.33% | 4/4 |
| `C1024` | `C/B` | 0.9736× | -2.64% | 0.9736× | 0/4 | +15.81% | 0/4 |
| `C1024` | `D/C` | 0.9756× | -2.44% | 0.9756× | 0/4 | -22.27% | 4/4 |
| `C1024` | `E/D` | 1.0498× | +4.98% | 1.0499× | 4/4 | +12.23% | 0/4 |
| `C2048` | `B/A` | 1.2499× | +24.99% | 1.2503× | 4/4 | +20.40% | 0/4 |
| `C2048` | `C/A` | 1.2342× | +23.42% | 1.2347× | 4/4 | +91.22% | 0/4 |
| `C2048` | `D/A` | 1.2241× | +22.41% | 1.2244× | 4/4 | +42.98% | 0/4 |
| `C2048` | `E/A` | 1.2770× | +27.70% | 1.2772× | 4/4 | +16.99% | 0/4 |
| `C2048` | `C/B` | 0.9874× | -1.26% | 0.9875× | 0/4 | +58.79% | 0/4 |
| `C2048` | `D/C` | 0.9918× | -0.82% | 0.9918× | 2/4 | -25.20% | 4/4 |
| `C2048` | `E/D` | 1.0432× | +4.32% | 1.0432× | 4/4 | -18.36% | 4/4 |

## Diagnostic Mutex & Batch Summary (`diag_c1024_A..E`, `--features bench`)

Sampled at `mutex_lock_sample_every=64`, `mvcc_publication_sample_every=64`.
Full raw stats are in [`diag_summary.json`](diag_summary.json).

| Arm | TPS | Retire Batches | Ops / Batch | WAL B/op | `resource_ledger_adm` cont (`est_wait`) | `resource_ledger_ret` cont (`est_wait`) | `reservation_owner_adm` cont (`est_wait`) | `mvcc_sequencer` cont (`est_wait`, `p99`) | `v8_coord_state_adm` cont |
| --- | ---: | ---: | ---: | ---: | --- | --- | --- | --- | ---: |
| `A` | 256,075.5 | 10,416 | 49.2 | 1,504.1 | 0.09% (42.0 ms) | 0.00% (0.7 ms) | 12.1% (553.2 ms) | 32.98% (804.7 ms, 32.8 µs) | 20.5% |
| `B` | 353,839.1 | 28,849 | 24.5 | 1,639.5 | 3.12% (179.0 ms) | 8.22% (10.6 ms) | 15.2% (877.9 ms) | 24.90% (656.2 ms, 32.8 µs) | 15.7% |
| `C` | 337,858.8 | 55,885 | 12.1 | 1,952.8 | 6.97% (227.5 ms) | 12.63% (33.5 ms) | 12.9% (743.1 ms) | 24.50% (781.8 ms, 32.8 µs) | 10.7% |
| `D` | 334,748.0 | 65,529 | 10.2 | 2,207.5 | 10.32% (322.7 ms) | 13.99% (43.3 ms) | 9.6% (598.1 ms) | 28.83% (1,030.5 ms, 32.8 µs) | 6.9% |
| `E` | 359,885.4 | 60,577 | 11.9 | 2,086.0 | 12.47% (390.3 ms) | 13.00% (41.8 ms) | 12.8% (1,033.7 ms) | 45.39% (2,359.9 ms, 65.5 µs) | 8.0% |

## `perf` Top Self Symbols (`cpu-clock:u`, 397 Hz, `C1024`)

Full symbol tables and raw (shallow) caller entries are in
[`perf_self.json`](perf_self.json) and
[`perf_lock_callers.json`](perf_lock_callers.json).

| Symbol (`tokio-rt-worker` unless noted) | `B` (`L=2, W256, P4`) | `C` (`L=4, W128, P4`) | `E` (`L=4, W256, P6`) |
| --- | ---: | ---: | ---: |
| `_blake3_compress_in_place_avx512` | 6.60% | 6.18% | 6.20% |
| `SkipList::search_position` | 5.03% | 5.18% | 5.55% |
| `InlineOrDetach::poll` | 4.87% | 4.82% | 5.29% |
| `parking_lot::RawMutex::lock_slow` | 5.19% | 3.82% | 3.89% |
| `libc.so.6` (`0x19838d`) | 3.50% | 3.28% | 3.01% |
| `malloc` | 2.72% | 2.71% | 2.91% |
| `tokio::sync::notify::NotifiedProject::poll_notified` | 3.08% | 2.62% | 2.12% |
| `KvEngine::put_async` | 2.38% | 2.06% | 2.17% |
| `WalV8AsyncDurabilityWaiter::poll` | 1.82% | 1.45% | 1.70% |
| `LsmMvccInner::publish_commit_ts_async` | 1.80% | 1.88% | 1.40% |
| `std::sys::sync::mutex::futex::Mutex::lock_contended` | 1.80% | 1.45% | 1.31% |
| `WalV8FrameJob::finish` | 1.41% | 1.13% | 1.37% |
| `flush_durable_batch` (`wal-io-worker`) | 0.72% | 0.97% | 1.35% |

## Key Conclusions & Next Steps

1. **Single-SSD `L=4` is bounded by batch fragmentation + shared ledger/sequencer
   locks**, not by per-lane worker state or lane skew. `L=2` (`W=256, P=4`) is
   the practical sweet spot on a single NVMe SSD (`378.6k–380.7k` TPS,
   `30.1 µs/op`, `81–91%` SSD util).
2. **To unlock `L=4` scaling before moving to multi-NVMe**, first run a
   **dual-SSD control experiment** to separate single-NVMe pressure from
   shared-lock bottlenecks (`mvcc_sequencer` / `WalV7ResourceLedger`). Depending
   on the result, target:
   - **Batch coalescing / write-amplification reduction** (group more ops per
     lane flush or decouple `FRONTIER`/padding overhead from lane count).
   - **Sharded or batched `WalV7ResourceLedger` / `reservation_owner` accounting**
     to cut the `+12.38 pp` `resource_ledger_admission` contention rise
     (`0.09% → 12.47%`) and `13.99%` retire contention.
   - **Sequencer (`mvcc_sequencer`) hold time** (`1.6–1.9 s` cumulative hold
     across 2 s runs; spikes to `45.39%` contention at `P=6`).
3. **Align multi-lane `.seal` & diagnostics**: add incremental `.seal` parity
   for `L>1` and wire `wal_commit_groups` / `mvcc_publication` counters for
   multi-lane runs so future `L=1` vs `L>1` comparisons are apples-to-apples.

## Files in This Directory

- `README.md` — this report
- `runs.csv` — per-run metrics for all 68 runs
- `builds.json` — clean build SHAs, feature flags, and binary SHA-256 digests
- `host-metadata.json` — host, kernel, mount, and `perf` metadata
- `plan.json` — full 68-run schedule
- `summary.json` / `remote-exit.json` — completion and exit verification
- `diag_summary.json` — `diag_c1024_A..E` mutex, batch, WAL, and SSD diagnostics
- `perf_self.json` — top self symbols for `perf_c1024_{B,C,E}`
- `perf_lock_callers.json` — targeted lock/hot-path caller records for `perf_c1024_{B,C,E}`
- `run_l4_scaling_z3.py` — exact runner script executed on Z3
