# RFC 035 U3a Device Queue Depth & Pipeline Utilization (90+18+22-Run GCP Study, 2026-12-11)

> [!NOTE]
> This study establishes the post-#686 performance baseline (`v8_native_pinned` using `TOYKV_BENCH_IO_WORKER_CPU=0` vs `v8_segment`) across 90 trace-OFF runs, measures 3-layer Queue Depth and pipeline utilization (WAL, `io_uring`, NVMe devices) across 18 `tracefs` runs, and benchmarks the raw Direct I/O device ceiling with `fio` on the same `c4-standard-16-lssd` host.

## Environment and Protocol

- **Machine**: GCP `c4-standard-16-lssd` (`us-central1-c`, 16 vCPU `Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`, 1 socket / 8 cores / 2 threads per core)
- **OS / Kernel**: Ubuntu 24.04, Linux `7.0.0-1021-gcp` (`x86_64`)
- **Storage & Device Topology**:
  - 2 × 375 GiB Local NVMe SSDs (`nvme0n1` = `259,5`, `nvme1n1` = `259,6`) striped as RAID0 `/dev/md0` (`9,0`, 512 KiB chunks) formatted `ext4` (`rw,relatime,discard,stripe=256`).
  - `tracefs` block-layer accounting strictly separates underlying NVMe devices (`259,5` + `259,6`) from `/dev/md0` (`9,0`) so each physical I/O is counted once.
- **Source Commit**: `41a226afc48ccf2cbc5a66ad8f0e0d915abb2650` (`main` after PR #686)
- **Host Qualification Gate (`qual`, `v8_segment`, trace OFF)**:
  - `qual-w16`: `52,854.6 ops/s` (gate `>= 45,000`)
  - `qual-w32`: `70,048.1 ops/s` (gate `>= 58,000`)
- **Drivers**:
  - `v8_segment`: `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`
  - `v8_native_pinned` (`B_worker_pinned` baseline): `TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=0`, `TOYKV_WAL_V8_WORKER_DURABILITY=1`, `TOYKV_BENCH_V8_WORKER_DURABILITY_STATE_MODE=worker_local`, `TOYKV_BENCH_V8_WORKER_COALESCE=short`, `TOYKV_BENCH_V8_WORKER_COORDINATOR_RETRY_MODE=event_driven`, `TOYKV_BENCH_V8_WORKER_COORDINATOR_RETRY_US=5`, `TOYKV_BENCH_V8_WORKER_FSYNC_MODE=io_uring`, `TOYKV_BENCH_IO_WORKER_CPU=0`
- **Completeness & Verification**:
  - `u3a-perf-90`: `90/90` (`exit_code = 0`, trace OFF, `0` async blocking fallbacks)
  - `u3a-diag-18`: `18/18` (`exit_code = 0`, `total_overrun = 0` and `total_dropped = 0` across all 16 CPUs in every run)
  - `u3a-fio`: `22/22` (`exit_code = 0`, `bs=4k/8k/16k × iodepth=1..64` + `bs4k-qd1-fdatasync`)
  - Verified archive SHA-256: `08d1931f945649db1b347fd1d2d9dc6d54dd691d86b193a9b2d3af4eb1762bd1`

## 1. Post-#686 90-Run Performance Baseline (`u3a-perf-90`, Trace OFF)

Paired medians are computed from per-repetition ratios (`v8_native_pinned` vs `v8_segment`, 5 counterbalanced reps per workload).

| Workload | `v8_segment` TP (`ops/s`) | `v8_native_pinned` TP (`ops/s`) | Paired TP (`wins`) | `CPU/put` (`µs`, Seg → Nat) | Paired `CPU/put` | `P50` (`µs`, Seg → Nat) | Paired `P50` | `P99` (`µs`, Seg → Nat) | Paired `P99` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Point1` | `6,771.7` | **`7,545.5`** | **`+13.22%`** (`5/5`) | `79.71 → 55.99` | **`-29.35%`** | `133.7 → 116.6` | **`-12.60%`** | `562.2 → 700.4` | `+6.54%` |
| `Point8` | `32,511.2` | **`36,008.8`** | **`+10.76%`** (`5/5`) | `45.39 → 35.81` | **`-20.87%`** | `212.1 → 178.0` | **`-16.07%`** | `806.3 → 859.9` | `+4.07%` |
| `Point16` | `52,345.0` | **`52,992.5`** | **`+2.79%`** (`4/5`) | `52.17 → 43.40` | **`-16.68%`** | `257.4 → 217.4` | **`-15.84%`** | `897.7 → 1,234.8` | `+28.85%` |
| `Point32` | `68,832.3` | `68,089.3` | `+0.84%` (`4/5`) | `69.62 → 59.58` | **`-14.42%`** | `410.7 → 371.6` | **`-11.19%`** | `1,196.8 → 1,498.1` | `+25.77%` |
| `AsyncC16` | `56,750.6` | `56,138.9` | `-0.52%` (`2/5`) | `56.80 → 51.43` | **`-9.77%`** | `234.2 → 206.6` | **`-10.56%`** | `840.6 → 1,168.1` | `+36.68%` |
| `AsyncC32` | **`77,064.1`** | `75,725.9` | `-2.64%` (`0/5`) | `58.64 → 53.18` | **`-9.15%`** | `337.3 → 307.9` | **`-8.08%`** | `1,293.2 → 1,389.0` | `+7.70%` |
| `AsyncC64` | **`77,785.7`** | `75,982.1` | `-3.12%` (`0/5`) | `61.85 → 55.97` | **`-9.71%`** | `720.1 → 672.9` | **`-6.57%`** | `1,719.0 → 1,991.4` | `+15.29%` |
| `Batch16` | `388,399.2` | **`411,141.2`** | **`+9.55%`** (`4/5`) | `7.62 → 6.48` | **`-14.44%`** | `638.1 → 573.6` | **`-8.84%`** | `1,448.8 → 1,247.8` | **`-12.29%`** |
| `Mixed` | `99,680.6` | **`115,853.0`** | **`+18.03%`** (`4/5`) | `15.34 → 12.87` | **`-16.29%`** | `372.4 → 321.5` | **`-13.75%`** | `968.7 → 863.9` | **`-9.01%`** |

Key takeaways:
- `v8_native_pinned` wins **`CPU/put` (`-9.15%` to `-29.35%`) and `P50` (`-6.57%` to `-16.07%`) across all 9 workloads**, and wins throughput on `Point1` (`+13.22%`), `Point8` (`+10.76%`), `Point16` (`+2.79%`), `Batch16` (`+9.55%`, `-12.29%` P99), and `Mixed` (`+18.03%`, `-9.01%` P99).
- However, `v8_native_pinned` still trails `v8_segment` on `AsyncC32` (`-2.64%`), `AsyncC64` (`-3.12%`), and `Point16`/`Point32`/`AsyncC16` **P99 (`+25.77%` to `+36.68%`)**.

## 2. Three-Layer Queue Depth & Pipeline Utilization (`u3a-diag-18`, Median of 3 Reps)

> [!NOTE]
> The automated `u3a-diag-18` parser matched `sys_enter_fdatasync`/`sys_exit_fdatasync`, whereas Linux `7.0` `tracefs` emitted `sys_fdatasync(fd: ...)` / `sys_fdatasync -> ...` on `wal-v8-durabili`. For `v8_segment`, the three during-Fsync columns below (`DATA Comp During Fsync`, `NVMe QD During Fsync`, and `NVMe QD Outside Fsync`) are populated from a **Rep 1 `tracefs` re-parse** correlating `sys_fdatasync` entry/exit on `wal-v8-durabili` with `io_uring_complete` DATA CQEs on `wal-io-worker` and NVMe `block_rq_issue`/`complete` (`259,5` + `259,6`); Rep 2–3 raw `trace.txt.gz` were cleaned up on the VM after the initial parse. All other columns are 3-rep medians.

| Workload | Driver | Tickets / Fsync | `Prev T7 → T3` P50 / mean (`µs`) | `Wait Prev Cycle` mean (`µs`) | `T5 → T6` P50 / mean (`µs`) | `io_uring` DATA In-flight tw-mean (P95/P99/max) | DATA Comp During Fsync (total / per-Fsync / % active) | NVMe tw-QD (P95/P99/max) | NVMe `QD=0` Idle % | NVMe QD During Fsync (Idle %) | NVMe QD Outside Fsync |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Point16` | `v8_segment` | `9.10` | `66.3 / 104.6` | `0.0` | `1.3 / 35.0` | `2.51` (`11/15/16`) | `1,865` (`0.85` / `14.5%`) *(Rep 1)* | `1.84` (`7/10/17`) | `29.80%` | `1.86` (`14.86%`) *(Rep 1)* | `1.78` *(Rep 1)* |
| `Point16` | `v8_native_pinned` | `6.77` | `21.7 / 43.4` | `9.6` | `5.2 / 50.8` | `1.92` (`9/13/16`) | `2,408` (`0.81` / `11.3%`) | `1.60` (`6/10/17`) | `28.58%` | `1.76` (`6.92%`) | `1.55` |
| `Point32` | `v8_segment` | `13.10` | `83.5 / 102.3` | `0.0` | `1.9 / 50.3` | `3.57` (`16/23/32`) | `3,659` (`2.38` / `22.0%`) *(Rep 1)* | `2.46` (`10/19/31`) | `30.72%` | `3.44` (`8.75%`) *(Rep 1)* | `2.27` *(Rep 1)* |
| `Point32` | `v8_native_pinned` | `9.92` | `23.4 / 45.5` | `19.5` | `6.8 / 69.4` | `2.57` (`14/22/32`) | `4,371` (`2.21` / `16.7%`) | `2.04` (`8/17/33`) | `28.25%` | `2.50` (`5.51%`) | `1.86` |
| `AsyncC64` | `v8_segment` | `14.28` | `49.1 / 76.2` | `0.0` | `1.7 / 55.6` | `4.17` (`18/25/32`) | `3,539` (`2.51` / `22.9%`) *(Rep 1)* | `2.85` (`11/18/32`) | `26.99%` | `2.92` (`8.08%`) *(Rep 1)* | `2.76` *(Rep 1)* |
| `AsyncC64` | `v8_native_pinned` | `12.29` | `30.3 / 52.4` | `27.3` | `8.1 / 82.1` | `2.65` (`14/23/31`) | `3,488` (`2.14` / `16.3%`) | `1.93` (`8/16/31`) | `31.05%` | `2.05` (`5.88%`) | `1.90` |

Physical NVMe write characteristics (`u3a-diag-18`, `nvme_devs = {259,5, 259,6}`):
- **Write size**: `4,096 B` P50 (`10.6–12.5 KiB` mean; ~75% `<=4K`, ~10% `16K`, ~7% `8K`, ~4% `32K`, ~4% `64K+`).
- **NVMe write latency**: `24–26 µs` P50 (`53–59 µs` mean) on `v8_native_pinned` vs `32–51 µs` P50 (`67–80 µs` mean) on `v8_segment`.

## 3. Direct I/O Device Ceiling (`u3a-fio`, `ioengine=io_uring`, `direct=1`, `/dev/md0`)

| `iodepth` | `4 KiB` IOPS / BW (`MiB/s`) / `clat` mean | `8 KiB` IOPS / BW (`MiB/s`) / `clat` mean | `16 KiB` IOPS / BW (`MiB/s`) / `clat` mean |
| ---: | ---: | ---: | ---: |
| `1` | `24,296` / `94.9` / `39.1 µs` | `27,556` / `215.3` / `33.8 µs` | `28,792` / `449.9` / `32.0 µs` |
| `2` | `51,983` / `203.1` / `36.5 µs` | `51,874` / `405.3` / `36.4 µs` | `42,899` / `670.3` / `44.2 µs` |
| `4` | `101,620` / `396.9` / `37.6 µs` | `84,680` / `661.6` / `45.3 µs` | `42,915` / `670.5` / `90.9 µs` |
| `8` | `166,880` / `651.9` / `45.7 µs` | `85,322` / `666.6` / `91.3 µs` | `42,922` / `670.7` / `183.4 µs` |
| `16` | `170,814` / `667.2` / `91.5 µs` | `85,844` / `670.7` / `184.1 µs` | `42,925` / `670.7` / `369.7 µs` |
| `32` | `171,648` / `670.5` / `184.4 µs` | `85,844` / `670.6` / `370.5 µs` | `42,926` / `670.7` / `742.5 µs` |
| `64` | `171,659` / `670.5` / `370.9 µs` | `85,853` / `670.7` / `743.1 µs` | `42,927` / `670.7` / `1,487.7 µs` |
| `1 + fdatasync=1` | `15,634` / `61.1` / `33.4 µs` | — | — |

## 4. Diagnosis & U3b Architectural Conclusion

1. **The SSDs are nowhere near saturated**: The 2-NVMe RAID0 sustains **`670.7 MiB/s`** (`~171k` 4K IOPS / `~86k` 8K IOPS) and needs `QD = 4–8` (for `4K–8K` writes) to saturate. Under `Point16`, `Point32`, and `AsyncC64`, `v8_native_pinned` averages only **`NVMe tw-QD = 1.60–2.04`** and leaves the NVMe devices **idle (`QD = 0`) for `28.3%–31.1%` of total runtime**.
2. **Both drivers overlap `DATA` with `fdatasync`/`FSYNC`, yet `v8_native_pinned` runs at lower overall QD than `v8_segment`**:
   - During `io_uring` `FSYNC`, `v8_native_pinned` keeps `NVMe QD = 1.76–2.50` (`5.5–6.9%` idle) and completes **`2,408–4,371` DATA SQEs** (`0.81–2.21` per Fsync, `11.3–16.7%` active). In `v8_segment`, `wal-v8-durabili` calls synchronous `fdatasync` while `wal-io-worker` concurrently processes `DATA` on `io_uring`, yielding comparable during-Fsync overlap in Rep 1 (`1,865–3,539` DATA completions, `0.85–2.51` per Fsync, `14.5–22.9%` active, `NVMe QD = 1.86–3.44`).
   - Across the full run, `v8_native_pinned` exhibits **lower overall `io_uring` DATA in-flight (`1.92–2.65` vs `2.51–4.17`)**, **fewer `Tickets / Fsync` (`6.77–12.29` vs `9.10–14.28`)**, and **higher P99 (`+15%` to `+37%`)** on high-concurrency workloads.
3. **Interpretation & U3b Scope**:
   - Low `NVMe tw-QD` (`1.60–2.04`) and `Wait Prev Cycle` (`9.6–27.3 µs`) point to durability scheduling and batching efficiency as key contributors, though they do not by themselves prove Single Active Durability Cycle is the sole cause — closed-loop client latency, producer refill rate, `mvcc_sequencer` serialization, and `DATA` submission scheduling can also limit in-flight queue depth. U3b diagnostics will explicitly separate ready-prefix backlog at `T2` from empty queues.
   - **RFC 035 Constraint**: [RFC 035](../../rfcs/035-native-async-durability-pipeline-and-default.md) explicitly prohibits concurrent `Fsync` operations under `Direction B` (*Next-Cycle Preparation Overlap*). Accordingly, **U3b** focuses on single-`Fsync` pipelining and batching: (a) **Next-Cycle Preparation Overlap** (computing next-prefix digests, coalescing, and extent checks while `FSYNC` is in flight without issuing concurrent `FRONTIER`/`FSYNC` I/O) and (b) **Ready Prefix Merging / Group Commit Efficiency** (avoiding small `6.8–12.3`-ticket cycles when concurrent waiters are queued). Any **Multi-In-Flight Durability Protocol** allowing concurrent `FRONTIER`/`FSYNC` operations is deferred to **U3c** and would require an explicit RFC 035 amendment first.
