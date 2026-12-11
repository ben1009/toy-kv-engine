# RFC 035 U2a `io_uring` Fsync Kernel Attribution (GCP `tracefs` Study, 2026-12-11)

> [!NOTE]
> This is a **diagnostic `tracefs` kernel-attribution study** for [RFC 035](../../../rfcs/035-native-async-durability-pipeline-and-default.md) U2a on `main` (`fc6cfccd`), not an unprofiled throughput benchmark. It decomposes the `~22–29 µs` median `t5_to_t6` Fsync gap observed in [U1b](rfc-035-u1b-diagnostic-study-40-gcp-20261211.md) into kernel submission, `io-wq` dispatch, `ext4_sync_file`, CQE posting, and worker wakeup/reap.

## Environment and Trace Verification

- **Machine**: GCP `c4-standard-16-lssd` (`us-central1-c`, 16 vCPU `Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`, 1 socket / 8 cores / 2 threads per core)
- **OS / Kernel**: Ubuntu 24.04, Linux `7.0.0-1021-gcp` (`x86_64`)
- **Storage**: 2 × 375 GiB Local NVMe RAID0 (`/dev/md0`, 512 KiB chunks) formatted `ext4` (`rw,relatime,discard,stripe=256`)
- **Source Commit**: `fc6cfccd` (`main`)
- **Tracing Configuration**: Linux `tracefs` (`buffer_size_kb = 65536`, `trace_clock = mono`), `--wal-durability-cycle-trace` enabled:
  - `v8_segment` (`libc::fdatasync`): `syscalls:sys_enter_fdatasync`, `syscalls:sys_exit_fdatasync`, `ext4:ext4_sync_file_enter`, `ext4:ext4_sync_file_exit`, `block:block_rq_issue`, `block:block_rq_complete`
  - `v8_short` (`io_uring` `IORING_OP_FSYNC` with `FsyncFlags::DATASYNC`, ring configured with `.setup_coop_taskrun()` and `.setup_single_issuer()`): `io_uring:io_uring_submit_req`, `io_uring:io_uring_queue_async_work`, `io_uring:io_uring_task_add`, `io_uring:io_uring_complete`, `ext4:ext4_sync_file_enter`, `ext4:ext4_sync_file_exit`, `block:block_rq_issue`, `block:block_rq_complete`
- **Workloads**: `Point1` (`--bench wal_concurrent --threads 1 --num 5000`), `AsyncC16` (`--bench wal_async_point --threads 16 --tokio-threads 4 --num 20000`)
- **Completeness**: `4/4` runs (`exit_code = 0`), `total_overrun = 0` and `total_dropped = 0` across all 16 CPUs in every run; verified local archive SHA-256 `d7d053c04dce9dac6e13d82d518b378aa4098b01763e0b3c9905e0876f8be37d`

## Summary: Why `io_uring` `FSYNC` Takes ~28–29 µs P50 vs ~1.5 µs for `fdatasync`

1. **`ext4_sync_file` has the same `1.0 µs` P50 on both drivers, while tail latencies differ**: The filesystem `fdatasync` execution (`ext4_sync_file_enter → ext4_sync_file_exit`) has `p50 = 1.0 µs` on both `v8_segment` and `v8_short` in `Point1` and `AsyncC16` (and `mean = 24.12 µs` vs `26.73 µs` in `AsyncC16`, with `P99 = 334.0 µs` vs `132.0 µs` in `Point1` and `216.0 µs` vs `278.0 µs` in `AsyncC16`).
2. **100.00% `io-wq` punt & cross-CPU dispatch (`10–15 µs` P50)**: Every single `IORING_OP_FSYNC` SQE (`5,000/5,000` in `Point1`, `2,663/2,663` in `AsyncC16`) is immediately punted to `io-wq` (`io_uring_queue_async_work`) and executed on an `io-wq` worker thread on a **different CPU** (`same_cpu = 1/5,000` in `Point1`, `2/2,663` in `AsyncC16`). `queue_async_work → ext4_sync_file_enter` takes **`15.0 µs` P50 (`13.37 µs` mean)** in `Point1` and **`10.0 µs` P50 (`10.22 µs` mean)** in `AsyncC16`.
3. **Userspace-vs-kernel timing gap (`13.5–15.1 µs` P50; exact attribution pending verification)**: Comparing userspace `t5_to_t6` against kernel `io_uring_submit_req → io_uring_complete` shows **`+13.45 µs` P50 (`+13.57 µs` mean)** in `Point1` and **`+15.08 µs` P50 (`+11.70 µs` mean)** in `AsyncC16` between `io_uring_complete` (posted on the `io-wq` worker's CPU) and the worker reaping the CQE under `.setup_coop_taskrun()` + `.setup_single_issuer()` (compared to `+0.49 µs` P50 / `+0.29 µs` mean for `sys_fdatasync` return to userspace).

## Stage-by-Stage Kernel Attribution (µs)

### `Point1` (`--num 5000`, 5,000 Durability Cycles)

| Stage / Boundary | `v8_segment` (`mean / p50 / p95 / p99 / max`) | `v8_short` (`mean / p50 / p95 / p99 / max`) |
| --- | ---: | ---: |
| `io-wq` punt rate (`same_cpu`) | N/A | `5,000 / 5,000 (100.00%)` (`1 / 5,000`) |
| `submit_req → queue_async_work` / `sys_enter → ext4_enter` | `0.20 / 0.00 / 1.00 / 1.00 / 2.00` | `0.18 / 0.00 / 1.00 / 1.00 / 3.00` |
| `queue_async_work → ext4_sync_file_enter` (`io-wq` dispatch) | — | **`13.37 / 15.00 / 16.00 / 19.00 / 156.00`** |
| `ext4_sync_file_enter → ext4_sync_file_exit` (FS execution) | `6.01 / 1.00 / 2.00 / 132.00 / 514.00` | `8.35 / 1.00 / 2.00 / 334.00 / 852.00` |
| `ext4_sync_file_exit → complete` / `sys_exit` | `0.12 / 0.00 / 1.00 / 1.00 / 6.00` | `0.31 / 0.00 / 1.00 / 1.00 / 6.00` |
| **Total Kernel** (`sys_fdatasync` / `submit_req → complete`) | `6.33 / 1.00 / 2.00 / 132.00 / 515.00` | `22.21 / 16.00 / 18.00 / 357.00 / 872.00` |
| **Userspace `t5_to_t6`** (Submit → Reap) | `6.62 / 1.49 / 2.64 / 133.00 / 515.88` | `35.78 / 29.45 / 36.88 / 370.78 / 1,022.90` |
| **Userspace-vs-Kernel Timing Gap** (`t5_to_t6 - Kernel`) | `+0.29` mean (`+0.49` P50) | **`+13.57` mean (`+13.45` P50)** |

### `AsyncC16` (`--num 20000`, 2,280 / 2,663 Durability Cycles)

| Stage / Boundary | `v8_segment` (`mean / p50 / p95 / p99 / max`) | `v8_short` (`mean / p50 / p95 / p99 / max`) |
| --- | ---: | ---: |
| `io-wq` punt rate (`same_cpu`) | N/A | `2,663 / 2,663 (100.00%)` (`2 / 2,663`) |
| `submit_req → queue_async_work` / `sys_enter → ext4_enter` | `0.26 / 0.00 / 1.00 / 2.00 / 7.00` | `0.28 / 0.00 / 1.00 / 1.00 / 12.00` |
| `queue_async_work → ext4_sync_file_enter` (`io-wq` dispatch) | — | **`10.22 / 10.00 / 18.00 / 22.00 / 35.00`** |
| `ext4_sync_file_enter → ext4_sync_file_exit` (FS execution) | `26.73 / 1.00 / 138.00 / 278.00 / 528.00` | `24.12 / 1.00 / 130.00 / 216.00 / 544.00` |
| `ext4_sync_file_exit → complete` / `sys_exit` | `0.21 / 0.00 / 1.00 / 1.00 / 4.00` | `0.36 / 0.00 / 1.00 / 1.00 / 6.00` |
| **Total Kernel** (`sys_fdatasync` / `submit_req → complete`) | `27.20 / 1.00 / 139.00 / 278.00 / 529.00` | `34.99 / 13.00 / 144.00 / 225.00 / 560.00` |
| **Userspace `t5_to_t6`** (Submit → Reap) | `27.67 / 1.60 / 139.82 / 279.73 / 529.91` | `46.69 / 28.08 / 156.73 / 243.65 / 577.47` |
| **Userspace-vs-Kernel Timing Gap** (`t5_to_t6 - Kernel`) | `+0.47` mean (`+0.60` P50) | **`+11.70` mean (`+15.08` P50)** |

## Implications for U2b Optimization

1. **`io-wq` dispatch (`10–15 µs` P50) is one confirmed major additional cost alongside the `13.5–15.1 µs` userspace-vs-kernel timing gap**, while filesystem `ext4_sync_file` has the same `1.0 µs` P50 in both paths (with different tail latencies).
2. **Why `setup_coop_taskrun` + `setup_single_issuer` + `IORING_OP_FSYNC` pays twice**:
   - Linux's `io_uring` `IORING_OP_FSYNC` always punts to `io-wq` (`REQ_F_FORCE_ASYNC` / blocking fsync semantics), incurring a `10–15 µs` cross-CPU `io-wq` dispatch.
   - The `io-wq` worker then completes the request on a remote CPU, with an observed `11.7–13.6 µs` mean (`13.5–15.1 µs` P50) userspace-vs-kernel timing gap between `io_uring_complete` and userspace CQE reap (exact wakeup/reap attribution pending verification).
3. **Why Linked SQE (`WRITE + FSYNC`) alone will only help at the margin unless it changes wakeup**: Linked SQE eliminates the `0.7–1.3 µs` userspace `t4_to_t5` hop, whereas eliminating the `io-wq` punt and/or cross-CPU wakeup targets `23–28 µs` per cycle.
4. **Candidate U2b directions** (to evaluate without regressing Native Async overlap or CPU/put):
   - **Ring flags / wakeup path** (e.g., removing `setup_coop_taskrun` or testing `setup_defer_taskrun` / `setup_sqpoll` / `IOSQE_ASYNC` behavior) to cut the `12–15 µs` post-complete wakeup latency.
   - **Dedicated `fdatasync` / `O_DSYNC` / `RWF_DSYNC` or `io_uring` `WRITE` with `RWF_DSYNC`** (if supported on `ext4` + `O_DIRECT` / buffered WAL without `io-wq` punt, or pipelined sync) to bypass the `10–15 µs` `io-wq` punt altogether.
