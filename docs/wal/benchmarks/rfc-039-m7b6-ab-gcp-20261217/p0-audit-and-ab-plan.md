# RFC 039 M7b.6 P0 Code Audit & Minimal A/B Experiment Plan (2026-12-17)

## Context

This note documents the P0 read-only code audit following the 60-run GCP A/B evaluation of RFC 039 M7b.6 (`TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=1` on commit `56fe305c`, PR #757; benchmark report in [`README.md`](README.md), merged at `586cc017` via PR #759).

All diagnostic counters cited below come from the separate `--features bench` diagnostic runs (`diag_point_c32` and `diag_async_c128`) and are diagnostic only, not unprofiled throughput scores.

---

## Three-Layer I/O Separation

To avoid conflating distinct bottlenecks in the V8 `worker` DATA path, the audit separates three layers:

1. **Layer 1 — SQE Batch Submission (`io_uring` `submit()`)**: How many SQEs the worker thread pushes into the submission queue before a single `io_uring_enter` syscall.
2. **Layer 2 — `writev` Coalescing (user-space `libc::iovec`)**: Whether the worker merges physically contiguous `Ready` 4 KiB frames into a single vectored `Writev` SQE instead of emitting one `Write` SQE per frame.
3. **Layer 3 — Kernel Block-Layer Merging (Linux block layer / NVMe)**: Whether the kernel merges adjacent 4 KiB BIOs in flight into larger NVMe device requests.

---

## P0 Code Audit Findings

| Audit Item | Layer | Code Location | Finding |
| :--- | :--- | :--- | :--- |
| `writev_max_iovecs=1` | Layer 2 (`writev`) | `kv-engine/src/wal/v8/leader.rs:1587-1614`, `:2044`; `kv-engine/src/wal/parallel/worker.rs:2057-2180` | `TOYKV_BENCH_V8_DATA_WRITEV_MAX_IOVECS` is `#[cfg(feature = "bench")]`-only and defaults to `1` (hardcoded to `1` in non-`bench` builds). Worker only builds `libc::iovec` (`Writev`) when `data_writev_max_iovecs > 1`. Both arms submit `100,000` individual 4 KiB `Write` SQEs. Note: prior RFC 038 M2d under `RWF_DSYNC` + `Batch16` showed `writev` cut DATA SQEs by ~27% for only ~1.5% throughput gain (flat from 4→8→16 iovecs), so it is worth re-testing under Native Async Point without expecting `writev` alone to solve throughput. |
| `worker_eventfd_writes` | Wakeup / Signaling | `kv-engine/src/wal/parallel/worker.rs:4221-4234`, `:3357-3371`; `kv-engine/src/wal/v8/leader.rs:10380-10381` | Two levels of wakeup coalescing already exist (`finish_submitted_credits_unlocked` signals once per `drain_ready_into_locked`, and `WorkerWake::signal` coalesces via `pending.swap(true)`). Real `eventfd` writes still rose on Arm B (`4,940 -> 6,699`, `+35.6%` at `async_c128`) while notifications fell (`85,926 -> 44,602`, `-48.1%`). **Hypothesis**: ~4× out-of-order stalls let the worker drain idle and enter `wait_for_worker_progress` (`inflight_groups_max: 118 -> 50`); `eventfd` counts and peak inflight alone do not prove idle frequency, so this must be verified via `Worker Wait Reason` (`TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1`). |
| `SQE Submission` | Layer 1 (SQE batching) | `kv-engine/src/wal/parallel/worker.rs:4429-4524` | `run_worker_loop` drains all queued `WorkerCommand::Group`s via `commands.try_recv()`, stages SQEs up to ring capacity (`stage_sqes_into`), and issues one `ring.submit()` in `flush_staged_writes()`. There is no premature per-SQE `io_uring_enter`, though bursty/stalled arrival shrinks per-submit batches. |
| `DATA Arrival` | Layer 2 + Layer 3 | `kv-engine/src/wal/v8/leader.rs:9808-9826`, `:99` | `admit_v8_point_put_batched` fans out `K` tickets via `oneshot` to `K` Tokio tasks. Any delayed head task causes successors to hit `ticket != submission.next_ticket` under `ticket_prefix` (`fallback_out_of_order_count: 14,074 -> 55,398`). Draining packs up to `MAX_GROUP_TICKETS = 8` (`v8_data_group_size_2..8` jumps `+139.3%`), yet `writev_max_iovecs=1` still emits individual 4 KiB SQEs while lower in-flight occupancy (`71.8 -> 61.4` sampled tickets, `inflight_groups_max: 118 -> 50`) weakens kernel block-layer merging (`diag_async_c128` `nvme_writes_completed: 45,438 -> 86,912`; formal non-`bench` `async_c128` 5-rep median `KiB/write: 18.48 -> 9.88 KiB`). |
| `Preparation Permit` | Pipeline Supply | `kv-engine/src/lsm_storage/native_write.rs:113-162`; `kv-engine/src/mvcc.rs:2976-3015` | `v8_native_preparation_permit` is held across credit wait, memtable lease, encoding, and sequencer wait until `on_admitted()`. In `diag_async_c128`, `native_preparation_wait_ns` is `23,265,101 ns` (`0.23 µs/op`) on Arm A (not starved) vs `9,651,947,986 ns` (`96.52 µs/op`, **415× higher**) on Arm B, where permits are pinned behind `queue_wait_us = 35.88 µs` and cap batch-sequencer concurrency at `16` (contributing to `batch_size_avg = 3.76`). |

---

## Minimal Single-Variable A/B Experiment Plan

Goal: isolate **Layer 2 (`writev`)** and **Arm B's `P=16` permit pinning** without introducing a new sequencer architecture or Hybrid execution.

### Stage 1: Complete 2×2 Factorial (24 Diagnostic Runs)

Run `A0/A1/B0/B1` across `point_c32` and `async_c128` (`3` counterbalanced reps each = `24` runs) using a single `--features bench` binary with `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1` (`tokio=8`, `W=128`, `P=16`):

| Arm | Sequencer | `writev` (`TOYKV_BENCH_V8_DATA_WRITEV_MAX_IOVECS`) | Hypothesis Tested |
| :--- | :--- | :---: | :--- |
| **A0** | Direct Mutex (`BATCH_SEQ=0`) | `1` | Matched `bench` control baseline for Direct Mutex. |
| **A1** | Direct Mutex (`BATCH_SEQ=0`) | `8` | Tests whether user-space `writev` coalescing reduces SQE count, `nvme_writes_completed`, and CPU/put on Direct Mutex. |
| **B0** | BatchSeq16 (`BATCH_SEQ=1`) | `1` | Matched `bench` control baseline for BatchSeq16. |
| **B1** | BatchSeq16 (`BATCH_SEQ=1`) | `8` | Tests whether `WriteGroup` (`2–8` frames) paired with `writev=8` eliminates Arm B's `86.9K` small-write split, isolating I/O merge loss from `oneshot`/handoff overhead. |

### Stage 2: Permit Sweep (`P=16/32/64`)

- **B2 (`P` sweep on BatchSeq16)**: `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16 / 32 / 64` (Arm B only, since Arm A shows `0.23 µs/op` prep wait). Retain diagnostic counters so we can verify whether `native_preparation_wait_ns` actually drops, `batch_size_avg` rises, and `point_c32` / `async_c128` throughput recovers.

### Next Steps

- Keep `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER` opt-in (`false` by default) and retain Issue #758 (`RotationRequired` async wait and bounded retry) as a prerequisite for any future default promotion.
- Execute Stage 1 (24-run 2×2 `A0/A1/B0/B1` with `Worker Wait Reason`) first, then decide on Stage 2 (`B2`) from the observed data.
