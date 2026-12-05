# RFC 033 — V8 Unified Native Async WAL I/O Engine

Status: Proposed

## Motivation & Scope

RFC 032 Stage A6 qualification ([qualification report](../docs/wal/benchmarks/rfc-032-a6-qualification-gcp-20261205.md)) and the low-concurrency follow-up ([low-concurrency report](../docs/wal/benchmarks/rfc-032-a6-low-concurrency-gcp-20261205.md)) established two facts on `c4-standard-16-lssd`:

1. **High-concurrency Native Async (`a3_native_p4`) works**: at `C = 32..128` (4 Tokio worker threads), `a3_native_p4` sustains **~78,000 puts/s** (**+23.95% to +33.65%** vs `blocking_point_segment`, **+61.39% to +65.16%** vs `blocking_batch`), cuts CPU/put by **-28.14% to -33.88%** across `C = 16..128`, cuts P99 by **-49.95%** at `C = 64` and **-60.58%** at `C = 128`, and holds acquire-time active blocking slots flat at **~3.9–5.2 / 33**.
2. **Low-concurrency regression comes from the two-thread WAL handoff**: with identical `blocking_point` dispatch, enabling the separate `SegmentDurabilityDriver` thread (`blocking_point_segment` vs `blocking_point_caller`) costs **-12.40%** throughput, **+25.54%** CPU/put, and **+32.79%** voluntary context switches at `C = 1` (`5,922.5 → 5,174.5 puts/s`, `88.58 → 111.80 µs/put`), and synchronous `Sync Point w=1` loses **-14.59%** throughput and **+45.98%** CPU/put (`54.07 → 78.93 µs/put`).

Rather than adding Hybrid caller/segment ownership handoff, dynamic concurrency-based driver switching, or expanding A3 preparation permits (`4`), RFC 033 merges the two WAL I/O threads (`IoWorker` and `SegmentDurabilityDriver`) into a **single unified `io_uring` event loop**.

Non-goals for this RFC (and explicitly excluded from Stages U0–U3):
- Hybrid caller/segment durability ownership handoff.
- Dynamic runtime driver switching based on concurrency.
- Increasing A3 preparation permits beyond `4`.
- Changing V8 on-disk bytes, recovery, PITR boundaries, quota retirement order, or MVCC publication/coalescing semantics.

## Architecture

### Current RFC 032 Two-Thread Model

```text
Tokio Executor / Blocking Executor
  └─ Preparation / Ordered Admission / DATA Encode
       │
       ▼
io_uring DATA Worker (worker.rs)
  └─ DATA SQE → DATA CQE → Ready Prefix
       │ (cross-thread notification / wakeup)
       ▼
Segment Durability Driver (leader.rs)
  └─ FRONTIER write_aligned_once() → fdatasync_once() → Durable Prefix → Waiter Wakeup
```

Every durability cycle requires cross-thread coordination between the `io_uring` DATA Worker and the separate `SegmentDurabilityDriver` thread, even for a single-ticket write at `C = 1` or `w = 1`.

### RFC 033 Unified WAL I/O Worker

```text
Sync / Async Producer
  └─ Preparation / Ordered Admission
       │
       ▼
Unified WAL I/O Worker (worker.rs + leader.rs + parallel.rs)
  ├─ DATA SQE → DATA CQE → Ready Prefix
  ├─ Ready Prefix → FRONTIER SQE (opcode::Write) → FRONTIER CQE
  ├─ FRONTIER CQE → Async Fsync SQE (opcode::Fsync / DATASYNC) → Fsync CQE
  └─ Fsync CQE → Durable Prefix → Waiter Wakeup (Sync Condvar / Async Future)
       │
       ▼
MemTable / MVCC Publication → ACK
```

One `io_uring` event loop owns the full WAL I/O lifecycle (`DATA`, `FRONTIER`, and `Fsync`) without cross-thread durability handoff. Crucially, `fdatasync` is **not** moved onto the worker thread as a blocking syscall (which would stall `DATA` submission and CQE reaping); instead, `FRONTIER` write and `Fsync` are asynchronous `io_uring` SQEs driven by an explicit per-segment state machine.

## Core Design (U1–U2)

### Primary Code Surface

| File | Responsibility |
| --- | --- |
| [leader.rs](../kv-engine/src/wal/v8/leader.rs) | Replace the blocking `write_aligned_once()` / `fdatasync_once()` durability cycle with an explicit event-driven state machine (`DurabilityPhase`) that prepares `FRONTIER` frames, reacts to `FRONTIER` and `Fsync` completions, and triggers durable-prefix publication. |
| [worker.rs](../kv-engine/src/wal/parallel/worker.rs) | Extend `IoWorker` / `run_worker_loop()` with tagged `user_data` SQE/CQE handling for `FRONTIER` `opcode::Write` and `opcode::Fsync` (`DATASYNC`) alongside existing `DATA` operations. |
| [parallel.rs](../kv-engine/src/wal/v8/parallel.rs) | Reuse `WalV8ParallelCoordinator`, the progress ring, durable publication, and existing sync/async waiters (`WalV8AsyncDurabilityWaiter`). |

### Durability State Machine

```rust
enum DurabilityPhase {
    Idle,
    FrontierWritePending,
    FsyncPending,
    Publishing,
    Poisoned,
}
```

### Key Invariants

1. **DATA-before-FRONTIER ordering**: A contiguous `DATA` prefix must complete (`DATA` CQE reaped and folded into the ready prefix) before submitting the `FRONTIER` write SQE that covers that prefix.
2. **FRONTIER-before-Fsync ordering**: The `FRONTIER` write CQE must complete in full (`WAL_V8_FRAME_LEN` bytes written) before submitting the covering `Fsync` SQE.
3. **Fsync-before-durable ordering**: The durable ticket prefix and waiter wakeups advance only after the `Fsync` CQE succeeds.
4. **Nonblocking overlap**: While `FrontierWritePending` or `FsyncPending` is in flight, the Unified Worker continues submitting and reaping subsequent `DATA` SQEs/CQEs without blocking.
5. **Single active durability cycle per segment**: At most one durability cycle is in flight per segment at any time. Newly ready `DATA` accumulated while a cycle is in flight triggers the next cycle upon returning to `Idle`.
6. **Format, recovery, and fail-stop preservation**: V8 on-disk format, recovery semantics, PITR boundaries, quota/slot retirement order, rotation/close drain, and fail-stop `Poisoned` semantics (waking all pending sync and async waiters with an error) remain unchanged.

### U0–U3 Isolation Constraint

During U0–U3, do **not** modify producer dispatch (`native_write.rs`), MVCC publication (`mvcc.rs`), or coalescing policy. Isolating the worker unification from producer/publication changes ensures performance attribution stays clean.

## Implementation Stages

| Stage | Deliverable |
| --- | --- |
| U0 | RFC 033 design specification and fixed-cost attribution baseline |
| U1 | `DurabilityPhase` async state machine for `FRONTIER` write and `Fsync` (`leader.rs`) |
| U2 | Integrate `FRONTIER` `Write` and `Fsync` SQE/CQE handling into `IoWorker` (`worker.rs`), eliminating the separate `SegmentDurabilityDriver` thread |
| U3 | Correctness tests (fault injection, poison, rotation, close drain, recovery) and same-host GCP screening |
| U4 | Nonblocking preparation and admission |
| U5 | Remove `spawn_blocking` from the Point Put hot path |
| U6 | Unified Sync/Async qualification and legacy path retirement |

Current scope is **U0–U3** only.

## First-Round Performance Targets (U3 Screening)

Reference baselines below come from PR #627 and PR #628 (`c4-standard-16-lssd`, 4 Tokio worker threads, 1 KiB values, 100k ops/run). Formal U3 screening must re-run fresh same-host controls alongside the unified worker candidate. Because `spawn_blocking` remains on the Point Put path until U4–U5, U3 is not expected to eliminate all low-concurrency overhead.

| Workload | Reference Value | Suggested U3 Target |
| --- | --- | --- |
| `Sync Point1` CPU/put | 54.07 µs (`sync_caller`) | ≤ 57 µs |
| `Sync Point1` throughput | 8,145 puts/s (`sync_caller`) | ≥ 8,000 puts/s |
| `Async C1` CPU/put | 123.31 µs (`a3_native_p4`) | ≤ 89 µs |
| `Async C1` throughput | 5,497 puts/s (`a3_native_p4`) | ≥ 5,900 puts/s |
| `Async C64` throughput | 77,920 puts/s (`a3_native_p4`) | ≥ 76,000 puts/s |
| `Async C64` CPU/put | 69.53 µs (`a3_native_p4`) | ≤ 70 µs |
| `Batch64` | Existing Worker | No material regression |
