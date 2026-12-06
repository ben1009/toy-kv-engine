# RFC 033 — V8 Unified Native Async WAL I/O Engine

Status: Proposed

## Motivation & Scope

RFC 032 Stage A6 qualification ([qualification report](../docs/wal/benchmarks/rfc-032-a6-qualification-gcp-20261205.md)) and the low-concurrency follow-up ([low-concurrency report](../docs/wal/benchmarks/rfc-032-a6-low-concurrency-gcp-20261205.md)) established two facts on `c4-standard-16-lssd`:

1. **High-concurrency Native Async (`a3_native_p4`) works**: at `C = 32..128` (4 Tokio worker threads), `a3_native_p4` sustains **~78,000 puts/s** (**+23.95% to +33.65%** vs `blocking_point_segment`, **+61.39% to +65.16%** vs `blocking_batch`), cuts CPU/put by **-28.14% to -33.88%** across `C = 16..128`, cuts P99 by **-49.95%** at `C = 64` and **-60.58%** at `C = 128`, and holds acquire-time active blocking slots flat at **~3.9–5.2 / 33**.
2. **Low-concurrency overhead is associated with the separate `SegmentDurabilityDriver`**: with identical `blocking_point` dispatch, enabling `SegmentDurabilityDriver` (`blocking_point_segment` vs `blocking_point_caller`) adds **-12.40%** throughput, **+25.54%** CPU/put, and **+32.79%** voluntary context switches at `C = 1` (`5,922.5 → 5,174.5 puts/s`, `88.58 → 111.80 µs/put`), and synchronous `Sync Point w=1` loses **-14.59%** throughput and **+45.98%** CPU/put (`54.07 → 78.93 µs/put`). While #628 isolates the overall cost of `SegmentDurabilityDriver`, it does not prove that 100% of that cost comes from cross-thread handoff or context switches alone.

Rather than adding Hybrid caller/segment ownership handoff, dynamic concurrency-based driver switching, or expanding A3 preparation permits (`4`), RFC 033 merges the two WAL I/O threads (`IoWorker` and `SegmentDurabilityDriver`) into a **single unified `io_uring` event loop**.

**Governing principle**: one Worker, one event loop, one durability owner — no operation waiting on I/O may block this event loop.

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
  ├─ Ready Prefix → (optional Coalescing deadline) → FRONTIER SQE (opcode::Write) → FRONTIER CQE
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
| [leader.rs](../kv-engine/src/wal/v8/leader.rs) | Replace the blocking `write_aligned_once()` / `fdatasync_once()` durability cycle (`drive_frontier_through()`) with an explicit event-driven state machine (`DurabilityPhase` + `PendingDurabilityCycle`) that prepares `FRONTIER` frames, reacts to `FRONTIER` and `Fsync` completions, and triggers durable-prefix publication. |
| [worker.rs](../kv-engine/src/wal/parallel/worker.rs) | Extend `IoWorker` / `run_worker_loop()` with tagged `user_data` SQE/CQE handling for `FRONTIER` `opcode::Write` and `opcode::Fsync` (`DATASYNC`), reserved durability submission capacity, and unified idle/shutdown checks alongside existing `DATA` operations. |
| [parallel.rs](../kv-engine/src/wal/v8/parallel.rs) | Reuse `WalV8ParallelCoordinator`, the progress ring, durable publication, and existing sync/async waiters (`WalV8AsyncDurabilityWaiter`). |

### Durability State Machine & Resource Ownership

```rust
enum DurabilityPhase {
    Idle,
    Coalescing { deadline: Instant },
    FrontierWritePending,
    FsyncPending,
    Publishing,
    Poisoned,
}

enum IoSubmissionState {
    Staged,
    Submitted,
    Completed,
}

// Illustrative structure; concrete field types match leader.rs / parallel.rs.
struct PendingDurabilityCycle {
    reservation: FrontierReservation,
    first_ticket: u64,
    ticket_end: u64,
    frontier_buffer: DirectBuf,
    frontier_digest: Digest,
    cycle_guard: WalV8FrontierCycleGuard,
}
```

- **Submission-state tracking (U1.2)**: `FrontierWritePending` and `FsyncPending` internally track `IoSubmissionState` (`Staged`, `Submitted`, `Completed`) to prevent duplicate submission after partial ring submission, premature buffer release, or miscounting outstanding I/O.
- **Full-lifecycle resource ownership**: `PendingDurabilityCycle` owns every resource required across the multi-CQE durability cycle. `WalV8FrontierCycleGuard` (`leader.rs:8331`), whose `Drop` poisons the coordinator if dropped unfinished, must remain held inside `PendingDurabilityCycle` across `FrontierWritePending`, `FsyncPending`, and `Publishing` until the cycle settles cleanly or transitions to `Poisoned`.
- **Buffer lifetime guarantee**: `frontier_buffer` is owned by `PendingDurabilityCycle` and must never be dropped, freed, or reused until its `FRONTIER` write CQE is reaped — including under `Poisoned`, close, or caller cancellation — so the kernel never reads freed or overwritten memory.

### Nonblocking Coalescing

`coalesce_progress_ring()` (`leader.rs:7200`) currently calls `wait_for_progress()` to sleep for the 100/400 µs coalescing budget. Moving that blocking wait into the Unified Worker would stall `DATA` CQE reaping and self-block coalescing. Instead:
- Preserve the existing coalescing policy and budgets, but convert the wait into `DurabilityPhase::Coalescing { deadline: Instant }`.
- While in `Coalescing`, the Unified Worker continues submitting and reaping `DATA` SQEs/CQEs using `deadline` as the ring-wait timeout, transitioning to `FrontierWritePending` once the deadline expires or the ready prefix meets the coalescing condition.

### No Self-Deadlock (Forbid Re-entrant Blocking on Worker)

`register_frontier_offset()` (`leader.rs:7416`) currently advances `DATA` submissions waiting for a physical offset, and `IoWorker` enforces `GroupSlots` permits and bounded queues. Moving blocking calls into the Unified Worker risks circular self-waits. Therefore, the Unified Worker must **never** call any blocking interface that depends on its own CQE progression to return, including:
- Re-entrant `register_frontier_offset()` / offset waits.
- `GroupSlots` / group permit acquisition.
- Bounded completion channels or progress waits (`wait_for_progress()`).
- Extent preparation operations that may perform blocking I/O.

### Unified SQE/CQE Management (`worker.rs:3080–3270`)

`run_worker_loop()` currently assumes staged queues, idle checks, and completions belong only to `DATA`. Unifying durability requires:
- **Disjoint `user_data` tagging**: `DATA`, `FRONTIER` write, `Fsync`, and eventfd/wake events use non-overlapping `user_data` tags.
- **Partial submission & short write handling**: handle partial SQE ring submissions cleanly via `IoSubmissionState`; match `write_aligned_once_with()` (`leader.rs:11947`) semantics for `FRONTIER` `opcode::Write` CQEs: full write (`WAL_V8_FRAME_LEN` bytes) succeeds, `-EINTR` retries, and any short write (`< WAL_V8_FRAME_LEN`) fails-stop (`Poisoned`) directly without resubmitting a remainder (avoiding `O_DIRECT` alignment violations).
- **Reserved durability SQE capacity**: reserve SQE submission capacity (or submit durability SQEs with priority) so heavy `DATA` traffic cannot starve `FRONTIER` or `Fsync` SQEs.
- **Alignment, offset, and inode invariants**: preserve existing `DATA` alignment and `FRONTIER` offset allocation rules, and require the `FRONTIER` file descriptor and `sync` file descriptor to reference the same WAL inode.
- **`-EINTR` retry for `Fsync` CQEs**: if an async `opcode::Fsync` (`DATASYNC`) CQE returns `-EINTR`, retry the `Fsync` SQE rather than poisoning the segment (matching existing blocking `fdatasync_once()` retry behavior); treat other errors as fatal `Poisoned`.

### Worker Idle & Shutdown Conditions

`run_worker_loop()` must **not** treat the worker as idle or block in `commands.recv()` while `DurabilityPhase` is non-`Idle` or any durability CQE is pending; otherwise the final durability waiter hangs when `DATA` is idle. Before exiting on close/shutdown, the Unified Worker must satisfy all four invariants:
1. All admitted tickets have completed durability or entered terminal failure (`Poisoned`).
2. All in-flight `DATA`, `FRONTIER`, and `Fsync` SQEs/CQEs have completed or been safely reclaimed (so no kernel reference to `DirectBuf` / `frontier_buffer` remains).
3. No `PendingDurabilityCycle` remains active (`DurabilityPhase` is `Idle` or `Poisoned`).
4. All guards/resources are settled and all pending sync/async waiters have received their final notification.

### Key Ordering Invariants

1. **DATA-before-FRONTIER**: Contiguous `DATA` CQEs must be reaped and folded into the ready prefix before submitting the covering `FRONTIER` write SQE.
2. **FRONTIER-before-Fsync**: The `FRONTIER` write CQE must complete in full (`WAL_V8_FRAME_LEN` bytes) before submitting the covering `Fsync` SQE.
3. **Fsync-before-durable**: The durable ticket prefix and waiter wakeups advance only after the `Fsync` CQE succeeds.
4. **Nonblocking overlap**: While `Coalescing`, `FrontierWritePending`, or `FsyncPending` is active, the Unified Worker continues submitting and reaping subsequent `DATA` SQEs/CQEs.
5. **Single active durability cycle per segment**: At most one `PendingDurabilityCycle` is in flight per segment at any time; newly ready `DATA` accumulated during an in-flight cycle triggers the next cycle upon returning to `Idle`.
6. **Format, recovery, and fail-stop preservation**: V8 on-disk format, recovery semantics, PITR boundaries, quota/slot retirement order, rotation/close drain, and fail-stop `Poisoned` semantics remain unchanged.

### U0–U3 Isolation Constraint

During U0–U3, do **not** modify producer dispatch (`native_write.rs`), MVCC publication (`mvcc.rs`), or coalescing policy. Isolating the worker unification from producer/publication changes ensures clean performance attribution.

## Implementation Stages

| Stage | Deliverable |
| --- | --- |
| U0 | RFC 033 design specification and fixed-cost attribution baseline |
| U1.1 | Decompose `drive_frontier_through()` into `prepare_durability_cycle()`, `write_frontier()`, `sync_frontier()`, and `publish_durability_cycle()` with `PendingDurabilityCycle` resource ownership in `leader.rs`, without changing any I/O execution behavior |
| U1.2 | Implement `FRONTIER` / `Fsync` CQE state transitions (`-EINTR` retry, short-write, `Poisoned`, close drain) and fault-injection tests |
| U2 | Integrate `FRONTIER` `Write` and `Fsync` SQE/CQE handling into `IoWorker` (`worker.rs`), removing the separate `SegmentDurabilityDriver` thread |
| U3 | End-to-end correctness tests (poison, rotation, close drain, recovery) and same-host GCP screening |
| U4 | Nonblocking preparation and admission |
| U5 | Remove `spawn_blocking` from the Point Put hot path |
| U6 | Unified Sync/Async qualification and legacy path retirement |

Current scope is **U0–U3** only.

## U3 Screening & Final Targets

Because `spawn_blocking` remains on the Point Put hot path until U4–U5, U3 screening is not expected to eliminate all low-concurrency overhead. U3 screening must use fresh same-host controls (`Caller Driver`, independent `SegmentDurabilityDriver`, and `Unified Worker`) with identical workload and producer paths.

| Metric | U3 Stage Target | Final Target (post U4–U5) |
| --- | --- | --- |
| `Sync Point1` CPU/put | ≥ 20% lower than independent `SegmentDriver` | ≤ 57 µs |
| `Sync Point1` throughput | ≤ 5% regression vs Caller Driver | ≥ 8,000 puts/s |
| `Async C1` CPU/put | ≥ 15% lower than A3 (`123.31 µs` reference) | ≤ 89 µs |
| `Async C1` throughput | No regression vs A3 (`5,497 puts/s` reference) | ≥ 5,900 puts/s |
| `Async C64` throughput | ≤ 3% regression vs A3 (`77,920 puts/s` reference) | Continue improving |
| `Async C64` CPU/put | No regression vs A3 (`69.53 µs` reference) | Continue lowering |
| `Async C64` P99 | ≤ 5% regression vs A3 | Continue lowering |
| `Batch64` (tput, CPU/put, P99) | ≤ 5% regression vs existing Worker | No material regression |

## U3.1 Durability Critical Path Attribution Plan

U3 screening ([GCP screening report](../docs/wal/benchmarks/rfc-033-u3-screening-gcp-20261206.md)) confirmed lower CPU/put (**-5.1% to -11.6%**) and fewer voluntary context switches (**-9.2% to -13.4%** on `Async C8–C64`), but showed a **-27.7% to -39.3%** throughput regression on mid/high-concurrency Point workloads (`Point w=8/16/32`, `Async C8–C64`) alongside roughly half as many syncs and doubled `puts/sync`.

To attribute that throughput loss without conflating mechanisms, U3.1 runs in three isolated diagnostic stages before U3.2 acceptance:

| Stage | Deliverable | Purpose |
| --- | --- | --- |
| **U3.1a** | `TOYKV_BENCH_V8_WORKER_COALESCE=dynamic\|off\|100us` (`#[cfg(feature = "bench")]`, default `dynamic`) | 4-arm A/B (`Segment`, `Unified Dynamic`, `Unified Off`, `Unified 100µs`) across `Point1`, `Point16`, `Point32`, and `Async C16` (5 reps × 4 = 80 runs) to isolate coalescing wait impact. |
| **U3.1b** | Worker-local / sampled critical-path stage timing (`DATA CQE → Apply`, coordinator retry, coalescing wait, extent pending, `FRONTIER` enqueue→submit / submit→CQE, `Fsync` enqueue→submit / submit→CQE, publication lock, cycle interval P50/P95/P99) | Attribute remaining per-cycle latency without adding profiling overhead to the hot path. |
| **U3.1c** | Fsync / DATA pipeline A/B (including `io_uring` `opcode::Fsync` vs synchronous `fdatasync` isolation and DATA completion overlap) | Select the targeted optimization based on U3.1a–b attribution. |
| **U3.2** | Formal 30–50 repetition paired qualification | Verify throughput recovery while preserving CPU/put gains. |

### U3.1 / U3.2 Stage Targets (vs Segment Driver Baseline)

| Metric | U3 Screening (`Unified`) | Next-Stage Target |
| --- | --- | --- |
| `Point16` throughput | 34,578 puts/s | ≥ 54,500 puts/s |
| `Point32` throughput | 48,350 puts/s | ≥ 66,500 puts/s |
| `Async C16` throughput | 34,896 puts/s | ≥ 55,500 puts/s |
| `Async C32` throughput | 52,967 puts/s | ≥ 76,700 puts/s |
| `Async C16` CPU/put | 56.04 µs | ≤ 56.04 µs |
