# RFC 030 — Adaptive V8 DATA Backend

**Status**: Implemented as an opt-in backend in builds with the `bench` feature

## Qualification decision

The [B9 final qualification](../docs/wal/benchmarks/rfc-030-v8-b9-final-qualification.md)
retained Worker as the default and Adaptive as an explicit option. B9 used
a 50 ms cooldown and a 64-Point streak. Adaptive improved Point1 and mixed
throughput, while mixed Batch P99 regressed versus Worker.
[RFC 031](031-v8-parallel-point-tail-latency.md) closed the subsequent
V8 Worker tail-latency investigation without a production change.

## Motivation

RFC 029 (`#594`) showed that eliminating the DATA worker channel, `io_uring` CQE, and `eventfd` round trip on `Point1` yields substantial gains on `c4-standard-16-lssd` (`us-central1-a`):

| Point1 metric | `dd2bd4c1` Worker | `3b0f64ad` SoloDirect | Change |
| --- | ---: | ---: | ---: |
| Throughput (Put/s) | 8,668.5 | 12,363.2 | +42.62% |
| Process CPU / Put (μs) | 52.25 | 22.57 | −56.81% |
| Context Switches / Put | 4.13 | 2.12 | −48.51% |
| P99 Latency (ms) | 0.3937 | 0.3287 | −16.51% |

At the same time, the full-latency Worker regression retest (`--latency-sample-every 1`, 5 alternating pairs per workload) confirmed that encapsulating the DATA backend behind `WalV8DataBackend` introduces zero regression on concurrent Worker workloads (`Point16`: throughput +0.54%, CPU −0.83%, P99 −0.25%; `Batch64`: throughput +0.07%, CPU −0.56%, P99 −0.38%).

However, RFC 029's `SoloDirect` mode is gated behind `#[cfg(feature = "bench")]`, bound statically at segment open, and rejects overlapping writers or Batch operations. Production workloads are dynamic: a single-writer database may burst into multi-writer concurrency or Batch writes and later return to single-writer Point traffic.

RFC 030 proposes an **Adaptive DATA Backend** that brings `SoloDirect` to production by keeping the unified V8 coordinator, admission, FRONTIER, and durability protocol while dynamically switching DATA execution between `SoloDirect` (caller-direct `O_DIRECT` `pwrite`) and `Parallel` (`IoWorker`) at runtime—without rejecting concurrent writers or Batch operations.

## Why Naive `in_flight == 1` Switching Is Unsafe

Switching per-operation based solely on `in_flight == 1` breaks V8 ordering and durability invariants:

1. **Dual ownership of `data_file` and `submission_cursor`**: `SoloDirect` writes directly via `pwrite` and advances `submission_cursor` + local completion, whereas `Parallel` submits through `IoWorkerClient` and advances via `WorkerCore` + the worker completion queue. Both paths cannot own DATA submission on the same segment concurrently.
2. **Sticky `IoWorker` cursor divergence (`WorkerError::TicketHole`)**: `WorkerCore` (`wal/parallel/worker.rs`) enforces contiguous `next_ticket` and `next_file_offset` on every submitted group (returning `WorkerError::TicketHole` or `WorkerError::InvalidWriteRange` on gaps). If a segment runs `Parallel` (tickets `0..100`), demotes to `SoloDirect` (tickets `100..200`), and later re-enters `Parallel` (ticket `200`), the sticky `IoWorker` still expects ticket `100` unless explicitly rebased.
3. **Lazy worker initialization race**: Spawning `IoWorker` outside the backend state mutex can race with `SoloLease` release; releasing `Parallel` to waiters before `IoWorker` initialization and any required cursor rebase succeed would expose waiters to an unready or misaligned worker.
4. **Mid-operation mode re-reading (`is_solo_direct()`)**: Existing submission, completion-drain, and durability-driver paths check `self.is_solo_direct()`. Under dynamic switching, an already-admitted operation or an external `Wal::sync()` caller could observe a stale or transitioned mode mid-flight.
5. **Lock-order inversion with rotation**: In RFC 029, `active_memtable_lock.read()` is acquired before `acquire_v8_solo_writer_lease()`. If a writer blocks waiting for `Solo -> Parallel` transition while holding `active_memtable_lock.read()`, it blocks `active_memtable_lock.write()` during memtable freeze/rotation.

## Execution Modes and Operation Guard

Every eligible V8 segment (opened with `O_DIRECT`, Cursor progress, and Direct FRONTIER) has a single `AdaptiveDataBackend` capable of both execution modes, with **at most one mode owning DATA submission at any instant**:

- **`Mode::SoloDirect`**: Caller issues aligned `pwrite` directly on `data_file` under an exclusive `SoloLease`, staging one local completion for `coordinator.advance_and_snapshot()`, with no `IoWorker` wakeup or channel round trip.
- **`Mode::Parallel`**: Callers submit `WalV8DataBuffer` through `IoWorkerClient<WalV8DataBuffer>` to a segment-scoped `IoWorker<WalV8DataBuffer>`.
- **Lazy, sticky `IoWorker`**: Segments start in `SoloIdle` with no `IoWorker` thread or `io_uring` ring, preserving zero startup overhead for pure `Point1` workloads. The `IoWorker` is lazily initialized on the first `SoloDirect -> Parallel` escalation and remains alive (parked) until segment close or rotation.
- **Fallback / explicit controls**: Segments without `O_DIRECT`, Cursor progress, or Direct FRONTIER remain `Worker`-only. An explicit `Worker`-only override remains available for diagnostics and A/B baselines.

### Operation-Bound Execution Guard

Execution paths must **never** re-read `is_solo_direct()` after admission. Instead, pre-admission acquisition returns an operation-bound guard carrying `(mode, generation)`:

```rust
enum WriteExecutionGuard<'a> {
    Solo(SoloLease<'a>),
    Parallel(ParallelLease<'a>),
}
```

- The guard is acquired **before** WAL admission and MVCC allocation, and is held through DATA submission, `wait_durable()`, and ticket resource retirement.
- DATA submission, completion drain, and `advance_and_snapshot_inner()` dispatch strictly on the caller's `WriteExecutionGuard` variant (and verify `generation`), never by re-polling current backend mode.
- **External `Wal::sync()` / `flush()` protocol**: Callers that advance durability without a `WriteExecutionGuard` (such as `LsmStorageInner::close()`, `try_freeze_memtable()`, or PITR boundary capture) first check whether the target ticket is already covered by `durable_ticket_end`; if so, they return immediately. Otherwise, they dispatch strictly by backend state without consuming `solo_local_completion` or entering the durability driver with an unpinned generation:

| Backend state | External `Wal::sync()` / `flush()` behavior |
| --- | --- |
| `SoloIdle` | Check target `durable_ticket_end` (or `frontier_ready_snapshot()` if already durable); never consume `solo_local_completion`. |
| `SoloActive` | Wait on backend/coordinator notification for the active `SoloDirect` owner to complete the target ticket. |
| `DrainingToParallel` | Wait for the remaining `SoloDirect` owner to exit `SoloActive` (and complete its admitted ticket) before proceeding. |
| `Parallel` | Acquire a durability guard pinned to the current `generation` and advance durability on `Parallel`. |
| `Poisoned` | Return the poison error immediately. |

## Ownership State Machine and Activation Barrier

A mutex-protected `AdaptiveBackendState` serializes mode transitions, guard acquisition, and close/poison handling:

```text
SoloIdle ──(Point acquire)──────────────────────────► SoloActive
   ▲                                                      │
   │ (Stage B: Quiescent Rebase + Hysteresis)             │ (2nd Point or Batch arrives)
   │                                                      ▼
Parallel ◄──(ParallelActivation barrier met)────── DrainingToParallel
   ▲                                                      │
   └────────────(Batch in SoloIdle + worker_ready)────────┘
```

Terminal states (`Closing`, `ClosingWriter`, `Poisoned`, `PoisonedWriter`) mirror RFC 029's fail-stop and drain guarantees.

### `ParallelActivation` Barrier

Transitioning into `Parallel` is gated by an explicit activation barrier rather than `SoloLease::drop` alone:

```rust
struct ParallelActivation {
    solo_drained: bool,
    worker_ready: bool,
    cursor_rebased: bool,
}
```

`Parallel` becomes visible to waiting writers **only** when all three conditions hold:
1. `solo_drained`: No `SoloLease` is active (immediate if `SoloIdle`, or set when the active `SoloLease` drops).
2. `worker_ready`: The segment's `IoWorker` has been spawned and initialized successfully.
3. `cursor_rebased`: On the first activation, `WorkerCore` starts with an empty cursor (`cursor_rebased = true`). On any subsequent `Parallel` activation (Stage B), `WorkerCommand::Rebase` has been acknowledged by the worker (`cursor_rebased = true`).

### Failure and Cancellation During Activation

- **Worker spawn / init failure or Rebase failure**: Transitions backend activation to failed/poisoned (if post-admission or fatal) or returns the initialization error to the initiating writer and **all** waiting writers on the condvar, rather than leaving waiters stranded forever.
- **Initiating writer cancelled before completion**: Worker initialization / rebase is driven to completion or cleanly aborted under a `worker_init` coordinator state so another waiting writer can take over or receive the error; no waiter can block indefinitely on a cancelled initiator.
- **Close during `DrainingToParallel` / init**: `begin_close` transitions state to `Closing` / `ClosingWriter`, wakes all `DrainingToParallel` waiters with a segment-closing error (before admission, allowing clean rotation retry), and drains any active `SoloLease` or `Parallel` writers before shutting down the `IoWorker`.

## Transition Protocols

### 1. Fast Path (`SoloIdle -> SoloActive -> SoloIdle`)

1. Point writer acquires `WriteExecutionGuard::Solo(SoloLease)` in `SoloIdle` (zero `IoWorker` interaction).
2. Writer executes RFC 029's `SoloDirect` path: admission, aligned encode, `pwrite`, local completion, `wait_durable()`, and `SoloLease::mark_durable()`.
3. On drop, if state is still `SoloActive`, state returns to `SoloIdle`.

### 2. Contention Escalation (`SoloDirect -> Parallel`)

Triggered when a **Batch** operation arrives (in `SoloIdle` or `SoloActive`) or a **second Point writer** arrives while `SoloActive`:

1. Contending caller transitions `SoloIdle` / `SoloActive` into `DrainingToParallel` (setting `solo_drained = false` if `SoloActive`, `true` if `SoloIdle`).
2. Outside the state mutex (under a `worker_init` guard), lazily spawn `IoWorker` if `!worker_ready`—overlapping worker startup with the active `SoloDirect` `fdatasync`. Once ready, update `worker_ready = true` under the state mutex.
3. When `SoloActive` finishes `wait_durable()` (or unwinds/poisons on error), `SoloLease::drop` sets `solo_drained = true`.
4. Whichever side satisfies the final `ParallelActivation` flag (`solo_drained && worker_ready && cursor_rebased`) transitions state to `Parallel`, increments `generation`, and broadcasts to all waiters.
5. Waiting callers wake, acquire `WriteExecutionGuard::Parallel(ParallelLease)`, and submit via `IoWorkerClient`.
6. **Stage A lock-free `Parallel` fast path**: Because Stage A is one-way (`SoloDirect -> Parallel` never demotes back to `SoloDirect`), once `Parallel` is published (via an atomic mode/generation word), subsequent `Parallel` writers acquire and release `WriteExecutionGuard::Parallel` via an atomic load/check without taking the `AdaptiveBackendState` mutex twice per write, while preserving close/poison/admission checks. Per-writer `active_writers` / hysteresis counters are deferred to Stage B.

### 3. Worker Cursor Rebase and Quiescent Demotion (`Parallel -> SoloIdle`, Stage B)

To re-enter `Parallel` after `SoloDirect` has advanced `next_ticket` and `next_file_offset`, `WorkerCommand` is extended with:

```rust
WorkerCommand::Rebase {
    next_ticket: u64,
    next_file_offset: Option<u64>,
    generation: u64,
    ack: Sender<Result<()>>,
}
```

**Rebase invariants**:
- `WorkerCommand::Rebase` may execute **only** when the worker is completely quiescent: zero queued groups, zero staged SQEs, zero outstanding SQEs, completion queue drained, and all `GroupSlots` released.
- `WorkerCore` updates `self.next_ticket` and `self.next_file_offset` (and synchronizes `WalSyncProgress` diagnostic frontier state so no spurious ticket-hole diagnostics occur).
- `Parallel` admission remains closed (`cursor_rebased = false`) until the worker sends `ack = Ok(())`.
- Outer `WalV8SubmissionState` cursor updates alone or disabling `WorkerCore`'s contiguous ticket/offset checks are explicitly disallowed.

**Hysteresis for `Parallel -> SoloIdle`**:
Demotion never triggers on a momentary `in_flight == 1`. It requires:
1. `active_writers == 0` and zero pending worker DATA tickets (`durable_ticket_end == next_ticket` and empty worker completion queue).
2. Both a minimum cooldown since the last `SoloDirect -> Parallel` escalation (e.g., 50 ms) and `N` consecutive uncontended single-writer `Parallel` Point completions (e.g., 64 ops with `max_concurrent_writers == 1` and zero Batch ops).
3. The `IoWorker` remains alive (parked) across demotion.

## Lock Order with Rotation and Admission

Waiting writers in `DrainingToParallel` **must not** hold `active_memtable_lock` (which memtable freeze / rotation requires in write mode) or any MVCC sequencer lock, and callers **must not** hold an unadmitted `WriteExecutionGuard` while blocking on `active_memtable_lock`. Guard acquisition is split into a non-blocking attempt under `active_memtable_lock.read()` and an external wait outside the lock:

```rust
loop {
    let lock = self.active_memtable_lock.read();
    let segment = self.state.load_full().memtable.clone();
    match segment.try_acquire_execution_guard(class)? {
        Acquired(guard) => {
            // Segment is pinned by `lock`; proceed with MVCC / WAL admission,
            // DATA submission, durability, and guard release.
            break;
        }
        MustWait(waiter) => {
            drop(lock);
            waiter.wait()?;
        }
    }
}
```

Core lock-order invariants:
- Only **non-blocking** guard acquisition is allowed while holding `active_memtable_lock`.
- `IoWorker` initialization and `ParallelActivation` waiting (`waiter.wait()`) always run **outside** `active_memtable_lock`.
- After waking from `waiter.wait()`, the caller reloads the current active segment under a fresh `active_memtable_lock.read()`.
- No caller may hold an unadmitted `WriteExecutionGuard` while blocking on any lock required by rotation.
- Async write paths must not block Tokio executor threads on `parking_lot::Condvar`; async callers use `tokio::sync::Notify` during `waiter.wait()` (or, in Stage A, route async writes through `Parallel` with async-safe notification).

## Phased Implementation Order

### Stage A — One-Way Escalation (`SoloDirect → Parallel`)

Stage A enables production `SoloDirect` for single-writer workloads while escalating safely to `Parallel` on any contention or Batch without requiring `WorkerCore` cursor rebase:

1. **A1**: Production `AdaptiveDataBackend` + `WriteExecutionGuard` (`SoloLease` / `ParallelLease`), removing `is_solo_direct()` post-admission checks and fixing `Wal::sync()` / `flush()` coordination.
2. **A2**: Lazy `IoWorker` initialization and `ParallelActivation` barrier (with init failure and cancellation handling).
3. **A3**: `SoloDirect → Parallel` one-way escalation (`DrainingToParallel`), plus updated lock order (`WriteExecutionGuard` before `active_memtable_lock.read()` and segment revalidation).
4. **A4**: Rotation, close, pre-admission cancellation, admitted unwind/poison, and process-level chaos/failpoint tests.
5. **A5**: GCP Stage A qualification (verifying `Point1`, `Point2`, `Point4`, `Point8`, `Point16`, `Batch64`, and contention escalation).

### Stage B — Bidirectional Switching (`Parallel → SoloDirect`)

6. **B1**: `WorkerCommand::Rebase` with strict worker quiescence checks and `WalSyncProgress` alignment.
7. **B2**: `Parallel → SoloIdle` demotion and `cursor_rebased` integration in `ParallelActivation`.
8. **B3**: Hysteresis & cooldown tuning + oscillation/burst stress tests.
9. **B4**: GCP Stage B qualification across repeated phase-change workloads.

## Acceptance Criteria

Benchmark on `c4-standard-16-lssd` (`us-central1-a`, ext4 over 2× NVMe Local SSD RAID0, fresh DB per run, `--latency-sample-every 1`):

| Workload | Metric | Target |
| --- | --- | --- |
| Steady `Point1` | Throughput | ≥12,000 Put/s, and ≤2% regression vs same-run `SoloDirect` control |
| Steady `Point1` | Process CPU / Put | ≤25 μs, and ≤2% regression vs same-run `SoloDirect` control |
| Steady `Point1` | P99 Latency | ≤5% regression vs same-run `SoloDirect` control |
| Steady `Point2`, `Point4`, `Point8`, `Point16`, `Batch64` | Throughput, CPU/Put, P99 | No regression vs same-run `Worker` control (CPU ≤ +2%, Tput ≥ −2%, P99 ≤ +5%); verify Stage A atomic `Parallel` fast path adds no global contention on `Point8`/`Point16` |
| Mixed Point/Batch & Phase-change (`Point1 → Point8 → Point1`, `Point1 → Batch64 → Point1`) | Transition & recovery | Clean escalation within 1× `fdatasync` + worker init; Stage B recovers `SoloDirect` `Point1` speed after hysteresis without `TicketHole` or thrashing |
