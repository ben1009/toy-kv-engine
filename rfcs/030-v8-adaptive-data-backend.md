# RFC 030 — Adaptive V8 DATA Backend

**Status**: Proposed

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

RFC 030 proposes an **Adaptive DATA Backend** that brings `SoloDirect` to production by dynamically switching between `SoloDirect` (caller-direct `O_DIRECT` `pwrite`) and `Parallel` (`IoWorker`) at runtime without rejecting concurrent writers or Batch operations.

## Why Naive `in_flight == 1` Switching Is Unsafe

Switching per-operation based solely on `in_flight == 1` breaks V8 ordering and durability invariants:

1. **Dual ownership of `data_file` and `submission_cursor`**: `SoloDirect` writes directly via `pwrite` and advances `submission_cursor` + local completion, whereas `Parallel` submits through `IoWorkerClient` and advances via the worker completion queue. Both paths cannot run concurrently on the same segment without racing on cursor order, gap registrations, and completion staging.
2. **Mid-flight arrival of a second writer**: When Writer 1 holds a `SoloDirect` lease (admitted, writing `pwrite`, or waiting in `wait_durable()`), Writer 2 cannot immediately submit to `IoWorker` until Writer 1's `SoloDirect` operation reaches a clean quiescent boundary.
3. **Worker lifecycle thrashing**: Spawning or destroying the `IoWorker` thread and `io_uring` ring on every transient contention spike would negate the CPU savings and add tail-latency spikes.
4. **Oscillation under bursty concurrency**: Demoting back to `SoloDirect` immediately when `in_flight` momentarily drops to 0 or 1 causes rapid `Solo <-> Parallel` ping-ponging under bursty traffic.

## Execution Modes and Resource Ownership

Replace the bench-only static split for eligible production V8 segments (those opened with `O_DIRECT`, Cursor progress, and Direct FRONTIER) with an adaptive backend:

- **`Mode::SoloDirect`**: Caller issues aligned `pwrite` directly on `data_file` under an exclusive `SoloLease`, staging one local completion for `coordinator.advance_and_snapshot()`, with no `IoWorker` wakeup or channel round trip.
- **`Mode::Parallel`**: Callers submit `WalV8DataBuffer` through `IoWorkerClient<WalV8DataBuffer>` to a segment-scoped `IoWorker<WalV8DataBuffer>`.
- **Lazy, sticky `IoWorker`**: Segments start in `SoloIdle` without spawning an `IoWorker` thread or `io_uring` ring, preserving zero startup overhead for pure `Point1` workloads. The `IoWorker` is lazily initialized on the first transition to `Parallel` (overlapped with draining if an active `SoloDirect` write is in flight) and remains alive (parked) until segment close or rotation, even if the mode later returns to `SoloDirect`.
- **Fallback / explicit controls**: Segments without `O_DIRECT`, Cursor progress, or Direct FRONTIER remain `Worker`-only. An explicit `Worker`-only override remains available for diagnostics and A/B baselines.

## Ownership State Machine

A single mutex-protected `AdaptiveBackendState` serializes mode transitions, writer admission gating, and close/poison handling:

```text
SoloIdle ──(Point acquire)──────────────────────────► SoloActive
   ▲                                                      │
   │ (hysteresis + quiescence)                            │ (2nd Point or Batch arrives)
   │                                                      ▼
Parallel ◄──(SoloLease drop / drain complete)──── DrainingToParallel
   ▲                                                      │
   └────────────(Batch in SoloIdle)───────────────────────┘ (direct switch)
```

Terminal states (`Closing`, `ClosingWriter`, `Poisoned`, `PoisonedWriter`) mirror RFC 029's fail-stop and drain guarantees.

### State Invariants

1. **`SoloActive`**: At most one writer holds `SoloLease`. It owns `SoloDirect` `pwrite` and local completion staging through `wait_durable()` (until `mark_durable()` or drop).
2. **`DrainingToParallel`**: No new `SoloLease` is granted. New Point and Batch writers wait (after lazily ensuring the `IoWorker` is initialized) until the active `SoloLease` releases and transitions the state to `Parallel`.
3. **`Parallel`**: Tracks `active_writers` (writers between pre-admission acquire and `wait_durable()` completion). All Point and Batch writers submit through `IoWorkerClient`.
4. **Quiescent boundary**: Every `SoloDirect <-> Parallel` transition occurs only with zero cross-mode operations in flight.

## Transition Protocols

### 1. Fast Path (`SoloIdle -> SoloActive -> SoloIdle`)

1. Point writer checks operation class (`Point`) and acquires `SoloLease` before WAL admission and MVCC allocation.
2. When uncontended (`SoloIdle`), acquisition is a single state transition with no `IoWorker` interaction.
3. Writer executes RFC 029's `SoloDirect` path: admission, aligned encode, `pwrite`, local completion, `wait_durable()`, and `SoloLease::mark_durable()`.
4. On release, if state is still `SoloActive`, state returns to `SoloIdle`.

### 2. Contention Escalation (`SoloDirect -> Parallel`)

Triggered when a **Batch** operation arrives (in `SoloIdle` or `SoloActive`) or a **second Point writer** arrives while `SoloActive`:

1. If `SoloIdle` and Batch: transition directly to `Parallel`, lazily initialize `IoWorker` if not yet spawned, and proceed.
2. If `SoloActive`:
   - Transition state to `DrainingToParallel` and increment `waiting_writers`.
   - Outside the state mutex (under a `worker_init` guard), lazily spawn `IoWorker` if not yet initialized—overlapping worker startup with the active `SoloDirect` `fdatasync`.
   - Wait on a `Condvar` (for sync callers) until state becomes `Parallel`, `Closing`, or `Poisoned`.
3. When the active `SoloDirect` owner finishes `wait_durable()` (or unwinds/poisons on error), `SoloLease::drop` transitions `DrainingToParallel -> Parallel` (or `Poisoned` if poisoned) and broadcasts to all waiters.
4. Waiting writers wake and enter `Parallel` (`active_writers += 1`), submitting via `IoWorkerClient`.

Because `SoloLease` is held through `wait_durable()`, the active `SoloDirect` write is guaranteed to have completed both `pwrite` and local completion consumption before any `Parallel` ticket is admitted.

### 3. Quiescent Demotion (`Parallel -> SoloIdle`)

To avoid oscillation, `Parallel` never demotes on a momentary `in_flight == 1`. Demotion from `Parallel` to `SoloIdle` requires **all** of:

1. `active_writers == 0` at release time.
2. Coordinator has zero pending worker DATA tickets (`durable_ticket_end == next_ticket` and worker completion queue empty).
3. **Hysteresis**: A configurable quiet threshold is satisfied—both a minimum cooldown window since the last `SoloDirect -> Parallel` escalation (e.g., 50 ms) and `N` consecutive uncontended single-writer `Parallel` Point completions (e.g., 64 consecutive ops with `max_concurrent_writers == 1` and no Batch ops).

When all conditions hold, the last `Parallel` writer transitions `Parallel -> SoloIdle` under the state mutex without stopping the `IoWorker`.

## Async, Cancellation, and Rotation Safety

- **Async callers**: Async write paths must not block Tokio executor threads on `parking_lot::Condvar`. Async callers either await an async `tokio::sync::Notify` during `DrainingToParallel` or, in the initial phase, keep `Async` writes on `Parallel` (which escalates `SoloDirect -> Parallel` without blocking the executor on a sync condvar if an async-friendly notify is used).
- **Pre-admission cancellation**: A waiter in `DrainingToParallel` that is cancelled or times out before WAL admission decrements `waiting_writers` cleanly without poisoning the segment.
- **Admitted unwind**: Dropping an admitted `SoloLease` or `Parallel` guard before `mark_durable()` runs the existing coordinator + backend poison path and wakes any `DrainingToParallel` waiters with the poison error.
- **Rotation and close**: `begin_close` transitions any non-terminal state to `Closing` / `ClosingWriter`, wakes `DrainingToParallel` waiters with a rotation/closing error (before admission, allowing clean rotation retry on the successor segment), and drains active writers before shutting down the `IoWorker` (if spawned).

## Implementation Plan

1. **Phase 1 — Production `AdaptiveDataBackend` & State Machine**: Remove `#[cfg(feature = "bench")]` from the core `SoloDirect` path, implement `AdaptiveBackendState` with `SoloIdle` / `SoloActive` / `DrainingToParallel` / `Parallel`, lazy `IoWorker` initialization, and `SoloDirect -> Parallel` escalation.
2. **Phase 2 — Hysteresis Demotion (`Parallel -> SoloIdle`)**: Add quiet-window + consecutive-uncontended-Point counters and coordinator quiescence check.
3. **Phase 3 — Correctness & Chaos Qualification**: Unit tests for `Solo -> Parallel` under active `pwrite` and `wait_durable()`, Batch escalation, `Parallel -> Solo` hysteresis, rotation during `DrainingToParallel`, poison propagation, and process-level crash/failpoint tests.
4. **Phase 4 — GCP Qualification**: Benchmark `Adaptive` vs `Worker` vs `SoloDirect` on `c4-standard-16-lssd` across steady `Point1`, steady `Point16`, steady `Batch64`, and phase-change (`Point1 -> Point8 -> Point1`, `Point1 -> Batch64 -> Point1`) workloads.

## Acceptance Criteria

| Workload | Metric | Target |
| --- | --- | --- |
| Steady `Point1` | Throughput & CPU/Put | Within ±2% of RFC 029 `SoloDirect` (≥12K Put/s, ≤25 μs CPU/Put) |
| Steady `Point16` / `Batch64` | Throughput, CPU/Put, P99 | No regression vs `Worker` (CPU ≤ +2%, Tput ≥ −2%, P99 ≤ +5%) |
| Phase-change (`Point1 → Point8 → Point1`) | Transition & recovery | No stall beyond 1× `fdatasync` + worker init; `Point1` recovers `SoloDirect` speed after hysteresis |
