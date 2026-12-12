# RFC 036 — Multi-In-Flight V8 WAL Durability Protocol (U3c)

Status: Closed — Evaluated, Not Promoted

## Decision (2026-12-12)

Keep W=1 and one Fsync as the default. Native Async remains the objective.
The multi-in-flight durability study is complete. No W4/W8 work, group commit
retuning or further GCP trials are planned under this RFC.

| Stage | Evidence | Decision |
| --- | --- | --- |
| [U3c-1a, #693](../docs/wal/benchmarks/rfc-036-u3c-1a-w1-equiv-gcp-20261212.md) | Broadly comparable W1 performance with a documented Point1 exception | Retain the refactor |
| [U3c-1b, #694](../docs/wal/benchmarks/rfc-036-u3c-1b-overlapping-frontier-gcp-20261212.md) | FRONTIER overlap lowered throughput | Keep W2/F1 bench-only |
| [U3c-2, #695](../docs/wal/benchmarks/rfc-036-u3c2-gcp-20261212/README.md) | Concurrent Fsync improved several P99s but lost throughput against W1/F1 across all six workloads | Keep W2/F2 bench-only |

Batch16 W1 B/A P99 rose 5.70%, exceeding the 5% threshold in three of five
pairs. The mechanism passed its submission gate. Performance criteria for
promotion remain unmet. The subsequent sections preserve the original
design and evaluation criteria. RFC 037 will study durability primitives independently.

## 1. Motivation & Empirical Evidence

RFC 035 (`U3a` and `U3b-1a`) established two critical facts about `V8 Native Async` on NVMe (`c4-standard-16-lssd`, `docs/wal/benchmarks/rfc-035-u3b-1a-bounded-progress-overlap-gcp-20261212.md`):

1. **Overlapping CPU preparation alone does not lift NVMe parallelism**:
   - In the 45-run U3b-1a paired experiment, enabling bounded worker-local progress overlap (`BUDGET=8` vs `BUDGET=0`) produced flat throughput (`Point16` `-0.82%`, `Point32` `+0.02%`, `Async C64` `+0.14%`), only minor P99 gains at high concurrency (`Point32` `-1.57%`, `Async C64` `-3.43%`), and did not increase diagnostic NVMe average queue depth (`Point16` `1.185 -> 1.140`, `Point32` `1.402 -> 1.429`, `Async C64` `1.707 -> 1.346`).
2. **Fsync completion is not starved of ready work — it is serialized by `Durability Window = 1`**:
   - U3b-0 post-`FSYNC` CQE backlog counters (`BUDGET=0`) showed that when an `FSYNC` CQE completes, the worker already has `3.88` (`Point16`), `6.68` (`Point32`), and `10.47` (`Async C64`) contiguous ready tickets and `2.32–3.27` in-flight `DATA` SQEs (`empty_queue_on_fsync_cqe_pct` is only `0.4%–3.8%`).
   - Despite abundant ready work, `V8 Native Async` currently enforces a strict single active durability cycle (`alloc.pending_frontier.is_none()`, `prefix.ticket_start == alloc.durable_ticket_end`, and `DurabilityPhase::{FrontierWritePending, FsyncPending, Publishing}`): `Cycle N+1` cannot reserve or issue its `FRONTIER` write until `Cycle N` finishes `FRONTIER -> Fsync -> Publish`.
   - Meanwhile, U3b-2 (`InflightAware` coalescing, 108-run paired GCP benchmark in `docs/wal/benchmarks/rfc-035-u3b-2-inflight-aware-coalesce-gcp-20261212.md`) proved that enlarging single-cycle group commit does not yield throughput gains: `InflightAware` vs `Short` increased `Ops/Fsync` (`+5.28%` to `+31.56%`) and reduced `Fsync` count (`-5.02%` to `-23.99%`) with slightly better median P99 (`-0.12%` to `-9.59%`), **but** left throughput flat or slightly negative (`Point1` `+0.27%`, `Point8` `-4.74%`, `Point16` `-0.32%`, `Point32` `+0.26%`, `Async C64` `+0.52%`, `Mixed` `-0.01%`), increased `CPU/put` (`+0.34%` to `+4.09%`), and did not consistently lift diagnostic NVMe TW queue depth (`Point16` `1.178 -> 1.271`, `Point32` `1.465 -> 1.367`, `Async C64` `1.764 -> 1.515`).
3. **`Native Pinned Short` is formally established as the `W = 1` baseline**:
   - Single-cycle group commit tuning is concluded. All U3c stages compare against `Native Pinned Short` (`W = 1`), targeting `FRONTIER` and `Fsync` overlap across durability epochs rather than larger coalescing windows within `W = 1`.

To widen the WAL I/O execution window without sacrificing V8's strict prefix durability and crash-recovery guarantees, **RFC 036 specifies U3c: Multiple In-Flight Durability Cycles (`Durability Window W > 1`)**.

## 2. CPU Out-of-Order Execution Model Mapping

U3c separates **independent I/O execution** from **ordered durable publication**, analogous to a CPU out-of-order pipeline:

| CPU OoO Concept | U3c WAL Durability Equivalent | Ordering / Invariant |
| --- | --- | --- |
| Issue Window | `Durability Window` (`W > 1`) | Bounded number of concurrent durability epochs (`Cycle N .. Cycle N+W-1`) |
| Reservation Station | `Ready Prefix Queue` | Contiguous `DATA`-complete ticket prefixes (`WorkerLocalDurabilityState` + physical boundary floor) |
| Execution Unit | `NVMe` (`io_uring` `DATA`, `FRONTIER`, `Fsync` SQEs) | Multiple `FRONTIER` (and optionally `Fsync`) SQEs may execute concurrently on the device |
| Reorder Buffer (ROB) | `Durability Cycle Ring` (`CycleSlot[W]`) | Tracks per-epoch state, buffers, ticket intervals, and terminal CQE status |
| In-Order Retire | `Ordered Durable Publication` | Waiters and `durable_ticket_end` advance strictly in epoch order `N, N+1, ...` |

**Core Rule**: I/O submission and device completion for `Cycle N+1` may overlap with `Cycle N`, **but** reservation order and durable publication (`durable_ticket_end`, waiter wakeups, ticket resource retirement) **must** remain strictly in-order.

## 3. Staged Architecture (`U3c-1a` -> `U3c-1b` -> `U3c-2`)

U3c is decomposed into three incremental stages so the reservation cursor, cycle ring, `FRONTIER` overlap, and concurrent `Fsync` behavior can be verified and benchmarked independently:

| Stage | Durability Window | Fsync Concurrency |
| --- | --- | --- |
| `U3c-1a` | `1` | `1` |
| `U3c-1b` | `2` | `1` |
| `U3c-2` | `>= 2` | `> 1` (conditional on `U3c-1b`) |

### 3.1 `U3c-1a`: Reservation Cursor & `DurabilityCycleRing` (`W = 1`)

- **Goal**: Introduce the multi-cycle data structures while keeping `W = 1` (zero change to concurrency) to validate reservation watermarks, interval-scoped resource accounting, and physical floor propagation before overlapping I/O.
- **Mechanism**:
  - Replace `parallel.rs:3336`'s single-cycle `alloc.pending_frontier.is_none()` and `prefix.ticket_start == alloc.durable_ticket_end` preconditions with sequential reservation from `reserved_ticket_end` (Section 4.1) and `reserved_frontier_floor` (Section 4.2).
  - Route cycle execution through `DurabilityCycleRing` (`CycleSlot` state machine) with `W = 1`.
- **Acceptance Gate**: At `W = 1`, the refactored Reservation Cursor, interval-scoped accounting, `reserved_frontier_floor`, and `DurabilityCycleRing` must maintain both **semantic equivalence** and **performance equivalence** with the prior `W = 1` `Native Pinned Short` implementation before proceeding to `U3c-1b`.

### 3.2 `U3c-1b`: `FRONTIER` I/O Overlap (`Durability Window = 2, Fsync Concurrency = 1`)

- **Goal**: Hide `FRONTIER N+1` Direct I/O write latency behind `Fsync N` while keeping `Fsync` single-in-flight (avoiding kernel/filesystem `fsync` lock contention).
- **Window Definition**: `U3c-1b` explicitly bounds the pipeline to **at most 2 unretired durability cycles (`Durability Window = 2`) with at most 1 in-flight `Fsync` (`Fsync Concurrency = 1`)**, rather than merely bounding `FRONTIER` SQE count.
- **Mechanism**:
  - Allow `Cycle N+1` to reserve `[reserved_ticket_end, new_reserved_end)`, `FRONTIER` physical offset, and `previous_frontier_offset` / `previous_frontier_digest` pointing to `Cycle N`'s reserved (not yet published) `FRONTIER` record.
  - Submit `FRONTIER N+1` `io_uring` `write` SQE immediately while `Fsync N` is in flight.
  - Hold `Cycle N+1` at `FrontierCompletedWaitingFsyncTurn` until `Cycle N` completes `Fsync N` and retires, then immediately enqueue `Fsync N+1` without waiting for a `FRONTIER` write RTT.

### 3.3 `U3c-2`: Multiple Concurrent `Fsync` Epochs (`W > 1`, Conditional)

- **Goal**: Gate on `U3c-1b` GCP results; if `Fsync` serialization remains the bottleneck, allow up to `W` concurrent `FRONTIER + Fsync` epochs (`Fsync N` and `Fsync N+1` concurrently in-flight) via `DurabilityCycleRing`.
- **CycleSlot Lifecycle**:
  1. `Free`: Slot available in `DurabilityCycleRing`.
  2. `Reserved`: Ticket interval `[ticket_start, ticket_end)`, `FRONTIER` physical offset, `prefix_digest`, and `previous_frontier_{offset,digest}` chain reserved sequentially under extent credit checks.
  3. `FrontierInflight`: `FRONTIER` `write` SQE in-flight.
  4. `FsyncInflight`: `FRONTIER` CQE succeeded; `Fsync` SQE in-flight (or waiting at `FrontierCompletedWaitingFsyncTurn` in `U3c-1b`).
  5. `CompletedWaitPredecessor`: `Fsync` CQE succeeded, waiting for all predecessors `< epoch` in the ROB to retire.
  6. `Retired`: Published to `Coordinator` (`durable_ticket_end` updated), waiters woken, `FRONTIER` buffer and interval ticket resources freed.
  7. `Poisoned`: Terminal error observed; no further publication permitted.

## 4. Reservation Watermarks, Physical Floor, & Fsync Contract

### 4.1 Reserved vs Durable Watermarks & Interval Accounting

Multi-cycle reservation must **never** advance `durable_ticket_end` prematurely. The coordinator and worker state maintain three monotonic watermarks:

```text
durable_ticket_end <= reserved_ticket_end <= ready_ticket_end
```

- `durable_ticket_end`: Tickets `< durable_ticket_end` have completed `DATA`, `FRONTIER`, and `Fsync`, and have been retired in-order.
- `reserved_ticket_end`: Tickets in `[durable_ticket_end, reserved_ticket_end)` are assigned to in-flight `CycleSlot`s (`Cycle N`, `Cycle N+1`, ...). `Cycle N+1` reserves starting at `reserved_ticket_end`, leaving `durable_ticket_end` untouched until `Cycle N` retires.
- `ready_ticket_end`: Contiguous `DATA`-complete tickets available in `Ready Prefix Queue`.

**Interval-Scoped Prefix Accounting**:
- `ValidatedReadyPrefix` resource/credit accounting currently assumes `durable_ticket_end` as the prefix start. Under `W > 1`, each `CycleSlot` owns a disjoint ticket interval `[ticket_start, ticket_end)` and retires **only** its own interval's resources and credits upon `Retired`, preventing double-retirement or double-freeing of `FRONTIER` / extent credits.

### 4.2 Physical Boundary Floor Propagation at Reservation Time

Physical boundary floor checks cannot wait until durable publication. Consider:
- `Cycle N` reserves `ticket_end = 8` with `preceding_ticket_end = 12` (because `Cycle N`'s `FRONTIER` offset follows physical `DATA` positions already allocated for tickets `8..11`).
- `Cycle N+1` starts at `ticket_start = 8` while `Cycle N` is still in-flight (`Fsync N` pending).
- Even though `Cycle N` has not retired yet, `Cycle N+1` **must** cover `preceding_ticket_end = 12` (`Cycle N+1.ticket_end >= 12`); otherwise `Cycle N+1` could emit a `FRONTIER` record that violates V8's physical boundary invariant and fails recovery validation.

Therefore, the protocol maintains two monotonic physical floors:
- `reserved_frontier_floor`: Updated immediately when `Cycle N` reserves (`reserved_frontier_floor = max(reserved_frontier_floor, cycle_n.preceding_ticket_end)`). `Cycle N+1` must satisfy `N+1.ticket_end >= reserved_frontier_floor` at reservation time.
- `durable_frontier_floor`: Updated when `Cycle N` retires (`durable_frontier_floor <= reserved_frontier_floor`).

### 4.3 Minimal Fsync Coverage Contract

`fsync` is **not** a strict write-isolation barrier: `Fsync N` may persist subsequent `DATA` or `FRONTIER N+1` writes already submitted to the kernel/device, and concurrent `Fsync` calls may be coalesced or serialized internally by the filesystem/kernel.

Accordingly, U3c relies only on the **minimal durability contract**:
1. All `DATA` frames in `[Cycle.ticket_start, Cycle.ticket_end)` have completed (`DATA` CQEs succeeded) **before** `Cycle` reserves its `FRONTIER` record.
2. `Cycle`'s `FRONTIER` `write` SQE has completed (`FRONTIER` CQE succeeded) **before** `Cycle`'s `Fsync` SQE is submitted (or ordered before it via explicit kernel completion).
3. An `Fsync` SQE submitted **after** (1) and (2) has completed (`Fsync` CQE succeeded).
4. `Cycle` retires and advances `durable_ticket_end` **strictly in epoch order** (`N` before `N+1`).

Extra data or `FRONTIER N+1` bytes flushed opportunistically by `Fsync N` are harmless and **never** permit early client acknowledgement before `Cycle N+1` satisfies (1)–(4).

## 5. Crash Recovery & Verification Requirements

Inspection of `kv-engine/src/wal/v8/recovery.rs` and `codec.rs` confirms that existing V8 recovery already validates:
- Monotonically increasing `FRONTIER` generation.
- Matching `previous_frontier_offset` and `previous_frontier_digest` chain links.
- Complete `DATA` prefix digests (`prefix_digest`).
- Physical boundary invariants (`frontier_offset` >= max physical end of covered `DATA` frames).

Consequently, keeping the V8 on-disk format unchanged is viable:
- If `FRONTIER N+1` + `Fsync N+1` hit disk while `FRONTIER N` is torn or missing, recovery cannot reach `N+1` because `N+1`'s `previous_frontier_{offset,digest}` points to the invalid `FRONTIER N`, so recovery stops at `N-1`.
- If `N` is durable and `N+1` is torn, recovery stops at `N`.

However, **no protocol change may rely on unverified assumptions**; existing recovery compatibility must be explicitly proven by multi-cycle crash-image tests and PITR hard-manifest-anchor recovery tests (Section 7.1) before enabling `W > 1`.

## 6. Failure, Poisoning, & Out-of-Order Completion Semantics

When multiple cycles are in-flight simultaneously, partial failures must never leak uncommitted state or corrupt `io_uring` buffer lifetimes:

1. **Predecessor Failure (`Epoch N` fails while `Epoch N+1` is in-flight)**:
   - On any terminal `FRONTIER` short write, `EIO`, `Fsync` failure, or unexpected `ECANCELED` on `Epoch N`, the worker immediately enters `Poisoned` state and calls `Coordinator::poison()`.
   - **Strict Non-Publication Rule**: Even if `Epoch N+1`'s `Fsync` CQE arrives *after* `Epoch N` fails (or arrived earlier while `N` was still in-flight), `Epoch N+1` **must not** advance `durable_ticket_end` or wake its callers as durable. All slots `>= N` transition to `Poisoned` and fail their waiters with the poison error.
2. **In-Flight SQE Buffer Lifetime Safety**:
   - A `CycleSlot` in `FrontierInflight` or `FsyncInflight` owns its `FRONTIER` `DirectBuf` until the kernel delivers its terminal CQE.
   - During poisoning or shutdown drain, the worker **must** wait for all in-flight `FRONTIER` and `Fsync` SQEs in `DurabilityCycleRing` to deliver terminal CQEs before releasing their `DirectBuf`s or exiting the worker loop.
3. **Extent Credit & WAL Rotation Barriers**:
   - Extent lookahead/preparation and `max_file_size` / PITR rotation barriers are checked sequentially at `CycleSlot` reservation time so `Epoch N+1` never reserves past a rotation boundary or exhausts extent credits out-of-order.

## 7. Fault-Injection Test Matrix & GCP Qualification Gates

### 7.1 Required Fault-Injection & Recovery Test Matrix

| Test Scenario | Injected Condition | Expected Result |
| --- | --- | --- |
| Out-of-order `Fsync` CQE | `Fsync N+1` completes before `Fsync N` | `N+1` stays in `CompletedWaitPredecessor`; `durable_ticket_end` does not advance until `Fsync N` completes, then `N` and `N+1` retire in order |
| Predecessor `Fsync` failure | `Fsync N` returns `EIO` while `Fsync N+1` succeeds | `Coordinator` poisoned; neither `N` nor `N+1` publishes durable; all waiters receive poison error |
| Predecessor `FRONTIER` short write | `FRONTIER N` short-writes while `N+1` is in-flight | `N` fails without `Fsync`; `N+1` is never published; in-flight `N+1` SQE drained before buffer drop |
| Physical floor propagation | `Cycle N` has `ticket_end=8, preceding_ticket_end=12` | `Cycle N+1` (`ticket_start=8`) is prevented from reserving until `ticket_end >= 12` |
| Multi-cycle crash images | `FRONTIER N+1` + `Fsync N+1` persisted with `FRONTIER N` torn/zeroed; `N` valid with `N+1` torn | Recovery stops at `N-1` when `N` is torn (rejects `N+1`), and stops at `N` when `N+1` is torn |
| PITR hard manifest anchor + `W > 1` | Multi-cycle crash/resume with an active PITR hard anchor | Recovery honors the PITR hard anchor and validates the `FRONTIER` chain without skipping or double-applying |
| PITR / size rotation with `W > 1` | Rotation barrier triggered while `N` and `N+1` in-flight | No new slot reserved past rotation boundary; `N` and `N+1` drain cleanly before rotation completes |
| Shutdown & ASan/LSan | Drop/close engine with `W > 1` active slots | Zero leaked `DirectBuf`s or `CycleSlot` resources under `-Z sanitizer=address` / `leak` |

### 7.2 GCP Qualification Gates

Before scoring U3c-2, run a high-concurrency qualification with cycle tracing enabled at
`W = 2, Fsync = 2`. Require `max_submitted_inflight_fsyncs = 2` and positive
`dual_fsync_inflight_ns`. A missing measurement or a peak of one leaves overlap unverified.
Keep tracing separate from throughput runs. The scheduler's `max_inflight_fsyncs` includes
operations waiting for submission, so it cannot satisfy this gate.

Measure overlap from the later successful submission return until the first observed CQE.
Only SQEs in the submitted prefix count. Report `dual_fsync_cycle_count` and
`dual_fsync_cycle_ratio` (the fraction of retired cycles that participated in overlap).
These observations establish userspace concurrency. Kernel and device overlap require separate traces.

The coalescing input spans Fsync issue through successful CQE observation, including queueing
and retries. Track subsequent FIFO waiting separately in `completed_wait_predecessor_ns`.
Count successful completions, CQE batches containing a success, and retired cycles separately.
Sample backlog once per such batch, even when publication is blocked.

`U3c-1b` and `U3c-2` are evaluated using **paired same-machine comparisons against `W = 1` (`V8 Native Async`) and `V8 Segment`** on `c4-standard-16-lssd` across `Point1/8/16/32`, `Async C16/32/64/128`, `Batch16`, and `Mixed`:

- **Acceptance Gate 1 (Throughput & Tail Latency)**: Measurable throughput and P99 improvement over the same-machine `W = 1` baseline on `Point16/32` and `Async C16–C128` (closing the remaining `V8 Segment` gap) without regressing `Batch16` or `Point1`.
- **Acceptance Gate 2 (CPU Efficiency)**: Preserve `V8 Native Async`'s `-9%` to `-16%` `CPU/put` advantage over `V8 Segment` without adding CPU/put overhead vs `W = 1`.
- **Diagnostic Metric (NVMe Queue Depth & `T4 -> T2`)**: Track NVMe average queue depth and inter-cycle idle gap (`T4 -> T2`) as diagnostic indicators to confirm hardware overlap rather than as fixed numeric pass/fail thresholds.
