# RFC 036 — Multi-In-Flight V8 WAL Durability Protocol (U3c)

Status: Proposed

## 1. Motivation & Empirical Evidence

RFC 035 (`U3a` and `U3b-1a`) established two critical facts about `V8 Native Async` on NVMe (`c4-standard-16-lssd`, `docs/wal/benchmarks/rfc-035-u3b-1a-bounded-progress-overlap-gcp-20261212.md`):

1. **Overlapping CPU preparation alone does not lift NVMe parallelism**:
   - In the 45-run U3b-1a paired experiment, enabling bounded worker-local progress overlap (`BUDGET=8` vs `BUDGET=0`) produced flat throughput (`Point16` `-0.82%`, `Point32` `+0.02%`, `Async C64` `+0.14%`), only minor P99 gains at high concurrency (`Point32` `-1.57%`, `Async C64` `-3.43%`), and did not increase diagnostic NVMe average queue depth (`Point16` `1.185 -> 1.140`, `Point32` `1.402 -> 1.429`, `Async C64` `1.707 -> 1.346`).
2. **Fsync completion is not starved of ready work — it is serialized by `Durability Window = 1`**:
   - U3b-0 post-`FSYNC` CQE backlog counters (`BUDGET=0`) showed that when an `FSYNC` CQE completes, the worker already has `3.88` (`Point16`), `6.68` (`Point32`), and `10.47` (`Async C64`) contiguous ready tickets and `2.32–3.27` in-flight `DATA` SQEs (`empty_queue_on_fsync_cqe_pct` is only `0.4%–3.8%`).
   - Despite abundant ready work, `V8 Native Async` currently enforces a strict single active durability cycle (`pending_frontier.is_none()`, `DurabilityPhase::{FrontierWritePending, FsyncPending, Publishing}`): `Cycle N+1` cannot issue its `FRONTIER` write or `Fsync` until `Cycle N` finishes `FRONTIER -> Fsync -> Publish`.
   - Meanwhile, U3b-2 (`InflightAware` coalescing) optimizes group size *within* `Durability Window = 1`, which cannot overlap `FRONTIER` or `Fsync` I/O across consecutive durability epochs.

To saturate NVMe hardware parallelism (`QD > 1.7`) without sacrificing V8's strict prefix durability and crash-recovery guarantees, **RFC 036 specifies U3c: Multiple In-Flight Durability Cycles (`Durability Window W > 1`)**.

## 2. CPU Out-of-Order Execution Model Mapping

U3c separates **independent I/O execution** from **ordered durable publication**, analogous to a CPU out-of-order pipeline:

| CPU OoO Concept | U3c WAL Durability Equivalent | Ordering / Invariant |
| --- | --- | --- |
| Issue Window | `Durability Window` (`W > 1`) | Bounded number of concurrent durability epochs (`Cycle N .. Cycle N+W-1`) |
| Reservation Station | `Ready Prefix Queue` | Contiguous `DATA`-complete ticket prefixes (`WorkerLocalDurabilityState` + physical boundary floor) |
| Execution Unit | `NVMe` (`io_uring` `DATA`, `FRONTIER`, `Fsync` SQEs) | Multiple `FRONTIER` and `Fsync` SQEs may execute concurrently on the device |
| Reorder Buffer (ROB) | `Durability Cycle Ring` (`CycleSlot[W]`) | Tracks per-epoch state, buffers, ticket ranges, and terminal CQE status |
| In-Order Retire | `Ordered Durable Publication` | Waiters and `durable_ticket_end` advance strictly in epoch order `N, N+1, ...` |

**Core Rule**: I/O submission and device completion for `Cycle N+1` may overlap with `Cycle N`, **but** durable publication (`durable_ticket_end`, waiter wakeups, ticket resource retirement) **must retire strictly in-order**.

## 3. Staged Architecture (U3c-1 -> U3c-2)

U3c is decomposed into two incremental stages so each stage can be verified for correctness and measured on GCP independently.

### 3.1 U3c-1: `FRONTIER` I/O Overlap (`W_frontier = 2, W_fsync = 1`)

- **Goal**: Overlap `FRONTIER N+1` reservation + `write` SQE submission with `Fsync N` while keeping `Fsync` single-in-flight.
- **Mechanism**:
  - Allow `Cycle N+1` to reserve the next `FRONTIER` physical offset and `previous_frontier_offset` / `previous_frontier_digest` link pointing to `Cycle N`'s reserved (not yet published) `FRONTIER` record.
  - Submit `FRONTIER N+1` `io_uring` `write` SQE immediately while `Fsync N` is in flight.
  - Hold `Cycle N+1` at `FrontierCompletedWaitingFsyncTurn` until `Cycle N` completes `Fsync N` and retires, then immediately enqueue `Fsync N+1` without waiting a `FRONTIER` write RTT.
- **Safety Boundary**:
  - `Fsync N` only flushes writes submitted *before* `Fsync N`; `FRONTIER N+1` and its `DATA` frames are not considered durable until `Fsync N+1` completes.
  - Eliminates `FRONTIER` write latency from the critical path between consecutive `Fsync`s with minimal state-machine complexity.

### 3.2 U3c-2: Multiple In-Flight Durability Epochs (`W > 1`)

- **Goal**: Allow up to `W` concurrent `FRONTIER + Fsync` epochs (`Fsync N` and `Fsync N+1` concurrently in-flight on NVMe) via a bounded `DurabilityCycleRing`.
- **CycleSlot Lifecycle**:
  1. `Free`: Slot available in `DurabilityCycleRing`.
  2. `Reserved`: Ticket range `[ticket_start, ticket_end)`, `FRONTIER` physical offset, `prefix_digest`, and `previous_frontier_{offset,digest}` chain reserved sequentially under `pending_frontier_offsets` / extent credit checks.
  3. `FrontierInflight`: `FRONTIER` `write` SQE in-flight (or linked with `Fsync` via `IOSQE_IO_LINK` if enabled).
  4. `FsyncInflight`: `FRONTIER` CQE succeeded; `Fsync` SQE in-flight.
  5. `CompletedWaitPredecessor`: `Fsync` CQE succeeded, waiting for all predecessors `< epoch` in the ROB to retire.
  6. `Retired`: Published to `Coordinator` (`durable_ticket_end` updated), waiters woken, `FRONTIER` buffer and ticket resources freed.
  7. `Poisoned`: Terminal error observed; no further publication permitted.
- **Reservation Ordering**:
  - `CycleSlot` allocation and `FRONTIER` offset/digest chain reservation **must** occur in strictly increasing epoch order (`epoch N` before `epoch N+1`), even though `io_uring` SQEs and CQEs may complete out-of-order.
  - A `Cycle N+1` reservation requires `DATA` completion for all tickets in `[N+1.ticket_start, N+1.ticket_end)` **and** a valid predecessor `Cycle N` reservation (`N+1.ticket_start == N.ticket_end`, `N+1.previous_frontier_offset == N.frontier_offset`, `N+1.previous_frontier_digest == N.frontier_digest`).

## 4. Crash Recovery & On-Disk Protocol Proof

U3c **does not change the V8 on-disk WAL format or crash-recovery algorithm**. Because V8 `FRONTIER` frames already embed:
- `ticket_start` / `ticket_end`
- `prefix_digest` (ordered BLAKE3 prefix link)
- `previous_frontier_offset` and `previous_frontier_digest`
- Physical boundary floor (`frontier_offset` >= max physical end of covered `DATA` frames)

out-of-order device persistence between `Epoch N` and `Epoch N+1` is **safe by construction**:

- **Case A (`Epoch N` missing/torn, `Epoch N+1` durable)**:
  - Even if `FRONTIER N+1` + `Fsync N+1` persist to NVMe before `FRONTIER N` / `Fsync N` completes and power is lost, recovery walks the `FRONTIER` chain forward from the last valid anchor.
  - `FRONTIER N` is missing or fails checksum/prefix validation, so recovery stops at `Epoch N-1`.
  - `FRONTIER N+1` is unreachable (its `previous_frontier_offset` / `previous_frontier_digest` points to the invalid `FRONTIER N`), so `N+1` is **never** accepted over a hole at `N`.
  - Because `N+1` has not retired in memory, no caller was ever told `N+1` is durable.
- **Case B (`Epoch N` durable, `Epoch N+1` torn/incomplete)**:
  - Recovery validates `Epoch N` and stops at `N.ticket_end`; `N+1` is discarded.
- **Case C (Both `Epoch N` and `Epoch N+1` durable)**:
  - Recovery validates `Epoch N` (including all `DATA` frames in `N`), then follows the chain to `Epoch N+1` (validating all `DATA` frames in `N+1` and `N+1`'s `previous_frontier_*` link to `N`), advancing recovery to `N+1.ticket_end`.
- **DATA-before-FRONTIER Invariant**:
  - `Cycle N+1` can only reserve its `CycleSlot` after all `DATA` CQEs in `[N+1.ticket_start, N+1.ticket_end)` have completed.
  - `Fsync N+1` is submitted only after `FRONTIER N+1` (and therefore all `DATA` frames covered by `N+1`) has been written, guaranteeing the device flush covers both `DATA` and `FRONTIER` for `N+1`.

## 5. Failure, Poisoning, & Out-of-Order Completion Semantics

When multiple cycles are in-flight simultaneously, partial failures must never leak uncommitted state or corrupt `io_uring` buffer lifetimes:

1. **Predecessor Failure (`Epoch N` fails while `Epoch N+1` is in-flight)**:
   - On any terminal `FRONTIER` short write, `EIO`, `Fsync` failure, or unexpected `ECANCELED` on `Epoch N`, the worker immediately enters `Poisoned` state and calls `Coordinator::poison()`.
   - **Strict Non-Publication Rule**: Even if `Epoch N+1`'s `Fsync` CQE arrives *after* `Epoch N` fails (or arrived earlier while `N` was still in-flight), `Epoch N+1` **must not** advance `durable_ticket_end` or wake its callers as durable. All slots `>= N` transition to `Poisoned` and fail their waiters with the poison error.
2. **In-Flight SQE Buffer Lifetime Safety**:
   - A `CycleSlot` in `FrontierInflight` or `FsyncInflight` owns its `FRONTIER` `DirectBuf` until the kernel delivers its terminal CQE.
   - During poisoning or shutdown drain, the worker **must** wait for all in-flight `FRONTIER` and `Fsync` SQEs in `DurabilityCycleRing` to deliver terminal CQEs before releasing their `DirectBuf`s or exiting the worker loop.
3. **Extent Credit & WAL Rotation Barriers**:
   - Extent lookahead/preparation and `max_file_size` / PITR rotation barriers are checked sequentially at `CycleSlot` reservation time so `Epoch N+1` never reserves past a rotation boundary or exhausts extent credits out-of-order.

## 6. Fault-Injection Test Matrix & Verification Gates

### 6.1 Required Fault-Injection & Unit Test Matrix

| Test Scenario | Injected Condition | Expected Result |
| --- | --- | --- |
| Out-of-order `Fsync` CQE | `Fsync N+1` completes before `Fsync N` | `N+1` stays in `CompletedWaitPredecessor`; `durable_ticket_end` does not advance until `Fsync N` completes, then `N` and `N+1` retire in order |
| Predecessor `Fsync` failure | `Fsync N` returns `EIO` while `Fsync N+1` succeeds | `Coordinator` poisoned; neither `N` nor `N+1` publishes durable; all waiters receive poison error |
| Predecessor `FRONTIER` short write | `FRONTIER N` short-writes while `N+1` is in-flight | `N` fails without `Fsync`; `N+1` is never published; in-flight `N+1` SQE drained before buffer drop |
| Crash with out-of-order `FRONTIER` on disk | `FRONTIER N+1` + `Fsync N+1` persisted, `FRONTIER N` zeroed/torn | Crash recovery stops at `N-1`; `N+1` is rejected because its `previous_frontier_*` link fails |
| PITR / size rotation with `W > 1` | Rotation barrier triggered while `N` and `N+1` in-flight | No new slot reserved past rotation boundary; `N` and `N+1` drain cleanly before rotation completes |
| Shutdown & ASan/LSan | Drop/close engine with `W > 1` active slots | Zero leaked `DirectBuf`s or `CycleSlot` resources under `-Z sanitizer=address` / `leak` |

### 6.2 GCP Qualification Gates

U3c-1 and U3c-2 are evaluated on `c4-standard-16-lssd` against `V8 Segment` and `V8 Native Async` (`W = 1`) on `Point1/8/16/32`, `Async C16/32/64/128`, `Batch16`, and `Mixed`:

- **Target 1 (Throughput & Tail Latency)**: Close or beat the remaining `V8 Segment` throughput gap on `Point16`, `Point32`, and `Async C16–C128` without regressing `Batch16` or `Point1`.
- **Target 2 (Hardware Parallelism)**: Measurable increase in NVMe average queue depth (`> 1.7` on `Async C64`) and reduction in inter-cycle idle gap (`T4 -> T2`).
- **Target 3 (CPU Efficiency)**: Preserve `V8 Native Async`'s `-9%` to `-16%` `CPU/put` advantage over `V8 Segment`.
