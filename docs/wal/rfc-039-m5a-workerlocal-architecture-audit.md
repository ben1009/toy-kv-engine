# RFC 039 M5a: WorkerLocal Architecture Audit & Convergence Plan

## 1. Architectural Decision, Convergence Principles & Non-Goals

### Target Architecture Decision
**`WorkerLocal` (`TOYKV_WAL_V8_DURABILITY_MODE=native_async`) is the target production WAL durability architecture; `Segment` (`TOYKV_WAL_V8_DURABILITY_MODE=segment`) is retained as the reference baseline and explicit fallback.**

In [M4b](benchmarks/rfc-039-m4b-matched-gcp-20261215/README.md), under matched `(w=128, p=16)` settings at `Async C128`, `WorkerLocal` (`135,340 ops/s`) matched `Segment` (`138,374 ops/s`, `-2.19%`) while lowering `CPU/put` (`57.27 µs` vs `60.42 µs`, `-5.05%`), `P99` (`1.947 ms` vs `2.067 ms`, `-5.65%`), and `P99.9` (`2.699 ms` vs `3.012 ms`, `-4.89%`). Although `WorkerLocal` still trails `Segment` at low/mid concurrency (`Async C32` `-7.62%` at `w=128, p=16`; `-12.13%` to `-12.64%` at `w=32, p=4`), `WorkerLocal` keeps DATA completion, prefix advancement, FRONTIER writes, and `fsync` CQE handling on the same event loop thread and aligns directly with eliminating the blocking executor from the async write path.

### Convergence Principles
**Core Principle**: *Reduce implementation complexity without reducing architectural parallelism* — execution state has a single owner, and only necessary protocol state is published across threads.

1. **Single Ownership**: Steady-state execution state (DATA completions, folded digests, ready prefix, inflight durability group) is owned exclusively by `WorkerLocal`.
2. **Non-blocking**: The `Async Put` hot path must not pass through `blocking.run` or block OS threads on condvars/sync mutexes.
3. **Out-of-order Execution**: Preserve OOO DATA I/O completion, pipelined multi-group durability extensibility, and hardware async parallelism.
4. **In-order Retirement**: Preserve strict contiguous ticket ordering, global durability frontiers, and ordered MVCC publication.

### Explicit Non-Goals for M5
- No WAL on-disk format changes.
- No FRONTIER, BLAKE3 digest-chain, or Recovery protocol changes.
- No deletion of the `Segment` fallback path.
- No further increases to `Window` (`128`) or `Preparation Permits` (`16`).
- No new schedulers, `Hybrid` modes, or state machines.
- No blind replacement of sync `Mutex` with `tokio::sync::Mutex`.

### M5 Performance Acceptance Baseline (PR #734 `nat_w128_p16`)
| Metric | Baseline (`write-perf-prod`, `w=128, p=16`) | M5 Acceptance Gate |
| :--- | ---: | :--- |
| `Async C32` TPS | `81,412 ops/s` | `<= 3%` regression (`>= 78,970 ops/s`) |
| `Async C64` TPS | `112,167 ops/s` | `<= 3%` regression (`>= 108,802 ops/s`) |
| `Async C128` TPS | `135,340 ops/s` | `<= 3%` regression (`>= 131,280 ops/s`) |
| `Async C128` `CPU/Put` | `57.27 µs` | No significant regression |
| `Async C128` `P99` | `1.947 ms` | No significant regression |
| Correctness & Sanitizers | All unit/integration/ASan/LSan pass | Zero regressions (long-duration stability verified in M6) |

---

## 2. 11-Responsibility Target Ownership Map & Field-by-Field Audit

### 2.1 Target Responsibility Map

| Responsibility | Target Owner | Current Exact Structs / Fields (`file:line`) |
| :--- | :--- | :--- |
| **Commit TS** | Sequencer | `LsmMvccInner.next_commit_ts` (`mvcc.rs:820`), `CoordinatorState.last_commit_ts` / `last_recorded_at` (`parallel.rs:908-909`), `WalV8BatchAssignment.{commit_ts, recorded_at}` (`parallel.rs:5186-5187`) |
| **Next Ticket** | Allocator | Primary: `FrontierAllocatorState.next_ticket` (`parallel.rs:868`); mirrors: `CoordinatorState.next_ticket` (`parallel.rs:907`), `CoordinatorInner.admitted_ticket_end` (`parallel.rs:431`) |
| **Next Offset** | Allocator | Sole owner: `FrontierAllocatorState.next_data_offset` (`parallel.rs:869`, advanced at `parallel.rs:3355, 3417, 5221`, inspected via `with_allocation_tail` at `parallel.rs:4526-4538`) |
| **Ticket / Byte Credit** | Coordinator | `CoordinatorInner.{max_inflight_tickets, max_inflight_bytes, max_file_size}` (`parallel.rs:461-463`), `CoordinatorState.{tickets, reserved_bytes, reserved_preparation_bytes}` (`parallel.rs:910-912`), `CoordinatorInner.inflight_tickets` (`parallel.rs:443`), `WalV8PreparationReservation` (`parallel.rs:5331-5349`) |
| **DATA Completion** | WorkerLocal | WorkerLocal: `WorkerLocalDurabilityState.completed_slots` (`worker_durability.rs:69`); Segment fallback: `TicketState.data_complete` (`parallel.rs:1077`) |
| **Folded Digest** | WorkerLocal | WorkerLocal: `WorkerLocalDurabilityState.{folded_ticket_end, folded_prefix_digest, folded_digests}` (`worker_durability.rs:58-60`); Segment fallback: `CoordinatorState.{folded_ticket_end, folded_prefix_digest}` (`parallel.rs:894-895`) + `TicketState.prefix_digest_after` (`parallel.rs:1076`) |
| **Ready Prefix** | WorkerLocal | WorkerLocal: `WorkerLocalDurabilityState.{ready_ticket_end, ready_tickets, ready_reserved_bytes, ready_data_bytes, ready_batch_ticket_count, ready_tail}` (`worker_durability.rs:61-66`) -> `ValidatedReadyPrefix` (`worker_durability.rs:15-25`); Segment fallback: `CoordinatorState.ready_cursor` (`parallel.rs:898`) |
| **Inflight Durability Group** | WorkerLocal | WorkerLocal: `WorkerCore.durability_ops` (`worker.rs:1736-1737`), `WalV8DurabilityStateMachine` / `DurabilityCycleRing` (`leader.rs:10588, 10931`), `FrontierAllocatorState.{pending_frontiers, max_pending_frontiers}` (`parallel.rs:873-874`); Segment fallback: `CoordinatorState.durability_driver_active` (`parallel.rs:922`) + `WalV8DurabilityDriver` (`parallel.rs:4917-4923`) |
| **FRONTIER Reservation** | Allocator | `FrontierAllocatorState.{reserved_ticket_end, reserved_frontier_floor, pending_frontiers}` (`parallel.rs:871-873`), `Coordinator::try_reserve_frontier_with_validated_prefix` (`parallel.rs:3376-3430`), mirrored locally in `WorkerLocalDurabilityState.{reserved_ticket_end, reserved_frontier_floor}` (`worker_durability.rs:56-57`) |
| **Durable Publication** | Coordinator | `CoordinatorState.{durable_ticket_end, durable_prefix_digest, follower_waiters, async_waiters, segment_driver_wakes}` (`parallel.rs:892-893, 924-927`), `CoordinatorInner.durable_ticket_end_atomic` (`parallel.rs:435`), `finish_durable_publish_locked` (`parallel.rs:3846-4104`), mirrored locally in `WorkerLocalDurabilityState.{durable_ticket_end, durable_prefix_digest}` (`worker_durability.rs:54-55`) |
| **MVCC Publication** | MVCC | `LsmMvccInner.{current_ts, publication, publication_condvar, async_publication_changed, frontier, in_flight}` (`mvcc.rs:819, 823-825, 838, 843`) |

### 2.2 Field-by-Field Audit: `WalV8ParallelCoordinator` & `CoordinatorInner` (`kv-engine/src/wal/v8/parallel.rs:119-121, 414-492`)

Abbreviations: `Prod` = producer/sequencer, `Work` = WorkerLocal io_uring worker, `Seg` = Segment durability driver / caller driver, `Life` = recovery / rotation / close / poison.

| Struct.Field | Location | Owner | Readers / Writers | Duplicated? | Disposition |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `CoordinatorInner.state` (`Mutex<CoordinatorState>`) | `parallel.rs:415` | Coordinator | `Prod`, `Work`, `Seg`, `Life` | Split with `allocator` & `WorkerLocal` | **MUST-STAY** (shrink inner fields in M5b) |
| `CoordinatorInner.allocator` (`Mutex<FrontierAllocatorState>`) | `parallel.rs:418` | Allocator | `Prod`, `Work`, `Seg`, `Life` | Partially mirrored in `state` & `WorkerLocal` | **MUST-STAY** (shared Prod/Work offset & ticket boundary) |
| `CoordinatorInner.lifecycle_flags` (`AtomicU8`) | `parallel.rs:421` | Shared atomic | `Prod`, `Work`, `Seg`, `Life` | Mirrors `state.poisoned` / `state.closed` | **MUST-STAY** (lock-free health/preflight) |
| `CoordinatorInner.changed` (`Condvar`) | `parallel.rs:422` | Coordinator | `Prod`, `Seg`, `Work` | No | **MUST-STAY** |
| `CoordinatorInner.durability_changed` (`Condvar`) | `parallel.rs:425` | Coordinator | `Seg`, `Prod`, `Work` | No | **Keep for Segment fallback** |
| `CoordinatorInner.admitted_ticket_end` (`AtomicU64`) | `parallel.rs:431` | Shared atomic | W: `Prod`; R: `Work` | Mirrors `state.next_ticket` / `alloc.next_ticket` | **MUST-STAY** (lock-free bound check for `Work`) |
| `CoordinatorInner.durable_ticket_end_atomic` (`AtomicU64`) | `parallel.rs:435` | Shared atomic | W: `Work`/`Seg`; R: `Prod` | Mirrors `durable_ticket_end` | **MUST-STAY** (lock-free guard disarm) |
| `CoordinatorInner.segment_driver_wakes_pending` (`AtomicBool`) | `parallel.rs:439` | Shared atomic | W: `DurabilityStateGuard::drop`; R: `Work`/`Seg` | Mirrors `!state.segment_driver_wakes.is_empty()` | **MUST-STAY** |
| `CoordinatorInner.outstanding_batch_tickets_atomic` (`AtomicUsize`) | `parallel.rs:440` | Shared atomic | W: `Prod`, `Work`/`Seg`; R: `Work`/combiner | Mirrors `state.outstanding_batch_tickets` | **MUST-STAY** |
| `CoordinatorInner.inflight_tickets` (`AtomicUsize`) | `parallel.rs:443` | Shared atomic | W: `Prod`, `Work`/`Seg`; R: `Prod` | Mirrors `state.tickets.len()` | **MUST-STAY** (lock-free backpressure hint) |
| `segment_incarnation`, `physical_header_digest`, `initial_prefix_digest`, `max_inflight_tickets`, `max_inflight_bytes`, `max_file_size` | `parallel.rs:458-463` | Coordinator (immutable) | All | `segment_incarnation` copied into ring & `WorkerLocal` | **MUST-STAY** |
| `CoordinatorInner.progress_mode` (`WalV8ProgressMode`) | `parallel.rs:464` | Coordinator (immutable) | `Prod`, `Seg`, `Life` | No | **Keep for Segment fallback** |
| `CoordinatorInner.progress_ring` (`Option<TicketProgressRing>`) | `parallel.rs:465` | Shared ring | W: `Prod`, `Work`/`Seg`; R: `Work`, `Seg` | Payload duplicates `TicketState` | **MUST-STAY** (Prod→Work handoff) |
| `progress_token_sender` / `progress_token_receiver` | `parallel.rs:466-467` | Shared channel | W: `Prod`/`Work`; R: `Seg` | No | **Keep for Segment fallback** |
| `CoordinatorInner.embedded_worker_wake` (`OnceLock<Arc<dyn Fn()>>`) | `parallel.rs:468` | Shared wake | W: `Life`; R: `Prod`/`Seg`/`Life` | No | **MUST-STAY** (WorkerLocal wakeup) |
| `event_driven_worker_retry`, `worker_retry_interest`, `worker_retry_notified` | `parallel.rs:469-471` | Shared atomics | `Work`, `Prod`, `Seg`, `Life` | No | **MUST-STAY** while `Work` uses `try_lock` on `allocator`/`state` |
| Bench gates/counters | `parallel.rs:446-457, 472-483` | Shared bench | `Prod`, `Work`, `Seg` | No | `#[cfg(feature = "bench")]` |

### 2.3 Field-by-Field Audit: `FrontierAllocatorState` (`parallel.rs:867-881`)

| Field | Location | Owner | Readers / Writers | Duplicated? | Disposition |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `next_ticket` (`u64`) | `parallel.rs:868` | Allocator | W: `Prod`; R: `Prod`, `Work`, `Seg`, `Life` | Mirrored in `CoordinatorState` & `admitted_ticket_end` | **MUST-STAY** |
| `next_data_offset` (`u64`) | `parallel.rs:869` | Allocator | W: `Prod`, `Work`/`Seg`; R: `Life` | No | **MUST-STAY** (sole physical tail allocator) |
| `durable_ticket_end` (`u64`) | `parallel.rs:870` | Allocator | W: `Work`/`Seg`; R: `Prod` | Mirrored in `CoordinatorState`, `WorkerLocal`, `durable_ticket_end_atomic` | **MUST-STAY** (capacity check under `allocator` lock) |
| `reserved_ticket_end` (`u64`) | `parallel.rs:871` | Allocator | W/R: `Work`/`Seg` | Mirrored in `WorkerLocal.reserved_ticket_end` | **MUST-STAY** |
| `reserved_frontier_floor` (`u64`) | `parallel.rs:872` | Allocator | W/R: `Work`/`Seg` | Mirrored in `WorkerLocal.reserved_frontier_floor` | **MUST-STAY** |
| `pending_frontiers` (`VecDeque<WalV8FrontierReservation>`) | `parallel.rs:873` | Allocator | W: `Work`/`Seg`; R: `Prod`, `Life` | No | **MUST-STAY** |
| `max_pending_frontiers` (`usize`) | `parallel.rs:874` | Allocator | W: `Life`; R: `Work`/`Seg` | No | **MUST-STAY** |
| `last_frontier_end` (`u64`) | `parallel.rs:875` | Allocator | W: `Work`/`Seg`; R: `Life` | No | **MUST-STAY** (recovery/rotation boundary) |
| `last_frontier_ticket_end` (`u64`) | `parallel.rs:879` | Allocator | W: `Work`/`Seg`; R: `Life` | Mirrored in `CoordinatorState` & `WorkerLocal` | **MUST-STAY** |
| `poisoned` (`bool`) | `parallel.rs:880` | Allocator | W: `Work`/`Seg`/`Life`; R: All | Mirrored in `CoordinatorState` & `lifecycle_flags` | **MUST-STAY** |

### 2.4 Field-by-Field Audit: `CoordinatorState` (`parallel.rs:891-958`)

| Field | Location | Owner | Readers / Writers | Duplicated? | Disposition |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `durable_ticket_end` (`u64`) | `parallel.rs:892` | Coordinator | W: `Work`/`Seg`; R: `Prod`, `Seg`, `Life` | Mirrored in `Allocator`, `WorkerLocal`, `durable_ticket_end_atomic` | **MUST-STAY** (waiter wake predicate) |
| `durable_prefix_digest` (`WalV8Digest`) | `parallel.rs:893` | Coordinator | W: `Work`/`Seg`; R: `Life` | Mirrored in `WorkerLocal` | **MUST-STAY** (segment handoff/recovery digest) |
| `folded_ticket_end`, `folded_prefix_digest` | `parallel.rs:894-895` | Coordinator | W: `Seg`, `Work` (bumped on publish); R: `Seg` | Replaced by `WorkerLocal` | **Keep for Segment fallback** (**MIGRATE/MERGE M5b**: stop maintaining in WorkerLocal) |
| `ready_cursor` (`Option<WalV8ReadyCursor>`) | `parallel.rs:898` | Coordinator | W: `Seg`, `Work` (bumped on publish); R: `Seg` | Replaced by `WorkerLocal.ready_ticket_end` | **Keep for Segment fallback** (**MIGRATE/MERGE M5b**: stop maintaining in WorkerLocal) |
| `completion_batch` (`Option<Vec<WalV8CompletedGroupEvent>>`) | `parallel.rs:900` | Coordinator | `Seg` | No | **Keep for Segment fallback** |
| `next_ticket` (`u64`) | `parallel.rs:907` | Coordinator | W: `Prod`; R: `Prod`, `Seg`, `Life` | Mirrored in `Allocator` & `admitted_ticket_end` | **MUST-STAY** |
| `last_commit_ts`, `last_recorded_at` | `parallel.rs:908-909` | Coordinator | W/R: `Prod`, `Life` | No | **MUST-STAY** (admission sequencing) |
| `reserved_bytes`, `reserved_preparation_bytes` | `parallel.rs:910-911` | Coordinator | W: `Prod`, `Work`/`Seg`; R: `Prod` | Per-ticket bytes also in ring & `WorkerLocal` | **MUST-STAY** (admission byte credit) |
| `tickets` (`VecDeque<TicketState>`) | `parallel.rs:912` | Coordinator (`Legacy Driver Execution State`) | W: `Prod`, `Work` (pop only), `Seg`; R: `Prod`, `Seg` | **Heavily duplicated** in WorkerLocal (`TicketState` fields unused, but `state.tickets` still participates in `2039`, `3531`, `3590`, `4480–4498`, `5062`, `5249`, `5534–5678`) | **Keep for Segment/Caller fallback** (**MIGRATE/MERGE M5b**: partition `Legacy Driver Execution State` first, then stop maintaining in WorkerLocal) |
| `outstanding_batch_tickets` (`usize`) | `parallel.rs:913` | Coordinator | W: `Prod`, `Work`/`Seg`; R: `Seg` | Mirrored in `outstanding_batch_tickets_atomic` | **MUST-STAY** |
| `last_frontier_ticket_end` (`u64`) | `parallel.rs:918` | Coordinator | W: `Work`/`Seg`; R: `Seg` | Mirrored in `Allocator` & `WorkerLocal` | **Keep for Segment fallback** |
| `change_generation`, `changed_waiters` | `parallel.rs:919-920` | Coordinator | `Prod`, `Seg`, `Work` | No | **MUST-STAY** |
| `durability_generation`, `durability_driver_active`, `durability_driver_waiters` | `parallel.rs:921-923` | Coordinator | `Seg`, `Prod` | No | **MUST-STAY** (sync follower wait & Segment election) |
| `follower_waiters` (`FollowerRegistry`) | `parallel.rs:924` | Coordinator | `Prod`, `Work`/`Seg` | No | **MUST-STAY** (cross-thread sync publication) |
| `async_waiters`, `next_async_waiter_id`, `segment_driver_wakes` | `parallel.rs:925-927` | Coordinator | `Prod`, `Work`/`Seg` | No | **MUST-STAY** (cross-thread async publication) |
| `closed`, `poisoned` (`bool`) | `parallel.rs:928-929` | Coordinator | All | Mirrored in `lifecycle_flags` | **MUST-STAY** |
| Bench fields (`progress_diagnostics`, `cycle_trace_state`, etc.) | `parallel.rs:901-906, 940-949` | Coordinator (bench) | `Prod`, `Work`, `Seg` | No | `#[cfg(feature = "bench")]` |

### 2.5 Field-by-Field Audit: `TicketProgressRing` (`parallel.rs:500-534`), `TicketState` (`1070-1086`), & `WorkerLocalDurabilityState` (`worker_durability.rs:15-75`)

- **`TicketProgressRing` (`parallel.rs:500-534`)**: `segment_incarnation`, `cells: Box<[TicketProgressCell]>` (per-cell `Mutex<TicketProgressPayload>`), `retirement_scratch: Mutex<Box<[TicketProgressPayload]>>`, `poisoned: AtomicBool` — **MUST-STAY** as the Producer → WorkerLocal per-ticket handoff channel.
- **`TicketState` (`parallel.rs:1070-1086`)**: `assignment`, `plan`, `reserved_bytes`, `frames_ready`, `digest_ready`, `prefix_digest_after`, `data_complete` — **Keep for Segment fallback** only; never read by `Work` in WorkerLocal mode.
- **`WorkerLocalDurabilityState` (`worker_durability.rs:52-75`)**: `segment_incarnation`, `durable_ticket_end`, `durable_prefix_digest`, `reserved_ticket_end`, `reserved_frontier_floor`, `folded_ticket_end`, `folded_prefix_digest`, `folded_digests`, `ready_ticket_end`, `ready_tickets`, `ready_reserved_bytes`, `ready_data_bytes`, `ready_batch_ticket_count`, `ready_tail`, `last_frontier_ticket_end`, `completed_slots`, `poisoned` — **Keep for WorkerLocal** (exclusive single-owner state on the io_uring worker thread; `last_frontier_ticket_end` can merge with `reserved_frontier_floor` after deleting test-only `eligible_ready_prefix`).

---

## 3. Concrete Coupling & Synchronization Hotspots

1. **Double `allocator.lock()` in `publish_durable_frontier_with_validated_prefix_metrics` (`parallel.rs:3519, 3869`)**: Nested inside `state.lock()`, the publish path locks `allocator` once for validation (`3519`) and a second time inside `finish_durable_publish_locked` (`3869`).
2. **Redundant `state.tickets` & Cursor Maintenance in WorkerLocal Mode (`parallel.rs:5249-5265, 3552-3554, 3590-3605`)**: `admit_and_publish_with` allocates and pushes a full `TicketState` into `state.tickets`, and `publish_durable_frontier_with_validated_prefix_metrics` pops `ticket_count` entries and bumps `state.ready_cursor` / `state.folded_ticket_end`, even though `WorkerLocal` never reads `TicketState`. However, `state.tickets` cannot be blindly replaced with a single `inflight_count` because it also participates in lifecycle quiescent checks (`2039`), retirement count verification (`3531`), batch ticket accounting consistency (`3590`), prefix digest query & demotion checks (`4480–4498`), ticket window backpressure (`5062`), admission (`5249`), and ready snapshot & cursor (`5534–5678`). M5b must first separate `Coordinator` into **Shared Protocol State**, **Resource Accounting**, and **Legacy Driver Execution State** (`TicketState`, `ReadyCursor`, `FoldedDigest` for `Segment`/`Caller`), and only then stop maintaining `Legacy Driver Execution State` on the `WorkerLocal` path.
3. **4–5× Per-Ticket Ring Cell Mutex Acquisitions & Independent Cursors (`worker_durability.rs:344-474`)**: Each ticket's `TicketProgressCell` mutex is locked on `initialize` (`parallel.rs:602`), `publish_digest_and_frames_ready` (`678`), `on_data_group_completed` (`worker_durability.rs:277` → `parallel.rs:810`), twice in `advance_from_coordinator_ring_bounded` (`worker_durability.rs:366` and `415`), and `retire_prefix` (`parallel.rs:789`, which also locks `retirement_scratch` at `783`). Crucially, Digest Folding (`folded_ticket_end`) advances ahead of DATA CQE completion while Ready Prefix (`ready_ticket_end`) waits for DATA completion; **do not merge them into a single coupled scan**, as that would re-introduce execution dependencies and reduce pipeline parallelism. Instead, preserve both independent cursors and eliminate redundant ring-cell lock acquisitions by caching immutable per-ticket metadata from the folding pass.
4. **Unconditional `fence(Ordering::SeqCst)` on Guard Drop (`parallel.rs:6068-6085`)**: `DurabilityStateGuard::drop`, `AllocatorStateGuard::drop`, and `WorkerRetryNotifyGuard::drop` execute `notify_worker_retry_if_interested()` with an unconditional `SeqCst` fence whenever `event_driven_worker_retry` is enabled.
5. **Duplicated Watermarks & Poison Flags**: `durable_ticket_end` lives in 4 places (`CoordinatorState`, `FrontierAllocatorState`, `WorkerLocalDurabilityState`, `durable_ticket_end_atomic`), `reserved_ticket_end`/`reserved_frontier_floor` in 2 places, and `poisoned` in 5 places (`CoordinatorState`, `FrontierAllocatorState`, `lifecycle_flags`, `TicketProgressRing`, `WorkerLocalDurabilityState`).
6. **Deferred Async Waker Dispatch (`parallel.rs:235-256, 4346-4387`)**: `DurabilityStateGuard::drop` drains `async_waiters` into `segment_driver_wakes`, requiring `wake_segment_driver_waiters*` to re-acquire `state.lock()` when async waiters are present.
7. **Layered Durability State Machine Indirection (`leader.rs:10588, 10931, 12757, 12779`)**: `WalV8WorkerDurabilityHandler` wraps `WalV8DurabilityStateMachine`, which wraps `DurabilityCycleRing` + `WalV8ParallelCoordinator`, while `WorkerLocalDurabilityState` sits as an `Option<...>` sidecar on the handler instead of being owned directly.
8. **Cross-Thread `frontier` & `ticket_resources` & `ExtentPendingWakeState` Locks (`leader.rs:307-308, 3340-3638, 12766-12767, 14798, 17147, 18874, 19042`)**: `frontier` (`Arc<Mutex<...>>`) and `ticket_resources` (`Arc<Mutex<BTreeMap<...>>>`) are shared across producer and worker threads; `WalV8ExtentPendingWakeState` bridges the lookahead worker back to `IoWorkerClient::wake()`.

---

## 4. Actionable Code Disposition Inventory

| Category | Target Items (`file:line`) | Action |
| :--- | :--- | :--- |
| **Keep (WorkerLocal Core)** | `WorkerCore<B>` DATA SQE/CQE loop, `GroupSlots`/`GroupPermit`, `WorkerWake`, `run_worker_loop`, `DurabilityCqeHandler` (`worker.rs:1283-1403, 1730-3328, 4408-4770`); `TicketProgressRing`, `WalV8ParallelAdmissionGuard`, `WalV8PreparationReservation`, `WalV8AsyncDurabilityWaiter` (`parallel.rs:320-326, 500-534, 5322-5349`); `WorkerLocalDurabilityState` (`worker_durability.rs:52-75`); `WalV8ExtentPreallocator`, `WalV8ExtentLookaheadWorker`, `WalV8ExtentPendingWakeState` (`leader.rs:3340-5113`) | Keep as core `WorkerLocal` engine. |
| **Keep (Extensible Multi-Group Protocol — Re-qualify in M9)** | `DurabilityCycleRing`, `W2F1` / `W2F2` multi-group inflight durability protocol (`leader.rs:1406-1520, 10544-10930, 11957-12009`), and `WorkerCore::durability_ops` (`worker.rs:1736-1737`), plus necessary `Timer` anomaly-recovery / fallback wake safety | Production remains `W1F1`; clean up unused scheduling policies/duplicate implementations, but **preserve extensible multi-group pipelining** for M9 hardware scaling. |
| **Keep (Segment Fallback)** | `WalV8ParallelOwner` Segment driver thread, `drive_admitted_ticket_end`, `drive_frontier_through`, `prepare/write/sync/publish_durability_cycle` (`leader.rs:364-438, 17298-18785`); `WalV8DurabilityDriver`, `advance_and_snapshot*`, `coalesce_frontier_ready*`, `reserve_frontier*`, `publish_durable_frontier*`, `WalV8ProgressMode::{Eager, Cursor}` (`parallel.rs:85-86, 2138-3844, 4917-5019`) | Retain as explicit `Segment` fallback (and `Caller` until `NativeAsync` is promoted). |
| **Migrate / Merge (M5b — State Convergence)** | 1. Make `WorkerLocalDurabilityState` unconditional in the embedded worker durability state machine; flatten `Handler -> StateMachine -> DurabilityCycleRing` (`leader.rs:10588, 10931, 12757, 12779`).<br>2. Partition `Coordinator` into `Shared Protocol State`, `Resource Accounting`, and `Legacy Driver Execution State` (`TicketState`, `ReadyCursor`, `FoldedDigest` for `Segment`/`Caller`), then stop maintaining `Legacy Driver Execution State` on the `WorkerLocal` path (`parallel.rs:2039, 3531, 3590, 4480-4498, 5062, 5249, 5534-5678`).<br>3. Eliminate the double `allocator.lock()` in `publish_durable_frontier_with_validated_prefix_metrics` (`parallel.rs:3519, 3869`).<br>4. Preserve independent `folded_ticket_end` and `ready_ticket_end` cursors in `advance_from_coordinator_ring_bounded` (`worker_durability.rs:344-474`) while caching immutable per-ticket metadata from the folding pass to avoid redundant ring-cell lock acquisitions. | Small, verifiable PRs under the `<= 3%` TPS / zero CPU-or-P99 regression gate. |
| **Delete / Clean Up (M5c — Legacy & Falsified Experiments)** | 1. `SoloDirect` / `Adaptive` DATA backends (`leader.rs:1255-1326, 5672-8167, 17226-17280`, ~2,500 LOC compiled unconditionally in prod; verify compatibility before removal).<br>2. `RWF_DSYNC` & `SyncFdatasync` (`leader.rs:1668-1705, 10938, 12781, 12804, 13752-13758`, `worker.rs:1239-1243, 4782-4976` — partially un-gated in prod).<br>3. `Writev` DATA SQE coalescing (`leader.rs:1464-1491`, `worker.rs:1506-1515, 1734-1735, 1990-2232, 4936-4947` — partially un-gated in prod).<br>4. `SlidingInitialize` / `OneShot*` extent prep (`leader.rs:610-638, 1223-1251, 2583-2968, 5256-5390`, ~700 LOC bench-only).<br>5. `WalV8WorkerDurabilityStateMode::Coordinator` (`leader.rs:1630-1664, 11241-11389, 12759`), dead `parallel.rs` RFC 033 helpers (`try_frontier_ready_snapshot`, `try_apply_worker_data_groups`, `apply_worker_data_group_and_snapshot`, `try_reserve_frontier_with`), `worker_durability.rs:508-512` (`eligible_ready_prefix`), `InflightAware`/`Fixed*Us` coalescing, redundant bench-only `Timer`-only toggles (while keeping anomaly-recovery/fallback wake safety), `data_submit_ready_order`, and dead-experiment bench counters (`AdaptiveDiagnostics`, `data_dsync_cqe_count`, `data_writev_*`, `extent_policy_scan_diagnostics`). | Delete falsified experiments after M5b state convergence without reducing architectural parallelism. |
| **Defer / Remove Post-M7b** | `FlatCombinerQueue` (`mvcc.rs:42-575, 2371-2487`, ~575 LOC, 13 `unsafe` blocks, `std::process::abort()` in drop) | Keep disabled-by-default (`max_batch=1`) during M5; remove once M7b replaces `SequencerLock` admission. |

---

## 5. Must-Preserve Recovery Protocol, On-Disk Invariants & State Transitions

### 5.1 Immutable On-Disk & Recovery Invariants (`codec.rs`, `digest.rs`, `recovery.rs`, `install.rs`)
- **4096 B WAL Header (`codec.rs:50-145`, `recovery.rs:444-476`)**: V5 magic, `WAL_FORMAT_VERSION_V8`, `header_len=4096`, nonzero 16 B `incarnation` `[128..144]`, CRC32 `[144..148]`, canonical re-encode equality, `header.predecessor == expected_predecessor`. Dual bindings: `physical_header_digest = SHA-256(header_bytes)` and `initial_prefix_digest P_0 = BLAKE3(INIT_DOMAIN || BLAKE3(HEADER_DOMAIN || header_bytes))`.
- **4096 B Aligned Frame Envelope (`codec.rs:20-34, 673-741, 901-937`)**: 4096-aligned offsets `>= 4096`, 64 B header (`TKVW8FR1`, kind `1`=DATA / `2`=FRONTIER, `physical_header_digest`, `frame_offset`, `body_len`, CRC32, zero-filled padding), `frame_record_digest = SHA-256(4096 B frame)`.
- **DATA Frames & Ordered Logical Prefix Link (`codec.rs:223-425`, `digest.rs:80-254`, `recovery.rs:553-721`)**:
  - 24 B fragment header + 48 B logical batch header + V5 entry stream.
  - Strict contiguous `segment_ticket` starting at `0`, contiguous non-interleaved fragments, strictly increasing `commit_ts`, non-decreasing `recorded_at`.
  - Encode-time `entry_digest`, `batch_digest`, and fixed 113 B `prefix_digest_next = BLAKE3(LINK_DOMAIN || prev_prefix_digest || ticket_be || logical_batch_len_be || batch_digest)`.
- **FRONTIER Chain (`codec.rs:744-899`, `recovery.rs:477-496, 1206-1283`)**:
  - Generation-0 FRONTIER MUST occupy offset `4096` with canonical equality.
  - Successor FRONTIERs strictly advance `generation`, `ticket_end`, `durable_end`, `last_commit_ts`, and `previous_frontier_offset` / `previous_frontier_digest` without splitting a later DATA ticket.
- **Active vs Sealed Recovery (`recovery.rs:183-810, 977-1098`, `install.rs:158-360, 524-680`)**:
  - **Active**: backward candidate discovery, forward physical prefix verification (read I/O errors fatal, never authorize fallback), mandatory hard manifest anchors (`anchor.durable_end <= cursor` and `candidate_covers_anchor`), canonical candidate re-encoding, full replay digest re-verification, and fresh-inode normalization (`sync_all` + atomic rename + dir sync).
  - **Sealed / Sealing**: strict validation with zero fallback or rewrite, exact `ImmutableBoundary` and `.seal` sidecar verification, and exact fresh-inode installation.

### 5.2 Lifecycle State Transitions (`native_write.rs`, `mvcc.rs`, `lsm_storage.rs`, `leader.rs`)
- **Normal Async Point Put (`native_write.rs:86-258`)**: `v8_native_preparation` permit (`4` default) → `blocking.run` (`try_read_lease`, `write_v8_parallel_wal_only_staged`: Stage 1 prealloc → Stage 2 `SequencerLock` + `Coordinator` admit → drop prep permit → Stage 3 encode + Worker DATA dispatch) → `commit_wal_ticket_async` → lock-free skiplist insert → `publish_commit_ts_async` → `try_queue_pitr_maintenance_after_write`.
- **Error / Cancellation / Poison**:
  - Pre-admission failure (`admitted == false`) retires/poisons `commit_ts` via `record_wal_append_failure` (`mvcc.rs:1801-1807, 2593`).
  - Post-admission Stage 3 failure (`admitted == true`) poisons via `finish_v8_frame_job` and returns `FatalErr`.
  - Unwind/drop before publication triggers `VersionedCommitUnwindGuard` (`mvcc.rs:717-729`), `WalV8ParallelAdmissionGuard` (`parallel.rs:5322-5326`), or `AdmittedCommit::drop` -> `cancel_admitted_commit` (`native_write.rs:22-34`, `mvcc.rs:1927-1939`) to poison unpublished gaps.
- **Rotation (`lsm_storage.rs:7338-7650, 20857-20919, 21471-21560`)**: Stop MVCC commit admission → `active.sync_wal()` → persist active boundary → lock `pitr_segments -> state_lock -> active_memtable_lock.write()` → `prepare_v8_pitr_seal_for_active_wal` → install `.seal` → `install_pitr_v8_successor` (`close_parallel_wal()` -> `close_segment_driver()` waits for `admitted_ticket_end`, acquires/drops `frontier.lock()`, verifies `!is_poisoned()`).

---

## 6. Staged Convergence Roadmap (`M5a -> M5b -> M5c -> M6 -> M7a -> M7b -> M7c -> M8 -> M9`)

| Stage | Scope | Concrete Code Blockers / Deliverables |
| :--- | :--- | :--- |
| **M5a** | **Architecture Audit** (this doc) | Ownership map, hotspot list, delete/merge/migrate/keep inventory, M5 baseline. |
| **M5b** | **State Convergence** | Unconditional `WorkerLocalDurabilityState`, flatten `Handler -> StateMachine -> CycleRing`, partition `Coordinator` `Legacy Driver Execution State` before removing `WorkerLocal` duplicate maintenance, eliminate double `allocator.lock()`, cache immutable ticket metadata across independent `folded_ticket_end` / `ready_ticket_end` cursors. |
| **M5c** | **Legacy Cleanup** | Delete `SoloDirect`/`Adaptive` (~2,500 LOC, after compatibility verification), `RWF_DSYNC`, `Writev`, `SlidingInitialize`/`OneShot*` (~700 LOC), `Coordinator` embedded durability mode, `InflightAware`/`Fixed*Us`, `data_submit_ready_order`, and dead bench counters, while **retaining** `DurabilityCycleRing` / `W2F1`/`W2F2` multi-group extensibility (production `W1F1`) and necessary `Timer` recovery/wake safety. |
| **M6** | **Rotation Qualification (`>= 30 s`)** | Unblock `prepare_forced_memtable_freeze` (`lsm_storage.rs:20947-20950` hard error on non-empty V8 WAL-full), add time-bounded `--pitr` sustained workload support in `write-perf.rs` (`4984-5002, 6811-6898, 7405-7453`), and qualify `>= 30 s` cross-segment rotation + recovery. |
| **M7a** | **Async Resource Credit** | Move `TicketWindow` condvar wait (`parallel.rs:5062-5117`), `reserve_batch_resources`/`SourceSpoolLimit` (`leader.rs:17003-17036`), and `DirectBufAllocation` fallback (`leader.rs:17093-17095`) out of `SequencerLock` into async pre-admission credits. |
| **M7b** | **Non-blocking Admission** | Replace sync `SequencerLock` (`mvcc.rs:807, 2343`), `recorded_at_high_water` mutex (`mvcc.rs:822, 1670`), and nested coordinator/extent locks with non-blocking admission; converge V8 async batches onto the staged path; retire `FlatCombinerQueue`. |
| **M7c** | **Remove Blocking Executor** | Remove `self.blocking.run` from `write_point_put_native_v8` (`native_write.rs:111-181`), acquire `active_memtable_lock.read_async().await` directly on Tokio task, keep only cold-path rotation/spool-flush (`native_write.rs:221-233`) offloaded. |
| **M8** | **Production Qualification** | Full non-`bench` qualification and `WorkerLocal` (`native_async`) default promotion. |
| **M9** | **Hardware Scalability Qualification** (future direction) | Independently control `CPU` (`16 / 24 / 32 / 48 vCPU`), `SSD` (`4 / 8 / 16`), `Async Tasks` (`128 / 256 / 512`), `Ticket Window` (`128 / 256 / 512`), `Preparation Permit` (`16 / 32 / 64`), and `Durability Window` (`W1 / W2`, extensible) to locate true hardware/software scaling ceilings. |
