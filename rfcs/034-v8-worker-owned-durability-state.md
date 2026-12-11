# RFC 034 — V8 Worker-Owned Durability State

Status: Closed (RFC 034 implementation and evaluation complete; Native Async production-default qualification remains open)

## Motivation & Empirical Evidence

RFC 033 unified the `DATA` `IoWorker` and `SegmentDurabilityDriver` into a single `io_uring` event loop (`rfcs/033-v8-unified-native-async-io-engine.md`). While the unified worker eliminated the dedicated durability thread and delivered lower CPU/put across all workloads, initial U3.1a/U3.1b measurements showed a ~30–39% multi-writer throughput regression relative to `Segment` due to coordinator lock contention and `200 µs` retry backoff.

Four consecutive controlled GCP experiments on `c4-standard-16-lssd` isolated and resolved the retry-backoff portion of that gap:

1. **U3.1a Coalescing A/B** ([U3.1a report](../docs/wal/benchmarks/rfc-033-u3-1a-coalesce-ab-gcp-20261206.md)): Disabling dynamic coalescing recovered only ~2–5% throughput (`Point w=16`: `33,984 -> 34,990` puts/s), ruling out coalescing as the primary bottleneck.
2. **U3.1b Critical-Path Attribution** ([U3.1b report](../docs/wal/benchmarks/rfc-033-u3-1b-critical-path-gcp-20261206.md)): Identified the `200 µs` coordinator retry backoff (`coordinator_retry_wait_ns`, driven by `data_apply_busy_count` and `ready_snapshot_busy_count`) as the leading bottleneck candidate (`153.8–259.1 µs/sync` retry wait).
3. **U3.1c-1 Retry Backoff A/B** ([U3.1c-1 report](../docs/wal/benchmarks/rfc-033-u3-1c-1-retry-ab-gcp-20261206.md)): Reducing `TOYKV_BENCH_V8_WORKER_COORDINATOR_RETRY_US` from `200 µs` to `5 µs` causally recovered **+40.35%** on `Point w=16` (`33,761.5 -> 47,272.8` puts/s), **+30.12%** on `Point w=32` (`46,727.1 -> 61,022.0` puts/s), and **+49.43%** on `Async C16` (`35,020.1 -> 52,288.4` puts/s).
4. **U3.1c-2 Event-Driven Retry A/B** ([U3.1c-2 report](../docs/wal/benchmarks/rfc-033-u3-1c-2-event-retry-ab-gcp-20261206.md)): Waking the worker on coordinator mutex release reduced `ppoll_retry_timeout_count` to `0–7` and pushed `Event 5 µs` to **48,509.1** (`Point w=16`), **61,845.3** (`Point w=32`), and **52,143.8** (`Async C16`) puts/s, beating `Segment` on CPU/put by **-4.92% to -8.18%** across all workloads.

Despite near-zero timer-polling stalls (`ppoll_retry_timeout_count` ~0), `Event 5 µs` still trails same-VM `Segment` throughput by **-7.78% to -10.62%** (`Point w=1`: **-7.71%**), missing the 97% `Segment` target. Three overlapping contributors remain:

| Contributor | Observed Magnitude (U3.1c-2) | Root Cause / Next Step |
| --- | --- | --- |
| Shared `CoordinatorState` contention | `9.0–34.2 µs/sync` retry wait (`6,051–9,262` episodes) | Worker still contends with producers on `Mutex<CoordinatorState>` |
| `io_uring` `Fsync` latency | `40.1–41.2 µs` vs `Segment` `23.7–25.2 µs` (`+16–17 µs`) | Needs independent `io_uring` `Fsync` vs synchronous `fdatasync` A/B |
| Coalescing wait | `24.8–30.9 µs/sync` | Re-evaluate after removing shared-lock contention |

Because these stages can overlap in wall time, they cannot be summed directly; notably, `Point w=1` trails `Segment` by `-7.71%` despite near-zero retry wait. Continuing to tune shared-lock retry wakeups yields diminishing returns. The structural fix is **Worker-owned Durability State**: remove `DATA` completion, ready-prefix tracking, and ordered BLAKE3 digest folding from the producer-shared `Mutex<CoordinatorState>`.

## Non-Goals

- Further tuning of shared-lock retry backoff timers or unlock-notification heuristics.
- Acquiring any blocking `CoordinatorState` mutex on the `IoWorker` event loop.
- Changing V8 on-disk frame formats, BLAKE3 prefix digest rules, active/sealed recovery, PITR boundaries, or MVCC publication/coalescing semantics.

## Architecture

### Current Shared-State Model (RFC 033)

```text
Producers (Sync / Async)
  ├─ Admission / Offset Allocation / Quota ──┐
  └─ Encode & Digest ──► TicketProgressRing ─┼──► Mutex<CoordinatorState> (try_lock contention)
                                             │
IoWorker (worker.rs + leader.rs)             │
  ├─ DATA CQE ──► try_apply_worker_data_groups() ──┘
  ├─ Poll ──────► try_frontier_ready_snapshot()  ──┘
  ├─ Prepare ───► try_reserve_frontier_with()    ──┘
  └─ Publish ───► finish_publish()               ──┘
```

### Target Split-Ownership Model (RFC 034)

```text
Producers (Sync / Async)
  ├─ 1. Admission ──► Mutex<AllocatorState> (next_ticket, next_data_offset, quota)
  │        └─ initializes immutable slot metadata in TicketProgressRing
  ├─ 2. Encode & Digest (outside locks)
  │        └─ publishes (digest_ready, frames_ready) to TicketProgressRing (Release)
  └─ 3. Wait ──► PublicationState (durable_ticket_end + sync/async waiters)
                      ▲
                      │ single publish cycle per Fsync CQE (under frontier.lock())
                      │
IoWorker (worker.rs + leader.rs)
  ├─ Consumes TicketProgressRing (Acquire) + local DATA CQEs (zero shared locks)
  ├─ Worker-local Durability State (uncontended, single-owner):
  │    ├─ pending / completed DATA tickets
  │    ├─ ready_cursor + ordered BLAKE3 digest fold (folded_ticket_end, folded_prefix_digest)
  │    └─ DurabilityPhase state machine
  ├─ FRONTIER Prepare ──► AllocatorState::try_lock() (atomic next_ticket + next_data_offset)
  └─ Fsync Complete ───► finish_publish() under frontier.lock()
                           ├─ retire_prefix() on TicketProgressRing
                           ├─ advance durable_ticket_end + release AllocatorState quota
                           └─ update WalV8ParallelFrontier + wake PublicationState waiters
```

### `CoordinatorState` Ownership Split (`parallel.rs`)

| Current `CoordinatorState` Fields | Target RFC 034 Owner | Synchronization |
| --- | --- | --- |
| `next_ticket`, `next_data_offset`, `reserved_bytes`, `reserved_preparation_bytes`, `outstanding_batch_tickets`, `last_commit_ts`, `last_recorded_at`, `pending_frontier`, `last_frontier_end`, `last_frontier_ticket_end`, `closed` | **`AllocatorState`** (minimal shared admission + `FRONTIER` offset lock) | Producer mutex; `IoWorker` accesses only via non-blocking `try_lock` at `FRONTIER` prepare and once per `finish_publish()` |
| `WalV8BatchAssignment` (`segment_ticket`, `segment_incarnation`, `first_data_offset`, `commit_ts`, `recorded_at`, `physical_header_digest`, `initial_prefix_digest`), `frames_ready`, `digest_ready`, `logical_batch_bytes`, `TicketCellIdentity` | **`TicketProgressRing`** (reused, no new MPSC queue) | Stage 1 reuses existing per-cell `Mutex` (Release/Acquire semantics); retired only on durable publication |
| `tickets` (`data_complete`), `folded_ticket_end`, `folded_prefix_digest`, `ready_cursor`, `completion_batch` | **Worker-local Durability State** | Owned exclusively by `IoWorker` thread (zero locks) |
| `durable_ticket_end`, `durable_prefix_digest`, `durability_generation`, `follower_waiters`, `async_waiters`, `poisoned` | **`PublicationState`** (+ `WalV8ParallelFrontier` under `frontier.lock()`) | Updated once per sync cycle in `finish_publish()` (and on poison) |

## Concurrency Protocols

### 1. Progress Ring Protocol (Reusing `TicketProgressRing`)

In the existing codebase (`kv-engine/src/wal/v8/parallel.rs` and `leader.rs`), `admit_prepared_point_batch()` runs **before** `job.finish()` encodes frames, computes the BLAKE3 entry digest, and marks frames ready. Therefore, RFC 034 does **not** add an admission-time MPSC `AdmittedTicketDesc` queue; instead, it reuses the existing `TicketProgressRing` as the single producer-to-worker handoff channel.

#### Slot Layout & Lifecycle States

Each cell at `ticket % capacity` transitions strictly through four states:

1. **`Empty`**: Default zeroed payload (`identity: None`, `assignment: None`, `logical_batch_bytes: None`, `reserved_bytes: 0`, `frame_buffer_bytes: 0`, `write_class: None`, `digest_ready: None`, `frames_ready: false`).
2. **`Admitted`**: Written during admission while holding `AllocatorState`. Stores immutable admission metadata by reusing `WalV8BatchAssignment` directly (`segment_ticket`, `segment_incarnation`, `first_data_offset`, `commit_ts`, `recorded_at`, `physical_header_digest`, `initial_prefix_digest`) alongside `TicketCellIdentity { segment_incarnation, ticket }`, `logical_batch_bytes`, `reserved_bytes`, `frame_buffer_bytes`, and `write_class`—providing every field needed by `prepare_durability_cycle_nonblocking_with()` without inventing a partial descriptor.
3. **`EncodedReady`**: Written by the producer after `job.finish()` completes outside `AllocatorState`. Publishes `digest_ready: Some(WalV8DigestReady)` and `frames_ready: true`.
4. **`Retired`**: Validated and reset back to `Empty` exclusively during `finish_publish()` (`retire_prefix(old_durable_ticket_end, new_durable_ticket_end)`).

#### Synchronization Strategy (Two-Stage)

`TicketProgressCell` currently wraps `Mutex<TicketProgressPayload>` (per-cell mutex, not lock-free). RFC 034 explicitly splits ring synchronization into two stages:

- **Stage 1 (U4.1–U4.3)**: Reuse the existing per-cell `Mutex<TicketProgressPayload>` unchanged so that the performance effect of eliminating global `CoordinatorState` lock contention is isolated cleanly.
- **Stage 2 (Deferred, conditional)**: Optimize per-cell synchronization (e.g., lock-free slot state) **only if** post-U4.3 profiling shows per-cell `Mutex` contention is a measurable bottleneck. Do not rewrite Ring synchronization and Durability State ownership simultaneously.

#### Memory Ordering (`Release` / `Acquire`)

- **Admission -> `IoWorker`**: Admission writes the immutable metadata fields (`identity`, `assignment: WalV8BatchAssignment`, `logical_batch_bytes`, `reserved_bytes`, `frame_buffer_bytes`, `write_class`) and publishes the `Admitted` state with `Ordering::Release` (via per-cell lock release).
- **Producer Encode -> `IoWorker`**: After frame encoding and digest computation finish, the producer writes `digest_ready` and sets `frames_ready = true` with `Ordering::Release` (via `publish_digest_and_frames_ready` / `publish_digest` / `mark_frames_ready`).
- **`IoWorker` Consumption**: `IoWorker` loads the cell state with `Ordering::Acquire` (via per-cell lock acquire) before reading `identity`, `assignment`, `logical_batch_bytes`, `digest_ready`, and `write_class`, guaranteeing it observes all immutable admission metadata and the complete `WalV8DigestReady` before folding into Worker-local `folded_prefix_digest` and advancing Worker-local `ready_cursor`.

#### Ticket Incarnation & ABA Protection

- Every admission stamps `TicketCellIdentity { segment_incarnation, ticket }`.
- Every producer publish, `IoWorker` read, and `retire_prefix` validates exact equality against `self.segment_incarnation` and the expected `ticket` (`durable_ticket_end + offset`).
- Any mismatch (stale ticket from an earlier wrap or foreign segment incarnation) immediately triggers poison.

#### Slot Reuse Rule

- Reusing a ring slot at `new_ticket % capacity` requires the slot's **previous** occupant to be strictly below the durable boundary (`old_ticket < durable_ticket_end`, i.e., for `new_ticket >= capacity`, `new_ticket - capacity < durable_ticket_end`, equivalently `new_ticket - durable_ticket_end < capacity`) **and** already cleared to `Empty` by `retire_prefix()`.
- Admission enforces this capacity bound under `AllocatorState` quota/in-flight limits and calls `ensure_free(new_ticket)` before writing `Admitted`.
- `finish_publish()` runs `retire_prefix(old_durable_ticket_end, new_durable_ticket_end)` **before** releasing `reserved_bytes` / `outstanding_batch_tickets` in `AllocatorState`, guaranteeing no producer can observe freed quota and reuse a slot before `IoWorker` has cleared it.

#### Poison Protocol on the Ring

- On any validation error, digest mismatch, or I/O error, `poison_locked` / `poison_and_wake()` sets `COORDINATOR_FLAG_POISONED` in `lifecycle_flags` (`Ordering::Release`) and stores `true` into `TicketProgressRing::poisoned` (`Ordering::Release`).
- Producers check `poisoned` (`Ordering::Acquire`) on admission and on `publish_digest` / `mark_frames_ready`, failing fast if set.
- `IoWorker` checks `poisoned` (`Ordering::Acquire`) before polling or folding, aborts any in-flight `DurabilityPhase`, clears local pending queues, and wakes all waiters.

### 2. Minimal Shared `AllocatorState` for `FRONTIER` & `DATA` Ordering

`next_ticket` and `next_data_offset` **cannot** be split into independent atomics. In `reserve_frontier_with_locked()` (`kv-engine/src/wal/v8/parallel.rs`), preparing a `FRONTIER` frame requires atomically snapshotting a consistent pair:

- `preceding_ticket_end = state.next_ticket`
- `frame_offset = state.next_data_offset`
- `frontier_end = frame_offset + FRAME_LEN_U64 <= max_file_size`
- `state.next_data_offset = frontier_end`
- `state.pending_frontier = Some(reservation)`

If `next_ticket` and `next_data_offset` were updated independently, a concurrent producer could allocate a `DATA` ticket `< preceding_ticket_end` at a physical offset `> frame_offset`, violating the physical boundary invariant (`last_frontier_ticket_end` monotonicity and non-splitting of `DATA` tickets by a `FRONTIER` marker).

RFC 034 therefore retains a minimal shared `Mutex<AllocatorState>` containing only:
- Ticket/offset cursor: `next_ticket`, `next_data_offset`
- Quota & lifecycle: `reserved_bytes`, `reserved_preparation_bytes`, `outstanding_batch_tickets`, `last_commit_ts`, `last_recorded_at`, `closed`
- `FRONTIER` reservation state: `pending_frontier`, `last_frontier_end`, `last_frontier_ticket_end`

**`FRONTIER` space reservation**: Admission retains the existing per-undurable-ticket `FRONTIER` marker space reservation formula (`kv-engine/src/wal/v8/parallel.rs`):
`reserved_frontier_bytes = (next_ticket - durable_ticket_end - u64::from(pending_frontier.is_some())) * FRAME_LEN_U64`, enforcing `data_end + reserved_frontier_bytes <= max_file_size` so every admitted ticket retains space for its own `FRONTIER` marker until durable.

**Access discipline**:
- Producers acquire `AllocatorState` only for fast admission/offset/quota accounting (and admission-quota wakeups).
- `IoWorker` accesses `AllocatorState` **exclusively via non-blocking `try_lock`** during `FRONTIER` prepare (to reserve `frame_offset` + `preceding_ticket_end` and install `pending_frontier`), and once per completed `Fsync` cycle during `finish_publish()` to clear `pending_frontier`, advance `last_frontier_end` / `last_frontier_ticket_end`, and release quota.
- `DATA` completion tracking, `ready_cursor`, `folded_ticket_end`, `folded_prefix_digest`, `completion_batch`, and sync/async waiters are **completely removed** from `AllocatorState`, eliminating `data_apply_busy_count` and `ready_snapshot_busy_count`.

### 3. Durable Publication Linearization Point & RFC 033 Barrier Protocol

#### `PublishPending` State & Non-Blocking Retry Protocol

Because `IoWorker` accesses shared publication locks (`frontier`, `AllocatorState` / Coordinator, `PublicationState`) exclusively via non-blocking `try_lock()`, an `Fsync` CQE can complete while a producer holds one of those locks. The existing `finish_publish()` consumes `PendingDurabilityCycle` in a single shot and must be updated to support non-destructive retries:

1. **Transition to `PublishPending`**: When the `Fsync` CQE succeeds, the Worker transitions to `DurabilityPhase::PublishPending` while **retaining** `PendingDurabilityCycle`.
2. **Non-blocking lock acquisition**: The Worker attempts `try_lock()` on the required publication locks in fixed lock order (`frontier` -> `AllocatorState` -> `PublicationState`).
3. **On `try_lock` failure (`WouldBlock`)**: **Keep `PendingDurabilityCycle` intact**, perform **zero** resource retirement, **zero** Progress Ring retirement, **zero** `durable_ticket_end` advance, and **never** re-submit `Fsync`. Return to the event loop and retry `PublishPending` on the next unlock notification or fallback timer wakeup.
4. **On full lock acquisition**: Execute the irreversible publication steps below atomically, consume `PendingDurabilityCycle`, drop locks, and wake waiters outside the locks.

#### Linearization Order

`WalV8WorkerDurabilityHandler::finish_publish()` (`kv-engine/src/wal/v8/leader.rs`) inherits RFC 033's `frontier.lock()` publication barrier and executes the following strict linearization order once all publication locks are held:

1. **Acquire `frontier.lock()`**: Held across the entire publication step so concurrent `sync()`, `close_segment_driver()`, segment rotation, and PITR readers never observe an advanced `durable_ticket_end` paired with a stale `WalV8ParallelFrontier`.
2. **Retire pre-publish ticket resources**: Call `retire_frontier_resources_from` for `[first_ticket, ticket_end)`.
3. **Retire Progress Ring prefix**: Call `progress_ring.retire_prefix(old_durable_ticket_end, reservation.ticket_end)` to validate and reset `[old_durable_ticket_end, reservation.ticket_end)` to `Empty` **before** releasing admission quota.
4. **Linearization point (atomic durable visibility + quota release)**:
   - Update `AllocatorState`: clear `pending_frontier`, advance `last_frontier_end` and `last_frontier_ticket_end`, and subtract the retired prefix's `reserved_bytes` and `outstanding_batch_tickets`.
   - Update `PublicationState`: advance `durable_ticket_end = reservation.ticket_end`, `durable_prefix_digest = reservation.prefix_digest`, and `durability_generation`.
   - Call `progress.mark_durable(cycle.ticket_end)`.
5. **Update `WalV8ParallelFrontier` & retire guards**: Disarm/retire producer guards (`retire_frontier_guards_from`), update `frontier.frontier`, `frontier.offset`, `frontier.digest`, and `frontier.last_sync_latency`, and call `cycle_guard.complete()`.
6. **Release locks & wake waiters**: Drop `frontier.lock()` (and `AllocatorState` / `PublicationState` locks), then wake covered sync `Condvar` followers and `WalV8AsyncDurabilityWaiter` futures outside the locks.

#### Rotation, PITR, `sync()`, and `close()` Visibility

Segment rotation, PITR archive/catalog readers, `sync()`, and `close()` synchronize on `frontier.lock()` and read `(durable_ticket_end, WalV8ParallelFrontier)` together inside that barrier. Because `finish_publish()` holds `frontier.lock()` from step 1 through step 5, no external observer can see a torn state where `durable_ticket_end` has advanced while `WalV8ParallelFrontier` still reflects the previous cycle.

#### Poison Atomicity & Deadlock Freedom

- **Fixed lock order**: Whenever multiple locks are acquired, the strict total order is `frontier` -> `AllocatorState` -> `PublicationState` (never reversed; `IoWorker` never blocks on `AllocatorState` during event-loop polling).
- **Terminal poison broadcast**: Setting `COORDINATOR_FLAG_POISONED` (`Release`) + `TicketProgressRing::poisoned` (`Release`) simultaneously:
  1. Rejects all new admissions and quota waits in `AllocatorState`.
  2. Aborts `IoWorker` scheduling, clears local `pending_data_completions`, and terminates the active durability cycle.
  3. Wakes all blocked admission waiters, sync `Condvar` followers, `WalV8AsyncDurabilityWaiter` futures, and segment-driver waiters so no thread or task can hang indefinitely.
- **In-flight SQE/CQE buffer safety**: On poison, any already-submitted `io_uring` SQEs (`DATA` writes, `FRONTIER` writes, `Fsync`) **must** have their CQEs safely drained before releasing or freeing kernel-referenced buffers.

## Phased Implementation Plan

Every functional stage (**U4.1b**, **U4.2**, **U4.3**) is gated by a **per-stage same-host GCP A/B** against `Event 5 µs` and `Segment` rather than deferring measurement until the end.

### U4.0 — Concurrency Protocol Specification
- Finalize the Progress Ring (`Release`/`Acquire`, incarnation/ABA, slot reuse, poison), minimal `AllocatorState`, and `finish_publish()` barrier/poison protocols in this RFC and cover protocol invariants with unit tests.

### U4.1a — Worker-Local State Machine with Shadow Validation (Test / Diagnostic Only)
- Implement Worker-local `DATA` completion, `ready_cursor`, ordered BLAKE3 digest fold, and **`ValidatedReadyPrefix`** construction alongside the existing `CoordinatorState` path under test/diagnostic shadow assertions to verify bit-for-bit equivalence on every ticket and prefix digest.
- **Explicit rule**: U4.1a is strictly for correctness validation and is **never** used for formal performance benchmarking.

### U4.1b — Atomic Cutover of `DATA` Completion + Ready Cursor + Digest Fold + `ValidatedReadyPrefix`
- Introduce the immutable Worker-produced **`ValidatedReadyPrefix`** (`ticket_start..ticket_end`, `prefix_digest: WalV8Digest`, `tail_assignment: WalV8BatchAssignment`, `reserved_bytes`, `data_bytes`, `batch_ticket_count`).
- Cut over `IoWorker` to Worker-owned `DATA` completion, `ready_cursor`, and ordered BLAKE3 digest fold as the single source of truth in one atomic step (never copying completions back into `CoordinatorState`), and simultaneously update both `reserve_frontier_with_locked()` and `publish_durable_frontier_with_metrics()` to consume `ValidatedReadyPrefix` instead of `state.ready_cursor`, `state.tickets`, or `ticket.prefix_digest_after`.
- Eliminates `data_apply_busy_count` and `ready_snapshot_busy_count` while keeping `CoordinatorState` responsible only for admission allocation and quota until U4.2/U4.3.
- Gate: unit/chaos tests + same-host GCP A/B (`Point w=1`, `Point w=16`, `Point w=32`, `Async C16`, `Batch16`, `Batch64`).

### U4.2 — Minimal `AllocatorState` for `FRONTIER` Allocation
- Shrink the admission/`FRONTIER` shared critical section to `AllocatorState`, preserving atomic `(next_ticket, next_data_offset)` snapshots and non-blocking Worker `try_lock` while minimizing `frontier_prepare_busy_count`.
- Gate: unit/chaos tests + same-host GCP A/B.

### U4.3 — Publication, Quota & Waiter Separation
- Decouple `PublicationState` (durable watermark + sync/async waiters) from `AllocatorState` while enforcing the `frontier.lock()` publication barrier, ring-retire-before-quota-release ordering, and deadlock-free poison broadcast.
- Gate: unit/chaos tests + same-host GCP A/B.

### U4.4 — Independent `io_uring` `Fsync` vs Synchronous `fdatasync` Diagnostic A/B
- Bench-only diagnostic experiment (can run **ahead of or in parallel with** U4.1–U4.3) on `Point w=1` and `Point w=16` comparing `io_uring` `opcode::Fsync` against synchronous `fdatasync` to isolate how much of `Point w=1` (`-7.71%`) and the `+16–17 µs` `fsync` delta is inherent to `io_uring` `Fsync` vs worker-loop scheduling.
- **Explicit rule**: Synchronous `fdatasync` is **diagnostic-only** and is not proposed as a production replacement on the unified `io_uring` worker loop.

### U4.5 — Full Sync + Async Qualification & Coalescing Re-Evaluation
- Run full same-host qualification on `c4-standard-16-lssd` across `Point w=1`, `Point w=16`, `Point w=32`, `Async C16` (plus high-concurrency async `C = 32..128`), and **`Batch16` / `Batch64` non-regression gates**.
- Re-evaluate `worker_coalesce_mode` (`dynamic` vs `off`) once shared-lock contention is eliminated.

### U4.6a — Admission Bottleneck Diagnosis (PR #669, Merged)
- Isolated custom global allocator instrumentation behind `bench-alloc` and ran two 18-run qualification rounds (Phase A + Phase A2).
- `OFF` CPU/put overhead passed the `+2%` gate (`-0.31%` at `Point8`, `+0.31%` at `Point16` in Phase A2); `ON` overhead remained ~`+9.5%`, so diagnostic runs are directional attribution only rather than formal throughput scores.
- Both rounds consistently identified `mvcc_sequencer` as the dominant Producer lock (`53.3%–54.6%` contention at `Point16`, `2,106–2,310 ms` cumulative wait per 100k puts, `10.15–10.68 µs` hold, with Admission accounting for `8.06–8.52 µs` ≈ `79.8%` of hold).

### U4.6b — Off-Sequencer Resource Reservation (PR #670 Unmerged / PR #672 Report Merged — Explicitly Abandoned)
- Evaluated moving `reserve_batch` + buffer preallocation outside `mvcc_sequencer` behind `TOYKV_BENCH_V8_POINT_PRERESERVE=1` in an 80-run same-host GCP A/B ([report](../docs/wal/benchmarks/rfc-034-u4-6b-off-sequencer-reservation-80-gcp-20261209.md)).
- Mechanism achieved `100%` hit and consumption across all 40 `ON` runs and reduced `mvcc_sequencer` Hold by `-44.5%` and Wait by `-40.6%` at `Point16`, but observed contention shifted to `reservation_owner` (`5.83×` wait, `106.34 → 620.12 ms`) and `frame_finish` / `v8_frames_ready_submit` wall time increased (`+4.08 µs` / `+3.88 µs`), missing throughput targets (`Point16 Segment +1.28%`, `Point16 Short -0.74%`).
- **Status: Explicitly abandoned.** PR #670 remains an unmerged experimental branch and is not pursued further.

### U4.6c — Ready Submit Critical-Section Reduction (PR #673, Merged)
- Moved `signal_worker_if_waiting()` and `consume_extent_source_credit()` out of `self.submission.lock()` on the ordered single-frame and ready-ticket paths, added an atomic `prepared_end_atomic` / `failed_atomic` fast path on `WalV8ExtentPreallocator`, coalesced `release_extent_slack` in 64 KiB batches with `in_flight_detached_slack_releases` + unconditional quota retry, and added `V8DataSubmission` mutex diagnostics.
- Verified in a 40-run A/B + 8-run `diag-s64` ([report](../docs/wal/benchmarks/rfc-034-u4-6c-ready-submit-40-gcp-20261209.md)) and a 104-run confirmation/regression matrix ([report](../docs/wal/benchmarks/rfc-034-u4-6c-ready-submit-reg-104-gcp-20261210.md)): `9/12` throughput wins, `11/12` CPU/put wins, and `8/12` P99 wins; `diag-s64` confirmed lock-acquisition reductions (`ExtentPrep -99.5%`, `ExtentState -56.9%`, and in the instrumented `reservation_owner` `-93.3%` and `resource_ledger` `-93.7%` categories, which are distinct from `reservation_owner_admission` / `resource_ledger_admission` rather than total Owner/Ledger lock acquisitions), `SubmissionHold` `6.82 → 4.18 µs`, and `ReadySubmit` CPU `6.41 → 5.44 µs`.

### U4.6d — Producer → Worker Submission Path & `GroupPermit` Atomic Retirement (PR #674, Merged)
- Moved `ensure_extent_prepared_through` outside `self.submission.lock()`, guarded `frames_ready.notify_all()` on `submission.packing`, eliminated intermediate `Vec` allocations and moved worker wake + allocation-unit-safe coalesced credit transfer outside `self.submission.lock()` in `submit_group_locked` / `drain_ready_locked`, removed `ArcSwapOption::load_full()` on hot submission paths, and moved `GroupSlots::active_groups` to `AtomicUsize` + `capacity_waiters` so `GroupPermit::drop` avoids mutex acquisition when uncontended.
- Verified in a 60-run A/B + 12-run `diag-s64` ([report](../docs/wal/benchmarks/rfc-034-u4-6d-submission-path-60-gcp-20261210.md)) and a 40-run component ablation + 20-run V7 regression ([report](../docs/wal/benchmarks/rfc-034-u4-6d-ablation-v7-reg-60-gcp-20261210.md)): `v8_data_submission` Wait dropped `-94.7%` to `-96.4%` (`658.34 → 23.98 ms` at `Point16`, `786.96 → 30.51 ms` at `Point32`), Hold dropped `-44.5%` to `-57.4%`, Contended dropped `-48.6%` to `-63.1%`, and V7 regression was clean (`v7-w16-point -0.11%`, `v7-batch16 -0.61%`).
- **Remaining performance risks**: End-to-end ≥3% targets were not met (`mvcc_sequencer` Wait at `1.93 s` / `12.22 s` per 100k puts at `Point16` / `Point32` is now `401×` `v8_data_submission` Wait at `Point32`), and `w8-point` `Segment` showed a P99 regression in both rounds (`+10.64%` in `ab-60`, `+5.59%` in `ablation-40`) that remains open to monitor.

### U4.6e — MVCC Admission Critical-Section Optimization Design (Final Optimization Stage of RFC 034)
- Based on U4.6d `diag-s64` (`Point32 Short` Head), Producer `sequencer_hold_cpu` is **`12.05 µs`** (`commit_setup = 0.81 µs`, `admission = 9.28 µs`, `hold - setup - admission = 1.95 µs`), broken down inside `admission` as:
  - `admit_reserve_resources`: `1.67 µs`
  - `admit_data_buffer_acquire`: `0.57 µs`
  - `admit_coordinator_enter_and_alloc_lock`: `1.26 µs`
  - `admit_register_callback`: `0.61 µs`
  - `admit_ticket_publish_and_signal`: `0.78 µs`
  - Unattributed inside `admission` (wrapper dispatch, `WalV8ParallelOwner` / `Wal` bookkeeping, `pitr_reserved_end`, `Arc` / allocation overhead): `4.32 µs`
- **Design rule**: Do **not** implement all four items together, and do **not** repeat #670's lock-shifting pattern (never pre-acquire shared Quota outside `mvcc_sequencer`). Start with targeted attribution of the `4.32 µs` unattributed `admission` slice (plus the `1.95 µs` `hold - setup - admission` slice) before committing to E3/E4. Rank by expected work reduction and validate incrementally one item (or tightly scoped pair) at a time:
  1. **E1 — Eliminate repeated Extent Policy Registration (PR #678, Merged)**: Added atomic `last_lookahead_extent_start` fast path + admission sub-stage attribution ([E1 report](../docs/wal/benchmarks/rfc-034-u4-6e-e1-extent-policy-48-gcp-20261210.md)).
  2. **E2 — Pre-compute Resource Charge outside `mvcc_sequencer` (Skipped)**: Skipped at closeout after E1/E3/E4 measurements showed diminishing returns relative to the `9.5 µs` target.
  3. **E3 — Reduce Reservation Owner / Ledger & Coordinator redundant management (PR #679, Merged)**: Added `changed_waiters`-guarded coordinator wakeup, borrowed `profile.load()`, removed dead V8 `pitr_reserved_end.lock()`, and coalesced durable reservations ([E3 report](../docs/wal/benchmarks/rfc-034-u4-6e-e3-ablation-76-gcp-20261210.md)).
  4. **E4 — Reduce Admission memory allocations & `Arc` operations (PR #680, Merged)**: Retained borrowed `&'a WalV8ParallelWriter` in `WalV8FrameJob` and power-of-two `round_up`; reverted Lazy `WalV7BatchOperationHandle` after ablation showed a V7 CPU/put trade-off ([E4 report](../docs/wal/benchmarks/rfc-034-u4-6e-e4-ablation-76-gcp-20261210.md)).

## Correctness Invariants & Testing Strategy

- **Ordered visibility**: Ticket `k` becomes `ready` only after all tickets `< k` have completed `DATA` writes, `TicketProgressRing` `Acquire` reads, and ordered BLAKE3 prefix folding.
- **Physical boundary monotonicity**: Every `FRONTIER` reservation atomically snapshots `(next_ticket, next_data_offset)` under `AllocatorState` and advances `last_frontier_end` monotonically without splitting any later `DATA` ticket.
- **Slot-retire-before-quota-release**: `retire_prefix()` clears retired ring cells before `AllocatorState` releases `reserved_bytes` / `outstanding_batch_tickets`.
- **Zero blocking on `IoWorker`**: The `IoWorker` event loop never blocks on `AllocatorState` or `PublicationState` locks.
- **Verification gates**: Unit tests for out-of-order `DATA` completion, ring incarnation/reuse, and poison propagation; `write-perf` schema/stability checks; AddressSanitizer/LeakSanitizer (`Safety` CI); and chaos/failpoint crash-recovery tests.

## Experimental Baselines & Qualification Gates

RFC 034 uses **`Unified Event-driven 5 µs`** (from U3.1c-2) as the primary regression baseline and same-VM **`Segment`** as the reference control.

The targets below are **stretch challenge goals** (not performance predictions), paired with preserving the existing CPU/put advantage over `Segment` and passing **`Batch16` and `Batch64` non-regression gates** (**throughput regression ≤ 3%** and **CPU/put increase ≤ 3%** vs same-host `Event 5 µs` / `Segment` control):

| Workload | Current `Event 5 µs` (puts/s) | Same-VM `Segment` (puts/s) | Challenge Target / Gate |
| --- | ---: | ---: | --- |
| `Point w=1` | 6,565 | 7,133 | 8,000 puts/s (stretch) |
| `Point w=16` | 48,509 | 54,674 | 65,000 puts/s (stretch) |
| `Point w=32` | 61,845 | 66,975 | 80,000 puts/s (stretch) |
| `Async C16` | 52,144 | 57,276 | 65,000 puts/s (stretch) |
| `Batch16` | — (same-host control) | — (same-host control) | Non-regression gate (tput drop ≤ 3%, CPU/put Δ ≤ +3%) |
| `Batch64` | — (same-host control) | — (same-host control) | Non-regression gate (tput drop ≤ 3%, CPU/put Δ ≤ +3%) |

## Exit Criteria (RFC 034 Closeout Gate)

RFC 034 closes after **U4.6e** validation without extending into an open-ended micro-optimization cycle or starting RFC 035 prematurely. All Exit Criteria performance gates are evaluated via **same-host paired Base vs Head** A/B on the same GCP VM; the U4.6d Head numbers below are reference baselines only and must never be used for cross-VM comparisons. The following are **proposed acceptance targets** for `Point32 Short` (not predicted gains):

| Metric | `Point32 Short` Reference Baseline (U4.6d Head) | Proposed Acceptance Target (Same-Host Paired A/B) |
| --- | ---: | --- |
| `Sequencer Hold CPU` | `12.05 µs` | `≤ 9.5 µs` |
| `CPU/put` | `61.71 µs` | Reduce by `≥ 3%` |
| `Throughput` | `68,349 puts/s` | Increase by `≥ 5%` |
| `Correctness` | All CI green | Maintain all CI green (unit, integration, sanitizers, rolling, coverage, typos) + no V7/Batch regression |

## Closeout Evaluation & Final Decision (2026-12-11)

RFC 034 is **closed as an implementation and evaluation stage**, not as completion of the Native Async production-default goal, following the **194-run same-host GCP closeout matrix** ([closeout report](../docs/wal/benchmarks/rfc-034-closeout-194-gcp-20261211.md)):

- **U4.6e Acceptance (`Point32 Short`, `final_head` `43922429` vs `u46d_head` `9e534230`)**:
  - Throughput: **`+6.20%` (`5/5` wins)** (`68,104.3 → 72,622.7 puts/s`) — **Met** (`≥ +5%`).
  - CPU/put: **`-2.43%` (`5/5` wins)** (`61.01 → 59.82 µs`) — **Missed** (`≥ -3%`).
  - `Sequencer Hold CPU` (`diag-s64`, reported same attribution probes; exact E1-disabled build recipe not yet documented, so attribution is directional): `13.023 → 12.063 µs` (`-7.38%`), `sequencer_wait_wall` `116.787 → 85.535 µs` (`-26.76%`) — **Missed** (`≤ 9.5 µs`).
  - `Batch16` / `Batch64` non-regression & CI: **Met**.
- **RFC 034 Stretch Goals**: Missed on `Point1` (`6,405.8/s` Short / `6,890.0/s` Segment vs `8,000/s`), `Point16` (`53,926.2/s` / `56,462.2/s` vs `65,000/s`), `Point32` (`72,028.2/s` / `72,224.0/s` vs `80,000/s`), and `Async C16` (`54,628.6/s` / `60,638.0/s` vs `65,000/s`).
- **Interim Default Strategy Decision**:
  - **`V8 Segment` remains the interim production default**: It leads `V8 Short` on throughput and paired P99 across `Point1`, `Point8`, `Point16`, and `Mixed`, and on throughput across `Async C16–C128`; Short has lower paired P99 at Async C32/C64. Point32 throughput is effectively tied (`-0.05%` for Short). Segment improves V7 Point1–32 throughput (`+4.9%` to `+16.2%`) and Batch16 (`+56.1%` TP, `-41.3%` P99), but V7 retains its Point1 tail-latency advantage.
  - **Native Async remains the intended production default after qualification.** Short remains bench-only experimental at this stage. It delivers strong CPU/put savings (`-9.75%` to `-16.70%` vs `V8 Segment` on Point/Mixed) and `Batch16` gains (`+7.33%` TP, `-24.73%` P99), but must close the low/mid-concurrency throughput and tail-latency gaps before default promotion.
- **Next-Step Boundary**: End RFC 034 micro-optimization work, not Native Async development. The proposed RFC 035 should first diagnose the Native Async-specific durability pipeline gap against Segment, then evaluate measured opportunities in linked FRONTIER/Fsync submission, next-cycle preparation and worker blocking without changing durability guarantees. Keep unified worker-local io_uring; Hybrid and synchronous fdatasync are not the target. MVCC Sequencer / Admission architecture remains a separate shared bottleneck to address if justified, not a prerequisite to targeted pipeline diagnosis. The follow-up must define default-switch throughput, CPU, tail-latency and correctness gates; see the proposed criteria in the closeout report. Do not retire Segment until promotion and operational validation succeed.
