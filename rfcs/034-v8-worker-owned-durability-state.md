# RFC 034 — V8 Worker-Owned Durability State

Status: Proposed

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
  └─ Admission / Offset Allocation / Quota ──┐
                                             ├──► Mutex<CoordinatorState> (try_lock contention)
IoWorker (worker.rs + leader.rs)             │
  ├─ DATA CQE ──► try_apply_worker_data_groups() ──┘
  ├─ Poll ──────► try_frontier_ready_snapshot()  ──┘
  ├─ Prepare ───► try_reserve_frontier_with()    ──┘
  └─ Publish ───► finish_publish()               ──┘
```

### Target Split-Ownership Model (RFC 034)

```text
Producers (Sync / Async)
  ├─ Admission / Offset Allocation / Quota (AdmissionState)
  │    └─ emits immutable AdmittedTicketDesc on admission (lock-free SPSC/MPSC queue)
  └─ Waiter Wakeup / Durable Prefix Watermark (PublicationState)
       ▲
       │ single publish_durable() per sync cycle (only when Fsync CQE completes)
       │
IoWorker (worker.rs + leader.rs)
  ├─ Worker-local Durability State (uncontended, single-owner):
  │    ├─ pending / completed DATA tickets
  │    ├─ ready_cursor + ordered BLAKE3 digest fold (folded_ticket_end, folded_prefix_digest)
  │    └─ DurabilityPhase state machine
  └─ Independent FRONTIER Physical Allocation Coordination
       └─ reserves aligned FRONTIER frame offset without blocking on admission or waiter locks
```

### `CoordinatorState` Ownership Split (`parallel.rs`)

| Current `CoordinatorState` Fields | Target RFC 034 Owner | Synchronization |
| --- | --- | --- |
| `next_ticket`, `next_data_offset`, `last_commit_ts`, `last_recorded_at`, `reserved_bytes`, `reserved_preparation_bytes`, `outstanding_batch_tickets`, `closed` | **Admission & Quota State** | Producer admission mutex / atomics; streams immutable `AdmittedTicketDesc` to Worker |
| `tickets` (`data_complete`, `frames_ready`, `digest_ready`), `folded_ticket_end`, `folded_prefix_digest`, `ready_cursor`, `completion_batch` | **Worker-local Durability State** | Owned exclusively by `IoWorker` thread (zero locks) |
| `pending_frontier`, `last_frontier_end`, `last_frontier_ticket_end` | **FRONTIER Allocation State** | Independent lightweight coordination decoupled from admission & waiters |
| `durable_ticket_end`, `durable_prefix_digest`, `durability_generation`, `follower_waiters`, `async_waiters`, `poisoned` | **Publication & Waiter State** | Updated once per sync cycle in `finish_publish()` (and on poison) |

## Phased Implementation Plan

### U4.1 — Worker-Local `DATA` Completion
- Keep `DATA` group completion accounting inside `WalV8WorkerDurabilityHandler` instead of calling `try_apply_worker_data_groups()` on `Mutex<CoordinatorState>` after `DATA` CQEs.
- Eliminate `data_apply_busy_count` retries completely.

### U4.2 — Worker-Local Ready Cursor & Ordered Digest Fold
- On admission, producers enqueue immutable ticket descriptors (`ticket`, `first_data_offset`, `frame_buffer_bytes`, `commit_ts`, `recorded_at`, entry digest) to the Worker.
- Move `ready_cursor`, `folded_ticket_end`, and `folded_prefix_digest` into Worker-owned state so `ready_snapshot_busy_count` retries are eliminated and `poll_schedule` inspects local memory directly.

### U4.3 — Independent `FRONTIER` Allocation Coordination
- Separate `FRONTIER` physical offset reservation (`pending_frontier`, `last_frontier_end`, `last_frontier_ticket_end`) from the admission/waiter lock so `frontier_prepare_busy_count` cannot stall behind producer admission or waiter registration.
- Preserve the physical boundary invariant: `previous_frontier_end <= durable_end <= reservation.frame_offset` and `last_frontier_ticket_end` monotonicity so a durable `FRONTIER` marker never splits a later `DATA` ticket.

### U4.4 — Durable Publication, Quota Release & Waiter Wakeup
- Keep `finish_publish()` as a single bounded handoff per completed `Fsync` cycle: advance `durable_ticket_end` / `durable_prefix_digest`, retire ticket resources and quota reservations in ticket order, and wake covered sync `Condvar` followers and `WalV8AsyncDurabilityWaiter` futures outside the lock.
- Ensure poison propagation (`poison_locked` / `poison_and_wake`) remains deterministic and deadlock-free across all split states.

### Orthogonal Diagnostic — `io_uring` `Fsync` vs Synchronous `fdatasync` A/B
- Run an isolated, bench-only A/B comparing `io_uring` `opcode::Fsync` against synchronous `fdatasync` (e.g., on `Point w=1` and `Point w=16`) to measure how much of the remaining `~16–17 µs` `fsync` delta and `Point w=1` `-7.71%` gap is inherent to `io_uring` `Fsync` vs worker-loop scheduling.

### U4.5 — Full Sync + Async Qualification & Coalescing Re-Evaluation
- Qualify the complete RFC 034 pipeline on `c4-standard-16-lssd` across `Point w=1`, `Point w=16`, `Point w=32`, and `Async C16` (plus high-concurrency async `C = 32..128`), and re-evaluate `worker_coalesce_mode` (`dynamic` vs `off`) once shared-lock contention is gone.

## Correctness Invariants & Testing Strategy

- **Ordered visibility**: Ticket `k` becomes `ready` only after all tickets `< k` have completed `DATA` writes and ordered BLAKE3 prefix folding.
- **Physical boundary monotonicity**: Every `FRONTIER` write covers a contiguous prefix of ready tickets and advances `last_frontier_end` monotonically without overlapping any uncommitted `DATA` frame.
- **Zero blocking on `IoWorker`**: The `IoWorker` event loop never blocks on producer admission or waiter locks.
- **Verification gates**: Unit tests for out-of-order `DATA` completion and poison propagation, `write-perf` schema/stability checks, AddressSanitizer/LeakSanitizer (`Safety` CI), and chaos/failpoint crash-recovery tests.

## Experimental Baselines & Challenge Targets

RFC 034 uses **`Unified Event-driven 5 µs`** (from U3.1c-2) as the primary regression baseline and same-VM **`Segment`** as the reference control.

The targets below are **stretch challenge goals** (not performance predictions), paired with preserving the existing CPU/put advantage over `Segment`:

| Workload | Current `Event 5 µs` (puts/s) | Same-VM `Segment` (puts/s) | Challenge Target (puts/s) |
| --- | ---: | ---: | ---: |
| `Point w=1` | 6,565 | 7,133 | 8,000 |
| `Point w=16` | 48,509 | 54,674 | 65,000 |
| `Point w=32` | 61,845 | 66,975 | 80,000 |
| `Async C16` | 52,144 | 57,276 | 65,000 |
