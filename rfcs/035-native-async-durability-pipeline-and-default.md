# RFC 035 — Native Async Durability Pipeline & Production Default

Status: Proposed

## Motivation & Scope

RFC 034 established Worker-owned Durability State (`V8 Native Async Short`) as a strong CPU-efficiency architecture: in the 194-run closeout comparison (`docs/wal/benchmarks/rfc-034-closeout-194-gcp-20261211.md`), `V8 Short` reduced CPU/put by **`-9.75%` to `-16.70%`** vs `V8 Segment` across `Point1–32` and `Mixed`, and outperformed `V8 Segment` on `Batch16` (`+7.33%` throughput, `-10.79%` CPU/put, `-24.73%` P99).

However, `V8 Short` still trails `V8 Segment` on throughput and P99 at low/mid-concurrency Point (`Point1` `-6.61%`, `Point8` `-7.41%`, `Point16` `-4.49%`), `Mixed` (`-2.79%`), and `Async C16–C128` throughput (`-10.02%` at `C16`, `-1.75%` to `-2.26%` at `C32–C128`). Because `V8 Segment` retains the broader throughput/tail-latency lead, `V8 Segment` remains the interim production default until Native Async closes that gap and passes qualification.

**Explicit Scope Boundary**:
- **Do not refactor `mvcc_sequencer` yet**: `mvcc_sequencer` is a shared bottleneck across both `V8 Segment` and `V8 Native Async`. Optimizing it does not isolate or eliminate the Native Async vs `Segment` durability-pipeline gap.
- **Keep unified worker-local `io_uring`**: Hybrid drivers and synchronous `fdatasync` are not the target.

## Current Implementation Audit

Inspection of the current `Worker` and `Leader` durability paths shows that CQE-driven advancement and `FRONTIER` / `Fsync` SQE priority over `DATA` are already implemented:

| Location | Symbol / Mechanism | Current Behavior |
| --- | --- | --- |
| `kv-engine/src/wal/parallel/worker.rs:3828` | `run_worker_loop()` | Unified `io_uring` event loop draining CQEs and driving durability |
| `kv-engine/src/wal/parallel/worker.rs:4019` | `poll_durability()` | Invoked immediately after CQE draining |
| `kv-engine/src/wal/v8/leader.rs:9480` | `enum DurabilityPhase` | Tracks `FrontierWritePending`, `FsyncPending`, and `Publishing` |
| `kv-engine/src/wal/v8/leader.rs:9870` | `poll_schedule_worker_local()` | Skips starting a new cycle while `DurabilityPhase` is in `FrontierWritePending \| FsyncPending \| Publishing` |
| `kv-engine/src/wal/v8/leader.rs:10225` | FRONTIER / Fsync CQE transitions | Advances `FRONTIER` CQE → enqueues `Fsync` SQE → submits → waits for `Fsync` CQE |
| `kv-engine/src/wal/v8/leader.rs:11739` | `poll_durability()` | Advances worker-local durability; prepare closures (`:11798`, `:11840`, `:11882`) acquire `let previous = frontier.lock()` |

The remaining gap is therefore not a missing CQE callback or SQE priority bit, but per-cycle user-space transitions, inter-cycle serialization, and potential worker-thread blocking.

## Candidate Optimization Directions (Hypotheses)

> **Note**: Directions A–C below are candidate hypotheses grounded in code inspection. Compatibility, safety invariants, and actual performance gains must be validated incrementally starting with U1 diagnostics.

### Direction A (U2): Linked `FRONTIER + Fsync` SQE (`IOSQE_IO_LINK`)

- **Current**: `FRONTIER` SQE submit → `FRONTIER` CQE → worker processes CQE → enqueues `Fsync` SQE → submit → `Fsync` CQE → durable publish.
- **Candidate**: Submit `FRONTIER` + `Fsync` as a kernel-linked `IOSQE_IO_LINK` pair in a single submission, eliminating one user-space state transition and independent `Fsync` submission round-trip.
- **Correctness invariants**:
  - Never publish durable on `Fsync` CQE alone; verify **both** `FRONTIER` and `Fsync` CQEs succeeded.
  - Explicitly handle short writes, `EINTR`, `ECANCELED` (when the linked `Fsync` is canceled after a failed/short `FRONTIER` write), buffer ownership across both CQEs, and crash-recovery semantics.

### Direction B (U3): Next-Cycle Preparation Overlap

- **Current**: `poll_schedule_worker_local()` prevents starting a new cycle while `DurabilityPhase` is `FrontierWritePending | FsyncPending | Publishing`, serializing all cycle preparation behind the previous cycle's `Fsync`.
- **Candidate**: Overlap non-shared preparation for the next group while the previous group's `Fsync` is in flight, reducing inter-group idle time.
- **Constraints**: Do not introduce concurrent `Fsync` operations, and preserve strict `FRONTIER` ordering, quota accounting, and durable publication barriers.

### Direction C (U4): Non-Blocking Worker Audit

- **Target**: `poll_durability()` prepare closures (`frontier.lock()` at `leader.rs:11798`, `:11840`, `:11882`) and any synchronous extent-preparation fallback on the worker thread.
- **Principle**: The `IoWorker` loop must not stall CQE processing on shared-state lock contention or synchronous filesystem work. Fix only paths proven by U1 / diagnostics to contribute measurable worker blocked time.

## Staged Execution Plan (U1–U5)

1. **U1 — Critical Path Delta (First Stage, Diagnostics Only)**:
   - Re-use existing RFC 031 / RFC 034 diagnostics rather than building a new diagnostic subsystem.
   - Run a **40-run** same-host GCP matrix (`Point1`, `Point8`, `Point16`, `Async C16` × `V8 Segment` vs `V8 Native Async Short` × 5 counterbalanced reps).
   - Measure per-cycle breakdown:
     - `DATA CQE → Group Selection` (scheduling wait)
     - `FRONTIER Submit → CQE` (I/O cost)
     - `FRONTIER CQE → Fsync Submit` (`IOSQE_IO_LINK` opportunity)
     - `Fsync Submit → CQE` (durability cost)
     - `Fsync CQE → Durable Publish` (publication latency)
     - `Previous Publish → Next Submit` (inter-cycle idle time)
     - `Worker Blocked Time` (locks & synchronous fallbacks)
   - Distinguish avoidable pipeline wait from necessary wait for unready `DATA`, and correlate against the slowest 1% (`P99`) requests rather than averages alone.
2. **U2 — Linked `FRONTIER + Fsync`**: Implement only if U1 shows meaningful `FRONTIER CQE → Fsync Submit` overhead.
3. **U3 — Next-Cycle Preparation**: Implement if U1 shows meaningful inter-group idle gaps.
4. **U4 — Non-Blocking Worker**: Address only worker-blocking paths proven impactful by measurement.
5. **U5 — Production Qualification**: Full same-host GCP matrix across `Point`, `Batch16/64`, `Mixed`, and `Async`, plus full correctness/sanitizer/crash CI, before promoting Native Async to production default.

## Exit Criteria (Default Promotion Gate)

Native Async replaces `V8 Segment` as the production default only when all of the following are demonstrated on same-host GCP qualification:
- **Throughput**: Matches or beats `V8 Segment` across `Point1`, `Point8`, `Point16`, `Point32`, `Batch16`, `Batch64`, `Mixed`, and `Async C16–C128` (no material regression on any workload).
- **CPU efficiency**: Preserves the CPU/put advantage over `V8 Segment`.
- **Tail latency**: Eliminates the low/mid-concurrency `Point` and `Async` `P99` deficits relative to `V8 Segment` without `Batch` tail-latency regression.
- **Correctness**: Full unit, integration, sanitizer (`ASan`/`LSan`), rolling, coverage, and crash-recovery/chaos CI green.
