# RFC 035 — Native Async Durability Pipeline & Production Default

Status: Proposed

## Motivation & Scope

RFC 034 established Worker-owned Durability State (`V8 Native Async Short`) as a strong CPU-efficiency architecture: in the 194-run closeout comparison (`docs/wal/benchmarks/rfc-034-closeout-194-gcp-20261211.md`), `V8 Short` reduced CPU/put by **`-9.75%` to `-16.70%`** vs `V8 Segment` across `Point1–32` and `Mixed`, and outperformed `V8 Segment` on `Batch16` (`+7.33%` throughput, `-10.79%` CPU/put, `-24.73%` P99).

However, `V8 Short` still trails `V8 Segment` on throughput and P99 at low/mid-concurrency Point (`Point1` `-6.61%`, `Point8` `-7.41%`, `Point16` `-4.49%`), `Mixed` (`-2.79%`), and `Async C16–C128` throughput (`-10.02%` at `C16`, `-1.75%` to `-2.26%` at `C32–C128`). Rather than stopping at `V8 Segment`, RFC 035 targets eliminating the remaining Native Async-specific durability pipeline overhead so Native Async can be qualified and promoted to the production default.

**Explicit Scope Boundary**:
- **Do not refactor `mvcc_sequencer` yet**: `mvcc_sequencer` is a shared bottleneck across both `V8 Segment` and `V8 Native Async`. Optimizing it does not isolate or eliminate the Native Async vs `Segment` durability-pipeline gap.
- **Keep unified worker-local `io_uring`**: Hybrid drivers and synchronous `fdatasync` are not the target.

## Current Implementation Audit

Inspection of the current `Worker` and `Leader` durability paths shows that CQE-driven advancement and `FRONTIER` / `Fsync` SQE priority over `DATA` are already implemented, while worker-local state itself is still bench-gated:

| Location | Symbol / Mechanism | Current Behavior |
| --- | --- | --- |
| `kv-engine/src/wal/parallel/worker.rs:3828` | `run_worker_loop()` | Unified `io_uring` event loop draining CQEs and driving durability |
| `kv-engine/src/wal/parallel/worker.rs:4019` | `poll_durability()` | Invoked immediately after CQE draining |
| `kv-engine/src/wal/v8/leader.rs:9480` | `enum DurabilityPhase` | Tracks `FrontierWritePending`, `FsyncPending`, and `Publishing` |
| `kv-engine/src/wal/v8/leader.rs:9870` | `poll_schedule_worker_local()` | Skips starting a new cycle while `DurabilityPhase` is in `FrontierWritePending \| FsyncPending \| Publishing` |
| `kv-engine/src/wal/v8/leader.rs:10225` | FRONTIER / Fsync CQE transitions | Advances `FRONTIER` CQE → enqueues `Fsync` SQE → submits → waits for `Fsync` CQE |
| `kv-engine/src/wal/v8/leader.rs:11739` | `poll_durability()` | Advances worker-local durability; prepare closures (`:11798`, `:11840`, `:11882`) acquire `let previous = frontier.lock()` |
| `kv-engine/src/wal/v8/leader.rs` | `#[cfg(feature = "bench")] worker_local` | `Option<WorkerLocalDurabilityState>` and `Short` coalesce config are currently `bench`-only |

The remaining gap is therefore not a missing CQE callback or SQE priority bit, but per-cycle user-space transitions, inter-cycle serialization, potential worker-thread blocking, and `bench`-only gating that prevents non-bench release builds from running the worker-local path.

## Candidate Optimization Directions (Hypotheses)

> **Note**: Directions A–C below are candidate hypotheses grounded in code inspection. Compatibility, safety invariants, and actual performance gains must be validated incrementally starting with U1a/U1b diagnostics.

### Direction A (U2): Linked `FRONTIER + Fsync` SQE (`IOSQE_IO_LINK`)

- **Current**: `FRONTIER` SQE submit → `FRONTIER` CQE → worker processes CQE → enqueues `Fsync` SQE → submit → `Fsync` CQE → durable publish.
- **Candidate**: Submit `FRONTIER` + `Fsync` as a kernel-linked `IOSQE_IO_LINK` pair in a single submission, eliminating one user-space state transition and independent `Fsync` submission round-trip.
- **Correctness invariants**:
  - Submit both SQEs atomically as a complete chain; handle SQ capacity exhaustion and partial submission without leaving an orphaned link.
  - Never continue publishing after a `FRONTIER` short write or `EINTR`; never publish durable on `Fsync` CQE alone without verifying **both** `FRONTIER` and `Fsync` CQEs succeeded.
  - Correctly handle both CQE arrival orders, `ECANCELED` (when the linked `Fsync` is canceled after a failed/short `FRONTIER` write), and buffer ownership lifetimes across both CQEs.
  - Confirm the terminal state of the previous linked chain before resubmitting.
  - Preserve all existing crash-recovery and failpoint durability semantics.

### Direction B (U3): Next-Cycle Preparation Overlap

- **Current**: `poll_schedule_worker_local()` prevents starting a new cycle while `DurabilityPhase` is `FrontierWritePending | FsyncPending | Publishing`, serializing all cycle preparation behind the previous cycle's `Fsync`.
- **Candidate**: Overlap non-shared preparation for the next group while the previous group's `Fsync` is in flight, reducing inter-group idle time.
- **Constraints**: Do not introduce concurrent `Fsync` operations, and preserve strict `FRONTIER` ordering, quota accounting, and durable publication barriers.

### Direction C (U4): Non-Blocking Worker Audit

- **Target**: `poll_durability()` prepare closures (`frontier.lock()` at `leader.rs:11798`, `:11840`, `:11882`) and any synchronous extent-preparation fallback on the worker thread.
- **Principle**: The `IoWorker` loop must not stall CQE processing on shared-state lock contention or synchronous filesystem work. Fix only paths proven by U1b / diagnostics to contribute measurable worker blocked time.

## Staged Execution Plan (U1a → U5c)

1. **U1a — Diagnostics Qualification**:
   - Verify that existing `WorkerCriticalPathCollector` and `Segment` diagnostics can both emit the unified `T0–T8` trace boundaries below, and quantify probe overhead on a small qualification run before running the 40-run matrix.
2. **U1b — 40-Run Critical Path Delta (Diagnostics Only)**:
   - Reuse existing RFC 031 / RFC 034 trace infrastructure (avoiding a new diagnostic framework or unattributable aggregate counters) across a **40-run** same-host GCP matrix (`Point1`, `Point8`, `Point16`, `Async C16` × `V8 Segment` vs `V8 Native Async Short` × 5 counterbalanced reps).
   - Measure each cycle using unified `T0–T8` boundaries (noting that `Segment` synchronous I/O uses corresponding call-entry/return boundaries and cannot be equated blindly with `io_uring` CQE observation times):
     - `T0`: `DATA` CQE Observed
     - `T1`: Ordered Prefix Eligible (`T0 → T1`: predecessor `DATA`, BLAKE3 digest fold dependencies)
     - `T2`: Group Selected (`T1 → T2`: true scheduling-wait candidate)
     - `T3`: `FRONTIER` Submitted
     - `T4`: `FRONTIER` CQE Observed (`T3 → T4`: `FRONTIER` I/O cost)
     - `T5`: `Fsync` Submitted (`T4 → T5`: `IOSQE_IO_LINK` opportunity)
     - `T6`: `Fsync` CQE Observed (`T5 → T6`: durability cost)
     - `T7`: Durable Published (`T6 → T7`: durable publication)
     - `T8`: Client Resumed (`T7 → T8`: client wakeup)
     - Plus `Previous T7 → Next T3` (inter-cycle idle time) and `Worker Blocked Time` (locks & synchronous fallbacks).
   - Explicitly distinguish avoidable pipeline wait from necessary wait for unready `DATA`, and correlate against the slowest 1% (`P99`) requests rather than averages alone.
3. **U2–U4 — Targeted Pipeline Optimizations (Ordered by Measured U1b Payoff)**:
   - Execute only the directions justified by U1b measurements (not all three are required): **U2** (Linked `FRONTIER + Fsync`), **U3** (Next-Cycle Preparation), and **U4** (Non-Blocking Worker).
4. **U5a — Productionization**:
   - Remove `#[cfg(feature = "bench")]` gating from `WorkerLocalDurabilityState`, promote the selected coalesce policy to formal configuration, and ensure non-bench Release builds execute the exact same Native Async path.
   - Retain `Segment` as an explicit rollback/fallback control during migration.
   - Validate Rotation, PITR, Recovery, Poison, and Shutdown across non-bench builds.
5. **U5b — Production Qualification**:
   - Full same-host GCP matrix across `Point1/8/16/32`, `Batch16/64`, `Mixed`, and `Async C16–C128`, plus full non-bench correctness, sanitizer (`ASan`/`LSan`), rolling, coverage, and crash-recovery/chaos CI.
6. **U5c — Default Switch**:
   - Switch Native Async to the production default once U5b passes all gates.

## Exit Criteria (Default Promotion Gate)

Native Async replaces `V8 Segment` as the production default only when all of the following are demonstrated on same-host GCP qualification against `V8 Segment`:

| Metric | Gate vs `V8 Segment` |
| --- | --- |
| `Point` / `Mixed` / `Async` Throughput | `≥ 98%` |
| `Batch16` / `Batch64` Throughput | `≥ 97%` |
| `P99` Latency | `≤ 105%` |
| `CPU/put` | Preserves existing CPU/put advantage without material regression |
| `P99.9` Latency | Per-repetition inspection for extreme tail outliers |
| Non-Bench Production Correctness | Full unit, integration, `ASan`/`LSan`, rolling, coverage, and crash-recovery CI green |

## U5b Qualification Result (2026-12-14)

- **U5a** productionization completed in PR #710 (`TOYKV_WAL_V8_DURABILITY_MODE=caller|segment|native_async`).
- **U5b** 204-run same-host unpinned GCP qualification ([`docs/wal/benchmarks/rfc-035-u5b-gcp-20261214/README.md`](../docs/wal/benchmarks/rfc-035-u5b-gcp-20261214/README.md)) confirmed `V8 Native Async` (`native_async`) wins `CPU/put` `5/5` on all 11 workloads (`-4.07%` to `-18.16%` vs `v8_segment`; `-36.48%` to `-40.16%` vs `v8_caller` on `AsyncC16–C128`) and improves `Batch16` throughput (`+6.20%`), but **failed the exit gates** on `Point1/8/16` TP (`-9.36%`, `-11.81%`, `-7.27%`), `AsyncC16–C128` TP (`-11.73%`, `-2.72%`, `-3.43%`, `-2.72%`), and `P99` on `Point1/8/16/32`, `Batch16`, `Mixed`, and `AsyncC16`. `Point32` `mvcc_sequencer` hold CPU remained `12.447 µs` (`v8_native`) vs `13.134 µs` (`v8_segment`).
- **U5c** (default switch) remains **blocked**; `V8 Caller` (default) and `V8 Segment` (fallback) remain unchanged pending resolution of the remaining Native Async latency/throughput gap and/or `mvcc_sequencer` / admission pipeline work.

## U6a Critical-Path Attribution (2026-12-14)

- **U6a** 40-run `--wal-durability-cycle-trace` attribution ([`docs/wal/benchmarks/rfc-035-u6a-gcp-20261214/README.md`](../docs/wal/benchmarks/rfc-035-u6a-gcp-20261214/README.md)) on `point1`, `point8`, `point16`, and `async_c16` (`v8_segment` vs `v8_native`, unpinned) identified three key observations (without kernel traces):
  1. `io_uring` `IORING_OP_FSYNC` (`t5_to_t6`) takes `33.9–42.6 µs` end-to-end mean vs `6.3–24.6 µs` for synchronous `fdatasync()` in `v8_segment` (`+27.6 µs` on `point1`, `+15–21 µs` on `point8/16/async_c16`).
  2. `Short` coalescing (`8.0–12.4 µs` vs `24.5–45.0 µs` in `v8_segment`) increases `FRONTIER` / `Fsync` cycles by `+82.1%` on `point8` (`18,971` vs `10,420`) and `+24.5%` on `point16`, accounting for `+33.4 MiB` of `point8`'s `+72.6 MiB` total device write increase (`+10.1%`).
  3. `v8_native` exhibits `~261–262 µs` `extent_prepare` P99 across `point8/16/async_c16` alongside `wait_prev_cycle_observed` (`299–374 µs` P99, noting `v8_segment`'s `0.00 µs` reflects a different observation point) and `t5_to_t6` (`187–341 µs` P99); investigating the `~261 µs` `extent_prepare` tail is the immediate P0 follow-up before `mvcc_sequencer` / admission splitting.

## U6b Event-Driven `ExtentPending` A/B Verification (2026-12-14)

- **U6b** 40-run `--wal-durability-cycle-trace` A/B comparison ([`docs/wal/benchmarks/rfc-035-u6b-gcp-20261214/README.md`](../docs/wal/benchmarks/rfc-035-u6b-gcp-20261214/README.md)) on `point1`, `point8`, `point16`, and `async_c16` (`native_async` with `TOYKV_BENCH_V8_EXTENT_PENDING_RETRY_MODE=timer` vs `event_driven`, 5 counterbalanced reps) confirmed:
  1. `extent_prepare` P99 dropped from `260.6–262.5 µs` to `35.61 µs` (`point8`, `-86.45%`, `5/5`), `109.01 µs` (`point16`, `-58.28%`, `5/5`), and `110.15 µs` (`async_c16`, `-58.01%`, `5/5`).
  2. `timer_fallback_count` dropped from `8–426` to `0` (`point1`, `point8`) and `2` (`point16`, `async_c16`), `bg_ready_to_retry` P99 dropped from `~271 µs` to `46.4–48.9 µs`, and `lock_wait_to_retry` P99 dropped from `~273 µs` to `4.7–34.6 µs`.
  3. API P99 improved by `9.76%–17.54%` across all 4 workloads (`19/20` pairs), `point16` TPS rose `+4.28%` (`5/5`), `async_c16` TPS rose `+1.36%` (`5/5`), `CPU/put` stayed flat (`-0.56%` to `+0.44%`), and `synchronous_extent_prepare_count` / `dropped_samples` were `0` across all 40 runs.

## U6d Non-Bench Production Verification (2026-12-14)

- **U6d** 110-run unprofiled `--no-default-features --release` A/B verification ([`docs/wal/benchmarks/rfc-035-u6d-gcp-20261214/README.md`](../docs/wal/benchmarks/rfc-035-u6d-gcp-20261214/README.md)) on `aa0ea08a` (after PR #717 promoted `EventDriven` `ExtentPending` into production `native_async`) across all 11 U5b workloads (`v8_segment` vs `v8_native`, 5 counterbalanced reps):
  1. `CPU/put` improved on all `11/11` workload medians (`-4.20%` to `-18.07%`, `53/55` individual pairs; one outlier in `async_c32` `r1` at `86.02 µs`, `+53.10%`).
  2. Compared with U5b (cross-run, separate GCP VMs), `point8` API P99 delta improved from `+33.33%` to `+2.34%` (TPS `-11.81%` → `-4.40%`), `point16` P99 from `+23.74%` to `+5.48%` (TPS `-7.27%` → `-2.62%`), `async_c16` P99 from `+29.84%` to `+9.35%` (TPS `-11.73%` → `-6.40%`), and `mixed` moved from FAIL to **PASS** (`+6.02%` TPS, `-4.96%` P99, `-18.07%` CPU/put).
  3. Full promotion gate (`Δ TPS >= -2%` for Point/Mixed/Async or `>= -3%` for Batch, `Δ CPU <= 0%`, `Δ P99 <= +5%`) passed on `2/11` workloads (`batch64` on 5-rep medians with `2/5` pairs passing all three criteria, and `mixed`, up from `1/11` in U5b), while high-concurrency Point (`point32`, `async_c32`–`c128`) stayed capped near `~77.2K` vs `~79.5K` ops/s (`-2.72%` to `-3.00%`); `v8_native` remains opt-in as work proceeds to **RFC 039** (MVCC sequencer / admission splitting).


