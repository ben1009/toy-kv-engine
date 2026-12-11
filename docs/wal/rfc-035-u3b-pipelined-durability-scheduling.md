# RFC 035 U3b: Pipelined Durability Scheduling & Group-Commit Efficiency

> [!NOTE]
> Design specification for **RFC 035 U3b** following the [U3a 3-layer queue-depth study](benchmarks/rfc-035-u3a-device-queue-depth-gcp-20261211.md). This document defines single-`Fsync` pipelining (**U3b-1**) and group-commit / backlog observability improvements (**U3b-2**) within the constraints of [RFC 035](../../rfcs/035-native-async-durability-pipeline-and-default.md), and records why multi-in-flight `FRONTIER`/`FSYNC` (**U3c**) is deferred pending a separate RFC 035 amendment.

## 1. Motivation & U3a Evidence

Across the post-#686 90-run trace-OFF baseline (`v8_native_pinned` with `TOYKV_BENCH_IO_WORKER_CPU=0` vs `v8_segment` on `c4-standard-16-lssd`), `v8_native_pinned` wins `CPU/put` (`-9.15%` to `-29.35%`) and `P50` (`-6.57%` to `-16.07%`) across all 9 workloads, and wins throughput on `Point1` (`+13.22%`), `Point8` (`+10.76%`), `Point16` (`+2.79%`), `Batch16` (`+9.55%`), and `Mixed` (`+18.03%`). However, it still trails on high-concurrency throughput (`AsyncC32` `-2.64%`, `AsyncC64` `-3.12%`) and high-concurrency `P99` (`+15.29%` to `+36.68%` on `Point16`/`Point32`/`AsyncC16`/`AsyncC64`).

The `u3a-diag-18` `tracefs` + `u3a-fio` measurements establish four architectural facts:

1. **Substantial NVMe headroom remains**: The 2-NVMe RAID0 sustains `670.7 MiB/s` (`~171k` 4 KiB IOPS / `~86k` 8 KiB IOPS) and saturates at `QD = 4–8`. Under `Point16`, `Point32`, and `AsyncC64`, `v8_native_pinned` averages **`NVMe tw-QD = 1.60–2.04`** and leaves NVMe devices idle (`QD = 0`) for **`28.3%–31.1%`** of runtime.
2. **Both drivers already overlap `DATA` with `fdatasync`/`FSYNC`**: `v8_native_pinned` completes `2,408–4,371` `DATA` SQEs during `FSYNC` (`NVMe QD = 1.76–2.50`), and `v8_segment` (Rep 1 `tracefs` re-parse correlating `sys_fdatasync` on `wal-v8-durabili` with `wal-io-worker`) completes `1,865–3,539` `DATA` SQEs during `fdatasync` (`NVMe QD = 1.86–3.44`).
3. **Lower overall `DATA` in-flight and smaller durability batches on `v8_native_pinned`**:
   - `io_uring` `DATA` in-flight tw-mean: `1.92–2.65` (`v8_native_pinned`) vs `2.51–4.17` (`v8_segment`).
   - `Tickets / Fsync`: `6.77–12.29` (`v8_native_pinned`) vs `9.10–14.28` (`v8_segment`).
   - `Wait Prev Cycle` mean: `9.6–27.3 µs` (`v8_native_pinned`) vs `0.0 µs` (`v8_segment`).
   - `T5 → T6` (`FSYNC` submit→CQE) mean: `50.8–82.1 µs` (`v8_native_pinned`) vs `35.0–55.6 µs` (`v8_segment`).
4. **Causal scope**: Low `NVMe tw-QD` and `Wait Prev Cycle` point to durability scheduling and batching efficiency as primary targets, but they do not alone prove that Single Active Durability Cycle is the sole bottleneck — closed-loop client latency, producer refill rate, `mvcc_sequencer` serialization, and `DATA` submission scheduling can also limit in-flight depth. U3b therefore pairs scheduling/batching changes with explicit backlog observability at `T2`.

## 2. Current Single-Active-Cycle Architecture

In the current `worker_local` Native Async durability path:

- **`worker.rs` (`!core.has_active_durability_op()`)**: The `wal-io-worker` event loop gates `handler.poll_durability(Instant::now())` behind `!core.has_active_durability_op()`. Whenever a `FRONTIER` write SQE or an `FSYNC` SQE is in flight on `io_uring`, `poll_durability()` is not invoked at all.
- **`leader.rs` (`WalV8DurabilityStateMachine` / `DurabilityPhase`)**: A single state machine tracks `Idle → Coalescing → ExtentPending → FrontierWritePending → FsyncPending → Publishing → Idle` (or `Poisoned`). `poll_schedule_worker_local()` snapshots the eligible ready prefix, evaluates `coalesce_policy`, runs `prepare(prefix, now)` (prefix digest folding and `FRONTIER` payload preparation), checks extent readiness, and emits `DurabilityNextOp`.
- **`worker_durability.rs` (`WorkerLocalDurabilityState`)**: Holds `ready_tickets` and `folded_digests` for the worker-local durability state.

Because polling is completely suppressed during `FrontierWritePending` and `FsyncPending`:
1. **Zero preparation overlap**: Digest folding, coalescing deadline evaluation, extent-readiness checks, and `FRONTIER` buffer construction for the next prefix cannot start until after the active `FSYNC` completes and `Publishing` finishes.
2. **Eager small-cycle launch**: As soon as the active cycle finishes and `poll_durability()` runs, any small ready prefix that accumulated during `FSYNC` can immediately trigger a new `FRONTIER` + `FSYNC` cycle (`6.77–12.29` `Tickets / Fsync`), paying another `50.8–82.1 µs` `FSYNC` round-trip instead of coalescing concurrent waiters cleanly.

## 3. RFC 035 Constraint & Scope Split

[RFC 035](../../rfcs/035-native-async-durability-pipeline-and-default.md) (*Direction B: Next-Cycle Preparation Overlap*) explicitly requires:

> **Do not introduce concurrent `Fsync` operations.**

Accordingly, work is split into two single-`Fsync` stages under **U3b** and one deferred multi-`Fsync` stage under **U3c**:

| Stage | Scope | Concurrent `FSYNC`? | Requires RFC 035 Amendment? |
| --- | --- | --- | --- |
| **U3b-1** | Next-Cycle Preparation Overlap during `FsyncPending` | **No** (strictly 1 active `FSYNC`) | No |
| **U3b-2** | Ready Prefix Merging / Group-Commit Efficiency + `T2` Backlog Observability | **No** (strictly 1 active `FSYNC`) | No |
| **U3c** *(Deferred)* | Multi-In-Flight Durability Cycles (overlapping `FRONTIER`/`FSYNC` I/O) | **Yes** | **Yes** (separate RFC PR required first) |

## 4. U3b-1: Next-Cycle Preparation Overlap (Single-`Fsync`)

### 4.1 Design Goal
Eliminate the CPU/metadata/extent-check gap between the completion of cycle $N$ (`FSYNC` CQE + `Publishing`) and the `FRONTIER` SQE submission of cycle $N+1$ (`Prev T7 → T3`), without issuing concurrent `FRONTIER` or `FSYNC` I/O.

### 4.2 State Separation: Active I/O Cycle vs. Staged Next Cycle
Separate the durability state machine into:
1. **Active I/O Slot** (`FrontierWritePending` or `FsyncPending` for cycle $N$): owns the in-flight `FRONTIER` buffer/extent/FSYNC SQE and the sealed upper bound `active_end_seq` (and `active_frontier_digest`).
2. **Staged Next-Cycle Slot** (`Idle | Coalescing | ExtentPending | Prepared` for cycle $N+1$): allowed to advance whenever `active_io` is in `FsyncPending` (or `Idle`).

### 4.3 Allowed Overlap While `FSYNC` ($N$) Is In Flight
While cycle $N$ is in `FsyncPending`, `wal-io-worker` may call `poll_prepare_next_cycle()` (instead of skipping `poll_durability()` completely) to perform **purely non-sync / pre-`FRONTIER` work**:
- **Ready-prefix advancement & digest folding**: Fold newly `DATA`-completed tickets above `active_end_seq` into `WorkerLocalDurabilityState` incrementally, rather than deferring all folding until after `FSYNC` CQE.
- **Coalescing deadline evaluation**: Track the next cycle's coalescing window (`Short` / `Coalescing`) against `now` while `FSYNC` ($N$) is already on the device.
- **Extent readiness & `FRONTIER` buffer materialization**: Pre-check extent readiness (`ExtentPending` → `Prepared`) and materialize the next `FRONTIER` frame chained onto cycle $N$'s `active_frontier_digest` (the deterministic prefix link after cycle $N$ commits).
- **Immediate handoff on `FSYNC` ($N$) CQE**: When `FSYNC` ($N$) completes and publishes `active_end_seq`, if the staged next cycle is `Prepared` (and no new tickets arrived that should be merged, or after a quick non-blocking drain), `wal-io-worker` submits `FRONTIER` ($N+1$) in the **same worker tick** (`Prev T7 → T3 → T4` collapses to near-zero CPU gap).

### 4.4 Strict Guardrails for U3b-1
- **No concurrent `FRONTIER` write or `FSYNC` SQE**: `Prepared` never submits `FRONTIER` ($N+1$) until `FSYNC` ($N$) has completed and published.
- **No extra `fdatasync` / `FUA` / `io_uring` flags**: `FRONTIER` ($N+1$) and `FSYNC` ($N+1$) use the exact same `io_uring` opcodes and flags as today.
- **Cancel/invalidate on poison or segment roll**: If cycle $N$ fails (`Poisoned`) or the WAL rolls/rotates segments, any `Prepared` staged state for $N+1$ is discarded cleanly without leaking tickets or leaving orphaned `FRONTIER` metadata.

## 5. U3b-2: Ready Prefix Merging & Group-Commit Efficiency

### 5.1 Design Goal
Close the `Tickets / Fsync` gap (`6.77–12.29` on `v8_native_pinned` vs `9.10–14.28` on `v8_segment`) and reduce `P99` tail latency on `Point16`/`Point32`/`AsyncC16`/`AsyncC32`/`AsyncC64` without regressing `Point1` or `Point8`.

### 5.2 Diagnosis Needed First (`T2` Backlog vs. Empty Queue)
Before tuning coalescing thresholds, U3b must distinguish two very different regimes during `FSYNC` ($N$) completion:
- **Regime A (Backlog present at `T2`)**: Multiple tickets are already `DATA`-ready (or `DATA`-in-flight with imminent completion) when `FSYNC` ($N$) finishes, yet the cycle only grabs a partial/early prefix or triggers another tiny cycle immediately.
- **Regime B (Empty queue / Refill-limited)**: No tickets are `DATA`-ready when `FSYNC` ($N$) finishes because closed-loop producers are waiting on `Publishing` or `mvcc_sequencer` / `DATA` submission, so NVMe `QD = 0` reflects upstream starvation rather than durability serialization.

U3b-2 adds lightweight (compile/bench-gated or atomic counter) **backlog observability at `FSYNC` completion**:
- `ready_tickets_at_fsync_cqe` (histogram / mean): how many `DATA`-completed tickets are already queued above `active_end_seq` when `FSYNC` ($N$) completes.
- `inflight_data_at_fsync_cqe`: how many `DATA` SQEs are still in flight when `FSYNC` ($N$) completes.
- `empty_queue_on_fsync_cqe_pct`: fraction of `FSYNC` completions where `ready_tickets == 0 && inflight_data == 0`.

### 5.3 Scheduling Mechanisms (Single-`Fsync`)
1. **Whole-Ready-Prefix Merge at `FSYNC` CQE**: When `FSYNC` ($N$) completes and a staged cycle $N+1$ was `Prepared` earlier during `FsyncPending`, **refresh/extend** the staged prefix to include *all* contiguous `DATA`-ready tickets that finished between preparation and `FSYNC` CQE before submitting `FRONTIER` ($N+1$), rather than freezing $N+1$ at an older, smaller prefix.
2. **In-Flight `DATA` Coalescing Awareness**: When `FSYNC` ($N$) completes with a small ready prefix (e.g. `1–2` tickets) *and* `inflight_data_at_fsync_cqe > 0` (meaning concurrent writers already have `DATA` I/O on the wire), evaluate bounded coalescing (`Short` window / `DATA` completion drain) so concurrent waiters merge into one `FSYNC` instead of launching back-to-back tiny cycles — while ensuring **`Point1` (`inflight_data == 0`) submits immediately with zero added wait**.

## 6. U3c (Deferred): Multi-In-Flight Durability Protocol

If U3b-1 and U3b-2 close the preparation gap and group-commit efficiency yet high-concurrency `AsyncC32/64` or `Point32` remains limited by single-`Fsync` serialization (`T5 → T6` `50–82 µs`), **U3c** would explore overlapping multiple durability cycles (e.g., pipelining `FRONTIER` ($N+1$) write behind `FSYNC` ($N$), or bounded concurrent `FSYNC` epochs).

**Prerequisites before any U3c code**:
1. U3b-1 and U3b-2 must be benchmarked on GCP (`c4-standard-16-lssd`) to quantify how much headroom remains after single-`Fsync` pipelining and prefix merging.
2. A **separate RFC 035 amendment PR** must formally specify:
   - On-disk / recovery semantics if `FRONTIER` ($N+1$) lands before `FSYNC` ($N$) or out of order across crash boundaries.
   - Prefix digest chaining and `active_end_seq` publication ordering under concurrent durability epochs.
   - Rollback/poisoning rules if cycle $N$ fails while cycle $N+1$ is already in flight.

## 7. Safety Invariants (U3b-1 & U3b-2)

All U3b changes must preserve V8's existing durability and PITR invariants:
1. **Prefix monotonicity**: Cycle $N+1$'s `start_seq` equals cycle $N$'s `end_seq + 1`; no ticket is skipped or double-folded.
2. **BLAKE3 prefix chain**: Cycle $N+1$'s `FRONTIER` digest chains deterministically from cycle $N$'s `FRONTIER` digest; if cycle $N+1$'s prefix is extended at `FSYNC` ($N$) CQE, the digest is updated incrementally over the newly appended ready tickets.
3. **Publication ordering**: No ticket in cycle $N+1$ is published durable before both `FSYNC` ($N$) and `FSYNC` ($N+1$) have completed.
4. **Crash recovery**: Because strictly one `FRONTIER` write and one `FSYNC` are in flight at a time, on-disk `FRONTIER` ordering and crash-recovery semantics remain identical to [RFC 025](../../rfcs/025-parallel-wal-embedded-frontiers.md) and [RFC 026](../../rfcs/026-composable-wal-prefix-digest.md).

## 8. Verification & GCP Qualification Plan

1. **Correctness & Safety (Local + CI)**:
   - `cargo make check` (`fmt`, `clippy`, `typos`, `machete`, `dep-sort`, unit/integration tests including failpoint and crash-recovery tests).
   - Verify `Safety` sanitizers (ASan / LSan) pass with zero leaks or UB.
2. **GCP `c4-standard-16-lssd` Qualification (Trace OFF + `tracefs` Diagnostic)**:
   - **Ablation**: `v8_native_pinned` (U3a baseline) vs `U3b-1` vs `U3b-1 + U3b-2` vs `v8_segment` on `Point1`, `Point8`, `Point16`, `Point32`, `AsyncC16`, `AsyncC32`, `AsyncC64`, `Batch16`, `Mixed` (counterbalanced paired reps, trace OFF).
   - **Diagnostic (`tracefs`)**: Confirm `Prev T7 → T3` reduction, `Tickets / Fsync` parity with `v8_segment` (`>= 9.1–14.3`), `ready_tickets_at_fsync_cqe` / `empty_queue_on_fsync_cqe_pct` breakdown, and `0` async blocking fallbacks.
   - **Success criteria**:
     - Eliminate `AsyncC32/64` throughput deficit (`>= 0%` vs `v8_segment`).
     - Reduce `Point16`/`Point32`/`AsyncC16` `P99` regression toward `<= +5%` (or parity) while retaining `CPU/put` (`-9%` to `-29%`) and `Point1`/`Point8`/`Mixed`/`Batch16` wins.
