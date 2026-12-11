# RFC 035 U3b: Pipelined Durability Scheduling & Group-Commit Efficiency

> [!NOTE]
> Design specification for **RFC 035 U3b** following the [U3a 3-layer queue-depth study](benchmarks/rfc-035-u3a-device-queue-depth-gcp-20261211.md). This document defines single-`Fsync` pipelining (**U3b-1**) and group-commit / backlog observability (**U3b-0 / U3b-2**) within the constraints of [RFC 035](../../rfcs/035-native-async-durability-pipeline-and-default.md), and records why multi-in-flight `FRONTIER`/`FSYNC` (**U3c**) is deferred pending a separate RFC 035 amendment.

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
4. **Causal scope**: Low `NVMe tw-QD` and `Wait Prev Cycle` point to durability scheduling and batching efficiency as primary targets, but they do not alone prove that Single Active Durability Cycle is the sole bottleneck — closed-loop client latency, producer refill rate, `mvcc_sequencer` serialization, and `DATA` submission scheduling can also limit in-flight depth. U3b therefore begins with explicit backlog observability (**U3b-0**) before scheduling changes.

## 2. Current Single-Active-Cycle Architecture

In the current `worker_local` Native Async durability path:

- **`worker.rs` (`!core.has_active_durability_op()`)**: The `wal-io-worker` event loop gates `handler.poll_durability(Instant::now())` behind `!core.has_active_durability_op()`. Whenever a `FRONTIER` write SQE or an `FSYNC` SQE is in flight on `io_uring`, `poll_durability()` is not invoked at all.
- **`leader.rs` (`WalV8DurabilityStateMachine` / `DurabilityPhase`)**: A single state machine tracks `Idle → Coalescing → ExtentPending → FrontierWritePending → FsyncPending → Publishing → Idle` (or `Poisoned`). `poll_schedule_worker_local()` snapshots the eligible ready prefix, evaluates `coalesce_policy`, runs `prepare(prefix, now)`, checks extent readiness, and emits `DurabilityNextOp`.
- **`worker_durability.rs` (`WorkerLocalDurabilityState`)**: Already maintains incremental progress and digest state:
  - `durable_ticket_end`
  - `folded_ticket_end`, `folded_prefix_digest`, `folded_digests`
  - `ready_ticket_end`, `ready_tickets`
  - `advance_from_coordinator_ring_with_trace()` (which consumes `DATA` completions, though currently it is only driven when `poll_durability()` runs).
  - `eligible_ready_prefix()` (`worker_durability.rs:425–455`), which enforces the physical boundary floor:
    ```rust
    pub(crate) fn eligible_ready_prefix(&self) -> Option<ValidatedReadyPrefix> {
        self.validated_ready_prefix()
            .filter(|prefix| prefix.ticket_end >= self.last_frontier_ticket_end)
    }
    ```
- **`parallel.rs` (`try_reserve_frontier_with_validated_prefix`, `parallel.rs:3336`)**: Performs physical `FRONTIER` reservation and requires:
  - `alloc.pending_frontier.is_none()` (`"v8 FRONTIER cycle is already in progress"`), and
  - `prefix.ticket_start == alloc.durable_ticket_end`.
  - Crucially, reservation mutates `next_data_offset`, `pending_frontier`, the physical `FRONTIER` offset/extent, and resource/credit accounting, with `preceding_ticket_end` drawn from `alloc.next_ticket` (which can exceed the current durable `ticket_end`).

Because polling is completely suppressed during `FrontierWritePending` and `FsyncPending`:
1. **Zero preparation overlap**: `advance_from_coordinator_ring_with_trace()` and digest folding for tickets completing during `FSYNC` wait until after `FSYNC` completes and `Publishing` finishes.
2. **Eager small-cycle launch**: As soon as the active cycle finishes and `poll_durability()` runs, any small ready prefix that accumulated during `FSYNC` can immediately trigger a new `FRONTIER` + `FSYNC` cycle (`6.77–12.29` `Tickets / Fsync`), paying another `50.8–82.1 µs` `FSYNC` round-trip instead of coalescing concurrent waiters cleanly.

## 3. RFC 035 Constraint & Scope Split

[RFC 035](../../rfcs/035-native-async-durability-pipeline-and-default.md) (*Direction B: Next-Cycle Preparation Overlap*) explicitly requires:

> **Do not introduce concurrent `Fsync` operations.**

Accordingly, work is split into single-`Fsync` stages under **U3b** and a deferred multi-`Fsync` stage under **U3c**:

| Stage | Scope | Concurrent `FSYNC`? | Requires RFC 035 Amendment? |
| --- | --- | --- | --- |
| **U3b-0** | Post-CQE-batch backlog observability (baseline) | **No** | No |
| **U3b-1a** | Advance `WorkerLocalDurabilityState` progress ring & digest folding during `FSYNC` (bounded budget) | **No** (strictly 1 active `FSYNC`) | No |
| **U3b-1b** | `StagedPrefix` candidate preparation (no early `FRONTIER` reservation) | **No** (strictly 1 active `FSYNC`) | No |
| **U3b-2** | Ready Prefix merging & 3-state in-flight-aware group commit | **No** (strictly 1 active `FSYNC`) | No |
| **U3c** *(Deferred)* | Multi-In-Flight Durability Cycles (overlapping `FRONTIER`/`FSYNC` I/O) | **Yes** | **Yes** (separate RFC PR required first) |

## 4. U3b-1: Next-Cycle Preparation Overlap (Single-`Fsync`)

### 4.1 Design Principle: Reuse `WorkerLocalDurabilityState` & Separate `StagedPrefix` from `PendingDurabilityCycle`

U3b-1 does **not** build a parallel digest state machine or perform early `FRONTIER` reservation. Instead, it reuses `WorkerLocalDurabilityState` (`durable_ticket_end`, `folded_ticket_end`, `folded_prefix_digest`, `folded_digests`, `ready_ticket_end`, `ready_tickets`) and strictly separates:

1. **`PendingDurabilityCycle` (Active I/O Slot)**: Owns the single in-flight `FRONTIER` reservation (`alloc.pending_frontier`), `FrontierWritePending` / `FsyncPending` SQEs, resource credits, and `Publishing`.
2. **`StagedPrefix` (Candidate Preparation Slot — No Reservation)**: Holds only pure, non-mutating candidate metadata prepared while Cycle $N$ is in `FsyncPending`:
   ```rust
   struct StagedPrefix {
       segment_incarnation: [u8; 16],
       expected_predecessor_end: u64,
       candidate_ticket_end: u64,
       prefix_digest: WalV8Digest,
       coalesce_deadline: Option<Instant>,
   }
   ```
   - `StagedPrefix` **never** calls `try_reserve_frontier_with_validated_prefix()`, **never** mutates `next_data_offset` or `pending_frontier`, **never** reserves a physical `FRONTIER` offset, and **never** consumes allocator credits.
   - A `StagedPrefix` is **never** used directly as a `ValidatedReadyPrefix`.

### 4.2 Worker Poll Split & Bounded Execution Budget
In `wal-io-worker`:
```rust
if core.has_active_durability_op() {
    handler.poll_prepare_next_cycle(now)?;
} else {
    handler.poll_durability(now)?;
}
```
- **Bounded execution budget**: `poll_prepare_next_cycle(now)` must enforce an explicit per-tick work budget (bounded ring entries / digest steps per iteration) so advancing digests or preparing a `StagedPrefix` never starves or delays `DATA` CQE reaping on the `wal-io-worker` loop.

### 4.3 Mandatory Post-Publish Validation & Physical Boundary Floor
Because `preceding_ticket_end` in a real `FRONTIER` reservation is taken from `alloc.next_ticket` (which can be greater than Cycle $N$'s `durable_ticket_end`), a contiguous `DATA`-ready prefix prepared during `FsyncPending` may not yet satisfy `eligible_ready_prefix()` (`prefix.ticket_end >= self.last_frontier_ticket_end`).

Therefore, the mandatory lifecycle is:
1. **`Fsync N` in-flight**: `poll_prepare_next_cycle(now)` advances `advance_from_coordinator_ring_with_trace()` (within budget), folds digests into `WorkerLocalDurabilityState`, and updates `StagedPrefix` (candidate range, folded digest, and `coalesce_deadline`).
2. **`Fsync N` succeeds & `Publish` completes**: Cycle $N$ releases `alloc.pending_frontier` and advances `alloc.durable_ticket_end`.
3. **Re-validate after `Publish`**:
   - Verify `segment_incarnation` matches the active segment (invalidate `StagedPrefix` on rotation or poison).
   - Verify `expected_predecessor_end == alloc.durable_ticket_end`.
   - Re-check the **Physical Boundary Floor** via `eligible_ready_prefix()` (`prefix.ticket_end >= self.last_frontier_ticket_end`).
4. **Refresh, Reserve, Encode, Submit**: Refresh/extend the prefix with any additional contiguous `DATA`-ready tickets, call real `try_reserve_frontier_with_validated_prefix()`, encode the final `FRONTIER` frame, and submit Cycle $N+1$.

## 5. U3b-0 & U3b-2: Backlog Observability and Group-Commit Efficiency

### 5.1 U3b-0: Post-CQE-Batch Backlog Observability
To distinguish `T2` durability backlog from upstream refill starvation, U3b-0 adds lightweight counters sampled **after** draining the full current `io_uring` CQE batch (so `DATA` CQEs that completed in the same batch as `FSYNC` are accounted for before sampling):
- `ready_tickets_at_fsync_cqe`: number of contiguous `DATA`-ready tickets queued above `active_end_seq` after the CQE batch drain.
- `inflight_data_at_fsync_cqe`: number of `DATA` SQEs still in flight after the CQE batch drain.
- `empty_queue_on_fsync_cqe_pct`: fraction of `FSYNC` completions where `ready_tickets == 0 && inflight_data == 0`.

### 5.2 U3b-2: Three-State In-Flight-Aware Scheduling (No Fixed Wait on `Point1`)
Rather than introducing a fixed timer delay, U3b-2 distinguishes three scheduling states once `eligible_ready_prefix()` is satisfied:

| State | Condition | Scheduling Policy |
| --- | --- | --- |
| **1. Ready Prefix Large Enough** | Ready prefix meets/exceeds target batch threshold | **Submit immediately** (`try_reserve_frontier_with_validated_prefix` → `FRONTIER`) |
| **2. Ready Prefix Small, `DATA` In-Flight** | Small ready prefix (`inflight_data > 0`) | **Bounded wait or drain CQEs first** so concurrent writers merge into one `FSYNC` |
| **3. Ready Prefix Small, No Other Work** | Small ready prefix (`inflight_data == 0`, e.g. `Point1`) | **Submit immediately** with **zero** artificial wait |

When a `StagedPrefix` was prepared during `FsyncPending`, U3b-2 also refreshes/extends it at `FSYNC` ($N$) completion to absorb all contiguous `DATA`-ready tickets before calling `try_reserve_frontier_with_validated_prefix()`.

## 6. Phased Implementation Sequence

| Phase | Deliverable | Gate / Purpose |
| --- | --- | --- |
| **U3b-0** | Post-CQE-batch backlog observability | Establish `ready_tickets_at_fsync_cqe` / `inflight_data_at_fsync_cqe` / `empty_queue` baseline |
| **U3b-1a** | Advance `WorkerLocalDurabilityState` progress ring & digest folding during `FSYNC` (bounded budget) | Measure gain from progress/digest overlap alone before adding `StagedPrefix` |
| **U3b-1b** | `StagedPrefix` candidate preparation + post-`Publish` re-validation (`segment_incarnation`, `durable_ticket_end`, `eligible_ready_prefix()` floor) | Collapse `Prev T7 → T3` CPU gap without touching `FRONTIER` reservation invariants |
| **U3b-2** | Whole-ready-prefix refresh + 3-state in-flight-aware scheduling | Close `Tickets / Fsync` and high-concurrency `P99` gap without regressing `Point1` |
| **U3c** | Multi-in-flight durability protocol *(deferred)* | Only if U3b GCP results justify modifying the single-`Fsync` protocol (requires separate RFC 035 amendment PR) |

## 7. Safety Invariants (U3b-1 & U3b-2)

All U3b changes preserve V8's existing durability and PITR invariants:
1. **Single active `FRONTIER` reservation**: `try_reserve_frontier_with_validated_prefix()` is only ever called when `alloc.pending_frontier.is_none()` and `prefix.ticket_start == alloc.durable_ticket_end`.
2. **Physical boundary floor**: Every submitted cycle must pass `eligible_ready_prefix()` (`prefix.ticket_end >= self.last_frontier_ticket_end`).
3. **BLAKE3 prefix chain**: Cycle $N+1$'s `FRONTIER` digest chains deterministically from Cycle $N$'s `FRONTIER` digest; if Cycle $N+1$'s prefix is extended after `FSYNC` ($N$) CQE, the digest is updated incrementally over the newly appended ready tickets.
4. **Publication & crash recovery**: No ticket in Cycle $N+1$ is published durable before `FSYNC` ($N+1$) completes, and on-disk `FRONTIER` ordering and crash-recovery semantics remain identical to [RFC 025](../../rfcs/025-parallel-wal-embedded-frontiers.md) and [RFC 026](../../rfcs/026-composable-wal-prefix-digest.md).

## 8. Verification & GCP Qualification Plan

1. **Correctness & Safety (Local + CI)**:
   - `cargo make check` (`fmt`, `clippy`, `typos`, `machete`, `dep-sort`, unit/integration tests including failpoint and crash-recovery tests).
   - Verify `Safety` sanitizers (ASan / LSan) pass with zero leaks or UB.
2. **GCP `c4-standard-16-lssd` Qualification (Trace OFF + `tracefs` Diagnostic)**:
   - **Ablation**: `v8_native_pinned` (U3a baseline) vs `U3b-1a` vs `U3b-1a+1b` vs `U3b-1+U3b-2` vs `v8_segment` across `Point1`, `Point8`, `Point16`, `Point32`, `AsyncC16`, `AsyncC32`, `AsyncC64`, `Batch16`, `Mixed` (counterbalanced paired reps, trace OFF).
   - **Diagnostic (`tracefs`)**: Confirm `Prev T7 → T3` reduction, `Tickets / Fsync` parity with `v8_segment` (`>= 9.1–14.3`), `ready_tickets_at_fsync_cqe` / `empty_queue_on_fsync_cqe_pct` breakdown, and `0` async blocking fallbacks.
   - **Success criteria**:
     - Eliminate `AsyncC32/64` throughput deficit (`>= 0%` vs `v8_segment`).
     - Reduce `Point16`/`Point32`/`AsyncC16` `P99` regression toward `<= +5%` (or parity) while retaining `CPU/put` (`-9%` to `-29%`) and `Point1`/`Point8`/`Mixed`/`Batch16` wins.
