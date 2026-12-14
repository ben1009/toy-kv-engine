# RFC 038 — Native Async `RWF_DSYNC` WAL Durability Protocol

Status: Opt-In / Experimental (`RWF_DSYNC` tuning track closed after 200 GCP runs; PR #703 merged at `3cb45bbd`); [78-run A/B/C GCP Study (2026-12-14)](../docs/wal/benchmarks/rfc-038-m1-gcp-20261214/README.md); [M2b/M2c 64-run 2×2 GCP Study (2026-12-14)](../docs/wal/benchmarks/rfc-038-m2bc-gcp-20261214/README.md); [M4a 24-run SlidingInitialize GCP Study (2026-12-14)](../docs/wal/benchmarks/rfc-038-m4a-gcp-20261214/README.md); [M2d 34-run DATA Writev Coalescing GCP Study (2026-12-14)](../docs/wal/benchmarks/rfc-038-m2d-gcp-20261214/README.md)

## 1. Motivation & RFC 037 Foundation

RFC 035 ([`035-native-async-durability-pipeline-and-default.md`](035-native-async-durability-pipeline-and-default.md)) and RFC 036 ([`036-multi-inflight-v8-durability-protocol.md`](036-multi-inflight-v8-durability-protocol.md)) showed that optimizing `Fsync` scheduling around `DurabilityPhase` did not eliminate the core `io-wq` dispatch and serialization overhead of `Write + Fsync`. RFC 037 ([`037-native-async-durability-primitives.md`](037-native-async-durability-primitives.md)) is now **closed** after a **343-run** standalone durability-primitive study on GCP (`c4-standard-16-lssd`, Linux `7.0.0-1021-gcp`, 2-disk NVMe RAID0 `/dev/md127`, `ext4`):

- **M1 (175 runs)**: [`docs/wal/benchmarks/rfc-037-m1-gcp-20261213/README.md`](../docs/wal/benchmarks/rfc-037-m1-gcp-20261213/README.md) — `io_uring` `Write + RWF_DSYNC` (Arm C) saturated the device earlier (`672.25 MiB/s` at QD2 vs `455.51 MiB/s` for Arm B `Write + Fsync`), cut process CPU/GiB by `52.80%–81.08%`, and validated out-of-order completion (`46.41%` OOO ratio at QD16, max completion distance `15`).
- **M1b (72 runs)**: [`docs/wal/benchmarks/rfc-037-m1b-gcp-20261213/README.md`](../docs/wal/benchmarks/rfc-037-m1b-gcp-20261213/README.md) — At matched throughput (`300/450/600 MiB/s`, QD4), Arm C reduced process CPU/GiB by `37.84%–46.68%` (`15/15` paired runs, `14/14` within the 2% matched-throughput gate) and eliminated `io-wq` async worker dispatch (`0` `io_uring_queue_async_work` vs `16,448` in Arm B).
- **M2 (96 runs)**: [`docs/wal/benchmarks/rfc-037-m2-gcp-20261213/README.md`](../docs/wal/benchmarks/rfc-037-m2-gcp-20261213/README.md) — Across `init_4k`, `unw_4k`, and `unw_16k` at QD `1/2/4`, Arm C beat Arm B in **45/45** paired rounds on throughput (`+78.42%` to `+82.99%` on `init_4k`; `+8.34%` to `+21.03%` on `unw_4k`/`unw_16k`), **45/45** paired rounds on process CPU/GiB (`-74.70%` to `-83.57%`), and recorded **0** `io_uring_queue_async_work` and **0** `io-wq` worker events even on unwritten extents.

### Explicit Caveats Carried Forward from RFC 037 M2

RFC 038 does **not** extrapolate standalone file benchmark ratios directly to full WAL performance. Three M2 caveats govern our design and evaluation:

1. **`4.46x` is a hot-path ratio only**: At QD4 4 KiB, `init_4k` (`406.86 MiB/s`, `1` `jbd2_start_commit`) vs `unw_4k` (`91.20 MiB/s`, `7,953` `jbd2_start_commit`s) reflects the measured write path without background pre-zeroing, initialization, or segment-sync costs (CPU, SSD bandwidth, write amplification). Segment pre-initialization is therefore **isolated in M4** and must be evaluated on end-to-end WAL throughput and total host CPU.
2. **Real WAL Group Commit vs. per-group `Fsync`**: M2 Arm B issued one `Fsync` per group, whereas real V8 WAL amortizes one `Fsync` across multiple `DATA` frames via group commit. RFC 038 **retains `V8 Native Async Short` (group-commit `Fsync`) and `V8 Segment` as baselines in M3**.
3. **Tail outliers & `jbd2` coalescing**: M2 observed two single-round P99.9 outliers (`init_4k` QD4 `+795.89%`, `unw_4k` QD1 `+317.71%`) and `+58.3%` `jbd2_start_commit`s on `unw_16k` (`8,314` vs `5,252`). Real WAL testing must audit per-round P99.9 and `jbd2` behavior rather than relying on medians alone.

## 2. Core Architectural Principles (Three Decoupled Layers)

RFC 038 replaces the steady-state `DATA -> FRONTIER -> Fsync` state machine by reusing RFC 034 / RFC 036's completion ring, `FRONTIER` reservation, physical floor, and recovery mechanisms while changing the durability execution protocol under one principle:

> **Out-of-order execution, independent durability (`RWF_DSYNC`), ordered publication.**

Subsequent `WriteGroup`s must **never** stall waiting for an earlier `WriteGroup`'s completion or for an active `FRONTIER` write (bounded only by admission quota, `DirectBuf` capacity, SQ capacity, or segment rotation). All ticket ranges use half-open intervals `[ticket_start, ticket_end)`.

```text
Layer 1: Segment Preparation (fallocate; optional pre-init isolated in M4; explicit fsync on create/rotate)
    │
    ▼
Layer 2: Group/Frame Formation & Concurrent RWF_DSYNC DATA Submission
    ├── WriteGroup [t0, t1) ──► 1..N O_DIRECT | RWF_DSYNC SQEs ──┐
    ├── WriteGroup [t1, t2) ──► 1..N O_DIRECT | RWF_DSYNC SQEs ──┼─► GroupWriteResult (durable only when ALL SQEs succeed)
    └── WriteGroup [t2, t3) ──► 1..N O_DIRECT | RWF_DSYNC SQEs ──┘
                                                                          │
Layer 3: OOO Durable Completion Ring & Ordered Publication                ▼
    WorkerLocalDurabilityState::completed_slots
        ──► eligible_unreserved_prefix() (contiguous BLAKE3 prefix >= reserved_frontier_floor & last_frontier_ticket_end)
        ──► FRONTIER Write (O_DIRECT | RWF_DSYNC, W1 per segment, zero steady-state Fsync SQE)
        ──► Ordered Publication / Client ACK on FRONTIER CQE
```

- **Layer 1 — Segment Preparation**: Segment creation, `fallocate` preallocation, directory entry durability, and rotation sealing use explicit `fsync` boundaries. Optional segment pre-initialization is deferred to **M4** so M3 measures the pure `RWF_DSYNC` protocol delta.
- **Layer 2 — Concurrent `RWF_DSYNC` `DATA` Submission**: From **M1 day one**, multiple `WriteGroup`s may be in flight concurrently without a serial DSYNC prototype. Each `O_DIRECT` aligned `WriteBuffer` SQE sets `libc::RWF_DSYNC` under an explicit V8 durability mode, preserving existing multi-frame `WriteBuffer` / `WriteGroup` coalescing.
- **Layer 3 — Out-of-Order Completion Ring, `FRONTIER` `RWF_DSYNC`, and Ordered Publication**: `WorkerLocalDurabilityState::completed_slots` records out-of-order durable `WriteGroup` completions, folds canonical BLAKE3 entry digests into `ready_ticket_end`, enforces the physical `FRONTIER` floor via `eligible_unreserved_prefix()`, and submits a single 4096-byte `O_DIRECT` `FRONTIER` write with `RWF_DSYNC` (eliminating steady-state `Fsync` SQEs). Client ACKs and durable cursor publication occur in strict ticket order only after the covering `FRONTIER` `RWF_DSYNC` CQE succeeds.

## 3. Protocol Mechanics, Coalescing & Codebase Integration

### Zero On-Disk Format & Physical-Boundary Change

RFC 038 preserves the existing V8 on-disk layout (`WAL_V8_FRAME_LEN = 4096`, `WAL_V8_HEADER_LEN`, `WalV8Frontier`, ordered BLAKE3 `prefix_digest`, `segment_incarnation`) and the V8 physical `FRONTIER` boundary protocol:

- **Physical `FRONTIER` floor preserved**: Changing the durability primitive does not alter `reserved_frontier_floor` or `last_frontier_ticket_end` (`kv-engine/src/wal/v8/worker_durability.rs`, `kv-engine/src/wal/v8/parallel.rs`). Because a `FRONTIER`'s logical coverage need not match its physical predecessor range when `WriteGroup`s span frames, `FRONTIER` eligibility **must** continue to use `WorkerLocalDurabilityState::eligible_unreserved_prefix()` (requiring `prefix.ticket_end >= reserved_frontier_floor` and `last_frontier_ticket_end`), never `ready_ticket_end` alone.
- **Chain fields preserved**: Previous `FRONTIER` offset, generation, and BLAKE3 digest chain remain unchanged.

### Multi-SQE `WriteGroup` Durability Semantics

A `WriteGroup` (`kv-engine/src/wal/parallel/worker.rs`) can contain multiple `WriteBuffer`s and issue multiple SQEs:

- **Group-level durability**: A ticket range `[ticket_start, ticket_end)` is marked durable in `WorkerLocalDurabilityState` **only after every SQE belonging to its `WriteGroup` completes with its full expected byte count (`result == expected_len`)**.
- **No artificial 4 KiB splitting**: Multi-frame `WriteBuffer`s must **not** be split into separate 4 KiB SQEs just to attach `RWF_DSYNC`; doing so would destroy existing I/O coalescing.
- **Reused accounting**: Existing `GroupWriteResult` and group completion accounting are reused, but in V8 DSYNC mode they carry **durable completion** semantics (every SQE in the group executed with `RWF_DSYNC`) rather than non-durable write completion.

### Three Independent Coalescing Layers

| Coalescing Layer | Mechanism | Design Rule |
| --- | --- | --- |
| **`DATA` Write Coalescing** | Existing `WriteGroup` / `WriteBuffer` formation | Reduces SQEs and independent durability ops; never sacrifice `DATA` coalescing for OOO execution, and never stall OOO execution behind a batch barrier. |
| **`FRONTIER` Group Commit** | One `FRONTIER` `RWF_DSYNC` per `eligible_unreserved_prefix()` | All contiguous durable `[ticket_start, ticket_end)` ready when `FRONTIER` is eligible share one `FRONTIER` `RWF_DSYNC` write. |
| **Submission Batching** | Batch ready SQEs per `io_uring_enter` syscall | Reduces syscall overhead without waiting to accumulate completions. |

### M1 7-Stage State Machine & Separated Resource Lifetimes

| Stage | State | Entry Condition / Action | Resource Transition |
| --- | --- | --- | --- |
| **1** | `Allocated / Admitted` | Allocate `[ticket_start, ticket_end)`, physical offset, and `reserved_frontier_floor` | Ticket + admission quota acquired; `DirectBuf`s populated |
| **2** | `DATA Submitted` | Submit `WriteGroup` SQEs with `RWF_DSYNC` (`W_n` concurrent groups) | `DirectBuf`s owned by kernel for in-flight SQEs |
| **3** | `DATA Durable` | All SQEs of `WriteGroup` return `result == expected_len` (OOO allowed) | Reclaim `DirectBuf`s immediately on SQE CQE; mark `[ticket_start, ticket_end)` in `completed_slots` |
| **4** | `Eligible Durable Prefix` | Contiguous BLAKE3 fold + `eligible_unreserved_prefix()` (`ticket_end >= reserved_frontier_floor`) | `ValidatedReadyPrefix` produced; `FRONTIER` slot reserved |
| **5** | `FRONTIER Submitted` | Submit 1 `FRONTIER` SQE (`W1` per active segment) with `RWF_DSYNC` | `FRONTIER` `DirectBuf` owned by kernel; new `DATA` SQEs continue concurrently |
| **6** | `FRONTIER Durable` | `FRONTIER` CQE returns `result == WAL_V8_FRAME_LEN` and writer is not poisoned | Reclaim `FRONTIER` `DirectBuf`; verify chain/prefix invariants |
| **7** | `Published / Retired` | Advance durable cursor in strict ticket order; resume waiting clients | Release ticket, admission quota, and `FRONTIER` reservation |

`DirectBuf` I/O buffer lifetimes are strictly decoupled from ticket, admission quota, and `FRONTIER` reservation lifetimes so each is reclaimed at its own safe boundary.

### Codebase Integration & Bench-Gating Removal

| Module | Existing Symbols | RFC 038 Role |
| --- | --- | --- |
| `kv-engine/src/wal/parallel/worker.rs` | `IoWorker`, `build_staged_sqe()`, `WorkerSqeTag`, `GroupWriteResult`, `DurabilityNextOp` | `build_staged_sqe()` is shared by V4/V7/V8: pass an explicit V8 durability mode so `libc::RWF_DSYNC` is **never** applied globally to V4/V7. Enforce multi-SQE `GroupWriteResult` durability before marking tickets durable; skip steady-state `DurabilityNextOp::EnqueueFsync`. |
| `kv-engine/src/wal/v8/worker_durability.rs` | `WorkerLocalDurabilityState`, `completed_slots`, `eligible_unreserved_prefix()`, `ValidatedReadyPrefix` | Record OOO durable `WriteGroup`s, fold BLAKE3 prefix digests, and enforce `reserved_frontier_floor` / `last_frontier_ticket_end`. |
| `kv-engine/src/wal/v8/leader.rs` | `DurabilityPhase`, `poll_durability()`, `worker_local` | Add DSYNC phase transitions (no steady-state `FsyncPending`) behind an opt-in config in M1. **Before M5**, move correctness-critical `WorkerLocalDurabilityState` out of `#[cfg(feature = "bench")]` while keeping diagnostic timestamp rings bench-gated. |
| `kv-engine/src/wal/v8/recovery.rs` | `WalV8FrontierDiscovery`, prefix verification | Unchanged physical-order `FRONTIER` chain and BLAKE3 prefix verification. |

## 4. Correctness, Failure, and Crash-Recovery Invariants

1. **DATA-before-FRONTIER durability barrier**: `FRONTIER` covering `[ticket_start, ticket_end)` must never be submitted until every `WriteGroup` SQE in `[0, ticket_end)` has completed its `RWF_DSYNC` CQE with `result == expected_len` and `ticket_end >= reserved_frontier_floor`.
2. **Explicit `fsync` boundaries retained**: Segment file creation, parent directory entry durability, segment rotation/sealing, PITR archive handoff, and graceful shutdown continue to execute explicit `fsync`.
3. **Capability probe & fail-closed policy**: At WAL open / segment initialization, probe `io_uring` `Write` + `RWF_DSYNC` on the target filesystem/kernel. If unsupported (`-EINVAL` / `-EOPNOTSUPP`), fail closed (or fall back only when explicitly configured) — never silently strip `RWF_DSYNC` and run non-durable writes.
4. **Short-write / CQE error poisoning**: Any short write (`result != expected_len`) or negative CQE on `DATA` or `FRONTIER` immediately poisons the writer, stops issuing new SQEs, stops new runtime publications/ACKs, safely drains already-submitted SQEs, and preserves the original error.

### Poison vs. Recovery Boundary (Concurrent Error + In-Flight `FRONTIER`)

Consider this concurrent sequence: `DATA [0, 8)` is durable → `FRONTIER [0, 8)` is submitted → `DATA 9` returns `EIO` (poisoning the writer) → `FRONTIER [0, 8)` subsequently completes with success. The protocol distinguishes four states:

1. **Runtime publication**: **Forbidden** once poisoned (`durable_ticket_end` must not advance in memory after poison).
2. **Client ACK**: **Never sent** for `[0, 8)` (or `9`) after poison.
3. **On-disk `FRONTIER` durability**: `FRONTIER [0, 8)` **may already be durable on disk** even though no client ACK was sent.
4. **Crash recovery (`WalV8FrontierDiscovery`)**: Recovery is governed by the **actual valid on-disk `FRONTIER` chain and PITR hard manifest anchors**, not the last user-space ACKed `FRONTIER`. Recovery **is allowed and expected** to recover valid, unACKed durable `FRONTIER [0, 8)` while ignoring `DATA 9` and any orphan OOO `DATA` beyond `[0, 8)`. M2 **must** include deterministic crash-image and concurrent-error tests covering this exact race.

| Crash Window | On-Disk State | Recovery Outcome (`WalV8FrontierDiscovery`) |
| --- | --- | --- |
| Orphan OOO `DATA` | `DATA [N+1, N+2)` durable via `RWF_DSYNC`, `DATA [N, N+1)` missing, `FRONTIER` at `N` | Valid `FRONTIER` stops at `N`; `DATA [N+1, N+2)` beyond `N` is ignored. |
| Torn / missing `FRONTIER` | `DATA [N, N+k)` durable, `FRONTIER` for `[N, N+k)` torn or absent | Recovery stops at last valid chained `FRONTIER` at `N`. |
| UnACKed durable `FRONTIER` (post-poison) | `DATA [0, 8)` and `FRONTIER [0, 8)` durable; `DATA 9` failed | Recovery validates `FRONTIER [0, 8)` and recovers `[0, 8)`; `DATA 9` is excluded. |
| PITR active recovery | Active segment + manifest anchor | Validates prefix above hard manifest anchors before fallback and fresh-inode normalization; sealed/archive objects remain strict. |

## 5. Phased Execution Plan (M0 → M5) with Variable Isolation

To prevent attribution ambiguity, RFC 038 **never** mixes persistence protocol changes, segment pre-initialization, and group-commit policy changes in the same milestone:

| Phase | Scope | Key Requirement / Isolation Rule |
| --- | --- | --- |
| **M0** | RFC 038 design & invariants (this document) | Lock protocol, physical floor, multi-SQE group semantics, poison/recovery boundary, and M1–M5 isolation before code changes. |
| **M1** | `RWF_DSYNC` `DATA` + `FRONTIER` implementation | Concurrent in-flight `WriteGroup`s from day one behind opt-in V8 durability mode; scoped `RWF_DSYNC` in `build_staged_sqe()`; `eligible_unreserved_prefix()`; open-time probe; fail-closed drain. No segment pre-init changes. |
| **M2** | Correctness, OOO, crash recovery & sanitizers | Deterministic unit/integration tests, concurrent `FRONTIER`+`EIO` crash-image tests, `failpoint_*` tests, rotation, PITR, and `ASan`/`LSan` (`safety.yml`) pass. |
| **M3** | Real WAL GCP baseline comparison | Compare `V8 Native Async DSYNC` vs `V8 Native Async Short` (group-commit `Fsync`) and `V8 Segment` **without** segment pre-initialization across `Point1/8/16/32`, `Batch16/64`, `Mixed`, `Async C16–C128`; verify `0` `io-wq` dispatch via `trace-cmd` and inspect per-round `P99.9`. |
| **M4** | Isolated Segment Pre-Initialization | Add background preallocation/zeroing/sync behind an independent toggle; measure **end-to-end** WAL throughput, total host CPU (including background init), SSD bandwidth, and write amplification against M3. |
| **M5** | Productionization, soak, PITR & default promotion | Move correctness-critical `WorkerLocalDurabilityState` out of `#[cfg(feature = "bench")]`; run long soak, rotation, PITR archival/recovery, non-bench release qualification, and exit-gate evaluation. |

## 6. Exit Criteria (Default Promotion Gate)

`V8 Native Async DSYNC` replaces `V8 Segment` (and supersedes `V8 Native Async Short`) as the production default only when all of the following are demonstrated on same-host GCP qualification against both `V8 Segment` and `V8 Native Async Short`:

| Metric | Promotion Gate |
| --- | --- |
| `Point` / `Mixed` / `Async` Throughput | `≥ 98%` of `V8 Segment` and `V8 Native Async Short` |
| `Batch16` / `Batch64` Throughput | `≥ 97%` of `V8 Segment` and `V8 Native Async Short` |
| `P99` Latency | `≤ 105%` |
| `CPU/put` (total host CPU incl. M4 init) | Preserves or improves CPU efficiency without regression |
| `P99.9` Latency | Per-round inspection for extreme tail outliers |
| Steady-state `io-wq` dispatch | `0` `io_uring_queue_async_work` on `DATA`/`FRONTIER` writes |
| Non-Bench Production Correctness | `WorkerLocalDurabilityState` active without `bench` feature; full unit, integration, `ASan`/`LSan`, rolling, coverage, PITR, rotation, and crash-recovery/chaos CI green |
