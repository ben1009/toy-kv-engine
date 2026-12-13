# RFC 038 — Native Async `RWF_DSYNC` WAL Durability Protocol

Status: Proposed (M0)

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

RFC 038 replaces the steady-state `DATA -> FRONTIER -> Fsync` state machine with a protocol built on one principle:

> **Out-of-order execution, independent durability (`RWF_DSYNC`), ordered publication.**

Subsequent `DATA` frames must **never** stall waiting for an earlier `DATA` frame's completion or for an active `FRONTIER` write (bounded only by admission quota, `DirectBuf` capacity, SQ capacity, or segment rotation).

```text
Layer 1: Segment Preparation (fallocate; optional pre-init isolated in M4; explicit fsync on create/rotate)
    │
    ▼
Layer 2: Group/Frame Formation & Concurrent RWF_DSYNC DATA Submission
    ├── DATA ticket N   ──► io_uring Write (O_DIRECT | RWF_DSYNC) ──┐
    ├── DATA ticket N+1 ──► io_uring Write (O_DIRECT | RWF_DSYNC) ──┼─► Out-of-order durable CQEs
    └── DATA ticket N+2 ──► io_uring Write (O_DIRECT | RWF_DSYNC) ──┘
                                                                          │
Layer 3: OOO Durable Completion Ring & Ordered Publication                ▼
    WorkerLocalDurabilityState::completed_slots ──► BLAKE3 contiguous prefix (ValidatedReadyPrefix)
        ──► FRONTIER Write (O_DIRECT | RWF_DSYNC, no steady-state Fsync SQE)
        ──► Ordered Publication / Client ACK on FRONTIER CQE
```

- **Layer 1 — Segment Preparation**: Segment creation, `fallocate` preallocation, directory entry durability, and rotation sealing use explicit `fsync` boundaries. Optional segment pre-initialization is deferred to **M4** so M3 measures the pure `RWF_DSYNC` protocol delta.
- **Layer 2 — Concurrent `RWF_DSYNC` `DATA` Submission**: From **M1 day one**, multiple `DATA` frames may be in flight concurrently without a serial DSYNC prototype. Each 4096-byte `O_DIRECT` aligned `DATA` SQE sets `rw_flags(libc::RWF_DSYNC)` so each `DATA` CQE certifies data-integrity durability for that frame independently.
- **Layer 3 — Out-of-Order Completion Ring, `FRONTIER` `RWF_DSYNC`, and Ordered Publication**: `WorkerLocalDurabilityState::completed_slots` records out-of-order durable `DATA` completions, folds canonical BLAKE3 entry digests into a contiguous `ready_ticket_end` (`ValidatedReadyPrefix`), and submits a single 4096-byte `O_DIRECT` `FRONTIER` write with `RWF_DSYNC` (eliminating steady-state `Fsync` SQEs). Client ACKs and durable cursor publication occur in strict ticket order only after the covering `FRONTIER` `RWF_DSYNC` CQE succeeds.

## 3. Protocol Mechanics & Codebase Integration

### Zero On-Disk Format Change

RFC 038 preserves the existing V8 on-disk layout: `WAL_V8_FRAME_LEN` (`4096`), `WAL_V8_HEADER_LEN`, `WalV8Frontier`, ordered BLAKE3 `prefix_digest`, and `segment_incarnation`. Existing V8 recovery, PITR archival, and manifest anchors remain format-compatible.

### Codebase Integration Points

| Module | Existing Symbols | RFC 038 Role |
| --- | --- | --- |
| `kv-engine/src/wal/parallel/worker.rs` | `IoWorker`, `WorkerSqeTag`, `DurabilityNextOp` | Issue `DATA` and `FRONTIER` `Write` SQEs with `rw_flags(libc::RWF_DSYNC)`; dispatch OOO `DATA` and `FRONTIER` CQEs; skip `DurabilityNextOp::EnqueueFsync` on the steady-state DSYNC path. |
| `kv-engine/src/wal/v8/worker_durability.rs` | `WorkerLocalDurabilityState`, `completed_slots`, `ValidatedReadyPrefix` | Track OOO durable `DATA` completions, fold BLAKE3 prefix digests, and produce contiguous `ValidatedReadyPrefix` descriptors for `FRONTIER`. |
| `kv-engine/src/wal/v8/leader.rs` | `DurabilityPhase`, `poll_durability()` | Add DSYNC durability phase transitions (no steady-state `FsyncPending`) behind an explicit opt-in config/mode before any default promotion. |
| `kv-engine/src/wal/v8/recovery.rs` | `WalV8FrontierDiscovery`, prefix verification | Unchanged physical-order `FRONTIER` chain and BLAKE3 prefix verification; orphan OOO `DATA` frames beyond the last valid `FRONTIER` are ignored on recovery. |

### Concurrency, Backpressure & Group Commit

- **Bounded `DATA` concurrency**: Concurrent in-flight `DATA` SQEs are bounded by `max_inflight_data_sqes`, `DirectBuf` pool capacity, and admission quota.
- **Single in-flight `FRONTIER` per active segment**: At most one `FRONTIER` `RWF_DSYNC` SQE is in flight per active segment at a time to keep `FRONTIER` chain links and physical offsets strictly deterministic, while new `DATA` `RWF_DSYNC` SQEs continue to submit and complete concurrently.
- **Group-commit coalescing**: Any contiguous `DATA` tickets that become durable while a `FRONTIER` is in flight are coalesced into the next `FRONTIER` `RWF_DSYNC` write (one `FRONTIER` SQE covers the entire newly durable contiguous prefix).

## 4. Correctness, Failure, and Crash-Recovery Invariants

1. **DATA-before-FRONTIER durability barrier**: A `FRONTIER(ticket_start..=ticket_end)` SQE must never be submitted until every `DATA` frame in `..=ticket_end` has completed its `RWF_DSYNC` CQE with `result == expected_len`.
2. **Explicit `fsync` boundaries retained**: Segment file creation, parent directory entry durability, segment rotation/sealing, PITR archive handoff, and graceful shutdown continue to execute explicit `fsync` — `RWF_DSYNC` only replaces steady-state `DATA` durability and per-cycle `FRONTIER` `Fsync` SQEs.
3. **Capability probe & fail-closed policy**: At WAL open / segment initialization, probe `io_uring` `Write` + `RWF_DSYNC` support on the target filesystem and kernel. If unsupported (`-EINVAL` / `-EOPNOTSUPP`), fail closed (or fall back only if explicitly configured by the caller) — never silently strip `RWF_DSYNC` and proceed with non-durable writes.
4. **Short-write / CQE error poisoning**: Any short write (`result != expected_len`) or negative CQE on `DATA` or `FRONTIER` immediately poisons the writer, stops issuing new SQEs, drains all in-flight SQEs, preserves the original error, and never advances `durable_ticket_end` past the last verified `FRONTIER`.

### Crash-Recovery Matrix

| Crash Window | On-Disk State | Recovery Outcome (`WalV8FrontierDiscovery`) |
| --- | --- | --- |
| Orphan OOO `DATA` | `DATA(N+2)` durable via `RWF_DSYNC`, `DATA(N+1)` missing, `FRONTIER` at `N` | Valid `FRONTIER` stops at `N`; `DATA(N+2)` beyond `N` is ignored and never published. |
| Torn / missing `FRONTIER` | `DATA(N+1..=N+k)` durable, `FRONTIER(N+k)` torn or absent | Recovery stops at last valid chained `FRONTIER(N)`; uncommitted suffix is truncated/ignored cleanly. |
| Durable `FRONTIER` | `DATA(N+1..=N+k)` durable and `FRONTIER(N+k)` durable | `FRONTIER(N+k)` validates `prefix_digest` and advances recovered prefix to `N+k`. |
| PITR active recovery | Active segment + manifest anchor | Validates prefix above hard manifest anchors before fallback and fresh-inode normalization; sealed/archive objects remain strict. |

## 5. Phased Execution Plan (M0 → M5) with Variable Isolation

To prevent attribution ambiguity, RFC 038 **never** mixes persistence protocol changes, segment pre-initialization, and group-commit policy changes in the same milestone:

| Phase | Scope | Key Requirement / Isolation Rule |
| --- | --- | --- |
| **M0** | RFC 038 design & invariants (this document) | Lock protocol, invariants, and M1–M5 isolation boundaries before code changes. |
| **M1** | `RWF_DSYNC` `DATA` + `FRONTIER` implementation | Concurrent in-flight `DATA` frames from day one behind opt-in config; open-time `RWF_DSYNC` probe; fail-closed error drain. No segment pre-initialization changes. |
| **M2** | Correctness, OOO, crash recovery & sanitizers | Deterministic unit/integration tests, `failpoint_*` tests, crash recovery, rotation, PITR, and `ASan`/`LSan` (`safety.yml`) pass. |
| **M3** | Real WAL GCP baseline comparison | Compare `V8 Native Async DSYNC` vs `V8 Native Async Short` (group-commit `Fsync`) and `V8 Segment` **without** segment pre-initialization across `Point1/8/16/32`, `Batch16/64`, `Mixed`, `Async C16–C128`; verify `0` `io-wq` dispatch via `trace-cmd` and inspect per-round `P99.9`. |
| **M4** | Isolated Segment Pre-Initialization | Add background preallocation/zeroing/sync behind an independent toggle; measure **end-to-end** WAL throughput, total host CPU (including background init), SSD bandwidth, and write amplification against M3. |
| **M5** | Long-running soak, PITR & default promotion | Soak, rotation, PITR archival/recovery, non-bench release qualification, and exit-gate evaluation for default promotion. |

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
| Non-Bench Production Correctness | Full unit, integration, `ASan`/`LSan`, rolling, coverage, PITR, rotation, and crash-recovery/chaos CI green |
