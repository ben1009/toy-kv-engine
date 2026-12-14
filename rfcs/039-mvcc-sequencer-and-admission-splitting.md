# RFC 039 — MVCC Sequencer & WAL Admission Critical-Section Splitting

Status: Proposed (M0 Design)

Parent RFC: [RFC 035 — Native Async Durability Pipeline & Production Default](035-native-async-durability-pipeline-and-default.md)

## 1. Motivation & Empirical Evidence

Across RFC 035 U5b (`docs/wal/benchmarks/rfc-035-u5b-gcp-20261214/README.md`) and U6d (`docs/wal/benchmarks/rfc-035-u6d-gcp-20261214/README.md`), promoting `WorkerLocal` durability state, `Short` coalescing, `EventDriven` 5 µs coordinator retry, and `EventDriven` `ExtentPending` wakeup reduced `v8_native` `CPU/put` by `-4.20%` to `-18.07%` across all 11 workloads and recovered most of the low/mid-concurrency tail-latency gap (`point8` P99 delta `+33.33%` → `+2.34%`, `point16` P99 delta `+23.74%` → `+5.48%`, `mixed` passing `+6.02%` TPS / `-4.96%` P99).

However, high-concurrency Point writes exhibit a hard throughput plateau shared by both `v8_segment` and `v8_native`:

| Workload | `v8_segment` TPS (U6d) | `v8_native` TPS (U6d) | Δ TPS | `v8_native` API P99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| `point32` | 76,899.9 | 75,266.8 | -2.99% | 1,208.2 |
| `async_c32` | 79,589.6 | 77,230.7 | -3.00% | 1,264.0 |
| `async_c64` | 79,462.0 | 77,232.0 | -2.72% | 1,752.6 |
| `async_c128` | 79,541.1 | 77,186.2 | -2.96% | 2,508.2 |

Scaling async client concurrency 4× (`async_c32` → `async_c128`) produces zero throughput gain (`77,231` → `77,186` ops/s) while API P99 doubles (`1,264` → `2,508 µs`).

In RFC 035 U5b's instrumented `Point32` sequencer-diagnostic runs (`group3_point32_seq_diag`, `--features bench`, `n = 1,562` samples per run, distinct binary from U6d unprofiled production), `LsmMvccInner::admit_v8_point_put` held `self.write_lock` (`MutexLockKind::MvccSequencer`) for **`12.45 µs` mean CPU** (`14.72 µs` mean wall) on `v8_native` (`13.13 µs` CPU / `15.74 µs` wall on `v8_segment`), implying a conditional serial ceiling of `1,000,000 / 12.45 ≈ 80,341` ops/s (`~96.1%` saturated by U6d's `77.2K` ops/s).

**Goal**: Minimize the serialized `MvccSequencer` critical section to **`<= 8.0 µs` mean CPU** (target `> 125K` ops/s serial ceiling) by moving all non-ordering work out of `self.write_lock`, without weakening MVCC/WAL ordering invariants or altering on-disk formats.

## 2. Current Critical-Section Audit

Inspection of `LsmMvccInner::admit_v8_point_put` (`kv-engine/src/mvcc.rs:1695-1823`) and `WalV8ParallelWriter::admit_prepared_point_batch_inner` (`kv-engine/src/wal/v8/leader.rs:16885-17103`) shows the following work currently executed **inside** `self.write_lock`:

1. **Timestamp & unwind setup** (`mvcc.rs:1719-1729`):
   - `self.reserve_commit_ts()` (`SeqCst` atomics on `commit_gate`, `next_commit_ts`, `in_flight`)
   - `self.guard_versioned_commit_unwind(memtable, commit_ts)`
   - `self.pitr_recorded_at_for_commit(commit_ts)` → `std::time::SystemTime::now()` + `next_pitr_recorded_at()` monotonic atomic clamp
2. **Quota reservation & buffer acquisition** (`leader.rs:16901-16906`, `16989-17020`):
   - `reserve_and_allocate_batch_resources()` → `reserve_batch_resources()` acquiring `WalV7ReservationOwner`'s mutex (and on `SourceSpoolLimit`, calling `flush_pending_slack_releases()` / `discard_speculative_tail()`!)
   - `DirectBufAllocation::new(buffer_bytes)` when `preallocated_buffer` is `None` (aligned buffer allocation)
3. **Coordinator admission & extent policy registration** (`leader.rs:17023-17084`, `14847-14877`):
   - `WalV8LeaderAdmissionPublisher::admit_and_publish()` → `self.coordinator.admit_and_publish_with(...)` (acquires `coordinator.alloc` lock, assigns `segment_ticket` and `first_data_offset`, publishes digest/frame slot)
   - Inside the `admit_and_publish_with` callback: `preallocator.register_data_range(...)` acquires `ExtentStateLock` (`Mutex<WalV8ExtentPreallocationState>`) even when the 1 MiB extent window is already classified
4. **Post-admission job construction** (`leader.rs:17087-17102`):
   - `WalV8FrameJob` construction and `ticket_resources` bookkeeping (for non-deferred reservations)

### U5b `Point32` Measured Substage CPU Breakdown (`v8_native`, `r0`/`r1` Means)

| Substage (`mvcc.rs` / `leader.rs`) | `r0` Mean (µs) | `r1` Mean (µs) | Must Hold `write_lock`? |
| --- | ---: | ---: | --- |
| `commit_setup_cpu_ns` (`reserve_commit_ts` + `SystemTime::now`) | 0.745 | 0.766 | `reserve_commit_ts` yes; `SystemTime::now` pre-sampleable |
| `admit_reserve_resources_cpu_ns` (`WalV7ReservationOwner::reserve_batch`) | 1.195 | 1.220 | **No** (quota bytes known pre-lock) |
| `admit_data_buffer_acquire_cpu_ns` (`DirectBufAllocation::new` / unwrap) | 0.545 | 0.585 | **No** (size known pre-lock) |
| `admit_coordinator_enter_and_alloc_lock_cpu_ns` | 1.357 | 1.339 | Only ticket/offset assignment needs order |
| `admit_register_callback_cpu_ns` (`register_data_range` / `ExtentStateLock`) | 0.412 | 0.414 | **Fast-path lockless** for already-classified windows |
| `admit_ticket_publish_and_signal_cpu_ns` | 0.739 | 0.736 | Ordering / coordinator state |
| `admit_frame_job_construct_cpu_ns` | 0.321 | 0.345 | **No** (pure struct assembly) |
| `admit_wal_finish_cpu_ns` + uninstrumented call/guard overhead | ~4.413 | ~4.419 | Includes sub-timer & `MemTable` dispatch overhead |
| **Total `sequencer_hold_cpu_ns`** | **12.362** | **12.532** | **Target: `<= 8.0 µs`** |

## 3. Non-Negotiable Correctness Invariants

Any splitting of `LsmMvccInner::admit_v8_point_put` and `WalV8ParallelWriter` admission must preserve:

1. **Strict `commit_ts` ↔ `segment_ticket` total order**: If commit $A$ receives `commit_ts(A) < commit_ts(B)`, then $A$ MUST receive `segment_ticket(A) < segment_ticket(B)` and appear strictly earlier in the V8 WAL ordered digest/prefix chain.
2. **Monotonic PITR `recorded_at` along `commit_ts`**: `recorded_at(A) <= recorded_at(B)` whenever `commit_ts(A) < commit_ts(B)`. Pre-sampling `SystemTime::now()` outside `write_lock` is valid only if monotonic clamping (`last_recorded_at.fetch_max(...)` or clamping under `write_lock`) still executes in `commit_ts` order.
3. **`commit_gate` / barrier drain linearizability**: No write admitted before or during `stop_commit_admission_and_capture()` may escape the barrier's `in_flight` drain or mutate coordinator state after admission closes.
4. **Pre-sequencer resource & unwind safety**:
   - A `WalV7OwnedBatchReservation` or `DirectBufAllocation` acquired before `write_lock` MUST be RAII-owned so any early error (including `commit_gate` closure, poison, or rotation) drops/returns the quota without leaking or marking it `admitted`.
   - `discard_speculative_tail()` must continue to exclude concurrent coordinate assignment (`coordinator.with_allocation_tail`).
5. **Serializable OCC & format isolation**: Zero changes to V4/V7/V8 on-disk formats, `Transaction` OCC conflict checks, or `Caller`/`Segment` fallback semantics.

## 4. Staged Execution Plan (M0 → M4)

- **M0 — Design & Audit (this RFC)**: Document critical-section breakdown, invariants, and acceptance gates. No runtime changes.
- **M1 — Pre-Sequencer Resource Acquisition & Timestamp Sampling**:
  - Move `DirectBufAllocation::new` / `WalV8PointBufferPreallocation` unwrapping, fast-path `WalV7ReservationOwner::reserve_batch()` (falling back to `SourceSpoolLimit` reclamation outside `write_lock` when needed), and `SystemTime::now()` wall-clock sampling *before* acquiring `self.write_lock`.
  - Keep monotonic `recorded_at` clamping in `commit_ts` order.
  - Validate with unit/sanitizer tests + 40-run GCP `Point32` / `Async C32–C128` measurement (unprofiled + `seq_diag`).
- **M2 — Lock-Free `ExtentStateLock` Fast Path & Post-Sequencer `FrameJob` Assembly**:
  - Cache the active classified extent window boundary atomically in `WalV8ExtentPreallocator` so `register_data_range()` skips `ExtentStateLock` on the common already-classified `PointOnly` window fast path (preserving strict `ExtentStateLock` serialization on window transitions and `discard_speculative_tail()`).
  - Defer `WalV8FrameJob` construction and non-ordering `ticket_resources` bookkeeping until after `write_guard` is dropped.
  - Validate with deterministic concurrency tests + GCP measurement.
- **M3 — Sequencer / Coordinator Lock Consolidation (Conditional)**:
  - If M1 + M2 still leave `sequencer_hold_cpu_ns > 8.0 µs`, evaluate consolidating `MvccSequencer` and `coordinator.alloc` handoff or ordered batch-admission combining, keeping `commit_ts ↔ segment_ticket` order intact.
- **M4 — Full Non-Bench Release Qualification (`--no-default-features --release`)**:
  - Re-run the 11-workload (`v8_segment` vs `v8_native`) GCP matrix on unprofiled production binaries to verify `Point32` / `Async C32–C128` scaling and re-evaluate RFC 035 default promotion.

## 5. Quantitative Gates & Non-Goals

- **Primary Sequencer Gate**: `sequencer_hold_cpu_ns` mean reduced from `~12.45 µs` to **`<= 8.0 µs`** on `Point32` (`group3_point32_seq_diag`).
- **Scaling Gate**: Measurable throughput increase on `Point32` and `Async C32–C128` on non-`bench` Release builds without regressing `Point1`, `Point8`, `CPU/put`, or API `P99`.
- **Safety Gate**: Zero regressions in `Check`, `Test` (unit + integration), `Safety` (ASan/LSan), and `Rolling` CI, including crash recovery, rotation, PITR, and serializable OCC tests.
- **Non-Goals**: Do not introduce WAL sharding, Hybrid `fdatasync` drivers, or V8 on-disk format changes; keep `Native Async` unified `io_uring` as the target architecture.
