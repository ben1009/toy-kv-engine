# RFC 032 — V8 Native Async WAL Pipeline

Status: Proposed

## Scope

Enable native `put_async()` for non-serializable Point Put on V8 Parallel with the Worker DATA backend. Sync and async callers share admission, MVCC sequencing, DATA encoding, the io_uring Worker, the progress ring, and the durability protocol. Preserve V8 bytes, recovery, PITR, and the public API. Gate the first V8 path at the `put_async()` entry point before it delegates to `write_batch_async()`. Carry the Point Put origin into the owned task and recheck the active WAL format and Worker backend at admission, including after a retry. Batch, transactions, and other backends keep their current dispatch until separately qualified. A one-entry call to `write_batch_async()` retains its batch dispatch.

Build on [RFC 014](014-async-operations.md), [RFC 024](024-dedicated-wal-pipeline.md), and the V8 progress ring in [RFC 027](027-v8-point-progress-ring.md). Revisit the ownership model from [RFC 028](028-v8-dedicated-durability-driver.md) for async workloads. Its dedicated driver did not become the synchronous default. Keep the [direct DATA screening](../docs/wal/experiments/v8-concurrent-direct-data-gcp-20261204.md) as historical context. The experiment records the subsequent decision to pause bounded `pwrite` screening while RFC 032 proceeds.

## Current path

- [Engine native write dispatch](../kv-engine/src/lsm_storage/native_write.rs) can enter `write_entries_native()` through the general Parallel selector. That selector checks Parallel I/O, MVCC, and non-serializable mode. The active memtable check then takes the blocking fallback for a PITR batch WAL that is outside the V7 branch. V8 satisfies that condition, so the bounded blocking executor runs the full synchronous MVCC write. A0 measures this effective V8 Worker path and verifies the active format and backend. V7 Parallel uses blocking preparation and admission, then awaits WAL durability. Ordinary V4 Parallel supports native buffer and durability waits.
- [Parallel WAL runtime](../kv-engine/src/wal/parallel/runtime.rs) already provides `wait_durable_async`. Use its waiter pattern and the existing admitted commit guard and ordered async MVCC publication as precedents. V8 ticket identity and progress remain with the [V8 coordinator](../kv-engine/src/wal/v8/parallel.rs).
- The [V8 leader](../kv-engine/src/wal/v8/leader.rs) currently drives durability from callers. Registering a Future for notification alone would leave progress dependent on another caller when every async writer goes pending.

One caller awaiting each Put before submitting the next still has one logical request in flight. Concurrent Futures can increase offered concurrency within the existing WAL resource limits.

## Shared pipeline and ownership

### Ordered admission

An independent preparation permit can cover input preflight and private scratch allocation before the MVCC sequencer. Acquire shared WAL admission quota in sequencer order. A producer waiting outside the sequencer holds neither a formal quota reservation nor a sequencer or coordinator guard. After a pre-admission wait, revalidate the active memtable, WAL segment, and backend before attempting admission again.

[The current V8 Point path](../kv-engine/src/mvcc.rs) reserves CommitTS and admits its WAL ticket within the same MVCC write-lock critical section. Preserve that ordering for both sync and async writers. In A3, retryable quota backpressure must yield before consuming a CommitTS or ticket. Keep the sequenced admission step free of suspension points after assigning CommitTS. Once assigned, complete the commit through its engine-owned path or use the existing failure handling to settle the timestamp and any WAL reservation. Caller cancellation cannot abandon the timestamp or turn it into an ordinary retry. Once admitted, the engine-owned commit retains its active memtable lease and admission guard through publication or terminal failure.

### Fixed durability ownership

Select the driver mode when a segment opens. The control uses the existing caller-driven mode. The native async candidate uses a fixed segment-owned driver shared by synchronous and asynchronous writers. Keep that mode for the segment's lifetime. Only the segment driver advances durability and performs FRONTIER writes and syncs in the candidate. DATA completion feeds the existing progress ring and preserves digest and ready-prefix ordering. Blocking FRONTIER I/O runs outside Tokio executor threads. A2 must demonstrate durable progress when every caller is pending or cancelled.

### Waiter lifecycle

The same durable prefix releases synchronous Condvar waiters and asynchronous Future waiters. Identify a durability target by its segment and ticket end. Each Future owns one registration ID and one current Waker. Repeated polls reuse that registration and update its Waker when needed. Register or update the Waker and check the durable prefix and terminal state under the same synchronization protocol so concurrent publication cannot lose a wakeup. Cancelling a Future removes only its registration. On durable-prefix publication, extract all covered registrations as a batch and wake their Wakers after releasing the lock. Use the same extraction and wakeup discipline on terminal failure.

A successful DATA CQE advances eligibility only. Complete the API call after durable-prefix coverage, memtable publication, and ordered MVCC publication.

## Cancellation, rotation, and shutdown

- Before admission, cancellation releases provisional resources. After admission, cancellation drops the caller's interest while engine-owned work proceeds. Loss of the commit owner must fail-stop the affected path and wake followers without acknowledging an unverified prefix.
- Rotation and PITR barriers drain the admitted work and seal the old segment in current order. Await drain without occupying a Tokio execution thread. A ticket from the old segment cannot be rebound or acknowledged by its successor.
- Closing stops new admission and wakes blocked producers. Admitted tickets remain eligible for durability and pending waiters continue waiting while the driver drains them. Waiters whose targets become durable complete normally. Poisoned segments wake pending waiters with an error under the existing fail-stop rules. Final close occurs after admitted commits and background durability work drain, then releases descriptors. An unresolved admitted ticket at final close is a failure, never a successful acknowledgement. Exercise graceful drain with a single executor thread, a cancelled caller, and occupied blocking slots. Test poison separately with a durability failure.
- Recovery tests must cover acknowledged Put visibility and PITR restore around rotation, failure, and cancellation. Preserve the existing distinction between acknowledged writes and writes whose caller cancelled after admission.

## Stages

| Stage | Deliverable |
| --- | --- |
| A0 | RFC, source audit, and same-host baseline for blocking async and synchronous Worker |
| A1 | V8 async durability waiter with deterministic publish/register races, replacement Wakers, independent same-ticket cancellation, graceful close drain, and poison tests |
| A2 | Fixed segment-owned durability progress and single-driver ownership tests with no active caller |
| A2.5 | Same-host native async durability screening with blocking preparation and admission, followed by async durability wait |
| A3 | Async admission and nonblocking submission backpressure, guided by A2.5 results |
| A4 | Native V8 Point Put dispatch, deferred memtable publication, and ordered async MVCC publication |
| A5 | Cancellation, rotation, close, recovery, and PITR tests with mixed sync and async callers |
| A6 | Same-host GCP qualification of the complete candidate |
| A7 | Separate evaluation of Batch and transactions |

## Qualification

A2.5 compares the current blocking-async control with a candidate that keeps preparation and admission on the same bounded blocking executor. The candidate returns the admitted commit to the engine-owned async task and releases the blocking slot before waiting for durability. Report this as a comparison of async waiting plus fixed driver ownership against the current control. Use the result to decide whether to proceed to A3. A4 then integrates the native Point Put path with async admission and the existing async publication machinery.

Reuse the GCP C4 Local SSD environment. Keep effective V8 Worker settings, workload, value size, durability rules, and blocking-pool limit fixed across the blocking-async and native-async arms. Report executor threads and achieved concurrency separately. For the synchronous Worker control, use synchronous writers equal to the logical concurrency and report its thread count separately. Interleave arms and report paired throughput, process CPU/put, P50/P99/P999, and observed in-flight ticket count. Record blocking-pool occupancy to verify the candidate frees blocking slots during durability waits. Also report blocking-worker CPU per completed Put, DATA tickets per Worker submission group, and WAL tickets covered per successful FRONTIER fdatasync. These counters distinguish changes in blocking executor cost, DATA batching, and group commit size.

| Executor threads | Concurrent Futures |
| ---: | --- |
| 1 | 1, 8, 16, 32 |
| 4 | 8, 16, 32, 64 |
| 8 | 16, 32, 64, 128 |

Proposed targets against existing blocking async are at least 10% lower CPU/put at matched logical concurrency and at least 20% higher throughput at high async concurrency. Guard synchronous Point and Batch against regressions and require durability, MVCC, and PITR correctness before promotion. The A0 baseline remains to be measured. Independent DATA I/O results do not score this pipeline.
