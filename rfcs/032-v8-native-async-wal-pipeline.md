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

Reserve resources before assigning a timestamp or WAL ticket, and revalidate the active memtable and segment after any pre-admission wait. An async producer that hits resource or submission backpressure yields and retries through the shared admission and submission machinery. A pending wait holds no sequencer or coordinator guard. After ticket assignment, an engine-owned commit retains the active memtable lease and admission guard through terminal publication or failure.

DATA completion feeds the existing progress ring. Maintain digest and ready-prefix ordering. A single owner drives each segment's FRONTIER write, sync, and durable-prefix publication. A2 must establish progress when every caller is pending or cancelled. Evaluate the RFC 028 segment-owned driver for the async candidate before changing synchronous driver routing. Blocking FRONTIER I/O runs outside executor threads. Any handoff between caller-driven and segment-owned execution must drain or transfer ownership without overlapping FRONTIER operations.

The same durable prefix releases synchronous Condvar waiters and asynchronous Future waiters. Identify the durability target by segment and ticket. Give each waiter registration a separate identity so cancelling one Future removes only its own registration. Wake every remaining registration covered by the durable prefix or a terminal state. Register and recheck prefix or terminal state under a common synchronization protocol to avoid a lost notification. Wake outside coordinator critical sections and retire waiters on cancellation, poison, and close. A successful DATA CQE advances eligibility only. Complete the API call after durable-prefix coverage, memtable publication, and ordered MVCC publication.

## Cancellation, rotation, and shutdown

- Before admission, cancellation releases provisional resources. After admission, cancellation drops the caller's interest while engine-owned work proceeds. Loss of the commit owner must fail-stop the affected path and wake followers without acknowledging an unverified prefix.
- Rotation and PITR barriers drain the admitted work and seal the old segment in current order. Await drain without occupying a Tokio execution thread. A ticket from the old segment cannot be rebound or acknowledged by its successor.
- Close stops new admission, wakes blocked producers, and drains admitted commits and background durability work before releasing descriptors. Propagate errors to sync and async callers. Exercise close with a single executor thread, cancelled caller, occupied blocking slots, and a durability failure.
- Recovery tests must cover acknowledged Put visibility and PITR restore around rotation, failure, and cancellation. Preserve the existing distinction between acknowledged writes and writes whose caller cancelled after admission.

## Stages

| Stage | Deliverable |
| --- | --- |
| A0 | RFC, source audit, and same-host baseline for blocking async and synchronous Worker |
| A1 | V8 async durability waiter with deterministic publish/register race, same-ticket waiter cancellation, poison, and close tests |
| A2 | Engine-owned durability progress and single-driver ownership tests with no active caller |
| A3 | Async quota and ticket admission, plus nonblocking submission backpressure |
| A4 | Native V8 Point Put dispatch, deferred memtable publication, and ordered async MVCC publication |
| A5 | Cancellation, rotation, close, recovery, and PITR tests with mixed sync and async callers |
| A6 | Same-host GCP qualification of the complete candidate |
| A7 | Separate evaluation of Batch and transactions |

## Qualification

Reuse the GCP C4 Local SSD environment. Keep effective V8 Worker settings, workload, value size, durability rules, and blocking-pool limit fixed across the blocking-async and native-async arms. Report executor threads and achieved concurrency separately. For the synchronous Worker control, use synchronous writers equal to the logical concurrency and report its thread count separately. Interleave arms and report paired throughput, process CPU/put, P50/P99/P999, and observed in-flight ticket count. Record blocking-pool occupancy to verify the async path releases executor threads during durability waits.

| Executor threads | Concurrent Futures |
| ---: | --- |
| 1 | 1, 8, 16, 32 |
| 4 | 8, 16, 32, 64 |
| 8 | 16, 32, 64, 128 |

Proposed targets against existing blocking async are at least 10% lower CPU/put at matched logical concurrency and at least 20% higher throughput at high async concurrency. Guard synchronous Point and Batch against regressions and require durability, MVCC, and PITR correctness before promotion. The A0 baseline remains to be measured. Independent DATA I/O results do not score this pipeline.
