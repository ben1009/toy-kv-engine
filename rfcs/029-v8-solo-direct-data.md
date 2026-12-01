# RFC 029 — Experimental V8 Solo Direct DATA

**Status**: Proposed

## Motivation

A single Point writer pays for a DATA worker round trip on every Put. The writer encodes and submits DATA through a channel, the worker submits the write and delivers its completion, and the writer resumes to advance durability. With one writer there is little opportunity to overlap that round trip with another Put. The initial Stage A variant in #592 reduced Point1 DATA submission CPU by 15.58%. The merged variant restored the original Batch gap check. Separate A/B captures against the same baseline reported these paired medians.

| Point1 metric | Initial B | Merged C |
| --- | ---: | ---: |
| Process CPU per Put | −3.54% | −0.68% |
| Throughput | +1.13% | +1.29% |

Use the merged Stage A code (`dd2bd4c1`) as the starting baseline for Stage B.

## Execution mode and resources

Select the DATA backend at segment open. Solo Direct is available only in bench builds for an explicitly serial V8 Point1 workload with Cursor progress and direct FRONTIER. Validate these settings before opening the experimental backend. Every successor segment validates and binds its backend at open.

```rust
enum WalV8DataBackend {
    Worker {
        client: IoWorkerClient<WalV8DataBuffer>,
        worker: Mutex<Option<IoWorker<WalV8DataBuffer>>>,
    },
    #[cfg(feature = "bench")]
    SoloDirect {
        data_file: File,
        ownership: SoloWriterOwnership,
    },
}
```

Solo Direct owns its aligned DATA descriptor and writer state. It constructs no DATA worker, worker slots, completion channel, or worker wakeup transport. Worker is the default backend and uses the existing submit path behind static enum dispatch without additional locks, allocations, or dynamic dispatch. Common coordinator, extent, and FRONTIER resources retain their existing ownership.

## Writer lease

Use one segment state to serialize lease acquisition with the start of close or rotation. The state tracks an active lease and whether the segment is open, closing, or poisoned. Acquire the lease only when open and idle. Close changes the state to closing before waiting for any active lease to drain. Poison disables new leases immediately and leaves the active owner responsible for unwinding. Releasing a lease wakes close if needed and preserves the segment's terminal state.

Check the operation class and acquire the lease before WAL admission and any irreversible MVCC allocation. A batch or overlapping writer is rejected before admission without poisoning the WAL. Keep the lease on the enclosing write operation across `WalV8FrameJob::finish()` and `wait_durable()`, through durable publication and resource retirement. A rotation retry releases any unused old segment lease before waiting for that segment to close. Once a ticket is admitted, a panic, an abandoned operation, or an I/O error must run the existing poison and cleanup path before releasing the lease. An unadmitted operation can release its lease without poisoning.

## Submission and completion

1. Under the writer lease, admit the ticket, encode the aligned DATA buffer, mark digest and frames ready in the existing order, and install ticket resources.
2. Validate the admitted ticket, exact physical range, and any registered FRONTIER gaps. Ensure the extent is prepared and consume its source credit using existing accounting.
3. Issue the caller's aligned positional DATA write outside the coordinator mutex. Keep the buffer and segment alive through the write. Require the exact expected byte count. After success, commit the submission cursor and retire any crossed gap registrations exactly once.
4. Stage a single local completion with the identity and validated range or byte count required by the existing Cursor completion path. The same caller takes this event into the durability driver's completion batch exactly once. The Solo branch of `advance_and_snapshot_inner()` must feed that batch to `coordinator.advance_and_snapshot(driver, &batch, capture_monotonic_ns)` rather than falling through to the queue-free `frontier_ready_snapshot()` branch. Use the existing coordinator completion validation and progress cursor.
5. Continue through FRONTIER construction, `fdatasync`, durable publication, and resource retirement. Release the lease after `wait_durable()` succeeds. Acknowledgment remains subject to the existing MVCC ordering.

A short or failed write publishes no success event and leaves the submission cursor unadvanced. Completion rejection and FRONTIER sync failure use the existing poison and fail-stop path. Recovery decides the valid prefix after partial I/O. Preserve the existing lock order throughout.

## Validation

Test aligned writes and recovery across successive embedded FRONTIER frames. Inject short writes, hard errors, completion rejection, and FRONTIER sync failure. Verify that a failed ticket cannot receive an acknowledgment and that recovery accepts only a valid durable prefix. Exercise overlapping callers, batch rejection, close during a write, and segment roll. Verify the default worker path for concurrent Point and Batch.

Compare Stage B against the same source with the worker backend selected, using a baseline that includes Stage A once available. Use five counterbalanced Point1 pairs with identical WAL settings, storage layout, and latency sampling. Capture process CPU, throughput, and tail latency for scores. Measure context switches and DATA, FRONTIER, and sync latency in separate diagnostic runs. Confirm that Solo ran direct DATA writes and that the worker arm used Cursor Direct. Qualification requires the following results.

| Point1 metric | Target |
| --- | --- |
| Process CPU per Put | ≤45 μs and ≥10% reduction versus the worker arm |
| Throughput | ≥10,000 Put/s and ≥10% improvement versus the worker arm |
| Context switches per Put | ≥40% reduction versus the worker arm |
| P99 | ≤5% regression |

Use paired results for relative comparisons. Verify that the default Worker path has no regression on Point16 and Batch.

## Implementation order

1. B1 defines the backend enum, open validation, and writer lease.
2. B2 implements the caller's aligned positional DATA write.
3. B3 stages local completion and feeds the existing coordinator progress cursor.
4. B4 covers failure, rotation, and recovery.
5. B5 runs GCP qualification after correctness checks pass.

FRONTIER buffer reuse and automatic backend selection are separate proposals.
