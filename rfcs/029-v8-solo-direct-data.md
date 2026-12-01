# RFC 029 — Experimental V8 Solo Direct DATA

**Status**: Proposed

## Motivation

A single Point writer pays for a DATA worker round trip on every Put. The writer encodes and submits DATA through a channel, the worker submits the write and delivers its completion, and the writer resumes to advance durability. With one writer there is little opportunity to overlap that round trip with another Put. Stage A in #592 reduced Point1 DATA submission CPU by 15.58% and total CPU per Put by 3.54%, with a 1.13% throughput gain. Stage B tests whether removing the round trip shortens the critical path.

## Execution mode

Select the DATA backend when opening the segment. The default is the existing parallel worker. A bench-only Solo Direct option requires an explicitly serial Point1 workload with V8, Cursor progress, and direct FRONTIER. Reject unsupported settings at open and reject batch or overlapping writes before admission. Hold an exclusive writer lease through durability completion. An instantaneous in-flight count cannot establish ownership. The Solo backend owns all DATA writes for the segment, including across concurrent open, close, and rotation boundaries. Construct no DATA worker for that backend. Each successor segment must be opened with its own explicitly selected backend.

## Submission and completion

1. Admit the ticket and encode the aligned DATA buffer using the existing offset allocation and digest rules.
2. Validate the assigned range and registered FRONTIER gaps, ensure the extent is prepared, and consume the associated source credit using the existing rules.
3. Issue an aligned positional write through the caller using the segment's direct I/O descriptor. Keep the buffer and segment alive until the write returns. Validate the exact byte count and the admitted ticket and range. A complete DATA write makes the ticket eligible for completion, subject to the existing digest and ordering prerequisites.
4. Apply the completion through the coordinator's existing validated DATA transition. Retire the buffer and commit submission bookkeeping once. The caller then advances the existing FRONTIER and sync path. Acknowledgment follows successful FRONTIER publication and the existing MVCC ordering.

The prototype must identify the shared completion transition and document its ordering relative to digest readiness and submission cursor advancement. Preserve the current lock order and keep blocking I/O outside the coordinator mutex. Close and rotation must wait for the writer lease or fail before taking ownership. A failed or short write, rejected completion, or failed FRONTIER sync uses existing poison and fail-stop handling. After a partial write, recovery decides the valid prefix. The segment remains bound to its chosen backend throughout failure handling.

## Validation

Test aligned writes and recovery across successive embedded FRONTIER frames. Inject short writes, hard errors, completion rejection, and FRONTIER sync failure. Verify that a failed ticket cannot receive an acknowledgment and that recovery accepts only a valid durable prefix. Exercise overlapping callers, batch rejection, close during a write, and segment roll. Verify the default worker path for concurrent Point and Batch.

Compare Stage B against the same source with the worker backend selected, using a baseline that includes Stage A once available. Use five counterbalanced Point1 pairs with identical WAL settings, storage layout, and latency sampling. Capture process CPU, throughput, and tail latency for scores. Measure context switches and DATA, FRONTIER, and sync latency in separate diagnostic runs. Confirm that Solo ran direct DATA writes and that the worker arm used Cursor Direct. The stage targets are 10,000 Put/s, at most 45 μs CPU per Put, and 40% fewer context switches per Put. Check Point16 and Batch for regressions on the default backend.

FRONTIER buffer reuse and automatic backend selection are separate proposals.
