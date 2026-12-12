# RFC 037 — Durability primitives for Native Async WAL I/O

Status: Proposed

## 1. Question and scope

Can per-write data-integrity completion increase durable throughput as queue depth
rises, without increasing tail latency or CPU per durable byte? Native Async
remains the objective. This proposal starts with a standalone Linux file
microbenchmark. It changes no WAL code, format, recovery rule, default or group
commit parameter. It authorizes no cloud runs.

[RFC 036](036-multi-inflight-v8-durability-protocol.md) closed after
[149 runs](../docs/wal/benchmarks/rfc-036-u3c2-gcp-20261212/README.md).
Concurrent sync calls overlapped in ext4, but fewer operations per sync
confounded the throughput comparison. On Point32 the two-Fsync arm beat
the one-Fsync arm at W2 in five pairs and lost to W1 in all five.
Fix the logical group size before comparing I/O primitives. Leave W4 and W8
out of scope. The QD sweep below belongs to an independent file benchmark.

## 2. Comparable durability boundaries

All arms use one shared, preallocated regular file opened with `O_DIRECT`
and explicit disjoint offsets. One group occupies one contiguous aligned
write of G bytes. A group owns a slot from issue until its own data-integrity
completion. Count exactly G durable bytes once per successful group.

| Arm | Operation | Success required before releasing a slot |
| --- | --- | --- |
| A | Blocking positional write followed by `fdatasync` | Full write and successful sync on the shared file |
| B | io_uring WRITE followed by io_uring FSYNC with `IORING_FSYNC_DATASYNC` | Full write CQE before issuing the sync, then a successful sync CQE |
| C | io_uring WRITE with `RWF_DSYNC` in the write flags | Full successful write CQE with the flag in effect |

Linux defines [RWF_DSYNC](https://man7.org/linux/man-pages/man2/pwritev2.2.html)
as a per-write data-integrity request. A and B may synchronize more than the
target range. Credit only the group that received its own completion. Never
infer another group's success from incidental flushing. For B use explicit
CQE ordering because [io_uring fsync](https://man7.org/linux/man-pages/man3/io_uring_prep_fsync.3.html)
does not by itself order an outstanding write. Direct I/O alone supplies no
durability acknowledgment. No arm promises atomic writes, namespace durability
or one physical flush per completion.

Use a startup probe for every arm. Check open flags, alignment, operation
support, flags submitted and results. Treat unsupported modes as unavailable.
Reject short writes, failed syncs, missing or duplicate tokens, unexpected
fallback and readback mismatches. Stop issuing, drain outstanding work safely
and retain errors. Do not silently substitute a different primitive.

## 3. Proposed standalone experiment

- Sweep QD **1, 2, 4, 8, 16** for each arm. QD limits outstanding logical groups,
  including sync waits. Record achieved group depth and outstanding kernel
  requests separately. Never equate this QD with a WAL durability window.
- Start with G = 16 KiB and 1 GiB of measured writes per cell (65,536 groups).
  Keep total bytes and offsets identical. If a size sensitivity study is
  warranted, repeat at 4 and 64 KiB as separate strata. Never split one
  group into several synchronous writes in only one arm.
- Determine [direct I/O alignment](https://man7.org/linux/man-pages/man2/open.2.html)
  for the file, using STATX_DIOALIGN when available. Validate buffers, lengths
  and offsets. Preallocate, initialize every measured block, sync and drain
  before timing. Use an independent warm-up range and unique measured offsets.
  Separate first writes to unwritten extents from initialized overwrites.
- Use QD blocking workers in A and one issuer with the same ring settings
  in B and C. Fix CPU allocation, file system, device stack, payload generation
  and buffer reuse. Record affinity and kernel worker placement. A is a
  synchronous reference. B versus C isolates the primitive on the same API.
- Rotate arm order within matched rounds on the same host. Start with five
  rounds per cell. Record the schedule, source and binary hashes, kernel,
  mount options, device topology, file preparation and elapsed times.
  Time from first issue through final durable completion. Verify each group
  by offset, sequence number and checksum after timing. Readback tests data
  integrity only. Power-loss validation remains a separate prerequisite.

## 4. Measurements and decision

Report durable MiB/s, groups/s, CPU time per GiB, achieved QD, P50, P99 and
P99.9 issue-to-durable latency, sample counts, errors and retries. For A and B
also report write and sync times. Preserve per-round data and compare paired
C/B and B/A changes at each QD. Include the spread and direction of individual
pairs. Repeat uncertain cells before drawing a conclusion.

Collect traces in separate diagnostic runs. Correlate submissions and CQEs
by request identity. Track io-wq enqueues and execution time, same-inode
ext4 sync intervals, JBD2 waits and commits, device write QD and idle time,
and observable flush/FUA requests per durable GiB. Identify missing events
and lost samples. Separate discard and unrelated I/O. Overlay time intervals
to distinguish waiting from concurrent device work. Guest-visible overlap
alone cannot establish physical persistence parallelism.

Advance C to a separate protocol proposal only if it repeatedly improves
durable throughput over B at adjacent depths, with comparable or lower CPU
cost and tail latency, full correctness checks and no fallback. If C merely
moves work into io-wq or increases flush costs, retain the baseline. If the
device boundary is opaque, report that limitation and defer hardware claims.

## 5. WAL integration boundary

A later proposal must define how all covered DATA writes become durable
before a FRONTIER can certify their prefix, how the FRONTIER itself becomes
durable, and how publication remains contiguous under out-of-order completions.
A successful range write cannot certify an earlier range. Preserve the digest
chain, hard manifest anchors, poison and drain rules, rotation and shutdown
barriers. Require crash images for missing DATA, torn FRONTIER and predecessor
failure, plus recovery and PITR validation before considering adoption.
