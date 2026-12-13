# RFC 037 — Durability primitives for Native Async WAL I/O

Status: Closed (standalone mechanism study complete across 343 runs: M1 did not pass §4.2 ([175-run report](../docs/wal/benchmarks/rfc-037-m1-gcp-20261213/README.md)); M1b ([72-run matched-throughput & kernel trace report](../docs/wal/benchmarks/rfc-037-m1b-gcp-20261213/README.md)) met the §4.4 alternative research entry for M2; M2 ([96-run 4 KiB & unwritten-extent report](../docs/wal/benchmarks/rfc-037-m2-gcp-20261213/README.md)) passed all 9 cells on throughput, process CPU, and zero `io-wq` dispatch). Next: RFC 038 evaluates `RWF_DSYNC` against the existing group-commit WAL baseline and accounts for any segment pre-initialization cost in end-to-end throughput.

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
  The initialized overwrite matrix has three arms × five depths × five
  rounds = 75 runs and 75 GiB measured. Exclude probes, file preparation,
  warm-up and diagnostics. Never split a group in only one arm.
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

### 4.1 CPU accounting

Normalize each CPU delta to CPU seconds per successfully durable GiB over
the measured interval. Report process user plus system time across threads
and host busy time separately. For the latter sum user, nice, system, IRQ and
softirq tick deltas across CPUs from /proc/stat and divide by CLK_TCK.
Exclude idle, iowait and steal. Do not add guest fields already included in
user or nice. Use a quiet dedicated host and record background activity.
Flag missing counters, insufficient resolution or interference as inconclusive.

In separate diagnostic passes, attribute on-CPU intervals to io-wq workers
servicing the benchmark ring and JBD2 threads for the target journal.
Use scheduler events and thread identities, correlate requests and record
unattributed or shared intervals. Report both views separately. Host busy
already covers these tasks and process accounting may overlap them. Never
sum the four views or claim savings solely from a lower process CPU number.

### 4.2 Engineering gates

These are proposed decision thresholds. Plot throughput against achieved
depth for every arm, including scaling relative to QD1. Within each QD use
the median of five matched percentages, 100 × (C/B − 1), for each metric.
Require the same two adjacent tested depths to pass all performance gates.

| Metric | Required at each depth |
| --- | --- |
| Durable MiB/s | At least +10% |
| Host busy CPU seconds/GiB | At most +5% |
| P99 | At most +5% |
| P99.9 | Reject a rise above 5% in at least three of five pairs |
| Readback, token and I/O errors | Zero across all runs |
| Unexpected fallback | Zero across all runs |

Preserve failures. Missing pairs or unresolved CPU attribution preclude a
pass. Inspect QD4/8/16 for scaling and examine io-wq and flush costs before
advancing. If gains disappear at higher depths, stop before WAL integration.

### 4.3 Required follow-up before a protocol proposal

Only after the first matrix passes, repeat the qualifying depth pair with
4 KiB initialized overwrites and with first writes to preallocated unwritten
extents at both 16 and 4 KiB. Apply the same gates separately. Use fresh
ranges, verify extent state before timing and keep warm-up disjoint.
This separates small-write cost from extent conversion and inode updates.
Initialized overwrite results alone cannot qualify real WAL traffic.
A later integration study must cover segment rotation and heterogeneous
DATA and FRONTIER sizes. No result here changes the WAL protocol.

### 4.4 Alternative research entry for M2 (via M1b)

Although M1 did not pass §4.2 at two adjacent depths due to device-bandwidth
saturation above QD2 and a QD2 P99 regression, M1b established across 15/15
matched-throughput pairs at 300/450/600 MiB/s that `RWF_DSYNC` reduces
process/schedstat CPU/GiB while bypassing per-group `io-wq` enqueues (`0` vs
`16,448`). Without retroactively marking M1 as passed, these M1b findings
authorize the standalone M2 microbenchmark (4 KiB initialized overwrites and
4/16 KiB unwritten-extent B/C comparisons at QD 1/2/4) as a prerequisite before
any WAL protocol proposal.

## 5. WAL integration boundary

A later proposal must define how all covered DATA writes become durable
before a FRONTIER can certify their prefix, how the FRONTIER itself becomes
durable, and how publication remains contiguous under out-of-order completions.
A successful range write cannot certify an earlier range. Preserve the digest
chain, hard manifest anchors, poison and drain rules, rotation and shutdown
barriers. Require crash images for missing DATA, torn FRONTIER and predecessor
failure, plus recovery and PITR validation before considering adoption.
