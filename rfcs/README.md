# RFCs

Design proposals, architecture decisions, and evaluation history for `toy-kv-engine`.

Status legend: **Implemented** (in `main`), **Active** (in progress), **Opt-in** (behind explicit config or feature), **Proposed** / **Draft** / **Research** (not implemented), **Closed** (evaluated or superseded).

## Core Storage, MVCC & Query

| RFC | Status | Notes |
| --- | --- | --- |
| [001: Key-Value Separation](001-key-value-separation.md) | Implemented | Phases 1–3 & vLog index implemented; Phase 4 partial |
| [004: Cache Backfill on Flush and Compaction](004-cache-backfill.md) | Implemented | |
| [005: Multi-Version Concurrency Control](005-mvcc.md) | Implemented | |
| [006: Prefix Search](006-prefix-search.md) | Implemented | |
| [007: Prefix Bloom Filters](007-prefix-bloom-filter.md) | Implemented | |
| [008: Block and Value Prefetching](008-prefetching.md) | Proposed | |
| [009: Compaction Filters](009-compaction-filter.md) | Implemented | |
| [010: Range Tombstones](010-delete-range.md) | Implemented | |
| [014: Async Operations End-to-End](014-async-operations.md) | Active | Partially implemented |
| [015: Parallel Scan](015-parallel-scan.md) | Implemented | Merged in PR #158 |
| [016: Native Time-To-Live (TTL) Support](016-ttl.md) | Implemented | |
| [017: MVCC Garbage Collection](017-mvcc-garbage-collection.md) | Proposed | |
| [020: Merge Operator](020-merge-operator.md) | Proposed | |
| [021: Public Snapshot API](021-public-snapshot-api.md) | Implemented | |

## Backup, Checkpoint & PITR

| RFC | Status | Notes |
| --- | --- | --- |
| [019: Checkpoint and Backup API](019-checkpoint-backup.md) | Implemented | |
| [022: Incremental Backup and Restore](022-incremental-backup.md) | Implemented | Merged in PR #286 |
| [023: Point-in-Time Recovery](023-point-in-time-recovery.md) | Implemented | Local PITR |

## WAL & Durability (Current Architecture & Active Tracks)

| RFC | Status | Notes |
| --- | --- | --- |
| [024: Dedicated WAL I/O Pipeline](024-dedicated-wal-pipeline.md) | Implemented | Default for ordinary v4 WALs |
| [025: Parallel WAL with Embedded Frontiers and One Sync](025-parallel-wal-embedded-frontiers.md) | Implemented | V7 compatibility format (default superseded by RFC 026) |
| [026: Composable WAL Prefix Digests](026-composable-wal-prefix-digest.md) | Implemented | Default V8 format for new PITR WALs |
| [035: Native Async Durability Pipeline & Production Default](035-native-async-durability-pipeline-and-default.md) | Active | `native_async` productionized opt-in (U5a/U6d); default promotion tracked via RFC 039 |
| [039: MVCC Sequencer & WAL Admission Critical-Section Splitting](039-mvcc-sequencer-and-admission-splitting.md) | Active | M0–M5b, M7a, M7b.1–M7b.3 & Loom safety models merged; M7c/M8/M9 next |

## Benchmarking & Testing

| RFC | Status | Notes |
| --- | --- | --- |
| [011: db_bench-Style Benchmark Harness](011-db-bench-harness.md) | Draft | |
| [013: Chaos Testing](013-chaos-testing.md) | Implemented | |
| [018: Steady-State Benchmark Suite](018-steady-state-benchmark-suite.md) | Implemented | |

<details>
<summary><strong>WAL &amp; I/O Design History, Closed Evaluations &amp; Research (14 RFCs)</strong></summary>

| RFC | Status | Notes |
| --- | --- | --- |
| [002: io_uring for Disk Writes](002-io-uring-disk-writes.md) | Research | Early research; superseded by RFC 012/024+ |
| [003: Thread-per-Core with compio](003-thread-per-core-compio.md) | Proposed | Deferred while CPU-bound |
| [012: Parallel WAL with io_uring and O_DIRECT](012-parallel-wal.md) | Closed | Partially implemented; evolved into RFC 024–026 |
| [027: V8 Point Progress Ring](027-v8-point-progress-ring.md) | Closed | F0 prototype stopped; Cursor promoted under RFC 028 Target8 |
| [028: V8 Dedicated Durability Driver](028-v8-dedicated-durability-driver.md) | Closed | D3a not promoted; closed via V8 Candidate Target8 default |
| [029: V8 Solo Direct DATA](029-v8-solo-direct-data.md) | Closed | Experimental; superseded by RFC 030 / scheduled for M5c cleanup |
| [030: Adaptive V8 DATA Backend](030-v8-adaptive-data-backend.md) | Opt-in | `bench`-only experimental backend; Worker remains default |
| [031: V8 Parallel Point Tail Latency Optimization](031-v8-parallel-point-tail-latency.md) | Closed | No production change after 129 GCP runs |
| [032: V8 Native Async WAL Pipeline](032-v8-native-async-wal-pipeline.md) | Closed | Native `put_async` foundation; superseded by RFC 033–035 |
| [033: V8 Unified Native Async I/O Engine](033-v8-unified-native-async-io-engine.md) | Closed | Unified worker-local loop; superseded by RFC 034–035 |
| [034: V8 Worker-Owned Durability State](034-v8-worker-owned-durability-state.md) | Closed | `V8 Segment` kept as interim default; continued in RFC 035 |
| [036: Multi-In-Flight V8 WAL Durability Protocol (U3c)](036-multi-inflight-v8-durability-protocol.md) | Closed | Evaluated, not promoted (`W=1, F=1` kept) |
| [037: Durability Primitives for Native Async WAL I/O](037-native-async-durability-primitives.md) | Closed | 343-run standalone study; fed into RFC 038 |
| [038: Native Async `RWF_DSYNC` WAL Durability Protocol](038-native-async-dsync-wal.md) | Opt-in / Closed | 200-run tuning track closed; kept experimental |

</details>
