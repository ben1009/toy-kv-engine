<p align="center">
  <img src="docs/assets/toykv-logo.png" alt="toy-kv-engine logo" width="180">
  <br>
  <sub>Logo artwork is a cartoonized interpretation of <a href="https://en.wikipedia.org/wiki/Diaoshuilou_Falls">Diaoshuilou Falls</a>.</sub>
</p>

# toy-kv-engine

[![Test](https://github.com/ben1009/toy-kv-engine/actions/workflows/test.yml/badge.svg)](https://github.com/ben1009/toy-kv-engine/actions/workflows/test.yml)
[![codecov](https://codecov.io/gh/ben1009/toy-kv-engine/graph/badge.svg)](https://codecov.io/gh/ben1009/toy-kv-engine)

`toy-kv-engine` is a small Rust LSM-tree key-value engine built for learning and
experimentation. The codebase is intentionally readable, but it also exercises
many production storage-system ideas: WAL durability, MVCC, compaction,
value-log separation, cache admission, TTL, range tombstones, async APIs, and
parallel scan. It also includes a checkpoint/backup API for taking consistent,
reopenable snapshots of live databases.

It is not a production database. It is a compact place to study how these pieces
fit together and to benchmark tradeoffs against engines such as Fjall.

## Quick Start

```bash
# Build the workspace
cargo build --workspace --all-features

# Install the preferred test runner once
cargo make install-nextest

# Run the default local test suite
cargo make test

# Run the full local gate: fmt, dep order, clippy, tests, typos
cargo make check

# Run process-level crash/failpoint chaos tests
cargo make test-chaos

# Start the interactive CLI
cargo run --bin kv-engine-cli -- --path /tmp/lsm.db --compaction leveled
```

The CLI supports basic manual operations such as `fill`, `get`, `del`, `scan`,
`dump`, `flush`, `full_compaction`, `checkpoint <target_dir>`, and `quit`.

## What It Implements

### Storage Core

- LSM-tree storage with active and immutable memtables, L0 overlap, and L1+
  non-overlapping levels.
- SSTables with block indexes, Bloom filters, optional prefix Bloom filters,
  checksums, and block cache integration.
- Pluggable compaction policy: no compaction, simple leveled, leveled, and
  tiered compaction.
- Copy-on-write state publication through `ArcSwap`, so reads take lock-free
  snapshots while flush and compaction install new versions.

### Durability And Writes

- Write-ahead logging is optional. Ordinary v4 WALs use ticket-based group
  commit with parallel I/O by default. New PITR WALs default to V8 with
  parallel I/O; V7 remains a supported Parallel compatibility format.
  Retained V5/V6 and older MVCC WALs use Leader I/O, and legacy unframed WALs
  use buffered I/O. See the
  [V8 adoption and compatibility note](docs/wal/rfc-026-v8-default-20261103.md).
- V7/V8 embed DATA/FRONTIER frames with one WAL sync per durability advance.
  V8 hashes canonical entries with BLAKE3 during producer encoding and folds
  a fixed-size prefix link in ticket order.
- Parallel WAL writes use `io_uring`, normally with `O_DIRECT`. V8 Parallel
  supports buffered worker I/O when the filesystem rejects direct I/O,
  preserving the DATA/FRONTIER and `fdatasync` durability ordering.
- Point-in-time recovery from archived WAL segments, with timeline-aware
  restore support.
- Batched writes through `write_batch`, including optimized same-batch publish
  and WAL grouping.
- Manifest recovery for SST and value-log metadata.

### Reads, Transactions, And Deletion

- Point reads, batch reads, range scans, prefix scans, and async scan cursors.
- Read-only MVCC snapshots with synchronous, async, and parallel scan views.
- MVCC snapshot isolation with optional serializable transactions using OCC.
- Watermark-based MVCC garbage collection.
- Point tombstones, range tombstones, and TTL-aware read/scan/compaction
  filtering.
- Compaction filters with manifest persistence.

### Caching And Value Separation

- Lock-free TinyUFO block cache with cache backfill on flush and compaction.
- Configurable cache admission for parallel scans.
- WiscKey-style value separation for large values through `.vlog` files.
- Per-file `.vidx` indexes for value-log GC liveness analysis.
- Weighted TinyUFO value cache for separated values.

### Checkpoint And Backup

- Sync and async checkpoint APIs that produce independent, reopenable database
  directories.
- Atomic no-replace publication through marked temporary directories with
  checkpoint target locks.
- SST and vLog file pinning so compaction and GC cannot remove selected files
  before checkpoint copy/link completes.
- Crash-window coverage through chaos failpoints for temp creation, file copy,
  manifest write, marker publication, final rename, and parent-directory sync.
- RFC 022's incremental backup repository is implemented: immutable SST/vLog
  objects are deduplicated across backups, with crash-consistent catalog,
  verification, retention, restore, cancellation, and recovery semantics.

### Async And Parallel Scan

- Async wrappers for open, close, get, batch_get, put, delete, delete_range,
  write_batch, sync, scan, prefix_scan, flush, compaction, and transactions.
- Engine-owned `BlockingExecutor` for cancellation-safe async wrappers around
  the synchronous engine.
- Native async durability and MVCC publication waits for non-serializable point
  writes with the default parallel v4 WAL; see the
  [integration report](docs/wal/rfc-024-native-async-integration-20261005.md) and
  the [one-put and batch64 matrix](docs/wal/benchmarks/rfc-024-native-async-vs-leader-20261005.md).
  The [latest batch64 rerun](docs/wal/benchmarks/rfc-024-native-batch64-leader-rerun-20261006.md)
  records the retained backend's eight- and sixteen-writer results. The full
  RFC performance gate remains unqualified.
- Chunk-first parallel async scan with shard planning, concurrent worker drain,
  `try_next_chunk`, `try_next_batch`, and execution stats.

## API Surface

Primary entry points live in `kv-engine/src/lsm_storage.rs`.

```rust
use kv_engine::lsm_storage::{KvEngine, LsmStorageOptions};

let db = KvEngine::open(path, LsmStorageOptions::default_for_test())?;

db.put(b"user:1", b"alice")?;
let value = db.get(b"user:1")?;

let mut iter = db.prefix_scan(b"user:")?;
while iter.is_valid() {
    println!("{:?} = {:?}", iter.key(), iter.value());
    iter.next()?;
}

db.close()?;
```

Use `snapshot()` for a read-only MVCC view shared across point reads and scans.
The snapshot pins visible versions until every clone and derived cursor is
dropped, so release it before closing the engine:

```rust
let snapshot = db.snapshot()?;
db.put(b"user:1", b"alice-v2")?;
assert_eq!(snapshot.get(b"user:1")?, Some(bytes::Bytes::from("alice")));

let mut scan = snapshot.prefix_scan(b"user:")?;
// Consume or drop `scan` and `snapshot` before `db.close()`.
drop(scan);
drop(snapshot);

let stats = db.snapshot_stats();
println!("{} snapshots; oldest pin: {:?}", stats.active_snapshots, stats.oldest_pinned_read_ts);
```

Async snapshot callers can use the same pinned view, including parallel scans:

```rust
use kv_engine::lsm_storage::{KvEngine, ParallelScanOptions};

let db = KvEngine::open_async(path, options).await?;
db.put_async(b"user:1", b"alice").await?;
let snapshot = db.snapshot()?;

let mut scan = snapshot
    .prefix_scan_parallel_async(b"user:", ParallelScanOptions::default())
    .await?;
while let Some(chunk) = scan.try_next_chunk().await? {
    for (key, value) in chunk.into_rows() {
        println!("{key:?} = {value:?}");
    }
}

drop(scan);
drop(snapshot);
db.close_async().await?;
```

## Architecture

The diagram shows the blocking-wrapper path. Default parallel v4 point writes
use owned async commit tasks and await durability and publication directly;
rotation and maintenance continue on the blocking executor.

```text
                        ┌─────────────────────────────┐
                        │       Public API Surface    │
                        │ sync:  open/get/put/scan    │
                        │ async: *_async + parallel   │
                        └──────────────┬──────────────┘
                                       │
                        ┌──────────────▼──────────────┐
                        │      BlockingExecutor       │
                        │   engine-owned sync->async  │
                        └──────────────┬──────────────┘
                                       │
        ┌──────────────────────────────┼──────────────────────────────┐
        │                              │                              │
┌───────▼────────┐            ┌────────▼────────┐            ┌────────▼────────┐
│   Write Path   │            │    Read Path    │            │  Parallel Scan  │
│                │            │                 │            │                 │
│ put ──► WAL ───┼──────┐     │ get ──► active  ├──────┐     │ plan_shards()   │
│   │   io_uring │      │     │   │      │      │      │     │   │             │
│   │ + O_DIRECT │      │     │   │   imm mems  │      │     │   ▼             │
│   ▼            │      │     │   │      │      │      │     │ ┌──┐ ┌──┐ ┌──┐  │
│ MemTable       │      │     │   │    concat   │      │     │ │W0│ │W1│ │W2│  │
│   │            │      │     │   ▼      │      │      │     │ └──┘ └──┘ └──┘  │
│   ▼            │      │     │ Bloom   Block   │      │     │   │    │    │    │
│ Immutable      │      │     │ Filter  Cache   │      │     │   ▼    ▼    ▼    │
│ MemTables      │      │     │   │      │      │      │     │ concurrent drain │
│   │            │      │     │   │   TinyUFO   │      │     │  try_next_chunk  │
│   ▼            │      │     │   │ + admission │      │     └──────────────────┘
│ Flush ──► SST ─┼──────┼────►│   ▼      ▼      │
│   │      │     │      │     │ vLog   SSTables │
│   │      └────►│ vLog │◄────┘ value sep       │
│   ▼            │      │
│ Compact ───────┼──────┘
│   │            │
│   └──── state update ──────────────────────────────────────┐
└───┼─────────────────────────────────────────────────────────┘
    │
    ▼
┌──────────────────────────────────────────────────────┐
│                    LSM Storage                       │
│                                                      │
│  ┌──────────┐  ┌──────────┐  ┌────────────────────┐ │
│  │ MemTable │  │ L0 SSTs  │  │ L1+ Levels         │ │
│  │ active   │  │ overlap  │  │ non-overlap        │ │
│  └──────────┘  └──────────┘  └────────────────────┘ │
│  ┌────────────┐ ┌──────────┐  ┌──────────────────┐ │
│  │ Immutable  │ │ Manifest │  │ vLog + .vidx     │ │
│  │ MemTables  │ │          │  │ value cache      │ │
│  └────────────┘ └──────────┘  └──────────────────┘ │
│                                                      │
│  ┌────────────────────────────────────────────────┐  │
│  │ MVCC Layer                                     │  │
│  │ snapshot isolation · OCC transactions          │  │
│  │ watermark GC · range tombstones · TTL          │  │
│  └────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────┘
```

## Repository Map

- `kv-engine/src/lsm_storage.rs` - core engine API, state management, reads,
  writes, scans, async wrappers, and parallel scan.
- `kv-engine/src/lsm_storage/` - native async point commits, shared shutdown,
  and memtable leases that protect pending publication during freeze,
  checkpoint, and GC.
- `kv-engine/src/wal.rs` - WAL, group commit, and `io_uring` durable writes.
- `kv-engine/src/wal/` - format registry, shared I/O worker, V4 pipeline,
  V7 embedded frontiers, and V8 composable prefix digests and recovery.
- `kv-engine/src/mem_table.rs` - lock-free skip-list memtable.
- `kv-engine/src/block.rs`, `kv-engine/src/table.rs` - SST block and table
  formats.
- `kv-engine/src/compact.rs`, `kv-engine/src/compact/` - compaction
  orchestration and policies.
- `kv-engine/src/mvcc.rs`, `kv-engine/src/mvcc/txn.rs` - timestamps,
  watermarks, snapshots, and transactions.
- `kv-engine/src/checkpoint.rs` - checkpoint/backup creation, file pinning,
  target locking, and atomic publication helpers.
- `kv-engine/src/pitr/` - PITR archive, manifest, timeline, and restore modules;
  see [RFC 023](rfcs/023-point-in-time-recovery.md).
- `kv-engine/src/vlog/` - value-log writer, reader, GC, and `.vidx` index.
- `kv-engine/src/cache.rs` - block cache and admission policy.
- `kv-engine/src/bin/` - CLI, write benchmark, async scan benchmark,
  compaction simulator, and chaos child process.
- `kv-engine/src/tests/` - in-crate coverage for storage, MVCC, compaction,
  checkpointing, and vLog behavior.
- `kv-engine/integration_tests/` - process-level chaos and cross-process
  persistence tests, declared as explicit Cargo targets.
- `kv-engine/benches/` - Criterion benchmarks for vLog, WAL, memtable, and
  range deletion paths.
- `rfcs/` - design notes for major features.
- [docs/](docs/README.md) - documentation index, benchmark reports, and
  implementation notes grouped by topic.

## Testing And Benchmarks

```bash
# Library tests
cargo nextest run --workspace --all-features --lib

# All tests and targets
cargo nextest run --workspace --all-features --all-targets

# Process-level crash/failpoint chaos tests
cargo make test-chaos

# Coverage report
cargo make test-cov

# Optional compaction accounting verifier
TOYKV_COMPACTION_SETSUM=1 cargo test --package kv-engine --features compaction-setsum tests::compaction

# Example Criterion benchmarks
cargo bench --package kv-engine --bench wal_bench
cargo bench --package kv-engine --bench vlog_benchmarks
```

The repo also carries a `write-perf` binary and an `async-phase3-perf` binary for
scenario-driven performance checks.

`write-perf --suite steady-state` includes RFC 018's validated steady-state
rows: point reads, missing reads, bounded scans, Zipfian mixed read/update
workloads, sustained ingest, idle, and `transaction_contention`. The
transaction row enables serializable mode, prepares a fresh hot-key database,
and reports attempts, commits, expected conflicts, block-cache hit/miss and
admission counters, WAL commit group/byte counters, and value-cache hit/miss
counters in the JSON records.
Default `--clone-golden` steady-state runs select the clone-compatible idle,
read, scan, and mixed rows; run `sustained_ingest` and
`transaction_contention` explicitly on fresh paths. For gate-ready artifacts,
run non-idle steady-state rows with `--latency-sample-every`, then use
`write-perf --validate-json <artifact.jsonl>` to enforce local steady-state
artifact checks, including embedded golden manifest digest validation, manifest
binding to row params and engine options, and task metadata binding to row
params before handing rows to cross-database comparison tooling. Runtime
`--clone-golden` runs also reject golden manifests whose `source_commit` does
not match the current build metadata from `GITHUB_SHA` or local git metadata;
unknown source metadata is not cloneable.

`cargo make check` runs the normal local gate and does not include the dedicated
chaos harness. Run `cargo make test-chaos` when validating crash recovery,
failpoint injection, and cross-process persistence behavior.

### Compaction Setsum Verifier

The `compaction-setsum` feature adds an optional invariant checker around the
compaction rewrite path. When `TOYKV_COMPACTION_SETSUM` is set to any value
except `0`, compaction records a commutative `setsum` digest of every input
point entry, every output point entry, and every entry that compaction is allowed
to drop. The verifier fails the compaction if:

```text
input != output + allowed_drops
```

This catches accounting bugs where compaction silently loses, duplicates, or
rewrites an entry outside the normal MVCC, TTL, range-tombstone, or compaction
filter drop rules. Keep it off for ordinary benchmarks because it hashes every
compacted point entry.

Useful targeted runs:

```bash
# Run the CI smoke check
TOYKV_COMPACTION_SETSUM=1 cargo test --locked --package kv-engine \
  --features compaction-setsum --lib \
  tests::compaction::test_task1_full_compaction -- --exact

# Run all in-crate compaction tests with the verifier enabled
TOYKV_COMPACTION_SETSUM=1 cargo test --locked --package kv-engine \
  --features compaction-setsum --lib tests::compaction

# `--all-features` also enables the verifier code; the env var still controls runtime use
TOYKV_COMPACTION_SETSUM=1 cargo nextest run --workspace --all-features --lib
```

## Performance Notes

The [parallel WAL overview](docs/wal/benchmarks/rfc-024-parallel-wal-benchmark.md) records
the current default, retained optimizations, and failed qualification controls.
Its V4 Leader comparisons distinguish the October 5 one-put matrix from
the October 6 batch64 rerun. V8 was selected as the PITR default by maintainer
decision and now defaults to Candidate Target8 per the
[RFC 028 closeout](docs/wal/rfc-028-v8-candidate-target8-default-20261126.md). The
[V7/V8 calibration report](docs/wal/benchmarks/rfc-026-v8-calibrated-states-20261103.md)
records the storage-state limits of the earlier comparison. The
[RFC 030 B9 qualification](docs/wal/benchmarks/rfc-030-v8-b9-final-qualification.md)
kept V8 Worker as the default DATA backend and Adaptive as an explicit option in builds with the `bench` feature.
Medium-concurrency Point P99 remains a known gap after the
[RFC 031 closeout](rfcs/031-v8-parallel-point-tail-latency.md).
[RFC 034](rfcs/034-v8-worker-owned-durability-state.md) closed with `V8 Segment`
retained as the interim production default and `V8 Native Async Short` retained
as a `bench`-only experimental mode, while
[RFC 035](rfcs/035-native-async-durability-pipeline-and-default.md) tracks Native
Async durability-pipeline optimization and production default promotion.

The current benchmark reports compare ToyKV with Fjall, RocksDB, Redb, and
SurrealKV through `crud-bench` using roughly matched embedded adapter settings.
In the latest 2026-07-13 durable Fjall comparison, ToyKV wins 16 of 17 full-run rows; a focused
`batch_read_100` rerun puts ToyKV ahead by about 13.5% after seeding the batch
workload correctly.

The latest 2026-07-23 embedded sync comparison for PR #194 shows ToyKV winning
11 of 12 skip-scan rows across ToyKV, Fjall, RocksDB, Redb, and SurrealKV.
ToyKV is roughly tied with RocksDB on point create/update/delete and leads every
large durable batch write row; `batch_delete_1000` is 5.45x faster than
SurrealKV, 16.69x faster than Fjall, and 19.10x faster than RocksDB in that
run. Focused scan reruns still put ToyKV ahead on all five no-index scan watch
rows, including the repeated `select(*) limit(100)` row from PR #173 where
ToyKV leads RocksDB by 28.3%.

See [ToyKV vs Fjall Benchmark Report](docs/benchmarks/bench-report-crud-bench-fjall.md)
for the full numbers, caveats, and artifact names. See
[ToyKV vs RocksDB Benchmark Report](docs/benchmarks/bench-report-crud-bench-rocksdb.md) for
the RocksDB comparison numbers, parity notes, gates, and next target.

When evaluating a write-path performance patch, run the
[`crud-bench`](https://github.com/ben1009/crud-bench) `perf-gate` checker
against the previous and current CSV artifacts:

```bash
cd "$CRUD_BENCH_CHECKOUT"
cargo run --release --bin perf-gate -- \
  --baseline-sync previous-toykv-sync.csv \
  --current-sync current-toykv-sync.csv \
  --baseline-nosync previous-toykv-nosync.csv \
  --current-nosync current-toykv-nosync.csv \
  --fjall-sync current-fjall-sync.csv
```

Add `--baseline-latency-sync` and `--current-latency-sync` with single-client
sync CSVs to gate p95/p99 latency. The latency gate uses the same default rows,
requires both p95 and p99 to pass, and allows at most 5% regression per metric.

## Docs And RFCs

### Reports

- [ToyKV vs Fjall Benchmark Report](docs/benchmarks/bench-report-crud-bench-fjall.md)
- [ToyKV vs RocksDB Benchmark Report](docs/benchmarks/bench-report-crud-bench-rocksdb.md)
- [Incremental Backup Benchmarks](docs/backup/backup-benchmarks.md)
- [vLog Benchmark Report](docs/benchmarks/bench-report-vlog.md)
- [DeleteRange Benchmark Report](docs/benchmarks/bench-report-deleterange.md)
- [PITR Performance Baseline](docs/pitr/pitr-performance.md)
- [Parallel WAL Benchmark Outcomes](docs/wal/benchmarks/rfc-024-parallel-wal-benchmark.md)
- [Native Async Versus Leader: One Put and Batch64](docs/wal/benchmarks/rfc-024-native-async-vs-leader-20261005.md)
- [Latest Native Batch64 Versus Leader Rerun](docs/wal/benchmarks/rfc-024-native-batch64-leader-rerun-20261006.md)
- [io_uring Benchmark Notes](docs/benchmarks/io-uring-bench.md)
- [Performance Profiling Report](docs/benchmarks/perf-profile.md)
- [Async Scan Findings](docs/async/async-scan-findings.md)
- [Parallel Scan Findings](docs/async/parallel-scan-findings.md)
- [Async Phase 3 Measurement Plan](docs/async/async-phase3-measurement.md)

### Implementation Records

- [RFC 022 Incremental Backup Implementation Plan](docs/backup/rfc-022-incremental-backup-plan.md)
- [RFC 023 PITR Implementation Plan](docs/pitr/rfc-023-pitr-implementation-plan.md)
- [RFC 024 Parallel WAL Implementation Plan](docs/wal/rfc-024-parallel-wal-implementation-plan.md)
- [RFC 025 Embedded-Frontier WAL Implementation Plan](docs/wal/rfc-025-parallel-wal-embedded-frontiers-implementation-plan.md)
- [RFC 026 Composable Prefix Digest Implementation Plan](docs/wal/rfc-026-implementation-plan.md)
- [RFC 028 V8 Candidate Target8 Default Promotion](docs/wal/rfc-028-v8-candidate-target8-default-20261126.md)
- [V8 PITR WAL Default Adoption](docs/wal/rfc-026-v8-default-20261103.md)
- [Parallel v4 WAL Default Adoption](docs/wal/rfc-024-parallel-wal-default-20261005.md)

### RFCs

Design documents are grouped by subsystem. RFC numbers preserve the design
history; the existence of an RFC does not imply that its proposal was adopted.

**Current development focus: Native Async WAL**

- [035: Native Async Durability Pipeline & Production Default](rfcs/035-native-async-durability-pipeline-and-default.md) — overarching
  durability optimization and default-promotion plan; qualification remains open.
- [039: MVCC Sequencer & WAL Admission Critical-Section Splitting](rfcs/039-mvcc-sequencer-and-admission-splitting.md) — current work on
  producer parallelism, ordered admission, and write-path scalability. See the
  [convergence roadmap](docs/wal/rfc-039-m5a-workerlocal-architecture-audit.md),
  [M7a benchmark report](docs/wal/benchmarks/rfc-039-m7a-gcp-20261216/README.md),
  and [Loom concurrency tests](docs/wal/rfc-039-loom.md).

**Design index**

| Subsystem | RFCs |
| --- | --- |
| LSM storage & caching | [001: Key-Value Separation](rfcs/001-key-value-separation.md) · [004: Cache Backfill](rfcs/004-cache-backfill.md) · [006: Prefix Search](rfcs/006-prefix-search.md) · [007: Prefix Bloom Filters](rfcs/007-prefix-bloom-filter.md) · [008: Prefetching](rfcs/008-prefetching.md) |
| Deletion & compaction | [009: Compaction Filters](rfcs/009-compaction-filter.md) · [010: Range Tombstones](rfcs/010-delete-range.md) · [016: TTL](rfcs/016-ttl.md) · [020: Merge Operator](rfcs/020-merge-operator.md) |
| MVCC & snapshots | [005: MVCC](rfcs/005-mvcc.md) · [017: MVCC Garbage Collection](rfcs/017-mvcc-garbage-collection.md) · [021: Public Snapshot API](rfcs/021-public-snapshot-api.md) |
| Async & parallel execution | [003: Thread-per-Core with compio](rfcs/003-thread-per-core-compio.md) · [014: Async Operations](rfcs/014-async-operations.md) · [015: Parallel Scan](rfcs/015-parallel-scan.md) |
| Backup & recovery | [019: Checkpoint and Backup API](rfcs/019-checkpoint-backup.md) · [022: Incremental Backup and Restore](rfcs/022-incremental-backup.md) · [023: Point-in-Time Recovery](rfcs/023-point-in-time-recovery.md) |
| WAL foundations & formats | [002: io_uring Disk Writes](rfcs/002-io-uring-disk-writes.md) · [012: Parallel WAL](rfcs/012-parallel-wal.md) · [024: Dedicated WAL I/O Pipeline](rfcs/024-dedicated-wal-pipeline.md) · [025: Embedded Frontiers (V7)](rfcs/025-parallel-wal-embedded-frontiers.md) · [026: Composable Prefix Digests (V8)](rfcs/026-composable-wal-prefix-digest.md) |
| V8 write-path optimizations | [027: Point Progress Ring](rfcs/027-v8-point-progress-ring.md) · [028: Dedicated Durability Driver](rfcs/028-v8-dedicated-durability-driver.md) · [029: Solo Direct DATA](rfcs/029-v8-solo-direct-data.md) · [030: Adaptive DATA Backend](rfcs/030-v8-adaptive-data-backend.md) · [031: Point Tail Latency (closed)](rfcs/031-v8-parallel-point-tail-latency.md) |
| Native Async foundations | [032: Native Async WAL Pipeline](rfcs/032-v8-native-async-wal-pipeline.md) · [033: Unified Native Async I/O Engine](rfcs/033-v8-unified-native-async-io-engine.md) · [034: Worker-Owned Durability State (closed)](rfcs/034-v8-worker-owned-durability-state.md) |
| Durability research | [036: Multi-In-Flight Durability (closed; not promoted)](rfcs/036-multi-inflight-v8-durability-protocol.md) · [037: Durability Primitives (closed)](rfcs/037-native-async-durability-primitives.md) · [038: RWF_DSYNC WAL (opt-in experiment; tuning closed)](rfcs/038-native-async-dsync-wal.md) |
| Testing & benchmarking | [011: db_bench-Style Harness](rfcs/011-db-bench-harness.md) · [013: Chaos Testing](rfcs/013-chaos-testing.md) · [018: Steady-State Benchmark Suite](rfcs/018-steady-state-benchmark-suite.md) |

V7 remains a supported PITR compatibility format; V8 is the default format for
new PITR WALs. Native Async default promotion is a separate qualification goal.
See the [complete RFC directory](rfcs/) and [WAL documentation index](docs/wal/README.md)
for individual decisions, implementation notes, and benchmark evidence.

## License

See [LICENSE](LICENSE).
