<p align="center">
  <img src="docs/assets/toykv-logo.png" alt="toy-kv-engine logo" width="180">
  <br>
  <sub>Logo artwork is a cartoonized interpretation of <a href="https://en.wikipedia.org/wiki/Diaoshuilou_Falls">Diaoshuilou Falls</a>.</sub>
</p>

# toy-kv-engine

[![Test](https://github.com/ben1009/toy-kv-engine/actions/workflows/test.yml/badge.svg)](https://github.com/ben1009/toy-kv-engine/actions/workflows/test.yml)
[![codecov](https://codecov.io/gh/ben1009/toy-kv-engine/graph/badge.svg)](https://codecov.io/gh/ben1009/toy-kv-engine)

**A Rust LSM-tree storage engine exploring concurrent execution, crash-consistent
durability, and database performance engineering.**

ToyKV is a research and engineering project for designing, implementing, and
empirically evaluating storage-system architectures. It combines a functional
embedded KV engine with detailed RFCs, reproducible benchmark campaigns, and
correctness tests. It is not a production-ready database.

Current research focuses on separating parallel write preparation and
out-of-order I/O execution from ordered admission, durability, and MVCC
publication.

[Architecture](#architecture) · [Performance](#performance-notes) ·
[Correctness](#correctness--verification) · [Quick Start](#quick-start) ·
[RFCs](#rfcs)

## Technical Highlights

| Area | Capabilities |
| --- | --- |
| Storage | LSM tree, immutable memtables, SSTables, Bloom filters, pluggable compaction, lock-free read snapshots via ArcSwap |
| Transactions | MVCC snapshot isolation, optional serializable OCC, watermark-based GC |
| Durability | Parallel WAL, ticket-based group commit, V7/V8 embedded DATA/FRONTIER records, V8 BLAKE3 prefix digests, PITR |
| Large values | WiscKey-style value separation, per-file liveness indexes, weighted value cache |
| Reads | Point/batch reads, range and prefix scans, async snapshot and parallel scan APIs |
| Lifecycle | Reopenable checkpoints, incremental backup, retention, verification, restore and recovery |
| Correctness | Unit/integration tests, crash/failpoint chaos tests, Loom credit models, optional compaction setsum accounting |

## Architecture

### Storage engine

```mermaid
flowchart TD
    API["Sync and async KV APIs"] --> WRITE["Write / transaction path"]
    API --> READ["Read / snapshot / parallel scan"]
    WRITE --> MVCC["MVCC sequencing and publication"]
    MVCC --> WAL["WAL admission and durability"]
    WAL --> MEM["Active / immutable memtables"]
    MEM --> FLUSH["Flush / compaction"]
    FLUSH --> SST["SSTables and manifest"]
    FLUSH --> VLOG["Value-log storage"]
    READ --> MEM
    READ --> CACHE["Block / value caches"]
    CACHE --> SST
    CACHE --> VLOG
    SST --> BACKUP["Checkpoint / incremental backup"]
    VLOG --> BACKUP
    WAL --> PITR["Archived WAL / PITR"]
```

Logical subsystem relationships; the arrows are not a complete call graph.
Async APIs use an engine-owned blocking executor where needed. Native async
durability and publication waits are available on supported write paths;
rotation, maintenance, and other blocking work are not implied to be fully async.

### Native Async WAL — target architecture

The design separates execution ownership from ordering. Producers prepare
resources concurrently; a sequencer orders admission; a worker-local event loop
handles I/O and durability progress; the coordinator publishes durable progress
before ordered MVCC publication. The following is a **target** logical pipeline
(RFCs 035 and 039), not a claim that every hot-path stage is already non-blocking.

```mermaid
flowchart TD
    P1["Async producer"] --> PREP["Parallel preparation / resource credit"]
    P2["Async producer"] --> PREP
    P3["Async producer"] --> PREP
    PREP --> SEQ["Ordered admission: commit TS, ticket, offset"]
    SEQ --> ENCODE["Parallel DATA frame encoding"]
    ENCODE --> IO["WorkerLocal: io_uring DATA I/O"]
    IO --> PREFIX["Completed contiguous prefix / digest folding"]
    PREFIX --> GROUP["Group selection / FRONTIER write / WAL sync"]
    GROUP --> PUB["Coordinator: durable publication / retirement"]
    PUB --> VIS["Ordered MVCC publication"]
```

- **Parallel execution:** move resource allocation and frame construction out of
  the ordered critical section; overlap independent DATA I/O.
- **Single execution owner:** WorkerLocal tracks DATA completions, digest folding,
  eligible prefixes and durability progress on the I/O worker.
- **Ordered effects:** advance only a validated contiguous durability prefix;
  preserve crash-recovery semantics and ordered MVCC visibility.
- **Bounded resources:** tickets, byte credit and preparation permits apply
  backpressure; retirement releases resources according to the protocol.

See the [WorkerLocal ownership and convergence plan](docs/wal/rfc-039-m5a-workerlocal-architecture-audit.md)
for the detailed ownership map and the [WAL documentation](docs/wal/README.md)
for format and recovery contracts.

### Current implementation status

| Layer | Current behavior / status |
| --- | --- |
| Ordinary WAL | V4, Parallel I/O by default |
| New PITR WAL | V8, Parallel I/O by default; V7 remains a compatibility format |
| V8 durability mode | Caller is the configuration default; Segment is an explicit reference/fallback mode |
| Native Async / WorkerLocal | Available as an opt-in in non-bench release builds via `TOYKV_WAL_V8_DURABILITY_MODE=native_async`; default promotion remains open |
| Producer preparation | Resource reservation and buffer allocation moved outside the sequencer; uncontended resource credit has an atomic fast path |
| Direct Tokio producer | Under development in RFC 039 M7c; not the current default |
| Non-blocking ordered admission | Experimental bounded-bypass implementation closed unmerged; redesign remains open |

The format, I/O backend and durability execution mode are separate choices.
V8 Parallel normally uses `O_DIRECT`, with buffered-worker fallback when the
filesystem rejects direct I/O. Legacy format compatibility is documented in the
[V8 adoption note](docs/wal/rfc-026-v8-default-20261103.md).

## Performance Notes

### Selected write-path results

RFC 039 M4b (2026-12-15) isolated the effect of architecture from the combined
in-flight ticket-window and preparation-permit configuration in 60 formal runs.
At matched W128/P16:

| Async client tasks | Segment ops/s | Native Async ops/s |
| ---: | ---: | ---: |
| 32 | 88,746 | 81,412 |
| 64 | 119,107 | 112,167 |
| 128 | 138,374 | 135,340 |

At C128, Native Async reduced CPU/put by 5.05% and P99 by 5.65%, while
throughput was 2.19% lower (paired medians). Most of the earlier throughput
gain came from raising the window and permit limits, not from an unconditional
architecture win.

Configuration: GCP c4-standard-24-lssd, 16 pinned vCPUs, four Local SSDs in
RAID-0, ext4, four Tokio workers, 1 KiB values, V8 PITR WAL enabled, compaction
disabled, 100,000 point operations per run, five repetitions per cell.
Throughput is measured over the benchmark interval, not full process elapsed
time. These are short WAL-focused experiments, not sustained database
throughput or cross-engine comparisons.
[Full M4b report and CSV artifacts](docs/wal/benchmarks/rfc-039-m4b-matched-gcp-20261215/README.md).

### Performance engineering findings

| Experiment | Finding |
| --- | --- |
| [RFC 035 U6d](docs/wal/benchmarks/rfc-035-u6d-gcp-20261214/README.md) | 110 runs: Native Async reduced CPU/put across all 11 workload medians, but the full default-promotion gate was not met. |
| [RFC 039 M1a/M0](rfcs/039-mvcc-sequencer-and-admission-splitting.md) | Nested instrumentation inflated the original sequencer CPU estimate; outer-only sampling revised it from about 12 to 4.24 us. |
| [RFC 039 M4b](docs/wal/benchmarks/rfc-039-m4b-matched-gcp-20261215/README.md) | Matched controls separated configuration gains from architecture gains. |
| [RFC 039 M7a](docs/wal/benchmarks/rfc-039-m7a-gcp-20261216/README.md) | 50 runs: async resource credit reduced CPU/put under constrained backpressure but added overhead on unconstrained and synchronous paths. |
| [RFC 039 M7b.5](docs/wal/benchmarks/rfc-039-m7b5-exp3-gcp-20261216/README.md) | 20-run factorial experiment: the experimental Atomic Gate path lost about 25% throughput; direct Tokio execution with a mutex reduced CPU/put by 49.13% and P99 by 13.24%, at a 5.31% throughput cost. |

The last row describes an experimental branch with VM-only patches, not a
shipped improvement. Negative results are retained as design evidence.
See the [M7b closeout and revised roadmap](rfcs/039-mvcc-sequencer-and-admission-splitting.md)
and [benchmark index](docs/README.md).

### Embedded engine comparisons

Historical July 2026 comparisons with Fjall, RocksDB, Redb, and SurrealKV use
roughly matched embedded adapter settings. Results are workload-specific;
consult the reports for parity, caveats, and raw artifacts:

- [ToyKV vs Fjall](docs/benchmarks/bench-report-crud-bench-fjall.md)
- [ToyKV vs RocksDB and other engines](docs/benchmarks/bench-report-crud-bench-rocksdb.md)
- [Parallel WAL benchmark outcomes](docs/wal/benchmarks/rfc-024-parallel-wal-benchmark.md)

## Correctness & Verification

| Technique | Scope |
| --- | --- |
| Unit and integration tests | Functional behavior, transactions, storage and recovery paths |
| Process-level chaos / failpoints | Crash windows, recovery and cross-process persistence |
| [Loom](docs/wal/rfc-039-loom.md) | Bounded credit accounting, cancellation, release/registration races, terminal transitions; not disk I/O or arbitrary concurrency |
| Sanitizer qualification | Memory/resource defects on exercised paths |
| Compaction setsum | Optional accounting check for dropped, duplicated or rewritten point entries |
| Performance gates | Throughput and tail-latency regressions |
| [ReFlex / Verus investigation](https://github.com/ben1009/toy-kv-engine/issues/755) | Planned refinement proof for the WAL durability protocol; no proof is claimed yet |

The goal is to combine protocol invariants, concrete implementation tests,
failure injection, and reproducible performance evidence. Passing one class
of checks does not establish full system correctness.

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

## API Surface

Primary entry points live in `kv-engine/src/lsm_storage.rs`. For example,
given an open engine `db`:

```rust
db.put(b"user:1", b"alice")?;
let snapshot = db.snapshot()?;
db.put(b"user:1", b"alice-v2")?;
assert_eq!(snapshot.get(b"user:1")?, Some(bytes::Bytes::from("alice")));

// Release snapshots and derived cursors before closing.
drop(snapshot);
db.close()?;
```

Async APIs include `put_async`, `write_batch_async`, and snapshot-bound
parallel scans via `prefix_scan_parallel_async`. See
[RFC 021](rfcs/021-public-snapshot-api.md) and
[RFC 015](rfcs/015-parallel-scan.md).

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
- Native async durability and MVCC publication waits on supported write paths;
  see the current implementation status above and [RFC 035](rfcs/035-native-async-durability-pipeline-and-default.md).
- Chunk-first parallel async scan with shard planning, concurrent worker drain,
  `try_next_chunk`, `try_next_batch`, and execution stats.

## Repository Map

| Path | Purpose |
| --- | --- |
| `kv-engine/src/lsm_storage.rs`, `lsm_storage/` | Engine API, state and native async write integration |
| `kv-engine/src/wal.rs`, `wal/` | WAL formats, I/O worker, durability protocols, recovery |
| `kv-engine/src/mvcc.rs`, `mvcc/` | Timestamps, transactions, snapshots and watermarks |
| `kv-engine/src/compact/`, `vlog/`, `cache.rs` | Compaction, value separation and caching |
| `kv-engine/src/checkpoint.rs`, `pitr/` | Checkpoint and point-in-time recovery |
| `kv-engine/src/bin/`, `benches/`, `integration_tests/` | CLI, benchmarks and integration tests |
| [docs/](docs/README.md), [rfcs/](rfcs/) | Design history, reports and implementation notes |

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

For cross-engine write-path regression checks, use the
[`crud-bench`](https://github.com/ben1009/crud-bench) `perf-gate` checker
with comparable baseline/current sync and nosync CSVs. Optional single-client
latency CSVs gate both P95 and P99 at a maximum 5% regression per metric.
See the [benchmark reports](docs/README.md) for configuration and artifacts.

## Docs And RFCs

Start with the [documentation index](docs/README.md), the
[WAL index](docs/wal/README.md), and the
[Native Async convergence plan](docs/wal/rfc-039-m5a-workerlocal-architecture-audit.md)
for current work. Historical implementation plans and detailed reports remain
in their subsystem directories.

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
  [M7b.5 factorial experiment](docs/wal/benchmarks/rfc-039-m7b5-exp3-gcp-20261216/README.md),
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
