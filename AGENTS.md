# toy-kv-engine

A toy LSM-tree-based key-value storage engine written in Rust. This is an educational yet functional implementation that explores production-grade storage concepts including MVCC, WAL, multiple compaction strategies, and key-value separation (vLog).

## Technology Stack

- **Language**: Rust (Edition 2024)
- **Toolchain**: Nightly, pinned in the `rust-toolchain` file
- **Build Tool**: Cargo + cargo-make (minimum version `0.37.24`, in `Makefile.toml`)
- **Test Runner**: cargo-nextest `0.9.145`
- **Coverage**: cargo-llvm-cov `0.9.0`
- **Check Tools**: cargo-sort `2.1.4`, cargo-machete `0.9.2`, typos-cli `1.50.1`

Key dependencies:
- `crossbeam-skiplist` — lock-free memtable
- `arc-swap` — lock-free state snapshot (replaces RwLock for reads)
- `parking_lot` — synchronization primitives
- `tinyufo` — block cache and vLog reader cache (lock-free S3-FIFO)
- `bytes` — zero-copy byte buffers
- `crc32fast` — checksums
- `blake3` — V8 encode-time entry digests and ordered logical prefix links
- `sha2` — physical WAL, archive and object digests, plus legacy WAL digest rules
- `ahash` — bloom filter hashing (AES-NI accelerated)
- `logforth` — structured JSON logging on stderr
- `log` — logging facade (bridged by logforth)
- `nom` — CLI parser combinators
- `ouroboros` — self-referencing structs
- `criterion` — benchmarking

## Project Structure

```text
├── Cargo.toml              # Workspace root (single member: kv-engine)
├── rust-toolchain          # Pins nightly toolchain
├── rustfmt.toml            # Formatting configuration
├── Makefile.toml           # cargo-make tasks for dev workflow
├── .config/nextest.toml    # nextest profile (retries, timeouts)
├── .typos.toml             # Spell-check allowlist
├── lsan-suppressions.txt   # LeakSanitizer suppressions
├── docs/                   # Documentation grouped by topic
│   ├── README.md           # Documentation index
│   ├── async/              # Async lifecycle and scan measurements
│   ├── backup/             # Incremental backup plan and benchmarks
│   ├── benchmarks/         # General benchmarks and profiling reports
│   ├── pitr/               # PITR implementation plan and performance
│   └── wal/                # Parallel WAL implementation and adoption
│       ├── benchmarks/     # WAL comparisons and qualification
│       ├── environment/    # Storage stalls and environment mitigations
│       └── experiments/    # WAL optimization reports
├── rfcs/                   # RFCs and design history
└── kv-engine/
    ├── Cargo.toml
    ├── README.md
    ├── integration_tests/          # Process-level Cargo integration tests
    │   ├── chaos.rs
    │   ├── chaos_failpoint.rs
    │   ├── chaos_integration.rs
    │   └── cross_process_bloom.rs
    ├── benches/
    │   ├── deleterange_benchmarks.rs
    │   ├── vlog_benchmarks.rs
    │   └── vlog_index_benchmarks.rs
    └── src/
        ├── lib.rs                     # Module declarations + test modules
        ├── bin/
        │   ├── kv-engine-cli.rs       # Interactive REPL CLI
        │   ├── compaction-simulator.rs
        │   ├── write-perf.rs          # Benchmark binary (19 workloads)
        │   └── wrapper.rs
        ├── block.rs                   # SST block format
        ├── block/
        │   ├── builder.rs
        │   └── iterator.rs
        ├── table.rs                   # SSTable format
        ├── table/
        │   ├── builder.rs
        │   ├── iterator.rs
        │   └── bloom.rs
        ├── mem_table.rs               # In-memory skip-list memtable
        ├── pitr/                      # Point-in-time recovery implementation
        │   ├── mod.rs
        │   ├── api.rs
        │   ├── archive.rs
        │   ├── archiver.rs
        │   ├── backpressure.rs
        │   ├── catalog.rs
        │   ├── manifest.rs
        │   └── ...
        ├── lsm_storage.rs             # Core LSM engine (state, flush, get, put, scan)
        ├── lsm_iterator.rs            # Full-LSM iterator
        ├── iterators.rs               # Iterator trait definitions
        ├── iterators/
        │   ├── merge_iterator.rs
        │   ├── two_merge_iterator.rs
        │   └── concat_iterator.rs
        ├── compact.rs                 # Compaction orchestration
        ├── compact/
        │   ├── simple_leveled.rs
        │   ├── leveled.rs
        │   └── tiered.rs
        ├── wal.rs                     # Write-ahead log
        ├── manifest.rs                # SST/vLog manifest tracking
        ├── range_tombstone.rs         # Range tombstone primitives
        ├── mvcc.rs                    # MVCC internals
        ├── mvcc/
        │   ├── txn.rs
        │   └── watermark.rs
        ├── key.rs                     # Key types and helpers
        ├── vlog/                      # Key-value separation (WiscKey-style)
        │   ├── mod.rs
        │   ├── builder.rs
        │   ├── reader.rs
        │   ├── gc.rs
        │   └── index.rs               # Per-file .vidx companion index for GC
        ├── cache.rs                   # Block cache (TinyUFO, lock-free)
        ├── debug.rs
        ├── tests.rs                    # In-crate test module declarations
        └── tests/                      # In-crate test coverage
            ├── async_api.rs
            ├── checkpoint.rs
            ├── compaction*.rs
            ├── mvcc_*.rs
            ├── ttl.rs
            ├── wal.rs
            └── vlog_integration_tests/
                ├── mod.rs
                └── *.rs
```

## Build and Test Commands

### Building

```bash
cargo build --workspace --all-features
cargo build --release --package kv-engine
```

### Testing

The project uses **cargo-nextest** as the preferred test runner. Install it first:

```bash
cargo make install-nextest    # or: cargo install cargo-nextest --locked
```

Run tests:

```bash
# Fast path (library tests only)
cargo nextest run --workspace --all-features --lib

# All tests including integration tests
cargo nextest run --workspace --all-features --all-targets

# Via cargo-make
cargo make test
```

Coverage:

```bash
cargo make test-cov           # Generates HTML coverage report
```

### Benchmarks

```bash
cargo bench --package kv-engine --bench vlog_benchmarks
```

The vLog benchmark compares inline vs key-value separation across write throughput, compaction time, point-get latency, and scan throughput.

### All-in-one Check

```bash
cargo make check              # Runs fmt, dep-sort, clippy, machete, test, typos
```

Individual checks:

```bash
cargo make check-fmt
cargo make check-clippy       # -D warnings
cargo make check-typos
cargo make check-machete      # unused dependency check
cargo make check-dep-sort     # cargo-sort
```

## Code Style Guidelines

Formatting is governed by `rustfmt.toml`:

- Edition / style edition: 2024
- `tab_spaces = 4`
- `comment_width = 120`
- `wrap_comments = true`
- `normalize_comments = true`
- `reorder_imports = true`
- `reorder_impl_items = true`
- `format_code_in_doc_comments = true`
- `format_macro_bodies = true`
- `format_macro_matchers = true`

Run `cargo fmt --all` before committing. CI enforces `cargo fmt --check`.

### Dependency Management

- Add new deps to `kv-engine/Cargo.toml` (the only crate in the workspace).
- Keep deps sorted alphabetically (`cargo make check-dep-sort` enforces this).
- `cargo-machete` is used to detect unused dependencies.

## Testing Instructions

### Test Organization

- **Unit tests** live in the same file as the code they test (e.g., `block.rs` has `#[cfg(test)]` blocks).
- **In-crate tests** live under `kv-engine/src/tests/` and are declared in `kv-engine/src/tests.rs`.
- **Cargo integration tests** live under `kv-engine/integration_tests/`; their explicit target paths and feature gates are declared in `kv-engine/Cargo.toml`.
- **vLog test modules** live under `kv-engine/src/tests/vlog_integration_tests/` (`sst_builder.rs`, `basic.rs`, `gc.rs`, `advanced.rs`, `cache.rs`, and `manifest.rs`).

### Test Configuration

`.config/nextest.toml`:
- Slow-timeout: 10s period, terminate after 3 retries, 3s grace period
- Retries: up to 3 with exponential backoff + jitter
- Test threads: `num-cpus`

A test that arms a failpoint must be named `failpoint_*`. `safety.yml` mirrors these
tests with `cargo test --lib --tests --all-features -- --skip integration --skip
failpoint`, and failpoints are process-global: without the name filter an armed
failpoint fails unrelated tests in that in-process parallel run. Every other job
uses nextest (process per test), so the leak is invisible in CI and only shows up
in a plain `cargo test --lib`.

### Key Test Modules

- `tests::block` — block encoding/decoding, iteration, and corrupt-input rejection
- `tests::sst` — SSTable builder and iterator correctness
- `tests::iterators` / `merge_iterator` — merge/concat iterator behavior
- `tests::memtable` — memtable operations
- `tests::compaction` / `compaction_integration*` / `*compaction` — compaction strategies
- `tests::tiered_unit` — TieredCompactionController unit tests
- `tests::lsm_storage_extra` — LSM storage paths (cache stats, vlog stats, drain flush, GC, scans)
- `tests::txn_serializable` — serializable transaction OCC (conflict detection, write sets, commit)
- `tests::mvcc_scan` / `tests::mvcc_snapshot` — snapshot scan and snapshot lifetime correctness
- `tests::checkpoint` — checkpoint and backup capture, publication, and recovery behavior
- `tests::ttl` — TTL-aware reads, scans, and compaction
- `tests::async_api` — asynchronous API and cancellation behavior
- `tests::bloom_compression` — bloom filter false-positive rates
- `tests::cache_backfill` — cache backfill on flush and compaction
- `tests::harness` — shared test utilities

## Security Considerations

### CI Security

- Workflows use `step-security/harden-runner` with egress-policy audit (intended to become `block` after validation).
- Actions are pinned to specific commit SHAs.
- OSSF Scorecard workflow runs on a weekly schedule.
- Dependency review workflow runs on PRs.

### Sanitizers

The `safety.yml` workflow runs tests under:
- **AddressSanitizer** (`-Z sanitizer=address`)
- **LeakSanitizer** (`-Z sanitizer=leak`) with `lsan-suppressions.txt`

Note: Miri is disabled because `crossbeam-skiplist` uses epoch-based GC incompatible with Miri.

### Runtime Safety

- The engine uses `crossbeam-epoch` for lock-free data structures.
- `arc-swap` provides lock-free atomic state snapshots for reads.
- `parking_lot` is used for mutexes/rwlocks instead of `std::sync`.
- CRC32 checksums protect SST blocks and vLog entries.
- vLog entries include key validation on read to detect stale/corrupted pointers.

## Architecture Notes

### LSM Storage State

`LsmStorageState` (in `lsm_storage.rs`) is the central mutable state:
- `memtable` — current writable memtable (crossbeam SkipMap)
- `imm_memtables` — frozen memtables awaiting flush
- `l0_sstables` — L0 SST file IDs
- `levels` — L1+ tiers or levels
- `sstables` — map of SST ID → `Arc<SsTable>`

State mutations follow a copy-on-write pattern: the state is behind `ArcSwap<LsmStorageState>` so readers get lock-free snapshots via atomic load. Background tasks (flush, compaction) produce new state versions under a `state_lock` mutex. The `active_memtable_lock` gate combines blocking read guards and owned async memtable leases; freeze drains both before installing a successor.

### Key-Value Separation (vLog)

Large values can be stored in separate `.vlog` files instead of inline in SSTs. This is inspired by WiscKey and reduces compaction write amplification.

Key structs:
- `ValuePointer` — 16-byte reference `(file_id, offset, size)` stored in the LSM tree
- `ValueLog` — manages vLog files, reference tracking, and reader caching
- `ValueLogBuilder` — writes vLog entries during SST construction
- `GarbageCollector` — reclaims stale vLog space post-compaction

Enable via `LsmStorageOptions::value_separation`.

### Compaction Strategies

`CompactionOptions` supports four strategies:
- `NoCompaction` — disables background compaction
- `SimpleLeveledCompaction` — simple size-ratio based
- `LeveledCompaction` — standard leveled compaction
- `TieredCompaction` — tiered/leveling hybrid

### MVCC

`mvcc.rs` provides multi-version concurrency control with:
- Timestamp allocation and watermark tracking
- Serializable transaction support (optional, gated by `serializable` option)
- `Transaction` API in `mvcc/txn.rs`

### WAL

Write-ahead logging is optional (`enable_wal: bool`). When enabled, each memtable has an associated WAL file for crash recovery.
Ordinary V4 WALs and new PITR V8 WALs default to `WalIoMode::Parallel`.
`LsmStorageOptions::pitr_writer_format` defaults to `PitrWriterFormat::V8`;
V6/V7 remain explicit compatibility controls, and Leader I/O remains selectable.
Eligible legacy/V7 PITR databases migrate on resume through durable, capacity-
checked transitions. Capacity deferral preserves the existing writer; selecting
an older preference never downgrades V8. V5/V6 retain Leader I/O until migration,
and legacy unframed WALs remain buffered. See the
[V8 adoption note](docs/wal/rfc-026-v8-default-20261103.md), including the existing
V7/V8 PITR-disable limitation. The [B9 qualification](docs/wal/benchmarks/rfc-030-v8-b9-final-qualification.md)
retains Worker as the default V8 DATA backend and Adaptive as opt-in in
builds with the `bench` feature.
[RFC 031](rfcs/031-v8-parallel-point-tail-latency.md) closed with the Point
tail-latency targets unmet.
[RFC 034](rfcs/034-v8-worker-owned-durability-state.md) closed with `V8 Segment`
retained as the interim production default and `V8 Native Async Short` retained
as a `bench`-only experimental mode; [RFC 035](rfcs/035-native-async-durability-pipeline-and-default.md)
tracks Native Async durability-pipeline optimization and default promotion.
Eligible V8 Parallel WALs (`Candidate` profile, `Worker` DATA backend, `Cursor`
progress ring with direct completion, `Direct` FRONTIER, and non-blocking extent
preparation) now default to `NativeAsync` (`WorkerLocal`, `Short`, `EventDriven`
5 µs retry, `W=512`, `P=16`, `PointOnlyLookahead`, `writev=16`, `drain_cap=Some(0)`
on `io_uring`). On eligible `O_DIRECT` Native Async V8 segments, Deferred Placement
and 4 KiB Page Packing (with GF(2) CRC32 delta offset stamping) are also enabled
by default, while Caller, Legacy, `FallocateOnly`, and Buffered fallback paths
remain unchanged. Existing `flags == 0` segments keep their header and layout
until rotation. Rollback controls: `TOYKV_WAL_V8_PAGE_PACKING=0`,
`TOYKV_WAL_V8_DEFERRED_PLACEMENT=0`, `TOYKV_WAL_V8_DURABILITY_MODE=caller|segment`,
and `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=32`. Disabling packing stops new
`PackedData` frames on subsequent writes/rotations, but existing segments with
`WAL_V8_HEADER_FLAG_PACKED_DATA` cannot be downgraded to pre-RFC-040 binaries.
V7/V8 embed DATA/FRONTIER frames with one WAL sync per durability advance.
V8 uses RFC 026's encode-time BLAKE3 entry digest and fixed-size ordered link.
Active recovery validates prefixes above hard manifest anchors before fallback
and fresh-inode normalization; sealed/archive objects remain strict.
The V4 pipeline has 32 in-flight group slots and 256 ring entries; see the
[V4 adoption note](docs/wal/rfc-024-parallel-wal-default-20261005.md).

### Block Cache

`cache.rs` implements a lock-free block cache using Cloudflare's `TinyUFO` (S3-FIFO + TinyLFU). Configurable capacity via `block_cache_capacity` (default 8192 blocks, ~32MB with 4KB blocks). Per-key single-flight coalesces concurrent cache-miss I/O for the same block.

### Cache Backfill

On flush and compaction, newly produced SST blocks are inserted into the block cache via `force_put` (bypasses TinyUFO admission). Flush backfill captures blocks from `SsTableBuilder` in-memory (zero extra I/O). Compaction backfill covers L0/L1/L2 tiered compactions. See [RFC 004](rfcs/004-cache-backfill.md).

### vLog Index

`vlog/index.rs` maintains per-file `.vidx` companion files that map keys to their vLog entry locations. This optimizes GC liveness analysis by avoiding full header scans. Indices are loaded lazily on first GC access and persisted after each flush.

## Development Workflow

1. Install the nightly toolchain (the `rust-toolchain` file handles this automatically).
2. Make changes.
3. Run `cargo make check` locally to verify fmt, clippy, tests, and typos.
4. Open a PR. CI runs `check.yml`, `test.yml`, and `safety.yml`.

## GCP Benchmark Workflow

For any GCP work, first read the checked-in
[`infra/gcp/test-environment/README.md`](infra/gcp/test-environment/README.md)
before running `gcloud`, Terraform, SSH, or other cloud commands.
Then read `docs/wal/benchmarks/gcp-free-trial-wal-bench.md` for WAL-specific
work. Reuse the project, zone, SSH source CIDR, and spend limits already supplied
in the active session instead of asking for them again. Pass the project
explicitly to every cloud command. Do not put project identifiers, public IPs,
credentials, access tokens, or private keys in tracked files.

Before creating the benchmark VM:

1. Verify the active `gcloud` identity. Reuse the user’s Free Trial
   confirmation for the same project and billing account during the active
   session. Ask for a new Billing Overview confirmation only when none applies
   or the project, account, or billing status may have changed.
   Set `--confirm-free-trial` only with an applicable confirmation. Never
   enable Paid billing, APIs, or quotas.
2. Known condition for the active Free Trial project, verified 2026-11-20:
   the default VPC has an effective project-wide SSH allow rule for
   `0.0.0.0/0`. Treat this as a standing environment condition: do not use,
   weaken, or delete the default VPC rule, and do not repeat its audit or report
   it as a new blocker on every run unless the project or firewall policy has
   changed. Go directly to a temporary isolated VPC and regional subnet managed
   by Terraform, including the internet-egress route needed for bootstrap and
   downloads. Audit the selected isolated network's effective ingress, and
   restrict the benchmark's temporary SSH rule to the supplied CIDR (prefer
   `/32`). Use the repository's Terraform configuration as the
   resource/authentication pattern, and keep temporary state outside the
   repository.
3. After the selected network and subnet exist, run the benchmark runner with
   `--preflight-only` using the same machine, runtime, network, and cost
   arguments planned for the run. Require this preflight to pass before creating
   the VM. The current user authorization is a maximum 60-minute VM lifetime
   and a $2 estimated-spend ceiling; do not raise either without explicit
   authorization. The estimate is an admission guard, not a hard GCP billing
   cap.

Run the smallest experiment that answers the current diagnostic question. Keep
experimental source patches and runner changes isolated from PR branches; record
the source commit and patch checksum with the results. When computing
`--source-patch-sha256` locally, always run
`git diff --no-ext-diff --no-textconv --full-index --binary` (the remote runner
uses the same flags) so local external diff tools (such as `difft`), textconv
filters, and abbreviated object IDs (which auto-scale in the full local repo but
not in the VM's shallow clone) cannot alter the patch SHA-256.
Profiling or Hotpath runs
are diagnostic and must not be reported as unprofiled throughput scores.

If a benchmark was attempted or remote execution is uncertain and the local
result set is missing or unverified, retain the VM, boot disk, temporary SSH
rule, isolated VPC, subnet, route, and Terraform state. Do not run
`terraform destroy` or delete cloud resources while they may be the only copy
of completed results. Use the saved reconnect instructions to recover them.
Treat a result set as verified only after the transferred archive checksum
passes and both the archive and checksum metadata are retained locally.
Require `summary.json` to report `complete: true` with matching
planned/completed run counts, and `remote-exit.json` to report `failed: false`
with `runs_started` matching the planned count. Validate the benchmark plan for
normal matrices, or `profile-schedule.tsv` and the profile summary for
`v8-small-ticket-profile`. In either suite, require every planned run ID to have
a successful `result.json` and matching `run-metadata.json` in the same local
run directory. Only then tear down the VM and temporary firewall,
destroy the isolated Terraform network, verify all resources are absent, and
report the result directory, observed I/O metadata, cleanup verification, and
any failed or incomplete steps. PR #549 is explicitly not authorized to merge
unless the user changes that instruction.

## Useful Binaries

- `kv-engine-cli` — interactive REPL for manual testing:
  ```bash
  cargo run --bin kv-engine-cli -- --path /tmp/lsm.db --compaction leveled
  ```
  Supports commands: `fill <begin> <end>`, `get <key>`, `del <key>`, `scan [begin] [end]`, `dump`, `flush`, `full_compaction`, `quit`.

- `compaction-simulator` — compaction strategy simulation
