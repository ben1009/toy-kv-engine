# RFC 042 — V9 Lightweight Seal and Archive Decoupling

Status: Proposed (Design)

Baseline: `main` (`c10ddd5d`) after PR #989 (`fc75f995`), PR #990 (`62c449a1`), and PR #991 (`c10ddd5d`)

Related RFCs: [RFC 023 — Point-in-Time Recovery](023-point-in-time-recovery.md), [RFC 025 — Parallel WAL with Embedded Frontiers](025-parallel-wal-embedded-frontiers.md), [RFC 026 — Composable WAL Prefix Digest](026-composable-wal-prefix-digest.md), [RFC 040 — V8 4 KiB WAL Page Packing](040-v8-wal-page-packing.md), [RFC 041 — Multi-Lane V8 WAL](041-multi-lane-v8-wal.md)

> **Core Principle**: Decouple the **WAL lifecycle** (durability and commit ordering) from the **Archive lifecycle** (archival, physical integrity verification, and PITR indexing). Even when Archive is temporarily paused or unavailable, as long as local WAL spool quota has headroom, the database continues rotating and accepting normal foreground writes without blocking.

## 1. Motivation & Empirical Evidence

Z3 Dual-SSD experiments (`z3-highmem-16-highlssd`, `4L2W`, `C=1024`, `1 KiB` values, H4 off) show that coupling eager physical sealing and `.seal` sidecar generation to V8 WAL rotation forces an untenable cost onto foreground writes:

| Experiment | Key Observation | Source |
| --- | --- | --- |
| Synchronous sealing (`inc_off`, 20 s) | Multi-lane rotation pauses reach **2,060–2,216 ms** median (**99.4%** in `ReadAndHash`); single-threaded scan throughput is **~114 MiB/s** (`2L2W`: `114.37`, `4L2W`: `113.14`, `4L4W`: `113.71 MiB/s`). | PR #983 |
| Incremental sealing (`inc_on`, post-lock fix) | Rotation median drops to **15.5–16.7 ms** (`353/353` incremental hits); after moving compaction output hashing outside `state_lock`, `compaction_publish` max hold drops **1,094.45 → 5.34 ms** (−99.51%) and cross-lock wait drops **1,055.81 → 0.02 ms**. | PR #985, #989, #990 |
| `inc_off` vs `inc_on`, rotation-free `E` (`2 s`, 4 pairs) | Toggling `TOYKV_PITR_V8_INCREMENTAL_SEAL=0` moves TPS **`351,081.0 → 392,015.2`** (**+11.67%**, 4/4 wins, peak `399,560.3`), recovering **~85.2%** (`+40,934.2` of `48,032.0 TPS`) of the gap vs the `#973` `4L2W` baseline (`399,113 TPS`). Process CPU/op drops **−21.88%** (`34.34 → 26.83 µs/op`), P99 drops **−7.37%** (`5.10 → 4.72 ms`), and NVMe read traffic drops **`922.31 → 0.00 MiB/s`**. | PR #991 |
| `inc_off` vs `inc_on`, rotating `E_20s` & `D_ext` (`1 GiB`/lane) | Disabling incremental sealing collapses TPS by **−87.69%** (`296,074 → 36,434`, `E_20s`) and **−77.73%** (`272,179 → 60,617`, `D_ext`), with **30.9–33.5 s** synchronous `ReadAndHash` stalls. Simply turning off incremental sealing is **not viable**. | PR #991 |
| `inc_on` CPU & I/O cost envelope (`Release` & Phase 4 `perf`) | `v8-inc-seal` + `v8-inc-aux` consume **`6.16–6.30 µs/op`** (**`10.7–13.5%`** of 16-vCPU host capacity across Release arms) and **`13.90–14.06%`** of total process CPU in Phase 4 `perf` (`211K` samples, `0` lost). `inc_seal` issues `471.9–606.0 MiB/s` `rchar` reads causing **`745.0–916.5 MiB/s`** physical NVMe reads (**1.51–1.58×** read amplification) and **`0.55–0.56%`** process CPU in `kernel_init_pages` (`0.53–0.54%` via `filemap_alloc_folio_noprof` → `page_cache_ra_order` page-cache readahead folio allocations). In contrast, the background archiver (`other` group) reads `465–470 MiB/s` `rchar` with only **`1.4–1.7 MiB/s`** physical `read_bytes` (**~99.7%** page-cache hit rate). | PR #991 |

Phase 4 `perf` breakdown of `v8-inc-seal` + `v8-inc-aux` as a share of **total process CPU**:

| Category | `E_20s` (`11.08% + 2.82% = 13.90%`) | `D_20s` (`11.09% + 2.97% = 14.06%`) | Primary Source |
| --- | ---: | ---: | --- |
| `blake3` | **3.73%** | **3.81%** | `_blake3_hash_many_avx512`, `_blake3_compress_in_place_avx512` (`entry_digest_one_shot`) |
| `sha256` | **3.69%** | **3.72%** | `sha2::sha256::x86::digest_blocks` (whole-file physical `wal_digest`) |
| `frame_decode_crc32` | **2.20%** | **2.24%** | `decode_frame_structural_ref`, `crc32fast::baseline::update_fast_16`, `pclmulqdq::calculate` |
| `other` (incl. `kernel_init_pages`) | 3.46% | 3.50% | `kernel_init_pages` (`0.55–0.56%`, `0.53–0.54%` readahead folio allocs), spinlocks, scheduler |
| `wal_read_vfs_io` | 0.41% | 0.34% | VFS/`pread` path driving `745–916.5 MiB/s` physical NVMe reads |
| `futex_poll_sched` | 0.28% | 0.32% | Wake/sleep polling overhead |
| `alloc_drop` / `entry_header_validate` | 0.13% | 0.13% | Minor overhead |

### Architecture Comparison

**Current V8 (Coupled Eager Seal):**

```mermaid
flowchart TD
    A["Write WAL"] --> B["Durable Frontier"]
    B --> C["Background Incremental Seal Scan"]
    C --> D["Re-decode & Recompute Digests"]
    D --> E["Materialize Full .seal"]
    E --> F["Create Next WAL Segment"]
    E --> G["Archive"]
```

**Proposed V9 (Lightweight Seal & Decoupled Archive):**

```mermaid
flowchart TD
    A["Write WAL"] --> B["Durable Frontier"]
    B --> C["Freeze Segment"]
    C --> D["Persist Logical Boundary in Manifest"]
    D --> E["Create Next WAL Segment"]
    E --> F["Continue Foreground Writes"]
    D --> G["Background Archive"]
    G --> H["Streaming Verify & Index Build"]
    H --> I["Publish Archive Catalog"]
    I --> J["Reclaim Old WAL When Safe"]
```

V9 **removes all independent `v8-inc-seal` and `v8-inc-aux` threads** (8 threads eliminated under 4-lane configurations) and removes active-phase WAL re-reads from the write path.

## 2. Write-Path Isolation, Scope Boundary & Hard Constraints

The core Parallel WAL write pipeline has already been tuned to ~400k TPS. V9 Lightweight Seal is
deliberately chosen over **in-memory frame handoff** (which would add cross-thread queues or
extend write-buffer lifetimes on the hot path) so that the normal write path remains **100% reused**.

**Scope boundary**: This refactoring is strictly confined to three layers — **Segment lifecycle**,
**Archival**, and **Recovery protocols**. It does **not** alter the core Parallel WAL write pipeline.

### Normal Write-Path Stage Reuse

| Stage | Current V8 | Proposed V9 |
| --- | --- | --- |
| Admission | Existing implementation | **Unchanged** |
| Ticket allocation | Existing implementation | **Unchanged** |
| BLAKE3 | Existing implementation | **Unchanged** |
| Page Packing | Existing implementation | **Unchanged** |
| `io_uring` | Existing implementation | **Unchanged** |
| Group Commit | Existing implementation | **Unchanged** |
| `FRONTIER` | Existing implementation | **Reuse existing information** |
| Retirement | Existing implementation | **Unchanged** |
| MVCC Publish | Existing implementation | **Unchanged** |
| Background Incremental Seal | Continuous scan | **Removed** |

### Changes Confined to Rotation and Archive

```mermaid
flowchart TD
    A["Normal WAL Write"] --> B{"Segment Full?"}
    B -->|"No"| A
    B -->|"Yes"| C["Read Final Frontier"]
    C --> D["Compute Lightweight Anchor"]
    D --> E["Persist Manifest"]
    E --> F["Switch to New WAL"]
    F --> A
    E --> G["Async Archive"]
    G --> H["Verify & Build Index"]
```

The lightweight anchor is computed **once per segment**, directly reusing the existing
`prefix_digest`. No per-ticket work, no new queue, no new shared lock, and no extended write-buffer
lifetime is introduced on the normal write path.

### Non-Negotiable Hard Constraints

- **Zero new hashing** on the normal write path.
- **Zero new per-ticket memory allocations**.
- **Zero new cross-thread data handoff** on the normal write path.
- **Zero new synchronization locks** on the normal write path.
- **No modifications** to the existing Group Commit and Durability protocol.
- **Rotation never scans** the full WAL.
- **Archive never holds** foreground global locks (`state_lock`, `pitr_barrier_lock`, etc.) during long-running I/O.

### Three Critical Attention Areas

1. **Physical integrity**: V9's logical anchor does **not** silently replace V8's freeze-time
   physical `SHA-256` protection. If exact V8 physical-byte commitment at freeze time is required,
   its additional cost must be evaluated separately rather than substituting a logical digest.
2. **Archive backlog**: Background Archive processing throughput must keep pace with foreground
   writes; otherwise archive lag will eventually trigger Spool backpressure.
3. **Old/new format compatibility**: Retain full V8 reading and crash-recovery capability while
   evolving V9 as an independent protocol.

## 3. V9 Segment Anchor & Wire Format (`WAL_FORMAT_VERSION_V9 = 9`)

### Replacing Physical Predecessor Anchors with Logical Anchors

Current V8 inherits `SegmentAnchor` (`kv-engine/src/pitr/mod.rs:160`), which forces every successor WAL header and manifest seal transition to wait for both whole-file physical digests:

```rust
pub(crate) struct SegmentAnchor {
    pub(crate) segment_id: SegmentId,
    pub(crate) wal_digest: [u8; 32],
    pub(crate) seal_digest: [u8; 32],
}
```

V9 replaces the freeze-time anchor with a **logical anchor** built strictly from values already produced during normal writes and durable `FRONTIER` publication:

```rust
pub(crate) struct LogicalSegmentAnchor {
    pub(crate) segment_id: u64,
    pub(crate) incarnation: [u8; 16],
    pub(crate) ticket_end: u64,
    pub(crate) durable_end: u64,
    pub(crate) last_commit_ts: u64,
    pub(crate) prefix_digest: [u8; 32],
    pub(crate) terminal_frontier_digest: [u8; 32],
}
```

Under [RFC 026](026-composable-wal-prefix-digest.md) (`kv-engine/src/wal/v8/digest.rs`), `prefix_digest` already chains the canonical header seed and every durable logical batch `(ticket, logical_batch_len, batch_digest)` via domain-separated BLAKE3. Computing the segment's canonical logical anchor digest is a single constant-time hash binding all lineage and framing identity fields:

```text
logical_anchor_digest = BLAKE3(
    "toy-kv-engine/pitr/v9/logical-anchor/v1\0"
    || wal_format_version (u16 BE = 9)
    || header_flags (u16 BE)
    || timeline_id ([u8; 16])
    || archive_epoch_id ([u8; 16])
    || lane_id (u8)
    || lane_count (u8)
    || predecessor_kind (u8: 0 = Genesis, 1 = LegacySegment, 2 = LogicalSegmentV9)
    || canonical_predecessor_fields
    || segment_id (u64 BE)
    || incarnation ([u8; 16])
    || ticket_end (u64 BE)
    || durable_end (u64 BE)
    || sealed_end (u64 BE)
    || last_commit_ts (u64 BE)
    || prefix_digest ([u8; 32])
    || terminal_frontier_digest ([u8; 32])
)
```

For empty segments (`ticket_end == 0`), `durable_end == 4096`, `sealed_end == 8192`, `last_commit_ts == 0`, and `prefix_digest == initial_prefix_digest`.

The next segment's WAL header stores only a compact fixed-size predecessor reference:

```rust
pub(crate) struct SegmentAnchorV9 {
    pub(crate) segment_id: u64,
    pub(crate) logical_anchor_digest: [u8; 32],
}
```

**Complexity reduction**: rotation-time sealing drops from **O(WAL bytes)** to **O(lane count)**.

### V9 WAL Format Descriptor & 4 KiB Header

Register `WAL_FORMAT_VERSION_V9 = 9` in `kv-engine/src/wal/format.rs`. V9 reuses V8's battle-tested in-segment framing (`PackedData`, `FRONTIER`, RFC 026 BLAKE3 entry digests, and `4 KiB` alignment) and the existing 4 KiB header layout (`encode_v5_file_header` at `kv-engine/src/pitr/mod.rs:306`, `WalV8Header::decode` at `kv-engine/src/wal/v8/codec.rs:166`):

| Byte Offset | Value in V9 | Notes |
| --- | --- | --- |
| `0..4` | `WAL2` magic | Shared magic |
| `4..6` | Format version `9` (`WAL_FORMAT_VERSION_V9`) | Pre-V9 readers fail closed immediately |
| `6..8` | Header `flags` (`PACKED_DATA`, `MULTI_LANE`, etc.) | Known-flags check enforced |
| `8..10` | Header length `4096` | Unchanged |
| `10..12` | `lane_id`, `lane_count` | Zero when `MULTI_LANE` is unset |
| `12..52` | `timeline_id`, `archive_epoch_id`, `segment_id` | Unchanged |
| `52` | Predecessor kind: `0 = Genesis`, `1 = LegacySegment`, `2 = LogicalSegmentV9` | `1` used solely for V8→V9 mixed-chain handoff |
| `56..64` | Predecessor `segment_id` | Unchanged |
| `64..96` | If `kind == 2`: `logical_anchor_digest`; if `kind == 1`: legacy `wal_digest` | Zero when `kind == 0` |
| `96..128` | If `kind == 2`: reserved zero (all `0x00`); if `kind == 1`: legacy `seal_digest` | Zero when `kind == 0` |
| `128..144` | `incarnation` | Nonzero 16-byte random ID |
| `144..148` | `header_crc` (`crc32fast` over `0..144`) | Commits to version, flags, lanes, anchor |
| `148..4096` | Reserved zero bytes | Must be all zero |

**Compatibility rules**:

- **Pre-V9 readers**: reject `version == 9` fail-closed before any scan, truncation, or recovery mutation.
- **V8→V9 handoff**: the final V8 segment is sealed under V8 rules producing `(wal_digest, seal_digest)`; the first V9 successor encodes `version = 9` with `predecessor_kind = 1` (`LegacySegment`) referencing those physical digests. Every subsequent V9 segment uses `predecessor_kind = 2` (`LogicalSegmentV9`) carrying `SegmentAnchorV9`.
- **No downgrade**: once a lane enters V9 within an archive epoch, it does not downgrade to V8 in that epoch.
- **Domain separation**: `WalV9Header::logical_header_seed()` hashes the full canonical 4 KiB header (including version `9`, flags, lane identity, predecessor kind, and `SegmentAnchorV9`), keeping V9 prefix chains disjoint from V8 chains.

## 4. Multi-Lane Lightweight Rotation Protocol (4L2W Walkthrough)

Using a `4L2W` configuration (4 logical lanes sharing 2 `io_uring` workers) as the canonical example, coordinated generation rotation executes in **9 steps**:

1. **Pause Commit Admission**: acquire the rotation barrier and stop new commit admissions (`stop_commit_admission`).
2. **Drain In-Flight Tickets**: wait for every already-admitted ticket across all 4 lanes to reach durability.
3. **Stop & Drain Async Extent Preallocation**: cancel and wait for each old lane's asynchronous extent preallocation / background preparation tasks to finish before capturing the final boundary.
4. **Capture Terminal Frontiers & Validate Identity**: read each lane's final durable `FRONTIER` offset, `ticket_end`, `durable_end`, `last_commit_ts`, `prefix_digest`, and `terminal_frontier_digest`; verify each WAL file identity (`O_NOFOLLOW | O_CLOEXEC`, regular file, `(dev, ino)`), retain pinned read-only WAL FDs until completion to prevent `(dev, ino)` reuse (matching PR #977), and compute each lane's `LogicalSegmentAnchor` + `SegmentAnchorV9` (O(1) per lane).
5. **Persist `FreezeStarted` (BEFORE Truncating Any WAL)**: matching V8's intent-before-mutation discipline, durably write a single coordinated `FreezeStarted` record to the PITR Manifest covering all 4 lanes' frozen boundaries (`sealed_end`, `LogicalSegmentAnchor`) **plus the deterministic successor switch plan** (`successor_memtable_id`, `successor_base_segment_id`, and each lane's `(successor_segment_id, successor_incarnation)`). Once `FreezeStarted` is durable, **resuming normal writes into the old generation is strictly forbidden**.
6. **Truncate & `fsync` Frozen WALs**: enforce exact length recovery bounds via a verified writable FD (`O_NOFOLLOW | O_CLOEXEC`, regular file, `(dev, ino)` matched to the pinned FD during live rotation):

   | Observed File Length | Handling |
   | --- | --- |
   | `len > sealed_end` | Validate identity & logical boundary, truncate to `sealed_end` via a verified writable FD, and `fsync` |
   | `len == sealed_end` | Validate identity & logical boundary and ensure durability (`fsync`) |
   | `len < sealed_end` | **Fail closed** — strictly forbid extending or zero-filling a short file (`set_len` must never grow a file) |

   **Live vs post-restart FD handling**: during live rotation, the engine retains a pinned read-only FD to guard against `(dev, ino)` reuse and pairs it with a verified writable FD for truncation and `fsync`. After a process crash/restart, the prior in-process pinned FD no longer exists; recovery must reopen each lane's WAL with `O_NOFOLLOW | O_CLOEXEC`, re-verify regular-file type, header identity (`timeline_id`, `archive_epoch_id`, `segment_id`, `incarnation`, `lane_id`, `lane_count`), and persisted logical boundary (`prefix_digest`, `terminal_frontier_digest`, `sealed_end`), and open/use a verified writable FD when `len > sealed_end` requires truncation and `fsync`. Crashing after partial-lane truncation is **idempotent**.
7. **Create Next-Generation V9 WALs**: create all 4 successor WAL files using the exact persisted `(successor_segment_id, successor_incarnation)` plan, write each V9 header (anchored to that lane's `SegmentAnchorV9`) and generation-zero `FRONTIER`, and complete required file and directory syncs.
8. **Persist `GenerationInstalled` & `NewPitrMemtable`, Then Switch MemTable**: durably commit `GenerationInstalled` and `ManifestRecord::NewPitrMemtable { id: successor_memtable_id, segment_id: successor_base_segment_id }` (see existing `kv-engine/src/lsm_storage.rs:12364`; combining both into one atomic engine-manifest write is preferred when feasible), then switch the in-memory active `MemTable` pointer and move the old `MemTable` to the immutable queue.
9. **Resume Commit Admission & Hand Off to Archive**: reopen commit admission so foreground writers resume immediately on the new generation, and enqueue the frozen generation onto the background Archive queue without waiting for archival to complete.

### `GenerationInstalled` ↔ `NewPitrMemtable` Switch Recovery Protocol

In existing V8 (`kv-engine/src/lsm_storage.rs:12364`), installing a rotated generation persists both the PITR Manifest transition and `ManifestRecord::NewPitrMemtable { id: new_memtable.id(), segment_id: successor_base }`. V9 persists the complete successor switch plan (`successor_memtable_id`, `successor_base_segment_id`, per-lane `successor_segment_id` and `successor_incarnation`) inside `FreezeStarted` and `GenerationInstalled` so restart always recovers a **unique 1:1 mapping** between `MemTable ID`, generation, and lane segments:

- **Preferred write path**: combine `GenerationInstalled` and `ManifestRecord::NewPitrMemtable` into a single atomic engine-manifest append when the manifest envelope allows it.
- **Crash after `FreezeStarted`, before `GenerationInstalled`**: complete any remaining lane truncations, reuse or recreate planned successor WALs with the exact persisted `(successor_segment_id, successor_incarnation)`, then persist `GenerationInstalled` and `ManifestRecord::NewPitrMemtable`.
- **Crash after `GenerationInstalled`, before `ManifestRecord::NewPitrMemtable`**: recovery detects that the PITR Manifest installed `successor_base_segment_id` without a matching `NewPitrMemtable` record in the engine manifest, verifies every successor WAL matches the persisted switch plan, **idempotently appends** `ManifestRecord::NewPitrMemtable { id: successor_memtable_id, segment_id: successor_base_segment_id }`, keeps the prior generation as an immutable `MemTable`, and opens cleanly.
- **Crash after `ManifestRecord::NewPitrMemtable`, before in-memory pointer switch**: both engine Manifest and PITR Manifest are already consistent; restart reconstructs the old generation as an immutable `MemTable` and mounts `successor_memtable_id` as the Active `MemTable`.

### Spool Backpressure Headroom Reservation

Extending `PitrSpoolAccountant` (`kv-engine/src/pitr/backpressure.rs`), foreground write backpressure **must engage at `spool_limit - reserved_headroom`** rather than waiting for 100% exhaustion. Reserved headroom must explicitly cover four critical operations so quota exhaustion can never deadlock archival or recovery:

1. **Next-generation V9 WAL initialization** (headers, generation-zero `FRONTIER`s, and directory/metadata growth).
2. **Archive temporary/staged files and PITR index workspace**.
3. **Crash-recovery workspace** (truncation verification, successor recreation, and replay buffers).
4. **Already-admitted, in-flight foreground writes** that must drain before rotation completes.

**Explicit exclusions during Rotation**:

- Does **not** scan the full contents of old WAL files.
- Does **not** build per-ticket PITR indices.
- Does **not** compute whole-file `SHA-256` digests.
- Does **not** wait for Background Archive to finish.

**Retained safeguards**: durability barriers, spool/memory quota reservations, pinned WAL identity checks, and cross-lane generation coordination remain enforced.

**RFC 041 M3 composability**: independent per-lane rotation becomes simpler under V9 because swapping a lane slot no longer needs to stop, drain, join, and respawn a per-lane incremental seal thread pool.

## 5. Streaming Background Archive & Physical-Integrity Timing Semantics

Because Background Archive already has to read every frozen WAL file to publish it into the repository, V9 consolidates verification, physical digesting, and index construction into **one streaming pass** (reading from the Linux page cache, which achieved `~99.7%` hit rate / `1.4–1.7 MiB/s` physical reads in PR #991):

```mermaid
flowchart TD
    A["Read Frozen WAL"] --> B["Stream Chunks"]
    B --> C["Frame CRC Verification"]
    B --> D["Logical Digest Verification (BLAKE3)"]
    B --> E["Physical SHA-256"]
    B --> F["PITR Index Build"]
    B --> G["Write Staged Archive Object"]
    C --> H["Verify Final Logical Anchor"]
    D --> H
    H --> I["Publish Archive"]
    E --> I
    F --> I
    G --> I
    I --> J["Commit Catalog"]
```

### Archived Segment Metadata

```rust
pub(crate) struct ArchiveSegmentMetadata {
    pub(crate) logical_anchor: LogicalSegmentAnchor,
    pub(crate) wal_digest: [u8; 32],
    pub(crate) index_digest: [u8; 32],
    pub(crate) wal_bytes: u64,
    pub(crate) batch_count: u64,
    pub(crate) first_commit_ts: Option<u64>,
    pub(crate) last_commit_ts: Option<u64>,
}
```

Empty segments (`batch_count == 0`) store `first_commit_ts = None` and `last_commit_ts = None`, matching existing invariants in `kv-engine/src/pitr/catalog.rs:175`.

### Archive Catalog Version Evolution (`VERSION_V3`)

Existing `PITR_CATALOG_LOG` (`kv-engine/src/pitr/catalog.rs`) supports only `VERSION_V1 = 1` and `VERSION_V2 = 2`, requires physical `anchor.wal_digest == wal_digest` and `anchor.seal_digest == seal_digest` (`catalog.rs:172`), and replays chains using legacy `SegmentAnchor`. V9 introduces **`VERSION_V3 = 3`** (keeping `VERSION_V1`/`VERSION_V2` readable; pre-V9 readers fail closed on `VERSION_V3`) with a versioned chain anchor:

```rust
pub(crate) enum ArchiveChainAnchor {
    Genesis { archive_epoch_id: ArchiveEpochId },
    LegacySegment(SegmentAnchor),
    LogicalSegmentV9(SegmentAnchorV9),
}
```

Required Catalog v3 contracts:

1. **V8 → V9 predecessor validation**: the first V9 segment following a V8 segment must carry `predecessor = ArchiveChainAnchor::LegacySegment(prev_v8.anchor)` and publish `anchor = ArchiveChainAnchor::LogicalSegmentV9(SegmentAnchorV9)`.
2. **V9 → V9 logical chain validation**: consecutive V9 segments on lane `l` must satisfy `predecessor == ArchiveChainAnchor::LogicalSegmentV9(prev_v9.anchor)`, validated per `(timeline_id, archive_epoch_id, lane_id)`.
3. **Physical archive object digest verification**: every Catalog v3 `ArchiveSegmentMetadata` continues to record physical `wal_digest` and `index_digest` (`SHA-256`), verified on both publication and restore — separating *logical chain identity* from *physical object integrity*.
4. **`RetentionSnapshot`, `CoverageBreak`, and mixed-version restore**: `VERSION_V3` `RetentionSnapshot` stores `ArchiveChainAnchor` across mixed V8/V9 retained segments; `CoverageBreak` accepts `LogicalSegmentV9` boundary anchors; restore validates V8 and V9 segments under their respective rules within one epoch while preserving per-lane `archived_resolved_ts` watermarks (`min_l`).
5. **Logical-anchor vs physical-digest conflict handling**: during idempotent retry or `PublicationUncertain` reconciliation, if a committed catalog entry already matches `(segment_id, logical_anchor_digest)` **and** has identical `(wal_digest, index_digest, wal_bytes, batch_count)`, return `AlreadyCommitted`. If `logical_anchor_digest` matches **but `wal_digest`, `index_digest`, or `wal_bytes` differs**, **fail closed** (abort reconciliation and enter `ReconciliationRequired`; never overwrite the catalog entry or mark the local WAL `Reclaimable`).

### Physical-Integrity Protection Timing Semantic Change

Deferring physical `SHA-256` (`wal_digest`) computation from freeze/rotation time to Archive time **changes when exact physical byte integrity is locked in**:

| Property | V8 (Eager Seal) | V9 (Lightweight Seal) |
| --- | --- | --- |
| Physical whole-file `SHA-256` locked at | Freeze / Rotation time | Archive streaming time |
| Logical content, ticket ordering, `FRONTIER`, header identity locked at | Freeze / Rotation time | Freeze / Rotation time (`LogicalSegmentAnchor`) |
| Silent mutation of payload bytes between freeze and archive | Caught immediately against pre-computed `wal_digest` | Caught during streaming Archive verification via frame CRCs + BLAKE3 `prefix_digest` == `LogicalSegmentAnchor.prefix_digest` (fails closed before catalog commit & blocks reclamation) |
| Non-semantic mutation of unused/padding bytes between freeze and archive | Caught at archive time by pre-computed `wal_digest` | Caught only if covered by frame CRCs / canonical checks, or if a physical commitment is maintained during writes |

**Explicit boundary for strict freeze-time physical byte commitment**: A logical digest **cannot**
silently substitute for V8's freeze-time physical `SHA-256` commitment. Any deployment requiring
immediate detection of exact physical-byte mutations before Archive runs must either remain on V8
or explicitly evaluate the separate CPU/I/O cost of an out-of-scope physical commitment mechanism
(which is **not** added to V9's default write path, preserving Hard Constraint #1: zero new hashing
on the normal write path).

### Archive Throughput Budget & Stability Criteria

In PR #983, single-threaded full decode + BLAKE3 + SHA-256 ran at **~114 MiB/s**, whereas `4L2W` foreground throughput in PR #991 writes **`~472–513 MiB/s`** of WAL data:

| Verification Parallelism | Ideal Scan Capacity (at ~114 MiB/s per thread) | vs `4L2W` Foreground (~472–513 MiB/s) |
| ---: | ---: | --- |
| 2 | 228 MiB/s | Below foreground rate (backlog grows) |
| 4 | 456 MiB/s | Marginal / may lag under bursts |
| 6 | 684 MiB/s | Sustainable headroom |
| 8 | 912 MiB/s | Comfortable catch-up headroom |

Even one thread per lane (4 threads) may lag the `472–513 MiB/s` foreground rate. Therefore, the V9 streaming archiver must support **intra-lane parallel verification** (reading sequentially from the Linux page cache while verifying aligned frame chunks across a bounded worker pool) when needed so Archive sustains throughput above the foreground write rate.

**PR 7 Archive stability acceptance criteria**:
- Sustained archival throughput `>=` steady-state foreground WAL generation rate (with catch-up headroom after pauses).
- Backlog slope (`d(unarchived_bytes)/dt`) `<= 0` over steady-state windows.
- Bounded oldest unarchived generation age (no monotonic growth).
- Stable spool utilization safely below `spool_limit - reserved_headroom`.

## 6. PITR Index Design (v1 Full Index; Future Sparse Index)

Current V8 writes one 40-byte index entry per ticket. At **400,000 TPS**:

| Metric | Current Full Index (40 B/ticket) | Future Sparse Index (1 entry / 256 tickets) |
| --- | ---: | ---: |
| Entries / second | 400,000 | 1,563 |
| Bytes / second (at 40 B/entry) | ~15.3 MiB/s | ~61 KiB/s |
| Bytes / hour | ~53.6 GiB/hour | ~215 MiB/hour |
| Relative index space | **100%** | **0.39%** |

Proposed future sparse index format:

```rust
pub(crate) struct SparseIndexEntry {
    pub(crate) ticket: u64,
    pub(crate) offset: u64,
    pub(crate) commit_ts: u64,
    pub(crate) recorded_at: RecordedAt,
}
```

On restore, a sparse index binary-searches to the bounding entry and performs a bounded sequential scan over at most 256 tickets.

**v1 Rollout Decision**: V9 **v1 retains the full per-ticket index** (built during Archive streaming) so restore semantics remain unchanged during the initial V9 migration. Sparse Index will be evaluated and validated in a separate follow-up change.

## 7. Crash Recovery, Lifecycle State Machine & Invariants

### Segment Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> Active
    Active --> Freezing
    Freezing --> Frozen
    Frozen --> Archiving
    Archiving --> Archived
    Archived --> Reclaimable
    Reclaimable --> Reclaimed
    Archiving --> Frozen: Archive failure retry
```

### Manifest v12 Transitions

Extend `PitrManifestRecord` (`PITR_MANIFEST_FORMAT_VERSION = 12`, keeping v10 and v11 readable for upgrade migration) with coordinated V9 lifecycle records:

- `FreezeStarted`: persists all lanes' frozen `LogicalSegmentAnchor` boundaries and file identities before creating successor WALs.
- `GenerationInstalled`: atomically installs all lanes' successor `ActiveBoundary` entries (anchored to `SegmentAnchorV9`) and advances generation state.
- `SegmentArchived` / `ArchivePublicationUnknown` / `ArchivePublicationResolved`: track decoupled archival progress and idempotent catalog reconciliation.
- `MultiLaneSegmentsReclaimed`: preserves the single-record atomic reclamation and two-round `Reclaimable` durability rule established in PR #976 / #978.
- **Truncation-tail recovery**: reuse the strict canonical prefix/field matcher from PR #976 / #977 for all new V9 records, rejecting zero digests, unknown flags, non-canonical fields, and non-monotonic high-waters.
- **Fixed v11 decoder cutoffs**: existing decoders in `kv-engine/src/pitr/manifest.rs:2342-2356` and `2430-2455` currently compare `format_version < PITR_MANIFEST_FORMAT_VERSION` as their pre-v11 multi-lane cutoff. When PR 3 bumps `PITR_MANIFEST_FORMAT_VERSION` to `12`, those checks **must** compare against a fixed constant (`PRE_V12_PITR_MANIFEST_FORMAT_VERSION = 11`) so valid v11 multi-lane snapshots and records continue to decode; PR 3 must include upgrade tests covering both snapshot and record forms.

### Crash Recovery Matrix

| Crash Point | Recovery Behavior |
| --- | --- |
| Before `FreezeStarted` | Recover as ordinary Active WAL above manifest `ActiveBoundary` using embedded `FRONTIER` links and BLAKE3 prefix verification. |
| After `FreezeStarted`, before `GenerationInstalled` (incl. partial-lane truncation) | Reopen each lane's WAL with `O_NOFOLLOW \| O_CLOEXEC` (since prior in-process pinned FDs do not survive restart), verify regular-file type, header identity, and persisted logical boundary, reject regression to an earlier `FRONTIER`, forbid resuming normal writes into the old generation, enforce truncate bounds (`len > sealed_end` → verify, truncate via writable FD & `fsync`; `len == sealed_end` → verify & ensure `fsync`; `len < sealed_end` → **fail closed**, never extend/zero-fill), reuse/recreate successor WALs from the persisted switch plan, and commit `GenerationInstalled` + `NewPitrMemtable`. |
| New WAL created but unpublished | Validate file identity, header, `SegmentAnchorV9`, `(successor_segment_id, successor_incarnation)` against the persisted switch plan, and generation-zero `FRONTIER`; reuse if canonical or safely clean up and rebuild. |
| After `GenerationInstalled`, before `ManifestRecord::NewPitrMemtable` | Verify the installed generation WALs match the persisted switch plan, **idempotently append** `ManifestRecord::NewPitrMemtable { id: successor_memtable_id, segment_id: successor_base_segment_id }`, keep the prior generation as an immutable `MemTable`, and recover normally. |
| After `ManifestRecord::NewPitrMemtable`, before in-memory pointer switch | Both engine Manifest and PITR Manifest agree; restart reconstructs the old generation as an immutable `MemTable` and mounts `successor_memtable_id` as the Active `MemTable`. |
| After `GenerationInstalled` (fully published) | Recover the new Active generation WALs, **replay every frozen WAL belonging to any unflushed `MemTable` to reconstruct all Immutable `MemTable`s in generation order across all lanes (NEVER skipping replay even if that frozen WAL is already `Archived`)**, and re-enqueue all unarchived frozen generations into Background Archive. |
| Archive half-written | Clean up or resume/discard temporary staged archive objects; segment remains `Frozen` / `Archiving` and local WAL stays retained. |
| Catalog committed, Manifest not yet updated | Idempotently reconcile against `PITR_CATALOG_LOG` using `(segment_id, logical_anchor_digest)` and `wal_digest`, advancing Manifest to `Archived` without duplicating objects. |
| Archive complete, MemTable not yet flushed | **Flush completion is authoritative strictly per the persisted engine Manifest** (never inferred from archive status); retain local frozen WALs **and replay them on restart to reconstruct unflushed Immutable `MemTable`s** until flush commits in the persisted engine Manifest and `Reclaimable` is durably persisted. |
| Frozen WAL corrupted | Fail closed with an explicit error; **never** silently fall back to an earlier `FRONTIER` or ignore corruption. |

### Key Invariants

1. **No loss of acknowledged commits**: `next_to_publish` and durable barriers continue to gate client ACKs across all lanes, and restart always replays every unflushed frozen WAL (even if already `Archived`) until flush completion is committed in the persisted engine Manifest.
2. **No frozen rollback**: once `FreezeStarted` is durable, a frozen WAL cannot roll back to an earlier `FRONTIER`.
3. **Coordinated generation switch**: in v1 multi-lane V9, all lanes switch generations together via `FreezeStarted` / `GenerationInstalled`.
4. **Safe reclamation**: no frozen WAL may be deleted until Archive commits to `PITR_CATALOG_LOG`, flush completion is committed in the persisted engine Manifest (clearing local recovery dependencies), and `Reclaimable` is durably persisted.
5. **Spool-quota-bounded decoupling with reserved headroom**: even when Archive is paused, rotation and foreground writes proceed normally while unarchived WAL bytes remain below `spool_limit - reserved_headroom`; headroom is always reserved for next-generation WAL init, archive temp/index workspace, crash recovery, and already-admitted in-flight writes.
6. **Recovery-point barrier semantics**: explicit `create_recovery_point` still waits for all required frozen segments to complete archival before publishing the recovery point.

## 8. Performance Targets

| Metric (`z3-highmem-16-highlssd`, `4L2W`, `C=1024`, `1 KiB`) | Current V8 (`inc_on`) | V9 Design Target |
| --- | ---: | ---: |
| Independent Seal threads | `8` (`4` `inc-seal` + `4` `inc-aux`) | **`0`** |
| Independent Seal disk reads | `745–922 MiB/s` | **`0`** |
| Rotation pause | `15–180 ms` (config-dependent) | **`≤10 ms`** |
| Short-run TPS (`E`, 2 s) | `351k` | **`390–400k`** |
| Sustained TPS (`D_ext`, 45 s) | `276k` | **`310–350k`** |

Throughput and pause figures above are **acceptance targets**, not deterministic guarantees. **Background Archive still computes BLAKE3, `SHA-256`, and CRC** — direct savings come primarily from eliminating redundant reads, redundant processing, and independent seal-thread coordination, and net CPU savings depend on how tightly the Archive pipeline fuses those passes. Actual end-to-end gains and Archive stability metrics (sustained throughput, backlog slope, oldest unarchived generation age, spool utilization) must be verified by same-host Z3 A/B measurements in PR 7.

## 9. Alternatives & Legacy Fallback

| Option | Active Seal Threads | Active Seal NVMe Read | Rotation Pause | Wire / Manifest Change | Role |
| --- | ---: | ---: | ---: | --- | --- |
| **V9 Lightweight Seal (This RFC)** | **0** | **0** | **O(1) target `≤10 ms`** | V9 header + Manifest v12 | **Primary path** (preserves all 7 hard constraints) |
| In-memory frame handoff | Reduced/present | Reduced | Still finalizes `.seal` | Internal queues/buffers | Rejected — violates Hard Constraints #2/#3 (adds per-ticket cross-thread handoff and extends write-buffer lifetimes on the 400k TPS hot path) |
| V8 foreground metadata reuse + in-memory `SHA-256` | Still present | Reduced | Still finalizes `.seal` | Internal only | Fallback for legacy V8 epochs |
| V8 scanner micro-opts (readahead / buffer retention / `crc32fast`) | Still 8 | Mitigated | Still `~15–17 ms` | Internal only | Secondary fallback (`release_reader()` buffer benefit unmeasured) |

Existing V5/V6/V7 and V8 (`flags <= 0x0003`) epochs remain readable and recoverable until migrated or retired.

## 10. Phased Implementation Roadmap (8 PRs)

| PR | Scope | Goal |
| --- | --- | --- |
| **1** | **RFC: V9 Lightweight Seal protocol** | Design alignment and approval (this RFC). |
| **2** | **V9 Header, Logical Anchor, Catalog v3 & Compatibility** | Add `WAL_FORMAT_VERSION_V9`, `LogicalSegmentAnchor`, `SegmentAnchorV9`, V8→V9 handoff validation, fail-closed legacy rejection, and **`PITR_CATALOG_LOG` `VERSION_V3`** (`ArchiveChainAnchor`, V8→V9/V9→V9 chain validation, `RetentionSnapshot`/`CoverageBreak`, and logical-vs-physical conflict handling). |
| **3** | **Frozen Manifest & MemTable Switch State Machine** | Add Manifest v12 `FreezeStarted`-before-truncate ordering, persisted successor switch plan, `GenerationInstalled` ↔ `ManifestRecord::NewPitrMemtable` crash consistency, lifecycle transitions, truncation-tail recovery, pinned WAL FD protection, and Spool headroom reservation. |
| **4** | **Multi-Lane Lightweight Rotation** | Implement O(lane count) 9-step rotation with zero `inc-seal`/`inc-aux` threads; verify continuous rotation and writes while Archive is paused within spool quota. |
| **5** | **Streaming Archive Verification & Index Build** | Implement single-pass page-cache Archive pipeline (CRC, BLAKE3, `SHA-256`, full PITR index, `ArchiveSegmentMetadata`) with bounded parallelism. |
| **6** | **Crash Recovery, PITR Restore & Fault Injection** | Cover all 8 crash-matrix points, `PublicationUncertain` reconciliation, corrupted-WAL rejection, mixed V8→V9 restore, and `create_recovery_point`. |
| **7** | **Z3 Dual-SSD A/B Performance Qualification** | Same-host comparison vs V8 `inc_on` across `E`, `E_20s`, `D_ext`, plus Archive-paused rotation and C1/C16/C128/C1024 latency checks. |
| **8** | **Default Promotion & Legacy Cleanup** | Promote V9 as default only after PR 7 gates pass, and remove superseded eager-seal paths once migration requirements allow. |
