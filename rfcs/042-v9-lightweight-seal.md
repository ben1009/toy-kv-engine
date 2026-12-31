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
3. **Capture Terminal Frontiers**: read each lane's final durable `FRONTIER` offset, `ticket_end`, `durable_end`, `last_commit_ts`, `prefix_digest`, and `terminal_frontier_digest`.
4. **Freeze Boundaries & Logical Anchors**: verify each lane's WAL file identity (`O_NOFOLLOW | O_CLOEXEC`, regular file, `(dev, ino)`), truncate/fsync at `sealed_end` if needed, and compute each lane's `LogicalSegmentAnchor` + `SegmentAnchorV9` (O(1) per lane).
5. **Persist `FreezeStarted`**: durably write a single coordinated `FreezeStarted` record to the PITR Manifest covering all 4 lanes' frozen logical boundaries (retaining pinned read-only WAL FDs until completion to prevent `(dev, ino)` reuse, matching PR #977).
6. **Create Next-Generation V9 WALs**: create all 4 successor WAL files, write each V9 header (anchored to that lane's `SegmentAnchorV9`) and generation-zero `FRONTIER`, and complete required file and directory syncs.
7. **Persist `GenerationInstalled` & Switch MemTable**: durably commit a single coordinated `GenerationInstalled` record installing the successor active boundaries, switch the active `MemTable`, and move the old `MemTable` to the immutable queue.
8. **Resume Commit Admission**: reopen commit admission so foreground writers resume immediately on the new generation.
9. **Hand Off Frozen Generation to Archive**: enqueue the frozen generation onto the background Archive queue without waiting for archival to complete.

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
    /// `None` / omitted in canonical catalog representation for empty segments.
    pub(crate) first_commit_ts: u64,
    /// `None` / omitted in canonical catalog representation for empty segments.
    pub(crate) last_commit_ts: u64,
}
```

(In the canonical catalog encoder, empty segments with `batch_count == 0` preserve existing `Option<u64>` invariants from `kv-engine/src/pitr/catalog.rs:175`.)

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

### Archive Throughput Sizing

In PR #983, single-threaded full decode + BLAKE3 + SHA-256 ran at **~114 MiB/s**, whereas `4L2W` foreground throughput in PR #991 writes **`~472–513 MiB/s`** of WAL data. Therefore, the V9 streaming archiver must support bounded multi-threaded / per-lane parallel verification (reading sequentially from page cache while verifying frames/chunks across a bounded pool) so Archive keeps pace with foreground writes without saturating the local spool quota.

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

### Crash Recovery Matrix

| Crash Point | Recovery Behavior |
| --- | --- |
| Before `FreezeStarted` | Recover as ordinary Active WAL above manifest `ActiveBoundary` using embedded `FRONTIER` links and BLAKE3 prefix verification. |
| After `FreezeStarted` (before `GenerationInstalled`) | Strictly verify each lane's frozen boundary against its pinned WAL file identity (`O_NOFOLLOW | O_CLOEXEC`, `(dev, ino)`), reject regression to an earlier `FRONTIER`, and complete next-generation creation. |
| New WAL created but unpublished | Validate file identity, header, `SegmentAnchorV9`, and generation-zero `FRONTIER`; reuse if canonical or safely clean up and rebuild. |
| After `GenerationInstalled` | Recover the new Active generation WALs and re-enqueue all unarchived frozen generations into Background Archive. |
| Archive half-written | Clean up or resume/discard temporary staged archive objects; segment remains `Frozen` / `Archiving` and local WAL stays retained. |
| Catalog committed, Manifest not yet updated | Idempotently reconcile against `PITR_CATALOG_LOG` using `(segment_id, logical_anchor_digest)` and `wal_digest`, advancing Manifest to `Archived` without duplicating objects. |
| Archive complete, MemTable not yet flushed | Retain local frozen WAL until the pinned `MemTable` finishes flushing to SSTs and `Reclaimable` is durably persisted. |
| Frozen WAL corrupted | Fail closed with an explicit error; **never** silently fall back to an earlier `FRONTIER` or ignore corruption. |

### Key Invariants

1. **No loss of acknowledged commits**: `next_to_publish` and durable barriers continue to gate client ACKs across all lanes.
2. **No frozen rollback**: once `FreezeStarted` is durable, a frozen WAL cannot roll back to an earlier `FRONTIER`.
3. **Coordinated generation switch**: in v1 multi-lane V9, all lanes switch generations together via `FreezeStarted` / `GenerationInstalled`.
4. **Safe reclamation**: no frozen WAL may be deleted until Archive commits to `PITR_CATALOG_LOG`, local flush/recovery dependencies clear, and `Reclaimable` is durably persisted.
5. **Spool-quota-bounded decoupling**: even when Archive is paused, rotation and foreground writes proceed normally as long as local unarchived WAL bytes remain within the configured spool quota; backpressure engages only at the spool limit.
6. **Recovery-point barrier semantics**: explicit `create_recovery_point` still waits for all required frozen segments to complete archival before publishing the recovery point.

## 8. Performance Targets

| Metric (`z3-highmem-16-highlssd`, `4L2W`, `C=1024`, `1 KiB`) | Current V8 (`inc_on`) | V9 Design Target |
| --- | ---: | ---: |
| Independent Seal threads | `8` (`4` `inc-seal` + `4` `inc-aux`) | **`0`** |
| Independent Seal disk reads | `745–922 MiB/s` | **`0`** |
| Rotation pause | `15–180 ms` (config-dependent) | **`≤10 ms`** |
| Short-run TPS (`E`, 2 s) | `351k` | **`390–400k`** |
| Sustained TPS (`D_ext`, 45 s) | `276k` | **`310–350k`** |

Throughput and pause figures above are **acceptance targets**, not deterministic guarantees. Background Archive still bears the necessary streaming CRC, BLAKE3, `SHA-256`, and indexing CPU cost; actual end-to-end gains must be verified by same-host Z3 A/B measurements in PR 7.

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
| **2** | **V9 Header, Logical Anchor & Compatibility** | Add `WAL_FORMAT_VERSION_V9`, `LogicalSegmentAnchor`, `SegmentAnchorV9`, V8→V9 handoff validation, and fail-closed legacy rejection. |
| **3** | **Frozen Manifest State Machine** | Add Manifest v12 `FreezeStarted`, `GenerationInstalled`, lifecycle transitions, truncation-tail recovery, and pinned WAL FD protection. |
| **4** | **Multi-Lane Lightweight Rotation** | Implement O(lane count) 9-step rotation with zero `inc-seal`/`inc-aux` threads; verify continuous rotation and writes while Archive is paused within spool quota. |
| **5** | **Streaming Archive Verification & Index Build** | Implement single-pass page-cache Archive pipeline (CRC, BLAKE3, `SHA-256`, full PITR index, `ArchiveSegmentMetadata`) with bounded parallelism. |
| **6** | **Crash Recovery, PITR Restore & Fault Injection** | Cover all 8 crash-matrix points, `PublicationUncertain` reconciliation, corrupted-WAL rejection, mixed V8→V9 restore, and `create_recovery_point`. |
| **7** | **Z3 Dual-SSD A/B Performance Qualification** | Same-host comparison vs V8 `inc_on` across `E`, `E_20s`, `D_ext`, plus Archive-paused rotation and C1/C16/C128/C1024 latency checks. |
| **8** | **Default Promotion & Legacy Cleanup** | Promote V9 as default only after PR 7 gates pass, and remove superseded eager-seal paths once migration requirements allow. |
