# RFC 041 — Multi-Lane V8 WAL

Status: Proposed (M0 Design)

Baseline: `main` (`e0a5df14`) after [RFC 039](039-mvcc-sequencer-and-admission-splitting.md), [RFC 040](040-v8-wal-page-packing.md), P2 (`#910–#913`), P3 (`#914–#916`), and V8 Rotation S1–S3 (`#917–#922`)

Related RFCs: [RFC 026 — Composable WAL Prefix Digest](026-composable-wal-prefix-digest.md), [RFC 035 — Native Async Durability Pipeline & Default](035-native-async-durability-pipeline-and-default.md), [RFC 039 — MVCC Sequencer & Admission Splitting](039-mvcc-sequencer-and-admission-splitting.md), [RFC 040 — V8 4 KiB WAL Page Packing](040-v8-wal-page-packing.md)

## 1. Motivation & Empirical Single-Lane Ceiling

Single-lane V8 Parallel WAL (`NativeAsync`, `W=512`, `P=4`, `PointOnlyLookahead`, `writev=16`, `drain_cap=Some(0)`, Deferred Placement, and 4 KiB Page Packing) has reached diminishing returns from further single-worker micro-optimizations:

| Metric (Z3 `z3-highmem-16-highlssd`, Single NVMe `ext4 rw,noatime`) | Verified Result | Source |
| --- | --- | --- |
| Pure WAL steady-state (`C512`, `1 KiB`, `T12`, Release) | **~309k TPS** (313.1k peak), **2,978 ns/op** worker CPU (~92–94% of 1 core: 91.58%–92.82% Release, 94.05% bench diag) | PR #913 |
| 10 s PITR rotation (`C512`, `1 KiB`, `T8`, Release) | **~269.7k TPS** | PR #913 |
| `1 GiB` PITR rotation gate pause (`C1024`, `1 KiB`, diagnostic) | **25.078 ms** mean (**24.098 ms** min floor), **0** ops `>50 ms` | PR #920 / #921 |
| Remaining SHA-NI `SHA-256` inside `1 GiB` rotation gate | **20.315 ms** (**~81%** of gate pause; 28.81 MB `.seal` file) | PR #920 / #921 |
| Single-NVMe utilization during rotation workloads | **~780–880 MiB/s** at average **QD ~2.8–3.8** | PR #921 |
| Available hardware on `z3-highmem-16-highlssd` | **16 vCPUs**, **2× 3 TiB NVMe Local SSDs** (`/dev/nvme1n1`, `/dev/nvme2n1`) | PR #921 |

### Why Multi-Lane Beats Multi-Worker on One WAL File

Adding multiple `io_uring` workers against a **single** V8 WAL file hits four irreducible serial choke points:

1. **Single prefix-digest chain**: RFC 026 defines `P_{t+1} = advance_prefix(P_t, ticket, logical_batch_len, batch_digest)`. Every ticket depends sequentially on the preceding ticket's digest.
2. **Single `FRONTIER` & inode serialization**: durability advances write a chained `kind = 2` `FRONTIER` frame and call `fdatasync` on one inode.
3. **Single worker loop & placement cursor**: offset assignment, `PackedData` page packing, and completion retirement share one linear sequence of frame offsets.
4. **Single rotation gate**: sealing one `1 GiB` segment stops global commit admission for **~25 ms** (dominated by single-core `SHA-256` over the `.seal` file).

**Multi-Lane V8 WAL** removes all four bottlenecks by running `L` independent V8 WAL files (lanes) in parallel under one shared `MemTable` and one shared `LsmMvccInner` commit sequencer.

### Batching-Efficiency Constraint

Earlier single-lane experiments (`#889`, `#893`, `#900`) demonstrated that faster local draining or smaller in-flight groups reduce `Frames/SQE` and `Tickets/fsync`, eating into CPU savings via extra `io_uring` submissions and `fdatasync` calls. Splitting `C` concurrent writers across `L` lanes lowers per-lane concurrency to `C / L`. Therefore:

- `L` must be small and bounded (target `L = 2` or `L = 4`, not `L = num_cpus`).
- Multi-lane scaling must be validated with explicit `Frames/SQE`, `Tickets/fsync`, and per-worker CPU% accounting alongside TPS and tail latency.
- Low-concurrency workloads (`C1`, `C16`) should not regress due to unnecessary fanout across idle lanes.

## 2. Core Architecture

Keep **one shared lock-free `MemTable`** and **one shared `LsmMvccInner` commit sequencer**, and fan out WAL durability across **`L` independent V8 lanes**:

```text
                       C async/sync writers
                                │
                                ▼
                  ┌───────────────────────────┐
                  │  Lane Selector            │
                  │  (affinity/RR + bypass    │
                  │   rotating/stalled lane)  │
                  └─────────────┬─────────────┘
                                │ chosen lane l ∈ 0..L
                                ▼
                  ┌───────────────────────────┐
                  │ Per-Lane CreditSync       │  (bounded W_lane, bytes)
                  └─────────────┬─────────────┘
                                ▼
                  ┌───────────────────────────┐
                  │ Shared LsmMvccInner       │  allocates strictly increasing
                  │ Sequencer (write_lock /   │  commit_ts + lane l's next
                  │ batched sequencer)        │  segment_ticket together
                  └─────┬───────┬───────┬─────┘
                        │       │       │
          ┌─────────────┘       │       └─────────────┐
          ▼                     ▼                     ▼
  ┌───────────────┐     ┌───────────────┐     ┌───────────────┐
  │ Lane 0        │     │ Lane 1        │ ... │ Lane L-1      │
  │ WalV8Parallel │     │ WalV8Parallel │     │ WalV8Parallel │
  │ wal-io-w0     │     │ wal-io-w1     │     │ wal-io-w(L-1) │
  │ own io_uring  │     │ own io_uring  │     │ own io_uring  │
  │ own ring/pack │     │ own ring/pack │     │ own ring/pack │
  │ own .wal/.seal│     │ own .wal/.seal│     │ own .wal/.seal│
  └───────┬───────┘     └───────┬───────┘     └───────┬───────┘
          │                     │                     │
          └─────────────┬───────┴───────┬─────────────┘
                        ▼               ▼
          ┌──────────────────────────────────────────┐
          │ Shared MemTable (crossbeam-skiplist)     │
          │ Shared LsmMvccInner next_to_publish      │
          │ (contiguous ACK & snapshot visibility)   │
          └──────────────────────────────────────────┘
```

### Key Invariant: Per-Lane Monotonic `commit_ts`

Because `commit_ts` and lane `l`'s `segment_ticket` are allocated together inside the sequencer critical section (or ordered per-lane handoff from the batched sequencer), **within every lane `l`, `commit_ts` is strictly increasing with `segment_ticket`**.

This preserves **100% of existing single-file V8 invariants** inside each lane without modification:

- `PackedData` (`kind = 3`) placement and 4 KiB page packing
- `FRONTIER` (`kind = 2`) chained durability advances
- RFC 026 composable BLAKE3 `prefix_digest`
- `V8IncrementalSealState` incremental `.seal` encoding and `index_crc`
- `StagedPitrFile` parallel `SHA-256 || stage_if_missing` staging (PR #920)
- Single-file Active recovery and fresh-inode normalization

### Why Shared `MemTable` (Not Per-Lane `MemTable`)

Keeping a single `MemTable` holding `L` active lane slots avoids:

- `L×` L0 SST file amplification on flush (which would multiply read fanout and compaction pressure)
- Cross-memtable point-get / range-scan / tombstone resolution changes
- Duplicating the `active_memtable_lock` freeze protocol across `L` independent memtables

## 3. Ordering, MVCC Visibility & Crash-Recovery Semantics

### Live Visibility & Client ACK

`LsmMvccInner` (`kv-engine/src/mvcc.rs:1316`) already enforces contiguous ordered publication via `while publication.next_to_publish <= commit_ts`. Under Multi-Lane V8 WAL:

- A write assigned `commit_ts = T` on lane `l` becomes durable when lane `l`'s `FRONTIER` covers its `segment_ticket`.
- It is **neither visible to readers nor ACKed to the caller** until all `ts <= T` across **all `L` lanes** are durable or retired.
- Cross-lane **head-of-line (HoL) blocking** is therefore bounded by the slowest lane carrying a timestamp `< T`. Keeping `L` modest (`2` or `4`), balancing admissions, and routing new writes away from a rotating lane keep this window tight.

### Crash Recovery

Each lane `l ∈ 0..L` independently executes existing V8 Active recovery:

1. Validate `WalV8Header` (including `MULTI_LANE` flag, `lane_id`, and `lane_count`).
2. For every active or immutable `MemTable` carrying a persisted multi-segment `(lane_id, segment_id)` set (after M3 independent rotation), validate and replay every sealed segment pinned by that `MemTable` **before** replaying the active segments.
3. Validate the prefix above lane `l`'s manifest hard `ActiveBoundary` anchor, verify `FRONTIER` links and BLAKE3 `prefix_digest`, and normalize the active inode.
4. Replay all durable batches from all `L` lanes' active segments into the `MemTable`, keyed by `(user_key, commit_ts)`.

Because `LsmMvccInner` already tolerates sparse `commit_ts` holes (from retired/aborted commits), the union of durable batches across all `L` lanes forms a valid, linearizable MVCC prefix provided four invariants hold:

1. **No visible dependency on unpublished writes (and preserved OCC serialization)**:
   - **Read visibility**: ordinary reads only observe published commits `<= next_to_publish - 1`, so an un-durable write on one lane can never become a visible read dependency for a later transaction on another lane.
   - **Serializable OCC conflict checking**: M1 retains the existing `commit_lock` serialization in `kv-engine/src/mvcc/txn.rs:532` (serializing conflict validation, WAL write, and write-set registration), preventing lost updates between concurrent serializable transactions routed to different lanes. Any future parallelization of serializable commits must either validate against in-flight unpublished write sets or wait for conflicting unpublished commits to complete.
2. **Single-lane atomicity**: every atomic `WriteBatch` or `Transaction` writes all of its entries into a single lane (never split across lanes).
3. **No loss of ACKed commits**: client ACK waits for `next_to_publish`, so no commit at `T` is ACKed until every timestamp `<= T` across all `L` lanes is durable or retired.
4. **Fail-closed publication on uncertainty**: an ambiguous durability failure or poison on any lane halts global `next_to_publish` at or before that timestamp so no subsequent commit can be published or ACKed.

Example crash matrix:

| `commit_ts` | Lane | Pre-crash State | Visible / ACKed Pre-crash? | Recovered State |
| --- | --- | --- | --- | --- |
| `100` | `0` | Durable | Yes | Recovered |
| `101` | `1` | Un-durable | No | Dropped (equivalent to abort) |
| `102` | `0` | Durable | No (blocked behind `101`) | Recovered |
| `103` | `0` | Durable | No (blocked behind `101`) | Recovered |

Because `101` was neither visible nor ACKed, `102` and `103` have no read dependency on `101`; recovering `{100, 102, 103}` preserves serializability and linearizability.

Recovery preserves every existing timestamp lower bound (`kv-engine/src/lsm_storage.rs:17405`):

```text
current_ts      = max(
    max_recovered_wal_ts,       // across all L lanes
    max_recovered_sst_ts,       // flushed SSTs (lsm_storage.rs:17405)
    persisted_commit_ts_floor,  // manifest / PITR high-water anchor
)
next_to_publish = current_ts + 1
```

### PITR Recovery Points, Per-Lane Chaining & Restore Watermark

- **Per-lane chain & global segment IDs**:
  - `ChainAnchor::Segment` is **per-lane chained**: segment `k` on lane `l`
    anchors only to lane `l`'s preceding segment (`seal_digest`), keeping M3
    independent per-lane rotation completely decoupled.
  - `segment_id` remains **globally monotonically allocated** from
    `pitr_next_segment_id` to prevent cross-lane catalog or directory
    collisions.
- **Consistent recovery point (`create_recovery_point`)**: drains commit
  admission (`stop_commit_admission`), seals all `L` lanes at one consistent
  barrier, and persists the multi-lane manifest snapshot along with a **per-lane
  base boundary** keyed by `lane_id` in `PitrBaseMetadata` (replacing the
  single `boundary_segment_id` / `boundary_anchor` at
  `kv-engine/src/pitr/base.rs:67-68`). Backward-compatible decoding of legacy
  `BackupMetadata` (`kv-engine/src/backup.rs:157-174`, `3224`) maps the old
  single `boundary_segment_id` and `boundary_anchor` to `lane 0` in the
  per-lane map so existing PITR bases remain readable.
- **Archive safe-restore watermark (`restore_to_ts(T)`)**: track two distinct
  timestamps per lane to prevent an idle lane from stalling PITR recoverability:
  - `archived_max_commit_ts`: highest actual write timestamp archived on lane `l`.
  - `archived_resolved_ts`: highest timestamp durably proven to have no omitted
    writes on lane `l` (advanced for idle lanes via durable barrier records,
    empty-range seals, or `create_recovery_point` once commit admission has
    passed `T` without assigning any ticket `<= T` to lane `l`).
  For non-barrier archive restore, the maximum safely recoverable timestamp is
  **`min_{l in 0..L}(lane.archived_resolved_ts)`** (or an explicit
  `create_recovery_point` barrier) — never `max`. If lane 0 is archived through
  `T = 1000` while lane 1's `archived_resolved_ts` is `999`, restoring to
  `1000` would risk silently dropping committed writes on lane 1. Before
  filtering, `replay_catalog` (invoked by `plan_exact_restore`) keys
  predecessor chains by `(timeline, epoch, lane_id)` rather than
  `(timeline, epoch)` so sibling lanes' independent chains validate cleanly.
  Restore then filters segments **per lane** against that lane's own base
  boundary and validates each lane's predecessor chain independently before
  merging batches (`kv-engine/src/pitr/restore.rs:1096-1107`), preventing a
  higher global `segment_id` on one lane from dropping a lower-ID segment on
  another. Entries are then replayed in ascending `commit_ts` order, keeping
  only complete atomic batches with `commit_ts <= target_commit_ts` after
  per-lane boundary filtering and chain validation (k-way merge across lanes,
  or direct MVCC insertion keyed by `(user_key, commit_ts)`).

## 4. Wire Format, Header Flags, Manifest & Rotation

### Fail-Closed V8 Segment Header

Add one feature flag in `kv-engine/src/wal/v8/codec.rs` (`bytes 6..8`, big-endian):

```rust
pub(crate) const WAL_V8_HEADER_FLAG_PACKED_DATA: u16 = 0x0001;
pub(crate) const WAL_V8_HEADER_FLAG_MULTI_LANE: u16 = 0x0002;
pub(crate) const WAL_V8_HEADER_KNOWN_FLAGS: u16 =
    WAL_V8_HEADER_FLAG_PACKED_DATA | WAL_V8_HEADER_FLAG_MULTI_LANE;
```

Encode lane identity in `bytes 10..12` (currently reserved and asserted `== 0` in `codec.rs:130`):

- `byte 10`: `lane_id: u8`
- `byte 11`: `lane_count: u8`

Validation invariants:

- When `WAL_V8_HEADER_FLAG_MULTI_LANE` is **unset** (`L = 1`), `bytes 10..12` **must** be `[0, 0]`, keeping single-lane headers **100% byte-for-byte identical** to pre-RFC-041 segments.
- When `WAL_V8_HEADER_FLAG_MULTI_LANE` is **set**, `lane_count >= 2` and `lane_id < lane_count` must hold; `header_crc` (bytes `144..148`) and `physical_header_digest` commit to both fields.
- Older binaries fail closed immediately on **both** `flags` and `bytes 10..12` before any recovery scan or file mutation.
- `WalV8Header::decode` must clear V8-specific fields (`flags` and `bytes 10..12`) in its temporary V5 projection buffer before calling `decode_v5_file_header(&v5_projection)`.

### `.seal` Sidecar Header Binding (`V8Seal`)

`V8Seal::decode` (`kv-engine/src/pitr/seal.rs`) reconstructs `WalV8Header` from the 320 B `.seal` header, and both `V8IncrementalSealState` and recovery verify `seal.header == wal_header`. Therefore the `.seal` header must bind lane identity alongside `flags` (currently at `14..16`):

- Reuse two of the 7 reserved zero bytes at `bytes[57..64]` (`seal.rs:1531`):
  - `byte 57`: `lane_id: u8`
  - `byte 58`: `lane_count: u8`
  - `bytes 59..64`: remain `0`
- When `WAL_V8_HEADER_FLAG_MULTI_LANE` is **unset** (`L = 1`), `bytes[57..59]` **must** be `[0, 0]`, keeping single-lane `.seal` files **100% byte-for-byte identical**.
- `V8Seal::decode` / `validate` enforces consistency between `WAL_V8_HEADER_FLAG_MULTI_LANE` and `bytes[57..59]` (`lane_count >= 2 && lane_id < lane_count` when set).
- Pre-RFC-041 readers fail closed on `"nonzero v8 PITR seal reserved field"`.

### File Naming, Temp Files & Multi-NVMe Placement

- Single-lane (`L = 1`): unchanged `pitr-{segment_id:020}.wal` / `.seal` under `self.path`.
- Multi-lane (`L >= 2`): lane `l` stores its files under `lane_dir[l % lane_dirs.len()]` (defaulting to `self.path` when `wal_v8_lane_dirs` is empty) using:
  - `pitr-l{lane_id:02}-{segment_id:020}.wal` and `pitr-l{lane_id:02}-{segment_id:020}.seal`
  - Hidden staged temp files matching `StagedPitrFile` (`pitr/segment.rs`): `.pitr-l{lane_id:02}-{segment_id:020}.{wal|seal}.tmp-{pid}-{seq}`
- On startup recovery, `cleanup_pitr_temp_files` must recognize the `pitr-l{lane_id:02}-` prefix and scan **every** directory listed in `wal_v8_lane_dirs`.
- This enables direct multi-NVMe striping (e.g., lane 0 → `/mnt/nvme1`, lane 1 → `/mnt/nvme2` on Z3) without `mdadm` RAID0 overhead.

### PITR Manifest (`PITR_MANIFEST_FORMAT_VERSION = 11`)

Bump `PITR_MANIFEST_FORMAT_VERSION` in `kv-engine/src/pitr/manifest.rs:18` from `10` to `11`:

- Extend `PitrState` with JSON-serializable per-lane state (`manifest.rs:1485` uses `serde_json::to_vec`, which rejects tuple map keys):
  - `lane_boundaries: BTreeMap<u8, ActiveBoundary>` (scalar `u8` keys serialize cleanly in JSON)
  - Keep `obligations: BTreeMap<u64, PitrObligation>` (leveraging globally unique `segment_id`) and add `#[serde(default)] lane_id: u8` on `PitrObligation`
  - `wal_lane_count: u8` (default `1` for legacy v10 snapshots)
- Extend `SegmentKey` / `SegmentMetadata` with `lane_id: u8` (default `0`).
- **v10 envelope, engine-manifest & boundary migration**: both the PITR
  snapshot and record decoders (`kv-engine/src/pitr/manifest.rs:1520-1528`,
  `1589-1597`) keep version `10` in their accepted-version sets alongside `11`,
  migrating a decoded v10 snapshot's `active_boundary` into
  `lane_boundaries[0]` with `wal_lane_count = 1`. The same migration applies
  to `PitrState` embedded directly in `ManifestRecord::Snapshot` and subsequent
  direct `ManifestRecord::Pitr` boundary-advance and seal records
  (`kv-engine/src/lsm_storage.rs:1116-1156`, `1470-1479`), which bypass the
  PITR envelope decoders.
- Existing v10-only binaries reject v11 snapshots fail-closed.

### Rotation Strategy (Two Phases)

- **Phase 1 (M2 — Coordinated Rotation & Flush; gated out of M1)**: reuse the
  existing `stop_commit_admission` gate to drain and rotate all lanes together
  once M2 adds per-lane `active_segment_id` and lane-aware seal obligations
  (current `SealStarted` checks a single `active_segment_id` at
  `kv-engine/src/pitr/manifest.rs:265-283`, `990-1019`). Because
  `prepare_forced_memtable_freeze` (`kv-engine/src/lsm_storage.rs:23764`)
  rejects ordinary forced freeze of a non-empty V8 Active `MemTable`, M1
  intentionally gates both multi-lane PITR rotation **and** rotation-dependent
  `MemTable` flush (returning an explicit capacity error when a lane segment
  fills), focusing M1/M1.5 strictly on steady-state multi-lane writes and
  active multi-lane crash recovery.
- **Phase 2 (M3 — Independent Per-Lane Rotation)**: when lane `l` nears `max_segment_bytes`:
  1. Mark lane `l` as `Rotating` so the lane selector routes all new admissions to the remaining `L - 1` healthy lanes.
  2. Drain only lane `l`'s in-flight tickets (other lanes continue committing and publishing).
  3. Seal lane `l` (using S1+S2+S3 incremental + parallel staging), install its successor segment, and clear `Rotating`.
  4. Global `stop_commit_admission` is reserved strictly for `create_recovery_point`, `MemTable` flush, and `close`.

Because current V8 rotation binds one `MemTable` 1:1 to one WAL segment via `force_freeze_with_sealed_v8_successor_locked`, M3 requires three decoupling invariants:

1. **Multi-segment pinning & recovery**: a single active `MemTable` spans sealed old segments plus new active segments across lanes. The engine manifest replaces the single-segment `pitr_memtable_segments: Vec<(usize, u64)>` mapping (`kv-engine/src/manifest.rs:1040`) with a per-`MemTable` `(lane_id, segment_id)` set. `Reclaimable` checks and `MaintenanceCache` (PR #910) track that full set and retain all associated old segments until flush completes; crash recovery validates and replays every sealed segment in an active (or immutable) `MemTable`'s set before replaying each lane's active segment above its `ActiveBoundary` (extending `kv-engine/src/lsm_storage.rs:16799-16818`, which currently covers immutable `MemTable`s only).
2. **Freeze-free per-lane slot swap**: `MemTable`'s `L` lane slots support independent atomic replacement (e.g., per-slot `ArcSwap`), allowing the `L - 1` non-rotating lanes to continue writing without freezing the `MemTable`.
3. **`CreditSync` / `Rotating` deadlock-free handshake**: if a writer acquires a `CreditSync` token on lane `l` just before lane `l` transitions to `Rotating` (before sequencer admission), lane `l`'s `admit` returns a retryable error. The writer drops lane `l`'s credit and re-enters the lane selector to reroute to a healthy lane, preventing circular wait between `CreditSync` holders and the `Rotating` drain.

Because `next_to_publish` waits on all in-flight timestamps across lanes, draining only lane `l`'s already-admitted tickets (which finish within milliseconds) removes the global 25 ms `.seal` SHA-256 stall from active client traffic.

## 5. Lane Routing, Credit Admission & Backpressure

### Routing Policy

1. Start from a thread-local or atomic round-robin preferred lane `l_pref = tid % L`.
2. Skip any lane marked `Rotating` or unhealthy.
3. Optional credit-aware probe: if `l_pref` has zero available `CreditSync` tokens, check `(l_pref + 1) % L` (bounded scan over `L` lanes) before awaiting credit on `l_pref`.

### Credit & Resource Budgeting

- Each lane owns an independent `WalV8AsyncResourceCredit` / `CreditSync` queue with `W_lane` tickets (e.g., `W_lane = W_total / L` or explicit `256`–`512`) and `P_lane = 4` preparation permits.
- All `L` lanes share the global `WalV7ResourceLedger` (via per-lane `WalV7ReservationOwner` instances) so aggregate spool, segment, and memory quotas remain strictly enforced across the entire engine.

### Configuration & Rollback

- `LsmStorageOptions::wal_v8_lane_count: usize` (default `1`).
- `LsmStorageOptions::wal_v8_lane_dirs: Vec<PathBuf>` (default empty → `self.path`).
- Env override for rollout/benchmarks: `TOYKV_WAL_V8_LANES=1|2|4`.
- **Downgrade rule**: creating any `WAL_V8_HEADER_FLAG_MULTI_LANE` segment or v11 manifest prevents pre-RFC-041 binaries from reopening the database (fail-closed by design).

## 6. Phased Implementation Plan & Acceptance Criteria

| Milestone | Scope | Verification / Exit Criteria |
| --- | --- | --- |
| **M0** | This RFC (`rfcs/041-multi-lane-v8-wal.md`) | Design review sign-off |
| **M1** | `WalV8Header` `MULTI_LANE` flag + `lane_id`/`lane_count`, minimal durable per-lane `ActiveBoundary` persistence (manifest v11 `lane_boundaries` + v10 envelope and engine-manifest `ManifestRecord::Snapshot`/`Pitr` migration to `lane_boundaries[0]`), `MultiLaneV8Wal` wrapper on `MemTable`, lane routing, `L` independent `WalV8ParallelWriter` workers, multi-lane active crash recovery (**multi-lane active rotation and rotation-dependent `MemTable` flush gated until M2; segment full returns an explicit capacity error**) | Unit tests, crash-recovery tests (partial writes & missing lanes with durable per-lane anchors, preserving SST/manifest TS floor), v10 → v11 upgrade tests (including legacy `ManifestRecord::Pitr` records after a snapshot), explicit capacity-error test on segment full, `loom`, ASan/LSan; `L = 1` byte-for-byte identical |
| **M1.5** | Early single-SSD Z3 `L = 1` vs `L = 2` steady-state scaling check | Measure TPS, `write_lock` contention, `MemTable` / `WalV7ResourceLedger` contention, `Frames/SQE`, and per-worker CPU% before investing in M2/M3 |
| **M2** | Full PITR Manifest v11 (per-lane `active_segment_id`, `obligations` with `lane_id`), coordinated multi-lane PITR rotation and `MemTable` flush, lane-aware `replay_catalog`, per-lane `PitrBaseMetadata` base boundaries (with legacy `BackupMetadata` → lane 0 decode), idle-lane `archived_resolved_ts` watermark, catalog/archive naming, `restore_to_ts` per-lane base-boundary filtering + chain validation + `commit_ts <= target_commit_ts` merge replay | Fail-closed v10 reader tests, legacy `BackupMetadata` restore tests, lane-aware `replay_catalog` tests, idle-lane watermark progression tests, multi-lane base-boundary restore tests (including lower global `segment_id` on a sibling lane), mid-segment `target_commit_ts` cross-lane restore tests, PITR backup/restore equivalence across `L = 1, 2, 4` |
| **M3** | `wal_v8_lane_dirs` multi-NVMe placement + independent per-lane rotation (route-around `Rotating` lane) | Rotation under load keeps `L - 1` lanes serving with zero global 25 ms stall; fault-injection tests during per-lane seal |
| **M4** | Z3 Release scaling benchmark (`z3-highmem-16-highlssd`): `L = 1` vs `L = 2` vs `L = 4` on **1 NVMe** and **2 NVMe** (`C512/C1024`, `1 KiB` & `256 B`, plus `seg1g` PITR rotation, plus `C1/C16` latency check) | Record TPS, P99/P99.9/Max, `Frames/SQE`, `Tickets/fsync`, per-worker CPU%, `write_lock` contention, `WalV7ResourceLedger` contention, Peak RSS |
| **M5** | Production default decision | Keep `L = 1` default or promote `L = 2/4` opt-in for multi-core/multi-NVMe hosts based strictly on M4 evidence |

### M1.5 Matrix & Go/No-Go Gates

Run on a single Z3 SSD (`ext4 rw,noatime`) without rotation, holding the total preparation-permit budget constant at `P_total = 4` (distinct from the `W` ticket-credit columns), across `C512`, `C1024`, and `C2048`:

| Arm | Lanes (`L`) | `W_lane` | `W_total` | `P_lane` | `P_total` | Purpose |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| **A** | 1 | 512 | 512 | 4 | 4 | Single-lane baseline |
| **B** | 2 | 256 | 512 | 2 | 4 | Isolates multi-worker parallelism at fixed `W_total` and `P_total` |
| **C** | 2 | 512 | 1,024 | 2 | 4 | Measures combined effect of `L = 2` and larger `W_total` at fixed `P_total` |

Use **`B / A`** as the primary multi-worker scaling metric (fixed `W_total = 512`, `P_total = 4`) and **`C / B`** to isolate the incremental gain from doubling `W_total`.

Decision gates on **`B / A`** relative to Arm A (~309k TPS baseline):

- **`>= 1.5x` (~464k+ TPS)**: proceed directly to M2/M3.
- **`1.2x–1.5x`**: profile and address shared lock bottlenecks (`write_lock`, `WalV7ResourceLedger`, `MemTable`) before expanding scope.
- **`< 1.2x`**: re-evaluate sequencer and resource-management architecture.

### Preliminary Scaling Estimates (Unverified — to be tested in M1.5 / M4)

| Configuration (`z3-highmem-16-highlssd`, `1 KiB`) | Ideal Linear Ceiling | Engineering Estimate |
| --- | ---: | ---: |
| 1 Lane, 1 SSD | 309k TPS | **309k TPS (measured, PR #913)** |
| 2 Lanes, 1 SSD | 618k TPS | ~430k–530k TPS |
| 2 Lanes, 2 SSDs | 618k TPS | ~480k–580k TPS |
| 4 Lanes, 2 SSDs | 1.24M TPS | ~600k–850k TPS |

## 7. Risks, Mitigations & Open Questions

1. **Shared `LsmMvccInner::write_lock` contention**: At `L = 2` or `L = 4`, aggregate throughput may push past ~600k–1M TPS where the single sequencer mutex becomes hot. *Mitigation*: evaluate the existing `admit_v8_point_put_batched` path during M4; consider sequencer sharding only if profiling confirms it is the bottleneck.
2. **Cross-lane `next_to_publish` HoL blocking**: One stalled lane (GC, firmware flush, or slow fsync) delays publication/ACK for newer timestamps on sibling lanes. *Mitigation*: M3 routes around rotating lanes; expose per-lane durability lag and HoL wait diagnostics in `WriteProfile`.
3. **Group-commit dilution at low concurrency (`C1`/`C16`)**: Splitting small active writer sets across `L` lanes hurts batching and adds extra `fdatasync` calls. *Mitigation*: keep `L = 1` as default until measured; optionally gate fanout on active in-flight demand (e.g., use only lane 0 below a concurrency threshold) if `L > 1` is enabled broadly.
4. **`WalV7ResourceLedger` lock contention**: `L` workers retiring batches concurrently hit the shared resource ledger mutex. *Mitigation*: measure ledger lock hold/wait time in M4; shard reservation accounting per lane if contention becomes material.
5. **Cross-directory failure handling (`wal_v8_lane_dirs`)**: If one NVMe mount fails or fills independently, the engine must fail closed (poison) rather than silently dropping a lane and violating linearizability.
6. **Open question — adaptive vs static lane count**: Should M1–M4 keep `L` static for simplicity and predictable recovery layout, deferring dynamic lane activation to a follow-up? *Default proposal*: **yes** — fixed `lane_count` per database/segment header makes recovery and PITR verification unambiguous; dynamic fanout can still route idle traffic onto lane 0 without changing `lane_count` on disk.
