# RFC 040 — V8 4 KiB WAL Page Packing

Status: Proposed (M0 Design — Revised after PR #817 Review)

Baseline: Frozen PR #813 / PR #815 production defaults (`a0cb5bf9` / `d5ac7eaa`: `NativeAsync`, `W=512`, `P=4`, `PointOnlyLookahead`, `writev=16`, `drain_cap=Some(0)` on `io_uring`)

Related RFCs: [RFC 026 — Composable WAL Prefix Digest](026-composable-wal-prefix-digest.md), [RFC 035 — Native Async Durability Pipeline & Default](035-native-async-durability-pipeline-and-default.md), [RFC 039 — MVCC Sequencer & Admission Splitting](039-mvcc-sequencer-and-admission-splitting.md)

## 1. Motivation & Empirical Baseline

PR #813 and PR #815 completed Native Async default-parameter tuning and froze `W=512 / P=4 / PointOnlyLookahead / writev=16 / drain_cap=Some(0)` as the zero-env V8 Parallel WAL production configuration. On a single Z3 NVMe Local SSD (`z3-highmem-16-highlssd`, `ext4`, `noatime`), high-concurrency 1 KiB point writes now exceed `200K TPS`, but **physical write amplification** dominates device utilization:

| Workload (PR #815, Zero-Env `W=512`) | Throughput | Device NVMe Write BW | Device NVMe Bytes/op | Logical Value Size |
| --- | ---: | ---: | ---: | ---: |
| `c1_point` | 9,010.0 TPS | 142.9 MiB/s | **17,087.3 B/op** (16.69 KiB) | 1,024 B |
| `c16_point` | 80,513.7 TPS | 652.2 MiB/s | **9,735.3 B/op** (9.51 KiB) | 1,024 B |
| `c128_point` | 181,763.0 TPS | 1,233.9 MiB/s | **8,696.7 B/op** (8.49 KiB) | 1,024 B |
| `c512_point` | 204,723.0 TPS | 1,312.8 MiB/s | **8,504.6 B/op** (8.31 KiB) | 1,024 B |
| `rotation_c256` | 207,943.3 TPS | 1,278.8 MiB/s | **8,579.4 B/op** (8.38 KiB) | 1,024 B |
| `mixed` | 157,816.0 TPS | 576.0 MiB/s | **4,389.3 B/op** (4.29 KiB) | mixed |
| `batch64` | 1,276,791.6 KV/s | 916.3 MiB/s | **1,146.6 B/op** (1.12 KiB) | 1,024 B |

*(Device NVMe metrics come from device-level `/proc/diskstats` `sectors_written * 512 / wall_s`, which includes filesystem metadata/journal writes alongside WAL data.)*

### Exact Byte Accounting for One 1 KiB Point Put Today

In `kv-engine/src/wal/v8/codec.rs`:

- `WAL_V8_FRAME_LEN = 4096`
- `WAL_V8_FRAME_HEADER_LEN = 64`
- `WAL_V8_DATA_FRAGMENT_HEADER_LEN = 24`
- `WAL_V8_LOGICAL_BATCH_HEADER_LEN = 48`
- `WAL_V8_FRAME_BODY_CAPACITY = 4032`
- `WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY = 4008`

A single 1 KiB point write encodes:

```text
Logical batch payload:
  48 B  WalV8LogicalBatchHeader
+ ~1,055–1,071 B  canonical entry (6 B framing + 8 B commit_ts/meta + key_len + 1 B value tag + 1,024 B value)
≈ 1,110 B total logical payload

Current kind=1 (DATA) frame (4,096 B on disk):
  64 B  frame header (TKVW8FR1, digest, offset, body_len, frame_crc)
  24 B  WalV8DataFragmentHeader
~1,110 B  logical batch payload
~2,898 B  zero padding  <-- ~71% wasted!
```

### Write-Amplification Decomposition & Idealized Target

Total device writes reported by `/proc/diskstats` combine five distinct contributors:

1. **WAL `DATA` frames** (`4,096 B` per single-entry point put today).
2. **`PointOnlyLookahead` extent zero-initialization** (`+4,096 B` per allocated frame before the `O_DIRECT` `DATA` write).
3. **WAL `FRONTIER` frames** (`4,096 B` per durability cycle, amortized over group size).
4. **SST flushes** (memtable rotation and L0 writes).
5. **Filesystem metadata / ext4 journal writes** (extent tree updates, inode size updates).

Page packing directly targets **(1) `DATA` frames** and **(2) `PointOnlyLookahead` zero-initialization**, and indirectly lowers (5) by reducing physical segment growth rate.

- **Idealized target for 1 KiB point puts (`k = 3` tickets/page)**: up to **~3×** reduction in WAL `DATA` bytes and `PointOnlyLookahead` zero-init bytes (`~8 KiB/op → ~2.7 KiB/op` for those two contributors alone; total device `bytes_per_op` will also reflect `FRONTIER`, SST, and ext4 journal overhead and must be measured in M5).
- **Physical frames vs DATA SQEs**: packing `k` tickets into 1 page reduces physical `DATA` frames and `writev` iovecs by up to `k×`, but does **not** guarantee a `3×` reduction in `DATA` SQEs because `writev=16` already coalesces consecutive frames into fewer SQEs. Actual SQE impact will be measured in M5.
- **Small point puts (64–256 B values)**: higher packing density (`k = 10–30+` tickets/page).
- **Solo puts (`C1`, `k = 1`)** and **multi-fragment batches (`Batch64`)**: unchanged `kind = 1` wire format with zero extra framing overhead or waiting.

## 2. Wire Format Specification & Compatibility

### Unchanged Invariants

This RFC leaves the following V8 guarantees **100% unchanged**:

- `WAL_FORMAT_VERSION_V8 = 8` (no new segment format version required)
- `WAL_V8_FRAME_LEN = 4096` (all frames remain 4 KiB aligned for `O_DIRECT`)
- Common 64-byte frame header (`TKVW8FR1`, version `1`, `physical_header_digest`, `frame_offset`, `body_len`, `frame_crc`). `frame_crc` (`codec.rs:931`) **excludes the CRC field itself (bytes `60..64`)** and hashes **`frame[..60]` followed by `frame[64..4096]`** (including zero tail padding).
- `WalV8LogicalBatchHeader` (48 B) and canonical entry stream encoding
- `WalV8Frontier` (`kind = 2`) layout and ordered chain verification
- RFC 026 composable BLAKE3 prefix digest (`kv-engine/src/wal/v8/digest.rs:232`):

  ```text
  P_{t+1} = advance_prefix(P_t, ticket, logical_batch_len, batch_digest)
  ```

  where `batch_digest` commits to `WalV8LogicalBatchHeader` (including `commit_ts` and `recorded_at`) and `entry_digest`.

### Required Segment Header Feature Flag (Fail-Closed Compatibility)

Introducing `kind = 3` (`PackedData`) alone is **not** fail-closed on older binaries:

- `recovery.rs:545–548` stops prefix scanning upon encountering a frame decode error (`"unknown v8 WAL frame kind 3"`).
- `recovery.rs:791–810` then allows recovery to select an earlier valid `FRONTIER` candidate and rebuild the Active WAL.
- If ACKed `PackedData` writes are not yet covered by a Manifest Hard Anchor, an older binary could silently roll back past them and lose acknowledged data.

To guarantee fail-closed behavior **before** any recovery scan or file modification, this RFC adds a required feature flag in the V8 Segment Header (`bytes 6..8`, `flags: u16`):

```rust
pub(crate) const WAL_V8_HEADER_FLAG_PACKED_DATA: u16 = 0x0001;
```

- Existing `codec.rs:90–93` **already rejects any nonzero header flags** (`"unknown v8 WAL flags"`). Any older binary opening a segment with `WAL_V8_HEADER_FLAG_PACKED_DATA` fails closed immediately during header validation.
- **Immutability**: header flags are fixed when a new V8 segment is created and must **never** be mutated in place on an existing segment.
- **Propagation across Manifest, Seal, and V5 Projection**: adding `WAL_V8_HEADER_FLAG_PACKED_DATA` changes the raw V8 header bytes, which changes `physical_header_digest()`, `initial_prefix_digest()`, and the generation-zero `FRONTIER`. Therefore:
  - Feature flags **must** be persisted in both `ActiveBoundary` (`pitr/manifest.rs:1276–1291`, used to reconstruct successor headers and verify `initial_prefix_digest()`) and the `V8Seal` header. Legacy records without a flags field decode as `0`.
  - `WalV8Header::decode` (`codec.rs:110–118`) **must** clear V8-specific feature flags in its temporary V5 projection buffer before calling `decode_v5_file_header(&v5_projection)`, so V5 common-field validation does not reject V8 flags.
- **Rollout & downgrade semantics**:
  - Existing V8 segments (`flags == 0`) contain only `kind = 1` and `kind = 2` and recover identically.
  - Setting `TOYKV_WAL_V8_PAGE_PACKING=0` only stops creating **new** segments with `WAL_V8_HEADER_FLAG_PACKED_DATA`; it does **not** make a database that already contains a `PACKED_DATA`-flagged segment safe to downgrade to an older binary.

### New Frame Kind (`WAL_V8_FRAME_KIND_PACKED_DATA = 3`)

Add one frame kind constant in `kv-engine/src/wal/v8/codec.rs`:

```rust
const WAL_V8_FRAME_KIND_DATA: u16 = 1;
const WAL_V8_FRAME_KIND_FRONTIER: u16 = 2;
const WAL_V8_FRAME_KIND_PACKED_DATA: u16 = 3;

pub(crate) enum WalV8FrameKind {
    Data,
    Frontier,
    PackedData,
}
```

### Coexistence Rules

Within a `WAL_V8_HEADER_FLAG_PACKED_DATA`-flagged segment, `kind = 1` (`Data`) and `kind = 3` (`PackedData`) coexist freely:

| Case | Frame Kind | Rationale |
| --- | --- | --- |
| Solo single-frame batch (`k = 1`, e.g. `C1`) | `kind = 1` (`Data`) | Zero extra overhead; identical to today |
| `k >= 2` contiguous complete single-frame batches fitting in `4,032 B` | `kind = 3` (`PackedData`) | Eliminates per-ticket zero padding |
| Multi-fragment batch (`Batch64`) or record exceeding `WAL_V8_PACKED_MAX_RECORD_BYTES` | `kind = 1` (`Data`) | Preserves full `Batch64` throughput (`1.28M KV/s`, `1.12 KiB/op`) |

Segments **without** `WAL_V8_HEADER_FLAG_PACKED_DATA` forbid `kind = 3` (`PackedData`) during both encoding and recovery.

### Exact `PackedData` Body Layout (`body_len <= 4,032 B`)

To support true **O(1)** slicing of any record without prefix summation over preceding lengths, `PackedData` uses a `u16` offset directory relative to the start of the frame body:

```text
Offset       Size (B)            Field
-----------  ------------------  ---------------------------------------------------------
0            8                   first_segment_ticket: u64 (big-endian)
8            2                   record_count: u16 (2..=WAL_V8_PACKED_MAX_RECORDS_PER_FRAME)
10           2                   reserved: u16 (must be 0)
12           4                   total_payload_bytes: u32 (records byte length)
16           2 * (record_count+1) record_offsets: [u16; record_count + 1] (big-endian)
                                   offsets relative to frame body start (0..=4032)
16+2*(k+1)   total_payload_bytes records[0..record_count], where record i occupies:
                                   body[record_offsets[i]..record_offsets[i + 1]]
                                   each a complete [48 B WalV8LogicalBatchHeader | entries]
                                   for strictly contiguous ticket (first_segment_ticket + i)
body_len     padding             zero bytes through frame byte 4,096 (covered by frame_crc)
```

Constants:

```rust
pub(crate) const WAL_V8_PACKED_HEADER_LEN: usize = 16;
pub(crate) const WAL_V8_PACKED_MAX_RECORDS_PER_FRAME: usize = 64;
pub(crate) const WAL_V8_PACKED_MIN_RECORDS_PER_FRAME: usize = 2;
pub(crate) const WAL_V8_PACKED_OFFSET_ENTRY_LEN: usize = 2; // u16
pub(crate) const WAL_V8_PACKED_MAX_RECORD_BYTES: usize = {
    let packed_two_record_cap = WAL_V8_FRAME_BODY_CAPACITY
        - WAL_V8_PACKED_HEADER_LEN
        - WAL_V8_PACKED_OFFSET_ENTRY_LEN * (WAL_V8_PACKED_MIN_RECORDS_PER_FRAME + 1);
    if packed_two_record_cap < WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY {
        packed_two_record_cap
    } else {
        WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY // 4,008 B: guarantees k=1 fallback to kind=1
    }
};
```

**Capacity verification (3 × 1 KiB point puts)**:

```text
16 B (packed header) + (3 + 1) * 2 B (u16 offset directory) + 3 * 1,110 B (records)
= 16 + 8 + 3,330
= 3,354 B <= 4,032 B   (678 B headroom)
```

**Structural validation rules**:

1. Segment header must carry `WAL_V8_HEADER_FLAG_PACKED_DATA`.
2. `record_count` must be in `2..=WAL_V8_PACKED_MAX_RECORDS_PER_FRAME`.
3. `reserved` must be `0`.
4. `dir_end = 16 + 2 * (record_count + 1)` must equal `record_offsets[0]`.
5. `record_offsets` must be strictly increasing, with `record_offsets[record_count] == body_len <= WAL_V8_FRAME_BODY_CAPACITY`.
6. `record_offsets[record_count] - record_offsets[0] == total_payload_bytes`.
7. For every `i` in `0..record_count`, `record_len = record_offsets[i + 1] - record_offsets[i]` must be `>= WAL_V8_LOGICAL_BATCH_HEADER_LEN + 1`.
8. For every `i` in `0..record_count`, `WalV8LogicalBatchHeader::decode` must validate `segment_ticket == first_segment_ticket + i`, `batch_bytes == record_len`, entry-stream CRC, and header CRC.
9. All remaining frame bytes `[64 + body_len .. 4096]` must be zero and covered by `frame_crc`.
10. `PackedData` frames are forbidden at generation-zero slot `offset = 4096` (reserved for generation-zero `FRONTIER`).

## 3. Three-Cursor Deferred Physical Allocator & Indivisible Persistence Unit

### Why Worker-Side Deferred-Offset Packing (Not Admission-Time Packing)

| Approach | Low Concurrency (`C1`) | High Concurrency (`C128`/`C512`) | Ordering & Recovery |
| --- | --- | --- | --- |
| **Admission-time packing** | Must either wait on a timer (adds latency) or flush solo immediately (misses packing) | Forces serialization/copying inside `write_lock`, reintroducing the sequencer bottleneck | Simple fixed offsets, high contention |
| **Worker-side deferred-offset packing (selected)** | **Zero wait**: if only `k = 1` ticket is ready, emit `kind = 1` immediately | Naturally packs contiguous ready tickets arriving during prior I/O | Preserves parallel encoding, ordered BLAKE3 folding, and `ticket_prefix` submission |

### Three Separated Cursors & Single Physical Allocator

Today, `parallel.rs:5696` assigns each ticket's physical DATA offset during admission, and `FRONTIER` reservation (`parallel.rs:3789–3807`) shares `alloc.next_data_offset` and sets `preceding_ticket_end: alloc.next_ticket` under the implicit invariant that every admitted ticket already has a fixed physical offset.

With deferred offset assignment, that invariant no longer holds. This RFC explicitly separates **three monotonic cursors**:

| Cursor | Meaning | Owner |
| --- | --- | --- |
| `admitted_ticket_end` | Tickets that have completed logical admission (`commit_ts`, `recorded_at`, `segment_ticket`) and hold worst-case reservations | Coordinator (`alloc`) |
| `placed_ticket_end` | Tickets that have been assigned physical `DATA` offsets (`kind = 1` or `kind = 3`) in the single physical allocator | Single Physical Allocator (Worker / Coordinator) |
| `durable_ticket_end` | Tickets covered by a durable `FRONTIER` + `fsync` | Coordinator / `WorkerLocalDurabilityState` |

Ordering invariant:

```text
0 <= durable_ticket_end <= placed_ticket_end <= admitted_ticket_end
```

**Single Physical Allocator invariant**:

- Both `DATA` (`kind = 1`, `kind = 3`) and `FRONTIER` (`kind = 2`) frames **must** obtain physical offsets from the **same** physical allocator (`next_physical_offset`).
- `WalV8FrontierReservation.preceding_ticket_end` and `reserved_frontier_floor` (`parallel.rs:3789–3807`) **must** be derived from **`placed_ticket_end`**, never `admitted_ticket_end`. Only tickets `< placed_ticket_end` occupy physical offsets strictly below the newly reserved `FRONTIER` frame; deriving the floor from `admitted_ticket_end` could produce physical holes, invalid frontier floors, or durability stalls.
- All tickets in `[placed_ticket_end .. admitted_ticket_end)` are still unplaced in producer encoding or the reorder buffer and will be placed **after** the reserved `FRONTIER` frame.

### Packed Page = Indivisible Persistence Unit

A `PackedData` frame containing tickets `[T .. T+k)` is an **indivisible unit** across placement, I/O, durability, recovery, and failure handling:

1. **Atomic completion**: when the single `DATA` CQE for a `PackedData` frame succeeds, all `k` tickets `[T .. T+k)` are marked complete together in `WorkerLocalDurabilityState`.
2. **No interior durability boundary**: neither `FRONTIER.ticket_end` nor any Manifest Hard Anchor may fall strictly inside `[T + 1 .. T + k - 1]`. This aligns with `validate_frontier_prefix()`, which forbids a physical boundary from splitting a subsequent ticket.
3. **Atomic recovery commit**: `verify_prefix()` must validate the entire `PackedData` frame (frame CRC, directory, and all `k` logical headers/entry CRCs/monotonicity checks) before committing any of its `k` `PrefixCheckpoint`s or advancing `expected_ticket`.
4. **Atomic failure/poison**: any frame CRC error, short write, or `DATA` CQE failure on a `PackedData` frame poisons/fails **all `k`** tickets covered by that frame.

### Producer & Worker Pipeline

**Producer path (parallel, outside `write_lock`)**:

1. Credit & permit acquisition: unchanged (`AsyncResourceCredit` + `P = 4` preparation permit).
2. Inside `write_lock`: assign strictly monotonic `commit_ts`, `recorded_at`, `segment_ticket = T`, and acquire worst-case 7-class reservations (Section 4). Do **not** bind `first_data_offset`.
3. Outside `write_lock` (parallel on Tokio task):
   - **Packable small batch** (`logical_batch_bytes <= WAL_V8_PACKED_MAX_RECORD_BYTES`): encode `[48 B WalV8LogicalBatchHeader | canonical entry_stream]` into a compact pooled buffer while computing `entry_stream_crc` and BLAKE3 `batch_digest` in one pass.
   - **Multi-fragment batch (`Batch64`)**: encode payload frames in parallel into 4 KiB `DirectBuf`s as today, and precompute per-frame `payload_crc = crc32(frame[64..4096])` so the worker can stamp `frame_offset` and combine `crc32(frame[..60]).combine(payload_crc)` via `crc32fast::Hasher::combine`, preserving the exact `frame_crc` exclusion of bytes `60..64` (`codec.rs:931`). *(No latency figure is assumed here; **M3** must include a microbenchmark comparing `crc32fast::combine` vs full-frame CRC on multi-fragment batches.)*

**Worker path (`io_uring` worker, single-threaded)**:

1. **Dynamic bounded reorder buffer**:
   - Capacity is derived from the **effective `max_inflight_tickets` (`W`)** of the writer (not hardcoded to `512`), indexed by `ticket % capacity` with zero steady-state heap growth.
2. **Greedy contiguous-ticket packing**:
   - Starting at `placed_ticket_end`, scan consecutive ready slots:
     - If the slot holds a packable record: greedily accumulate consecutive packable tickets `[T .. T+k)` while `k <= WAL_V8_PACKED_MAX_RECORDS_PER_FRAME` and `16 + 2 * (k + 1) + sum(record_lens) <= 4,032`.
       - If **`k == 1`**: emit a standard `kind = 1` (`Data`) frame immediately (**zero-wait `C1` guarantee** — never wait or arm a timer to fill a page).
       - If **`k >= 2`**: assemble a `kind = 3` (`PackedData`) frame in a pooled 4 KiB `DirectBuf`, allocate `next_physical_offset` from the single physical allocator, advance `placed_ticket_end += k` and `next_physical_offset += 4096`, and stage for `io_uring` submission (`writev=16` continues to coalesce consecutive frames).
     - If the slot holds a multi-fragment batch: allocate `fragment_count * 4,096 B` from the single physical allocator, stamp `frame_offset` + `crc32fast::combine` on each frame header, advance `placed_ticket_end += 1` and `next_physical_offset += fragment_count * 4096`, and stage for submission.
3. **Extent preparation (`PointOnlyLookahead`)**:
   - The worker coordinates with `WalV8ExtentPreallocator` using the exact `next_physical_offset` before SQE submission.

## 4. PITR Seal Index Refactoring & 7-Class Resource Quota Model

### PITR Seal Index, Archive, and Restore Refactoring

Multiple tickets sharing one 4 KiB `first_data_offset` break existing assumptions across `kv-engine/src/pitr/seal.rs`, `pitr/archive.rs`, and `pitr/restore.rs`:

1. `v8_max_entry_count()` assumes at most **1 ticket per 4 KiB `DATA` frame**.
2. `seal.rs:1555` enforces **strictly increasing** `first_data_offset` (`previous < entry.first_data_offset`).
3. `seal.rs:1217` calls `V7Seal::preparation_memory_bytes(sealed_end, ticket_end)`, which caps ticket count to the number of physical `DATA` frames.

Therefore, supporting `PackedData` requires changes across `recovery.rs`, `pitr/manifest.rs`, `pitr/seal.rs`, `pitr/archive.rs`, and `pitr/restore.rs`:

- **Versioned on-disk `V8SealEntry`**:
  - Extend the persisted `V8SealEntry` format with a version bump / feature flag so entries carry `packed_record_index: Option<u16>` (`None` for `kind = 1`, `Some(0..record_count)` for `kind = 3`).
  - Existing V8 seal sidecars decode with `packed_record_index = None` (backward compatible).
- **Updated Seal & Recovery Workspace bounds**:
  - For segments without `WAL_V8_HEADER_FLAG_PACKED_DATA`: keep the existing 1-ticket-per-frame bounds.
  - For segments with `WAL_V8_HEADER_FLAG_PACKED_DATA`: update **all** of the following together:
    - `v8_max_entry_count()` (scaled to `WAL_V8_PACKED_MAX_RECORDS_PER_FRAME` tickets per data frame)
    - `V8Seal::max_encoded_len()`
    - `V8Seal::validation_memory_bytes()`
    - `V8Seal::max_validation_memory_bytes()`
    - `V8Seal` / `V7Seal` preparation-memory calculation (`seal.rs:1217`), Recovery Workspace, and Seal Preparation Quota.
- **Lexicographic offset monotonicity (`seal.rs:1555`)**:
  - Replace strict `previous_offset < entry.first_data_offset` with lexicographic ordering on `(entry.first_data_offset, entry.packed_record_index)`:
    - If `entry.first_data_offset == previous.first_data_offset`, both entries must have `Some(idx)` with `idx == prev_idx + 1` and belong to the same `PackedData` page.
    - If `entry.first_data_offset > previous.first_data_offset`, any previous packed page must be complete and the new entry starts at `None` or `Some(0)`.
- **Archive / Restore / Replay**:
  - Update `pitr/archive.rs` and `pitr/restore.rs` to validate and preserve repeated `first_data_offset` entries with increasing `packed_record_index`.
  - Update `decode_batch_at` (`recovery.rs`) to read the enclosing 4 KiB frame and slice record `idx` directly via the `u16` offset directory in O(1).
- **Minimal acceptance test case**: a segment containing **exactly one `PackedData` frame with two tickets (`ticket 0`, `ticket 1`)**, completing full Seal, Archive, and Restore verification.

### 7-Class Resource Quota Accounting (`resource.rs:188–219`)

Because `resource.rs:188–219` charges **both** `DATA` space and one worst-case `FRONTIER` frame per batch at admission — and **bytes actually written to disk remain charged until segment/source cleanup retires the image** — packing must distinguish **used** vs **unused** credits across all seven independent resource classes (explicitly retaining `recovery_workspace_bytes`):

| # | Resource Class | Charged at Admission | On Packing (`k` tickets → 1 frame) | On `DATA` CQE | On `FRONTIER` Durable / Retire |
| --- | --- | --- | --- | --- | --- |
| 1 | **Ticket Credit (`W`)** | `1` credit per ticket | Unchanged (`k` credits remain held) | Unchanged | All `k` credits released together |
| 2 | **Buffer Memory Quota** (`buffer_memory_bytes`) | Compact encoded buffer (packable) or `fragment_count * 4 KiB` `DirectBuf` (batch) | Temporary pooled 4 KiB `DirectBuf` held for assembled packed frame; compact buffers freed after copy | Packed / batch `DirectBuf` released | — |
| 3 | **`DATA` Physical Space** (`max_file_size` / `logical_wal_bytes`) | Worst-case `1 * 4 KiB` (packable) or `fragment_count * 4 KiB` (batch) | Retain `1` used frame; reclaim `(k - 1) * 4 KiB` unused `DATA` reservation when `k >= 2` | Used `DATA` frame remains accounted on disk | Released only when segment/source cleanup retires the image |
| 4 | **`FRONTIER` Physical Space** (`marker_source_bytes`) | `1 * 4 KiB` worst-case per batch (separate from `DATA`) | Unchanged (governed by `FRONTIER` reservation/cycle, not `DATA` packing) | Unchanged | **Retain** the `1` written `FRONTIER` frame on disk; **release only the unused** `(group_size - 1)` `FRONTIER` credits |
| 5 | **Source Spool Quota** (`source_spool_bytes`) | `round_up(DATA) + marker_source_bytes` (rounded to `source_allocation_unit`) | Reclaim `round_up(DATA)` delta for unused packed `DATA` frames; keep `extent_slack` and `marker_source_bytes` distinct | Unchanged | On-disk `DATA` + `FRONTIER` bytes **stay charged** until image retirement; release unused `FRONTIER` credits and consumed/truncated `extent_slack` |
| 6 | **Seal Index Quota** | `1` entry per ticket (sized against packed-aware `v8_max_entry_count()`) | Unchanged (`k` seal entries remain for `k` tickets) | Unchanged | Released upon segment seal / retirement |
| 7 | **Recovery Workspace Quota** (`recovery_workspace_bytes`) | Independent workspace charge scaled for packed ticket density | Unchanged (`k` tickets still require replay/index workspace) | Unchanged | Released upon segment seal / retirement |

**Concrete example (3 tickets sharing 1 `PackedData` frame, persisted by 1 `FRONTIER`)**:

| Resource | Disposition after Durable Publication |
| --- | --- |
| 3 Ticket Credits | All 3 released |
| 3 `DATA` Space Credits | **Retain 1** (on-disk `PackedData` frame), **release 2** (unused) |
| 3 `FRONTIER` Credits | **Retain 1** (on-disk `FRONTIER` frame), **release 2** (unused by group commit) |
| On-disk `source_spool_bytes` | Continues charging written `DATA` + `FRONTIER` (plus any remaining `extent_slack`) until segment retirement |
| Seal Index | Retain all 3 entries |
| `recovery_workspace_bytes` | Retained independently until segment seal / retirement |

## 5. Risks, Edge Cases & Diagnostics

- **Head-of-line (HoL) reorder delay**: if an earlier ticket `T` (e.g., a slow `Batch` encode) lags behind ready `Point` tickets `T+1, T+2`, the reorder buffer holds `T+1, T+2` until `T` arrives. This matches existing `ticket_prefix` submission ordering and naturally creates packing opportunities when `T` completes.
- **Mixed `Point` + `Batch` workloads (`mixed`)**: packable point tickets before/after a multi-fragment batch pack cleanly among themselves; a multi-fragment batch acts as a packing boundary.
- **Segment rotation**: before rotating and sealing a segment, drain the reorder buffer through `admitted_ticket_end` so no encoded ticket is stranded across segment boundaries.
- **Poison / error unwind**: if any ticket fails encoding or a `DATA` CQE returns an error, poison the coordinator and fail/release every pending ticket in the reorder buffer and all `k` tickets covered by the failed packed frame.
- **Bench-only diagnostics** (`#[cfg(feature = "bench")]`):
  - `packed_frames_count`: number of `kind = 3` frames emitted
  - `packed_tickets_count`: total tickets carried inside `kind = 3` frames
  - `solo_data_frames_count`: number of `k = 1` `kind = 1` frames emitted
  - `pack_utilization_pct`: `total_payload_bytes / (packed_frames * 4032)`
  - `pack_reorder_wait_ns`: time spent waiting in the reorder buffer behind an earlier ticket
  - `pack_saved_data_bytes`: `(packed_tickets - packed_frames) * 4096`
- **Non-goals**:
  - No cross-frame splitting of packed records.
  - No artificial coalescing timers or sleep loops.
  - No changes to V4/V7 WAL formats or `Caller` durability defaults.

## 6. Revised Staged Implementation Roadmap (M0 → M6)

To isolate protocol/allocator correctness from packing performance tuning, **M3** validates the deferred physical allocator with **1 ticket per page** before **M4** enables multi-ticket packing:

- **M0 — Design Revision (this RFC)**:
  - Freeze header feature flag propagation, `u16` offset directory, 3-cursor single physical allocator, packed-page indivisibility invariants, versioned `V8SealEntry` + workspace bounds, and 7-class quota model.
- **M1 — `PackedData` Codec & Segment Header Feature Flag**:
  - Add `WAL_V8_HEADER_FLAG_PACKED_DATA` (`0x0001`), clear V8-specific flags in `WalV8Header::decode`'s V5 projection (`codec.rs:110–118`), persist feature flags in `ActiveBoundary` (`pitr/manifest.rs:1276–1291`) and `V8Seal` header (legacy default `0`).
  - Add `WalV8FrameKind::PackedData` (`kind = 3`) with `u16` offset directory and `WAL_V8_PACKED_MAX_RECORD_BYTES <= 4,008 B` encode/decode/validation in `codec.rs`.
  - Add unit and corruption/fuzz tests verifying older-flag fail-closed rejection and structural boundary checks.
- **M2 — Recovery, Seal, Archive, and Restore**:
  - Extend `recovery.rs` (`verify_prefix` indivisible page commit, `decode_batch_at` O(1) slice via `u16` directory).
  - Add versioned `V8SealEntry`, updated `v8_max_entry_count()`, `V8Seal::max_encoded_len()`, `V8Seal::validation_memory_bytes()`, `V8Seal::max_validation_memory_bytes()`, `V8Seal` / `V7Seal` preparation-memory bounds (`seal.rs:1217`), lexicographic `(first_data_offset, packed_record_index)` validation, and `pitr/archive.rs` + `pitr/restore.rs` support + Seal Index / Recovery Workspace quota updates.
  - Add mixed `kind = 1` + `kind = 3` recovery, fallback, and PITR seal/archive/restore round-trip tests, **including the minimal 1-`PackedData`-frame / 2-ticket case**.
- **M3 — Deferred Physical Allocator + 7-Class Quota Accounting (1 Ticket/Page Only)**:
  - Implement the three cursors (`admitted_ticket_end`, `placed_ticket_end`, `durable_ticket_end`), single physical allocator shared by `DATA` and `FRONTIER`, and 7-class quota accounting (distinguishing used vs unused `DATA`/`FRONTIER` credits and retaining `recovery_workspace_bytes`) while keeping **1 ticket per page**.
  - Run a microbenchmark comparing `crc32fast::Hasher::combine` vs full-frame CRC on multi-fragment batches.
  - Qualify Crash Recovery, Rotation, `SourceSpoolLimit` reclamation, and Quota Pressure tests before enabling packing.
- **M4 — Worker-Side Multi-Ticket Packing (`TOYKV_WAL_V8_PAGE_PACKING=1`)**:
  - Enable `kind = 3` packing in the worker with an effective-`W`-sized reorder buffer, greedy contiguous-ticket packing (`k = 1` zero-wait solo fast path), indivisible CQE/poison/rotation drain, failpoint tests (`failpoint_*`), and bench-only diagnostics.
- **M5 — GCP Z3 Single-SSD Unprofiled A/B Qualification**:
  - Run Release (`--release --no-default-features`) A/B (`packing=0` vs `packing=1`) across `C1`, `C8`, `C16`, `C128`, `C256`, `C512`, `Batch64`, `Mixed`, `Rotation C256`, plus small-value (`128 B` / `256 B`) point puts.
  - Measure device write amplification decomposed across `DATA`, zero-init, `FRONTIER`, SST, and ext4 journal, plus actual `DATA` SQEs under `writev=16`.
  - **Acceptance gates**: `C1` no throughput/latency regression; `Batch64` within `±2%` and `~1,146 B/op`; `C128`/`C512` significant `bytes_per_op` reduction with meaningful TPS gain and flat or lower `CPU/put`.
- **M6 — Production Default Promotion**:
  - Promote `page_packing` to default for new eligible `NativeAsync` V8 segments, keeping `TOYKV_WAL_V8_PAGE_PACKING=0` to stop emitting new `PACKED_DATA`-flagged segments (while documenting that databases already containing `PACKED_DATA` segments cannot downgrade to older binaries).
