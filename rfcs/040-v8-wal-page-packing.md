# RFC 040 — V8 4 KiB WAL Page Packing

Status: Proposed (M0 Design)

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

Because `PointOnlyLookahead` also zero-initializes each allocated extent (`+4,096 B` before the O_DIRECT DATA write), every 1 KiB point put drives **~8.3 KiB** of device writes on `c128_point` / `c512_point` — more than **7×** `batch64`'s `1.12 KiB/op`.

### Expected Impact

Packing multiple contiguous tickets into a single 4,096-byte page cuts both DATA writes **and** `PointOnlyLookahead` zero-initialization writes proportionally to the packing factor `k`:

- **1 KiB point puts (`k = 3`)**: `~8.3 KiB/op → ~2.8–3.0 KiB/op` (**~3×** lower write amplification), **3×** fewer DATA SQEs and `writev` iovecs, and **~3×** fewer segment rotations.
- **Small point puts (64–256 B values)**: `k = 10–30+` tickets/page, cutting write amplification by an order of magnitude.
- **Solo puts (`C1`, `k = 1`)** and **multi-fragment batches (`Batch64`)**: unchanged `kind = 1` wire format with zero extra framing overhead or waiting.

## 2. Wire Format Specification (`WAL_V8_FRAME_KIND_PACKED_DATA = 3`)

### Unchanged Invariants

This RFC intentionally leaves the following V8 guarantees **100% unchanged**:

- `WAL_FORMAT_VERSION_V8 = 8` (no new segment format version required)
- `WAL_V8_FRAME_LEN = 4096` (all frames remain 4 KiB aligned for `O_DIRECT`)
- Common 64-byte frame header (`TKVW8FR1`, version `1`, `physical_header_digest`, `frame_offset`, `body_len`, `frame_crc` over all 4,096 bytes)
- `WalV8LogicalBatchHeader` (48 B) and canonical entry stream encoding
- `WalV8Frontier` (`kind = 2`) layout and ordered chain verification
- RFC 026 composable BLAKE3 prefix digest:
  `P_{t+1} = LINK(P_t, B_t, t, commit_ts_t)`

### New Frame Kind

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

`kind = 1` (`Data`) and `kind = 3` (`PackedData`) coexist freely within the same V8 segment:

| Case | Frame Kind | Rationale |
| --- | --- | --- |
| Solo single-frame batch (`k = 1`, e.g. `C1`) | `kind = 1` (`Data`) | Zero extra overhead; identical to today |
| `k >= 2` contiguous complete single-frame batches fitting in `4,032 B` | `kind = 3` (`PackedData`) | Eliminates per-ticket zero padding |
| Multi-fragment batch (`Batch64`) or record exceeding `WAL_V8_PACKED_MAX_RECORD_BYTES` | `kind = 1` (`Data`) | Preserves full `Batch64` throughput (`1.28M KV/s`, `1.12 KiB/op`) |

### Backward & Forward Compatibility

- Existing V8 segments containing only `kind = 1` and `kind = 2` recover identically without migration.
- Older binaries fail closed upon encountering `kind = 3` (`"unknown v8 WAL frame kind 3"`).
- Initial rollout is gated behind `TOYKV_WAL_V8_PAGE_PACKING=0|1` (default `0` until Z3 A/B qualification passes).

### Exact `PackedData` Body Layout (`body_len <= 4,032 B`)

```text
Offset  Size (B)           Field
------  -----------------  ------------------------------------------------------
0       8                  first_segment_ticket: u64 (big-endian)
8       2                  record_count: u16 (2..=MAX_PACKED_RECORDS_PER_FRAME, e.g. 64)
10      2                  reserved: u16 (must be 0)
12      4                  total_payload_bytes: u32 (sum of record_lens[])
16      4 * record_count   record_lens: [u32; record_count] (big-endian)
16+4k   total_payload      records[0..record_count], each a complete:
                             [48 B WalV8LogicalBatchHeader | canonical entry_stream]
                           for strictly contiguous ticket (first_segment_ticket + i)
..      padding            zero bytes through frame byte 4,096 (covered by frame_crc)
```

Constants:

```rust
pub(crate) const WAL_V8_PACKED_HEADER_LEN: usize = 16;
pub(crate) const WAL_V8_PACKED_MAX_RECORDS_PER_FRAME: usize = 64;
pub(crate) const WAL_V8_PACKED_MIN_RECORDS_PER_FRAME: usize = 2;
pub(crate) const WAL_V8_PACKED_MAX_RECORD_BYTES: usize =
    WAL_V8_FRAME_BODY_CAPACITY - WAL_V8_PACKED_HEADER_LEN - 4 * WAL_V8_PACKED_MIN_RECORDS_PER_FRAME;
```

**Capacity verification (3 × 1 KiB point puts)**:

```text
16 B (packed header) + 3 * 4 B (record_lens directory) + 3 * 1,110 B (records)
= 16 + 12 + 3,330
= 3,358 B <= 4,032 B   (674 B headroom)
```

**Structural validation rules**:

1. `record_count` must be in `2..=WAL_V8_PACKED_MAX_RECORDS_PER_FRAME`.
2. `reserved` must be `0`.
3. `WAL_V8_PACKED_HEADER_LEN + 4 * record_count + total_payload_bytes == body_len <= WAL_V8_FRAME_BODY_CAPACITY`.
4. Each `record_lens[i]` must be `>= WAL_V8_LOGICAL_BATCH_HEADER_LEN + 1` (minimum valid logical batch).
5. `sum(record_lens) == total_payload_bytes` (checked arithmetic).
6. For each record `i` in `0..record_count`, `WalV8LogicalBatchHeader::decode` must validate `segment_ticket == first_segment_ticket + i`, `batch_bytes == record_lens[i]`, entry-stream CRC, and header CRC.
7. All remaining frame bytes `[64 + body_len .. 4096]` must be zero and covered by `frame_crc`.
8. `PackedData` frames are forbidden at generation-zero slot `offset = 4096` (reserved for generation-zero `FRONTIER`).

## 3. Architecture & Pipeline Design (Worker-Side Contiguous-Ticket Packing)

### Why Worker-Side Deferred-Offset Packing (Not Admission-Time Packing)

| Approach | Low Concurrency (`C1`) | High Concurrency (`C128`/`C512`) | Ordering & Recovery |
| --- | --- | --- | --- |
| **Admission-time packing** | Must either wait on a timer (adds latency) or flush solo immediately (misses packing) | Forces serialization/copying inside `write_lock`, reintroducing the sequencer bottleneck | Simple fixed offsets, high contention |
| **Worker-side deferred-offset packing (selected)** | **Zero wait**: if only `k = 1` ticket is ready, emit `kind = 1` immediately | Naturally packs all contiguous ready tickets arriving during prior I/O (`k = 3+`) | Preserves parallel encoding, ordered BLAKE3 folding, and `ticket_prefix` submission |

### Producer Path (Parallel, Outside `write_lock`)

1. **Credit & permit acquisition**: unchanged (`AsyncResourceCredit` + `P=4` preparation permit).
2. **Inside `write_lock` (admission)**:
   - Assign strictly monotonic `commit_ts`, `recorded_at`, and `segment_ticket = T`.
   - Reserve **worst-case** physical spool and segment-limit quota:
     - Packable single-frame batch: reserve `1 * 4,096 B` (`4 KiB`).
     - Multi-fragment batch (`Batch64`): reserve `fragment_count * 4,096 B`.
   - **Deferred physical offset**: for page-packing-enabled writers, admission does **not** bind `first_data_offset` (`first_data_offset` is assigned by the worker immediately before SQE submission).
3. **Outside `write_lock` (parallel on Tokio task)**:
   - **Packable small batch** (`logical_batch_bytes <= WAL_V8_PACKED_MAX_RECORD_BYTES`): encode `[48 B WalV8LogicalBatchHeader | canonical entry_stream]` into a compact pooled buffer (instead of allocating a 4 KiB `DirectBuf`), computing `entry_stream_crc` and BLAKE3 `batch_digest` in one pass.
   - **Multi-fragment batch (`Batch64`)**: encode payload frames in parallel into 4 KiB `DirectBuf`s as today, and precompute per-frame `payload_crc = crc32(frame[64..4096])` on the producer thread. When the worker later assigns `frame_offset`, it stamps the 64-byte header and computes `header_crc.combine(payload_crc)` in **O(1)** (`~15 ns`) via `crc32fast::Hasher::combine`, avoiding any payload reread on the worker thread.

### Worker Path (`io_uring` Worker, Single-Threaded)

1. **Bounded ticket-indexed reorder buffer**:
   - Fixed capacity `W = 512` (matches `DEFAULT_NATIVE_ASYNC_INFLIGHT_TICKETS`), O(1) slot indexing by `ticket % capacity`, zero heap growth.
   - Producers push encoded tickets `[T]` to the worker; out-of-order arrivals park in their ticket slot until `next_pack_ticket` catches up.
2. **Greedy contiguous-ticket packing**:
   - Starting at `next_pack_ticket`, scan consecutive ready slots:
     - If the slot holds a **packable** record: greedily accumulate consecutive packable tickets `[T .. T+k)` as long as `k <= WAL_V8_PACKED_MAX_RECORDS_PER_FRAME` and `16 + 4*k + sum(record_lens) <= 4,032`.
       - If **`k == 1`**: emit a standard `kind = 1` (`Data`) frame immediately (**zero-wait `C1` guarantee** — never wait or arm a timer to fill a page).
       - If **`k >= 2`**: assemble a `kind = 3` (`PackedData`) frame into a pooled 4 KiB `DirectBuf`, stamp `next_physical_offset`, compute `frame_crc`, advance `next_physical_offset += 4096`, and stage for `io_uring` submission (`writev=16` continues to coalesce consecutive packed/unpacked frames).
     - If the slot holds a **multi-fragment** batch: assign contiguous `fragment_count * 4,096 B` starting at `next_physical_offset`, stamp `frame_offset` + O(1) `crc32fast::combine` on each frame header, advance `next_physical_offset += fragment_count * 4096`, and submit.
3. **Extent preparation (`PointOnlyLookahead`)**:
   - The worker knows the exact `next_physical_offset` before SQE submission and coordinates with `WalV8ExtentPreallocator`.
   - Because physical offset advances ~3× slower for 1 KiB point writes, `PointOnlyLookahead` prepares and zero-initializes ~3× fewer extents per logical write.
4. **Quota & segment-limit reclamation**:
   - Worst-case 1-frame reservation at admission guarantees `max_file_size` and `source_spool_bytes` can never be exceeded even if every ticket emits solo.
   - When `k >= 2` tickets pack into 1 frame, `(k - 1) * 4,096 B` of reserved file-size and source-spool budget is reclaimed upon packing/retirement, extending segment lifetime by **~3×** on point-heavy workloads.
5. **Durability (`WorkerLocalDurabilityState`)**:
   - One DATA SQE/CQE represents the entire range `[T .. T+k)`.
   - On CQE completion, mark all `k` tickets complete in `WorkerLocalDurabilityState`, fold BLAKE3 `P_t` across `T .. T+k` in order, emit `FRONTIER` + `fsync` (`drain_cap=Some(0)`), and publish `durable_ticket_end` to wake all `k` waiting futures.

## 4. Crash Recovery, Seal, Archive, and PITR

- **`WalV8FrontierDiscovery` (`kv-engine/src/wal/v8/recovery.rs`)**: **unchanged**. Still scans 4 KiB aligned slots for `kind = 2` (`FRONTIER`) headers.
- **`verify_prefix` (`recovery.rs`)**: add a `WalV8FrameKind::PackedData` branch:
  1. Decode and validate the 16-byte packed header and `[u32; record_count]` directory.
  2. Verify `first_segment_ticket == expected_ticket`.
  3. Slice each record `i` in `0..record_count`, decode and validate `WalV8LogicalBatchHeader` with `segment_ticket == expected_ticket + i`, validate entry-stream CRC, enforce `commit_ts` / `recorded_at` monotonicity, append a `PrefixCheckpoint` / `WalV8SealTicket` per ticket, and fold the RFC 026 BLAKE3 prefix digest `P_t`.
  4. Advance `cursor += 4096` and `expected_ticket += record_count`.
- **`WalV8SealTicket` & `decode_batch_at` (`recovery.rs`, `pitr/seal.rs`, `pitr/archive.rs`)**:
  - Extend `WalV8SealTicket` with `packed_record_index: Option<u16>`.
  - Keep `first_data_offset` / `data_end` pointing to the enclosing 4 KiB frame (`[offset, offset + 4096)`).
  - When `packed_record_index == Some(idx)`, `decode_batch_at` reads the single 4 KiB frame, validates the packed header and directory, and slices record `idx` in **O(1)** without materializing the full segment.
- **Torn-write & fail-closed guarantees**:
  - Each `PackedData` frame is a single 4 KiB `O_DIRECT` write protected by `frame_crc` and covered by a subsequent `FRONTIER` + `fsync`.
  - Any torn write, header mismatch, length-directory error, or non-contiguous ticket rejects the candidate and falls back to the prior valid `FRONTIER` on Active recovery; sealed and archive objects remain strictly fail-closed.

## 5. Risks, Edge Cases & Diagnostics

- **Head-of-line (HoL) reorder delay**: if an earlier ticket `T` (for example, a slow `Batch` encode) lags behind ready `Point` tickets `T+1, T+2`, the reorder buffer holds `T+1, T+2` until `T` arrives. This matches existing `ticket_prefix` submission ordering and naturally creates packing opportunities when `T` completes.
- **Mixed `Point` + `Batch` workloads (`mixed`)**: packable point tickets before/after a multi-fragment batch pack cleanly among themselves; a multi-fragment batch simply acts as a packing boundary.
- **Segment rotation**: before rotating and sealing a segment, drain the reorder buffer through the final admitted ticket so no encoded ticket is stranded across segment boundaries.
- **Poison / error unwind**: if any ticket fails encoding or a DATA CQE returns an error, poison the coordinator and fail/release every pending ticket in the reorder buffer and every ticket covered by the failed packed frame.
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

## 6. Staged Implementation & Qualification Plan

- **P0 — Codec & Recovery**:
  - Add `WalV8FrameKind::PackedData` (`kind = 3`) encode/decode and structural validation in `codec.rs`.
  - Extend `recovery.rs` (`verify_prefix`, `WalV8SealTicket`, `decode_batch_at`) and verify `pitr/seal.rs` / `pitr/archive.rs` compatibility.
  - Add unit, corruption/fuzz, and PITR seal/archive/restore round-trip tests (including mixed `kind = 1` + `kind = 3` segments).
- **P1 — Worker Packing & Deferred Offset Pipeline**:
  - Implement opt-in `TOYKV_WAL_V8_PAGE_PACKING=1` (default `0`) under eligible `NativeAsync` V8 Parallel WALs.
  - Add deferred physical offset assignment, bounded ticket-indexed reorder buffer (`W=512`), O(1) `crc32fast::combine` for multi-fragment batches, worst-case quota reservation with reclaim-on-pack, and bench-only diagnostics.
  - Add crash-recovery, rotation, poison/unwind, and failpoint tests (`failpoint_*`).
- **P2 — Z3 Single-SSD A/B Qualification**:
  - Run unprofiled Release (`--release --no-default-features`) A/B (`packing=0` vs `packing=1`) across `C1`, `C8`, `C16`, `C128`, `C256`, `C512`, `Batch64`, `Mixed`, `Rotation C256`, plus small-value (`128 B` / `256 B`) point puts.
  - **Acceptance gates**:
    - `C1`: no throughput/latency regression (verifies zero-wait `k = 1` path).
    - `Batch64`: TPS within `±2%` and `bytes_per_op` remains `~1,146 B/op`.
    - `C128` / `C512`: device `bytes_per_op` reduced **≥ 2.0×** (target `~2.8–3.2 KiB/op` for 1 KiB puts) with meaningful TPS gain and flat or lower `CPU/put`.
- **P3 — Default Promotion**:
  - Promote `page_packing` to default on eligible `NativeAsync` V8 Parallel WALs while retaining `TOYKV_WAL_V8_PAGE_PACKING=0` as an explicit rollback control.
