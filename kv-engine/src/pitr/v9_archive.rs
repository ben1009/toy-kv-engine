//! V9 single-pass streaming archive verifier, canonical `.v9idx` index codec,
//! bounded parallel staging, and streaming-archive telemetry.
//!
//! All foreground WAL hot paths remain untouched: this module runs solely on
//! frozen V9 WAL files inside the decoupled background archive worker pool.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use parking_lot::{Condvar, Mutex};
use sha2::{Digest, Sha256};

use crate::pitr::api::PitrArchiveTelemetry;
use crate::pitr::catalog::{ArchiveSegmentMetadata, SegmentKey};
use crate::pitr::manifest::LogicalFrozenBoundary;
use crate::pitr::seal::{V8_ENTRY_BYTES, V8Seal, V8SealEntry};
use crate::pitr::{
    ArchiveChainAnchor, ArchiveEpochId, LIVE_WAL_V5_LIMITS, RecordedAt, SegmentAnchor,
    SegmentAnchorV9, SegmentId, TimelineId, WalV5Limits, validate_wal_entry_stream,
};
use crate::wal::format::WAL_FORMAT_VERSION_V9;
use crate::wal::v8::codec::{
    WAL_V8_LOGICAL_BATCH_HEADER_LEN, WalV8DataFragmentHeader, WalV8FrameKind, WalV8Frontier,
    WalV8LogicalBatchHeader, WalV8PackedDataHeader, decode_frame_structural_ref,
    encode_generation_zero_frontier, frame_record_digest, validate_wal_v8_lane_identity,
};
use crate::wal::v8::digest::{self, WalV8Digest};
use crate::wal::v9::{
    LogicalSegmentAnchor, WAL_V9_FRAME_LEN, WAL_V9_HEADER_KNOWN_FLAGS, WAL_V9_HEADER_LEN,
    WalV9Header,
};

pub(crate) const V9_INDEX_MAGIC: &[u8; 8] = b"P9IDX001";
pub(crate) const V9_INDEX_VERSION: u16 = 1;
pub(crate) const V9_INDEX_HEADER_BYTES: usize = 384;
pub(crate) const V9_DEFAULT_ARCHIVE_MAX_CONCURRENCY: usize = 4;
pub(crate) const V9_MAX_ARCHIVE_CONCURRENCY: usize = 16;
pub(crate) const V9_DEFAULT_ARCHIVE_STREAM_BUFFER_BYTES: usize = 1024 * 1024;
pub(crate) const V9_MIN_ARCHIVE_STREAM_BUFFER_BYTES: usize = 64 * 1024;
pub(crate) const V9_MAX_ARCHIVE_STREAM_BUFFER_BYTES: usize = 8 * 1024 * 1024;

const PARALLEL_CHUNK_MIN_FRAMES: usize = 16;
const TELEMETRY_MAX_SAMPLES: usize = 64;
const TELEMETRY_WINDOW: Duration = Duration::from_secs(10);

/// Error wrapper marking deterministic V9 verification or corruption failures
/// so callers never spin-retry corrupted frozen WALs and can surface
/// `PitrArchiveErrorKind::Corruption`.
#[derive(Debug)]
pub(crate) struct V9ArchiveVerifyError(pub(crate) String);

impl fmt::Display for V9ArchiveVerifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for V9ArchiveVerifyError {}

fn verify_err(msg: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(V9ArchiveVerifyError(msg.into()))
}

/// Error wrapper marking explicitly whitelisted transient repository staging
/// I/O failures (excluding `InvalidData` and `UnexpectedEof`). Only errors
/// wrapped in this type (plus bounded repository `Busy` timeouts) allow the
/// synchronous recovery-point path to reopen commit admission after a durable
/// rollback of `Archiving` obligations to `Frozen`.
#[derive(Debug)]
pub(crate) struct V9ArchiveTransientError(pub(crate) anyhow::Error);

impl fmt::Display for V9ArchiveTransientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for V9ArchiveTransientError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

fn classify_staging_io_error(err: anyhow::Error) -> anyhow::Error {
    let is_transient = err.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io_err| {
                !matches!(
                    io_err.kind(),
                    std::io::ErrorKind::InvalidData | std::io::ErrorKind::UnexpectedEof
                )
            })
    });
    if is_transient {
        anyhow::Error::new(V9ArchiveTransientError(err))
    } else {
        err
    }
}

#[cfg(target_os = "linux")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StagedWalSyncMode {
    CopyTemp,
    ReflinkTemp,
    HardLinkSource,
}

#[cfg(target_os = "linux")]
fn classify_staged_wal_sync_error(mode: StagedWalSyncMode, err: std::io::Error) -> anyhow::Error {
    match mode {
        StagedWalSyncMode::CopyTemp | StagedWalSyncMode::ReflinkTemp => {
            classify_staging_io_error(err.into())
        }
        StagedWalSyncMode::HardLinkSource => err.into(),
    }
}

/// Configuration bounds for the V9 single-pass streaming background archiver.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct V9StreamingArchiveConfig {
    pub(crate) max_concurrency: NonZeroUsize,
    pub(crate) stream_buffer_bytes: NonZeroUsize,
}

impl Default for V9StreamingArchiveConfig {
    fn default() -> Self {
        Self {
            max_concurrency: NonZeroUsize::new(V9_DEFAULT_ARCHIVE_MAX_CONCURRENCY)
                .expect("default concurrency is nonzero"),
            stream_buffer_bytes: NonZeroUsize::new(V9_DEFAULT_ARCHIVE_STREAM_BUFFER_BYTES)
                .expect("default stream buffer is nonzero"),
        }
    }
}

impl V9StreamingArchiveConfig {
    pub(crate) fn validate(self) -> Result<Self> {
        ensure!(
            self.max_concurrency.get() <= V9_MAX_ARCHIVE_CONCURRENCY,
            "V9 archive max_concurrency ({}) exceeds maximum ({V9_MAX_ARCHIVE_CONCURRENCY})",
            self.max_concurrency.get()
        );
        let buf = self.stream_buffer_bytes.get();
        ensure!(
            (V9_MIN_ARCHIVE_STREAM_BUFFER_BYTES..=V9_MAX_ARCHIVE_STREAM_BUFFER_BYTES)
                .contains(&buf)
                && buf.is_multiple_of(WAL_V9_FRAME_LEN),
            "V9 archive stream_buffer_bytes ({buf}) must be frame-aligned and within [{V9_MIN_ARCHIVE_STREAM_BUFFER_BYTES}, {V9_MAX_ARCHIVE_STREAM_BUFFER_BYTES}]"
        );

        Ok(self)
    }

    pub(crate) fn from_environment() -> Result<Self> {
        let mut cfg = Self::default();
        if let Some(raw) = std::env::var_os("TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY") {
            let s = raw.to_string_lossy();
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                let parsed: usize = trimmed.parse().with_context(|| {
                    format!("invalid TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY={trimmed:?}")
                })?;
                cfg.max_concurrency = NonZeroUsize::new(parsed).ok_or_else(|| {
                    anyhow::anyhow!("TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY must be >= 1")
                })?;
            }
        }
        if let Some(raw) = std::env::var_os("TOYKV_PITR_V9_ARCHIVE_STREAM_BUFFER_BYTES") {
            let s = raw.to_string_lossy();
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                let parsed: usize = trimmed.parse().with_context(|| {
                    format!("invalid TOYKV_PITR_V9_ARCHIVE_STREAM_BUFFER_BYTES={trimmed:?}")
                })?;
                cfg.stream_buffer_bytes = NonZeroUsize::new(parsed).ok_or_else(|| {
                    anyhow::anyhow!("TOYKV_PITR_V9_ARCHIVE_STREAM_BUFFER_BYTES must be >= 1")
                })?;
            }
        }

        cfg.validate()
    }
}

/// Canonical `.v9idx` archived full per-ticket index built during the single
/// streaming pass over a frozen V9 WAL segment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct V9ArchiveIndex {
    pub(crate) header: WalV9Header,
    pub(crate) logical_anchor: LogicalSegmentAnchor,
    pub(crate) logical_anchor_digest: [u8; 32],
    pub(crate) wal_digest: [u8; 32],
    pub(crate) entries: Vec<V8SealEntry>,
}

impl V9ArchiveIndex {
    pub(crate) fn validate(&self) -> Result<()> {
        self.header.validate()?;
        self.logical_anchor.validate()?;
        let expected_anchor_digest = self.header.logical_anchor_digest(&self.logical_anchor)?;
        ensure!(
            self.logical_anchor_digest == expected_anchor_digest,
            "v9 index logical anchor digest mismatch"
        );
        ensure!(self.wal_digest != [0; 32], "v9 index wal_digest is empty");
        ensure!(
            u64::try_from(self.entries.len())? == self.logical_anchor.ticket_end,
            "v9 index entry count differs from ticket_end"
        );
        let sealed_end = self.logical_anchor.sealed_end()?;
        let supports_packed = self.header.supports_packed_data();
        let mut prev_commit_ts = 0_u64;
        let mut prev_recorded_at: Option<RecordedAt> = None;
        for (idx, entry) in self.entries.iter().enumerate() {
            ensure!(
                entry.ticket == u64::try_from(idx)?,
                "v9 index ticket sequence is non-contiguous"
            );
            ensure!(
                entry.first_data_offset >= WAL_V9_HEADER_LEN as u64 + WAL_V9_FRAME_LEN as u64
                    && entry.first_data_offset < sealed_end
                    && entry
                        .first_data_offset
                        .is_multiple_of(WAL_V9_FRAME_LEN as u64),
                "v9 index entry data offset is out of bounds or unaligned"
            );
            if entry.packed_record_index.is_some() {
                ensure!(
                    supports_packed,
                    "v9 index packed record index requires PACKED_DATA header flag"
                );
            }
            ensure!(
                entry.commit_ts > prev_commit_ts
                    && prev_recorded_at.is_none_or(|prev| entry.recorded_at >= prev),
                "v9 index commit timestamps or recorded times are out of order"
            );
            prev_commit_ts = entry.commit_ts;
            prev_recorded_at = Some(entry.recorded_at);
        }
        ensure!(
            prev_commit_ts == self.logical_anchor.last_commit_ts,
            "v9 index last commit_ts differs from logical anchor"
        );

        Ok(())
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let body_len = self
            .entries
            .len()
            .checked_mul(V8_ENTRY_BYTES)
            .ok_or_else(|| anyhow::anyhow!("v9 index body length overflows"))?;
        let total_len = V9_INDEX_HEADER_BYTES
            .checked_add(body_len)
            .ok_or_else(|| anyhow::anyhow!("v9 index total length overflows"))?;
        let mut out = vec![0_u8; total_len];
        let mut offset = V9_INDEX_HEADER_BYTES;
        for entry in &self.entries {
            let encoded = V8Seal::encode_v8_seal_entry(entry);
            out[offset..offset + V8_ENTRY_BYTES].copy_from_slice(&encoded);
            offset += V8_ENTRY_BYTES;
        }
        let index_crc = crc32fast::hash(&out[V9_INDEX_HEADER_BYTES..]);
        self.write_header(body_len, index_crc, &mut out[..V9_INDEX_HEADER_BYTES])?;

        Ok(out)
    }

    fn write_header(&self, body_len: usize, index_crc: u32, dst: &mut [u8]) -> Result<()> {
        ensure!(
            dst.len() == V9_INDEX_HEADER_BYTES,
            "invalid v9 index header buffer length"
        );
        dst.fill(0);
        dst[..8].copy_from_slice(V9_INDEX_MAGIC);
        dst[8..10].copy_from_slice(&V9_INDEX_VERSION.to_be_bytes());
        dst[10..12].copy_from_slice(&(V9_INDEX_HEADER_BYTES as u16).to_be_bytes());
        dst[12..14].copy_from_slice(&WAL_FORMAT_VERSION_V9.to_be_bytes());
        dst[14..16].copy_from_slice(&self.header.flags.to_be_bytes());
        dst[16..32].copy_from_slice(&self.header.timeline_id.0);
        dst[32..48].copy_from_slice(&self.header.archive_epoch_id.0);
        dst[48..56].copy_from_slice(&self.header.segment_id.0.to_be_bytes());
        match self.header.predecessor {
            ArchiveChainAnchor::Genesis { archive_epoch_id } => {
                ensure!(
                    archive_epoch_id == self.header.archive_epoch_id,
                    "v9 index genesis predecessor epoch mismatch"
                );
                dst[56] = 0;
            }
            ArchiveChainAnchor::LegacySegment(anchor) => {
                dst[56] = 1;
                dst[64..72].copy_from_slice(&anchor.segment_id.0.to_be_bytes());
                dst[72..104].copy_from_slice(&anchor.wal_digest);
                dst[104..136].copy_from_slice(&anchor.seal_digest);
            }
            ArchiveChainAnchor::LogicalSegmentV9(anchor) => {
                dst[56] = 2;
                dst[64..72].copy_from_slice(&anchor.segment_id.0.to_be_bytes());
                dst[72..104].copy_from_slice(&anchor.logical_anchor_digest);
            }
        }
        dst[57] = self.header.lane_id;
        dst[58] = self.header.lane_count;
        dst[136..152].copy_from_slice(&self.header.incarnation);
        dst[152..160].copy_from_slice(&self.logical_anchor.ticket_end.to_be_bytes());
        dst[160..168].copy_from_slice(&self.logical_anchor.durable_end.to_be_bytes());
        let sealed_end = self.logical_anchor.sealed_end()?;
        dst[168..176].copy_from_slice(&sealed_end.to_be_bytes());
        dst[176..184].copy_from_slice(&self.logical_anchor.last_commit_ts.to_be_bytes());
        dst[184..216].copy_from_slice(&self.logical_anchor.prefix_digest);
        dst[216..248].copy_from_slice(&self.logical_anchor.terminal_frontier_digest);
        dst[248..280].copy_from_slice(&self.logical_anchor_digest);
        dst[280..312].copy_from_slice(&self.wal_digest);
        let count = u64::try_from(self.entries.len())?;
        dst[312..320].copy_from_slice(&count.to_be_bytes());
        dst[320..328].copy_from_slice(
            &self
                .entries
                .first()
                .map_or(0, |entry| entry.commit_ts)
                .to_be_bytes(),
        );
        dst[328..336].copy_from_slice(
            &self
                .entries
                .last()
                .map_or(0, |entry| entry.commit_ts)
                .to_be_bytes(),
        );
        dst[336..344].copy_from_slice(&u64::try_from(body_len)?.to_be_bytes());
        dst[344..348].copy_from_slice(&index_crc.to_be_bytes());
        let header_crc = crc32fast::hash(&dst[8..348]);
        dst[348..352].copy_from_slice(&header_crc.to_be_bytes());

        Ok(())
    }

    pub(crate) fn decode(bytes: &[u8], max_segment_bytes: u64) -> Result<Self> {
        ensure!(
            bytes.len() >= V9_INDEX_HEADER_BYTES,
            "v9 PITR index is truncated"
        );
        ensure!(&bytes[..8] == V9_INDEX_MAGIC, "invalid v9 PITR index magic");
        ensure!(
            u16::from_be_bytes(bytes[8..10].try_into()?) == V9_INDEX_VERSION,
            "unsupported v9 PITR index version"
        );
        ensure!(
            u16::from_be_bytes(bytes[10..12].try_into()?) as usize == V9_INDEX_HEADER_BYTES,
            "invalid v9 PITR index header length"
        );
        ensure!(
            u16::from_be_bytes(bytes[12..14].try_into()?) == WAL_FORMAT_VERSION_V9,
            "invalid v9 PITR index WAL format version"
        );
        let flags = u16::from_be_bytes(bytes[14..16].try_into()?);
        ensure!(
            flags & !WAL_V9_HEADER_KNOWN_FLAGS == 0,
            "unknown v9 PITR index WAL header flags"
        );
        let lane_id = bytes[57];
        let lane_count = bytes[58];
        validate_wal_v8_lane_identity(flags, lane_id, lane_count)?;
        ensure!(
            bytes[59..64].iter().all(|b| *b == 0) && bytes[352..384].iter().all(|b| *b == 0),
            "nonzero v9 PITR index reserved field"
        );
        ensure!(
            crc32fast::hash(&bytes[8..348]) == u32::from_be_bytes(bytes[348..352].try_into()?),
            "v9 PITR index header checksum mismatch"
        );

        let max_entries = V8Seal::max_entry_count_for_flags(max_segment_bytes, flags)?;
        let max_index_bytes = V9_INDEX_HEADER_BYTES
            .checked_add(
                max_entries
                    .checked_mul(V8_ENTRY_BYTES)
                    .ok_or_else(|| anyhow::anyhow!("v9 PITR index max size overflows"))?,
            )
            .ok_or_else(|| anyhow::anyhow!("v9 PITR index max size overflows"))?;
        ensure!(
            bytes.len() <= max_index_bytes,
            "v9 PITR index exceeds persisted segment index limit"
        );

        let timeline_id = TimelineId(bytes[16..32].try_into()?);
        let archive_epoch_id = ArchiveEpochId(bytes[32..48].try_into()?);
        let segment_id = SegmentId(u64::from_be_bytes(bytes[48..56].try_into()?));
        let predecessor = match bytes[56] {
            0 => {
                ensure!(
                    bytes[64..136].iter().all(|b| *b == 0),
                    "nonzero v9 PITR index genesis predecessor field"
                );
                ArchiveChainAnchor::Genesis { archive_epoch_id }
            }
            1 => ArchiveChainAnchor::LegacySegment(SegmentAnchor {
                segment_id: SegmentId(u64::from_be_bytes(bytes[64..72].try_into()?)),
                wal_digest: bytes[72..104].try_into()?,
                seal_digest: bytes[104..136].try_into()?,
            }),
            2 => {
                ensure!(
                    bytes[104..136].iter().all(|b| *b == 0),
                    "nonzero v9 PITR index logical predecessor reserved field"
                );
                ArchiveChainAnchor::LogicalSegmentV9(SegmentAnchorV9 {
                    segment_id: SegmentId(u64::from_be_bytes(bytes[64..72].try_into()?)),
                    logical_anchor_digest: bytes[72..104].try_into()?,
                })
            }
            _ => bail!("invalid v9 PITR index predecessor kind"),
        };
        let incarnation: [u8; 16] = bytes[136..152].try_into()?;
        let header = WalV9Header {
            timeline_id,
            archive_epoch_id,
            segment_id,
            predecessor,
            incarnation,
            flags,
            lane_id,
            lane_count,
        };
        let ticket_end = u64::from_be_bytes(bytes[152..160].try_into()?);
        let durable_end = u64::from_be_bytes(bytes[160..168].try_into()?);
        let sealed_end = u64::from_be_bytes(bytes[168..176].try_into()?);
        let anchor_last_commit_ts = u64::from_be_bytes(bytes[176..184].try_into()?);
        let prefix_digest: [u8; 32] = bytes[184..216].try_into()?;
        let terminal_frontier_digest: [u8; 32] = bytes[216..248].try_into()?;
        let logical_anchor_digest: [u8; 32] = bytes[248..280].try_into()?;
        let wal_digest: [u8; 32] = bytes[280..312].try_into()?;
        let entry_count = u64::from_be_bytes(bytes[312..320].try_into()?);
        let first_commit_ts = u64::from_be_bytes(bytes[320..328].try_into()?);
        let last_entry_commit_ts = u64::from_be_bytes(bytes[328..336].try_into()?);
        let body_len = u64::from_be_bytes(bytes[336..344].try_into()?);
        let expected_index_crc = u32::from_be_bytes(bytes[344..348].try_into()?);

        let expected_body_len = entry_count
            .checked_mul(V8_ENTRY_BYTES as u64)
            .ok_or_else(|| anyhow::anyhow!("v9 PITR index body length overflows"))?;
        ensure!(
            body_len == expected_body_len,
            "v9 PITR index body length disagrees with entry count"
        );
        ensure!(
            u64::try_from(bytes.len() - V9_INDEX_HEADER_BYTES)? == body_len,
            "v9 PITR index trailing or missing entry bytes"
        );
        ensure!(
            crc32fast::hash(&bytes[V9_INDEX_HEADER_BYTES..]) == expected_index_crc,
            "v9 PITR index body checksum mismatch"
        );

        let logical_anchor = LogicalSegmentAnchor {
            segment_id: segment_id.0,
            incarnation,
            ticket_end,
            durable_end,
            last_commit_ts: anchor_last_commit_ts,
            prefix_digest,
            terminal_frontier_digest,
        };
        ensure!(
            logical_anchor.sealed_end()? == sealed_end,
            "v9 PITR index sealed_end disagrees with durable_end"
        );

        let supports_packed = header.supports_packed_data();
        let entry_count_usize = usize::try_from(entry_count)?;
        let mut entries = Vec::with_capacity(entry_count_usize);
        let mut offset = V9_INDEX_HEADER_BYTES;
        for _ in 0..entry_count_usize {
            let raw: &[u8; V8_ENTRY_BYTES] = bytes[offset..offset + V8_ENTRY_BYTES].try_into()?;
            entries.push(V8Seal::decode_v8_seal_entry(raw, supports_packed)?);
            offset += V8_ENTRY_BYTES;
        }
        ensure!(
            first_commit_ts == entries.first().map_or(0, |entry| entry.commit_ts)
                && last_entry_commit_ts == entries.last().map_or(0, |entry| entry.commit_ts),
            "v9 PITR index commit range mismatch"
        );

        let index = Self {
            header,
            logical_anchor,
            logical_anchor_digest,
            wal_digest,
            entries,
        };
        index.validate()?;

        Ok(index)
    }

    pub(crate) fn verify_matches_metadata(&self, metadata: &ArchiveSegmentMetadata) -> Result<()> {
        metadata.validate()?;
        ensure!(
            self.header.timeline_id == metadata.key.timeline_id
                && self.header.archive_epoch_id == metadata.key.archive_epoch_id
                && self.header.segment_id == metadata.key.segment_id
                && self.header.flags == metadata.wal_header_flags
                && self.header.lane_id == metadata.lane_id
                && self.header.lane_count == metadata.lane_count
                && self.header.predecessor == metadata.predecessor
                && self.logical_anchor == metadata.logical_anchor
                && self.logical_anchor_digest == metadata.anchor.logical_anchor_digest
                && self.wal_digest == metadata.wal_digest
                && u64::try_from(self.entries.len())? == metadata.batch_count
                && self.entries.first().map(|e| e.commit_ts) == metadata.first_commit_ts
                && self.entries.last().map(|e| e.commit_ts) == metadata.last_commit_ts,
            "v9 PITR index metadata mismatch"
        );

        Ok(())
    }
}

pub(crate) fn decode_v9_archive_index(
    metadata: &ArchiveSegmentMetadata,
    bytes: &[u8],
) -> Result<V9ArchiveIndex> {
    let actual_digest: [u8; 32] = Sha256::digest(bytes).into();
    ensure!(
        actual_digest == metadata.index_digest,
        "v9 PITR index SHA-256 digest mismatch"
    );
    let index = V9ArchiveIndex::decode(bytes, metadata.wal_bytes)?;
    index.verify_matches_metadata(metadata)?;

    Ok(index)
}

/// Strictly verify a V9 archived `(wal, .v9idx)` object pair against its
/// catalog metadata in a single pass (physical SHA-256, frame CRCs, BLAKE3
/// prefix chain, terminal `FRONTIER`, logical anchor, and exact `.v9idx` bytes).
pub(crate) fn verify_v9_archive_objects(
    metadata: &ArchiveSegmentMetadata,
    wal: &[u8],
    index_bytes: &[u8],
) -> Result<V9ArchiveIndex> {
    verify_v9_archive_objects_with_limits(
        metadata,
        wal,
        index_bytes,
        crate::pitr::LIVE_WAL_V5_LIMITS,
    )
}

fn verify_v9_archive_objects_with_limits(
    metadata: &ArchiveSegmentMetadata,
    wal: &[u8],
    index_bytes: &[u8],
    limits: WalV5Limits,
) -> Result<V9ArchiveIndex> {
    let index = decode_v9_archive_index(metadata, index_bytes)?;
    let sealed_end = metadata.logical_anchor.sealed_end()?;
    let wal_len = u64::try_from(wal.len())?;
    ensure!(
        wal_len == metadata.wal_bytes && wal_len == sealed_end,
        "v9 archive WAL length differs from catalog metadata"
    );
    let min_len = WAL_V9_HEADER_LEN + WAL_V9_FRAME_LEN;
    ensure!(
        wal.len() >= min_len && (wal.len() - WAL_V9_HEADER_LEN).is_multiple_of(WAL_V9_FRAME_LEN),
        "v9 archive WAL length is not frame-aligned"
    );
    let header_bytes: &[u8; WAL_V9_HEADER_LEN] = wal[..WAL_V9_HEADER_LEN].try_into()?;
    let gen_zero_bytes: &[u8; WAL_V9_FRAME_LEN] = wal[WAL_V9_HEADER_LEN..min_len].try_into()?;
    let expected_header = WalV9Header {
        timeline_id: metadata.key.timeline_id,
        archive_epoch_id: metadata.key.archive_epoch_id,
        segment_id: metadata.key.segment_id,
        predecessor: metadata.predecessor,
        incarnation: metadata.logical_anchor.incarnation,
        flags: metadata.wal_header_flags,
        lane_id: metadata.lane_id,
        lane_count: metadata.lane_count,
    };
    let frozen_boundary = LogicalFrozenBoundary {
        active: crate::pitr::manifest::ActiveBoundary {
            timeline_id: metadata.key.timeline_id.0,
            archive_epoch_id: metadata.key.archive_epoch_id.0,
            segment_id: metadata.key.segment_id.0,
            incarnation: metadata.logical_anchor.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V9,
            wal_header_flags: metadata.wal_header_flags,
            lane_id: metadata.lane_id,
            lane_count: metadata.lane_count,
            ticket_end: metadata.logical_anchor.ticket_end,
            durable_end: metadata.logical_anchor.durable_end,
            last_commit_ts: metadata.logical_anchor.last_commit_ts,
            prefix_digest: metadata.logical_anchor.prefix_digest,
        },
        sealed_end,
        terminal_frontier_digest: metadata.logical_anchor.terminal_frontier_digest,
        logical_anchor_digest: metadata.anchor.logical_anchor_digest,
    };
    let mut verifier = V9StreamingVerifier::new(
        metadata.key.repository_id,
        header_bytes,
        gen_zero_bytes,
        expected_header,
        frozen_boundary,
        limits,
        1,
    )?;
    const CHUNK_BYTES: usize = 64 * 1024;
    let mut offset = min_len;
    while offset < wal.len() {
        let end = offset.saturating_add(CHUNK_BYTES).min(wal.len());
        verifier.feed_chunk(&wal[offset..end])?;
        offset = end;
    }
    let verified = verifier.finish()?;
    ensure!(
        verified.metadata == *metadata,
        "v9 archive verified metadata disagrees with catalog metadata"
    );
    ensure!(
        verified.index_bytes == index_bytes,
        "v9 archive verified index bytes disagree with stored .v9idx object"
    );

    Ok(index)
}

/// Strictly verify a V9 archived `(wal, .v9idx)` pair and decode every
/// committed [`crate::pitr::WalBatch`] in ticket order.
pub(crate) fn decode_v9_archive_batches(
    metadata: &ArchiveSegmentMetadata,
    wal: &[u8],
    index_bytes: &[u8],
    limits: WalV5Limits,
) -> Result<Vec<crate::pitr::WalBatch>> {
    let index = verify_v9_archive_objects_with_limits(metadata, wal, index_bytes, limits)?;
    if index.entries.is_empty() {
        return Ok(Vec::new());
    }
    let expected_header = &index.header;
    let physical_header_digest = expected_header.physical_digest()?;
    let initial_prefix_digest = expected_header.initial_prefix_digest()?;
    let supports_packed = expected_header.supports_packed_data();
    let max_batch_len = WAL_V8_LOGICAL_BATCH_HEADER_LEN
        .checked_add(limits.max_batch_data_bytes)
        .context("v9 maximum logical batch length overflows")?;

    let mut batches = Vec::with_capacity(index.entries.len());
    let mut in_progress: Option<InProgressDataBatch> = None;
    let mut offset = WAL_V9_HEADER_LEN + WAL_V9_FRAME_LEN;
    let mut decode_logical = |ticket: u64,
                              first_offset: u64,
                              packed_record_index: Option<u16>,
                              payload: &[u8]|
     -> Result<()> {
        let entry = index.entries.get(usize::try_from(ticket)?).ok_or_else(|| {
            anyhow::anyhow!("v9 restore batch ticket {ticket} out of index range")
        })?;
        ensure!(
            entry.ticket == ticket
                && entry.first_data_offset == first_offset
                && entry.packed_record_index == packed_record_index,
            "v9 restore batch location disagrees with .v9idx entry for ticket {ticket}"
        );
        ensure!(
            payload.len() >= WAL_V8_LOGICAL_BATCH_HEADER_LEN && payload.len() <= max_batch_len,
            "v9 restore logical batch length out of bounds"
        );
        let entry_bytes = &payload[WAL_V8_LOGICAL_BATCH_HEADER_LEN..];
        let logical_header = WalV8LogicalBatchHeader::decode(
            &payload[..WAL_V8_LOGICAL_BATCH_HEADER_LEN],
            entry_bytes,
            ticket,
            u64::try_from(payload.len())?,
            limits,
        )?;
        let recorded_at = RecordedAt {
            secs: logical_header.recorded_at_secs,
            nanos: logical_header.recorded_at_nanos,
        };
        ensure!(
            logical_header.commit_ts == entry.commit_ts && recorded_at == entry.recorded_at,
            "v9 restore batch timestamp disagrees with .v9idx entry for ticket {ticket}"
        );
        let batch = crate::pitr::decode_wal_entry_stream(
            logical_header.commit_ts,
            recorded_at,
            logical_header.entry_count,
            entry_bytes,
            limits,
        )?;
        if let Some(prev) = batches.last() {
            let prev: &crate::pitr::WalBatch = prev;
            ensure!(
                batch.commit_ts > prev.commit_ts,
                "v9 restore batch commit timestamps are not strictly increasing"
            );
        }
        batches.push(batch);
        Ok(())
    };

    while offset < wal.len() {
        let frame_slice = &wal[offset..offset + WAL_V9_FRAME_LEN];
        let frame_offset = u64::try_from(offset)?;
        let frame = decode_frame_structural_ref(
            frame_slice,
            frame_offset,
            &physical_header_digest,
            &initial_prefix_digest,
        )?;
        match frame.kind {
            WalV8FrameKind::Data => {
                let (frag, payload) = WalV8DataFragmentHeader::decode_body(frame.body)?;
                if frag.fragment_index == 0 {
                    ensure!(in_progress.is_none(), "v9 restore overlapping DATA batch");
                    if frag.fragment_count == 1 {
                        decode_logical(frag.segment_ticket, frame_offset, None, payload)?;
                    } else {
                        let batch_len = usize::try_from(frag.batch_bytes)?;
                        let mut logical_bytes = Vec::new();
                        logical_bytes.try_reserve_exact(batch_len)?;
                        logical_bytes.extend_from_slice(payload);
                        in_progress = Some(InProgressDataBatch {
                            first_offset: frame_offset,
                            ticket: frag.segment_ticket,
                            next_fragment_index: 1,
                            fragment_count: frag.fragment_count,
                            batch_bytes: frag.batch_bytes,
                            logical_bytes,
                        });
                    }
                } else {
                    let prog = in_progress
                        .as_mut()
                        .ok_or_else(|| anyhow::anyhow!("v9 restore orphan DATA fragment"))?;
                    prog.logical_bytes.extend_from_slice(payload);
                    prog.next_fragment_index += 1;
                    if prog.next_fragment_index == prog.fragment_count {
                        let completed = in_progress.take().expect("in_progress checked Some");
                        ensure!(
                            completed.logical_bytes.len()
                                == usize::try_from(completed.batch_bytes)?,
                            "v9 restore DATA batch length mismatch"
                        );
                        decode_logical(
                            completed.ticket,
                            completed.first_offset,
                            None,
                            &completed.logical_bytes,
                        )?;
                    }
                }
            }
            WalV8FrameKind::PackedData => {
                ensure!(in_progress.is_none(), "v9 restore interleaved PACKED_DATA");
                ensure!(supports_packed, "v9 restore unexpected PACKED_DATA frame");
                let view = WalV8PackedDataHeader::decode_body(frame.body)?;
                for idx in 0..view.record_count() {
                    let record = view.record(idx)?;
                    let ticket = view
                        .header()
                        .first_segment_ticket
                        .checked_add(u64::try_from(idx)?)
                        .ok_or_else(|| anyhow::anyhow!("v9 restore ticket overflow"))?;
                    decode_logical(ticket, frame_offset, Some(u16::try_from(idx)?), record)?;
                }
            }
            WalV8FrameKind::Frontier => {
                ensure!(in_progress.is_none(), "v9 restore interleaved FRONTIER");
            }
        }
        offset += WAL_V9_FRAME_LEN;
    }
    ensure!(
        in_progress.is_none(),
        "v9 restore ended inside incomplete DATA batch"
    );
    ensure!(
        u64::try_from(batches.len())? == metadata.batch_count,
        "v9 restore decoded batch count disagrees with catalog metadata"
    );

    Ok(batches)
}

#[derive(Clone, Copy, Debug)]
struct Checkpoint {
    data_start: u64,
    data_end: u64,
    last_commit_ts: u64,
    prefix_digest: WalV8Digest,
}

struct InProgressDataBatch {
    first_offset: u64,
    ticket: u64,
    next_fragment_index: u32,
    fragment_count: u32,
    batch_bytes: u64,
    logical_bytes: Vec<u8>,
}

struct VerifiedBatchRecord {
    packed_record_index: Option<u16>,
    batch_len: u64,
    commit_ts: u64,
    recorded_at: RecordedAt,
    batch_digest: WalV8Digest,
}

enum FramePreverifyOutcome {
    SingleData {
        frame_offset: u64,
        ticket: u64,
        record: VerifiedBatchRecord,
    },
    PackedData {
        frame_offset: u64,
        first_ticket: u64,
        records: Vec<VerifiedBatchRecord>,
    },
    MultiDataFragment {
        frame_offset: u64,
    },
    Frontier {
        frame_offset: u64,
    },
}

fn preverify_single_frame(
    frame_bytes: &[u8],
    frame_offset: u64,
    physical_header_digest: &WalV8Digest,
    initial_prefix_digest: &WalV8Digest,
    supports_packed_data: bool,
    max_batch_len: usize,
    limits: WalV5Limits,
) -> Result<FramePreverifyOutcome> {
    let frame = decode_frame_structural_ref(
        frame_bytes,
        frame_offset,
        physical_header_digest,
        initial_prefix_digest,
    )?;
    match frame.kind {
        WalV8FrameKind::Frontier => Ok(FramePreverifyOutcome::Frontier { frame_offset }),
        WalV8FrameKind::Data => {
            let (frag, payload) = WalV8DataFragmentHeader::decode_body(frame.body)?;
            if frag.fragment_index != 0 || frag.fragment_count != 1 {
                return Ok(FramePreverifyOutcome::MultiDataFragment { frame_offset });
            }
            let batch_len = usize::try_from(frag.batch_bytes)?;
            ensure!(
                batch_len <= max_batch_len && batch_len >= WAL_V8_LOGICAL_BATCH_HEADER_LEN,
                "v9 DATA batch exceeds configured byte limit"
            );
            ensure!(
                payload.len() == batch_len,
                "v9 single-fragment DATA payload length mismatch"
            );
            let entry_bytes = &payload[WAL_V8_LOGICAL_BATCH_HEADER_LEN..];
            let logical_header = WalV8LogicalBatchHeader::decode(
                &payload[..WAL_V8_LOGICAL_BATCH_HEADER_LEN],
                entry_bytes,
                frag.segment_ticket,
                frag.batch_bytes,
                limits,
            )?;
            let recorded_at = RecordedAt {
                secs: logical_header.recorded_at_secs,
                nanos: logical_header.recorded_at_nanos,
            };
            validate_wal_entry_stream(
                logical_header.commit_ts,
                recorded_at,
                logical_header.entry_count,
                entry_bytes,
                limits,
            )?;
            let entry_digest = digest::entry_digest_one_shot(entry_bytes)?;
            let logical_header_bytes: &[u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN] =
                payload[..WAL_V8_LOGICAL_BATCH_HEADER_LEN].try_into()?;
            let batch_digest = digest::batch_digest(logical_header_bytes, &entry_digest);

            Ok(FramePreverifyOutcome::SingleData {
                frame_offset,
                ticket: frag.segment_ticket,
                record: VerifiedBatchRecord {
                    packed_record_index: None,
                    batch_len: u64::try_from(batch_len)?,
                    commit_ts: logical_header.commit_ts,
                    recorded_at,
                    batch_digest,
                },
            })
        }
        WalV8FrameKind::PackedData => {
            ensure!(
                supports_packed_data,
                "v9 PACKED_DATA frame requires PACKED_DATA header flag"
            );
            let view = WalV8PackedDataHeader::decode_body(frame.body)?;
            let first_ticket = view.header().first_segment_ticket;
            let record_count = view.record_count();
            let mut records = Vec::with_capacity(record_count);
            for idx in 0..record_count {
                let record = view.record(idx)?;
                ensure!(
                    record.len() <= max_batch_len
                        && record.len() >= WAL_V8_LOGICAL_BATCH_HEADER_LEN,
                    "v9 PACKED_DATA record exceeds byte limit"
                );
                let ticket = first_ticket
                    .checked_add(u64::try_from(idx)?)
                    .context("v9 PACKED_DATA ticket overflows")?;
                let entry_bytes = &record[WAL_V8_LOGICAL_BATCH_HEADER_LEN..];
                let logical_header = WalV8LogicalBatchHeader::decode(
                    &record[..WAL_V8_LOGICAL_BATCH_HEADER_LEN],
                    entry_bytes,
                    ticket,
                    u64::try_from(record.len())?,
                    limits,
                )?;
                let recorded_at = RecordedAt {
                    secs: logical_header.recorded_at_secs,
                    nanos: logical_header.recorded_at_nanos,
                };
                validate_wal_entry_stream(
                    logical_header.commit_ts,
                    recorded_at,
                    logical_header.entry_count,
                    entry_bytes,
                    limits,
                )?;
                let entry_digest = digest::entry_digest_one_shot(entry_bytes)?;
                let logical_header_bytes: &[u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN] =
                    record[..WAL_V8_LOGICAL_BATCH_HEADER_LEN].try_into()?;
                let batch_digest = digest::batch_digest(logical_header_bytes, &entry_digest);
                records.push(VerifiedBatchRecord {
                    packed_record_index: Some(u16::try_from(idx)?),
                    batch_len: u64::try_from(record.len())?,
                    commit_ts: logical_header.commit_ts,
                    recorded_at,
                    batch_digest,
                });
            }

            Ok(FramePreverifyOutcome::PackedData {
                frame_offset,
                first_ticket,
                records,
            })
        }
    }
}

type FramePreverifyResult = Result<Vec<FramePreverifyOutcome>>;

struct V9VerifyBatchState {
    state: Mutex<(usize, Vec<Option<FramePreverifyResult>>)>,
    done: Condvar,
}

struct V9VerifyTask {
    chunk: Arc<Vec<u8>>,
    byte_start: usize,
    byte_end: usize,
    base_offset: u64,
    physical_header_digest: WalV8Digest,
    initial_prefix_digest: WalV8Digest,
    supports_packed_data: bool,
    max_batch_len: usize,
    limits: WalV5Limits,
    slot: usize,
    batch: Arc<V9VerifyBatchState>,
}

struct V9VerifyPoolQueue {
    tasks: VecDeque<V9VerifyTask>,
    stop: bool,
}

struct V9FrameVerifyPoolInner {
    queue: Mutex<V9VerifyPoolQueue>,
    available: Condvar,
}

/// Reusable fixed-size worker pool for intra-lane V9 frame pre-verification.
pub(crate) struct V9FrameVerifyPool {
    inner: Arc<V9FrameVerifyPoolInner>,
    workers: Vec<JoinHandle<()>>,
    #[cfg(test)]
    thread_ids: Vec<std::thread::ThreadId>,
    #[cfg(test)]
    panic_next_task: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(test)]
    tasks_executed: Arc<std::sync::atomic::AtomicUsize>,
}

impl V9FrameVerifyPool {
    pub(crate) fn new(worker_count: usize) -> Result<Self> {
        let count = worker_count.max(1);
        let inner = Arc::new(V9FrameVerifyPoolInner {
            queue: Mutex::new(V9VerifyPoolQueue {
                tasks: VecDeque::new(),
                stop: false,
            }),
            available: Condvar::new(),
        });
        #[cfg(test)]
        let panic_next_task = Arc::new(std::sync::atomic::AtomicBool::new(false));
        #[cfg(test)]
        let tasks_executed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        // Construct the pool before spawning so Drop stops and joins every
        // already-created worker if a subsequent spawn returns Err.
        let mut pool = Self {
            inner: Arc::clone(&inner),
            workers: Vec::with_capacity(count),
            #[cfg(test)]
            thread_ids: Vec::with_capacity(count),
            #[cfg(test)]
            panic_next_task: Arc::clone(&panic_next_task),
            #[cfg(test)]
            tasks_executed: Arc::clone(&tasks_executed),
        };
        for _ in 0..count {
            let shared = Arc::clone(&inner);
            #[cfg(test)]
            let panic_flag = Arc::clone(&panic_next_task);
            #[cfg(test)]
            let executed_counter = Arc::clone(&tasks_executed);
            let handle = std::thread::Builder::new()
                .name("v9-verify".into())
                .spawn(move || {
                    struct TaskCompletionGuard {
                        batch: Arc<V9VerifyBatchState>,
                        slot: usize,
                        result: Option<FramePreverifyResult>,
                    }
                    impl Drop for TaskCompletionGuard {
                        fn drop(&mut self) {
                            let result = self.result.take().unwrap_or_else(|| {
                                Err(anyhow::anyhow!("v9 frame verifier worker panicked"))
                            });
                            let mut guard = self.batch.state.lock();
                            guard.1[self.slot] = Some(result);
                            guard.0 = guard.0.saturating_sub(1);
                            if guard.0 == 0 {
                                self.batch.done.notify_one();
                            }
                        }
                    }

                    loop {
                        let task = {
                            let mut queue = shared.queue.lock();
                            while queue.tasks.is_empty() && !queue.stop {
                                shared.available.wait(&mut queue);
                            }
                            if queue.stop && queue.tasks.is_empty() {
                                return;
                            }
                            queue.tasks.pop_front()
                        };
                        let Some(task) = task else {
                            continue;
                        };
                        let V9VerifyTask {
                            chunk,
                            byte_start,
                            byte_end,
                            base_offset,
                            physical_header_digest,
                            initial_prefix_digest,
                            supports_packed_data,
                            max_batch_len,
                            limits,
                            slot,
                            batch,
                        } = task;
                        let mut completion = TaskCompletionGuard {
                            batch,
                            slot,
                            result: None,
                        };
                        #[cfg(test)]
                        executed_counter.fetch_add(1, Ordering::AcqRel);
                        #[cfg(test)]
                        let inject_panic = panic_flag.swap(false, Ordering::AcqRel);
                        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                            move || -> Result<Vec<FramePreverifyOutcome>> {
                                #[cfg(test)]
                                if inject_panic {
                                    panic!("injected v9 frame verifier panic");
                                }
                                let sub_slice = &chunk[byte_start..byte_end];
                                let local_frames = sub_slice.len() / WAL_V9_FRAME_LEN;
                                let mut outcomes = Vec::with_capacity(local_frames);
                                for i in 0..local_frames {
                                    let frame_slice = &sub_slice
                                        [i * WAL_V9_FRAME_LEN..(i + 1) * WAL_V9_FRAME_LEN];
                                    let offset = base_offset + (i as u64) * WAL_V9_FRAME_LEN as u64;
                                    outcomes.push(preverify_single_frame(
                                        frame_slice,
                                        offset,
                                        &physical_header_digest,
                                        &initial_prefix_digest,
                                        supports_packed_data,
                                        max_batch_len,
                                        limits,
                                    )?);
                                }
                                drop(chunk);
                                Ok(outcomes)
                            },
                        ));
                        completion.result = Some(match caught {
                            Ok(res) => res,
                            Err(payload) => {
                                let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                                    (*s).to_string()
                                } else if let Some(s) = payload.downcast_ref::<String>() {
                                    s.clone()
                                } else {
                                    "unknown panic payload".to_string()
                                };
                                Err(anyhow::anyhow!("v9 frame verifier worker panicked: {msg}"))
                            }
                        });
                    }
                })
                .context("spawn v9 frame verify pool worker")?;
            #[cfg(test)]
            pool.thread_ids.push(handle.thread().id());
            pool.workers.push(handle);
        }
        Ok(pool)
    }

    pub(crate) fn worker_count(&self) -> usize {
        self.workers.len()
    }

    #[cfg(test)]
    fn thread_ids(&self) -> Vec<std::thread::ThreadId> {
        self.thread_ids.clone()
    }

    #[cfg(test)]
    fn tasks_executed(&self) -> usize {
        self.tasks_executed.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn arm_panic_next_task_for_test(&self) {
        self.panic_next_task.store(true, Ordering::Release);
    }

    #[allow(clippy::too_many_arguments)]
    fn verify_chunk(
        &self,
        chunk: &Arc<Vec<u8>>,
        byte_len: usize,
        chunk_start: u64,
        worker_count: usize,
        physical_header_digest: WalV8Digest,
        initial_prefix_digest: WalV8Digest,
        supports_packed_data: bool,
        max_batch_len: usize,
        limits: WalV5Limits,
    ) -> Vec<Result<Vec<FramePreverifyOutcome>>> {
        let frame_count = byte_len / WAL_V9_FRAME_LEN;
        let slices = worker_count.min(self.workers.len()).min(frame_count).max(1);
        let frames_per_worker = frame_count.div_ceil(slices);
        let mut ranges = Vec::with_capacity(slices);
        for idx in 0..slices {
            let start_frame = idx * frames_per_worker;
            if start_frame >= frame_count {
                break;
            }
            let end_frame = (start_frame + frames_per_worker).min(frame_count);
            ranges.push((start_frame, end_frame));
        }
        let batch_len = ranges.len();
        let batch = Arc::new(V9VerifyBatchState {
            state: Mutex::new((batch_len, (0..batch_len).map(|_| None).collect())),
            done: Condvar::new(),
        });
        {
            let mut queue = self.inner.queue.lock();
            for (slot, &(start_frame, end_frame)) in ranges.iter().enumerate() {
                queue.tasks.push_back(V9VerifyTask {
                    chunk: Arc::clone(chunk),
                    byte_start: start_frame * WAL_V9_FRAME_LEN,
                    byte_end: end_frame * WAL_V9_FRAME_LEN,
                    base_offset: chunk_start + (start_frame as u64) * WAL_V9_FRAME_LEN as u64,
                    physical_header_digest,
                    initial_prefix_digest,
                    supports_packed_data,
                    max_batch_len,
                    limits,
                    slot,
                    batch: Arc::clone(&batch),
                });
            }
            self.inner.available.notify_all();
        }
        let mut guard = batch.state.lock();
        while guard.0 > 0 {
            batch.done.wait(&mut guard);
        }
        guard
            .1
            .drain(..)
            .map(|opt| opt.unwrap_or_else(|| Err(anyhow::anyhow!("v9 verifier task missing"))))
            .collect()
    }
}

impl Drop for V9FrameVerifyPool {
    fn drop(&mut self) {
        {
            let mut queue = self.inner.queue.lock();
            queue.stop = true;
            self.inner.available.notify_all();
        }
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

/// Output produced by one single-pass verification of a frozen V9 WAL image.
pub(crate) struct VerifiedV9StreamingOutput {
    pub(crate) index: V9ArchiveIndex,
    pub(crate) index_bytes: Vec<u8>,
    pub(crate) metadata: ArchiveSegmentMetadata,
}

/// Single-pass streaming verifier consuming a frozen V9 WAL sequentially from
/// offset `0` to `frozen_boundary.sealed_end`.
pub(crate) struct V9StreamingVerifier {
    repository_id: [u8; 16],
    expected_header: WalV9Header,
    frozen_boundary: LogicalFrozenBoundary,
    physical_header_digest: WalV8Digest,
    initial_prefix_digest: WalV8Digest,
    wal_hasher: Sha256,
    cursor: u64,
    last_frontier: WalV8Frontier,
    last_frontier_offset: u64,
    last_frontier_digest: WalV8Digest,
    base_checkpoint_ticket: u64,
    checkpoints: VecDeque<Checkpoint>,
    last_recorded_at: Option<RecordedAt>,
    entries: Vec<V8SealEntry>,
    encoded_entries: Vec<u8>,
    index_crc: crc32fast::Hasher,
    logical_bytes: u64,
    in_progress_data: Option<InProgressDataBatch>,
    limits: WalV5Limits,
    max_batch_len: usize,
    intra_lane_workers: usize,
}

impl V9StreamingVerifier {
    pub(crate) fn new(
        repository_id: [u8; 16],
        header_bytes: &[u8; WAL_V9_HEADER_LEN],
        gen_zero_bytes: &[u8; WAL_V9_FRAME_LEN],
        expected_header: WalV9Header,
        frozen_boundary: LogicalFrozenBoundary,
        limits: WalV5Limits,
        intra_lane_workers: usize,
    ) -> Result<Self> {
        let limits = limits.validate()?;
        let header = WalV9Header::decode(header_bytes)
            .map_err(|e| verify_err(format!("decode v9 WAL header failed: {e:#}")))?;
        if header.encode()?.as_slice() != header_bytes {
            return Err(verify_err("v9 WAL header is not canonical"));
        }
        if header != expected_header {
            return Err(verify_err(format!(
                "v9 WAL header mismatch on lane {} segment {}",
                expected_header.lane_id, expected_header.segment_id.0
            )));
        }
        if !frozen_boundary.active.matches_v9_header_identity(&header) {
            return Err(verify_err(
                "v9 frozen boundary identity does not match WAL header",
            ));
        }
        let expected_anchor = header.logical_anchor_digest(&LogicalSegmentAnchor {
            segment_id: frozen_boundary.active.segment_id,
            incarnation: frozen_boundary.active.incarnation,
            ticket_end: frozen_boundary.active.ticket_end,
            durable_end: frozen_boundary.active.durable_end,
            last_commit_ts: frozen_boundary.active.last_commit_ts,
            prefix_digest: frozen_boundary.active.prefix_digest,
            terminal_frontier_digest: frozen_boundary.terminal_frontier_digest,
        })?;
        if expected_anchor != frozen_boundary.logical_anchor_digest {
            return Err(verify_err(
                "v9 frozen boundary logical_anchor_digest does not match header",
            ));
        }

        let header_len = WAL_V9_HEADER_LEN as u64;
        let frame_len = WAL_V9_FRAME_LEN as u64;
        let physical_header_digest = header.physical_digest()?;
        let initial_prefix_digest = header.initial_prefix_digest()?;
        let gen_zero_frame = decode_frame_structural_ref(
            gen_zero_bytes,
            header_len,
            &physical_header_digest,
            &initial_prefix_digest,
        )
        .map_err(|e| verify_err(format!("invalid v9 generation-zero FRONTIER: {e:#}")))?;
        if gen_zero_frame.kind != WalV8FrameKind::Frontier {
            return Err(verify_err("v9 initial slot is not a FRONTIER"));
        }
        let gen_zero = WalV8Frontier::decode_body(gen_zero_frame.body)
            .map_err(|e| verify_err(format!("invalid v9 generation-zero FRONTIER body: {e:#}")))?;
        gen_zero
            .validate_generation_zero(&initial_prefix_digest, header_len)
            .map_err(|e| verify_err(format!("invalid v9 generation-zero FRONTIER state: {e:#}")))?;
        let gen_zero_canonical =
            encode_generation_zero_frontier(physical_header_digest, initial_prefix_digest)?;
        if gen_zero_bytes.as_slice() != gen_zero_canonical.as_slice() {
            return Err(verify_err("v9 generation-zero FRONTIER is not canonical"));
        }
        let gen_zero_digest = frame_record_digest(gen_zero_bytes)?;

        let mut wal_hasher = Sha256::new();
        wal_hasher.update(header_bytes);
        wal_hasher.update(gen_zero_bytes);

        let mut checkpoints = VecDeque::new();
        checkpoints.push_back(Checkpoint {
            data_start: header_len,
            data_end: header_len,
            last_commit_ts: 0,
            prefix_digest: initial_prefix_digest,
        });
        let max_batch_len = WAL_V8_LOGICAL_BATCH_HEADER_LEN
            .checked_add(limits.max_batch_data_bytes)
            .context("v9 maximum logical batch length overflows")?;

        Ok(Self {
            repository_id,
            expected_header: header,
            frozen_boundary,
            physical_header_digest,
            initial_prefix_digest,
            wal_hasher,
            cursor: header_len + frame_len,
            last_frontier: gen_zero,
            last_frontier_offset: header_len,
            last_frontier_digest: gen_zero_digest,
            base_checkpoint_ticket: 0,
            checkpoints,
            last_recorded_at: None,
            entries: Vec::new(),
            encoded_entries: Vec::new(),
            index_crc: crc32fast::Hasher::new(),
            logical_bytes: 0,
            in_progress_data: None,
            limits,
            max_batch_len,
            intra_lane_workers: intra_lane_workers.max(1),
        })
    }

    pub(crate) fn feed_chunk(&mut self, chunk: &[u8]) -> Result<()> {
        self.feed_chunk_internal(chunk, None, None)
    }

    pub(crate) fn feed_chunk_arc(
        &mut self,
        chunk: &Arc<Vec<u8>>,
        byte_len: usize,
        pool: Option<&V9FrameVerifyPool>,
    ) -> Result<()> {
        self.feed_chunk_internal(&chunk[..byte_len], Some(chunk), pool)
    }

    fn feed_chunk_internal(
        &mut self,
        chunk: &[u8],
        arc_chunk: Option<&Arc<Vec<u8>>>,
        pool: Option<&V9FrameVerifyPool>,
    ) -> Result<()> {
        if chunk.is_empty() {
            return Ok(());
        }
        if !chunk.len().is_multiple_of(WAL_V9_FRAME_LEN) {
            return Err(verify_err("v9 streaming chunk is not frame-aligned"));
        }
        let chunk_end = self
            .cursor
            .checked_add(chunk.len() as u64)
            .ok_or_else(|| verify_err("v9 streaming chunk offset overflows"))?;
        if chunk_end > self.frozen_boundary.sealed_end {
            return Err(verify_err("v9 streaming chunk exceeds frozen sealed_end"));
        }

        self.wal_hasher.update(chunk);

        let frame_count = chunk.len() / WAL_V9_FRAME_LEN;
        let use_parallel = self.intra_lane_workers > 1
            && frame_count >= PARALLEL_CHUNK_MIN_FRAMES
            && self.in_progress_data.is_none();
        if use_parallel {
            let chunk_start = self.cursor;
            let worker_count = self.intra_lane_workers.min(frame_count);
            let phys_digest = self.physical_header_digest;
            let init_prefix = self.initial_prefix_digest;
            let supports_packed = self.expected_header.supports_packed_data();
            let max_batch_len = self.max_batch_len;
            let limits = self.limits;

            let slice_results: Vec<Result<Vec<FramePreverifyOutcome>>> =
                if let (Some(pool), Some(arc_buf)) = (pool, arc_chunk) {
                    pool.verify_chunk(
                        arc_buf,
                        chunk.len(),
                        chunk_start,
                        worker_count,
                        phys_digest,
                        init_prefix,
                        supports_packed,
                        max_batch_len,
                        limits,
                    )
                } else {
                    let frames_per_worker = frame_count.div_ceil(worker_count);
                    std::thread::scope(|s| {
                        let mut handles = Vec::with_capacity(worker_count);
                        for worker_idx in 0..worker_count {
                            let start_frame = worker_idx * frames_per_worker;
                            if start_frame >= frame_count {
                                break;
                            }
                            let end_frame = (start_frame + frames_per_worker).min(frame_count);
                            let sub_slice = &chunk
                                [start_frame * WAL_V9_FRAME_LEN..end_frame * WAL_V9_FRAME_LEN];
                            let base_offset =
                                chunk_start + (start_frame as u64) * WAL_V9_FRAME_LEN as u64;
                            handles.push(s.spawn(move || -> Result<Vec<FramePreverifyOutcome>> {
                                let local_frames = end_frame - start_frame;
                                let mut outcomes = Vec::with_capacity(local_frames);
                                for i in 0..local_frames {
                                    let frame_slice = &sub_slice
                                        [i * WAL_V9_FRAME_LEN..(i + 1) * WAL_V9_FRAME_LEN];
                                    let offset = base_offset + (i as u64) * WAL_V9_FRAME_LEN as u64;
                                    outcomes.push(preverify_single_frame(
                                        frame_slice,
                                        offset,
                                        &phys_digest,
                                        &init_prefix,
                                        supports_packed,
                                        max_batch_len,
                                        limits,
                                    )?);
                                }
                                Ok(outcomes)
                            }));
                        }
                        handles
                            .into_iter()
                            .map(|h| {
                                h.join().unwrap_or_else(|_| {
                                    Err(anyhow::anyhow!("v9 verifier worker panicked"))
                                })
                            })
                            .collect()
                    })
                };

            for res in slice_results {
                let outcomes = res.map_err(|e| verify_err(format!("{e:#}")))?;
                for outcome in outcomes {
                    match outcome {
                        FramePreverifyOutcome::SingleData {
                            frame_offset,
                            ticket,
                            record,
                        } => {
                            if self.in_progress_data.is_some() {
                                return Err(verify_err("v9 DATA batch is interleaved"));
                            }
                            let frame_end = frame_offset + WAL_V9_FRAME_LEN as u64;
                            self.apply_verified_record(frame_offset, frame_end, ticket, record)?;
                            self.cursor = frame_end;
                        }
                        FramePreverifyOutcome::PackedData {
                            frame_offset,
                            first_ticket,
                            records,
                        } => {
                            if self.in_progress_data.is_some() {
                                return Err(verify_err("v9 PACKED_DATA interleaved in DATA batch"));
                            }
                            let frame_end = frame_offset + WAL_V9_FRAME_LEN as u64;
                            for (idx, record) in records.into_iter().enumerate() {
                                let ticket = first_ticket
                                    .checked_add(u64::try_from(idx)?)
                                    .ok_or_else(|| verify_err("v9 packed ticket overflow"))?;
                                self.apply_verified_record(
                                    frame_offset,
                                    frame_end,
                                    ticket,
                                    record,
                                )?;
                            }
                            self.cursor = frame_end;
                        }
                        FramePreverifyOutcome::MultiDataFragment { frame_offset } => {
                            let rel = usize::try_from(frame_offset - chunk_start)?;
                            let frame_slice = &chunk[rel..rel + WAL_V9_FRAME_LEN];
                            self.process_frame_sequential(frame_slice, frame_offset)?;
                        }
                        FramePreverifyOutcome::Frontier { frame_offset } => {
                            let rel = usize::try_from(frame_offset - chunk_start)?;
                            let frame_slice = &chunk[rel..rel + WAL_V9_FRAME_LEN];
                            self.process_frame_sequential(frame_slice, frame_offset)?;
                        }
                    }
                }
            }
            return Ok(());
        }

        let base_offset = self.cursor;
        for i in 0..frame_count {
            let frame_slice = &chunk[i * WAL_V9_FRAME_LEN..(i + 1) * WAL_V9_FRAME_LEN];
            let frame_offset = base_offset + (i as u64) * WAL_V9_FRAME_LEN as u64;
            self.process_frame_sequential(frame_slice, frame_offset)?;
        }

        Ok(())
    }

    fn process_frame_sequential(&mut self, frame_bytes: &[u8], frame_offset: u64) -> Result<()> {
        let frame_len = WAL_V9_FRAME_LEN as u64;
        let frame_end = frame_offset
            .checked_add(frame_len)
            .ok_or_else(|| verify_err("v9 frame end overflows"))?;
        let frame = decode_frame_structural_ref(
            frame_bytes,
            frame_offset,
            &self.physical_header_digest,
            &self.initial_prefix_digest,
        )
        .map_err(|e| verify_err(format!("v9 frame decode error at {frame_offset}: {e:#}")))?;

        match frame.kind {
            WalV8FrameKind::Data => {
                let (frag, payload) = WalV8DataFragmentHeader::decode_body(frame.body)
                    .map_err(|e| verify_err(format!("v9 DATA fragment decode error: {e:#}")))?;
                if frag.fragment_index == 0 {
                    if self.in_progress_data.is_some() {
                        return Err(verify_err("v9 DATA batch started before previous finished"));
                    }
                    let expected_ticket = u64::try_from(self.entries.len())?;
                    if frag.segment_ticket != expected_ticket {
                        return Err(verify_err("v9 DATA ticket order is invalid"));
                    }
                    let batch_len = usize::try_from(frag.batch_bytes)?;
                    if batch_len > self.max_batch_len || batch_len < WAL_V8_LOGICAL_BATCH_HEADER_LEN
                    {
                        return Err(verify_err("v9 DATA batch exceeds configured byte limit"));
                    }
                    if frag.fragment_count == 1 {
                        if payload.len() != batch_len {
                            return Err(verify_err(
                                "v9 single-fragment DATA payload length mismatch",
                            ));
                        }
                        self.verify_and_apply_logical_batch(
                            frame_offset,
                            frame_end,
                            frag.segment_ticket,
                            None,
                            payload,
                        )?;
                    } else {
                        let mut logical_bytes = Vec::new();
                        logical_bytes
                            .try_reserve_exact(batch_len)
                            .context("reserve v9 logical batch buffer")?;
                        logical_bytes.extend_from_slice(payload);
                        self.in_progress_data = Some(InProgressDataBatch {
                            first_offset: frame_offset,
                            ticket: frag.segment_ticket,
                            next_fragment_index: 1,
                            fragment_count: frag.fragment_count,
                            batch_bytes: frag.batch_bytes,
                            logical_bytes,
                        });
                    }
                } else {
                    let Some(in_prog) = self.in_progress_data.as_mut() else {
                        return Err(verify_err("v9 orphaned DATA continuation fragment"));
                    };
                    if frag.segment_ticket != in_prog.ticket
                        || frag.fragment_index != in_prog.next_fragment_index
                        || frag.fragment_count != in_prog.fragment_count
                        || frag.batch_bytes != in_prog.batch_bytes
                    {
                        return Err(verify_err("v9 DATA continuation fragment disagrees"));
                    }
                    in_prog.logical_bytes.extend_from_slice(payload);
                    in_prog.next_fragment_index += 1;
                    if in_prog.next_fragment_index == in_prog.fragment_count {
                        let completed = self
                            .in_progress_data
                            .take()
                            .expect("in_progress_data checked Some");
                        if completed.logical_bytes.len() != usize::try_from(completed.batch_bytes)?
                        {
                            return Err(verify_err("v9 DATA fragments total length mismatch"));
                        }
                        self.verify_and_apply_logical_batch(
                            completed.first_offset,
                            frame_end,
                            completed.ticket,
                            None,
                            &completed.logical_bytes,
                        )?;
                    }
                }
                self.cursor = frame_end;
            }
            WalV8FrameKind::PackedData => {
                if self.in_progress_data.is_some() {
                    return Err(verify_err("v9 PACKED_DATA interleaved inside DATA batch"));
                }
                if !self.expected_header.supports_packed_data() {
                    return Err(verify_err(
                        "v9 PACKED_DATA frame requires PACKED_DATA header flag",
                    ));
                }
                let view = WalV8PackedDataHeader::decode_body(frame.body)
                    .map_err(|e| verify_err(format!("v9 PACKED_DATA decode error: {e:#}")))?;
                let first_ticket = view.header().first_segment_ticket;
                let expected_ticket = u64::try_from(self.entries.len())?;
                if first_ticket != expected_ticket {
                    return Err(verify_err("v9 PACKED_DATA ticket order is invalid"));
                }
                for idx in 0..view.record_count() {
                    let record = view
                        .record(idx)
                        .map_err(|e| verify_err(format!("v9 PACKED_DATA record error: {e:#}")))?;
                    let ticket = first_ticket
                        .checked_add(u64::try_from(idx)?)
                        .ok_or_else(|| verify_err("v9 PACKED_DATA ticket overflow"))?;
                    self.verify_and_apply_logical_batch(
                        frame_offset,
                        frame_end,
                        ticket,
                        Some(u16::try_from(idx)?),
                        record,
                    )?;
                }
                self.cursor = frame_end;
            }
            WalV8FrameKind::Frontier => {
                if self.in_progress_data.is_some() {
                    return Err(verify_err("v9 FRONTIER interleaved inside DATA batch"));
                }
                let frontier = WalV8Frontier::decode_body(frame.body)
                    .map_err(|e| verify_err(format!("v9 FRONTIER decode error: {e:#}")))?;
                let frontier_digest = frame_record_digest(frame_bytes)?;
                let rel_ticket_end = frontier
                    .ticket_end
                    .checked_sub(self.base_checkpoint_ticket)
                    .and_then(|value| usize::try_from(value).ok())
                    .ok_or_else(|| verify_err("v9 FRONTIER ticket_end precedes base checkpoint"))?;
                let checkpoint = *self
                    .checkpoints
                    .get(rel_ticket_end)
                    .ok_or_else(|| verify_err("v9 FRONTIER ticket_end exceeds verified DATA"))?;
                if frontier.last_commit_ts != checkpoint.last_commit_ts
                    || frontier.prefix_digest != checkpoint.prefix_digest
                {
                    return Err(verify_err(
                        "v9 FRONTIER timestamp or logical prefix digest mismatch",
                    ));
                }
                let predecessor_end = self
                    .last_frontier_offset
                    .checked_add(frame_len)
                    .ok_or_else(|| verify_err("v9 predecessor frame end overflows"))?;
                let expected_durable_end = checkpoint.data_end.max(predecessor_end);
                if let Some(next_batch) = self.checkpoints.get(rel_ticket_end + 1)
                    && next_batch.data_start < frontier.durable_end
                {
                    return Err(verify_err(
                        "v9 FRONTIER durable_end splits a later DATA ticket",
                    ));
                }
                if frontier.durable_end != expected_durable_end
                    || predecessor_end > frontier.durable_end
                    || frontier.durable_end > frame_offset
                {
                    return Err(verify_err("v9 FRONTIER has invalid physical prefix bounds"));
                }
                frontier
                    .validate_successor(
                        self.last_frontier,
                        self.last_frontier_offset,
                        &self.last_frontier_digest,
                        frame_offset,
                        &self.physical_header_digest,
                        &self.initial_prefix_digest,
                    )
                    .map_err(|e| verify_err(format!("v9 FRONTIER successor invalid: {e:#}")))?;
                self.last_frontier = frontier;
                self.last_frontier_offset = frame_offset;
                self.last_frontier_digest = frontier_digest;
                if rel_ticket_end > 0 {
                    self.checkpoints.drain(..rel_ticket_end);
                    self.base_checkpoint_ticket = frontier.ticket_end;
                }
                self.cursor = frame_end;
            }
        }

        Ok(())
    }

    fn verify_and_apply_logical_batch(
        &mut self,
        first_data_offset: u64,
        data_end: u64,
        ticket: u64,
        packed_record_index: Option<u16>,
        payload: &[u8],
    ) -> Result<()> {
        if payload.len() > self.max_batch_len || payload.len() < WAL_V8_LOGICAL_BATCH_HEADER_LEN {
            return Err(verify_err("v9 logical batch length out of bounds"));
        }
        let entry_bytes = &payload[WAL_V8_LOGICAL_BATCH_HEADER_LEN..];
        let logical_header = WalV8LogicalBatchHeader::decode(
            &payload[..WAL_V8_LOGICAL_BATCH_HEADER_LEN],
            entry_bytes,
            ticket,
            u64::try_from(payload.len())?,
            self.limits,
        )
        .map_err(|e| verify_err(format!("v9 logical batch header invalid: {e:#}")))?;
        let recorded_at = RecordedAt {
            secs: logical_header.recorded_at_secs,
            nanos: logical_header.recorded_at_nanos,
        };
        validate_wal_entry_stream(
            logical_header.commit_ts,
            recorded_at,
            logical_header.entry_count,
            entry_bytes,
            self.limits,
        )
        .map_err(|e| verify_err(format!("v9 entry stream invalid: {e:#}")))?;
        let entry_digest = digest::entry_digest_one_shot(entry_bytes)
            .map_err(|e| verify_err(format!("v9 entry BLAKE3 digest failed: {e:#}")))?;
        let logical_header_bytes: &[u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN] =
            payload[..WAL_V8_LOGICAL_BATCH_HEADER_LEN].try_into()?;
        let batch_digest = digest::batch_digest(logical_header_bytes, &entry_digest);
        self.apply_verified_record(
            first_data_offset,
            data_end,
            ticket,
            VerifiedBatchRecord {
                packed_record_index,
                batch_len: u64::try_from(payload.len())?,
                commit_ts: logical_header.commit_ts,
                recorded_at,
                batch_digest,
            },
        )
    }

    fn apply_verified_record(
        &mut self,
        first_data_offset: u64,
        data_end: u64,
        ticket: u64,
        record: VerifiedBatchRecord,
    ) -> Result<()> {
        let expected_ticket = u64::try_from(self.entries.len())?;
        if ticket != expected_ticket {
            return Err(verify_err(format!(
                "v9 ticket mismatch: expected {expected_ticket}, got {ticket}"
            )));
        }
        let previous = *self
            .checkpoints
            .back()
            .ok_or_else(|| verify_err("v9 verifier missing previous checkpoint"))?;
        if record.commit_ts <= previous.last_commit_ts
            || self
                .last_recorded_at
                .is_some_and(|prev| record.recorded_at < prev)
        {
            return Err(verify_err(
                "v9 commit timestamps or recorded times are out of order",
            ));
        }
        let prefix_digest = digest::advance_prefix(
            &previous.prefix_digest,
            ticket,
            record.batch_len,
            &record.batch_digest,
        );
        let entry = V8SealEntry {
            ticket,
            first_data_offset,
            packed_record_index: record.packed_record_index,
            commit_ts: record.commit_ts,
            recorded_at: record.recorded_at,
        };
        let encoded = V8Seal::encode_v8_seal_entry(&entry);
        self.encoded_entries.extend_from_slice(&encoded);
        self.index_crc.update(&encoded);
        self.entries.push(entry);
        self.checkpoints.push_back(Checkpoint {
            data_start: first_data_offset,
            data_end,
            last_commit_ts: record.commit_ts,
            prefix_digest,
        });
        self.last_recorded_at = Some(record.recorded_at);
        self.logical_bytes = self.logical_bytes.saturating_add(record.batch_len);

        Ok(())
    }

    pub(crate) fn finish(self) -> Result<VerifiedV9StreamingOutput> {
        if self.in_progress_data.is_some() {
            return Err(verify_err(
                "v9 frozen WAL ends inside an incomplete DATA batch",
            ));
        }
        let expected = &self.frozen_boundary;
        if self.cursor != expected.sealed_end
            || self.last_frontier_offset != expected.active.durable_end
            || self.last_frontier.ticket_end != expected.active.ticket_end
            || u64::try_from(self.entries.len())? != expected.active.ticket_end
            || self.last_frontier.last_commit_ts != expected.active.last_commit_ts
            || self.last_frontier.prefix_digest != expected.active.prefix_digest
            || self.last_frontier_digest != expected.terminal_frontier_digest
        {
            return Err(verify_err(
                "v9 frozen WAL terminal frontier disagrees with persisted LogicalFrozenBoundary",
            ));
        }

        let logical_anchor = LogicalSegmentAnchor {
            segment_id: expected.active.segment_id,
            incarnation: expected.active.incarnation,
            ticket_end: expected.active.ticket_end,
            durable_end: expected.active.durable_end,
            last_commit_ts: expected.active.last_commit_ts,
            prefix_digest: expected.active.prefix_digest,
            terminal_frontier_digest: expected.terminal_frontier_digest,
        };
        let logical_anchor_digest = self
            .expected_header
            .logical_anchor_digest(&logical_anchor)?;
        if logical_anchor_digest != expected.logical_anchor_digest {
            return Err(verify_err(
                "v9 logical anchor digest disagrees with persisted LogicalFrozenBoundary",
            ));
        }

        let wal_digest: [u8; 32] = self.wal_hasher.finalize().into();
        let index = V9ArchiveIndex {
            header: self.expected_header,
            logical_anchor,
            logical_anchor_digest,
            wal_digest,
            entries: self.entries,
        };
        index.validate()?;

        let body_len = index
            .entries
            .len()
            .checked_mul(V8_ENTRY_BYTES)
            .ok_or_else(|| anyhow::anyhow!("v9 index body length overflows"))?;
        let mut index_bytes = vec![0_u8; V9_INDEX_HEADER_BYTES + body_len];
        index_bytes[V9_INDEX_HEADER_BYTES..].copy_from_slice(&self.encoded_entries);
        let index_crc = self.index_crc.finalize();
        index.write_header(
            body_len,
            index_crc,
            &mut index_bytes[..V9_INDEX_HEADER_BYTES],
        )?;

        let index_digest: [u8; 32] = Sha256::digest(&index_bytes).into();
        let mut source_identity_hasher = Sha256::new();
        source_identity_hasher.update(wal_digest);
        source_identity_hasher.update(index_digest);
        let source_identity: [u8; 32] = source_identity_hasher.finalize().into();

        let metadata = ArchiveSegmentMetadata {
            key: SegmentKey {
                repository_id: self.repository_id,
                timeline_id: self.expected_header.timeline_id,
                archive_epoch_id: self.expected_header.archive_epoch_id,
                segment_id: self.expected_header.segment_id,
            },
            wal_header_flags: self.expected_header.flags,
            lane_id: self.expected_header.lane_id,
            lane_count: self.expected_header.lane_count,
            logical_anchor,
            anchor: SegmentAnchorV9 {
                segment_id: self.expected_header.segment_id,
                logical_anchor_digest,
            },
            predecessor: self.expected_header.predecessor,
            wal_digest,
            index_digest,
            wal_bytes: expected.sealed_end,
            batch_count: u64::try_from(index.entries.len())?,
            logical_bytes: self.logical_bytes,
            first_commit_ts: index.entries.first().map(|e| e.commit_ts),
            last_commit_ts: index.entries.last().map(|e| e.commit_ts),
            source_identity,
        };
        metadata.validate()?;

        Ok(VerifiedV9StreamingOutput {
            index,
            index_bytes,
            metadata,
        })
    }
}

/// RAII handle for a staged V9 WAL temp file inside the repository's `wal/`
/// directory. Automatically unlinks the temp file on drop unless consumed by
/// `renameat2(RENAME_NOREPLACE)`.
#[cfg(target_os = "linux")]
pub(crate) struct StagedV9WalTemp {
    wal_dir: std::fs::File,
    pub(crate) temp_name: std::ffi::CString,
    consumed: bool,
}

#[cfg(target_os = "linux")]
impl StagedV9WalTemp {
    pub(crate) fn mark_consumed(&mut self) {
        self.consumed = true;
    }
}

#[cfg(target_os = "linux")]
impl Drop for StagedV9WalTemp {
    fn drop(&mut self) {
        if !self.consumed {
            crate::pitr::archive::ArchiveObjectStager::cleanup_staging_temp(
                &self.wal_dir,
                &self.temp_name,
            );
        }
    }
}

/// Fully verified & `sync_all()`-ed V9 lane ready for serial catalog commit.
#[cfg(target_os = "linux")]
pub(crate) struct PreparedV9StagedLane {
    pub(crate) lane_id: u8,
    pub(crate) segment_id: u64,
    pub(crate) staged_wal_temp: StagedV9WalTemp,
    pub(crate) index_bytes: Vec<u8>,
    pub(crate) metadata: ArchiveSegmentMetadata,
    pub(crate) active_duration_ns: u64,
}

/// Single-pass verify and stage one frozen V9 WAL lane into the repository
/// staging directory without holding `pitr_barrier_lock` or `state_lock`.
#[cfg(target_os = "linux")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn stream_verify_and_stage_v9_lane(
    repository_id: [u8; 16],
    wal_path: &std::path::Path,
    staging_dir: &std::fs::File,
    expected_header: WalV9Header,
    frozen_boundary: LogicalFrozenBoundary,
    config: V9StreamingArchiveConfig,
    intra_lane_workers: usize,
    verify_pool: Option<&V9FrameVerifyPool>,
    limiter: &crate::pitr::limiter::PitrArchiveLimiter,
    priority: &parking_lot::Mutex<crate::pitr::api::ArchiveIoPriority>,
    transfer_mode: crate::pitr::api::ArchiveTransferMode,
    cancellation: Option<&std::sync::atomic::AtomicBool>,
) -> Result<PreparedV9StagedLane> {
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

    let started = Instant::now();
    if cancellation.is_some_and(|c| c.load(Ordering::Acquire)) {
        anyhow::bail!("V9 streaming archive cancelled");
    }

    let pinned = crate::wal::v9::PinnedV9WalFile::reopen_and_verify_frozen(
        wal_path,
        &expected_header,
        frozen_boundary.sealed_end,
    )
    .map_err(|e| {
        if e.downcast_ref::<std::io::Error>().is_some() {
            e
        } else {
            verify_err(format!("{e:#}"))
        }
    })?;
    let (pinned_dev, pinned_ino) = pinned.device_inode();
    let placeholder_stem = crate::pitr::archive::archive_object_name(
        expected_header.timeline_id,
        expected_header.archive_epoch_id,
        expected_header.segment_id,
        crate::pitr::archive::ArchiveObjectKind::Wal,
        [0_u8; 32],
    );

    let mut sync_mode = StagedWalSyncMode::CopyTemp;
    let mut staged_file: Option<(StagedV9WalTemp, std::fs::File)> = None;

    #[cfg(feature = "chaos-testing")]
    let skip_ficlone = (|| {
        crate::chaos::failpoint::fail_point!("pitr.v9_staging_skip_ficlone", |_| true);
        false
    })();
    #[cfg(not(feature = "chaos-testing"))]
    let skip_ficlone = false;

    let ficlone_staged =
        if !skip_ficlone && !matches!(transfer_mode, crate::pitr::api::ArchiveTransferMode::Copy) {
            crate::pitr::archive::ArchiveObjectStager::try_ficlone_staging_temp(
                staging_dir,
                &placeholder_stem,
                wal_path,
                pinned_dev,
                pinned_ino,
                frozen_boundary.sealed_end,
            )
            .map_err(classify_staging_io_error)?
        } else {
            None
        };

    #[cfg(feature = "chaos-testing")]
    if ficlone_staged.is_none()
        && !skip_ficlone
        && !matches!(transfer_mode, crate::pitr::api::ArchiveTransferMode::Copy)
    {
        let force_reflink_clone = (|| {
            crate::chaos::failpoint::fail_point!("pitr.v9_staging_force_reflink_clone", |_| true);
            false
        })();
        if force_reflink_clone {
            let mut src = std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
                .open(wal_path)
                .context("open frozen V9 WAL for injected reflink staging")?;
            let meta = src.metadata()?;
            if !(meta.file_type().is_file()
                && meta.dev() == pinned_dev
                && meta.ino() == pinned_ino
                && meta.len() == frozen_boundary.sealed_end)
            {
                return Err(verify_err(
                    "frozen V9 WAL identity or length changed before injected reflink staging",
                ));
            }
            let (temp_name, mut temp) =
                crate::pitr::archive::ArchiveObjectStager::create_staging_temp(
                    staging_dir,
                    &placeholder_stem,
                )
                .map_err(classify_staging_io_error)?;
            let handle = StagedV9WalTemp {
                wal_dir: staging_dir
                    .try_clone()
                    .map_err(|e| classify_staging_io_error(e.into()))?,
                temp_name,
                consumed: false,
            };
            std::io::copy(&mut src, &mut temp).map_err(|e| classify_staging_io_error(e.into()))?;
            temp.seek(SeekFrom::Start(0))
                .map_err(|e| classify_staging_io_error(e.into()))?;
            sync_mode = StagedWalSyncMode::ReflinkTemp;
            staged_file = Some((handle, temp));
        }
    }

    if let Some((temp_name, mut temp)) = ficlone_staged {
        sync_mode = StagedWalSyncMode::ReflinkTemp;
        temp.seek(SeekFrom::Start(0))
            .map_err(|e| classify_staging_io_error(e.into()))?;
        let handle = StagedV9WalTemp {
            wal_dir: staging_dir
                .try_clone()
                .map_err(|e| classify_staging_io_error(e.into()))?,
            temp_name,
            consumed: false,
        };
        staged_file = Some((handle, temp));
    } else if staged_file.is_none()
        && matches!(
            transfer_mode,
            crate::pitr::api::ArchiveTransferMode::HardLink
        )
        && let Some(temp_name) =
            crate::pitr::archive::ArchiveObjectStager::link_staging_temp_from_source(
                staging_dir,
                &placeholder_stem,
                wal_path,
            )
            .map_err(classify_staging_io_error)?
    {
        sync_mode = StagedWalSyncMode::HardLinkSource;
        let handle = StagedV9WalTemp {
            wal_dir: staging_dir
                .try_clone()
                .map_err(|e| classify_staging_io_error(e.into()))?,
            temp_name,
            consumed: false,
        };
        let temp = crate::pitr::archive::ArchiveObjectStager::open_staging_temp_readonly(
            staging_dir,
            &handle.temp_name,
        )
        .map_err(classify_staging_io_error)?;
        let meta = temp
            .metadata()
            .map_err(|e| classify_staging_io_error(e.into()))?;
        if !(meta.file_type().is_file()
            && meta.dev() == pinned_dev
            && meta.ino() == pinned_ino
            && meta.len() == frozen_boundary.sealed_end)
        {
            return Err(verify_err(
                "hard-linked V9 WAL staging file identity or length mismatch",
            ));
        }
        staged_file = Some((handle, temp));
    }

    let (mut source, temp_guard, mut write_temp): (
        std::fs::File,
        StagedV9WalTemp,
        Option<std::fs::File>,
    ) = if let Some((guard, temp)) = staged_file {
        let meta = temp
            .metadata()
            .map_err(|e| classify_staging_io_error(e.into()))?;
        if !(meta.file_type().is_file() && meta.len() == frozen_boundary.sealed_end) {
            return Err(verify_err("staged V9 WAL clone length mismatch"));
        }
        (temp, guard, None)
    } else {
        sync_mode = StagedWalSyncMode::CopyTemp;
        let source = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
            .open(wal_path)
            .context("open frozen V9 WAL for streaming archive")?;
        let meta = source.metadata()?;
        if !(meta.file_type().is_file()
            && meta.dev() == pinned_dev
            && meta.ino() == pinned_ino
            && meta.len() == frozen_boundary.sealed_end)
        {
            return Err(verify_err(
                "frozen V9 WAL identity or length changed before streaming archive",
            ));
        }
        let (temp_name, temp) = crate::pitr::archive::ArchiveObjectStager::create_staging_temp(
            staging_dir,
            &placeholder_stem,
        )
        .map_err(classify_staging_io_error)?;
        let guard = StagedV9WalTemp {
            wal_dir: staging_dir
                .try_clone()
                .map_err(|e| classify_staging_io_error(e.into()))?,
            temp_name,
            consumed: false,
        };
        (source, guard, Some(temp))
    };

    let charge_bytes = |bytes: u64| -> Result<()> {
        let mult = if sync_mode == StagedWalSyncMode::CopyTemp {
            2_u64
        } else {
            1_u64
        };
        let mut remaining_charge = bytes.saturating_mul(mult);
        let mut now = Instant::now();
        while remaining_charge > 0 {
            if cancellation.is_some_and(|c| c.load(Ordering::Acquire)) {
                anyhow::bail!("V9 streaming archive cancelled");
            }
            let max_grant = limiter.burst_bytes().max(1);
            let step = remaining_charge.min(max_grant);
            let Some(amount) = std::num::NonZeroU64::new(step) else {
                break;
            };
            match limiter.try_grant(amount, now)? {
                Duration::ZERO => {
                    remaining_charge -= step;
                }
                wait => {
                    let deadline = Instant::now() + wait;
                    while Instant::now() < deadline {
                        if cancellation.is_some_and(|c| c.load(Ordering::Acquire)) {
                            anyhow::bail!("V9 streaming archive cancelled");
                        }
                        let rem = deadline.saturating_duration_since(Instant::now());
                        std::thread::sleep(rem.min(Duration::from_millis(5)));
                    }
                    now = Instant::now();
                }
            }
        }

        Ok(())
    };

    let fixed_prefix_len = (WAL_V9_HEADER_LEN + WAL_V9_FRAME_LEN) as u64;
    ensure!(
        frozen_boundary.sealed_end >= fixed_prefix_len,
        "v9 frozen sealed_end smaller than header + generation-zero frame"
    );
    charge_bytes(fixed_prefix_len)?;

    let mut header_bytes = [0_u8; WAL_V9_HEADER_LEN];
    let mut gen_zero_bytes = [0_u8; WAL_V9_FRAME_LEN];
    source.read_exact(&mut header_bytes)?;
    source.read_exact(&mut gen_zero_bytes)?;
    if let Some(temp) = write_temp.as_mut() {
        temp.write_all(&header_bytes)
            .map_err(|e| classify_staging_io_error(e.into()))?;
        temp.write_all(&gen_zero_bytes)
            .map_err(|e| classify_staging_io_error(e.into()))?;
    }

    let local_pool = if verify_pool.is_none() && intra_lane_workers > 1 {
        Some(V9FrameVerifyPool::new(intra_lane_workers)?)
    } else {
        None
    };
    let active_pool = verify_pool.or(local_pool.as_ref());

    let mut verifier = V9StreamingVerifier::new(
        repository_id,
        &header_bytes,
        &gen_zero_bytes,
        expected_header,
        frozen_boundary,
        LIVE_WAL_V5_LIMITS,
        intra_lane_workers,
    )?;

    let mut remaining = frozen_boundary.sealed_end - fixed_prefix_len;
    let mult = if sync_mode == StagedWalSyncMode::CopyTemp {
        2_u64
    } else {
        1_u64
    };
    let rate_limited_buf_cap = if limiter.is_rate_limited() {
        let per_byte_budget = (limiter.burst_bytes() / mult).max(WAL_V9_FRAME_LEN as u64);
        let aligned = (per_byte_budget / WAL_V9_FRAME_LEN as u64) * WAL_V9_FRAME_LEN as u64;
        usize::try_from(aligned.max(WAL_V9_FRAME_LEN as u64)).unwrap_or(usize::MAX)
    } else {
        config.stream_buffer_bytes.get()
    };
    let buf_bytes = config
        .stream_buffer_bytes
        .get()
        .min(rate_limited_buf_cap)
        .min(usize::try_from(remaining).unwrap_or(config.stream_buffer_bytes.get()));
    let mut buffer = Arc::new(vec![0_u8; buf_bytes.max(WAL_V9_FRAME_LEN)]);
    let mut written = fixed_prefix_len;
    let mut synced_range_offset = 0_u64;

    while remaining > 0 {
        if cancellation.is_some_and(|c| c.load(Ordering::Acquire)) {
            anyhow::bail!("V9 streaming archive cancelled");
        }
        let amount = remaining.min(buffer.len() as u64);
        let amount_usize = usize::try_from(amount)?;
        charge_bytes(amount)?;
        if *priority.lock() == crate::pitr::api::ArchiveIoPriority::Background {
            std::thread::yield_now();
        }
        {
            let slice = &mut Arc::get_mut(&mut buffer)
                .expect("unique staging buffer between verify chunks")[..amount_usize];
            source.read_exact(slice)?;
            if let Some(temp) = write_temp.as_mut() {
                temp.write_all(slice)
                    .map_err(|e| classify_staging_io_error(e.into()))?;
                written = written.saturating_add(amount);
                let pending = written.saturating_sub(synced_range_offset);
                if pending >= 16 * 1024 * 1024 {
                    crate::pitr::archive::ArchiveObjectStager::hint_async_writeback(
                        temp.as_raw_fd(),
                        synced_range_offset,
                        pending,
                    );
                    synced_range_offset = written;
                }
            }
        }
        verifier.feed_chunk_arc(&buffer, amount_usize, active_pool)?;
        remaining -= amount;
    }

    let mut trailing = [0_u8; 1];
    if source.read(&mut trailing)? != 0 {
        return Err(verify_err("frozen V9 WAL grew while streaming archive"));
    }
    drop(pinned);
    let output = verifier.finish()?;

    #[cfg(feature = "chaos-testing")]
    let injected_sync_err: Option<std::io::Error> = (|| {
        crate::chaos::failpoint::fail_point!("pitr.v9_staging_sync_all_enospc", |_| {
            Some(std::io::Error::from_raw_os_error(libc::ENOSPC))
        });
        None
    })();
    #[cfg(not(feature = "chaos-testing"))]
    let injected_sync_err: Option<std::io::Error> = None;

    let sync_result = if let Some(err) = injected_sync_err {
        Err(err)
    } else if let Some(temp) = write_temp.as_ref() {
        temp.sync_all()
    } else {
        source.sync_all()
    };
    sync_result.map_err(|e| classify_staged_wal_sync_error(sync_mode, e))?;
    let active_duration_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);

    Ok(PreparedV9StagedLane {
        lane_id: expected_header.lane_id,
        segment_id: expected_header.segment_id.0,
        staged_wal_temp: temp_guard,
        index_bytes: output.index_bytes,
        metadata: output.metadata,
        active_duration_ns,
    })
}

/// Bounded sliding-window telemetry tracker for V9 streaming archive throughput,
/// backlog slope, and oldest unarchived generation age.
pub(crate) struct V9StreamingArchiveTelemetryTracker {
    state: Mutex<V9TelemetryState>,
    active_workers: AtomicU32,
    max_concurrency: AtomicU32,
}

struct V9TelemetryState {
    oldest_frozen: BTreeMap<u64, Instant>,
    counted_segments: BTreeMap<u64, BTreeSet<u64>>,
    archived_wal_bytes_total: u64,
    archived_generations_total: u64,
    archived_segments_total: u64,
    archive_active_duration_ns_total: u64,
    throughput_samples: VecDeque<(Instant, u64, u64)>,
    backlog_samples: VecDeque<(Instant, u64)>,
}

impl V9StreamingArchiveTelemetryTracker {
    pub(crate) fn new(max_concurrency: usize) -> Self {
        Self {
            state: Mutex::new(V9TelemetryState {
                oldest_frozen: BTreeMap::new(),
                counted_segments: BTreeMap::new(),
                archived_wal_bytes_total: 0,
                archived_generations_total: 0,
                archived_segments_total: 0,
                archive_active_duration_ns_total: 0,
                throughput_samples: VecDeque::new(),
                backlog_samples: VecDeque::new(),
            }),
            active_workers: AtomicU32::new(0),
            max_concurrency: AtomicU32::new(u32::try_from(max_concurrency).unwrap_or(u32::MAX)),
        }
    }

    pub(crate) fn set_max_concurrency(&self, max_concurrency: usize) {
        self.max_concurrency.store(
            u32::try_from(max_concurrency).unwrap_or(u32::MAX),
            Ordering::Release,
        );
    }

    pub(crate) fn worker_enter(&self) {
        self.active_workers.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn worker_exit(&self) {
        self.active_workers.fetch_sub(1, Ordering::AcqRel);
    }

    pub(crate) fn record_generation_frozen(&self, lane0_segment_id: u64, now: Instant) {
        let mut state = self.state.lock();
        state.oldest_frozen.entry(lane0_segment_id).or_insert(now);
    }

    pub(crate) fn record_segment_archived(
        &self,
        lane0_segment_id: u64,
        segment_id: u64,
        wal_bytes: u64,
        active_duration_ns: u64,
        now: Instant,
    ) {
        let mut state = self.state.lock();
        let inserted = state
            .counted_segments
            .entry(lane0_segment_id)
            .or_default()
            .insert(segment_id);
        if inserted {
            state.archived_wal_bytes_total =
                state.archived_wal_bytes_total.saturating_add(wal_bytes);
            state.archived_segments_total = state.archived_segments_total.saturating_add(1);
            state.archive_active_duration_ns_total = state
                .archive_active_duration_ns_total
                .saturating_add(active_duration_ns);
            push_bounded(
                &mut state.throughput_samples,
                (now, wal_bytes, active_duration_ns),
                now,
                |s| s.0,
            );
        }
    }

    pub(crate) fn mark_generation_completed(&self, lane0_segment_id: u64) {
        let mut state = self.state.lock();
        state.oldest_frozen.remove(&lane0_segment_id);
        if state
            .counted_segments
            .remove(&lane0_segment_id)
            .is_some_and(|segs| !segs.is_empty())
        {
            state.archived_generations_total = state.archived_generations_total.saturating_add(1);
        }
    }

    #[cfg(test)]
    pub(crate) fn record_generation_archived(
        &self,
        lane0_segment_id: u64,
        wal_bytes: u64,
        segment_count: u64,
        active_duration_ns: u64,
        now: Instant,
    ) {
        let mut state = self.state.lock();
        state.oldest_frozen.remove(&lane0_segment_id);
        state.counted_segments.remove(&lane0_segment_id);
        state.archived_wal_bytes_total = state.archived_wal_bytes_total.saturating_add(wal_bytes);
        state.archived_generations_total = state.archived_generations_total.saturating_add(1);
        state.archived_segments_total = state.archived_segments_total.saturating_add(segment_count);
        state.archive_active_duration_ns_total = state
            .archive_active_duration_ns_total
            .saturating_add(active_duration_ns);
        push_bounded(
            &mut state.throughput_samples,
            (now, wal_bytes, active_duration_ns),
            now,
            |s| s.0,
        );
    }

    pub(crate) fn record_backlog_sample(&self, backlog_bytes: u64, now: Instant) {
        let mut state = self.state.lock();
        push_bounded(&mut state.backlog_samples, (now, backlog_bytes), now, |s| {
            s.0
        });
    }

    pub(crate) fn snapshot(
        &self,
        now: Instant,
        current_backlog_bytes: u64,
        pending_generations: u64,
    ) -> PitrArchiveTelemetry {
        let mut state = self.state.lock();
        push_bounded(
            &mut state.backlog_samples,
            (now, current_backlog_bytes),
            now,
            |s| s.0,
        );
        prune_window(&mut state.throughput_samples, now, |s| s.0);

        let (win_bytes, win_ns) = state
            .throughput_samples
            .iter()
            .fold((0_u64, 0_u64), |(b, d), &(_, sb, sd)| {
                (b.saturating_add(sb), d.saturating_add(sd))
            });
        let throughput = if win_ns > 0 {
            let rate = (win_bytes as u128)
                .saturating_mul(1_000_000_000)
                .checked_div(win_ns as u128)
                .unwrap_or(0);
            u64::try_from(rate).unwrap_or(u64::MAX)
        } else if state.archive_active_duration_ns_total > 0 {
            let rate = (state.archived_wal_bytes_total as u128)
                .saturating_mul(1_000_000_000)
                .checked_div(state.archive_active_duration_ns_total as u128)
                .unwrap_or(0);
            u64::try_from(rate).unwrap_or(u64::MAX)
        } else {
            0
        };

        let backlog_slope_bytes_per_sec = compute_ols_slope(&state.backlog_samples);
        let oldest_unarchived_generation_age = state
            .oldest_frozen
            .values()
            .copied()
            .min()
            .map(|oldest| now.saturating_duration_since(oldest));

        PitrArchiveTelemetry {
            archived_wal_bytes_total: state.archived_wal_bytes_total,
            archived_generations_total: state.archived_generations_total,
            archived_segments_total: state.archived_segments_total,
            archive_active_duration_us: state.archive_active_duration_ns_total / 1_000,
            archive_throughput_bytes_per_sec: throughput,
            unarchived_backlog_bytes: current_backlog_bytes,
            backlog_slope_bytes_per_sec,
            oldest_unarchived_generation_age,
            pending_generations,
            active_workers: self.active_workers.load(Ordering::Acquire),
            max_concurrency: self.max_concurrency.load(Ordering::Acquire),
        }
    }
}

fn push_bounded<T>(queue: &mut VecDeque<T>, item: T, now: Instant, ts_of: impl Fn(&T) -> Instant) {
    prune_window(queue, now, &ts_of);
    if queue.len() >= TELEMETRY_MAX_SAMPLES {
        queue.pop_front();
    }
    queue.push_back(item);
}

fn prune_window<T>(queue: &mut VecDeque<T>, now: Instant, ts_of: impl Fn(&T) -> Instant) {
    while let Some(front) = queue.front() {
        if now.saturating_duration_since(ts_of(front)) > TELEMETRY_WINDOW {
            queue.pop_front();
        } else {
            break;
        }
    }
}

fn compute_ols_slope(samples: &VecDeque<(Instant, u64)>) -> i64 {
    if samples.len() < 2 {
        return 0;
    }
    let t0 = samples[0].0;
    let last_t = samples[samples.len() - 1].0;
    if last_t.saturating_duration_since(t0) < Duration::from_millis(1) {
        return 0;
    }
    let n = samples.len() as f64;
    let (mut sum_x, mut sum_y, mut sum_xy, mut sum_xx) = (0.0_f64, 0.0_f64, 0.0_f64, 0.0_f64);
    for &(t, y) in samples {
        let x = t.saturating_duration_since(t0).as_secs_f64();
        let yf = y as f64;
        sum_x += x;
        sum_y += yf;
        sum_xy += x * yf;
        sum_xx += x * x;
    }
    let denom = n * sum_xx - sum_x * sum_x;
    if denom.abs() <= f64::EPSILON {
        return 0;
    }
    let slope = (n * sum_xy - sum_x * sum_y) / denom;
    if !slope.is_finite() {
        return 0;
    }
    slope.clamp(i64::MIN as f64, i64::MAX as f64).round() as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pitr::{WAL_V5_BATCH_HEADER_LEN, WalBatch, WalEntry, encode_v5_batch};
    use crate::wal::v8::codec::{
        WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY, WAL_V8_FRAME_LEN, WAL_V8_HEADER_FLAG_MULTI_LANE,
        WAL_V8_HEADER_FLAG_PACKED_DATA, encode_data_fragment_frame_into, encode_frontier_successor,
        encode_packed_data_frame,
    };

    fn make_v9_header(flags: u16, lane_id: u8, lane_count: u8) -> WalV9Header {
        WalV9Header {
            timeline_id: TimelineId([0x11; 16]),
            archive_epoch_id: ArchiveEpochId([0x22; 16]),
            segment_id: SegmentId(0),
            predecessor: ArchiveChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([0x22; 16]),
            },
            incarnation: [0x33; 16],
            flags,
            lane_id,
            lane_count,
        }
    }

    fn build_logical_batch(ticket: u64, commit_ts: u64, secs: i64, val: &[u8]) -> Result<Vec<u8>> {
        let batch = WalBatch {
            commit_ts,
            recorded_at: RecordedAt { secs, nanos: 0 },
            entries: vec![WalEntry::Put {
                key: format!("k-{ticket:06}").into_bytes(),
                value: val.to_vec(),
            }],
        };
        let v5_encoded = encode_v5_batch(&batch, LIVE_WAL_V5_LIMITS)?;
        let data_len = usize::try_from(u32::from_be_bytes(v5_encoded[24..28].try_into()?))?;
        let entry_bytes = &v5_encoded[WAL_V5_BATCH_HEADER_LEN..WAL_V5_BATCH_HEADER_LEN + data_len];
        let header = WalV8LogicalBatchHeader {
            segment_ticket: ticket,
            commit_ts,
            recorded_at_secs: secs,
            recorded_at_nanos: 0,
            entry_count: u32::try_from(batch.entries.len())?,
        };
        let mut out = Vec::with_capacity(WAL_V8_LOGICAL_BATCH_HEADER_LEN + entry_bytes.len());
        out.extend_from_slice(&header.encode(entry_bytes, LIVE_WAL_V5_LIMITS)?);
        out.extend_from_slice(entry_bytes);
        Ok(out)
    }

    fn encode_data_batch(
        ticket: u64,
        raw: &[u8],
        start_offset: u64,
        phys_digest: [u8; 32],
        init_prefix: WalV8Digest,
    ) -> Result<Vec<[u8; WAL_V8_FRAME_LEN]>> {
        let chunks: Vec<&[u8]> = raw.chunks(WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY).collect();
        let frag_count = u32::try_from(chunks.len())?;
        let mut out = Vec::with_capacity(chunks.len());
        for (idx, chunk) in chunks.into_iter().enumerate() {
            let mut frame = [0_u8; WAL_V8_FRAME_LEN];
            encode_data_fragment_frame_into::<true>(
                phys_digest,
                init_prefix,
                start_offset + (idx as u64) * WAL_V8_FRAME_LEN as u64,
                WalV8DataFragmentHeader {
                    segment_ticket: ticket,
                    fragment_index: u32::try_from(idx)?,
                    fragment_count: frag_count,
                    batch_bytes: u64::try_from(raw.len())?,
                },
                chunk,
                &mut frame,
            )?;
            out.push(frame);
        }
        Ok(out)
    }

    fn build_synthetic_v9_wal(
        header: WalV9Header,
        include_multifrag: bool,
    ) -> Result<(Vec<u8>, LogicalFrozenBoundary)> {
        build_synthetic_v9_wal_with_packed_frames(header, include_multifrag, 24)
    }

    fn build_synthetic_v9_wal_with_packed_frames(
        header: WalV9Header,
        include_multifrag: bool,
        packed_frames: usize,
    ) -> Result<(Vec<u8>, LogicalFrozenBoundary)> {
        let header_bytes = header.encode()?;
        let phys_digest = header.physical_digest()?;
        let init_prefix = header.initial_prefix_digest()?;
        let gen0_bytes = encode_generation_zero_frontier(phys_digest, init_prefix)?;
        let mut last_frontier = WalV8Frontier::decode_body(
            decode_frame_structural_ref(&gen0_bytes, 4096, &phys_digest, &init_prefix)?.body,
        )?;
        let mut last_frontier_offset = 4096_u64;
        let mut last_frontier_digest = frame_record_digest(&gen0_bytes)?;
        let mut prefix_digest = init_prefix;
        let mut last_commit_ts = 0_u64;
        let mut ticket = 0_u64;

        let mut wal = Vec::new();
        wal.extend_from_slice(&header_bytes);
        wal.extend_from_slice(&gen0_bytes);

        let mut append_frontier = |wal: &mut Vec<u8>,
                                   ticket_end: u64,
                                   durable_end: u64,
                                   commit_ts: u64,
                                   prefix: WalV8Digest|
         -> Result<()> {
            let offset = wal.len() as u64;
            let next_frontier = WalV8Frontier {
                generation: last_frontier.generation + 1,
                ticket_end,
                durable_end,
                last_commit_ts: commit_ts,
                prefix_digest: prefix,
                previous_frontier_offset: last_frontier_offset,
                previous_frontier_digest: last_frontier_digest,
            };
            let frame = encode_frontier_successor(
                next_frontier,
                last_frontier,
                last_frontier_offset,
                &last_frontier_digest,
                offset,
                phys_digest,
                init_prefix,
            )?;
            last_frontier_digest = frame_record_digest(&frame)?;
            last_frontier = next_frontier;
            last_frontier_offset = offset;
            wal.extend_from_slice(&frame);
            Ok(())
        };

        // 24 packed frames (3 records each = 72 tickets)
        for p in 0..(packed_frames as u64) {
            let mut payloads = Vec::new();
            for r in 0..3_u64 {
                let t = ticket + r;
                let ts = t + 1;
                let raw = build_logical_batch(t, ts, 1_700_000_000 + p as i64, &[0x41; 64])?;
                payloads.push(raw);
            }
            for (r, raw) in payloads.iter().enumerate() {
                let t = ticket + r as u64;
                let ts = t + 1;
                let entry_digest =
                    digest::entry_digest_one_shot(&raw[WAL_V8_LOGICAL_BATCH_HEADER_LEN..])?;
                let hdr: &[u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN] =
                    raw[..WAL_V8_LOGICAL_BATCH_HEADER_LEN].try_into()?;
                let bd = digest::batch_digest(hdr, &entry_digest);
                prefix_digest = digest::advance_prefix(&prefix_digest, t, raw.len() as u64, &bd);
                last_commit_ts = ts;
            }
            let record_slices: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();
            let frame = encode_packed_data_frame(
                phys_digest,
                init_prefix,
                wal.len() as u64,
                ticket,
                &record_slices,
            )?;
            wal.extend_from_slice(&frame);
            ticket += 3;
            if p == 10 {
                let durable_end = wal.len() as u64;
                append_frontier(&mut wal, ticket, durable_end, last_commit_ts, prefix_digest)?;
            }
        }

        // Optional multi-fragment batch spanning multiple frames
        if include_multifrag {
            let raw = build_logical_batch(ticket, ticket + 1, 1_700_000_100, &[0x5a; 12 * 1024])?;
            let entry_digest =
                digest::entry_digest_one_shot(&raw[WAL_V8_LOGICAL_BATCH_HEADER_LEN..])?;
            let hdr: &[u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN] =
                raw[..WAL_V8_LOGICAL_BATCH_HEADER_LEN].try_into()?;
            let bd = digest::batch_digest(hdr, &entry_digest);
            prefix_digest = digest::advance_prefix(&prefix_digest, ticket, raw.len() as u64, &bd);
            last_commit_ts = ticket + 1;
            let frames =
                encode_data_batch(ticket, &raw, wal.len() as u64, phys_digest, init_prefix)?;
            assert!(frames.len() >= 3);
            for frame in frames {
                wal.extend_from_slice(&frame);
            }
            ticket += 1;
        }

        // 2 single-fragment DATA frames
        for _ in 0..2 {
            let raw = build_logical_batch(ticket, ticket + 1, 1_700_000_101, &[0x66; 128])?;
            let entry_digest =
                digest::entry_digest_one_shot(&raw[WAL_V8_LOGICAL_BATCH_HEADER_LEN..])?;
            let hdr: &[u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN] =
                raw[..WAL_V8_LOGICAL_BATCH_HEADER_LEN].try_into()?;
            let bd = digest::batch_digest(hdr, &entry_digest);
            prefix_digest = digest::advance_prefix(&prefix_digest, ticket, raw.len() as u64, &bd);
            last_commit_ts = ticket + 1;
            let frames =
                encode_data_batch(ticket, &raw, wal.len() as u64, phys_digest, init_prefix)?;
            assert_eq!(frames.len(), 1);
            wal.extend_from_slice(&frames[0]);
            ticket += 1;
        }

        let durable_end = wal.len() as u64;
        append_frontier(&mut wal, ticket, durable_end, last_commit_ts, prefix_digest)?;
        let sealed_end = wal.len() as u64;

        let active = crate::pitr::manifest::ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            ticket_end: ticket,
            durable_end,
            last_commit_ts,
            prefix_digest,
            wal_format: crate::pitr::manifest::PitrWalFormat::V9,
            wal_header_flags: header.flags,
            lane_id: header.lane_id,
            lane_count: header.lane_count,
        };
        let logical_anchor = LogicalSegmentAnchor {
            segment_id: active.segment_id,
            incarnation: active.incarnation,
            ticket_end: active.ticket_end,
            durable_end: active.durable_end,
            last_commit_ts: active.last_commit_ts,
            prefix_digest: active.prefix_digest,
            terminal_frontier_digest: last_frontier_digest,
        };
        let logical_anchor_digest = header.logical_anchor_digest(&logical_anchor)?;
        let boundary = LogicalFrozenBoundary {
            active,
            sealed_end,
            terminal_frontier_digest: last_frontier_digest,
            logical_anchor_digest,
        };

        Ok((wal, boundary))
    }

    #[test]
    fn v9_archive_index_round_trips_and_rejects_tampering() -> Result<()> {
        let header = make_v9_header(
            WAL_V8_HEADER_FLAG_MULTI_LANE | WAL_V8_HEADER_FLAG_PACKED_DATA,
            0,
            2,
        );
        let (wal, boundary) = build_synthetic_v9_wal(header, true)?;
        let mut v = V9StreamingVerifier::new(
            [0x44; 16],
            wal[..WAL_V9_HEADER_LEN].try_into()?,
            wal[WAL_V9_HEADER_LEN..2 * WAL_V9_FRAME_LEN].try_into()?,
            header,
            boundary,
            LIVE_WAL_V5_LIMITS,
            1,
        )?;
        v.feed_chunk(&wal[2 * WAL_V9_FRAME_LEN..])?;
        let out = v.finish()?;

        let decoded = decode_v9_archive_index(&out.metadata, &out.index_bytes)?;
        assert_eq!(decoded, out.index);

        let mut bad_crc = out.index_bytes.clone();
        bad_crc[V9_INDEX_HEADER_BYTES] ^= 1;
        assert!(V9ArchiveIndex::decode(&bad_crc, boundary.sealed_end).is_err());

        let mut bad_reserved = out.index_bytes.clone();
        bad_reserved[360] = 1;
        assert!(V9ArchiveIndex::decode(&bad_reserved, boundary.sealed_end).is_err());

        let mut bad_meta = out.metadata.clone();
        bad_meta.wal_digest[0] ^= 1;
        assert!(decode_v9_archive_index(&bad_meta, &out.index_bytes).is_err());

        Ok(())
    }

    #[test]
    fn v9_streaming_verifier_parallel_matches_sequential_across_chunk_boundaries() -> Result<()> {
        let header = make_v9_header(
            WAL_V8_HEADER_FLAG_MULTI_LANE | WAL_V8_HEADER_FLAG_PACKED_DATA,
            1,
            2,
        );
        let (wal, boundary) = build_synthetic_v9_wal(header, true)?;
        let run = |workers: usize, chunk_bytes: usize| -> Result<VerifiedV9StreamingOutput> {
            let mut v = V9StreamingVerifier::new(
                [0x44; 16],
                wal[..WAL_V9_HEADER_LEN].try_into()?,
                wal[WAL_V9_HEADER_LEN..2 * WAL_V9_FRAME_LEN].try_into()?,
                header,
                boundary,
                LIVE_WAL_V5_LIMITS,
                workers,
            )?;
            let body = &wal[2 * WAL_V9_FRAME_LEN..];
            for chunk in body.chunks(chunk_bytes) {
                v.feed_chunk(chunk)?;
            }
            v.finish()
        };

        let seq = run(1, 2 * WAL_V8_FRAME_LEN)?;
        let par_full = run(4, wal.len())?;
        let par_split = run(4, 16 * WAL_V8_FRAME_LEN)?;

        assert_eq!(seq.index_bytes, par_full.index_bytes);
        assert_eq!(seq.metadata, par_full.metadata);
        assert_eq!(seq.index_bytes, par_split.index_bytes);
        assert_eq!(seq.metadata, par_split.metadata);

        Ok(())
    }

    #[test]
    fn v9_streaming_verifier_rejects_corrupted_payload_and_mismatched_boundary() -> Result<()> {
        let header = make_v9_header(
            WAL_V8_HEADER_FLAG_MULTI_LANE | WAL_V8_HEADER_FLAG_PACKED_DATA,
            0,
            2,
        );
        let (mut wal, boundary) = build_synthetic_v9_wal(header, false)?;
        let mut bad_boundary = boundary;
        bad_boundary.terminal_frontier_digest[0] ^= 0xff;
        assert!(
            V9StreamingVerifier::new(
                [0x44; 16],
                wal[..WAL_V9_HEADER_LEN].try_into()?,
                wal[WAL_V9_HEADER_LEN..2 * WAL_V9_FRAME_LEN].try_into()?,
                header,
                bad_boundary,
                LIVE_WAL_V5_LIMITS,
                2,
            )
            .is_err()
        );

        wal[3 * WAL_V9_FRAME_LEN + 64] ^= 0x01;
        let mut v = V9StreamingVerifier::new(
            [0x44; 16],
            wal[..WAL_V9_HEADER_LEN].try_into()?,
            wal[WAL_V9_HEADER_LEN..2 * WAL_V9_FRAME_LEN].try_into()?,
            header,
            boundary,
            LIVE_WAL_V5_LIMITS,
            2,
        )?;
        let err = v.feed_chunk(&wal[2 * WAL_V9_FRAME_LEN..]).unwrap_err();
        assert!(err.downcast_ref::<V9ArchiveVerifyError>().is_some());

        Ok(())
    }

    #[test]
    fn v9_telemetry_tracker_reports_throughput_slope_and_oldest_age() {
        let tracker = V9StreamingArchiveTelemetryTracker::new(4);
        let t0 = Instant::now();
        tracker.record_generation_frozen(0, t0);
        tracker.record_backlog_sample(100_000, t0);
        tracker.record_backlog_sample(200_000, t0 + Duration::from_secs(1));
        let growing = tracker.snapshot(t0 + Duration::from_secs(2), 300_000, 2);
        assert_eq!(growing.backlog_slope_bytes_per_sec, 100_000);
        assert_eq!(growing.pending_generations, 2);
        assert_eq!(growing.max_concurrency, 4);
        assert_eq!(
            growing.oldest_unarchived_generation_age,
            Some(Duration::from_secs(2))
        );

        tracker.record_generation_archived(0, 500_000, 4, 500_000_000, t0 + Duration::from_secs(3));
        let drained = tracker.snapshot(t0 + Duration::from_secs(3), 0, 0);
        assert_eq!(drained.archived_wal_bytes_total, 500_000);
        assert_eq!(drained.archived_generations_total, 1);
        assert_eq!(drained.archived_segments_total, 4);
        assert_eq!(drained.archive_throughput_bytes_per_sec, 1_000_000);
        assert_eq!(drained.oldest_unarchived_generation_age, None);
    }

    #[test]
    fn v9_frame_verify_pool_reuses_threads_and_matches_sequential() -> Result<()> {
        let header = make_v9_header(
            WAL_V8_HEADER_FLAG_MULTI_LANE | WAL_V8_HEADER_FLAG_PACKED_DATA,
            0,
            2,
        );
        // 36 packed + 2 frontiers + 2 single-data = 40 body frames; splitting in
        // half yields two 20-frame chunks, both >= PARALLEL_CHUNK_MIN_FRAMES (16).
        let (wal, boundary) = build_synthetic_v9_wal_with_packed_frames(header, false, 36)?;
        let pool = V9FrameVerifyPool::new(2)?;
        let initial_threads = pool.thread_ids();
        assert_eq!(initial_threads.len(), 2);

        let mut seq_v = V9StreamingVerifier::new(
            [0x55; 16],
            wal[..WAL_V9_HEADER_LEN].try_into()?,
            wal[WAL_V9_HEADER_LEN..2 * WAL_V9_FRAME_LEN].try_into()?,
            header,
            boundary,
            LIVE_WAL_V5_LIMITS,
            1,
        )?;
        seq_v.feed_chunk(&wal[2 * WAL_V9_FRAME_LEN..])?;
        let seq = seq_v.finish()?;

        let mut pool_v = V9StreamingVerifier::new(
            [0x55; 16],
            wal[..WAL_V9_HEADER_LEN].try_into()?,
            wal[WAL_V9_HEADER_LEN..2 * WAL_V9_FRAME_LEN].try_into()?,
            header,
            boundary,
            LIVE_WAL_V5_LIMITS,
            2,
        )?;
        let body = &wal[2 * WAL_V9_FRAME_LEN..];
        let body_frames = body.len() / WAL_V9_FRAME_LEN;
        assert!(body_frames >= 2 * PARALLEL_CHUNK_MIN_FRAMES);
        let mid = (body_frames / 2) * WAL_V9_FRAME_LEN;
        let first_arc = Arc::new(body[..mid].to_vec());
        let second_arc = Arc::new(body[mid..].to_vec());
        pool_v.feed_chunk_arc(&first_arc, first_arc.len(), Some(&pool))?;
        let after_first = pool.tasks_executed();
        assert!(
            after_first >= 2,
            "first chunk should execute on the verify pool, executed={after_first}"
        );
        pool_v.feed_chunk_arc(&second_arc, second_arc.len(), Some(&pool))?;
        let after_second = pool.tasks_executed();
        assert!(
            after_second >= after_first + 2,
            "second chunk should reuse the verify pool, after_first={after_first}, after_second={after_second}"
        );
        let pooled = pool_v.finish()?;

        assert_eq!(seq.index_bytes, pooled.index_bytes);
        assert_eq!(seq.metadata, pooled.metadata);
        assert_eq!(pool.thread_ids(), initial_threads);

        Ok(())
    }

    #[test]
    fn v9_telemetry_partial_lane_and_reclaim_retries_count_each_lane_once() {
        let tracker = V9StreamingArchiveTelemetryTracker::new(4);
        let t0 = Instant::now();
        tracker.record_generation_frozen(10, t0);
        // Attempt 1: lane 0 (seg 10) archived, lane 1 (seg 11) fails before commit.
        tracker.record_segment_archived(10, 10, 16_384, 100_000, t0);
        // Attempt 2: duplicate lane 0 report is ignored; lane 1 commits and generation completes.
        tracker.record_segment_archived(10, 10, 16_384, 100_000, t0);
        tracker.record_segment_archived(10, 11, 8_192, 50_000, t0);
        tracker.mark_generation_completed(10);
        // Attempt 3: reclaim-only retry must not bump generation/segment/byte counts.
        tracker.mark_generation_completed(10);

        let snap = tracker.snapshot(t0, 0, 0);
        assert_eq!(snap.archived_generations_total, 1);
        assert_eq!(snap.archived_segments_total, 2);
        assert_eq!(snap.archived_wal_bytes_total, 24_576);
        assert_eq!(snap.oldest_unarchived_generation_age, None);
    }

    #[test]
    fn v9_frame_verify_pool_recovers_from_worker_panic_without_hanging() -> Result<()> {
        let header = make_v9_header(
            WAL_V8_HEADER_FLAG_MULTI_LANE | WAL_V8_HEADER_FLAG_PACKED_DATA,
            0,
            2,
        );
        let (wal, boundary) = build_synthetic_v9_wal(header, false)?;
        let body = Arc::new(wal[2 * WAL_V9_FRAME_LEN..].to_vec());
        let pool = V9FrameVerifyPool::new(2)?;
        pool.arm_panic_next_task_for_test();

        let mut panic_v = V9StreamingVerifier::new(
            [0x66; 16],
            wal[..WAL_V9_HEADER_LEN].try_into()?,
            wal[WAL_V9_HEADER_LEN..2 * WAL_V9_FRAME_LEN].try_into()?,
            header,
            boundary,
            LIVE_WAL_V5_LIMITS,
            2,
        )?;
        let err = panic_v
            .feed_chunk_arc(&body, body.len(), Some(&pool))
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("panicked"),
            "expected panic error from pool, got: {err:#}"
        );

        let mut retry_v = V9StreamingVerifier::new(
            [0x66; 16],
            wal[..WAL_V9_HEADER_LEN].try_into()?,
            wal[WAL_V9_HEADER_LEN..2 * WAL_V9_FRAME_LEN].try_into()?,
            header,
            boundary,
            LIVE_WAL_V5_LIMITS,
            2,
        )?;
        retry_v.feed_chunk_arc(&body, body.len(), Some(&pool))?;
        let output = retry_v.finish()?;
        assert_eq!(output.metadata.batch_count, boundary.active.ticket_end);
        drop(pool);

        Ok(())
    }

    #[test]
    fn verify_v9_archive_objects_and_decode_batches_round_trip_and_reject_corruption() -> Result<()>
    {
        for include_multifrag in [false, true] {
            let header = make_v9_header(
                WAL_V8_HEADER_FLAG_MULTI_LANE | WAL_V8_HEADER_FLAG_PACKED_DATA,
                0,
                2,
            );
            let (wal, boundary) = build_synthetic_v9_wal(header, include_multifrag)?;
            let mut verifier = V9StreamingVerifier::new(
                [0x77; 16],
                wal[..WAL_V9_HEADER_LEN].try_into()?,
                wal[WAL_V9_HEADER_LEN..2 * WAL_V9_FRAME_LEN].try_into()?,
                header,
                boundary,
                LIVE_WAL_V5_LIMITS,
                1,
            )?;
            verifier.feed_chunk(&wal[2 * WAL_V9_FRAME_LEN..])?;
            let output = verifier.finish()?;

            let verified = verify_v9_archive_objects(&output.metadata, &wal, &output.index_bytes)?;
            assert_eq!(verified, output.index);

            let batches = decode_v9_archive_batches(
                &output.metadata,
                &wal,
                &output.index_bytes,
                LIVE_WAL_V5_LIMITS,
            )?;
            assert_eq!(batches.len() as u64, output.metadata.batch_count);
            for window in batches.windows(2) {
                assert!(window[1].commit_ts > window[0].commit_ts);
            }

            // Corrupt WAL byte must fail verification & decode.
            let mut bad_wal = wal.clone();
            let last_idx = bad_wal.len() - 1;
            bad_wal[last_idx] ^= 0xff;
            assert!(
                verify_v9_archive_objects(&output.metadata, &bad_wal, &output.index_bytes).is_err()
            );
            assert!(
                decode_v9_archive_batches(
                    &output.metadata,
                    &bad_wal,
                    &output.index_bytes,
                    LIVE_WAL_V5_LIMITS,
                )
                .is_err()
            );

            // Corrupt index byte must fail verification.
            let mut bad_idx = output.index_bytes.clone();
            let last_idx = bad_idx.len() - 1;
            bad_idx[last_idx] ^= 0x01;
            assert!(verify_v9_archive_objects(&output.metadata, &wal, &bad_idx).is_err());
        }

        // Empty V9 segment verifies and decodes zero batches.
        let empty_header = make_v9_header(WAL_V8_HEADER_FLAG_MULTI_LANE, 1, 2);
        let empty_dir = tempfile::tempdir()?;
        let empty_wal_path = empty_dir.path().join("empty.wal");
        let empty_active =
            crate::wal::v8::install::create_empty_active_v9_image(&empty_wal_path, empty_header)?;
        let empty_wal = std::fs::read(&empty_wal_path)?;
        let gen_zero_digest = crate::wal::v8::codec::frame_record_digest(
            &empty_wal[WAL_V9_HEADER_LEN..2 * WAL_V9_FRAME_LEN],
        )?;
        let empty_logical_anchor = empty_header.logical_anchor_digest(&LogicalSegmentAnchor {
            segment_id: empty_active.segment_id,
            incarnation: empty_active.incarnation,
            ticket_end: 0,
            durable_end: WAL_V9_HEADER_LEN as u64,
            last_commit_ts: 0,
            prefix_digest: empty_active.prefix_digest,
            terminal_frontier_digest: gen_zero_digest,
        })?;
        let empty_boundary = LogicalFrozenBoundary {
            active: empty_active,
            sealed_end: (WAL_V9_HEADER_LEN + WAL_V9_FRAME_LEN) as u64,
            terminal_frontier_digest: gen_zero_digest,
            logical_anchor_digest: empty_logical_anchor,
        };
        let verifier = V9StreamingVerifier::new(
            [0x77; 16],
            empty_wal[..WAL_V9_HEADER_LEN].try_into()?,
            empty_wal[WAL_V9_HEADER_LEN..2 * WAL_V9_FRAME_LEN].try_into()?,
            empty_header,
            empty_boundary,
            LIVE_WAL_V5_LIMITS,
            1,
        )?;
        let empty_output = verifier.finish()?;
        let verified_empty = verify_v9_archive_objects(
            &empty_output.metadata,
            &empty_wal,
            &empty_output.index_bytes,
        )?;
        assert!(verified_empty.entries.is_empty());
        let empty_batches = decode_v9_archive_batches(
            &empty_output.metadata,
            &empty_wal,
            &empty_output.index_bytes,
            LIVE_WAL_V5_LIMITS,
        )?;
        assert!(empty_batches.is_empty());

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn staged_wal_sync_error_classification_treats_reflink_like_copy_and_keeps_hardlink_fail_closed()
     {
        for mode in [StagedWalSyncMode::CopyTemp, StagedWalSyncMode::ReflinkTemp] {
            for kind in [std::io::ErrorKind::StorageFull, std::io::ErrorKind::Other] {
                let err = classify_staged_wal_sync_error(mode, std::io::Error::from(kind));
                assert!(
                    err.downcast_ref::<V9ArchiveTransientError>().is_some(),
                    "expected {mode:?} {kind:?} to be classified as transient"
                );
            }
            for kind in [
                std::io::ErrorKind::InvalidData,
                std::io::ErrorKind::UnexpectedEof,
            ] {
                let err = classify_staged_wal_sync_error(mode, std::io::Error::from(kind));
                assert!(
                    err.downcast_ref::<V9ArchiveTransientError>().is_none(),
                    "expected {mode:?} {kind:?} to remain fail-closed"
                );
            }
        }

        for kind in [std::io::ErrorKind::StorageFull, std::io::ErrorKind::Other] {
            let err = classify_staged_wal_sync_error(
                StagedWalSyncMode::HardLinkSource,
                std::io::Error::from(kind),
            );
            assert!(
                err.downcast_ref::<V9ArchiveTransientError>().is_none(),
                "expected HardLinkSource {kind:?} to remain fail-closed"
            );
        }
    }
}
