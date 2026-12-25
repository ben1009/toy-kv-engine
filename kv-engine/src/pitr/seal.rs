//! Checksummed PITR WAL seal sidecars.
//!
//! A v5-family seal records the exact logical WAL prefix and ordered commit-time
//! index. A v7 seal binds the immutable physical image and records each batch's
//! first DATA frame offset. The WAL remains independently recoverable; a sidecar
//! is accepted only when it binds to the supplied header and source image.
#![allow(dead_code)]

use std::{
    collections::VecDeque,
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::Path,
};

use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};

use crate::{
    pitr::{
        ChainAnchor, RecordedAt, WAL_V5_ALIGNMENT, WAL_V5_HEADER_LEN, WalBatch, WalV5Header,
        WalV5Limits, decode_wal_entry_stream,
        manifest::{ActiveBoundary, ImmutableBoundary},
        validate_wal_entry_stream,
    },
    wal::v7::{
        codec::{
            WAL_V7_DATA_FRAGMENT_PAYLOAD_CAPACITY, WAL_V7_FRAME_LEN, WAL_V7_HEADER_LEN,
            WAL_V7_LOGICAL_BATCH_HEADER_LEN, WalV7DataFragmentHeader, WalV7FrameKind, WalV7Header,
            WalV7LogicalBatchHeader, decode_frame_structural,
        },
        recovery::{
            WalV7RecoveryAuthority, discover_frontier_candidates, select_recovery_candidate,
            select_recovery_candidate_with_limits,
        },
    },
    wal::v8::{
        codec::{WAL_V8_FRAME_LEN, WalV8Header},
        recovery::{
            discover_frontier_candidates as discover_v8_frontier_candidates,
            select_active_candidate_for_seal,
        },
    },
};

#[cfg(test)]
use crate::wal::v7::codec::{
    WalV7Frontier, encode_data_frames_into, encode_frontier_successor,
    encode_generation_zero_frontier, encode_logical_batch, frame_record_digest,
};

const MAGIC: &[u8; 8] = b"TKVSEAL1";
const VERSION: u16 = 1;
const HEADER_BYTES: usize = 224;
const ENTRY_BYTES: usize = 24;
const V7_MAGIC: &[u8; 8] = b"TKVSEAL2";
const V7_VERSION: u16 = 2;
const V7_HEADER_BYTES: usize = 320;
const V7_ENTRY_BYTES: usize = 40;
const V8_MAGIC: &[u8; 8] = b"TKVSEAL3";
const V8_VERSION: u16 = 3;
const V8_HEADER_BYTES: usize = 320;
const V8_ENTRY_BYTES: usize = 40;
// A v7 WAL needs one frame for its header, generation-zero frontier, and
// terminal frontier. Every ticket needs at least one DATA frame. This bounds
// both the ticket index and decoded sidecar size at the global WAL file limit.
const V7_MAX_ENTRY_COUNT: usize =
    (crate::wal::MAX_WAL_FILE_SIZE as usize - WAL_V7_HEADER_LEN - 2 * WAL_V7_FRAME_LEN)
        / WAL_V7_FRAME_LEN;
const V7_MAX_SEAL_BYTES: usize = V7_HEADER_BYTES + V7_MAX_ENTRY_COUNT * V7_ENTRY_BYTES;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SealSidecarFormat {
    V5,
    V7,
    V8,
}

/// Read a local seal sidecar only after checking its format-specific size cap.
/// The cap is checked against file metadata before reserving the body, and the
/// bounded read detects concurrent resizing or mutation of the opened file.
pub(crate) fn read_seal_sidecar(
    path: &Path,
    max_segment_bytes: Option<u64>,
) -> Result<(SealSidecarFormat, Vec<u8>)> {
    let file =
        File::open(path).with_context(|| format!("open PITR seal sidecar {}", path.display()))?;

    read_seal_file_inner(file, max_segment_bytes, None, None)
}

/// Read a local seal sidecar only when it uses the format authorized by its
/// manifest obligation. The magic is checked before the body is allocated.
pub(crate) fn read_seal_sidecar_for_format(
    path: &Path,
    max_segment_bytes: Option<u64>,
    expected_format: SealSidecarFormat,
) -> Result<(SealSidecarFormat, Vec<u8>)> {
    read_seal_sidecar_for_format_with_limit(path, max_segment_bytes, expected_format, None)
}

/// Read a seal sidecar with both its expected format and an explicit encoded
/// byte limit. The explicit limit is needed for legacy seals, whose format cap
/// otherwise cannot be derived from the WAL segment bound in the sidecar
/// reader.
pub(crate) fn read_seal_sidecar_for_format_with_limit(
    path: &Path,
    max_segment_bytes: Option<u64>,
    expected_format: SealSidecarFormat,
    max_sidecar_bytes: Option<u64>,
) -> Result<(SealSidecarFormat, Vec<u8>)> {
    let file =
        File::open(path).with_context(|| format!("open PITR seal sidecar {}", path.display()))?;

    read_seal_file_inner(
        file,
        max_segment_bytes,
        Some(expected_format),
        max_sidecar_bytes,
    )
}

/// Read a seal object only after checking its format-specific size cap.
///
/// This is also used for repository files opened relative to a trusted
/// directory descriptor, where reopening by path would weaken path validation.
pub(crate) fn read_seal_file(
    file: File,
    max_segment_bytes: Option<u64>,
) -> Result<(SealSidecarFormat, Vec<u8>)> {
    read_seal_file_inner(file, max_segment_bytes, None, None)
}

fn read_seal_file_inner(
    mut file: File,
    max_segment_bytes: Option<u64>,
    expected_format: Option<SealSidecarFormat>,
    max_sidecar_bytes: Option<u64>,
) -> Result<(SealSidecarFormat, Vec<u8>)> {
    let sidecar_len = file.metadata()?.len();
    let mut magic = [0; 8];
    ensure!(
        sidecar_len >= magic.len() as u64,
        "PITR source seal is truncated"
    );
    file.read_exact(&mut magic)?;
    let (format, format_max_sidecar_bytes) = match &magic {
        b"TKVSEAL1" => (SealSidecarFormat::V5, V5Seal::max_encoded_len()?),
        b"TKVSEAL2" => {
            let max_segment_bytes = max_segment_bytes
                .ok_or_else(|| anyhow::anyhow!("PITR v7 source has no persisted segment limit"))?;
            (
                SealSidecarFormat::V7,
                V7Seal::max_encoded_len(max_segment_bytes)?,
            )
        }
        b"TKVSEAL3" => {
            let max_segment_bytes = max_segment_bytes
                .ok_or_else(|| anyhow::anyhow!("PITR v8 source has no persisted segment limit"))?;
            let header_flags = if sidecar_len >= 16 {
                let mut rest = [0_u8; 8];
                file.read_exact(&mut rest)?;
                let flags = u16::from_be_bytes([rest[6], rest[7]]);
                ensure!(
                    flags & !crate::wal::v8::codec::WAL_V8_HEADER_KNOWN_FLAGS == 0,
                    "unknown v8 PITR seal WAL header flags"
                );
                file.seek(SeekFrom::Start(magic.len() as u64))?;
                flags
            } else {
                0
            };
            (
                SealSidecarFormat::V8,
                V8Seal::max_encoded_len_for_flags(max_segment_bytes, header_flags)?,
            )
        }
        _ => anyhow::bail!("unknown PITR source seal magic"),
    };
    ensure!(
        expected_format.is_none_or(|expected| expected == format),
        "PITR source seal format differs from its manifest obligation"
    );
    let format_limit = u64::try_from(format_max_sidecar_bytes)?;
    let effective_sidecar_limit =
        max_sidecar_bytes.map_or(format_limit, |limit| limit.min(format_limit));
    ensure!(
        sidecar_len <= effective_sidecar_limit,
        "PITR source seal exceeds its format size limit"
    );

    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(usize::try_from(sidecar_len)?)
        .map_err(|error| anyhow::anyhow!("reserve PITR source seal sidecar: {error}"))?;
    bytes.extend_from_slice(&magic);
    let bounded_read = effective_sidecar_limit
        .checked_add(1)
        .and_then(|limit| limit.checked_sub(magic.len() as u64))
        .ok_or_else(|| anyhow::anyhow!("PITR source seal sidecar limit overflows"))?;
    file.take(bounded_read).read_to_end(&mut bytes)?;
    ensure!(
        u64::try_from(bytes.len())? <= effective_sidecar_limit
            && u64::try_from(bytes.len())? == sidecar_len,
        "PITR source seal sidecar changed while reading"
    );

    Ok((format, bytes))
}

fn v7_max_entry_count(wal_bytes: u64) -> Result<usize> {
    let fixed_bytes = u64::try_from(WAL_V7_HEADER_LEN + 2 * WAL_V7_FRAME_LEN)?;
    let data_bytes = wal_bytes.saturating_sub(fixed_bytes);

    usize::try_from(data_bytes / WAL_V7_FRAME_LEN as u64).map_err(Into::into)
}

fn v7_max_seal_bytes(entry_count: usize) -> Result<usize> {
    V7_HEADER_BYTES
        .checked_add(
            entry_count
                .checked_mul(V7_ENTRY_BYTES)
                .ok_or_else(|| anyhow::anyhow!("v7 PITR seal index length overflows"))?,
        )
        .ok_or_else(|| anyhow::anyhow!("v7 PITR seal length overflows"))
}

fn v8_max_entry_count(wal_bytes: u64) -> Result<usize> {
    v8_max_entry_count_for_flags(wal_bytes, 0)
}

fn v8_max_entry_count_for_flags(wal_bytes: u64, flags: u16) -> Result<usize> {
    let fixed_bytes = u64::try_from(
        crate::wal::v8::WAL_V8_HEADER_LEN + 2 * crate::wal::v8::codec::WAL_V8_FRAME_LEN,
    )?;
    let data_frames =
        wal_bytes.saturating_sub(fixed_bytes) / crate::wal::v8::codec::WAL_V8_FRAME_LEN as u64;
    let per_frame = if flags & crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA != 0 {
        crate::wal::v8::codec::WAL_V8_PACKED_MAX_RECORDS_PER_FRAME as u64
    } else {
        1
    };

    data_frames
        .checked_mul(per_frame)
        .ok_or_else(|| anyhow::anyhow!("v8 PITR seal entry count overflows"))
        .and_then(|count| usize::try_from(count).map_err(Into::into))
}

fn v8_max_seal_bytes(entry_count: usize) -> Result<usize> {
    V8_HEADER_BYTES
        .checked_add(
            entry_count
                .checked_mul(V8_ENTRY_BYTES)
                .ok_or_else(|| anyhow::anyhow!("v8 PITR seal index length overflows"))?,
        )
        .ok_or_else(|| anyhow::anyhow!("v8 PITR seal length overflows"))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SealEntry {
    pub(crate) commit_ts: u64,
    pub(crate) recorded_at: RecordedAt,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct V5Seal {
    pub(crate) header: WalV5Header,
    pub(crate) wal_digest: [u8; 32],
    pub(crate) logical_length: u64,
    pub(crate) entries: Vec<SealEntry>,
}

impl V5Seal {
    pub(crate) fn max_encoded_len() -> Result<usize> {
        let max_wal_bytes = crate::wal::MAX_WAL_FILE_SIZE
            .checked_sub(WAL_V5_HEADER_LEN as u64)
            .ok_or_else(|| anyhow::anyhow!("maximum PITR WAL size is below its header"))?;
        let max_entries = usize::try_from(max_wal_bytes / WAL_V5_ALIGNMENT as u64)?;

        HEADER_BYTES
            .checked_add(
                max_entries
                    .checked_mul(ENTRY_BYTES)
                    .ok_or_else(|| anyhow::anyhow!("PITR seal entry limit overflows"))?,
            )
            .ok_or_else(|| anyhow::anyhow!("PITR seal size limit overflows"))
    }

    /// Return the largest v5-family seal sidecar that can describe a WAL image
    /// within `wal_image_bytes`.
    ///
    /// A v5-family batch occupies at least one alignment unit, so this bounds
    /// the number of index entries without assuming anything about the batch
    /// payload sizes. Migration preflight uses this before it creates the seal
    /// that temporarily coexists with the legacy source WAL. A recovered legacy
    /// image can exceed its configured segment limit.
    pub(crate) fn max_encoded_len_for_segment(wal_image_bytes: u64) -> Result<u64> {
        let max_entries = wal_image_bytes
            .saturating_sub(WAL_V5_HEADER_LEN as u64)
            .checked_div(WAL_V5_ALIGNMENT as u64)
            .ok_or_else(|| anyhow::anyhow!("PITR seal alignment is zero"))?;
        let index_bytes = max_entries
            .checked_mul(ENTRY_BYTES as u64)
            .ok_or_else(|| anyhow::anyhow!("PITR seal index size overflows"))?;

        (HEADER_BYTES as u64)
            .checked_add(index_bytes)
            .ok_or_else(|| anyhow::anyhow!("PITR seal sidecar size overflows"))
    }

    /// Bound the peak memory used to validate a retained v5-family WAL against
    /// its sidecar and rebuild the seal. The whole WAL remains resident while
    /// decoding and canonicalizing one batch; small entries can need much more
    /// memory than their encoded bytes. Sidecar reads must first be bounded by
    /// `max_encoded_len_for_segment(wal_image_bytes)`.
    pub(crate) fn validation_memory_bytes(wal_image_bytes: u64) -> Result<u64> {
        ensure!(
            wal_image_bytes >= WAL_V5_HEADER_LEN as u64
                && wal_image_bytes <= crate::wal::MAX_WAL_FILE_SIZE
                && wal_image_bytes.is_multiple_of(WAL_V5_ALIGNMENT as u64),
            "legacy PITR validation image length is outside its bounds"
        );
        let payload_bytes = wal_image_bytes - WAL_V5_HEADER_LEN as u64;
        let max_batch_data_bytes = payload_bytes
            .saturating_sub(crate::pitr::WAL_V5_BATCH_HEADER_LEN as u64)
            .min(u64::try_from(
                crate::pitr::LIVE_WAL_V5_LIMITS.max_batch_data_bytes,
            )?);
        // Match the entry decoder's six-byte minimum before it inspects each
        // operation's fields. The per-entry allowance covers decoded entries,
        // canonicalized clones, the point-key map, and spare vector capacity.
        let max_entry_count = (max_batch_data_bytes / 6).min(u64::try_from(
            crate::pitr::LIVE_WAL_V5_LIMITS.max_entry_count,
        )?);
        let batch_workspace = max_batch_data_bytes
            .checked_mul(3)
            .and_then(|bytes| max_entry_count.checked_mul(256)?.checked_add(bytes))
            .ok_or_else(|| anyhow::anyhow!("legacy PITR decode workspace overflows"))?;
        // One batch occupies at least one alignment unit. This allowance
        // covers the loaded and rebuilt indexes, rebuild spans, both encoded
        // sidecars, and their vector capacity; fixed overhead has separate room.
        let max_batch_count = payload_bytes / WAL_V5_ALIGNMENT as u64;
        let seal_workspace = max_batch_count
            .checked_mul(256)
            .and_then(|bytes| bytes.checked_add(64 * 1024))
            .ok_or_else(|| anyhow::anyhow!("legacy PITR seal workspace overflows"))?;
        let total = wal_image_bytes
            .checked_add(batch_workspace)
            .and_then(|bytes| bytes.checked_add(seal_workspace))
            .ok_or_else(|| anyhow::anyhow!("legacy PITR validation memory overflows"))?;

        Ok(total)
    }

    pub(crate) fn first_commit_ts(&self) -> Option<u64> {
        self.entries.first().map(|entry| entry.commit_ts)
    }

    pub(crate) fn last_commit_ts(&self) -> Option<u64> {
        self.entries.last().map(|entry| entry.commit_ts)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let count = u64::try_from(self.entries.len())?;
        let body_len = count
            .checked_mul(ENTRY_BYTES as u64)
            .ok_or_else(|| anyhow::anyhow!("PITR seal entry length overflow"))?;
        let total = HEADER_BYTES
            .checked_add(usize::try_from(body_len)?)
            .ok_or_else(|| anyhow::anyhow!("PITR seal length overflow"))?;
        let mut output = vec![0u8; total];
        output[..8].copy_from_slice(MAGIC);
        output[8..10].copy_from_slice(&VERSION.to_be_bytes());
        output[10..12].copy_from_slice(&(HEADER_BYTES as u16).to_be_bytes());
        // The segment's own version, not the code's: a seal for a segment resumed
        // from before the logical-batch digest must keep naming the old rule, or
        // every later verification of that segment reads the wrong bytes.
        ensure!(
            crate::pitr::is_v5_family(self.header.wal_format_version),
            "unsupported PITR seal WAL format"
        );
        output[12..14].copy_from_slice(&self.header.wal_format_version.to_be_bytes());
        output[16..32].copy_from_slice(&self.header.timeline_id.0);
        output[32..48].copy_from_slice(&self.header.archive_epoch_id.0);
        output[48..56].copy_from_slice(&self.header.segment_id.0.to_be_bytes());
        match self.header.predecessor {
            ChainAnchor::Genesis { archive_epoch_id } => ensure!(
                archive_epoch_id == self.header.archive_epoch_id,
                "PITR seal genesis predecessor epoch mismatch"
            ),
            ChainAnchor::Segment(anchor) => {
                output[56] = 1;
                output[64..72].copy_from_slice(&anchor.segment_id.0.to_be_bytes());
                output[72..104].copy_from_slice(&anchor.wal_digest);
                output[104..136].copy_from_slice(&anchor.seal_digest);
            }
        }
        output[136..144].copy_from_slice(&self.logical_length.to_be_bytes());
        output[144..152].copy_from_slice(&count.to_be_bytes());
        let first = self.first_commit_ts().unwrap_or(0);
        let last = self.last_commit_ts().unwrap_or(0);
        output[152..160].copy_from_slice(&first.to_be_bytes());
        output[160..168].copy_from_slice(&last.to_be_bytes());
        output[168..200].copy_from_slice(&self.wal_digest);
        output[200..208].copy_from_slice(&body_len.to_be_bytes());
        let mut offset = HEADER_BYTES;
        for entry in &self.entries {
            output[offset..offset + 8].copy_from_slice(&entry.commit_ts.to_be_bytes());
            output[offset + 8..offset + 16].copy_from_slice(&entry.recorded_at.secs.to_be_bytes());
            output[offset + 16..offset + 20]
                .copy_from_slice(&entry.recorded_at.nanos.to_be_bytes());
            offset += ENTRY_BYTES;
        }
        let index_crc = crc32fast::hash(&output[HEADER_BYTES..]);
        output[208..212].copy_from_slice(&index_crc.to_be_bytes());
        let header_crc = crc32fast::hash(&output[8..212]);
        output[212..216].copy_from_slice(&header_crc.to_be_bytes());

        Ok(output)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        ensure!(
            bytes.len() <= Self::max_encoded_len()?,
            "PITR seal exceeds the WAL format sidecar limit"
        );
        ensure!(bytes.len() >= HEADER_BYTES, "PITR seal is truncated");
        ensure!(&bytes[..8] == MAGIC, "invalid PITR seal magic");
        ensure!(
            u16::from_be_bytes(bytes[8..10].try_into()?) == VERSION,
            "unsupported PITR seal version"
        );
        ensure!(
            u16::from_be_bytes(bytes[10..12].try_into()?) as usize == HEADER_BYTES,
            "invalid PITR seal header length"
        );
        ensure!(
            crate::pitr::is_v5_family(u16::from_be_bytes(bytes[12..14].try_into()?)),
            "invalid PITR seal WAL format"
        );
        ensure!(
            bytes[14..16].iter().all(|byte| *byte == 0)
                && bytes[57..64].iter().all(|byte| *byte == 0)
                && bytes[216..224].iter().all(|byte| *byte == 0),
            "nonzero PITR seal reserved field"
        );
        ensure!(
            crc32fast::hash(&bytes[8..212]) == u32::from_be_bytes(bytes[212..216].try_into()?),
            "PITR seal header checksum mismatch"
        );
        let count = usize::try_from(u64::from_be_bytes(bytes[144..152].try_into()?))?;
        let body_len = count
            .checked_mul(ENTRY_BYTES)
            .ok_or_else(|| anyhow::anyhow!("PITR seal entry length overflow"))?;
        ensure!(
            u64::from_be_bytes(bytes[200..208].try_into()?) == body_len as u64,
            "PITR seal index length mismatch"
        );
        ensure!(
            bytes.len() == HEADER_BYTES + body_len,
            "PITR seal length mismatch"
        );
        ensure!(
            crc32fast::hash(&bytes[HEADER_BYTES..])
                == u32::from_be_bytes(bytes[208..212].try_into()?),
            "PITR seal index checksum mismatch"
        );
        let timeline_id = crate::pitr::TimelineId(bytes[16..32].try_into()?);
        let archive_epoch_id = crate::pitr::ArchiveEpochId(bytes[32..48].try_into()?);
        let segment_id = crate::pitr::SegmentId(u64::from_be_bytes(bytes[48..56].try_into()?));
        let predecessor = match bytes[56] {
            0 => {
                ensure!(
                    bytes[64..136].iter().all(|byte| *byte == 0),
                    "nonzero genesis predecessor fields"
                );
                ChainAnchor::Genesis { archive_epoch_id }
            }
            1 => ChainAnchor::Segment(crate::pitr::SegmentAnchor {
                segment_id: crate::pitr::SegmentId(u64::from_be_bytes(bytes[64..72].try_into()?)),
                wal_digest: bytes[72..104].try_into()?,
                seal_digest: bytes[104..136].try_into()?,
            }),
            _ => anyhow::bail!("unknown PITR seal predecessor kind"),
        };
        let header = WalV5Header {
            wal_format_version: u16::from_be_bytes(bytes[12..14].try_into()?),
            timeline_id,
            archive_epoch_id,
            segment_id,
            predecessor,
        };
        let logical_length = u64::from_be_bytes(bytes[136..144].try_into()?);
        let mut entries = Vec::with_capacity(count);
        let mut offset = HEADER_BYTES;
        for _ in 0..count {
            entries.push(SealEntry {
                commit_ts: u64::from_be_bytes(bytes[offset..offset + 8].try_into()?),
                recorded_at: RecordedAt {
                    secs: i64::from_be_bytes(bytes[offset + 8..offset + 16].try_into()?),
                    nanos: u32::from_be_bytes(bytes[offset + 16..offset + 20].try_into()?),
                },
            });
            ensure!(
                bytes[offset + 20..offset + 24]
                    .iter()
                    .all(|byte| *byte == 0),
                "nonzero PITR seal index reserved field"
            );
            offset += ENTRY_BYTES;
        }
        ensure!(
            u64::from_be_bytes(bytes[152..160].try_into()?)
                == entries.first().map_or(0, |entry| entry.commit_ts)
                && u64::from_be_bytes(bytes[160..168].try_into()?)
                    == entries.last().map_or(0, |entry| entry.commit_ts),
            "PITR seal commit range mismatch"
        );
        let seal = Self {
            header,
            wal_digest: bytes[168..200].try_into()?,
            logical_length,
            entries,
        };
        seal.validate()?;

        Ok(seal)
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            self.logical_length >= WAL_V5_HEADER_LEN as u64,
            "PITR seal logical length is below header"
        );
        ensure!(
            self.logical_length.is_multiple_of(WAL_V5_ALIGNMENT as u64),
            "PITR seal logical length is unaligned"
        );
        ensure!(self.wal_digest != [0; 32], "PITR seal WAL digest is empty");
        match self.header.predecessor {
            ChainAnchor::Genesis { archive_epoch_id } => ensure!(
                archive_epoch_id == self.header.archive_epoch_id,
                "PITR seal genesis predecessor epoch mismatch"
            ),
            ChainAnchor::Segment(anchor) => ensure!(
                anchor.wal_digest != [0; 32] && anchor.seal_digest != [0; 32],
                "PITR seal predecessor digest is empty"
            ),
        }
        let mut previous = 0;
        let mut previous_recorded_at = None;
        for entry in &self.entries {
            ensure!(entry.commit_ts != 0, "PITR seal commit timestamp is zero");
            ensure!(
                entry.recorded_at.nanos < 1_000_000_000,
                "PITR seal recorded time is invalid"
            );
            ensure!(
                previous < entry.commit_ts,
                "PITR seal commit timestamps are not increasing"
            );
            ensure!(
                previous_recorded_at.is_none_or(|previous| entry.recorded_at >= previous),
                "PITR seal recorded times are decreasing"
            );
            previous = entry.commit_ts;
            previous_recorded_at = Some(entry.recorded_at);
        }
        ensure!(
            (self.entries.is_empty() && self.logical_length == WAL_V5_HEADER_LEN as u64)
                || (!self.entries.is_empty() && self.logical_length > WAL_V5_HEADER_LEN as u64),
            "PITR seal empty/nonempty boundary is invalid"
        );

        Ok(())
    }
}

/// One ticket's immutable v7 seal-index entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct V7SealEntry {
    pub(crate) ticket: u64,
    pub(crate) first_data_offset: u64,
    pub(crate) commit_ts: u64,
    pub(crate) recorded_at: RecordedAt,
}

/// Seal metadata for one frozen v7 WAL physical image.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct V7Seal {
    pub(crate) header: WalV7Header,
    pub(crate) boundary: ImmutableBoundary,
    pub(crate) entries: Vec<V7SealEntry>,
}

impl V7Seal {
    pub(crate) fn encoded_len_for_entry_count(entry_count: u64) -> Result<u64> {
        let entry_count = usize::try_from(entry_count)?;

        u64::try_from(v7_max_seal_bytes(entry_count)?).map_err(Into::into)
    }

    /// Conservatively estimate the peak memory needed to build and retain a
    /// seal for one bounded Active WAL image. This includes frontier discovery
    /// and prefix checkpoints, one worst-case decoded/canonicalized logical
    /// batch, the returned index and encoded sidecar, and the codec round-trip.
    pub(crate) fn preparation_memory_bytes(sealed_end: u64, ticket_end: u64) -> Result<u64> {
        ensure!(
            sealed_end >= (WAL_V7_HEADER_LEN + WAL_V7_FRAME_LEN) as u64
                && sealed_end <= crate::wal::MAX_WAL_FILE_SIZE
                && sealed_end.is_multiple_of(WAL_V7_FRAME_LEN as u64),
            "v7 seal preparation image length is outside its bounds"
        );

        let frame_count = (sealed_end - WAL_V7_HEADER_LEN as u64) / WAL_V7_FRAME_LEN as u64;
        let maximum_data_frames = frame_count.saturating_sub(2);
        ensure!(
            ticket_end <= maximum_data_frames,
            "v7 seal ticket count exceeds its physical DATA-frame bound"
        );

        let max_batch_bytes = maximum_data_frames
            .checked_mul(WAL_V7_DATA_FRAGMENT_PAYLOAD_CAPACITY as u64)
            .ok_or_else(|| anyhow::anyhow!("v7 seal batch workspace overflows"))?
            .min(u64::try_from(
                WAL_V7_LOGICAL_BATCH_HEADER_LEN
                    .checked_add(crate::pitr::LIVE_WAL_V5_LIMITS.max_batch_data_bytes)
                    .ok_or_else(|| anyhow::anyhow!("v7 seal batch limit overflows"))?,
            )?);
        let max_entry_count = usize::try_from(
            max_batch_bytes.saturating_sub(WAL_V7_LOGICAL_BATCH_HEADER_LEN as u64) / 6,
        )?
        .min(crate::pitr::LIVE_WAL_V5_LIMITS.max_entry_count);
        let batch_decode_workspace = max_batch_bytes
            .checked_mul(3)
            .and_then(|bytes| {
                u64::try_from(max_entry_count)
                    .ok()
                    .and_then(|count| count.checked_mul(256))
                    .and_then(|entries| bytes.checked_add(entries))
            })
            .ok_or_else(|| anyhow::anyhow!("v7 seal decode workspace overflows"))?;

        // Recovery can retain candidates, verified prefix metadata, and one
        // checkpoint per ticket. One KiB per on-disk frame intentionally
        // overestimates all of those bounded vectors and their spare capacity.
        let recovery_scan_workspace = frame_count
            .checked_mul(1024)
            .and_then(|bytes| bytes.checked_add(64 * 1024))
            .ok_or_else(|| anyhow::anyhow!("v7 seal recovery workspace overflows"))?;

        let entry_count = usize::try_from(ticket_end)?;
        let seal_entry_workspace = entry_count
            .checked_mul(
                3usize
                    .checked_mul(std::mem::size_of::<V7SealEntry>())
                    .and_then(|bytes| bytes.checked_add(V7_ENTRY_BYTES))
                    .ok_or_else(|| anyhow::anyhow!("v7 seal index workspace overflows"))?,
            )
            .ok_or_else(|| anyhow::anyhow!("v7 seal index workspace overflows"))?;
        let sidecar_bytes = usize::try_from(Self::encoded_len_for_entry_count(ticket_end)?)?;
        let total = batch_decode_workspace
            .checked_add(recovery_scan_workspace)
            .and_then(|bytes| {
                u64::try_from(seal_entry_workspace)
                    .ok()
                    .and_then(|index_bytes| bytes.checked_add(index_bytes))
            })
            .and_then(|bytes| {
                u64::try_from(sidecar_bytes)
                    .ok()
                    .and_then(|sidecar_bytes| bytes.checked_add(sidecar_bytes))
            })
            .ok_or_else(|| anyhow::anyhow!("v7 seal preparation memory overflows"))?;

        Ok(total)
    }

    /// Return a memory cap sufficient for any sealable image within the
    /// persisted segment limit. The estimate is used when constructing the
    /// Active WAL's shared resource ledger.
    pub(crate) fn max_preparation_memory_bytes(max_segment_bytes: u64) -> Result<u64> {
        ensure!(
            max_segment_bytes >= (WAL_V7_HEADER_LEN + WAL_V7_FRAME_LEN) as u64
                && max_segment_bytes <= crate::wal::MAX_WAL_FILE_SIZE,
            "persisted v7 PITR segment limit is outside its bounds"
        );
        // Configured limits are byte counts and need not be frame-aligned. A
        // seal can only end on a frame boundary, so base the upper bound on
        // the largest representable image that fits below the configured cap.
        let max_sealable_end = max_segment_bytes - max_segment_bytes % WAL_V7_FRAME_LEN as u64;
        ensure!(
            max_sealable_end >= (WAL_V7_HEADER_LEN + WAL_V7_FRAME_LEN) as u64,
            "persisted v7 PITR segment limit cannot hold a sealable image"
        );
        let maximum_ticket_end = max_sealable_end
            .saturating_sub((WAL_V7_HEADER_LEN + 2 * WAL_V7_FRAME_LEN) as u64)
            / WAL_V7_FRAME_LEN as u64;

        Self::preparation_memory_bytes(max_sealable_end, maximum_ticket_end)
    }

    pub(crate) fn max_encoded_len(max_segment_bytes: u64) -> Result<usize> {
        ensure!(
            max_segment_bytes >= (WAL_V7_HEADER_LEN + WAL_V7_FRAME_LEN) as u64,
            "persisted v7 PITR segment limit is too small"
        );
        ensure!(
            max_segment_bytes <= crate::wal::MAX_WAL_FILE_SIZE,
            "persisted v7 PITR segment limit exceeds the WAL format limit"
        );

        v7_max_seal_bytes(v7_max_entry_count(max_segment_bytes)?)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let count = u64::try_from(self.entries.len())?;
        let body_len = count
            .checked_mul(V7_ENTRY_BYTES as u64)
            .ok_or_else(|| anyhow::anyhow!("v7 PITR seal index length overflows"))?;
        let total_len = V7_HEADER_BYTES
            .checked_add(usize::try_from(body_len)?)
            .ok_or_else(|| anyhow::anyhow!("v7 PITR seal length overflows"))?;
        let mut output = vec![0_u8; total_len];
        output[..8].copy_from_slice(V7_MAGIC);
        output[8..10].copy_from_slice(&V7_VERSION.to_be_bytes());
        output[10..12].copy_from_slice(&(V7_HEADER_BYTES as u16).to_be_bytes());
        output[12..14].copy_from_slice(&crate::wal::format::WAL_FORMAT_VERSION_V7.to_be_bytes());
        output[16..32].copy_from_slice(&self.header.timeline_id.0);
        output[32..48].copy_from_slice(&self.header.archive_epoch_id.0);
        output[48..56].copy_from_slice(&self.header.segment_id.0.to_be_bytes());
        match self.header.predecessor {
            ChainAnchor::Genesis { archive_epoch_id } => ensure!(
                archive_epoch_id == self.header.archive_epoch_id,
                "v7 seal genesis predecessor epoch mismatch"
            ),
            ChainAnchor::Segment(anchor) => {
                output[56] = 1;
                output[64..72].copy_from_slice(&anchor.segment_id.0.to_be_bytes());
                output[72..104].copy_from_slice(&anchor.wal_digest);
                output[104..136].copy_from_slice(&anchor.seal_digest);
            }
        }
        output[136..152].copy_from_slice(&self.header.incarnation);
        output[152..160].copy_from_slice(&self.boundary.active.ticket_end.to_be_bytes());
        output[160..168].copy_from_slice(&self.boundary.active.durable_end.to_be_bytes());
        output[168..176].copy_from_slice(&self.boundary.active.last_commit_ts.to_be_bytes());
        output[176..208].copy_from_slice(&self.boundary.active.prefix_digest);
        output[208..216].copy_from_slice(&self.boundary.sealed_end.to_be_bytes());
        output[216..248].copy_from_slice(&self.boundary.terminal_frontier_digest);
        output[248..280].copy_from_slice(&self.boundary.wal_digest);
        output[280..288].copy_from_slice(&count.to_be_bytes());
        output[288..296].copy_from_slice(
            &self
                .entries
                .first()
                .map_or(0, |entry| entry.commit_ts)
                .to_be_bytes(),
        );
        output[296..304].copy_from_slice(
            &self
                .entries
                .last()
                .map_or(0, |entry| entry.commit_ts)
                .to_be_bytes(),
        );
        output[304..312].copy_from_slice(&body_len.to_be_bytes());

        let mut offset = V7_HEADER_BYTES;
        for entry in &self.entries {
            output[offset..offset + 8].copy_from_slice(&entry.ticket.to_be_bytes());
            output[offset + 8..offset + 16].copy_from_slice(&entry.first_data_offset.to_be_bytes());
            output[offset + 16..offset + 24].copy_from_slice(&entry.commit_ts.to_be_bytes());
            output[offset + 24..offset + 32].copy_from_slice(&entry.recorded_at.secs.to_be_bytes());
            output[offset + 32..offset + 36]
                .copy_from_slice(&entry.recorded_at.nanos.to_be_bytes());
            offset += V7_ENTRY_BYTES;
        }
        let index_crc = crc32fast::hash(&output[V7_HEADER_BYTES..]);
        output[312..316].copy_from_slice(&index_crc.to_be_bytes());
        let header_crc = crc32fast::hash(&output[8..316]);
        output[316..320].copy_from_slice(&header_crc.to_be_bytes());

        Ok(output)
    }

    pub(crate) fn decode(bytes: &[u8], max_segment_bytes: u64) -> Result<Self> {
        ensure!(
            max_segment_bytes >= (WAL_V7_HEADER_LEN + WAL_V7_FRAME_LEN) as u64,
            "persisted v7 PITR segment limit is too small"
        );
        ensure!(
            max_segment_bytes <= crate::wal::MAX_WAL_FILE_SIZE,
            "persisted v7 PITR segment limit exceeds the WAL format limit"
        );
        let max_entry_count = v7_max_entry_count(max_segment_bytes)?;
        let max_sidecar_bytes = Self::max_encoded_len(max_segment_bytes)?;
        ensure!(
            bytes.len() <= max_sidecar_bytes && bytes.len() <= V7_MAX_SEAL_BYTES,
            "v7 PITR seal exceeds the persisted segment sidecar limit"
        );
        ensure!(bytes.len() >= V7_HEADER_BYTES, "v7 PITR seal is truncated");
        ensure!(&bytes[..8] == V7_MAGIC, "invalid v7 PITR seal magic");
        ensure!(
            u16::from_be_bytes(bytes[8..10].try_into()?) == V7_VERSION,
            "unsupported v7 PITR seal version"
        );
        ensure!(
            u16::from_be_bytes(bytes[10..12].try_into()?) as usize == V7_HEADER_BYTES,
            "invalid v7 PITR seal header length"
        );
        ensure!(
            u16::from_be_bytes(bytes[12..14].try_into()?)
                == crate::wal::format::WAL_FORMAT_VERSION_V7,
            "invalid v7 PITR seal WAL format"
        );
        ensure!(
            bytes[14..16].iter().all(|byte| *byte == 0)
                && bytes[57..64].iter().all(|byte| *byte == 0),
            "nonzero v7 PITR seal reserved field"
        );
        ensure!(
            crc32fast::hash(&bytes[8..316]) == u32::from_be_bytes(bytes[316..320].try_into()?),
            "v7 PITR seal header checksum mismatch"
        );

        let count = usize::try_from(u64::from_be_bytes(bytes[280..288].try_into()?))?;
        ensure!(
            count <= max_entry_count,
            "v7 PITR seal entry count exceeds the persisted segment limit"
        );
        let body_len = count
            .checked_mul(V7_ENTRY_BYTES)
            .ok_or_else(|| anyhow::anyhow!("v7 PITR seal index length overflows"))?;
        ensure!(
            u64::from_be_bytes(bytes[304..312].try_into()?) == u64::try_from(body_len)?,
            "v7 PITR seal index length field mismatch"
        );
        let total_len = V7_HEADER_BYTES
            .checked_add(body_len)
            .ok_or_else(|| anyhow::anyhow!("v7 PITR seal length overflows"))?;
        ensure!(bytes.len() == total_len, "v7 PITR seal length mismatch");
        ensure!(
            crc32fast::hash(&bytes[V7_HEADER_BYTES..])
                == u32::from_be_bytes(bytes[312..316].try_into()?),
            "v7 PITR seal index checksum mismatch"
        );

        let timeline_id = crate::pitr::TimelineId(bytes[16..32].try_into()?);
        let archive_epoch_id = crate::pitr::ArchiveEpochId(bytes[32..48].try_into()?);
        let segment_id = crate::pitr::SegmentId(u64::from_be_bytes(bytes[48..56].try_into()?));
        let predecessor = match bytes[56] {
            0 => {
                ensure!(
                    bytes[64..136].iter().all(|byte| *byte == 0),
                    "nonzero v7 seal genesis predecessor fields"
                );
                ChainAnchor::Genesis { archive_epoch_id }
            }
            1 => ChainAnchor::Segment(crate::pitr::SegmentAnchor {
                segment_id: crate::pitr::SegmentId(u64::from_be_bytes(bytes[64..72].try_into()?)),
                wal_digest: bytes[72..104].try_into()?,
                seal_digest: bytes[104..136].try_into()?,
            }),
            _ => anyhow::bail!("unknown v7 PITR seal predecessor kind"),
        };
        let header = WalV7Header {
            timeline_id,
            archive_epoch_id,
            segment_id,
            predecessor,
            incarnation: bytes[136..152].try_into()?,
        };
        let active = ActiveBoundary {
            timeline_id: timeline_id.0,
            archive_epoch_id: archive_epoch_id.0,
            segment_id: segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V7,
            ticket_end: u64::from_be_bytes(bytes[152..160].try_into()?),
            durable_end: u64::from_be_bytes(bytes[160..168].try_into()?),
            last_commit_ts: u64::from_be_bytes(bytes[168..176].try_into()?),
            prefix_digest: bytes[176..208].try_into()?,
            wal_header_flags: 0,
        };
        let boundary = ImmutableBoundary {
            active,
            sealed_end: u64::from_be_bytes(bytes[208..216].try_into()?),
            terminal_frontier_digest: bytes[216..248].try_into()?,
            wal_digest: bytes[248..280].try_into()?,
        };
        ensure!(
            boundary.sealed_end <= max_segment_bytes,
            "v7 PITR sealed image exceeds the persisted segment limit"
        );
        ensure!(
            count <= v7_max_entry_count(boundary.sealed_end)?,
            "v7 PITR seal entry count exceeds its sealed image capacity"
        );
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(count)
            .map_err(|error| anyhow::anyhow!("reserve v7 PITR seal entries: {error}"))?;
        let mut offset = V7_HEADER_BYTES;
        for _ in 0..count {
            entries.push(V7SealEntry {
                ticket: u64::from_be_bytes(bytes[offset..offset + 8].try_into()?),
                first_data_offset: u64::from_be_bytes(bytes[offset + 8..offset + 16].try_into()?),
                commit_ts: u64::from_be_bytes(bytes[offset + 16..offset + 24].try_into()?),
                recorded_at: RecordedAt {
                    secs: i64::from_be_bytes(bytes[offset + 24..offset + 32].try_into()?),
                    nanos: u32::from_be_bytes(bytes[offset + 32..offset + 36].try_into()?),
                },
            });
            ensure!(
                bytes[offset + 36..offset + 40]
                    .iter()
                    .all(|byte| *byte == 0),
                "nonzero v7 PITR seal index reserved field"
            );
            offset += V7_ENTRY_BYTES;
        }
        ensure!(
            u64::from_be_bytes(bytes[288..296].try_into()?)
                == entries.first().map_or(0, |entry| entry.commit_ts)
                && u64::from_be_bytes(bytes[296..304].try_into()?)
                    == entries.last().map_or(0, |entry| entry.commit_ts),
            "v7 PITR seal commit range mismatch"
        );
        let seal = Self {
            header,
            boundary,
            entries,
        };
        seal.validate()?;

        Ok(seal)
    }

    /// Verify the sidecar against a frozen v7 WAL image, including the terminal
    /// FRONTIER, complete physical digest, and every ticket/index entry.
    pub(crate) fn verify_wal(&self, wal: &[u8]) -> Result<()> {
        self.verify_wal_with_batch_visitor(wal, crate::pitr::LIVE_WAL_V5_LIMITS, |_| Ok(()))
    }

    /// Verify the frozen image and decode its ticket-ordered replay batches.
    pub(crate) fn decode_wal_batches(
        &self,
        wal: &[u8],
        limits: WalV5Limits,
    ) -> Result<Vec<WalBatch>> {
        let mut batches = Vec::new();
        self.verify_wal_with_batch_visitor(wal, limits, |batch| {
            batches
                .try_reserve(1)
                .map_err(|error| anyhow::anyhow!("reserve v7 PITR restore batches: {error}"))?;
            batches.push(batch);

            Ok(())
        })?;

        Ok(batches)
    }

    fn verify_wal_with_batch_visitor(
        &self,
        wal: &[u8],
        limits: WalV5Limits,
        visit_batch: impl FnMut(WalBatch) -> Result<()>,
    ) -> Result<()> {
        let mut reader = std::io::Cursor::new(wal);

        self.verify_wal_reader_with_batch_visitor(
            &mut reader,
            u64::try_from(wal.len())?,
            limits,
            visit_batch,
        )
    }

    /// Verify the immutable source image and stream its ticket-ordered batches
    /// from a seekable WAL file. This keeps restart recovery from allocating a
    /// second copy of a potentially large sealed segment.
    pub(crate) fn visit_wal_batches_from_reader<R: Read + Seek>(
        &self,
        reader: &mut R,
        wal_len: u64,
        limits: WalV5Limits,
        visit_batch: impl FnMut(WalBatch) -> Result<()>,
    ) -> Result<()> {
        self.verify_wal_reader_with_batch_visitor(reader, wal_len, limits, visit_batch)
    }

    fn verify_wal_reader_with_batch_visitor<R: Read + Seek>(
        &self,
        reader: &mut R,
        wal_len: u64,
        limits: WalV5Limits,
        mut visit_batch: impl FnMut(WalBatch) -> Result<()>,
    ) -> Result<()> {
        self.validate()?;
        ensure!(
            wal_len == self.boundary.sealed_end,
            "v7 PITR WAL length differs from its immutable seal"
        );
        let mut header_bytes = [0; WAL_V7_HEADER_LEN];
        reader
            .seek(SeekFrom::Start(0))
            .context("seek v7 PITR WAL to its immutable header")?;
        reader
            .read_exact(&mut header_bytes)
            .context("read v7 PITR WAL immutable header")?;
        let header = WalV7Header::decode(&header_bytes)?;
        ensure!(
            header.encode()?.as_slice() == header_bytes && header == self.header,
            "v7 PITR seal identity differs from the WAL header"
        );
        let header_digest = header.digest()?;
        let discovery = discover_frontier_candidates(reader, wal_len, &header_digest)?;
        let selection = select_recovery_candidate_with_limits(
            reader,
            wal_len,
            &discovery,
            WalV7RecoveryAuthority::Sealed {
                predecessor: header.predecessor,
                boundary: self.boundary,
            },
            limits,
        )?;
        ensure!(
            selection.candidate.frame_digest == self.boundary.terminal_frontier_digest,
            "v7 PITR WAL terminal FRONTIER differs from its seal"
        );
        let mut entry_index = 0_usize;
        walk_v7_seal_entries_from_reader(reader, wal_len, header, limits, |entry, batch| {
            ensure!(
                self.entries.get(entry_index) == Some(&entry),
                "v7 PITR WAL batches or seal index differ from the sidecar"
            );
            entry_index = entry_index
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("v7 PITR seal entry index overflows"))?;

            visit_batch(batch)
        })?;
        ensure!(
            entry_index == self.entries.len(),
            "v7 PITR WAL batches or seal index differ from the sidecar"
        );

        Ok(())
    }

    fn validate(&self) -> Result<()> {
        self.boundary.validate()?;
        let active = self.boundary.active;
        ensure!(
            active.timeline_id == self.header.timeline_id.0
                && active.archive_epoch_id == self.header.archive_epoch_id.0
                && active.segment_id == self.header.segment_id.0
                && active.incarnation == self.header.incarnation,
            "v7 PITR seal identity differs from its immutable boundary"
        );
        ensure!(
            self.header.incarnation != [0; 16],
            "v7 PITR seal incarnation is empty"
        );
        let expected_sealed_end = active
            .durable_end
            .checked_add(WAL_V7_FRAME_LEN as u64)
            .ok_or_else(|| anyhow::anyhow!("v7 PITR seal length overflows"))?;
        ensure!(
            self.boundary.sealed_end == expected_sealed_end,
            "v7 PITR seal does not end immediately after its terminal FRONTIER"
        );
        ensure!(
            self.boundary.sealed_end <= crate::wal::MAX_WAL_FILE_SIZE,
            "v7 PITR sealed image exceeds the WAL format limit"
        );
        ensure!(
            self.boundary.wal_digest != [0; 32]
                && self.boundary.terminal_frontier_digest != [0; 32]
                && active.prefix_digest != [0; 32],
            "v7 PITR seal digest is empty"
        );
        ensure!(
            u64::try_from(self.entries.len())? == active.ticket_end,
            "v7 PITR seal index count differs from its terminal ticket"
        );
        ensure!(
            self.entries.len() <= V7_MAX_ENTRY_COUNT,
            "v7 PITR seal index exceeds the WAL format limit"
        );
        ensure!(
            self.entries.len() <= v7_max_entry_count(self.boundary.sealed_end)?,
            "v7 PITR seal index exceeds its sealed image capacity"
        );
        ensure!(
            active.last_commit_ts == self.entries.last().map_or(0, |entry| entry.commit_ts),
            "v7 PITR seal final timestamp differs from its index"
        );
        if active.ticket_end == 0 {
            ensure!(
                self.boundary.sealed_end == 2 * WAL_V7_FRAME_LEN as u64,
                "empty v7 PITR seal has an invalid image length"
            );
            ensure!(
                active.prefix_digest == self.header.digest()?,
                "empty v7 PITR seal prefix digest differs from its header"
            );
        }

        let terminal_offset = self
            .boundary
            .sealed_end
            .checked_sub(WAL_V7_FRAME_LEN as u64)
            .ok_or_else(|| anyhow::anyhow!("v7 PITR terminal offset underflows"))?;
        let mut previous_offset = None;
        let mut previous_commit_ts = 0;
        let mut previous_recorded_at = None;
        for (index, entry) in self.entries.iter().enumerate() {
            ensure!(
                entry.ticket == u64::try_from(index)?,
                "v7 PITR seal tickets are not contiguous"
            );
            ensure!(
                entry.first_data_offset >= (WAL_V7_HEADER_LEN + WAL_V7_FRAME_LEN) as u64
                    && entry
                        .first_data_offset
                        .is_multiple_of(WAL_V7_FRAME_LEN as u64)
                    && entry.first_data_offset < terminal_offset,
                "v7 PITR seal DATA index offset is invalid"
            );
            ensure!(
                previous_offset.is_none_or(|previous| previous < entry.first_data_offset),
                "v7 PITR seal DATA index offsets are not increasing"
            );
            ensure!(
                entry.commit_ts > previous_commit_ts,
                "v7 PITR seal commit timestamps are not increasing"
            );
            ensure!(
                entry.recorded_at.nanos < 1_000_000_000,
                "v7 PITR seal recorded time is invalid"
            );
            ensure!(
                previous_recorded_at.is_none_or(|previous| entry.recorded_at >= previous),
                "v7 PITR seal recorded times are decreasing"
            );
            previous_offset = Some(entry.first_data_offset);
            previous_commit_ts = entry.commit_ts;
            previous_recorded_at = Some(entry.recorded_at);
        }
        match self.header.predecessor {
            ChainAnchor::Genesis { archive_epoch_id } => ensure!(
                archive_epoch_id == self.header.archive_epoch_id,
                "v7 PITR seal genesis predecessor epoch mismatch"
            ),
            ChainAnchor::Segment(anchor) => ensure!(
                anchor.wal_digest != [0; 32] && anchor.seal_digest != [0; 32],
                "v7 PITR seal predecessor digest is empty"
            ),
        }

        Ok(())
    }
}

/// One ticket's immutable v8 seal-index entry.
///
/// The 4 trailing bytes (previously reserved zero) encode `packed_record_index`:
/// - `[0, 0, 0, 0]` => `None` (standalone `kind = 1` DATA batch)
/// - `[1, 0, hi, lo]` => `Some(u16::from_be_bytes([hi, lo]))` (record inside a `kind = 3` page)
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct V8SealEntry {
    pub(crate) ticket: u64,
    pub(crate) first_data_offset: u64,
    pub(crate) packed_record_index: Option<u16>,
    pub(crate) commit_ts: u64,
    pub(crate) recorded_at: RecordedAt,
}

/// Persisted v8 seal metadata. The codec is deliberately separate from
/// `V7Seal`: v8's prefix digest is BLAKE3-derived and cannot be interpreted
/// under the v7 SHA-256 rules.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct V8Seal {
    pub(crate) header: crate::wal::v8::codec::WalV8Header,
    pub(crate) boundary: ImmutableBoundary,
    pub(crate) entries: Vec<V8SealEntry>,
}

impl V8Seal {
    pub(crate) fn encoded_len_for_entry_count(entry_count: u64) -> Result<u64> {
        let entry_count = usize::try_from(entry_count)?;

        u64::try_from(v8_max_seal_bytes(entry_count)?).map_err(Into::into)
    }

    /// Bound the temporary memory needed to rebuild and encode an Active v8
    /// seal before its Sealing intent becomes durable.
    pub(crate) fn preparation_memory_bytes(sealed_end: u64, ticket_end: u64) -> Result<u64> {
        Self::validation_memory_bytes_for_flags(sealed_end, ticket_end, 0)
    }

    pub(crate) fn seal_read_buf_bytes(image_bytes: u64) -> usize {
        V8_SEAL_READ_BUF_BYTES.min(usize::try_from(image_bytes).unwrap_or(V8_SEAL_READ_BUF_BYTES))
    }

    pub(crate) fn preparation_memory_bytes_for_flags(
        sealed_end: u64,
        ticket_end: u64,
        flags: u16,
    ) -> Result<u64> {
        let base = Self::validation_memory_bytes_for_flags(sealed_end, ticket_end, flags)?;
        let reader_buf = u64::try_from(Self::seal_read_buf_bytes(sealed_end))?;
        base.checked_add(reader_buf)
            .ok_or_else(|| anyhow::anyhow!("v8 seal preparation workspace overflows"))
    }

    pub(crate) fn max_entry_count_for_flags(max_segment_bytes: u64, flags: u16) -> Result<usize> {
        v8_max_entry_count_for_flags(max_segment_bytes, flags)
    }

    pub(crate) fn max_preparation_memory_bytes_for_flags(
        max_segment_bytes: u64,
        flags: u16,
    ) -> Result<u64> {
        let base = Self::max_validation_memory_bytes_for_flags(max_segment_bytes, flags)?;
        let reader_buf = u64::try_from(Self::seal_read_buf_bytes(max_segment_bytes))?;
        base.checked_add(reader_buf)
            .ok_or_else(|| anyhow::anyhow!("v8 seal max preparation workspace overflows"))
    }

    pub(crate) fn max_encoded_len(max_segment_bytes: u64) -> Result<usize> {
        Self::max_encoded_len_for_flags(max_segment_bytes, 0)
    }

    pub(crate) fn max_encoded_len_for_flags(max_segment_bytes: u64, flags: u16) -> Result<usize> {
        let minimum = crate::wal::v8::WAL_V8_HEADER_LEN
            .checked_add(crate::wal::v8::codec::WAL_V8_FRAME_LEN)
            .ok_or_else(|| anyhow::anyhow!("v8 PITR seal minimum length overflows"))?;
        ensure!(
            max_segment_bytes >= u64::try_from(minimum)?,
            "persisted v8 PITR segment limit is too small"
        );
        ensure!(
            max_segment_bytes <= crate::wal::MAX_WAL_FILE_SIZE,
            "persisted v8 PITR segment limit exceeds the WAL format limit"
        );

        v8_max_seal_bytes(v8_max_entry_count_for_flags(max_segment_bytes, flags)?)
    }

    /// Conservatively estimate the peak memory for strict validation of a
    /// frozen v8 image with `flags = 0`.
    pub(crate) fn validation_memory_bytes(sealed_end: u64, ticket_end: u64) -> Result<u64> {
        Self::validation_memory_bytes_for_flags(sealed_end, ticket_end, 0)
    }

    /// Conservatively estimate the peak memory for strict validation of a
    /// frozen v8 image, accounting for `WAL_V8_HEADER_FLAG_PACKED_DATA` density.
    pub(crate) fn validation_memory_bytes_for_flags(
        sealed_end: u64,
        ticket_end: u64,
        flags: u16,
    ) -> Result<u64> {
        let header_len = crate::wal::v8::WAL_V8_HEADER_LEN as u64;
        let frame_len = WAL_V8_FRAME_LEN as u64;
        ensure!(
            sealed_end >= header_len + frame_len
                && sealed_end <= crate::wal::MAX_WAL_FILE_SIZE
                && sealed_end.is_multiple_of(frame_len),
            "v8 seal validation image length is outside its bounds"
        );

        let frame_count = (sealed_end - header_len) / frame_len;
        let maximum_data_frames = frame_count.saturating_sub(2);
        let max_tickets = u64::try_from(v8_max_entry_count_for_flags(sealed_end, flags)?)?;
        ensure!(
            ticket_end <= max_tickets,
            "v8 seal ticket count exceeds its physical DATA-frame bound"
        );

        let max_batch_bytes = maximum_data_frames
            .checked_mul(crate::wal::v8::codec::WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY as u64)
            .ok_or_else(|| anyhow::anyhow!("v8 seal batch workspace overflows"))?
            .min(u64::try_from(
                crate::wal::v8::codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN
                    .checked_add(crate::pitr::LIVE_WAL_V5_LIMITS.max_batch_data_bytes)
                    .ok_or_else(|| anyhow::anyhow!("v8 seal batch limit overflows"))?,
            )?);
        let max_entry_count = usize::try_from(
            max_batch_bytes
                .saturating_sub(crate::wal::v8::codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN as u64)
                / 6,
        )?
        .min(crate::pitr::LIVE_WAL_V5_LIMITS.max_entry_count);
        let batch_decode_workspace = max_batch_bytes
            .checked_mul(3)
            .and_then(|bytes| {
                u64::try_from(max_entry_count)
                    .ok()
                    .and_then(|count| count.checked_mul(256))
                    .and_then(|entries| bytes.checked_add(entries))
            })
            .ok_or_else(|| anyhow::anyhow!("v8 seal decode workspace overflows"))?;

        // Retain candidates per frame plus per-ticket prefix checkpoints
        // (including generation zero) with 2x Vec capacity doubling headroom.
        const _: () = assert!(2 * crate::wal::v8::recovery::WAL_V8_PREFIX_CHECKPOINT_BYTES <= 256);
        let recovery_scan_workspace = frame_count
            .checked_mul(1024)
            .and_then(|bytes| {
                ticket_end
                    .checked_add(1)
                    .and_then(|count| count.checked_mul(256))
                    .and_then(|tickets| bytes.checked_add(tickets))
            })
            .and_then(|bytes| bytes.checked_add(64 * 1024))
            .ok_or_else(|| anyhow::anyhow!("v8 seal recovery workspace overflows"))?;

        let entry_count = usize::try_from(ticket_end)?;
        let seal_entry_workspace = entry_count
            .checked_mul(
                3usize
                    .checked_mul(std::mem::size_of::<V8SealEntry>())
                    .and_then(|bytes| bytes.checked_add(V8_ENTRY_BYTES))
                    .ok_or_else(|| anyhow::anyhow!("v8 seal index workspace overflows"))?,
            )
            .ok_or_else(|| anyhow::anyhow!("v8 seal index workspace overflows"))?;
        let ticket_index_bytes = ticket_end
            .checked_mul(u64::try_from(std::mem::size_of::<
                crate::wal::v8::recovery::WalV8SealTicket,
            >())?)
            .ok_or_else(|| anyhow::anyhow!("v8 seal ticket-index workspace overflows"))?;
        let sidecar_bytes = Self::encoded_len_for_entry_count(ticket_end)?
            .checked_add(u64::try_from(2 * V8_HEADER_BYTES)?)
            .ok_or_else(|| anyhow::anyhow!("v8 seal sidecar workspace overflows"))?;

        batch_decode_workspace
            .checked_add(recovery_scan_workspace)
            .and_then(|bytes| {
                u64::try_from(seal_entry_workspace)
                    .ok()
                    .and_then(|index_bytes| bytes.checked_add(index_bytes))
            })
            .and_then(|bytes| bytes.checked_add(ticket_index_bytes))
            .and_then(|bytes| bytes.checked_add(sidecar_bytes))
            .ok_or_else(|| anyhow::anyhow!("v8 seal validation workspace overflows"))
    }

    /// Bound the temporary memory needed to validate any Active v8 image
    /// within the configured segment limit (`flags = 0`).
    pub(crate) fn max_validation_memory_bytes(max_segment_bytes: u64) -> Result<u64> {
        Self::max_validation_memory_bytes_for_flags(max_segment_bytes, 0)
    }

    pub(crate) fn max_validation_memory_bytes_for_flags(
        max_segment_bytes: u64,
        flags: u16,
    ) -> Result<u64> {
        let minimum = crate::wal::v8::WAL_V8_HEADER_LEN
            .checked_add(crate::wal::v8::codec::WAL_V8_FRAME_LEN)
            .ok_or_else(|| anyhow::anyhow!("v8 PITR minimum image length overflows"))?;
        ensure!(
            max_segment_bytes >= u64::try_from(minimum)?,
            "persisted v8 PITR segment limit is too small"
        );
        ensure!(
            max_segment_bytes <= crate::wal::MAX_WAL_FILE_SIZE,
            "persisted v8 PITR segment limit exceeds the WAL format limit"
        );
        let frame_len = u64::try_from(crate::wal::v8::codec::WAL_V8_FRAME_LEN)?;
        let max_sealable_end = max_segment_bytes - max_segment_bytes % frame_len;
        let maximum_ticket_end =
            u64::try_from(v8_max_entry_count_for_flags(max_sealable_end, flags)?)?;

        Self::validation_memory_bytes_for_flags(max_sealable_end, maximum_ticket_end, flags)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let body_len = self
            .entries
            .len()
            .checked_mul(V8_ENTRY_BYTES)
            .ok_or_else(|| anyhow::anyhow!("v8 PITR seal index length overflows"))?;
        let total_len = V8_HEADER_BYTES
            .checked_add(body_len)
            .ok_or_else(|| anyhow::anyhow!("v8 PITR seal length overflows"))?;
        let mut output = vec![0_u8; total_len];
        output[..8].copy_from_slice(V8_MAGIC);
        output[8..10].copy_from_slice(&V8_VERSION.to_be_bytes());
        output[10..12].copy_from_slice(&(V8_HEADER_BYTES as u16).to_be_bytes());
        ensure!(
            self.header.flags & !crate::wal::v8::codec::WAL_V8_HEADER_KNOWN_FLAGS == 0,
            "unknown v8 PITR seal WAL header flags"
        );
        output[12..14].copy_from_slice(&crate::wal::format::WAL_FORMAT_VERSION_V8.to_be_bytes());
        output[14..16].copy_from_slice(&self.header.flags.to_be_bytes());
        output[16..32].copy_from_slice(&self.header.timeline_id.0);
        output[32..48].copy_from_slice(&self.header.archive_epoch_id.0);
        output[48..56].copy_from_slice(&self.header.segment_id.0.to_be_bytes());
        match self.header.predecessor {
            ChainAnchor::Genesis { archive_epoch_id } => ensure!(
                archive_epoch_id == self.header.archive_epoch_id,
                "v8 seal genesis predecessor epoch mismatch"
            ),
            ChainAnchor::Segment(anchor) => {
                output[56] = 1;
                output[64..72].copy_from_slice(&anchor.segment_id.0.to_be_bytes());
                output[72..104].copy_from_slice(&anchor.wal_digest);
                output[104..136].copy_from_slice(&anchor.seal_digest);
            }
        }
        output[136..152].copy_from_slice(&self.header.incarnation);
        output[152..160].copy_from_slice(&self.boundary.active.ticket_end.to_be_bytes());
        output[160..168].copy_from_slice(&self.boundary.active.durable_end.to_be_bytes());
        output[168..176].copy_from_slice(&self.boundary.active.last_commit_ts.to_be_bytes());
        output[176..208].copy_from_slice(&self.boundary.active.prefix_digest);
        output[208..216].copy_from_slice(&self.boundary.sealed_end.to_be_bytes());
        output[216..248].copy_from_slice(&self.boundary.terminal_frontier_digest);
        output[248..280].copy_from_slice(&self.boundary.wal_digest);
        let count = u64::try_from(self.entries.len())?;
        output[280..288].copy_from_slice(&count.to_be_bytes());
        output[288..296].copy_from_slice(
            &self
                .entries
                .first()
                .map_or(0, |entry| entry.commit_ts)
                .to_be_bytes(),
        );
        output[296..304].copy_from_slice(
            &self
                .entries
                .last()
                .map_or(0, |entry| entry.commit_ts)
                .to_be_bytes(),
        );
        output[304..312].copy_from_slice(&u64::try_from(body_len)?.to_be_bytes());

        let mut offset = V8_HEADER_BYTES;
        for entry in &self.entries {
            output[offset..offset + 8].copy_from_slice(&entry.ticket.to_be_bytes());
            output[offset + 8..offset + 16].copy_from_slice(&entry.first_data_offset.to_be_bytes());
            output[offset + 16..offset + 24].copy_from_slice(&entry.commit_ts.to_be_bytes());
            output[offset + 24..offset + 32].copy_from_slice(&entry.recorded_at.secs.to_be_bytes());
            output[offset + 32..offset + 36]
                .copy_from_slice(&entry.recorded_at.nanos.to_be_bytes());
            if let Some(packed_index) = entry.packed_record_index {
                output[offset + 36] = 1;
                output[offset + 37] = 0;
                output[offset + 38..offset + 40].copy_from_slice(&packed_index.to_be_bytes());
            }
            offset += V8_ENTRY_BYTES;
        }
        let index_crc = crc32fast::hash(&output[V8_HEADER_BYTES..]);
        output[312..316].copy_from_slice(&index_crc.to_be_bytes());
        let header_crc = crc32fast::hash(&output[8..316]);
        output[316..320].copy_from_slice(&header_crc.to_be_bytes());

        Ok(output)
    }

    pub(crate) fn decode(bytes: &[u8], max_segment_bytes: u64) -> Result<Self> {
        let max_possible_sidecar_bytes = Self::max_encoded_len_for_flags(
            max_segment_bytes,
            crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA,
        )?;
        ensure!(
            bytes.len() <= max_possible_sidecar_bytes,
            "v8 PITR seal exceeds the persisted segment sidecar limit"
        );
        ensure!(bytes.len() >= V8_HEADER_BYTES, "v8 PITR seal is truncated");
        ensure!(&bytes[..8] == V8_MAGIC, "invalid v8 PITR seal magic");
        ensure!(
            u16::from_be_bytes(bytes[8..10].try_into()?) == V8_VERSION,
            "unsupported v8 PITR seal version"
        );
        ensure!(
            u16::from_be_bytes(bytes[10..12].try_into()?) as usize == V8_HEADER_BYTES,
            "invalid v8 PITR seal header length"
        );
        ensure!(
            u16::from_be_bytes(bytes[12..14].try_into()?)
                == crate::wal::format::WAL_FORMAT_VERSION_V8,
            "invalid v8 PITR seal WAL format"
        );
        let header_flags = u16::from_be_bytes(bytes[14..16].try_into()?);
        ensure!(
            header_flags & !crate::wal::v8::codec::WAL_V8_HEADER_KNOWN_FLAGS == 0,
            "unknown v8 PITR seal WAL header flags"
        );
        let max_sidecar_bytes = Self::max_encoded_len_for_flags(max_segment_bytes, header_flags)?;
        ensure!(
            bytes.len() <= max_sidecar_bytes,
            "v8 PITR seal exceeds the persisted segment sidecar limit"
        );
        ensure!(
            bytes[57..64].iter().all(|byte| *byte == 0),
            "nonzero v8 PITR seal reserved field"
        );
        ensure!(
            crc32fast::hash(&bytes[8..316]) == u32::from_be_bytes(bytes[316..320].try_into()?),
            "v8 PITR seal header checksum mismatch"
        );

        let max_entry_count = v8_max_entry_count_for_flags(max_segment_bytes, header_flags)?;
        let count = usize::try_from(u64::from_be_bytes(bytes[280..288].try_into()?))?;
        ensure!(
            count <= max_entry_count,
            "v8 PITR seal entry count exceeds the persisted segment limit"
        );
        let body_len = count
            .checked_mul(V8_ENTRY_BYTES)
            .ok_or_else(|| anyhow::anyhow!("v8 PITR seal index length overflows"))?;
        ensure!(
            u64::from_be_bytes(bytes[304..312].try_into()?) == u64::try_from(body_len)?,
            "v8 PITR seal index length field mismatch"
        );
        let total_len = V8_HEADER_BYTES
            .checked_add(body_len)
            .ok_or_else(|| anyhow::anyhow!("v8 PITR seal length overflows"))?;
        ensure!(bytes.len() == total_len, "v8 PITR seal length mismatch");
        ensure!(
            crc32fast::hash(&bytes[V8_HEADER_BYTES..])
                == u32::from_be_bytes(bytes[312..316].try_into()?),
            "v8 PITR seal index checksum mismatch"
        );

        let timeline_id = crate::pitr::TimelineId(bytes[16..32].try_into()?);
        let archive_epoch_id = crate::pitr::ArchiveEpochId(bytes[32..48].try_into()?);
        let segment_id = crate::pitr::SegmentId(u64::from_be_bytes(bytes[48..56].try_into()?));
        let predecessor = match bytes[56] {
            0 => {
                ensure!(
                    bytes[64..136].iter().all(|byte| *byte == 0),
                    "nonzero v8 seal genesis predecessor fields"
                );
                ChainAnchor::Genesis { archive_epoch_id }
            }
            1 => ChainAnchor::Segment(crate::pitr::SegmentAnchor {
                segment_id: crate::pitr::SegmentId(u64::from_be_bytes(bytes[64..72].try_into()?)),
                wal_digest: bytes[72..104].try_into()?,
                seal_digest: bytes[104..136].try_into()?,
            }),
            _ => anyhow::bail!("unknown v8 PITR seal predecessor kind"),
        };
        let header = crate::wal::v8::codec::WalV8Header {
            timeline_id,
            archive_epoch_id,
            segment_id,
            predecessor,
            incarnation: bytes[136..152].try_into()?,
            flags: header_flags,
        };
        let active = ActiveBoundary {
            timeline_id: timeline_id.0,
            archive_epoch_id: archive_epoch_id.0,
            segment_id: segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: header_flags,
            ticket_end: u64::from_be_bytes(bytes[152..160].try_into()?),
            durable_end: u64::from_be_bytes(bytes[160..168].try_into()?),
            last_commit_ts: u64::from_be_bytes(bytes[168..176].try_into()?),
            prefix_digest: bytes[176..208].try_into()?,
        };
        let boundary = ImmutableBoundary {
            active,
            sealed_end: u64::from_be_bytes(bytes[208..216].try_into()?),
            terminal_frontier_digest: bytes[216..248].try_into()?,
            wal_digest: bytes[248..280].try_into()?,
        };
        ensure!(
            boundary.sealed_end <= max_segment_bytes,
            "v8 PITR sealed image exceeds the persisted segment limit"
        );
        ensure!(
            count <= v8_max_entry_count_for_flags(boundary.sealed_end, header_flags)?,
            "v8 PITR seal entry count exceeds its sealed image capacity"
        );

        let mut entries = Vec::new();
        entries
            .try_reserve_exact(count)
            .map_err(|error| anyhow::anyhow!("reserve v8 PITR seal entries: {error}"))?;
        let mut offset = V8_HEADER_BYTES;
        for _ in 0..count {
            let packed_record_index = match bytes[offset + 36] {
                0 => {
                    ensure!(
                        bytes[offset + 37..offset + 40]
                            .iter()
                            .all(|byte| *byte == 0),
                        "nonzero v8 PITR seal index reserved field"
                    );
                    None
                }
                1 => {
                    ensure!(
                        bytes[offset + 37] == 0,
                        "nonzero v8 PITR seal index reserved field"
                    );
                    ensure!(
                        header.supports_packed_data(),
                        "v8 PITR seal packed record index requires PACKED_DATA header flag"
                    );
                    Some(u16::from_be_bytes(
                        bytes[offset + 38..offset + 40].try_into()?,
                    ))
                }
                _ => anyhow::bail!("invalid v8 PITR seal index packed marker"),
            };
            entries.push(V8SealEntry {
                ticket: u64::from_be_bytes(bytes[offset..offset + 8].try_into()?),
                first_data_offset: u64::from_be_bytes(bytes[offset + 8..offset + 16].try_into()?),
                packed_record_index,
                commit_ts: u64::from_be_bytes(bytes[offset + 16..offset + 24].try_into()?),
                recorded_at: RecordedAt {
                    secs: i64::from_be_bytes(bytes[offset + 24..offset + 32].try_into()?),
                    nanos: u32::from_be_bytes(bytes[offset + 32..offset + 36].try_into()?),
                },
            });
            offset += V8_ENTRY_BYTES;
        }
        ensure!(
            u64::from_be_bytes(bytes[288..296].try_into()?)
                == entries.first().map_or(0, |entry| entry.commit_ts)
                && u64::from_be_bytes(bytes[296..304].try_into()?)
                    == entries.last().map_or(0, |entry| entry.commit_ts),
            "v8 PITR seal commit range mismatch"
        );
        let seal = Self {
            header,
            boundary,
            entries,
        };
        seal.validate()?;

        Ok(seal)
    }

    fn validate(&self) -> Result<()> {
        use crate::wal::v8::codec::WAL_V8_FRAME_LEN;

        self.boundary.validate()?;
        let active = self.boundary.active;
        ensure!(
            active.timeline_id == self.header.timeline_id.0
                && active.archive_epoch_id == self.header.archive_epoch_id.0
                && active.segment_id == self.header.segment_id.0
                && active.incarnation == self.header.incarnation
                && active.wal_header_flags == self.header.flags,
            "v8 PITR seal identity differs from its immutable boundary"
        );
        ensure!(
            self.header.incarnation != [0; 16],
            "v8 PITR seal incarnation is empty"
        );
        let expected_sealed_end = active
            .durable_end
            .checked_add(WAL_V8_FRAME_LEN as u64)
            .ok_or_else(|| anyhow::anyhow!("v8 PITR seal length overflows"))?;
        ensure!(
            self.boundary.sealed_end == expected_sealed_end,
            "v8 PITR seal does not end immediately after its terminal FRONTIER"
        );
        ensure!(
            self.boundary.sealed_end <= crate::wal::MAX_WAL_FILE_SIZE,
            "v8 PITR sealed image exceeds the WAL format limit"
        );
        ensure!(
            self.boundary.wal_digest != [0; 32]
                && self.boundary.terminal_frontier_digest != [0; 32]
                && active.prefix_digest != [0; 32],
            "v8 PITR seal digest is empty"
        );
        ensure!(
            u64::try_from(self.entries.len())? == active.ticket_end,
            "v8 PITR seal index count differs from its terminal ticket"
        );
        ensure!(
            self.entries.len()
                <= v8_max_entry_count_for_flags(self.boundary.sealed_end, self.header.flags)?,
            "v8 PITR seal index exceeds its sealed image capacity"
        );
        ensure!(
            active.last_commit_ts == self.entries.last().map_or(0, |entry| entry.commit_ts),
            "v8 PITR seal final timestamp differs from its index"
        );
        if active.ticket_end == 0 {
            ensure!(
                self.boundary.sealed_end
                    == (crate::wal::v8::WAL_V8_HEADER_LEN + WAL_V8_FRAME_LEN) as u64,
                "empty v8 PITR seal has an invalid image length"
            );
            ensure!(
                active.prefix_digest == self.header.initial_prefix_digest()?,
                "empty v8 PITR seal prefix digest differs from its header"
            );
        }

        let terminal_offset = self
            .boundary
            .sealed_end
            .checked_sub(WAL_V8_FRAME_LEN as u64)
            .ok_or_else(|| anyhow::anyhow!("v8 PITR terminal offset underflows"))?;
        let mut previous_offset: Option<u64> = None;
        let mut previous_packed_index: Option<u16> = None;
        let mut previous_commit_ts = 0;
        let mut previous_recorded_at = None;
        for (index, entry) in self.entries.iter().enumerate() {
            ensure!(
                entry.ticket == u64::try_from(index)?,
                "v8 PITR seal tickets are not contiguous"
            );
            ensure!(
                entry.first_data_offset
                    >= (crate::wal::v8::WAL_V8_HEADER_LEN + WAL_V8_FRAME_LEN) as u64
                    && entry
                        .first_data_offset
                        .is_multiple_of(WAL_V8_FRAME_LEN as u64)
                    && entry.first_data_offset < terminal_offset,
                "v8 PITR seal DATA index offset is invalid"
            );
            if !self.header.supports_packed_data() {
                ensure!(
                    entry.packed_record_index.is_none(),
                    "v8 PITR seal packed record index requires PACKED_DATA header flag"
                );
            }
            if let Some(packed_index) = entry.packed_record_index {
                ensure!(
                    usize::from(packed_index)
                        < crate::wal::v8::codec::WAL_V8_PACKED_MAX_RECORDS_PER_FRAME,
                    "v8 PITR seal packed record index out of bounds"
                );
            }
            match previous_offset {
                None => ensure!(
                    matches!(entry.packed_record_index, None | Some(0)),
                    "v8 PITR seal first packed record index must be zero"
                ),
                Some(prev_offset) if entry.first_data_offset == prev_offset => {
                    let prev_idx = previous_packed_index
                        .context("v8 PITR seal repeats offset for non-packed entry")?;
                    let cur_idx = entry
                        .packed_record_index
                        .context("v8 PITR seal mixes packed and non-packed entries at offset")?;
                    ensure!(
                        cur_idx == prev_idx.saturating_add(1),
                        "v8 PITR seal packed record indices are not contiguous"
                    );
                }
                Some(prev_offset) if entry.first_data_offset > prev_offset => {
                    if let Some(prev_idx) = previous_packed_index {
                        ensure!(
                            prev_idx >= 1,
                            "v8 PITR seal packed page must contain at least two records"
                        );
                    }
                    ensure!(
                        matches!(entry.packed_record_index, None | Some(0)),
                        "v8 PITR seal new packed page must start at record index zero"
                    );
                }
                Some(_) => anyhow::bail!("v8 PITR seal DATA index offsets are decreasing"),
            }
            ensure!(
                entry.commit_ts > previous_commit_ts,
                "v8 PITR seal commit timestamps are not increasing"
            );
            ensure!(
                entry.recorded_at.nanos < 1_000_000_000,
                "v8 PITR seal recorded time is invalid"
            );
            ensure!(
                previous_recorded_at.is_none_or(|previous| entry.recorded_at >= previous),
                "v8 PITR seal recorded times are decreasing"
            );
            previous_offset = Some(entry.first_data_offset);
            previous_packed_index = entry.packed_record_index;
            previous_commit_ts = entry.commit_ts;
            previous_recorded_at = Some(entry.recorded_at);
        }
        if let Some(last_idx) = previous_packed_index {
            ensure!(
                last_idx >= 1,
                "v8 PITR seal packed page must contain at least two records"
            );
        }
        match self.header.predecessor {
            ChainAnchor::Genesis { archive_epoch_id } => ensure!(
                archive_epoch_id == self.header.archive_epoch_id,
                "v8 PITR seal genesis predecessor epoch mismatch"
            ),
            ChainAnchor::Segment(anchor) => ensure!(
                anchor.wal_digest != [0; 32] && anchor.seal_digest != [0; 32],
                "v8 PITR seal predecessor digest is empty"
            ),
        }

        Ok(())
    }

    /// Verify the complete frozen WAL image against this sidecar.
    pub(crate) fn verify_wal(&self, wal: &[u8]) -> Result<()> {
        let mut reader = std::io::Cursor::new(wal);

        self.verify_wal_from_reader(&mut reader, u64::try_from(wal.len())?)
    }

    /// Verify a frozen WAL image without allocating a second copy of it.
    pub(crate) fn verify_wal_from_reader<R: Read + Seek>(
        &self,
        reader: &mut R,
        wal_len: u64,
    ) -> Result<()> {
        self.validate()?;
        ensure!(
            wal_len == self.boundary.sealed_end,
            "v8 PITR WAL length differs from its immutable seal"
        );
        let (verified, encoded) = build_v8_seal_from_reader(
            reader,
            wal_len,
            self.boundary.active,
            self.header.predecessor,
        )?;
        ensure!(
            verified == *self && encoded == self.encode()?,
            "v8 PITR WAL does not match its immutable seal"
        );

        Ok(())
    }

    /// Decode and visit ticket-ordered replay batches from a strictly verified
    /// frozen v8 WAL image. The seal index and terminal frontier are checked
    /// against the same recovery selection that supplies the batches.
    pub(crate) fn visit_wal_batches_from_reader<R: Read + Seek>(
        &self,
        reader: &mut R,
        wal_len: u64,
        limits: WalV5Limits,
        visit_batch: impl FnMut(WalBatch) -> Result<()>,
    ) -> Result<()> {
        use crate::wal::v8::{
            codec::WAL_V8_FRAME_LEN,
            recovery::{
                discover_frontier_candidates, replay_selected_batches,
                select_sealed_candidate_for_index,
            },
        };

        self.validate()?;
        ensure!(
            wal_len == self.boundary.sealed_end,
            "v8 PITR WAL length differs from its immutable seal"
        );

        let mut header_bytes = [0; crate::wal::v8::WAL_V8_HEADER_LEN];
        reader
            .seek(SeekFrom::Start(0))
            .context("seek v8 PITR WAL to its immutable header")?;
        reader
            .read_exact(&mut header_bytes)
            .context("read v8 PITR WAL immutable header")?;
        let header = WalV8Header::decode(&header_bytes)?;
        ensure!(
            header.encode()?.as_slice() == header_bytes && header == self.header,
            "v8 PITR seal identity differs from the WAL header"
        );

        let physical_header_digest = header.physical_digest()?;
        let initial_prefix_digest = header.initial_prefix_digest()?;
        let discovery = discover_frontier_candidates(
            reader,
            wal_len,
            &physical_header_digest,
            &initial_prefix_digest,
        )?;
        let (selection, tickets) = select_sealed_candidate_for_index(
            reader,
            wal_len,
            &discovery,
            &[self.boundary.active],
            header.predecessor,
            limits,
        )?;
        let terminal_offset = self
            .boundary
            .sealed_end
            .checked_sub(u64::try_from(WAL_V8_FRAME_LEN)?)
            .context("v8 terminal FRONTIER offset underflows")?;
        ensure!(
            selection.header == self.header
                && selection.active_boundary == self.boundary.active
                && selection.candidate.frame_offset == terminal_offset
                && selection.candidate.frame_digest == self.boundary.terminal_frontier_digest
                && u64::try_from(tickets.len())? == self.boundary.active.ticket_end
                && tickets.len() == self.entries.len(),
            "v8 PITR terminal FRONTIER differs from its immutable seal"
        );

        for (index, (ticket, entry)) in tickets.iter().zip(&self.entries).enumerate() {
            let expected_ticket = u64::try_from(index)?;
            ensure!(
                entry.ticket == expected_ticket
                    && ticket.first_data_offset == entry.first_data_offset
                    && ticket.packed_record_index == entry.packed_record_index
                    && ticket.commit_ts == entry.commit_ts
                    && ticket.recorded_at == entry.recorded_at,
                "v8 PITR WAL batches or seal index differ from the sidecar"
            );
        }
        ensure!(
            digest_v8_prefix(reader, wal_len)? == self.boundary.wal_digest,
            "v8 PITR WAL digest differs from its immutable seal"
        );

        replay_selected_batches(reader, &selection, &tickets, limits, visit_batch)
    }

    /// Decode ticket-ordered replay batches from a strictly verified frozen
    /// v8 WAL image.
    pub(crate) fn decode_wal_batches(
        &self,
        wal: &[u8],
        limits: WalV5Limits,
    ) -> Result<Vec<WalBatch>> {
        let mut reader = std::io::Cursor::new(wal);
        let mut batches = Vec::new();
        self.visit_wal_batches_from_reader(
            &mut reader,
            u64::try_from(wal.len())?,
            limits,
            |batch| {
                batches
                    .try_reserve(1)
                    .map_err(|error| anyhow::anyhow!("reserve v8 PITR restore batches: {error}"))?;
                batches.push(batch);

                Ok(())
            },
        )?;

        Ok(batches)
    }
}

#[derive(Clone, Copy, Debug)]
struct IncrementalV8Checkpoint {
    data_start: u64,
    data_end: u64,
    last_commit_ts: u64,
    prefix_digest: [u8; 32],
}

/// Single-pass streaming builder for a strict V8 PITR seal.
///
/// Advances incrementally over durable 4 KiB-aligned prefixes, updating the
/// physical SHA-256 WAL digest, logical prefix chain, and compact seal ticket
/// index without rescanning already-processed bytes. Committed checkpoints are
/// drained from the front of the queue whenever a validated `FRONTIER` advances
/// `last_frontier.ticket_end`.
pub(crate) struct V8IncrementalSealState {
    header: WalV8Header,
    physical_header_digest: [u8; 32],
    initial_prefix_digest: [u8; 32],
    wal_hasher: Sha256,
    cursor: u64,
    last_frontier: crate::wal::v8::codec::WalV8Frontier,
    last_frontier_offset: u64,
    last_frontier_digest: [u8; 32],
    base_checkpoint_ticket: u64,
    checkpoints: VecDeque<IncrementalV8Checkpoint>,
    last_recorded_at: Option<RecordedAt>,
    entries: Vec<V8SealEntry>,
    limits: crate::pitr::WalV5Limits,
    failed: bool,
}

impl V8IncrementalSealState {
    pub(crate) fn new<R: Read + Seek>(
        reader: &mut R,
        expected_predecessor: ChainAnchor,
        limits: crate::pitr::WalV5Limits,
    ) -> Result<Self> {
        use crate::wal::v8::codec::{
            WalV8FrameKind, WalV8Frontier, decode_frame_structural,
            encode_generation_zero_frontier, frame_record_digest,
        };

        let limits = limits.validate()?;
        let header_len = crate::wal::v8::WAL_V8_HEADER_LEN as u64;
        let frame_len = WAL_V8_FRAME_LEN as u64;

        reader
            .seek(SeekFrom::Start(0))
            .context("seek v8 WAL header for incremental seal")?;
        let mut header_bytes = [0_u8; crate::wal::v8::WAL_V8_HEADER_LEN];
        reader
            .read_exact(&mut header_bytes)
            .context("read v8 WAL header for incremental seal")?;
        let header = WalV8Header::decode(&header_bytes)?;
        ensure!(
            header.encode()?.as_slice() == header_bytes,
            "v8 PITR WAL header is not canonical"
        );
        ensure!(
            header.predecessor == expected_predecessor,
            "v8 PITR WAL predecessor differs from the manifest"
        );
        let physical_header_digest = header.physical_digest()?;
        let initial_prefix_digest = header.initial_prefix_digest()?;

        let mut gen_zero_bytes = [0_u8; WAL_V8_FRAME_LEN];
        reader
            .read_exact(&mut gen_zero_bytes)
            .context("read v8 generation-zero FRONTIER for incremental seal")?;
        let gen_zero_frame = decode_frame_structural(
            &gen_zero_bytes,
            header_len,
            &physical_header_digest,
            &initial_prefix_digest,
        )?;
        ensure!(
            gen_zero_frame.kind == WalV8FrameKind::Frontier,
            "v8 initial slot is not a FRONTIER"
        );
        let gen_zero = WalV8Frontier::decode_body(&gen_zero_frame.body)?;
        gen_zero.validate_generation_zero(&initial_prefix_digest, header_len)?;
        let gen_zero_canonical =
            encode_generation_zero_frontier(physical_header_digest, initial_prefix_digest)?;
        ensure!(
            gen_zero_bytes.as_slice() == gen_zero_canonical.as_slice(),
            "v8 generation-zero FRONTIER is not canonical"
        );
        let gen_zero_digest = frame_record_digest(&gen_zero_bytes)?;

        let mut wal_hasher = Sha256::new();
        wal_hasher.update(header_bytes);
        wal_hasher.update(gen_zero_bytes);

        let mut checkpoints = VecDeque::new();
        checkpoints.push_back(IncrementalV8Checkpoint {
            data_start: header_len,
            data_end: header_len,
            last_commit_ts: 0,
            prefix_digest: initial_prefix_digest,
        });

        Ok(Self {
            header,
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
            limits,
            failed: false,
        })
    }

    pub(crate) fn header(&self) -> WalV8Header {
        self.header
    }

    pub(crate) fn cursor(&self) -> u64 {
        self.cursor
    }

    pub(crate) fn entry_count(&self) -> u64 {
        u64::try_from(self.entries.len()).unwrap_or(u64::MAX)
    }

    pub(crate) fn estimated_memory_bytes(&self) -> u64 {
        let entries_bytes = self
            .entries
            .capacity()
            .saturating_mul(std::mem::size_of::<V8SealEntry>());
        let checkpoints_bytes = self
            .checkpoints
            .capacity()
            .saturating_mul(std::mem::size_of::<IncrementalV8Checkpoint>());
        u64::try_from(entries_bytes.saturating_add(checkpoints_bytes)).unwrap_or(u64::MAX)
    }

    /// Compute a conservative upper bound on the peak heap memory required to
    /// advance from `self.cursor` using `byte_budget` up to `durable_end`,
    /// accounting for PackedData ticket density, simultaneous old+new
    /// `Vec`/`VecDeque` allocations during reallocation, packed-page temporary
    /// vecs, and single-batch logical decode scratch (matching
    /// `V8Seal::validation_memory_bytes_for_flags`).
    pub(crate) fn conservative_memory_bound_for_advance(
        &self,
        durable_end: u64,
        byte_budget: u64,
    ) -> Result<u64> {
        let frame_len = WAL_V8_FRAME_LEN as u64;
        let projected_end = self.cursor.saturating_add(byte_budget).min(durable_end);
        let span_frames = projected_end.saturating_sub(self.cursor) / frame_len;
        let per_frame_tickets = if self.header.supports_packed_data() {
            crate::wal::v8::codec::WAL_V8_PACKED_MAX_RECORDS_PER_FRAME as u64
        } else {
            1
        };
        let mut max_new_tickets = span_frames
            .checked_mul(per_frame_tickets)
            .ok_or_else(|| anyhow::anyhow!("v8 incremental seal ticket bound overflows"))?;
        if durable_end > self.cursor && max_new_tickets == 0 {
            // A single multi-fragment batch starting before projected_end can
            // still append one ticket/checkpoint when it finishes.
            max_new_tickets = 1;
        }

        // Old resident capacity remains live while a reallocation allocates a
        // new buffer, so include both old_resident and any new allocation peak.
        let old_resident = self.estimated_memory_bytes();
        let entry_size = u64::try_from(std::mem::size_of::<V8SealEntry>())?;
        let checkpoint_size = u64::try_from(std::mem::size_of::<IncrementalV8Checkpoint>())?;

        let entries_len = u64::try_from(self.entries.len())?;
        let entries_cap = u64::try_from(self.entries.capacity())?;
        let entries_needed = entries_len
            .checked_add(max_new_tickets)
            .ok_or_else(|| anyhow::anyhow!("v8 incremental seal entries bound overflows"))?;
        let entries_realloc_peak = if entries_needed > entries_cap {
            entries_needed
                .checked_mul(2)
                .and_then(|count| count.checked_mul(entry_size))
                .ok_or_else(|| anyhow::anyhow!("v8 incremental seal entries bound overflows"))?
        } else {
            0
        };

        let checkpoints_len = u64::try_from(self.checkpoints.len())?;
        let checkpoints_cap = u64::try_from(self.checkpoints.capacity())?;
        let checkpoints_needed = checkpoints_len
            .checked_add(max_new_tickets)
            .ok_or_else(|| anyhow::anyhow!("v8 incremental seal checkpoints bound overflows"))?;
        let checkpoints_realloc_peak = if checkpoints_needed > checkpoints_cap {
            checkpoints_needed
                .checked_mul(2)
                .and_then(|count| count.checked_mul(checkpoint_size))
                .ok_or_else(|| anyhow::anyhow!("v8 incremental seal checkpoints bound overflows"))?
        } else {
            0
        };

        let packed_page_temp = if self.header.supports_packed_data() {
            (crate::wal::v8::codec::WAL_V8_PACKED_MAX_RECORDS_PER_FRAME as u64)
                .checked_mul(
                    entry_size
                        .checked_add(checkpoint_size)
                        .ok_or_else(|| anyhow::anyhow!("v8 incremental seal temp overflows"))?,
                )
                .ok_or_else(|| anyhow::anyhow!("v8 incremental seal temp overflows"))?
        } else {
            0
        };

        // A single multi-fragment DATA batch starting before soft_stop_end may
        // extend up to durable_end, so bound decode scratch against remaining_frames
        // capped by self.limits (never capped at 4 MiB).
        let remaining_frames = durable_end.saturating_sub(self.cursor) / frame_len;
        let max_batch_bytes = remaining_frames
            .checked_mul(crate::wal::v8::codec::WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY as u64)
            .ok_or_else(|| anyhow::anyhow!("v8 incremental seal batch bound overflows"))?
            .min(u64::try_from(
                crate::wal::v8::codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN
                    .checked_add(self.limits.max_batch_data_bytes)
                    .ok_or_else(|| anyhow::anyhow!("v8 incremental seal batch limit overflows"))?,
            )?);
        let max_entry_count = (max_batch_bytes
            .saturating_sub(crate::wal::v8::codec::WAL_V8_LOGICAL_BATCH_HEADER_LEN as u64)
            / 6)
        .min(u64::try_from(self.limits.max_entry_count)?);
        let batch_decode_scratch = max_batch_bytes
            .checked_mul(3)
            .and_then(|bytes| {
                max_entry_count
                    .checked_mul(256)
                    .and_then(|entries| bytes.checked_add(entries))
            })
            .ok_or_else(|| anyhow::anyhow!("v8 incremental seal decode bound overflows"))?;

        old_resident
            .checked_add(entries_realloc_peak)
            .and_then(|bytes| bytes.checked_add(checkpoints_realloc_peak))
            .and_then(|bytes| bytes.checked_add(packed_page_temp))
            .and_then(|bytes| bytes.checked_add(batch_decode_scratch))
            .ok_or_else(|| anyhow::anyhow!("v8 incremental seal total bound overflows"))
    }

    pub(crate) fn advance_to<R: Read + Seek>(
        &mut self,
        reader: &mut R,
        target_end: u64,
    ) -> Result<()> {
        let result = self.advance_range_inner(reader, target_end, target_end);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    /// Advance over complete frames/batches using `durable_end` as the hard
    /// validation bound and `self.cursor + byte_budget` as a soft loop stop.
    /// A valid multi-fragment `DATA` batch that starts before the soft stop
    /// completes cleanly (up to `durable_end`) without poisoning.
    pub(crate) fn advance_up_to_budget<R: Read + Seek>(
        &mut self,
        reader: &mut R,
        durable_end: u64,
        byte_budget: u64,
    ) -> Result<()> {
        let soft_stop_end = self.cursor.saturating_add(byte_budget).min(durable_end);
        let result = self.advance_range_inner(reader, durable_end, soft_stop_end);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn advance_range_inner<R: Read + Seek>(
        &mut self,
        reader: &mut R,
        hard_end: u64,
        soft_stop_end: u64,
    ) -> Result<()> {
        use crate::wal::v8::{
            codec::{
                WAL_V8_LOGICAL_BATCH_HEADER_LEN, WalV8DataFragmentHeader, WalV8FrameKind,
                WalV8Frontier, WalV8LogicalBatchHeader, WalV8PackedDataHeader,
                decode_frame_structural, decode_frontier_successor, frame_record_digest,
            },
            digest::{self, WalV8EntryHasher},
        };

        ensure!(
            !self.failed,
            "v8 incremental seal state is poisoned after a previous error"
        );
        let frame_len = WAL_V8_FRAME_LEN as u64;
        ensure!(
            hard_end >= self.cursor,
            "v8 incremental seal target_end {} precedes cursor {}",
            hard_end,
            self.cursor
        );
        ensure!(
            hard_end.is_multiple_of(frame_len),
            "v8 incremental seal target_end {hard_end} is not frame-aligned"
        );
        ensure!(
            hard_end <= crate::wal::MAX_WAL_FILE_SIZE,
            "v8 incremental seal target_end exceeds the WAL format limit"
        );
        ensure!(
            soft_stop_end <= hard_end,
            "v8 incremental seal soft stop exceeds hard end"
        );
        if hard_end == self.cursor || soft_stop_end <= self.cursor {
            return Ok(());
        }

        if reader.stream_position()? != self.cursor {
            reader
                .seek(SeekFrom::Start(self.cursor))
                .context("seek v8 WAL cursor for incremental seal advance")?;
        }
        let mut frame_bytes = [0_u8; WAL_V8_FRAME_LEN];
        let mut page_checkpoints = Vec::new();
        let mut page_entries = Vec::new();
        let max_batch_len = WAL_V8_LOGICAL_BATCH_HEADER_LEN
            .checked_add(self.limits.max_batch_data_bytes)
            .context("v8 maximum logical batch length overflows")?;

        while self.cursor < hard_end && self.cursor < soft_stop_end {
            let frame_offset = self.cursor;
            reader
                .read_exact(&mut frame_bytes)
                .context("read v8 WAL frame for incremental seal")?;
            let frame = decode_frame_structural(
                &frame_bytes,
                frame_offset,
                &self.physical_header_digest,
                &self.initial_prefix_digest,
            )?;

            match frame.kind {
                WalV8FrameKind::Data => {
                    let (first_fragment, first_payload) =
                        WalV8DataFragmentHeader::decode_body(&frame.body)?;
                    let expected_ticket = u64::try_from(self.entries.len())?;
                    ensure!(
                        first_fragment.segment_ticket == expected_ticket
                            && first_fragment.fragment_index == 0,
                        "v8 DATA ticket order or first fragment is invalid"
                    );
                    let batch_len = usize::try_from(first_fragment.batch_bytes)?;
                    ensure!(
                        batch_len <= max_batch_len && batch_len >= WAL_V8_LOGICAL_BATCH_HEADER_LEN,
                        "v8 DATA batch exceeds configured byte limit"
                    );
                    let frame_count = u64::from(first_fragment.fragment_count);
                    let batch_end = frame_count
                        .checked_mul(frame_len)
                        .and_then(|span| frame_offset.checked_add(span))
                        .context("v8 DATA batch end overflows")?;
                    ensure!(
                        batch_end <= hard_end,
                        "v8 DATA batch extends beyond incremental seal target_end"
                    );

                    self.wal_hasher.update(frame_bytes);
                    let mut logical_bytes = Vec::new();
                    logical_bytes
                        .try_reserve_exact(batch_len)
                        .context("reserve v8 logical batch buffer for incremental seal")?;
                    logical_bytes.extend_from_slice(first_payload);

                    for fragment_index in 1..usize::try_from(first_fragment.fragment_count)? {
                        let fragment_offset = frame_offset
                            .checked_add(
                                u64::try_from(fragment_index)?
                                    .checked_mul(frame_len)
                                    .context("v8 fragment offset overflows")?,
                            )
                            .context("v8 fragment offset overflows")?;
                        reader
                            .read_exact(&mut frame_bytes)
                            .context("read v8 WAL continuation fragment for incremental seal")?;
                        let decoded = decode_frame_structural(
                            &frame_bytes,
                            fragment_offset,
                            &self.physical_header_digest,
                            &self.initial_prefix_digest,
                        )?;
                        ensure!(
                            decoded.kind == WalV8FrameKind::Data,
                            "v8 DATA batch is interleaved"
                        );
                        let (fragment, payload) =
                            WalV8DataFragmentHeader::decode_body(&decoded.body)?;
                        ensure!(
                            fragment.segment_ticket == first_fragment.segment_ticket
                                && fragment.fragment_index == u32::try_from(fragment_index)?
                                && fragment.fragment_count == first_fragment.fragment_count
                                && fragment.batch_bytes == first_fragment.batch_bytes,
                            "v8 DATA fragments disagree"
                        );
                        self.wal_hasher.update(frame_bytes);
                        logical_bytes.extend_from_slice(payload);
                    }
                    ensure!(
                        logical_bytes.len() == batch_len,
                        "v8 DATA fragments have an invalid total length"
                    );

                    let entry_bytes = &logical_bytes[WAL_V8_LOGICAL_BATCH_HEADER_LEN..];
                    let logical_header = WalV8LogicalBatchHeader::decode(
                        &logical_bytes[..WAL_V8_LOGICAL_BATCH_HEADER_LEN],
                        entry_bytes,
                        first_fragment.segment_ticket,
                        first_fragment.batch_bytes,
                        self.limits,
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
                        self.limits,
                    )?;
                    let previous = *self
                        .checkpoints
                        .back()
                        .context("v8 incremental seal missing previous checkpoint")?;
                    ensure!(
                        logical_header.commit_ts > previous.last_commit_ts
                            && self.last_recorded_at.is_none_or(|prev| recorded_at >= prev),
                        "v8 commit timestamps or recorded times are out of order"
                    );
                    let mut entry_hasher = WalV8EntryHasher::new(u64::try_from(entry_bytes.len())?);
                    entry_hasher.update(entry_bytes)?;
                    let entry_digest = entry_hasher.finish()?;
                    let logical_header_bytes: &[u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN] =
                        logical_bytes[..WAL_V8_LOGICAL_BATCH_HEADER_LEN].try_into()?;
                    let batch_digest = digest::batch_digest(logical_header_bytes, &entry_digest);
                    let prefix_digest = digest::advance_prefix(
                        &previous.prefix_digest,
                        expected_ticket,
                        u64::try_from(batch_len)?,
                        &batch_digest,
                    );

                    self.checkpoints
                        .try_reserve(1)
                        .context("reserve v8 incremental seal checkpoint")?;
                    self.entries
                        .try_reserve(1)
                        .context("reserve v8 incremental seal entry")?;
                    self.checkpoints.push_back(IncrementalV8Checkpoint {
                        data_start: frame_offset,
                        data_end: batch_end,
                        last_commit_ts: logical_header.commit_ts,
                        prefix_digest,
                    });
                    self.entries.push(V8SealEntry {
                        ticket: expected_ticket,
                        first_data_offset: frame_offset,
                        packed_record_index: None,
                        commit_ts: logical_header.commit_ts,
                        recorded_at,
                    });
                    self.last_recorded_at = Some(recorded_at);
                    self.cursor = batch_end;
                }
                WalV8FrameKind::PackedData => {
                    ensure!(
                        self.header.supports_packed_data(),
                        "v8 PACKED_DATA frame requires PACKED_DATA header flag"
                    );
                    let page_end = frame_offset
                        .checked_add(frame_len)
                        .context("v8 PACKED_DATA page end overflows")?;
                    ensure!(
                        page_end <= hard_end,
                        "v8 PACKED_DATA page extends beyond incremental seal target_end"
                    );
                    let view = WalV8PackedDataHeader::decode_body(&frame.body)?;
                    let expected_ticket = u64::try_from(self.entries.len())?;
                    ensure!(
                        view.header().first_segment_ticket == expected_ticket,
                        "v8 PACKED_DATA ticket order is invalid"
                    );
                    let record_count = view.record_count();
                    page_checkpoints.clear();
                    page_entries.clear();
                    page_checkpoints
                        .try_reserve(record_count)
                        .context("reserve v8 packed page checkpoints buffer")?;
                    page_entries
                        .try_reserve(record_count)
                        .context("reserve v8 packed page entries buffer")?;
                    let mut prev_checkpoint = *self
                        .checkpoints
                        .back()
                        .context("v8 incremental seal missing previous checkpoint")?;
                    let mut prev_recorded_at = self.last_recorded_at;

                    for idx in 0..record_count {
                        let record = view.record(idx)?;
                        ensure!(
                            record.len() <= max_batch_len
                                && record.len() >= WAL_V8_LOGICAL_BATCH_HEADER_LEN,
                            "v8 PACKED_DATA record exceeds byte limit"
                        );
                        let ticket = expected_ticket
                            .checked_add(u64::try_from(idx)?)
                            .context("v8 PACKED_DATA ticket overflows")?;
                        let entry_bytes = &record[WAL_V8_LOGICAL_BATCH_HEADER_LEN..];
                        let logical_header = WalV8LogicalBatchHeader::decode(
                            &record[..WAL_V8_LOGICAL_BATCH_HEADER_LEN],
                            entry_bytes,
                            ticket,
                            u64::try_from(record.len())?,
                            self.limits,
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
                            self.limits,
                        )?;
                        ensure!(
                            logical_header.commit_ts > prev_checkpoint.last_commit_ts
                                && prev_recorded_at.is_none_or(|prev| recorded_at >= prev),
                            "v8 commit timestamps or recorded times are out of order"
                        );
                        let mut entry_hasher =
                            WalV8EntryHasher::new(u64::try_from(entry_bytes.len())?);
                        entry_hasher.update(entry_bytes)?;
                        let entry_digest = entry_hasher.finish()?;
                        let logical_header_bytes: &[u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN] =
                            record[..WAL_V8_LOGICAL_BATCH_HEADER_LEN].try_into()?;
                        let batch_digest =
                            digest::batch_digest(logical_header_bytes, &entry_digest);
                        let prefix_digest = digest::advance_prefix(
                            &prev_checkpoint.prefix_digest,
                            ticket,
                            u64::try_from(record.len())?,
                            &batch_digest,
                        );
                        let checkpoint = IncrementalV8Checkpoint {
                            data_start: frame_offset,
                            data_end: page_end,
                            last_commit_ts: logical_header.commit_ts,
                            prefix_digest,
                        };
                        prev_checkpoint = checkpoint;
                        prev_recorded_at = Some(recorded_at);
                        page_checkpoints.push(checkpoint);
                        page_entries.push(V8SealEntry {
                            ticket,
                            first_data_offset: frame_offset,
                            packed_record_index: Some(u16::try_from(idx)?),
                            commit_ts: logical_header.commit_ts,
                            recorded_at,
                        });
                    }

                    self.checkpoints
                        .try_reserve(page_checkpoints.len())
                        .context("reserve v8 incremental seal checkpoints for packed page")?;
                    self.entries
                        .try_reserve(page_entries.len())
                        .context("reserve v8 incremental seal entries for packed page")?;
                    self.wal_hasher.update(frame_bytes);
                    self.checkpoints.extend(page_checkpoints.drain(..));
                    self.entries.append(&mut page_entries);
                    self.last_recorded_at = prev_recorded_at;
                    self.cursor = page_end;
                }
                WalV8FrameKind::Frontier => {
                    let frontier = WalV8Frontier::decode_body(&frame.body)?;
                    let frontier_digest = frame_record_digest(&frame_bytes)?;
                    let rel_ticket_end = frontier
                        .ticket_end
                        .checked_sub(self.base_checkpoint_ticket)
                        .and_then(|value| usize::try_from(value).ok())
                        .context("v8 FRONTIER ticket_end precedes base checkpoint")?;
                    let checkpoint = *self
                        .checkpoints
                        .get(rel_ticket_end)
                        .context("v8 FRONTIER ticket end exceeds verified DATA")?;
                    ensure!(
                        frontier.last_commit_ts == checkpoint.last_commit_ts
                            && frontier.prefix_digest == checkpoint.prefix_digest,
                        "v8 FRONTIER timestamp or logical prefix digest mismatch"
                    );
                    let predecessor_end = self
                        .last_frontier_offset
                        .checked_add(frame_len)
                        .context("v8 predecessor frame end overflows")?;
                    let expected_durable_end = checkpoint.data_end.max(predecessor_end);
                    if let Some(next_batch) = self.checkpoints.get(rel_ticket_end + 1) {
                        ensure!(
                            next_batch.data_start >= frontier.durable_end,
                            "v8 FRONTIER durable_end splits a later DATA ticket"
                        );
                    }
                    ensure!(
                        frontier.durable_end == expected_durable_end,
                        "v8 FRONTIER durable_end does not match its DATA and control prefix"
                    );
                    ensure!(
                        predecessor_end <= frontier.durable_end
                            && frontier.durable_end <= frame_offset,
                        "v8 FRONTIER has invalid physical prefix bounds"
                    );
                    decode_frontier_successor(
                        &frame_bytes,
                        frame_offset,
                        &self.physical_header_digest,
                        &self.initial_prefix_digest,
                        self.last_frontier,
                        self.last_frontier_offset,
                        &self.last_frontier_digest,
                    )?;

                    self.wal_hasher.update(frame_bytes);
                    self.last_frontier = frontier;
                    self.last_frontier_offset = frame_offset;
                    self.last_frontier_digest = frontier_digest;
                    if rel_ticket_end > 0 {
                        self.checkpoints.drain(..rel_ticket_end);
                        self.base_checkpoint_ticket = frontier.ticket_end;
                    }
                    self.cursor = frame_offset
                        .checked_add(frame_len)
                        .context("v8 FRONTIER frame end overflows")?;
                }
            }
        }

        Ok(())
    }

    pub(crate) fn finish<R: Read + Seek>(
        mut self,
        reader: &mut R,
        sealed_end: u64,
        active: ActiveBoundary,
        predecessor: ChainAnchor,
    ) -> Result<(V8Seal, Vec<u8>)> {
        active.validate()?;
        let frame_len = WAL_V8_FRAME_LEN as u64;
        ensure!(
            sealed_end
                == active
                    .durable_end
                    .checked_add(frame_len)
                    .context("v8 sealed end overflows")?,
            "v8 PITR image does not end immediately after its terminal FRONTIER"
        );
        ensure!(
            sealed_end <= crate::wal::MAX_WAL_FILE_SIZE,
            "v8 PITR sealed image exceeds the WAL format limit"
        );
        ensure!(
            self.header.predecessor == predecessor
                && active.timeline_id == self.header.timeline_id.0
                && active.archive_epoch_id == self.header.archive_epoch_id.0
                && active.segment_id == self.header.segment_id.0
                && active.incarnation == self.header.incarnation
                && active.wal_header_flags == self.header.flags,
            "v8 incremental seal active boundary differs from its header"
        );

        self.advance_to(reader, sealed_end)?;
        ensure!(
            self.cursor == sealed_end
                && self.last_frontier_offset == active.durable_end
                && self.last_frontier.ticket_end == active.ticket_end
                && u64::try_from(self.entries.len())? == active.ticket_end
                && self.last_frontier.last_commit_ts == active.last_commit_ts
                && self.last_frontier.prefix_digest == active.prefix_digest,
            "v8 incremental seal terminal FRONTIER differs from its immutable boundary"
        );

        let seal = V8Seal {
            header: self.header,
            boundary: ImmutableBoundary {
                active,
                sealed_end,
                terminal_frontier_digest: self.last_frontier_digest,
                wal_digest: self.wal_hasher.finalize().into(),
            },
            entries: self.entries,
        };
        seal.validate()?;
        let bytes = seal.encode()?;
        ensure!(
            V8Seal::decode(&bytes, sealed_end)? == seal,
            "v8 PITR seal codec round-trip mismatch"
        );

        Ok((seal, bytes))
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn v8_incremental_seal_enabled_from_env() -> bool {
    match std::env::var_os("TOYKV_PITR_V8_INCREMENTAL_SEAL") {
        Some(value) => {
            let value = value.to_string_lossy();
            !(value == "0" || value.eq_ignore_ascii_case("false"))
        }
        None => true,
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum V8IncrementalSealFallbackReason {
    None,
    #[default]
    DisabledOrMissing,
    WorkerError,
    IdentityMismatch,
    FinishError,
}

impl V8IncrementalSealFallbackReason {
    #[allow(dead_code)]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::DisabledOrMissing => "disabled_or_missing",
            Self::WorkerError => "worker_error",
            Self::IdentityMismatch => "identity_mismatch",
            Self::FinishError => "finish_error",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct V8IncrementalSealRotationMetrics {
    pub(crate) used_incremental: bool,
    pub(crate) background_scanned_bytes: u64,
    pub(crate) rotation_tail_bytes: u64,
    pub(crate) quota_pause_count: u64,
    pub(crate) fallback_reason: V8IncrementalSealFallbackReason,
}

#[cfg(target_os = "linux")]
pub(crate) struct CompletedV8IncrementalSeal {
    pub(crate) state: V8IncrementalSealState,
    pub(crate) wal_dev: u64,
    pub(crate) wal_ino: u64,
    /// Must remain the last field so `state` is freed before releasing quota
    /// if this value is dropped without transferring ownership to rotation.
    pub(crate) reservations: Vec<crate::wal::v7::admission::WalV7OwnedPreparationReservation>,
}

#[cfg(target_os = "linux")]
pub(crate) struct V8IncrementalSealOutcome {
    pub(crate) completed: Option<CompletedV8IncrementalSeal>,
    pub(crate) background_scanned_bytes: u64,
    pub(crate) quota_pause_count: u64,
    pub(crate) worker_failed: bool,
}

#[cfg(target_os = "linux")]
struct V8IncrementalSealWorkerControl {
    stop: bool,
    completed: Option<CompletedV8IncrementalSeal>,
    background_scanned_bytes: u64,
    quota_pause_count: u64,
    worker_failed: bool,
}

/// Background worker that incrementally advances a `V8IncrementalSealState`
/// over already-durable prefixes of an active V8 PITR WAL segment.
#[cfg(target_os = "linux")]
pub(crate) struct V8IncrementalSealWorker {
    shared: std::sync::Arc<(
        parking_lot::Mutex<V8IncrementalSealWorkerControl>,
        parking_lot::Condvar,
    )>,
    handle: Option<std::thread::JoinHandle<()>>,
}

pub(crate) const V8_SEAL_READ_BUF_BYTES: usize = 512 * 1024;

/// File reader clamped to a published durable byte offset so a wrapping
/// `BufReader` can never read ahead into preallocated zero-filled or in-flight
/// WAL bytes past the current durable frontier.
#[cfg(target_os = "linux")]
struct BoundedFileReader {
    file: File,
    pos: u64,
    limit: u64,
}

#[cfg(target_os = "linux")]
impl BoundedFileReader {
    fn new(file: File, pos: u64) -> Self {
        Self {
            file,
            pos,
            limit: pos,
        }
    }

    fn set_limit(&mut self, limit: u64) {
        self.limit = limit;
    }
}

#[cfg(target_os = "linux")]
impl Read for BoundedFileReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let remaining = self.limit.saturating_sub(self.pos);
        if remaining == 0 {
            return Ok(0);
        }
        let max_read = buf
            .len()
            .min(usize::try_from(remaining).unwrap_or(usize::MAX));
        let n = self.file.read(&mut buf[..max_read])?;
        self.pos = self
            .pos
            .saturating_add(u64::try_from(n).unwrap_or(u64::MAX));
        Ok(n)
    }
}

#[cfg(target_os = "linux")]
impl Seek for BoundedFileReader {
    fn seek(&mut self, style: SeekFrom) -> std::io::Result<u64> {
        if let SeekFrom::Current(0) = style {
            return Ok(self.pos);
        }
        let new_pos = self.file.seek(style)?;
        self.pos = new_pos;
        Ok(new_pos)
    }
}

#[cfg(target_os = "linux")]
impl V8IncrementalSealWorker {
    const CHUNK_BYTES: u64 = 4 * 1024 * 1024;
    const IDLE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(1);

    pub(crate) fn spawn(
        wal_path: std::path::PathBuf,
        expected_predecessor: ChainAnchor,
        limits: crate::pitr::WalV5Limits,
        durable_seal_end: std::sync::Arc<std::sync::atomic::AtomicU64>,
        reservation_owner: std::sync::Arc<crate::wal::v8::resource::WalV8ReservationOwner>,
    ) -> Result<Self> {
        Self::spawn_inner(
            wal_path,
            expected_predecessor,
            limits,
            durable_seal_end,
            reservation_owner,
            Self::CHUNK_BYTES,
            #[cfg(test)]
            None,
            #[cfg(test)]
            None,
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    fn spawn_for_test(
        wal_path: std::path::PathBuf,
        expected_predecessor: ChainAnchor,
        limits: crate::pitr::WalV5Limits,
        durable_seal_end: std::sync::Arc<std::sync::atomic::AtomicU64>,
        reservation_owner: std::sync::Arc<crate::wal::v8::resource::WalV8ReservationOwner>,
        chunk_bytes: u64,
        reader_buf_bytes_override: Option<usize>,
        after_advance_hook: Option<Box<dyn FnMut(u64) + Send>>,
    ) -> Result<Self> {
        Self::spawn_inner(
            wal_path,
            expected_predecessor,
            limits,
            durable_seal_end,
            reservation_owner,
            chunk_bytes,
            reader_buf_bytes_override,
            after_advance_hook,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_inner(
        wal_path: std::path::PathBuf,
        expected_predecessor: ChainAnchor,
        limits: crate::pitr::WalV5Limits,
        durable_seal_end: std::sync::Arc<std::sync::atomic::AtomicU64>,
        reservation_owner: std::sync::Arc<crate::wal::v8::resource::WalV8ReservationOwner>,
        chunk_bytes: u64,
        #[cfg(test)] reader_buf_bytes_override: Option<usize>,
        #[cfg(test)] mut after_advance_hook: Option<Box<dyn FnMut(u64) + Send>>,
    ) -> Result<Self> {
        use std::os::unix::fs::MetadataExt;

        let mut wal_file = File::open(&wal_path).with_context(|| {
            format!(
                "open active v8 WAL {} for incremental seal worker",
                wal_path.display()
            )
        })?;
        let meta = wal_file.metadata()?;
        let wal_dev = meta.dev();
        let wal_ino = meta.ino();
        reservation_owner
            .image_owner()
            .validate_image(wal_dev, wal_ino)?;
        let initial_state =
            V8IncrementalSealState::new(&mut wal_file, expected_predecessor, limits)?;
        let initial_cursor = initial_state.cursor();
        let initial_pos = wal_file.stream_position()?;
        let mut raw_reader = Some(BoundedFileReader::new(wal_file, initial_pos));

        let shared = std::sync::Arc::new((
            parking_lot::Mutex::new(V8IncrementalSealWorkerControl {
                stop: false,
                completed: None,
                background_scanned_bytes: 0,
                quota_pause_count: 0,
                worker_failed: false,
            }),
            parking_lot::Condvar::new(),
        ));
        let worker_shared = std::sync::Arc::clone(&shared);

        let handle = std::thread::Builder::new()
            .name("v8-inc-seal".into())
            .spawn(move || {
                let mut state = Some(initial_state);
                let mut resident_reserved_bytes: u64 = 0;
                let mut resident_reservations: Vec<
                    crate::wal::v7::admission::WalV7OwnedPreparationReservation,
                > = Vec::new();
                // Declared before `wal_reader` so the reader buffer always drops
                // before its quota reservation is released.
                let mut reader_reservation: Option<
                    crate::wal::v7::admission::WalV7OwnedPreparationReservation,
                > = None;
                let mut wal_reader: Option<std::io::BufReader<BoundedFileReader>> = None;
                let mut background_scanned_bytes: u64 = 0;
                let mut quota_pause_count: u64 = 0;
                let mut worker_failed = false;
                let image_owner = reservation_owner.image_owner();

                let release_reader =
                    |wal_reader: &mut Option<std::io::BufReader<BoundedFileReader>>,
                     raw_reader: &mut Option<BoundedFileReader>,
                     reader_reservation: &mut Option<
                        crate::wal::v7::admission::WalV7OwnedPreparationReservation,
                    >,
                     cursor: u64| {
                        if let Some(reader) = wal_reader.take() {
                            let mut inner = reader.into_inner();
                            if inner.pos != cursor {
                                let _ = inner.seek(SeekFrom::Start(cursor));
                            }
                            *raw_reader = Some(inner);
                        }
                        drop(reader_reservation.take());
                    };

                loop {
                    let (lock, cvar) = &*worker_shared;
                    let should_stop = {
                        let guard = lock.lock();
                        guard.stop
                    };
                    if should_stop || state.is_none() {
                        break;
                    }

                    let target = durable_seal_end.load(std::sync::atomic::Ordering::Acquire);
                    let current = state
                        .as_ref()
                        .map_or(u64::MAX, V8IncrementalSealState::cursor);
                    if target <= current {
                        release_reader(
                            &mut wal_reader,
                            &mut raw_reader,
                            &mut reader_reservation,
                            current,
                        );
                        let mut guard = lock.lock();
                        if !guard.stop {
                            cvar.wait_for(&mut guard, Self::IDLE_POLL_INTERVAL);
                        }
                        continue;
                    }

                    if wal_reader.is_none() {
                        #[cfg(test)]
                        let buf_len = reader_buf_bytes_override.unwrap_or_else(|| {
                            V8Seal::seal_read_buf_bytes(target.saturating_sub(current))
                        });
                        #[cfg(not(test))]
                        let buf_len = V8Seal::seal_read_buf_bytes(target.saturating_sub(current));
                        let buf_bytes =
                            u64::try_from(buf_len).unwrap_or(V8_SEAL_READ_BUF_BYTES as u64);
                        match image_owner.reserve_preparation_resources(
                            crate::wal::v7::admission::WalV7ResourceCharge {
                                buffer_memory_bytes: buf_bytes,
                                ..crate::wal::v7::admission::WalV7ResourceCharge::default()
                            },
                        ) {
                            Ok(res) => {
                                reader_reservation = res;
                                wal_reader = raw_reader
                                    .take()
                                    .map(|r| std::io::BufReader::with_capacity(buf_len, r));
                            }
                            Err(_) => {
                                quota_pause_count = quota_pause_count.saturating_add(1);
                                let mut guard = lock.lock();
                                guard.quota_pause_count = quota_pause_count;
                                cvar.notify_all();
                                if !guard.stop {
                                    cvar.wait_for(&mut guard, Self::IDLE_POLL_INTERVAL);
                                }
                                continue;
                            }
                        }
                    }

                    let peak_bytes = match state.as_ref() {
                        Some(st) => {
                            match st.conservative_memory_bound_for_advance(target, chunk_bytes) {
                                Ok(bytes) => bytes,
                                Err(_) => {
                                    worker_failed = true;
                                    state = None;
                                    break;
                                }
                            }
                        }
                        None => break,
                    };
                    let scratch_needed = peak_bytes.saturating_sub(resident_reserved_bytes);
                    // Acquire a per-advance scratch token from normal
                    // (non-maintenance) quota so decode scratch and
                    // reallocation peaks are released immediately after each
                    // advance instead of starving foreground writers.
                    let mut scratch_reservation = if scratch_needed > 0 {
                        match image_owner.reserve_preparation_resources(
                            crate::wal::v7::admission::WalV7ResourceCharge {
                                buffer_memory_bytes: scratch_needed,
                                ..crate::wal::v7::admission::WalV7ResourceCharge::default()
                            },
                        ) {
                            Ok(res) => res,
                            Err(_) => {
                                // Tight quota: release the reader buffer and
                                // pause background catch-up cleanly without
                                // poisoning so rotation can finish under the
                                // dedicated maintenance reserve.
                                release_reader(
                                    &mut wal_reader,
                                    &mut raw_reader,
                                    &mut reader_reservation,
                                    current,
                                );
                                quota_pause_count = quota_pause_count.saturating_add(1);
                                let mut guard = lock.lock();
                                guard.quota_pause_count = quota_pause_count;
                                cvar.notify_all();
                                if !guard.stop {
                                    cvar.wait_for(&mut guard, Self::IDLE_POLL_INTERVAL);
                                }
                                continue;
                            }
                        }
                    } else {
                        None
                    };

                    if let (Some(st), Some(reader)) = (state.as_mut(), wal_reader.as_mut()) {
                        reader.get_mut().set_limit(target);
                        match st.advance_up_to_budget(reader, target, chunk_bytes) {
                            Ok(()) => {
                                let new_scanned_bytes =
                                    st.cursor().saturating_sub(initial_cursor);
                                let actual_resident = st.estimated_memory_bytes();
                                let resident_growth =
                                    actual_resident.saturating_sub(resident_reserved_bytes);
                                if resident_growth > 0 {
                                    let Some(mut scratch) = scratch_reservation.take() else {
                                        worker_failed = true;
                                        state = None;
                                        break;
                                    };
                                    if scratch_needed >= resident_growth {
                                        // Atomically release decode scratch +
                                        // reallocation peak while keeping exact
                                        // resident growth charged with zero gap.
                                        if scratch.shrink_buffer_memory(resident_growth).is_err() {
                                            drop(scratch);
                                            worker_failed = true;
                                            state = None;
                                            break;
                                        }
                                        resident_reservations.push(scratch);
                                        resident_reserved_bytes = resident_reserved_bytes
                                            .saturating_add(resident_growth);
                                    } else {
                                        let extra =
                                            resident_growth.saturating_sub(scratch_needed);
                                        match image_owner.reserve_preparation_resources(
                                            crate::wal::v7::admission::WalV7ResourceCharge {
                                                buffer_memory_bytes: extra,
                                                ..crate::wal::v7::admission::WalV7ResourceCharge::default()
                                            },
                                        ) {
                                            Ok(Some(res)) => {
                                                resident_reservations.push(scratch);
                                                resident_reservations.push(res);
                                                resident_reserved_bytes = resident_reserved_bytes
                                                    .saturating_add(resident_growth);
                                            }
                                            Ok(None) | Err(_) => {
                                                // Never retain under-charged resident
                                                // state; drop state and let rotation
                                                // fall back to full seal building.
                                                drop(scratch);
                                                worker_failed = true;
                                                state = None;
                                                break;
                                            }
                                        }
                                    }
                                }
                                // Any remaining scratch_reservation is dropped
                                // here, returning decode scratch (and the reader
                                // buffer once caught up to durable_seal_end) to
                                // foreground writers BEFORE publishing scanned
                                // progress.
                                drop(scratch_reservation);
                                let new_cursor = st.cursor();
                                #[cfg(test)]
                                if let Some(hook) = after_advance_hook.as_mut() {
                                    hook(new_cursor);
                                }
                                let latest_target =
                                    durable_seal_end.load(std::sync::atomic::Ordering::Acquire);
                                if latest_target <= new_cursor {
                                    release_reader(
                                        &mut wal_reader,
                                        &mut raw_reader,
                                        &mut reader_reservation,
                                        new_cursor,
                                    );
                                }
                                background_scanned_bytes = new_scanned_bytes;
                                let mut guard = lock.lock();
                                guard.background_scanned_bytes = background_scanned_bytes;
                                cvar.notify_all();
                            }
                            Err(_) => {
                                // Poisoned/invalid incremental state: drop and let
                                // rotation fall back to full `build_v8_seal_from_reader`.
                                drop(scratch_reservation);
                                worker_failed = true;
                                state = None;
                                break;
                            }
                        }
                    }
                }

                let (lock, cvar) = &*worker_shared;
                let mut guard = lock.lock();
                guard.background_scanned_bytes = background_scanned_bytes;
                guard.quota_pause_count = quota_pause_count;
                guard.worker_failed = worker_failed;
                if let Some(st) = state {
                    // Transfer resident reservation ownership inside
                    // CompletedV8IncrementalSeal so there is no uncharged
                    // memory window before rotation reserves its own workspace.
                    guard.completed = Some(CompletedV8IncrementalSeal {
                        state: st,
                        wal_dev,
                        wal_ino,
                        reservations: resident_reservations,
                    });
                } else {
                    drop(resident_reservations);
                }
                cvar.notify_all();
            })
            .context("spawn v8 incremental seal worker thread")?;

        Ok(Self {
            shared,
            handle: Some(handle),
        })
    }

    #[cfg(test)]
    pub(crate) fn wait_for_quota_pause(&self, timeout: std::time::Duration) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        let (lock, cvar) = &*self.shared;
        let mut guard = lock.lock();
        while guard.quota_pause_count == 0 && !guard.worker_failed && !guard.stop {
            if cvar.wait_until(&mut guard, deadline).timed_out() {
                break;
            }
        }
        guard.quota_pause_count > 0
    }

    #[cfg(test)]
    pub(crate) fn wait_for_background_scanned(
        &self,
        min_bytes: u64,
        timeout: std::time::Duration,
    ) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        let (lock, cvar) = &*self.shared;
        let mut guard = lock.lock();
        while guard.background_scanned_bytes < min_bytes && !guard.worker_failed && !guard.stop {
            if cvar.wait_until(&mut guard, deadline).timed_out() {
                break;
            }
        }
        guard.background_scanned_bytes >= min_bytes
    }

    pub(crate) fn stop_and_take(&mut self) -> V8IncrementalSealOutcome {
        let (lock, cvar) = &*self.shared;
        {
            let mut guard = lock.lock();
            guard.stop = true;
            cvar.notify_all();
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        let mut guard = lock.lock();
        V8IncrementalSealOutcome {
            completed: guard.completed.take(),
            background_scanned_bytes: guard.background_scanned_bytes,
            quota_pause_count: guard.quota_pause_count,
            worker_failed: guard.worker_failed,
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for V8IncrementalSealWorker {
    fn drop(&mut self) {
        let _ = self.stop_and_take();
    }
}

/// Build a strict v8 seal from the exact frozen image prefix. Unlike Active
/// recovery, sealed verification requires the terminal candidate itself to
/// pass and to match the immutable logical boundary; it never falls back.
pub(crate) fn build_v8_seal_from_reader<R: Read + Seek>(
    reader: &mut R,
    sealed_end: u64,
    active: ActiveBoundary,
    predecessor: ChainAnchor,
) -> Result<(V8Seal, Vec<u8>)> {
    active.validate()?;
    let header_len = crate::wal::v8::WAL_V8_HEADER_LEN as u64;
    let frame_len = WAL_V8_FRAME_LEN as u64;
    ensure!(
        sealed_end
            == active
                .durable_end
                .checked_add(frame_len)
                .context("v8 sealed end overflows")?,
        "v8 PITR image does not end immediately after its terminal FRONTIER"
    );
    ensure!(
        sealed_end <= crate::wal::MAX_WAL_FILE_SIZE,
        "v8 PITR sealed image exceeds the WAL format limit"
    );

    let mut header_bytes = [0; crate::wal::v8::WAL_V8_HEADER_LEN];
    reader
        .seek(SeekFrom::Start(0))
        .context("seek v8 PITR WAL to its immutable header")?;
    reader
        .read_exact(&mut header_bytes)
        .context("read v8 PITR WAL immutable header")?;
    let header = WalV8Header::decode(&header_bytes)?;
    ensure!(
        header.encode()?.as_slice() == header_bytes,
        "v8 PITR WAL header is not canonical"
    );
    ensure!(
        header.predecessor == predecessor,
        "v8 PITR WAL predecessor differs from the manifest"
    );
    let physical_header_digest = header.physical_digest()?;
    let initial_prefix_digest = header.initial_prefix_digest()?;
    let terminal_offset = sealed_end
        .checked_sub(frame_len)
        .context("v8 terminal frontier offset underflows")?;
    ensure!(
        terminal_offset == active.durable_end && terminal_offset >= header_len,
        "v8 terminal FRONTIER offset differs from its immutable boundary"
    );

    let discovery = discover_v8_frontier_candidates(
        reader,
        sealed_end,
        &physical_header_digest,
        &initial_prefix_digest,
    )?;
    let terminal = discovery
        .candidates
        .iter()
        .find(|candidate| candidate.frame_offset == terminal_offset)
        .context("v8 PITR WAL has no canonical terminal FRONTIER")?;
    let selection = select_active_candidate_for_seal(
        reader,
        sealed_end,
        &discovery,
        &[active],
        predecessor,
        crate::pitr::LIVE_WAL_V5_LIMITS,
    )?;
    ensure!(
        selection.header == header
            && selection.candidate.frame_offset == terminal_offset
            && selection.candidate.frame_digest == terminal.frame_digest
            && selection.active_boundary == active
            && u64::try_from(selection.tickets.len())? == active.ticket_end,
        "v8 PITR terminal FRONTIER differs from its immutable boundary"
    );

    let mut entries = Vec::new();
    entries
        .try_reserve_exact(selection.tickets.len())
        .context("reserve v8 PITR seal index")?;
    for (ticket, metadata) in selection.tickets.iter().enumerate() {
        entries.push(V8SealEntry {
            ticket: u64::try_from(ticket)?,
            first_data_offset: metadata.first_data_offset,
            packed_record_index: metadata.packed_record_index,
            commit_ts: metadata.commit_ts,
            recorded_at: metadata.recorded_at,
        });
    }

    let seal = V8Seal {
        header,
        boundary: ImmutableBoundary {
            active,
            sealed_end,
            terminal_frontier_digest: terminal.frame_digest,
            wal_digest: digest_v8_prefix(reader, sealed_end)?,
        },
        entries,
    };
    seal.validate()?;
    let bytes = seal.encode()?;
    ensure!(
        V8Seal::decode(&bytes, sealed_end)? == seal,
        "v8 PITR seal codec round-trip mismatch"
    );

    Ok((seal, bytes))
}

fn digest_v8_prefix<R: Read + Seek>(reader: &mut R, sealed_end: u64) -> Result<[u8; 32]> {
    const HASH_BUFFER_BYTES: usize = 64 * 1024;

    reader
        .seek(SeekFrom::Start(0))
        .context("seek v8 PITR WAL to hash its sealed prefix")?;
    let mut remaining = sealed_end;
    let mut buffer = [0_u8; HASH_BUFFER_BYTES];
    let mut hasher = Sha256::new();
    while remaining > 0 {
        let read_len = usize::try_from(remaining.min(HASH_BUFFER_BYTES as u64))?;
        reader
            .read_exact(&mut buffer[..read_len])
            .context("read v8 PITR WAL while hashing its sealed prefix")?;
        hasher.update(&buffer[..read_len]);
        remaining -= u64::try_from(read_len)?;
    }

    Ok(hasher.finalize().into())
}

/// Build the v7 seal only from a complete image whose final frame is the
/// authority-bound terminal FRONTIER. Recovery revalidates every frame and the
/// logical anchor before the sidecar is encoded.
pub(crate) fn build_v7_seal(
    wal: &[u8],
    active: ActiveBoundary,
    predecessor: ChainAnchor,
) -> Result<(V7Seal, Vec<u8>)> {
    let mut reader = std::io::Cursor::new(wal);

    build_v7_seal_from_reader(&mut reader, u64::try_from(wal.len())?, active, predecessor)
}

/// Build a v7 seal from exactly `[0, sealed_end)` of a seekable WAL image.
///
/// The caller supplies the terminal marker end captured after stopping
/// admission. Bytes beyond it, such as unused preallocation, are neither
/// hashed nor validated as part of the immutable image. Recovery, digest
/// calculation, and ticket-index construction read bounded chunks from the
/// source instead of requiring a whole-WAL allocation.
pub(crate) fn build_v7_seal_from_reader<R: Read + Seek>(
    reader: &mut R,
    sealed_end: u64,
    active: ActiveBoundary,
    predecessor: ChainAnchor,
) -> Result<(V7Seal, Vec<u8>)> {
    ensure!(
        sealed_end >= (WAL_V7_HEADER_LEN + WAL_V7_FRAME_LEN) as u64,
        "v7 PITR WAL is truncated"
    );
    ensure!(
        sealed_end.is_multiple_of(WAL_V7_FRAME_LEN as u64),
        "v7 PITR WAL length is unaligned"
    );
    ensure!(
        sealed_end <= crate::wal::MAX_WAL_FILE_SIZE,
        "v7 PITR sealed image exceeds the WAL format limit"
    );
    let terminal_offset = sealed_end
        .checked_sub(WAL_V7_FRAME_LEN as u64)
        .ok_or_else(|| anyhow::anyhow!("v7 PITR terminal offset underflows"))?;
    let mut header_bytes = [0; WAL_V7_HEADER_LEN];
    reader
        .seek(SeekFrom::Start(0))
        .context("seek v7 PITR WAL to its immutable header")?;
    reader
        .read_exact(&mut header_bytes)
        .context("read v7 PITR WAL immutable header")?;
    let header = WalV7Header::decode(&header_bytes)?;
    ensure!(
        header.encode()? == header_bytes,
        "v7 PITR WAL header is not canonical"
    );
    ensure!(
        header.predecessor == predecessor,
        "v7 PITR WAL predecessor differs from the manifest"
    );
    let header_digest = header.digest()?;
    let wal_digest = digest_v7_prefix(reader, sealed_end)?;
    let discovery = discover_frontier_candidates(reader, sealed_end, &header_digest)?;
    let terminal = discovery
        .candidates
        .iter()
        .find(|candidate| candidate.frame_offset == terminal_offset)
        .context("v7 PITR WAL has no canonical terminal FRONTIER")?;
    let boundary = ImmutableBoundary {
        active,
        sealed_end,
        terminal_frontier_digest: terminal.frame_digest,
        wal_digest,
    };
    let selection = select_recovery_candidate(
        reader,
        sealed_end,
        &discovery,
        WalV7RecoveryAuthority::Sealed {
            predecessor,
            boundary,
        },
    )?;
    ensure!(
        selection.candidate.frame_offset == terminal_offset,
        "v7 PITR terminal FRONTIER is not at the end of the sealed image"
    );

    let seal = V7Seal {
        header,
        boundary,
        entries: collect_v7_seal_entries(reader, sealed_end, header)?,
    };
    seal.validate()?;
    let bytes = seal.encode()?;
    ensure!(
        V7Seal::decode(&bytes, sealed_end)? == seal,
        "v7 PITR seal codec round-trip mismatch"
    );

    Ok((seal, bytes))
}

fn digest_v7_prefix<R: Read + Seek>(reader: &mut R, sealed_end: u64) -> Result<[u8; 32]> {
    const HASH_BUFFER_BYTES: usize = 64 * 1024;

    reader
        .seek(SeekFrom::Start(0))
        .context("seek v7 PITR WAL to hash its sealed prefix")?;
    let mut remaining = sealed_end;
    let mut buffer = [0_u8; HASH_BUFFER_BYTES];
    let mut hasher = Sha256::new();
    while remaining > 0 {
        let read_len = usize::try_from(remaining.min(HASH_BUFFER_BYTES as u64))?;
        reader
            .read_exact(&mut buffer[..read_len])
            .context("read v7 PITR WAL while hashing its sealed prefix")?;
        hasher.update(&buffer[..read_len]);
        remaining -= u64::try_from(read_len)?;
    }

    Ok(hasher.finalize().into())
}

fn collect_v7_seal_entries<R: Read + Seek>(
    reader: &mut R,
    sealed_end: u64,
    header: WalV7Header,
) -> Result<Vec<V7SealEntry>> {
    let mut entries = Vec::new();
    walk_v7_seal_entries_from_reader(
        reader,
        sealed_end,
        header,
        crate::pitr::LIVE_WAL_V5_LIMITS,
        |entry, _| {
            entries
                .try_reserve(1)
                .map_err(|error| anyhow::anyhow!("grow v7 PITR seal index: {error}"))?;
            entries.push(entry);

            Ok(())
        },
    )?;

    Ok(entries)
}

fn walk_v7_seal_entries(
    wal: &[u8],
    header: WalV7Header,
    limits: WalV5Limits,
    visit_batch: impl FnMut(V7SealEntry, WalBatch) -> Result<()>,
) -> Result<()> {
    let mut reader = std::io::Cursor::new(wal);

    walk_v7_seal_entries_from_reader(
        &mut reader,
        u64::try_from(wal.len())?,
        header,
        limits,
        visit_batch,
    )
}

fn walk_v7_seal_entries_from_reader<R: Read + Seek>(
    reader: &mut R,
    sealed_end: u64,
    header: WalV7Header,
    limits: WalV5Limits,
    mut visit_batch: impl FnMut(V7SealEntry, WalBatch) -> Result<()>,
) -> Result<()> {
    let limits = limits.validate()?;
    let max_batch_len = WAL_V7_LOGICAL_BATCH_HEADER_LEN
        .checked_add(limits.max_batch_data_bytes)
        .ok_or_else(|| anyhow::anyhow!("v7 PITR batch byte limit overflows"))?;
    ensure!(
        sealed_end >= (WAL_V7_HEADER_LEN + WAL_V7_FRAME_LEN) as u64
            && sealed_end.is_multiple_of(WAL_V7_FRAME_LEN as u64),
        "v7 PITR WAL image has an invalid length"
    );
    let terminal_offset = sealed_end - WAL_V7_FRAME_LEN as u64;
    let header_digest = header.digest()?;
    let data_start = WAL_V7_HEADER_LEN as u64 + WAL_V7_FRAME_LEN as u64;
    if terminal_offset < data_start {
        ensure!(
            terminal_offset == WAL_V7_HEADER_LEN as u64,
            "empty v7 PITR WAL has an invalid terminal FRONTIER offset"
        );
        return Ok(());
    }
    let mut offset = data_start;
    let mut expected_ticket = 0_u64;
    while offset < terminal_offset {
        let encoded = read_v7_seal_frame(reader, offset, terminal_offset)?;
        let frame = decode_frame_structural(&encoded, offset, &header_digest)?;
        match frame.kind {
            WalV7FrameKind::Frontier => {
                let frontier = crate::wal::v7::codec::WalV7Frontier::decode_body(&frame.body)?;
                if frontier.generation != 0 {
                    ensure!(
                        frontier.ticket_end <= expected_ticket,
                        "v7 PITR FRONTIER covers a batch absent from its physical prefix"
                    );
                }
                offset += WAL_V7_FRAME_LEN as u64;
            }
            WalV7FrameKind::Data => {
                let (first, payload) = WalV7DataFragmentHeader::decode_body(&frame.body)?;
                ensure!(
                    first.segment_ticket == expected_ticket && first.fragment_index == 0,
                    "v7 PITR DATA tickets are not contiguous"
                );
                let batch_len = usize::try_from(first.batch_bytes)?;
                ensure!(
                    batch_len <= max_batch_len,
                    "v7 PITR DATA batch exceeds configured byte limit"
                );
                let mut logical = Vec::new();
                logical
                    .try_reserve_exact(batch_len)
                    .map_err(|error| anyhow::anyhow!("reserve v7 PITR batch: {error}"))?;
                logical.extend_from_slice(payload);
                for fragment_index in 1..usize::try_from(first.fragment_count)? {
                    let fragment_offset = offset
                        .checked_add(
                            u64::try_from(fragment_index)?
                                .checked_mul(WAL_V7_FRAME_LEN as u64)
                                .ok_or_else(|| anyhow::anyhow!("v7 fragment offset overflows"))?,
                        )
                        .ok_or_else(|| anyhow::anyhow!("v7 fragment offset overflows"))?;
                    ensure!(
                        fragment_offset < terminal_offset,
                        "v7 PITR DATA batch extends into terminal FRONTIER"
                    );
                    let fragment_encoded =
                        read_v7_seal_frame(reader, fragment_offset, terminal_offset)?;
                    let fragment_frame = decode_frame_structural(
                        &fragment_encoded,
                        fragment_offset,
                        &header_digest,
                    )?;
                    ensure!(
                        fragment_frame.kind == WalV7FrameKind::Data,
                        "v7 PITR DATA batch is interleaved"
                    );
                    let (fragment, fragment_payload) =
                        WalV7DataFragmentHeader::decode_body(&fragment_frame.body)?;
                    ensure!(
                        fragment.segment_ticket == first.segment_ticket
                            && fragment.fragment_index == u32::try_from(fragment_index)?
                            && fragment.fragment_count == first.fragment_count
                            && fragment.batch_bytes == first.batch_bytes,
                        "v7 PITR DATA fragments disagree"
                    );
                    logical.extend_from_slice(fragment_payload);
                }
                ensure!(
                    logical.len() == batch_len,
                    "v7 PITR DATA batch length mismatch"
                );
                ensure!(
                    batch_len >= WAL_V7_LOGICAL_BATCH_HEADER_LEN,
                    "v7 PITR DATA batch is shorter than its logical header"
                );
                let data = &logical[WAL_V7_LOGICAL_BATCH_HEADER_LEN..];
                let logical_header = WalV7LogicalBatchHeader::decode(
                    &logical[..WAL_V7_LOGICAL_BATCH_HEADER_LEN],
                    data,
                    first.segment_ticket,
                    first.batch_bytes,
                    limits,
                )?;
                let recorded_at = RecordedAt {
                    secs: logical_header.recorded_at_secs,
                    nanos: logical_header.recorded_at_nanos,
                };
                let batch = decode_wal_entry_stream(
                    logical_header.commit_ts,
                    recorded_at,
                    logical_header.entry_count,
                    data,
                    limits,
                )?;
                visit_batch(
                    V7SealEntry {
                        ticket: expected_ticket,
                        first_data_offset: offset,
                        commit_ts: batch.commit_ts,
                        recorded_at: batch.recorded_at,
                    },
                    batch,
                )?;
                expected_ticket = expected_ticket
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("v7 PITR ticket count overflows"))?;
                offset = offset
                    .checked_add(
                        u64::from(first.fragment_count)
                            .checked_mul(WAL_V7_FRAME_LEN as u64)
                            .ok_or_else(|| anyhow::anyhow!("v7 DATA batch span overflows"))?,
                    )
                    .ok_or_else(|| anyhow::anyhow!("v7 DATA batch end overflows"))?;
            }
        }
    }
    ensure!(
        offset == terminal_offset,
        "v7 PITR WAL has bytes between batches and terminal FRONTIER"
    );

    Ok(())
}

fn read_v7_seal_frame<R: Read + Seek>(
    reader: &mut R,
    frame_offset: u64,
    exclusive_end: u64,
) -> Result<[u8; WAL_V7_FRAME_LEN]> {
    let frame_end = frame_offset
        .checked_add(WAL_V7_FRAME_LEN as u64)
        .ok_or_else(|| anyhow::anyhow!("v7 PITR frame range overflows"))?;
    ensure!(
        frame_end <= exclusive_end,
        "v7 PITR frame extends past the sealed DATA prefix"
    );
    reader
        .seek(SeekFrom::Start(frame_offset))
        .with_context(|| format!("seek v7 PITR WAL to frame {frame_offset}"))?;
    let mut frame = [0; WAL_V7_FRAME_LEN];
    reader
        .read_exact(&mut frame)
        .with_context(|| format!("read v7 PITR WAL frame at {frame_offset}"))?;

    Ok(frame)
}

/// Walk a v5-family segment: collect its seal entries, extend `hasher` with
/// exactly the bytes `rule` covers, and return the aligned logical length the walk
/// ended at. One implementation serves both rules, so a rebuild and a live
/// accumulator can never disagree about what a digest covers.
pub(crate) fn walk_v5_segment(
    hasher: &mut Sha256,
    wal: &[u8],
    rule: crate::pitr::WalDigestRule,
) -> Result<(u64, Vec<SealEntry>)> {
    ensure!(wal.len() >= WAL_V5_HEADER_LEN, "PITR WAL is truncated");
    let mut offset = WAL_V5_HEADER_LEN;
    let mut entries = Vec::new();
    let mut spans = Vec::new();

    while offset < wal.len() {
        if wal[offset..].iter().all(|byte| *byte == 0) {
            break;
        }
        let decoded = crate::pitr::decode_v5_batch(wal, offset, crate::pitr::LIVE_WAL_V5_LIMITS)?;
        entries.push(SealEntry {
            commit_ts: decoded.batch.commit_ts,
            recorded_at: decoded.batch.recorded_at,
        });
        spans.push((offset, decoded.logical_end, decoded.data_end - offset));
        offset = decoded.logical_end;
    }
    match rule {
        // A prefix rule covers every byte written so far, including the padding
        // between and after the batches.
        crate::pitr::WalDigestRule::WholeAlignedPrefix => hasher.update(&wal[..offset]),
        crate::pitr::WalDigestRule::LogicalBatches => {
            hasher.update(&wal[..WAL_V5_HEADER_LEN]);
            for (start, end, logical_len) in spans {
                hasher.update(rule.batch_slice(&wal[start..end], logical_len));
            }
        }
    }

    Ok((offset as u64, entries))
}

/// Recompute a segment's `wal_digest` from its bytes.
///
/// `rule` is checked against the rule the file's own version selects rather than
/// trusted: every caller passes a rule it took from somewhere else - a catalog
/// entry, a seal echo, a caller's parameter - and a mismatch there would otherwise
/// show up only as a digest that never matches.
pub(crate) fn wal_digest(wal: &[u8], rule: crate::pitr::WalDigestRule) -> Result<[u8; 32]> {
    let file_rule =
        crate::pitr::wal_digest_rule(crate::pitr::decode_v5_file_header(wal)?.wal_format_version)?;
    ensure!(
        file_rule == rule,
        "PITR WAL digest rule does not match the segment's own format version"
    );
    let mut hasher = Sha256::new();
    walk_v5_segment(&mut hasher, wal, rule)?;

    Ok(hasher.finalize().into())
}

pub(crate) fn build_v5_seal(wal: &[u8]) -> Result<(V5Seal, Vec<u8>)> {
    let header = crate::pitr::decode_v5_file_header(wal)?;
    // The file decides the rule, so a segment written before the change keeps
    // verifying under the rule it was written with.
    let rule = crate::pitr::wal_digest_rule(header.wal_format_version)?;
    let mut hasher = Sha256::new();
    let (logical_length, entries) = walk_v5_segment(&mut hasher, wal, rule)?;
    let wal_digest = hasher.finalize().into();
    let seal = V5Seal {
        header,
        wal_digest,
        logical_length,
        entries,
    };
    let bytes = seal.encode()?;

    Ok((seal, bytes))
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, Read, Seek, SeekFrom};

    use super::*;

    struct PrefixReader<'a> {
        cursor: Cursor<&'a [u8]>,
        read_limit: u64,
        read_beyond_limit: bool,
    }

    impl Read for PrefixReader<'_> {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            if self.cursor.position() + buffer.len() as u64 > self.read_limit {
                self.read_beyond_limit = true;
                return Err(std::io::Error::other(
                    "read beyond first oversized DATA fragment",
                ));
            }

            self.cursor.read(buffer)
        }
    }

    impl Seek for PrefixReader<'_> {
        fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
            self.cursor.seek(position)
        }
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    fn fixture(name: &str) -> Vec<u8> {
        std::fs::read(
            concat!(env!("CARGO_MANIFEST_DIR"), "/src/tests/fixtures/",).to_string() + name,
        )
        .unwrap()
    }

    fn v7_fixture(batches: &[(u64, RecordedAt)]) -> Result<(Vec<u8>, WalV7Header, ActiveBoundary)> {
        let epoch = crate::pitr::ArchiveEpochId([2; 16]);
        let header = WalV7Header {
            timeline_id: crate::pitr::TimelineId([1; 16]),
            archive_epoch_id: epoch,
            segment_id: crate::pitr::SegmentId(3),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: epoch,
            },
            incarnation: [4; 16],
        };
        let header_bytes = header.encode()?;
        let header_digest = header.digest()?;
        let generation_zero = encode_generation_zero_frontier(header_digest)?;
        let mut previous_frontier = WalV7Frontier {
            generation: 0,
            ticket_end: 0,
            durable_end: WAL_V7_HEADER_LEN as u64,
            last_commit_ts: 0,
            prefix_digest: header_digest,
            previous_frontier_offset: 0,
            previous_frontier_digest: [0; 32],
        };
        let mut previous_frontier_offset = WAL_V7_HEADER_LEN as u64;
        let mut previous_frontier_digest = frame_record_digest(&generation_zero)?;
        let mut image = header_bytes.to_vec();
        image.extend_from_slice(&generation_zero);
        let mut logical_hasher = Sha256::new();
        logical_hasher.update(header_bytes);
        let limits = crate::pitr::LIVE_WAL_V5_LIMITS;

        for (ticket, &(commit_ts, recorded_at)) in batches.iter().enumerate() {
            let ticket = u64::try_from(ticket)?;
            let batch = crate::pitr::WalBatch {
                commit_ts,
                recorded_at,
                entries: vec![crate::pitr::WalEntry::Put {
                    key: format!("key-{ticket}").into_bytes(),
                    value: format!("value-{ticket}").into_bytes(),
                }],
            };
            let logical = encode_logical_batch(ticket, &batch, limits)?;
            let fragment_count =
                crate::wal::v7::codec::data_fragment_count(u64::try_from(logical.len())?)
                    .context("v7 test batch has no valid fragment count")?;
            let frame_bytes = usize::try_from(fragment_count)?
                .checked_mul(WAL_V7_FRAME_LEN)
                .context("v7 test frame length overflows")?;
            let first_data_offset = u64::try_from(image.len())?;
            let mut frames = vec![0; frame_bytes];
            let written = encode_data_frames_into(
                header_digest,
                first_data_offset,
                ticket,
                &logical,
                limits,
                &mut frames,
            )?;
            ensure!(
                written == frame_bytes,
                "v7 test batch frame length mismatch"
            );
            image.extend_from_slice(&frames);
            logical_hasher.update(&logical);

            let frame_offset = u64::try_from(image.len())?;
            let frontier = WalV7Frontier {
                generation: ticket + 1,
                ticket_end: ticket + 1,
                durable_end: frame_offset,
                last_commit_ts: commit_ts,
                prefix_digest: logical_hasher.clone().finalize().into(),
                previous_frontier_offset,
                previous_frontier_digest,
            };
            let frame = encode_frontier_successor(
                frontier,
                previous_frontier,
                previous_frontier_offset,
                &previous_frontier_digest,
                frame_offset,
                header_digest,
            )?;
            previous_frontier_digest = frame_record_digest(&frame)?;
            previous_frontier_offset = frame_offset;
            previous_frontier = frontier;
            image.extend_from_slice(&frame);
        }

        let active = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V7,
            ticket_end: u64::try_from(batches.len())?,
            durable_end: if batches.is_empty() {
                WAL_V7_HEADER_LEN as u64
            } else {
                previous_frontier_offset
            },
            last_commit_ts: batches.last().map_or(0, |(commit_ts, _)| *commit_ts),
            prefix_digest: logical_hasher.finalize().into(),
            wal_header_flags: 0,
        };

        Ok((image, header, active))
    }

    fn v8_empty_fixture() -> Result<V8Seal> {
        let archive_epoch_id = crate::pitr::ArchiveEpochId([2; 16]);
        let header = crate::wal::v8::codec::WalV8Header {
            timeline_id: crate::pitr::TimelineId([1; 16]),
            archive_epoch_id,
            segment_id: crate::pitr::SegmentId(3),
            predecessor: ChainAnchor::Genesis { archive_epoch_id },
            incarnation: [4; 16],
            flags: 0,
        };
        let boundary = ImmutableBoundary {
            active: ActiveBoundary {
                timeline_id: header.timeline_id.0,
                archive_epoch_id: header.archive_epoch_id.0,
                segment_id: header.segment_id.0,
                incarnation: header.incarnation,
                wal_format: crate::pitr::manifest::PitrWalFormat::V8,
                ticket_end: 0,
                durable_end: crate::wal::v8::WAL_V8_HEADER_LEN as u64,
                last_commit_ts: 0,
                prefix_digest: header.initial_prefix_digest()?,
                wal_header_flags: 0,
            },
            sealed_end: (crate::wal::v8::WAL_V8_HEADER_LEN
                + crate::wal::v8::codec::WAL_V8_FRAME_LEN) as u64,
            terminal_frontier_digest: [0x55; 32],
            wal_digest: [0x66; 32],
        };

        Ok(V8Seal {
            header,
            boundary,
            entries: Vec::new(),
        })
    }

    fn v8_one_batch_fixture() -> Result<(Vec<u8>, V8Seal)> {
        use crate::wal::v8::{
            codec::{
                WAL_V8_FRAME_LEN, WalV8DataFragmentHeader, WalV8Frontier, WalV8LogicalBatchHeader,
                decode_frame_structural, encode_data_frame, encode_frontier_successor,
                encode_generation_zero_frontier, frame_record_digest,
            },
            digest::{WalV8EntryHasher, advance_prefix, batch_digest},
        };

        let archive_epoch_id = crate::pitr::ArchiveEpochId([2; 16]);
        let header = crate::wal::v8::codec::WalV8Header {
            timeline_id: crate::pitr::TimelineId([1; 16]),
            archive_epoch_id,
            segment_id: crate::pitr::SegmentId(3),
            predecessor: ChainAnchor::Genesis { archive_epoch_id },
            incarnation: [4; 16],
            flags: 0,
        };
        let header_bytes = header.encode()?;
        let physical_header_digest = header.physical_digest()?;
        let initial_prefix_digest = header.initial_prefix_digest()?;
        let generation_zero =
            encode_generation_zero_frontier(physical_header_digest, initial_prefix_digest)?;
        let generation_zero_frame = decode_frame_structural(
            &generation_zero,
            crate::wal::v8::WAL_V8_HEADER_LEN as u64,
            &physical_header_digest,
            &initial_prefix_digest,
        )?;
        let generation_zero_frontier = WalV8Frontier::decode_body(&generation_zero_frame.body)?;
        let generation_zero_digest = frame_record_digest(&generation_zero)?;

        let batch = WalBatch {
            commit_ts: 1,
            recorded_at: RecordedAt {
                secs: -2,
                nanos: 500_000_000,
            },
            entries: vec![crate::pitr::WalEntry::Put {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            }],
        };
        let limits = crate::pitr::LIVE_WAL_V5_LIMITS;
        let stream = crate::pitr::CanonicalWalEntryStream::new(&batch, limits)?;
        let mut entry_stream = vec![0; stream.data_len()];
        let (entry_len, entry_crc) = stream.encode_into(&mut entry_stream)?;
        ensure!(
            entry_len == entry_stream.len(),
            "v8 fixture entry length mismatch"
        );
        let logical_header = WalV8LogicalBatchHeader {
            segment_ticket: 0,
            commit_ts: batch.commit_ts,
            recorded_at_secs: batch.recorded_at.secs,
            recorded_at_nanos: batch.recorded_at.nanos,
            entry_count: stream.entry_count(),
        }
        .encode_with_data_crc(entry_len, entry_crc, limits)?;
        let mut logical_batch = Vec::with_capacity(logical_header.len() + entry_stream.len());
        logical_batch.extend_from_slice(&logical_header);
        logical_batch.extend_from_slice(&entry_stream);

        let mut entry_hasher = WalV8EntryHasher::new(u64::try_from(entry_stream.len())?);
        entry_hasher.update(&entry_stream)?;
        let entry_digest = entry_hasher.finish()?;
        let batch_digest = batch_digest(&logical_header, &entry_digest);
        let prefix_digest = advance_prefix(
            &initial_prefix_digest,
            0,
            u64::try_from(logical_batch.len())?,
            &batch_digest,
        );

        let first_data_offset = (crate::wal::v8::WAL_V8_HEADER_LEN + WAL_V8_FRAME_LEN) as u64;
        let fragment = WalV8DataFragmentHeader {
            segment_ticket: 0,
            fragment_index: 0,
            fragment_count: 1,
            batch_bytes: u64::try_from(logical_batch.len())?,
        };
        let data_body = fragment.encode_body(&logical_batch)?;
        let data_frame = encode_data_frame(
            physical_header_digest,
            initial_prefix_digest,
            first_data_offset,
            &data_body,
        )?;
        let terminal_offset = first_data_offset + WAL_V8_FRAME_LEN as u64;
        let terminal_frontier = WalV8Frontier {
            generation: 1,
            ticket_end: 1,
            durable_end: terminal_offset,
            last_commit_ts: batch.commit_ts,
            prefix_digest,
            previous_frontier_offset: crate::wal::v8::WAL_V8_HEADER_LEN as u64,
            previous_frontier_digest: generation_zero_digest,
        };
        let terminal_frame = encode_frontier_successor(
            terminal_frontier,
            generation_zero_frontier,
            crate::wal::v8::WAL_V8_HEADER_LEN as u64,
            &generation_zero_digest,
            terminal_offset,
            physical_header_digest,
            initial_prefix_digest,
        )?;

        let mut wal = Vec::new();
        wal.extend_from_slice(&header_bytes);
        wal.extend_from_slice(&generation_zero);
        wal.extend_from_slice(&data_frame);
        wal.extend_from_slice(&terminal_frame);
        let sealed_end = u64::try_from(wal.len())?;
        let seal = V8Seal {
            header,
            boundary: ImmutableBoundary {
                active: ActiveBoundary {
                    timeline_id: header.timeline_id.0,
                    archive_epoch_id: header.archive_epoch_id.0,
                    segment_id: header.segment_id.0,
                    incarnation: header.incarnation,
                    wal_format: crate::pitr::manifest::PitrWalFormat::V8,
                    ticket_end: 1,
                    durable_end: terminal_offset,
                    last_commit_ts: batch.commit_ts,
                    prefix_digest,
                    wal_header_flags: 0,
                },
                sealed_end,
                terminal_frontier_digest: frame_record_digest(&terminal_frame)?,
                wal_digest: Sha256::digest(&wal).into(),
            },
            entries: vec![V8SealEntry {
                ticket: 0,
                first_data_offset,
                packed_record_index: None,
                commit_ts: batch.commit_ts,
                recorded_at: batch.recorded_at,
            }],
        };
        seal.validate()?;

        Ok((wal, seal))
    }

    #[cfg(target_os = "linux")]
    fn v7_catalog_metadata(
        wal: &[u8],
        seal: &V7Seal,
        seal_bytes: &[u8],
    ) -> Result<crate::pitr::catalog::SegmentMetadata> {
        let wal_digest: [u8; 32] = Sha256::digest(wal).into();
        let seal_digest: [u8; 32] = Sha256::digest(seal_bytes).into();
        let mut source_identity = Sha256::new();
        source_identity.update(wal_digest);
        source_identity.update(seal_digest);

        Ok(crate::pitr::catalog::SegmentMetadata {
            key: crate::pitr::catalog::SegmentKey {
                repository_id: [9; 16],
                timeline_id: seal.header.timeline_id,
                archive_epoch_id: seal.header.archive_epoch_id,
                segment_id: seal.header.segment_id,
            },
            wal_format_version: crate::wal::format::WAL_FORMAT_VERSION_V7,
            seal_format_version: 2,
            immutable_boundary: Some(Box::new(seal.boundary)),
            anchor: crate::pitr::SegmentAnchor {
                segment_id: seal.header.segment_id,
                wal_digest,
                seal_digest,
            },
            predecessor: seal.header.predecessor,
            first_commit_ts: seal.entries.first().map(|entry| entry.commit_ts),
            last_commit_ts: seal.entries.last().map(|entry| entry.commit_ts),
            batch_count: u64::try_from(seal.entries.len())?,
            logical_bytes: u64::try_from(wal.len())?,
            wal_bytes: u64::try_from(wal.len())?,
            wal_digest,
            seal_digest,
            source_identity: source_identity.finalize().into(),
        })
    }

    fn refresh_v7_seal_header_crc(bytes: &mut [u8]) {
        let header_crc = crc32fast::hash(&bytes[8..316]);
        bytes[316..320].copy_from_slice(&header_crc.to_be_bytes());
    }

    /// A v6 digest against a preimage written out by hand.
    ///
    /// Without this the suite cannot tell a narrowed digest from a padded one: every
    /// other v6 expectation is either computed by the code under test or satisfied by
    /// a different mechanism. The padding-tamper assertions pass under either rule
    /// (the parser refuses a nonzero gap byte before any digest is compared), and the
    /// "digest differs from the whole file" assertion holds for a file with a
    /// preallocated tail whatever the rule. Here the bytes are enumerated explicitly -
    /// header, then each batch's own `data_end - offset` bytes - so a digest that
    /// stopped stripping the padding disagrees and fails.
    #[test]
    fn v6_digest_covers_the_header_and_each_batch_without_its_padding() {
        let header = crate::pitr::WalV5Header {
            wal_format_version: crate::pitr::WAL_V5_VERSION,
            timeline_id: crate::pitr::TimelineId([7; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([8; 16]),
            segment_id: crate::pitr::SegmentId(9),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: crate::pitr::ArchiveEpochId([8; 16]),
            },
        };
        let mut wal = crate::pitr::encode_v5_file_header(header).unwrap().to_vec();
        for (commit_ts, key, value) in [
            (1_u64, &b"alpha"[..], &b"one"[..]),
            (2, &b"beta"[..], &b"two-longer-value"[..]),
        ] {
            wal.extend_from_slice(
                &crate::pitr::encode_v5_batch(
                    &crate::pitr::WalBatch {
                        commit_ts,
                        recorded_at: RecordedAt {
                            secs: commit_ts as i64,
                            nanos: 7,
                        },
                        entries: vec![crate::pitr::WalEntry::Put {
                            key: key.to_vec(),
                            value: value.to_vec(),
                        }],
                    },
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                )
                .unwrap(),
            );
        }

        let mut expected = Sha256::new();
        expected.update(&wal[..WAL_V5_HEADER_LEN]);
        let mut offset = WAL_V5_HEADER_LEN;
        let mut padding = 0_usize;
        let mut batches = 0_usize;
        while offset < wal.len() {
            let decoded =
                crate::pitr::decode_v5_batch(&wal, offset, crate::pitr::LIVE_WAL_V5_LIMITS)
                    .unwrap();
            expected.update(&wal[offset..decoded.data_end]);
            padding += decoded.logical_end - decoded.data_end;
            batches += 1;
            offset = decoded.logical_end;
        }
        // A fixture without padding cannot tell the two rules apart.
        assert_eq!(batches, 2);
        assert!(padding > 0, "expected alignment padding to strip");
        let expected: [u8; 32] = expected.finalize().into();

        let (seal, _) = build_v5_seal(&wal).unwrap();
        assert_eq!(seal.header.wal_format_version, crate::pitr::WAL_V5_VERSION);
        assert_eq!(seal.wal_digest, expected);
        // And it is not the whole-file hash, which is what the legacy rule would give.
        assert_ne!(seal.wal_digest, <[u8; 32]>::from(Sha256::digest(&wal)));
        // The legacy rule is refused on this file rather than silently answering.
        assert!(wal_digest(&wal, crate::pitr::WalDigestRule::WholeAlignedPrefix).is_err());
    }

    /// A v5 segment written by the tree *before* the logical-batch digest existed,
    /// committed byte for byte at `src/tests/fixtures/pitr-v5-segment.{wal,seal}`.
    ///
    /// A pinned digest guards a digest function; a pinned file guards the encoder,
    /// the version the segment carries, the rule that version selects, the seal
    /// echo and every reader at once. Segments written before the change verify
    /// forever, so this is the test that must fail first if that stops being true.
    #[test]
    fn legacy_segment_fixture_still_verifies_under_its_own_rule() {
        let wal = fixture("pitr-v5-segment.wal");
        let frozen_seal = fixture("pitr-v5-segment.seal");
        assert_eq!(
            hex(&Sha256::digest(&wal)),
            "4b6c684db2fb59eb0b9febfafa6f371c7f379e52f6c52179d966dd28ef92e03b"
        );
        assert_eq!(
            hex(&Sha256::digest(&frozen_seal)),
            "173aa1f4c3114d6a05427d666753612af8295eafc7ee0f3284cd8a3352b55542"
        );

        // Rebuilding reproduces the frozen seal rather than merely agreeing with it:
        // same digest, same entries, same logical length, and a seal that encodes to
        // the same bytes.
        let (seal, seal_bytes) = build_v5_seal(&wal).unwrap();
        assert_eq!(seal_bytes, frozen_seal);
        assert_eq!(
            seal.header.wal_format_version,
            crate::pitr::WAL_V5_VERSION_LEGACY
        );
        assert_eq!(seal.logical_length, 12288);
        assert_eq!(seal.entries.len(), 2);
        // The echo the reader trusts is the segment's own version, so the legacy
        // rule is selected by the file and nobody has to be told which to use.
        assert_eq!(
            crate::pitr::wal_digest_rule(seal.header.wal_format_version).unwrap(),
            crate::pitr::WalDigestRule::WholeAlignedPrefix
        );

        // Under its own rule the digest is the whole file's, exactly as before.
        assert_eq!(
            wal_digest(&wal, crate::pitr::WalDigestRule::WholeAlignedPrefix).unwrap(),
            <[u8; 32]>::from(Sha256::digest(&wal))
        );
        // Under the new rule it is refused, not silently different: a caller that
        // reads the rule from anywhere but the file gets a named error.
        let error = wal_digest(&wal, crate::pitr::WalDigestRule::LogicalBatches).unwrap_err();
        assert!(
            error.to_string().contains("does not match"),
            "unexpected error: {error}"
        );

        // What the new rule would skip here: the batches' own bytes against a file
        // that is two thirds alignment padding.
        let mut logical = WAL_V5_HEADER_LEN;
        let mut offset = WAL_V5_HEADER_LEN;
        while offset < wal.len() {
            let decoded =
                crate::pitr::decode_v5_batch(&wal, offset, crate::pitr::LIVE_WAL_V5_LIMITS)
                    .unwrap();
            logical += decoded.data_end - offset;
            offset = decoded.logical_end;
        }
        assert_eq!(logical, 4232);
        assert_eq!(wal.len(), 12288);
    }

    #[test]
    fn empty_header_seal_round_trips() {
        let header = WalV5Header {
            wal_format_version: crate::pitr::WAL_V5_VERSION,
            timeline_id: crate::pitr::TimelineId([1; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([2; 16]),
            segment_id: crate::pitr::SegmentId(3),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: crate::pitr::ArchiveEpochId([2; 16]),
            },
        };
        let seal = V5Seal {
            header,
            wal_digest: [4; 32],
            logical_length: WAL_V5_HEADER_LEN as u64,
            entries: Vec::new(),
        };
        assert_eq!(V5Seal::decode(&seal.encode().unwrap()).unwrap(), seal);
    }

    #[test]
    fn segment_predecessor_round_trips() {
        let seal = V5Seal {
            header: WalV5Header {
                wal_format_version: crate::pitr::WAL_V5_VERSION,
                timeline_id: crate::pitr::TimelineId([1; 16]),
                archive_epoch_id: crate::pitr::ArchiveEpochId([2; 16]),
                segment_id: crate::pitr::SegmentId(4),
                predecessor: ChainAnchor::Segment(crate::pitr::SegmentAnchor {
                    segment_id: crate::pitr::SegmentId(3),
                    wal_digest: [5; 32],
                    seal_digest: [6; 32],
                }),
            },
            wal_digest: [7; 32],
            logical_length: WAL_V5_HEADER_LEN as u64,
            entries: Vec::new(),
        };
        assert_eq!(V5Seal::decode(&seal.encode().unwrap()).unwrap(), seal);
    }

    #[test]
    fn build_seal_indexes_v5_batches_and_logical_prefix() {
        let header = WalV5Header {
            wal_format_version: crate::pitr::WAL_V5_VERSION,
            timeline_id: crate::pitr::TimelineId([1; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([2; 16]),
            segment_id: crate::pitr::SegmentId(3),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: crate::pitr::ArchiveEpochId([2; 16]),
            },
        };
        let batch = crate::pitr::WalBatch {
            commit_ts: 7,
            recorded_at: RecordedAt {
                secs: 11,
                nanos: 12,
            },
            entries: vec![crate::pitr::WalEntry::Put {
                key: b"key".to_vec(),
                value: b"value".to_vec(),
            }],
        };
        let mut wal = crate::pitr::encode_v5_file_header(header).unwrap().to_vec();
        wal.extend_from_slice(
            &crate::pitr::encode_v5_batch(&batch, crate::pitr::LIVE_WAL_V5_LIMITS).unwrap(),
        );
        let (seal, bytes) = build_v5_seal(&wal).unwrap();
        assert_eq!(seal.first_commit_ts(), Some(7));
        assert_eq!(seal.last_commit_ts(), Some(7));
        assert_eq!(seal.entries.len(), 1);
        assert_eq!(V5Seal::decode(&bytes).unwrap(), seal);
    }

    #[test]
    fn v7_seal_round_trips_and_verifies_ticket_offsets() -> Result<()> {
        let batches = [
            (
                10,
                RecordedAt {
                    secs: 100,
                    nanos: 2,
                },
            ),
            (
                20,
                RecordedAt {
                    secs: 101,
                    nanos: 3,
                },
            ),
        ];
        let (wal, header, active) = v7_fixture(&batches)?;
        let (seal, bytes) = build_v7_seal(&wal, active, header.predecessor)?;

        assert_eq!(seal.entries.len(), 2);
        assert_eq!(seal.entries[0].ticket, 0);
        assert_eq!(
            seal.entries[0].first_data_offset,
            2 * WAL_V7_FRAME_LEN as u64
        );
        assert_eq!(seal.entries[0].commit_ts, 10);
        assert_eq!(seal.entries[1].ticket, 1);
        assert_eq!(
            seal.entries[1].first_data_offset,
            4 * WAL_V7_FRAME_LEN as u64
        );
        assert_eq!(seal.entries[1].commit_ts, 20);
        assert_eq!(&bytes[..8], V7_MAGIC);
        assert_eq!(u16::from_be_bytes(bytes[8..10].try_into()?), V7_VERSION);
        assert_eq!(
            u16::from_be_bytes(bytes[10..12].try_into()?) as usize,
            V7_HEADER_BYTES
        );
        assert_eq!(
            u16::from_be_bytes(bytes[12..14].try_into()?),
            crate::wal::format::WAL_FORMAT_VERSION_V7
        );
        assert_eq!(u64::from_be_bytes(bytes[152..160].try_into()?), 2);
        assert_eq!(
            u64::from_be_bytes(bytes[160..168].try_into()?),
            active.durable_end
        );
        assert_eq!(
            u64::from_be_bytes(bytes[V7_HEADER_BYTES..V7_HEADER_BYTES + 8].try_into()?),
            0
        );
        assert_eq!(
            u64::from_be_bytes(bytes[V7_HEADER_BYTES + 8..V7_HEADER_BYTES + 16].try_into()?),
            2 * WAL_V7_FRAME_LEN as u64
        );
        assert_eq!(V7Seal::decode(&bytes, crate::wal::MAX_WAL_FILE_SIZE)?, seal);
        seal.verify_wal(&wal)?;

        let mut wrong_index = seal.clone();
        // This points at the valid interleaved FRONTIER between the two batches.
        wrong_index.entries[0].first_data_offset = 3 * WAL_V7_FRAME_LEN as u64;
        assert!(wrong_index.encode().is_ok());
        assert!(wrong_index.verify_wal(&wal).is_err());

        let mut damaged_wal = wal.clone();
        damaged_wal[2 * WAL_V7_FRAME_LEN + 100] ^= 1;
        assert!(seal.verify_wal(&damaged_wal).is_err());

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v7_archived_base_is_visible_after_repository_reopen() -> Result<()> {
        let recorded_at = [
            RecordedAt {
                secs: 100,
                nanos: 2,
            },
            RecordedAt {
                secs: 101,
                nanos: 3,
            },
        ];
        let (wal, header, active) = v7_fixture(&[(10, recorded_at[0]), (20, recorded_at[1])])?;
        let (seal, seal_bytes) = build_v7_seal(&wal, active, header.predecessor)?;
        let mut metadata = v7_catalog_metadata(&wal, &seal, &seal_bytes)?;
        let dir = tempfile::tempdir()?;
        let parent = crate::backup::open_directory_no_follow(dir.path())?;
        crate::backup::bootstrap_repository(&parent, "repository")?;
        let repository_path = dir.path().join("repository");
        let mut repository = crate::backup::BackupRepository::open(&repository_path)?;
        let repository_id = repository.ensure_pitr_repository_identity()?;
        metadata.key.repository_id = repository_id;

        let base_time = crate::pitr::manifest::PersistedRecordedAt { secs: 1, nanos: 0 };
        let snapshot = serde_json::to_vec(&crate::manifest::ManifestRecord::Snapshot {
            l0_sstables: Vec::new(),
            levels: Vec::new(),
            range_only_ssts: Vec::new(),
            next_sst_id: 0,
            vlog_references: Vec::new(),
            imm_memtable_ids: Vec::new(),
            pitr_memtable_segments: Vec::new(),
            active_compaction_filters: Vec::new(),
            next_compaction_filter_id: 0,
            format_version: crate::manifest::MANIFEST_FORMAT_VERSION,
            immutable_file_metadata: Vec::new(),
            pitr_state: None,
        })?;
        let backup_id = repository.create_backup_with_pitr_base(
            &snapshot,
            &snapshot,
            crate::pitr::base::PitrBaseMetadata {
                repository_id,
                timeline_id: header.timeline_id.0,
                archive_epoch_id: header.archive_epoch_id.0,
                included_commit_ts: None,
                boundary_segment_id: header.segment_id.0,
                boundary_anchor: crate::pitr::manifest::PersistedChainAnchor::Genesis {
                    archive_epoch_id: header.archive_epoch_id.0,
                },
                base_recorded_at: base_time,
                time_anchor: crate::pitr::base::PitrBaseTimeAnchor::Observed {
                    commit_ts: None,
                    observed_at: base_time,
                },
                wal_replay_version: crate::pitr::base::PITR_BASE_WAL_REPLAY_VERSION,
                compatibility_digest: [0; 32],
            },
            serde_json::from_value(serde_json::json!({
                "manifest_format_version": crate::manifest::MANIFEST_FORMAT_VERSION,
                "value_separation_enabled": false,
                "vlog_format_version": null,
                "ttl_records_present": false,
                "serializable_at_capture": false,
            }))?,
        )?;

        // The repository and archiver hold the same filesystem lock.
        drop(repository);
        let now = std::time::Instant::now();
        let mut archiver = crate::pitr::archiver::PitrArchiver::new_with_runtime_options(
            &repository_path,
            &crate::pitr::api::PitrRuntimeOptions::default(),
            now,
        )?;
        assert!(matches!(
            archiver.archive_segment(metadata, &wal, &seal_bytes, now)?,
            crate::pitr::archiver::ArchiveTransactionOutcome::Committed { .. }
        ));
        drop(archiver);

        let repository = crate::backup::BackupRepository::open(&repository_path)?;
        assert!(repository.has_pitr_base(header.timeline_id.0, header.archive_epoch_id.0)?);
        let page = repository.pitr_status_page(crate::pitr::api::PitrStatusOptions {
            cursor: None,
            page_size: crate::pitr::api::MAX_STATUS_PAGE_SIZE,
        })?;
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].base_backup_id, backup_id);
        assert_eq!(page.items[0].commit_bounds, Some(10..=20));
        assert_eq!(
            page.items[0].recorded_time_bounds,
            Some(
                std::time::UNIX_EPOCH + std::time::Duration::from_secs(1)
                    ..=recorded_at[1].as_system_time()?
            )
        );

        for depth in [
            crate::pitr::api::VerifyPitrDepth::Shallow,
            crate::pitr::api::VerifyPitrDepth::Deep {
                sampled_targets: std::num::NonZeroUsize::new(1).unwrap(),
            },
        ] {
            let report = repository.verify_pitr(crate::pitr::api::VerifyPitrOptions {
                depth,
                selector: None,
                cursor: None,
                page_size: crate::pitr::api::MAX_VERIFY_PAGE_SIZE,
            })?;
            assert!(report.first_failure.is_none());
            assert_eq!(report.last_verified_commit_ts, Some(20));
            assert_eq!(report.verified_intervals, page.items);
        }

        Ok(())
    }

    #[test]
    fn empty_v7_seal_preserves_the_generation_zero_image() -> Result<()> {
        let (wal, header, active) = v7_fixture(&[])?;
        assert_eq!(wal.len(), 2 * WAL_V7_FRAME_LEN);
        let (seal, bytes) = build_v7_seal(&wal, active, header.predecessor)?;
        assert!(seal.entries.is_empty());
        assert_eq!(seal.boundary.sealed_end, 2 * WAL_V7_FRAME_LEN as u64);
        assert_eq!(V7Seal::decode(&bytes, crate::wal::MAX_WAL_FILE_SIZE)?, seal);
        seal.verify_wal(&wal)?;

        Ok(())
    }

    #[test]
    fn v7_seal_indexes_fragmented_data_before_a_retained_frontier() -> Result<()> {
        let (mut wal, header, empty_active) = v7_fixture(&[])?;
        let header_digest = header.digest()?;
        let batches = [
            crate::pitr::WalBatch {
                commit_ts: 10,
                recorded_at: RecordedAt { secs: 10, nanos: 0 },
                entries: vec![crate::pitr::WalEntry::Put {
                    key: b"first".to_vec(),
                    value: b"small".to_vec(),
                }],
            },
            crate::pitr::WalBatch {
                commit_ts: 20,
                recorded_at: RecordedAt { secs: 20, nanos: 0 },
                entries: vec![crate::pitr::WalEntry::Put {
                    key: b"second".to_vec(),
                    value: vec![0x5a; 2 * WAL_V7_DATA_FRAGMENT_PAYLOAD_CAPACITY],
                }],
            },
        ];
        let mut logical_hasher = Sha256::new();
        logical_hasher.update(header.encode()?);
        let mut first_data_offsets = [0_u64; 2];
        let mut data_ends = [0_u64; 2];
        let mut prefix_digests = [[0_u8; 32]; 2];
        for (index, batch) in batches.iter().enumerate() {
            let ticket = u64::try_from(index)?;
            let logical = encode_logical_batch(ticket, batch, crate::pitr::LIVE_WAL_V5_LIMITS)?;
            let fragment_count =
                crate::wal::v7::codec::data_fragment_count(u64::try_from(logical.len())?)
                    .context("fragmented seal fixture has an invalid batch length")?;
            first_data_offsets[index] = u64::try_from(wal.len())?;
            let mut frames = vec![0; usize::try_from(fragment_count)? * WAL_V7_FRAME_LEN];
            assert_eq!(
                encode_data_frames_into(
                    header_digest,
                    first_data_offsets[index],
                    ticket,
                    &logical,
                    crate::pitr::LIVE_WAL_V5_LIMITS,
                    &mut frames,
                )?,
                frames.len()
            );
            wal.extend_from_slice(&frames);
            data_ends[index] = u64::try_from(wal.len())?;
            logical_hasher.update(&logical);
            prefix_digests[index] = logical_hasher.clone().finalize().into();
        }
        assert!(data_ends[1] - first_data_offsets[1] > WAL_V7_FRAME_LEN as u64);

        // D0 | fragmented D1 | F_A(D0) | F_B(D0,D1): F_B retains F_A,
        // even though all D1 fragments physically precede F_A.
        let retained_frontier_offset = u64::try_from(wal.len())?;
        let mut previous_frontier = WalV7Frontier {
            generation: 0,
            ticket_end: 0,
            durable_end: empty_active.durable_end,
            last_commit_ts: 0,
            prefix_digest: header_digest,
            previous_frontier_offset: 0,
            previous_frontier_digest: [0; 32],
        };
        let mut previous_frontier_offset = WAL_V7_HEADER_LEN as u64;
        let mut previous_frontier_digest =
            frame_record_digest(&wal[WAL_V7_HEADER_LEN..2 * WAL_V7_FRAME_LEN])?;
        for (index, batch) in batches.iter().enumerate() {
            let frame_offset = u64::try_from(wal.len())?;
            let frontier = WalV7Frontier {
                generation: u64::try_from(index)? + 1,
                ticket_end: u64::try_from(index)? + 1,
                durable_end: data_ends[index]
                    .max(previous_frontier_offset + WAL_V7_FRAME_LEN as u64),
                last_commit_ts: batch.commit_ts,
                prefix_digest: prefix_digests[index],
                previous_frontier_offset,
                previous_frontier_digest,
            };
            let frame = encode_frontier_successor(
                frontier,
                previous_frontier,
                previous_frontier_offset,
                &previous_frontier_digest,
                frame_offset,
                header_digest,
            )?;
            previous_frontier = frontier;
            previous_frontier_offset = frame_offset;
            previous_frontier_digest = frame_record_digest(&frame)?;
            wal.extend_from_slice(&frame);
        }
        let active = ActiveBoundary {
            ticket_end: previous_frontier.ticket_end,
            durable_end: previous_frontier.durable_end,
            last_commit_ts: previous_frontier.last_commit_ts,
            prefix_digest: previous_frontier.prefix_digest,
            ..empty_active
        };
        assert!(retained_frontier_offset > data_ends[0]);
        assert_eq!(
            active.durable_end,
            retained_frontier_offset + WAL_V7_FRAME_LEN as u64
        );

        let (seal, bytes) = build_v7_seal(&wal, active, header.predecessor)?;
        assert_eq!(
            seal.entries,
            vec![
                V7SealEntry {
                    ticket: 0,
                    first_data_offset: first_data_offsets[0],
                    commit_ts: batches[0].commit_ts,
                    recorded_at: batches[0].recorded_at,
                },
                V7SealEntry {
                    ticket: 1,
                    first_data_offset: first_data_offsets[1],
                    commit_ts: batches[1].commit_ts,
                    recorded_at: batches[1].recorded_at,
                },
            ]
        );
        assert_eq!(V7Seal::decode(&bytes, seal.boundary.sealed_end)?, seal);
        seal.verify_wal(&wal)?;

        let limits = WalV5Limits {
            max_batch_data_bytes: 1024,
            ..crate::pitr::LIVE_WAL_V5_LIMITS
        };
        assert!(seal.decode_wal_batches(&wal, limits).is_err());
        let discovery = discover_frontier_candidates(
            &mut Cursor::new(wal.as_slice()),
            wal.len() as u64,
            &header_digest,
        )?;
        let mut reader = PrefixReader {
            cursor: Cursor::new(wal.as_slice()),
            read_limit: first_data_offsets[1] + WAL_V7_FRAME_LEN as u64,
            read_beyond_limit: false,
        };
        assert!(
            select_recovery_candidate_with_limits(
                &mut reader,
                wal.len() as u64,
                &discovery,
                WalV7RecoveryAuthority::Sealed {
                    predecessor: header.predecessor,
                    boundary: seal.boundary,
                },
                limits,
            )
            .is_err()
        );
        assert!(
            !reader.read_beyond_limit,
            "byte-limit rejection must precede reading continuation fragments"
        );

        // The replay walker must also reject from the first fragment's length,
        // before inspecting or copying a damaged continuation fragment.
        wal[usize::try_from(first_data_offsets[1])? + WAL_V7_FRAME_LEN] ^= 1;
        let error = walk_v7_seal_entries(&wal, header, limits, |_, _| Ok(())).unwrap_err();
        assert!(error.to_string().contains("exceeds configured byte limit"));

        Ok(())
    }

    #[test]
    fn v7_seal_rejects_corrupt_checksums_and_reserved_index_bytes() -> Result<()> {
        let (wal, header, active) = v7_fixture(&[(1, RecordedAt { secs: 1, nanos: 0 })])?;
        let (_, bytes) = build_v7_seal(&wal, active, header.predecessor)?;

        let mut corrupt_crc = bytes.clone();
        corrupt_crc[316] ^= 1;
        assert!(V7Seal::decode(&corrupt_crc, crate::wal::MAX_WAL_FILE_SIZE).is_err());

        let mut nonzero_reserved = bytes;
        nonzero_reserved[V7_HEADER_BYTES + 36] = 1;
        let index_crc = crc32fast::hash(&nonzero_reserved[V7_HEADER_BYTES..]);
        nonzero_reserved[312..316].copy_from_slice(&index_crc.to_be_bytes());
        let header_crc = crc32fast::hash(&nonzero_reserved[8..316]);
        nonzero_reserved[316..320].copy_from_slice(&header_crc.to_be_bytes());
        assert!(V7Seal::decode(&nonzero_reserved, crate::wal::MAX_WAL_FILE_SIZE).is_err());

        Ok(())
    }

    #[test]
    fn v7_seal_rejects_entry_count_length_overflow() -> Result<()> {
        let (wal, header, active) = v7_fixture(&[])?;
        let (_, mut bytes) = build_v7_seal(&wal, active, header.predecessor)?;
        let count = usize::MAX / V7_ENTRY_BYTES;
        let body_len = count * V7_ENTRY_BYTES;
        bytes[280..288].copy_from_slice(&u64::try_from(count)?.to_be_bytes());
        bytes[304..312].copy_from_slice(&u64::try_from(body_len)?.to_be_bytes());
        let index_crc = crc32fast::hash(&bytes[V7_HEADER_BYTES..]);
        bytes[312..316].copy_from_slice(&index_crc.to_be_bytes());
        let header_crc = crc32fast::hash(&bytes[8..316]);
        bytes[316..320].copy_from_slice(&header_crc.to_be_bytes());

        assert!(V7Seal::decode(&bytes, crate::wal::MAX_WAL_FILE_SIZE).is_err());

        Ok(())
    }

    #[test]
    fn v7_seal_rejects_entry_count_above_wal_limit_before_allocation() -> Result<()> {
        let (wal, header, active) = v7_fixture(&[])?;
        let (_, mut bytes) = build_v7_seal(&wal, active, header.predecessor)?;
        let count = V7_MAX_ENTRY_COUNT + 1;
        let body_len = count * V7_ENTRY_BYTES;
        bytes[280..288].copy_from_slice(&u64::try_from(count)?.to_be_bytes());
        bytes[304..312].copy_from_slice(&u64::try_from(body_len)?.to_be_bytes());
        let header_crc = crc32fast::hash(&bytes[8..316]);
        bytes[316..320].copy_from_slice(&header_crc.to_be_bytes());

        let error = V7Seal::decode(&bytes, crate::wal::MAX_WAL_FILE_SIZE)
            .expect_err("entry count exceeds the WAL limit");
        assert!(
            error
                .to_string()
                .contains("entry count exceeds the persisted segment limit")
        );

        let oversized = vec![0; V7_MAX_SEAL_BYTES + 1];
        let error = V7Seal::decode(&oversized, crate::wal::MAX_WAL_FILE_SIZE)
            .expect_err("sidecar exceeds the byte limit");
        assert!(
            error
                .to_string()
                .contains("persisted segment sidecar limit")
        );

        Ok(())
    }

    #[test]
    fn v7_seal_encoding_obeys_global_image_and_index_capacity() -> Result<()> {
        let (wal, header, active) = v7_fixture(&[(1, RecordedAt { secs: 1, nanos: 0 })])?;
        let (seal, _) = build_v7_seal(&wal, active, header.predecessor)?;

        let mut oversized_image = seal.clone();
        oversized_image.boundary.active.durable_end = crate::wal::MAX_WAL_FILE_SIZE;
        oversized_image.boundary.sealed_end =
            crate::wal::MAX_WAL_FILE_SIZE + WAL_V7_FRAME_LEN as u64;
        let error = oversized_image
            .encode()
            .expect_err("image exceeds the global WAL format limit");
        assert!(
            error
                .to_string()
                .contains("sealed image exceeds the WAL format limit")
        );

        let mut oversized_index = seal;
        oversized_index.boundary.active.ticket_end = 2;
        oversized_index.boundary.active.last_commit_ts = 2;
        oversized_index.entries.push(V7SealEntry {
            ticket: 1,
            first_data_offset: WAL_V7_HEADER_LEN as u64 + WAL_V7_FRAME_LEN as u64,
            commit_ts: 2,
            recorded_at: RecordedAt { secs: 2, nanos: 0 },
        });
        let error = oversized_index
            .encode()
            .expect_err("index has more tickets than its sealed image can contain");
        assert!(
            error
                .to_string()
                .contains("seal index exceeds its sealed image capacity")
        );

        Ok(())
    }

    #[test]
    fn v7_seal_decode_obeys_the_persisted_segment_limit() -> Result<()> {
        let (wal, header, active) = v7_fixture(&[(1, RecordedAt { secs: 1, nanos: 0 })])?;
        let (seal, bytes) = build_v7_seal(&wal, active, header.predecessor)?;
        let minimum_segment_limit = (WAL_V7_HEADER_LEN + WAL_V7_FRAME_LEN) as u64;
        let persisted_segment_limit = seal.boundary.sealed_end;

        let error = V7Seal::decode(&bytes, minimum_segment_limit)
            .expect_err("one-batch seal exceeds an empty-only persisted segment limit");
        assert!(
            error
                .to_string()
                .contains("persisted segment sidecar limit")
        );

        assert!(
            bytes.len() <= v7_max_seal_bytes(v7_max_entry_count(persisted_segment_limit)?)?,
            "the malformed sidecars below must pass the early persisted sidecar cap"
        );

        let mut sealed_end_over_limit = bytes.clone();
        sealed_end_over_limit[208..216]
            .copy_from_slice(&(persisted_segment_limit + WAL_V7_FRAME_LEN as u64).to_be_bytes());
        refresh_v7_seal_header_crc(&mut sealed_end_over_limit);
        let error = V7Seal::decode(&sealed_end_over_limit, persisted_segment_limit)
            .expect_err("sealed image exceeds the persisted segment limit");
        assert!(
            error
                .to_string()
                .contains("sealed image exceeds the persisted segment limit")
        );

        let mut index_exceeds_sealed_capacity = bytes.clone();
        index_exceeds_sealed_capacity[208..216]
            .copy_from_slice(&(2 * WAL_V7_FRAME_LEN as u64).to_be_bytes());
        refresh_v7_seal_header_crc(&mut index_exceeds_sealed_capacity);
        let error = V7Seal::decode(&index_exceeds_sealed_capacity, persisted_segment_limit)
            .expect_err("index count exceeds the claimed sealed image capacity");
        assert!(
            error
                .to_string()
                .contains("entry count exceeds its sealed image capacity")
        );

        assert_eq!(
            V7Seal::decode(&bytes, persisted_segment_limit)?,
            seal,
            "the exact sealed image length permits the one-batch seal"
        );

        Ok(())
    }

    #[test]
    fn v8_seal_round_trips_with_its_distinct_sidecar_version() -> Result<()> {
        let seal = v8_empty_fixture()?;
        let bytes = seal.encode()?;

        assert_eq!(&bytes[..8], V8_MAGIC);
        assert_eq!(u16::from_be_bytes(bytes[8..10].try_into()?), V8_VERSION);
        assert_eq!(
            u16::from_be_bytes(bytes[12..14].try_into()?),
            crate::wal::format::WAL_FORMAT_VERSION_V8
        );
        assert_eq!(
            V8Seal::decode(
                &bytes,
                (crate::wal::v8::WAL_V8_HEADER_LEN + crate::wal::v8::codec::WAL_V8_FRAME_LEN)
                    as u64
            )?,
            seal
        );

        let mut damaged_header = bytes;
        damaged_header[176] ^= 1;
        assert!(
            V8Seal::decode(&damaged_header, crate::wal::MAX_WAL_FILE_SIZE)
                .expect_err("modified seal header must fail its checksum")
                .to_string()
                .contains("header checksum mismatch")
        );

        Ok(())
    }

    #[test]
    fn v8_seal_requires_header_bound_empty_prefix() -> Result<()> {
        let mut seal = v8_empty_fixture()?;
        seal.boundary.active.prefix_digest[0] ^= 1;
        assert!(
            seal.encode()
                .expect_err("empty v8 seal must bind P0 to its WAL header")
                .to_string()
                .contains("prefix digest differs from its header")
        );

        Ok(())
    }

    #[test]
    fn v8_seal_round_trips_ticket_index_fields() -> Result<()> {
        let mut seal = v8_empty_fixture()?;
        seal.boundary.active.ticket_end = 1;
        seal.boundary.active.durable_end = 3 * crate::wal::v8::codec::WAL_V8_FRAME_LEN as u64;
        seal.boundary.active.last_commit_ts = 7;
        seal.boundary.active.prefix_digest = [0x77; 32];
        seal.boundary.sealed_end = 4 * crate::wal::v8::codec::WAL_V8_FRAME_LEN as u64;
        seal.entries.push(V8SealEntry {
            ticket: 0,
            first_data_offset: 2 * crate::wal::v8::codec::WAL_V8_FRAME_LEN as u64,
            packed_record_index: None,
            commit_ts: 7,
            recorded_at: RecordedAt {
                secs: -7,
                nanos: 123,
            },
        });

        let mut bytes = seal.encode()?;
        assert_eq!(V8Seal::decode(&bytes, seal.boundary.sealed_end)?, seal);
        bytes[V8_HEADER_BYTES + 37] = 1;
        let index_crc = crc32fast::hash(&bytes[V8_HEADER_BYTES..]);
        bytes[312..316].copy_from_slice(&index_crc.to_be_bytes());
        let header_crc = crc32fast::hash(&bytes[8..316]);
        bytes[316..320].copy_from_slice(&header_crc.to_be_bytes());
        assert!(
            V8Seal::decode(&bytes, seal.boundary.sealed_end)
                .expect_err("nonzero ticket-index reserved bytes must be rejected")
                .to_string()
                .contains("nonzero v8 PITR seal index reserved field")
        );

        Ok(())
    }

    #[test]
    fn v8_seal_sidecar_read_is_format_and_size_bounded() -> Result<()> {
        let seal = v8_empty_fixture()?;
        let bytes = seal.encode()?;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("segment.seal");
        std::fs::write(&path, &bytes)?;

        let (format, decoded_bytes) = read_seal_sidecar(
            &path,
            Some(
                (crate::wal::v8::WAL_V8_HEADER_LEN + crate::wal::v8::codec::WAL_V8_FRAME_LEN)
                    as u64,
            ),
        )?;
        assert_eq!(format, SealSidecarFormat::V8);
        assert_eq!(decoded_bytes, bytes);
        assert!(read_seal_sidecar(&path, None).is_err());

        let mut oversized = V8_MAGIC.to_vec();
        oversized.resize(V8_HEADER_BYTES + 1, 0);
        std::fs::write(&path, oversized)?;
        assert!(
            read_seal_sidecar(
                &path,
                Some(
                    (crate::wal::v8::WAL_V8_HEADER_LEN + crate::wal::v8::codec::WAL_V8_FRAME_LEN)
                        as u64,
                ),
            )
            .expect_err("v8 sidecar reader must reject lengths above its segment-derived cap")
            .to_string()
            .contains("exceeds its format size limit")
        );

        Ok(())
    }

    #[test]
    fn v8_frozen_wal_rebuilds_and_strictly_verifies_its_seal() -> Result<()> {
        let (wal, seal) = v8_one_batch_fixture()?;
        seal.verify_wal(&wal)?;

        let expected_batch = WalBatch {
            commit_ts: 1,
            recorded_at: RecordedAt {
                secs: -2,
                nanos: 500_000_000,
            },
            entries: vec![crate::pitr::WalEntry::Put {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            }],
        };
        let mut replayed = Vec::new();
        let mut reader = Cursor::new(wal.as_slice());
        seal.visit_wal_batches_from_reader(
            &mut reader,
            u64::try_from(wal.len())?,
            crate::pitr::LIVE_WAL_V5_LIMITS,
            |batch| {
                replayed.push(batch);

                Ok(())
            },
        )?;
        assert_eq!(replayed, vec![expected_batch.clone()]);
        assert_eq!(
            seal.decode_wal_batches(&wal, crate::pitr::LIVE_WAL_V5_LIMITS)?,
            replayed
        );

        let mut reader = Cursor::new(wal.as_slice());
        let (rebuilt, rebuilt_bytes) = build_v8_seal_from_reader(
            &mut reader,
            seal.boundary.sealed_end,
            seal.boundary.active,
            seal.header.predecessor,
        )?;
        assert_eq!(rebuilt, seal);
        assert_eq!(rebuilt_bytes, seal.encode()?);

        let mut corrupt_data = wal.clone();
        let data_payload_offset = crate::wal::v8::WAL_V8_HEADER_LEN
            + crate::wal::v8::codec::WAL_V8_FRAME_LEN
            + crate::wal::v8::codec::WAL_V8_FRAME_HEADER_LEN
            + crate::wal::v8::codec::WAL_V8_DATA_FRAGMENT_HEADER_LEN;
        corrupt_data[data_payload_offset] ^= 1;
        assert!(seal.verify_wal(&corrupt_data).is_err());

        let mut corrupt_terminal = wal;
        let terminal_offset = usize::try_from(seal.boundary.active.durable_end)?;
        corrupt_terminal[terminal_offset + 80] ^= 1;
        assert!(seal.verify_wal(&corrupt_terminal).is_err());

        Ok(())
    }

    #[test]
    fn recovers_a_sealed_v8_wal_as_a_read_only_pitr_memtable() -> Result<()> {
        let (wal, seal) = v8_one_batch_fixture()?;
        let directory = tempfile::tempdir()?;
        let wal_path = directory.path().join("sealed-v8.wal");
        std::fs::write(&wal_path, &wal)?;

        let (memtable, max_commit_ts) = crate::mem_table::MemTable::recover_from_v8_sealed(
            13,
            false,
            &wal_path,
            &seal,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )?;

        assert_eq!(max_commit_ts, 1);
        assert_eq!(
            memtable.get_raw_exact(&crate::key::encode_internal_key(b"k", 1)),
            Some(bytes::Bytes::from_static(b"v"))
        );
        assert!(memtable.uses_pitr_batch_wal());
        assert!(!memtable.uses_v7_wal());
        assert_eq!(
            memtable.wal_format_version(),
            Some(crate::wal::format::WAL_FORMAT_VERSION_V8)
        );
        assert_eq!(
            memtable.recovered_recorded_at(),
            Some(RecordedAt {
                secs: -2,
                nanos: 500_000_000,
            })
        );

        Ok(())
    }

    #[test]
    fn v8_seal_header_flags_round_trip_and_reject_unknown() -> Result<()> {
        let (_, mut seal) = v8_one_batch_fixture()?;
        let zero_encoded = seal.encode()?;
        assert_eq!(&zero_encoded[14..16], &[0, 0]);
        let decoded_zero = V8Seal::decode(&zero_encoded, seal.boundary.sealed_end)?;
        assert_eq!(decoded_zero.header.flags, 0);
        assert_eq!(decoded_zero.boundary.active.wal_header_flags, 0);

        let flag = crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA;
        seal.header.flags = flag;
        seal.boundary.active.wal_header_flags = flag;
        let flagged_encoded = seal.encode()?;
        assert_eq!(&flagged_encoded[14..16], &flag.to_be_bytes());
        let decoded_flagged = V8Seal::decode(&flagged_encoded, seal.boundary.sealed_end)?;
        assert_eq!(decoded_flagged.header.flags, flag);
        assert_eq!(decoded_flagged.boundary.active.wal_header_flags, flag);

        let mut unknown_encoded = zero_encoded;
        unknown_encoded[14..16].copy_from_slice(&0x0002_u16.to_be_bytes());
        let header_crc = crc32fast::hash(&unknown_encoded[8..316]);
        unknown_encoded[316..320].copy_from_slice(&header_crc.to_be_bytes());
        assert!(V8Seal::decode(&unknown_encoded, seal.boundary.sealed_end).is_err());

        let mut mismatched = seal;
        mismatched.header.flags = flag;
        mismatched.boundary.active.wal_header_flags = 0;
        assert!(mismatched.encode().is_err());

        Ok(())
    }

    fn encode_v8_test_record(
        ticket: u64,
        commit_ts: u64,
    ) -> Result<(Vec<u8>, WalBatch, crate::wal::v8::digest::WalV8Digest)> {
        let batch = WalBatch {
            commit_ts,
            recorded_at: RecordedAt {
                secs: 1_700_000_000 + i64::try_from(commit_ts)?,
                nanos: 250_000,
            },
            entries: vec![crate::pitr::WalEntry::Put {
                key: format!("pk-{ticket}").into_bytes(),
                value: format!("pv-{ticket}-{}", "z".repeat(48)).into_bytes(),
            }],
        };
        let encoded_v5 = crate::pitr::encode_v5_batch(&batch, crate::pitr::LIVE_WAL_V5_LIMITS)?;
        let data_len = usize::try_from(u32::from_be_bytes(encoded_v5[24..28].try_into()?))?;
        let entries = &encoded_v5
            [crate::pitr::WAL_V5_BATCH_HEADER_LEN..crate::pitr::WAL_V5_BATCH_HEADER_LEN + data_len];
        let logical_header = crate::wal::v8::codec::WalV8LogicalBatchHeader {
            segment_ticket: ticket,
            commit_ts,
            recorded_at_secs: batch.recorded_at.secs,
            recorded_at_nanos: batch.recorded_at.nanos,
            entry_count: u32::try_from(batch.entries.len())?,
        }
        .encode(entries, crate::pitr::LIVE_WAL_V5_LIMITS)?;
        let mut logical_bytes = Vec::with_capacity(logical_header.len() + entries.len());
        logical_bytes.extend_from_slice(&logical_header);
        logical_bytes.extend_from_slice(entries);
        let mut entry_hasher =
            crate::wal::v8::digest::WalV8EntryHasher::new(u64::try_from(entries.len())?);
        entry_hasher.update(entries)?;
        let entry_digest = entry_hasher.finish()?;
        let batch_digest = crate::wal::v8::digest::batch_digest(&logical_header, &entry_digest);
        Ok((logical_bytes, batch, batch_digest))
    }

    #[test]
    fn minimal_one_packed_frame_two_tickets_seal_verify_and_decode() -> Result<()> {
        use crate::wal::v8::{
            WAL_V8_HEADER_LEN,
            codec::{
                WAL_V8_FRAME_LEN, WAL_V8_HEADER_FLAG_PACKED_DATA, WalV8Frontier, WalV8Header,
                decode_frame_structural, encode_frontier_successor,
                encode_generation_zero_frontier, encode_packed_data_frame, frame_record_digest,
            },
            digest,
        };

        let header_len = WAL_V8_HEADER_LEN as u64;
        let frame_len = WAL_V8_FRAME_LEN as u64;
        let header = WalV8Header {
            timeline_id: crate::pitr::TimelineId([0x41; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([0x42; 16]),
            segment_id: crate::pitr::SegmentId(7),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: crate::pitr::ArchiveEpochId([0x42; 16]),
            },
            incarnation: [0x43; 16],
            flags: WAL_V8_HEADER_FLAG_PACKED_DATA,
        };
        let phys = header.physical_digest()?;
        let p0 = header.initial_prefix_digest()?;
        let f0_bytes = encode_generation_zero_frontier(phys, p0)?;
        let f0 = WalV8Frontier::decode_body(
            &decode_frame_structural(&f0_bytes, header_len, &phys, &p0)?.body,
        )?;
        let f0_digest = frame_record_digest(&f0_bytes)?;

        let (r0, b0, d0) = encode_v8_test_record(0, 10)?;
        let (r1, b1, d1) = encode_v8_test_record(1, 20)?;
        let p1 = digest::advance_prefix(&p0, 0, u64::try_from(r0.len())?, &d0);
        let p2 = digest::advance_prefix(&p1, 1, u64::try_from(r1.len())?, &d1);

        let packed_off = header_len + frame_len;
        let packed_frame = encode_packed_data_frame(phys, p0, packed_off, 0, &[&r0, &r1])?;
        let f1_off = packed_off + frame_len;
        let f1 = WalV8Frontier {
            generation: 1,
            ticket_end: 2,
            durable_end: f1_off,
            last_commit_ts: 20,
            prefix_digest: p2,
            previous_frontier_offset: header_len,
            previous_frontier_digest: f0_digest,
        };
        let f1_bytes = encode_frontier_successor(f1, f0, header_len, &f0_digest, f1_off, phys, p0)?;

        let mut wal = Vec::new();
        wal.extend_from_slice(&header.encode()?);
        wal.extend_from_slice(&f0_bytes);
        wal.extend_from_slice(&packed_frame);
        wal.extend_from_slice(&f1_bytes);
        let sealed_end = u64::try_from(wal.len())?;

        // Flag-aware bounds accept 2 tickets in 1 DATA frame; flags = 0 rejects it.
        assert!(
            V8Seal::validation_memory_bytes_for_flags(
                sealed_end,
                2,
                WAL_V8_HEADER_FLAG_PACKED_DATA
            )
            .is_ok()
        );
        assert!(V8Seal::validation_memory_bytes_for_flags(sealed_end, 2, 0).is_err());
        assert!(
            V8Seal::max_encoded_len_for_flags(sealed_end, WAL_V8_HEADER_FLAG_PACKED_DATA)?
                > V8Seal::max_encoded_len_for_flags(sealed_end, 0)?
        );

        let active = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: header.flags,
            ticket_end: 2,
            durable_end: f1_off,
            last_commit_ts: 20,
            prefix_digest: p2,
        };
        let (seal, encoded) = build_v8_seal_from_reader(
            &mut std::io::Cursor::new(&wal),
            sealed_end,
            active,
            header.predecessor,
        )?;
        assert_eq!(seal.entries.len(), 2);
        assert_eq!(seal.entries[0].first_data_offset, packed_off);
        assert_eq!(seal.entries[0].packed_record_index, Some(0));
        assert_eq!(seal.entries[1].first_data_offset, packed_off);
        assert_eq!(seal.entries[1].packed_record_index, Some(1));

        let decoded = V8Seal::decode(&encoded, sealed_end)?;
        assert_eq!(decoded, seal);
        decoded.verify_wal(&wal)?;
        assert_eq!(
            decoded.decode_wal_batches(&wal, crate::pitr::LIVE_WAL_V5_LIMITS)?,
            vec![b0, b1]
        );
        Ok(())
    }

    #[test]
    fn mixed_data_and_packed_data_seal_round_trips_and_decodes() -> Result<()> {
        use crate::wal::v8::{
            WAL_V8_HEADER_LEN,
            codec::{
                WAL_V8_FRAME_LEN, WAL_V8_HEADER_FLAG_PACKED_DATA, WalV8DataFragmentHeader,
                WalV8Frontier, WalV8Header, decode_frame_structural, encode_data_frame,
                encode_frontier_successor, encode_generation_zero_frontier,
                encode_packed_data_frame, frame_record_digest,
            },
            digest,
        };

        let header_len = WAL_V8_HEADER_LEN as u64;
        let frame_len = WAL_V8_FRAME_LEN as u64;
        let header = WalV8Header {
            timeline_id: crate::pitr::TimelineId([0x51; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([0x52; 16]),
            segment_id: crate::pitr::SegmentId(9),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: crate::pitr::ArchiveEpochId([0x52; 16]),
            },
            incarnation: [0x53; 16],
            flags: WAL_V8_HEADER_FLAG_PACKED_DATA,
        };
        let phys = header.physical_digest()?;
        let p0 = header.initial_prefix_digest()?;
        let f0_bytes = encode_generation_zero_frontier(phys, p0)?;
        let f0 = WalV8Frontier::decode_body(
            &decode_frame_structural(&f0_bytes, header_len, &phys, &p0)?.body,
        )?;
        let f0_digest = frame_record_digest(&f0_bytes)?;

        let (r0, b0, d0) = encode_v8_test_record(0, 1)?;
        let (r1, b1, d1) = encode_v8_test_record(1, 2)?;
        let (r2, b2, d2) = encode_v8_test_record(2, 3)?;
        let (r3, b3, d3) = encode_v8_test_record(3, 4)?;
        let mut p = p0;
        p = digest::advance_prefix(&p, 0, u64::try_from(r0.len())?, &d0);
        p = digest::advance_prefix(&p, 1, u64::try_from(r1.len())?, &d1);
        p = digest::advance_prefix(&p, 2, u64::try_from(r2.len())?, &d2);
        p = digest::advance_prefix(&p, 3, u64::try_from(r3.len())?, &d3);

        let data_off = header_len + frame_len;
        let data_body = WalV8DataFragmentHeader {
            segment_ticket: 0,
            fragment_index: 0,
            fragment_count: 1,
            batch_bytes: u64::try_from(r0.len())?,
        }
        .encode_body(&r0)?;
        let data_frame = encode_data_frame(phys, p0, data_off, &data_body)?;

        let packed_off = data_off + frame_len;
        let packed_frame = encode_packed_data_frame(phys, p0, packed_off, 1, &[&r1, &r2, &r3])?;

        let f1_off = packed_off + frame_len;
        let f1 = WalV8Frontier {
            generation: 1,
            ticket_end: 4,
            durable_end: f1_off,
            last_commit_ts: 4,
            prefix_digest: p,
            previous_frontier_offset: header_len,
            previous_frontier_digest: f0_digest,
        };
        let f1_bytes = encode_frontier_successor(f1, f0, header_len, &f0_digest, f1_off, phys, p0)?;

        let mut wal = Vec::new();
        wal.extend_from_slice(&header.encode()?);
        wal.extend_from_slice(&f0_bytes);
        wal.extend_from_slice(&data_frame);
        wal.extend_from_slice(&packed_frame);
        wal.extend_from_slice(&f1_bytes);
        let sealed_end = u64::try_from(wal.len())?;

        let active = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: header.flags,
            ticket_end: 4,
            durable_end: f1_off,
            last_commit_ts: 4,
            prefix_digest: p,
        };
        let (seal, encoded) = build_v8_seal_from_reader(
            &mut std::io::Cursor::new(&wal),
            sealed_end,
            active,
            header.predecessor,
        )?;
        assert_eq!(seal.entries.len(), 4);
        assert_eq!(seal.entries[0].packed_record_index, None);
        assert_eq!(seal.entries[1].packed_record_index, Some(0));
        assert_eq!(seal.entries[2].packed_record_index, Some(1));
        assert_eq!(seal.entries[3].packed_record_index, Some(2));
        let decoded = V8Seal::decode(&encoded, sealed_end)?;
        decoded.verify_wal(&wal)?;
        assert_eq!(
            decoded.decode_wal_batches(&wal, crate::pitr::LIVE_WAL_V5_LIMITS)?,
            vec![b0, b1, b2, b3]
        );
        Ok(())
    }

    #[test]
    fn v8_seal_rejects_invalid_packed_record_indices() -> Result<()> {
        let (_, mut base) = v8_one_batch_fixture()?;
        let frame_len = crate::wal::v8::codec::WAL_V8_FRAME_LEN as u64;
        let data_off = crate::wal::v8::WAL_V8_HEADER_LEN as u64 + frame_len;
        let flag = crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA;

        // Some(0) on flags = 0 seal must fail.
        let mut unflagged_packed = base.clone();
        unflagged_packed.entries[0].packed_record_index = Some(0);
        assert!(unflagged_packed.encode().is_err());

        // Singleton packed page at EOF must fail.
        base.header.flags = flag;
        base.boundary.active.wal_header_flags = flag;
        let mut singleton = base.clone();
        singleton.entries[0].packed_record_index = Some(0);
        assert!(singleton.encode().is_err());

        // Non-consecutive packed indices (0, 2) at same offset must fail.
        let mut gap = base.clone();
        gap.boundary.active.ticket_end = 2;
        gap.boundary.active.last_commit_ts = 2;
        gap.entries = vec![
            V8SealEntry {
                ticket: 0,
                first_data_offset: data_off,
                packed_record_index: Some(0),
                commit_ts: 1,
                recorded_at: RecordedAt { secs: 1, nanos: 0 },
            },
            V8SealEntry {
                ticket: 1,
                first_data_offset: data_off,
                packed_record_index: Some(2),
                commit_ts: 2,
                recorded_at: RecordedAt { secs: 2, nanos: 0 },
            },
        ];
        assert!(gap.encode().is_err());

        // Valid 2-entry packed seal with corrupted marker / reserved byte must fail decode.
        let mut valid = gap;
        valid.entries[1].packed_record_index = Some(1);
        let bytes = valid.encode()?;
        assert_eq!(V8Seal::decode(&bytes, valid.boundary.sealed_end)?, valid);

        let mut bad_marker = bytes.clone();
        bad_marker[V8_HEADER_BYTES + 36] = 2;
        let idx_crc = crc32fast::hash(&bad_marker[V8_HEADER_BYTES..]);
        bad_marker[312..316].copy_from_slice(&idx_crc.to_be_bytes());
        let hdr_crc = crc32fast::hash(&bad_marker[8..316]);
        bad_marker[316..320].copy_from_slice(&hdr_crc.to_be_bytes());
        assert!(V8Seal::decode(&bad_marker, valid.boundary.sealed_end).is_err());

        let mut bad_reserved = bytes;
        bad_reserved[V8_HEADER_BYTES + 37] = 1;
        let idx_crc = crc32fast::hash(&bad_reserved[V8_HEADER_BYTES..]);
        bad_reserved[312..316].copy_from_slice(&idx_crc.to_be_bytes());
        let hdr_crc = crc32fast::hash(&bad_reserved[8..316]);
        bad_reserved[316..320].copy_from_slice(&hdr_crc.to_be_bytes());
        assert!(V8Seal::decode(&bad_reserved, valid.boundary.sealed_end).is_err());

        Ok(())
    }

    #[test]
    fn strict_seal_recovery_rejects_packed_data_and_data_exceeding_declared_ticket_end()
    -> Result<()> {
        use crate::wal::v8::{
            WAL_V8_HEADER_LEN,
            codec::{
                WAL_V8_FRAME_LEN, WAL_V8_HEADER_FLAG_PACKED_DATA, WalV8DataFragmentHeader,
                WalV8Frontier, WalV8Header, decode_frame_structural,
                encode_data_fragment_frame_into, encode_frontier_successor,
                encode_generation_zero_frontier, encode_packed_data_frame, frame_record_digest,
            },
            digest,
        };

        let header_len = WAL_V8_HEADER_LEN as u64;
        let frame_len = WAL_V8_FRAME_LEN as u64;

        // 1) PackedData: 2 packed pages x 4 tickets = 8 actual tickets, declared ticket_end = 2.
        let packed_header = WalV8Header {
            timeline_id: crate::pitr::TimelineId([0x51; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([0x52; 16]),
            segment_id: crate::pitr::SegmentId(11),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: crate::pitr::ArchiveEpochId([0x52; 16]),
            },
            incarnation: [0x53; 16],
            flags: WAL_V8_HEADER_FLAG_PACKED_DATA,
        };
        let phys = packed_header.physical_digest()?;
        let p0 = packed_header.initial_prefix_digest()?;
        let f0_bytes = encode_generation_zero_frontier(phys, p0)?;
        let f0 = WalV8Frontier::decode_body(
            &decode_frame_structural(&f0_bytes, header_len, &phys, &p0)?.body,
        )?;
        let f0_digest = frame_record_digest(&f0_bytes)?;

        let mut prev_p = p0;
        let mut page1_records = Vec::new();
        for t in 0..4_u64 {
            let (r, _, d) = encode_v8_test_record(t, (t + 1) * 10)?;
            prev_p = digest::advance_prefix(&prev_p, t, u64::try_from(r.len())?, &d);
            page1_records.push(r);
        }
        let mut page2_records = Vec::new();
        for t in 4..8_u64 {
            let (r, _, d) = encode_v8_test_record(t, (t + 1) * 10)?;
            prev_p = digest::advance_prefix(&prev_p, t, u64::try_from(r.len())?, &d);
            page2_records.push(r);
        }
        let p1_refs: Vec<&[u8]> = page1_records.iter().map(Vec::as_slice).collect();
        let p2_refs: Vec<&[u8]> = page2_records.iter().map(Vec::as_slice).collect();

        let page1_off = header_len + frame_len;
        let page2_off = page1_off + frame_len;
        let f1_off = page2_off + frame_len;
        let page1_frame = encode_packed_data_frame(phys, p0, page1_off, 0, &p1_refs)?;
        let page2_frame = encode_packed_data_frame(phys, p0, page2_off, 4, &p2_refs)?;
        let f1 = WalV8Frontier {
            generation: 1,
            ticket_end: 8,
            durable_end: f1_off,
            last_commit_ts: 80,
            prefix_digest: prev_p,
            previous_frontier_offset: header_len,
            previous_frontier_digest: f0_digest,
        };
        let f1_bytes = encode_frontier_successor(f1, f0, header_len, &f0_digest, f1_off, phys, p0)?;

        let mut packed_wal = Vec::new();
        packed_wal.extend_from_slice(&packed_header.encode()?);
        packed_wal.extend_from_slice(&f0_bytes);
        packed_wal.extend_from_slice(&page1_frame);
        packed_wal.extend_from_slice(&page2_frame);
        packed_wal.extend_from_slice(&f1_bytes);
        let packed_end = u64::try_from(packed_wal.len())?;

        let low_declared_boundary = ActiveBoundary {
            timeline_id: packed_header.timeline_id.0,
            archive_epoch_id: packed_header.archive_epoch_id.0,
            segment_id: packed_header.segment_id.0,
            incarnation: packed_header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: packed_header.flags,
            ticket_end: 2,
            durable_end: f1_off,
            last_commit_ts: 80,
            prefix_digest: prev_p,
        };
        let packed_err = build_v8_seal_from_reader(
            &mut std::io::Cursor::new(&packed_wal),
            packed_end,
            low_declared_boundary,
            packed_header.predecessor,
        )
        .expect_err("strict seal must reject packed page exceeding declared ticket_end");
        assert!(
            packed_err
                .to_string()
                .contains("exceeds expected ticket_end"),
            "unexpected error: {packed_err:#}"
        );

        let discovery = discover_v8_frontier_candidates(
            &mut std::io::Cursor::new(&packed_wal),
            packed_end,
            &phys,
            &p0,
        )?;
        let index_err = crate::wal::v8::recovery::select_sealed_candidate_for_index(
            &mut std::io::Cursor::new(&packed_wal),
            packed_end,
            &discovery,
            &[low_declared_boundary],
            packed_header.predecessor,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )
        .err()
        .expect("strict index recovery must reject packed page exceeding declared ticket_end");
        assert!(
            index_err
                .to_string()
                .contains("exceeds expected ticket_end"),
            "unexpected error: {index_err:#}"
        );

        // 2) Ordinary DATA: 2 DATA frames, declared ticket_end = 1.
        let data_header = WalV8Header {
            flags: 0,
            segment_id: crate::pitr::SegmentId(12),
            ..packed_header
        };
        let d_phys = data_header.physical_digest()?;
        let d_p0 = data_header.initial_prefix_digest()?;
        let d_f0_bytes = encode_generation_zero_frontier(d_phys, d_p0)?;
        let d_f0 = WalV8Frontier::decode_body(
            &decode_frame_structural(&d_f0_bytes, header_len, &d_phys, &d_p0)?.body,
        )?;
        let d_f0_digest = frame_record_digest(&d_f0_bytes)?;
        let (dr0, _, dd0) = encode_v8_test_record(0, 10)?;
        let (dr1, _, dd1) = encode_v8_test_record(1, 20)?;
        let dp1 = digest::advance_prefix(&d_p0, 0, u64::try_from(dr0.len())?, &dd0);
        let dp2 = digest::advance_prefix(&dp1, 1, u64::try_from(dr1.len())?, &dd1);
        let d0_off = header_len + frame_len;
        let d1_off = d0_off + frame_len;
        let df1_off = d1_off + frame_len;
        let mut df0_frame = vec![0_u8; WAL_V8_FRAME_LEN];
        encode_data_fragment_frame_into::<true>(
            d_phys,
            d_p0,
            d0_off,
            WalV8DataFragmentHeader {
                segment_ticket: 0,
                fragment_index: 0,
                fragment_count: 1,
                batch_bytes: u64::try_from(dr0.len())?,
            },
            &dr0,
            &mut df0_frame,
        )?;
        let mut df1_frame = vec![0_u8; WAL_V8_FRAME_LEN];
        encode_data_fragment_frame_into::<true>(
            d_phys,
            d_p0,
            d1_off,
            WalV8DataFragmentHeader {
                segment_ticket: 1,
                fragment_index: 0,
                fragment_count: 1,
                batch_bytes: u64::try_from(dr1.len())?,
            },
            &dr1,
            &mut df1_frame,
        )?;
        let df1 = WalV8Frontier {
            generation: 1,
            ticket_end: 2,
            durable_end: df1_off,
            last_commit_ts: 20,
            prefix_digest: dp2,
            previous_frontier_offset: header_len,
            previous_frontier_digest: d_f0_digest,
        };
        let df1_bytes =
            encode_frontier_successor(df1, d_f0, header_len, &d_f0_digest, df1_off, d_phys, d_p0)?;
        let mut data_wal = Vec::new();
        data_wal.extend_from_slice(&data_header.encode()?);
        data_wal.extend_from_slice(&d_f0_bytes);
        data_wal.extend_from_slice(&df0_frame);
        data_wal.extend_from_slice(&df1_frame);
        data_wal.extend_from_slice(&df1_bytes);
        let data_end = u64::try_from(data_wal.len())?;

        let low_data_boundary = ActiveBoundary {
            timeline_id: data_header.timeline_id.0,
            archive_epoch_id: data_header.archive_epoch_id.0,
            segment_id: data_header.segment_id.0,
            incarnation: data_header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: 0,
            ticket_end: 1,
            durable_end: df1_off,
            last_commit_ts: 20,
            prefix_digest: dp2,
        };
        let data_err = build_v8_seal_from_reader(
            &mut std::io::Cursor::new(&data_wal),
            data_end,
            low_data_boundary,
            data_header.predecessor,
        )
        .expect_err("strict seal must reject DATA ticket exceeding declared ticket_end");
        assert!(
            data_err.to_string().contains("exceeds expected ticket_end"),
            "unexpected error: {data_err:#}"
        );

        Ok(())
    }

    #[test]
    fn incremental_v8_seal_matches_empty_wal_and_rejects_bad_bounds() -> Result<()> {
        use crate::wal::v8::codec::{WalV8Header, encode_generation_zero_frontier};

        let header = WalV8Header {
            timeline_id: crate::pitr::TimelineId([0x11; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([0x22; 16]),
            segment_id: crate::pitr::SegmentId(7),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: crate::pitr::ArchiveEpochId([0x22; 16]),
            },
            incarnation: [0x33; 16],
            flags: 0,
        };
        let phys = header.physical_digest()?;
        let p0 = header.initial_prefix_digest()?;
        let f0_bytes = encode_generation_zero_frontier(phys, p0)?;
        let mut wal = Vec::new();
        wal.extend_from_slice(&header.encode()?);
        wal.extend_from_slice(&f0_bytes);
        let sealed_end = u64::try_from(wal.len())?;
        let active = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: 0,
            ticket_end: 0,
            durable_end: crate::wal::v8::WAL_V8_HEADER_LEN as u64,
            last_commit_ts: 0,
            prefix_digest: p0,
        };
        let (expected_seal, expected_bytes) = build_v8_seal_from_reader(
            &mut std::io::Cursor::new(&wal),
            sealed_end,
            active,
            header.predecessor,
        )?;
        let inc = V8IncrementalSealState::new(
            &mut std::io::Cursor::new(&wal),
            header.predecessor,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )?;
        assert_eq!(inc.cursor(), sealed_end);
        assert_eq!(inc.entry_count(), 0);
        let (actual_seal, actual_bytes) = inc.finish(
            &mut std::io::Cursor::new(&wal),
            sealed_end,
            active,
            header.predecessor,
        )?;
        assert_eq!(actual_seal, expected_seal);
        assert_eq!(actual_bytes, expected_bytes);

        // Reject backward or unaligned target_end and poison state.
        let mut bad_unaligned = V8IncrementalSealState::new(
            &mut std::io::Cursor::new(&wal),
            header.predecessor,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )?;
        assert!(
            bad_unaligned
                .advance_to(&mut std::io::Cursor::new(&wal), sealed_end + 1)
                .is_err()
        );
        assert!(
            bad_unaligned
                .advance_to(&mut std::io::Cursor::new(&wal), sealed_end)
                .is_err(),
            "poisoned incremental state must fail closed on subsequent advance_to"
        );

        let mut bad_back = V8IncrementalSealState::new(
            &mut std::io::Cursor::new(&wal),
            header.predecessor,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )?;
        assert!(
            bad_back
                .advance_to(
                    &mut std::io::Cursor::new(&wal),
                    sealed_end - WAL_V8_FRAME_LEN as u64
                )
                .is_err()
        );

        Ok(())
    }

    #[test]
    fn incremental_v8_seal_matches_mixed_data_fragments_packed_and_frontiers() -> Result<()> {
        use crate::wal::v8::{
            codec::{
                WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY, WAL_V8_HEADER_FLAG_PACKED_DATA,
                WalV8DataFragmentHeader, WalV8Frontier, WalV8Header, decode_frame_structural,
                encode_data_fragment_frame_into, encode_frontier_successor,
                encode_generation_zero_frontier, encode_packed_data_frame, frame_record_digest,
            },
            digest,
        };

        let header_len = crate::wal::v8::WAL_V8_HEADER_LEN as u64;
        let frame_len = WAL_V8_FRAME_LEN as u64;
        let header = WalV8Header {
            timeline_id: crate::pitr::TimelineId([0x41; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([0x42; 16]),
            segment_id: crate::pitr::SegmentId(9),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: crate::pitr::ArchiveEpochId([0x42; 16]),
            },
            incarnation: [0x43; 16],
            flags: WAL_V8_HEADER_FLAG_PACKED_DATA,
        };
        let phys = header.physical_digest()?;
        let p0 = header.initial_prefix_digest()?;
        let f0_bytes = encode_generation_zero_frontier(phys, p0)?;
        let f0 = WalV8Frontier::decode_body(
            &decode_frame_structural(&f0_bytes, header_len, &phys, &p0)?.body,
        )?;
        let f0_digest = frame_record_digest(&f0_bytes)?;

        // Ticket 0: single-fragment DATA
        let (r0, _, d0) = encode_v8_test_record(0, 10)?;
        let p1 = digest::advance_prefix(&p0, 0, u64::try_from(r0.len())?, &d0);
        let d0_off = header_len + frame_len;
        let mut d0_frame = vec![0_u8; WAL_V8_FRAME_LEN];
        encode_data_fragment_frame_into::<true>(
            phys,
            p0,
            d0_off,
            WalV8DataFragmentHeader {
                segment_ticket: 0,
                fragment_index: 0,
                fragment_count: 1,
                batch_bytes: u64::try_from(r0.len())?,
            },
            &r0,
            &mut d0_frame,
        )?;

        // Tickets 1 & 2: PackedData page (2 tickets in 1 frame)
        let (r1, _, d1) = encode_v8_test_record(1, 20)?;
        let (r2, _, d2) = encode_v8_test_record(2, 30)?;
        let p2 = digest::advance_prefix(&p1, 1, u64::try_from(r1.len())?, &d1);
        let p3 = digest::advance_prefix(&p2, 2, u64::try_from(r2.len())?, &d2);
        let packed_off = d0_off + frame_len;
        let packed_frame = encode_packed_data_frame(phys, p0, packed_off, 1, &[&r1, &r2])?;

        // Intermediate FRONTIER F1 covering tickets 0..3
        let f1_off = packed_off + frame_len;
        let f1 = WalV8Frontier {
            generation: 1,
            ticket_end: 3,
            durable_end: f1_off,
            last_commit_ts: 30,
            prefix_digest: p3,
            previous_frontier_offset: header_len,
            previous_frontier_digest: f0_digest,
        };
        let f1_bytes = encode_frontier_successor(f1, f0, header_len, &f0_digest, f1_off, phys, p0)?;
        let f1_digest = frame_record_digest(&f1_bytes)?;

        // Ticket 3: multi-fragment DATA (2 fragments)
        let big_batch = WalBatch {
            commit_ts: 40,
            recorded_at: RecordedAt {
                secs: 1_700_000_040,
                nanos: 250_000,
            },
            entries: vec![crate::pitr::WalEntry::Put {
                key: b"big-key".to_vec(),
                value: vec![b'x'; 5000],
            }],
        };
        let encoded_v5_3 =
            crate::pitr::encode_v5_batch(&big_batch, crate::pitr::LIVE_WAL_V5_LIMITS)?;
        let data_len3 = usize::try_from(u32::from_be_bytes(encoded_v5_3[24..28].try_into()?))?;
        let entry_bytes3 = &encoded_v5_3[crate::pitr::WAL_V5_BATCH_HEADER_LEN
            ..crate::pitr::WAL_V5_BATCH_HEADER_LEN + data_len3];
        let lh3 = crate::wal::v8::codec::WalV8LogicalBatchHeader {
            segment_ticket: 3,
            commit_ts: 40,
            recorded_at_secs: big_batch.recorded_at.secs,
            recorded_at_nanos: big_batch.recorded_at.nanos,
            entry_count: u32::try_from(big_batch.entries.len())?,
        }
        .encode(entry_bytes3, crate::pitr::LIVE_WAL_V5_LIMITS)?;
        let mut r3 = Vec::with_capacity(lh3.len() + entry_bytes3.len());
        r3.extend_from_slice(&lh3);
        r3.extend_from_slice(entry_bytes3);
        let mut h3 =
            crate::wal::v8::digest::WalV8EntryHasher::new(u64::try_from(entry_bytes3.len())?);
        h3.update(entry_bytes3)?;
        let ed3 = h3.finish()?;
        let d3 = digest::batch_digest(&lh3, &ed3);
        let p4 = digest::advance_prefix(&p3, 3, u64::try_from(r3.len())?, &d3);

        let d3_off = f1_off + frame_len;
        let frag_cap = WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY;
        let frag_count = r3.len().div_ceil(frag_cap);
        assert!(frag_count >= 2);
        let mut d3_frames = Vec::with_capacity(frag_count * WAL_V8_FRAME_LEN);
        for frag_idx in 0..frag_count {
            let start = frag_idx * frag_cap;
            let end = (start + frag_cap).min(r3.len());
            let mut buf = vec![0_u8; WAL_V8_FRAME_LEN];
            encode_data_fragment_frame_into::<true>(
                phys,
                p0,
                d3_off + u64::try_from(frag_idx)? * frame_len,
                WalV8DataFragmentHeader {
                    segment_ticket: 3,
                    fragment_index: u32::try_from(frag_idx)?,
                    fragment_count: u32::try_from(frag_count)?,
                    batch_bytes: u64::try_from(r3.len())?,
                },
                &r3[start..end],
                &mut buf,
            )?;
            d3_frames.extend_from_slice(&buf);
        }

        // Terminal FRONTIER F2 covering tickets 0..4
        let f2_off = d3_off + u64::try_from(frag_count)? * frame_len;
        let f2 = WalV8Frontier {
            generation: 2,
            ticket_end: 4,
            durable_end: f2_off,
            last_commit_ts: 40,
            prefix_digest: p4,
            previous_frontier_offset: f1_off,
            previous_frontier_digest: f1_digest,
        };
        let f2_bytes = encode_frontier_successor(f2, f1, f1_off, &f1_digest, f2_off, phys, p0)?;

        let mut wal = Vec::new();
        wal.extend_from_slice(&header.encode()?);
        wal.extend_from_slice(&f0_bytes);
        wal.extend_from_slice(&d0_frame);
        wal.extend_from_slice(&packed_frame);
        wal.extend_from_slice(&f1_bytes);
        wal.extend_from_slice(&d3_frames);
        wal.extend_from_slice(&f2_bytes);
        let sealed_end = u64::try_from(wal.len())?;

        let active = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: header.flags,
            ticket_end: 4,
            durable_end: f2_off,
            last_commit_ts: 40,
            prefix_digest: p4,
        };
        let (expected_seal, expected_bytes) = build_v8_seal_from_reader(
            &mut std::io::Cursor::new(&wal),
            sealed_end,
            active,
            header.predecessor,
        )?;

        // Advance incrementally in multiple steps (single DATA -> Packed -> F1 -> multi-frag DATA
        // -> finish F2).
        let mut cursor = std::io::Cursor::new(&wal);
        let mut inc = V8IncrementalSealState::new(
            &mut cursor,
            header.predecessor,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )?;
        inc.advance_to(&mut cursor, packed_off)?;
        assert_eq!(inc.entry_count(), 1);
        inc.advance_to(&mut cursor, f1_off)?;
        assert_eq!(inc.entry_count(), 3);
        inc.advance_to(&mut cursor, d3_off)?;
        assert_eq!(inc.entry_count(), 3);
        assert_eq!(
            inc.checkpoints.len(),
            1,
            "F1 must trim committed prefix checkpoints"
        );
        inc.advance_to(&mut cursor, f2_off)?;
        assert_eq!(inc.entry_count(), 4);
        let (actual_seal, actual_bytes) =
            inc.finish(&mut cursor, sealed_end, active, header.predecessor)?;
        assert_eq!(actual_seal, expected_seal);
        assert_eq!(actual_bytes, expected_bytes);

        // Corrupted frame poisons state and fails closed.
        let mut corrupted = wal.clone();
        corrupted[usize::try_from(packed_off)? + 200] ^= 0x55;
        let mut cor_cursor = std::io::Cursor::new(&corrupted);
        let mut bad_inc = V8IncrementalSealState::new(
            &mut cor_cursor,
            header.predecessor,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )?;
        assert!(bad_inc.advance_to(&mut cor_cursor, f1_off).is_err());
        assert!(
            bad_inc
                .finish(&mut cor_cursor, sealed_end, active, header.predecessor)
                .is_err()
        );

        // Unflagged header must reject PACKED_DATA.
        let unflagged_header = WalV8Header { flags: 0, ..header };
        let u_phys = unflagged_header.physical_digest()?;
        let u_p0 = unflagged_header.initial_prefix_digest()?;
        let u_f0 = encode_generation_zero_frontier(u_phys, u_p0)?;
        let u_packed =
            encode_packed_data_frame(u_phys, u_p0, header_len + frame_len, 0, &[&r1, &r2])?;
        let mut unflagged_wal = Vec::new();
        unflagged_wal.extend_from_slice(&unflagged_header.encode()?);
        unflagged_wal.extend_from_slice(&u_f0);
        unflagged_wal.extend_from_slice(&u_packed);
        let u_end = u64::try_from(unflagged_wal.len())?;
        let mut u_cursor = std::io::Cursor::new(&unflagged_wal);
        let mut u_inc = V8IncrementalSealState::new(
            &mut u_cursor,
            unflagged_header.predecessor,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )?;
        let u_err = u_inc
            .advance_to(&mut u_cursor, u_end)
            .expect_err("unflagged header must reject PACKED_DATA");
        assert!(
            u_err.to_string().contains("PACKED_DATA header flag"),
            "unexpected error: {u_err:#}"
        );

        Ok(())
    }

    #[test]
    fn incremental_v8_seal_differential_schedules_and_error_cases() -> Result<()> {
        use crate::wal::v8::{
            codec::{
                WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY, WalV8DataFragmentHeader, WalV8Frontier,
                WalV8Header, decode_frame_structural, encode_data_fragment_frame_into,
                encode_frontier_successor, encode_generation_zero_frontier, frame_record_digest,
            },
            digest,
        };

        let header_len = crate::wal::v8::WAL_V8_HEADER_LEN as u64;
        let frame_len = WAL_V8_FRAME_LEN as u64;
        let header = WalV8Header {
            timeline_id: crate::pitr::TimelineId([0x61; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([0x62; 16]),
            segment_id: crate::pitr::SegmentId(11),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: crate::pitr::ArchiveEpochId([0x62; 16]),
            },
            incarnation: [0x63; 16],
            flags: 0,
        };
        let phys = header.physical_digest()?;
        let p0 = header.initial_prefix_digest()?;
        let f0_bytes = encode_generation_zero_frontier(phys, p0)?;
        let f0 = WalV8Frontier::decode_body(
            &decode_frame_structural(&f0_bytes, header_len, &phys, &p0)?.body,
        )?;
        let f0_digest = frame_record_digest(&f0_bytes)?;

        // Write tickets 0 and 1, then intermediate FRONTIER F1 covering ONLY ticket 0
        // (DATA ticket 1 is written ahead of F1).
        let (r0, _, d0) = encode_v8_test_record(0, 10)?;
        let (r1, _, d1) = encode_v8_test_record(1, 20)?;
        let p1 = digest::advance_prefix(&p0, 0, u64::try_from(r0.len())?, &d0);
        let p2 = digest::advance_prefix(&p1, 1, u64::try_from(r1.len())?, &d1);
        let d0_off = header_len + frame_len;
        let d1_off = d0_off + frame_len;
        let f1_off = d1_off + frame_len;
        let f2_off = f1_off + frame_len;

        let mut d0_frame = vec![0_u8; WAL_V8_FRAME_LEN];
        encode_data_fragment_frame_into::<true>(
            phys,
            p0,
            d0_off,
            WalV8DataFragmentHeader {
                segment_ticket: 0,
                fragment_index: 0,
                fragment_count: 1,
                batch_bytes: u64::try_from(r0.len())?,
            },
            &r0,
            &mut d0_frame,
        )?;
        let mut d1_frame = vec![0_u8; WAL_V8_FRAME_LEN];
        encode_data_fragment_frame_into::<true>(
            phys,
            p0,
            d1_off,
            WalV8DataFragmentHeader {
                segment_ticket: 1,
                fragment_index: 0,
                fragment_count: 1,
                batch_bytes: u64::try_from(r1.len())?,
            },
            &r1,
            &mut d1_frame,
        )?;
        let f1 = WalV8Frontier {
            generation: 1,
            ticket_end: 1,
            durable_end: d1_off,
            last_commit_ts: 10,
            prefix_digest: p1,
            previous_frontier_offset: header_len,
            previous_frontier_digest: f0_digest,
        };
        let f1_bytes = encode_frontier_successor(f1, f0, header_len, &f0_digest, f1_off, phys, p0)?;
        let f1_digest = frame_record_digest(&f1_bytes)?;
        let f2 = WalV8Frontier {
            generation: 2,
            ticket_end: 2,
            durable_end: f2_off,
            last_commit_ts: 20,
            prefix_digest: p2,
            previous_frontier_offset: f1_off,
            previous_frontier_digest: f1_digest,
        };
        let f2_bytes = encode_frontier_successor(f2, f1, f1_off, &f1_digest, f2_off, phys, p0)?;

        let mut wal = Vec::new();
        wal.extend_from_slice(&header.encode()?);
        wal.extend_from_slice(&f0_bytes);
        wal.extend_from_slice(&d0_frame);
        wal.extend_from_slice(&d1_frame);
        wal.extend_from_slice(&f1_bytes);
        wal.extend_from_slice(&f2_bytes);
        let sealed_end = u64::try_from(wal.len())?;

        let active = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: 0,
            ticket_end: 2,
            durable_end: f2_off,
            last_commit_ts: 20,
            prefix_digest: p2,
        };
        let (expected_seal, expected_bytes) = build_v8_seal_from_reader(
            &mut std::io::Cursor::new(&wal),
            sealed_end,
            active,
            header.predecessor,
        )?;

        // Differential check across multiple advance schedules:
        // (1) single-shot, (2) frame-by-frame, (3) stop at F1 then finish.
        for schedule in [
            vec![sealed_end],
            (header_len + 2 * frame_len..=sealed_end)
                .step_by(WAL_V8_FRAME_LEN)
                .collect::<Vec<_>>(),
            vec![f1_off + frame_len, sealed_end],
        ] {
            let mut cur = std::io::Cursor::new(&wal);
            let mut inc = V8IncrementalSealState::new(
                &mut cur,
                header.predecessor,
                crate::pitr::LIVE_WAL_V5_LIMITS,
            )?;
            for end in schedule {
                inc.advance_to(&mut cur, end)?;
            }
            let (seal, bytes) = inc.finish(&mut cur, sealed_end, active, header.predecessor)?;
            assert_eq!(seal, expected_seal);
            assert_eq!(bytes, expected_bytes);
        }

        // Corrupted FRONTIER frame must fail closed & poison.
        let mut bad_chain_wal = wal.clone();
        bad_chain_wal[usize::try_from(f2_off)? + 120] ^= 0xaa;
        let mut bc_cur = std::io::Cursor::new(&bad_chain_wal);
        let mut bc_inc = V8IncrementalSealState::new(
            &mut bc_cur,
            header.predecessor,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )?;
        assert!(bc_inc.advance_to(&mut bc_cur, sealed_end).is_err());
        assert!(
            bc_inc
                .finish(&mut bc_cur, sealed_end, active, header.predecessor)
                .is_err()
        );

        // Incomplete multi-fragment DATA extending beyond target_end must fail closed.
        let frag_batch_bytes = u64::try_from(WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY + 128)?;
        let mut frag0 = vec![0_u8; WAL_V8_FRAME_LEN];
        encode_data_fragment_frame_into::<true>(
            phys,
            p0,
            d0_off,
            WalV8DataFragmentHeader {
                segment_ticket: 0,
                fragment_index: 0,
                fragment_count: 2,
                batch_bytes: frag_batch_bytes,
            },
            &vec![0_u8; WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY],
            &mut frag0,
        )?;
        let mut trunc_wal = Vec::new();
        trunc_wal.extend_from_slice(&header.encode()?);
        trunc_wal.extend_from_slice(&f0_bytes);
        trunc_wal.extend_from_slice(&frag0);
        let trunc_end = u64::try_from(trunc_wal.len())?;
        let mut tr_cur = std::io::Cursor::new(&trunc_wal);
        let mut tr_inc = V8IncrementalSealState::new(
            &mut tr_cur,
            header.predecessor,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )?;
        assert!(tr_inc.advance_to(&mut tr_cur, trunc_end).is_err());

        Ok(())
    }

    #[test]
    fn incremental_v8_seal_budget_pauses_cleanly_across_multifragment_data() -> Result<()> {
        use crate::wal::v8::{
            codec::{
                WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY, WalV8DataFragmentHeader, WalV8Frontier,
                WalV8Header, WalV8LogicalBatchHeader, decode_frame_structural,
                encode_data_fragment_frame_into, encode_frontier_successor,
                encode_generation_zero_frontier, frame_record_digest,
            },
            digest,
        };

        let header_len = crate::wal::v8::WAL_V8_HEADER_LEN as u64;
        let frame_len = WAL_V8_FRAME_LEN as u64;
        let header = WalV8Header {
            timeline_id: crate::pitr::TimelineId([0x71; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([0x72; 16]),
            segment_id: crate::pitr::SegmentId(12),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: crate::pitr::ArchiveEpochId([0x72; 16]),
            },
            incarnation: [0x73; 16],
            flags: 0,
        };
        let phys = header.physical_digest()?;
        let p0 = header.initial_prefix_digest()?;
        let f0_bytes = encode_generation_zero_frontier(phys, p0)?;
        let f0 = WalV8Frontier::decode_body(
            &decode_frame_structural(&f0_bytes, header_len, &phys, &p0)?.body,
        )?;
        let f0_digest = frame_record_digest(&f0_bytes)?;

        // Ticket 0: single-frame small DATA batch.
        let (r0, _, d0) = encode_v8_test_record(0, 10)?;
        let p1 = digest::advance_prefix(&p0, 0, u64::try_from(r0.len())?, &d0);
        let d0_off = header_len + frame_len;
        let mut d0_frame = vec![0_u8; WAL_V8_FRAME_LEN];
        encode_data_fragment_frame_into::<true>(
            phys,
            p0,
            d0_off,
            WalV8DataFragmentHeader {
                segment_ticket: 0,
                fragment_index: 0,
                fragment_count: 1,
                batch_bytes: u64::try_from(r0.len())?,
            },
            &r0,
            &mut d0_frame,
        )?;

        // Ticket 1: large multi-fragment DATA batch (16 KiB value -> >= 5 frames).
        let big_batch = WalBatch {
            commit_ts: 20,
            recorded_at: RecordedAt {
                secs: 1_700_000_020,
                nanos: 250_000,
            },
            entries: vec![crate::pitr::WalEntry::Put {
                key: b"big-key".to_vec(),
                value: vec![0x5a; 16 * 1024],
            }],
        };
        let encoded_v5 = crate::pitr::encode_v5_batch(&big_batch, crate::pitr::LIVE_WAL_V5_LIMITS)?;
        let data_len = usize::try_from(u32::from_be_bytes(encoded_v5[24..28].try_into()?))?;
        let entries = &encoded_v5
            [crate::pitr::WAL_V5_BATCH_HEADER_LEN..crate::pitr::WAL_V5_BATCH_HEADER_LEN + data_len];
        let logical_header = WalV8LogicalBatchHeader {
            segment_ticket: 1,
            commit_ts: 20,
            recorded_at_secs: big_batch.recorded_at.secs,
            recorded_at_nanos: big_batch.recorded_at.nanos,
            entry_count: u32::try_from(big_batch.entries.len())?,
        }
        .encode(entries, crate::pitr::LIVE_WAL_V5_LIMITS)?;
        let mut r1 = Vec::with_capacity(logical_header.len() + entries.len());
        r1.extend_from_slice(&logical_header);
        r1.extend_from_slice(entries);
        let mut entry_hasher = digest::WalV8EntryHasher::new(u64::try_from(entries.len())?);
        entry_hasher.update(entries)?;
        let d1 = digest::batch_digest(&logical_header, &entry_hasher.finish()?);
        let p2 = digest::advance_prefix(&p1, 1, u64::try_from(r1.len())?, &d1);

        let frag_count = r1.len().div_ceil(WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY);
        assert!(
            frag_count >= 5,
            "expected multi-fragment batch spanning >= 5 frames, got {frag_count}"
        );
        let d1_off = d0_off + frame_len;
        let mut d1_frames = Vec::with_capacity(frag_count * WAL_V8_FRAME_LEN);
        for frag_idx in 0..frag_count {
            let start = frag_idx * WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY;
            let end = (start + WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY).min(r1.len());
            let mut frame = vec![0_u8; WAL_V8_FRAME_LEN];
            encode_data_fragment_frame_into::<true>(
                phys,
                p0,
                d1_off + u64::try_from(frag_idx)? * frame_len,
                WalV8DataFragmentHeader {
                    segment_ticket: 1,
                    fragment_index: u32::try_from(frag_idx)?,
                    fragment_count: u32::try_from(frag_count)?,
                    batch_bytes: u64::try_from(r1.len())?,
                },
                &r1[start..end],
                &mut frame,
            )?;
            d1_frames.extend_from_slice(&frame);
        }

        let f1_off = d1_off + u64::try_from(frag_count)? * frame_len;
        let f1 = WalV8Frontier {
            generation: 1,
            ticket_end: 2,
            durable_end: f1_off,
            last_commit_ts: 20,
            prefix_digest: p2,
            previous_frontier_offset: header_len,
            previous_frontier_digest: f0_digest,
        };
        let f1_bytes = encode_frontier_successor(f1, f0, header_len, &f0_digest, f1_off, phys, p0)?;

        let mut wal = Vec::new();
        wal.extend_from_slice(&header.encode()?);
        wal.extend_from_slice(&f0_bytes);
        wal.extend_from_slice(&d0_frame);
        wal.extend_from_slice(&d1_frames);
        wal.extend_from_slice(&f1_bytes);
        let sealed_end = u64::try_from(wal.len())?;

        let active = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: header.flags,
            durable_end: f1_off,
            ticket_end: 2,
            last_commit_ts: 20,
            prefix_digest: p2,
        };
        let (expected_seal, expected_bytes) = build_v8_seal_from_reader(
            &mut std::io::Cursor::new(&wal),
            sealed_end,
            active,
            header.predecessor,
        )?;

        // Soft budget of 8 KiB lands mid-way through the 5-frame batch on the
        // first step; advance_up_to_budget must finish the complete batch
        // cleanly without poisoning and match build_v8_seal_from_reader.
        let mut cur = std::io::Cursor::new(&wal);
        let mut inc = V8IncrementalSealState::new(
            &mut cur,
            header.predecessor,
            crate::pitr::LIVE_WAL_V5_LIMITS,
        )?;
        let mut steps = 0_usize;
        while inc.cursor() < sealed_end {
            steps += 1;
            assert!(steps <= 8, "budget advance did not make progress");
            inc.advance_up_to_budget(&mut cur, sealed_end, 8192)?;
            if steps == 1 {
                // Cursor should have completed ticket 0 + all fragments of ticket 1.
                assert_eq!(inc.cursor(), f1_off);
            }
        }
        assert!(steps >= 2, "expected multiple budget steps");
        let (seal, bytes) = inc.finish(&mut cur, sealed_end, active, header.predecessor)?;
        assert_eq!(seal, expected_seal);
        assert_eq!(bytes, expected_bytes);

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn incremental_v8_seal_worker_pauses_on_tight_normal_quota_and_protects_maintenance_reserve()
    -> Result<()> {
        use std::os::unix::fs::MetadataExt;
        use std::sync::{Arc, atomic::AtomicU64};

        use crate::wal::{
            v7::admission::{
                WalV7ResourceCharge, WalV7ResourceLedger, WalV7ResourceLimits,
                WalV7RetainedResources,
            },
            v8::{
                codec::{
                    WalV8DataFragmentHeader, WalV8Frontier, WalV8Header, decode_frame_structural,
                    encode_data_fragment_frame_into, encode_frontier_successor,
                    encode_generation_zero_frontier, frame_record_digest,
                },
                digest,
                resource::WalV8ReservationOwner,
            },
        };

        let header_len = crate::wal::v8::WAL_V8_HEADER_LEN as u64;
        let frame_len = WAL_V8_FRAME_LEN as u64;
        let header = WalV8Header {
            timeline_id: crate::pitr::TimelineId([0x81; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([0x82; 16]),
            segment_id: crate::pitr::SegmentId(13),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: crate::pitr::ArchiveEpochId([0x82; 16]),
            },
            incarnation: [0x83; 16],
            flags: 0,
        };
        let phys = header.physical_digest()?;
        let p0 = header.initial_prefix_digest()?;
        let f0_bytes = encode_generation_zero_frontier(phys, p0)?;
        let f0 = WalV8Frontier::decode_body(
            &decode_frame_structural(&f0_bytes, header_len, &phys, &p0)?.body,
        )?;
        let f0_digest = frame_record_digest(&f0_bytes)?;
        let (r0, _, d0) = encode_v8_test_record(0, 10)?;
        let p1 = digest::advance_prefix(&p0, 0, u64::try_from(r0.len())?, &d0);
        let d0_off = header_len + frame_len;
        let f1_off = d0_off + frame_len;
        let mut d0_frame = vec![0_u8; WAL_V8_FRAME_LEN];
        encode_data_fragment_frame_into::<true>(
            phys,
            p0,
            d0_off,
            WalV8DataFragmentHeader {
                segment_ticket: 0,
                fragment_index: 0,
                fragment_count: 1,
                batch_bytes: u64::try_from(r0.len())?,
            },
            &r0,
            &mut d0_frame,
        )?;
        let f1 = WalV8Frontier {
            generation: 1,
            ticket_end: 1,
            durable_end: f1_off,
            last_commit_ts: 10,
            prefix_digest: p1,
            previous_frontier_offset: header_len,
            previous_frontier_digest: f0_digest,
        };
        let f1_bytes = encode_frontier_successor(f1, f0, header_len, &f0_digest, f1_off, phys, p0)?;

        let mut wal = Vec::new();
        wal.extend_from_slice(&header.encode()?);
        wal.extend_from_slice(&f0_bytes);
        wal.extend_from_slice(&d0_frame);
        wal.extend_from_slice(&f1_bytes);
        let sealed_end = u64::try_from(wal.len())?;

        let active = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: header.flags,
            durable_end: f1_off,
            ticket_end: 1,
            last_commit_ts: 10,
            prefix_digest: p1,
        };
        let (expected_seal, expected_bytes) = build_v8_seal_from_reader(
            &mut std::io::Cursor::new(&wal),
            sealed_end,
            active,
            header.predecessor,
        )?;

        let dir = tempfile::tempdir()?;
        let wal_path = dir.path().join("pitr-00000000000000000013.wal");
        std::fs::write(&wal_path, &wal)?;
        let meta = std::fs::metadata(&wal_path)?;

        // Configure zero normal buffer memory so ONLY the Maintenance Reserve
        // is available. The background worker must pause cleanly rather than
        // consuming the Maintenance Reserve or poisoning itself.
        let maint_reserve =
            V8Seal::preparation_memory_bytes_for_flags(sealed_end, 1, header.flags)?;
        let ledger = WalV7ResourceLedger::new_with_maintenance_buffer_reserve(
            WalV7ResourceLimits {
                max_logical_wal_bytes: 16 * 1024 * 1024,
                max_source_spool_bytes: 16 * 1024 * 1024,
                max_recovery_workspace_bytes: 1024 * 1024,
                max_buffer_memory_bytes: maint_reserve,
                max_seal_index_bytes: 1024 * 1024,
            },
            maint_reserve,
        )?;
        let retained = WalV7RetainedResources::new(ledger.clone());
        let reservation_owner =
            Arc::new(WalV8ReservationOwner::new_sealing_with_retained_resources(
                retained,
                meta.dev(),
                meta.ino(),
                sealed_end,
                sealed_end,
                1024 * 1024,
                4096,
            )?);
        let durable_seal_end = Arc::new(AtomicU64::new(sealed_end));

        let mut worker = V8IncrementalSealWorker::spawn(
            wal_path.clone(),
            header.predecessor,
            crate::pitr::LIVE_WAL_V5_LIMITS,
            durable_seal_end,
            Arc::clone(&reservation_owner),
        )?;
        assert!(
            worker.wait_for_quota_pause(std::time::Duration::from_secs(5)),
            "timed out waiting for background incremental seal worker quota pause"
        );
        let outcome = worker.stop_and_take();
        assert!(
            outcome.quota_pause_count > 0,
            "worker must pause when normal buffer quota is exhausted"
        );
        assert!(
            !outcome.worker_failed,
            "tight normal quota must pause cleanly without poisoning"
        );
        assert_eq!(
            outcome.background_scanned_bytes, 0,
            "worker must not advance when normal buffer quota is exhausted"
        );

        // Maintenance Reserve must still be completely untouched while `outcome`
        // is alive.
        let maint_res = reservation_owner
            .image_owner()
            .reserve_maintenance_preparation_resources(WalV7ResourceCharge {
                buffer_memory_bytes: maint_reserve,
                ..WalV7ResourceCharge::default()
            })?;
        assert!(maint_res.is_some());

        let mut completed = outcome
            .completed
            .expect("completed state should remain valid");
        completed.reservations.clear();
        let mut wal_file = File::open(&wal_path)?;
        let (seal, bytes) =
            completed
                .state
                .finish(&mut wal_file, sealed_end, active, header.predecessor)?;
        assert_eq!(seal, expected_seal);
        assert_eq!(bytes, expected_bytes);

        drop(maint_res);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn incremental_v8_seal_worker_releases_decode_scratch_after_advance() -> Result<()> {
        use std::os::unix::fs::MetadataExt;
        use std::sync::{Arc, atomic::AtomicU64};

        use crate::wal::{
            v7::admission::{WalV7ResourceLedger, WalV7ResourceLimits, WalV7RetainedResources},
            v8::{
                codec::{
                    WalV8DataFragmentHeader, WalV8Frontier, WalV8Header, decode_frame_structural,
                    encode_data_fragment_frame_into, encode_frontier_successor,
                    encode_generation_zero_frontier, frame_record_digest,
                },
                digest,
                resource::WalV8ReservationOwner,
            },
        };

        let header_len = crate::wal::v8::WAL_V8_HEADER_LEN as u64;
        let frame_len = WAL_V8_FRAME_LEN as u64;
        let header = WalV8Header {
            timeline_id: crate::pitr::TimelineId([0x91; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([0x92; 16]),
            segment_id: crate::pitr::SegmentId(14),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: crate::pitr::ArchiveEpochId([0x92; 16]),
            },
            incarnation: [0x93; 16],
            flags: 0,
        };
        let phys = header.physical_digest()?;
        let p0 = header.initial_prefix_digest()?;
        let f0_bytes = encode_generation_zero_frontier(phys, p0)?;
        let f0 = WalV8Frontier::decode_body(
            &decode_frame_structural(&f0_bytes, header_len, &phys, &p0)?.body,
        )?;
        let f0_digest = frame_record_digest(&f0_bytes)?;
        let (r0, _, d0) = encode_v8_test_record(0, 10)?;
        let p1 = digest::advance_prefix(&p0, 0, u64::try_from(r0.len())?, &d0);
        let d0_off = header_len + frame_len;
        let f1_off = d0_off + frame_len;
        let mut d0_frame = vec![0_u8; WAL_V8_FRAME_LEN];
        encode_data_fragment_frame_into::<true>(
            phys,
            p0,
            d0_off,
            WalV8DataFragmentHeader {
                segment_ticket: 0,
                fragment_index: 0,
                fragment_count: 1,
                batch_bytes: u64::try_from(r0.len())?,
            },
            &r0,
            &mut d0_frame,
        )?;
        let f1 = WalV8Frontier {
            generation: 1,
            ticket_end: 1,
            durable_end: f1_off,
            last_commit_ts: 10,
            prefix_digest: p1,
            previous_frontier_offset: header_len,
            previous_frontier_digest: f0_digest,
        };
        let f1_bytes = encode_frontier_successor(f1, f0, header_len, &f0_digest, f1_off, phys, p0)?;

        let mut wal = Vec::new();
        wal.extend_from_slice(&header.encode()?);
        wal.extend_from_slice(&f0_bytes);
        wal.extend_from_slice(&d0_frame);
        wal.extend_from_slice(&f1_bytes);
        let sealed_end = u64::try_from(wal.len())?;
        let initial_cursor = header_len + frame_len;

        let dir = tempfile::tempdir()?;
        let wal_path = dir.path().join("pitr-00000000000000000014.wal");
        std::fs::write(&wal_path, &wal)?;
        let meta = std::fs::metadata(&wal_path)?;

        let normal_budget = 1024 * 1024_u64;
        let ledger = WalV7ResourceLedger::new_with_maintenance_buffer_reserve(
            WalV7ResourceLimits {
                max_logical_wal_bytes: 16 * 1024 * 1024,
                max_source_spool_bytes: 16 * 1024 * 1024,
                max_recovery_workspace_bytes: 1024 * 1024,
                max_buffer_memory_bytes: normal_budget,
                max_seal_index_bytes: 1024 * 1024,
            },
            0,
        )?;
        let retained = WalV7RetainedResources::new(ledger.clone());
        let reservation_owner =
            Arc::new(WalV8ReservationOwner::new_sealing_with_retained_resources(
                retained,
                meta.dev(),
                meta.ino(),
                sealed_end,
                sealed_end,
                1024 * 1024,
                4096,
            )?);
        let durable_seal_end = Arc::new(AtomicU64::new(sealed_end));

        let mut worker = V8IncrementalSealWorker::spawn(
            wal_path,
            header.predecessor,
            crate::pitr::LIVE_WAL_V5_LIMITS,
            durable_seal_end,
            Arc::clone(&reservation_owner),
        )?;
        let expected_scanned = sealed_end.saturating_sub(initial_cursor);
        assert!(
            worker.wait_for_background_scanned(expected_scanned, std::time::Duration::from_secs(5)),
            "timed out waiting for background incremental seal advance"
        );

        // Once advance completes, decode scratch must already be released back
        // to the ledger even while the worker is still alive.
        let charged_after = ledger.snapshot().buffer_memory_bytes;
        assert!(
            charged_after <= 4096,
            "expected decode scratch to be released after advance, still charged {charged_after} bytes"
        );

        // A large foreground reservation must still fit in normal_budget.
        let fg_res = reservation_owner
            .image_owner()
            .reserve_preparation_buffer(normal_budget.saturating_sub(charged_after))?;
        assert!(fg_res.is_some());

        let outcome = worker.stop_and_take();
        assert!(!outcome.worker_failed);
        assert_eq!(outcome.background_scanned_bytes, expected_scanned);
        let completed = outcome
            .completed
            .expect("completed state should remain valid");
        assert_eq!(
            charged_after,
            completed.state.estimated_memory_bytes(),
            "charged resident memory must exactly match actual resident state"
        );
        drop(completed);
        drop(fg_res);
        assert_eq!(ledger.snapshot().buffer_memory_bytes, 0);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn v8_incremental_seal_worker_does_not_prefetch_preallocated_zeros_past_durable_end()
    -> Result<()> {
        use std::io::{Seek, SeekFrom, Write};
        use std::os::unix::fs::MetadataExt;
        use std::sync::{Arc, atomic::AtomicU64, atomic::Ordering};

        use crate::wal::{
            v7::admission::{WalV7ResourceLedger, WalV7ResourceLimits, WalV7RetainedResources},
            v8::{
                codec::{
                    WalV8DataFragmentHeader, WalV8Frontier, WalV8Header, decode_frame_structural,
                    encode_data_fragment_frame_into, encode_frontier_successor,
                    encode_generation_zero_frontier, frame_record_digest,
                },
                digest,
                resource::WalV8ReservationOwner,
            },
        };

        let header_len = crate::wal::v8::WAL_V8_HEADER_LEN as u64;
        let frame_len = WAL_V8_FRAME_LEN as u64;
        let header = WalV8Header {
            timeline_id: crate::pitr::TimelineId([0xa1; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([0xa2; 16]),
            segment_id: crate::pitr::SegmentId(15),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: crate::pitr::ArchiveEpochId([0xa2; 16]),
            },
            incarnation: [0xa3; 16],
            flags: 0,
        };
        let phys = header.physical_digest()?;
        let p0 = header.initial_prefix_digest()?;
        let f0_bytes = encode_generation_zero_frontier(phys, p0)?;
        let f0 = WalV8Frontier::decode_body(
            &decode_frame_structural(&f0_bytes, header_len, &phys, &p0)?.body,
        )?;
        let f0_digest = frame_record_digest(&f0_bytes)?;

        let (r0, _, d0) = encode_v8_test_record(0, 10)?;
        let p1 = digest::advance_prefix(&p0, 0, u64::try_from(r0.len())?, &d0);
        let d0_off = header_len + frame_len;
        let f1_off = d0_off + frame_len;
        let mut d0_frame = vec![0_u8; WAL_V8_FRAME_LEN];
        encode_data_fragment_frame_into::<true>(
            phys,
            p0,
            d0_off,
            WalV8DataFragmentHeader {
                segment_ticket: 0,
                fragment_index: 0,
                fragment_count: 1,
                batch_bytes: u64::try_from(r0.len())?,
            },
            &r0,
            &mut d0_frame,
        )?;
        let f1 = WalV8Frontier {
            generation: 1,
            ticket_end: 1,
            durable_end: f1_off,
            last_commit_ts: 10,
            prefix_digest: p1,
            previous_frontier_offset: header_len,
            previous_frontier_digest: f0_digest,
        };
        let f1_bytes = encode_frontier_successor(f1, f0, header_len, &f0_digest, f1_off, phys, p0)?;
        let f1_digest = frame_record_digest(&f1_bytes)?;
        let batch1_end = f1_off + frame_len;

        let (r1, _, d1) = encode_v8_test_record(1, 20)?;
        let p2 = digest::advance_prefix(&p1, 1, u64::try_from(r1.len())?, &d1);
        let d1_off = batch1_end;
        let f2_off = d1_off + frame_len;
        let mut d1_frame = vec![0_u8; WAL_V8_FRAME_LEN];
        encode_data_fragment_frame_into::<true>(
            phys,
            p0,
            d1_off,
            WalV8DataFragmentHeader {
                segment_ticket: 1,
                fragment_index: 0,
                fragment_count: 1,
                batch_bytes: u64::try_from(r1.len())?,
            },
            &r1,
            &mut d1_frame,
        )?;
        let f2 = WalV8Frontier {
            generation: 2,
            ticket_end: 2,
            durable_end: f2_off,
            last_commit_ts: 20,
            prefix_digest: p2,
            previous_frontier_offset: f1_off,
            previous_frontier_digest: f1_digest,
        };
        let f2_bytes = encode_frontier_successor(f2, f1, f1_off, &f1_digest, f2_off, phys, p0)?;
        let sealed_end = f2_off + frame_len;
        let initial_cursor = header_len + frame_len;

        let dir = tempfile::tempdir()?;
        let wal_path = dir.path().join("pitr-00000000000000000015.wal");
        // Preallocate 1 MiB of zero-filled suffix past batch 1 so an unbounded
        // 512 KiB BufReader would prefetch zeros into its user-space buffer.
        let mut writer = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&wal_path)?;
        writer.set_len(1024 * 1024)?;
        writer.write_all(&header.encode()?)?;
        writer.write_all(&f0_bytes)?;
        writer.write_all(&d0_frame)?;
        writer.write_all(&f1_bytes)?;
        writer.flush()?;
        let meta = writer.metadata()?;

        let mut full_wal = Vec::new();
        full_wal.extend_from_slice(&header.encode()?);
        full_wal.extend_from_slice(&f0_bytes);
        full_wal.extend_from_slice(&d0_frame);
        full_wal.extend_from_slice(&f1_bytes);
        full_wal.extend_from_slice(&d1_frame);
        full_wal.extend_from_slice(&f2_bytes);
        let active = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            ticket_end: 2,
            durable_end: f2_off,
            last_commit_ts: 20,
            prefix_digest: p2,
            wal_header_flags: header.flags,
        };
        let (expected_seal, expected_bytes) = build_v8_seal_from_reader(
            &mut std::io::Cursor::new(&full_wal),
            sealed_end,
            active,
            header.predecessor,
        )?;

        let ledger = WalV7ResourceLedger::new_with_maintenance_buffer_reserve(
            WalV7ResourceLimits {
                max_logical_wal_bytes: 16 * 1024 * 1024,
                max_source_spool_bytes: 16 * 1024 * 1024,
                max_recovery_workspace_bytes: 1024 * 1024,
                max_buffer_memory_bytes: 2 * 1024 * 1024,
                max_seal_index_bytes: 1024 * 1024,
            },
            0,
        )?;
        let retained = WalV7RetainedResources::new(ledger);
        let reservation_owner =
            Arc::new(WalV8ReservationOwner::new_sealing_with_retained_resources(
                retained,
                meta.dev(),
                meta.ino(),
                sealed_end,
                sealed_end,
                1024 * 1024,
                4096,
            )?);
        let durable_seal_end = Arc::new(AtomicU64::new(batch1_end));
        let hook_durable = Arc::clone(&durable_seal_end);
        let hook_path = wal_path.clone();
        let hook_d1 = d1_frame.clone();
        let hook_f2 = f2_bytes;
        let published_batch2 = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hook_published = Arc::clone(&published_batch2);

        // Spawn with chunk_bytes = 1 frame and a 512 KiB BufReader so the first
        // advance stops mid-batch1 while durable_seal_end (batch1_end) is still
        // ahead and BufReader remains live. Without `set_limit`, the 512 KiB
        // BufReader would prefetch preallocated zeros past batch1_end. Inside the
        // hook, publish batch 2 into the previously zero-filled suffix and
        // advance durable_seal_end while the reader is still live.
        let mut worker = V8IncrementalSealWorker::spawn_for_test(
            wal_path.clone(),
            header.predecessor,
            crate::pitr::LIVE_WAL_V5_LIMITS,
            Arc::clone(&durable_seal_end),
            Arc::clone(&reservation_owner),
            frame_len,
            Some(V8_SEAL_READ_BUF_BYTES),
            Some(Box::new(move |cursor| {
                if !hook_published.load(Ordering::Acquire) && cursor < batch1_end {
                    let mut w = std::fs::OpenOptions::new()
                        .write(true)
                        .open(&hook_path)
                        .expect("open WAL for batch 2 write");
                    w.seek(SeekFrom::Start(batch1_end))
                        .expect("seek to batch1_end");
                    w.write_all(&hook_d1).expect("write batch 2 data");
                    w.write_all(&hook_f2).expect("write batch 2 frontier");
                    w.flush().expect("flush batch 2");
                    hook_durable.store(sealed_end, Ordering::Release);
                    hook_published.store(true, Ordering::Release);
                }
            })),
        )?;

        let total_scanned = sealed_end.saturating_sub(initial_cursor);
        assert!(
            worker.wait_for_background_scanned(total_scanned, std::time::Duration::from_secs(5)),
            "timed out waiting for batch 2 incremental seal scan"
        );
        assert!(
            published_batch2.load(Ordering::Acquire),
            "hook must have published batch 2 while BufReader was still live"
        );

        let outcome = worker.stop_and_take();
        assert!(!outcome.worker_failed, "worker must not fail on batch 2");
        assert_eq!(outcome.background_scanned_bytes, total_scanned);
        let mut completed = outcome
            .completed
            .expect("completed state should remain valid");
        completed.reservations.clear();
        let mut wal_file = File::open(&wal_path)?;
        let (seal, bytes) =
            completed
                .state
                .finish(&mut wal_file, sealed_end, active, header.predecessor)?;
        assert_eq!(seal, expected_seal);
        assert_eq!(bytes, expected_bytes);
        Ok(())
    }
}
