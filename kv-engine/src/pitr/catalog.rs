//! PITR catalog v1 framing, canonical encoding, and replay validation.
//!
//! This module deliberately does not publish repository objects or mutate the
//! source manifest. It provides the bounded catalog substrate used by the
//! archiver state machine.
#![allow(dead_code)]

use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
};

use anyhow::{Result, bail, ensure};
use sha2::{Digest, Sha256};

use crate::pitr::manifest::ImmutableBoundary;
use crate::pitr::{
    ArchiveChainAnchor, ArchiveEpochId, ChainAnchor, RecordedAt, SegmentAnchor, SegmentAnchorV9,
    SegmentId, TimelineId,
};
use crate::wal::v9::{LogicalSegmentAnchor, WAL_V9_HEADER_KNOWN_FLAGS, WalV9Header};

const MAGIC: [u8; 4] = *b"PITR";
const VERSION_V1: u16 = 1;
const VERSION_V2: u16 = 2;
const VERSION_V3: u16 = 3;
const FRAME_HEADER_BYTES: usize = 4 + 2 + 4 + 8 + 4;
const FRAME_TRAILER_BYTES: usize = 4;
const RECORD_DIGEST_BYTES: usize = 32;
const MAX_FRAME_BYTES: usize = 1024 * 1024;
const MAX_CATALOG_BYTES: usize = 64 * 1024 * 1024;
const MAX_RECORDS: usize = 1_000_000;
const MAX_SNAPSHOT_ITEMS: usize = 1_000_000;

#[derive(Debug)]
pub(crate) struct CatalogConflictError(pub(crate) String);

impl std::fmt::Display for CatalogConflictError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CatalogConflictError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PitrCatalogLimits {
    pub(crate) max_frame_bytes: usize,
    pub(crate) max_catalog_bytes: usize,
    pub(crate) max_records: usize,
    pub(crate) max_decoded_state_bytes: usize,
    pub(crate) max_snapshot_items: usize,
}

impl Default for PitrCatalogLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: MAX_FRAME_BYTES,
            max_catalog_bytes: MAX_CATALOG_BYTES,
            max_records: MAX_RECORDS,
            max_decoded_state_bytes: MAX_CATALOG_BYTES,
            max_snapshot_items: MAX_SNAPSHOT_ITEMS,
        }
    }
}

impl PitrCatalogLimits {
    fn validate(self) -> Result<Self> {
        ensure!(
            self.max_frame_bytes <= MAX_FRAME_BYTES,
            "catalog frame limit exceeds protocol cap"
        );
        ensure!(
            self.max_catalog_bytes <= MAX_CATALOG_BYTES,
            "catalog byte limit exceeds protocol cap"
        );
        ensure!(
            self.max_records <= MAX_RECORDS,
            "catalog record limit exceeds protocol cap"
        );
        ensure!(
            self.max_decoded_state_bytes <= MAX_CATALOG_BYTES,
            "catalog decoded-state limit exceeds protocol cap"
        );
        ensure!(
            self.max_snapshot_items <= MAX_SNAPSHOT_ITEMS,
            "catalog snapshot limit exceeds protocol cap"
        );
        ensure!(
            self.max_frame_bytes >= FRAME_HEADER_BYTES + FRAME_TRAILER_BYTES + RECORD_DIGEST_BYTES,
            "catalog frame limit is too small"
        );
        ensure!(
            self.max_catalog_bytes >= self.max_frame_bytes,
            "catalog byte limit is below frame limit"
        );
        ensure!(self.max_records > 0, "catalog record limit must be nonzero");
        ensure!(
            self.max_decoded_state_bytes > 0,
            "catalog decoded-state limit must be nonzero"
        );
        ensure!(
            self.max_snapshot_items > 0,
            "catalog snapshot limit must be nonzero"
        );

        Ok(self)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) struct SegmentKey {
    pub(crate) repository_id: [u8; 16],
    pub(crate) timeline_id: TimelineId,
    pub(crate) archive_epoch_id: ArchiveEpochId,
    pub(crate) segment_id: SegmentId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SegmentMetadata {
    pub(crate) key: SegmentKey,
    pub(crate) wal_format_version: u16,
    pub(crate) seal_format_version: u16,
    /// The frozen physical boundary for embedded-frontier segments. Legacy
    /// v5/v6 catalog entries keep this absent and retain their original wire
    /// representation.
    pub(crate) immutable_boundary: Option<Box<ImmutableBoundary>>,
    pub(crate) anchor: SegmentAnchor,
    pub(crate) predecessor: ChainAnchor,
    pub(crate) first_commit_ts: Option<u64>,
    pub(crate) last_commit_ts: Option<u64>,
    pub(crate) batch_count: u64,
    pub(crate) logical_bytes: u64,
    pub(crate) wal_bytes: u64,
    pub(crate) wal_digest: [u8; 32],
    pub(crate) seal_digest: [u8; 32],
    pub(crate) source_identity: [u8; 32],
}

impl SegmentMetadata {
    /// Multi-lane V8 lane index (`0` for single-lane segments).
    pub(crate) fn lane_id(&self) -> u8 {
        self.immutable_boundary
            .as_deref()
            .map_or(0, |b| b.active.lane_id)
    }

    /// Multi-lane V8 total lane count (`0` for single-lane segments).
    pub(crate) fn lane_count(&self) -> u8 {
        self.immutable_boundary
            .as_deref()
            .map_or(0, |b| b.active.lane_count)
    }

    /// The rule this segment's `wal_digest` follows. Taken from the segment's own
    /// recorded version, so a repository holding segments from before the
    /// logical-batch digest keeps verifying each under the rule it was written with.
    pub(crate) fn wal_digest_rule(&self) -> Result<crate::pitr::WalDigestRule> {
        crate::pitr::wal_digest_rule(self.wal_format_version)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        match (
            crate::pitr::is_v5_family(self.wal_format_version),
            self.wal_format_version == crate::wal::format::WAL_FORMAT_VERSION_V7,
            self.wal_format_version == crate::wal::format::WAL_FORMAT_VERSION_V8,
            self.seal_format_version,
            self.immutable_boundary.as_deref(),
        ) {
            (true, false, false, 1, None) => {}
            (false, true, false, 2, Some(boundary)) => {
                self.validate_v7_boundary(boundary)?;
            }
            (false, false, true, 3, Some(boundary)) => {
                self.validate_v8_boundary(boundary)?;
            }
            _ => bail!("unsupported PITR WAL/seal descriptor"),
        }
        ensure!(
            self.anchor.segment_id == self.key.segment_id,
            "segment anchor identity mismatch"
        );
        ensure!(
            self.anchor.wal_digest == self.wal_digest,
            "segment WAL digest mismatch"
        );
        ensure!(
            self.anchor.seal_digest == self.seal_digest,
            "segment seal digest mismatch"
        );

        match (self.first_commit_ts, self.last_commit_ts) {
            (Some(first), Some(last)) => ensure!(first <= last, "segment commit range regressed"),
            (None, None) => ensure!(self.batch_count == 0, "empty segment has batches"),
            _ => bail!("segment commit range is incomplete"),
        }
        if self.batch_count == 0 {
            ensure!(
                self.first_commit_ts.is_none(),
                "empty segment has first commit"
            );
            ensure!(
                self.last_commit_ts.is_none(),
                "empty segment has last commit"
            );
        }
        if self.key.archive_epoch_id != self.anchor_epoch() {
            bail!("segment anchor epoch mismatch");
        }

        Ok(())
    }

    fn validate_v7_boundary(&self, boundary: &ImmutableBoundary) -> Result<()> {
        use crate::wal::v7::codec::{WAL_V7_FRAME_LEN, WAL_V7_HEADER_LEN, WalV7Header};

        boundary.validate()?;
        let active = boundary.active;
        ensure!(
            active.wal_format == crate::pitr::manifest::PitrWalFormat::V7
                && active.timeline_id == self.key.timeline_id.0
                && active.archive_epoch_id == self.key.archive_epoch_id.0
                && active.segment_id == self.key.segment_id.0,
            "v7 catalog boundary identity mismatch"
        );
        if let ChainAnchor::Segment(predecessor) = self.predecessor {
            ensure!(
                predecessor.wal_digest != [0; 32] && predecessor.seal_digest != [0; 32],
                "v7 catalog predecessor digest is empty"
            );
        }
        let expected_sealed_end = active
            .durable_end
            .checked_add(WAL_V7_FRAME_LEN as u64)
            .ok_or_else(|| anyhow::anyhow!("v7 catalog sealed image length overflows"))?;
        ensure!(
            boundary.sealed_end == expected_sealed_end,
            "v7 catalog image does not end immediately after its terminal FRONTIER"
        );
        ensure!(
            boundary.sealed_end <= crate::wal::MAX_WAL_FILE_SIZE,
            "v7 catalog sealed image exceeds the WAL format limit"
        );
        // Even a minimal nonempty image needs the header, generation-zero
        // FRONTIER, terminal FRONTIER, and at least one DATA frame per ticket.
        let fixed_bytes = (WAL_V7_HEADER_LEN + 2 * WAL_V7_FRAME_LEN) as u64;
        let max_batch_count =
            boundary.sealed_end.saturating_sub(fixed_bytes) / WAL_V7_FRAME_LEN as u64;
        ensure!(
            self.batch_count <= max_batch_count,
            "v7 catalog batch count exceeds its sealed image capacity"
        );
        ensure!(
            active.ticket_end == self.batch_count,
            "v7 catalog batch count differs from its durable ticket boundary"
        );
        ensure!(
            active.last_commit_ts == self.last_commit_ts.unwrap_or_default(),
            "v7 catalog timestamp differs from its durable boundary"
        );
        ensure!(
            self.first_commit_ts.is_none_or(|first| first != 0),
            "v7 catalog first commit timestamp is zero"
        );
        if let (Some(first), Some(last)) = (self.first_commit_ts, self.last_commit_ts) {
            let timestamp_capacity = last
                .checked_sub(first)
                .and_then(|span| span.checked_add(1))
                .ok_or_else(|| anyhow::anyhow!("v7 catalog commit range is invalid"))?;
            ensure!(
                self.batch_count <= timestamp_capacity,
                "v7 catalog batch count exceeds its commit timestamp range"
            );
            ensure!(
                self.batch_count != 1 || first == last,
                "v7 catalog singleton commit timestamps differ"
            );
        }
        ensure!(
            boundary.sealed_end == self.wal_bytes,
            "v7 catalog WAL length differs from its immutable boundary"
        );
        ensure!(
            boundary.wal_digest == self.wal_digest,
            "v7 catalog WAL digest differs from its immutable boundary"
        );
        ensure!(
            active.prefix_digest != [0; 32]
                && boundary.terminal_frontier_digest != [0; 32]
                && boundary.wal_digest != [0; 32],
            "v7 catalog boundary digest is empty"
        );
        if active.ticket_end == 0 {
            let header = WalV7Header {
                timeline_id: self.key.timeline_id,
                archive_epoch_id: self.key.archive_epoch_id,
                segment_id: self.key.segment_id,
                predecessor: self.predecessor,
                incarnation: active.incarnation,
            };
            ensure!(
                active.prefix_digest == header.digest()?,
                "empty v7 catalog prefix digest differs from its header"
            );
        }

        Ok(())
    }

    fn validate_v8_boundary(&self, boundary: &ImmutableBoundary) -> Result<()> {
        use crate::wal::v8::codec::{WAL_V8_FRAME_LEN, WalV8Header};

        boundary.validate()?;
        let active = boundary.active;
        ensure!(
            active.wal_format == crate::pitr::manifest::PitrWalFormat::V8
                && active.timeline_id == self.key.timeline_id.0
                && active.archive_epoch_id == self.key.archive_epoch_id.0
                && active.segment_id == self.key.segment_id.0,
            "v8 catalog boundary identity mismatch"
        );
        if let ChainAnchor::Segment(predecessor) = self.predecessor {
            ensure!(
                predecessor.wal_digest != [0; 32] && predecessor.seal_digest != [0; 32],
                "v8 catalog predecessor digest is empty"
            );
        }
        let expected_sealed_end = active
            .durable_end
            .checked_add(WAL_V8_FRAME_LEN as u64)
            .ok_or_else(|| anyhow::anyhow!("v8 catalog sealed image length overflows"))?;
        ensure!(
            boundary.sealed_end == expected_sealed_end,
            "v8 catalog image does not end immediately after its terminal FRONTIER"
        );
        ensure!(
            boundary.sealed_end <= crate::wal::MAX_WAL_FILE_SIZE,
            "v8 catalog sealed image exceeds the WAL format limit"
        );
        let max_batch_count = u64::try_from(crate::pitr::seal::V8Seal::max_entry_count_for_flags(
            boundary.sealed_end,
            active.wal_header_flags,
        )?)?;
        ensure!(
            self.batch_count <= max_batch_count,
            "v8 catalog batch count exceeds its sealed image capacity"
        );
        ensure!(
            active.ticket_end == self.batch_count,
            "v8 catalog batch count differs from its durable ticket boundary"
        );
        ensure!(
            active.last_commit_ts == self.last_commit_ts.unwrap_or_default(),
            "v8 catalog timestamp differs from its durable boundary"
        );
        ensure!(
            self.first_commit_ts.is_none_or(|first| first != 0),
            "v8 catalog first commit timestamp is zero"
        );
        if let (Some(first), Some(last)) = (self.first_commit_ts, self.last_commit_ts) {
            let timestamp_capacity = last
                .checked_sub(first)
                .and_then(|span| span.checked_add(1))
                .ok_or_else(|| anyhow::anyhow!("v8 catalog commit range is invalid"))?;
            ensure!(
                self.batch_count <= timestamp_capacity,
                "v8 catalog batch count exceeds its commit timestamp range"
            );
            ensure!(
                self.batch_count != 1 || first == last,
                "v8 catalog singleton commit timestamps differ"
            );
        }
        ensure!(
            boundary.sealed_end == self.wal_bytes,
            "v8 catalog WAL length differs from its immutable boundary"
        );
        ensure!(
            boundary.wal_digest == self.wal_digest,
            "v8 catalog WAL digest differs from its immutable boundary"
        );
        ensure!(
            active.prefix_digest != [0; 32]
                && boundary.terminal_frontier_digest != [0; 32]
                && boundary.wal_digest != [0; 32],
            "v8 catalog boundary digest is empty"
        );
        if active.ticket_end == 0 {
            let header = WalV8Header {
                timeline_id: self.key.timeline_id,
                archive_epoch_id: self.key.archive_epoch_id,
                segment_id: self.key.segment_id,
                predecessor: self.predecessor,
                incarnation: active.incarnation,
                flags: active.wal_header_flags,
                lane_id: active.lane_id,
                lane_count: active.lane_count,
            };
            ensure!(
                active.prefix_digest == header.initial_prefix_digest()?,
                "empty v8 catalog prefix digest differs from its header"
            );
        }

        Ok(())
    }

    fn owned_bytes(&self) -> usize {
        self.immutable_boundary
            .as_ref()
            .map_or(0, |_| std::mem::size_of::<ImmutableBoundary>())
    }

    fn anchor_epoch(&self) -> ArchiveEpochId {
        match self.predecessor {
            ChainAnchor::Genesis { archive_epoch_id } => archive_epoch_id,
            ChainAnchor::Segment(_) => self.key.archive_epoch_id,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CoverageBreakReason {
    SourceLoss,
    PublicationUnknown,
    RepositoryUnavailable,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CoverageBreak {
    pub(crate) repository_id: [u8; 16],
    pub(crate) timeline_id: TimelineId,
    pub(crate) archive_epoch_id: ArchiveEpochId,
    pub(crate) after: ChainAnchor,
    pub(crate) first_uncovered_commit_ts: Option<u64>,
    pub(crate) reason: CoverageBreakReason,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RetainedChainStart {
    pub(crate) timeline_id: TimelineId,
    pub(crate) archive_epoch_id: ArchiveEpochId,
    pub(crate) predecessor: ChainAnchor,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ArchiveSegmentMetadata {
    pub(crate) key: SegmentKey,
    pub(crate) wal_header_flags: u16,
    pub(crate) lane_id: u8,
    pub(crate) lane_count: u8,
    pub(crate) logical_anchor: LogicalSegmentAnchor,
    pub(crate) anchor: SegmentAnchorV9,
    pub(crate) predecessor: ArchiveChainAnchor,
    pub(crate) wal_digest: [u8; 32],
    pub(crate) index_digest: [u8; 32],
    pub(crate) wal_bytes: u64,
    pub(crate) batch_count: u64,
    pub(crate) logical_bytes: u64,
    pub(crate) first_commit_ts: Option<u64>,
    pub(crate) last_commit_ts: Option<u64>,
    pub(crate) source_identity: [u8; 32],
}

impl ArchiveSegmentMetadata {
    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(
            self.wal_header_flags & !WAL_V9_HEADER_KNOWN_FLAGS == 0,
            "v9 catalog metadata carries unknown header flags"
        );
        crate::wal::v8::codec::validate_wal_v8_lane_identity(
            self.wal_header_flags,
            self.lane_id,
            self.lane_count,
        )?;
        self.logical_anchor.validate()?;
        ensure!(
            self.anchor.segment_id == self.key.segment_id
                && self.logical_anchor.segment_id == self.key.segment_id.0,
            "v9 catalog segment anchor identity mismatch"
        );
        let header = WalV9Header {
            timeline_id: self.key.timeline_id,
            archive_epoch_id: self.key.archive_epoch_id,
            segment_id: self.key.segment_id,
            predecessor: self.predecessor,
            incarnation: self.logical_anchor.incarnation,
            flags: self.wal_header_flags,
            lane_id: self.lane_id,
            lane_count: self.lane_count,
        };
        let expected_digest = header.logical_anchor_digest(&self.logical_anchor)?;
        ensure!(
            self.anchor.logical_anchor_digest == expected_digest,
            "v9 catalog logical anchor digest mismatch"
        );
        let sealed_end = self.logical_anchor.sealed_end()?;
        ensure!(
            self.wal_bytes == sealed_end,
            "v9 catalog WAL length differs from logical sealed end"
        );
        let max_batch_count = u64::try_from(crate::pitr::seal::V8Seal::max_entry_count_for_flags(
            sealed_end,
            self.wal_header_flags,
        )?)?;
        ensure!(
            self.batch_count <= max_batch_count,
            "v9 catalog batch count exceeds sealed image capacity"
        );
        ensure!(
            self.logical_anchor.ticket_end == self.batch_count,
            "v9 catalog batch count differs from durable ticket boundary"
        );
        match (self.first_commit_ts, self.last_commit_ts) {
            (Some(first), Some(last)) => {
                ensure!(first != 0, "v9 catalog first commit timestamp is zero");
                ensure!(first <= last, "v9 catalog commit range regressed");
                let timestamp_capacity = last
                    .checked_sub(first)
                    .and_then(|span| span.checked_add(1))
                    .ok_or_else(|| anyhow::anyhow!("v9 catalog commit range is invalid"))?;
                ensure!(
                    self.batch_count <= timestamp_capacity,
                    "v9 catalog batch count exceeds commit timestamp range"
                );
                ensure!(
                    self.batch_count != 1 || first == last,
                    "v9 catalog singleton commit timestamps differ"
                );
                ensure!(
                    self.batch_count > 0,
                    "empty v9 catalog segment has commit timestamps"
                );
            }
            (None, None) => {
                ensure!(
                    self.batch_count == 0,
                    "nonempty v9 catalog segment lacks commit timestamps"
                );
            }
            _ => bail!("v9 catalog commit range is incomplete"),
        }
        ensure!(
            self.logical_anchor.last_commit_ts == self.last_commit_ts.unwrap_or_default(),
            "v9 catalog timestamp differs from logical anchor"
        );
        ensure!(
            self.wal_digest != [0; 32],
            "v9 catalog physical wal_digest is empty"
        );
        ensure!(
            self.index_digest != [0; 32],
            "v9 catalog index_digest is empty"
        );
        ensure!(
            self.source_identity != [0; 32],
            "v9 catalog source_identity is empty"
        );

        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RetainedChainStartV9 {
    pub(crate) timeline_id: TimelineId,
    pub(crate) archive_epoch_id: ArchiveEpochId,
    pub(crate) lane_id: u8,
    pub(crate) predecessor: ArchiveChainAnchor,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CoverageBreakV9 {
    pub(crate) repository_id: [u8; 16],
    pub(crate) timeline_id: TimelineId,
    pub(crate) archive_epoch_id: ArchiveEpochId,
    pub(crate) lane_id: u8,
    pub(crate) after: ArchiveChainAnchor,
    pub(crate) first_uncovered_commit_ts: Option<u64>,
    pub(crate) reason: CoverageBreakReason,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RetentionSnapshot {
    pub(crate) repository_id: [u8; 16],
    pub(crate) replaced_prefix_high_water: u64,
    pub(crate) replaced_prefix_digest: [u8; 32],
    pub(crate) chain_starts: Vec<RetainedChainStart>,
    pub(crate) segments: Vec<SegmentMetadata>,
    pub(crate) breaks: Vec<CoverageBreak>,
    pub(crate) retention_cutoff: Option<RecordedAt>,
    pub(crate) oldest_advertised_commit_ts: Option<u64>,
    pub(crate) backup_catalog_high_water: u64,
    pub(crate) backup_catalog_digest: [u8; 32],
    pub(crate) v9_chain_starts: Vec<RetainedChainStartV9>,
    pub(crate) v9_segments: Vec<ArchiveSegmentMetadata>,
    pub(crate) v9_breaks: Vec<CoverageBreakV9>,
}

impl RetentionSnapshot {
    /// Return `true` when this snapshot carries any V9 catalog state.
    pub(crate) fn has_v9_entries(&self) -> bool {
        !self.v9_chain_starts.is_empty()
            || !self.v9_segments.is_empty()
            || !self.v9_breaks.is_empty()
    }

    /// Fail closed in legacy-only paths until V9 snapshot handling is wired in.
    pub(crate) fn ensure_legacy_only(&self, operation: &str) -> Result<()> {
        ensure!(
            !self.has_v9_entries(),
            "v9 PITR retention snapshot entries are not supported by {operation} yet"
        );

        Ok(())
    }
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum PitrCatalogRecord {
    CommitSegment {
        metadata: SegmentMetadata,
    },
    CoverageBreak(CoverageBreak),
    RetentionSnapshot(RetentionSnapshot),
    CommitSegmentV9 {
        metadata: Box<ArchiveSegmentMetadata>,
    },
    CoverageBreakV9(CoverageBreakV9),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum V9CommitReconciliation {
    NotPresent,
    AlreadyCommitted,
}

/// Reconcile a candidate V9 segment archive against an already-replayed
/// catalog. Exact identity + physical-digest matches are idempotent; any
/// logical-anchor match with differing physical digests or metadata fails
/// closed.
pub(crate) fn reconcile_v9_segment_commit(
    replay: &CatalogReplay,
    candidate: &ArchiveSegmentMetadata,
) -> Result<V9CommitReconciliation> {
    candidate.validate()?;
    for record in &replay.records {
        let existing = match record {
            PitrCatalogRecord::CommitSegmentV9 { metadata } if metadata.key == candidate.key => {
                Some(metadata.as_ref())
            }
            PitrCatalogRecord::RetentionSnapshot(snapshot) => {
                snapshot.v9_segments.iter().find(|m| m.key == candidate.key)
            }
            _ => None,
        };
        if let Some(existing) = existing {
            if existing.anchor != candidate.anchor {
                return Err(anyhow::Error::new(CatalogConflictError(
                    "v9 catalog conflict: segment key already committed with a different logical anchor"
                        .to_string(),
                )));
            }
            if existing != candidate {
                return Err(anyhow::Error::new(CatalogConflictError(
                    "v9 catalog conflict: matching logical anchor has differing physical digest or metadata"
                        .to_string(),
                )));
            }

            return Ok(V9CommitReconciliation::AlreadyCommitted);
        }
    }

    Ok(V9CommitReconciliation::NotPresent)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CatalogReplay {
    pub(crate) records: Vec<PitrCatalogRecord>,
    pub(crate) sequence: u64,
    pub(crate) retained_offset: usize,
    pub(crate) prefix_digest: [u8; 32],
}

pub(crate) fn encode_catalog(records: &[PitrCatalogRecord]) -> Result<Vec<u8>> {
    encode_catalog_with_limits(records, PitrCatalogLimits::default())
}

pub(crate) fn encode_catalog_with_limits(
    records: &[PitrCatalogRecord],
    limits: PitrCatalogLimits,
) -> Result<Vec<u8>> {
    let limits = limits.validate()?;
    ensure!(
        records.len() <= limits.max_records,
        "catalog record limit exceeded"
    );
    validate_replay(records, limits.max_decoded_state_bytes)?;
    for record in records {
        validate_record(record)?;
        if let PitrCatalogRecord::RetentionSnapshot(snapshot) = record {
            ensure!(
                snapshot.chain_starts.len() <= limits.max_snapshot_items,
                "snapshot chain-start limit exceeded"
            );
            ensure!(
                snapshot.segments.len() <= limits.max_snapshot_items,
                "snapshot segment limit exceeded"
            );
            ensure!(
                snapshot.breaks.len() <= limits.max_snapshot_items,
                "snapshot break limit exceeded"
            );
            ensure!(
                snapshot.v9_chain_starts.len() <= limits.max_snapshot_items,
                "snapshot v9 chain-start limit exceeded"
            );
            ensure!(
                snapshot.v9_segments.len() <= limits.max_snapshot_items,
                "snapshot v9 segment limit exceeded"
            );
            ensure!(
                snapshot.v9_breaks.len() <= limits.max_snapshot_items,
                "snapshot v9 break limit exceeded"
            );
        }
    }
    let mut output = Vec::new();
    let base_sequence = match records.first() {
        Some(PitrCatalogRecord::RetentionSnapshot(snapshot)) => snapshot
            .replaced_prefix_high_water
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("catalog sequence exhausted"))?,
        _ => 1,
    };
    ensure!(
        base_sequence < u64::MAX,
        "replacement catalog cannot resume after snapshot"
    );

    for (index, record) in records.iter().enumerate() {
        let sequence = base_sequence
            .checked_add(
                u64::try_from(index).map_err(|_| anyhow::anyhow!("catalog sequence exhausted"))?,
            )
            .ok_or_else(|| anyhow::anyhow!("catalog sequence exhausted"))?;
        ensure!(sequence < u64::MAX, "catalog sequence space exhausted");
        ensure!(
            !matches!(record, PitrCatalogRecord::RetentionSnapshot(_)) || index == 0,
            "retention snapshot must be the replacement catalog's first record"
        );
        let frame = encode_frame(sequence, record, limits.max_frame_bytes)?;
        ensure!(
            output.len() <= limits.max_catalog_bytes.saturating_sub(frame.len()),
            "catalog byte limit exceeded"
        );
        output.extend_from_slice(&frame);
    }

    Ok(output)
}

pub(crate) fn replay_catalog(input: &[u8]) -> Result<CatalogReplay> {
    replay_catalog_with_limits(input, PitrCatalogLimits::default())
}

pub(crate) fn replay_catalog_with_limits(
    input: &[u8],
    limits: PitrCatalogLimits,
) -> Result<CatalogReplay> {
    let limits = limits.validate()?;
    ensure!(
        input.len() <= limits.max_catalog_bytes,
        "catalog byte limit exceeded"
    );
    let mut records = Vec::new();
    let mut validator = ReplayValidator::default();
    let mut retained_owned_bytes = 0_usize;
    let mut offset = 0;
    let mut expected_sequence = 1_u64;
    while offset < input.len() {
        let remaining = input.len() - offset;
        if remaining < FRAME_HEADER_BYTES {
            break;
        }
        ensure!(
            input[offset..offset + 4] == MAGIC,
            "invalid PITR catalog magic"
        );
        let version = u16::from_be_bytes(input[offset + 4..offset + 6].try_into().unwrap());
        ensure!(
            matches!(version, VERSION_V1 | VERSION_V2 | VERSION_V3),
            "unsupported PITR catalog version"
        );
        let payload_len = usize::try_from(u32::from_be_bytes(
            input[offset + 6..offset + 10].try_into().unwrap(),
        ))
        .map_err(|_| anyhow::anyhow!("catalog frame length overflow"))?;
        ensure!(
            payload_len
                <= limits
                    .max_frame_bytes
                    .saturating_sub(FRAME_HEADER_BYTES + FRAME_TRAILER_BYTES),
            "catalog frame exceeds limit"
        );
        let sequence = u64::from_be_bytes(input[offset + 10..offset + 18].try_into().unwrap());
        let header_crc = u32::from_be_bytes(input[offset + 18..offset + 22].try_into().unwrap());
        ensure!(
            crc32fast::hash(&input[offset + 4..offset + 18]) == header_crc,
            "PITR catalog frame header checksum mismatch"
        );
        let frame_len = FRAME_HEADER_BYTES
            .checked_add(payload_len)
            .and_then(|length| length.checked_add(FRAME_TRAILER_BYTES))
            .ok_or_else(|| anyhow::anyhow!("catalog frame length overflow"))?;
        if remaining < frame_len {
            break;
        }
        if offset != 0 {
            ensure!(
                sequence == expected_sequence,
                "catalog sequence is not contiguous"
            );
        }
        let payload_start = offset + FRAME_HEADER_BYTES;
        let payload_end = payload_start + payload_len;
        let payload = &input[payload_start..payload_end];
        let stored_crc =
            u32::from_be_bytes(input[payload_end..payload_end + 4].try_into().unwrap());
        ensure!(
            crc32fast::hash(&input[offset + 4..payload_end]) == stored_crc,
            "PITR catalog frame checksum mismatch"
        );
        let record = decode_record(
            payload,
            version,
            limits.max_snapshot_items,
            limits.max_decoded_state_bytes,
        )?;
        validate_record(&record)?;
        if offset == 0 {
            match &record {
                PitrCatalogRecord::RetentionSnapshot(snapshot) => {
                    let expected = snapshot
                        .replaced_prefix_high_water
                        .checked_add(1)
                        .ok_or_else(|| anyhow::anyhow!("catalog sequence exhausted"))?;
                    ensure!(
                        expected < u64::MAX,
                        "replacement catalog cannot resume after snapshot"
                    );
                    ensure!(sequence == expected, "retention snapshot sequence mismatch");
                    expected_sequence = expected;
                }
                _ => ensure!(sequence == 1, "first catalog record sequence must be one"),
            }
        } else {
            ensure!(
                !matches!(record, PitrCatalogRecord::RetentionSnapshot(_)),
                "retention snapshot must be the replacement catalog's first record"
            );
        }
        validator.apply(&record)?;
        retained_owned_bytes = retained_owned_bytes
            .checked_add(record_owned_bytes(&record))
            .ok_or_else(|| anyhow::anyhow!("catalog decoded-state size overflow"))?;
        let decoded_state_bytes =
            decoded_state_bytes(records.len() + 1, &validator, retained_owned_bytes)?;
        ensure!(
            decoded_state_bytes <= limits.max_decoded_state_bytes,
            "catalog decoded-state limit exceeded"
        );
        records.push(record);
        ensure!(
            records.len() <= limits.max_records,
            "catalog record limit exceeded"
        );
        offset += frame_len;
        expected_sequence = expected_sequence
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("catalog sequence exhausted"))?;
    }
    let mut digest = Sha256::new();
    digest.update(&input[..offset]);

    Ok(CatalogReplay {
        sequence: expected_sequence - 1,
        records,
        retained_offset: offset,
        prefix_digest: digest.finalize().into(),
    })
}

fn record_requires_v3(record: &PitrCatalogRecord) -> bool {
    match record {
        PitrCatalogRecord::CommitSegmentV9 { .. } | PitrCatalogRecord::CoverageBreakV9(_) => true,
        PitrCatalogRecord::RetentionSnapshot(snapshot) => snapshot.has_v9_entries(),
        PitrCatalogRecord::CommitSegment { .. } | PitrCatalogRecord::CoverageBreak(_) => false,
    }
}

fn record_requires_v2(record: &PitrCatalogRecord) -> bool {
    let metadata_requires_v2 = |metadata: &SegmentMetadata| {
        metadata.wal_format_version == crate::wal::format::WAL_FORMAT_VERSION_V8
            && metadata
                .immutable_boundary
                .as_deref()
                .is_some_and(|boundary| boundary.active.wal_header_flags != 0)
    };
    match record {
        PitrCatalogRecord::CommitSegment { metadata } => metadata_requires_v2(metadata),
        PitrCatalogRecord::CoverageBreak(_) => false,
        PitrCatalogRecord::RetentionSnapshot(snapshot) => {
            snapshot.segments.iter().any(metadata_requires_v2)
        }
        PitrCatalogRecord::CommitSegmentV9 { .. } | PitrCatalogRecord::CoverageBreakV9(_) => false,
    }
}

fn encode_frame(
    sequence: u64,
    record: &PitrCatalogRecord,
    max_frame_bytes: usize,
) -> Result<Vec<u8>> {
    let version = if record_requires_v3(record) {
        VERSION_V3
    } else if record_requires_v2(record) {
        VERSION_V2
    } else {
        VERSION_V1
    };
    let body = encode_record(record, version)?;
    let mut payload = Vec::with_capacity(1 + body.len() + RECORD_DIGEST_BYTES);
    payload.push(record_tag(record));
    payload.extend_from_slice(&body);
    let digest: [u8; 32] = Sha256::digest(&payload).into();
    payload.extend_from_slice(&digest);
    ensure!(
        payload.len() <= max_frame_bytes.saturating_sub(FRAME_HEADER_BYTES + FRAME_TRAILER_BYTES),
        "catalog frame exceeds limit"
    );
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| anyhow::anyhow!("catalog payload exceeds wire format"))?;
    let mut frame = Vec::with_capacity(FRAME_HEADER_BYTES + payload.len() + FRAME_TRAILER_BYTES);
    frame.extend_from_slice(&MAGIC);
    frame.extend_from_slice(&version.to_be_bytes());
    frame.extend_from_slice(&payload_len.to_be_bytes());
    frame.extend_from_slice(&sequence.to_be_bytes());
    let header_crc = crc32fast::hash(&frame[4..]);
    frame.extend_from_slice(&header_crc.to_be_bytes());
    frame.extend_from_slice(&payload);
    let crc = crc32fast::hash(&frame[4..]);
    frame.extend_from_slice(&crc.to_be_bytes());

    Ok(frame)
}

fn record_tag(record: &PitrCatalogRecord) -> u8 {
    match record {
        PitrCatalogRecord::CommitSegment { .. } => 1,
        PitrCatalogRecord::CoverageBreak(_) => 2,
        PitrCatalogRecord::RetentionSnapshot(_) => 3,
        PitrCatalogRecord::CommitSegmentV9 { .. } => 4,
        PitrCatalogRecord::CoverageBreakV9(_) => 5,
    }
}

fn encode_record(record: &PitrCatalogRecord, catalog_version: u16) -> Result<Vec<u8>> {
    let mut out = Vec::new();

    match record {
        PitrCatalogRecord::CommitSegment { metadata } => {
            encode_metadata(&mut out, metadata, catalog_version)?;
        }
        PitrCatalogRecord::CoverageBreak(break_record) => encode_break(&mut out, break_record)?,
        PitrCatalogRecord::RetentionSnapshot(snapshot) => {
            put_bytes(&mut out, &snapshot.repository_id);
            put_u64(&mut out, snapshot.replaced_prefix_high_water);
            put_bytes(&mut out, &snapshot.replaced_prefix_digest);
            put_u64(&mut out, snapshot.chain_starts.len() as u64);
            for start in &snapshot.chain_starts {
                put_bytes(&mut out, &start.timeline_id.0);
                put_bytes(&mut out, &start.archive_epoch_id.0);
                encode_chain_anchor(&mut out, &start.predecessor);
            }
            put_u64(&mut out, snapshot.segments.len() as u64);
            for metadata in &snapshot.segments {
                encode_metadata(&mut out, metadata, catalog_version)?;
            }
            put_u64(&mut out, snapshot.breaks.len() as u64);
            for break_record in &snapshot.breaks {
                encode_break(&mut out, break_record)?;
            }
            encode_optional_recorded_at(&mut out, snapshot.retention_cutoff);
            put_optional_u64(&mut out, snapshot.oldest_advertised_commit_ts);
            put_u64(&mut out, snapshot.backup_catalog_high_water);
            put_bytes(&mut out, &snapshot.backup_catalog_digest);
            if catalog_version == VERSION_V3 {
                put_u64(&mut out, snapshot.v9_chain_starts.len() as u64);
                for start in &snapshot.v9_chain_starts {
                    put_bytes(&mut out, &start.timeline_id.0);
                    put_bytes(&mut out, &start.archive_epoch_id.0);
                    out.push(start.lane_id);
                    encode_archive_chain_anchor(&mut out, &start.predecessor);
                }
                put_u64(&mut out, snapshot.v9_segments.len() as u64);
                for metadata in &snapshot.v9_segments {
                    encode_archive_segment_metadata(&mut out, metadata)?;
                }
                put_u64(&mut out, snapshot.v9_breaks.len() as u64);
                for break_record in &snapshot.v9_breaks {
                    encode_break_v9(&mut out, break_record)?;
                }
            } else {
                ensure!(
                    !snapshot.has_v9_entries(),
                    "v9 retention snapshot entries require catalog v3 frame"
                );
            }
        }
        PitrCatalogRecord::CommitSegmentV9 { metadata } => {
            ensure!(
                catalog_version == VERSION_V3,
                "v9 segment commit requires catalog v3 frame"
            );
            encode_archive_segment_metadata(&mut out, metadata)?;
        }
        PitrCatalogRecord::CoverageBreakV9(break_record) => {
            ensure!(
                catalog_version == VERSION_V3,
                "v9 coverage break requires catalog v3 frame"
            );
            encode_break_v9(&mut out, break_record)?;
        }
    }

    Ok(out)
}

fn decode_record(
    input: &[u8],
    catalog_version: u16,
    max_snapshot_items: usize,
    max_decoded_state_bytes: usize,
) -> Result<PitrCatalogRecord> {
    ensure!(
        input.len() > RECORD_DIGEST_BYTES,
        "catalog record is truncated"
    );
    let split = input.len() - RECORD_DIGEST_BYTES;
    let body = &input[..split];
    let expected: [u8; 32] = Sha256::digest(body).into();
    ensure!(input[split..] == expected, "catalog record digest mismatch");
    let mut cursor = Cursor::new(body);
    let tag = cursor.u8()?;
    let record_body = cursor.rest();
    let record = match tag {
        1 => PitrCatalogRecord::CommitSegment {
            metadata: decode_metadata(
                record_body,
                catalog_version,
                max_decoded_state_bytes.saturating_sub(std::mem::size_of::<PitrCatalogRecord>()),
            )?,
        },
        2 => PitrCatalogRecord::CoverageBreak(decode_break(record_body)?),
        3 => {
            let mut cursor = Cursor::new(record_body);
            let repository_id = cursor.fixed::<16>()?;
            let replaced_prefix_high_water = cursor.u64()?;
            let replaced_prefix_digest = cursor.fixed::<32>()?;
            let mut snapshot_allocation = 0_usize;
            let chain_count = cursor.usize()?;
            ensure!(
                chain_count <= max_snapshot_items,
                "snapshot chain-start limit exceeded"
            );
            snapshot_allocation = snapshot_allocation
                .checked_add(
                    chain_count
                        .checked_mul(std::mem::size_of::<RetainedChainStart>())
                        .and_then(|bytes| bytes.checked_mul(5))
                        .ok_or_else(|| anyhow::anyhow!("snapshot allocation overflow"))?,
                )
                .ok_or_else(|| anyhow::anyhow!("snapshot allocation overflow"))?;
            ensure!(
                snapshot_allocation <= max_decoded_state_bytes,
                "snapshot allocation exceeds decoded-state limit"
            );
            let mut chain_starts = Vec::with_capacity(chain_count);
            for _ in 0..chain_count {
                chain_starts.push(RetainedChainStart {
                    timeline_id: TimelineId(cursor.fixed()?),
                    archive_epoch_id: ArchiveEpochId(cursor.fixed()?),
                    predecessor: decode_chain_anchor(&mut cursor)?,
                });
            }
            let segment_count = cursor.usize()?;
            ensure!(
                segment_count <= max_snapshot_items,
                "snapshot segment limit exceeded"
            );
            snapshot_allocation = snapshot_allocation
                .checked_add(
                    segment_count
                        .checked_mul(std::mem::size_of::<SegmentMetadata>())
                        .ok_or_else(|| anyhow::anyhow!("snapshot allocation overflow"))?,
                )
                .ok_or_else(|| anyhow::anyhow!("snapshot allocation overflow"))?;
            ensure!(
                snapshot_allocation <= max_decoded_state_bytes,
                "snapshot allocation exceeds decoded-state limit"
            );
            let mut segments = Vec::with_capacity(segment_count);
            for _ in 0..segment_count {
                let (metadata, used) = decode_metadata_prefix(
                    cursor.rest(),
                    catalog_version,
                    max_decoded_state_bytes.saturating_sub(snapshot_allocation),
                )?;
                snapshot_allocation = snapshot_allocation
                    .checked_add(metadata.owned_bytes())
                    .ok_or_else(|| anyhow::anyhow!("snapshot allocation overflow"))?;
                cursor.advance(used)?;
                segments.push(metadata);
            }
            let break_count = cursor.usize()?;
            ensure!(
                break_count <= max_snapshot_items,
                "snapshot break limit exceeded"
            );
            snapshot_allocation = snapshot_allocation
                .checked_add(
                    break_count
                        .checked_mul(std::mem::size_of::<CoverageBreak>())
                        .ok_or_else(|| anyhow::anyhow!("snapshot allocation overflow"))?,
                )
                .ok_or_else(|| anyhow::anyhow!("snapshot allocation overflow"))?;
            ensure!(
                snapshot_allocation <= max_decoded_state_bytes,
                "snapshot allocation exceeds decoded-state limit"
            );
            let mut breaks = Vec::with_capacity(break_count);
            for _ in 0..break_count {
                let (break_record, used) = decode_break_prefix(cursor.rest())?;
                cursor.advance(used)?;
                breaks.push(break_record);
            }
            let retention_cutoff = decode_optional_recorded_at(&mut cursor)?;
            let oldest_advertised_commit_ts = cursor.optional_u64()?;
            let backup_catalog_high_water = cursor.u64()?;
            let backup_catalog_digest = cursor.fixed()?;
            let (v9_chain_starts, v9_segments, v9_breaks) = if catalog_version == VERSION_V3 {
                let v9_chain_count = cursor.usize()?;
                ensure!(
                    v9_chain_count <= max_snapshot_items,
                    "snapshot v9 chain-start limit exceeded"
                );
                snapshot_allocation = snapshot_allocation
                    .checked_add(
                        v9_chain_count
                            .checked_mul(std::mem::size_of::<RetainedChainStartV9>())
                            .and_then(|bytes| bytes.checked_mul(5))
                            .ok_or_else(|| anyhow::anyhow!("snapshot allocation overflow"))?,
                    )
                    .ok_or_else(|| anyhow::anyhow!("snapshot allocation overflow"))?;
                ensure!(
                    snapshot_allocation <= max_decoded_state_bytes,
                    "snapshot allocation exceeds decoded-state limit"
                );
                let mut v9_chain_starts = Vec::with_capacity(v9_chain_count);
                for _ in 0..v9_chain_count {
                    v9_chain_starts.push(RetainedChainStartV9 {
                        timeline_id: TimelineId(cursor.fixed()?),
                        archive_epoch_id: ArchiveEpochId(cursor.fixed()?),
                        lane_id: cursor.u8()?,
                        predecessor: decode_archive_chain_anchor(&mut cursor)?,
                    });
                }
                let v9_segment_count = cursor.usize()?;
                ensure!(
                    v9_segment_count <= max_snapshot_items,
                    "snapshot v9 segment limit exceeded"
                );
                snapshot_allocation = snapshot_allocation
                    .checked_add(
                        v9_segment_count
                            .checked_mul(std::mem::size_of::<ArchiveSegmentMetadata>())
                            .ok_or_else(|| anyhow::anyhow!("snapshot allocation overflow"))?,
                    )
                    .ok_or_else(|| anyhow::anyhow!("snapshot allocation overflow"))?;
                ensure!(
                    snapshot_allocation <= max_decoded_state_bytes,
                    "snapshot allocation exceeds decoded-state limit"
                );
                let mut v9_segments = Vec::with_capacity(v9_segment_count);
                for _ in 0..v9_segment_count {
                    let (metadata, used) = decode_archive_segment_metadata_prefix(cursor.rest())?;
                    cursor.advance(used)?;
                    v9_segments.push(metadata);
                }
                let v9_break_count = cursor.usize()?;
                ensure!(
                    v9_break_count <= max_snapshot_items,
                    "snapshot v9 break limit exceeded"
                );
                snapshot_allocation = snapshot_allocation
                    .checked_add(
                        v9_break_count
                            .checked_mul(std::mem::size_of::<CoverageBreakV9>())
                            .ok_or_else(|| anyhow::anyhow!("snapshot allocation overflow"))?,
                    )
                    .ok_or_else(|| anyhow::anyhow!("snapshot allocation overflow"))?;
                ensure!(
                    snapshot_allocation <= max_decoded_state_bytes,
                    "snapshot allocation exceeds decoded-state limit"
                );
                let mut v9_breaks = Vec::with_capacity(v9_break_count);
                for _ in 0..v9_break_count {
                    let (break_record, used) = decode_break_v9_prefix(cursor.rest())?;
                    cursor.advance(used)?;
                    v9_breaks.push(break_record);
                }
                (v9_chain_starts, v9_segments, v9_breaks)
            } else {
                (Vec::new(), Vec::new(), Vec::new())
            };
            cursor.finish()?;
            PitrCatalogRecord::RetentionSnapshot(RetentionSnapshot {
                repository_id,
                replaced_prefix_high_water,
                replaced_prefix_digest,
                chain_starts,
                segments,
                breaks,
                retention_cutoff,
                oldest_advertised_commit_ts,
                backup_catalog_high_water,
                backup_catalog_digest,
                v9_chain_starts,
                v9_segments,
                v9_breaks,
            })
        }
        4 => {
            ensure!(
                catalog_version == VERSION_V3,
                "v9 segment commit requires catalog v3 frame"
            );
            ensure!(
                std::mem::size_of::<ArchiveSegmentMetadata>()
                    <= max_decoded_state_bytes
                        .saturating_sub(std::mem::size_of::<PitrCatalogRecord>()),
                "catalog v9 metadata allocation exceeds decoded-state limit"
            );
            PitrCatalogRecord::CommitSegmentV9 {
                metadata: Box::new(decode_archive_segment_metadata(record_body)?),
            }
        }
        5 => {
            ensure!(
                catalog_version == VERSION_V3,
                "v9 coverage break requires catalog v3 frame"
            );
            PitrCatalogRecord::CoverageBreakV9(decode_break_v9(record_body)?)
        }
        _ => bail!("unknown PITR catalog record tag"),
    };

    Ok(record)
}

fn validate_record(record: &PitrCatalogRecord) -> Result<()> {
    match record {
        PitrCatalogRecord::CommitSegment { metadata } => metadata.validate(),
        PitrCatalogRecord::CoverageBreak(break_record) => validate_break(break_record),
        PitrCatalogRecord::CommitSegmentV9 { metadata } => metadata.validate(),
        PitrCatalogRecord::CoverageBreakV9(break_record) => validate_break_v9(break_record),
        PitrCatalogRecord::RetentionSnapshot(snapshot) => {
            ensure!(
                (snapshot.replaced_prefix_high_water == 0)
                    == (snapshot.replaced_prefix_digest == [0; 32]),
                "snapshot replaced-prefix binding is incomplete"
            );
            ensure!(
                (snapshot.backup_catalog_high_water == 0)
                    == (snapshot.backup_catalog_digest == [0; 32]),
                "snapshot backup binding is incomplete"
            );
            ensure!(
                snapshot.chain_starts.windows(2).all(|pair| compare_chain(
                    pair[0].timeline_id,
                    pair[0].archive_epoch_id,
                    pair[1].timeline_id,
                    pair[1].archive_epoch_id,
                ) == Ordering::Less),
                "snapshot chain starts are not canonically ordered"
            );
            ensure!(
                snapshot
                    .chain_starts
                    .iter()
                    .all(|start| matches!(start.predecessor, ChainAnchor::Segment(_))),
                "snapshot chain starts must name an external segment"
            );
            ensure!(
                snapshot
                    .segments
                    .windows(2)
                    .all(|pair| compare_segment_key(&pair[0].key, &pair[1].key) == Ordering::Less),
                "snapshot segments are not ordered"
            );
            ensure!(
                snapshot.breaks.windows(2).all(|pair| compare_chain(
                    pair[0].timeline_id,
                    pair[0].archive_epoch_id,
                    pair[1].timeline_id,
                    pair[1].archive_epoch_id
                ) == Ordering::Less),
                "snapshot coverage breaks are not canonically ordered"
            );
            ensure!(
                snapshot.v9_chain_starts.windows(2).all(|pair| {
                    compare_chain(
                        pair[0].timeline_id,
                        pair[0].archive_epoch_id,
                        pair[1].timeline_id,
                        pair[1].archive_epoch_id,
                    )
                    .then_with(|| pair[0].lane_id.cmp(&pair[1].lane_id))
                        == Ordering::Less
                }),
                "snapshot v9 chain starts are not canonically ordered"
            );
            ensure!(
                snapshot.v9_chain_starts.iter().all(|start| {
                    !matches!(start.predecessor, ArchiveChainAnchor::Genesis { .. })
                }),
                "snapshot v9 chain starts must name an external segment"
            );
            ensure!(
                snapshot
                    .v9_segments
                    .windows(2)
                    .all(|pair| compare_segment_key(&pair[0].key, &pair[1].key) == Ordering::Less),
                "snapshot v9 segments are not ordered"
            );
            ensure!(
                snapshot.v9_breaks.windows(2).all(|pair| {
                    compare_chain(
                        pair[0].timeline_id,
                        pair[0].archive_epoch_id,
                        pair[1].timeline_id,
                        pair[1].archive_epoch_id,
                    )
                    .then_with(|| pair[0].lane_id.cmp(&pair[1].lane_id))
                        == Ordering::Less
                }),
                "snapshot v9 coverage breaks are not canonically ordered"
            );
            for metadata in &snapshot.segments {
                metadata.validate()?;
            }
            for break_record in &snapshot.breaks {
                validate_break(break_record)?;
            }
            for metadata in &snapshot.v9_segments {
                metadata.validate()?;
            }
            for break_record in &snapshot.v9_breaks {
                validate_break_v9(break_record)?;
            }
            Ok(())
        }
    }
}

fn compare_chain(
    left_timeline: TimelineId,
    left_epoch: ArchiveEpochId,
    right_timeline: TimelineId,
    right_epoch: ArchiveEpochId,
) -> Ordering {
    left_timeline
        .0
        .cmp(&right_timeline.0)
        .then_with(|| left_epoch.0.cmp(&right_epoch.0))
}

fn compare_segment_key(left: &SegmentKey, right: &SegmentKey) -> Ordering {
    compare_chain(
        left.timeline_id,
        left.archive_epoch_id,
        right.timeline_id,
        right.archive_epoch_id,
    )
    .then_with(|| left.segment_id.cmp(&right.segment_id))
}

fn validate_break(break_record: &CoverageBreak) -> Result<()> {
    // A break with no uncovered commit is only valid before the epoch has
    // committed anything, so it must not carry a timestamp either way.
    if let Some(first_uncovered) = break_record.first_uncovered_commit_ts {
        ensure!(
            first_uncovered != 0,
            "coverage break names a zero uncovered commit"
        );
    }

    Ok(())
}

fn validate_break_v9(break_record: &CoverageBreakV9) -> Result<()> {
    if let Some(first_uncovered) = break_record.first_uncovered_commit_ts {
        ensure!(
            first_uncovered != 0,
            "v9 coverage break names a zero uncovered commit"
        );
    }

    Ok(())
}

fn validate_replay(records: &[PitrCatalogRecord], max_decoded_state_bytes: usize) -> Result<()> {
    let mut validator = ReplayValidator::default();
    let mut retained_owned_bytes = 0_usize;

    for (index, record) in records.iter().enumerate() {
        validator.apply(record)?;
        retained_owned_bytes = retained_owned_bytes
            .checked_add(record_owned_bytes(record))
            .ok_or_else(|| anyhow::anyhow!("catalog decoded-state size overflow"))?;
        ensure!(
            decoded_state_bytes(index + 1, &validator, retained_owned_bytes)?
                <= max_decoded_state_bytes,
            "catalog decoded-state limit exceeded"
        );
    }

    Ok(())
}

fn decoded_state_bytes(
    record_count: usize,
    validator: &ReplayValidator,
    retained_owned_bytes: usize,
) -> Result<usize> {
    const HASH_ENTRY_OVERHEAD_FACTOR: usize = 4;
    let record_bytes = record_count
        .checked_mul(std::mem::size_of::<PitrCatalogRecord>())
        .ok_or_else(|| anyhow::anyhow!("catalog decoded-state size overflow"))?;
    let segment_bytes = validator
        .seen_segments
        .len()
        .checked_mul(std::mem::size_of::<SegmentKey>())
        .and_then(|bytes| bytes.checked_mul(HASH_ENTRY_OVERHEAD_FACTOR))
        .ok_or_else(|| anyhow::anyhow!("catalog decoded-state size overflow"))?;
    let broken_bytes = validator
        .broken
        .len()
        .checked_mul(std::mem::size_of::<(TimelineId, ArchiveEpochId)>())
        .and_then(|bytes| bytes.checked_mul(HASH_ENTRY_OVERHEAD_FACTOR))
        .ok_or_else(|| anyhow::anyhow!("catalog decoded-state size overflow"))?;
    let chain_bytes = validator
        .chain_heads
        .len()
        .checked_mul(std::mem::size_of::<(
            (TimelineId, ArchiveEpochId, u8),
            (ArchiveChainAnchor, Option<u64>),
        )>())
        .and_then(|bytes| bytes.checked_mul(HASH_ENTRY_OVERHEAD_FACTOR))
        .ok_or_else(|| anyhow::anyhow!("catalog decoded-state size overflow"))?;
    let chain_start_bytes = validator
        .chain_starts
        .len()
        .checked_mul(std::mem::size_of::<(
            (TimelineId, ArchiveEpochId, u8),
            ArchiveChainAnchor,
        )>())
        .and_then(|bytes| bytes.checked_mul(HASH_ENTRY_OVERHEAD_FACTOR))
        .ok_or_else(|| anyhow::anyhow!("catalog decoded-state size overflow"))?;
    let epoch_lane_count_bytes = validator
        .epoch_lane_counts
        .len()
        .checked_mul(std::mem::size_of::<((TimelineId, ArchiveEpochId), u8)>())
        .and_then(|bytes| bytes.checked_mul(HASH_ENTRY_OVERHEAD_FACTOR))
        .ok_or_else(|| anyhow::anyhow!("catalog decoded-state size overflow"))?;

    record_bytes
        .checked_add(retained_owned_bytes)
        .and_then(|bytes| bytes.checked_add(segment_bytes))
        .and_then(|bytes| bytes.checked_add(broken_bytes))
        .and_then(|bytes| bytes.checked_add(chain_bytes))
        .and_then(|bytes| bytes.checked_add(chain_start_bytes))
        .and_then(|bytes| bytes.checked_add(epoch_lane_count_bytes))
        .ok_or_else(|| anyhow::anyhow!("catalog decoded-state size overflow"))
}

fn record_owned_bytes(record: &PitrCatalogRecord) -> usize {
    match record {
        PitrCatalogRecord::CommitSegment { metadata } => metadata.owned_bytes(),
        PitrCatalogRecord::CommitSegmentV9 { .. } => std::mem::size_of::<ArchiveSegmentMetadata>(),
        PitrCatalogRecord::CoverageBreak(_) | PitrCatalogRecord::CoverageBreakV9(_) => 0,
        PitrCatalogRecord::RetentionSnapshot(snapshot) => snapshot
            .chain_starts
            .len()
            .saturating_mul(std::mem::size_of::<RetainedChainStart>())
            .saturating_mul(5)
            .saturating_add(
                snapshot
                    .segments
                    .len()
                    .saturating_mul(std::mem::size_of::<SegmentMetadata>()),
            )
            .saturating_add(
                snapshot
                    .breaks
                    .len()
                    .saturating_mul(std::mem::size_of::<CoverageBreak>()),
            )
            .saturating_add(snapshot.segments.iter().fold(0_usize, |bytes, metadata| {
                bytes.saturating_add(metadata.owned_bytes())
            }))
            .saturating_add(
                snapshot
                    .v9_chain_starts
                    .len()
                    .saturating_mul(std::mem::size_of::<RetainedChainStartV9>())
                    .saturating_mul(5),
            )
            .saturating_add(
                snapshot
                    .v9_segments
                    .len()
                    .saturating_mul(std::mem::size_of::<ArchiveSegmentMetadata>()),
            )
            .saturating_add(
                snapshot
                    .v9_breaks
                    .len()
                    .saturating_mul(std::mem::size_of::<CoverageBreakV9>()),
            ),
    }
}

#[derive(Default)]
struct ReplayValidator {
    repository_id: Option<[u8; 16]>,
    seen_segments: HashSet<SegmentKey>,
    broken: HashSet<(TimelineId, ArchiveEpochId)>,
    epoch_lane_counts: HashMap<(TimelineId, ArchiveEpochId), u8>,
    chain_starts: HashMap<(TimelineId, ArchiveEpochId, u8), ArchiveChainAnchor>,
    chain_heads: HashMap<(TimelineId, ArchiveEpochId, u8), (ArchiveChainAnchor, Option<u64>)>,
}

impl ReplayValidator {
    fn validate_epoch_lane_count(
        &mut self,
        epoch: (TimelineId, ArchiveEpochId),
        lane_count: u8,
    ) -> Result<()> {
        if let Some(&expected) = self.epoch_lane_counts.get(&epoch) {
            ensure!(
                expected == lane_count,
                "catalog epoch mixes incompatible WAL lane counts"
            );
        } else {
            self.epoch_lane_counts.insert(epoch, lane_count);
        }

        Ok(())
    }

    fn validate_break_v9_lane(
        &self,
        epoch: (TimelineId, ArchiveEpochId),
        lane_id: u8,
        has_retained_chain_start: bool,
    ) -> Result<()> {
        ensure!(
            lane_id < u8::MAX,
            "v9 coverage break lane_id 255 is impossible"
        );
        if let Some(&lane_count) = self.epoch_lane_counts.get(&epoch) {
            let effective_lanes = if lane_count == 0 { 1 } else { lane_count };
            ensure!(
                lane_id < effective_lanes,
                "v9 coverage break lane_id out of bounds for epoch"
            );
        } else if !has_retained_chain_start {
            ensure!(lane_id == 0, "v9 genesis coverage break requires lane_id 0");
        }

        Ok(())
    }

    fn apply(&mut self, record: &PitrCatalogRecord) -> Result<()> {
        match record {
            PitrCatalogRecord::CommitSegment { metadata } => {
                self.validate_repository(metadata.key.repository_id)?;
                let epoch = (metadata.key.timeline_id, metadata.key.archive_epoch_id);
                ensure!(
                    !self.broken.contains(&epoch),
                    "segment committed after coverage break"
                );
                self.validate_epoch_lane_count(epoch, metadata.lane_count())?;
                let chain = (
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.lane_id(),
                );
                if let Some((previous, previous_last)) = self.chain_heads.get(&chain) {
                    ensure!(
                        !matches!(previous, ArchiveChainAnchor::LogicalSegmentV9(_)),
                        "legacy segment cannot follow a v9 logical segment"
                    );
                    ensure!(
                        ArchiveChainAnchor::from(metadata.predecessor) == *previous,
                        "segment predecessor chain mismatch"
                    );
                    if let (Some(previous_last), Some(first)) =
                        (*previous_last, metadata.first_commit_ts)
                    {
                        ensure!(
                            first > previous_last,
                            "segment commit timestamps overlap or regress"
                        );
                    }
                } else {
                    ensure!(
                        metadata.predecessor
                            == ChainAnchor::Genesis {
                                archive_epoch_id: metadata.key.archive_epoch_id
                            },
                        "first segment must use epoch genesis"
                    );
                }
                ensure!(
                    self.seen_segments.insert(metadata.key),
                    "segment identity was already committed"
                );
                let last_commit = metadata
                    .last_commit_ts
                    .or_else(|| self.chain_heads.get(&chain).and_then(|(_, last)| *last));
                self.chain_heads.insert(
                    chain,
                    (
                        ArchiveChainAnchor::LegacySegment(metadata.anchor),
                        last_commit,
                    ),
                );
            }
            PitrCatalogRecord::CommitSegmentV9 { metadata } => {
                self.validate_repository(metadata.key.repository_id)?;
                let epoch = (metadata.key.timeline_id, metadata.key.archive_epoch_id);
                ensure!(
                    !self.broken.contains(&epoch),
                    "v9 segment committed after coverage break"
                );
                self.validate_epoch_lane_count(epoch, metadata.lane_count)?;
                let chain = (
                    metadata.key.timeline_id,
                    metadata.key.archive_epoch_id,
                    metadata.lane_id,
                );
                if let Some((previous, previous_last)) = self.chain_heads.get(&chain) {
                    ensure!(
                        metadata.predecessor == *previous,
                        "v9 segment predecessor chain mismatch"
                    );
                    if let (Some(previous_last), Some(first)) =
                        (*previous_last, metadata.first_commit_ts)
                    {
                        ensure!(
                            first > previous_last,
                            "v9 segment commit timestamps overlap or regress"
                        );
                    }
                } else {
                    ensure!(
                        metadata.predecessor
                            == ArchiveChainAnchor::Genesis {
                                archive_epoch_id: metadata.key.archive_epoch_id
                            },
                        "first v9 segment must use epoch genesis"
                    );
                }
                ensure!(
                    self.seen_segments.insert(metadata.key),
                    "v9 segment identity was already committed"
                );
                let last_commit = metadata
                    .last_commit_ts
                    .or_else(|| self.chain_heads.get(&chain).and_then(|(_, last)| *last));
                self.chain_heads.insert(
                    chain,
                    (
                        ArchiveChainAnchor::LogicalSegmentV9(metadata.anchor),
                        last_commit,
                    ),
                );
            }
            PitrCatalogRecord::CoverageBreak(break_record) => {
                self.validate_repository(break_record.repository_id)?;
                let epoch = (break_record.timeline_id, break_record.archive_epoch_id);
                ensure!(
                    self.broken.insert(epoch),
                    "coverage break was already recorded"
                );
                let chain = (
                    break_record.timeline_id,
                    break_record.archive_epoch_id,
                    0_u8,
                );
                if let Some((previous, previous_last)) = self.chain_heads.get(&chain) {
                    ensure!(
                        ArchiveChainAnchor::from(break_record.after) == *previous,
                        "coverage break predecessor mismatch"
                    );
                    if let (Some(previous_last), Some(first)) =
                        (*previous_last, break_record.first_uncovered_commit_ts)
                    {
                        ensure!(first > previous_last, "coverage break timestamp regressed");
                    }
                } else {
                    ensure!(
                        break_record.after
                            == ChainAnchor::Genesis {
                                archive_epoch_id: break_record.archive_epoch_id
                            },
                        "coverage break has no matching predecessor"
                    );
                }
            }
            PitrCatalogRecord::CoverageBreakV9(break_record) => {
                self.validate_repository(break_record.repository_id)?;
                let epoch = (break_record.timeline_id, break_record.archive_epoch_id);
                self.validate_break_v9_lane(epoch, break_record.lane_id, false)?;
                ensure!(
                    self.broken.insert(epoch),
                    "v9 coverage break was already recorded"
                );
                let chain = (
                    break_record.timeline_id,
                    break_record.archive_epoch_id,
                    break_record.lane_id,
                );
                if let Some((previous, previous_last)) = self.chain_heads.get(&chain) {
                    ensure!(
                        break_record.after == *previous,
                        "v9 coverage break predecessor mismatch"
                    );
                    if let (Some(previous_last), Some(first)) =
                        (*previous_last, break_record.first_uncovered_commit_ts)
                    {
                        ensure!(
                            first > previous_last,
                            "v9 coverage break timestamp regressed"
                        );
                    }
                } else {
                    ensure!(
                        break_record.after
                            == ArchiveChainAnchor::Genesis {
                                archive_epoch_id: break_record.archive_epoch_id
                            },
                        "v9 coverage break has no matching predecessor"
                    );
                }
            }
            PitrCatalogRecord::RetentionSnapshot(snapshot) => {
                self.validate_repository(snapshot.repository_id)?;
                self.seen_segments.clear();
                self.epoch_lane_counts.clear();
                self.chain_starts.clear();
                self.chain_heads.clear();
                self.broken.clear();
                for start in &snapshot.chain_starts {
                    let chain = (start.timeline_id, start.archive_epoch_id, 0_u8);
                    ensure!(
                        self.chain_starts
                            .insert(chain, ArchiveChainAnchor::from(start.predecessor))
                            .is_none(),
                        "duplicate snapshot chain start"
                    );
                }
                for start in &snapshot.v9_chain_starts {
                    ensure!(
                        start.lane_id < u8::MAX,
                        "v9 retained chain start lane_id 255 is impossible"
                    );
                    let chain = (start.timeline_id, start.archive_epoch_id, start.lane_id);
                    ensure!(
                        self.chain_starts.insert(chain, start.predecessor).is_none(),
                        "duplicate snapshot v9 chain start"
                    );
                }
                for metadata in &snapshot.segments {
                    self.validate_repository(metadata.key.repository_id)?;
                    let epoch = (metadata.key.timeline_id, metadata.key.archive_epoch_id);
                    self.validate_epoch_lane_count(epoch, metadata.lane_count())?;
                    let chain = (
                        metadata.key.timeline_id,
                        metadata.key.archive_epoch_id,
                        metadata.lane_id(),
                    );
                    if let Some((previous, previous_last)) = self.chain_heads.get(&chain) {
                        ensure!(
                            !matches!(previous, ArchiveChainAnchor::LogicalSegmentV9(_)),
                            "snapshot legacy segment cannot follow a v9 logical segment"
                        );
                        ensure!(
                            ArchiveChainAnchor::from(metadata.predecessor) == *previous,
                            "snapshot segment predecessor mismatch"
                        );
                        if let (Some(previous_last), Some(first)) =
                            (*previous_last, metadata.first_commit_ts)
                        {
                            ensure!(
                                first > previous_last,
                                "snapshot segment timestamps overlap or regress"
                            );
                        }
                    } else {
                        let expected = if let Some(expected) = self.chain_starts.remove(&chain) {
                            expected
                        } else {
                            ArchiveChainAnchor::Genesis {
                                archive_epoch_id: metadata.key.archive_epoch_id,
                            }
                        };
                        ensure!(
                            ArchiveChainAnchor::from(metadata.predecessor) == expected,
                            "snapshot segment has no matching retained chain start"
                        );
                    }
                    ensure!(
                        self.seen_segments.insert(metadata.key),
                        "snapshot segment identity was already committed"
                    );
                    let last_commit = metadata
                        .last_commit_ts
                        .or_else(|| self.chain_heads.get(&chain).and_then(|(_, last)| *last));
                    self.chain_heads.insert(
                        chain,
                        (
                            ArchiveChainAnchor::LegacySegment(metadata.anchor),
                            last_commit,
                        ),
                    );
                }
                for metadata in &snapshot.v9_segments {
                    self.validate_repository(metadata.key.repository_id)?;
                    let epoch = (metadata.key.timeline_id, metadata.key.archive_epoch_id);
                    self.validate_epoch_lane_count(epoch, metadata.lane_count)?;
                    let chain = (
                        metadata.key.timeline_id,
                        metadata.key.archive_epoch_id,
                        metadata.lane_id,
                    );
                    if let Some((previous, previous_last)) = self.chain_heads.get(&chain) {
                        ensure!(
                            metadata.predecessor == *previous,
                            "snapshot v9 segment predecessor mismatch"
                        );
                        if let (Some(previous_last), Some(first)) =
                            (*previous_last, metadata.first_commit_ts)
                        {
                            ensure!(
                                first > previous_last,
                                "snapshot v9 segment timestamps overlap or regress"
                            );
                        }
                    } else {
                        let expected = if let Some(expected) = self.chain_starts.remove(&chain) {
                            expected
                        } else {
                            ArchiveChainAnchor::Genesis {
                                archive_epoch_id: metadata.key.archive_epoch_id,
                            }
                        };
                        ensure!(
                            metadata.predecessor == expected,
                            "snapshot v9 segment has no matching retained chain start"
                        );
                    }
                    ensure!(
                        self.seen_segments.insert(metadata.key),
                        "snapshot v9 segment identity was already committed"
                    );
                    let last_commit = metadata
                        .last_commit_ts
                        .or_else(|| self.chain_heads.get(&chain).and_then(|(_, last)| *last));
                    self.chain_heads.insert(
                        chain,
                        (
                            ArchiveChainAnchor::LogicalSegmentV9(metadata.anchor),
                            last_commit,
                        ),
                    );
                }
                for break_record in &snapshot.breaks {
                    self.validate_repository(break_record.repository_id)?;
                    let epoch = (break_record.timeline_id, break_record.archive_epoch_id);
                    ensure!(
                        self.broken.insert(epoch),
                        "duplicate snapshot coverage break"
                    );
                    let chain = (
                        break_record.timeline_id,
                        break_record.archive_epoch_id,
                        0_u8,
                    );
                    if let Some((previous, previous_last)) = self.chain_heads.get(&chain) {
                        ensure!(
                            ArchiveChainAnchor::from(break_record.after) == *previous,
                            "snapshot coverage break predecessor mismatch"
                        );
                        if let (Some(previous_last), Some(first)) =
                            (*previous_last, break_record.first_uncovered_commit_ts)
                        {
                            ensure!(
                                first > previous_last,
                                "snapshot coverage break timestamp regressed"
                            );
                        }
                    } else {
                        let expected = if let Some(expected) = self.chain_starts.remove(&chain) {
                            expected
                        } else {
                            ArchiveChainAnchor::Genesis {
                                archive_epoch_id: break_record.archive_epoch_id,
                            }
                        };
                        ensure!(
                            ArchiveChainAnchor::from(break_record.after) == expected,
                            "snapshot coverage break has no retained predecessor"
                        );
                    }
                }
                for break_record in &snapshot.v9_breaks {
                    self.validate_repository(break_record.repository_id)?;
                    let epoch = (break_record.timeline_id, break_record.archive_epoch_id);
                    ensure!(
                        self.broken.insert(epoch),
                        "duplicate snapshot v9 coverage break"
                    );
                    let chain = (
                        break_record.timeline_id,
                        break_record.archive_epoch_id,
                        break_record.lane_id,
                    );
                    if let Some((previous, previous_last)) = self.chain_heads.get(&chain) {
                        self.validate_break_v9_lane(epoch, break_record.lane_id, false)?;
                        ensure!(
                            break_record.after == *previous,
                            "snapshot v9 coverage break predecessor mismatch"
                        );
                        if let (Some(previous_last), Some(first)) =
                            (*previous_last, break_record.first_uncovered_commit_ts)
                        {
                            ensure!(
                                first > previous_last,
                                "snapshot v9 coverage break timestamp regressed"
                            );
                        }
                    } else {
                        let retained = self.chain_starts.remove(&chain);
                        self.validate_break_v9_lane(
                            epoch,
                            break_record.lane_id,
                            retained.is_some(),
                        )?;
                        let expected = retained.unwrap_or(ArchiveChainAnchor::Genesis {
                            archive_epoch_id: break_record.archive_epoch_id,
                        });
                        ensure!(
                            break_record.after == expected,
                            "snapshot v9 coverage break has no retained predecessor"
                        );
                    }
                }
                ensure!(
                    self.chain_starts.is_empty(),
                    "snapshot contains an unused chain start"
                );
            }
        }

        Ok(())
    }

    fn validate_repository(&mut self, repository_id: [u8; 16]) -> Result<()> {
        if let Some(expected) = self.repository_id {
            ensure!(
                expected == repository_id,
                "catalog repository identity changed"
            );
        } else {
            self.repository_id = Some(repository_id);
        }

        Ok(())
    }
}

fn encode_metadata(
    out: &mut Vec<u8>,
    metadata: &SegmentMetadata,
    catalog_version: u16,
) -> Result<()> {
    metadata.validate()?;
    put_bytes(out, &metadata.key.repository_id);
    put_bytes(out, &metadata.key.timeline_id.0);
    put_bytes(out, &metadata.key.archive_epoch_id.0);
    put_u64(out, metadata.key.segment_id.0);
    put_u16(out, metadata.wal_format_version);
    put_u16(out, metadata.seal_format_version);
    encode_anchor(out, &metadata.anchor);
    encode_chain_anchor(out, &metadata.predecessor);
    put_optional_u64(out, metadata.first_commit_ts);
    put_optional_u64(out, metadata.last_commit_ts);
    put_u64(out, metadata.batch_count);
    put_u64(out, metadata.logical_bytes);
    put_u64(out, metadata.wal_bytes);
    put_bytes(out, &metadata.wal_digest);
    put_bytes(out, &metadata.seal_digest);
    put_bytes(out, &metadata.source_identity);
    if let Some(boundary) = metadata.immutable_boundary.as_deref() {
        let include_v8_header_flags = catalog_version >= VERSION_V2
            && boundary.active.wal_format == crate::pitr::manifest::PitrWalFormat::V8;
        encode_immutable_boundary(out, *boundary, include_v8_header_flags)?;
    }

    Ok(())
}

fn decode_metadata(
    input: &[u8],
    catalog_version: u16,
    max_owned_bytes: usize,
) -> Result<SegmentMetadata> {
    let (metadata, used) = decode_metadata_prefix(input, catalog_version, max_owned_bytes)?;
    ensure!(used == input.len(), "trailing bytes in segment metadata");

    Ok(metadata)
}

fn decode_metadata_prefix(
    input: &[u8],
    catalog_version: u16,
    max_owned_bytes: usize,
) -> Result<(SegmentMetadata, usize)> {
    let mut cursor = Cursor::new(input);
    let key = SegmentKey {
        repository_id: cursor.fixed()?,
        timeline_id: TimelineId(cursor.fixed()?),
        archive_epoch_id: ArchiveEpochId(cursor.fixed()?),
        segment_id: SegmentId(cursor.u64()?),
    };
    let wal_format_version = cursor.u16()?;
    let seal_format_version = cursor.u16()?;
    let anchor = decode_anchor(&mut cursor)?;
    let predecessor = decode_chain_anchor(&mut cursor)?;
    let first_commit_ts = cursor.optional_u64()?;
    let last_commit_ts = cursor.optional_u64()?;
    let batch_count = cursor.u64()?;
    let logical_bytes = cursor.u64()?;
    let wal_bytes = cursor.u64()?;
    let wal_digest = cursor.fixed()?;
    let seal_digest = cursor.fixed()?;
    let source_identity = cursor.fixed()?;
    let immutable_boundary = match seal_format_version {
        1 => None,
        2 if wal_format_version == crate::wal::format::WAL_FORMAT_VERSION_V7 => {
            ensure!(
                std::mem::size_of::<ImmutableBoundary>() <= max_owned_bytes,
                "catalog metadata allocation exceeds decoded-state limit"
            );
            Some(Box::new(decode_immutable_boundary(
                &mut cursor,
                crate::pitr::manifest::PitrWalFormat::V7,
                false,
            )?))
        }
        3 if wal_format_version == crate::wal::format::WAL_FORMAT_VERSION_V8 => {
            ensure!(
                std::mem::size_of::<ImmutableBoundary>() <= max_owned_bytes,
                "catalog metadata allocation exceeds decoded-state limit"
            );
            Some(Box::new(decode_immutable_boundary(
                &mut cursor,
                crate::pitr::manifest::PitrWalFormat::V8,
                catalog_version >= VERSION_V2,
            )?))
        }
        _ => bail!("unsupported PITR WAL/seal descriptor"),
    };
    let metadata = SegmentMetadata {
        key,
        wal_format_version,
        seal_format_version,
        immutable_boundary,
        anchor,
        predecessor,
        first_commit_ts,
        last_commit_ts,
        batch_count,
        logical_bytes,
        wal_bytes,
        wal_digest,
        seal_digest,
        source_identity,
    };
    metadata.validate()?;

    Ok((metadata, cursor.position()))
}

fn encode_immutable_boundary(
    out: &mut Vec<u8>,
    boundary: ImmutableBoundary,
    include_v8_header_flags: bool,
) -> Result<()> {
    let active = boundary.active;
    put_bytes(out, &active.timeline_id);
    put_bytes(out, &active.archive_epoch_id);
    put_u64(out, active.segment_id);
    put_bytes(out, &active.incarnation);
    put_u64(out, active.ticket_end);
    put_u64(out, active.durable_end);
    put_u64(out, active.last_commit_ts);
    put_bytes(out, &active.prefix_digest);
    put_u64(out, boundary.sealed_end);
    put_bytes(out, &boundary.terminal_frontier_digest);
    put_bytes(out, &boundary.wal_digest);
    if include_v8_header_flags {
        put_u16(out, active.wal_header_flags);
        if active.wal_header_flags & crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE != 0 {
            out.push(active.lane_id);
            out.push(active.lane_count);
        }
    } else {
        ensure!(
            active.wal_header_flags == 0,
            "v8 header flags require catalog v2 frame"
        );
        ensure!(
            active.lane_id == 0 && active.lane_count == 0,
            "v8 lane identity requires catalog v2 frame"
        );
    }

    Ok(())
}

fn decode_immutable_boundary(
    cursor: &mut Cursor<'_>,
    wal_format: crate::pitr::manifest::PitrWalFormat,
    include_v8_header_flags: bool,
) -> Result<ImmutableBoundary> {
    let timeline_id = cursor.fixed()?;
    let archive_epoch_id = cursor.fixed()?;
    let segment_id = cursor.u64()?;
    let incarnation = cursor.fixed()?;
    let ticket_end = cursor.u64()?;
    let durable_end = cursor.u64()?;
    let last_commit_ts = cursor.u64()?;
    let prefix_digest = cursor.fixed()?;
    let sealed_end = cursor.u64()?;
    let terminal_frontier_digest = cursor.fixed()?;
    let wal_digest = cursor.fixed()?;
    let (wal_header_flags, lane_id, lane_count) = if include_v8_header_flags {
        let flags = cursor.u16()?;
        if flags & crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE != 0 {
            let [lid, lcnt] = cursor.fixed::<2>()?;
            (flags, lid, lcnt)
        } else {
            (flags, 0, 0)
        }
    } else {
        (0, 0, 0)
    };
    let active = crate::pitr::manifest::ActiveBoundary {
        timeline_id,
        archive_epoch_id,
        segment_id,
        incarnation,
        wal_format,
        ticket_end,
        durable_end,
        last_commit_ts,
        prefix_digest,
        wal_header_flags,
        lane_id,
        lane_count,
    };
    let boundary = ImmutableBoundary {
        active,
        sealed_end,
        terminal_frontier_digest,
        wal_digest,
    };
    boundary.validate()?;

    Ok(boundary)
}

fn encode_break(out: &mut Vec<u8>, break_record: &CoverageBreak) -> Result<()> {
    put_bytes(out, &break_record.repository_id);
    put_bytes(out, &break_record.timeline_id.0);
    put_bytes(out, &break_record.archive_epoch_id.0);
    encode_chain_anchor(out, &break_record.after);
    put_optional_u64(out, break_record.first_uncovered_commit_ts);
    out.push(match break_record.reason {
        CoverageBreakReason::SourceLoss => 1,
        CoverageBreakReason::PublicationUnknown => 2,
        CoverageBreakReason::RepositoryUnavailable => 3,
    });

    Ok(())
}

fn decode_break(input: &[u8]) -> Result<CoverageBreak> {
    let (break_record, used) = decode_break_prefix(input)?;
    ensure!(used == input.len(), "trailing bytes in coverage break");

    Ok(break_record)
}

fn decode_break_prefix(input: &[u8]) -> Result<(CoverageBreak, usize)> {
    let mut cursor = Cursor::new(input);
    let break_record = CoverageBreak {
        repository_id: cursor.fixed()?,
        timeline_id: TimelineId(cursor.fixed()?),
        archive_epoch_id: ArchiveEpochId(cursor.fixed()?),
        after: decode_chain_anchor(&mut cursor)?,
        first_uncovered_commit_ts: cursor.optional_u64()?,
        reason: match cursor.u8()? {
            1 => CoverageBreakReason::SourceLoss,
            2 => CoverageBreakReason::PublicationUnknown,
            3 => CoverageBreakReason::RepositoryUnavailable,
            _ => bail!("unknown coverage break reason"),
        },
    };

    Ok((break_record, cursor.position()))
}

fn encode_anchor(out: &mut Vec<u8>, anchor: &SegmentAnchor) {
    put_u64(out, anchor.segment_id.0);
    put_bytes(out, &anchor.wal_digest);
    put_bytes(out, &anchor.seal_digest);
}

fn decode_anchor(cursor: &mut Cursor<'_>) -> Result<SegmentAnchor> {
    Ok(SegmentAnchor {
        segment_id: SegmentId(cursor.u64()?),
        wal_digest: cursor.fixed()?,
        seal_digest: cursor.fixed()?,
    })
}

fn encode_anchor_v9(out: &mut Vec<u8>, anchor: &SegmentAnchorV9) {
    put_u64(out, anchor.segment_id.0);
    put_bytes(out, &anchor.logical_anchor_digest);
}

fn decode_anchor_v9(cursor: &mut Cursor<'_>) -> Result<SegmentAnchorV9> {
    Ok(SegmentAnchorV9 {
        segment_id: SegmentId(cursor.u64()?),
        logical_anchor_digest: cursor.fixed()?,
    })
}

fn encode_archive_chain_anchor(out: &mut Vec<u8>, anchor: &ArchiveChainAnchor) {
    match anchor {
        ArchiveChainAnchor::Genesis { archive_epoch_id } => {
            out.push(0);
            put_bytes(out, &archive_epoch_id.0);
        }
        ArchiveChainAnchor::LegacySegment(anchor) => {
            out.push(1);
            encode_anchor(out, anchor);
        }
        ArchiveChainAnchor::LogicalSegmentV9(anchor) => {
            out.push(2);
            encode_anchor_v9(out, anchor);
        }
    }
}

fn decode_archive_chain_anchor(cursor: &mut Cursor<'_>) -> Result<ArchiveChainAnchor> {
    match cursor.u8()? {
        0 => Ok(ArchiveChainAnchor::Genesis {
            archive_epoch_id: ArchiveEpochId(cursor.fixed()?),
        }),
        1 => Ok(ArchiveChainAnchor::LegacySegment(decode_anchor(cursor)?)),
        2 => Ok(ArchiveChainAnchor::LogicalSegmentV9(decode_anchor_v9(
            cursor,
        )?)),
        _ => bail!("unknown archive chain anchor tag"),
    }
}

fn encode_logical_segment_anchor(out: &mut Vec<u8>, anchor: &LogicalSegmentAnchor) {
    put_u64(out, anchor.segment_id);
    put_bytes(out, &anchor.incarnation);
    put_u64(out, anchor.ticket_end);
    put_u64(out, anchor.durable_end);
    put_u64(out, anchor.last_commit_ts);
    put_bytes(out, &anchor.prefix_digest);
    put_bytes(out, &anchor.terminal_frontier_digest);
}

fn decode_logical_segment_anchor(cursor: &mut Cursor<'_>) -> Result<LogicalSegmentAnchor> {
    Ok(LogicalSegmentAnchor {
        segment_id: cursor.u64()?,
        incarnation: cursor.fixed()?,
        ticket_end: cursor.u64()?,
        durable_end: cursor.u64()?,
        last_commit_ts: cursor.u64()?,
        prefix_digest: cursor.fixed()?,
        terminal_frontier_digest: cursor.fixed()?,
    })
}

fn encode_archive_segment_metadata(
    out: &mut Vec<u8>,
    metadata: &ArchiveSegmentMetadata,
) -> Result<()> {
    metadata.validate()?;
    put_bytes(out, &metadata.key.repository_id);
    put_bytes(out, &metadata.key.timeline_id.0);
    put_bytes(out, &metadata.key.archive_epoch_id.0);
    put_u64(out, metadata.key.segment_id.0);
    put_u16(out, metadata.wal_header_flags);
    out.push(metadata.lane_id);
    out.push(metadata.lane_count);
    encode_logical_segment_anchor(out, &metadata.logical_anchor);
    encode_anchor_v9(out, &metadata.anchor);
    encode_archive_chain_anchor(out, &metadata.predecessor);
    put_bytes(out, &metadata.wal_digest);
    put_bytes(out, &metadata.index_digest);
    put_u64(out, metadata.wal_bytes);
    put_u64(out, metadata.batch_count);
    put_u64(out, metadata.logical_bytes);
    put_optional_u64(out, metadata.first_commit_ts);
    put_optional_u64(out, metadata.last_commit_ts);
    put_bytes(out, &metadata.source_identity);

    Ok(())
}

fn decode_archive_segment_metadata(input: &[u8]) -> Result<ArchiveSegmentMetadata> {
    let (metadata, used) = decode_archive_segment_metadata_prefix(input)?;
    ensure!(used == input.len(), "trailing bytes in v9 segment metadata");

    Ok(metadata)
}

fn decode_archive_segment_metadata_prefix(input: &[u8]) -> Result<(ArchiveSegmentMetadata, usize)> {
    let mut cursor = Cursor::new(input);
    let key = SegmentKey {
        repository_id: cursor.fixed()?,
        timeline_id: TimelineId(cursor.fixed()?),
        archive_epoch_id: ArchiveEpochId(cursor.fixed()?),
        segment_id: SegmentId(cursor.u64()?),
    };
    let wal_header_flags = cursor.u16()?;
    let lane_id = cursor.u8()?;
    let lane_count = cursor.u8()?;
    let logical_anchor = decode_logical_segment_anchor(&mut cursor)?;
    let anchor = decode_anchor_v9(&mut cursor)?;
    let predecessor = decode_archive_chain_anchor(&mut cursor)?;
    let wal_digest = cursor.fixed()?;
    let index_digest = cursor.fixed()?;
    let wal_bytes = cursor.u64()?;
    let batch_count = cursor.u64()?;
    let logical_bytes = cursor.u64()?;
    let first_commit_ts = cursor.optional_u64()?;
    let last_commit_ts = cursor.optional_u64()?;
    let source_identity = cursor.fixed()?;
    let metadata = ArchiveSegmentMetadata {
        key,
        wal_header_flags,
        lane_id,
        lane_count,
        logical_anchor,
        anchor,
        predecessor,
        wal_digest,
        index_digest,
        wal_bytes,
        batch_count,
        logical_bytes,
        first_commit_ts,
        last_commit_ts,
        source_identity,
    };
    metadata.validate()?;

    Ok((metadata, cursor.position()))
}

fn encode_break_v9(out: &mut Vec<u8>, break_record: &CoverageBreakV9) -> Result<()> {
    put_bytes(out, &break_record.repository_id);
    put_bytes(out, &break_record.timeline_id.0);
    put_bytes(out, &break_record.archive_epoch_id.0);
    out.push(break_record.lane_id);
    encode_archive_chain_anchor(out, &break_record.after);
    put_optional_u64(out, break_record.first_uncovered_commit_ts);
    out.push(match break_record.reason {
        CoverageBreakReason::SourceLoss => 1,
        CoverageBreakReason::PublicationUnknown => 2,
        CoverageBreakReason::RepositoryUnavailable => 3,
    });

    Ok(())
}

fn decode_break_v9(input: &[u8]) -> Result<CoverageBreakV9> {
    let (break_record, used) = decode_break_v9_prefix(input)?;
    ensure!(used == input.len(), "trailing bytes in v9 coverage break");

    Ok(break_record)
}

fn decode_break_v9_prefix(input: &[u8]) -> Result<(CoverageBreakV9, usize)> {
    let mut cursor = Cursor::new(input);
    let break_record = CoverageBreakV9 {
        repository_id: cursor.fixed()?,
        timeline_id: TimelineId(cursor.fixed()?),
        archive_epoch_id: ArchiveEpochId(cursor.fixed()?),
        lane_id: cursor.u8()?,
        after: decode_archive_chain_anchor(&mut cursor)?,
        first_uncovered_commit_ts: cursor.optional_u64()?,
        reason: match cursor.u8()? {
            1 => CoverageBreakReason::SourceLoss,
            2 => CoverageBreakReason::PublicationUnknown,
            3 => CoverageBreakReason::RepositoryUnavailable,
            _ => bail!("unknown v9 coverage break reason"),
        },
    };

    Ok((break_record, cursor.position()))
}

fn encode_chain_anchor(out: &mut Vec<u8>, anchor: &ChainAnchor) {
    match anchor {
        ChainAnchor::Genesis { archive_epoch_id } => {
            out.push(0);
            put_bytes(out, &archive_epoch_id.0);
        }
        ChainAnchor::Segment(anchor) => {
            out.push(1);
            encode_anchor(out, anchor);
        }
    }
}

fn decode_chain_anchor(cursor: &mut Cursor<'_>) -> Result<ChainAnchor> {
    match cursor.u8()? {
        0 => Ok(ChainAnchor::Genesis {
            archive_epoch_id: ArchiveEpochId(cursor.fixed()?),
        }),
        1 => Ok(ChainAnchor::Segment(decode_anchor(cursor)?)),
        _ => bail!("unknown chain anchor tag"),
    }
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(bytes);
}
fn put_u16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_be_bytes());
}
fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
}
fn encode_optional_recorded_at(out: &mut Vec<u8>, value: Option<RecordedAt>) {
    match value {
        Some(value) => {
            out.push(1);
            out.extend_from_slice(&value.secs.to_be_bytes());
            out.extend_from_slice(&value.nanos.to_be_bytes());
        }
        None => out.push(0),
    }
}

fn decode_optional_recorded_at(cursor: &mut Cursor<'_>) -> Result<Option<RecordedAt>> {
    match cursor.u8()? {
        0 => Ok(None),
        1 => {
            let secs = i64::from_be_bytes(cursor.fixed()?);
            let nanos = u32::from_be_bytes(cursor.fixed()?);
            ensure!(nanos < 1_000_000_000, "recorded_at nanos out of range");

            Ok(Some(RecordedAt { secs, nanos }))
        }
        _ => bail!("invalid optional recorded_at"),
    }
}
fn put_optional_u64(out: &mut Vec<u8>, value: Option<u64>) {
    match value {
        Some(value) => {
            out.push(1);
            put_u64(out, value);
        }
        None => out.push(0),
    }
}

struct Cursor<'a> {
    input: &'a [u8],
    position: usize,
}
impl<'a> Cursor<'a> {
    fn new(input: &'a [u8]) -> Self {
        Self { input, position: 0 }
    }

    fn position(&self) -> usize {
        self.position
    }

    fn rest(&self) -> &'a [u8] {
        &self.input[self.position..]
    }

    fn advance(&mut self, count: usize) -> Result<()> {
        ensure!(count <= self.rest().len(), "truncated catalog record");
        self.position += count;

        Ok(())
    }

    fn bytes(&mut self, count: usize) -> Result<&'a [u8]> {
        let bytes = self
            .rest()
            .get(..count)
            .ok_or_else(|| anyhow::anyhow!("truncated catalog record"))?;
        self.position += count;

        Ok(bytes)
    }

    fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.bytes(N)?.try_into().unwrap())
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.bytes(1)?[0])
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.fixed()?))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.fixed()?))
    }

    fn usize(&mut self) -> Result<usize> {
        usize::try_from(self.u64()?).map_err(|_| anyhow::anyhow!("catalog count overflows usize"))
    }

    fn optional_u64(&mut self) -> Result<Option<u64>> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.u64()?)),
            _ => bail!("invalid optional catalog value"),
        }
    }

    fn finish(&self) -> Result<()> {
        ensure!(
            self.position == self.input.len(),
            "trailing bytes in catalog record"
        );

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metadata(segment_id: u64, predecessor: ChainAnchor) -> SegmentMetadata {
        let wal_digest = [segment_id as u8; 32];
        let seal_digest = [segment_id as u8 + 1; 32];

        SegmentMetadata {
            key: SegmentKey {
                repository_id: [7; 16],
                timeline_id: TimelineId([8; 16]),
                archive_epoch_id: ArchiveEpochId([9; 16]),
                segment_id: SegmentId(segment_id),
            },
            wal_format_version: crate::pitr::WAL_V5_VERSION,
            seal_format_version: 1,
            immutable_boundary: None,
            anchor: SegmentAnchor {
                segment_id: SegmentId(segment_id),
                wal_digest,
                seal_digest,
            },
            predecessor,
            first_commit_ts: Some(segment_id * 10),
            last_commit_ts: Some(segment_id * 10 + 9),
            batch_count: 1,
            logical_bytes: 100,
            wal_bytes: 120,
            wal_digest,
            seal_digest,
            source_identity: [segment_id as u8 + 2; 32],
        }
    }

    fn v7_metadata(segment_id: u64, predecessor: ChainAnchor) -> SegmentMetadata {
        let wal_digest = [segment_id as u8 + 20; 32];
        let seal_digest = [segment_id as u8 + 30; 32];
        let key = SegmentKey {
            repository_id: [7; 16],
            timeline_id: TimelineId([8; 16]),
            archive_epoch_id: ArchiveEpochId([9; 16]),
            segment_id: SegmentId(segment_id),
        };
        let boundary = ImmutableBoundary {
            active: crate::pitr::manifest::ActiveBoundary {
                timeline_id: key.timeline_id.0,
                archive_epoch_id: key.archive_epoch_id.0,
                segment_id,
                incarnation: [11; 16],
                wal_format: crate::pitr::manifest::PitrWalFormat::V7,
                ticket_end: 1,
                durable_end: 3 * 4096,
                last_commit_ts: segment_id * 10,
                prefix_digest: [12; 32],
                wal_header_flags: 0,
                lane_id: 0,
                lane_count: 0,
            },
            sealed_end: 4 * 4096,
            terminal_frontier_digest: [13; 32],
            wal_digest,
        };

        SegmentMetadata {
            key,
            wal_format_version: crate::wal::format::WAL_FORMAT_VERSION_V7,
            seal_format_version: 2,
            immutable_boundary: Some(Box::new(boundary)),
            anchor: SegmentAnchor {
                segment_id: key.segment_id,
                wal_digest,
                seal_digest,
            },
            predecessor,
            first_commit_ts: Some(segment_id * 10),
            last_commit_ts: Some(segment_id * 10),
            batch_count: 1,
            logical_bytes: 100,
            wal_bytes: boundary.sealed_end,
            wal_digest,
            seal_digest,
            source_identity: [segment_id as u8 + 40; 32],
        }
    }

    fn v8_metadata(segment_id: u64, predecessor: ChainAnchor) -> SegmentMetadata {
        let wal_digest = [segment_id as u8 + 50; 32];
        let seal_digest = [segment_id as u8 + 60; 32];
        let key = SegmentKey {
            repository_id: [7; 16],
            timeline_id: TimelineId([8; 16]),
            archive_epoch_id: ArchiveEpochId([9; 16]),
            segment_id: SegmentId(segment_id),
        };
        let boundary = ImmutableBoundary {
            active: crate::pitr::manifest::ActiveBoundary {
                timeline_id: key.timeline_id.0,
                archive_epoch_id: key.archive_epoch_id.0,
                segment_id,
                incarnation: [15; 16],
                wal_format: crate::pitr::manifest::PitrWalFormat::V8,
                ticket_end: 1,
                durable_end: 3 * 4096,
                last_commit_ts: segment_id * 10,
                prefix_digest: [16; 32],
                wal_header_flags: 0,
                lane_id: 0,
                lane_count: 0,
            },
            sealed_end: 4 * 4096,
            terminal_frontier_digest: [17; 32],
            wal_digest,
        };

        SegmentMetadata {
            key,
            wal_format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
            seal_format_version: 3,
            immutable_boundary: Some(Box::new(boundary)),
            anchor: SegmentAnchor {
                segment_id: key.segment_id,
                wal_digest,
                seal_digest,
            },
            predecessor,
            first_commit_ts: Some(segment_id * 10),
            last_commit_ts: Some(segment_id * 10),
            batch_count: 1,
            logical_bytes: 64,
            wal_bytes: boundary.sealed_end,
            wal_digest,
            seal_digest,
            source_identity: [segment_id as u8 + 70; 32],
        }
    }

    fn empty_v7_metadata(segment_id: u64, predecessor: ChainAnchor) -> SegmentMetadata {
        use crate::wal::v7::codec::{
            WAL_V7_HEADER_LEN, WalV7Header, encode_generation_zero_frontier,
        };

        let mut metadata = v7_metadata(segment_id, predecessor);
        let header = WalV7Header {
            timeline_id: metadata.key.timeline_id,
            archive_epoch_id: metadata.key.archive_epoch_id,
            segment_id: metadata.key.segment_id,
            predecessor,
            incarnation: metadata
                .immutable_boundary
                .as_ref()
                .unwrap()
                .active
                .incarnation,
        };
        let header_digest = header.digest().unwrap();
        let mut wal = header.encode().unwrap().to_vec();
        wal.extend_from_slice(&encode_generation_zero_frontier(header_digest).unwrap());
        let active = crate::pitr::manifest::ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V7,
            ticket_end: 0,
            durable_end: WAL_V7_HEADER_LEN as u64,
            last_commit_ts: 0,
            prefix_digest: header_digest,
            wal_header_flags: 0,
            lane_id: 0,
            lane_count: 0,
        };
        let (seal, seal_bytes) =
            crate::pitr::seal::build_v7_seal(&wal, active, predecessor).unwrap();
        metadata.first_commit_ts = None;
        metadata.last_commit_ts = None;
        metadata.batch_count = 0;
        metadata.logical_bytes = 0;
        metadata.wal_bytes = seal.boundary.sealed_end;
        metadata.wal_digest = seal.boundary.wal_digest;
        metadata.seal_digest = Sha256::digest(seal_bytes).into();
        metadata.anchor.wal_digest = metadata.wal_digest;
        metadata.anchor.seal_digest = metadata.seal_digest;
        metadata.immutable_boundary = Some(Box::new(seal.boundary));

        metadata
    }

    #[test]
    fn catalog_round_trips_and_replays_chain() {
        let first = metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        let second = metadata(2, ChainAnchor::Segment(first.anchor));
        let records = vec![
            PitrCatalogRecord::CommitSegment { metadata: first },
            PitrCatalogRecord::CommitSegment { metadata: second },
        ];
        let encoded = encode_catalog(&records).unwrap();
        let replay = replay_catalog(&encoded).unwrap();
        assert_eq!(replay.records, records);
        assert_eq!(replay.retained_offset, encoded.len());
        assert_eq!(replay.sequence, 2);
    }

    #[test]
    fn catalog_round_trips_v7_immutable_segment_boundary() {
        let first = metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        let v7 = v7_metadata(2, ChainAnchor::Segment(first.anchor));
        v7.validate().unwrap();
        let records = vec![
            PitrCatalogRecord::CommitSegment { metadata: first },
            PitrCatalogRecord::CommitSegment {
                metadata: v7.clone(),
            },
        ];

        let encoded = encode_catalog(&records).unwrap();
        let replay = replay_catalog(&encoded).unwrap();

        assert_eq!(replay.records, records);
        assert_eq!(replay.retained_offset, encoded.len());

        let snapshot_first = metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        let snapshot_v7 = v7_metadata(2, ChainAnchor::Segment(snapshot_first.anchor));
        let snapshot = RetentionSnapshot {
            repository_id: [7; 16],
            replaced_prefix_high_water: 0,
            replaced_prefix_digest: [0; 32],
            chain_starts: vec![],
            segments: vec![snapshot_first, snapshot_v7],
            breaks: vec![],
            retention_cutoff: None,
            oldest_advertised_commit_ts: None,
            backup_catalog_high_water: 0,
            backup_catalog_digest: [0; 32],
            v9_chain_starts: Vec::new(),
            v9_segments: Vec::new(),
            v9_breaks: Vec::new(),
        };
        let snapshot_record = PitrCatalogRecord::RetentionSnapshot(snapshot);
        let encoded_snapshot = encode_catalog(std::slice::from_ref(&snapshot_record)).unwrap();
        let replayed_snapshot = replay_catalog(&encoded_snapshot).unwrap();
        assert_eq!(
            replayed_snapshot.records,
            vec![snapshot_record],
            "snapshot metadata prefixes must consume the v7 descriptor"
        );
    }

    #[test]
    fn catalog_round_trips_v8_boundary_after_legacy_and_v7_segments() {
        let first = metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        let second = v7_metadata(2, ChainAnchor::Segment(first.anchor));
        let third = v8_metadata(3, ChainAnchor::Segment(second.anchor));
        let records = [
            PitrCatalogRecord::CommitSegment { metadata: first },
            PitrCatalogRecord::CommitSegment { metadata: second },
            PitrCatalogRecord::CommitSegment {
                metadata: third.clone(),
            },
        ];

        let encoded = encode_catalog(&records).unwrap();
        let replay = replay_catalog(&encoded).unwrap();
        assert_eq!(replay.records, records);
        assert_eq!(replay.retained_offset, encoded.len());
        assert_eq!(third.seal_format_version, 3);

        let mut mislabeled_v8 = third.clone();
        mislabeled_v8.seal_format_version = 2;
        assert!(mislabeled_v8.validate().is_err());

        let mut mislabeled_v7 = v7_metadata(4, ChainAnchor::Segment(third.anchor));
        mislabeled_v7.seal_format_version = 3;
        assert!(mislabeled_v7.validate().is_err());
    }

    #[test]
    fn v8_catalog_empty_prefix_is_bound_to_the_v8_header() {
        use crate::wal::v8::codec::WalV8Header;

        let mut metadata = v8_metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        let active = &mut metadata.immutable_boundary.as_mut().unwrap().active;
        active.ticket_end = 0;
        active.durable_end = 4096;
        active.last_commit_ts = 0;
        active.prefix_digest = WalV8Header {
            timeline_id: metadata.key.timeline_id,
            archive_epoch_id: metadata.key.archive_epoch_id,
            segment_id: metadata.key.segment_id,
            predecessor: metadata.predecessor,
            incarnation: active.incarnation,
            flags: 0,
            lane_id: 0,
            lane_count: 0,
        }
        .initial_prefix_digest()
        .unwrap();
        let boundary = metadata.immutable_boundary.as_mut().unwrap();
        boundary.sealed_end = 2 * 4096;
        metadata.first_commit_ts = None;
        metadata.last_commit_ts = None;
        metadata.batch_count = 0;
        metadata.logical_bytes = 0;
        metadata.wal_bytes = boundary.sealed_end;

        metadata.validate().unwrap();
        let encoded = encode_catalog(&[PitrCatalogRecord::CommitSegment {
            metadata: metadata.clone(),
        }])
        .unwrap();
        assert_eq!(
            replay_catalog(&encoded).unwrap().records,
            vec![PitrCatalogRecord::CommitSegment {
                metadata: metadata.clone()
            }]
        );

        metadata
            .immutable_boundary
            .as_mut()
            .unwrap()
            .active
            .prefix_digest[0] ^= 1;
        assert!(metadata.validate().is_err());
    }

    #[test]
    fn v7_catalog_descriptor_requires_a_matching_immutable_boundary() {
        let mut missing = v7_metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        missing.immutable_boundary = None;
        assert!(missing.validate().is_err());

        let mut mismatched = v7_metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        mismatched.immutable_boundary.as_mut().unwrap().wal_digest = [99; 32];
        assert!(mismatched.validate().is_err());
    }

    fn refresh_catalog_frame_checksums(frame: &mut [u8]) {
        let digest_end = frame.len() - FRAME_TRAILER_BYTES;
        let digest_start = digest_end - RECORD_DIGEST_BYTES;
        let digest: [u8; 32] = Sha256::digest(&frame[FRAME_HEADER_BYTES..digest_start]).into();
        frame[digest_start..digest_end].copy_from_slice(&digest);
        let crc = crc32fast::hash(&frame[4..digest_end]);
        frame[digest_end..].copy_from_slice(&crc.to_be_bytes());
    }

    fn assert_v7_descriptor_rejected(metadata: SegmentMetadata) {
        assert!(metadata.validate().is_err());
        assert!(
            encode_catalog(&[PitrCatalogRecord::CommitSegment {
                metadata: metadata.clone(),
            }])
            .is_err()
        );

        // Construct a checksum-valid catalog record independently of v7
        // validation, using the unchanged legacy encoding for its common fields.
        let mut legacy = metadata.clone();
        legacy.wal_format_version = crate::pitr::WAL_V5_VERSION;
        legacy.seal_format_version = 1;
        legacy.immutable_boundary = None;
        let mut wire_metadata = Vec::new();
        encode_metadata(&mut wire_metadata, &legacy, VERSION_V1).unwrap();
        let version_offset = 3 * 16 + 8;
        wire_metadata[version_offset..version_offset + 2]
            .copy_from_slice(&metadata.wal_format_version.to_be_bytes());
        wire_metadata[version_offset + 2..version_offset + 4]
            .copy_from_slice(&metadata.seal_format_version.to_be_bytes());
        encode_immutable_boundary(
            &mut wire_metadata,
            *metadata.immutable_boundary.unwrap(),
            false,
        )
        .unwrap();

        let baseline = if metadata.batch_count == 0 {
            empty_v7_metadata(1, metadata.predecessor)
        } else {
            v7_metadata(1, metadata.predecessor)
        };
        let mut frame =
            encode_catalog(&[PitrCatalogRecord::CommitSegment { metadata: baseline }]).unwrap();
        let digest_end = frame.len() - FRAME_TRAILER_BYTES;
        let digest_start = digest_end - RECORD_DIGEST_BYTES;
        let metadata_start = FRAME_HEADER_BYTES + 1;
        assert_eq!(wire_metadata.len(), digest_start - metadata_start);
        frame[metadata_start..digest_start].copy_from_slice(&wire_metadata);
        refresh_catalog_frame_checksums(&mut frame);
        assert!(replay_catalog(&frame).is_err());
    }

    #[test]
    fn v7_catalog_rejects_impossible_frozen_image_descriptors() {
        let valid = v7_metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        let mut terminal_gap = valid.clone();
        terminal_gap.immutable_boundary.as_mut().unwrap().sealed_end += 4096;
        terminal_gap.wal_bytes += 4096;
        assert_v7_descriptor_rejected(terminal_gap);

        let mut oversized = valid.clone();
        let boundary = oversized.immutable_boundary.as_mut().unwrap();
        boundary.active.durable_end = crate::wal::MAX_WAL_FILE_SIZE;
        boundary.sealed_end = crate::wal::MAX_WAL_FILE_SIZE + 4096;
        oversized.wal_bytes = boundary.sealed_end;
        assert_v7_descriptor_rejected(oversized);

        let mut too_many_tickets = valid.clone();
        too_many_tickets.batch_count = 2;
        too_many_tickets
            .immutable_boundary
            .as_mut()
            .unwrap()
            .active
            .ticket_end = 2;
        assert_v7_descriptor_rejected(too_many_tickets);

        let mut zero_first_commit = valid.clone();
        zero_first_commit.first_commit_ts = Some(0);
        assert_v7_descriptor_rejected(zero_first_commit);

        let mut empty_prefix_digest = valid.clone();
        empty_prefix_digest
            .immutable_boundary
            .as_mut()
            .unwrap()
            .active
            .prefix_digest = [0; 32];
        assert_v7_descriptor_rejected(empty_prefix_digest);

        let mut empty_terminal_digest = valid.clone();
        empty_terminal_digest
            .immutable_boundary
            .as_mut()
            .unwrap()
            .terminal_frontier_digest = [0; 32];
        assert_v7_descriptor_rejected(empty_terminal_digest);

        let mut empty_image_digest = valid;
        empty_image_digest
            .immutable_boundary
            .as_mut()
            .unwrap()
            .wal_digest = [0; 32];
        empty_image_digest.wal_digest = [0; 32];
        empty_image_digest.anchor.wal_digest = [0; 32];
        assert_v7_descriptor_rejected(empty_image_digest);
    }

    #[test]
    fn catalog_round_trips_empty_v7_segment() {
        let empty = empty_v7_metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        let records = [PitrCatalogRecord::CommitSegment { metadata: empty }];
        let encoded = encode_catalog(&records).unwrap();
        assert_eq!(replay_catalog(&encoded).unwrap().records, records);
    }

    #[test]
    fn v7_catalog_rejects_timestamp_ranges_that_cannot_match_its_batches() {
        let valid = v7_metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        let mut unequal_singleton = valid.clone();
        unequal_singleton.first_commit_ts = Some(9);
        assert_v7_descriptor_rejected(unequal_singleton);

        let mut multiple = valid.clone();
        multiple.batch_count = 2;
        let boundary = multiple.immutable_boundary.as_mut().unwrap();
        boundary.active.ticket_end = 2;
        boundary.active.durable_end = 4 * 4096;
        boundary.sealed_end = 5 * 4096;
        multiple.wal_bytes = boundary.sealed_end;
        assert_v7_descriptor_rejected(multiple.clone());

        multiple.first_commit_ts = Some(9);
        let mut crowded_range = multiple.clone();
        crowded_range.batch_count = 3;
        let boundary = crowded_range.immutable_boundary.as_mut().unwrap();
        boundary.active.ticket_end = 3;
        boundary.active.durable_end = 5 * 4096;
        boundary.sealed_end = 6 * 4096;
        crowded_range.wal_bytes = boundary.sealed_end;
        assert_v7_descriptor_rejected(crowded_range);

        // Gaps are valid, and timestamp capacity remains representable when the
        // final commit is u64::MAX.
        for (mut segment, first, last) in [
            (multiple.clone(), 1, 10),
            (multiple, u64::MAX - 1, u64::MAX),
            (valid, u64::MAX, u64::MAX),
        ] {
            segment.first_commit_ts = Some(first);
            segment.last_commit_ts = Some(last);
            segment
                .immutable_boundary
                .as_mut()
                .unwrap()
                .active
                .last_commit_ts = last;
            let records = [PitrCatalogRecord::CommitSegment { metadata: segment }];
            let encoded = encode_catalog(&records).unwrap();
            assert_eq!(replay_catalog(&encoded).unwrap().records, records);
        }
    }

    #[test]
    fn v7_catalog_rejects_an_empty_prefix_digest_that_does_not_bind_its_header() {
        let mut empty = empty_v7_metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        empty
            .immutable_boundary
            .as_mut()
            .unwrap()
            .active
            .prefix_digest[0] ^= 1;
        assert_v7_descriptor_rejected(empty);
    }

    #[test]
    fn v7_snapshot_rejects_empty_predecessor_digests_even_when_chain_start_matches() {
        let predecessor = SegmentAnchor {
            segment_id: SegmentId(1),
            wal_digest: [1; 32],
            seal_digest: [2; 32],
        };
        let segment = v7_metadata(2, ChainAnchor::Segment(predecessor));
        let snapshot = RetentionSnapshot {
            repository_id: segment.key.repository_id,
            replaced_prefix_high_water: 0,
            replaced_prefix_digest: [0; 32],
            chain_starts: vec![RetainedChainStart {
                timeline_id: segment.key.timeline_id,
                archive_epoch_id: segment.key.archive_epoch_id,
                predecessor: segment.predecessor,
            }],
            segments: vec![segment],
            breaks: vec![],
            retention_cutoff: None,
            oldest_advertised_commit_ts: None,
            backup_catalog_high_water: 0,
            backup_catalog_digest: [0; 32],
            v9_chain_starts: Vec::new(),
            v9_segments: Vec::new(),
            v9_breaks: Vec::new(),
        };
        let records = [PitrCatalogRecord::RetentionSnapshot(snapshot.clone())];
        let encoded = encode_catalog(&records).unwrap();
        assert_eq!(replay_catalog(&encoded).unwrap().records, records);

        // Locate both copies of the predecessor in the unchanged snapshot wire
        // layout. Mutate them together so chain equality still holds.
        let snapshot_offset = FRAME_HEADER_BYTES + 1;
        let mut cursor = Cursor::new(&encoded[snapshot_offset..]);
        cursor.advance(16 + 8 + 32).unwrap();
        assert_eq!(cursor.u64().unwrap(), 1);
        cursor.advance(16 + 16 + 1 + 8).unwrap();
        let chain_digest_offset = snapshot_offset + cursor.position();
        cursor.advance(2 * 32).unwrap();
        assert_eq!(cursor.u64().unwrap(), 1);
        cursor
            .advance(3 * 16 + 8 + 2 + 2 + 8 + 32 + 32 + 1 + 8)
            .unwrap();
        let segment_digest_offset = snapshot_offset + cursor.position();
        for offset in [chain_digest_offset, segment_digest_offset] {
            assert_eq!(&encoded[offset..offset + 32], &predecessor.wal_digest);
            assert_eq!(&encoded[offset + 32..offset + 64], &predecessor.seal_digest);
        }

        for digest_index in 0..2 {
            let mut invalid_predecessor = predecessor;
            if digest_index == 0 {
                invalid_predecessor.wal_digest = [0; 32];
            } else {
                invalid_predecessor.seal_digest = [0; 32];
            }
            let mut invalid = snapshot.clone();
            invalid.chain_starts[0].predecessor = ChainAnchor::Segment(invalid_predecessor);
            invalid.segments[0].predecessor = ChainAnchor::Segment(invalid_predecessor);
            assert!(invalid.segments[0].validate().is_err());
            assert!(
                encode_catalog(&[PitrCatalogRecord::RetentionSnapshot(invalid.clone())]).is_err()
            );

            let mut corrupt = encoded.clone();
            for offset in [chain_digest_offset, segment_digest_offset] {
                let start = offset + digest_index * 32;
                corrupt[start..start + 32].fill(0);
            }
            refresh_catalog_frame_checksums(&mut corrupt);
            let error = replay_catalog(&corrupt).unwrap_err().to_string();
            assert!(error.contains("v7 catalog predecessor digest is empty"));

            // Preserve the existing v5/v6 descriptor validation rules.
            invalid.segments[0].wal_format_version = crate::pitr::WAL_V5_VERSION;
            invalid.segments[0].seal_format_version = 1;
            invalid.segments[0].immutable_boundary = None;
            let legacy = [PitrCatalogRecord::RetentionSnapshot(invalid)];
            let legacy_encoded = encode_catalog(&legacy).unwrap();
            assert_eq!(replay_catalog(&legacy_encoded).unwrap().records, legacy);
        }
    }

    #[test]
    fn terminal_torn_frame_is_ignored_but_complete_corruption_fails() {
        let record = PitrCatalogRecord::CommitSegment {
            metadata: metadata(
                1,
                ChainAnchor::Genesis {
                    archive_epoch_id: ArchiveEpochId([9; 16]),
                },
            ),
        };
        let encoded = encode_catalog(&[record]).unwrap();
        let replay = replay_catalog(&encoded[..encoded.len() - 2]).unwrap();
        assert!(replay.records.is_empty());
        let mut corrupt = encoded.clone();
        let last = corrupt.len() - 1;
        corrupt[last] ^= 1;
        assert!(replay_catalog(&corrupt).is_err());
        let mut corrupt_length = encoded;
        corrupt_length[6] ^= 1;
        assert!(replay_catalog(&corrupt_length).is_err());
    }

    #[test]
    fn duplicate_and_post_break_segments_are_rejected() {
        let first = metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        let duplicate = PitrCatalogRecord::CommitSegment {
            metadata: first.clone(),
        };
        assert!(
            encode_catalog(&[
                PitrCatalogRecord::CommitSegment {
                    metadata: first.clone()
                },
                duplicate
            ])
            .is_err()
        );
        let break_record = PitrCatalogRecord::CoverageBreak(CoverageBreak {
            repository_id: [7; 16],
            timeline_id: TimelineId([8; 16]),
            archive_epoch_id: ArchiveEpochId([9; 16]),
            after: ChainAnchor::Segment(first.anchor),
            first_uncovered_commit_ts: Some(20),
            reason: CoverageBreakReason::SourceLoss,
        });
        let later = metadata(2, ChainAnchor::Segment(first.anchor));
        assert!(
            encode_catalog(&[
                PitrCatalogRecord::CommitSegment { metadata: first },
                break_record,
                PitrCatalogRecord::CommitSegment { metadata: later }
            ])
            .is_err()
        );
    }

    #[test]
    fn replay_rejects_timestamp_overlap() {
        let first = metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        let mut overlapping = metadata(2, ChainAnchor::Segment(first.anchor));
        overlapping.first_commit_ts = Some(19);
        assert!(
            encode_catalog(&[
                PitrCatalogRecord::CommitSegment {
                    metadata: first.clone()
                },
                PitrCatalogRecord::CommitSegment {
                    metadata: overlapping
                },
            ])
            .is_err()
        );
    }

    #[test]
    fn replay_preserves_high_water_across_empty_segments() {
        let first = metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        let mut empty = metadata(2, ChainAnchor::Segment(first.anchor));
        empty.first_commit_ts = None;
        empty.last_commit_ts = None;
        empty.batch_count = 0;
        let mut regressing = metadata(3, ChainAnchor::Segment(empty.anchor));
        regressing.first_commit_ts = Some(19);
        regressing.last_commit_ts = Some(25);
        assert!(
            encode_catalog(&[
                PitrCatalogRecord::CommitSegment {
                    metadata: first.clone()
                },
                PitrCatalogRecord::CommitSegment { metadata: empty },
                PitrCatalogRecord::CommitSegment {
                    metadata: regressing
                },
            ])
            .is_err()
        );
    }

    #[test]
    fn encoder_and_replay_enforce_the_same_decoded_state_limit() {
        let first = metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        let second = metadata(2, ChainAnchor::Segment(first.anchor));
        let records = [
            PitrCatalogRecord::CommitSegment { metadata: first },
            PitrCatalogRecord::CommitSegment { metadata: second },
        ];
        let encoded = encode_catalog(&records).unwrap();
        let limits = PitrCatalogLimits {
            max_decoded_state_bytes: 1,
            ..PitrCatalogLimits::default()
        };
        assert!(encode_catalog_with_limits(&records, limits).is_err());
        assert!(replay_catalog_with_limits(&encoded, limits).is_err());
    }

    #[test]
    fn v7_boundary_allocations_count_toward_catalog_and_snapshot_limits() {
        let segment = v7_metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        let snapshot = RetentionSnapshot {
            repository_id: segment.key.repository_id,
            replaced_prefix_high_water: 0,
            replaced_prefix_digest: [0; 32],
            chain_starts: vec![],
            segments: vec![segment.clone()],
            breaks: vec![],
            retention_cutoff: None,
            oldest_advertised_commit_ts: None,
            backup_catalog_high_water: 0,
            backup_catalog_digest: [0; 32],
            v9_chain_starts: Vec::new(),
            v9_segments: Vec::new(),
            v9_breaks: Vec::new(),
        };

        for (record, common_owned_bytes, decoder_base_bytes) in [
            (
                PitrCatalogRecord::CommitSegment { metadata: segment },
                0,
                std::mem::size_of::<PitrCatalogRecord>(),
            ),
            (
                PitrCatalogRecord::RetentionSnapshot(snapshot),
                std::mem::size_of::<SegmentMetadata>(),
                std::mem::size_of::<SegmentMetadata>(),
            ),
        ] {
            let boundary_bytes = std::mem::size_of::<ImmutableBoundary>();
            assert_eq!(
                record_owned_bytes(&record),
                common_owned_bytes + boundary_bytes
            );
            let mut validator = ReplayValidator::default();
            validator.apply(&record).unwrap();
            let common_state_bytes =
                decoded_state_bytes(1, &validator, common_owned_bytes).unwrap();
            let encoded = encode_catalog(std::slice::from_ref(&record)).unwrap();
            let tight_limits = PitrCatalogLimits {
                max_decoded_state_bytes: common_state_bytes,
                ..PitrCatalogLimits::default()
            };
            assert!(
                encode_catalog_with_limits(std::slice::from_ref(&record), tight_limits).is_err()
            );
            assert!(replay_catalog_with_limits(&encoded, tight_limits).is_err());
            let exact_limits = PitrCatalogLimits {
                max_decoded_state_bytes: common_state_bytes + boundary_bytes,
                ..PitrCatalogLimits::default()
            };
            assert_eq!(
                encode_catalog_with_limits(std::slice::from_ref(&record), exact_limits).unwrap(),
                encoded
            );
            assert_eq!(
                replay_catalog_with_limits(&encoded, exact_limits)
                    .unwrap()
                    .records,
                vec![record]
            );

            let payload = &encoded[FRAME_HEADER_BYTES..encoded.len() - FRAME_TRAILER_BYTES];
            let error = decode_record(payload, VERSION_V1, MAX_SNAPSHOT_ITEMS, decoder_base_bytes)
                .unwrap_err()
                .to_string();
            assert!(error.contains("metadata allocation exceeds decoded-state limit"));
            assert!(
                decode_record(
                    payload,
                    VERSION_V1,
                    MAX_SNAPSHOT_ITEMS,
                    decoder_base_bytes + boundary_bytes
                )
                .is_ok()
            );
        }
    }

    #[test]
    fn large_legacy_catalog_still_fits_default_decoded_state_limit() {
        let first = metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        let mut predecessor = first.predecessor;
        let records: Vec<_> = (1..=100_000)
            .map(|segment_id| {
                let mut segment = first.clone();
                segment.key.segment_id = SegmentId(segment_id);
                segment.anchor.segment_id = SegmentId(segment_id);
                segment.predecessor = predecessor;
                segment.first_commit_ts = Some(segment_id);
                segment.last_commit_ts = Some(segment_id);
                predecessor = ChainAnchor::Segment(segment.anchor);

                PitrCatalogRecord::CommitSegment { metadata: segment }
            })
            .collect();
        let encoded = encode_catalog(&records).unwrap();
        let replay = replay_catalog(&encoded).unwrap();
        assert_eq!(replay.records, records);
        assert_eq!(replay.sequence, 100_000);
    }

    #[test]
    fn retention_snapshot_supports_replacement_sequence_and_external_chain_start() {
        let predecessor = SegmentAnchor {
            segment_id: SegmentId(1),
            wal_digest: [1; 32],
            seal_digest: [2; 32],
        };
        let metadata = metadata(2, ChainAnchor::Segment(predecessor));
        let snapshot = PitrCatalogRecord::RetentionSnapshot(RetentionSnapshot {
            repository_id: [7; 16],
            replaced_prefix_high_water: 10,
            replaced_prefix_digest: [3; 32],
            chain_starts: vec![RetainedChainStart {
                timeline_id: TimelineId([8; 16]),
                archive_epoch_id: ArchiveEpochId([9; 16]),
                predecessor: ChainAnchor::Segment(predecessor),
            }],
            segments: vec![metadata],
            breaks: Vec::new(),
            retention_cutoff: None,
            oldest_advertised_commit_ts: Some(20),
            backup_catalog_high_water: 2,
            backup_catalog_digest: [4; 32],
            v9_chain_starts: Vec::new(),
            v9_segments: Vec::new(),
            v9_breaks: Vec::new(),
        });
        let encoded = encode_catalog(&[snapshot]).unwrap();
        let replay = replay_catalog(&encoded).unwrap();
        assert_eq!(replay.sequence, 11);
    }

    #[test]
    fn replay_rejects_retention_snapshot_after_the_first_frame() {
        let first = metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([9; 16]),
            },
        );
        let first_frame =
            encode_catalog(&[PitrCatalogRecord::CommitSegment { metadata: first }]).unwrap();
        let snapshot = RetentionSnapshot {
            repository_id: [7; 16],
            replaced_prefix_high_water: 1,
            replaced_prefix_digest: [3; 32],
            chain_starts: Vec::new(),
            segments: Vec::new(),
            breaks: Vec::new(),
            retention_cutoff: None,
            oldest_advertised_commit_ts: None,
            backup_catalog_high_water: 0,
            backup_catalog_digest: [0; 32],
            v9_chain_starts: Vec::new(),
            v9_segments: Vec::new(),
            v9_breaks: Vec::new(),
        };
        let snapshot_frame =
            encode_catalog(&[PitrCatalogRecord::RetentionSnapshot(snapshot)]).unwrap();
        let mut input = first_frame;
        input.extend_from_slice(&snapshot_frame);
        assert!(replay_catalog(&input).is_err());
    }

    #[test]
    fn v8_packed_data_catalog_v2_round_trips_and_preserves_v1_compat() {
        use crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA;

        let genesis = ChainAnchor::Genesis {
            archive_epoch_id: ArchiveEpochId([9; 16]),
        };

        // 1) flags = 0 V8 CommitSegment stays on VERSION_V1.
        let plain = v8_metadata(1, genesis);
        let plain_record = PitrCatalogRecord::CommitSegment {
            metadata: plain.clone(),
        };
        let plain_frame = encode_catalog(std::slice::from_ref(&plain_record)).unwrap();
        assert_eq!(&plain_frame[4..6], &VERSION_V1.to_be_bytes());
        let plain_replay = replay_catalog(&plain_frame).unwrap();
        assert_eq!(plain_replay.records, vec![plain_record.clone()]);

        // 2) PACKED_DATA V8 CommitSegment with 2 tickets in a 16 KiB segment (1 DATA frame) uses
        //    VERSION_V2 and preserves wal_header_flags.
        let mut packed = v8_metadata(2, ChainAnchor::Segment(plain.anchor));
        packed.batch_count = 2;
        packed.first_commit_ts = Some(20);
        packed.last_commit_ts = Some(21);
        let packed_boundary = packed.immutable_boundary.as_deref_mut().unwrap();
        packed_boundary.active.ticket_end = 2;
        packed_boundary.active.last_commit_ts = 21;
        packed_boundary.active.wal_header_flags = WAL_V8_HEADER_FLAG_PACKED_DATA;
        packed.validate().unwrap();
        let packed_record = PitrCatalogRecord::CommitSegment {
            metadata: packed.clone(),
        };
        let packed_frame = encode_frame(
            2,
            &packed_record,
            PitrCatalogLimits::default().max_frame_bytes,
        )
        .unwrap();
        assert_eq!(&packed_frame[4..6], &VERSION_V2.to_be_bytes());

        // 3) Mixed V1 + V2 catalog replay works seamlessly.
        let mut mixed = plain_frame.clone();
        mixed.extend_from_slice(&packed_frame);
        let mixed_replay = replay_catalog(&mixed).unwrap();
        assert_eq!(mixed_replay.sequence, 2);
        assert_eq!(mixed_replay.records, vec![plain_record, packed_record]);

        // 4) V2 RetentionSnapshot carrying both flags=0 and PACKED_DATA V8 segments.
        let snapshot = PitrCatalogRecord::RetentionSnapshot(RetentionSnapshot {
            repository_id: [7; 16],
            replaced_prefix_high_water: 10,
            replaced_prefix_digest: [3; 32],
            chain_starts: Vec::new(),
            segments: vec![plain.clone(), packed.clone()],
            breaks: Vec::new(),
            retention_cutoff: None,
            oldest_advertised_commit_ts: Some(10),
            backup_catalog_high_water: 0,
            backup_catalog_digest: [0; 32],
            v9_chain_starts: Vec::new(),
            v9_segments: Vec::new(),
            v9_breaks: Vec::new(),
        });
        let snapshot_bytes = encode_catalog(std::slice::from_ref(&snapshot)).unwrap();
        assert_eq!(&snapshot_bytes[4..6], &VERSION_V2.to_be_bytes());
        let snapshot_replay = replay_catalog(&snapshot_bytes).unwrap();
        assert_eq!(snapshot_replay.records, vec![snapshot]);

        // 5) Unknown catalog version (4) is rejected with the expected error.
        let mut bad_version = plain_frame;
        bad_version[4..6].copy_from_slice(&4_u16.to_be_bytes());
        let hdr_crc = crc32fast::hash(&bad_version[4..18]);
        bad_version[18..22].copy_from_slice(&hdr_crc.to_be_bytes());
        let err = replay_catalog(&bad_version).unwrap_err().to_string();
        assert!(
            err.contains("unsupported PITR catalog version"),
            "unexpected error: {err}"
        );

        // 6) Unknown wal_header_flags bit in a V2 frame is rejected on decode.
        let mut invalid_flags = packed.clone();
        invalid_flags
            .immutable_boundary
            .as_deref_mut()
            .unwrap()
            .active
            .wal_header_flags = 0x8000;
        let mut raw_body = Vec::new();
        raw_body.push(1);
        put_bytes(&mut raw_body, &invalid_flags.key.repository_id);
        put_bytes(&mut raw_body, &invalid_flags.key.timeline_id.0);
        put_bytes(&mut raw_body, &invalid_flags.key.archive_epoch_id.0);
        put_u64(&mut raw_body, invalid_flags.key.segment_id.0);
        put_u16(&mut raw_body, invalid_flags.wal_format_version);
        put_u16(&mut raw_body, invalid_flags.seal_format_version);
        encode_anchor(&mut raw_body, &invalid_flags.anchor);
        encode_chain_anchor(&mut raw_body, &invalid_flags.predecessor);
        put_optional_u64(&mut raw_body, invalid_flags.first_commit_ts);
        put_optional_u64(&mut raw_body, invalid_flags.last_commit_ts);
        put_u64(&mut raw_body, invalid_flags.batch_count);
        put_u64(&mut raw_body, invalid_flags.logical_bytes);
        put_u64(&mut raw_body, invalid_flags.wal_bytes);
        put_bytes(&mut raw_body, &invalid_flags.wal_digest);
        put_bytes(&mut raw_body, &invalid_flags.seal_digest);
        put_bytes(&mut raw_body, &invalid_flags.source_identity);
        let b = *invalid_flags.immutable_boundary.as_deref().unwrap();
        encode_immutable_boundary(&mut raw_body, b, true).unwrap();
        let digest: [u8; 32] = Sha256::digest(&raw_body).into();
        raw_body.extend_from_slice(&digest);
        assert!(
            decode_record(
                &raw_body,
                VERSION_V2,
                MAX_SNAPSHOT_ITEMS,
                PitrCatalogLimits::default().max_decoded_state_bytes,
            )
            .is_err()
        );
    }

    #[test]
    fn catalog_v2_round_trips_multi_lane_immutable_boundary() {
        use crate::wal::v8::codec::{
            WAL_V8_HEADER_FLAG_MULTI_LANE, WAL_V8_HEADER_FLAG_PACKED_DATA,
        };

        for (flags, lane_id, lane_count) in [
            (WAL_V8_HEADER_FLAG_MULTI_LANE, 1_u8, 2_u8),
            (
                WAL_V8_HEADER_FLAG_MULTI_LANE | WAL_V8_HEADER_FLAG_PACKED_DATA,
                3_u8,
                4_u8,
            ),
        ] {
            let mut active = crate::pitr::manifest::ActiveBoundary {
                timeline_id: [1; 16],
                archive_epoch_id: [2; 16],
                segment_id: 9,
                incarnation: [3; 16],
                wal_format: crate::pitr::manifest::PitrWalFormat::V8,
                wal_header_flags: flags,
                lane_id,
                lane_count,
                ticket_end: 2,
                durable_end: 3 * 4096,
                last_commit_ts: 42,
                prefix_digest: [5; 32],
            };
            let boundary = ImmutableBoundary {
                active,
                sealed_end: 4 * 4096,
                terminal_frontier_digest: [6; 32],
                wal_digest: [7; 32],
            };
            let mut encoded = Vec::new();
            encode_immutable_boundary(&mut encoded, boundary, true).unwrap();
            let mut cursor = Cursor::new(&encoded);
            let decoded = decode_immutable_boundary(
                &mut cursor,
                crate::pitr::manifest::PitrWalFormat::V8,
                true,
            )
            .unwrap();
            assert_eq!(cursor.position(), encoded.len());
            assert_eq!(decoded, boundary);

            // Encoding multi-lane identity in a V1 frame (no flags field) must fail closed.
            assert!(encode_immutable_boundary(&mut Vec::new(), boundary, false).is_err());
            active.wal_header_flags = 0;
            let bad_boundary = ImmutableBoundary { active, ..boundary };
            assert!(encode_immutable_boundary(&mut Vec::new(), bad_boundary, false).is_err());
        }
    }

    #[test]
    fn replay_catalog_validates_per_lane_chains_and_epoch_lane_counts() {
        use crate::wal::v8::codec::{WAL_V8_HEADER_FLAG_MULTI_LANE, WalV8Header};

        let repo_id = [10; 16];
        let timeline = TimelineId([11; 16]);
        let epoch = ArchiveEpochId([12; 16]);
        let make_seg = |segment_id: u64,
                        lane_id: u8,
                        lane_count: u8,
                        predecessor: ChainAnchor,
                        commit_range: Option<(u64, u64)>| {
            let flags = if lane_count >= 2 {
                WAL_V8_HEADER_FLAG_MULTI_LANE
            } else {
                0
            };
            let header = WalV8Header {
                timeline_id: timeline,
                archive_epoch_id: epoch,
                segment_id: SegmentId(segment_id),
                predecessor,
                incarnation: [20 + lane_id; 16],
                flags,
                lane_id,
                lane_count,
            };
            let (first_commit_ts, last_commit_ts, batch_count, durable_end, prefix_digest) =
                match commit_range {
                    None => (
                        None,
                        None,
                        0_u64,
                        4096_u64,
                        header.initial_prefix_digest().unwrap(),
                    ),
                    Some((first, last)) => (
                        Some(first),
                        Some(last),
                        if first == last { 1 } else { 2 },
                        4 * 4096_u64,
                        [30 + u8::try_from(segment_id).unwrap(); 32],
                    ),
                };
            let sealed_end = durable_end + 4096;
            let wal_digest = [40 + u8::try_from(segment_id).unwrap(); 32];
            let seal_digest = [50 + u8::try_from(segment_id).unwrap(); 32];
            let boundary = ImmutableBoundary {
                active: crate::pitr::manifest::ActiveBoundary {
                    timeline_id: timeline.0,
                    archive_epoch_id: epoch.0,
                    segment_id,
                    incarnation: header.incarnation,
                    wal_format: crate::pitr::manifest::PitrWalFormat::V8,
                    wal_header_flags: flags,
                    lane_id,
                    lane_count,
                    ticket_end: batch_count,
                    durable_end,
                    last_commit_ts: last_commit_ts.unwrap_or(0),
                    prefix_digest,
                },
                sealed_end,
                terminal_frontier_digest: [60 + u8::try_from(segment_id).unwrap(); 32],
                wal_digest,
            };
            SegmentMetadata {
                key: SegmentKey {
                    repository_id: repo_id,
                    timeline_id: timeline,
                    archive_epoch_id: epoch,
                    segment_id: SegmentId(segment_id),
                },
                wal_format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
                seal_format_version: 3,
                immutable_boundary: Some(Box::new(boundary)),
                anchor: SegmentAnchor {
                    segment_id: SegmentId(segment_id),
                    wal_digest,
                    seal_digest,
                },
                predecessor,
                first_commit_ts,
                last_commit_ts,
                batch_count,
                logical_bytes: sealed_end,
                wal_bytes: sealed_end,
                wal_digest,
                seal_digest,
                source_identity: [70 + u8::try_from(segment_id).unwrap(); 32],
            }
        };

        for lane_count in [2_u8, 4_u8] {
            let genesis = ChainAnchor::Genesis {
                archive_epoch_id: epoch,
            };
            let mut gen0 = Vec::new();
            let mut records = Vec::new();
            for lane_id in 0..lane_count {
                // Interleaved timestamps across sibling lanes, with lane 1 idle in gen 0.
                let range = if lane_id == 1 {
                    None
                } else {
                    Some((10 + u64::from(lane_id), 20 + u64::from(lane_id)))
                };
                let seg = make_seg(u64::from(lane_id), lane_id, lane_count, genesis, range);
                gen0.push(seg.clone());
                records.push(PitrCatalogRecord::CommitSegment { metadata: seg });
            }
            for lane_id in 0..lane_count {
                let seg_id = u64::from(lane_count) + u64::from(lane_id);
                let pred = ChainAnchor::Segment(gen0[usize::from(lane_id)].anchor);
                let range = Some((
                    30 + u64::from(lane_count - 1 - lane_id),
                    40 + u64::from(lane_count - 1 - lane_id),
                ));
                let seg = make_seg(seg_id, lane_id, lane_count, pred, range);
                records.push(PitrCatalogRecord::CommitSegment { metadata: seg });
            }
            let encoded = encode_catalog(&records).unwrap();
            let replayed = replay_catalog(&encoded).unwrap();
            assert_eq!(replayed.records, records);

            let mut snap_segments: Vec<SegmentMetadata> = records
                .iter()
                .map(|r| match r {
                    PitrCatalogRecord::CommitSegment { metadata } => metadata.clone(),
                    _ => unreachable!(),
                })
                .collect();
            snap_segments.sort_by_key(|m| m.key.segment_id.0);
            let snapshot = PitrCatalogRecord::RetentionSnapshot(RetentionSnapshot {
                repository_id: repo_id,
                replaced_prefix_high_water: 0,
                replaced_prefix_digest: [0; 32],
                chain_starts: Vec::new(),
                segments: snap_segments,
                breaks: Vec::new(),
                retention_cutoff: None,
                oldest_advertised_commit_ts: Some(10),
                backup_catalog_high_water: 0,
                backup_catalog_digest: [0; 32],
                v9_chain_starts: Vec::new(),
                v9_segments: Vec::new(),
                v9_breaks: Vec::new(),
            });
            let snap_bytes = encode_catalog(std::slice::from_ref(&snapshot)).unwrap();
            assert_eq!(replay_catalog(&snap_bytes).unwrap().records, vec![snapshot]);
        }

        // Negative cases on L = 2.
        let genesis = ChainAnchor::Genesis {
            archive_epoch_id: epoch,
        };
        let l0_g0 = make_seg(0, 0, 2, genesis, Some((10, 20)));
        let l1_g0 = make_seg(1, 1, 2, genesis, Some((15, 25)));

        // Cross-lane predecessor link rejected.
        let cross_lane = make_seg(2, 1, 2, ChainAnchor::Segment(l0_g0.anchor), Some((30, 35)));
        assert!(
            encode_catalog(&[
                PitrCatalogRecord::CommitSegment {
                    metadata: l0_g0.clone()
                },
                PitrCatalogRecord::CommitSegment {
                    metadata: l1_g0.clone()
                },
                PitrCatalogRecord::CommitSegment {
                    metadata: cross_lane
                },
            ])
            .is_err()
        );

        // Per-lane timestamp overlap/regression rejected.
        let regressed = make_seg(2, 0, 2, ChainAnchor::Segment(l0_g0.anchor), Some((20, 30)));
        assert!(
            encode_catalog(&[
                PitrCatalogRecord::CommitSegment {
                    metadata: l0_g0.clone()
                },
                PitrCatalogRecord::CommitSegment {
                    metadata: regressed
                },
            ])
            .is_err()
        );

        // Mixing single-lane and multi-lane in one epoch rejected.
        let single = make_seg(2, 0, 0, genesis, Some((30, 35)));
        assert!(
            encode_catalog(&[
                PitrCatalogRecord::CommitSegment {
                    metadata: l0_g0.clone()
                },
                PitrCatalogRecord::CommitSegment { metadata: single },
            ])
            .is_err()
        );

        // Mixing different lane counts (2 vs 4) in one epoch rejected.
        let four_lane = make_seg(2, 0, 4, genesis, Some((30, 35)));
        assert!(
            encode_catalog(&[
                PitrCatalogRecord::CommitSegment {
                    metadata: l0_g0.clone()
                },
                PitrCatalogRecord::CommitSegment {
                    metadata: four_lane
                },
            ])
            .is_err()
        );

        // Committing after an epoch CoverageBreak rejected.
        let brk = CoverageBreak {
            repository_id: repo_id,
            timeline_id: timeline,
            archive_epoch_id: epoch,
            after: ChainAnchor::Segment(l0_g0.anchor),
            first_uncovered_commit_ts: Some(21),
            reason: CoverageBreakReason::SourceLoss,
        };
        assert!(
            encode_catalog(&[
                PitrCatalogRecord::CommitSegment { metadata: l0_g0 },
                PitrCatalogRecord::CoverageBreak(brk),
                PitrCatalogRecord::CommitSegment { metadata: l1_g0 },
            ])
            .is_err()
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn make_v9_meta(
        repo_id: [u8; 16],
        timeline: TimelineId,
        epoch: ArchiveEpochId,
        seg_id: u64,
        flags: u16,
        lane_id: u8,
        lane_count: u8,
        predecessor: ArchiveChainAnchor,
        ts_range: Option<(u64, u64)>,
    ) -> ArchiveSegmentMetadata {
        let incarnation = [(seg_id as u8).wrapping_add(0x40); 16];
        let header = WalV9Header {
            timeline_id: timeline,
            archive_epoch_id: epoch,
            segment_id: SegmentId(seg_id),
            predecessor,
            incarnation,
            flags,
            lane_id,
            lane_count,
        };
        let (ticket_end, durable_end, last_commit_ts, prefix_digest, batch_count, logical_bytes) =
            match ts_range {
                None => (0, 4096, 0, header.initial_prefix_digest().unwrap(), 0, 0),
                Some((first, last)) => {
                    let count = last - first + 1;
                    (
                        count,
                        3 * 4096,
                        last,
                        [(seg_id as u8).wrapping_add(0x70); 32],
                        count,
                        count * 64,
                    )
                }
            };
        let logical_anchor = LogicalSegmentAnchor {
            segment_id: seg_id,
            incarnation,
            ticket_end,
            durable_end,
            last_commit_ts,
            prefix_digest,
            terminal_frontier_digest: [(seg_id as u8).wrapping_add(0x80); 32],
        };
        let anchor = header.segment_anchor_v9(&logical_anchor).unwrap();
        let wal_bytes = logical_anchor.sealed_end().unwrap();

        ArchiveSegmentMetadata {
            key: SegmentKey {
                repository_id: repo_id,
                timeline_id: timeline,
                archive_epoch_id: epoch,
                segment_id: SegmentId(seg_id),
            },
            wal_header_flags: flags,
            lane_id,
            lane_count,
            logical_anchor,
            anchor,
            predecessor,
            wal_digest: [(seg_id as u8).wrapping_add(0x90); 32],
            index_digest: [(seg_id as u8).wrapping_add(0xa0); 32],
            wal_bytes,
            batch_count,
            logical_bytes,
            first_commit_ts: ts_range.map(|(f, _)| f),
            last_commit_ts: ts_range.map(|(_, l)| l),
            source_identity: [(seg_id as u8).wrapping_add(0xb0); 32],
        }
    }

    #[test]
    fn catalog_v3_round_trips_v9_chains_mixed_handoff_and_conflict_checks() {
        let repo_id = [0x10; 16];
        let timeline = TimelineId([0x11; 16]);
        let epoch = ArchiveEpochId([0x12; 16]);
        let flags = crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA
            | crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE;

        // 1) Legacy V1/V2 frames remain unchanged when no V9 records exist.
        let v8_genesis = v8_metadata(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: epoch,
            },
        );
        let mut v8_l0 = v8_genesis;
        v8_l0.key.repository_id = repo_id;
        v8_l0.key.timeline_id = timeline;
        v8_l0.key.archive_epoch_id = epoch;
        if let Some(b) = v8_l0.immutable_boundary.as_deref_mut() {
            b.active.timeline_id = timeline.0;
            b.active.archive_epoch_id = epoch.0;
            b.active.wal_header_flags = flags;
            b.active.lane_id = 0;
            b.active.lane_count = 2;
            b.active.prefix_digest = crate::wal::v8::codec::WalV8Header {
                timeline_id: timeline,
                archive_epoch_id: epoch,
                segment_id: SegmentId(1),
                predecessor: ChainAnchor::Genesis {
                    archive_epoch_id: epoch,
                },
                incarnation: b.active.incarnation,
                flags,
                lane_id: 0,
                lane_count: 2,
            }
            .initial_prefix_digest()
            .unwrap();
            b.active.ticket_end = 0;
            b.active.durable_end = 4096;
            b.active.last_commit_ts = 0;
            b.sealed_end = 8192;
        }
        v8_l0.first_commit_ts = None;
        v8_l0.last_commit_ts = None;
        v8_l0.batch_count = 0;
        v8_l0.wal_bytes = 8192;
        let v8_frame = encode_catalog(&[PitrCatalogRecord::CommitSegment {
            metadata: v8_l0.clone(),
        }])
        .unwrap();
        assert_eq!(&v8_frame[4..6], &VERSION_V2.to_be_bytes());

        // 2) Mixed V8 -> V9 -> V9 (empty) -> V9 chain validates on lane 0, with independent V9
        //    genesis -> V9 chain on lane 1.
        let v9_l0_g1 = make_v9_meta(
            repo_id,
            timeline,
            epoch,
            2,
            flags,
            0,
            2,
            ArchiveChainAnchor::LegacySegment(v8_l0.anchor),
            Some((10, 12)),
        );
        let v9_l0_empty = make_v9_meta(
            repo_id,
            timeline,
            epoch,
            3,
            flags,
            0,
            2,
            ArchiveChainAnchor::LogicalSegmentV9(v9_l0_g1.anchor),
            None,
        );
        let v9_l0_g3 = make_v9_meta(
            repo_id,
            timeline,
            epoch,
            4,
            flags,
            0,
            2,
            ArchiveChainAnchor::LogicalSegmentV9(v9_l0_empty.anchor),
            Some((13, 15)),
        );
        let v9_l1_g0 = make_v9_meta(
            repo_id,
            timeline,
            epoch,
            5,
            flags,
            1,
            2,
            ArchiveChainAnchor::Genesis {
                archive_epoch_id: epoch,
            },
            Some((20, 21)),
        );

        let mixed_records = vec![
            PitrCatalogRecord::CommitSegment {
                metadata: v8_l0.clone(),
            },
            PitrCatalogRecord::CommitSegmentV9 {
                metadata: Box::new(v9_l0_g1.clone()),
            },
            PitrCatalogRecord::CommitSegmentV9 {
                metadata: Box::new(v9_l0_empty.clone()),
            },
            PitrCatalogRecord::CommitSegmentV9 {
                metadata: Box::new(v9_l0_g3.clone()),
            },
            PitrCatalogRecord::CommitSegmentV9 {
                metadata: Box::new(v9_l1_g0.clone()),
            },
        ];
        let encoded = encode_catalog(&mixed_records).unwrap();
        let replay = replay_catalog(&encoded).unwrap();
        assert_eq!(replay.records, mixed_records);

        // V3 frame version is used for CommitSegmentV9.
        let single_v9_frame = encode_catalog(&[PitrCatalogRecord::CommitSegmentV9 {
            metadata: Box::new(v9_l1_g0.clone()),
        }])
        .unwrap();
        assert_eq!(&single_v9_frame[4..6], &VERSION_V3.to_be_bytes());

        // Version 4 is rejected fail-closed.
        let mut bad_ver = single_v9_frame.clone();
        bad_ver[4..6].copy_from_slice(&4_u16.to_be_bytes());
        let hcrc = crc32fast::hash(&bad_ver[4..18]);
        bad_ver[18..22].copy_from_slice(&hcrc.to_be_bytes());
        assert!(replay_catalog(&bad_ver).is_err());

        // V9 -> V8 downgrade is rejected.
        let mut v8_after_v9 = v8_l0.clone();
        v8_after_v9.key.segment_id = SegmentId(6);
        v8_after_v9.anchor.segment_id = SegmentId(6);
        v8_after_v9.predecessor = ChainAnchor::Segment(v8_l0.anchor);
        if let Some(b) = v8_after_v9.immutable_boundary.as_deref_mut() {
            b.active.segment_id = 6;
            b.active.prefix_digest = crate::wal::v8::codec::WalV8Header {
                timeline_id: timeline,
                archive_epoch_id: epoch,
                segment_id: SegmentId(6),
                predecessor: v8_after_v9.predecessor,
                incarnation: b.active.incarnation,
                flags,
                lane_id: 0,
                lane_count: 2,
            }
            .initial_prefix_digest()
            .unwrap();
        }
        assert!(
            encode_catalog(&[
                PitrCatalogRecord::CommitSegment {
                    metadata: v8_l0.clone(),
                },
                PitrCatalogRecord::CommitSegmentV9 {
                    metadata: Box::new(v9_l0_g1.clone()),
                },
                PitrCatalogRecord::CommitSegment {
                    metadata: v8_after_v9,
                },
            ])
            .is_err()
        );

        // Tampered logical anchor digest / wal_bytes / zero digests / empty ts rejected.
        let mut bad_anchor = v9_l0_g1.clone();
        bad_anchor.anchor.logical_anchor_digest[0] ^= 1;
        assert!(bad_anchor.validate().is_err());

        let mut bad_bytes = v9_l0_g1.clone();
        bad_bytes.wal_bytes += 4096;
        assert!(bad_bytes.validate().is_err());

        let mut bad_wal_digest = v9_l0_g1.clone();
        bad_wal_digest.wal_digest = [0; 32];
        assert!(bad_wal_digest.validate().is_err());

        let mut bad_idx_digest = v9_l0_g1.clone();
        bad_idx_digest.index_digest = [0; 32];
        assert!(bad_idx_digest.validate().is_err());

        let mut bad_empty_ts = v9_l0_empty.clone();
        bad_empty_ts.first_commit_ts = Some(1);
        assert!(bad_empty_ts.validate().is_err());

        // Tags 4/5 rejected in VERSION_V2 frames.
        let mut payload = Vec::new();
        payload.push(4);
        encode_archive_segment_metadata(&mut payload, &v9_l1_g0).unwrap();
        let digest: [u8; 32] = Sha256::digest(&payload).into();
        payload.extend_from_slice(&digest);
        assert!(
            decode_record(&payload, VERSION_V2, MAX_SNAPSHOT_ITEMS, MAX_CATALOG_BYTES).is_err()
        );

        // Mixed V8 + V9 RetentionSnapshot round-trip.
        let snapshot = PitrCatalogRecord::RetentionSnapshot(RetentionSnapshot {
            repository_id: repo_id,
            replaced_prefix_high_water: 5,
            replaced_prefix_digest: [0x55; 32],
            chain_starts: Vec::new(),
            segments: vec![v8_l0.clone()],
            breaks: Vec::new(),
            retention_cutoff: None,
            oldest_advertised_commit_ts: Some(10),
            backup_catalog_high_water: 0,
            backup_catalog_digest: [0; 32],
            v9_chain_starts: vec![RetainedChainStartV9 {
                timeline_id: timeline,
                archive_epoch_id: epoch,
                lane_id: 1,
                predecessor: ArchiveChainAnchor::LogicalSegmentV9(SegmentAnchorV9 {
                    segment_id: SegmentId(99),
                    logical_anchor_digest: [0xcd; 32],
                }),
            }],
            v9_segments: vec![
                v9_l0_g1.clone(),
                make_v9_meta(
                    repo_id,
                    timeline,
                    epoch,
                    100,
                    flags,
                    1,
                    2,
                    ArchiveChainAnchor::LogicalSegmentV9(SegmentAnchorV9 {
                        segment_id: SegmentId(99),
                        logical_anchor_digest: [0xcd; 32],
                    }),
                    Some((30, 32)),
                ),
            ],
            v9_breaks: Vec::new(),
        });
        let snap_bytes = encode_catalog(std::slice::from_ref(&snapshot)).unwrap();
        assert_eq!(&snap_bytes[4..6], &VERSION_V3.to_be_bytes());
        assert_eq!(replay_catalog(&snap_bytes).unwrap().records, vec![snapshot]);

        // CoverageBreakV9 blocks subsequent commits on the epoch.
        let brk_v9 = CoverageBreakV9 {
            repository_id: repo_id,
            timeline_id: timeline,
            archive_epoch_id: epoch,
            lane_id: 0,
            after: ArchiveChainAnchor::LogicalSegmentV9(v9_l0_g1.anchor),
            first_uncovered_commit_ts: Some(13),
            reason: CoverageBreakReason::SourceLoss,
        };
        let brk_bytes = encode_catalog(&[
            PitrCatalogRecord::CommitSegment {
                metadata: v8_l0.clone(),
            },
            PitrCatalogRecord::CommitSegmentV9 {
                metadata: Box::new(v9_l0_g1.clone()),
            },
            PitrCatalogRecord::CoverageBreakV9(brk_v9.clone()),
        ])
        .unwrap();
        assert!(replay_catalog(&brk_bytes).is_ok());
        assert!(
            encode_catalog(&[
                PitrCatalogRecord::CommitSegment { metadata: v8_l0 },
                PitrCatalogRecord::CommitSegmentV9 {
                    metadata: Box::new(v9_l0_g1.clone()),
                },
                PitrCatalogRecord::CoverageBreakV9(brk_v9),
                PitrCatalogRecord::CommitSegmentV9 {
                    metadata: Box::new(v9_l0_empty),
                },
            ])
            .is_err()
        );

        // reconcile_v9_segment_commit: NotPresent, AlreadyCommitted, fail-closed conflicts.
        let absent = make_v9_meta(
            repo_id,
            timeline,
            epoch,
            77,
            flags,
            0,
            2,
            ArchiveChainAnchor::LogicalSegmentV9(v9_l0_g3.anchor),
            Some((50, 51)),
        );
        assert_eq!(
            reconcile_v9_segment_commit(&replay, &absent).unwrap(),
            V9CommitReconciliation::NotPresent
        );
        assert_eq!(
            reconcile_v9_segment_commit(&replay, &v9_l0_g1).unwrap(),
            V9CommitReconciliation::AlreadyCommitted
        );

        let mut conflict_wal_digest = v9_l0_g1.clone();
        conflict_wal_digest.wal_digest[0] ^= 1;
        assert!(reconcile_v9_segment_commit(&replay, &conflict_wal_digest).is_err());

        let mut conflict_idx_digest = v9_l0_g1.clone();
        conflict_idx_digest.index_digest[0] ^= 1;
        assert!(reconcile_v9_segment_commit(&replay, &conflict_idx_digest).is_err());

        // RetentionSnapshot::ensure_legacy_only rejects any populated V9 collection.
        let empty_snap = RetentionSnapshot {
            repository_id: repo_id,
            replaced_prefix_high_water: 0,
            replaced_prefix_digest: [0; 32],
            chain_starts: Vec::new(),
            segments: Vec::new(),
            breaks: Vec::new(),
            retention_cutoff: None,
            oldest_advertised_commit_ts: None,
            backup_catalog_high_water: 0,
            backup_catalog_digest: [0; 32],
            v9_chain_starts: Vec::new(),
            v9_segments: Vec::new(),
            v9_breaks: Vec::new(),
        };
        assert!(empty_snap.ensure_legacy_only("test").is_ok());

        let mut with_v9_start = empty_snap.clone();
        with_v9_start.v9_chain_starts.push(RetainedChainStartV9 {
            timeline_id: timeline,
            archive_epoch_id: epoch,
            lane_id: 0,
            predecessor: ArchiveChainAnchor::LogicalSegmentV9(v9_l0_g1.anchor),
        });
        assert!(with_v9_start.ensure_legacy_only("test").is_err());

        let mut with_v9_seg = empty_snap.clone();
        with_v9_seg.v9_segments.push(v9_l0_g1.clone());
        assert!(with_v9_seg.ensure_legacy_only("test").is_err());

        let mut with_v9_brk = empty_snap.clone();
        with_v9_brk.v9_breaks.push(CoverageBreakV9 {
            repository_id: repo_id,
            timeline_id: timeline,
            archive_epoch_id: epoch,
            lane_id: 0,
            after: ArchiveChainAnchor::Genesis {
                archive_epoch_id: epoch,
            },
            first_uncovered_commit_ts: None,
            reason: CoverageBreakReason::SourceLoss,
        });
        assert!(with_v9_brk.ensure_legacy_only("test").is_err());

        // Symmetric max_snapshot_items enforcement on encode for all three V9 collections.
        let tight_limits = PitrCatalogLimits {
            max_snapshot_items: 1,
            ..PitrCatalogLimits::default()
        };
        let epoch2 = ArchiveEpochId([0x22; 16]);
        let start_l0_pred = ArchiveChainAnchor::LogicalSegmentV9(SegmentAnchorV9 {
            segment_id: SegmentId(90),
            logical_anchor_digest: [0x11; 32],
        });
        let start_l1_pred = ArchiveChainAnchor::LogicalSegmentV9(SegmentAnchorV9 {
            segment_id: SegmentId(91),
            logical_anchor_digest: [0x12; 32],
        });
        let mut too_many_starts = empty_snap.clone();
        too_many_starts.v9_chain_starts = vec![
            RetainedChainStartV9 {
                timeline_id: timeline,
                archive_epoch_id: epoch,
                lane_id: 0,
                predecessor: start_l0_pred,
            },
            RetainedChainStartV9 {
                timeline_id: timeline,
                archive_epoch_id: epoch2,
                lane_id: 1,
                predecessor: start_l1_pred,
            },
        ];
        too_many_starts.v9_segments = vec![make_v9_meta(
            repo_id,
            timeline,
            epoch,
            92,
            flags,
            0,
            2,
            start_l0_pred,
            Some((40, 41)),
        )];
        too_many_starts.v9_breaks = vec![CoverageBreakV9 {
            repository_id: repo_id,
            timeline_id: timeline,
            archive_epoch_id: epoch2,
            lane_id: 1,
            after: start_l1_pred,
            first_uncovered_commit_ts: None,
            reason: CoverageBreakReason::SourceLoss,
        }];
        assert!(
            encode_catalog(&[PitrCatalogRecord::RetentionSnapshot(
                too_many_starts.clone()
            )])
            .is_ok()
        );
        let starts_err = encode_catalog_with_limits(
            &[PitrCatalogRecord::RetentionSnapshot(too_many_starts)],
            tight_limits,
        )
        .unwrap_err()
        .to_string();
        assert!(
            starts_err.contains("snapshot v9 chain-start limit exceeded"),
            "unexpected error: {starts_err}"
        );

        let mut too_many_segs = empty_snap.clone();
        too_many_segs.v9_segments = vec![
            make_v9_meta(
                repo_id,
                timeline,
                epoch,
                10,
                flags,
                0,
                2,
                ArchiveChainAnchor::Genesis {
                    archive_epoch_id: epoch,
                },
                Some((30, 31)),
            ),
            make_v9_meta(
                repo_id,
                timeline,
                epoch,
                11,
                flags,
                1,
                2,
                ArchiveChainAnchor::Genesis {
                    archive_epoch_id: epoch,
                },
                Some((40, 41)),
            ),
        ];
        assert!(
            encode_catalog(&[PitrCatalogRecord::RetentionSnapshot(too_many_segs.clone())]).is_ok()
        );
        let segs_err = encode_catalog_with_limits(
            &[PitrCatalogRecord::RetentionSnapshot(too_many_segs)],
            tight_limits,
        )
        .unwrap_err()
        .to_string();
        assert!(
            segs_err.contains("snapshot v9 segment limit exceeded"),
            "unexpected error: {segs_err}"
        );

        let mut too_many_breaks = empty_snap.clone();
        too_many_breaks.v9_breaks = vec![
            CoverageBreakV9 {
                repository_id: repo_id,
                timeline_id: timeline,
                archive_epoch_id: epoch,
                lane_id: 0,
                after: ArchiveChainAnchor::Genesis {
                    archive_epoch_id: epoch,
                },
                first_uncovered_commit_ts: None,
                reason: CoverageBreakReason::SourceLoss,
            },
            CoverageBreakV9 {
                repository_id: repo_id,
                timeline_id: timeline,
                archive_epoch_id: epoch2,
                lane_id: 0,
                after: ArchiveChainAnchor::Genesis {
                    archive_epoch_id: epoch2,
                },
                first_uncovered_commit_ts: None,
                reason: CoverageBreakReason::SourceLoss,
            },
        ];
        assert!(
            encode_catalog(&[PitrCatalogRecord::RetentionSnapshot(
                too_many_breaks.clone()
            )])
            .is_ok()
        );
        let breaks_err = encode_catalog_with_limits(
            &[PitrCatalogRecord::RetentionSnapshot(too_many_breaks)],
            tight_limits,
        )
        .unwrap_err()
        .to_string();
        assert!(
            breaks_err.contains("snapshot v9 break limit exceeded"),
            "unexpected error: {breaks_err}"
        );

        // CoverageBreakV9 lane bounds validation in both live stream and RetentionSnapshot.
        let unseen_epoch = ArchiveEpochId([0x33; 16]);
        // Unseen genesis epoch with non-zero lane_id rejected.
        let bad_genesis_break = CoverageBreakV9 {
            repository_id: repo_id,
            timeline_id: timeline,
            archive_epoch_id: unseen_epoch,
            lane_id: 255,
            after: ArchiveChainAnchor::Genesis {
                archive_epoch_id: unseen_epoch,
            },
            first_uncovered_commit_ts: None,
            reason: CoverageBreakReason::SourceLoss,
        };
        let bad_genesis_err = encode_catalog(&[PitrCatalogRecord::CoverageBreakV9(
            bad_genesis_break.clone(),
        )])
        .unwrap_err()
        .to_string();
        assert!(
            bad_genesis_err.contains("v9 coverage break lane_id 255 is impossible"),
            "unexpected error: {bad_genesis_err}"
        );
        let mut bad_snap_genesis = empty_snap.clone();
        bad_snap_genesis.v9_breaks.push(bad_genesis_break);
        let bad_snap_genesis_err =
            encode_catalog(&[PitrCatalogRecord::RetentionSnapshot(bad_snap_genesis)])
                .unwrap_err()
                .to_string();
        assert!(
            bad_snap_genesis_err.contains("v9 coverage break lane_id 255 is impossible"),
            "unexpected error: {bad_snap_genesis_err}"
        );

        // Unknown-lane-count epoch with retained chain start accepts lane_id 254, rejects 255.
        let retained_epoch = ArchiveEpochId([0x35; 16]);
        let retained_pred = ArchiveChainAnchor::LogicalSegmentV9(SegmentAnchorV9 {
            segment_id: SegmentId(120),
            logical_anchor_digest: [0x35; 32],
        });
        let mut snap_lane_254 = empty_snap.clone();
        snap_lane_254.v9_chain_starts.push(RetainedChainStartV9 {
            timeline_id: timeline,
            archive_epoch_id: retained_epoch,
            lane_id: 254,
            predecessor: retained_pred,
        });
        snap_lane_254.v9_breaks.push(CoverageBreakV9 {
            repository_id: repo_id,
            timeline_id: timeline,
            archive_epoch_id: retained_epoch,
            lane_id: 254,
            after: retained_pred,
            first_uncovered_commit_ts: None,
            reason: CoverageBreakReason::SourceLoss,
        });
        assert!(encode_catalog(&[PitrCatalogRecord::RetentionSnapshot(snap_lane_254)]).is_ok());

        let mut snap_lane_255 = empty_snap.clone();
        snap_lane_255.v9_chain_starts.push(RetainedChainStartV9 {
            timeline_id: timeline,
            archive_epoch_id: retained_epoch,
            lane_id: 255,
            predecessor: retained_pred,
        });
        snap_lane_255.v9_breaks.push(CoverageBreakV9 {
            repository_id: repo_id,
            timeline_id: timeline,
            archive_epoch_id: retained_epoch,
            lane_id: 255,
            after: retained_pred,
            first_uncovered_commit_ts: None,
            reason: CoverageBreakReason::SourceLoss,
        });
        let lane_255_err = encode_catalog(&[PitrCatalogRecord::RetentionSnapshot(snap_lane_255)])
            .unwrap_err()
            .to_string();
        assert!(
            lane_255_err.contains("lane_id 255 is impossible"),
            "unexpected error: {lane_255_err}"
        );

        // Known 2-lane epoch rejects lane_id=2 and lane_id=255, accepts lane_id=1.
        for bad_lane in [2_u8, 255_u8] {
            let bad_break = CoverageBreakV9 {
                repository_id: repo_id,
                timeline_id: timeline,
                archive_epoch_id: epoch,
                lane_id: bad_lane,
                after: ArchiveChainAnchor::Genesis {
                    archive_epoch_id: epoch,
                },
                first_uncovered_commit_ts: None,
                reason: CoverageBreakReason::SourceLoss,
            };
            assert!(
                encode_catalog(&[
                    PitrCatalogRecord::CommitSegmentV9 {
                        metadata: Box::new(v9_l1_g0.clone()),
                    },
                    PitrCatalogRecord::CoverageBreakV9(bad_break.clone()),
                ])
                .is_err()
            );
            let mut bad_snap_lane = empty_snap.clone();
            bad_snap_lane.v9_segments.push(v9_l1_g0.clone());
            bad_snap_lane.v9_breaks.push(bad_break);
            assert!(
                encode_catalog(&[PitrCatalogRecord::RetentionSnapshot(bad_snap_lane)]).is_err()
            );
        }
        // Valid lane_id=1 on the 2-lane epoch passes.
        let valid_lane1_break = CoverageBreakV9 {
            repository_id: repo_id,
            timeline_id: timeline,
            archive_epoch_id: epoch,
            lane_id: 1,
            after: ArchiveChainAnchor::LogicalSegmentV9(v9_l1_g0.anchor),
            first_uncovered_commit_ts: Some(22),
            reason: CoverageBreakReason::SourceLoss,
        };
        assert!(
            encode_catalog(&[
                PitrCatalogRecord::CommitSegmentV9 {
                    metadata: Box::new(v9_l1_g0.clone()),
                },
                PitrCatalogRecord::CoverageBreakV9(valid_lane1_break.clone()),
            ])
            .is_ok()
        );
        let mut valid_snap_lane = empty_snap.clone();
        valid_snap_lane.v9_segments.push(v9_l1_g0);
        valid_snap_lane.v9_breaks.push(valid_lane1_break);
        assert!(encode_catalog(&[PitrCatalogRecord::RetentionSnapshot(valid_snap_lane)]).is_ok());

        // Known single-lane epoch rejects lane_id=1.
        let single_epoch = ArchiveEpochId([0x44; 16]);
        let single_seg = make_v9_meta(
            repo_id,
            timeline,
            single_epoch,
            1,
            0,
            0,
            0,
            ArchiveChainAnchor::Genesis {
                archive_epoch_id: single_epoch,
            },
            Some((1, 1)),
        );
        let valid_single_break = CoverageBreakV9 {
            repository_id: repo_id,
            timeline_id: timeline,
            archive_epoch_id: single_epoch,
            lane_id: 0,
            after: ArchiveChainAnchor::LogicalSegmentV9(single_seg.anchor),
            first_uncovered_commit_ts: Some(2),
            reason: CoverageBreakReason::SourceLoss,
        };
        assert!(
            encode_catalog(&[
                PitrCatalogRecord::CommitSegmentV9 {
                    metadata: Box::new(single_seg.clone()),
                },
                PitrCatalogRecord::CoverageBreakV9(valid_single_break),
            ])
            .is_ok()
        );
        let bad_single_break = CoverageBreakV9 {
            repository_id: repo_id,
            timeline_id: timeline,
            archive_epoch_id: single_epoch,
            lane_id: 1,
            after: ArchiveChainAnchor::Genesis {
                archive_epoch_id: single_epoch,
            },
            first_uncovered_commit_ts: None,
            reason: CoverageBreakReason::SourceLoss,
        };
        let bad_single_err = encode_catalog(&[
            PitrCatalogRecord::CommitSegmentV9 {
                metadata: Box::new(single_seg.clone()),
            },
            PitrCatalogRecord::CoverageBreakV9(bad_single_break.clone()),
        ])
        .unwrap_err()
        .to_string();
        assert!(
            bad_single_err.contains("v9 coverage break lane_id out of bounds for epoch"),
            "unexpected error: {bad_single_err}"
        );
        let mut bad_single_snap = empty_snap;
        bad_single_snap.v9_segments.push(single_seg);
        bad_single_snap.v9_breaks.push(bad_single_break);
        let bad_single_snap_err =
            encode_catalog(&[PitrCatalogRecord::RetentionSnapshot(bad_single_snap)])
                .unwrap_err()
                .to_string();
        assert!(
            bad_single_snap_err.contains("v9 coverage break lane_id out of bounds for epoch"),
            "unexpected error: {bad_single_snap_err}"
        );
    }
}
