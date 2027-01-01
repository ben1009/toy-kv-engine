//! Persisted PITR manifest state and replay reducer.
//!
//! The live engine manifest embeds these versioned records and snapshots.
//! Replay validates lifecycle transitions, format-specific logical Active
//! anchors and immutable Sealing boundaries before recovery resumes admission.
#![allow(dead_code)]

use std::collections::{BTreeMap, HashSet};

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const LEGACY_PITR_MANIFEST_FORMAT_VERSION: u32 = 7;
const PREVIOUS_PITR_MANIFEST_FORMAT_VERSION: u32 = 8;
const PRE_V10_PITR_MANIFEST_FORMAT_VERSION: u32 = 9;
// Version 10 persists the WAL format that gives an Active prefix digest meaning.
const PRE_V11_PITR_MANIFEST_FORMAT_VERSION: u32 = 10;
// Version 11 persists per-lane Active boundaries and lane identity for multi-lane V8 WALs.
const PRE_V12_PITR_MANIFEST_FORMAT_VERSION: u32 = 11;
// Version 12 persists V9 lightweight-freeze boundaries, logical anchors, and switch plans.
pub(crate) const PITR_MANIFEST_FORMAT_VERSION: u32 = 12;
pub(crate) const MAX_PITR_SNAPSHOT_BYTES: usize = 1 << 20;
pub(crate) const MAX_PITR_RECORD_STREAM_BYTES: usize = 4 << 20;
const PITR_SNAPSHOT_MAGIC: &[u8; 5] = b"PITR7";
const PITR_SNAPSHOT_HEADER_LEN: usize = 5 + 4 + 4 + 32;
const PITR_RECORD_MAGIC: &[u8; 5] = b"PITRr";
const PITR_RECORD_HEADER_LEN: usize = 5 + 4 + 4 + 32;
const PRE_V8_OBLIGATION_UPGRADE_GUIDANCE: &str = concat!(
    "reopen with a v7-compatible build and drain seal, archive, and reclaim work, ",
    "publish a compacted canonical snapshot, then retry the upgrade"
);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct PersistedPitrConfig {
    pub(crate) archive_interval_ms: u64,
    pub(crate) max_segment_bytes: u64,
    pub(crate) max_unarchived_bytes: u64,
    pub(crate) max_source_spool_bytes: u64,
}

impl PersistedPitrConfig {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.archive_interval_ms > 0,
            "PITR archive interval must be nonzero"
        );
        ensure!(
            self.max_segment_bytes > 0,
            "PITR segment limit must be nonzero"
        );
        ensure!(
            self.max_unarchived_bytes >= self.max_segment_bytes,
            "PITR unarchived limit is below segment limit"
        );
        ensure!(
            self.max_source_spool_bytes >= self.max_unarchived_bytes,
            "PITR source spool limit is below unarchived limit"
        );

        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) enum PersistedChainAnchor {
    Genesis {
        archive_epoch_id: [u8; 16],
    },
    Segment {
        segment_id: u64,
        wal_digest: [u8; 32],
        seal_digest: [u8; 32],
    },
    LogicalSegmentV9 {
        segment_id: u64,
        logical_anchor_digest: [u8; 32],
    },
}

impl PersistedChainAnchor {
    pub(crate) fn to_archive_chain_anchor(self) -> crate::pitr::ArchiveChainAnchor {
        match self {
            Self::Genesis { archive_epoch_id } => crate::pitr::ArchiveChainAnchor::Genesis {
                archive_epoch_id: crate::pitr::ArchiveEpochId(archive_epoch_id),
            },
            Self::Segment {
                segment_id,
                wal_digest,
                seal_digest,
            } => crate::pitr::ArchiveChainAnchor::LegacySegment(crate::pitr::SegmentAnchor {
                segment_id: crate::pitr::SegmentId(segment_id),
                wal_digest,
                seal_digest,
            }),
            Self::LogicalSegmentV9 {
                segment_id,
                logical_anchor_digest,
            } => crate::pitr::ArchiveChainAnchor::LogicalSegmentV9(crate::pitr::SegmentAnchorV9 {
                segment_id: crate::pitr::SegmentId(segment_id),
                logical_anchor_digest,
            }),
        }
    }

    pub(crate) fn from_archive_chain_anchor(anchor: crate::pitr::ArchiveChainAnchor) -> Self {
        match anchor {
            crate::pitr::ArchiveChainAnchor::Genesis { archive_epoch_id } => Self::Genesis {
                archive_epoch_id: archive_epoch_id.0,
            },
            crate::pitr::ArchiveChainAnchor::LegacySegment(segment) => Self::Segment {
                segment_id: segment.segment_id.0,
                wal_digest: segment.wal_digest,
                seal_digest: segment.seal_digest,
            },
            crate::pitr::ArchiveChainAnchor::LogicalSegmentV9(segment) => Self::LogicalSegmentV9 {
                segment_id: segment.segment_id.0,
                logical_anchor_digest: segment.logical_anchor_digest,
            },
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub(crate) struct PersistedRecordedAt {
    pub(crate) secs: i64,
    pub(crate) nanos: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct PersistedCommitAnchor {
    pub(crate) segment_id: u64,
    pub(crate) commit_ts: u64,
    pub(crate) recorded_at: PersistedRecordedAt,
    pub(crate) entry_digest: [u8; 32],
}

fn is_zero_u16(value: &u16) -> bool {
    *value == 0
}

fn is_zero_u8(value: &u8) -> bool {
    *value == 0
}

fn default_wal_lane_count() -> u8 {
    1
}

fn is_single_lane(value: &u8) -> bool {
    *value <= 1
}

/// Logical recovery boundary for an Active WAL.
///
/// This deliberately excludes the physical FRONTIER offset, generation, and
/// frame digest because Active recovery may relocate and rechain its frontier.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct ActiveBoundary {
    pub(crate) timeline_id: [u8; 16],
    pub(crate) archive_epoch_id: [u8; 16],
    pub(crate) segment_id: u64,
    pub(crate) incarnation: [u8; 16],
    /// Selects the logical prefix digest rule. Missing on pre-v10 boundaries,
    /// which are v7 because those manifest versions had no v8 writer.
    #[serde(default = "legacy_active_boundary_format")]
    pub(crate) wal_format: PitrWalFormat,
    /// Required V8 segment header feature flags (`bytes 6..8`). Legacy records
    /// without this field default to `0`.
    #[serde(default, skip_serializing_if = "is_zero_u16")]
    pub(crate) wal_header_flags: u16,
    /// Multi-lane V8 lane index (`byte 10` in WAL header, `byte 57` in seal header).
    /// Must be `0` unless `WAL_V8_HEADER_FLAG_MULTI_LANE` is set.
    #[serde(default, skip_serializing_if = "is_zero_u8")]
    pub(crate) lane_id: u8,
    /// Multi-lane V8 total lane count (`byte 11` in WAL header, `byte 58` in seal header).
    /// Must be `0` unless `WAL_V8_HEADER_FLAG_MULTI_LANE` is set.
    #[serde(default, skip_serializing_if = "is_zero_u8")]
    pub(crate) lane_count: u8,
    pub(crate) ticket_end: u64,
    pub(crate) durable_end: u64,
    pub(crate) last_commit_ts: u64,
    pub(crate) prefix_digest: [u8; 32],
}

impl ActiveBoundary {
    pub(crate) fn same_segment_identity(&self, other: &Self) -> bool {
        self.timeline_id == other.timeline_id
            && self.archive_epoch_id == other.archive_epoch_id
            && self.segment_id == other.segment_id
            && self.incarnation == other.incarnation
            && self.wal_format == other.wal_format
            && self.wal_header_flags == other.wal_header_flags
            && self.lane_id == other.lane_id
            && self.lane_count == other.lane_count
    }

    pub(crate) fn matches_v8_header_identity(
        &self,
        header: &crate::wal::v8::codec::WalV8Header,
    ) -> bool {
        self.wal_format == PitrWalFormat::V8
            && self.timeline_id == header.timeline_id.0
            && self.archive_epoch_id == header.archive_epoch_id.0
            && self.segment_id == header.segment_id.0
            && self.incarnation == header.incarnation
            && self.wal_header_flags == header.flags
            && self.lane_id == header.lane_id
            && self.lane_count == header.lane_count
    }

    pub(crate) fn matches_v9_header_identity(&self, header: &crate::wal::v9::WalV9Header) -> bool {
        self.wal_format == PitrWalFormat::V9
            && self.timeline_id == header.timeline_id.0
            && self.archive_epoch_id == header.archive_epoch_id.0
            && self.segment_id == header.segment_id.0
            && self.incarnation == header.incarnation
            && self.wal_header_flags == header.flags
            && self.lane_id == header.lane_id
            && self.lane_count == header.lane_count
    }

    pub(crate) fn matches_embedded_header_identity(
        &self,
        header: &crate::wal::v9::WalEmbeddedHeader,
    ) -> bool {
        match header {
            crate::wal::v9::WalEmbeddedHeader::V8(v8) => self.matches_v8_header_identity(v8),
            crate::wal::v9::WalEmbeddedHeader::V9(v9) => self.matches_v9_header_identity(v9),
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(
            matches!(
                self.wal_format,
                PitrWalFormat::V7 | PitrWalFormat::V8 | PitrWalFormat::V9
            ),
            "Active WAL boundary has no supported digest format"
        );
        match self.wal_format {
            PitrWalFormat::V8 => {
                ensure!(
                    self.wal_header_flags & !crate::wal::v8::codec::WAL_V8_HEADER_KNOWN_FLAGS == 0,
                    "Active WAL boundary carries unknown V8 header flags"
                );
                crate::wal::v8::codec::validate_wal_v8_lane_identity(
                    self.wal_header_flags,
                    self.lane_id,
                    self.lane_count,
                )?;
            }
            PitrWalFormat::V9 => {
                ensure!(
                    self.wal_header_flags & !crate::wal::v9::WAL_V9_HEADER_KNOWN_FLAGS == 0,
                    "Active WAL boundary carries unknown V9 header flags"
                );
                crate::wal::v8::codec::validate_wal_v8_lane_identity(
                    self.wal_header_flags,
                    self.lane_id,
                    self.lane_count,
                )?;
            }
            _ => {
                ensure!(
                    self.wal_header_flags == 0,
                    "non-V8 Active WAL boundary cannot carry V8 header flags"
                );
                ensure!(
                    self.lane_id == 0 && self.lane_count == 0,
                    "non-V8 Active WAL boundary cannot carry V8 lane identity"
                );
            }
        }
        ensure!(
            self.timeline_id != [0; 16],
            "Active WAL timeline identity is empty"
        );
        ensure!(
            self.archive_epoch_id != [0; 16],
            "Active WAL archive epoch identity is empty"
        );
        ensure!(
            self.incarnation != [0; 16],
            "Active WAL incarnation is empty"
        );
        ensure!(
            self.durable_end.is_multiple_of(4096),
            "Active WAL durable boundary is not frame aligned"
        );
        match self.ticket_end {
            0 => ensure!(
                self.durable_end == 4096 && self.last_commit_ts == 0,
                "empty Active WAL boundary is inconsistent"
            ),
            _ => ensure!(
                self.durable_end >= 3 * 4096 && self.last_commit_ts != 0,
                "nonempty Active WAL boundary is inconsistent"
            ),
        }

        Ok(())
    }
}

/// Physical recovery boundary for a Sealing or Sealed versioned WAL image.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct ImmutableBoundary {
    pub(crate) active: ActiveBoundary,
    pub(crate) sealed_end: u64,
    pub(crate) terminal_frontier_digest: [u8; 32],
    pub(crate) wal_digest: [u8; 32],
}

impl ImmutableBoundary {
    pub(crate) fn validate(&self) -> Result<()> {
        self.active.validate()?;
        let min_sealed_end = self
            .active
            .durable_end
            .checked_add(4096)
            .ok_or_else(|| anyhow::anyhow!("immutable WAL boundary overflows"))?;
        ensure!(
            self.sealed_end.is_multiple_of(4096) && self.sealed_end >= min_sealed_end,
            "immutable WAL boundary is inconsistent with its Active anchor"
        );
        if self.active.ticket_end == 0 {
            ensure!(
                self.sealed_end == min_sealed_end,
                "empty immutable WAL must end immediately after the generation-zero FRONTIER"
            );
        }

        Ok(())
    }
}

/// Logical frozen boundary captured for a V9 segment without scanning the WAL
/// file or computing whole-file SHA-256 during rotation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct LogicalFrozenBoundary {
    pub(crate) active: ActiveBoundary,
    pub(crate) sealed_end: u64,
    pub(crate) terminal_frontier_digest: [u8; 32],
    pub(crate) logical_anchor_digest: [u8; 32],
}

impl LogicalFrozenBoundary {
    pub(crate) fn to_logical_segment_anchor(self) -> crate::wal::v9::LogicalSegmentAnchor {
        crate::wal::v9::LogicalSegmentAnchor {
            segment_id: self.active.segment_id,
            incarnation: self.active.incarnation,
            ticket_end: self.active.ticket_end,
            durable_end: self.active.durable_end,
            last_commit_ts: self.active.last_commit_ts,
            prefix_digest: self.active.prefix_digest,
            terminal_frontier_digest: self.terminal_frontier_digest,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        self.active.validate()?;
        ensure!(
            self.active.wal_format == PitrWalFormat::V9,
            "logical frozen boundary requires V9 WAL format"
        );
        ensure!(
            self.active.prefix_digest != [0; 32],
            "logical frozen boundary prefix digest is empty"
        );
        ensure!(
            self.terminal_frontier_digest != [0; 32],
            "logical frozen boundary terminal frontier digest is empty"
        );
        ensure!(
            self.logical_anchor_digest != [0; 32],
            "logical frozen boundary anchor digest is empty"
        );
        let min_sealed_end = self
            .active
            .durable_end
            .checked_add(crate::wal::v9::WAL_V9_FRAME_LEN as u64)
            .ok_or_else(|| anyhow::anyhow!("logical frozen boundary overflows"))?;
        ensure!(
            self.sealed_end
                .is_multiple_of(crate::wal::v9::WAL_V9_FRAME_LEN as u64)
                && self.sealed_end == min_sealed_end
                && self.sealed_end <= crate::wal::MAX_WAL_FILE_SIZE,
            "logical frozen boundary sealed_end must equal durable_end + frame size"
        );

        Ok(())
    }

    pub(crate) fn verify_digest(&self, predecessor: PersistedChainAnchor) -> Result<()> {
        self.validate()?;
        let header = crate::wal::v9::WalV9Header {
            timeline_id: crate::pitr::TimelineId(self.active.timeline_id),
            archive_epoch_id: crate::pitr::ArchiveEpochId(self.active.archive_epoch_id),
            segment_id: crate::pitr::SegmentId(self.active.segment_id),
            predecessor: predecessor.to_archive_chain_anchor(),
            incarnation: self.active.incarnation,
            flags: self.active.wal_header_flags,
            lane_id: self.active.lane_id,
            lane_count: self.active.lane_count,
        };
        let expected = header.logical_anchor_digest(&self.to_logical_segment_anchor())?;
        ensure!(
            expected == self.logical_anchor_digest,
            "logical frozen boundary digest mismatch"
        );

        Ok(())
    }
}

/// Per-lane deterministic successor specification persisted in `V9FreezeStarted`
/// and `V9GenerationInstalled`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct V9LaneSuccessorPlan {
    pub(crate) lane_id: u8,
    pub(crate) frozen_segment_id: u64,
    pub(crate) successor_segment_id: u64,
    pub(crate) successor_incarnation: [u8; 16],
    pub(crate) successor_header_flags: u16,
}

/// Deterministic MemTable and WAL successor switch plan persisted across
/// `V9FreezeStarted` -> `V9GenerationInstalled` -> `NewPitrMemtable`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct V9SuccessorSwitchPlan {
    pub(crate) successor_memtable_id: usize,
    pub(crate) successor_base_segment_id: u64,
    pub(crate) lanes: BTreeMap<u8, V9LaneSuccessorPlan>,
}

impl V9SuccessorSwitchPlan {
    pub(crate) fn validate(&self, wal_lane_count: u8) -> Result<()> {
        ensure!(
            wal_lane_count >= 1,
            "V9 switch plan lane count must be >= 1"
        );
        ensure!(
            self.lanes.len() == usize::from(wal_lane_count),
            "V9 switch plan lane count mismatch"
        );
        let expect_multi_lane = wal_lane_count >= 2;
        let mut seen_frozen = HashSet::with_capacity(self.lanes.len());
        let mut seen_successors = HashSet::with_capacity(self.lanes.len());
        for lane_id in 0..wal_lane_count {
            let entry = self
                .lanes
                .get(&lane_id)
                .ok_or_else(|| anyhow::anyhow!("V9 switch plan is missing lane {lane_id}"))?;
            ensure!(
                entry.lane_id == lane_id,
                "V9 switch plan lane {lane_id} identity mismatch"
            );
            ensure!(
                entry.successor_segment_id > entry.frozen_segment_id,
                "V9 switch plan lane {lane_id} successor segment is not monotonic"
            );
            ensure!(
                seen_frozen.insert(entry.frozen_segment_id),
                "V9 switch plan reuses frozen segment ID"
            );
            ensure!(
                seen_successors.insert(entry.successor_segment_id),
                "V9 switch plan reuses successor segment ID"
            );
            ensure!(
                entry.successor_incarnation != [0; 16],
                "V9 switch plan lane {lane_id} incarnation is empty"
            );
            ensure!(
                entry.successor_header_flags & !crate::wal::v9::WAL_V9_HEADER_KNOWN_FLAGS == 0,
                "V9 switch plan lane {lane_id} carries unknown header flags"
            );
            let has_multi_lane_flag = entry.successor_header_flags
                & crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE
                != 0;
            ensure!(
                has_multi_lane_flag == expect_multi_lane,
                "V9 switch plan lane {lane_id} MULTI_LANE flag mismatch"
            );
        }
        ensure!(
            self.successor_base_segment_id == self.lanes[&0].successor_segment_id,
            "V9 switch plan successor_base_segment_id does not mirror lane 0"
        );

        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) enum CoverageBreakReason {
    RepositoryUnavailable,
    ArchiveFailure,
    ForcedDisable,
    PublicationUnknown,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct PersistedRecoveryGap {
    pub(crate) repository_id: [u8; 16],
    pub(crate) timeline_id: [u8; 16],
    pub(crate) archive_epoch_id: [u8; 16],
    pub(crate) after: PersistedChainAnchor,
    pub(crate) last_archived_commit_ts: Option<u64>,
    pub(crate) first_uncovered_commit_ts: Option<u64>,
    pub(crate) reason: CoverageBreakReason,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) enum PitrMode {
    Disabled,
    Enabling,
    Enabled,
    PublicationUncertain,
    ReconciliationRequired,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) enum ObligationState {
    Sealing,
    Sealed,
    Freezing,
    Frozen,
    Archiving,
    Archived,
    Reclaimable,
    Abandoned,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) enum PitrWalFormat {
    #[default]
    Unspecified,
    LegacyV5V6,
    V7,
    V8,
    V9,
}

fn legacy_active_boundary_format() -> PitrWalFormat {
    PitrWalFormat::V7
}

/// Per-lane archive progress watermark for multi-lane V8 PITR epochs.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct LaneArchiveWatermark {
    /// Highest actual write `commit_ts` durably archived on this lane.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) archived_max_commit_ts: Option<u64>,
    /// Highest `commit_ts` durably proven to have no omitted writes on this lane
    /// (advanced on idle lanes via coordinated rotations/barriers).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) archived_resolved_ts: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct PitrObligation {
    pub(crate) state: ObligationState,
    pub(crate) successor_segment_id: u64,
    pub(crate) logical_length: u64,
    /// Missing in legacy snapshots written before v7 obligations existed.
    /// It remains unspecified until the envelope version selects legacy
    /// snapshot migration; current snapshots must persist an explicit format.
    #[serde(default)]
    pub(crate) wal_format: PitrWalFormat,
    /// Frozen v7/v8 image authority captured before successor installation.
    /// Legacy v5/v6 obligations do not have this boundary.
    #[serde(default)]
    pub(crate) immutable_boundary: Option<ImmutableBoundary>,
    /// Lightweight logical frozen boundary captured for V9 obligations before
    /// truncation and successor installation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) v9_frozen_boundary: Option<LogicalFrozenBoundary>,
    /// Empty v7 successor identity durably chosen before sealing a legacy
    /// source for migration. Cleared when `SegmentSealed` publishes the handoff.
    /// Retained for cleanup if a coverage gap abandons the pending migration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) migration_successor_boundary: Option<ActiveBoundary>,
    /// Multi-lane V8 lane index that owns this segment obligation.
    #[serde(default, skip_serializing_if = "is_zero_u8")]
    pub(crate) lane_id: u8,
    /// Global commit high-water resolved by the coordinated multi-lane barrier
    /// that sealed this obligation (including when this lane was idle).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) sealed_resolved_commit_ts: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct PitrState {
    pub(crate) mode: PitrMode,
    pub(crate) database_timeline_id: Option<[u8; 16]>,
    pub(crate) repository_id: Option<[u8; 16]>,
    pub(crate) timeline_id: Option<[u8; 16]>,
    pub(crate) archive_epoch_id: Option<[u8; 16]>,
    pub(crate) config: Option<PersistedPitrConfig>,
    pub(crate) active_segment_id: Option<u64>,
    /// Logical durable floor for an Active versioned WAL. This excludes physical
    /// FRONTIER identity so recovery may relocate and rechain the marker.
    #[serde(default)]
    pub(crate) active_boundary: Option<ActiveBoundary>,
    /// Configured WAL lane count for the active epoch (`1` for legacy single-lane).
    #[serde(
        default = "default_wal_lane_count",
        skip_serializing_if = "is_single_lane"
    )]
    pub(crate) wal_lane_count: u8,
    /// Per-lane Active WAL boundaries keyed by `lane_id` (`0..wal_lane_count`).
    /// For single-lane epochs, lane `0` mirrors `active_boundary`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) lane_boundaries: BTreeMap<u8, ActiveBoundary>,
    /// Per-lane predecessor chain anchors keyed by `lane_id` (`0..wal_lane_count`).
    /// Omitted on the wire for single-lane epochs (`wal_lane_count == 1`); for
    /// multi-lane epochs, lane `0` mirrors `predecessor_anchor`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) lane_predecessor_anchors: BTreeMap<u8, PersistedChainAnchor>,
    /// Per-lane logical anchors of the most recently reclaimed V9 obligation,
    /// preserving the authoritative chain base after old obligations are pruned.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) lane_reclaimed_anchors: BTreeMap<u8, PersistedChainAnchor>,
    /// Per-lane archive watermarks keyed by `lane_id` (`0..wal_lane_count`).
    /// Omitted on the wire for single-lane epochs (`wal_lane_count == 1`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) lane_archive_watermarks: BTreeMap<u8, LaneArchiveWatermark>,
    pub(crate) next_segment_id: u64,
    pub(crate) epoch_genesis_anchor: Option<PersistedChainAnchor>,
    pub(crate) predecessor_anchor: Option<PersistedChainAnchor>,
    pub(crate) last_recorded_at: Option<PersistedRecordedAt>,
    pub(crate) last_commit_anchor: Option<PersistedCommitAnchor>,
    pub(crate) obligations: BTreeMap<u64, PitrObligation>,
    pub(crate) uncertain_segment_id: Option<u64>,
    pub(crate) recovery_gap: Option<PersistedRecoveryGap>,
    /// Pending deterministic switch plan captured by `V9FreezeStarted` and
    /// cleared when `V9GenerationInstalled` commits (or `CoverageGap` abandons).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) v9_pending_switch_plan: Option<V9SuccessorSwitchPlan>,
    /// Most recently installed V9 switch plan, used to idempotently reconcile
    /// `ManifestRecord::NewPitrMemtable` across crashes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) v9_installed_switch_plan: Option<V9SuccessorSwitchPlan>,
    /// Recovery-only marker for pre-v9 manifests that could omit the initial
    /// boundary of a v7 successor. Never serialized into a new snapshot.
    #[serde(skip)]
    pub(crate) legacy_v7_boundary_recovery: bool,
}

impl Default for PitrState {
    fn default() -> Self {
        Self {
            mode: PitrMode::Disabled,
            database_timeline_id: None,
            repository_id: None,
            timeline_id: None,
            archive_epoch_id: None,
            config: None,
            active_segment_id: None,
            active_boundary: None,
            wal_lane_count: 1,
            lane_boundaries: BTreeMap::new(),
            lane_predecessor_anchors: BTreeMap::new(),
            lane_reclaimed_anchors: BTreeMap::new(),
            lane_archive_watermarks: BTreeMap::new(),
            next_segment_id: 0,
            epoch_genesis_anchor: None,
            predecessor_anchor: None,
            last_recorded_at: None,
            last_commit_anchor: None,
            obligations: BTreeMap::new(),
            uncertain_segment_id: None,
            recovery_gap: None,
            v9_pending_switch_plan: None,
            v9_installed_switch_plan: None,
            legacy_v7_boundary_recovery: false,
        }
    }
}

impl PitrState {
    /// Populate `lane_boundaries[0]` from a legacy single-lane `active_boundary`
    /// when upgrading from a pre-v11 snapshot that omitted `lane_boundaries`,
    /// and populate per-lane Genesis predecessor anchors when upgrading from a
    /// pre-M2 multi-lane M1 snapshot that omitted `lane_predecessor_anchors`.
    pub(crate) fn normalize_legacy_lane_boundaries(&mut self) {
        if self.wal_lane_count == 1
            && self.lane_boundaries.is_empty()
            && let Some(boundary) = self.active_boundary
        {
            self.lane_boundaries.insert(0, boundary);
        }
        if self.wal_lane_count > 1
            && self.lane_predecessor_anchors.is_empty()
            && !matches!(self.mode, PitrMode::Disabled | PitrMode::Enabling)
            && self.obligations.is_empty()
            && let Some(genesis) = self.epoch_genesis_anchor
            && self.predecessor_anchor == Some(genesis)
        {
            self.lane_predecessor_anchors = (0..self.wal_lane_count)
                .map(|lane_id| (lane_id, genesis))
                .collect();
        }
    }

    #[allow(dead_code)]
    pub(crate) fn lane_active_segment_id(&self, lane_id: u8) -> Option<u64> {
        self.lane_boundaries
            .get(&lane_id)
            .map(|boundary| boundary.segment_id)
            .or_else(|| {
                (self.wal_lane_count == 1 && lane_id == 0)
                    .then_some(self.active_segment_id)
                    .flatten()
            })
    }

    #[allow(dead_code)]
    pub(crate) fn lane_predecessor_anchor(&self, lane_id: u8) -> Option<PersistedChainAnchor> {
        if self.wal_lane_count == 1 {
            return (lane_id == 0).then_some(self.predecessor_anchor).flatten();
        }
        self.lane_predecessor_anchors.get(&lane_id).copied()
    }

    /// Global non-barrier safe-restore watermark for a multi-lane V8 PITR epoch:
    /// `min_{l in 0..L}(lane.archived_resolved_ts)`. Returns `None` if single-lane
    /// or if any lane has not yet durably archived a resolved timestamp.
    pub(crate) fn multi_lane_safe_archived_commit_ts(&self) -> Option<u64> {
        if self.wal_lane_count <= 1 {
            return None;
        }
        let mut safe_ts: Option<u64> = None;
        for lane_id in 0..self.wal_lane_count {
            let resolved = self
                .lane_archive_watermarks
                .get(&lane_id)
                .and_then(|wm| wm.archived_resolved_ts)?;
            safe_ts = Some(safe_ts.map_or(resolved, |cur| cur.min(resolved)));
        }
        safe_ts
    }

    #[allow(dead_code)]
    pub(crate) fn active_lane_segment_ids(&self) -> Vec<(u8, u64)> {
        if self.wal_lane_count == 1 && self.lane_boundaries.is_empty() {
            return self
                .active_segment_id
                .map(|segment_id| vec![(0, segment_id)])
                .unwrap_or_default();
        }
        self.lane_boundaries
            .iter()
            .map(|(&lane_id, boundary)| (lane_id, boundary.segment_id))
            .collect()
    }

    pub(crate) fn set_single_lane_active_boundary(&mut self, boundary: Option<ActiveBoundary>) {
        self.active_boundary = boundary;
        self.sync_single_lane_boundary();
    }

    fn sync_single_lane_boundary(&mut self) {
        self.lane_boundaries.clear();
        if let Some(boundary) = self.active_boundary {
            self.lane_boundaries.insert(0, boundary);
        }
    }

    pub(crate) fn validate_for_status(&self) -> Result<()> {
        self.validate()
    }

    /// Validate a persisted snapshot while allowing the one pre-boundary v7
    /// handoff shape written by older v8 engines. Recovery must bind that state
    /// to the actual successor WAL header and reconstruct its empty boundary
    /// before exposing the database for use.
    pub(crate) fn validate_for_snapshot_recovery(&mut self) -> Result<bool> {
        let missing_legacy_boundary =
            self.legacy_v7_boundary_recovery || self.has_legacy_v7_successor_without_boundary();
        self.validate_with_legacy_boundary(missing_legacy_boundary)?;
        self.legacy_v7_boundary_recovery = missing_legacy_boundary;

        Ok(missing_legacy_boundary)
    }

    pub(crate) fn needs_legacy_v7_boundary_recovery(&self) -> bool {
        self.legacy_v7_boundary_recovery || self.has_legacy_v7_successor_without_boundary()
    }

    pub(crate) fn has_legacy_v7_successor_without_boundary(&self) -> bool {
        self.active_boundary.is_none()
            && matches!(
                self.mode,
                PitrMode::Enabled | PitrMode::PublicationUncertain
            )
            && self.active_segment_id.is_some_and(|active_segment_id| {
                self.obligations.values().any(|obligation| {
                    obligation.successor_segment_id == active_segment_id
                        && obligation.wal_format == PitrWalFormat::V7
                        && matches!(
                            obligation.state,
                            ObligationState::Sealed
                                | ObligationState::Archived
                                | ObligationState::Reclaimable
                        )
                })
            })
    }

    fn validate(&self) -> Result<()> {
        self.validate_with_legacy_boundary(false)
    }

    fn validate_with_legacy_boundary(&self, allow_legacy_boundary: bool) -> Result<()> {
        ensure!(
            allow_legacy_boundary || !self.legacy_v7_boundary_recovery,
            "legacy v7 Active boundary has not been verified against its WAL header"
        );
        ensure!(
            self.wal_lane_count >= 1,
            "PITR wal_lane_count must be at least 1"
        );
        ensure!(
            self.database_timeline_id.is_none_or(|id| id != [0; 16]),
            "database timeline identity is empty"
        );
        if self.mode == PitrMode::Disabled {
            let is_legacy = self.database_timeline_id.is_none();
            ensure!(
                self.active_segment_id.is_none()
                    && self.active_boundary.is_none()
                    && self.lane_boundaries.is_empty()
                    && self.lane_predecessor_anchors.is_empty()
                    && self.lane_reclaimed_anchors.is_empty()
                    && self.lane_archive_watermarks.is_empty()
                    && self.wal_lane_count == 1
                    && self.obligations.is_empty()
                    && self.uncertain_segment_id.is_none()
                    && self.v9_pending_switch_plan.is_none()
                    && self.v9_installed_switch_plan.is_none(),
                "disabled PITR state is not canonical"
            );
            if is_legacy {
                ensure!(
                    self == &Self::default(),
                    "legacy disabled PITR state is not empty"
                );
                return Ok(());
            }
            if self.repository_id.is_none() {
                ensure!(
                    self.timeline_id.is_none()
                        && self.archive_epoch_id.is_none()
                        && self.config.is_none()
                        && self.active_boundary.is_none()
                        && self.next_segment_id == 0
                        && self.epoch_genesis_anchor.is_none()
                        && self.predecessor_anchor.is_none()
                        && self.last_recorded_at.is_none()
                        && self.last_commit_anchor.is_none()
                        && self.recovery_gap.is_none(),
                    "recovery-only disabled PITR state retains source lifecycle"
                );
                return Ok(());
            }
        }
        ensure!(
            self.repository_id.is_some_and(|id| id != [0; 16]),
            "PITR state is missing repository identity"
        );
        ensure!(
            self.timeline_id.is_some_and(|id| id != [0; 16]),
            "PITR state is missing timeline identity"
        );
        ensure!(
            self.timeline_id == self.database_timeline_id,
            "PITR epoch changes the database timeline"
        );
        ensure!(
            self.archive_epoch_id.is_some_and(|id| id != [0; 16]),
            "PITR state is missing archive epoch identity"
        );
        self.config
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR state is missing config"))?
            .validate()?;
        ensure!(
            matches!(self.epoch_genesis_anchor, Some(PersistedChainAnchor::Genesis { archive_epoch_id }) if Some(archive_epoch_id) == self.archive_epoch_id),
            "PITR epoch genesis anchor is invalid"
        );

        if self.mode == PitrMode::Enabling {
            ensure!(
                self.active_segment_id.is_none()
                    && self.active_boundary.is_none()
                    && self.lane_boundaries.is_empty()
                    && self.lane_predecessor_anchors.is_empty()
                    && self.lane_reclaimed_anchors.is_empty()
                    && self.lane_archive_watermarks.is_empty()
                    && self.wal_lane_count >= 1
                    && self.obligations.is_empty()
                    && self.v9_pending_switch_plan.is_none()
                    && self.v9_installed_switch_plan.is_none(),
                "enabling PITR state has live segments"
            );
            ensure!(
                self.predecessor_anchor == self.epoch_genesis_anchor,
                "enabling PITR predecessor is not Genesis"
            );
            if self.wal_lane_count == 1 {
                ensure!(
                    self.next_segment_id == 0,
                    "enabling PITR state has segment high-water"
                );
            }
            ensure!(
                self.last_recorded_at.is_none() && self.last_commit_anchor.is_none(),
                "enabling PITR state has commit high-water"
            );
            ensure!(
                self.uncertain_segment_id.is_none() && self.recovery_gap.is_none(),
                "enabling PITR state has terminal metadata"
            );
        } else if self.mode == PitrMode::Disabled {
            ensure!(
                self.predecessor_anchor.is_some() && self.next_segment_id > 0,
                "disabled PITR state is missing its last segment boundary"
            );
        } else {
            let active = self
                .active_segment_id
                .ok_or_else(|| anyhow::anyhow!("active PITR epoch is missing active segment"))?;
            ensure!(
                active < self.next_segment_id,
                "active segment exceeds segment high-water"
            );
            ensure!(
                self.predecessor_anchor.is_some(),
                "active PITR epoch is missing predecessor anchor"
            );
            if let Some(
                PersistedChainAnchor::Segment { segment_id, .. }
                | PersistedChainAnchor::LogicalSegmentV9 { segment_id, .. },
            ) = self.predecessor_anchor
            {
                ensure!(
                    segment_id < active,
                    "active PITR predecessor is not before the active segment"
                );
            }
            if self.wal_lane_count == 1 {
                ensure!(
                    self.lane_predecessor_anchors.is_empty()
                        && self.lane_archive_watermarks.is_empty(),
                    "single-lane PITR state cannot carry multi-lane anchors or archive watermarks"
                );
                if let Some(boundary) = self.active_boundary {
                    ensure!(
                        boundary.wal_header_flags
                            & crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE
                            == 0,
                        "single-lane PITR state cannot carry MULTI_LANE flag"
                    );
                    if !self.lane_boundaries.is_empty() {
                        ensure!(
                            self.lane_boundaries.len() == 1
                                && self.lane_boundaries.get(&0) == Some(&boundary),
                            "single-lane PITR lane_boundaries does not match active_boundary"
                        );
                    }
                    if matches!(
                        self.predecessor_anchor,
                        Some(PersistedChainAnchor::LogicalSegmentV9 { .. })
                    ) {
                        ensure!(
                            boundary.wal_format == PitrWalFormat::V9,
                            "single-lane PITR state cannot downgrade from V9"
                        );
                    }
                    if boundary.wal_format == PitrWalFormat::V8
                        && boundary.ticket_end == 0
                        && let Some(anchor @ PersistedChainAnchor::Segment { .. }) =
                            self.predecessor_anchor
                    {
                        validate_v8_empty_successor_prefix_binding(boundary, anchor, "v8 active")?;
                    }
                    if boundary.wal_format == PitrWalFormat::V9
                        && boundary.ticket_end == 0
                        && let Some(
                            anchor @ (PersistedChainAnchor::Segment { .. }
                            | PersistedChainAnchor::LogicalSegmentV9 { .. }),
                        ) = self.predecessor_anchor
                    {
                        validate_v9_empty_successor_prefix_binding(boundary, anchor, "v9 active")?;
                    }
                } else {
                    ensure!(
                        self.lane_boundaries.is_empty(),
                        "single-lane PITR state retains lane_boundaries without active_boundary"
                    );
                    ensure!(
                        !matches!(
                            self.predecessor_anchor,
                            Some(PersistedChainAnchor::LogicalSegmentV9 { .. })
                        ),
                        "single-lane V9 predecessor requires an Active V9 boundary"
                    );
                }
            } else {
                ensure!(
                    self.lane_boundaries.len() == usize::from(self.wal_lane_count),
                    "multi-lane PITR lane_boundaries count does not match wal_lane_count"
                );
                ensure!(
                    self.lane_predecessor_anchors.len() == usize::from(self.wal_lane_count),
                    "multi-lane PITR lane_predecessor_anchors count does not match wal_lane_count"
                );
                for (&lane_id, &anchor) in &self.lane_reclaimed_anchors {
                    ensure!(
                        lane_id < self.wal_lane_count,
                        "multi-lane PITR lane_reclaimed_anchors lane_id {lane_id} out of range"
                    );
                    ensure!(
                        matches!(
                            anchor,
                            PersistedChainAnchor::LogicalSegmentV9 {
                                logical_anchor_digest,
                                ..
                            } if logical_anchor_digest != [0; 32]
                        ),
                        "multi-lane PITR lane_reclaimed_anchors requires nonzero LogicalSegmentV9 anchor"
                    );
                }
                ensure!(
                    self.predecessor_anchor == self.lane_predecessor_anchors.get(&0).copied(),
                    "multi-lane PITR predecessor_anchor does not mirror lane 0"
                );
                let mut seen_segment_ids = HashSet::new();
                let mut seen_predecessor_segments = HashSet::new();
                for lane_id in 0..self.wal_lane_count {
                    let boundary = *self.lane_boundaries.get(&lane_id).ok_or_else(|| {
                        anyhow::anyhow!(
                            "multi-lane PITR state is missing lane {lane_id} Active boundary"
                        )
                    })?;
                    boundary.validate()?;
                    ensure!(
                        matches!(boundary.wal_format, PitrWalFormat::V8 | PitrWalFormat::V9)
                            && boundary.wal_header_flags
                                & crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE
                                != 0,
                        "multi-lane PITR Active boundary must use multi-lane V8 or V9 format"
                    );
                    ensure!(
                        boundary.lane_id == lane_id && boundary.lane_count == self.wal_lane_count,
                        "multi-lane PITR Active boundary lane identity mismatch"
                    );
                    ensure!(
                        Some(boundary.timeline_id) == self.timeline_id
                            && Some(boundary.archive_epoch_id) == self.archive_epoch_id,
                        "multi-lane PITR Active boundary does not match epoch identity"
                    );
                    ensure!(
                        boundary.segment_id < self.next_segment_id,
                        "multi-lane PITR Active boundary segment exceeds segment high-water"
                    );
                    ensure!(
                        seen_segment_ids.insert(boundary.segment_id),
                        "multi-lane PITR Active boundaries reuse segment ID"
                    );
                    let anchor = *self.lane_predecessor_anchors.get(&lane_id).ok_or_else(|| {
                        anyhow::anyhow!(
                            "multi-lane PITR state is missing lane {lane_id} predecessor anchor"
                        )
                    })?;
                    match anchor {
                        PersistedChainAnchor::Genesis { .. } => {
                            ensure!(
                                Some(anchor) == self.epoch_genesis_anchor,
                                "multi-lane PITR lane {lane_id} Genesis anchor mismatch"
                            );
                        }
                        PersistedChainAnchor::Segment {
                            segment_id,
                            wal_digest,
                            ..
                        } => {
                            ensure!(
                                segment_id < boundary.segment_id,
                                "multi-lane PITR lane {lane_id} predecessor is not before active segment"
                            );
                            ensure!(
                                seen_predecessor_segments.insert(segment_id),
                                "multi-lane PITR lanes reuse predecessor segment ID"
                            );
                            if let Some(obligation) = self.obligations.get(&segment_id) {
                                ensure!(
                                    obligation.lane_id == lane_id
                                        && obligation.state != ObligationState::Sealing
                                        && obligation
                                            .immutable_boundary
                                            .is_some_and(|imm| imm.wal_digest == wal_digest)
                                        && obligation.successor_segment_id == boundary.segment_id,
                                    "multi-lane PITR lane {lane_id} predecessor anchor disagrees with obligation"
                                );
                            }
                            if boundary.ticket_end == 0 {
                                match boundary.wal_format {
                                    PitrWalFormat::V8 => {
                                        validate_v8_empty_successor_prefix_binding(
                                            boundary,
                                            anchor,
                                            "multi-lane active",
                                        )?;
                                    }
                                    PitrWalFormat::V9 => {
                                        validate_v9_empty_successor_prefix_binding(
                                            boundary,
                                            anchor,
                                            "multi-lane v9 active",
                                        )?;
                                    }
                                    _ => {}
                                }
                            }
                        }
                        PersistedChainAnchor::LogicalSegmentV9 {
                            segment_id,
                            logical_anchor_digest,
                        } => {
                            ensure!(
                                boundary.wal_format == PitrWalFormat::V9,
                                "multi-lane PITR lane {lane_id} cannot downgrade from V9"
                            );
                            ensure!(
                                segment_id < boundary.segment_id,
                                "multi-lane PITR lane {lane_id} V9 predecessor is not before active segment"
                            );
                            ensure!(
                                seen_predecessor_segments.insert(segment_id),
                                "multi-lane PITR lanes reuse predecessor segment ID"
                            );
                            if let Some(obligation) = self.obligations.get(&segment_id) {
                                ensure!(
                                    obligation.lane_id == lane_id
                                        && obligation.wal_format == PitrWalFormat::V9
                                        && obligation.state != ObligationState::Freezing
                                        && obligation.v9_frozen_boundary.is_some_and(|frozen| {
                                            frozen.logical_anchor_digest == logical_anchor_digest
                                        })
                                        && obligation.successor_segment_id == boundary.segment_id,
                                    "multi-lane PITR lane {lane_id} V9 predecessor anchor disagrees with obligation"
                                );
                            }
                            if boundary.ticket_end == 0 {
                                validate_v9_empty_successor_prefix_binding(
                                    boundary,
                                    anchor,
                                    "multi-lane v9 active",
                                )?;
                            }
                        }
                    }
                    if let Some(obligation) = self.obligations.get(&boundary.segment_id) {
                        ensure!(
                            obligation.lane_id == lane_id,
                            "multi-lane PITR Active boundary obligation belongs to wrong lane"
                        );
                        ensure!(
                            matches!(
                                obligation.state,
                                ObligationState::Sealing | ObligationState::Freezing
                            ) || (self.mode == PitrMode::ReconciliationRequired
                                && obligation.state == ObligationState::Abandoned),
                            "Active WAL boundary has an incompatible segment obligation"
                        );
                        if obligation.wal_format == PitrWalFormat::V9 {
                            let frozen = obligation.v9_frozen_boundary.ok_or_else(|| {
                                anyhow::anyhow!(
                                    "Active V9 freezing obligation is missing its frozen boundary"
                                )
                            })?;
                            frozen.validate()?;
                            ensure!(
                                frozen.active == boundary
                                    && frozen.sealed_end == obligation.logical_length,
                                "Active V9 freezing obligation disagrees with its durable boundary"
                            );
                            frozen.verify_digest(anchor)?;
                        } else {
                            let immutable = obligation.immutable_boundary.ok_or_else(|| {
                                anyhow::anyhow!(
                                    "Active versioned sealing obligation is missing its immutable boundary"
                                )
                            })?;
                            immutable.validate()?;
                            ensure!(
                                immutable.active == boundary
                                    && immutable.active.wal_format == obligation.wal_format
                                    && immutable.sealed_end == obligation.logical_length,
                                "Active sealing obligation disagrees with its durable boundary"
                            );
                            validate_active_sealing_length(boundary, obligation.logical_length)?;
                        }
                    }
                }
                let sealing_count = self
                    .obligations
                    .values()
                    .filter(|obligation| obligation.state == ObligationState::Sealing)
                    .count();
                let freezing_count = self
                    .obligations
                    .values()
                    .filter(|obligation| obligation.state == ObligationState::Freezing)
                    .count();
                ensure!(
                    !(sealing_count > 0 && freezing_count > 0),
                    "multi-lane PITR state cannot mix Sealing and Freezing obligations"
                );
                ensure!(
                    sealing_count == 0 || sealing_count == usize::from(self.wal_lane_count),
                    "multi-lane PITR state has an incomplete coordinated sealing set"
                );
                ensure!(
                    freezing_count == 0 || freezing_count == usize::from(self.wal_lane_count),
                    "multi-lane PITR state has an incomplete coordinated V9 freezing set"
                );
                if sealing_count > 0 {
                    for (&lane_id, &boundary) in &self.lane_boundaries {
                        ensure!(
                            self.obligations.get(&boundary.segment_id).is_some_and(|o| {
                                o.state == ObligationState::Sealing && o.lane_id == lane_id
                            }),
                            "multi-lane PITR coordinated sealing omits active lane {lane_id}"
                        );
                    }
                }
                if freezing_count > 0 {
                    for (&lane_id, &boundary) in &self.lane_boundaries {
                        ensure!(
                            self.obligations.get(&boundary.segment_id).is_some_and(|o| {
                                o.state == ObligationState::Freezing && o.lane_id == lane_id
                            }),
                            "multi-lane PITR coordinated V9 freezing omits active lane {lane_id}"
                        );
                    }
                }
                ensure!(
                    self.active_boundary == self.lane_boundaries.get(&0).copied(),
                    "multi-lane PITR active_boundary does not mirror lane 0"
                );
                ensure!(
                    self.active_segment_id == self.lane_boundaries.get(&0).map(|b| b.segment_id),
                    "multi-lane PITR active_segment_id does not mirror lane 0"
                );
            }
        }
        if let Some(boundary) = self.active_boundary {
            boundary.validate()?;
            ensure!(
                self.mode != PitrMode::Disabled && self.mode != PitrMode::Enabling,
                "inactive PITR state retains an Active WAL boundary"
            );
            ensure!(
                Some(boundary.timeline_id) == self.timeline_id
                    && Some(boundary.archive_epoch_id) == self.archive_epoch_id
                    && Some(boundary.segment_id) == self.active_segment_id,
                "Active WAL boundary does not match the PITR frontier"
            );
            ensure!(
                self.wal_lane_count > 1
                    || boundary.ticket_end == 0
                    || self
                        .last_commit_anchor
                        .is_none_or(|anchor| boundary.last_commit_ts > anchor.commit_ts),
                "Active WAL commit boundary does not advance the sealed high-water"
            );
            if let Some(obligation) = self.obligations.get(&boundary.segment_id) {
                ensure!(
                    matches!(
                        obligation.state,
                        ObligationState::Sealing | ObligationState::Freezing
                    ) || (self.mode == PitrMode::ReconciliationRequired
                        && obligation.state == ObligationState::Abandoned),
                    "Active WAL boundary has an incompatible segment obligation"
                );
                if obligation.wal_format == PitrWalFormat::V9 {
                    let frozen = obligation.v9_frozen_boundary.ok_or_else(|| {
                        anyhow::anyhow!(
                            "Active V9 freezing obligation is missing its frozen boundary"
                        )
                    })?;
                    frozen.validate()?;
                    ensure!(
                        frozen.active == boundary && frozen.sealed_end == obligation.logical_length,
                        "Active V9 freezing obligation disagrees with its durable boundary"
                    );
                } else {
                    let immutable = obligation.immutable_boundary.ok_or_else(|| {
                        anyhow::anyhow!(
                            "Active versioned sealing obligation is missing its immutable boundary"
                        )
                    })?;
                    immutable.validate()?;
                    ensure!(
                        immutable.active == boundary
                            && immutable.active.wal_format == obligation.wal_format
                            && immutable.sealed_end == obligation.logical_length,
                        "Active sealing obligation disagrees with its durable boundary"
                    );
                    validate_active_sealing_length(boundary, obligation.logical_length)?;
                }
            }
        }
        let total_freezing_count = self
            .obligations
            .values()
            .filter(|obligation| obligation.state == ObligationState::Freezing)
            .count();
        ensure!(
            self.v9_pending_switch_plan.is_some() == (total_freezing_count > 0),
            "V9 pending switch plan does not match Freezing obligations"
        );
        if let Some(plan) = &self.v9_pending_switch_plan {
            plan.validate(self.wal_lane_count)?;
            ensure!(
                total_freezing_count == usize::from(self.wal_lane_count),
                "V9 pending switch plan does not cover every lane"
            );
            for lane_id in 0..self.wal_lane_count {
                let plan_lane = plan.lanes[&lane_id];
                let active_boundary = if self.wal_lane_count > 1 {
                    self.lane_boundaries.get(&lane_id).copied()
                } else {
                    self.active_boundary
                }
                .ok_or_else(|| {
                    anyhow::anyhow!("V9 pending switch plan lane {lane_id} lacks Active boundary")
                })?;
                ensure!(
                    active_boundary.wal_format == PitrWalFormat::V9
                        && active_boundary.segment_id == plan_lane.frozen_segment_id,
                    "V9 pending switch plan lane {lane_id} disagrees with Active boundary"
                );
                let ob = self
                    .obligations
                    .get(&plan_lane.frozen_segment_id)
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "V9 pending switch plan lane {lane_id} lacks Freezing obligation"
                        )
                    })?;
                ensure!(
                    ob.state == ObligationState::Freezing
                        && ob.wal_format == PitrWalFormat::V9
                        && ob.lane_id == lane_id
                        && ob.successor_segment_id == plan_lane.successor_segment_id,
                    "V9 pending switch plan lane {lane_id} disagrees with Freezing obligation"
                );
                if self.wal_lane_count == 1
                    && let Some(predecessor) = self.predecessor_anchor
                    && let Some(frozen) = ob.v9_frozen_boundary
                {
                    frozen.verify_digest(predecessor)?;
                }
            }
        }
        if let Some(plan) = &self.v9_installed_switch_plan {
            plan.validate(self.wal_lane_count)?;
            ensure!(
                !matches!(self.mode, PitrMode::Disabled | PitrMode::Enabling),
                "V9 installed switch plan cannot exist in {:?} mode",
                self.mode
            );
            ensure!(
                self.active_segment_id == Some(plan.successor_base_segment_id),
                "V9 installed switch plan base segment disagrees with active_segment_id"
            );
            for lane_id in 0..self.wal_lane_count {
                let plan_lane = plan.lanes[&lane_id];
                let active_boundary = if self.wal_lane_count > 1 {
                    self.lane_boundaries.get(&lane_id).copied()
                } else {
                    self.active_boundary
                }
                .ok_or_else(|| {
                    anyhow::anyhow!("V9 installed switch plan lane {lane_id} lacks Active boundary")
                })?;
                ensure!(
                    active_boundary.wal_format == PitrWalFormat::V9
                        && active_boundary.segment_id == plan_lane.successor_segment_id
                        && active_boundary.incarnation == plan_lane.successor_incarnation
                        && active_boundary.wal_header_flags == plan_lane.successor_header_flags,
                    "V9 installed switch plan lane {lane_id} disagrees with Active boundary"
                );
                let predecessor = if self.wal_lane_count > 1 {
                    self.lane_predecessor_anchors.get(&lane_id).copied()
                } else {
                    self.predecessor_anchor
                };
                ensure!(
                    matches!(
                        predecessor,
                        Some(PersistedChainAnchor::LogicalSegmentV9 { segment_id, .. })
                            if segment_id == plan_lane.frozen_segment_id
                    ),
                    "V9 installed switch plan lane {lane_id} disagrees with predecessor anchor"
                );
                if let Some(ob) = self.obligations.get(&plan_lane.frozen_segment_id) {
                    ensure!(
                        ob.lane_id == lane_id
                            && ob.wal_format == PitrWalFormat::V9
                            && ob.successor_segment_id == plan_lane.successor_segment_id
                            && ob.state != ObligationState::Freezing,
                        "V9 installed switch plan lane {lane_id} disagrees with retained predecessor obligation"
                    );
                }
            }
        }
        if let Some(active_segment_id) = self.active_segment_id {
            ensure!(
                self.obligations.values().all(|obligation| {
                    obligation.successor_segment_id != active_segment_id
                        || !matches!(
                            obligation.wal_format,
                            PitrWalFormat::V7 | PitrWalFormat::V8 | PitrWalFormat::V9
                        )
                        || self.active_boundary.is_some()
                }) || (allow_legacy_boundary && self.has_legacy_v7_successor_without_boundary()),
                "active versioned successor is missing its Active WAL boundary"
            );
        }
        ensure!(
            self.mode == PitrMode::PublicationUncertain || self.uncertain_segment_id.is_none(),
            "non-uncertain PITR state retains uncertainty"
        );
        if self.mode == PitrMode::PublicationUncertain {
            let segment = self
                .uncertain_segment_id
                .ok_or_else(|| anyhow::anyhow!("publication uncertainty is missing segment"))?;
            ensure!(
                self.obligations.get(&segment).is_some_and(|value| matches!(
                    value.state,
                    ObligationState::Sealed | ObligationState::Frozen | ObligationState::Archiving
                )),
                "uncertain segment is not sealed or frozen"
            );
        }
        ensure!(
            matches!(
                self.mode,
                PitrMode::ReconciliationRequired | PitrMode::Disabled
            ) || self.recovery_gap.is_none(),
            "non-reconciliation PITR state retains gap"
        );
        if self.mode == PitrMode::ReconciliationRequired || self.recovery_gap.is_some() {
            let gap = self
                .recovery_gap
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("reconciliation state is missing gap"))?;
            ensure!(
                Some(gap.repository_id) == self.repository_id
                    && Some(gap.timeline_id) == self.timeline_id
                    && Some(gap.archive_epoch_id) == self.archive_epoch_id,
                "recovery gap identity mismatch"
            );
            ensure!(
                Some(gap.after) == self.predecessor_anchor,
                "recovery gap chain anchor mismatch"
            );
            if let (Some(archived), Some(uncovered)) =
                (gap.last_archived_commit_ts, gap.first_uncovered_commit_ts)
            {
                ensure!(
                    uncovered > archived,
                    "recovery gap commit range is inverted"
                );
            }
            if let (Some(archived), Some(anchor)) =
                (gap.last_archived_commit_ts, self.last_commit_anchor)
            {
                ensure!(
                    archived <= anchor.commit_ts,
                    "recovery gap exceeds commit high-water"
                );
            }
            if let Some(boundary) = self.active_boundary
                && boundary.ticket_end != 0
            {
                ensure!(
                    gap.first_uncovered_commit_ts
                        .is_some_and(|first| first != 0 && first <= boundary.last_commit_ts),
                    "recovery gap omits known uncovered Active WAL commits"
                );
            }
            for boundary in self.lane_boundaries.values() {
                if boundary.ticket_end != 0 {
                    ensure!(
                        gap.first_uncovered_commit_ts
                            .is_some_and(|first| first != 0 && first <= boundary.last_commit_ts),
                        "recovery gap omits known uncovered Active WAL commits"
                    );
                }
            }
            ensure!(
                self.obligations.values().all(|obligation| matches!(
                    obligation.state,
                    ObligationState::Archived
                        | ObligationState::Reclaimable
                        | ObligationState::Abandoned
                )),
                "reconciliation state retains an unclassified archive obligation"
            );
        }
        let mut successors = HashSet::new();
        let mut previous_immutable_commit_ts = None;
        let mut previous_immutable_commit_ts_by_lane: BTreeMap<u8, u64> = BTreeMap::new();
        let mut seen_immutable_commit_ts = HashSet::new();

        for (&segment, obligation) in &self.obligations {
            ensure!(
                segment != obligation.successor_segment_id,
                "obligation successor reuses segment ID"
            );
            ensure!(
                obligation.successor_segment_id < self.next_segment_id,
                "obligation successor exceeds segment high-water"
            );
            ensure!(
                obligation.successor_segment_id > segment,
                "obligation successor is not monotonic"
            );
            ensure!(
                successors.insert(obligation.successor_segment_id),
                "duplicate obligation successor"
            );
            ensure!(
                obligation.logical_length >= 4096 && obligation.logical_length.is_multiple_of(4096),
                "obligation logical length is invalid"
            );
            ensure!(
                obligation.wal_format != PitrWalFormat::Unspecified,
                "PITR obligation is missing its WAL format marker"
            );
            ensure!(
                obligation.lane_id < self.wal_lane_count,
                "PITR obligation lane_id exceeds wal_lane_count"
            );
            ensure!(
                self.wal_lane_count > 1 || obligation.sealed_resolved_commit_ts.is_none(),
                "single-lane PITR obligation cannot carry sealed_resolved_commit_ts"
            );
            if let Some(resolved) = obligation.sealed_resolved_commit_ts {
                ensure!(
                    !matches!(
                        obligation.state,
                        ObligationState::Sealing | ObligationState::Freezing
                    ),
                    "Sealing or Freezing PITR obligation cannot carry sealed_resolved_commit_ts"
                );
                ensure!(
                    resolved != 0
                        && self
                            .last_commit_anchor
                            .is_some_and(|anchor| resolved <= anchor.commit_ts),
                    "PITR obligation sealed_resolved_commit_ts exceeds commit high-water or is zero"
                );
                if let Some(active) = obligation_frozen_active_boundary(obligation)
                    && active.ticket_end != 0
                {
                    ensure!(
                        resolved >= active.last_commit_ts,
                        "PITR obligation sealed_resolved_commit_ts is below its last commit"
                    );
                }
            }
            if self.wal_lane_count > 1 {
                ensure!(
                    matches!(obligation.wal_format, PitrWalFormat::V8 | PitrWalFormat::V9)
                        && obligation.migration_successor_boundary.is_none(),
                    "multi-lane PITR obligation must use V8 or V9 without migration metadata"
                );
                if let Some(successor_obligation) =
                    self.obligations.get(&obligation.successor_segment_id)
                {
                    ensure!(
                        successor_obligation.lane_id == obligation.lane_id,
                        "multi-lane PITR obligation successor crosses lanes"
                    );
                    ensure!(
                        !(obligation.wal_format == PitrWalFormat::V9
                            && successor_obligation.wal_format != PitrWalFormat::V9),
                        "multi-lane PITR obligation cannot downgrade from V9"
                    );
                }
                for (&active_lane_id, active_lane_boundary) in &self.lane_boundaries {
                    if active_lane_boundary.segment_id == obligation.successor_segment_id {
                        ensure!(
                            active_lane_id == obligation.lane_id,
                            "multi-lane PITR obligation successor crosses active lanes"
                        );
                        ensure!(
                            !(obligation.wal_format == PitrWalFormat::V9
                                && active_lane_boundary.wal_format != PitrWalFormat::V9),
                            "multi-lane PITR active lane cannot downgrade from V9"
                        );
                    }
                }
            }
            ensure!(
                matches!(obligation.wal_format, PitrWalFormat::V7 | PitrWalFormat::V8)
                    == obligation.immutable_boundary.is_some(),
                "PITR obligation format and immutable boundary disagree"
            );
            ensure!(
                (obligation.wal_format == PitrWalFormat::V9)
                    == obligation.v9_frozen_boundary.is_some(),
                "PITR obligation format and V9 frozen boundary disagree"
            );
            if matches!(
                obligation.state,
                ObligationState::Freezing | ObligationState::Frozen | ObligationState::Archiving
            ) {
                ensure!(
                    obligation.wal_format == PitrWalFormat::V9,
                    "Freezing, Frozen, and Archiving states require V9 WAL format"
                );
            }
            if let Some(immutable) = obligation.immutable_boundary {
                ensure!(
                    immutable.active.wal_format == obligation.wal_format,
                    "PITR obligation format differs from its immutable boundary"
                );
                ensure!(
                    immutable.active.lane_id == obligation.lane_id,
                    "PITR obligation lane_id differs from its immutable boundary"
                );
                if self.wal_lane_count > 1 {
                    ensure!(
                        immutable.active.lane_count == self.wal_lane_count
                            && immutable.active.wal_header_flags
                                & crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE
                                != 0,
                        "multi-lane PITR obligation immutable boundary must use multi-lane V8 format"
                    );
                }
            }
            if let Some(successor_boundary) = obligation.migration_successor_boundary {
                successor_boundary.validate()?;
                let migration_state_is_active = obligation.state == ObligationState::Sealing
                    || (self.mode == PitrMode::ReconciliationRequired
                        && obligation.state == ObligationState::Abandoned);
                let successor_is_empty = Some(successor_boundary.timeline_id) == self.timeline_id
                    && Some(successor_boundary.archive_epoch_id) == self.archive_epoch_id
                    && successor_boundary.segment_id == obligation.successor_segment_id
                    && successor_boundary.ticket_end == 0
                    && successor_boundary.durable_end == 4096
                    && successor_boundary.last_commit_ts == 0;
                let format_transition_is_valid =
                    match (obligation.wal_format, successor_boundary.wal_format) {
                        (PitrWalFormat::LegacyV5V6, PitrWalFormat::V7) => {
                            self.active_boundary.is_none()
                                && obligation.immutable_boundary.is_none()
                        }
                        (PitrWalFormat::V7, PitrWalFormat::V8) => {
                            obligation.immutable_boundary.is_some_and(|immutable| {
                                self.active_boundary == Some(immutable.active)
                            })
                        }
                        _ => false,
                    };
                ensure!(
                    migration_state_is_active
                        && self.active_segment_id == Some(segment)
                        && successor_is_empty
                        && format_transition_is_valid,
                    "migration successor boundary disagrees with its source obligation"
                );
            }
            if let Some(immutable) = obligation.immutable_boundary {
                immutable.validate()?;
                ensure!(
                    Some(immutable.active.timeline_id) == self.timeline_id
                        && Some(immutable.active.archive_epoch_id) == self.archive_epoch_id,
                    "immutable boundary does not match its PITR timeline or archive epoch"
                );
                ensure!(
                    immutable.active.segment_id == segment
                        && immutable.sealed_end == obligation.logical_length,
                    "immutable boundary does not match its PITR obligation"
                );
                let lane_predecessor = if self.wal_lane_count > 1 {
                    self.lane_predecessor_anchors
                        .get(&obligation.lane_id)
                        .copied()
                } else {
                    self.predecessor_anchor
                };
                if let Some(PersistedChainAnchor::Segment {
                    segment_id: anchor_segment_id,
                    wal_digest,
                    ..
                }) = lane_predecessor
                    && anchor_segment_id == segment
                {
                    ensure!(
                        immutable.wal_digest == wal_digest,
                        "immutable WAL digest does not match the predecessor anchor"
                    );
                }
                let active_lane_boundary = if self.wal_lane_count > 1 {
                    self.lane_boundaries.get(&obligation.lane_id).copied()
                } else {
                    self.active_boundary
                };
                let active_lane_segment_id = if self.wal_lane_count > 1 {
                    active_lane_boundary.map(|boundary| boundary.segment_id)
                } else {
                    self.active_segment_id
                };
                let is_unsealed = obligation.state == ObligationState::Sealing
                    || (obligation.state == ObligationState::Abandoned
                        && active_lane_segment_id == Some(segment));
                if is_unsealed {
                    ensure!(
                        active_lane_boundary == Some(immutable.active),
                        "unsealed obligation does not match the Active v7 boundary"
                    );
                    validate_active_sealing_length(immutable.active, immutable.sealed_end)?;
                } else {
                    if immutable.active.ticket_end != 0 {
                        if self.wal_lane_count > 1 {
                            ensure!(
                                seen_immutable_commit_ts.insert(immutable.active.last_commit_ts),
                                "multi-lane immutable WAL commit boundaries share duplicate last_commit_ts"
                            );
                            let previous = previous_immutable_commit_ts_by_lane
                                .get(&obligation.lane_id)
                                .copied();
                            ensure!(
                                previous.is_none_or(|prev| immutable.active.last_commit_ts > prev),
                                "multi-lane immutable WAL commit boundaries are not strictly increasing per lane"
                            );
                            previous_immutable_commit_ts_by_lane
                                .insert(obligation.lane_id, immutable.active.last_commit_ts);
                            ensure!(
                                self.last_commit_anchor.is_some_and(|anchor| {
                                    if anchor.segment_id == segment {
                                        anchor.commit_ts == immutable.active.last_commit_ts
                                    } else {
                                        anchor.commit_ts > immutable.active.last_commit_ts
                                    }
                                }),
                                "immutable boundary exceeds the sealed commit high-water"
                            );
                        } else {
                            // Snapshots must preserve the same strict timestamp
                            // advancement that SegmentSealed event replay enforces.
                            ensure!(
                                previous_immutable_commit_ts.is_none_or(|previous| {
                                    immutable.active.last_commit_ts > previous
                                }),
                                "immutable WAL commit boundaries are not strictly increasing"
                            );
                            previous_immutable_commit_ts = Some(immutable.active.last_commit_ts);
                            ensure!(
                                self.last_commit_anchor.is_some_and(|anchor| {
                                    anchor.segment_id >= segment
                                        && if anchor.segment_id == segment {
                                            anchor.commit_ts >= immutable.active.last_commit_ts
                                        } else {
                                            anchor.commit_ts > immutable.active.last_commit_ts
                                        }
                                }),
                                "immutable boundary exceeds the sealed commit high-water"
                            );
                        }
                    }
                    ensure!(
                        self.last_commit_anchor.is_none_or(|anchor| {
                            anchor.segment_id != segment
                                || (immutable.active.ticket_end != 0
                                    && anchor.commit_ts == immutable.active.last_commit_ts)
                        }),
                        "sealed commit anchor does not match its immutable WAL boundary"
                    );
                }
            }
            if let Some(frozen) = obligation.v9_frozen_boundary {
                frozen.validate()?;
                ensure!(
                    frozen.active.lane_id == obligation.lane_id,
                    "V9 frozen boundary lane_id differs from its PITR obligation"
                );
                if self.wal_lane_count > 1 {
                    ensure!(
                        frozen.active.lane_count == self.wal_lane_count
                            && frozen.active.wal_header_flags
                                & crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE
                                != 0,
                        "multi-lane V9 frozen boundary must use multi-lane V9 format"
                    );
                }
                ensure!(
                    Some(frozen.active.timeline_id) == self.timeline_id
                        && Some(frozen.active.archive_epoch_id) == self.archive_epoch_id,
                    "V9 frozen boundary does not match its PITR timeline or archive epoch"
                );
                ensure!(
                    frozen.active.segment_id == segment
                        && frozen.sealed_end == obligation.logical_length,
                    "V9 frozen boundary does not match its PITR obligation"
                );
                let lane_predecessor = if self.wal_lane_count > 1 {
                    self.lane_predecessor_anchors
                        .get(&obligation.lane_id)
                        .copied()
                } else {
                    self.predecessor_anchor
                };
                if let Some(PersistedChainAnchor::LogicalSegmentV9 {
                    segment_id: anchor_segment_id,
                    logical_anchor_digest,
                }) = lane_predecessor
                    && anchor_segment_id == segment
                {
                    ensure!(
                        frozen.logical_anchor_digest == logical_anchor_digest,
                        "V9 frozen boundary digest does not match predecessor anchor"
                    );
                }
                let active_lane_boundary = if self.wal_lane_count > 1 {
                    self.lane_boundaries.get(&obligation.lane_id).copied()
                } else {
                    self.active_boundary
                };
                let active_lane_segment_id = if self.wal_lane_count > 1 {
                    active_lane_boundary.map(|boundary| boundary.segment_id)
                } else {
                    self.active_segment_id
                };
                let is_unfrozen = obligation.state == ObligationState::Freezing
                    || (obligation.state == ObligationState::Abandoned
                        && active_lane_segment_id == Some(segment));
                if is_unfrozen {
                    ensure!(
                        active_lane_boundary == Some(frozen.active),
                        "unfrozen V9 obligation does not match the Active V9 boundary"
                    );
                } else {
                    if frozen.active.ticket_end != 0 {
                        if self.wal_lane_count > 1 {
                            ensure!(
                                seen_immutable_commit_ts.insert(frozen.active.last_commit_ts),
                                "multi-lane V9 frozen WAL commit boundaries share duplicate last_commit_ts"
                            );
                            let previous = previous_immutable_commit_ts_by_lane
                                .get(&obligation.lane_id)
                                .copied();
                            ensure!(
                                previous.is_none_or(|prev| frozen.active.last_commit_ts > prev),
                                "multi-lane V9 frozen WAL commit boundaries are not strictly increasing per lane"
                            );
                            previous_immutable_commit_ts_by_lane
                                .insert(obligation.lane_id, frozen.active.last_commit_ts);
                            ensure!(
                                self.last_commit_anchor.is_some_and(|anchor| {
                                    if anchor.segment_id == segment {
                                        anchor.commit_ts == frozen.active.last_commit_ts
                                    } else {
                                        anchor.commit_ts > frozen.active.last_commit_ts
                                    }
                                }),
                                "V9 frozen boundary exceeds the sealed commit high-water"
                            );
                        } else {
                            ensure!(
                                previous_immutable_commit_ts.is_none_or(|previous| {
                                    frozen.active.last_commit_ts > previous
                                }),
                                "V9 frozen WAL commit boundaries are not strictly increasing"
                            );
                            previous_immutable_commit_ts = Some(frozen.active.last_commit_ts);
                            ensure!(
                                self.last_commit_anchor.is_some_and(|anchor| {
                                    anchor.segment_id >= segment
                                        && if anchor.segment_id == segment {
                                            anchor.commit_ts >= frozen.active.last_commit_ts
                                        } else {
                                            anchor.commit_ts > frozen.active.last_commit_ts
                                        }
                                }),
                                "V9 frozen boundary exceeds the sealed commit high-water"
                            );
                        }
                    }
                    ensure!(
                        self.last_commit_anchor.is_none_or(|anchor| {
                            anchor.segment_id != segment
                                || (frozen.active.ticket_end != 0
                                    && anchor.commit_ts == frozen.active.last_commit_ts)
                        }),
                        "sealed commit anchor does not match its V9 frozen boundary"
                    );
                }
            }
        }
        if self.wal_lane_count > 1 {
            for (&lane_id, wm) in &self.lane_archive_watermarks {
                ensure!(
                    lane_id < self.wal_lane_count,
                    "multi-lane archive watermark lane_id exceeds wal_lane_count"
                );
                if let Some(max_ts) = wm.archived_max_commit_ts {
                    ensure!(
                        max_ts != 0 && wm.archived_resolved_ts.is_some_and(|res| res >= max_ts),
                        "multi-lane archive watermark archived_max_commit_ts exceeds archived_resolved_ts or is zero"
                    );
                }
                if let Some(resolved) = wm.archived_resolved_ts {
                    ensure!(
                        resolved != 0
                            && self
                                .last_commit_anchor
                                .is_some_and(|anchor| resolved <= anchor.commit_ts),
                        "multi-lane archive watermark archived_resolved_ts exceeds commit high-water or is zero"
                    );
                }
            }
        }
        if let Some(time) = self.last_recorded_at {
            ensure!(
                time.nanos < 1_000_000_000,
                "recorded-time high-water is invalid"
            );
        }
        if let Some(anchor) = self.last_commit_anchor {
            ensure!(
                anchor.commit_ts != 0 && anchor.recorded_at.nanos < 1_000_000_000,
                "commit anchor is invalid"
            );
            ensure!(
                self.last_recorded_at
                    .is_some_and(|time| anchor.recorded_at <= time),
                "commit anchor exceeds recorded-time high-water"
            );
        }

        Ok(())
    }
}

/// Per-lane intent entry for a coordinated multi-lane V8 segment seal/rotation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct MultiLaneSealStartEntry {
    pub(crate) segment_id: u64,
    pub(crate) successor_segment_id: u64,
    pub(crate) immutable_boundary: ImmutableBoundary,
}

/// Per-lane completion entry for a coordinated multi-lane V8 segment seal/rotation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct MultiLaneSegmentSealedEntry {
    pub(crate) segment_id: u64,
    pub(crate) segment_anchor: PersistedChainAnchor,
    pub(crate) successor_active_boundary: ActiveBoundary,
}

/// Per-lane freeze intent entry for a V9 lightweight rotation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct V9FreezeStartEntry {
    pub(crate) segment_id: u64,
    pub(crate) frozen_boundary: LogicalFrozenBoundary,
}

/// Per-lane completion entry for installing a successor V9 generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct V9GenerationInstalledEntry {
    pub(crate) segment_id: u64,
    pub(crate) segment_anchor: PersistedChainAnchor,
    pub(crate) successor_active_boundary: ActiveBoundary,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) enum PitrManifestRecord {
    EnableIntent {
        repository_id: [u8; 16],
        timeline_id: [u8; 16],
        archive_epoch_id: [u8; 16],
        config: PersistedPitrConfig,
    },
    /// Begin enabling a multi-lane V8 PITR epoch, persisting `wal_lane_count`
    /// before any `pitr-l{lane_id:02}-*.wal` segment file is created so crash
    /// recovery can distinguish an interrupted multi-lane enable from a
    /// single-lane epoch.
    EnableIntentMultiLane {
        repository_id: [u8; 16],
        timeline_id: [u8; 16],
        archive_epoch_id: [u8; 16],
        config: PersistedPitrConfig,
        wal_lane_count: u8,
    },
    EnableComplete {
        active_segment_id: u64,
    },
    /// Complete PITR enable for a multi-lane V8 epoch by installing the
    /// initial empty Active boundaries for every lane `0..L` (`L >= 2`).
    EnableCompleteMultiLane {
        lane_boundaries: BTreeMap<u8, ActiveBoundary>,
    },
    /// Durably advance the logical recovery floor for the current Active v7/v8
    /// WAL. The first boundary for a segment must be its empty header prefix.
    ActiveBoundaryAdvanced {
        boundary: ActiveBoundary,
    },
    /// Durably advance the logical recovery floor for one lane of an active
    /// multi-lane V8 WAL.
    LaneActiveBoundaryAdvanced {
        boundary: ActiveBoundary,
    },
    SealStarted {
        segment_id: u64,
        successor_segment_id: u64,
        logical_length: u64,
        /// Present for v7/v8 and absent for legacy v5/v6 seals.
        #[serde(default)]
        immutable_boundary: Option<ImmutableBoundary>,
    },
    /// Durably choose a v7 successor before sealing a legacy v5/v6 source.
    /// Unlike an ordinary legacy `SealStarted`, this transition cannot be
    /// recovered as a legacy rotation if the process stops before sealing.
    MigrationStarted {
        segment_id: u64,
        successor_segment_id: u64,
        logical_length: u64,
        successor_active_boundary: ActiveBoundary,
    },
    /// Durably choose an empty v8 successor for an immutable v7 Active source.
    /// The source remains the Active boundary until `SegmentSealed` publishes
    /// both the seal anchor and this exact successor boundary.
    V8MigrationStarted {
        segment_id: u64,
        successor_segment_id: u64,
        immutable_boundary: ImmutableBoundary,
        successor_active_boundary: ActiveBoundary,
    },
    SegmentSealed {
        segment_id: u64,
        segment_anchor: PersistedChainAnchor,
        last_recorded_at: Option<PersistedRecordedAt>,
        last_commit_anchor: Option<PersistedCommitAnchor>,
        /// The empty Active boundary for a newly installed v7 successor.
        /// Keeping it in the same record makes the seal transition recoverable
        /// if a manifest append is interrupted after this record but before any
        /// following lifecycle record.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        successor_active_boundary: Option<ActiveBoundary>,
    },
    /// Begin a coordinated seal/rotation across every lane `0..L` (`L >= 2`)
    /// of an active multi-lane V8 PITR epoch.
    MultiLaneSealStarted {
        lanes: BTreeMap<u8, MultiLaneSealStartEntry>,
    },
    /// Complete a coordinated seal/rotation across every lane `0..L` (`L >= 2`)
    /// of an active multi-lane V8 PITR epoch, chaining each lane's successor
    /// boundary to its own sealed segment anchor.
    MultiLaneSegmentSealed {
        lanes: BTreeMap<u8, MultiLaneSegmentSealedEntry>,
        last_recorded_at: Option<PersistedRecordedAt>,
        last_commit_anchor: Option<PersistedCommitAnchor>,
    },
    /// Persist V9 lightweight freeze boundaries and deterministic successor
    /// switch plan BEFORE truncating any WAL file.
    V9FreezeStarted {
        lanes: BTreeMap<u8, V9FreezeStartEntry>,
        switch_plan: V9SuccessorSwitchPlan,
    },
    /// Install the planned successor V9 generation after truncation/fsync and
    /// successor WAL creation, transitioning obligations from `Freezing` to `Frozen`.
    V9GenerationInstalled {
        lanes: BTreeMap<u8, V9GenerationInstalledEntry>,
        switch_plan: V9SuccessorSwitchPlan,
        last_recorded_at: Option<PersistedRecordedAt>,
        last_commit_anchor: Option<PersistedCommitAnchor>,
    },
    /// Mark a frozen V9 segment as actively being archived.
    V9SegmentArchiving {
        segment_id: u64,
    },
    /// Return a V9 segment from `Archiving` back to `Frozen` after a retryable
    /// archive failure.
    V9SegmentArchiveFailed {
        segment_id: u64,
    },
    SegmentArchived {
        segment_id: u64,
    },
    ArchivePublicationUnknown {
        segment_id: u64,
    },
    ArchivePublicationResolved {
        segment_id: u64,
        durable: bool,
    },
    SegmentReclaimable {
        segment_id: u64,
    },
    SegmentReclaimed {
        segment_id: u64,
    },
    MultiLaneSegmentsReclaimed {
        segment_ids: Vec<u64>,
    },
    SegmentAbandoned {
        segment_id: u64,
    },
    RecordedAtAdvanced {
        recorded_at: PersistedRecordedAt,
    },
    DisableClean,
    CoverageGap(PersistedRecoveryGap),
    ReconciliationComplete,
    Snapshot(Box<PitrState>),
}

pub(crate) fn replay_pitr_records(
    records: impl IntoIterator<Item = PitrManifestRecord>,
) -> Result<PitrState> {
    replay_pitr_records_inner(records, false)
}

/// Replay records incrementally as the engine manifest is read. Legacy engine
/// manifests can split a v7 seal handoff across multiple records, so retain the
/// pending boundary state until a later record completes it or WAL recovery
/// verifies the successor header.
pub(crate) fn replay_pitr_records_for_engine_recovery(
    records: impl IntoIterator<Item = PitrManifestRecord>,
) -> Result<PitrState> {
    replay_pitr_records_inner(records, true)
}

fn replay_pitr_records_inner(
    records: impl IntoIterator<Item = PitrManifestRecord>,
    allow_pending_legacy_boundary_recovery: bool,
) -> Result<PitrState> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum PendingLegacyV7Boundary {
        SealedTransition,
        SnapshotRecovery,
    }

    let mut state = PitrState::default();
    let mut saw_record = false;
    let mut pending_legacy_v7_boundary = None;

    for record in records {
        ensure!(
            pending_legacy_v7_boundary.is_none()
                || matches!(
                    &record,
                    PitrManifestRecord::ActiveBoundaryAdvanced { .. }
                        | PitrManifestRecord::SegmentArchived { .. }
                        | PitrManifestRecord::ArchivePublicationUnknown { .. }
                        | PitrManifestRecord::ArchivePublicationResolved { .. }
                        | PitrManifestRecord::SegmentReclaimable { .. }
                        | PitrManifestRecord::SegmentReclaimed { .. }
                ),
            "legacy v7 successor boundary is interrupted by an incompatible record"
        );
        match record {
            PitrManifestRecord::EnableIntent {
                repository_id,
                timeline_id,
                archive_epoch_id,
                config,
            } => {
                ensure!(
                    state.mode == PitrMode::Disabled,
                    "enable intent overlaps existing PITR state"
                );
                ensure!(
                    repository_id != [0; 16],
                    "PITR repository identity is empty"
                );
                ensure!(timeline_id != [0; 16], "PITR timeline identity is empty");
                ensure!(
                    archive_epoch_id != [0; 16],
                    "PITR archive epoch identity is empty"
                );
                ensure!(
                    state
                        .database_timeline_id
                        .is_none_or(|known| known == timeline_id),
                    "PITR enable changes the database timeline"
                );
                ensure!(
                    state.archive_epoch_id != Some(archive_epoch_id),
                    "PITR enable reuses the last archive epoch"
                );
                config.validate()?;
                let genesis = PersistedChainAnchor::Genesis { archive_epoch_id };
                let database_timeline_id = Some(timeline_id);
                state = PitrState {
                    mode: PitrMode::Enabling,
                    database_timeline_id,
                    repository_id: Some(repository_id),
                    timeline_id: Some(timeline_id),
                    archive_epoch_id: Some(archive_epoch_id),
                    config: Some(config),
                    epoch_genesis_anchor: Some(genesis),
                    predecessor_anchor: Some(genesis),
                    ..PitrState::default()
                };
            }
            PitrManifestRecord::EnableIntentMultiLane {
                repository_id,
                timeline_id,
                archive_epoch_id,
                config,
                wal_lane_count,
            } => {
                ensure!(
                    matches!(state.mode, PitrMode::Disabled) && state.timeline_id.is_none(),
                    "enable intent overlaps existing PITR state"
                );
                ensure!(
                    wal_lane_count >= 2,
                    "multi-lane enable intent requires wal_lane_count >= 2"
                );
                ensure!(
                    repository_id != [0; 16],
                    "PITR repository identity is empty"
                );
                ensure!(timeline_id != [0; 16], "PITR timeline identity is empty");
                ensure!(
                    archive_epoch_id != [0; 16],
                    "PITR archive epoch identity is empty"
                );
                ensure!(
                    state
                        .database_timeline_id
                        .is_none_or(|known| known == timeline_id),
                    "PITR enable changes the database timeline"
                );
                ensure!(
                    state.archive_epoch_id != Some(archive_epoch_id),
                    "PITR enable reuses the last archive epoch"
                );
                config.validate()?;
                let genesis = PersistedChainAnchor::Genesis { archive_epoch_id };
                state = PitrState {
                    mode: PitrMode::Enabling,
                    database_timeline_id: Some(timeline_id),
                    repository_id: Some(repository_id),
                    timeline_id: Some(timeline_id),
                    archive_epoch_id: Some(archive_epoch_id),
                    config: Some(config),
                    epoch_genesis_anchor: Some(genesis),
                    predecessor_anchor: Some(genesis),
                    next_segment_id: state.next_segment_id,
                    wal_lane_count,
                    ..PitrState::default()
                };
            }
            PitrManifestRecord::EnableComplete { active_segment_id } => {
                if state.mode == PitrMode::Enabled {
                    ensure!(
                        state.wal_lane_count == 1
                            && state.active_segment_id == Some(active_segment_id),
                        "enable completion conflicts with enabled PITR state"
                    );
                    // A persistence callback may have committed the completion
                    // record before returning an error. Replaying the exact same
                    // completion is therefore an idempotent retry.
                    continue;
                }
                ensure!(
                    state.mode == PitrMode::Enabling,
                    "enable completion has no intent"
                );
                state.next_segment_id = active_segment_id
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("active segment ID exhausted"))?;
                state.active_segment_id = Some(active_segment_id);
                state.mode = PitrMode::Enabled;
            }
            PitrManifestRecord::EnableCompleteMultiLane { lane_boundaries } => {
                ensure!(
                    lane_boundaries.len() >= 2 && lane_boundaries.len() <= usize::from(u8::MAX),
                    "multi-lane enable requires between 2 and 255 lanes"
                );
                let lane_count = u8::try_from(lane_boundaries.len())
                    .map_err(|_| anyhow::anyhow!("multi-lane count exceeds u8"))?;
                if state.mode == PitrMode::Enabled {
                    ensure!(
                        state.wal_lane_count == lane_count
                            && state.lane_boundaries == lane_boundaries,
                        "multi-lane enable completion conflicts with enabled PITR state"
                    );
                    continue;
                }
                ensure!(
                    state.mode == PitrMode::Enabling,
                    "multi-lane enable completion has no intent"
                );
                ensure!(
                    state.wal_lane_count == 1 || state.wal_lane_count == lane_count,
                    "multi-lane enable completion lane count does not match intent"
                );
                let mut seen_segment_ids = HashSet::new();
                let mut max_segment_id = 0_u64;
                for lane_id in 0..lane_count {
                    let boundary = *lane_boundaries.get(&lane_id).ok_or_else(|| {
                        anyhow::anyhow!("multi-lane enable is missing lane {lane_id}")
                    })?;
                    boundary.validate()?;
                    ensure!(
                        matches!(boundary.wal_format, PitrWalFormat::V8 | PitrWalFormat::V9)
                            && boundary.wal_header_flags
                                & crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE
                                != 0,
                        "multi-lane enable boundary must use multi-lane V8 or V9 format"
                    );
                    ensure!(
                        boundary.lane_id == lane_id && boundary.lane_count == lane_count,
                        "multi-lane enable boundary lane identity mismatch"
                    );
                    ensure!(
                        Some(boundary.timeline_id) == state.timeline_id
                            && Some(boundary.archive_epoch_id) == state.archive_epoch_id,
                        "multi-lane enable boundary does not match epoch identity"
                    );
                    ensure!(
                        boundary.ticket_end == 0
                            && boundary.durable_end == 4096
                            && boundary.last_commit_ts == 0,
                        "multi-lane enable boundary is not the empty prefix"
                    );
                    ensure!(
                        seen_segment_ids.insert(boundary.segment_id),
                        "multi-lane enable reuses segment ID"
                    );
                    max_segment_id = max_segment_id.max(boundary.segment_id);
                }
                let expected_enable_format = lane_boundaries[&0].wal_format;
                ensure!(
                    lane_boundaries
                        .values()
                        .all(|boundary| boundary.wal_format == expected_enable_format),
                    "multi-lane enable boundaries must share a single WAL format"
                );
                let genesis = state.epoch_genesis_anchor.ok_or_else(|| {
                    anyhow::anyhow!("multi-lane enable is missing epoch genesis anchor")
                })?;
                state.wal_lane_count = lane_count;
                state.next_segment_id = max_segment_id
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("active segment ID exhausted"))?;
                let lane0 = lane_boundaries[&0];
                state.active_segment_id = Some(lane0.segment_id);
                state.active_boundary = Some(lane0);
                state.lane_boundaries = lane_boundaries;
                state.lane_predecessor_anchors =
                    (0..lane_count).map(|lane_id| (lane_id, genesis)).collect();
                state.predecessor_anchor = Some(genesis);
                state.mode = PitrMode::Enabled;
            }
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary } => {
                ensure!(
                    state.mode == PitrMode::Enabled,
                    "Active WAL boundary advanced while PITR is not enabled"
                );
                ensure!(
                    state.wal_lane_count == 1,
                    "single-lane ActiveBoundaryAdvanced cannot update a multi-lane PITR state"
                );
                boundary.validate()?;
                ensure!(
                    Some(boundary.timeline_id) == state.timeline_id
                        && Some(boundary.archive_epoch_id) == state.archive_epoch_id
                        && Some(boundary.segment_id) == state.active_segment_id,
                    "Active WAL boundary does not match the PITR frontier"
                );
                ensure!(
                    state
                        .obligations
                        .get(&boundary.segment_id)
                        .is_none_or(|obligation| obligation.state != ObligationState::Sealing),
                    "Active WAL boundary advanced after sealing started"
                );
                ensure!(
                    state
                        .obligations
                        .get(&boundary.segment_id)
                        .is_none_or(|obligation| obligation.state != ObligationState::Freezing),
                    "Active WAL boundary advanced after freezing started"
                );
                if let Some(previous) = state.active_boundary {
                    validate_active_boundary_advance(previous, boundary)?;
                } else {
                    ensure!(
                        boundary.ticket_end == 0
                            && boundary.durable_end == 4096
                            && boundary.last_commit_ts == 0,
                        "first Active WAL boundary is not the empty prefix"
                    );
                }
                state.active_boundary = Some(boundary);
                state.sync_single_lane_boundary();
                state.legacy_v7_boundary_recovery = false;
                pending_legacy_v7_boundary = None;
            }
            PitrManifestRecord::LaneActiveBoundaryAdvanced { boundary } => {
                ensure!(
                    state.mode == PitrMode::Enabled,
                    "lane Active WAL boundary advanced while PITR is not enabled"
                );
                ensure!(
                    state.wal_lane_count >= 2,
                    "LaneActiveBoundaryAdvanced requires a multi-lane PITR state"
                );
                boundary.validate()?;
                ensure!(
                    matches!(boundary.wal_format, PitrWalFormat::V8 | PitrWalFormat::V9)
                        && boundary.wal_header_flags
                            & crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE
                            != 0,
                    "lane Active WAL boundary must use multi-lane V8 or V9 format"
                );
                ensure!(
                    boundary.lane_count == state.wal_lane_count
                        && boundary.lane_id < state.wal_lane_count,
                    "lane Active WAL boundary lane identity mismatch"
                );
                ensure!(
                    Some(boundary.timeline_id) == state.timeline_id
                        && Some(boundary.archive_epoch_id) == state.archive_epoch_id,
                    "lane Active WAL boundary does not match epoch identity"
                );
                let previous = *state
                    .lane_boundaries
                    .get(&boundary.lane_id)
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "multi-lane PITR state is missing lane {} Active boundary",
                            boundary.lane_id
                        )
                    })?;
                ensure!(
                    state
                        .obligations
                        .get(&boundary.segment_id)
                        .is_none_or(|obligation| obligation.state != ObligationState::Sealing),
                    "Active WAL boundary advanced after sealing started"
                );
                ensure!(
                    state
                        .obligations
                        .get(&boundary.segment_id)
                        .is_none_or(|obligation| obligation.state != ObligationState::Freezing),
                    "Active WAL boundary advanced after freezing started"
                );
                validate_active_boundary_advance(previous, boundary)?;
                state.lane_boundaries.insert(boundary.lane_id, boundary);
                if boundary.lane_id == 0 {
                    state.active_boundary = Some(boundary);
                }
            }
            PitrManifestRecord::SealStarted {
                segment_id,
                successor_segment_id,
                logical_length,
                immutable_boundary,
            } => {
                ensure!(
                    state.mode == PitrMode::Enabled,
                    "seal started while PITR is not enabled"
                );
                ensure!(
                    state.wal_lane_count == 1,
                    "single-lane sealing/migration records are unsupported for multi-lane PITR state"
                );
                ensure!(
                    state.active_segment_id == Some(segment_id),
                    "seal does not name active segment"
                );
                ensure!(
                    successor_segment_id >= state.next_segment_id,
                    "successor segment ID is not monotonic"
                );
                ensure!(
                    !state.obligations.contains_key(&segment_id),
                    "duplicate sealing obligation"
                );
                ensure!(
                    logical_length >= 4096 && logical_length.is_multiple_of(4096),
                    "sealing logical length is invalid"
                );
                match (state.active_boundary, immutable_boundary) {
                    (Some(active), Some(immutable)) => {
                        immutable.validate()?;
                        ensure!(
                            immutable.active == active
                                && immutable.active.segment_id == segment_id
                                && immutable.sealed_end == logical_length,
                            "versioned sealing intent disagrees with the Active manifest boundary"
                        );
                        validate_active_sealing_length(active, immutable.sealed_end)?;
                    }
                    (Some(_), None) => {
                        anyhow::bail!(
                            "pre-v8 Active versioned sealing intent is missing its immutable boundary; {PRE_V8_OBLIGATION_UPGRADE_GUIDANCE}"
                        )
                    }
                    (None, Some(_)) => anyhow::bail!(
                        "legacy PITR sealing intent cannot carry a versioned immutable boundary"
                    ),
                    (None, None) => {}
                }
                state.next_segment_id = successor_segment_id
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("successor segment ID exhausted"))?;
                state.obligations.insert(
                    segment_id,
                    PitrObligation {
                        state: ObligationState::Sealing,
                        successor_segment_id,
                        logical_length,
                        wal_format: immutable_boundary
                            .map_or(PitrWalFormat::LegacyV5V6, |boundary| {
                                boundary.active.wal_format
                            }),
                        immutable_boundary,
                        v9_frozen_boundary: None,
                        migration_successor_boundary: None,
                        lane_id: immutable_boundary.map_or(0, |boundary| boundary.active.lane_id),
                        sealed_resolved_commit_ts: None,
                    },
                );
            }
            PitrManifestRecord::MigrationStarted {
                segment_id,
                successor_segment_id,
                logical_length,
                successor_active_boundary,
            } => {
                ensure!(
                    state.mode == PitrMode::Enabled,
                    "v7 migration started while PITR is not enabled"
                );
                ensure!(
                    state.wal_lane_count == 1,
                    "single-lane sealing/migration records are unsupported for multi-lane PITR state"
                );
                ensure!(
                    state.active_segment_id == Some(segment_id),
                    "v7 migration does not name the active legacy segment"
                );
                ensure!(
                    state.active_boundary.is_none(),
                    "v7 migration source already has an Active v7 boundary"
                );
                ensure!(
                    successor_segment_id >= state.next_segment_id,
                    "v7 migration successor ID is not monotonic"
                );
                ensure!(
                    !state.obligations.contains_key(&segment_id),
                    "duplicate v7 migration obligation"
                );
                ensure!(
                    logical_length >= 4096 && logical_length.is_multiple_of(4096),
                    "v7 migration source length is invalid"
                );
                successor_active_boundary.validate()?;
                ensure!(
                    successor_active_boundary.wal_format == PitrWalFormat::V7
                        && Some(successor_active_boundary.timeline_id) == state.timeline_id
                        && Some(successor_active_boundary.archive_epoch_id)
                            == state.archive_epoch_id
                        && successor_active_boundary.segment_id == successor_segment_id
                        && successor_active_boundary.ticket_end == 0
                        && successor_active_boundary.durable_end == 4096
                        && successor_active_boundary.last_commit_ts == 0,
                    "v7 migration successor boundary is not the empty Active prefix"
                );
                state.next_segment_id = successor_segment_id
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("successor segment ID exhausted"))?;
                state.obligations.insert(
                    segment_id,
                    PitrObligation {
                        state: ObligationState::Sealing,
                        successor_segment_id,
                        logical_length,
                        wal_format: PitrWalFormat::LegacyV5V6,
                        immutable_boundary: None,
                        v9_frozen_boundary: None,
                        migration_successor_boundary: Some(successor_active_boundary),
                        lane_id: 0,
                        sealed_resolved_commit_ts: None,
                    },
                );
            }
            PitrManifestRecord::V8MigrationStarted {
                segment_id,
                successor_segment_id,
                immutable_boundary,
                successor_active_boundary,
            } => {
                ensure!(
                    state.mode == PitrMode::Enabled,
                    "v8 migration started while PITR is not enabled"
                );
                ensure!(
                    state.wal_lane_count == 1,
                    "single-lane sealing/migration records are unsupported for multi-lane PITR state"
                );
                ensure!(
                    state.active_segment_id == Some(segment_id),
                    "v8 migration does not name the active v7 segment"
                );
                ensure!(
                    state.active_boundary == Some(immutable_boundary.active)
                        && immutable_boundary.active.wal_format == PitrWalFormat::V7,
                    "v8 migration source differs from its Active v7 boundary"
                );
                ensure!(
                    successor_segment_id >= state.next_segment_id,
                    "v8 migration successor ID is not monotonic"
                );
                ensure!(
                    !state.obligations.contains_key(&segment_id),
                    "duplicate v8 migration obligation"
                );
                immutable_boundary.validate()?;
                successor_active_boundary.validate()?;
                ensure!(
                    successor_active_boundary.wal_format == PitrWalFormat::V8
                        && Some(successor_active_boundary.timeline_id) == state.timeline_id
                        && Some(successor_active_boundary.archive_epoch_id)
                            == state.archive_epoch_id
                        && successor_active_boundary.segment_id == successor_segment_id
                        && successor_active_boundary.ticket_end == 0
                        && successor_active_boundary.durable_end == 4096
                        && successor_active_boundary.last_commit_ts == 0,
                    "v8 migration successor boundary is not the empty Active prefix"
                );
                state.next_segment_id = successor_segment_id
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("successor segment ID exhausted"))?;
                state.obligations.insert(
                    segment_id,
                    PitrObligation {
                        state: ObligationState::Sealing,
                        successor_segment_id,
                        logical_length: immutable_boundary.sealed_end,
                        wal_format: PitrWalFormat::V7,
                        immutable_boundary: Some(immutable_boundary),
                        v9_frozen_boundary: None,
                        migration_successor_boundary: Some(successor_active_boundary),
                        lane_id: 0,
                        sealed_resolved_commit_ts: None,
                    },
                );
            }
            PitrManifestRecord::SegmentSealed {
                segment_id,
                segment_anchor,
                last_recorded_at,
                last_commit_anchor,
                successor_active_boundary,
            } => {
                ensure!(
                    matches!(
                        state.mode,
                        PitrMode::Enabled | PitrMode::ReconciliationRequired
                    ),
                    "segment sealed while PITR is inactive"
                );
                ensure!(
                    state.wal_lane_count == 1,
                    "single-lane sealing/migration records are unsupported for multi-lane PITR state"
                );
                let obligation = *state
                    .obligations
                    .get(&segment_id)
                    .ok_or_else(|| anyhow::anyhow!("sealed segment has no obligation"))?;
                ensure!(
                    obligation
                        .migration_successor_boundary
                        .is_none_or(|intended| { successor_active_boundary == Some(intended) }),
                    "sealed v7 successor differs from its durable migration intent"
                );
                ensure!(
                    obligation.state == ObligationState::Sealing,
                    "segment sealed out of order"
                );
                ensure!(
                    matches!(segment_anchor, PersistedChainAnchor::Segment { segment_id: id, .. } if id == segment_id),
                    "sealed anchor does not bind segment"
                );
                if let Some(immutable) = obligation.immutable_boundary {
                    ensure!(
                        matches!(
                            segment_anchor,
                            PersistedChainAnchor::Segment { wal_digest, .. }
                                if wal_digest == immutable.wal_digest
                        ),
                        "sealed chain anchor does not match the immutable WAL digest"
                    );
                    if immutable.active.ticket_end == 0 {
                        ensure!(
                            last_commit_anchor.is_none() && last_recorded_at.is_none(),
                            "empty immutable WAL cannot carry sealed commit metadata"
                        );
                    } else {
                        ensure!(
                            last_commit_anchor.is_some_and(|anchor| {
                                anchor.segment_id == segment_id
                                    && anchor.commit_ts == immutable.active.last_commit_ts
                            }),
                            "sealed commit anchor does not match its immutable WAL boundary"
                        );
                    }
                }
                if let Some(boundary) = state.active_boundary {
                    ensure!(
                        boundary.segment_id == segment_id,
                        "sealed segment does not contain the Active WAL boundary"
                    );
                    ensure!(
                        boundary.ticket_end == 0
                            || last_commit_anchor
                                .is_some_and(|anchor| anchor.commit_ts >= boundary.last_commit_ts),
                        "sealed segment is below its Active WAL commit boundary"
                    );
                }
                let successor = obligation.successor_segment_id;
                // The immutable boundary describes the new successor; it does
                // not change the source obligation's format.
                match (obligation.wal_format, successor_active_boundary) {
                    (
                        PitrWalFormat::V7 | PitrWalFormat::V8 | PitrWalFormat::LegacyV5V6,
                        Some(boundary),
                    ) => {
                        boundary.validate()?;
                        let successor_format_is_authorized =
                            match (obligation.wal_format, boundary.wal_format) {
                                (PitrWalFormat::V7, PitrWalFormat::V7)
                                | (PitrWalFormat::V8, PitrWalFormat::V8)
                                | (PitrWalFormat::V8, PitrWalFormat::V9) => {
                                    obligation.migration_successor_boundary.is_none()
                                }
                                (PitrWalFormat::V7, PitrWalFormat::V8) => {
                                    obligation.migration_successor_boundary == Some(boundary)
                                }
                                // Older legacy seal records can publish the initial
                                // v7 boundary without a separate MigrationStarted
                                // record. Preserve that on-disk transition; any
                                // explicit intent is still checked against this
                                // exact boundary above.
                                (PitrWalFormat::LegacyV5V6, PitrWalFormat::V7) => true,
                                _ => false,
                            };
                        ensure!(
                            successor_format_is_authorized,
                            "sealed successor WAL format is not authorized by its source obligation"
                        );
                        ensure!(
                            Some(boundary.timeline_id) == state.timeline_id
                                && Some(boundary.archive_epoch_id) == state.archive_epoch_id
                                && boundary.segment_id == successor
                                && boundary.wal_format != PitrWalFormat::Unspecified
                                && boundary.ticket_end == 0
                                && boundary.durable_end == 4096
                                && boundary.last_commit_ts == 0,
                            "sealed successor boundary is not its empty Active prefix"
                        );
                    }
                    (PitrWalFormat::V7, None) => {
                        state.legacy_v7_boundary_recovery = true;
                        pending_legacy_v7_boundary =
                            Some(PendingLegacyV7Boundary::SealedTransition);
                    }
                    (PitrWalFormat::LegacyV5V6, None) => {}
                    (PitrWalFormat::V8, None) => {
                        anyhow::bail!("sealed v8 segment is missing its successor format boundary")
                    }
                    (PitrWalFormat::V9, _) => {
                        anyhow::bail!("v9 segment must be installed via V9GenerationInstalled")
                    }
                    (PitrWalFormat::Unspecified, _) => {
                        anyhow::bail!("sealed obligation is missing its WAL format marker")
                    }
                }
                if let Some(boundary) = successor_active_boundary {
                    match boundary.wal_format {
                        PitrWalFormat::V8 => {
                            validate_v8_empty_successor_prefix_binding(
                                boundary,
                                segment_anchor,
                                "v8 successor",
                            )?;
                        }
                        PitrWalFormat::V9 => {
                            validate_v9_empty_successor_prefix_binding(
                                boundary,
                                segment_anchor,
                                "v9 successor",
                            )?;
                        }
                        _ => {}
                    }
                }
                state.active_segment_id = Some(successor);
                state.active_boundary = successor_active_boundary;
                if state.wal_lane_count == 1 {
                    state.sync_single_lane_boundary();
                }
                state.predecessor_anchor = Some(segment_anchor);
                apply_high_water(&mut state, segment_id, last_recorded_at, last_commit_anchor)?;
                let obligation = state.obligations.get_mut(&segment_id).unwrap();
                obligation.state = ObligationState::Sealed;
                obligation.migration_successor_boundary = None;
            }
            PitrManifestRecord::MultiLaneSealStarted { lanes } => {
                apply_multi_lane_seal_started(&mut state, lanes)?;
            }
            PitrManifestRecord::MultiLaneSegmentSealed {
                lanes,
                last_recorded_at,
                last_commit_anchor,
            } => {
                apply_multi_lane_segment_sealed(
                    &mut state,
                    lanes,
                    last_recorded_at,
                    last_commit_anchor,
                )?;
            }
            PitrManifestRecord::V9FreezeStarted { lanes, switch_plan } => {
                apply_v9_freeze_started(&mut state, lanes, switch_plan)?;
            }
            PitrManifestRecord::V9GenerationInstalled {
                lanes,
                switch_plan,
                last_recorded_at,
                last_commit_anchor,
            } => {
                apply_v9_generation_installed(
                    &mut state,
                    lanes,
                    switch_plan,
                    last_recorded_at,
                    last_commit_anchor,
                )?;
            }
            PitrManifestRecord::V9SegmentArchiving { segment_id } => {
                ensure!(
                    state.mode == PitrMode::Enabled,
                    "V9 segment archiving started while PITR is not enabled"
                );
                let obligation = state
                    .obligations
                    .get_mut(&segment_id)
                    .ok_or_else(|| anyhow::anyhow!("archiving segment has no obligation"))?;
                ensure!(
                    obligation.wal_format == PitrWalFormat::V9
                        && obligation.state == ObligationState::Frozen,
                    "V9 segment archiving requires a Frozen V9 obligation"
                );
                obligation.state = ObligationState::Archiving;
            }
            PitrManifestRecord::V9SegmentArchiveFailed { segment_id } => {
                ensure!(
                    state.mode == PitrMode::Enabled,
                    "V9 segment archive failure recorded while PITR is not enabled"
                );
                let obligation = state
                    .obligations
                    .get_mut(&segment_id)
                    .ok_or_else(|| anyhow::anyhow!("failed archive segment has no obligation"))?;
                ensure!(
                    obligation.wal_format == PitrWalFormat::V9
                        && obligation.state == ObligationState::Archiving,
                    "V9 segment archive failure requires an Archiving V9 obligation"
                );
                obligation.state = ObligationState::Frozen;
            }
            PitrManifestRecord::SegmentArchived { segment_id } => {
                ensure_v9_archive_order(&state, segment_id)?;
                if state.wal_lane_count >= 2 {
                    advance_multi_lane_archive_watermark(&mut state, segment_id)?;
                }
                ensure!(
                    matches!(
                        state.mode,
                        PitrMode::Enabled | PitrMode::ReconciliationRequired
                    ),
                    "obligation transition while PITR is inactive"
                );
                let obligation = state
                    .obligations
                    .get_mut(&segment_id)
                    .ok_or_else(|| anyhow::anyhow!("segment has no obligation"))?;
                let can_archive = match obligation.wal_format {
                    PitrWalFormat::V9 => matches!(
                        obligation.state,
                        ObligationState::Frozen | ObligationState::Archiving
                    ),
                    _ => obligation.state == ObligationState::Sealed,
                };
                ensure!(can_archive, "segment obligation transitioned out of order");
                obligation.state = ObligationState::Archived;
            }
            PitrManifestRecord::ArchivePublicationUnknown { segment_id } => {
                ensure!(
                    state.mode == PitrMode::Enabled,
                    "publication uncertainty while PITR is inactive"
                );
                ensure!(
                    state.obligations.get(&segment_id).is_some_and(|value| {
                        match value.wal_format {
                            PitrWalFormat::V9 => matches!(
                                value.state,
                                ObligationState::Frozen | ObligationState::Archiving
                            ),
                            _ => value.state == ObligationState::Sealed,
                        }
                    }),
                    "uncertain segment is not sealed or frozen"
                );
                state.uncertain_segment_id = Some(segment_id);
                state.mode = PitrMode::PublicationUncertain;
            }
            PitrManifestRecord::ArchivePublicationResolved {
                segment_id,
                durable,
            } => {
                ensure!(
                    state.mode == PitrMode::PublicationUncertain
                        && state.uncertain_segment_id == Some(segment_id),
                    "publication resolution does not match uncertainty"
                );
                if durable {
                    ensure_v9_archive_order(&state, segment_id)?;
                    if state.wal_lane_count >= 2 {
                        advance_multi_lane_archive_watermark(&mut state, segment_id)?;
                    }
                    let obligation = state
                        .obligations
                        .get_mut(&segment_id)
                        .ok_or_else(|| anyhow::anyhow!("resolved segment has no obligation"))?;
                    let valid = match obligation.wal_format {
                        PitrWalFormat::V9 => matches!(
                            obligation.state,
                            ObligationState::Frozen | ObligationState::Archiving
                        ),
                        _ => obligation.state == ObligationState::Sealed,
                    };
                    ensure!(valid, "resolved segment is not sealed or frozen");
                    obligation.state = ObligationState::Archived;
                } else if let Some(obligation) = state.obligations.get_mut(&segment_id)
                    && obligation.wal_format == PitrWalFormat::V9
                    && obligation.state == ObligationState::Archiving
                {
                    obligation.state = ObligationState::Frozen;
                }
                state.uncertain_segment_id = None;
                state.mode = PitrMode::Enabled;
            }
            PitrManifestRecord::SegmentReclaimable { segment_id } => transition_obligation(
                &mut state,
                segment_id,
                ObligationState::Archived,
                ObligationState::Reclaimable,
            )?,
            PitrManifestRecord::SegmentReclaimed { segment_id } => {
                let obligation = state
                    .obligations
                    .remove(&segment_id)
                    .ok_or_else(|| anyhow::anyhow!("reclaimed segment has no obligation"))?;
                ensure!(
                    obligation.state == ObligationState::Reclaimable,
                    "segment reclaimed before reclaimable"
                );
            }
            PitrManifestRecord::MultiLaneSegmentsReclaimed { segment_ids } => {
                apply_multi_lane_segments_reclaimed(&mut state, segment_ids)?;
            }
            PitrManifestRecord::SegmentAbandoned { segment_id } => {
                ensure!(
                    state.mode == PitrMode::ReconciliationRequired,
                    "segment abandoned outside forced-gap reconciliation"
                );
                let obligation = state
                    .obligations
                    .remove(&segment_id)
                    .ok_or_else(|| anyhow::anyhow!("abandoned segment has no obligation"))?;
                ensure!(
                    obligation.state == ObligationState::Abandoned,
                    "segment was not marked abandoned by coverage gap"
                );
            }
            PitrManifestRecord::RecordedAtAdvanced { recorded_at } => {
                ensure!(
                    state.mode == PitrMode::Enabled,
                    "recorded-time advance while PITR is inactive"
                );
                ensure!(
                    recorded_at.nanos < 1_000_000_000
                        && state
                            .last_recorded_at
                            .is_none_or(|previous| recorded_at >= previous),
                    "PITR recorded-time advance regresses or is invalid"
                );
                state.last_recorded_at = Some(recorded_at);
            }
            PitrManifestRecord::DisableClean => {
                ensure!(
                    state.mode == PitrMode::Enabled && state.obligations.is_empty(),
                    "clean disable has outstanding work"
                );
                ensure!(
                    state
                        .active_boundary
                        .is_none_or(|boundary| boundary.ticket_end == 0)
                        && state
                            .lane_boundaries
                            .values()
                            .all(|boundary| boundary.ticket_end == 0),
                    "clean disable has an unsealed Active WAL commit boundary"
                );
                state = disabled_lifecycle_state(&state);
            }
            PitrManifestRecord::CoverageGap(gap) => {
                ensure!(
                    matches!(
                        state.mode,
                        PitrMode::Enabled | PitrMode::PublicationUncertain
                    ),
                    "coverage gap while PITR is inactive"
                );
                ensure!(
                    Some(gap.repository_id) == state.repository_id
                        && Some(gap.timeline_id) == state.timeline_id
                        && Some(gap.archive_epoch_id) == state.archive_epoch_id
                        && Some(gap.after) == state.predecessor_anchor,
                    "coverage gap does not bind current epoch"
                );
                state.recovery_gap = Some(gap);
                state.uncertain_segment_id = None;
                state.v9_pending_switch_plan = None;
                for obligation in state.obligations.values_mut() {
                    if matches!(
                        obligation.state,
                        ObligationState::Sealing
                            | ObligationState::Sealed
                            | ObligationState::Freezing
                            | ObligationState::Frozen
                            | ObligationState::Archiving
                    ) {
                        obligation.state = ObligationState::Abandoned;
                    }
                }
                state.mode = PitrMode::ReconciliationRequired;
            }
            PitrManifestRecord::ReconciliationComplete => {
                ensure!(
                    state.mode == PitrMode::ReconciliationRequired && state.obligations.is_empty(),
                    "reconciliation has outstanding work"
                );
                state = disabled_lifecycle_state(&state);
            }
            PitrManifestRecord::Snapshot(mut snapshot) => {
                ensure!(!saw_record, "PITR snapshot is not the first record");
                snapshot.normalize_legacy_lane_boundaries();
                if snapshot.validate_for_snapshot_recovery()? {
                    pending_legacy_v7_boundary = Some(PendingLegacyV7Boundary::SnapshotRecovery);
                }
                state = *snapshot;
            }
        }
        if pending_legacy_v7_boundary.is_none() {
            state.validate()?;
        }
        saw_record = true;
    }
    if !allow_pending_legacy_boundary_recovery {
        ensure!(
            pending_legacy_v7_boundary != Some(PendingLegacyV7Boundary::SealedTransition),
            "sealed v7 transition is missing its successor Active boundary"
        );
        ensure!(
            pending_legacy_v7_boundary != Some(PendingLegacyV7Boundary::SnapshotRecovery),
            "legacy v7 Active boundary requires engine WAL-header recovery"
        );
    }

    Ok(state)
}

pub(crate) fn encode_pitr_snapshot(state: &PitrState) -> Result<Vec<u8>> {
    state.validate()?;
    let payload = serde_json::to_vec(state)?;
    ensure!(
        payload.len() <= MAX_PITR_SNAPSHOT_BYTES,
        "PITR snapshot exceeds the configured size limit"
    );
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| anyhow::anyhow!("PITR snapshot payload exceeds wire length"))?;
    let digest = pitr_snapshot_digest(PITR_MANIFEST_FORMAT_VERSION, payload_len, &payload);
    let mut encoded = Vec::with_capacity(PITR_SNAPSHOT_HEADER_LEN + payload.len());
    encoded.extend_from_slice(PITR_SNAPSHOT_MAGIC);
    encoded.extend_from_slice(&PITR_MANIFEST_FORMAT_VERSION.to_be_bytes());
    encoded.extend_from_slice(&payload_len.to_be_bytes());
    encoded.extend_from_slice(&digest);
    encoded.extend_from_slice(&payload);
    ensure!(
        encoded.len() <= MAX_PITR_SNAPSHOT_BYTES,
        "PITR snapshot exceeds the configured size limit"
    );

    Ok(encoded)
}

pub(crate) fn decode_pitr_snapshot(bytes: &[u8]) -> Result<PitrState> {
    ensure!(
        bytes.len() <= MAX_PITR_SNAPSHOT_BYTES,
        "PITR snapshot exceeds the configured size limit"
    );
    ensure!(
        bytes.len() >= PITR_SNAPSHOT_HEADER_LEN,
        "truncated PITR snapshot envelope"
    );
    ensure!(
        &bytes[..PITR_SNAPSHOT_MAGIC.len()] == PITR_SNAPSHOT_MAGIC,
        "invalid PITR snapshot magic"
    );
    let format_version = u32::from_be_bytes(bytes[5..9].try_into().unwrap());
    ensure!(
        matches!(
            format_version,
            LEGACY_PITR_MANIFEST_FORMAT_VERSION
                | PREVIOUS_PITR_MANIFEST_FORMAT_VERSION
                | PRE_V10_PITR_MANIFEST_FORMAT_VERSION
                | PRE_V11_PITR_MANIFEST_FORMAT_VERSION
                | PRE_V12_PITR_MANIFEST_FORMAT_VERSION
                | PITR_MANIFEST_FORMAT_VERSION
        ),
        "unsupported PITR snapshot version"
    );
    let payload_len_u32 = u32::from_be_bytes(bytes[9..13].try_into().unwrap());
    let payload_len = usize::try_from(payload_len_u32)
        .map_err(|_| anyhow::anyhow!("PITR snapshot payload length is invalid"))?;
    ensure!(
        payload_len == bytes.len() - PITR_SNAPSHOT_HEADER_LEN,
        "PITR snapshot payload length does not match envelope"
    );
    let payload = &bytes[PITR_SNAPSHOT_HEADER_LEN..];
    ensure!(
        pitr_snapshot_digest(format_version, payload_len_u32, payload).as_slice()
            == &bytes[13..PITR_SNAPSHOT_HEADER_LEN],
        "PITR snapshot digest mismatch"
    );
    let payload_value: serde_json::Value = serde_json::from_slice(payload)?;
    if format_version >= PRE_V11_PITR_MANIFEST_FORMAT_VERSION {
        require_active_boundary_formats(&payload_value)?;
    }
    if format_version < PRE_V12_PITR_MANIFEST_FORMAT_VERSION {
        reject_pre_v11_multi_lane_keys(&payload_value)?;
    }
    if format_version < PITR_MANIFEST_FORMAT_VERSION {
        reject_pre_v12_v9_keys(&payload_value)?;
    }
    let mut state: PitrState = serde_json::from_value(payload_value)?;
    if format_version < PRE_V12_PITR_MANIFEST_FORMAT_VERSION {
        ensure!(
            state.wal_lane_count == 1
                && state.lane_boundaries.is_empty()
                && state.lane_predecessor_anchors.is_empty()
                && state.lane_archive_watermarks.is_empty()
                && state
                    .obligations
                    .values()
                    .all(|ob| ob.sealed_resolved_commit_ts.is_none()),
            "pre-v11 PITR snapshot cannot carry multi-lane state"
        );
    }
    if format_version < PITR_MANIFEST_FORMAT_VERSION {
        ensure!(
            state.v9_pending_switch_plan.is_none()
                && state.v9_installed_switch_plan.is_none()
                && !matches!(
                    state.predecessor_anchor,
                    Some(PersistedChainAnchor::LogicalSegmentV9 { .. })
                )
                && state
                    .active_boundary
                    .is_none_or(|b| b.wal_format != PitrWalFormat::V9)
                && state
                    .lane_boundaries
                    .values()
                    .all(|b| b.wal_format != PitrWalFormat::V9)
                && state.obligations.values().all(|ob| {
                    ob.wal_format != PitrWalFormat::V9
                        && ob.v9_frozen_boundary.is_none()
                        && !matches!(
                            ob.state,
                            ObligationState::Freezing
                                | ObligationState::Frozen
                                | ObligationState::Archiving
                        )
                }),
            "pre-v12 PITR snapshot cannot carry V9 state"
        );
    }
    if format_version == LEGACY_PITR_MANIFEST_FORMAT_VERSION {
        migrate_legacy_snapshot_obligations(&mut state)?;
    }
    state.normalize_legacy_lane_boundaries();
    state.validate()?;

    Ok(state)
}

pub(crate) fn encode_pitr_record(record: &PitrManifestRecord) -> Result<Vec<u8>> {
    let payload = serde_json::to_vec(record)?;
    ensure!(
        payload.len() <= MAX_PITR_SNAPSHOT_BYTES,
        "PITR manifest record exceeds the configured size limit"
    );
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| anyhow::anyhow!("PITR manifest record exceeds wire length"))?;
    let digest = pitr_record_digest(PITR_MANIFEST_FORMAT_VERSION, payload_len, &payload);
    let mut encoded = Vec::with_capacity(PITR_RECORD_HEADER_LEN + payload.len());
    encoded.extend_from_slice(PITR_RECORD_MAGIC);
    encoded.extend_from_slice(&PITR_MANIFEST_FORMAT_VERSION.to_be_bytes());
    encoded.extend_from_slice(&payload_len.to_be_bytes());
    encoded.extend_from_slice(&digest);
    encoded.extend_from_slice(&payload);

    Ok(encoded)
}

pub(crate) fn decode_pitr_record(bytes: &[u8]) -> Result<PitrManifestRecord> {
    ensure!(
        bytes.len() <= MAX_PITR_SNAPSHOT_BYTES,
        "PITR manifest record exceeds the configured size limit"
    );
    ensure!(
        bytes.len() >= PITR_RECORD_HEADER_LEN,
        "truncated PITR manifest record envelope"
    );
    ensure!(
        &bytes[..PITR_RECORD_MAGIC.len()] == PITR_RECORD_MAGIC,
        "invalid PITR manifest record magic"
    );
    let format_version = u32::from_be_bytes(bytes[5..9].try_into().unwrap());
    ensure!(
        matches!(
            format_version,
            LEGACY_PITR_MANIFEST_FORMAT_VERSION
                | PREVIOUS_PITR_MANIFEST_FORMAT_VERSION
                | PRE_V10_PITR_MANIFEST_FORMAT_VERSION
                | PRE_V11_PITR_MANIFEST_FORMAT_VERSION
                | PRE_V12_PITR_MANIFEST_FORMAT_VERSION
                | PITR_MANIFEST_FORMAT_VERSION
        ),
        "unsupported PITR manifest record version"
    );
    let payload_len_u32 = u32::from_be_bytes(bytes[9..13].try_into().unwrap());
    let payload_len = usize::try_from(payload_len_u32)
        .map_err(|_| anyhow::anyhow!("PITR manifest record payload length is invalid"))?;
    ensure!(
        payload_len == bytes.len() - PITR_RECORD_HEADER_LEN,
        "PITR manifest record payload length does not match envelope"
    );
    let payload = &bytes[PITR_RECORD_HEADER_LEN..];
    ensure!(
        pitr_record_digest(format_version, payload_len_u32, payload).as_slice()
            == &bytes[13..PITR_RECORD_HEADER_LEN],
        "PITR manifest record digest mismatch"
    );

    let payload_value: serde_json::Value = serde_json::from_slice(payload)?;
    if format_version >= PRE_V11_PITR_MANIFEST_FORMAT_VERSION {
        require_active_boundary_formats(&payload_value)?;
    }
    if format_version < PRE_V12_PITR_MANIFEST_FORMAT_VERSION
        && let Some(snapshot_value) = payload_value.get("Snapshot")
    {
        reject_pre_v11_multi_lane_keys(snapshot_value)?;
    }
    if format_version < PITR_MANIFEST_FORMAT_VERSION {
        reject_pre_v12_v9_keys(&payload_value)?;
    }
    let mut record: PitrManifestRecord = serde_json::from_value(payload_value)?;
    if format_version < PRE_V12_PITR_MANIFEST_FORMAT_VERSION {
        ensure!(
            !matches!(
                record,
                PitrManifestRecord::EnableIntentMultiLane { .. }
                    | PitrManifestRecord::EnableCompleteMultiLane { .. }
                    | PitrManifestRecord::LaneActiveBoundaryAdvanced { .. }
                    | PitrManifestRecord::MultiLaneSealStarted { .. }
                    | PitrManifestRecord::MultiLaneSegmentSealed { .. }
                    | PitrManifestRecord::MultiLaneSegmentsReclaimed { .. }
            ),
            "pre-v11 PITR manifest record cannot carry multi-lane variants"
        );
    }
    if format_version < PITR_MANIFEST_FORMAT_VERSION {
        ensure!(
            !matches!(
                record,
                PitrManifestRecord::V9FreezeStarted { .. }
                    | PitrManifestRecord::V9GenerationInstalled { .. }
                    | PitrManifestRecord::V9SegmentArchiving { .. }
                    | PitrManifestRecord::V9SegmentArchiveFailed { .. }
            ),
            "pre-v12 PITR manifest record cannot carry V9 variants"
        );
    }
    if let PitrManifestRecord::Snapshot(state) = &mut record {
        if format_version < PRE_V12_PITR_MANIFEST_FORMAT_VERSION {
            ensure!(
                state.wal_lane_count == 1
                    && state.lane_boundaries.is_empty()
                    && state.lane_predecessor_anchors.is_empty()
                    && state.lane_archive_watermarks.is_empty()
                    && state
                        .obligations
                        .values()
                        .all(|ob| ob.sealed_resolved_commit_ts.is_none()),
                "pre-v11 PITR snapshot cannot carry multi-lane state"
            );
        }
        if format_version < PITR_MANIFEST_FORMAT_VERSION {
            ensure!(
                state.v9_pending_switch_plan.is_none()
                    && state.v9_installed_switch_plan.is_none()
                    && state
                        .obligations
                        .values()
                        .all(|ob| ob.v9_frozen_boundary.is_none()),
                "pre-v12 PITR snapshot cannot carry V9 state"
            );
        }
        if format_version == LEGACY_PITR_MANIFEST_FORMAT_VERSION {
            migrate_legacy_snapshot_obligations(state)?;
        }
        state.normalize_legacy_lane_boundaries();
        state.validate()?;
    }

    Ok(record)
}

fn reject_pre_v11_multi_lane_keys(value: &serde_json::Value) -> Result<()> {
    if let Some(object) = value.as_object() {
        ensure!(
            !object.contains_key("wal_lane_count")
                && !object.contains_key("lane_boundaries")
                && !object.contains_key("lane_predecessor_anchors")
                && !object.contains_key("lane_reclaimed_anchors")
                && !object.contains_key("lane_archive_watermarks"),
            "pre-v11 PITR snapshot cannot contain multi-lane fields"
        );
        if let Some(obligations) = object.get("obligations").and_then(|v| v.as_object()) {
            for ob in obligations.values() {
                ensure!(
                    ob.as_object()
                        .is_none_or(|map| !map.contains_key("sealed_resolved_commit_ts")),
                    "pre-v11 PITR obligation cannot contain sealed_resolved_commit_ts"
                );
            }
        }
    }

    Ok(())
}

fn reject_pre_v12_v9_keys(value: &serde_json::Value) -> Result<()> {
    match value {
        serde_json::Value::Object(object) => {
            for forbidden in [
                "v9_pending_switch_plan",
                "v9_installed_switch_plan",
                "v9_frozen_boundary",
                "lane_reclaimed_anchors",
                "LogicalSegmentV9",
                "V9FreezeStarted",
                "V9GenerationInstalled",
                "V9SegmentArchiving",
                "V9SegmentArchiveFailed",
            ] {
                ensure!(
                    !object.contains_key(forbidden),
                    "pre-v12 PITR manifest cannot contain V9 field {forbidden}"
                );
            }
            if object.get("wal_format").and_then(|v| v.as_str()) == Some("V9") {
                anyhow::bail!("pre-v12 PITR manifest cannot contain V9 wal_format");
            }
            if matches!(
                object.get("state").and_then(|v| v.as_str()),
                Some("Freezing" | "Frozen" | "Archiving")
            ) {
                anyhow::bail!("pre-v12 PITR manifest cannot contain V9 obligation state");
            }
            for child in object.values() {
                reject_pre_v12_v9_keys(child)?;
            }
        }
        serde_json::Value::Array(array) => {
            for child in array {
                reject_pre_v12_v9_keys(child)?;
            }
        }
        _ => {}
    }

    Ok(())
}

/// New manifest envelopes must carry the digest format on every persisted
/// Active boundary. Older envelopes may omit it because their only framed
/// Active format was v7, and `ActiveBoundary` supplies that legacy default.
fn require_active_boundary_formats(value: &serde_json::Value) -> Result<()> {
    match value {
        serde_json::Value::Object(object) => {
            let is_active_boundary = [
                "timeline_id",
                "archive_epoch_id",
                "segment_id",
                "incarnation",
                "ticket_end",
                "durable_end",
                "last_commit_ts",
                "prefix_digest",
            ]
            .iter()
            .all(|field| object.contains_key(*field));
            ensure!(
                !is_active_boundary || object.contains_key("wal_format"),
                "current PITR manifest omits Active WAL format identity"
            );
            for child in object.values() {
                require_active_boundary_formats(child)?;
            }
        }
        serde_json::Value::Array(array) => {
            for child in array {
                require_active_boundary_formats(child)?;
            }
        }
        _ => {}
    }

    Ok(())
}

/// Migrate a snapshot selected by a pre-v8 persisted manifest version.
/// Current snapshots must validate without this compatibility inference.
pub(crate) fn migrate_legacy_snapshot_obligations(state: &mut PitrState) -> Result<()> {
    for (&segment_id, obligation) in &mut state.obligations {
        if obligation.wal_format == PitrWalFormat::Unspecified {
            match (
                obligation.immutable_boundary,
                state.active_boundary,
                obligation.state,
            ) {
                (Some(_), _, _) => obligation.wal_format = PitrWalFormat::V7,
                (None, None, ObligationState::Sealing) => {
                    obligation.wal_format = PitrWalFormat::LegacyV5V6;
                }
                (None, _, _) => anyhow::bail!(
                    "pre-v8 PITR snapshot has an ambiguous {:?} obligation for segment {segment_id}; {PRE_V8_OBLIGATION_UPGRADE_GUIDANCE}",
                    obligation.state,
                ),
            }
        }
    }

    state.validate()
}

fn pitr_snapshot_digest(format_version: u32, payload_len: u32, payload: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    if format_version == LEGACY_PITR_MANIFEST_FORMAT_VERSION {
        digest.update(b"TOYKV-PITR-SNAPSHOT-V1");
    } else {
        digest.update(b"TOYKV-PITR-SNAPSHOT-V2");
        digest.update(format_version.to_be_bytes());
    }
    digest.update(payload_len.to_be_bytes());
    digest.update(payload);

    digest.finalize().into()
}

fn pitr_record_digest(format_version: u32, payload_len: u32, payload: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    if format_version == LEGACY_PITR_MANIFEST_FORMAT_VERSION {
        digest.update(b"TOYKV-PITR-RECORD-V1");
    } else {
        digest.update(b"TOYKV-PITR-RECORD-V2");
        digest.update(format_version.to_be_bytes());
    }
    digest.update(payload_len.to_be_bytes());
    digest.update(payload);

    digest.finalize().into()
}

pub(crate) fn encode_pitr_record_stream(records: &[PitrManifestRecord]) -> Result<Vec<u8>> {
    let mut encoded = Vec::new();

    for record in records {
        let frame = encode_pitr_record(record)?;
        let frame_len = u32::try_from(frame.len())
            .map_err(|_| anyhow::anyhow!("PITR manifest record frame is too large"))?;
        encoded.extend_from_slice(&frame_len.to_be_bytes());
        encoded.extend_from_slice(&frame);
        ensure!(
            encoded.len() <= MAX_PITR_RECORD_STREAM_BYTES,
            "PITR manifest record stream exceeds the configured size limit"
        );
    }

    Ok(encoded)
}

pub(crate) fn decode_pitr_record_stream(bytes: &[u8]) -> Result<Vec<PitrManifestRecord>> {
    ensure!(
        bytes.len() <= MAX_PITR_RECORD_STREAM_BYTES,
        "PITR manifest record stream exceeds the configured size limit"
    );
    let mut offset = 0;
    let mut records = Vec::new();

    while offset < bytes.len() {
        ensure!(
            bytes.len() - offset >= 4,
            "truncated PITR manifest record frame length"
        );
        let frame_len = usize::try_from(u32::from_be_bytes(
            bytes[offset..offset + 4].try_into().unwrap(),
        ))
        .map_err(|_| anyhow::anyhow!("PITR manifest record frame length is invalid"))?;
        offset += 4;
        ensure!(
            frame_len > 0 && frame_len <= bytes.len() - offset,
            "invalid PITR manifest record frame length"
        );
        records.push(decode_pitr_record(&bytes[offset..offset + frame_len])?);
        offset += frame_len;
    }

    Ok(records)
}

pub(crate) fn replay_pitr_record_stream(bytes: &[u8]) -> Result<PitrState> {
    replay_pitr_records(decode_pitr_record_stream(bytes)?)
}

#[derive(Clone, Debug, Default)]
pub(crate) struct PitrManifestLog {
    records: Vec<PitrManifestRecord>,
    encoded: Vec<u8>,
    state: PitrState,
}

impl PitrManifestLog {
    pub(crate) fn recover(encoded: &[u8]) -> Result<Self> {
        let records = decode_pitr_record_stream(encoded)?;
        let state = replay_pitr_records(records.clone())?;

        Ok(Self {
            records,
            encoded: encoded.to_vec(),
            state,
        })
    }

    pub(crate) fn append(&mut self, record: PitrManifestRecord) -> Result<()> {
        let mut records = self.records.clone();
        records.push(record.clone());
        let state = replay_pitr_records(records.clone())?;
        let frame = encode_pitr_record_stream(std::slice::from_ref(&record))?;
        ensure!(
            self.encoded.len() + frame.len() <= MAX_PITR_RECORD_STREAM_BYTES,
            "PITR manifest record stream exceeds the configured size limit"
        );
        self.records = records;
        self.encoded.extend_from_slice(&frame);
        self.state = state;

        Ok(())
    }

    pub(crate) fn records(&self) -> &[PitrManifestRecord] {
        &self.records
    }

    pub(crate) fn encoded(&self) -> &[u8] {
        &self.encoded
    }

    pub(crate) fn state(&self) -> &PitrState {
        &self.state
    }
}

fn disabled_lifecycle_state(state: &PitrState) -> PitrState {
    let mut disabled = state.clone();
    disabled.mode = PitrMode::Disabled;
    disabled.active_segment_id = None;
    disabled.active_boundary = None;
    disabled.wal_lane_count = 1;
    disabled.lane_boundaries.clear();
    disabled.lane_predecessor_anchors.clear();
    disabled.lane_reclaimed_anchors.clear();
    disabled.lane_archive_watermarks.clear();
    disabled.obligations.clear();
    disabled.uncertain_segment_id = None;
    disabled.v9_pending_switch_plan = None;
    disabled.v9_installed_switch_plan = None;

    disabled
}

fn obligation_frozen_active_boundary(obligation: &PitrObligation) -> Option<ActiveBoundary> {
    obligation
        .immutable_boundary
        .map(|immutable| immutable.active)
        .or_else(|| obligation.v9_frozen_boundary.map(|frozen| frozen.active))
}

fn apply_multi_lane_seal_started(
    state: &mut PitrState,
    lanes: BTreeMap<u8, MultiLaneSealStartEntry>,
) -> Result<()> {
    ensure!(
        state.mode == PitrMode::Enabled,
        "multi-lane seal started while PITR is not enabled"
    );
    ensure!(
        state.wal_lane_count >= 2,
        "MultiLaneSealStarted requires a multi-lane PITR state"
    );
    ensure!(
        lanes.len() == usize::from(state.wal_lane_count),
        "MultiLaneSealStarted lane count does not match wal_lane_count"
    );

    let mut seen_successors = HashSet::with_capacity(lanes.len());
    let mut max_successor_id = 0_u64;
    for lane_id in 0..state.wal_lane_count {
        let entry = *lanes
            .get(&lane_id)
            .ok_or_else(|| anyhow::anyhow!("MultiLaneSealStarted is missing lane {lane_id}"))?;
        let active = *state.lane_boundaries.get(&lane_id).ok_or_else(|| {
            anyhow::anyhow!("multi-lane PITR state is missing lane {lane_id} Active boundary")
        })?;
        ensure!(
            entry.segment_id == active.segment_id,
            "multi-lane seal does not name lane {lane_id} active segment"
        );
        ensure!(
            entry.successor_segment_id >= state.next_segment_id,
            "multi-lane successor segment ID is not monotonic"
        );
        ensure!(
            seen_successors.insert(entry.successor_segment_id),
            "duplicate multi-lane successor segment ID"
        );
        ensure!(
            !state.obligations.contains_key(&entry.segment_id),
            "duplicate multi-lane sealing obligation"
        );
        entry.immutable_boundary.validate()?;
        ensure!(
            entry.immutable_boundary.active == active
                && active.wal_format == PitrWalFormat::V8
                && active.wal_header_flags & crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE
                    != 0
                && active.lane_id == lane_id
                && active.lane_count == state.wal_lane_count,
            "multi-lane sealing intent disagrees with lane {lane_id} Active boundary"
        );
        validate_active_sealing_length(active, entry.immutable_boundary.sealed_end)?;
        max_successor_id = max_successor_id.max(entry.successor_segment_id);
    }

    state.next_segment_id = max_successor_id
        .checked_add(1)
        .ok_or_else(|| anyhow::anyhow!("successor segment ID exhausted"))?;
    for lane_id in 0..state.wal_lane_count {
        let entry = lanes[&lane_id];
        state.obligations.insert(
            entry.segment_id,
            PitrObligation {
                state: ObligationState::Sealing,
                successor_segment_id: entry.successor_segment_id,
                logical_length: entry.immutable_boundary.sealed_end,
                wal_format: PitrWalFormat::V8,
                immutable_boundary: Some(entry.immutable_boundary),
                v9_frozen_boundary: None,
                migration_successor_boundary: None,
                lane_id,
                sealed_resolved_commit_ts: None,
            },
        );
    }

    Ok(())
}

fn apply_multi_lane_segment_sealed(
    state: &mut PitrState,
    lanes: BTreeMap<u8, MultiLaneSegmentSealedEntry>,
    last_recorded_at: Option<PersistedRecordedAt>,
    last_commit_anchor: Option<PersistedCommitAnchor>,
) -> Result<()> {
    ensure!(
        matches!(
            state.mode,
            PitrMode::Enabled | PitrMode::ReconciliationRequired
        ),
        "multi-lane segment sealed while PITR is inactive"
    );
    ensure!(
        state.wal_lane_count >= 2,
        "MultiLaneSegmentSealed requires a multi-lane PITR state"
    );
    ensure!(
        lanes.len() == usize::from(state.wal_lane_count),
        "MultiLaneSegmentSealed lane count does not match wal_lane_count"
    );

    let mut seen_commit_ts = HashSet::with_capacity(lanes.len());
    for (&segment, obligation) in &state.obligations {
        let is_active_abandoned = obligation.state == ObligationState::Abandoned
            && state
                .lane_boundaries
                .get(&obligation.lane_id)
                .is_some_and(|boundary| boundary.segment_id == segment);
        if !matches!(
            obligation.state,
            ObligationState::Sealing | ObligationState::Freezing
        ) && !is_active_abandoned
            && let Some(active) = obligation_frozen_active_boundary(obligation)
            && active.ticket_end != 0
        {
            seen_commit_ts.insert(active.last_commit_ts);
        }
    }
    let mut max_sealed_commit: Option<(u64, u64)> = None;
    let mut successor_format: Option<PitrWalFormat> = None;
    for lane_id in 0..state.wal_lane_count {
        let entry = *lanes
            .get(&lane_id)
            .ok_or_else(|| anyhow::anyhow!("MultiLaneSegmentSealed is missing lane {lane_id}"))?;
        let active = *state.lane_boundaries.get(&lane_id).ok_or_else(|| {
            anyhow::anyhow!("multi-lane PITR state is missing lane {lane_id} Active boundary")
        })?;
        ensure!(
            entry.segment_id == active.segment_id,
            "multi-lane sealed segment does not match lane {lane_id} Active boundary"
        );
        let obligation = *state
            .obligations
            .get(&entry.segment_id)
            .ok_or_else(|| anyhow::anyhow!("multi-lane sealed segment has no obligation"))?;
        ensure!(
            obligation.state == ObligationState::Sealing
                && obligation.lane_id == lane_id
                && obligation.wal_format == PitrWalFormat::V8
                && obligation.migration_successor_boundary.is_none(),
            "multi-lane segment sealed out of order or with incompatible obligation"
        );
        let immutable = obligation.immutable_boundary.ok_or_else(|| {
            anyhow::anyhow!("multi-lane sealing obligation is missing its immutable boundary")
        })?;
        ensure!(
            immutable.active == active,
            "multi-lane sealed obligation disagrees with lane {lane_id} Active boundary"
        );
        let PersistedChainAnchor::Segment {
            segment_id: anchor_segment_id,
            wal_digest,
            ..
        } = entry.segment_anchor
        else {
            anyhow::bail!("multi-lane sealed anchor is not a segment anchor");
        };
        ensure!(
            anchor_segment_id == entry.segment_id && wal_digest == immutable.wal_digest,
            "multi-lane sealed anchor does not match lane {lane_id} immutable WAL digest"
        );
        let successor = entry.successor_active_boundary;
        successor.validate()?;
        ensure!(
            matches!(successor.wal_format, PitrWalFormat::V8 | PitrWalFormat::V9)
                && successor.wal_header_flags
                    & crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE
                    != 0
                && Some(successor.timeline_id) == state.timeline_id
                && Some(successor.archive_epoch_id) == state.archive_epoch_id
                && successor.segment_id == obligation.successor_segment_id
                && successor.lane_id == lane_id
                && successor.lane_count == state.wal_lane_count
                && successor.ticket_end == 0
                && successor.durable_end == 4096
                && successor.last_commit_ts == 0,
            "multi-lane sealed successor boundary is not the empty Active prefix"
        );
        if let Some(expected_fmt) = successor_format {
            ensure!(
                successor.wal_format == expected_fmt,
                "multi-lane sealed successors must share a single WAL format"
            );
        } else {
            successor_format = Some(successor.wal_format);
        }
        match successor.wal_format {
            PitrWalFormat::V8 => validate_v8_empty_successor_prefix_binding(
                successor,
                entry.segment_anchor,
                "multi-lane successor",
            )?,
            PitrWalFormat::V9 => validate_v9_empty_successor_prefix_binding(
                successor,
                entry.segment_anchor,
                "multi-lane v9 successor",
            )?,
            _ => unreachable!(),
        }
        if immutable.active.ticket_end != 0 {
            let commit_ts = immutable.active.last_commit_ts;
            ensure!(
                seen_commit_ts.insert(commit_ts),
                "multi-lane sealed segments share duplicate last_commit_ts"
            );
            if max_sealed_commit.is_none_or(|(_, max_ts)| commit_ts > max_ts) {
                max_sealed_commit = Some((entry.segment_id, commit_ts));
            }
        }
    }

    match max_sealed_commit {
        None => {
            ensure!(
                last_commit_anchor.is_none() && last_recorded_at.is_none(),
                "empty multi-lane rotation cannot carry sealed commit metadata"
            );
        }
        Some((max_segment_id, max_commit_ts)) => {
            ensure!(
                last_commit_anchor.is_some_and(|anchor| {
                    anchor.segment_id == max_segment_id && anchor.commit_ts == max_commit_ts
                }),
                "multi-lane sealed commit anchor does not match the highest non-empty lane"
            );
            apply_high_water(state, max_segment_id, last_recorded_at, last_commit_anchor)?;
        }
    }

    let barrier_resolved_commit_ts = state.last_commit_anchor.map(|anchor| anchor.commit_ts);
    for lane_id in 0..state.wal_lane_count {
        let entry = lanes[&lane_id];
        state
            .lane_boundaries
            .insert(lane_id, entry.successor_active_boundary);
        state
            .lane_predecessor_anchors
            .insert(lane_id, entry.segment_anchor);
        let obligation = state
            .obligations
            .get_mut(&entry.segment_id)
            .ok_or_else(|| anyhow::anyhow!("multi-lane sealed segment obligation disappeared"))?;
        obligation.state = ObligationState::Sealed;
        obligation.migration_successor_boundary = None;
        obligation.sealed_resolved_commit_ts = barrier_resolved_commit_ts;
    }
    let lane0 = lanes[&0];
    state.active_segment_id = Some(lane0.successor_active_boundary.segment_id);
    state.active_boundary = Some(lane0.successor_active_boundary);
    state.predecessor_anchor = Some(lane0.segment_anchor);

    Ok(())
}

fn apply_v9_freeze_started(
    state: &mut PitrState,
    lanes: BTreeMap<u8, V9FreezeStartEntry>,
    switch_plan: V9SuccessorSwitchPlan,
) -> Result<()> {
    ensure!(
        state.mode == PitrMode::Enabled,
        "V9 freeze started while PITR is not enabled"
    );
    ensure!(
        state.v9_pending_switch_plan.is_none(),
        "V9 freeze started while another switch plan is pending"
    );
    ensure!(
        state.obligations.values().all(|ob| !matches!(
            ob.state,
            ObligationState::Sealing | ObligationState::Freezing
        )),
        "V9 freeze started while another sealing or freezing obligation is active"
    );
    switch_plan.validate(state.wal_lane_count)?;
    ensure!(
        lanes.len() == usize::from(state.wal_lane_count),
        "V9FreezeStarted lane count does not match wal_lane_count"
    );

    let mut max_successor_id = 0_u64;
    for lane_id in 0..state.wal_lane_count {
        let entry = *lanes
            .get(&lane_id)
            .ok_or_else(|| anyhow::anyhow!("V9FreezeStarted is missing lane {lane_id}"))?;
        let plan_lane = switch_plan.lanes[&lane_id];
        let active = if state.wal_lane_count > 1 {
            *state.lane_boundaries.get(&lane_id).ok_or_else(|| {
                anyhow::anyhow!("multi-lane PITR state is missing lane {lane_id} Active boundary")
            })?
        } else {
            state.active_boundary.ok_or_else(|| {
                anyhow::anyhow!("single-lane PITR state is missing Active boundary")
            })?
        };
        let predecessor = if state.wal_lane_count > 1 {
            *state
                .lane_predecessor_anchors
                .get(&lane_id)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "multi-lane PITR state is missing lane {lane_id} predecessor anchor"
                    )
                })?
        } else {
            state.predecessor_anchor.ok_or_else(|| {
                anyhow::anyhow!("single-lane PITR state is missing predecessor anchor")
            })?
        };
        ensure!(
            active.wal_format == PitrWalFormat::V9 && entry.segment_id == active.segment_id,
            "V9FreezeStarted does not name lane {lane_id} active V9 segment"
        );
        ensure!(
            plan_lane.frozen_segment_id == entry.segment_id,
            "V9 switch plan lane {lane_id} frozen segment mismatch"
        );
        ensure!(
            plan_lane.successor_segment_id >= state.next_segment_id,
            "V9 successor segment ID is not monotonic"
        );
        ensure!(
            !state.obligations.contains_key(&entry.segment_id),
            "duplicate V9 freezing obligation"
        );
        entry.frozen_boundary.validate()?;
        ensure!(
            entry.frozen_boundary.active == active
                && active.lane_id == lane_id
                && (state.wal_lane_count == 1 || active.lane_count == state.wal_lane_count),
            "V9 freeze boundary disagrees with lane {lane_id} Active boundary"
        );
        entry.frozen_boundary.verify_digest(predecessor)?;
        max_successor_id = max_successor_id.max(plan_lane.successor_segment_id);
    }

    state.next_segment_id = max_successor_id
        .checked_add(1)
        .ok_or_else(|| anyhow::anyhow!("successor segment ID exhausted"))?;
    for lane_id in 0..state.wal_lane_count {
        let entry = lanes[&lane_id];
        let plan_lane = switch_plan.lanes[&lane_id];
        state.obligations.insert(
            entry.segment_id,
            PitrObligation {
                state: ObligationState::Freezing,
                successor_segment_id: plan_lane.successor_segment_id,
                logical_length: entry.frozen_boundary.sealed_end,
                wal_format: PitrWalFormat::V9,
                immutable_boundary: None,
                v9_frozen_boundary: Some(entry.frozen_boundary),
                migration_successor_boundary: None,
                lane_id,
                sealed_resolved_commit_ts: None,
            },
        );
    }
    state.v9_pending_switch_plan = Some(switch_plan);

    Ok(())
}

fn apply_v9_generation_installed(
    state: &mut PitrState,
    lanes: BTreeMap<u8, V9GenerationInstalledEntry>,
    switch_plan: V9SuccessorSwitchPlan,
    last_recorded_at: Option<PersistedRecordedAt>,
    last_commit_anchor: Option<PersistedCommitAnchor>,
) -> Result<()> {
    ensure!(
        matches!(
            state.mode,
            PitrMode::Enabled | PitrMode::ReconciliationRequired
        ),
        "V9 generation installed while PITR is inactive"
    );
    ensure!(
        state.v9_pending_switch_plan.as_ref() == Some(&switch_plan),
        "V9GenerationInstalled switch plan does not match pending V9FreezeStarted plan"
    );
    switch_plan.validate(state.wal_lane_count)?;
    ensure!(
        lanes.len() == usize::from(state.wal_lane_count),
        "V9GenerationInstalled lane count does not match wal_lane_count"
    );

    let mut seen_commit_ts = HashSet::with_capacity(lanes.len());
    for (&segment, obligation) in &state.obligations {
        let is_active_abandoned = obligation.state == ObligationState::Abandoned
            && if state.wal_lane_count > 1 {
                state
                    .lane_boundaries
                    .get(&obligation.lane_id)
                    .is_some_and(|boundary| boundary.segment_id == segment)
            } else {
                state.active_segment_id == Some(segment)
            };
        if !matches!(
            obligation.state,
            ObligationState::Sealing | ObligationState::Freezing
        ) && !is_active_abandoned
            && let Some(active) = obligation_frozen_active_boundary(obligation)
            && active.ticket_end != 0
        {
            seen_commit_ts.insert(active.last_commit_ts);
        }
    }

    let mut max_frozen_commit: Option<(u64, u64)> = None;
    for lane_id in 0..state.wal_lane_count {
        let entry = *lanes
            .get(&lane_id)
            .ok_or_else(|| anyhow::anyhow!("V9GenerationInstalled is missing lane {lane_id}"))?;
        let plan_lane = switch_plan.lanes[&lane_id];
        let active = if state.wal_lane_count > 1 {
            *state.lane_boundaries.get(&lane_id).ok_or_else(|| {
                anyhow::anyhow!("multi-lane PITR state is missing lane {lane_id} Active boundary")
            })?
        } else {
            state.active_boundary.ok_or_else(|| {
                anyhow::anyhow!("single-lane PITR state is missing Active boundary")
            })?
        };
        ensure!(
            entry.segment_id == active.segment_id
                && entry.segment_id == plan_lane.frozen_segment_id,
            "V9GenerationInstalled does not match lane {lane_id} active segment"
        );
        let obligation = *state
            .obligations
            .get(&entry.segment_id)
            .ok_or_else(|| anyhow::anyhow!("V9 frozen segment has no obligation"))?;
        ensure!(
            obligation.state == ObligationState::Freezing
                && obligation.lane_id == lane_id
                && obligation.wal_format == PitrWalFormat::V9
                && obligation.successor_segment_id == plan_lane.successor_segment_id,
            "V9 generation installed out of order or with incompatible obligation"
        );
        let frozen = obligation.v9_frozen_boundary.ok_or_else(|| {
            anyhow::anyhow!("V9 freezing obligation is missing its frozen boundary")
        })?;
        ensure!(
            frozen.active == active,
            "V9 freezing obligation disagrees with lane {lane_id} Active boundary"
        );
        ensure!(
            entry.segment_anchor
                == PersistedChainAnchor::LogicalSegmentV9 {
                    segment_id: entry.segment_id,
                    logical_anchor_digest: frozen.logical_anchor_digest,
                },
            "V9 generation anchor does not match lane {lane_id} frozen logical digest"
        );
        let successor = entry.successor_active_boundary;
        successor.validate()?;
        let expected_lane_count = if state.wal_lane_count > 1 {
            state.wal_lane_count
        } else {
            0
        };
        ensure!(
            successor.wal_format == PitrWalFormat::V9
                && successor.wal_header_flags == plan_lane.successor_header_flags
                && successor.incarnation == plan_lane.successor_incarnation
                && Some(successor.timeline_id) == state.timeline_id
                && Some(successor.archive_epoch_id) == state.archive_epoch_id
                && successor.segment_id == plan_lane.successor_segment_id
                && successor.lane_id == lane_id
                && successor.lane_count == expected_lane_count
                && successor.ticket_end == 0
                && successor.durable_end == 4096
                && successor.last_commit_ts == 0,
            "V9 successor boundary does not match planned empty Active prefix"
        );
        validate_v9_empty_successor_prefix_binding(
            successor,
            entry.segment_anchor,
            "v9 successor",
        )?;
        if frozen.active.ticket_end != 0 {
            let commit_ts = frozen.active.last_commit_ts;
            ensure!(
                seen_commit_ts.insert(commit_ts),
                "V9 frozen segments share duplicate last_commit_ts"
            );
            if max_frozen_commit.is_none_or(|(_, max_ts)| commit_ts > max_ts) {
                max_frozen_commit = Some((entry.segment_id, commit_ts));
            }
        }
    }

    match max_frozen_commit {
        None => {
            ensure!(
                last_commit_anchor.is_none() && last_recorded_at.is_none(),
                "empty V9 rotation cannot carry commit metadata"
            );
        }
        Some((max_segment_id, max_commit_ts)) => {
            ensure!(
                last_commit_anchor.is_some_and(|anchor| {
                    anchor.segment_id == max_segment_id && anchor.commit_ts == max_commit_ts
                }),
                "V9 commit anchor does not match the highest non-empty lane"
            );
            apply_high_water(state, max_segment_id, last_recorded_at, last_commit_anchor)?;
        }
    }

    let barrier_resolved_commit_ts = (state.wal_lane_count > 1)
        .then_some(state.last_commit_anchor.map(|anchor| anchor.commit_ts))
        .flatten();
    for lane_id in 0..state.wal_lane_count {
        let entry = lanes[&lane_id];
        if state.wal_lane_count > 1 {
            state
                .lane_boundaries
                .insert(lane_id, entry.successor_active_boundary);
            state
                .lane_predecessor_anchors
                .insert(lane_id, entry.segment_anchor);
        }
        let obligation = state
            .obligations
            .get_mut(&entry.segment_id)
            .ok_or_else(|| anyhow::anyhow!("V9 frozen segment obligation disappeared"))?;
        obligation.state = ObligationState::Frozen;
        obligation.migration_successor_boundary = None;
        obligation.sealed_resolved_commit_ts = barrier_resolved_commit_ts;
    }
    let lane0 = lanes[&0];
    state.active_segment_id = Some(lane0.successor_active_boundary.segment_id);
    state.active_boundary = Some(lane0.successor_active_boundary);
    if state.wal_lane_count == 1 {
        state.sync_single_lane_boundary();
    }
    state.predecessor_anchor = Some(lane0.segment_anchor);
    state.v9_pending_switch_plan = None;
    state.v9_installed_switch_plan = Some(switch_plan);

    Ok(())
}

fn ensure_v9_archive_order(state: &PitrState, segment_id: u64) -> Result<()> {
    let Some(obligation) = state.obligations.get(&segment_id) else {
        return Ok(());
    };
    if obligation.wal_format != PitrWalFormat::V9 {
        return Ok(());
    }
    let lane_id = obligation.lane_id;
    let has_older_unarchived = state.obligations.iter().any(|(&other_id, other)| {
        other.lane_id == lane_id
            && other_id < segment_id
            && matches!(
                other.state,
                ObligationState::Sealing
                    | ObligationState::Sealed
                    | ObligationState::Freezing
                    | ObligationState::Frozen
                    | ObligationState::Archiving
            )
    });
    ensure!(
        !has_older_unarchived,
        "V9 segment {segment_id} on lane {lane_id} archived out of order"
    );

    Ok(())
}

fn advance_multi_lane_archive_watermark(state: &mut PitrState, segment_id: u64) -> Result<()> {
    let obligation = *state
        .obligations
        .get(&segment_id)
        .ok_or_else(|| anyhow::anyhow!("archived segment {segment_id} has no obligation"))?;
    let ready = match obligation.wal_format {
        PitrWalFormat::V9 => matches!(
            obligation.state,
            ObligationState::Frozen | ObligationState::Archiving
        ),
        _ => obligation.state == ObligationState::Sealed,
    };
    ensure!(
        ready,
        "cannot advance archive watermark for unready segment {segment_id}"
    );
    let lane_id = obligation.lane_id;
    let has_older_unarchived = state.obligations.iter().any(|(&other_id, other)| {
        other.lane_id == lane_id
            && other_id < segment_id
            && matches!(
                other.state,
                ObligationState::Sealing
                    | ObligationState::Sealed
                    | ObligationState::Freezing
                    | ObligationState::Frozen
                    | ObligationState::Archiving
            )
    });
    ensure!(
        !has_older_unarchived,
        "multi-lane segment {segment_id} on lane {lane_id} archived out of order"
    );
    let actual_max = obligation_frozen_active_boundary(&obligation)
        .and_then(|active| (active.ticket_end != 0).then_some(active.last_commit_ts));
    let resolved = obligation.sealed_resolved_commit_ts.or(actual_max);
    if actual_max.is_some() || resolved.is_some() {
        let entry = state.lane_archive_watermarks.entry(lane_id).or_default();
        if let Some(max_ts) = actual_max {
            entry.archived_max_commit_ts = Some(
                entry
                    .archived_max_commit_ts
                    .map_or(max_ts, |cur| cur.max(max_ts)),
            );
        }
        if let Some(res_ts) = resolved {
            entry.archived_resolved_ts = Some(
                entry
                    .archived_resolved_ts
                    .map_or(res_ts, |cur| cur.max(res_ts)),
            );
        }
    }

    Ok(())
}

fn apply_multi_lane_segments_reclaimed(state: &mut PitrState, segment_ids: Vec<u64>) -> Result<()> {
    ensure!(
        state.wal_lane_count >= 2,
        "MultiLaneSegmentsReclaimed requires a multi-lane PITR state"
    );
    ensure!(
        segment_ids.len() == usize::from(state.wal_lane_count),
        "MultiLaneSegmentsReclaimed segment count ({}) does not match wal_lane_count ({})",
        segment_ids.len(),
        state.wal_lane_count
    );
    let mut seen_segments = std::collections::BTreeSet::new();
    let mut seen_lanes = std::collections::BTreeSet::new();
    for &seg_id in &segment_ids {
        ensure!(
            seen_segments.insert(seg_id),
            "MultiLaneSegmentsReclaimed contains duplicate segment {seg_id}"
        );
        let obligation = state.obligations.get(&seg_id).ok_or_else(|| {
            anyhow::anyhow!("MultiLaneSegmentsReclaimed segment {seg_id} has no obligation")
        })?;
        ensure!(
            obligation.state == ObligationState::Reclaimable,
            "MultiLaneSegmentsReclaimed segment {seg_id} is not Reclaimable"
        );
        ensure!(
            seen_lanes.insert(obligation.lane_id),
            "MultiLaneSegmentsReclaimed covers lane {} more than once",
            obligation.lane_id
        );
        let has_older_predecessor = state
            .obligations
            .values()
            .any(|ob| ob.lane_id == obligation.lane_id && ob.successor_segment_id == seg_id);
        ensure!(
            !has_older_predecessor,
            "MultiLaneSegmentsReclaimed segment {seg_id} on lane {} is not the oldest retained obligation",
            obligation.lane_id
        );
    }
    ensure!(
        seen_lanes.len() == usize::from(state.wal_lane_count),
        "MultiLaneSegmentsReclaimed does not cover every lane"
    );
    for seg_id in segment_ids {
        if let Some(obligation) = state.obligations.remove(&seg_id)
            && obligation.wal_format == PitrWalFormat::V9
            && let Some(frozen) = obligation.v9_frozen_boundary
        {
            state.lane_reclaimed_anchors.insert(
                obligation.lane_id,
                PersistedChainAnchor::LogicalSegmentV9 {
                    segment_id: seg_id,
                    logical_anchor_digest: frozen.logical_anchor_digest,
                },
            );
        }
    }

    Ok(())
}

fn validate_active_boundary_advance(previous: ActiveBoundary, next: ActiveBoundary) -> Result<()> {
    ensure!(
        previous.same_segment_identity(&next),
        "Active WAL boundary changes segment identity"
    );
    ensure!(
        next.ticket_end >= previous.ticket_end
            && next.durable_end >= previous.durable_end
            && next.last_commit_ts >= previous.last_commit_ts,
        "Active WAL boundary regresses"
    );
    if next.ticket_end == previous.ticket_end {
        ensure!(
            next == previous,
            "Active WAL boundary changes without advancing its ticket"
        );
    } else {
        ensure!(
            next.durable_end > previous.durable_end
                && next.last_commit_ts > previous.last_commit_ts,
            "Active WAL boundary ticket advance lacks a larger durable prefix"
        );
    }

    Ok(())
}

fn validate_v8_empty_successor_prefix_binding(
    boundary: ActiveBoundary,
    predecessor: PersistedChainAnchor,
    subject: &str,
) -> Result<()> {
    let PersistedChainAnchor::Segment {
        segment_id: predecessor_segment_id,
        wal_digest,
        seal_digest,
    } = predecessor
    else {
        anyhow::bail!("{subject} predecessor is not a sealed segment anchor");
    };
    let header = crate::wal::v8::codec::WalV8Header {
        timeline_id: crate::pitr::TimelineId(boundary.timeline_id),
        archive_epoch_id: crate::pitr::ArchiveEpochId(boundary.archive_epoch_id),
        segment_id: crate::pitr::SegmentId(boundary.segment_id),
        predecessor: crate::pitr::ChainAnchor::Segment(crate::pitr::SegmentAnchor {
            segment_id: crate::pitr::SegmentId(predecessor_segment_id),
            wal_digest,
            seal_digest,
        }),
        incarnation: boundary.incarnation,
        flags: boundary.wal_header_flags,
        lane_id: boundary.lane_id,
        lane_count: boundary.lane_count,
    };
    ensure!(
        header.initial_prefix_digest()? == boundary.prefix_digest,
        "{subject} boundary prefix does not bind its sealed predecessor"
    );
    Ok(())
}

fn validate_v9_empty_successor_prefix_binding(
    boundary: ActiveBoundary,
    predecessor: PersistedChainAnchor,
    subject: &str,
) -> Result<()> {
    ensure!(
        boundary.wal_format == PitrWalFormat::V9,
        "{subject} boundary must use V9 WAL format"
    );
    ensure!(
        matches!(
            predecessor,
            PersistedChainAnchor::Segment { .. } | PersistedChainAnchor::LogicalSegmentV9 { .. }
        ),
        "{subject} predecessor is not a sealed or frozen segment anchor"
    );
    let header = crate::wal::v9::WalV9Header {
        timeline_id: crate::pitr::TimelineId(boundary.timeline_id),
        archive_epoch_id: crate::pitr::ArchiveEpochId(boundary.archive_epoch_id),
        segment_id: crate::pitr::SegmentId(boundary.segment_id),
        predecessor: predecessor.to_archive_chain_anchor(),
        incarnation: boundary.incarnation,
        flags: boundary.wal_header_flags,
        lane_id: boundary.lane_id,
        lane_count: boundary.lane_count,
    };
    ensure!(
        header.initial_prefix_digest()? == boundary.prefix_digest,
        "{subject} boundary prefix does not bind its predecessor"
    );

    Ok(())
}

fn validate_active_sealing_length(boundary: ActiveBoundary, logical_length: u64) -> Result<()> {
    let minimum_length = boundary
        .durable_end
        .checked_add(4096)
        .ok_or_else(|| anyhow::anyhow!("Active WAL boundary and terminal frontier overflow"))?;
    ensure!(
        logical_length >= minimum_length,
        "sealing length omits the Active WAL boundary or terminal frontier"
    );

    Ok(())
}

fn transition_obligation(
    state: &mut PitrState,
    segment_id: u64,
    from: ObligationState,
    to: ObligationState,
) -> Result<()> {
    ensure!(
        matches!(
            state.mode,
            PitrMode::Enabled | PitrMode::ReconciliationRequired
        ),
        "obligation transition while PITR is inactive"
    );
    let obligation = state
        .obligations
        .get_mut(&segment_id)
        .ok_or_else(|| anyhow::anyhow!("segment has no obligation"))?;
    ensure!(
        obligation.state == from,
        "segment obligation transitioned out of order"
    );
    obligation.state = to;

    Ok(())
}

fn apply_high_water(
    state: &mut PitrState,
    segment_id: u64,
    recorded_at: Option<PersistedRecordedAt>,
    anchor: Option<PersistedCommitAnchor>,
) -> Result<()> {
    if let Some(time) = recorded_at {
        ensure!(
            time.nanos < 1_000_000_000,
            "recorded-time high-water is invalid"
        );
        ensure!(
            state.last_recorded_at.is_none_or(|old| time >= old),
            "recorded-time high-water regressed"
        );
        state.last_recorded_at = Some(time);
    }
    if let Some(new_anchor) = anchor {
        ensure!(
            new_anchor.segment_id == segment_id,
            "commit anchor does not bind sealed segment"
        );
        ensure!(
            recorded_at == Some(new_anchor.recorded_at),
            "commit anchor time does not match segment high-water"
        );
        if let Some(old) = state.last_commit_anchor {
            ensure!(
                new_anchor.commit_ts > old.commit_ts,
                "commit anchor did not advance"
            );
            ensure!(
                new_anchor.recorded_at >= old.recorded_at,
                "commit anchor time regressed"
            );
        }
        state.last_commit_anchor = Some(new_anchor);
    } else {
        ensure!(
            recorded_at.is_none(),
            "empty segment cannot advance recorded-time high-water"
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot_fixture(format_version: u32, payload: &[u8]) -> Vec<u8> {
        let payload_len = u32::try_from(payload.len()).unwrap();
        let digest = pitr_snapshot_digest(format_version, payload_len, payload);
        let mut encoded = Vec::with_capacity(PITR_SNAPSHOT_HEADER_LEN + payload.len());
        encoded.extend_from_slice(PITR_SNAPSHOT_MAGIC);
        encoded.extend_from_slice(&format_version.to_be_bytes());
        encoded.extend_from_slice(&payload_len.to_be_bytes());
        encoded.extend_from_slice(&digest);
        encoded.extend_from_slice(payload);

        encoded
    }

    fn record_fixture(format_version: u32, payload: &[u8]) -> Vec<u8> {
        let payload_len = u32::try_from(payload.len()).unwrap();
        let digest = pitr_record_digest(format_version, payload_len, payload);
        let mut encoded = Vec::with_capacity(PITR_RECORD_HEADER_LEN + payload.len());
        encoded.extend_from_slice(PITR_RECORD_MAGIC);
        encoded.extend_from_slice(&format_version.to_be_bytes());
        encoded.extend_from_slice(&payload_len.to_be_bytes());
        encoded.extend_from_slice(&digest);
        encoded.extend_from_slice(payload);

        encoded
    }

    fn active_boundary() -> ActiveBoundary {
        ActiveBoundary {
            timeline_id: [1; 16],
            archive_epoch_id: [2; 16],
            segment_id: 3,
            incarnation: [4; 16],
            wal_format: PitrWalFormat::V7,
            ticket_end: 1,
            durable_end: 3 * 4096,
            last_commit_ts: 5,
            prefix_digest: [6; 32],
            wal_header_flags: 0,
            lane_id: 0,
            lane_count: 0,
        }
    }

    fn empty_active_boundary_for_enabled_segment() -> ActiveBoundary {
        ActiveBoundary {
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            segment_id: 1,
            incarnation: [4; 16],
            wal_format: PitrWalFormat::V7,
            ticket_end: 0,
            durable_end: 4096,
            last_commit_ts: 0,
            prefix_digest: [6; 32],
            wal_header_flags: 0,
            lane_id: 0,
            lane_count: 0,
        }
    }

    fn empty_successor_active_boundary(segment_id: u64) -> ActiveBoundary {
        ActiveBoundary {
            segment_id,
            incarnation: [5; 16],
            ..empty_active_boundary_for_enabled_segment()
        }
    }

    #[test]
    fn v7_boundaries_validate_and_round_trip_without_active_physical_identity() {
        let active = active_boundary();
        active.validate().unwrap();
        let active_bytes = serde_json::to_vec(&active).unwrap();
        let active_json: serde_json::Value = serde_json::from_slice(&active_bytes).unwrap();
        assert!(active_json.get("frontier_offset").is_none());
        assert!(active_json.get("generation").is_none());
        assert!(active_json.get("frontier_digest").is_none());
        assert_eq!(
            serde_json::from_slice::<ActiveBoundary>(&active_bytes).unwrap(),
            active
        );

        let immutable = ImmutableBoundary {
            active,
            sealed_end: 4 * 4096,
            terminal_frontier_digest: [7; 32],
            wal_digest: [8; 32],
        };
        immutable.validate().unwrap();
        let immutable_bytes = serde_json::to_vec(&immutable).unwrap();
        assert_eq!(
            serde_json::from_slice::<ImmutableBoundary>(&immutable_bytes).unwrap(),
            immutable
        );
    }

    #[test]
    fn v7_boundaries_reject_inconsistent_empty_and_sealed_ranges() {
        let mut empty = active_boundary();
        empty.ticket_end = 0;
        empty.durable_end = 8192;
        empty.last_commit_ts = 0;
        assert!(empty.validate().is_err());

        let immutable = ImmutableBoundary {
            active: active_boundary(),
            sealed_end: 3 * 4096,
            terminal_frontier_digest: [7; 32],
            wal_digest: [8; 32],
        };
        assert!(immutable.validate().is_err());
    }

    #[test]
    fn v7_boundaries_empty_immutable_ends_after_generation_zero() {
        let mut active = active_boundary();
        active.ticket_end = 0;
        active.durable_end = 4096;
        active.last_commit_ts = 0;
        let empty = ImmutableBoundary {
            active,
            sealed_end: 8192,
            terminal_frontier_digest: [7; 32],
            wal_digest: [8; 32],
        };
        empty.validate().unwrap();
        let bytes = serde_json::to_vec(&empty).unwrap();
        assert_eq!(
            serde_json::from_slice::<ImmutableBoundary>(&bytes).unwrap(),
            empty
        );

        for sealed_end in [12288, 16384] {
            let oversized = ImmutableBoundary {
                sealed_end,
                ..empty
            };
            assert!(oversized.validate().is_err());
        }
    }

    #[test]
    fn active_boundaries_are_durably_replayed_as_logical_floors() {
        let first = empty_active_boundary_for_enabled_segment();
        let advanced = ActiveBoundary {
            ticket_end: 1,
            durable_end: 3 * 4096,
            last_commit_ts: 7,
            prefix_digest: [9; 32],
            ..first
        };
        let records = [
            enable()[0].clone(),
            enable()[1].clone(),
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: first },
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: advanced },
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: advanced },
        ];
        let state = replay_pitr_records(records.clone()).unwrap();
        assert_eq!(state.active_boundary, Some(advanced));

        let encoded = encode_pitr_record_stream(&records).unwrap();
        assert_eq!(replay_pitr_record_stream(&encoded).unwrap(), state);
    }

    #[test]
    fn v8_manifest_boundaries_persist_and_validate_the_digest_format() {
        use crate::pitr::{ArchiveEpochId, ChainAnchor, SegmentAnchor, SegmentId, TimelineId};
        use crate::wal::v8::codec::WalV8Header;

        let v8_active = ActiveBoundary {
            wal_format: PitrWalFormat::V8,
            ..empty_active_boundary_for_enabled_segment()
        };
        let mut v8_successor = ActiveBoundary {
            wal_format: PitrWalFormat::V8,
            ..empty_successor_active_boundary(2)
        };
        let predecessor = SegmentAnchor {
            segment_id: SegmentId(1),
            wal_digest: [4; 32],
            seal_digest: [5; 32],
        };
        let successor_header = WalV8Header {
            timeline_id: TimelineId(v8_successor.timeline_id),
            archive_epoch_id: ArchiveEpochId(v8_successor.archive_epoch_id),
            segment_id: SegmentId(v8_successor.segment_id),
            predecessor: ChainAnchor::Segment(predecessor),
            incarnation: v8_successor.incarnation,
            flags: 0,
            lane_id: 0,
            lane_count: 0,
        };
        v8_successor.prefix_digest = successor_header.initial_prefix_digest().unwrap();
        let mut records = enable();
        records.extend([
            PitrManifestRecord::ActiveBoundaryAdvanced {
                boundary: v8_active,
            },
            PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: 8192,
                immutable_boundary: Some(immutable_boundary(v8_active, 8192)),
            },
            PitrManifestRecord::SegmentSealed {
                segment_id: 1,
                segment_anchor: anchor(1),
                last_recorded_at: None,
                last_commit_anchor: None,
                successor_active_boundary: Some(v8_successor),
            },
        ]);

        let state = replay_pitr_records(records).unwrap();
        assert_eq!(state.obligations[&1].wal_format, PitrWalFormat::V8);
        assert_eq!(state.active_boundary, Some(v8_successor));
        assert_eq!(
            decode_pitr_snapshot(&encode_pitr_snapshot(&state).unwrap()).unwrap(),
            state
        );

        let v7_active = empty_active_boundary_for_enabled_segment();
        let mut relabeled = v8_active;
        relabeled.wal_format = PitrWalFormat::V7;
        assert!(validate_active_boundary_advance(v8_active, relabeled).is_err());
        assert!(validate_active_boundary_advance(v7_active, v8_active).is_err());
    }

    #[test]
    fn segment_sealed_rejects_unauthorized_successor_wal_format_transitions() {
        use crate::pitr::{ArchiveEpochId, ChainAnchor, SegmentAnchor, SegmentId, TimelineId};
        use crate::wal::v8::codec::WalV8Header;

        let predecessor = SegmentAnchor {
            segment_id: SegmentId(1),
            wal_digest: [4; 32],
            seal_digest: [5; 32],
        };
        let mut v8_successor = ActiveBoundary {
            wal_format: PitrWalFormat::V8,
            ..empty_successor_active_boundary(2)
        };
        let successor_header = WalV8Header {
            timeline_id: TimelineId(v8_successor.timeline_id),
            archive_epoch_id: ArchiveEpochId(v8_successor.archive_epoch_id),
            segment_id: SegmentId(v8_successor.segment_id),
            predecessor: ChainAnchor::Segment(predecessor),
            incarnation: v8_successor.incarnation,
            flags: 0,
            lane_id: 0,
            lane_count: 0,
        };
        v8_successor.prefix_digest = successor_header.initial_prefix_digest().unwrap();

        let v7_source = empty_active_boundary_for_enabled_segment();
        let v7_to_v8_without_intent = [
            enable()[0].clone(),
            enable()[1].clone(),
            PitrManifestRecord::ActiveBoundaryAdvanced {
                boundary: v7_source,
            },
            PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: 8192,
                immutable_boundary: Some(immutable_boundary(v7_source, 8192)),
            },
            PitrManifestRecord::SegmentSealed {
                segment_id: 1,
                segment_anchor: anchor(1),
                last_recorded_at: None,
                last_commit_anchor: None,
                successor_active_boundary: Some(v8_successor),
            },
        ];
        assert!(replay_pitr_records(v7_to_v8_without_intent).is_err());

        let v8_source = ActiveBoundary {
            wal_format: PitrWalFormat::V8,
            ..empty_active_boundary_for_enabled_segment()
        };
        let v8_to_v7 = [
            enable()[0].clone(),
            enable()[1].clone(),
            PitrManifestRecord::ActiveBoundaryAdvanced {
                boundary: v8_source,
            },
            PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: 8192,
                immutable_boundary: Some(immutable_boundary(v8_source, 8192)),
            },
            PitrManifestRecord::SegmentSealed {
                segment_id: 1,
                segment_anchor: anchor(1),
                last_recorded_at: None,
                last_commit_anchor: None,
                successor_active_boundary: Some(empty_successor_active_boundary(2)),
            },
        ];
        assert!(replay_pitr_records(v8_to_v7).is_err());

        let legacy_to_v8 = [
            enable()[0].clone(),
            enable()[1].clone(),
            PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: 4096,
                immutable_boundary: None,
            },
            PitrManifestRecord::SegmentSealed {
                segment_id: 1,
                segment_anchor: anchor(1),
                last_recorded_at: None,
                last_commit_anchor: None,
                successor_active_boundary: Some(v8_successor),
            },
        ];
        assert!(replay_pitr_records(legacy_to_v8).is_err());
    }

    #[test]
    fn current_manifest_envelopes_require_active_digest_format_but_pre_v10_defaults_to_v7() {
        let boundary = empty_active_boundary_for_enabled_segment();
        let mut records = enable();
        records.push(PitrManifestRecord::ActiveBoundaryAdvanced { boundary });
        let state = replay_pitr_records(records).unwrap();

        let mut old_snapshot: serde_json::Value = serde_json::to_value(&state).unwrap();
        old_snapshot
            .as_object_mut()
            .unwrap()
            .remove("lane_boundaries");
        old_snapshot["active_boundary"]
            .as_object_mut()
            .unwrap()
            .remove("wal_format");
        let old_payload = serde_json::to_vec(&old_snapshot).unwrap();
        for format_version in [
            PREVIOUS_PITR_MANIFEST_FORMAT_VERSION,
            PRE_V10_PITR_MANIFEST_FORMAT_VERSION,
        ] {
            let decoded =
                decode_pitr_snapshot(&snapshot_fixture(format_version, &old_payload)).unwrap();
            assert_eq!(
                decoded.active_boundary.unwrap().wal_format,
                PitrWalFormat::V7
            );
            assert_eq!(decoded.wal_lane_count, 1);
            assert_eq!(
                decoded.lane_boundaries.get(&0),
                decoded.active_boundary.as_ref()
            );
        }
        for format_version in [
            PRE_V11_PITR_MANIFEST_FORMAT_VERSION,
            PITR_MANIFEST_FORMAT_VERSION,
        ] {
            assert!(decode_pitr_snapshot(&snapshot_fixture(format_version, &old_payload)).is_err());
        }

        let record = PitrManifestRecord::ActiveBoundaryAdvanced { boundary };
        let mut old_record: serde_json::Value = serde_json::to_value(&record).unwrap();
        old_record["ActiveBoundaryAdvanced"]["boundary"]
            .as_object_mut()
            .unwrap()
            .remove("wal_format");
        let old_payload = serde_json::to_vec(&old_record).unwrap();
        for format_version in [
            PREVIOUS_PITR_MANIFEST_FORMAT_VERSION,
            PRE_V10_PITR_MANIFEST_FORMAT_VERSION,
        ] {
            assert!(decode_pitr_record(&record_fixture(format_version, &old_payload)).is_ok());
        }
        for format_version in [
            PRE_V11_PITR_MANIFEST_FORMAT_VERSION,
            PITR_MANIFEST_FORMAT_VERSION,
        ] {
            assert!(decode_pitr_record(&record_fixture(format_version, &old_payload)).is_err());
        }
    }

    #[test]
    fn active_boundary_updates_reject_missing_initial_floor_and_regressions() {
        let first = empty_active_boundary_for_enabled_segment();
        let nonempty = ActiveBoundary {
            ticket_end: 1,
            durable_end: 3 * 4096,
            last_commit_ts: 7,
            prefix_digest: [9; 32],
            ..first
        };
        let prefix = [enable()[0].clone(), enable()[1].clone()];

        let mut records = prefix.to_vec();
        records.push(PitrManifestRecord::ActiveBoundaryAdvanced { boundary: nonempty });
        assert!(replay_pitr_records(records).is_err());

        for invalid in [
            ActiveBoundary {
                incarnation: [10; 16],
                ticket_end: 2,
                durable_end: 4 * 4096,
                last_commit_ts: 8,
                prefix_digest: [10; 32],
                ..nonempty
            },
            ActiveBoundary {
                ticket_end: 0,
                durable_end: 4096,
                last_commit_ts: 0,
                prefix_digest: first.prefix_digest,
                ..nonempty
            },
            ActiveBoundary {
                prefix_digest: [10; 32],
                ..nonempty
            },
            ActiveBoundary {
                durable_end: 4 * 4096,
                ..nonempty
            },
            ActiveBoundary {
                ticket_end: 2,
                durable_end: nonempty.durable_end,
                last_commit_ts: 8,
                prefix_digest: [10; 32],
                ..nonempty
            },
        ] {
            let mut records = prefix.to_vec();
            records.extend([
                PitrManifestRecord::ActiveBoundaryAdvanced { boundary: first },
                PitrManifestRecord::ActiveBoundaryAdvanced { boundary: nonempty },
                PitrManifestRecord::ActiveBoundaryAdvanced { boundary: invalid },
            ]);
            assert!(replay_pitr_records(records).is_err());
        }
    }

    #[test]
    fn old_pitr_snapshots_default_to_no_active_v7_boundary() {
        let state = replay_pitr_records(enable()).unwrap();
        let mut serialized = serde_json::to_value(&state).unwrap();
        serialized
            .as_object_mut()
            .unwrap()
            .remove("active_boundary");

        let decoded: PitrState = serde_json::from_value(serialized).unwrap();
        assert_eq!(decoded, state);
        assert_eq!(decoded.active_boundary, None);

        let mut legacy_records = enable();
        legacy_records.push(PitrManifestRecord::SealStarted {
            segment_id: 1,
            successor_segment_id: 2,
            logical_length: 4096,
            immutable_boundary: None,
        });
        let legacy_state = replay_pitr_records(legacy_records).unwrap();
        let mut legacy_snapshot = serde_json::to_value(&legacy_state).unwrap();
        legacy_snapshot["obligations"]["1"]
            .as_object_mut()
            .unwrap()
            .remove("immutable_boundary");
        legacy_snapshot["obligations"]["1"]
            .as_object_mut()
            .unwrap()
            .remove("wal_format");
        let old_snapshot_payload = serde_json::to_vec(&legacy_snapshot).unwrap();
        assert_eq!(
            decode_pitr_snapshot(&snapshot_fixture(
                LEGACY_PITR_MANIFEST_FORMAT_VERSION,
                &old_snapshot_payload
            ))
            .unwrap(),
            legacy_state
        );
        let old_snapshot_record = serde_json::to_vec(&serde_json::json!({
            "Snapshot": legacy_snapshot
        }))
        .unwrap();
        assert_eq!(
            decode_pitr_record(&record_fixture(
                LEGACY_PITR_MANIFEST_FORMAT_VERSION,
                &old_snapshot_record
            ))
            .unwrap(),
            PitrManifestRecord::Snapshot(Box::new(legacy_state))
        );

        let mut old_sealed_records = enable();
        old_sealed_records.extend([
            PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: 4096,
                immutable_boundary: None,
            },
            PitrManifestRecord::SegmentSealed {
                segment_id: 1,
                segment_anchor: anchor(1),
                last_recorded_at: None,
                last_commit_anchor: None,
                successor_active_boundary: None,
            },
        ]);
        let old_sealed_state = replay_pitr_records(old_sealed_records).unwrap();
        let mut ambiguous_snapshot = serde_json::to_value(&old_sealed_state).unwrap();
        ambiguous_snapshot["obligations"]["1"]
            .as_object_mut()
            .unwrap()
            .remove("immutable_boundary");
        ambiguous_snapshot["obligations"]["1"]
            .as_object_mut()
            .unwrap()
            .remove("wal_format");
        let ambiguous_payload = serde_json::to_vec(&ambiguous_snapshot).unwrap();
        let migration_error = decode_pitr_snapshot(&snapshot_fixture(
            LEGACY_PITR_MANIFEST_FORMAT_VERSION,
            &ambiguous_payload,
        ))
        .unwrap_err();
        assert!(
            migration_error
                .to_string()
                .contains("ambiguous Sealed obligation")
        );

        let old_seal_record = serde_json::json!({
            "SealStarted": {
                "segment_id": 1,
                "successor_segment_id": 2,
                "logical_length": 4096
            }
        });
        assert_eq!(
            serde_json::from_value::<PitrManifestRecord>(old_seal_record).unwrap(),
            PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: 4096,
                immutable_boundary: None,
            }
        );
    }

    fn config() -> PersistedPitrConfig {
        PersistedPitrConfig {
            archive_interval_ms: 1000,
            max_segment_bytes: 4096,
            max_unarchived_bytes: 8192,
            max_source_spool_bytes: 16384,
        }
    }
    fn enable() -> Vec<PitrManifestRecord> {
        vec![
            PitrManifestRecord::EnableIntent {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: config(),
            },
            PitrManifestRecord::EnableComplete {
                active_segment_id: 1,
            },
        ]
    }
    fn anchor(segment_id: u64) -> PersistedChainAnchor {
        PersistedChainAnchor::Segment {
            segment_id,
            wal_digest: [4; 32],
            seal_digest: [5; 32],
        }
    }

    fn immutable_boundary(active: ActiveBoundary, sealed_end: u64) -> ImmutableBoundary {
        ImmutableBoundary {
            active,
            sealed_end,
            terminal_frontier_digest: [7; 32],
            wal_digest: [4; 32],
        }
    }

    #[test]
    fn sealing_intent_does_not_install_successor_until_sealed() {
        let mut records = enable();
        let active_boundary = empty_active_boundary_for_enabled_segment();
        records.push(PitrManifestRecord::ActiveBoundaryAdvanced {
            boundary: active_boundary,
        });
        records.push(PitrManifestRecord::SealStarted {
            segment_id: 1,
            successor_segment_id: 2,
            logical_length: 8192,
            immutable_boundary: Some(immutable_boundary(active_boundary, 8192)),
        });
        let sealing = replay_pitr_records(records.clone()).unwrap();
        assert_eq!(sealing.active_segment_id, Some(1));
        assert_eq!(sealing.active_boundary, Some(active_boundary));
        assert_eq!(
            decode_pitr_snapshot(&encode_pitr_snapshot(&sealing).unwrap()).unwrap(),
            sealing
        );
        let mut old_incomplete_seal = serde_json::to_value(&sealing).unwrap();
        old_incomplete_seal["obligations"]["1"]
            .as_object_mut()
            .unwrap()
            .remove("immutable_boundary");
        old_incomplete_seal["obligations"]["1"]
            .as_object_mut()
            .unwrap()
            .remove("wal_format");
        let old_incomplete_payload = serde_json::to_vec(&old_incomplete_seal).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(
                LEGACY_PITR_MANIFEST_FORMAT_VERSION,
                &old_incomplete_payload
            ))
            .is_err()
        );

        let mut missing_boundary_snapshot = sealing.clone();
        missing_boundary_snapshot
            .obligations
            .get_mut(&1)
            .unwrap()
            .immutable_boundary = None;
        assert!(encode_pitr_snapshot(&missing_boundary_snapshot).is_err());
        assert!(
            replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(
                missing_boundary_snapshot
            ))])
            .is_err()
        );

        let mut missing_active_snapshot = sealing.clone();
        missing_active_snapshot.set_single_lane_active_boundary(None);
        assert!(encode_pitr_snapshot(&missing_active_snapshot).is_err());
        assert!(
            replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(
                missing_active_snapshot
            ))])
            .is_err()
        );
        assert_eq!(
            sealing.obligations[&1].immutable_boundary,
            Some(immutable_boundary(active_boundary, 8192))
        );
        assert_eq!(sealing.obligations[&1].wal_format, PitrWalFormat::V7);

        let terminal_boundary = ActiveBoundary {
            ticket_end: 1,
            durable_end: 3 * 4096,
            last_commit_ts: 7,
            prefix_digest: [9; 32],
            ..active_boundary
        };
        let mut invalid_records = records.clone();
        invalid_records.push(PitrManifestRecord::ActiveBoundaryAdvanced {
            boundary: terminal_boundary,
        });
        assert!(replay_pitr_records(invalid_records).is_err());

        records.push(PitrManifestRecord::SegmentSealed {
            segment_id: 1,
            segment_anchor: anchor(1),
            last_recorded_at: None,
            last_commit_anchor: None,
            successor_active_boundary: Some(empty_successor_active_boundary(2)),
        });
        let mut missing_successor_boundary = records.clone();
        if let Some(PitrManifestRecord::SegmentSealed {
            successor_active_boundary,
            ..
        }) = missing_successor_boundary.last_mut()
        {
            *successor_active_boundary = None;
        }
        let error = replay_pitr_records(missing_successor_boundary).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("sealed v7 transition is missing its successor Active boundary")
        );

        let sealed = replay_pitr_records(records.clone()).unwrap();
        let mut legacy_v7_pair = records;
        if let Some(PitrManifestRecord::SegmentSealed {
            successor_active_boundary,
            ..
        }) = legacy_v7_pair.last_mut()
        {
            *successor_active_boundary = None;
        }
        legacy_v7_pair.push(PitrManifestRecord::ActiveBoundaryAdvanced {
            boundary: empty_successor_active_boundary(2),
        });
        let encoded_legacy_pair = encode_pitr_record_stream(&legacy_v7_pair).unwrap();
        assert_eq!(
            replay_pitr_record_stream(&encoded_legacy_pair).unwrap(),
            sealed
        );

        let mut legacy_pair_with_cleanup = legacy_v7_pair;
        legacy_pair_with_cleanup.pop();
        legacy_pair_with_cleanup.extend([
            PitrManifestRecord::SegmentArchived { segment_id: 1 },
            PitrManifestRecord::SegmentReclaimable { segment_id: 1 },
            PitrManifestRecord::SegmentReclaimed { segment_id: 1 },
            PitrManifestRecord::ActiveBoundaryAdvanced {
                boundary: empty_successor_active_boundary(2),
            },
        ]);
        let cleaned_up = replay_pitr_records(legacy_pair_with_cleanup).unwrap();
        assert_eq!(
            cleaned_up.active_boundary,
            Some(empty_successor_active_boundary(2))
        );
        assert!(!cleaned_up.obligations.contains_key(&1));

        assert_eq!(sealed.active_segment_id, Some(2));
        assert_eq!(sealed.active_boundary.unwrap().segment_id, 2);
        assert_eq!(sealed.predecessor_anchor, Some(anchor(1)));
        assert_eq!(
            sealed.obligations[&1].immutable_boundary,
            Some(immutable_boundary(active_boundary, 8192))
        );
        assert_eq!(
            decode_pitr_snapshot(&encode_pitr_snapshot(&sealed).unwrap()).unwrap(),
            sealed
        );
        let mut missing_active_boundary = sealed.clone();
        missing_active_boundary.set_single_lane_active_boundary(None);
        assert!(encode_pitr_snapshot(&missing_active_boundary).is_err());
        assert!(missing_active_boundary.validate_for_status().is_err());
        let legacy_snapshot =
            PitrManifestRecord::Snapshot(Box::new(missing_active_boundary.clone()));
        assert!(replay_pitr_records([legacy_snapshot.clone()]).is_err());
        let recovered_legacy_snapshot =
            replay_pitr_records_for_engine_recovery([legacy_snapshot]).unwrap();
        assert!(recovered_legacy_snapshot.needs_legacy_v7_boundary_recovery());
        assert!(recovered_legacy_snapshot.validate_for_status().is_err());

        let recovered_after_cleanup = replay_pitr_records_for_engine_recovery([
            PitrManifestRecord::Snapshot(Box::new(missing_active_boundary)),
            PitrManifestRecord::SegmentArchived { segment_id: 1 },
            PitrManifestRecord::SegmentReclaimable { segment_id: 1 },
            PitrManifestRecord::SegmentReclaimed { segment_id: 1 },
        ])
        .unwrap();
        assert!(recovered_after_cleanup.obligations.is_empty());
        assert!(recovered_after_cleanup.needs_legacy_v7_boundary_recovery());
        let mut omitted_format_fields = serde_json::to_value(&sealed).unwrap();
        omitted_format_fields["obligations"]["1"]
            .as_object_mut()
            .unwrap()
            .remove("wal_format");
        omitted_format_fields["obligations"]["1"]
            .as_object_mut()
            .unwrap()
            .remove("immutable_boundary");
        let omitted_snapshot_payload = serde_json::to_vec(&omitted_format_fields).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(
                PITR_MANIFEST_FORMAT_VERSION,
                &omitted_snapshot_payload
            ))
            .is_err()
        );
        let omitted_record_payload = serde_json::to_vec(&serde_json::json!({
            "Snapshot": omitted_format_fields
        }))
        .unwrap();
        assert!(
            decode_pitr_record(&record_fixture(
                PITR_MANIFEST_FORMAT_VERSION,
                &omitted_record_payload
            ))
            .is_err()
        );
        let mut missing_immutable_boundary = sealed.clone();
        missing_immutable_boundary
            .obligations
            .get_mut(&1)
            .unwrap()
            .immutable_boundary = None;
        assert!(encode_pitr_snapshot(&missing_immutable_boundary).is_err());
        assert!(
            replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(
                missing_immutable_boundary
            ))])
            .is_err()
        );
    }

    #[test]
    fn legacy_seal_can_install_an_empty_v7_successor_boundary() {
        let records = [
            enable()[0].clone(),
            enable()[1].clone(),
            PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: 4096,
                immutable_boundary: None,
            },
            PitrManifestRecord::SegmentSealed {
                segment_id: 1,
                segment_anchor: anchor(1),
                last_recorded_at: None,
                last_commit_anchor: None,
                successor_active_boundary: Some(empty_successor_active_boundary(2)),
            },
        ];

        let migrated = replay_pitr_records(records.to_vec()).unwrap();
        assert_eq!(migrated.active_segment_id, Some(2));
        assert_eq!(
            migrated.active_boundary,
            Some(empty_successor_active_boundary(2))
        );
        assert_eq!(migrated.predecessor_anchor, Some(anchor(1)));
        assert_eq!(
            migrated.obligations[&1].wal_format,
            PitrWalFormat::LegacyV5V6
        );
        assert_eq!(
            decode_pitr_snapshot(&encode_pitr_snapshot(&migrated).unwrap()).unwrap(),
            migrated
        );
        let encoded_records = encode_pitr_record_stream(&records).unwrap();
        assert_eq!(
            replay_pitr_record_stream(&encoded_records).unwrap(),
            migrated
        );

        for invalid_boundary in [
            ActiveBoundary {
                segment_id: 3,
                ..empty_successor_active_boundary(2)
            },
            ActiveBoundary {
                ticket_end: 1,
                durable_end: 3 * 4096,
                last_commit_ts: 1,
                ..empty_successor_active_boundary(2)
            },
            ActiveBoundary {
                archive_epoch_id: [9; 16],
                ..empty_successor_active_boundary(2)
            },
        ] {
            let mut invalid_records = records.clone();
            let Some(PitrManifestRecord::SegmentSealed {
                successor_active_boundary,
                ..
            }) = invalid_records.last_mut()
            else {
                unreachable!();
            };
            *successor_active_boundary = Some(invalid_boundary);
            assert!(replay_pitr_records(invalid_records).is_err());
        }
    }

    #[test]
    fn migration_intent_durably_binds_empty_v7_successor_before_legacy_seal() {
        let successor_boundary = empty_successor_active_boundary(2);
        let mut records = enable();
        records.push(PitrManifestRecord::MigrationStarted {
            segment_id: 1,
            successor_segment_id: 2,
            logical_length: 4096,
            successor_active_boundary: successor_boundary,
        });

        let migration_started = replay_pitr_records(records.clone()).unwrap();
        assert_eq!(migration_started.active_segment_id, Some(1));
        assert_eq!(migration_started.active_boundary, None);
        assert_eq!(
            migration_started.obligations[&1].state,
            ObligationState::Sealing
        );
        assert_eq!(
            migration_started.obligations[&1].migration_successor_boundary,
            Some(successor_boundary)
        );
        assert_eq!(
            decode_pitr_snapshot(&encode_pitr_snapshot(&migration_started).unwrap()).unwrap(),
            migration_started
        );
        let encoded_started = encode_pitr_record_stream(&records).unwrap();
        assert_eq!(
            replay_pitr_record_stream(&encoded_started).unwrap(),
            migration_started
        );

        records.push(PitrManifestRecord::SegmentSealed {
            segment_id: 1,
            segment_anchor: anchor(1),
            last_recorded_at: None,
            last_commit_anchor: None,
            successor_active_boundary: Some(successor_boundary),
        });
        let migrated = replay_pitr_records(records.clone()).unwrap();
        assert_eq!(migrated.active_segment_id, Some(2));
        assert_eq!(migrated.active_boundary, Some(successor_boundary));
        assert_eq!(migrated.predecessor_anchor, Some(anchor(1)));
        assert_eq!(migrated.obligations[&1].state, ObligationState::Sealed);
        assert_eq!(migrated.obligations[&1].migration_successor_boundary, None);
        let encoded_migrated = encode_pitr_record_stream(&records).unwrap();
        assert_eq!(
            replay_pitr_record_stream(&encoded_migrated).unwrap(),
            migrated
        );

        for invalid_boundary in [
            ActiveBoundary {
                segment_id: 3,
                ..successor_boundary
            },
            ActiveBoundary {
                ticket_end: 1,
                durable_end: 3 * 4096,
                last_commit_ts: 1,
                ..successor_boundary
            },
            ActiveBoundary {
                timeline_id: [9; 16],
                ..successor_boundary
            },
        ] {
            let mut invalid_records = enable();
            invalid_records.push(PitrManifestRecord::MigrationStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: 4096,
                successor_active_boundary: invalid_boundary,
            });
            assert!(replay_pitr_records(invalid_records).is_err());
        }

        for invalid_successor_boundary in [
            None,
            Some(empty_successor_active_boundary(3)),
            Some(ActiveBoundary {
                incarnation: [9; 16],
                ..successor_boundary
            }),
            Some(ActiveBoundary {
                prefix_digest: [9; 32],
                ..successor_boundary
            }),
        ] {
            let mut invalid_records = records.clone();
            let Some(PitrManifestRecord::SegmentSealed {
                successor_active_boundary,
                ..
            }) = invalid_records.last_mut()
            else {
                unreachable!();
            };
            *successor_active_boundary = invalid_successor_boundary;
            assert!(replay_pitr_records(invalid_records).is_err());
        }
    }

    #[test]
    fn v8_migration_intent_binds_immutable_v7_source_and_empty_successor() {
        use crate::pitr::{ArchiveEpochId, ChainAnchor, SegmentAnchor, SegmentId, TimelineId};
        use crate::wal::v8::codec::WalV8Header;

        let source_boundary = empty_active_boundary_for_enabled_segment();
        let immutable = immutable_boundary(source_boundary, 8192);
        let predecessor = SegmentAnchor {
            segment_id: SegmentId(1),
            wal_digest: immutable.wal_digest,
            seal_digest: [5; 32],
        };
        let mut successor_boundary = ActiveBoundary {
            wal_format: PitrWalFormat::V8,
            ..empty_successor_active_boundary(2)
        };
        let successor_header = WalV8Header {
            timeline_id: TimelineId(successor_boundary.timeline_id),
            archive_epoch_id: ArchiveEpochId(successor_boundary.archive_epoch_id),
            segment_id: SegmentId(successor_boundary.segment_id),
            predecessor: ChainAnchor::Segment(predecessor),
            incarnation: successor_boundary.incarnation,
            flags: 0,
            lane_id: 0,
            lane_count: 0,
        };
        successor_boundary.prefix_digest = successor_header.initial_prefix_digest().unwrap();

        let mut records = enable();
        records.extend([
            PitrManifestRecord::ActiveBoundaryAdvanced {
                boundary: source_boundary,
            },
            PitrManifestRecord::V8MigrationStarted {
                segment_id: source_boundary.segment_id,
                successor_segment_id: successor_boundary.segment_id,
                immutable_boundary: immutable,
                successor_active_boundary: successor_boundary,
            },
        ]);

        let migration_started = replay_pitr_records(records.clone()).unwrap();
        assert_eq!(
            migration_started.active_segment_id,
            Some(source_boundary.segment_id)
        );
        assert_eq!(migration_started.active_boundary, Some(source_boundary));
        assert_eq!(
            migration_started.obligations[&source_boundary.segment_id].state,
            ObligationState::Sealing
        );
        assert_eq!(
            migration_started.obligations[&source_boundary.segment_id].wal_format,
            PitrWalFormat::V7
        );
        assert_eq!(
            migration_started.obligations[&source_boundary.segment_id].immutable_boundary,
            Some(immutable)
        );
        assert_eq!(
            migration_started.obligations[&source_boundary.segment_id].migration_successor_boundary,
            Some(successor_boundary)
        );
        assert_eq!(
            decode_pitr_snapshot(&encode_pitr_snapshot(&migration_started).unwrap()).unwrap(),
            migration_started
        );
        let encoded_started = encode_pitr_record_stream(&records).unwrap();
        assert_eq!(
            replay_pitr_record_stream(&encoded_started).unwrap(),
            migration_started
        );

        records.push(PitrManifestRecord::SegmentSealed {
            segment_id: source_boundary.segment_id,
            segment_anchor: anchor(source_boundary.segment_id),
            last_recorded_at: None,
            last_commit_anchor: None,
            successor_active_boundary: Some(successor_boundary),
        });
        let migrated = replay_pitr_records(records.clone()).unwrap();
        assert_eq!(
            migrated.active_segment_id,
            Some(successor_boundary.segment_id)
        );
        assert_eq!(migrated.active_boundary, Some(successor_boundary));
        assert_eq!(
            migrated.predecessor_anchor,
            Some(anchor(source_boundary.segment_id))
        );
        assert_eq!(
            migrated.obligations[&source_boundary.segment_id].state,
            ObligationState::Sealed
        );
        assert_eq!(
            migrated.obligations[&source_boundary.segment_id].migration_successor_boundary,
            None
        );
        let encoded_migrated = encode_pitr_record_stream(&records).unwrap();
        assert_eq!(
            replay_pitr_record_stream(&encoded_migrated).unwrap(),
            migrated
        );

        let mismatched_successor_boundary = ActiveBoundary {
            prefix_digest: [9; 32],
            ..successor_boundary
        };
        let mut mismatched_anchor_records = records.clone();
        mismatched_anchor_records.pop();
        let Some(PitrManifestRecord::V8MigrationStarted {
            successor_active_boundary,
            ..
        }) = mismatched_anchor_records.last_mut()
        else {
            unreachable!();
        };
        *successor_active_boundary = mismatched_successor_boundary;
        mismatched_anchor_records.push(PitrManifestRecord::SegmentSealed {
            segment_id: source_boundary.segment_id,
            segment_anchor: anchor(source_boundary.segment_id),
            last_recorded_at: None,
            last_commit_anchor: None,
            successor_active_boundary: Some(mismatched_successor_boundary),
        });
        assert!(
            replay_pitr_records(mismatched_anchor_records)
                .unwrap_err()
                .to_string()
                .contains("v8 successor boundary prefix does not bind its sealed predecessor")
        );

        let mut invalid_records = enable();
        invalid_records.extend([
            PitrManifestRecord::ActiveBoundaryAdvanced {
                boundary: source_boundary,
            },
            PitrManifestRecord::V8MigrationStarted {
                segment_id: source_boundary.segment_id,
                successor_segment_id: successor_boundary.segment_id,
                immutable_boundary: immutable,
                successor_active_boundary: ActiveBoundary {
                    segment_id: successor_boundary.segment_id + 1,
                    ..successor_boundary
                },
            },
        ]);
        assert!(replay_pitr_records(invalid_records).is_err());
    }

    #[test]
    fn pending_migration_can_be_abandoned_and_reconciled_after_a_coverage_gap() {
        let successor_boundary = empty_successor_active_boundary(2);
        let mut records = enable();
        records.push(PitrManifestRecord::MigrationStarted {
            segment_id: 1,
            successor_segment_id: 2,
            logical_length: 4096,
            successor_active_boundary: successor_boundary,
        });
        let pending = replay_pitr_records(records.clone()).unwrap();
        let gap = PitrManifestRecord::CoverageGap(PersistedRecoveryGap {
            repository_id: [1; 16],
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            after: PersistedChainAnchor::Genesis {
                archive_epoch_id: [3; 16],
            },
            last_archived_commit_ts: None,
            first_uncovered_commit_ts: None,
            reason: CoverageBreakReason::ForcedDisable,
        });
        records.push(gap.clone());

        let abandoned = replay_pitr_records(records.clone()).unwrap();
        assert_eq!(abandoned.mode, PitrMode::ReconciliationRequired);
        assert_eq!(abandoned.obligations[&1].state, ObligationState::Abandoned);
        assert_eq!(
            abandoned.obligations[&1].migration_successor_boundary,
            Some(successor_boundary)
        );
        assert_eq!(
            replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(pending)), gap]).unwrap(),
            abandoned
        );
        assert_eq!(
            decode_pitr_snapshot(&encode_pitr_snapshot(&abandoned).unwrap()).unwrap(),
            abandoned
        );

        records.extend([
            PitrManifestRecord::SegmentAbandoned { segment_id: 1 },
            PitrManifestRecord::ReconciliationComplete,
        ]);
        let reconciled = replay_pitr_records(records.clone()).unwrap();
        assert_eq!(reconciled.mode, PitrMode::Disabled);
        assert!(reconciled.obligations.is_empty());
        assert_eq!(reconciled.active_segment_id, None);
        assert_eq!(reconciled.active_boundary, None);
        assert_eq!(
            replay_pitr_record_stream(&encode_pitr_record_stream(&records).unwrap()).unwrap(),
            reconciled
        );
    }

    #[test]
    fn pre_v10_manifest_envelopes_remain_readable_after_v10_upgrade() {
        let mut records = enable();
        let legacy_seal = PitrManifestRecord::SealStarted {
            segment_id: 1,
            successor_segment_id: 2,
            logical_length: 4096,
            immutable_boundary: None,
        };
        records.push(legacy_seal.clone());
        let state = replay_pitr_records(records).unwrap();
        let snapshot_payload = serde_json::to_vec(&state).unwrap();
        for format_version in [
            PREVIOUS_PITR_MANIFEST_FORMAT_VERSION,
            PRE_V10_PITR_MANIFEST_FORMAT_VERSION,
        ] {
            assert_eq!(
                decode_pitr_snapshot(&snapshot_fixture(format_version, &snapshot_payload)).unwrap(),
                state
            );
        }

        let record_payload = serde_json::to_vec(&legacy_seal).unwrap();

        for format_version in [
            PREVIOUS_PITR_MANIFEST_FORMAT_VERSION,
            PRE_V10_PITR_MANIFEST_FORMAT_VERSION,
        ] {
            assert_eq!(
                decode_pitr_record(&record_fixture(format_version, &record_payload)).unwrap(),
                legacy_seal
            );
        }
    }

    fn terminal_v7_immutable_states(nonempty: bool) -> Vec<PitrState> {
        let active = empty_active_boundary_for_enabled_segment();
        let durable = if nonempty {
            ActiveBoundary {
                ticket_end: 1,
                durable_end: 3 * 4096,
                last_commit_ts: 7,
                prefix_digest: [9; 32],
                ..active
            }
        } else {
            active
        };
        let commit = nonempty.then_some(PersistedCommitAnchor {
            segment_id: 1,
            commit_ts: 7,
            recorded_at: PersistedRecordedAt { secs: 1, nanos: 0 },
            entry_digest: [8; 32],
        });
        let logical_length = durable.durable_end + 4096;
        let mut records = enable();
        records.push(PitrManifestRecord::ActiveBoundaryAdvanced { boundary: active });
        if nonempty {
            records.push(PitrManifestRecord::ActiveBoundaryAdvanced { boundary: durable });
        }
        records.extend([
            PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length,
                immutable_boundary: Some(immutable_boundary(durable, logical_length)),
            },
            PitrManifestRecord::SegmentSealed {
                segment_id: 1,
                segment_anchor: anchor(1),
                last_recorded_at: commit.map(|anchor| anchor.recorded_at),
                last_commit_anchor: commit,
                successor_active_boundary: Some(empty_successor_active_boundary(2)),
            },
        ]);
        let mut states = vec![replay_pitr_records(records.clone()).unwrap()];
        records.push(PitrManifestRecord::SegmentArchived { segment_id: 1 });
        states.push(replay_pitr_records(records.clone()).unwrap());
        records.push(PitrManifestRecord::SegmentReclaimable { segment_id: 1 });
        states.push(replay_pitr_records(records).unwrap());
        states.push(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(states[0].clone())),
                PitrManifestRecord::CoverageGap(PersistedRecoveryGap {
                    repository_id: [1; 16],
                    timeline_id: [2; 16],
                    archive_epoch_id: [3; 16],
                    after: anchor(1),
                    last_archived_commit_ts: None,
                    first_uncovered_commit_ts: None,
                    reason: CoverageBreakReason::ForcedDisable,
                }),
            ])
            .unwrap(),
        );

        states
    }

    #[test]
    fn immutable_obligations_reject_foreign_timeline_and_archive_epoch() {
        for state in [false, true]
            .into_iter()
            .flat_map(terminal_v7_immutable_states)
        {
            assert_eq!(
                state.active_boundary.map(|boundary| boundary.segment_id),
                Some(2)
            );
            assert_eq!(
                decode_pitr_snapshot(&encode_pitr_snapshot(&state).unwrap()).unwrap(),
                state
            );
            for field in ["timeline_id", "archive_epoch_id"] {
                let mut corrupt = serde_json::to_value(&state).unwrap();
                corrupt["obligations"]["1"]["immutable_boundary"]["active"][field] =
                    serde_json::to_value([9_u8; 16]).unwrap();
                let payload = serde_json::to_vec(&corrupt).unwrap();
                let error =
                    decode_pitr_snapshot(&snapshot_fixture(PITR_MANIFEST_FORMAT_VERSION, &payload))
                        .unwrap_err();
                assert!(error.to_string().contains("timeline or archive epoch"));
                let record_payload =
                    serde_json::to_vec(&serde_json::json!({"Snapshot": corrupt.clone()})).unwrap();
                assert!(
                    decode_pitr_record(&record_fixture(
                        PITR_MANIFEST_FORMAT_VERSION,
                        &record_payload
                    ))
                    .is_err()
                );
                let corrupt: PitrState = serde_json::from_value(corrupt).unwrap();
                assert!(encode_pitr_snapshot(&corrupt).is_err());
                assert!(
                    replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(corrupt))]).is_err()
                );
            }
        }
    }

    #[test]
    fn terminal_immutable_obligations_preserve_the_sealed_commit_high_water() {
        for state in terminal_v7_immutable_states(true) {
            let mut beyond_high_water = state.clone();
            beyond_high_water
                .obligations
                .get_mut(&1)
                .unwrap()
                .immutable_boundary
                .as_mut()
                .unwrap()
                .active
                .last_commit_ts += 1;
            let mut missing_high_water = state.clone();
            missing_high_water.last_commit_anchor = None;
            missing_high_water.last_recorded_at = None;
            let mut unproven_commit = state.clone();
            unproven_commit
                .last_commit_anchor
                .as_mut()
                .unwrap()
                .commit_ts += 1;
            let mut preceding_segment = state;
            preceding_segment
                .last_commit_anchor
                .as_mut()
                .unwrap()
                .segment_id = 0;
            for (corrupt, error_text) in [
                (beyond_high_water, "sealed commit high-water"),
                (missing_high_water, "sealed commit high-water"),
                (preceding_segment, "sealed commit high-water"),
                (unproven_commit, "immutable WAL boundary"),
            ] {
                let payload = serde_json::to_vec(&corrupt).unwrap();
                let error =
                    decode_pitr_snapshot(&snapshot_fixture(PITR_MANIFEST_FORMAT_VERSION, &payload))
                        .unwrap_err();
                assert!(error.to_string().contains(error_text));
                let record_payload =
                    serde_json::to_vec(&PitrManifestRecord::Snapshot(Box::new(corrupt.clone())))
                        .unwrap();
                assert!(
                    decode_pitr_record(&record_fixture(
                        PITR_MANIFEST_FORMAT_VERSION,
                        &record_payload
                    ))
                    .is_err()
                );
                assert!(encode_pitr_snapshot(&corrupt).is_err());
                assert!(
                    replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(corrupt))]).is_err()
                );
            }
        }
    }

    #[test]
    fn empty_immutable_segments_cannot_own_commit_metadata() {
        let commit = PersistedCommitAnchor {
            segment_id: 1,
            commit_ts: 1,
            recorded_at: PersistedRecordedAt { secs: 1, nanos: 0 },
            entry_digest: [8; 32],
        };
        for mut state in terminal_v7_immutable_states(false) {
            state.last_commit_anchor = Some(commit);
            state.last_recorded_at = Some(commit.recorded_at);
            let payload = serde_json::to_vec(&state).unwrap();
            let error =
                decode_pitr_snapshot(&snapshot_fixture(PITR_MANIFEST_FORMAT_VERSION, &payload))
                    .unwrap_err();
            assert!(error.to_string().contains("immutable WAL boundary"));
            let record_payload =
                serde_json::to_vec(&PitrManifestRecord::Snapshot(Box::new(state.clone()))).unwrap();
            assert!(
                decode_pitr_record(&record_fixture(
                    PITR_MANIFEST_FORMAT_VERSION,
                    &record_payload
                ))
                .is_err()
            );
            assert!(encode_pitr_snapshot(&state).is_err());
            assert!(replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(state))]).is_err());
        }

        let active = empty_active_boundary_for_enabled_segment();
        let mut records = enable();
        records.extend([
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: active },
            PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: 8192,
                immutable_boundary: Some(immutable_boundary(active, 8192)),
            },
        ]);

        for last_commit_anchor in [None, Some(commit)] {
            let error = replay_pitr_records(records.iter().cloned().chain([
                PitrManifestRecord::SegmentSealed {
                    segment_id: 1,
                    segment_anchor: anchor(1),
                    last_recorded_at: Some(commit.recorded_at),
                    last_commit_anchor,
                    successor_active_boundary: Some(empty_successor_active_boundary(2)),
                },
            ]))
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("empty immutable WAL cannot carry sealed commit metadata")
            );
        }
    }

    fn seal_next_v7_segment(previous: PitrState, commit_ts: u64) -> PitrState {
        let segment_id = previous.active_segment_id.unwrap();
        let initial = ActiveBoundary {
            segment_id,
            incarnation: [5; 16],
            ..empty_active_boundary_for_enabled_segment()
        };
        let durable = ActiveBoundary {
            ticket_end: 1,
            durable_end: 3 * 4096,
            last_commit_ts: commit_ts,
            prefix_digest: [10; 32],
            ..initial
        };
        let commit = PersistedCommitAnchor {
            segment_id,
            commit_ts,
            recorded_at: PersistedRecordedAt {
                secs: segment_id as i64,
                nanos: 0,
            },
            entry_digest: [9; 32],
        };

        replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(previous)),
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: initial },
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: durable },
            PitrManifestRecord::SealStarted {
                segment_id,
                successor_segment_id: segment_id + 1,
                logical_length: 4 * 4096,
                immutable_boundary: Some(immutable_boundary(durable, 4 * 4096)),
            },
            PitrManifestRecord::SegmentSealed {
                segment_id,
                segment_anchor: anchor(segment_id),
                last_recorded_at: Some(commit.recorded_at),
                last_commit_anchor: Some(commit),
                successor_active_boundary: Some(empty_successor_active_boundary(segment_id + 1)),
            },
        ])
        .unwrap()
    }

    #[test]
    fn later_segments_can_advance_the_global_commit_anchor() {
        for nonempty in [false, true] {
            let previous = terminal_v7_immutable_states(nonempty).remove(0);
            let state = seal_next_v7_segment(previous, 8);
            assert_eq!(state.last_commit_anchor.unwrap().commit_ts, 8);
            assert_eq!(
                decode_pitr_snapshot(&encode_pitr_snapshot(&state).unwrap()).unwrap(),
                state
            );
        }
    }

    #[test]
    fn retained_immutable_commit_timestamps_strictly_increase_between_segments() {
        let first = terminal_v7_immutable_states(true).remove(0);
        let second = seal_next_v7_segment(first, 8);
        let third = seal_next_v7_segment(second.clone(), 10);
        assert_eq!(
            decode_pitr_snapshot(&encode_pitr_snapshot(&third).unwrap()).unwrap(),
            third
        );

        // The earlier boundary cannot equal the later global anchor, nor can
        // retained boundaries repeat or regress beneath a still higher anchor.
        for (mut corrupt, first_commit_ts) in [(second, 8), (third.clone(), 8), (third, 9)] {
            corrupt
                .obligations
                .get_mut(&1)
                .unwrap()
                .immutable_boundary
                .as_mut()
                .unwrap()
                .active
                .last_commit_ts = first_commit_ts;
            let payload = serde_json::to_vec(&corrupt).unwrap();
            let record_payload =
                serde_json::to_vec(&PitrManifestRecord::Snapshot(Box::new(corrupt.clone())))
                    .unwrap();
            for version in [
                LEGACY_PITR_MANIFEST_FORMAT_VERSION,
                PITR_MANIFEST_FORMAT_VERSION,
            ] {
                assert!(decode_pitr_snapshot(&snapshot_fixture(version, &payload)).is_err());
                assert!(decode_pitr_record(&record_fixture(version, &record_payload)).is_err());
            }
            assert!(encode_pitr_snapshot(&corrupt).is_err());
            assert!(
                replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(corrupt))]).is_err()
            );
        }
    }

    #[test]
    fn v7_sealing_intent_requires_a_matching_immutable_boundary() {
        let active = empty_active_boundary_for_enabled_segment();
        let prefix = [
            enable()[0].clone(),
            enable()[1].clone(),
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: active },
        ];

        let invalid_boundaries = [
            None,
            Some(immutable_boundary(
                ActiveBoundary {
                    incarnation: [9; 16],
                    ..active
                },
                8192,
            )),
            Some(immutable_boundary(active, 12288)),
        ];
        for immutable_boundary in invalid_boundaries {
            let records = prefix
                .iter()
                .cloned()
                .chain([PitrManifestRecord::SealStarted {
                    segment_id: 1,
                    successor_segment_id: 2,
                    logical_length: 8192,
                    immutable_boundary,
                }]);
            assert!(replay_pitr_records(records).is_err());
        }

        let missing_boundary_records =
            prefix
                .iter()
                .cloned()
                .chain([PitrManifestRecord::SealStarted {
                    segment_id: 1,
                    successor_segment_id: 2,
                    logical_length: 8192,
                    immutable_boundary: None,
                }]);
        let error = replay_pitr_records(missing_boundary_records).unwrap_err();
        assert!(error.to_string().contains("v7-compatible build"));
        assert!(
            error
                .to_string()
                .contains("drain seal, archive, and reclaim work")
        );

        let legacy_event_records =
            prefix
                .iter()
                .cloned()
                .chain([PitrManifestRecord::SealStarted {
                    segment_id: 1,
                    successor_segment_id: 2,
                    logical_length: 8192,
                    immutable_boundary: None,
                }]);
        let mut legacy_event_stream = Vec::new();
        for record in legacy_event_records {
            let mut payload = serde_json::to_value(record).unwrap();
            if let Some(fields) = payload
                .get_mut("SealStarted")
                .and_then(serde_json::Value::as_object_mut)
            {
                fields.remove("immutable_boundary");
            }
            let payload = serde_json::to_vec(&payload).unwrap();
            let frame = record_fixture(LEGACY_PITR_MANIFEST_FORMAT_VERSION, &payload);
            legacy_event_stream
                .extend_from_slice(&u32::try_from(frame.len()).unwrap().to_be_bytes());
            legacy_event_stream.extend_from_slice(&frame);
        }
        let error = replay_pitr_record_stream(&legacy_event_stream).unwrap_err();
        assert!(error.to_string().contains("v7-compatible build"));
        assert!(
            error
                .to_string()
                .contains("drain seal, archive, and reclaim work")
        );

        let mismatched_length = prefix
            .iter()
            .cloned()
            .chain([PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: 12288,
                immutable_boundary: Some(immutable_boundary(active, 8192)),
            }]);
        assert!(replay_pitr_records(mismatched_length).is_err());
    }

    #[test]
    fn sealing_handoff_preserves_the_active_boundary() {
        let first = empty_active_boundary_for_enabled_segment();
        let durable = ActiveBoundary {
            ticket_end: 1,
            durable_end: 3 * 4096,
            last_commit_ts: 7,
            prefix_digest: [9; 32],
            ..first
        };
        let mut records = enable();
        records.extend([
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: first },
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: durable },
        ]);

        for logical_length in [4096, durable.durable_end] {
            let mut invalid_records = records.clone();
            invalid_records.push(PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length,
                immutable_boundary: Some(immutable_boundary(durable, logical_length)),
            });
            assert!(replay_pitr_records(invalid_records).is_err());
        }

        records.push(PitrManifestRecord::SealStarted {
            segment_id: 1,
            successor_segment_id: 2,
            logical_length: 4 * 4096,
            immutable_boundary: Some(immutable_boundary(durable, 4 * 4096)),
        });
        let sealing = replay_pitr_records(records.clone()).unwrap();
        let mut invalid_snapshot = sealing.clone();
        invalid_snapshot
            .obligations
            .get_mut(&1)
            .unwrap()
            .logical_length = durable.durable_end;
        assert!(encode_pitr_snapshot(&invalid_snapshot).is_err());
        assert!(
            replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(invalid_snapshot))])
                .is_err()
        );

        let mut overflow_snapshot = sealing;
        overflow_snapshot
            .active_boundary
            .as_mut()
            .unwrap()
            .durable_end = u64::MAX - 4095;
        assert!(encode_pitr_snapshot(&overflow_snapshot).is_err());

        let commit_anchor = PersistedCommitAnchor {
            segment_id: 1,
            commit_ts: durable.last_commit_ts,
            recorded_at: PersistedRecordedAt { secs: 1, nanos: 0 },
            entry_digest: [10; 32],
        };
        for last_commit_anchor in [
            None,
            Some(PersistedCommitAnchor {
                commit_ts: durable.last_commit_ts - 1,
                ..commit_anchor
            }),
        ] {
            let mut invalid_records = records.clone();
            invalid_records.push(PitrManifestRecord::SegmentSealed {
                segment_id: 1,
                segment_anchor: anchor(1),
                last_recorded_at: last_commit_anchor.map(|anchor| anchor.recorded_at),
                last_commit_anchor,
                successor_active_boundary: Some(empty_successor_active_boundary(2)),
            });
            assert!(replay_pitr_records(invalid_records).is_err());
        }

        let mut invalid_anchor_records = records.clone();
        invalid_anchor_records.push(PitrManifestRecord::SegmentSealed {
            segment_id: 1,
            segment_anchor: PersistedChainAnchor::Segment {
                segment_id: 1,
                wal_digest: [8; 32],
                seal_digest: [5; 32],
            },
            last_recorded_at: Some(commit_anchor.recorded_at),
            last_commit_anchor: Some(commit_anchor),
            successor_active_boundary: Some(empty_successor_active_boundary(2)),
        });
        assert!(replay_pitr_records(invalid_anchor_records).is_err());

        for commit_ts in [durable.last_commit_ts, durable.last_commit_ts + 1] {
            let mut sealed_records = records.clone();
            let last_commit_anchor = PersistedCommitAnchor {
                commit_ts,
                ..commit_anchor
            };
            sealed_records.push(PitrManifestRecord::SegmentSealed {
                segment_id: 1,
                segment_anchor: anchor(1),
                last_recorded_at: Some(last_commit_anchor.recorded_at),
                last_commit_anchor: Some(last_commit_anchor),
                successor_active_boundary: Some(empty_successor_active_boundary(2)),
            });
            if commit_ts != durable.last_commit_ts {
                assert!(replay_pitr_records(sealed_records).is_err());
                continue;
            }
            let sealed = replay_pitr_records(sealed_records).unwrap();
            assert_eq!(
                sealed.active_boundary,
                Some(empty_successor_active_boundary(2))
            );
            assert_eq!(sealed.last_commit_anchor, Some(last_commit_anchor));
            assert_eq!(sealed.active_segment_id, Some(2));
            assert_eq!(
                sealed.obligations[&1].immutable_boundary,
                Some(immutable_boundary(durable, 4 * 4096))
            );
            assert_eq!(
                decode_pitr_snapshot(&encode_pitr_snapshot(&sealed).unwrap()).unwrap(),
                sealed
            );
            let mut mismatched_wal_digest = sealed.clone();
            mismatched_wal_digest
                .obligations
                .get_mut(&1)
                .unwrap()
                .immutable_boundary
                .as_mut()
                .unwrap()
                .wal_digest = [8; 32];
            assert!(encode_pitr_snapshot(&mismatched_wal_digest).is_err());
        }
    }

    #[test]
    fn active_boundaries_follow_the_sealed_commit_high_water() {
        let mut records = enable();
        let sealed_commit = PersistedCommitAnchor {
            segment_id: 1,
            commit_ts: 10,
            recorded_at: PersistedRecordedAt { secs: 1, nanos: 0 },
            entry_digest: [10; 32],
        };
        records.extend([
            PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: 8192,
                immutable_boundary: None,
            },
            PitrManifestRecord::SegmentSealed {
                segment_id: 1,
                segment_anchor: anchor(1),
                last_recorded_at: Some(sealed_commit.recorded_at),
                last_commit_anchor: Some(sealed_commit),
                successor_active_boundary: None,
            },
        ]);
        let empty = ActiveBoundary {
            segment_id: 2,
            incarnation: [11; 16],
            ..empty_active_boundary_for_enabled_segment()
        };
        records.push(PitrManifestRecord::ActiveBoundaryAdvanced { boundary: empty });
        let empty_state = replay_pitr_records(records.clone()).unwrap();

        for last_commit_ts in [9, 10, 11] {
            let boundary = ActiveBoundary {
                ticket_end: 1,
                durable_end: 3 * 4096,
                last_commit_ts,
                prefix_digest: [12; 32],
                ..empty
            };
            let mut candidate_records = records.clone();
            candidate_records.push(PitrManifestRecord::ActiveBoundaryAdvanced { boundary });
            let mut candidate_snapshot = empty_state.clone();
            candidate_snapshot.set_single_lane_active_boundary(Some(boundary));
            if last_commit_ts <= sealed_commit.commit_ts {
                assert!(replay_pitr_records(candidate_records).is_err());
                assert!(encode_pitr_snapshot(&candidate_snapshot).is_err());
                assert!(
                    replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(
                        candidate_snapshot
                    ))])
                    .is_err()
                );
            } else {
                assert_eq!(
                    replay_pitr_records(candidate_records).unwrap(),
                    candidate_snapshot
                );
                assert_eq!(
                    decode_pitr_snapshot(&encode_pitr_snapshot(&candidate_snapshot).unwrap())
                        .unwrap(),
                    candidate_snapshot
                );
            }
        }
    }

    #[test]
    fn clean_disable_preserves_an_unsealed_active_boundary() {
        let first = empty_active_boundary_for_enabled_segment();
        let durable = ActiveBoundary {
            ticket_end: 1,
            durable_end: 3 * 4096,
            last_commit_ts: 7,
            prefix_digest: [9; 32],
            ..first
        };
        let mut records = enable();
        records.extend([
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: first },
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: durable },
        ]);
        let mut clean_records = records.clone();
        clean_records.push(PitrManifestRecord::DisableClean);
        assert!(replay_pitr_records(clean_records).is_err());

        for boundary in [None, Some(first)] {
            let mut empty_records = enable();
            if let Some(boundary) = boundary {
                empty_records.push(PitrManifestRecord::ActiveBoundaryAdvanced { boundary });
            }
            empty_records.push(PitrManifestRecord::DisableClean);
            let disabled = replay_pitr_records(empty_records).unwrap();
            assert_eq!(disabled.mode, PitrMode::Disabled);
            assert_eq!(disabled.active_boundary, None);
        }

        records.extend([
            PitrManifestRecord::CoverageGap(PersistedRecoveryGap {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                after: PersistedChainAnchor::Genesis {
                    archive_epoch_id: [3; 16],
                },
                last_archived_commit_ts: None,
                first_uncovered_commit_ts: Some(durable.last_commit_ts),
                reason: CoverageBreakReason::ForcedDisable,
            }),
            PitrManifestRecord::ReconciliationComplete,
        ]);
        let disabled = replay_pitr_records(records).unwrap();
        assert_eq!(disabled.mode, PitrMode::Disabled);
        assert_eq!(disabled.active_boundary, None);
        assert_eq!(
            disabled.recovery_gap.unwrap().first_uncovered_commit_ts,
            Some(durable.last_commit_ts)
        );
    }

    #[test]
    fn reconciliation_snapshots_and_gaps_preserve_the_active_floor() {
        let first = empty_active_boundary_for_enabled_segment();
        let durable = ActiveBoundary {
            ticket_end: 1,
            durable_end: 3 * 4096,
            last_commit_ts: 7,
            prefix_digest: [9; 32],
            ..first
        };
        let mut log = PitrManifestLog::default();
        for record in enable().into_iter().chain([
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: first },
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: durable },
        ]) {
            log.append(record).unwrap();
        }
        let active = log.state().clone();
        let encoded_before = log.encoded().to_vec();
        let snapshot_before = encode_pitr_snapshot(&active).unwrap();
        let valid_gap = PersistedRecoveryGap {
            repository_id: [1; 16],
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            after: PersistedChainAnchor::Genesis {
                archive_epoch_id: [3; 16],
            },
            last_archived_commit_ts: None,
            first_uncovered_commit_ts: Some(durable.last_commit_ts),
            reason: CoverageBreakReason::ForcedDisable,
        };
        let invalid_gaps = [
            None,
            Some(PersistedRecoveryGap {
                first_uncovered_commit_ts: None,
                ..valid_gap.clone()
            }),
            Some(PersistedRecoveryGap {
                first_uncovered_commit_ts: Some(0),
                ..valid_gap.clone()
            }),
            Some(PersistedRecoveryGap {
                first_uncovered_commit_ts: Some(durable.last_commit_ts + 1),
                ..valid_gap.clone()
            }),
        ];
        for recovery_gap in invalid_gaps {
            let mut snapshot = active.clone();
            snapshot.mode = PitrMode::ReconciliationRequired;
            snapshot.recovery_gap = recovery_gap.clone();
            assert!(encode_pitr_snapshot(&snapshot).is_err());
            assert!(
                replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(snapshot.clone()))])
                    .is_err()
            );

            // Recompute the envelope digest so decoding must reject the state
            // itself rather than a checksum mismatch.
            let payload = serde_json::to_vec(&snapshot).unwrap();
            let payload_len = u32::try_from(payload.len()).unwrap();
            let version = u32::from_be_bytes(snapshot_before[5..9].try_into().unwrap());
            let digest = pitr_snapshot_digest(version, payload_len, &payload);
            let payload_len = payload_len.to_be_bytes();
            let mut encoded_snapshot = snapshot_before[..PITR_SNAPSHOT_HEADER_LEN].to_vec();
            encoded_snapshot[9..13].copy_from_slice(&payload_len);
            encoded_snapshot[13..PITR_SNAPSHOT_HEADER_LEN].copy_from_slice(&digest);
            encoded_snapshot.extend_from_slice(&payload);
            assert!(decode_pitr_snapshot(&encoded_snapshot).is_err());

            if let Some(gap) = recovery_gap {
                assert!(log.append(PitrManifestRecord::CoverageGap(gap)).is_err());
                assert_eq!(log.state(), &active);
                assert_eq!(log.encoded(), encoded_before.as_slice());
            }
        }

        log.append(PitrManifestRecord::CoverageGap(valid_gap.clone()))
            .unwrap();
        let snapshot = encode_pitr_snapshot(log.state()).unwrap();
        assert_eq!(&decode_pitr_snapshot(&snapshot).unwrap(), log.state());
        log.append(PitrManifestRecord::ReconciliationComplete)
            .unwrap();
        assert_eq!(log.state().mode, PitrMode::Disabled);
        assert_eq!(log.state().active_boundary, None);
        assert_eq!(log.state().recovery_gap, Some(valid_gap));
    }

    #[test]
    fn active_wal_cannot_be_reclaimed_through_a_snapshot_obligation() {
        let first = empty_active_boundary_for_enabled_segment();
        let durable = ActiveBoundary {
            ticket_end: 1,
            durable_end: 3 * 4096,
            last_commit_ts: 7,
            prefix_digest: [9; 32],
            ..first
        };
        let mut records = enable();
        records.extend([
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: first },
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: durable },
        ]);
        let active = replay_pitr_records(records.clone()).unwrap();
        for state in [
            ObligationState::Sealed,
            ObligationState::Archived,
            ObligationState::Reclaimable,
        ] {
            let mut invalid = active.clone();
            invalid.next_segment_id = 3;
            invalid.obligations.insert(
                durable.segment_id,
                PitrObligation {
                    state,
                    successor_segment_id: 2,
                    logical_length: durable.durable_end + 4096,
                    wal_format: PitrWalFormat::LegacyV5V6,
                    immutable_boundary: None,
                    v9_frozen_boundary: None,
                    migration_successor_boundary: None,
                    lane_id: 0,
                    sealed_resolved_commit_ts: None,
                },
            );
            assert!(encode_pitr_snapshot(&invalid).is_err());
            let mut reclaim_records = vec![PitrManifestRecord::Snapshot(Box::new(invalid))];
            if state == ObligationState::Sealed {
                reclaim_records.push(PitrManifestRecord::SegmentArchived { segment_id: 1 });
            }
            if state != ObligationState::Reclaimable {
                reclaim_records.push(PitrManifestRecord::SegmentReclaimable { segment_id: 1 });
            }
            reclaim_records.push(PitrManifestRecord::SegmentReclaimed { segment_id: 1 });
            let encoded = encode_pitr_record_stream(&reclaim_records).unwrap();
            assert!(PitrManifestLog::recover(&encoded).is_err());
        }

        // Multi-lane snapshots must reject incompatible obligations on non-zero active lanes.
        let lanes = multi_lane_empty_boundaries(2);
        let multi_active = replay_pitr_records([
            enable()[0].clone(),
            PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: lanes.clone(),
            },
        ])
        .unwrap();
        for state in [
            ObligationState::Sealed,
            ObligationState::Archived,
            ObligationState::Reclaimable,
        ] {
            let mut invalid_multi = multi_active.clone();
            invalid_multi.next_segment_id = 10;
            invalid_multi.obligations.insert(
                lanes[&1].segment_id,
                PitrObligation {
                    state,
                    successor_segment_id: 9,
                    logical_length: 8192,
                    wal_format: PitrWalFormat::V8,
                    immutable_boundary: None,
                    v9_frozen_boundary: None,
                    migration_successor_boundary: None,
                    lane_id: 1,
                    sealed_resolved_commit_ts: None,
                },
            );
            assert!(
                encode_pitr_snapshot(&invalid_multi)
                    .unwrap_err()
                    .to_string()
                    .contains("incompatible segment obligation")
            );
            assert!(
                replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(invalid_multi))])
                    .unwrap_err()
                    .to_string()
                    .contains("incompatible segment obligation")
            );
        }

        records.extend([
            PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: durable.durable_end + 4096,
                immutable_boundary: Some(immutable_boundary(durable, durable.durable_end + 4096)),
            },
            PitrManifestRecord::CoverageGap(PersistedRecoveryGap {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                after: PersistedChainAnchor::Genesis {
                    archive_epoch_id: [3; 16],
                },
                last_archived_commit_ts: None,
                first_uncovered_commit_ts: Some(durable.last_commit_ts),
                reason: CoverageBreakReason::ForcedDisable,
            }),
        ]);
        let abandoned = replay_pitr_records(records.clone()).unwrap();
        assert_eq!(abandoned.obligations[&1].state, ObligationState::Abandoned);
        assert_eq!(
            decode_pitr_snapshot(&encode_pitr_snapshot(&abandoned).unwrap()).unwrap(),
            abandoned
        );
        let mut missing_abandoned_floor = abandoned.clone();
        missing_abandoned_floor.set_single_lane_active_boundary(None);
        assert!(encode_pitr_snapshot(&missing_abandoned_floor).is_err());
        assert!(
            replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(
                missing_abandoned_floor
            ))])
            .is_err()
        );
        records.extend([
            PitrManifestRecord::SegmentAbandoned { segment_id: 1 },
            PitrManifestRecord::ReconciliationComplete,
        ]);
        let disabled = replay_pitr_records(records).unwrap();
        assert_eq!(disabled.mode, PitrMode::Disabled);
        assert_eq!(disabled.active_boundary, None);
    }

    #[test]
    fn duplicate_enable_completion_is_idempotent() {
        let mut records = enable();
        records.push(PitrManifestRecord::EnableComplete {
            active_segment_id: 1,
        });
        let state = replay_pitr_records(records.clone()).unwrap();
        assert_eq!(state.mode, PitrMode::Enabled);
        assert_eq!(state.active_segment_id, Some(1));

        records.push(PitrManifestRecord::EnableComplete {
            active_segment_id: 2,
        });
        assert!(replay_pitr_records(records).is_err());
    }

    #[test]
    fn publication_uncertainty_is_not_a_coverage_gap() {
        let mut records = enable();
        records.extend([
            PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: 4096,
                immutable_boundary: None,
            },
            PitrManifestRecord::SegmentSealed {
                segment_id: 1,
                segment_anchor: anchor(1),
                last_recorded_at: None,
                last_commit_anchor: None,
                successor_active_boundary: None,
            },
            PitrManifestRecord::ArchivePublicationUnknown { segment_id: 1 },
        ]);
        let uncertain = replay_pitr_records(records.clone()).unwrap();
        assert_eq!(uncertain.mode, PitrMode::PublicationUncertain);
        assert!(uncertain.recovery_gap.is_none());
        let mut forced_gap = records.clone();
        forced_gap.push(PitrManifestRecord::CoverageGap(PersistedRecoveryGap {
            repository_id: [1; 16],
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            after: anchor(1),
            last_archived_commit_ts: None,
            first_uncovered_commit_ts: None,
            reason: CoverageBreakReason::PublicationUnknown,
        }));
        let gap_state = replay_pitr_records(forced_gap).unwrap();
        assert_eq!(gap_state.mode, PitrMode::ReconciliationRequired);
        assert!(gap_state.uncertain_segment_id.is_none());
        assert_eq!(gap_state.obligations[&1].state, ObligationState::Abandoned);
        records.push(PitrManifestRecord::ArchivePublicationResolved {
            segment_id: 1,
            durable: true,
        });
        assert_eq!(
            replay_pitr_records(records).unwrap().mode,
            PitrMode::Enabled
        );
    }

    #[test]
    fn forced_gap_requires_chain_identity_and_new_epoch_after_reconciliation() {
        let mut records = enable();
        records.push(PitrManifestRecord::CoverageGap(PersistedRecoveryGap {
            repository_id: [1; 16],
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            after: PersistedChainAnchor::Genesis {
                archive_epoch_id: [3; 16],
            },
            last_archived_commit_ts: None,
            first_uncovered_commit_ts: None,
            reason: CoverageBreakReason::ForcedDisable,
        }));
        records.push(PitrManifestRecord::ReconciliationComplete);
        let disabled = replay_pitr_records(records).unwrap();
        assert_eq!(disabled.mode, PitrMode::Disabled);
        assert_eq!(disabled.database_timeline_id, Some([2; 16]));
        assert_eq!(disabled.archive_epoch_id, Some([3; 16]));
    }

    #[test]
    fn snapshot_and_transition_validation_fail_closed() {
        let enabled = replay_pitr_records(enable()).unwrap();
        let bytes = encode_pitr_snapshot(&enabled).unwrap();
        let decoded = decode_pitr_snapshot(&bytes).unwrap();
        assert_eq!(decoded, enabled);
        let mut corrupt = bytes.clone();
        corrupt[13] ^= 1;
        assert!(decode_pitr_snapshot(&corrupt).is_err());
        assert!(decode_pitr_snapshot(&vec![b' '; MAX_PITR_SNAPSHOT_BYTES + 1]).is_err());
        assert!(
            replay_pitr_records([PitrManifestRecord::SegmentArchived { segment_id: 1 }]).is_err()
        );
        assert!(
            replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(PitrState {
                mode: PitrMode::Enabled,
                ..PitrState::default()
            }))])
            .is_err()
        );
    }

    #[test]
    fn manifest_record_envelope_round_trips_and_rejects_corruption() {
        let record = PitrManifestRecord::EnableComplete {
            active_segment_id: 9,
        };
        let encoded = encode_pitr_record(&record).unwrap();
        assert_eq!(decode_pitr_record(&encoded).unwrap(), record);
        let mut corrupt = encoded;
        let last = corrupt.len() - 1;
        corrupt[last] ^= 1;
        assert!(decode_pitr_record(&corrupt).is_err());
    }

    #[test]
    fn manifest_record_stream_replays_in_order_and_rejects_truncation() {
        let records = vec![
            PitrManifestRecord::EnableIntent {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: PersistedPitrConfig {
                    archive_interval_ms: 1000,
                    max_segment_bytes: 4096,
                    max_unarchived_bytes: 8192,
                    max_source_spool_bytes: 16384,
                },
            },
            PitrManifestRecord::EnableComplete {
                active_segment_id: 0,
            },
        ];
        let encoded = encode_pitr_record_stream(&records).unwrap();
        assert_eq!(decode_pitr_record_stream(&encoded).unwrap(), records);
        assert_eq!(
            replay_pitr_record_stream(&encoded).unwrap().mode,
            PitrMode::Enabled
        );
        assert!(decode_pitr_record_stream(&encoded[..encoded.len() - 1]).is_err());
    }

    #[test]
    fn manifest_log_append_is_transactional_and_recoverable() {
        let mut log = PitrManifestLog::default();
        let intent = PitrManifestRecord::EnableIntent {
            repository_id: [1; 16],
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            config: PersistedPitrConfig {
                archive_interval_ms: 1000,
                max_segment_bytes: 4096,
                max_unarchived_bytes: 8192,
                max_source_spool_bytes: 16384,
            },
        };
        log.append(intent.clone()).unwrap();
        let before = log.encoded().to_vec();
        assert!(
            log.append(PitrManifestRecord::SegmentArchived { segment_id: 9 })
                .is_err()
        );
        assert_eq!(log.encoded(), before);
        log.append(PitrManifestRecord::EnableComplete {
            active_segment_id: 0,
        })
        .unwrap();
        let recovered = PitrManifestLog::recover(log.encoded()).unwrap();
        assert_eq!(recovered.records(), log.records());
        assert_eq!(recovered.state(), log.state());
    }

    #[test]
    fn repeated_reenable_has_no_lifetime_epoch_cap() {
        let mut records = Vec::new();
        for epoch in 1..=128 {
            let mut archive_epoch_id = [0; 16];
            archive_epoch_id[..8].copy_from_slice(&(epoch as u64).to_le_bytes());
            records.extend([
                PitrManifestRecord::EnableIntent {
                    repository_id: [1; 16],
                    timeline_id: [2; 16],
                    archive_epoch_id,
                    config: config(),
                },
                PitrManifestRecord::EnableComplete {
                    active_segment_id: epoch as u64,
                },
                PitrManifestRecord::DisableClean,
            ]);
        }
        let disabled = replay_pitr_records(records.clone()).unwrap();
        assert_eq!(disabled.repository_id, Some([1; 16]));
        assert_eq!(disabled.timeline_id, Some([2; 16]));
        let mut last_epoch = [0; 16];
        last_epoch[..8].copy_from_slice(&128_u64.to_le_bytes());
        assert_eq!(disabled.archive_epoch_id, Some(last_epoch));
        assert!(disabled.config.is_some());
        assert!(disabled.predecessor_anchor.is_some());
    }

    #[test]
    fn disabled_snapshot_validates_retained_terminal_state() {
        let mut clean_records = enable();
        clean_records.push(PitrManifestRecord::DisableClean);
        let mut invalid_config = replay_pitr_records(clean_records).unwrap();
        invalid_config.config.as_mut().unwrap().archive_interval_ms = 0;
        assert!(
            replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(invalid_config))]).is_err()
        );

        let mut gap_records = enable();
        gap_records.extend([
            PitrManifestRecord::CoverageGap(PersistedRecoveryGap {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                after: PersistedChainAnchor::Genesis {
                    archive_epoch_id: [3; 16],
                },
                last_archived_commit_ts: None,
                first_uncovered_commit_ts: None,
                reason: CoverageBreakReason::ForcedDisable,
            }),
            PitrManifestRecord::ReconciliationComplete,
        ]);
        let mut invalid_gap = replay_pitr_records(gap_records).unwrap();
        invalid_gap.recovery_gap.as_mut().unwrap().timeline_id = [9; 16];
        assert!(
            replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(invalid_gap))]).is_err()
        );
    }

    #[test]
    fn active_boundary_header_flags_serde_and_validation() {
        let v8_zero = ActiveBoundary {
            timeline_id: [1; 16],
            archive_epoch_id: [2; 16],
            segment_id: 1,
            incarnation: [3; 16],
            wal_format: PitrWalFormat::V8,
            wal_header_flags: 0,
            ticket_end: 0,
            durable_end: 4096,
            last_commit_ts: 0,
            prefix_digest: [4; 32],
            lane_id: 0,
            lane_count: 0,
        };
        v8_zero.validate().unwrap();
        let json_zero = serde_json::to_string(&v8_zero).unwrap();
        assert!(!json_zero.contains("wal_header_flags"));
        let decoded_legacy: ActiveBoundary = serde_json::from_str(&json_zero).unwrap();
        assert_eq!(decoded_legacy.wal_header_flags, 0);

        let v8_packed = ActiveBoundary {
            wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA,
            ..v8_zero
        };
        v8_packed.validate().unwrap();
        let json_packed = serde_json::to_string(&v8_packed).unwrap();
        assert!(json_packed.contains("wal_header_flags"));
        let decoded_packed: ActiveBoundary = serde_json::from_str(&json_packed).unwrap();
        assert_eq!(decoded_packed, v8_packed);

        let v8_unknown = ActiveBoundary {
            wal_header_flags: 0x0004,
            ..v8_zero
        };
        assert!(v8_unknown.validate().is_err());

        let v7_flagged = ActiveBoundary {
            wal_format: PitrWalFormat::V7,
            wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA,
            ..v8_zero
        };
        assert!(v7_flagged.validate().is_err());

        let v8_advanced_packed = ActiveBoundary {
            wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA,
            ticket_end: 1,
            durable_end: 3 * 4096,
            last_commit_ts: 1,
            ..v8_zero
        };
        assert!(validate_active_boundary_advance(v8_zero, v8_advanced_packed).is_err());

        // Single-lane boundaries omit lane_id and lane_count in JSON.
        let json_zero = serde_json::to_string(&v8_zero).unwrap();
        assert!(!json_zero.contains("lane_id"));
        assert!(!json_zero.contains("lane_count"));
        let decoded_zero: ActiveBoundary = serde_json::from_str(&json_zero).unwrap();
        assert_eq!(decoded_zero, v8_zero);

        // Multi-lane boundary serializes and validates lane_id/lane_count.
        let v8_multi = ActiveBoundary {
            wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
            lane_id: 1,
            lane_count: 2,
            ..v8_zero
        };
        v8_multi.validate().unwrap();
        let json_multi = serde_json::to_string(&v8_multi).unwrap();
        assert!(json_multi.contains("lane_id"));
        assert!(json_multi.contains("lane_count"));
        let decoded_multi: ActiveBoundary = serde_json::from_str(&json_multi).unwrap();
        assert_eq!(decoded_multi, v8_multi);

        // Nonzero lane identity without MULTI_LANE flag or on V7 must fail closed.
        assert!(
            ActiveBoundary {
                lane_count: 2,
                ..v8_zero
            }
            .validate()
            .is_err()
        );
        assert!(
            ActiveBoundary {
                wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                lane_id: 2,
                lane_count: 2,
                ..v8_zero
            }
            .validate()
            .is_err()
        );
        assert!(
            ActiveBoundary {
                wal_format: PitrWalFormat::V7,
                lane_count: 2,
                ..v8_zero
            }
            .validate()
            .is_err()
        );

        // Advancing ticket_end must never change lane_id or lane_count.
        let prev_multi = ActiveBoundary {
            wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
            lane_id: 0,
            lane_count: 2,
            ticket_end: 100,
            durable_end: 3 * 4096,
            last_commit_ts: 100,
            ..v8_zero
        };
        let next_same_lane = ActiveBoundary {
            ticket_end: 200,
            durable_end: 4 * 4096,
            last_commit_ts: 200,
            prefix_digest: [7; 32],
            ..prev_multi
        };
        validate_active_boundary_advance(prev_multi, next_same_lane).unwrap();

        let next_lane_id = ActiveBoundary {
            lane_id: 1,
            ..next_same_lane
        };
        assert!(
            validate_active_boundary_advance(prev_multi, next_lane_id)
                .unwrap_err()
                .to_string()
                .contains("changes segment identity")
        );

        let next_lane_count = ActiveBoundary {
            lane_count: 4,
            ..next_same_lane
        };
        assert!(
            validate_active_boundary_advance(prev_multi, next_lane_count)
                .unwrap_err()
                .to_string()
                .contains("changes segment identity")
        );
    }

    fn multi_lane_empty_boundaries(lane_count: u8) -> BTreeMap<u8, ActiveBoundary> {
        (0..lane_count)
            .map(|lane_id| {
                let boundary = ActiveBoundary {
                    timeline_id: [2; 16],
                    archive_epoch_id: [3; 16],
                    segment_id: 1 + u64::from(lane_id),
                    incarnation: [10 + lane_id; 16],
                    wal_format: PitrWalFormat::V8,
                    wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                    lane_id,
                    lane_count,
                    ticket_end: 0,
                    durable_end: 4096,
                    last_commit_ts: 0,
                    prefix_digest: [20 + lane_id; 32],
                };
                (lane_id, boundary)
            })
            .collect()
    }

    #[test]
    fn v11_single_and_multi_lane_round_trip() {
        // Single-lane V8 round-trip.
        let single_boundary = ActiveBoundary {
            wal_format: PitrWalFormat::V8,
            ..empty_active_boundary_for_enabled_segment()
        };
        let mut single_records = enable();
        let single_advance = PitrManifestRecord::ActiveBoundaryAdvanced {
            boundary: single_boundary,
        };
        single_records.push(single_advance.clone());
        let single_state = replay_pitr_records(single_records).unwrap();
        assert_eq!(single_state.wal_lane_count, 1);
        assert_eq!(single_state.lane_boundaries.get(&0), Some(&single_boundary));
        assert_eq!(
            decode_pitr_snapshot(&encode_pitr_snapshot(&single_state).unwrap()).unwrap(),
            single_state
        );
        assert_eq!(
            decode_pitr_record(&encode_pitr_record(&single_advance).unwrap()).unwrap(),
            single_advance
        );

        // Multi-lane round-trip for L = 2 and L = 4.
        for lane_count in [2_u8, 4_u8] {
            let lanes = multi_lane_empty_boundaries(lane_count);
            let enable_multi = PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: lanes.clone(),
            };
            let advanced_lane1 = ActiveBoundary {
                ticket_end: 10,
                durable_end: 4 * 4096,
                last_commit_ts: 42,
                prefix_digest: [99; 32],
                ..lanes[&1]
            };
            let lane_advance = PitrManifestRecord::LaneActiveBoundaryAdvanced {
                boundary: advanced_lane1,
            };
            let state = replay_pitr_records([
                enable()[0].clone(),
                enable_multi.clone(),
                lane_advance.clone(),
            ])
            .unwrap();
            assert_eq!(state.wal_lane_count, lane_count);
            assert_eq!(state.lane_boundaries.len(), usize::from(lane_count));
            assert_eq!(state.active_boundary, Some(lanes[&0]));
            assert_eq!(state.active_segment_id, Some(lanes[&0].segment_id));
            assert_eq!(state.lane_boundaries.get(&1), Some(&advanced_lane1));
            assert_eq!(
                decode_pitr_snapshot(&encode_pitr_snapshot(&state).unwrap()).unwrap(),
                state
            );
            assert_eq!(
                decode_pitr_record(&encode_pitr_record(&enable_multi).unwrap()).unwrap(),
                enable_multi
            );
            assert_eq!(
                decode_pitr_record(&encode_pitr_record(&lane_advance).unwrap()).unwrap(),
                lane_advance
            );
            let snap_record = PitrManifestRecord::Snapshot(Box::new(state.clone()));
            assert_eq!(
                decode_pitr_record(&encode_pitr_record(&snap_record).unwrap()).unwrap(),
                snap_record
            );
        }
    }

    #[test]
    fn v10_envelope_migrates_active_boundary_to_lane_zero_and_rejects_multi_lane() {
        let boundary = ActiveBoundary {
            wal_format: PitrWalFormat::V8,
            ..empty_active_boundary_for_enabled_segment()
        };
        let mut records = enable();
        records.push(PitrManifestRecord::ActiveBoundaryAdvanced { boundary });
        let expected_state = replay_pitr_records(records).unwrap();

        // Simulate a v10 snapshot JSON without wal_lane_count / lane_boundaries.
        let mut v10_snapshot_json = serde_json::to_value(&expected_state).unwrap();
        let obj = v10_snapshot_json.as_object_mut().unwrap();
        obj.remove("wal_lane_count");
        obj.remove("lane_boundaries");
        let v10_payload = serde_json::to_vec(&v10_snapshot_json).unwrap();

        let decoded_snapshot = decode_pitr_snapshot(&snapshot_fixture(
            PRE_V11_PITR_MANIFEST_FORMAT_VERSION,
            &v10_payload,
        ))
        .unwrap();
        assert_eq!(decoded_snapshot, expected_state);
        assert_eq!(decoded_snapshot.wal_lane_count, 1);
        assert_eq!(decoded_snapshot.lane_boundaries.get(&0), Some(&boundary));

        let v10_record_payload =
            serde_json::to_vec(&serde_json::json!({ "Snapshot": v10_snapshot_json })).unwrap();
        let decoded_record = decode_pitr_record(&record_fixture(
            PRE_V11_PITR_MANIFEST_FORMAT_VERSION,
            &v10_record_payload,
        ))
        .unwrap();
        assert_eq!(
            decoded_record,
            PitrManifestRecord::Snapshot(Box::new(expected_state))
        );

        // v10 still enforces wal_format presence.
        let mut missing_format = v10_snapshot_json.clone();
        missing_format["active_boundary"]
            .as_object_mut()
            .unwrap()
            .remove("wal_format");
        let missing_format_payload = serde_json::to_vec(&missing_format).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(
                PRE_V11_PITR_MANIFEST_FORMAT_VERSION,
                &missing_format_payload,
            ))
            .is_err()
        );

        // v10 rejects multi-lane state fields and multi-lane record variants.
        let lanes = multi_lane_empty_boundaries(2);
        let multi_state = replay_pitr_records([
            enable()[0].clone(),
            PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: lanes.clone(),
            },
        ])
        .unwrap();
        let multi_state_payload = serde_json::to_vec(&multi_state).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(
                PRE_V11_PITR_MANIFEST_FORMAT_VERSION,
                &multi_state_payload,
            ))
            .unwrap_err()
            .to_string()
            .contains("cannot contain multi-lane fields")
        );
        let multi_snap_record =
            serde_json::to_vec(&PitrManifestRecord::Snapshot(Box::new(multi_state))).unwrap();
        assert!(
            decode_pitr_record(&record_fixture(
                PRE_V11_PITR_MANIFEST_FORMAT_VERSION,
                &multi_snap_record,
            ))
            .unwrap_err()
            .to_string()
            .contains("cannot contain multi-lane fields")
        );

        let mut zero_lane_snapshot = v10_snapshot_json.clone();
        zero_lane_snapshot["wal_lane_count"] = serde_json::json!(0);
        let zero_lane_payload = serde_json::to_vec(&zero_lane_snapshot).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(
                PRE_V11_PITR_MANIFEST_FORMAT_VERSION,
                &zero_lane_payload,
            ))
            .unwrap_err()
            .to_string()
            .contains("cannot contain multi-lane fields")
        );

        for (key, value) in [
            ("wal_lane_count", serde_json::json!(1)),
            ("lane_boundaries", serde_json::json!({})),
        ] {
            let mut explicit_key_snapshot = v10_snapshot_json.clone();
            explicit_key_snapshot[key] = value;
            let explicit_payload = serde_json::to_vec(&explicit_key_snapshot).unwrap();
            assert!(
                decode_pitr_snapshot(&snapshot_fixture(
                    PRE_V11_PITR_MANIFEST_FORMAT_VERSION,
                    &explicit_payload,
                ))
                .unwrap_err()
                .to_string()
                .contains("cannot contain multi-lane fields")
            );
            let explicit_record_payload = serde_json::to_vec(&serde_json::json!({
                "Snapshot": explicit_key_snapshot
            }))
            .unwrap();
            assert!(
                decode_pitr_record(&record_fixture(
                    PRE_V11_PITR_MANIFEST_FORMAT_VERSION,
                    &explicit_record_payload,
                ))
                .unwrap_err()
                .to_string()
                .contains("cannot contain multi-lane fields")
            );
        }

        for multi_record in [
            PitrManifestRecord::EnableIntentMultiLane {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: config(),
                wal_lane_count: 2,
            },
            PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: lanes.clone(),
            },
            PitrManifestRecord::LaneActiveBoundaryAdvanced {
                boundary: lanes[&0],
            },
        ] {
            let payload = serde_json::to_vec(&multi_record).unwrap();
            assert!(
                decode_pitr_record(&record_fixture(
                    PRE_V11_PITR_MANIFEST_FORMAT_VERSION,
                    &payload,
                ))
                .unwrap_err()
                .to_string()
                .contains("cannot carry multi-lane variants")
            );
        }

        // V11 round-trip for EnableIntentMultiLane -> EnableCompleteMultiLane.
        let intent_multi = PitrManifestRecord::EnableIntentMultiLane {
            repository_id: [1; 16],
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            config: config(),
            wal_lane_count: 2,
        };
        let enabling = replay_pitr_records([intent_multi.clone()]).unwrap();
        assert_eq!(enabling.mode, PitrMode::Enabling);
        assert_eq!(enabling.wal_lane_count, 2);
        let encoded_intent = encode_pitr_record(&intent_multi).unwrap();
        assert_eq!(decode_pitr_record(&encoded_intent).unwrap(), intent_multi);
        let completed = replay_pitr_records([
            intent_multi,
            PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: lanes,
            },
        ])
        .unwrap();
        assert_eq!(completed.mode, PitrMode::Enabled);
        assert_eq!(completed.wal_lane_count, 2);
    }

    #[test]
    fn unknown_future_pitr_manifest_version_fails_closed() {
        let future_version = PITR_MANIFEST_FORMAT_VERSION + 1;
        let state = replay_pitr_records(enable()).unwrap();
        let snapshot_payload = serde_json::to_vec(&state).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(future_version, &snapshot_payload))
                .unwrap_err()
                .to_string()
                .contains("unsupported PITR snapshot version")
        );

        let record = PitrManifestRecord::EnableComplete {
            active_segment_id: 1,
        };
        let record_payload = serde_json::to_vec(&record).unwrap();
        assert!(
            decode_pitr_record(&record_fixture(future_version, &record_payload))
                .unwrap_err()
                .to_string()
                .contains("unsupported PITR manifest record version")
        );
    }

    #[test]
    fn engine_manifest_upgrade_syncs_lane_zero_across_legacy_records() {
        let legacy_no_boundary = replay_pitr_records(enable()).unwrap();
        assert!(legacy_no_boundary.lane_boundaries.is_empty());
        assert_eq!(legacy_no_boundary.active_segment_id, Some(1));
        assert_eq!(legacy_no_boundary.lane_active_segment_id(0), Some(1));
        assert_eq!(legacy_no_boundary.lane_active_segment_id(1), None);
        assert_eq!(legacy_no_boundary.active_lane_segment_ids(), vec![(0, 1)]);

        let initial = empty_active_boundary_for_enabled_segment();
        let mut records = enable();
        records.push(PitrManifestRecord::ActiveBoundaryAdvanced { boundary: initial });
        let current = replay_pitr_records(records).unwrap();

        let mut legacy_json = serde_json::to_value(&current).unwrap();
        legacy_json
            .as_object_mut()
            .unwrap()
            .remove("wal_lane_count");
        legacy_json
            .as_object_mut()
            .unwrap()
            .remove("lane_boundaries");
        let mut legacy_state: PitrState = serde_json::from_value(legacy_json).unwrap();
        assert!(legacy_state.lane_boundaries.is_empty());
        legacy_state.normalize_legacy_lane_boundaries();
        assert_eq!(legacy_state.wal_lane_count, 1);
        assert_eq!(legacy_state.lane_boundaries.get(&0), Some(&initial));

        let durable = ActiveBoundary {
            ticket_end: 1,
            durable_end: 3 * 4096,
            last_commit_ts: 7,
            prefix_digest: [9; 32],
            ..initial
        };
        let advanced = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(legacy_state)),
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: durable },
        ])
        .unwrap();
        assert_eq!(advanced.active_boundary, Some(durable));
        assert_eq!(advanced.lane_boundaries.get(&0), Some(&durable));

        let immutable = ImmutableBoundary {
            active: durable,
            sealed_end: durable.durable_end + 4096,
            terminal_frontier_digest: [11; 32],
            wal_digest: [12; 32],
        };
        let successor = empty_successor_active_boundary(2);
        let commit = PersistedCommitAnchor {
            segment_id: 1,
            commit_ts: 7,
            recorded_at: PersistedRecordedAt { secs: 1, nanos: 0 },
            entry_digest: [13; 32],
        };
        let sealed = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(advanced)),
            PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: immutable.sealed_end,
                immutable_boundary: Some(immutable),
            },
            PitrManifestRecord::SegmentSealed {
                segment_id: 1,
                segment_anchor: PersistedChainAnchor::Segment {
                    segment_id: 1,
                    wal_digest: immutable.wal_digest,
                    seal_digest: [14; 32],
                },
                last_recorded_at: Some(commit.recorded_at),
                last_commit_anchor: Some(commit),
                successor_active_boundary: Some(successor),
            },
        ])
        .unwrap();
        assert_eq!(sealed.active_boundary, Some(successor));
        assert_eq!(sealed.lane_boundaries.get(&0), Some(&successor));
    }

    #[test]
    fn multi_lane_enable_advance_and_negative_validation() {
        let lanes = multi_lane_empty_boundaries(2);
        let enable_multi = PitrManifestRecord::EnableCompleteMultiLane {
            lane_boundaries: lanes.clone(),
        };

        // Idempotent retry on EnableCompleteMultiLane succeeds; conflicting retry fails.
        let enabled = replay_pitr_records([
            enable()[0].clone(),
            enable_multi.clone(),
            enable_multi.clone(),
        ])
        .unwrap();
        assert_eq!(enabled.wal_lane_count, 2);
        assert_eq!(enabled.lane_boundaries, lanes);

        let mut conflicting_lanes = lanes.clone();
        conflicting_lanes.get_mut(&1).unwrap().segment_id = 99;
        assert!(
            replay_pitr_records([
                enable()[0].clone(),
                enable_multi.clone(),
                PitrManifestRecord::EnableCompleteMultiLane {
                    lane_boundaries: conflicting_lanes,
                },
            ])
            .is_err()
        );

        // Advance lane 0 and lane 1 independently.
        let lane0_next = ActiveBoundary {
            ticket_end: 5,
            durable_end: 3 * 4096,
            last_commit_ts: 11,
            prefix_digest: [30; 32],
            ..lanes[&0]
        };
        let lane1_next = ActiveBoundary {
            ticket_end: 8,
            durable_end: 4 * 4096,
            last_commit_ts: 15,
            prefix_digest: [31; 32],
            ..lanes[&1]
        };
        let advanced = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(enabled.clone())),
            PitrManifestRecord::LaneActiveBoundaryAdvanced {
                boundary: lane0_next,
            },
            PitrManifestRecord::LaneActiveBoundaryAdvanced {
                boundary: lane1_next,
            },
        ])
        .unwrap();
        assert_eq!(advanced.active_boundary, Some(lane0_next));
        assert_eq!(advanced.lane_boundaries.get(&0), Some(&lane0_next));
        assert_eq!(advanced.lane_boundaries.get(&1), Some(&lane1_next));

        // Reject single-lane ActiveBoundaryAdvanced on multi-lane state.
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(enabled.clone())),
                PitrManifestRecord::ActiveBoundaryAdvanced {
                    boundary: lane0_next,
                },
            ])
            .unwrap_err()
            .to_string()
            .contains("cannot update a multi-lane PITR state")
        );

        // Reject LaneActiveBoundaryAdvanced on single-lane state.
        assert!(
            replay_pitr_records([
                enable()[0].clone(),
                enable()[1].clone(),
                PitrManifestRecord::LaneActiveBoundaryAdvanced {
                    boundary: lane0_next,
                },
            ])
            .unwrap_err()
            .to_string()
            .contains("requires a multi-lane PITR state")
        );

        // Reject cross-lane identity change on advance.
        let wrong_lane_identity = ActiveBoundary {
            segment_id: lanes[&1].segment_id,
            ..lane0_next
        };
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(enabled.clone())),
                PitrManifestRecord::LaneActiveBoundaryAdvanced {
                    boundary: wrong_lane_identity,
                },
            ])
            .unwrap_err()
            .to_string()
            .contains("changes segment identity")
        );

        // Reject missing lane in lane_boundaries.
        let mut missing_lane = enabled.clone();
        missing_lane.lane_boundaries.remove(&1);
        assert!(missing_lane.validate().is_err());

        // Reject duplicate segment_id across lanes.
        let mut duplicate_segment = enabled.clone();
        duplicate_segment
            .lane_boundaries
            .get_mut(&1)
            .unwrap()
            .segment_id = duplicate_segment.lane_boundaries[&0].segment_id;
        assert!(
            duplicate_segment
                .validate()
                .unwrap_err()
                .to_string()
                .contains("reuse segment ID")
        );

        // Reject mismatched lane_count.
        let mut mismatched_count = enabled.clone();
        mismatched_count
            .lane_boundaries
            .get_mut(&1)
            .unwrap()
            .lane_count = 3;
        assert!(mismatched_count.validate().is_err());

        // Reject single-lane state carrying MULTI_LANE flag.
        let single_multi_flag = ActiveBoundary {
            wal_format: PitrWalFormat::V8,
            wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
            lane_id: 0,
            lane_count: 2,
            ..empty_active_boundary_for_enabled_segment()
        };
        assert!(
            replay_pitr_records([
                enable()[0].clone(),
                enable()[1].clone(),
                PitrManifestRecord::ActiveBoundaryAdvanced {
                    boundary: single_multi_flag,
                },
            ])
            .unwrap_err()
            .to_string()
            .contains("cannot carry MULTI_LANE flag")
        );

        // Reject DisableClean when a non-zero lane has unsealed commits.
        let lane1_only_dirty = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(enabled.clone())),
            PitrManifestRecord::LaneActiveBoundaryAdvanced {
                boundary: lane1_next,
            },
        ])
        .unwrap();
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(lane1_only_dirty)),
                PitrManifestRecord::DisableClean,
            ])
            .unwrap_err()
            .to_string()
            .contains("unsealed Active WAL commit boundary")
        );

        // Reject single-lane EnableComplete replayed onto an enabled multi-lane state.
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(enabled.clone())),
                PitrManifestRecord::EnableComplete {
                    active_segment_id: lanes[&0].segment_id,
                },
            ])
            .unwrap_err()
            .to_string()
            .contains("enable completion conflicts with enabled PITR state")
        );

        // Reject single-lane sealing record on multi-lane state.
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(enabled)),
                PitrManifestRecord::SealStarted {
                    segment_id: lanes[&0].segment_id,
                    successor_segment_id: 10,
                    logical_length: 8192,
                    immutable_boundary: None,
                },
            ])
            .unwrap_err()
            .to_string()
            .contains("unsupported for multi-lane PITR state")
        );

        // Allow multi-lane active boundaries whose commit_ts lags a global sealed anchor
        // (e.g., sibling lane sealed commit_ts = 100 while lanes 0/1 sit at 95).
        let mut lagging_multi = advanced;
        let lagging_lane0 = ActiveBoundary {
            last_commit_ts: 95,
            ..lagging_multi.lane_boundaries[&0]
        };
        let lagging_lane1 = ActiveBoundary {
            last_commit_ts: 95,
            ..lagging_multi.lane_boundaries[&1]
        };
        lagging_multi.active_boundary = Some(lagging_lane0);
        lagging_multi.lane_boundaries.insert(0, lagging_lane0);
        lagging_multi.lane_boundaries.insert(1, lagging_lane1);
        let recorded_at = PersistedRecordedAt { secs: 1, nanos: 0 };
        lagging_multi.last_recorded_at = Some(recorded_at);
        lagging_multi.last_commit_anchor = Some(PersistedCommitAnchor {
            segment_id: 0,
            commit_ts: 100,
            recorded_at,
            entry_digest: [44; 32],
        });
        lagging_multi.validate().unwrap();
    }

    fn v8_multi_lane_successor_boundary(
        lane_id: u8,
        lane_count: u8,
        segment_id: u64,
        predecessor: PersistedChainAnchor,
        seed: u8,
    ) -> ActiveBoundary {
        let PersistedChainAnchor::Segment {
            segment_id: pred_seg_id,
            wal_digest,
            seal_digest,
        } = predecessor
        else {
            panic!("expected segment predecessor anchor");
        };
        let incarnation = [seed.wrapping_add(lane_id); 16];
        let flags = crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE;
        let header = crate::wal::v8::codec::WalV8Header {
            timeline_id: crate::pitr::TimelineId([2; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([3; 16]),
            segment_id: crate::pitr::SegmentId(segment_id),
            predecessor: crate::pitr::ChainAnchor::Segment(crate::pitr::SegmentAnchor {
                segment_id: crate::pitr::SegmentId(pred_seg_id),
                wal_digest,
                seal_digest,
            }),
            incarnation,
            flags,
            lane_id,
            lane_count,
        };
        ActiveBoundary {
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            segment_id,
            incarnation,
            wal_format: PitrWalFormat::V8,
            wal_header_flags: flags,
            lane_id,
            lane_count,
            ticket_end: 0,
            durable_end: 4096,
            last_commit_ts: 0,
            prefix_digest: header.initial_prefix_digest().unwrap(),
        }
    }

    type MultiLaneRotationFixture = (
        Vec<PitrManifestRecord>,
        BTreeMap<u8, PersistedChainAnchor>,
        Option<(u64, u64)>,
    );

    fn build_multi_lane_rotation(
        state: &PitrState,
        advance_specs: &[(u8, u64, u64)], /* (lane_id, ticket_end, last_commit_ts); ticket_end=0
                                           * means empty */
        rotation_seed: u8,
        recorded_at_secs: i64,
    ) -> MultiLaneRotationFixture {
        let lane_count = state.wal_lane_count;
        let mut records = Vec::new();
        let mut active_map = state.lane_boundaries.clone();

        for &(lane_id, ticket_end, last_commit_ts) in advance_specs {
            if ticket_end == 0 {
                continue;
            }
            let next_boundary = ActiveBoundary {
                ticket_end,
                durable_end: (2 + ticket_end) * 4096,
                last_commit_ts,
                prefix_digest: [rotation_seed.wrapping_add(lane_id); 32],
                ..active_map[&lane_id]
            };
            active_map.insert(lane_id, next_boundary);
            records.push(PitrManifestRecord::LaneActiveBoundaryAdvanced {
                boundary: next_boundary,
            });
        }

        let mut start_entries = BTreeMap::new();
        let mut sealed_entries = BTreeMap::new();
        let mut anchors = BTreeMap::new();
        let mut max_commit: Option<(u64, u64)> = None;

        for lane_id in 0..lane_count {
            let active = active_map[&lane_id];
            let successor_segment_id = state.next_segment_id + u64::from(lane_id);
            let wal_digest = [rotation_seed.wrapping_add(40).wrapping_add(lane_id); 32];
            let seal_digest = [rotation_seed.wrapping_add(80).wrapping_add(lane_id); 32];
            let immutable = ImmutableBoundary {
                active,
                sealed_end: active.durable_end + 4096,
                terminal_frontier_digest: [rotation_seed.wrapping_add(120).wrapping_add(lane_id);
                    32],
                wal_digest,
            };
            let segment_anchor = PersistedChainAnchor::Segment {
                segment_id: active.segment_id,
                wal_digest,
                seal_digest,
            };
            let successor = v8_multi_lane_successor_boundary(
                lane_id,
                lane_count,
                successor_segment_id,
                segment_anchor,
                rotation_seed.wrapping_add(160),
            );
            start_entries.insert(
                lane_id,
                MultiLaneSealStartEntry {
                    segment_id: active.segment_id,
                    successor_segment_id,
                    immutable_boundary: immutable,
                },
            );
            sealed_entries.insert(
                lane_id,
                MultiLaneSegmentSealedEntry {
                    segment_id: active.segment_id,
                    segment_anchor,
                    successor_active_boundary: successor,
                },
            );
            anchors.insert(lane_id, segment_anchor);
            if active.ticket_end != 0
                && max_commit.is_none_or(|(_, max_ts)| active.last_commit_ts > max_ts)
            {
                max_commit = Some((active.segment_id, active.last_commit_ts));
            }
        }

        let (last_recorded_at, last_commit_anchor) = match max_commit {
            Some((segment_id, commit_ts)) => {
                let recorded_at = PersistedRecordedAt {
                    secs: recorded_at_secs,
                    nanos: 0,
                };
                (
                    Some(recorded_at),
                    Some(PersistedCommitAnchor {
                        segment_id,
                        commit_ts,
                        recorded_at,
                        entry_digest: [rotation_seed.wrapping_add(200); 32],
                    }),
                )
            }
            None => (None, None),
        };

        records.push(PitrManifestRecord::MultiLaneSealStarted {
            lanes: start_entries,
        });
        records.push(PitrManifestRecord::MultiLaneSegmentSealed {
            lanes: sealed_entries,
            last_recorded_at,
            last_commit_anchor,
        });

        (records, anchors, max_commit)
    }

    #[test]
    fn multi_lane_coordinated_rotations_lifecycle_and_round_trips() {
        for lane_count in [2_u8, 4_u8] {
            let lanes = multi_lane_empty_boundaries(lane_count);
            let enabled = replay_pitr_records([
                PitrManifestRecord::EnableIntentMultiLane {
                    repository_id: [1; 16],
                    timeline_id: [2; 16],
                    archive_epoch_id: [3; 16],
                    config: config(),
                    wal_lane_count: lane_count,
                },
                PitrManifestRecord::EnableCompleteMultiLane {
                    lane_boundaries: lanes.clone(),
                },
            ])
            .unwrap();
            let genesis = enabled.epoch_genesis_anchor.unwrap();
            assert_eq!(
                enabled.lane_predecessor_anchors.len(),
                usize::from(lane_count)
            );
            for lane_id in 0..lane_count {
                assert_eq!(enabled.lane_predecessor_anchor(lane_id), Some(genesis));
                assert_eq!(
                    enabled.lane_active_segment_id(lane_id),
                    Some(1 + u64::from(lane_id))
                );
            }
            assert_eq!(
                enabled.active_lane_segment_ids(),
                (0..lane_count)
                    .map(|l| (l, 1 + u64::from(l)))
                    .collect::<Vec<_>>()
            );

            // Rotation 1: lane 0 intentionally carries the highest commit_ts so
            // last_commit_anchor.segment_id < sibling lane segment_id.
            let rot1_specs: Vec<(u8, u64, u64)> = (0..lane_count)
                .map(|l| {
                    let ts = if l == 0 { 100 } else { 50 - u64::from(l) };
                    (l, 2 + u64::from(l), ts)
                })
                .collect();
            let (rot1_recs, rot1_anchors, rot1_max) =
                build_multi_lane_rotation(&enabled, &rot1_specs, 10, 1);
            assert_eq!(rot1_max, Some((1, 100)));
            let seal_start_rec = rot1_recs[rot1_recs.len() - 2].clone();
            let seg_sealed_rec = rot1_recs[rot1_recs.len() - 1].clone();
            assert_eq!(
                decode_pitr_record(&encode_pitr_record(&seal_start_rec).unwrap()).unwrap(),
                seal_start_rec
            );
            assert_eq!(
                decode_pitr_record(&encode_pitr_record(&seg_sealed_rec).unwrap()).unwrap(),
                seg_sealed_rec
            );

            // Verify Sealing state snapshot round-trip.
            let mut sealing_chain = vec![PitrManifestRecord::Snapshot(Box::new(enabled.clone()))];
            sealing_chain.extend_from_slice(&rot1_recs[..rot1_recs.len() - 1]);
            let sealing_state = replay_pitr_records(sealing_chain).unwrap();
            assert_eq!(sealing_state.obligations.len(), usize::from(lane_count));
            assert!(
                sealing_state
                    .obligations
                    .values()
                    .all(|o| o.state == ObligationState::Sealing)
            );
            assert_eq!(
                decode_pitr_snapshot(&encode_pitr_snapshot(&sealing_state).unwrap()).unwrap(),
                sealing_state
            );

            // Complete Rotation 1 -> Sealed state snapshot round-trip.
            let rot1_state = replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(sealing_state)),
                seg_sealed_rec,
            ])
            .unwrap();
            assert_eq!(rot1_state.lane_predecessor_anchors, rot1_anchors);
            assert_eq!(rot1_state.predecessor_anchor, Some(rot1_anchors[&0]));
            assert_eq!(rot1_state.last_commit_anchor.unwrap().segment_id, 1);
            assert_eq!(rot1_state.last_commit_anchor.unwrap().commit_ts, 100);
            assert_eq!(
                decode_pitr_snapshot(&encode_pitr_snapshot(&rot1_state).unwrap()).unwrap(),
                rot1_state
            );

            // Exercise ArchivePublicationUnknown / Resolved on lane 1's segment.
            let lane1_seg = 2_u64;
            let uncertain = replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(rot1_state.clone())),
                PitrManifestRecord::ArchivePublicationUnknown {
                    segment_id: lane1_seg,
                },
            ])
            .unwrap();
            assert_eq!(uncertain.mode, PitrMode::PublicationUncertain);
            let archived_state = replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(uncertain)),
                PitrManifestRecord::ArchivePublicationResolved {
                    segment_id: lane1_seg,
                    durable: true,
                },
            ])
            .unwrap();
            assert_eq!(
                archived_state.obligations[&lane1_seg].state,
                ObligationState::Archived
            );
            assert_eq!(
                decode_pitr_snapshot(&encode_pitr_snapshot(&archived_state).unwrap()).unwrap(),
                archived_state
            );

            // Rotation 2: mixed empty (lane 0) and non-empty (remaining lanes).
            let rot2_specs: Vec<(u8, u64, u64)> = (0..lane_count)
                .map(|l| {
                    if l == 0 {
                        (l, 0, 0)
                    } else {
                        (l, 1, 150 + u64::from(l))
                    }
                })
                .collect();
            let (rot2_recs, rot2_anchors, rot2_max) =
                build_multi_lane_rotation(&archived_state, &rot2_specs, 30, 2);
            assert_eq!(rot2_max.unwrap().1, 150 + u64::from(lane_count - 1));
            let mut rot2_chain = vec![PitrManifestRecord::Snapshot(Box::new(archived_state))];
            rot2_chain.extend(rot2_recs);
            let rot2_state = replay_pitr_records(rot2_chain).unwrap();
            assert_eq!(rot2_state.lane_predecessor_anchors, rot2_anchors);
            assert_eq!(rot2_state.obligations.len(), usize::from(lane_count) * 2);

            // Rotation 3: all lanes empty.
            let rot3_specs: Vec<(u8, u64, u64)> = (0..lane_count).map(|l| (l, 0, 0)).collect();
            let (rot3_recs, rot3_anchors, rot3_max) =
                build_multi_lane_rotation(&rot2_state, &rot3_specs, 60, 3);
            assert_eq!(rot3_max, None);
            let mut rot3_chain = vec![PitrManifestRecord::Snapshot(Box::new(rot2_state))];
            rot3_chain.extend(rot3_recs);
            let rot3_state = replay_pitr_records(rot3_chain).unwrap();
            assert_eq!(rot3_state.lane_predecessor_anchors, rot3_anchors);

            // Archive -> Reclaimable -> Reclaimed for every remaining obligation.
            let seg_ids: Vec<u64> = rot3_state.obligations.keys().copied().collect();
            let mut lifecycle = vec![PitrManifestRecord::Snapshot(Box::new(rot3_state.clone()))];
            for &seg_id in &seg_ids {
                if rot3_state.obligations[&seg_id].state == ObligationState::Sealed {
                    lifecycle.push(PitrManifestRecord::SegmentArchived { segment_id: seg_id });
                }
                lifecycle.push(PitrManifestRecord::SegmentReclaimable { segment_id: seg_id });
            }
            let reclaimable_state = replay_pitr_records(lifecycle).unwrap();
            assert_eq!(
                decode_pitr_snapshot(&encode_pitr_snapshot(&reclaimable_state).unwrap()).unwrap(),
                reclaimable_state
            );

            let mut reclaim_recs = vec![PitrManifestRecord::Snapshot(Box::new(reclaimable_state))];
            for &seg_id in &seg_ids {
                reclaim_recs.push(PitrManifestRecord::SegmentReclaimed { segment_id: seg_id });
            }
            reclaim_recs.push(PitrManifestRecord::DisableClean);
            let disabled = replay_pitr_records(reclaim_recs).unwrap();
            assert_eq!(disabled.mode, PitrMode::Disabled);
            assert_eq!(disabled.wal_lane_count, 1);
            assert!(disabled.lane_boundaries.is_empty());
            assert!(disabled.lane_predecessor_anchors.is_empty());
            assert!(disabled.obligations.is_empty());
        }
    }

    #[test]
    fn multi_lane_coverage_gap_abandons_sealing_and_reconciles() {
        let lanes = multi_lane_empty_boundaries(2);
        let enabled = replay_pitr_records([
            PitrManifestRecord::EnableIntentMultiLane {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: config(),
                wal_lane_count: 2,
            },
            PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: lanes,
            },
        ])
        .unwrap();
        let (rot1_recs, _, _) =
            build_multi_lane_rotation(&enabled, &[(0, 2, 10), (1, 2, 12)], 15, 1);
        let mut sealing_chain = vec![PitrManifestRecord::Snapshot(Box::new(enabled))];
        sealing_chain.extend_from_slice(&rot1_recs[..rot1_recs.len() - 1]);
        let sealing_state = replay_pitr_records(sealing_chain).unwrap();

        let gap = PersistedRecoveryGap {
            repository_id: [1; 16],
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            after: sealing_state.predecessor_anchor.unwrap(),
            last_archived_commit_ts: None,
            first_uncovered_commit_ts: Some(10),
            reason: CoverageBreakReason::ArchiveFailure,
        };
        let reconciling = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(sealing_state)),
            PitrManifestRecord::CoverageGap(gap),
        ])
        .unwrap();
        assert_eq!(reconciling.mode, PitrMode::ReconciliationRequired);
        assert!(
            reconciling
                .obligations
                .values()
                .all(|o| o.state == ObligationState::Abandoned)
        );
        assert_eq!(
            decode_pitr_snapshot(&encode_pitr_snapshot(&reconciling).unwrap()).unwrap(),
            reconciling
        );
        let seg_ids: Vec<u64> = reconciling.obligations.keys().copied().collect();
        let mut done_chain = vec![PitrManifestRecord::Snapshot(Box::new(reconciling))];
        for seg_id in seg_ids {
            done_chain.push(PitrManifestRecord::SegmentAbandoned { segment_id: seg_id });
        }
        done_chain.push(PitrManifestRecord::ReconciliationComplete);
        let done = replay_pitr_records(done_chain).unwrap();
        assert_eq!(done.mode, PitrMode::Disabled);
        assert_eq!(done.wal_lane_count, 1);
        assert!(done.lane_predecessor_anchors.is_empty());
    }

    #[test]
    fn m1_multi_lane_snapshot_normalizes_genesis_and_rejects_segment_without_lane_anchors() {
        let lanes = multi_lane_empty_boundaries(2);
        let enabled = replay_pitr_records([
            PitrManifestRecord::EnableIntentMultiLane {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: config(),
                wal_lane_count: 2,
            },
            PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: lanes,
            },
        ])
        .unwrap();

        // Strip lane_predecessor_anchors to simulate a pre-M2 M1 snapshot at Genesis.
        let mut m1_json = serde_json::to_value(&enabled).unwrap();
        m1_json
            .as_object_mut()
            .unwrap()
            .remove("lane_predecessor_anchors");
        let m1_payload = serde_json::to_vec(&m1_json).unwrap();
        let decoded =
            decode_pitr_snapshot(&snapshot_fixture(PITR_MANIFEST_FORMAT_VERSION, &m1_payload))
                .unwrap();
        assert_eq!(decoded, enabled);
        assert_eq!(decoded.lane_predecessor_anchors.len(), 2);

        // If predecessor_anchor is already a Segment anchor, stripping lane_predecessor_anchors
        // must fail closed rather than guessing sibling lanes' anchors.
        let mut tampered_json = m1_json;
        tampered_json["predecessor_anchor"] = serde_json::to_value(PersistedChainAnchor::Segment {
            segment_id: 0,
            wal_digest: [7; 32],
            seal_digest: [8; 32],
        })
        .unwrap();
        let tampered_payload = serde_json::to_vec(&tampered_json).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(
                PITR_MANIFEST_FORMAT_VERSION,
                &tampered_payload,
            ))
            .is_err()
        );
    }

    #[test]
    fn v10_rejects_lane_predecessor_anchors_and_multi_lane_seal_records() {
        let lanes = multi_lane_empty_boundaries(2);
        let enabled = replay_pitr_records([
            PitrManifestRecord::EnableIntentMultiLane {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: config(),
                wal_lane_count: 2,
            },
            PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: lanes,
            },
        ])
        .unwrap();
        let (rot1_recs, _, _) =
            build_multi_lane_rotation(&enabled, &[(0, 1, 10), (1, 1, 12)], 20, 1);

        // v10 rejects explicit lane_predecessor_anchors field in snapshot.
        let single_state = replay_pitr_records(enable()).unwrap();
        let mut v10_json = serde_json::to_value(&single_state).unwrap();
        let obj = v10_json.as_object_mut().unwrap();
        obj.remove("wal_lane_count");
        obj.remove("lane_boundaries");
        obj.insert(
            "lane_predecessor_anchors".to_string(),
            serde_json::json!({}),
        );
        let v10_payload = serde_json::to_vec(&v10_json).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(
                PRE_V11_PITR_MANIFEST_FORMAT_VERSION,
                &v10_payload,
            ))
            .unwrap_err()
            .to_string()
            .contains("cannot contain multi-lane fields")
        );

        // v10 rejects MultiLaneSealStarted and MultiLaneSegmentSealed variants.
        for record in [
            rot1_recs[rot1_recs.len() - 2].clone(),
            rot1_recs[rot1_recs.len() - 1].clone(),
        ] {
            let payload = serde_json::to_vec(&record).unwrap();
            assert!(
                decode_pitr_record(&record_fixture(
                    PRE_V11_PITR_MANIFEST_FORMAT_VERSION,
                    &payload,
                ))
                .unwrap_err()
                .to_string()
                .contains("cannot carry multi-lane variants")
            );
        }
    }

    #[test]
    fn multi_lane_seal_negative_validation() {
        let lanes = multi_lane_empty_boundaries(2);
        let enabled = replay_pitr_records([
            PitrManifestRecord::EnableIntentMultiLane {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: config(),
                wal_lane_count: 2,
            },
            PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: lanes,
            },
        ])
        .unwrap();
        let (rot1_recs, _, _) =
            build_multi_lane_rotation(&enabled, &[(0, 2, 20), (1, 2, 25)], 25, 1);
        let advance0 = rot1_recs[0].clone();
        let advance1 = rot1_recs[1].clone();
        let seal_start = rot1_recs[2].clone();
        let seg_sealed = rot1_recs[3].clone();

        // Single-lane state rejects MultiLaneSealStarted and MultiLaneSegmentSealed.
        let single = replay_pitr_records(enable()).unwrap();
        for rec in [seal_start.clone(), seg_sealed.clone()] {
            assert!(
                replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(single.clone())), rec])
                    .unwrap_err()
                    .to_string()
                    .contains("requires a multi-lane PITR state")
            );
        }

        // Missing lane rejected.
        let PitrManifestRecord::MultiLaneSealStarted {
            lanes: mut start_map,
        } = seal_start.clone()
        else {
            unreachable!();
        };
        start_map.remove(&1);
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(enabled.clone())),
                advance0.clone(),
                advance1.clone(),
                PitrManifestRecord::MultiLaneSealStarted { lanes: start_map },
            ])
            .unwrap_err()
            .to_string()
            .contains("lane count does not match")
        );

        // Extra lane rejected.
        let PitrManifestRecord::MultiLaneSealStarted {
            lanes: mut extra_map,
        } = seal_start.clone()
        else {
            unreachable!();
        };
        extra_map.insert(2, extra_map[&0]);
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(enabled.clone())),
                advance0.clone(),
                advance1.clone(),
                PitrManifestRecord::MultiLaneSealStarted { lanes: extra_map },
            ])
            .is_err()
        );

        // Duplicate successor_segment_id rejected.
        let PitrManifestRecord::MultiLaneSealStarted { lanes: mut dup_map } = seal_start.clone()
        else {
            unreachable!();
        };
        let dup_id = dup_map[&0].successor_segment_id;
        dup_map.get_mut(&1).unwrap().successor_segment_id = dup_id;
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(enabled.clone())),
                advance0.clone(),
                advance1.clone(),
                PitrManifestRecord::MultiLaneSealStarted { lanes: dup_map },
            ])
            .unwrap_err()
            .to_string()
            .contains("duplicate multi-lane successor")
        );

        // Non-monotonic successor_segment_id rejected.
        let PitrManifestRecord::MultiLaneSealStarted {
            lanes: mut nonmono_map,
        } = seal_start.clone()
        else {
            unreachable!();
        };
        nonmono_map.get_mut(&0).unwrap().successor_segment_id = enabled.next_segment_id - 1;
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(enabled.clone())),
                advance0.clone(),
                advance1.clone(),
                PitrManifestRecord::MultiLaneSealStarted { lanes: nonmono_map },
            ])
            .unwrap_err()
            .to_string()
            .contains("not monotonic")
        );

        // LaneActiveBoundaryAdvanced rejected after MultiLaneSealStarted.
        let PitrManifestRecord::LaneActiveBoundaryAdvanced { boundary: b0 } = advance0.clone()
        else {
            unreachable!();
        };
        let later_b0 = ActiveBoundary {
            ticket_end: b0.ticket_end + 1,
            durable_end: b0.durable_end + 4096,
            last_commit_ts: b0.last_commit_ts + 1,
            prefix_digest: [99; 32],
            ..b0
        };
        let sealing_state = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(enabled.clone())),
            advance0.clone(),
            advance1.clone(),
            seal_start.clone(),
        ])
        .unwrap();
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(sealing_state.clone())),
                PitrManifestRecord::LaneActiveBoundaryAdvanced { boundary: later_b0 },
            ])
            .unwrap_err()
            .to_string()
            .contains("after sealing started")
        );

        // Cross-lane predecessor binding in successor prefix_digest rejected.
        let PitrManifestRecord::MultiLaneSegmentSealed {
            lanes: mut bad_pred_map,
            last_recorded_at,
            last_commit_anchor,
        } = seg_sealed.clone()
        else {
            unreachable!();
        };
        let lane0_anchor = bad_pred_map[&0].segment_anchor;
        let lane1_succ_id = bad_pred_map[&1].successor_active_boundary.segment_id;
        bad_pred_map.get_mut(&1).unwrap().successor_active_boundary =
            v8_multi_lane_successor_boundary(1, 2, lane1_succ_id, lane0_anchor, 185);
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(sealing_state.clone())),
                PitrManifestRecord::MultiLaneSegmentSealed {
                    lanes: bad_pred_map,
                    last_recorded_at,
                    last_commit_anchor,
                },
            ])
            .unwrap_err()
            .to_string()
            .contains("does not bind its sealed predecessor")
        );

        // Wrong last_commit_anchor (pointing to lower-ts sibling lane 0) rejected.
        let PitrManifestRecord::MultiLaneSegmentSealed {
            lanes: sealed_map,
            last_recorded_at,
            last_commit_anchor,
        } = seg_sealed
        else {
            unreachable!();
        };
        let wrong_anchor = PersistedCommitAnchor {
            segment_id: 1,
            commit_ts: 20,
            ..last_commit_anchor.unwrap()
        };
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(sealing_state)),
                PitrManifestRecord::MultiLaneSegmentSealed {
                    lanes: sealed_map,
                    last_recorded_at,
                    last_commit_anchor: Some(wrong_anchor),
                },
            ])
            .unwrap_err()
            .to_string()
            .contains("highest non-empty lane")
        );

        // Duplicate last_commit_ts across sibling lanes rejected.
        let (dup_ts_recs, _, _) =
            build_multi_lane_rotation(&enabled, &[(0, 1, 30), (1, 1, 30)], 40, 2);
        assert!(
            replay_pitr_records(
                std::iter::once(PitrManifestRecord::Snapshot(Box::new(enabled.clone())))
                    .chain(dup_ts_recs)
            )
            .unwrap_err()
            .to_string()
            .contains("duplicate last_commit_ts")
        );

        // Non-empty metadata on empty rotation rejected.
        let (empty_recs, _, _) =
            build_multi_lane_rotation(&enabled, &[(0, 0, 0), (1, 0, 0)], 50, 1);
        let PitrManifestRecord::MultiLaneSegmentSealed {
            lanes: empty_sealed_map,
            ..
        } = empty_recs[1].clone()
        else {
            unreachable!();
        };
        let recorded_at = PersistedRecordedAt { secs: 1, nanos: 0 };
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(enabled.clone())),
                empty_recs[0].clone(),
                PitrManifestRecord::MultiLaneSegmentSealed {
                    lanes: empty_sealed_map,
                    last_recorded_at: Some(recorded_at),
                    last_commit_anchor: Some(PersistedCommitAnchor {
                        segment_id: 1,
                        commit_ts: 1,
                        recorded_at,
                        entry_digest: [1; 32],
                    }),
                },
            ])
            .unwrap_err()
            .to_string()
            .contains("empty multi-lane rotation cannot carry sealed commit metadata")
        );

        // Tampered snapshot: partial Sealing set rejected.
        let (valid_rot1, _, _) =
            build_multi_lane_rotation(&enabled, &[(0, 2, 10), (1, 2, 12)], 70, 1);
        let mut partial_sealing = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(enabled.clone())),
            valid_rot1[0].clone(),
            valid_rot1[1].clone(),
            valid_rot1[2].clone(),
        ])
        .unwrap();
        partial_sealing.obligations.remove(&2);
        assert!(
            partial_sealing
                .validate()
                .unwrap_err()
                .to_string()
                .contains("incomplete coordinated sealing set")
        );

        // Tampered snapshot: cross-lane successor obligation rejected.
        let rot1_done = replay_pitr_records(
            std::iter::once(PitrManifestRecord::Snapshot(Box::new(enabled))).chain(valid_rot1),
        )
        .unwrap();
        let (valid_rot2, _, _) =
            build_multi_lane_rotation(&rot1_done, &[(0, 1, 20), (1, 1, 22)], 90, 2);
        let mut cross_lane = replay_pitr_records(
            std::iter::once(PitrManifestRecord::Snapshot(Box::new(rot1_done.clone())))
                .chain(valid_rot2),
        )
        .unwrap();
        cross_lane
            .obligations
            .get_mut(&1)
            .unwrap()
            .successor_segment_id = 4;
        assert!(cross_lane.validate().is_err());

        // Tampered snapshot: per-lane commit_ts regression across rotations rejected.
        let mut regressed = cross_lane;
        regressed
            .obligations
            .get_mut(&1)
            .unwrap()
            .successor_segment_id = 3;
        let seg3_imm = regressed.obligations.get_mut(&3).unwrap();
        let mut imm = seg3_imm.immutable_boundary.unwrap();
        imm.active.last_commit_ts = 5; // below lane 0's previous segment 1 (last_commit_ts = 10)
        seg3_imm.immutable_boundary = Some(imm);
        assert!(
            regressed
                .validate()
                .unwrap_err()
                .to_string()
                .contains("not strictly increasing per lane")
        );
    }

    fn enable_multi_lane_state(lane_count: u8) -> PitrState {
        let lanes = multi_lane_empty_boundaries(lane_count);
        replay_pitr_records([
            PitrManifestRecord::EnableIntentMultiLane {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: config(),
                wal_lane_count: lane_count,
            },
            PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: lanes,
            },
        ])
        .unwrap()
    }

    #[test]
    fn snapshot_validates_v8_empty_successor_predecessor_binding() {
        use crate::pitr::{ArchiveEpochId, ChainAnchor, SegmentAnchor, SegmentId, TimelineId};
        use crate::wal::v8::codec::WalV8Header;

        // Multi-lane snapshot: tamper lane 1's seal_digest while keeping successor prefix_digest.
        let enabled = enable_multi_lane_state(2);
        let (rot1, _, _) = build_multi_lane_rotation(&enabled, &[(0, 2, 10), (1, 2, 12)], 70, 1);
        let mut tampered_multi = replay_pitr_records(
            std::iter::once(PitrManifestRecord::Snapshot(Box::new(enabled))).chain(rot1),
        )
        .unwrap();
        let lane1_anchor = tampered_multi.lane_predecessor_anchors.get_mut(&1).unwrap();
        let PersistedChainAnchor::Segment { seal_digest, .. } = lane1_anchor else {
            panic!("expected segment anchor for lane 1");
        };
        seal_digest[0] ^= 0xff;
        let payload = serde_json::to_vec(&tampered_multi).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(PITR_MANIFEST_FORMAT_VERSION, &payload))
                .unwrap_err()
                .to_string()
                .contains("boundary prefix does not bind its sealed predecessor")
        );

        // Single-lane V8 snapshot: tamper predecessor seal_digest while keeping prefix_digest.
        let source_boundary = ActiveBoundary {
            wal_format: PitrWalFormat::V8,
            ..empty_active_boundary_for_enabled_segment()
        };
        let immutable = immutable_boundary(source_boundary, 8192);
        let predecessor = SegmentAnchor {
            segment_id: SegmentId(1),
            wal_digest: immutable.wal_digest,
            seal_digest: [5; 32],
        };
        let mut successor_boundary = ActiveBoundary {
            wal_format: PitrWalFormat::V8,
            ..empty_successor_active_boundary(2)
        };
        let successor_header = WalV8Header {
            timeline_id: TimelineId(successor_boundary.timeline_id),
            archive_epoch_id: ArchiveEpochId(successor_boundary.archive_epoch_id),
            segment_id: SegmentId(successor_boundary.segment_id),
            predecessor: ChainAnchor::Segment(predecessor),
            incarnation: successor_boundary.incarnation,
            flags: 0,
            lane_id: 0,
            lane_count: 0,
        };
        successor_boundary.prefix_digest = successor_header.initial_prefix_digest().unwrap();
        let mut records = enable();
        records.extend([
            PitrManifestRecord::ActiveBoundaryAdvanced {
                boundary: source_boundary,
            },
            PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: 8192,
                immutable_boundary: Some(immutable),
            },
            PitrManifestRecord::SegmentSealed {
                segment_id: 1,
                segment_anchor: PersistedChainAnchor::Segment {
                    segment_id: 1,
                    wal_digest: immutable.wal_digest,
                    seal_digest: predecessor.seal_digest,
                },
                last_recorded_at: None,
                last_commit_anchor: None,
                successor_active_boundary: Some(successor_boundary),
            },
        ]);
        let mut tampered_single = replay_pitr_records(records).unwrap();
        let Some(PersistedChainAnchor::Segment { seal_digest, .. }) =
            tampered_single.predecessor_anchor.as_mut()
        else {
            panic!("expected single-lane segment anchor");
        };
        seal_digest[0] ^= 0xff;
        let single_payload = serde_json::to_vec(&tampered_single).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(
                PITR_MANIFEST_FORMAT_VERSION,
                &single_payload,
            ))
            .unwrap_err()
            .to_string()
            .contains("boundary prefix does not bind its sealed predecessor")
        );
    }

    #[test]
    fn multi_lane_rejects_duplicate_commit_ts_in_snapshot_and_across_rotations() {
        // 4-lane snapshot: duplicate commit_ts across retained sealed lanes (100, 100, 120, 130)
        // with global anchor 130 must be rejected.
        let enabled4 = enable_multi_lane_state(4);
        let (rot4, _, _) = build_multi_lane_rotation(
            &enabled4,
            &[(0, 1, 90), (1, 1, 100), (2, 1, 120), (3, 1, 130)],
            40,
            1,
        );
        let mut dup_snap = replay_pitr_records(
            std::iter::once(PitrManifestRecord::Snapshot(Box::new(enabled4))).chain(rot4),
        )
        .unwrap();
        let lane0_obl = dup_snap.obligations.get_mut(&1).unwrap();
        let mut imm = lane0_obl.immutable_boundary.unwrap();
        imm.active.last_commit_ts = 100;
        lane0_obl.immutable_boundary = Some(imm);
        let payload = serde_json::to_vec(&dup_snap).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(PITR_MANIFEST_FORMAT_VERSION, &payload))
                .unwrap_err()
                .to_string()
                .contains("share duplicate last_commit_ts")
        );

        // Cross-rotation replay: lane 0 attempts to reuse lane 1's prior sealed commit_ts (12).
        let enabled2 = enable_multi_lane_state(2);
        let (rot1, _, _) = build_multi_lane_rotation(&enabled2, &[(0, 1, 10), (1, 1, 12)], 70, 1);
        let rot1_done = replay_pitr_records(
            std::iter::once(PitrManifestRecord::Snapshot(Box::new(enabled2))).chain(rot1),
        )
        .unwrap();
        let (rot2_dup, _, _) =
            build_multi_lane_rotation(&rot1_done, &[(0, 1, 12), (1, 1, 22)], 90, 2);
        assert!(
            replay_pitr_records(
                std::iter::once(PitrManifestRecord::Snapshot(Box::new(rot1_done))).chain(rot2_dup)
            )
            .unwrap_err()
            .to_string()
            .contains("duplicate last_commit_ts")
        );
    }

    #[test]
    fn multi_lane_segments_reclaimed_validates_all_lanes_and_rejects_partial_duplicate_or_non_oldest()
     {
        let enabled = enable_multi_lane_state(2);
        let (rot1, _, _) = build_multi_lane_rotation(&enabled, &[(0, 1, 10), (1, 1, 12)], 10, 1);
        let after_rot1 = replay_pitr_records(
            std::iter::once(PitrManifestRecord::Snapshot(Box::new(enabled))).chain(rot1),
        )
        .unwrap();
        let (rot2, _, _) = build_multi_lane_rotation(&after_rot1, &[(0, 1, 20), (1, 1, 22)], 20, 2);
        let after_rot2 = replay_pitr_records(
            std::iter::once(PitrManifestRecord::Snapshot(Box::new(after_rot1))).chain(rot2),
        )
        .unwrap();
        assert_eq!(after_rot2.obligations.len(), 4);

        let mut gen0_segs: Vec<u64> = Vec::new();
        let mut gen1_segs: Vec<u64> = Vec::new();
        for lane_id in 0..2_u8 {
            let newest = after_rot2
                .obligations
                .iter()
                .find(|(_, ob)| {
                    ob.lane_id == lane_id
                        && ob.successor_segment_id
                            == after_rot2.lane_boundaries[&lane_id].segment_id
                })
                .map(|(&id, _)| id)
                .unwrap();
            let oldest = after_rot2
                .obligations
                .iter()
                .find(|(_, ob)| ob.lane_id == lane_id && ob.successor_segment_id == newest)
                .map(|(&id, _)| id)
                .unwrap();
            gen0_segs.push(oldest);
            gen1_segs.push(newest);
        }

        // Non-reclaimable obligation must be rejected.
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(after_rot2.clone())),
                PitrManifestRecord::MultiLaneSegmentsReclaimed {
                    segment_ids: gen0_segs.clone(),
                },
            ])
            .is_err()
        );

        // Mark both generations Reclaimable.
        let mut mark_recs = vec![PitrManifestRecord::Snapshot(Box::new(after_rot2.clone()))];
        for &seg_id in gen0_segs.iter().chain(gen1_segs.iter()) {
            mark_recs.push(PitrManifestRecord::SegmentArchived { segment_id: seg_id });
            mark_recs.push(PitrManifestRecord::SegmentReclaimable { segment_id: seg_id });
        }
        let all_reclaimable = replay_pitr_records(mark_recs).unwrap();

        // Missing lane / wrong count rejected.
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(all_reclaimable.clone())),
                PitrManifestRecord::MultiLaneSegmentsReclaimed {
                    segment_ids: vec![gen0_segs[0]],
                },
            ])
            .is_err()
        );
        // Duplicate segment ID rejected.
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(all_reclaimable.clone())),
                PitrManifestRecord::MultiLaneSegmentsReclaimed {
                    segment_ids: vec![gen0_segs[0], gen0_segs[0]],
                },
            ])
            .is_err()
        );
        // Non-oldest generation rejected.
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(all_reclaimable.clone())),
                PitrManifestRecord::MultiLaneSegmentsReclaimed {
                    segment_ids: gen1_segs.clone(),
                },
            ])
            .is_err()
        );
        // Single-lane state rejected.
        let mut single = all_reclaimable.clone();
        single.wal_lane_count = 1;
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(single)),
                PitrManifestRecord::MultiLaneSegmentsReclaimed {
                    segment_ids: gen0_segs.clone(),
                },
            ])
            .is_err()
        );

        // Valid atomic reclamation removes all lanes of gen 0 and preserves gen 1.
        let after_reclaim = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(all_reclaimable)),
            PitrManifestRecord::MultiLaneSegmentsReclaimed {
                segment_ids: gen0_segs.clone(),
            },
        ])
        .unwrap();
        after_reclaim.validate_for_status().unwrap();
        assert_eq!(after_reclaim.obligations.len(), 2);
        for seg_id in &gen0_segs {
            assert!(!after_reclaim.obligations.contains_key(seg_id));
        }
        for seg_id in &gen1_segs {
            assert!(after_reclaim.obligations.contains_key(seg_id));
        }
        let encoded_snap = encode_pitr_snapshot(&after_reclaim).unwrap();
        assert_eq!(decode_pitr_snapshot(&encoded_snap).unwrap(), after_reclaim);

        // Pre-v11 (v10) envelope rejects MultiLaneSegmentsReclaimed.
        let v10_payload = serde_json::to_vec(&PitrManifestRecord::MultiLaneSegmentsReclaimed {
            segment_ids: gen0_segs,
        })
        .unwrap();
        assert!(decode_pitr_record(&record_fixture(10, &v10_payload)).is_err());
    }

    #[test]
    fn multi_lane_archive_watermarks_handle_idle_and_lagging_lanes() {
        let state = enable_multi_lane_state(2);
        let l0_g0 = state.lane_boundaries[&0].segment_id;
        let l1_g0 = state.lane_boundaries[&1].segment_id;
        // Gen 0: lane 0 writes commit_ts = 100, lane 1 is completely idle (ticket_end = 0).
        let (rot1_recs, _, _) = build_multi_lane_rotation(&state, &[(0, 1, 100)], 10, 1000);
        let state_after_rot1 = replay_pitr_records(
            std::iter::once(PitrManifestRecord::Snapshot(Box::new(state))).chain(rot1_recs),
        )
        .unwrap();
        assert_eq!(
            state_after_rot1.obligations[&l0_g0].sealed_resolved_commit_ts,
            Some(100)
        );
        assert_eq!(
            state_after_rot1.obligations[&l1_g0].sealed_resolved_commit_ts,
            Some(100)
        );
        assert_eq!(state_after_rot1.multi_lane_safe_archived_commit_ts(), None);

        // Archive only lane 0: lane 1 has not archived yet, so global safe watermark is still None.
        let l0_archived = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(state_after_rot1)),
            PitrManifestRecord::SegmentArchived { segment_id: l0_g0 },
        ])
        .unwrap();
        assert_eq!(
            l0_archived.lane_archive_watermarks.get(&0).copied(),
            Some(LaneArchiveWatermark {
                archived_max_commit_ts: Some(100),
                archived_resolved_ts: Some(100),
            })
        );
        assert_eq!(l0_archived.lane_archive_watermarks.get(&1), None);
        assert_eq!(l0_archived.multi_lane_safe_archived_commit_ts(), None);

        // Archive idle lane 1: archived_max stays None, archived_resolved advances to 100,
        // and global safe watermark becomes Some(100).
        let gen0_archived = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(l0_archived)),
            PitrManifestRecord::SegmentArchived { segment_id: l1_g0 },
        ])
        .unwrap();
        gen0_archived.validate_for_status().unwrap();
        assert_eq!(
            gen0_archived.lane_archive_watermarks.get(&1).copied(),
            Some(LaneArchiveWatermark {
                archived_max_commit_ts: None,
                archived_resolved_ts: Some(100),
            })
        );
        assert_eq!(
            gen0_archived.multi_lane_safe_archived_commit_ts(),
            Some(100)
        );

        // Gen 1: lane 0 writes 150, lane 1 writes 160.
        let l0_g1 = gen0_archived.lane_boundaries[&0].segment_id;
        let l1_g1 = gen0_archived.lane_boundaries[&1].segment_id;
        let (rot2_recs, _, _) =
            build_multi_lane_rotation(&gen0_archived, &[(0, 1, 150), (1, 1, 160)], 40, 2000);
        let state_after_rot2 = replay_pitr_records(
            std::iter::once(PitrManifestRecord::Snapshot(Box::new(gen0_archived))).chain(rot2_recs),
        )
        .unwrap();
        // Gen 2 before Gen 1 is archived: out-of-order per-lane SegmentArchived must fail.
        let l0_g2 = state_after_rot2.lane_boundaries[&0].segment_id;
        let (rot3_recs, _, _) =
            build_multi_lane_rotation(&state_after_rot2, &[(0, 1, 200)], 70, 3000);
        let state_after_rot3 = replay_pitr_records(
            std::iter::once(PitrManifestRecord::Snapshot(Box::new(
                state_after_rot2.clone(),
            )))
            .chain(rot3_recs),
        )
        .unwrap();
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(state_after_rot3)),
                PitrManifestRecord::SegmentArchived { segment_id: l0_g2 },
            ])
            .is_err()
        );

        // Archive only lane 0 Gen 1: global safe watermark stays bounded by lagging lane 1 (100).
        let l0_g1_archived = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(state_after_rot2)),
            PitrManifestRecord::SegmentArchived { segment_id: l0_g1 },
        ])
        .unwrap();
        assert_eq!(
            l0_g1_archived.multi_lane_safe_archived_commit_ts(),
            Some(100)
        );

        // Resolve lane 1 Gen 1 via ArchivePublicationResolved { durable: true }.
        let both_g1_archived = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(l0_g1_archived)),
            PitrManifestRecord::ArchivePublicationUnknown { segment_id: l1_g1 },
            PitrManifestRecord::ArchivePublicationResolved {
                segment_id: l1_g1,
                durable: true,
            },
        ])
        .unwrap();
        both_g1_archived.validate_for_status().unwrap();
        assert_eq!(
            both_g1_archived.multi_lane_safe_archived_commit_ts(),
            Some(160)
        );

        // Watermarks persist across MultiLaneSegmentsReclaimed and snapshot round-trip.
        let reclaimed = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(both_g1_archived)),
            PitrManifestRecord::SegmentReclaimable { segment_id: l0_g0 },
            PitrManifestRecord::SegmentReclaimable { segment_id: l1_g0 },
            PitrManifestRecord::MultiLaneSegmentsReclaimed {
                segment_ids: vec![l0_g0, l1_g0],
            },
        ])
        .unwrap();
        assert_eq!(reclaimed.multi_lane_safe_archived_commit_ts(), Some(160));
        let encoded_snap = encode_pitr_snapshot(&reclaimed).unwrap();
        assert_eq!(decode_pitr_snapshot(&encoded_snap).unwrap(), reclaimed);

        // Pre-v11 snapshot rejects lane_archive_watermarks and sealed_resolved_commit_ts.
        let mut legacy = serde_json::to_value(PitrState::default()).unwrap();
        legacy
            .as_object_mut()
            .unwrap()
            .insert("lane_archive_watermarks".into(), serde_json::json!({}));
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(10, &serde_json::to_vec(&legacy).unwrap()))
                .is_err()
        );

        let genesis = PersistedChainAnchor::Genesis {
            archive_epoch_id: [3; 16],
        };
        let mut legacy_ob = PitrState {
            mode: PitrMode::Enabled,
            database_timeline_id: Some([2; 16]),
            repository_id: Some([1; 16]),
            timeline_id: Some([2; 16]),
            archive_epoch_id: Some([3; 16]),
            config: Some(PersistedPitrConfig {
                archive_interval_ms: 1000,
                max_segment_bytes: 256 * 1024,
                max_unarchived_bytes: 4 * 1024 * 1024,
                max_source_spool_bytes: 8 * 1024 * 1024,
            }),
            active_segment_id: Some(2),
            next_segment_id: 3,
            epoch_genesis_anchor: Some(genesis),
            predecessor_anchor: Some(genesis),
            ..Default::default()
        };
        legacy_ob.obligations.insert(
            0,
            PitrObligation {
                state: ObligationState::Sealed,
                successor_segment_id: 2,
                logical_length: 4096,
                wal_format: PitrWalFormat::LegacyV5V6,
                immutable_boundary: None,
                v9_frozen_boundary: None,
                migration_successor_boundary: None,
                lane_id: 0,
                sealed_resolved_commit_ts: None,
            },
        );
        let mut legacy_ob_json = serde_json::to_value(&legacy_ob).unwrap();
        legacy_ob_json["obligations"]["0"]
            .as_object_mut()
            .unwrap()
            .insert("sealed_resolved_commit_ts".into(), serde_json::json!(1));
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(
                10,
                &serde_json::to_vec(&legacy_ob_json).unwrap(),
            ))
            .is_err()
        );
        let state4 = enable_multi_lane_state(4);
        assert_eq!(state4.multi_lane_safe_archived_commit_ts(), None);
    }

    fn make_v9_empty_boundary(
        lane_id: u8,
        lane_count: u8,
        segment_id: u64,
        incarnation: [u8; 16],
        predecessor: PersistedChainAnchor,
        flags: u16,
    ) -> ActiveBoundary {
        let header = crate::wal::v9::WalV9Header {
            timeline_id: crate::pitr::TimelineId([2; 16]),
            archive_epoch_id: crate::pitr::ArchiveEpochId([3; 16]),
            segment_id: crate::pitr::SegmentId(segment_id),
            predecessor: predecessor.to_archive_chain_anchor(),
            incarnation,
            flags,
            lane_id,
            lane_count,
        };
        ActiveBoundary {
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            segment_id,
            incarnation,
            wal_format: PitrWalFormat::V9,
            wal_header_flags: flags,
            lane_id,
            lane_count,
            ticket_end: 0,
            durable_end: crate::wal::v9::WAL_V9_HEADER_LEN as u64,
            last_commit_ts: 0,
            prefix_digest: header.initial_prefix_digest().unwrap(),
        }
    }

    fn make_v9_frozen_boundary(
        active: ActiveBoundary,
        predecessor: PersistedChainAnchor,
        frontier_byte: u8,
    ) -> LogicalFrozenBoundary {
        let sealed_end = active.durable_end + crate::wal::v9::WAL_V9_FRAME_LEN as u64;
        let terminal_frontier_digest = [frontier_byte; 32];
        let anchor = crate::wal::v9::LogicalSegmentAnchor {
            segment_id: active.segment_id,
            incarnation: active.incarnation,
            ticket_end: active.ticket_end,
            durable_end: active.durable_end,
            last_commit_ts: active.last_commit_ts,
            prefix_digest: active.prefix_digest,
            terminal_frontier_digest,
        };
        let header = crate::wal::v9::WalV9Header {
            timeline_id: crate::pitr::TimelineId(active.timeline_id),
            archive_epoch_id: crate::pitr::ArchiveEpochId(active.archive_epoch_id),
            segment_id: crate::pitr::SegmentId(active.segment_id),
            predecessor: predecessor.to_archive_chain_anchor(),
            incarnation: active.incarnation,
            flags: active.wal_header_flags,
            lane_id: active.lane_id,
            lane_count: active.lane_count,
        };
        let logical_anchor_digest = header.logical_anchor_digest(&anchor).unwrap();
        LogicalFrozenBoundary {
            active,
            sealed_end,
            terminal_frontier_digest,
            logical_anchor_digest,
        }
    }

    fn build_v9_rotation(
        state: &PitrState,
        advances: &[(u8, u64, u64)],
        successor_memtable_id: usize,
        recorded_secs: i64,
        inc_seed: u8,
    ) -> (PitrManifestRecord, PitrManifestRecord) {
        let lane_count = state.wal_lane_count;
        let is_multi = lane_count >= 2;
        let flags = if is_multi {
            crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE
                | crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA
        } else {
            crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA
        };
        let mut freeze_lanes = BTreeMap::new();
        let mut plan_lanes = BTreeMap::new();
        let mut install_lanes = BTreeMap::new();
        let mut max_commit: Option<(u64, u64)> = None;
        for lane_id in 0..lane_count {
            let mut active = if is_multi {
                state.lane_boundaries[&lane_id]
            } else {
                state.active_boundary.unwrap()
            };
            let predecessor = if is_multi {
                state.lane_predecessor_anchors[&lane_id]
            } else {
                state.predecessor_anchor.unwrap()
            };
            if let Some(&(_, ticket_end, last_commit_ts)) =
                advances.iter().find(|&&(id, _, _)| id == lane_id)
                && ticket_end > 0
            {
                active.ticket_end = ticket_end;
                active.durable_end = 3 * 4096;
                active.last_commit_ts = last_commit_ts;
                active.prefix_digest = [0x40 + lane_id + inc_seed; 32];
            }
            if active.ticket_end != 0
                && max_commit.is_none_or(|(_, max_ts)| active.last_commit_ts > max_ts)
            {
                max_commit = Some((active.segment_id, active.last_commit_ts));
            }
            let frozen = make_v9_frozen_boundary(active, predecessor, 0x70 + lane_id + inc_seed);
            let succ_seg = state.next_segment_id + u64::from(lane_id);
            let succ_inc = [inc_seed.wrapping_add(lane_id).max(1); 16];
            let seg_anchor = PersistedChainAnchor::LogicalSegmentV9 {
                segment_id: active.segment_id,
                logical_anchor_digest: frozen.logical_anchor_digest,
            };
            let succ_lane_count = if is_multi { lane_count } else { 0 };
            let succ_boundary = make_v9_empty_boundary(
                lane_id,
                succ_lane_count,
                succ_seg,
                succ_inc,
                seg_anchor,
                flags,
            );
            freeze_lanes.insert(
                lane_id,
                V9FreezeStartEntry {
                    segment_id: active.segment_id,
                    frozen_boundary: frozen,
                },
            );
            plan_lanes.insert(
                lane_id,
                V9LaneSuccessorPlan {
                    lane_id,
                    frozen_segment_id: active.segment_id,
                    successor_segment_id: succ_seg,
                    successor_incarnation: succ_inc,
                    successor_header_flags: flags,
                },
            );
            install_lanes.insert(
                lane_id,
                V9GenerationInstalledEntry {
                    segment_id: active.segment_id,
                    segment_anchor: seg_anchor,
                    successor_active_boundary: succ_boundary,
                },
            );
        }
        let switch_plan = V9SuccessorSwitchPlan {
            successor_memtable_id,
            successor_base_segment_id: plan_lanes[&0].successor_segment_id,
            lanes: plan_lanes,
        };
        let (last_recorded_at, last_commit_anchor) = match max_commit {
            None => (None, None),
            Some((segment_id, commit_ts)) => {
                let recorded_at = PersistedRecordedAt {
                    secs: recorded_secs,
                    nanos: 123,
                };
                (
                    Some(recorded_at),
                    Some(PersistedCommitAnchor {
                        segment_id,
                        commit_ts,
                        recorded_at,
                        entry_digest: [0x99; 32],
                    }),
                )
            }
        };
        (
            PitrManifestRecord::V9FreezeStarted {
                lanes: freeze_lanes,
                switch_plan: switch_plan.clone(),
            },
            PitrManifestRecord::V9GenerationInstalled {
                lanes: install_lanes,
                switch_plan,
                last_recorded_at,
                last_commit_anchor,
            },
        )
    }

    #[test]
    fn v11_multi_lane_snapshot_and_record_upgrade_under_v12() {
        let enabled = enable_multi_lane_state(2);
        let payload = serde_json::to_vec(&enabled).unwrap();
        let decoded = decode_pitr_snapshot(&snapshot_fixture(
            PRE_V12_PITR_MANIFEST_FORMAT_VERSION,
            &payload,
        ))
        .unwrap();
        assert_eq!(decoded, enabled);

        let lanes = multi_lane_empty_boundaries(2);
        let rec = PitrManifestRecord::EnableCompleteMultiLane {
            lane_boundaries: lanes,
        };
        let rec_payload = serde_json::to_vec(&rec).unwrap();
        let decoded_rec = decode_pitr_record(&record_fixture(
            PRE_V12_PITR_MANIFEST_FORMAT_VERSION,
            &rec_payload,
        ))
        .unwrap();
        assert_eq!(decoded_rec, rec);
    }

    #[test]
    fn pre_v12_rejects_v9_fields_formats_states_and_records() {
        let genesis = PersistedChainAnchor::Genesis {
            archive_epoch_id: [3; 16],
        };
        let l0 = make_v9_empty_boundary(
            0,
            2,
            0,
            [0x11; 16],
            genesis,
            crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE
                | crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA,
        );
        let l1 = make_v9_empty_boundary(
            1,
            2,
            1,
            [0x12; 16],
            genesis,
            crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE
                | crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA,
        );
        let enabled = replay_pitr_records([
            PitrManifestRecord::EnableIntentMultiLane {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: config(),
                wal_lane_count: 2,
            },
            PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: BTreeMap::from([(0, l0), (1, l1)]),
            },
        ])
        .unwrap();
        let (freeze, install) = build_v9_rotation(&enabled, &[(0, 1, 10), (1, 1, 12)], 7, 100, 5);

        let sl_boundary = make_v9_empty_boundary(
            0,
            0,
            0,
            [0x21; 16],
            genesis,
            crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA,
        );
        let sl_enabled = replay_pitr_records([
            PitrManifestRecord::EnableIntent {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: config(),
            },
            PitrManifestRecord::EnableComplete {
                active_segment_id: 0,
            },
            PitrManifestRecord::ActiveBoundaryAdvanced {
                boundary: sl_boundary,
            },
        ])
        .unwrap();
        let mut sl_v10_json = serde_json::to_value(&sl_enabled).unwrap();
        sl_v10_json
            .as_object_mut()
            .unwrap()
            .remove("lane_boundaries");
        let sl_v10_payload = serde_json::to_vec(&sl_v10_json).unwrap();
        let sl_snap_payload = serde_json::to_vec(&sl_enabled).unwrap();
        for (pre_v12, payload) in [
            (PRE_V11_PITR_MANIFEST_FORMAT_VERSION, &sl_v10_payload),
            (PRE_V12_PITR_MANIFEST_FORMAT_VERSION, &sl_snap_payload),
        ] {
            assert!(
                decode_pitr_snapshot(&snapshot_fixture(pre_v12, payload))
                    .unwrap_err()
                    .to_string()
                    .contains("pre-v12")
            );
            for rec in [
                freeze.clone(),
                install.clone(),
                PitrManifestRecord::V9SegmentArchiving { segment_id: 0 },
                PitrManifestRecord::V9SegmentArchiveFailed { segment_id: 0 },
            ] {
                let rec_payload = serde_json::to_vec(&rec).unwrap();
                assert!(decode_pitr_record(&record_fixture(pre_v12, &rec_payload)).is_err());
            }
        }
        let ml_snap_payload = serde_json::to_vec(&enabled).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(
                PRE_V12_PITR_MANIFEST_FORMAT_VERSION,
                &ml_snap_payload,
            ))
            .unwrap_err()
            .to_string()
            .contains("pre-v12")
        );
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(
                PRE_V11_PITR_MANIFEST_FORMAT_VERSION,
                &ml_snap_payload,
            ))
            .unwrap_err()
            .to_string()
            .contains("pre-v11")
        );
    }

    #[test]
    fn v9_single_lane_and_multi_lane_lifecycle_round_trip() {
        // Multi-lane 2L V9 full lifecycle + tamper checks.
        let genesis = PersistedChainAnchor::Genesis {
            archive_epoch_id: [3; 16],
        };
        let ml_flags = crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE
            | crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA;
        let l0 = make_v9_empty_boundary(0, 2, 0, [0x11; 16], genesis, ml_flags);
        let l1 = make_v9_empty_boundary(1, 2, 1, [0x12; 16], genesis, ml_flags);
        let enabled = replay_pitr_records([
            PitrManifestRecord::EnableIntentMultiLane {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: config(),
                wal_lane_count: 2,
            },
            PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: BTreeMap::from([(0, l0), (1, l1)]),
            },
        ])
        .unwrap();
        let mut l0_adv = l0;
        l0_adv.ticket_end = 1;
        l0_adv.durable_end = 3 * 4096;
        l0_adv.last_commit_ts = 10;
        l0_adv.prefix_digest = [0x45; 32];
        let mut l1_adv = l1;
        l1_adv.ticket_end = 1;
        l1_adv.durable_end = 3 * 4096;
        l1_adv.last_commit_ts = 12;
        l1_adv.prefix_digest = [0x46; 32];
        let advanced = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(enabled)),
            PitrManifestRecord::LaneActiveBoundaryAdvanced { boundary: l0_adv },
            PitrManifestRecord::LaneActiveBoundaryAdvanced { boundary: l1_adv },
        ])
        .unwrap();

        let (freeze, install) = build_v9_rotation(&advanced, &[], 5, 100, 5);
        let freezing = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(advanced.clone())),
            freeze.clone(),
        ])
        .unwrap();
        assert_eq!(freezing.obligations[&0].state, ObligationState::Freezing);
        assert_eq!(freezing.obligations[&1].state, ObligationState::Freezing);
        assert!(freezing.v9_pending_switch_plan.is_some());
        let encoded_freezing = encode_pitr_snapshot(&freezing).unwrap();
        assert_eq!(decode_pitr_snapshot(&encoded_freezing).unwrap(), freezing);

        // Cannot resume writes (advance active boundary) into a Freezing lane.
        let mut post_freeze_adv = l0_adv;
        post_freeze_adv.ticket_end = 2;
        post_freeze_adv.durable_end = 4 * 4096;
        post_freeze_adv.last_commit_ts = 13;
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(freezing.clone())),
                PitrManifestRecord::LaneActiveBoundaryAdvanced {
                    boundary: post_freeze_adv,
                },
            ])
            .is_err()
        );

        // Tampered digest, successor incarnation, and prefix digest rejected.
        let mut bad_digest = freeze.clone();
        if let PitrManifestRecord::V9FreezeStarted { lanes, .. } = &mut bad_digest {
            lanes
                .get_mut(&0)
                .unwrap()
                .frozen_boundary
                .logical_anchor_digest[0] ^= 1;
        }
        assert!(
            replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(advanced)), bad_digest,])
                .is_err()
        );
        let mut bad_inc = install.clone();
        if let PitrManifestRecord::V9GenerationInstalled { lanes, .. } = &mut bad_inc {
            lanes
                .get_mut(&0)
                .unwrap()
                .successor_active_boundary
                .incarnation[0] ^= 1;
        }
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(freezing.clone())),
                bad_inc,
            ])
            .is_err()
        );
        let mut bad_prefix = install.clone();
        if let PitrManifestRecord::V9GenerationInstalled { lanes, .. } = &mut bad_prefix {
            lanes
                .get_mut(&0)
                .unwrap()
                .successor_active_boundary
                .prefix_digest[0] ^= 1;
        }
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(freezing.clone())),
                bad_prefix,
            ])
            .is_err()
        );

        // Full lifecycle through Archiving -> ArchiveFailed -> Archiving -> Archived -> Reclaimable
        // -> Reclaimed.
        let frozen =
            replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(freezing)), install])
                .unwrap();
        assert_eq!(frozen.obligations[&0].state, ObligationState::Frozen);
        assert!(frozen.v9_pending_switch_plan.is_none());
        assert!(frozen.v9_installed_switch_plan.is_some());
        assert_eq!(
            decode_pitr_snapshot(&encode_pitr_snapshot(&frozen).unwrap()).unwrap(),
            frozen
        );

        let archiving = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(frozen)),
            PitrManifestRecord::V9SegmentArchiving { segment_id: 0 },
        ])
        .unwrap();
        assert_eq!(archiving.obligations[&0].state, ObligationState::Archiving);
        assert_eq!(
            decode_pitr_snapshot(&encode_pitr_snapshot(&archiving).unwrap()).unwrap(),
            archiving
        );

        let uncertain = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(archiving.clone())),
            PitrManifestRecord::ArchivePublicationUnknown { segment_id: 0 },
        ])
        .unwrap();
        assert_eq!(uncertain.mode, PitrMode::PublicationUncertain);
        assert_eq!(
            decode_pitr_snapshot(&encode_pitr_snapshot(&uncertain).unwrap()).unwrap(),
            uncertain
        );

        let reclaimed = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(archiving)),
            PitrManifestRecord::V9SegmentArchiveFailed { segment_id: 0 },
            PitrManifestRecord::V9SegmentArchiving { segment_id: 0 },
            PitrManifestRecord::SegmentArchived { segment_id: 0 },
            PitrManifestRecord::SegmentArchived { segment_id: 1 },
            PitrManifestRecord::SegmentReclaimable { segment_id: 0 },
            PitrManifestRecord::SegmentReclaimable { segment_id: 1 },
            PitrManifestRecord::MultiLaneSegmentsReclaimed {
                segment_ids: vec![0, 1],
            },
        ])
        .unwrap();
        assert!(reclaimed.obligations.is_empty());
        assert_eq!(reclaimed.multi_lane_safe_archived_commit_ts(), Some(12));

        // Single-lane V9 lifecycle.
        let sl_flags = crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA;
        let sl_boundary = make_v9_empty_boundary(0, 0, 0, [0x21; 16], genesis, sl_flags);
        let sl_enabled = replay_pitr_records([
            PitrManifestRecord::EnableIntent {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: config(),
            },
            PitrManifestRecord::EnableComplete {
                active_segment_id: 0,
            },
            PitrManifestRecord::ActiveBoundaryAdvanced {
                boundary: sl_boundary,
            },
        ])
        .unwrap();
        let (sl_freeze, sl_install) = build_v9_rotation(&sl_enabled, &[], 2, 10, 9);
        let sl_frozen = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(sl_enabled)),
            sl_freeze,
            sl_install,
        ])
        .unwrap();
        assert_eq!(sl_frozen.obligations[&0].state, ObligationState::Frozen);
        assert_eq!(
            decode_pitr_snapshot(&encode_pitr_snapshot(&sl_frozen).unwrap()).unwrap(),
            sl_frozen
        );
    }

    #[test]
    fn v8_to_v9_mixed_handoff_and_no_downgrade() {
        // Multi-lane V8 -> V9 handoff via MultiLaneSegmentSealed.
        let v8_state = enable_multi_lane_state(2);
        let ml_flags = crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE
            | crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA;
        let (mut rot_recs, _, _) =
            build_multi_lane_rotation(&v8_state, &[(0, 1, 10), (1, 1, 12)], 20, 1);
        let sealed_idx = rot_recs.len() - 1;
        if let PitrManifestRecord::MultiLaneSegmentSealed { lanes, .. } = &mut rot_recs[sealed_idx]
        {
            for (&lane_id, entry) in lanes.iter_mut() {
                entry.successor_active_boundary = make_v9_empty_boundary(
                    lane_id,
                    2,
                    entry.successor_active_boundary.segment_id,
                    entry.successor_active_boundary.incarnation,
                    entry.segment_anchor,
                    ml_flags,
                );
            }
        }
        let mut handoff_stream = vec![PitrManifestRecord::Snapshot(Box::new(v8_state))];
        handoff_stream.extend(rot_recs);
        let v9_active = replay_pitr_records(handoff_stream).unwrap();
        assert_eq!(v9_active.lane_boundaries[&0].wal_format, PitrWalFormat::V9);
        assert_eq!(v9_active.lane_boundaries[&1].wal_format, PitrWalFormat::V9);

        // Next rotation on V9 succeeds via V9FreezeStarted/V9GenerationInstalled.
        let (freeze, install) = build_v9_rotation(&v9_active, &[], 9, 25, 11);
        let v9_gen2 = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(v9_active.clone())),
            freeze,
            install,
        ])
        .unwrap();
        assert_eq!(v9_gen2.lane_boundaries[&0].wal_format, PitrWalFormat::V9);
        assert!(matches!(
            v9_gen2.lane_predecessor_anchors[&0],
            PersistedChainAnchor::LogicalSegmentV9 { .. }
        ));

        // Attempting to downgrade a V9 lane back to V8 fails closed.
        let mut downgraded = v9_gen2;
        downgraded.lane_boundaries.get_mut(&0).unwrap().wal_format = PitrWalFormat::V8;
        downgraded.active_boundary.as_mut().unwrap().wal_format = PitrWalFormat::V8;
        assert!(encode_pitr_snapshot(&downgraded).is_err());

        // Attempting to seal a V9 segment via legacy MultiLaneSealStarted fails closed.
        let mut v9_seal_lanes = BTreeMap::new();
        for lane_id in 0..2_u8 {
            let active = v9_active.lane_boundaries[&lane_id];
            v9_seal_lanes.insert(
                lane_id,
                MultiLaneSealStartEntry {
                    segment_id: active.segment_id,
                    successor_segment_id: v9_active.next_segment_id + u64::from(lane_id),
                    immutable_boundary: ImmutableBoundary {
                        active,
                        sealed_end: active.durable_end + 4096,
                        terminal_frontier_digest: [0x11; 32],
                        wal_digest: [0x22; 32],
                    },
                },
            );
        }
        assert!(
            replay_pitr_records([
                PitrManifestRecord::Snapshot(Box::new(v9_active)),
                PitrManifestRecord::MultiLaneSealStarted {
                    lanes: v9_seal_lanes,
                },
            ])
            .is_err()
        );
    }

    #[test]
    fn v9_installed_switch_plan_cross_validation_and_single_lane_archive_order() {
        let genesis = PersistedChainAnchor::Genesis {
            archive_epoch_id: [3; 16],
        };
        let ml_flags = crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE
            | crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA;
        let l0 = make_v9_empty_boundary(0, 2, 0, [0x11; 16], genesis, ml_flags);
        let l1 = make_v9_empty_boundary(1, 2, 1, [0x12; 16], genesis, ml_flags);
        let enabled = replay_pitr_records([
            PitrManifestRecord::EnableIntentMultiLane {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: config(),
                wal_lane_count: 2,
            },
            PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: BTreeMap::from([(0, l0), (1, l1)]),
            },
        ])
        .unwrap();
        let mut l0_adv = l0;
        l0_adv.ticket_end = 1;
        l0_adv.durable_end = 3 * 4096;
        l0_adv.last_commit_ts = 10;
        l0_adv.prefix_digest = [0x45; 32];
        let mut l1_adv = l1;
        l1_adv.ticket_end = 1;
        l1_adv.durable_end = 3 * 4096;
        l1_adv.last_commit_ts = 12;
        l1_adv.prefix_digest = [0x46; 32];
        let advanced = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(enabled)),
            PitrManifestRecord::LaneActiveBoundaryAdvanced { boundary: l0_adv },
            PitrManifestRecord::LaneActiveBoundaryAdvanced { boundary: l1_adv },
        ])
        .unwrap();
        let (freeze, install) = build_v9_rotation(&advanced, &[], 5, 100, 5);
        let installed = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(advanced)),
            freeze,
            install,
        ])
        .unwrap();

        // Wrong successor_segment_id + successor_base_segment_id.
        let mut wrong_seg = installed.clone();
        let plan = wrong_seg.v9_installed_switch_plan.as_mut().unwrap();
        plan.successor_base_segment_id = 99;
        plan.lanes.get_mut(&0).unwrap().successor_segment_id = 99;
        assert!(encode_pitr_snapshot(&wrong_seg).is_err());
        let raw = serde_json::to_vec(&wrong_seg).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(PITR_MANIFEST_FORMAT_VERSION, &raw)).is_err()
        );

        // Wrong successor_incarnation.
        let mut wrong_inc = installed.clone();
        wrong_inc
            .v9_installed_switch_plan
            .as_mut()
            .unwrap()
            .lanes
            .get_mut(&1)
            .unwrap()
            .successor_incarnation[0] ^= 1;
        assert!(encode_pitr_snapshot(&wrong_inc).is_err());
        let raw = serde_json::to_vec(&wrong_inc).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(PITR_MANIFEST_FORMAT_VERSION, &raw)).is_err()
        );

        // Wrong successor_header_flags.
        let mut wrong_flags = installed.clone();
        wrong_flags
            .v9_installed_switch_plan
            .as_mut()
            .unwrap()
            .lanes
            .get_mut(&0)
            .unwrap()
            .successor_header_flags ^= crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA;
        assert!(encode_pitr_snapshot(&wrong_flags).is_err());
        let raw = serde_json::to_vec(&wrong_flags).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(PITR_MANIFEST_FORMAT_VERSION, &raw)).is_err()
        );

        // Wrong frozen_segment_id.
        let mut wrong_frozen = installed.clone();
        wrong_frozen
            .v9_installed_switch_plan
            .as_mut()
            .unwrap()
            .lanes
            .get_mut(&1)
            .unwrap()
            .frozen_segment_id = 0;
        assert!(encode_pitr_snapshot(&wrong_frozen).is_err());
        let raw = serde_json::to_vec(&wrong_frozen).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(PITR_MANIFEST_FORMAT_VERSION, &raw)).is_err()
        );

        // Disagreement with retained predecessor obligation.
        let mut wrong_ob = installed;
        wrong_ob
            .obligations
            .get_mut(&0)
            .unwrap()
            .successor_segment_id = 9;
        assert!(encode_pitr_snapshot(&wrong_ob).is_err());
        let raw = serde_json::to_vec(&wrong_ob).unwrap();
        assert!(
            decode_pitr_snapshot(&snapshot_fixture(PITR_MANIFEST_FORMAT_VERSION, &raw)).is_err()
        );

        // Single-lane V9 with two backlogged Frozen segments (seg 0 and seg 1).
        let sl_flags = crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA;
        let sl_b0 = make_v9_empty_boundary(0, 0, 0, [0x21; 16], genesis, sl_flags);
        let sl_enabled = replay_pitr_records([
            PitrManifestRecord::EnableIntent {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: config(),
            },
            PitrManifestRecord::EnableComplete {
                active_segment_id: 0,
            },
            PitrManifestRecord::ActiveBoundaryAdvanced { boundary: sl_b0 },
        ])
        .unwrap();
        let mut sl_b0_adv = sl_b0;
        sl_b0_adv.ticket_end = 1;
        sl_b0_adv.durable_end = 3 * 4096;
        sl_b0_adv.last_commit_ts = 10;
        sl_b0_adv.prefix_digest = [0x51; 32];
        let sl_adv0 = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(sl_enabled)),
            PitrManifestRecord::ActiveBoundaryAdvanced {
                boundary: sl_b0_adv,
            },
        ])
        .unwrap();
        let (f0, i0) = build_v9_rotation(&sl_adv0, &[], 2, 10, 9);
        let sl_gen1 =
            replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(sl_adv0)), f0, i0]).unwrap();
        let mut sl_b1_adv = sl_gen1.active_boundary.unwrap();
        sl_b1_adv.ticket_end = 1;
        sl_b1_adv.durable_end = 3 * 4096;
        sl_b1_adv.last_commit_ts = 20;
        sl_b1_adv.prefix_digest = [0x52; 32];
        let sl_adv1 = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(sl_gen1)),
            PitrManifestRecord::ActiveBoundaryAdvanced {
                boundary: sl_b1_adv,
            },
        ])
        .unwrap();
        let (f1, i1) = build_v9_rotation(&sl_adv1, &[], 3, 20, 11);
        let sl_backlog =
            replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(sl_adv1)), f1, i1]).unwrap();
        assert_eq!(sl_backlog.obligations[&0].state, ObligationState::Frozen);
        assert_eq!(sl_backlog.obligations[&1].state, ObligationState::Frozen);

        // Archiving seg 1 before seg 0 fails closed.
        let ooo_err = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(sl_backlog.clone())),
            PitrManifestRecord::SegmentArchived { segment_id: 1 },
        ])
        .unwrap_err()
        .to_string();
        assert!(ooo_err.contains("archived out of order"), "{ooo_err}");

        // Resolving seg 1 as durable via ArchivePublicationResolved before seg 0 fails closed.
        let ooo_resolve_err = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(sl_backlog.clone())),
            PitrManifestRecord::ArchivePublicationUnknown { segment_id: 1 },
            PitrManifestRecord::ArchivePublicationResolved {
                segment_id: 1,
                durable: true,
            },
        ])
        .unwrap_err()
        .to_string();
        assert!(
            ooo_resolve_err.contains("archived out of order"),
            "{ooo_resolve_err}"
        );

        // Archiving seg 0 first, then seg 1 via SegmentArchived succeeds.
        let in_order = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(sl_backlog.clone())),
            PitrManifestRecord::SegmentArchived { segment_id: 0 },
            PitrManifestRecord::SegmentArchived { segment_id: 1 },
        ])
        .unwrap();
        assert_eq!(in_order.obligations[&0].state, ObligationState::Archived);
        assert_eq!(in_order.obligations[&1].state, ObligationState::Archived);

        // Archiving seg 0 first, then seg 1 via ArchivePublicationResolved { durable: true }
        // succeeds.
        let in_order_resolved = replay_pitr_records([
            PitrManifestRecord::Snapshot(Box::new(sl_backlog)),
            PitrManifestRecord::SegmentArchived { segment_id: 0 },
            PitrManifestRecord::ArchivePublicationUnknown { segment_id: 1 },
            PitrManifestRecord::ArchivePublicationResolved {
                segment_id: 1,
                durable: true,
            },
        ])
        .unwrap();
        assert_eq!(
            in_order_resolved.obligations[&0].state,
            ObligationState::Archived
        );
        assert_eq!(
            in_order_resolved.obligations[&1].state,
            ObligationState::Archived
        );

        // Non-empty LogicalFrozenBoundary with padded sealed_end != durable_end + 4096
        // must fail both validate() and verify_digest().
        let mut padded_active = sl_b0;
        padded_active.ticket_end = 1;
        padded_active.durable_end = 3 * 4096;
        padded_active.last_commit_ts = 10;
        padded_active.prefix_digest = [0x51; 32];
        let mut padded_frozen = make_v9_frozen_boundary(padded_active, genesis, 0x77);
        padded_frozen.sealed_end += 4096;
        assert!(
            padded_frozen
                .validate()
                .unwrap_err()
                .to_string()
                .contains("must equal durable_end + frame size")
        );
        assert!(padded_frozen.verify_digest(genesis).is_err());
    }
}
