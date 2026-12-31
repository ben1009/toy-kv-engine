//! PITR-aware base-capture boundary and metadata contract.
#![allow(dead_code)]

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::cmp::max;
use std::collections::{BTreeMap, BTreeSet};

use crate::mvcc::LsmMvccInner;
use crate::pitr::backpressure::CapturedBaseBoundary;
use crate::pitr::backpressure::SealBoundaryCoordinator;
use crate::pitr::manifest::{
    PersistedChainAnchor, PersistedRecordedAt, PitrManifestRecord, PitrMode, PitrState,
    replay_pitr_records,
};

/// The replay contract a base snapshot is captured under. Deliberately not the WAL
/// wire version: a base's segments now carry v6 headers, and a base recorded as 5
/// is not exempt from the v6 digest rule. Nothing here decodes a segment - the rule
/// comes from each segment's own header, and `wal_digest` refuses a disagreement -
/// so this value describes the replay contract alone and must not be read as "the
/// segments in this base are v5".
pub(crate) const PITR_BASE_WAL_REPLAY_VERSION: u16 = 5;

/// Canonical compatibility preimage for a PITR base generation.
///
/// The capture path that builds `PitrBaseMetadata` and the publication check
/// that validates it must agree byte for byte, so both call this function
/// instead of rebuilding the digest locally.
pub(crate) fn pitr_base_compatibility_digest(
    serializable: bool,
    value_separation_enabled: bool,
) -> [u8; 32] {
    let mut compatibility = Sha256::new();
    compatibility.update(b"TOYKV-PITR-COMPATIBILITY-V1");
    compatibility.update(crate::manifest::MANIFEST_FORMAT_VERSION.to_be_bytes());
    compatibility.update([u8::from(serializable)]);
    compatibility.update([u8::from(value_separation_enabled)]);

    if value_separation_enabled {
        compatibility.update(crate::vlog::VLOG_FORMAT_VERSION.to_be_bytes());
    }

    compatibility.finalize().into()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) enum PitrBaseTimeAnchor {
    Indexed {
        segment_id: u64,
        commit_ts: u64,
        recorded_at: PersistedRecordedAt,
        entry_digest: [u8; 32],
    },
    Observed {
        commit_ts: Option<u64>,
        observed_at: PersistedRecordedAt,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct PitrBaseLaneBoundary {
    pub(crate) boundary_segment_id: u64,
    pub(crate) boundary_anchor: PersistedChainAnchor,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct PitrBaseMetadata {
    pub(crate) repository_id: [u8; 16],
    pub(crate) timeline_id: [u8; 16],
    pub(crate) archive_epoch_id: [u8; 16],
    pub(crate) included_commit_ts: Option<u64>,
    pub(crate) boundary_segment_id: u64,
    pub(crate) boundary_anchor: PersistedChainAnchor,
    /// Per-lane base boundaries for multi-lane V8 PITR (`L >= 2`). Empty for
    /// single-lane bases so existing `BACKUP_METADATA` JSON stays
    /// byte-for-byte identical and legacy bases decode to lane 0.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) lane_boundaries: BTreeMap<u8, PitrBaseLaneBoundary>,
    pub(crate) base_recorded_at: PersistedRecordedAt,
    pub(crate) time_anchor: PitrBaseTimeAnchor,
    pub(crate) wal_replay_version: u16,
    pub(crate) compatibility_digest: [u8; 32],
}

impl PitrBaseMetadata {
    pub(crate) fn lane_count(&self) -> u8 {
        if self.lane_boundaries.is_empty() {
            1
        } else {
            u8::try_from(self.lane_boundaries.len()).unwrap_or(u8::MAX)
        }
    }

    pub(crate) fn resolved_lane_boundaries(&self) -> BTreeMap<u8, PitrBaseLaneBoundary> {
        if self.lane_boundaries.is_empty() {
            BTreeMap::from([(
                0,
                PitrBaseLaneBoundary {
                    boundary_segment_id: self.boundary_segment_id,
                    boundary_anchor: self.boundary_anchor,
                },
            )])
        } else {
            self.lane_boundaries.clone()
        }
    }

    pub(crate) fn lane_boundary(&self, lane_id: u8) -> Option<PitrBaseLaneBoundary> {
        if self.lane_boundaries.is_empty() {
            (lane_id == 0).then_some(PitrBaseLaneBoundary {
                boundary_segment_id: self.boundary_segment_id,
                boundary_anchor: self.boundary_anchor,
            })
        } else {
            self.lane_boundaries.get(&lane_id).copied()
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(
            self.repository_id != [0; 16],
            "PITR base repository identity is empty"
        );
        ensure!(
            self.timeline_id != [0; 16],
            "PITR base timeline identity is empty"
        );
        ensure!(
            self.archive_epoch_id != [0; 16],
            "PITR base archive epoch identity is empty"
        );
        ensure!(
            self.included_commit_ts
                .is_none_or(|commit_ts| commit_ts != 0),
            "PITR base commit high-water is invalid"
        );
        ensure!(
            self.wal_replay_version == PITR_BASE_WAL_REPLAY_VERSION,
            "unsupported PITR base WAL replay version"
        );
        ensure!(
            self.compatibility_digest != [0; 32],
            "PITR base compatibility digest is empty"
        );
        ensure!(
            self.base_recorded_at.nanos < 1_000_000_000,
            "PITR base recorded time is invalid"
        );
        if !self.lane_boundaries.is_empty() {
            let max_lanes = usize::from(crate::wal::v8::multi_lane::MAX_WAL_V8_LANES);
            ensure!(
                self.lane_boundaries.len() >= 2 && self.lane_boundaries.len() <= max_lanes,
                "multi-lane PITR base requires between 2 and {max_lanes} lane boundaries"
            );
            let lane_count = u8::try_from(self.lane_boundaries.len())
                .map_err(|_| anyhow::anyhow!("multi-lane PITR base lane count overflow"))?;
            let mut seen_boundary_segs = BTreeSet::new();
            let mut seen_predecessor_segs = BTreeSet::new();
            for lane_id in 0..lane_count {
                let lb = self.lane_boundaries.get(&lane_id).copied().ok_or_else(|| {
                    anyhow::anyhow!("multi-lane PITR base is missing lane {lane_id} boundary")
                })?;
                if lane_id == 0 {
                    ensure!(
                        lb.boundary_segment_id == self.boundary_segment_id
                            && lb.boundary_anchor == self.boundary_anchor,
                        "multi-lane PITR base lane 0 boundary disagrees with primary boundary fields"
                    );
                }
                ensure!(
                    seen_boundary_segs.insert(lb.boundary_segment_id),
                    "multi-lane PITR base contains duplicate boundary_segment_id {}",
                    lb.boundary_segment_id
                );
                match lb.boundary_anchor {
                    PersistedChainAnchor::Genesis { archive_epoch_id } => {
                        ensure!(
                            archive_epoch_id == self.archive_epoch_id,
                            "PITR base genesis anchor has the wrong epoch"
                        );
                    }
                    PersistedChainAnchor::Segment { segment_id, .. }
                    | PersistedChainAnchor::LogicalSegmentV9 { segment_id, .. } => {
                        ensure!(
                            segment_id < lb.boundary_segment_id,
                            "PITR base predecessor anchor is not before the boundary"
                        );
                        ensure!(
                            seen_predecessor_segs.insert(segment_id),
                            "multi-lane PITR base contains duplicate predecessor segment_id {segment_id}"
                        );
                    }
                }
            }
        }
        match self.time_anchor {
            PitrBaseTimeAnchor::Indexed {
                segment_id,
                commit_ts,
                recorded_at,
                ..
            } => {
                let segment_before_base = if self.lane_boundaries.is_empty() {
                    segment_id < self.boundary_segment_id
                } else {
                    self.lane_boundaries
                        .values()
                        .any(|lb| segment_id < lb.boundary_segment_id)
                        && !self
                            .lane_boundaries
                            .values()
                            .any(|lb| lb.boundary_segment_id == segment_id)
                };
                ensure!(
                    segment_before_base && commit_ts != 0 && recorded_at == self.base_recorded_at,
                    "PITR indexed time anchor is invalid"
                );
            }
            PitrBaseTimeAnchor::Observed {
                commit_ts,
                observed_at,
            } => {
                ensure!(
                    commit_ts.is_none_or(|commit_ts| commit_ts != 0)
                        && observed_at.nanos < 1_000_000_000,
                    "PITR observed time anchor is invalid"
                );
                ensure!(
                    observed_at <= self.base_recorded_at,
                    "PITR clamped base time precedes observed time"
                );
            }
        }
        ensure!(
            match (self.included_commit_ts, self.time_anchor) {
                (included, PitrBaseTimeAnchor::Indexed { commit_ts, .. })
                | (
                    included,
                    PitrBaseTimeAnchor::Observed {
                        commit_ts: Some(commit_ts),
                        ..
                    },
                ) => {
                    included == Some(commit_ts)
                }
                (
                    None,
                    PitrBaseTimeAnchor::Observed {
                        commit_ts: None, ..
                    },
                ) => true,
                _ => false,
            },
            "PITR base commit high-water disagrees with its time anchor"
        );

        match self.boundary_anchor {
            PersistedChainAnchor::Genesis { archive_epoch_id } => {
                ensure!(
                    archive_epoch_id == self.archive_epoch_id,
                    "PITR base genesis anchor has the wrong epoch"
                );
            }
            PersistedChainAnchor::Segment { segment_id, .. }
            | PersistedChainAnchor::LogicalSegmentV9 { segment_id, .. } => {
                ensure!(
                    segment_id < self.boundary_segment_id,
                    "PITR base predecessor anchor is not before the boundary"
                );
            }
        }

        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PitrBaseCaptureState {
    AdmissionOpen,
    AdmissionStopped,
    Captured,
    Published,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct PublishedBaseReceipt {
    timeline_id: [u8; 16],
    archive_epoch_id: [u8; 16],
    segment_id: u64,
    generation: u64,
}

impl PublishedBaseReceipt {
    pub(crate) fn timeline_id(&self) -> [u8; 16] {
        self.timeline_id
    }

    pub(crate) fn archive_epoch_id(&self) -> [u8; 16] {
        self.archive_epoch_id
    }

    pub(crate) fn segment_id(&self) -> u64 {
        self.segment_id
    }

    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    #[cfg(test)]
    pub(crate) fn for_test(
        timeline_id: [u8; 16],
        archive_epoch_id: [u8; 16],
        segment_id: u64,
        generation: u64,
    ) -> Self {
        Self {
            timeline_id,
            archive_epoch_id,
            segment_id,
            generation,
        }
    }
}

#[derive(Debug)]
pub(crate) struct PitrBaseCaptureCoordinator {
    state: PitrBaseCaptureState,
    boundary_segment_id: Option<u64>,
    captured_commit_high_water: Option<Option<u64>>,
    boundary_generation: Option<u64>,
    manifest_state: Option<PitrState>,
    compatibility_digest: Option<[u8; 32]>,
    observed_clamp_persisted: bool,
    metadata: Option<PitrBaseMetadata>,
}

impl Default for PitrBaseCaptureCoordinator {
    fn default() -> Self {
        Self {
            state: PitrBaseCaptureState::AdmissionOpen,
            boundary_segment_id: None,
            captured_commit_high_water: None,
            boundary_generation: None,
            manifest_state: None,
            compatibility_digest: None,
            observed_clamp_persisted: false,
            metadata: None,
        }
    }
}

impl PitrBaseCaptureCoordinator {
    #[cfg(test)]
    pub(crate) fn bind_manifest_state(&mut self, manifest_state: PitrState) -> Result<()> {
        self.bind_manifest_state_with_compatibility(manifest_state, [6; 32])
    }

    pub(crate) fn bind_manifest_state_with_compatibility(
        &mut self,
        manifest_state: PitrState,
        compatibility_digest: [u8; 32],
    ) -> Result<()> {
        ensure!(
            self.state == PitrBaseCaptureState::AdmissionOpen,
            "PITR base manifest state cannot change during capture"
        );
        ensure!(
            compatibility_digest != [0; 32],
            "PITR base compatibility digest is empty"
        );
        let validated_state =
            replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(manifest_state))])?;
        ensure!(
            validated_state.mode == PitrMode::Enabled,
            "PITR base requires an enabled manifest state"
        );
        self.manifest_state = Some(validated_state);
        self.compatibility_digest = Some(compatibility_digest);

        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn stop_admission(&mut self, boundary_segment_id: u64) -> Result<()> {
        let captured_commit_high_water = self
            .manifest_state
            .as_ref()
            .and_then(|state| state.last_commit_anchor.map(|anchor| anchor.commit_ts));

        self.stop_admission_at(CapturedBaseBoundary::for_test(
            boundary_segment_id,
            captured_commit_high_water,
        ))
    }

    pub(crate) fn stop_admission_at(&mut self, boundary: CapturedBaseBoundary) -> Result<()> {
        let boundary_segment_id = boundary.segment_id();
        let captured_commit_high_water = boundary.commit_high_water();
        ensure!(
            self.state == PitrBaseCaptureState::AdmissionOpen,
            "PITR base admission is not open"
        );
        let manifest_state = self
            .manifest_state
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR base manifest state is not bound"))?;
        ensure!(
            manifest_state.active_segment_id == Some(boundary_segment_id),
            "PITR base boundary is not the active manifest segment"
        );
        ensure!(
            manifest_state.timeline_id == Some(boundary.timeline_id())
                && manifest_state.archive_epoch_id == Some(boundary.archive_epoch_id()),
            "PITR base boundary identity does not match the manifest"
        );
        ensure!(
            captured_commit_high_water.is_none_or(|commit_ts| commit_ts != 0),
            "PITR captured commit high-water is invalid"
        );
        self.boundary_segment_id = Some(boundary_segment_id);
        self.captured_commit_high_water = Some(captured_commit_high_water);
        self.boundary_generation = Some(boundary.generation());
        self.state = PitrBaseCaptureState::AdmissionStopped;

        Ok(())
    }

    pub(crate) fn capture(&mut self, metadata: PitrBaseMetadata) -> Result<()> {
        ensure!(
            self.state == PitrBaseCaptureState::AdmissionStopped,
            "PITR base capture is not stopped at a boundary"
        );
        ensure!(
            self.boundary_segment_id == Some(metadata.boundary_segment_id),
            "PITR base metadata does not match the stopped boundary"
        );
        ensure!(
            self.captured_commit_high_water == Some(metadata.included_commit_ts),
            "PITR base commit high-water does not match the capture barrier"
        );
        if let Some(manifest_state) = &self.manifest_state {
            ensure!(
                manifest_state.repository_id == Some(metadata.repository_id)
                    && manifest_state.timeline_id == Some(metadata.timeline_id)
                    && manifest_state.archive_epoch_id == Some(metadata.archive_epoch_id),
                "PITR base metadata identity does not match the manifest"
            );
            ensure!(
                manifest_state.predecessor_anchor == Some(metadata.boundary_anchor),
                "PITR base anchor does not match the manifest predecessor"
            );
            ensure!(
                manifest_state.wal_lane_count == metadata.lane_count(),
                "PITR base lane count does not match the manifest"
            );
            if manifest_state.wal_lane_count >= 2 {
                for lane_id in 0..manifest_state.wal_lane_count {
                    let expected_seg = manifest_state
                        .lane_boundaries
                        .get(&lane_id)
                        .map(|b| b.segment_id);
                    let expected_anchor = manifest_state
                        .lane_predecessor_anchors
                        .get(&lane_id)
                        .copied();
                    let actual = metadata.lane_boundaries.get(&lane_id).copied();
                    ensure!(
                        actual.is_some_and(|lb| {
                            Some(lb.boundary_segment_id) == expected_seg
                                && Some(lb.boundary_anchor) == expected_anchor
                        }),
                        "PITR base lane {lane_id} boundary does not match the manifest"
                    );
                }
            }
            match metadata.time_anchor {
                PitrBaseTimeAnchor::Indexed { .. } => {
                    ensure!(
                        manifest_state
                            .last_commit_anchor
                            .is_some_and(
                                |anchor| metadata.included_commit_ts == Some(anchor.commit_ts)
                            ),
                        "PITR indexed base commit high-water does not match the manifest"
                    )
                }
                PitrBaseTimeAnchor::Observed { commit_ts, .. } => ensure!(
                    metadata.included_commit_ts == commit_ts
                        && match (commit_ts, manifest_state.last_commit_anchor) {
                            (None, None) => true,
                            (Some(_), None) => true,
                            (Some(observed), Some(anchor)) => observed > anchor.commit_ts,
                            (None, Some(_)) => false,
                        },
                    "PITR observed base commit high-water does not match the manifest"
                ),
            }
            let expected = self
                .compatibility_digest
                .ok_or_else(|| anyhow::anyhow!("PITR base compatibility is not bound"))?;
            ensure!(
                metadata.compatibility_digest == expected,
                "PITR base compatibility does not match the manifest"
            );
            if let PitrBaseTimeAnchor::Indexed {
                segment_id,
                commit_ts,
                recorded_at,
                entry_digest,
            } = metadata.time_anchor
            {
                let anchor = manifest_state
                    .last_commit_anchor
                    .ok_or_else(|| anyhow::anyhow!("indexed PITR base has no manifest anchor"))?;
                ensure!(
                    (segment_id, commit_ts, recorded_at, entry_digest)
                        == (
                            anchor.segment_id,
                            anchor.commit_ts,
                            anchor.recorded_at,
                            anchor.entry_digest,
                        ),
                    "PITR indexed time anchor does not match the manifest"
                );
            }
            if let PitrBaseTimeAnchor::Observed { observed_at, .. } = metadata.time_anchor {
                ensure!(
                    metadata.base_recorded_at
                        == max(
                            manifest_state.last_recorded_at.unwrap_or(observed_at),
                            observed_at
                        ),
                    "PITR observed base time is not the canonical clamp"
                );
            }
        }
        metadata.validate()?;
        self.metadata = Some(metadata);
        self.observed_clamp_persisted = false;
        self.state = PitrBaseCaptureState::Captured;

        Ok(())
    }

    pub(crate) fn build_metadata(
        &self,
        boundary_anchor: PersistedChainAnchor,
        base_recorded_at: PersistedRecordedAt,
        time_anchor: PitrBaseTimeAnchor,
    ) -> Result<PitrBaseMetadata> {
        ensure!(
            self.state == PitrBaseCaptureState::AdmissionStopped,
            "PITR base metadata requires a stopped capture boundary"
        );
        let state = self
            .manifest_state
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR base manifest state is not bound"))?;
        let included_commit_ts = self
            .captured_commit_high_water
            .ok_or_else(|| anyhow::anyhow!("PITR base high-water is not captured"))?;
        let boundary_segment_id = self
            .boundary_segment_id
            .ok_or_else(|| anyhow::anyhow!("PITR base boundary is missing"))?;
        let lane_boundaries = if state.wal_lane_count >= 2 {
            let mut map = BTreeMap::new();
            for lane_id in 0..state.wal_lane_count {
                let seg_id = state
                    .lane_boundaries
                    .get(&lane_id)
                    .ok_or_else(|| {
                        anyhow::anyhow!("PITR base manifest is missing lane {lane_id} boundary")
                    })?
                    .segment_id;
                let anchor = state
                    .lane_predecessor_anchors
                    .get(&lane_id)
                    .copied()
                    .ok_or_else(|| {
                        anyhow::anyhow!("PITR base manifest is missing lane {lane_id} predecessor")
                    })?;
                map.insert(
                    lane_id,
                    PitrBaseLaneBoundary {
                        boundary_segment_id: seg_id,
                        boundary_anchor: anchor,
                    },
                );
            }
            map
        } else {
            BTreeMap::new()
        };
        let metadata = PitrBaseMetadata {
            repository_id: state
                .repository_id
                .ok_or_else(|| anyhow::anyhow!("PITR base repository identity is missing"))?,
            timeline_id: state
                .timeline_id
                .ok_or_else(|| anyhow::anyhow!("PITR base timeline identity is missing"))?,
            archive_epoch_id: state
                .archive_epoch_id
                .ok_or_else(|| anyhow::anyhow!("PITR base archive epoch is missing"))?,
            included_commit_ts,
            boundary_segment_id,
            boundary_anchor,
            lane_boundaries,
            base_recorded_at,
            time_anchor,
            wal_replay_version: PITR_BASE_WAL_REPLAY_VERSION,
            compatibility_digest: self
                .compatibility_digest
                .ok_or_else(|| anyhow::anyhow!("PITR base compatibility is missing"))?,
        };
        metadata.validate()?;

        Ok(metadata)
    }

    pub(crate) fn publish(&mut self) -> Result<()> {
        ensure!(
            self.state == PitrBaseCaptureState::Captured,
            "PITR base cannot publish before capture"
        );
        self.state = PitrBaseCaptureState::Published;

        Ok(())
    }

    pub(crate) fn abort_capture(
        &mut self,
        admission: &mut SealBoundaryCoordinator,
        sequencer: &LsmMvccInner,
    ) -> Result<()> {
        ensure!(
            matches!(
                self.state,
                PitrBaseCaptureState::AdmissionStopped | PitrBaseCaptureState::Captured
            ),
            "PITR base abort is not available after publication"
        );
        admission.abort_base_admission(sequencer)?;
        self.state = PitrBaseCaptureState::AdmissionOpen;
        self.boundary_segment_id = None;
        self.captured_commit_high_water = None;
        self.boundary_generation = None;
        self.manifest_state = None;
        self.compatibility_digest = None;
        self.observed_clamp_persisted = false;
        self.metadata = None;

        Ok(())
    }

    pub(crate) fn release_admission(&mut self) -> Result<PublishedBaseReceipt> {
        ensure!(
            self.state == PitrBaseCaptureState::Published,
            "PITR base admission cannot resume before publication"
        );
        if matches!(
            self.metadata.as_ref().map(|metadata| metadata.time_anchor),
            Some(PitrBaseTimeAnchor::Observed { .. })
        ) {
            ensure!(
                self.observed_clamp_persisted,
                "PITR observed base clock clamp is not durable"
            );
        }
        let metadata = self
            .metadata
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR base metadata is missing"))?;
        let receipt = PublishedBaseReceipt {
            timeline_id: metadata.timeline_id,
            archive_epoch_id: metadata.archive_epoch_id,
            segment_id: metadata.boundary_segment_id,
            generation: self
                .boundary_generation
                .ok_or_else(|| anyhow::anyhow!("PITR base boundary generation is missing"))?,
        };
        self.state = PitrBaseCaptureState::AdmissionOpen;
        self.boundary_segment_id = None;
        self.captured_commit_high_water = None;
        self.boundary_generation = None;
        self.manifest_state = None;
        self.compatibility_digest = None;
        self.metadata = None;
        self.observed_clamp_persisted = false;

        Ok(receipt)
    }

    pub(crate) fn confirm_observed_clamp_persisted(
        &mut self,
        persisted_manifest_state: PitrState,
    ) -> Result<()> {
        ensure!(
            self.state == PitrBaseCaptureState::Published,
            "PITR base clamp confirmation requires publication"
        );
        let metadata = self
            .metadata
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR base metadata is missing"))?;
        let PitrBaseTimeAnchor::Observed { observed_at, .. } = metadata.time_anchor else {
            return Err(anyhow::anyhow!(
                "PITR indexed base does not need a clock clamp"
            ));
        };
        let persisted = replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(
            persisted_manifest_state,
        ))])?;
        let current = self
            .manifest_state
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR base manifest state is missing"))?;
        ensure!(
            persisted.repository_id == current.repository_id
                && persisted.timeline_id == current.timeline_id
                && persisted.archive_epoch_id == current.archive_epoch_id,
            "PITR persisted clamp changes the manifest identity"
        );
        ensure!(
            persisted.last_recorded_at
                == Some(max(
                    current.last_recorded_at.unwrap_or(observed_at),
                    observed_at
                )),
            "PITR persisted clamp is not the exact monotonic update"
        );
        let mut expected = current.clone();
        expected.last_recorded_at = persisted.last_recorded_at;
        ensure!(
            persisted == expected,
            "PITR persisted clamp changes unrelated manifest state"
        );
        self.manifest_state = Some(persisted);
        self.observed_clamp_persisted = true;

        Ok(())
    }

    pub(crate) fn state(&self) -> PitrBaseCaptureState {
        self.state
    }

    pub(crate) fn metadata(&self) -> Option<&PitrBaseMetadata> {
        self.metadata.as_ref()
    }

    pub(crate) fn manifest_state(&self) -> Option<&PitrState> {
        self.manifest_state.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mvcc::LsmMvccInner;
    use crate::pitr::backpressure::{PitrSpoolAccountant, SealBoundaryCoordinator};
    use crate::pitr::manifest::{PersistedCommitAnchor, PitrManifestRecord, replay_pitr_records};
    use std::sync::Arc;

    fn metadata() -> PitrBaseMetadata {
        PitrBaseMetadata {
            repository_id: [1; 16],
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            included_commit_ts: None,
            boundary_segment_id: 9,
            boundary_anchor: PersistedChainAnchor::Segment {
                segment_id: 8,
                wal_digest: [4; 32],
                seal_digest: [5; 32],
            },
            lane_boundaries: BTreeMap::new(),
            base_recorded_at: PersistedRecordedAt {
                secs: 10,
                nanos: 11,
            },
            time_anchor: PitrBaseTimeAnchor::Indexed {
                segment_id: 8,
                commit_ts: 7,
                recorded_at: PersistedRecordedAt {
                    secs: 10,
                    nanos: 11,
                },
                entry_digest: [6; 32],
            },
            wal_replay_version: PITR_BASE_WAL_REPLAY_VERSION,
            compatibility_digest: [6; 32],
        }
    }

    fn manifest_state() -> PitrState {
        let mut state = replay_pitr_records([
            PitrManifestRecord::EnableIntent {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: crate::pitr::manifest::PersistedPitrConfig {
                    archive_interval_ms: 1000,
                    max_segment_bytes: 4096,
                    max_unarchived_bytes: 8192,
                    max_source_spool_bytes: 16384,
                },
            },
            PitrManifestRecord::EnableComplete {
                active_segment_id: 9,
            },
        ])
        .unwrap();
        state.predecessor_anchor = Some(metadata().boundary_anchor);
        let recorded_at = PersistedRecordedAt {
            secs: 10,
            nanos: 11,
        };
        state.last_recorded_at = Some(recorded_at);
        state.last_commit_anchor = Some(PersistedCommitAnchor {
            segment_id: 8,
            commit_ts: 7,
            recorded_at,
            entry_digest: [6; 32],
        });

        state
    }

    #[test]
    fn base_capture_requires_durable_ordering() {
        let mut coordinator = PitrBaseCaptureCoordinator::default();
        assert!(coordinator.publish().is_err());
        assert!(coordinator.capture(metadata()).is_err());
        coordinator.bind_manifest_state(manifest_state()).unwrap();
        coordinator.stop_admission(9).unwrap();
        let mut captured = metadata();
        captured.included_commit_ts = Some(7);
        coordinator.capture(captured).unwrap();
        assert_eq!(coordinator.state(), PitrBaseCaptureState::Captured);
        assert!(coordinator.release_admission().is_err());
        coordinator.publish().unwrap();
        coordinator.release_admission().unwrap();
        assert_eq!(coordinator.state(), PitrBaseCaptureState::AdmissionOpen);
        assert!(coordinator.metadata().is_none());
        assert!(coordinator.compatibility_digest.is_none());
        assert!(coordinator.captured_commit_high_water.is_none());
    }

    #[test]
    fn base_capture_rejects_boundary_and_identity_mismatches() {
        let mut coordinator = PitrBaseCaptureCoordinator::default();
        coordinator.bind_manifest_state(manifest_state()).unwrap();
        coordinator.stop_admission(9).unwrap();
        let mut wrong_boundary = metadata();
        wrong_boundary.boundary_segment_id = 10;
        assert!(coordinator.capture(wrong_boundary).is_err());
        let mut wrong_anchor = metadata();
        wrong_anchor.boundary_anchor = PersistedChainAnchor::Genesis {
            archive_epoch_id: [8; 16],
        };
        assert!(coordinator.capture(wrong_anchor).is_err());
        assert_eq!(coordinator.state(), PitrBaseCaptureState::AdmissionStopped);
    }

    #[test]
    fn base_metadata_builder_binds_captured_boundary_and_anchor() {
        let mut coordinator = PitrBaseCaptureCoordinator::default();
        coordinator.bind_manifest_state(manifest_state()).unwrap();
        coordinator.stop_admission(9).unwrap();
        let expected = metadata();
        let built = coordinator
            .build_metadata(
                expected.boundary_anchor,
                expected.base_recorded_at,
                expected.time_anchor,
            )
            .unwrap();
        assert_eq!(built.boundary_segment_id, 9);
        assert_eq!(built.included_commit_ts, Some(7));
        coordinator.capture(built).unwrap();
    }

    #[test]
    fn base_metadata_rejects_invalid_replay_version_and_time() {
        let mut invalid = metadata();
        invalid.wal_replay_version = 4;
        assert!(invalid.validate().is_err());
        invalid = metadata();
        invalid.base_recorded_at.nanos = 1_000_000_000;
        assert!(invalid.validate().is_err());
        invalid = metadata();
        invalid.compatibility_digest = [0; 32];
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn bound_capture_rejects_manifest_identity_or_anchor_mismatch() {
        let mut coordinator = PitrBaseCaptureCoordinator::default();
        coordinator.bind_manifest_state(manifest_state()).unwrap();
        coordinator.stop_admission(9).unwrap();
        let mut wrong_identity = metadata();
        wrong_identity.archive_epoch_id = [8; 16];
        assert!(coordinator.capture(wrong_identity).is_err());
        let mut wrong_anchor = metadata();
        wrong_anchor.boundary_anchor = PersistedChainAnchor::Segment {
            segment_id: 9,
            wal_digest: [7; 32],
            seal_digest: [7; 32],
        };
        assert!(coordinator.capture(wrong_anchor).is_err());
        let mut compatibility_bound = PitrBaseCaptureCoordinator::default();
        compatibility_bound
            .bind_manifest_state_with_compatibility(manifest_state(), [9; 32])
            .unwrap();
        compatibility_bound.stop_admission(9).unwrap();
        assert!(compatibility_bound.capture(metadata()).is_err());
        assert_eq!(coordinator.state(), PitrBaseCaptureState::AdmissionStopped);
    }

    #[test]
    fn bound_capture_rejects_commit_high_water_mismatch() {
        let mut coordinator = PitrBaseCaptureCoordinator::default();
        coordinator.bind_manifest_state(manifest_state()).unwrap();
        coordinator.stop_admission(9).unwrap();
        let mut excessive = metadata();
        excessive.included_commit_ts = Some(8);
        assert!(coordinator.capture(excessive).is_err());

        let mut missing = metadata();
        missing.included_commit_ts = None;
        assert!(coordinator.capture(missing).is_err());
    }

    #[test]
    fn bound_capture_rejects_recorded_time_regression() {
        let mut coordinator = PitrBaseCaptureCoordinator::default();
        coordinator.bind_manifest_state(manifest_state()).unwrap();
        coordinator.stop_admission(9).unwrap();
        let mut regressed = metadata();
        regressed.included_commit_ts = Some(7);
        regressed.base_recorded_at = PersistedRecordedAt {
            secs: 10,
            nanos: 10,
        };
        assert!(coordinator.capture(regressed).is_err());
    }

    #[test]
    fn observed_and_indexed_time_anchors_round_trip_and_bind() {
        let mut observed = metadata();
        observed.included_commit_ts = None;
        observed.time_anchor = PitrBaseTimeAnchor::Observed {
            commit_ts: None,
            observed_at: observed.base_recorded_at,
        };
        let encoded = serde_json::to_vec(&observed).unwrap();
        let decoded: PitrBaseMetadata = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded, observed);

        let mut coordinator = PitrBaseCaptureCoordinator::default();
        coordinator.bind_manifest_state(manifest_state()).unwrap();
        coordinator.stop_admission(9).unwrap();
        let mut wrong_kind = metadata();
        wrong_kind.included_commit_ts = Some(7);
        wrong_kind.time_anchor = PitrBaseTimeAnchor::Observed {
            commit_ts: Some(7),
            observed_at: wrong_kind.base_recorded_at,
        };
        assert!(coordinator.capture(wrong_kind).is_err());
        let mut greater_observed = metadata();
        greater_observed.included_commit_ts = Some(8);
        greater_observed.time_anchor = PitrBaseTimeAnchor::Observed {
            commit_ts: Some(8),
            observed_at: greater_observed.base_recorded_at,
        };
        assert!(coordinator.capture(greater_observed).is_err());

        let mut lower_observed = metadata();
        lower_observed.included_commit_ts = Some(6);
        lower_observed.time_anchor = PitrBaseTimeAnchor::Observed {
            commit_ts: Some(6),
            observed_at: lower_observed.base_recorded_at,
        };
        assert!(coordinator.capture(lower_observed).is_err());
    }

    #[test]
    fn failed_compatibility_binding_is_atomic() {
        let mut coordinator = PitrBaseCaptureCoordinator::default();
        assert!(
            coordinator
                .bind_manifest_state_with_compatibility(manifest_state(), [0; 32])
                .is_err()
        );
        assert_eq!(coordinator.state(), PitrBaseCaptureState::AdmissionOpen);
        assert!(coordinator.stop_admission(9).is_err());
    }

    #[test]
    fn observed_base_persists_clock_clamp_before_release() {
        let mut state = manifest_state();
        state.last_recorded_at = None;
        state.last_commit_anchor = None;
        let mut coordinator = PitrBaseCaptureCoordinator::default();
        coordinator.bind_manifest_state(state).unwrap();
        coordinator.stop_admission(9).unwrap();
        let mut observed = metadata();
        observed.included_commit_ts = None;
        observed.base_recorded_at = PersistedRecordedAt { secs: 20, nanos: 0 };
        observed.time_anchor = PitrBaseTimeAnchor::Observed {
            commit_ts: None,
            observed_at: observed.base_recorded_at,
        };
        coordinator.capture(observed).unwrap();
        coordinator.publish().unwrap();
        assert!(coordinator.release_admission().is_err());
        let mut persisted = coordinator.manifest_state().unwrap().clone();
        persisted.last_recorded_at = Some(PersistedRecordedAt { secs: 20, nanos: 0 });
        coordinator
            .confirm_observed_clamp_persisted(persisted)
            .unwrap();
        assert_eq!(
            coordinator.manifest_state().unwrap().last_recorded_at,
            Some(PersistedRecordedAt { secs: 20, nanos: 0 })
        );
        coordinator.release_admission().unwrap();
    }

    #[test]
    fn observed_clamp_rejects_unrelated_manifest_changes() {
        let mut state = manifest_state();
        state.last_recorded_at = None;
        state.last_commit_anchor = None;
        let mut coordinator = PitrBaseCaptureCoordinator::default();
        coordinator.bind_manifest_state(state).unwrap();
        coordinator.stop_admission(9).unwrap();
        let mut observed = metadata();
        observed.included_commit_ts = None;
        observed.base_recorded_at = PersistedRecordedAt { secs: 20, nanos: 0 };
        observed.time_anchor = PitrBaseTimeAnchor::Observed {
            commit_ts: None,
            observed_at: observed.base_recorded_at,
        };
        coordinator.capture(observed).unwrap();
        coordinator.publish().unwrap();
        let mut unrelated = coordinator.manifest_state().unwrap().clone();
        unrelated.last_recorded_at = Some(PersistedRecordedAt { secs: 20, nanos: 0 });
        unrelated.next_segment_id += 1;
        assert!(
            coordinator
                .confirm_observed_clamp_persisted(unrelated)
                .is_err()
        );
    }

    #[test]
    fn observed_clock_rollback_is_clamped_at_persisted_high_water() {
        let mut state = manifest_state();
        state.last_commit_anchor = None;
        let mut coordinator = PitrBaseCaptureCoordinator::default();
        coordinator.bind_manifest_state(state).unwrap();
        coordinator
            .stop_admission_at(CapturedBaseBoundary::for_test(9, Some(6)))
            .unwrap();
        let mut observed = metadata();
        observed.included_commit_ts = Some(6);
        observed.base_recorded_at = PersistedRecordedAt {
            secs: 10,
            nanos: 11,
        };
        observed.time_anchor = PitrBaseTimeAnchor::Observed {
            commit_ts: Some(6),
            observed_at: PersistedRecordedAt { secs: 9, nanos: 0 },
        };
        coordinator.capture(observed).unwrap();
        coordinator.publish().unwrap();
        let persisted = coordinator.manifest_state().unwrap().clone();
        coordinator
            .confirm_observed_clamp_persisted(persisted)
            .unwrap();
        coordinator.release_admission().unwrap();
    }

    #[test]
    fn observed_capture_rejects_over_clamped_time() {
        let mut state = manifest_state();
        state.last_commit_anchor = None;
        let mut coordinator = PitrBaseCaptureCoordinator::default();
        coordinator.bind_manifest_state(state).unwrap();
        coordinator
            .stop_admission_at(CapturedBaseBoundary::for_test(9, Some(6)))
            .unwrap();
        let mut observed = metadata();
        observed.included_commit_ts = Some(6);
        observed.base_recorded_at = PersistedRecordedAt { secs: 20, nanos: 0 };
        observed.time_anchor = PitrBaseTimeAnchor::Observed {
            commit_ts: Some(6),
            observed_at: PersistedRecordedAt { secs: 9, nanos: 0 },
        };
        assert!(coordinator.capture(observed).is_err());
    }

    #[test]
    fn indexed_base_survives_a_later_global_clock_clamp() {
        let mut state = manifest_state();
        state.last_recorded_at = Some(PersistedRecordedAt { secs: 20, nanos: 0 });
        let mut coordinator = PitrBaseCaptureCoordinator::default();
        coordinator.bind_manifest_state(state).unwrap();
        coordinator.stop_admission(9).unwrap();
        let mut indexed = metadata();
        indexed.included_commit_ts = Some(7);
        coordinator.capture(indexed).unwrap();
    }

    #[test]
    fn observed_base_accepts_only_unindexed_commit_above_manifest_anchor() {
        let mut coordinator = PitrBaseCaptureCoordinator::default();
        coordinator.bind_manifest_state(manifest_state()).unwrap();
        coordinator
            .stop_admission_at(CapturedBaseBoundary::for_test(9, Some(8)))
            .unwrap();
        let mut newer = metadata();
        newer.included_commit_ts = Some(8);
        newer.base_recorded_at = PersistedRecordedAt { secs: 11, nanos: 0 };
        newer.time_anchor = PitrBaseTimeAnchor::Observed {
            commit_ts: Some(8),
            observed_at: newer.base_recorded_at,
        };
        coordinator.capture(newer).unwrap();

        for commit_ts in [6, 7] {
            let mut coordinator = PitrBaseCaptureCoordinator::default();
            coordinator.bind_manifest_state(manifest_state()).unwrap();
            coordinator
                .stop_admission_at(CapturedBaseBoundary::for_test(9, Some(commit_ts)))
                .unwrap();
            let mut invalid = metadata();
            invalid.included_commit_ts = Some(commit_ts);
            invalid.time_anchor = PitrBaseTimeAnchor::Observed {
                commit_ts: Some(commit_ts),
                observed_at: invalid.base_recorded_at,
            };
            assert!(coordinator.capture(invalid).is_err());
        }
    }

    #[test]
    fn capture_consumes_boundary_issued_by_admission_owner() {
        let accounting = Arc::new(PitrSpoolAccountant::new(100, 100, 20).unwrap());
        let mut admission = SealBoundaryCoordinator::new(accounting);
        let sequencer = LsmMvccInner::new(7);
        admission.stop_admission_for_base(9, &sequencer).unwrap();
        let boundary = admission.issue_base_boundary([2; 16], [3; 16], 9).unwrap();

        let mut coordinator = PitrBaseCaptureCoordinator::default();
        coordinator.bind_manifest_state(manifest_state()).unwrap();
        coordinator.stop_admission_at(boundary).unwrap();
        for forged in [6, 8] {
            let mut invalid = metadata();
            invalid.included_commit_ts = Some(forged);
            invalid.time_anchor = PitrBaseTimeAnchor::Observed {
                commit_ts: Some(forged),
                observed_at: invalid.base_recorded_at,
            };
            assert!(coordinator.capture(invalid).is_err());
        }
        let mut captured = metadata();
        captured.included_commit_ts = Some(7);
        coordinator.capture(captured).unwrap();
        coordinator.publish().unwrap();
        let receipt = coordinator.release_admission().unwrap();
        admission.publish_sealed_boundary(9).unwrap();
        admission
            .release_base_admission(&sequencer, receipt)
            .unwrap();
        assert!(sequencer.reserve_commit_ts().is_ok());
    }

    #[test]
    fn failed_capture_can_abort_and_reopen_both_admission_gates() {
        let accounting = Arc::new(PitrSpoolAccountant::new(100, 100, 20).unwrap());
        let mut admission = SealBoundaryCoordinator::new(Arc::clone(&accounting));
        let sequencer = LsmMvccInner::new(7);
        admission.stop_admission_for_base(9, &sequencer).unwrap();
        let boundary = admission.issue_base_boundary([2; 16], [3; 16], 9).unwrap();
        let mut coordinator = PitrBaseCaptureCoordinator::default();
        coordinator.bind_manifest_state(manifest_state()).unwrap();
        coordinator.stop_admission_at(boundary).unwrap();
        let mut invalid = metadata();
        invalid.included_commit_ts = Some(8);
        assert!(coordinator.capture(invalid).is_err());
        coordinator
            .abort_capture(&mut admission, &sequencer)
            .unwrap();
        assert_eq!(coordinator.state(), PitrBaseCaptureState::AdmissionOpen);
        assert_eq!(
            admission.state(),
            crate::pitr::backpressure::SealBoundaryState::AdmissionOpen
        );
        assert!(sequencer.reserve_commit_ts().is_ok());
        assert!(accounting.reserve_batch(1, 1).is_ok());
    }

    #[test]
    fn compatibility_digest_binds_value_separation_and_its_format_version() {
        let plain = pitr_base_compatibility_digest(false, false);
        let with_vlog = pitr_base_compatibility_digest(false, true);
        assert_ne!(plain, with_vlog);
        assert_ne!(pitr_base_compatibility_digest(true, false), plain);
        assert_eq!(plain, pitr_base_compatibility_digest(false, false));

        let mut expected = Sha256::new();
        expected.update(b"TOYKV-PITR-COMPATIBILITY-V1");
        expected.update(crate::manifest::MANIFEST_FORMAT_VERSION.to_be_bytes());
        expected.update([0]);
        expected.update([1]);
        expected.update(crate::vlog::VLOG_FORMAT_VERSION.to_be_bytes());
        let expected: [u8; 32] = expected.finalize().into();
        assert_eq!(
            with_vlog, expected,
            "the value-separation branch must include VLOG_FORMAT_VERSION"
        );
    }

    #[test]
    fn multi_lane_base_metadata_validation_and_legacy_lane0_decode() {
        let single = metadata();
        let single_json = serde_json::to_value(&single).unwrap();
        assert!(
            single_json.get("lane_boundaries").is_none(),
            "single-lane PitrBaseMetadata must omit lane_boundaries for wire compatibility"
        );
        let decoded_legacy: PitrBaseMetadata = serde_json::from_value(single_json).unwrap();
        assert_eq!(decoded_legacy.lane_count(), 1);
        assert!(decoded_legacy.lane_boundaries.is_empty());
        assert_eq!(
            decoded_legacy.lane_boundary(0),
            Some(PitrBaseLaneBoundary {
                boundary_segment_id: single.boundary_segment_id,
                boundary_anchor: single.boundary_anchor,
            })
        );
        assert_eq!(decoded_legacy.lane_boundary(1), None);

        // Multi-lane base where sibling lane 1 has a lower boundary_segment_id than lane 0
        // and the indexed time anchor comes from a sibling lane segment < lane 0 boundary.
        let mut multi = PitrBaseMetadata {
            repository_id: [1; 16],
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            included_commit_ts: Some(15),
            boundary_segment_id: 10,
            boundary_anchor: PersistedChainAnchor::Segment {
                segment_id: 8,
                wal_digest: [4; 32],
                seal_digest: [5; 32],
            },
            lane_boundaries: BTreeMap::from([
                (
                    0,
                    PitrBaseLaneBoundary {
                        boundary_segment_id: 10,
                        boundary_anchor: PersistedChainAnchor::Segment {
                            segment_id: 8,
                            wal_digest: [4; 32],
                            seal_digest: [5; 32],
                        },
                    },
                ),
                (
                    1,
                    PitrBaseLaneBoundary {
                        boundary_segment_id: 7,
                        boundary_anchor: PersistedChainAnchor::Segment {
                            segment_id: 5,
                            wal_digest: [6; 32],
                            seal_digest: [7; 32],
                        },
                    },
                ),
            ]),
            base_recorded_at: PersistedRecordedAt { secs: 10, nanos: 0 },
            time_anchor: PitrBaseTimeAnchor::Indexed {
                segment_id: 5,
                commit_ts: 15,
                recorded_at: PersistedRecordedAt { secs: 10, nanos: 0 },
                entry_digest: [8; 32],
            },
            wal_replay_version: PITR_BASE_WAL_REPLAY_VERSION,
            compatibility_digest: [9; 32],
        };
        multi.validate().unwrap();
        assert_eq!(multi.lane_count(), 2);
        let roundtrip: PitrBaseMetadata =
            serde_json::from_slice(&serde_json::to_vec(&multi).unwrap()).unwrap();
        assert_eq!(roundtrip, multi);

        // Negative: single-entry lane_boundaries map is invalid.
        let mut one_lane = multi.clone();
        one_lane.lane_boundaries.remove(&1);
        assert!(one_lane.validate().is_err());

        // Negative: gap in lane IDs.
        let mut gapped = multi.clone();
        let lane1 = gapped.lane_boundaries.remove(&1).unwrap();
        gapped.lane_boundaries.insert(2, lane1);
        assert!(gapped.validate().is_err());

        // Negative: lane 0 mismatch with primary boundary fields.
        let mut mismatch = multi.clone();
        mismatch
            .lane_boundaries
            .get_mut(&0)
            .unwrap()
            .boundary_segment_id = 11;
        assert!(mismatch.validate().is_err());

        // Negative: duplicate boundary_segment_id across lanes.
        let mut dup_seg = multi.clone();
        dup_seg
            .lane_boundaries
            .get_mut(&1)
            .unwrap()
            .boundary_segment_id = 10;
        assert!(dup_seg.validate().is_err());

        // Negative: duplicate predecessor segment_id across lanes.
        let mut dup_pred = multi.clone();
        dup_pred
            .lane_boundaries
            .get_mut(&1)
            .unwrap()
            .boundary_anchor = PersistedChainAnchor::Segment {
            segment_id: 8,
            wal_digest: [6; 32],
            seal_digest: [7; 32],
        };
        assert!(dup_pred.validate().is_err());

        // Negative: wrong epoch on genesis anchor.
        multi.lane_boundaries.get_mut(&1).unwrap().boundary_anchor =
            PersistedChainAnchor::Genesis {
                archive_epoch_id: [99; 16],
            };
        assert!(multi.validate().is_err());
    }
}
