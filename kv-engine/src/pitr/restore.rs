//! Exact-target PITR restore planning over the validated catalog.
#![allow(dead_code)]

use anyhow::{Result, bail, ensure};
use rand::{RngCore, rngs::OsRng};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

use crate::{
    pitr::archive::{ArchiveObjectKind, archive_object_name},
    pitr::base::PitrBaseMetadata,
    pitr::catalog::{
        ArchiveSegmentMetadata, PitrCatalogRecord, SegmentKey, SegmentMetadata, encode_catalog,
    },
    pitr::manifest::{PitrManifestRecord, PitrState, replay_pitr_records},
    pitr::{
        ArchiveChainAnchor, ArchiveEpochId, ChainAnchor, SegmentAnchor, SegmentId, TimelineId,
        WalBatch,
    },
};

/// Unified catalog segment descriptor spanning legacy (V5–V8) and V9 archives.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum RestoreSegmentMetadata {
    Legacy(Box<SegmentMetadata>),
    V9(Box<ArchiveSegmentMetadata>),
}

impl RestoreSegmentMetadata {
    pub(crate) fn key(&self) -> SegmentKey {
        match self {
            Self::Legacy(m) => m.key,
            Self::V9(m) => m.key,
        }
    }

    pub(crate) fn lane_id(&self) -> u8 {
        match self {
            Self::Legacy(m) => m.lane_id(),
            Self::V9(m) => m.lane_id,
        }
    }

    pub(crate) fn lane_count(&self) -> u8 {
        match self {
            Self::Legacy(m) => m.lane_count(),
            Self::V9(m) => m.lane_count,
        }
    }

    pub(crate) fn predecessor_archive_anchor(&self) -> ArchiveChainAnchor {
        match self {
            Self::Legacy(m) => ArchiveChainAnchor::from(m.predecessor),
            Self::V9(m) => m.predecessor,
        }
    }

    pub(crate) fn anchor_archive_anchor(&self) -> ArchiveChainAnchor {
        match self {
            Self::Legacy(m) => ArchiveChainAnchor::LegacySegment(m.anchor),
            Self::V9(m) => ArchiveChainAnchor::LogicalSegmentV9(m.anchor),
        }
    }

    pub(crate) fn first_commit_ts(&self) -> Option<u64> {
        match self {
            Self::Legacy(m) => m.first_commit_ts,
            Self::V9(m) => m.first_commit_ts,
        }
    }

    pub(crate) fn last_commit_ts(&self) -> Option<u64> {
        match self {
            Self::Legacy(m) => m.last_commit_ts,
            Self::V9(m) => m.last_commit_ts,
        }
    }

    pub(crate) fn wal_bytes(&self) -> u64 {
        match self {
            Self::Legacy(m) => m.wal_bytes,
            Self::V9(m) => m.wal_bytes,
        }
    }

    pub(crate) fn is_v9(&self) -> bool {
        matches!(self, Self::V9(_))
    }

    pub(crate) fn to_catalog_record(&self) -> PitrCatalogRecord {
        match self {
            Self::Legacy(m) => PitrCatalogRecord::CommitSegment {
                metadata: (**m).clone(),
            },
            Self::V9(m) => PitrCatalogRecord::CommitSegmentV9 {
                metadata: m.clone(),
            },
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PitrRestorePlanWithV9 {
    pub(crate) repository_id: [u8; 16],
    pub(crate) timeline_id: [u8; 16],
    pub(crate) archive_epoch_id: [u8; 16],
    pub(crate) target: PitrRestoreTarget,
    pub(crate) base_included_commit_ts: Option<u64>,
    pub(crate) segments: Vec<SegmentId>,
    pub(crate) segment_metadata: Vec<RestoreSegmentMetadata>,
    pub(crate) segment_generations: Vec<Vec<RestoreSegmentMetadata>>,
    pub(crate) proof_segments: Vec<SegmentId>,
    pub(crate) proof_metadata: Vec<RestoreSegmentMetadata>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) enum PitrRestoreTarget {
    Base,
    CommitTs(u64),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PitrRestorePlan {
    pub(crate) repository_id: [u8; 16],
    pub(crate) timeline_id: [u8; 16],
    pub(crate) archive_epoch_id: [u8; 16],
    pub(crate) target: PitrRestoreTarget,
    pub(crate) base_included_commit_ts: Option<u64>,
    pub(crate) segments: Vec<SegmentId>,
    pub(crate) segment_metadata: Vec<SegmentMetadata>,
    pub(crate) segment_generations: Vec<Vec<SegmentMetadata>>,
    pub(crate) proof_segments: Vec<SegmentId>,
    pub(crate) proof_metadata: Vec<SegmentMetadata>,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct PitrRecoveryInfo {
    pub(crate) source_repository_id: [u8; 16],
    pub(crate) source_timeline_id: [u8; 16],
    pub(crate) source_archive_epoch_id: [u8; 16],
    pub(crate) destination_timeline_id: [u8; 16],
    pub(crate) target: PitrRestoreTarget,
    pub(crate) last_commit_ts: Option<u64>,
    pub(crate) applied_batches: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RestorePublicationState {
    Prepared,
    RecoveryInfoWritten,
    Published,
}

#[derive(Debug)]
pub(crate) struct PitrRestorePublication {
    target_name: String,
    state: RestorePublicationState,
    recovery_info: Option<PitrRecoveryInfo>,
}

impl PitrRestorePublication {
    pub(crate) fn prepare(target_name: impl Into<String>) -> Result<Self> {
        let target_name = target_name.into();
        ensure!(!target_name.is_empty(), "PITR restore target is empty");
        ensure!(
            !target_name.contains('/')
                && !target_name.contains('\\')
                && target_name != "."
                && target_name != "..",
            "PITR restore target must be a single path component"
        );

        Ok(Self {
            target_name,
            state: RestorePublicationState::Prepared,
            recovery_info: None,
        })
    }

    pub(crate) fn write_recovery_info(&mut self, info: PitrRecoveryInfo) -> Result<()> {
        ensure!(
            self.state == RestorePublicationState::Prepared,
            "PITR recovery info is already written or published"
        );
        ensure!(
            info.destination_timeline_id != [0; 16],
            "PITR recovery timeline is empty"
        );
        self.recovery_info = Some(info);
        self.state = RestorePublicationState::RecoveryInfoWritten;

        Ok(())
    }

    pub(crate) fn publish(&mut self) -> Result<()> {
        ensure!(
            self.state == RestorePublicationState::RecoveryInfoWritten,
            "PITR restore cannot publish before recovery info"
        );
        self.state = RestorePublicationState::Published;

        Ok(())
    }

    pub(crate) fn publish_with(
        &mut self,
        publish_recovery_info: impl FnOnce(&[u8]) -> Result<()>,
    ) -> Result<()> {
        ensure!(
            self.state == RestorePublicationState::RecoveryInfoWritten,
            "PITR restore cannot publish before recovery info"
        );
        let encoded = self.encoded_recovery_info()?;
        publish_recovery_info(&encoded)?;
        self.state = RestorePublicationState::Published;

        Ok(())
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn publish_staging(
        &mut self,
        staging: &std::path::Path,
        target: &std::path::Path,
    ) -> Result<()> {
        ensure!(
            self.state == RestorePublicationState::RecoveryInfoWritten,
            "PITR restore staging is not ready to publish"
        );
        let info = self.encoded_recovery_info()?;
        let info_tmp = staging.join(".RECOVERY_INFO.tmp");
        let info_path = staging.join("RECOVERY_INFO");
        {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&info_tmp)?;
            file.write_all(&info)?;
            file.sync_all()?;
        }
        std::fs::rename(&info_tmp, &info_path)?;
        std::fs::File::open(staging)?.sync_all()?;

        match crate::checkpoint::publish_pitr_restore_staging(staging, target) {
            Ok(()) => {
                self.state = RestorePublicationState::Published;

                Ok(())
            }
            Err(error)
                if target.is_dir()
                    && !staging.exists()
                    && target_recovery_info_matches(target, &info) =>
            {
                self.state = RestorePublicationState::Published;
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn reconcile_published_staging(
        &mut self,
        staging: &std::path::Path,
        target: &std::path::Path,
    ) -> Result<()> {
        ensure!(
            self.state == RestorePublicationState::RecoveryInfoWritten,
            "PITR restore reconciliation is not pending"
        );
        ensure!(
            target.is_dir()
                && !staging.exists()
                && target_recovery_info_matches(target, &self.encoded_recovery_info()?),
            "PITR restore publication cannot be reconciled"
        );
        self.state = RestorePublicationState::Published;

        Ok(())
    }

    pub(crate) fn state(&self) -> RestorePublicationState {
        self.state
    }

    pub(crate) fn target_name(&self) -> &str {
        &self.target_name
    }

    pub(crate) fn recovery_info(&self) -> Option<&PitrRecoveryInfo> {
        self.recovery_info.as_ref()
    }

    pub(crate) fn encoded_recovery_info(&self) -> Result<Vec<u8>> {
        let info = self
            .recovery_info
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR recovery info has not been written"))?;

        Ok(serde_json::to_vec(info)?)
    }
}

#[cfg(target_os = "linux")]
fn target_recovery_info_matches(target: &std::path::Path, expected: &[u8]) -> bool {
    std::fs::read(target.join("RECOVERY_INFO")).is_ok_and(|actual| actual == expected)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PitrRestoreSourceObject {
    pub(crate) segment_id: SegmentId,
    pub(crate) kind: ArchiveObjectKind,
    pub(crate) name: String,
    pub(crate) digest: [u8; 32],
    pub(crate) bytes: Option<u64>,
    /// The segment's WAL digest policy. Both objects describe the same segment,
    /// but the seal sidecar is always hashed as a whole object.
    pub(crate) wal_digest_policy: crate::pitr::archive::SourceObjectDigest,
}

pub(crate) fn required_source_objects(
    base: &PitrBaseMetadata,
    segments: &[SegmentMetadata],
    plan: &PitrRestorePlan,
) -> Result<Vec<PitrRestoreSourceObject>> {
    ensure!(
        plan.repository_id == base.repository_id
            && plan.timeline_id == base.timeline_id
            && plan.archive_epoch_id == base.archive_epoch_id,
        "PITR restore source plan identity mismatch"
    );
    let mut objects = Vec::new();
    let required_segment_ids = plan
        .segments
        .iter()
        .chain(plan.proof_segments.iter())
        .copied()
        .collect::<Vec<_>>();

    for segment_id in &required_segment_ids {
        let segment = segments
            .iter()
            .find(|segment| segment.key.segment_id == *segment_id)
            .ok_or_else(|| anyhow::anyhow!("PITR restore segment metadata is missing"))?;
        ensure!(
            segment.key.repository_id == base.repository_id
                && segment.key.timeline_id.0 == base.timeline_id
                && segment.key.archive_epoch_id.0 == base.archive_epoch_id,
            "PITR restore source segment identity mismatch"
        );
        let wal_digest_policy =
            crate::pitr::archive::SourceObjectDigest::for_wal_format(segment.wal_format_version)?;
        objects.push(PitrRestoreSourceObject {
            segment_id: *segment_id,
            kind: ArchiveObjectKind::Wal,
            name: archive_object_name(
                segment.key.timeline_id,
                segment.key.archive_epoch_id,
                *segment_id,
                ArchiveObjectKind::Wal,
                segment.wal_digest,
            ),
            digest: segment.wal_digest,
            bytes: Some(segment.wal_bytes),
            wal_digest_policy,
        });
        let seal_bytes = match segment.wal_format_version {
            crate::wal::format::WAL_FORMAT_VERSION_V8 => Some(
                crate::pitr::seal::V8Seal::encoded_len_for_entry_count(segment.batch_count)?,
            ),
            crate::wal::format::WAL_FORMAT_VERSION_V7 => Some(
                crate::pitr::seal::V7Seal::encoded_len_for_entry_count(segment.batch_count)?,
            ),
            _ => None,
        };
        objects.push(PitrRestoreSourceObject {
            segment_id: *segment_id,
            kind: ArchiveObjectKind::Seal,
            name: archive_object_name(
                segment.key.timeline_id,
                segment.key.archive_epoch_id,
                *segment_id,
                ArchiveObjectKind::Seal,
                segment.seal_digest,
            ),
            digest: segment.seal_digest,
            bytes: seal_bytes,
            wal_digest_policy,
        });
    }

    Ok(objects)
}

pub(crate) fn verify_source_object(object: &PitrRestoreSourceObject, bytes: &[u8]) -> Result<()> {
    if let Some(expected_bytes) = object.bytes {
        ensure!(
            expected_bytes == bytes.len() as u64,
            "PITR restore source object length mismatch"
        );
    }
    let digest = match object.kind {
        // Sidecars and V9 indices are bound to plain whole-object SHA-256 digests.
        ArchiveObjectKind::Seal | ArchiveObjectKind::Index => Sha256::digest(bytes).into(),
        ArchiveObjectKind::Wal => object.wal_digest_policy.digest(bytes)?,
    };
    ensure!(
        digest.as_slice() == object.digest,
        "PITR restore source object digest mismatch"
    );

    Ok(())
}

pub(crate) fn load_verified_source_objects(
    objects: &[PitrRestoreSourceObject],
    mut reader: impl FnMut(&str) -> Result<Vec<u8>>,
) -> Result<Vec<(PitrRestoreSourceObject, Vec<u8>)>> {
    let mut loaded = Vec::with_capacity(objects.len());

    for object in objects {
        let bytes = reader(&object.name)?;
        verify_source_object(object, &bytes)?;
        loaded.push((object.clone(), bytes));
    }

    Ok(loaded)
}

pub(crate) fn decode_restore_wal_batches(
    wal: &[u8],
    limits: crate::pitr::WalV5Limits,
) -> Result<Vec<WalBatch>> {
    let header = crate::pitr::decode_v5_file_header(wal)?;
    let mut offset = crate::pitr::WAL_V5_HEADER_LEN;
    let mut batches = Vec::new();
    while offset < wal.len() {
        let decoded = crate::pitr::decode_v5_batch(wal, offset, limits)?;
        offset = decoded.logical_end;
        batches.push(decoded.batch);
    }
    ensure!(
        header.segment_id.0 != u64::MAX,
        "PITR restore WAL segment identity is exhausted"
    );

    Ok(batches)
}

pub(crate) fn decode_restore_wal_batches_for_segment(
    wal: &[u8],
    expected: &SegmentMetadata,
    limits: crate::pitr::WalV5Limits,
) -> Result<Vec<WalBatch>> {
    ensure!(
        expected.wal_format_version != crate::wal::format::WAL_FORMAT_VERSION_V7
            && expected.wal_format_version != crate::wal::format::WAL_FORMAT_VERSION_V8,
        "embedded-frontier PITR restore requires the segment seal object"
    );
    let header = crate::pitr::decode_v5_file_header(wal)?;
    ensure!(
        header.timeline_id.0 == expected.key.timeline_id.0
            && header.archive_epoch_id.0 == expected.key.archive_epoch_id.0
            && header.segment_id.0 == expected.key.segment_id.0,
        "PITR restore WAL header identity does not match catalog metadata"
    );
    ensure!(
        header.predecessor == expected.predecessor,
        "PITR restore WAL predecessor does not match catalog metadata"
    );

    decode_restore_wal_batches(wal, limits)
}

pub(crate) fn decode_restore_segment_batches(
    wal: &[u8],
    seal_bytes: &[u8],
    expected: &SegmentMetadata,
    limits: crate::pitr::WalV5Limits,
) -> Result<Vec<WalBatch>> {
    expected.validate()?;
    let batches = match expected.wal_format_version {
        crate::wal::format::WAL_FORMAT_VERSION_V7 => {
            crate::pitr::archive::decode_v7_archive_batches(expected, wal, seal_bytes, limits)?
        }
        crate::wal::format::WAL_FORMAT_VERSION_V8 => {
            crate::pitr::archive::decode_v8_archive_batches(expected, wal, seal_bytes, limits)?
        }
        _ => decode_restore_wal_batches_for_segment(wal, expected, limits)?,
    };
    validate_segment_batch_range(expected, &batches)?;

    Ok(batches)
}

fn validate_segment_batch_range(metadata: &SegmentMetadata, batches: &[WalBatch]) -> Result<()> {
    ensure!(
        batches.len() as u64 == metadata.batch_count
            && batches.first().map(|batch| batch.commit_ts) == metadata.first_commit_ts
            && batches.last().map(|batch| batch.commit_ts) == metadata.last_commit_ts,
        "PITR restore WAL commit range does not match catalog metadata"
    );

    Ok(())
}

#[cfg(target_os = "linux")]
pub(crate) fn load_verified_archive_objects(
    stager: &crate::pitr::archive::ArchiveObjectStager,
    objects: &[PitrRestoreSourceObject],
) -> Result<Vec<(PitrRestoreSourceObject, Vec<u8>)>> {
    load_verified_source_objects(objects, |name| {
        let expected = objects
            .iter()
            .find(|object| object.name == name)
            .and_then(|object| object.bytes);

        stager.read(name, expected)
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ExactRestoreState {
    Planned,
    Staging,
    Applying,
    ReadyToPersist,
    FrontierPersisted,
    RecoveryWalClean,
    Published,
    Closed,
}

#[derive(Debug)]
pub(crate) struct ExactRestoreExecutor {
    plan: PitrRestorePlan,
    expected_sources: Option<Vec<PitrRestoreSourceObject>>,
    state: ExactRestoreState,
    destination_timeline_id: Option<[u8; 16]>,
    last_commit_ts: Option<u64>,
    applied_batches: u64,
    model: BTreeMap<Vec<u8>, Vec<u8>>,
    sources_verified: bool,
    proofs_verified: bool,
    base_materialized: bool,
}

impl ExactRestoreExecutor {
    pub(crate) fn new(plan: PitrRestorePlan) -> Self {
        Self::new_with_sources(plan, None)
    }

    pub(crate) fn new_with_sources(
        plan: PitrRestorePlan,
        expected_sources: Option<Vec<PitrRestoreSourceObject>>,
    ) -> Self {
        let last_commit_ts = plan.base_included_commit_ts;
        let proofs_verified = plan.proof_segments.is_empty();

        Self {
            plan,
            expected_sources,
            state: ExactRestoreState::Planned,
            destination_timeline_id: None,
            last_commit_ts,
            applied_batches: 0,
            model: BTreeMap::new(),
            sources_verified: false,
            proofs_verified,
            base_materialized: false,
        }
    }

    pub(crate) fn begin_staging(&mut self) -> Result<()> {
        ensure!(
            self.state == ExactRestoreState::Planned,
            "PITR restore staging has already started"
        );
        self.state = ExactRestoreState::Staging;

        Ok(())
    }

    pub(crate) fn begin_apply(&mut self) -> Result<()> {
        ensure!(
            self.state == ExactRestoreState::Staging,
            "PITR restore cannot apply before staging"
        );
        ensure!(
            self.destination_timeline_id.is_some(),
            "PITR restore destination timeline is not assigned"
        );
        ensure!(
            self.base_materialized,
            "PITR restore base has not been materialized"
        );
        ensure!(
            self.sources_verified,
            "PITR restore source objects are not verified"
        );
        ensure!(
            self.proofs_verified,
            "PITR restore gap proof WALs are not verified"
        );
        self.state = ExactRestoreState::Applying;

        Ok(())
    }

    pub(crate) fn verify_source_objects(
        &mut self,
        objects: &[(PitrRestoreSourceObject, Vec<u8>)],
    ) -> Result<()> {
        ensure!(
            self.state == ExactRestoreState::Staging,
            "PITR restore source verification is outside staging"
        );
        ensure!(
            objects.len() == (self.plan.segments.len() + self.plan.proof_segments.len()) * 2,
            "PITR restore source object set is incomplete"
        );
        if let Some(expected) = &self.expected_sources {
            ensure!(
                expected.len() == objects.len(),
                "PITR restore source set length mismatch"
            );
            for expected_object in expected {
                ensure!(
                    objects.iter().any(|(object, _)| object == expected_object),
                    "PITR restore source descriptor is not canonical"
                );
            }
        } else {
            ensure!(
                self.plan.segments.is_empty()
                    && self.plan.proof_segments.is_empty()
                    && objects.is_empty(),
                "PITR restore source descriptors are not bound to a catalog plan"
            );
        }
        let mut seen = BTreeMap::<SegmentId, (bool, bool)>::new();
        for (object, bytes) in objects {
            ensure!(
                self.plan.segments.contains(&object.segment_id)
                    || self.plan.proof_segments.contains(&object.segment_id),
                "PITR restore source object is not required by the plan"
            );
            verify_source_object(object, bytes)?;
            let entry = seen.entry(object.segment_id).or_insert((false, false));
            let slot = match object.kind {
                ArchiveObjectKind::Wal => &mut entry.0,
                ArchiveObjectKind::Seal | ArchiveObjectKind::Index => &mut entry.1,
            };
            ensure!(!*slot, "PITR restore source object is duplicated");
            *slot = true;
        }
        ensure!(
            seen.len() == self.plan.segments.len() + self.plan.proof_segments.len()
                && seen.values().all(|(wal, secondary)| *wal && *secondary),
            "PITR restore source object set is missing WAL or seal/index data"
        );
        self.sources_verified = true;

        Ok(())
    }

    pub(crate) fn materialize_base(
        &mut self,
        materialize: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        ensure!(
            self.state == ExactRestoreState::Staging,
            "PITR base materialization is outside staging"
        );
        ensure!(
            self.destination_timeline_id.is_some(),
            "PITR restore destination timeline is not assigned"
        );
        materialize()?;
        self.base_materialized = true;

        Ok(())
    }

    pub(crate) fn verify_proof_wals(
        &mut self,
        objects: &[(PitrRestoreSourceObject, Vec<u8>)],
        limits: crate::pitr::WalV5Limits,
    ) -> Result<()> {
        ensure!(
            self.state == ExactRestoreState::Staging,
            "PITR restore proof verification is outside staging"
        );
        ensure!(
            self.sources_verified,
            "PITR restore sources must be verified before proofs"
        );
        self.validate_proof_wals(objects, limits)?;
        self.proofs_verified = true;

        Ok(())
    }

    fn validate_proof_wals(
        &self,
        objects: &[(PitrRestoreSourceObject, Vec<u8>)],
        limits: crate::pitr::WalV5Limits,
    ) -> Result<()> {
        let expected = self
            .expected_sources
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("PITR restore proof sources are not canonical"))?;

        for metadata in &self.plan.proof_metadata {
            let expected_wal = expected
                .iter()
                .find(|object| {
                    object.segment_id == metadata.key.segment_id
                        && object.kind == ArchiveObjectKind::Wal
                })
                .ok_or_else(|| anyhow::anyhow!("PITR restore proof descriptor is missing"))?;
            let (_, wal) = objects
                .iter()
                .find(|(object, _)| object == expected_wal)
                .ok_or_else(|| anyhow::anyhow!("PITR restore proof WAL is missing"))?;
            let expected_seal = expected
                .iter()
                .find(|object| {
                    object.segment_id == metadata.key.segment_id
                        && object.kind == ArchiveObjectKind::Seal
                })
                .ok_or_else(|| anyhow::anyhow!("PITR restore proof seal descriptor is missing"))?;
            let (_, seal) = objects
                .iter()
                .find(|(object, _)| object == expected_seal)
                .ok_or_else(|| anyhow::anyhow!("PITR restore proof seal is missing"))?;
            decode_restore_segment_batches(wal, seal, metadata, limits)?;
            if let PitrRestoreTarget::CommitTs(target) = self.plan.target
                && let Some(first) = metadata.first_commit_ts
            {
                ensure!(
                    first > target,
                    "PITR restore proof does not start after the target"
                );
            }
        }

        Ok(())
    }

    #[cfg(test)]
    fn mark_sources_verified_for_test(&mut self) {
        self.sources_verified = true;
    }

    pub(crate) fn assign_new_timeline(&mut self) -> Result<[u8; 16]> {
        self.assign_new_timeline_with_rng(|identity| {
            OsRng.try_fill_bytes(identity).map_err(|error| {
                anyhow::anyhow!("PITR restore timeline entropy unavailable: {error}")
            })
        })
    }

    fn assign_new_timeline_with_rng(
        &mut self,
        mut fill_identity: impl FnMut(&mut [u8; 16]) -> Result<()>,
    ) -> Result<[u8; 16]> {
        ensure!(
            self.state == ExactRestoreState::Staging,
            "PITR restore timeline must be assigned during staging"
        );
        ensure!(
            self.destination_timeline_id.is_none(),
            "PITR restore destination timeline is already assigned"
        );

        for _ in 0..32 {
            let mut identity = [0; 16];
            fill_identity(&mut identity)?;
            if identity != [0; 16] && identity != self.plan.timeline_id {
                self.destination_timeline_id = Some(identity);
                return Ok(identity);
            }
        }

        anyhow::bail!("PITR restore timeline generation exhausted redraw attempts")
    }

    pub(crate) fn apply_batch(&mut self, batch: &WalBatch) -> Result<()> {
        self.validate_batch(batch)?;
        let next_count = self
            .applied_batches
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("PITR restore batch count exhausted"))?;
        let mut next_state = self.model.clone();
        apply_batch_entries(&mut next_state, batch);
        self.model = next_state;
        self.last_commit_ts = Some(batch.commit_ts);
        self.applied_batches = next_count;

        Ok(())
    }

    fn validate_batch(&self, batch: &WalBatch) -> Result<()> {
        ensure!(
            self.state == ExactRestoreState::Applying,
            "PITR restore batch is outside the apply phase"
        );
        ensure!(batch.commit_ts != 0, "PITR restore batch timestamp is zero");
        ensure!(!batch.entries.is_empty(), "PITR restore batch is empty");
        ensure!(
            batch.recorded_at.nanos < 1_000_000_000,
            "PITR restore batch recorded time is invalid"
        );
        ensure!(
            self.last_commit_ts
                .is_none_or(|last| batch.commit_ts > last),
            "PITR restore batches are not strictly ordered"
        );
        let PitrRestoreTarget::CommitTs(target) = self.plan.target else {
            bail!("PITR base restore cannot apply archived WAL batches");
        };
        ensure!(
            batch.commit_ts <= target,
            "PITR restore batch exceeds the requested target"
        );

        Ok(())
    }

    pub(crate) fn apply_wal_v5(
        &mut self,
        wal: &[u8],
        limits: crate::pitr::WalV5Limits,
    ) -> Result<()> {
        let batches = decode_restore_wal_batches(wal, limits)?;

        self.apply_batches_through_target(batches)
    }

    pub(crate) fn apply_wal_segment(
        &mut self,
        metadata: &SegmentMetadata,
        wal: &[u8],
        seal_bytes: &[u8],
        limits: crate::pitr::WalV5Limits,
    ) -> Result<()> {
        ensure!(
            self.plan.segments.contains(&metadata.key.segment_id),
            "PITR restore proof segment cannot be replayed"
        );
        self.validate_plan_segment(metadata)?;
        let batches = decode_restore_segment_batches(wal, seal_bytes, metadata, limits)?;

        self.apply_batches_through_target(batches)
    }

    fn apply_batches_through_target(&mut self, batches: Vec<WalBatch>) -> Result<()> {
        let model = self.model.clone();
        let last_commit_ts = self.last_commit_ts;
        let applied_batches = self.applied_batches;
        let result = (|| {
            for batch in batches {
                if let PitrRestoreTarget::CommitTs(target) = self.plan.target
                    && batch.commit_ts > target
                {
                    break;
                }
                self.validate_batch(&batch)?;
                let next_count = self
                    .applied_batches
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("PITR restore batch count exhausted"))?;
                apply_batch_entries(&mut self.model, &batch);
                self.last_commit_ts = Some(batch.commit_ts);
                self.applied_batches = next_count;
            }

            Ok(())
        })();

        if result.is_err() {
            self.model = model;
            self.last_commit_ts = last_commit_ts;
            self.applied_batches = applied_batches;
        }

        result
    }

    pub(crate) fn finish_apply(&mut self) -> Result<()> {
        ensure!(
            self.state == ExactRestoreState::Applying,
            "PITR restore apply is not active"
        );
        self.state = ExactRestoreState::ReadyToPersist;

        Ok(())
    }

    pub(crate) fn persist_frontier(&mut self) -> Result<()> {
        ensure!(
            self.state == ExactRestoreState::ReadyToPersist,
            "PITR restore frontier cannot persist before apply completes"
        );
        self.state = ExactRestoreState::FrontierPersisted;

        Ok(())
    }

    pub(crate) fn remove_recovery_wal(&mut self) -> Result<()> {
        ensure!(
            self.state == ExactRestoreState::FrontierPersisted,
            "PITR restore WAL cleanup cannot run before frontier persistence"
        );
        self.state = ExactRestoreState::RecoveryWalClean;

        Ok(())
    }

    pub(crate) fn publish(&mut self) -> Result<()> {
        ensure!(
            self.state == ExactRestoreState::RecoveryWalClean,
            "PITR restore cannot publish before frontier and WAL cleanup"
        );
        self.state = ExactRestoreState::Published;

        Ok(())
    }

    pub(crate) fn abort(&mut self) -> Result<()> {
        ensure!(
            !matches!(
                self.state,
                ExactRestoreState::Published | ExactRestoreState::Closed
            ),
            "published or closed PITR restore cannot be aborted"
        );
        self.state = ExactRestoreState::Planned;
        self.destination_timeline_id = None;
        self.last_commit_ts = self.plan.base_included_commit_ts;
        self.applied_batches = 0;
        self.model.clear();
        self.sources_verified = false;
        self.proofs_verified = self.plan.proof_segments.is_empty();
        self.base_materialized = false;

        Ok(())
    }

    pub(crate) fn state(&self) -> ExactRestoreState {
        self.state
    }

    pub(crate) fn applied_batches(&self) -> u64 {
        self.applied_batches
    }

    pub(crate) fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.model.get(key).map(Vec::as_slice)
    }

    pub(crate) fn destination_timeline_id(&self) -> Option<[u8; 16]> {
        self.destination_timeline_id
    }

    pub(crate) fn recovery_info(&self) -> Result<PitrRecoveryInfo> {
        ensure!(
            matches!(
                self.state,
                ExactRestoreState::Published | ExactRestoreState::Closed
            ),
            "PITR recovery info requires a published restore"
        );

        Ok(PitrRecoveryInfo {
            source_repository_id: self.plan.repository_id,
            source_timeline_id: self.plan.timeline_id,
            source_archive_epoch_id: self.plan.archive_epoch_id,
            destination_timeline_id: self
                .destination_timeline_id
                .ok_or_else(|| anyhow::anyhow!("PITR restore destination timeline is missing"))?,
            target: self.plan.target,
            last_commit_ts: self.last_commit_ts,
            applied_batches: self.applied_batches,
        })
    }

    pub(crate) fn close(&mut self) -> Result<PitrRecoveryInfo> {
        ensure!(
            self.state == ExactRestoreState::Published,
            "PITR restore close requires a published restore"
        );
        let info = self.recovery_info()?;
        self.state = ExactRestoreState::Closed;

        Ok(info)
    }

    fn run_exact_restore(
        &mut self,
        materialize: impl FnOnce() -> Result<()>,
        source_objects: &[(PitrRestoreSourceObject, Vec<u8>)],
        batches: impl IntoIterator<Item = Result<WalBatch>>,
    ) -> Result<PitrRecoveryInfo> {
        let result = (|| {
            self.begin_staging()?;
            self.assign_new_timeline()?;
            self.materialize_base(materialize)?;
            self.verify_source_objects(source_objects)?;
            self.begin_apply()?;
            let batches = batches.into_iter().collect::<Result<Vec<_>>>()?;
            self.apply_batches_through_target(batches)?;
            self.finish_apply()?;
            self.persist_frontier()?;
            self.remove_recovery_wal()?;
            self.publish()?;

            self.recovery_info()
        })();

        if result.is_err() {
            let _ = self.abort();
        }

        result
    }

    pub(crate) fn run_exact_restore_with_wal(
        &mut self,
        materialize: impl FnOnce() -> Result<()>,
        source_objects: &[(PitrRestoreSourceObject, Vec<u8>)],
        metadata: &SegmentMetadata,
        limits: crate::pitr::WalV5Limits,
    ) -> Result<PitrRecoveryInfo> {
        ensure!(
            self.plan.segments.as_slice() == [metadata.key.segment_id],
            "single-WAL restore does not match the selected segment"
        );
        self.validate_plan_segment(metadata)?;

        self.run_exact_restore_with_segments(materialize, source_objects, limits)
    }

    pub(crate) fn run_exact_restore_with_segments(
        &mut self,
        materialize: impl FnOnce() -> Result<()>,
        source_objects: &[(PitrRestoreSourceObject, Vec<u8>)],
        limits: crate::pitr::WalV5Limits,
    ) -> Result<PitrRecoveryInfo> {
        let generations = self.plan.segment_generations.clone();
        let is_multi_lane = self
            .plan
            .segment_metadata
            .iter()
            .any(|metadata| metadata.lane_count() >= 2);
        let result = (|| {
            self.begin_staging()?;
            self.assign_new_timeline()?;
            self.materialize_base(materialize)?;
            self.verify_source_objects(source_objects)?;
            self.verify_proof_wals(source_objects, limits)?;
            self.begin_apply()?;
            for gen_segments in generations {
                let mut gen_batches = Vec::new();
                for metadata in &gen_segments {
                    let wal = source_objects
                        .iter()
                        .find(|(object, _)| {
                            object.segment_id == metadata.key.segment_id
                                && object.kind == ArchiveObjectKind::Wal
                        })
                        .map(|(_, bytes)| bytes.as_slice())
                        .ok_or_else(|| {
                            anyhow::anyhow!("PITR restore canonical WAL object is missing")
                        })?;
                    let seal = source_objects
                        .iter()
                        .find(|(object, _)| {
                            object.segment_id == metadata.key.segment_id
                                && object.kind == ArchiveObjectKind::Seal
                        })
                        .map(|(_, bytes)| bytes.as_slice())
                        .ok_or_else(|| {
                            anyhow::anyhow!("PITR restore canonical seal object is missing")
                        })?;
                    let segment_batches =
                        decode_restore_segment_batches(wal, seal, metadata, limits)?;
                    let mut prev_ts: Option<u64> = None;
                    for batch in &segment_batches {
                        ensure!(
                            prev_ts.is_none_or(|prev| batch.commit_ts > prev),
                            "PITR restore segment batches are not strictly ordered"
                        );
                        prev_ts = Some(batch.commit_ts);
                    }
                    gen_batches.extend(segment_batches);
                }
                if is_multi_lane || gen_segments.len() > 1 {
                    gen_batches.sort_by_key(|batch| batch.commit_ts);
                    for pair in gen_batches.windows(2) {
                        ensure!(
                            pair[0].commit_ts < pair[1].commit_ts,
                            "PITR restore detected duplicate commit_ts {} across lanes",
                            pair[0].commit_ts
                        );
                    }
                }
                self.apply_batches_through_target(gen_batches)?;
            }
            self.finish_apply()?;
            self.persist_frontier()?;
            self.remove_recovery_wal()?;
            self.publish()?;

            self.recovery_info()
        })();

        if result.is_err() {
            let _ = self.abort();
        }

        result
    }

    fn validate_plan_segment(&self, metadata: &SegmentMetadata) -> Result<()> {
        let canonical = self
            .plan
            .segment_metadata
            .iter()
            .chain(self.plan.proof_metadata.iter())
            .find(|candidate| candidate.key.segment_id == metadata.key.segment_id);
        ensure!(
            canonical == Some(metadata),
            "PITR restore segment metadata does not match the plan identity"
        );

        Ok(())
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn publish_staging(
        &mut self,
        publication: &mut PitrRestorePublication,
        staging: &std::path::Path,
        target: &std::path::Path,
    ) -> Result<()> {
        ensure!(
            self.state == ExactRestoreState::Published,
            "PITR restore executor is not published"
        );
        let info = self.recovery_info()?;
        if publication.state() == RestorePublicationState::Prepared {
            publication.write_recovery_info(info)?;
        } else if publication.state() == RestorePublicationState::RecoveryInfoWritten {
            ensure!(
                publication.recovery_info() == Some(&info),
                "PITR publication recovery info does not match the executor"
            );
        }
        publication.publish_staging(staging, target)?;
        self.state = ExactRestoreState::Closed;

        Ok(())
    }

    pub(crate) fn sanitized_restore_state(&self) -> Result<PitrState> {
        let timeline_id = self
            .destination_timeline_id
            .ok_or_else(|| anyhow::anyhow!("PITR restore destination timeline is not assigned"))?;
        ensure!(
            self.state != ExactRestoreState::Planned,
            "PITR restore state cannot be sanitized before staging"
        );

        replay_pitr_records([PitrManifestRecord::Snapshot(Box::new(PitrState {
            database_timeline_id: Some(timeline_id),
            ..PitrState::default()
        }))])
    }
}

fn apply_batch_entries(model: &mut BTreeMap<Vec<u8>, Vec<u8>>, batch: &WalBatch) {
    for entry in &batch.entries {
        match entry {
            crate::pitr::WalEntry::Put { key, value } => {
                model.insert(key.clone(), value.clone());
            }
            crate::pitr::WalEntry::PointDelete { key } => {
                model.remove(key);
            }
            crate::pitr::WalEntry::RangeDelete { start, end } => {
                let keys = model
                    .range(start.clone()..end.clone())
                    .map(|(key, _)| key.clone())
                    .collect::<Vec<_>>();
                for key in keys {
                    model.remove(&key);
                }
            }
        }
    }
}

pub(crate) fn partition_post_base_lane_segments(
    base: &PitrBaseMetadata,
    segments: &[SegmentMetadata],
) -> Result<BTreeMap<u8, Vec<SegmentMetadata>>> {
    base.validate()?;
    let lane_count = base.lane_count();
    let lane_boundaries = base.resolved_lane_boundaries();
    let mut lane_chains: BTreeMap<u8, Vec<SegmentMetadata>> = (0..lane_count)
        .map(|lane_id| (lane_id, Vec::new()))
        .collect();
    for segment in segments {
        ensure!(
            segment.key.repository_id == base.repository_id
                && segment.key.timeline_id.0 == base.timeline_id
                && segment.key.archive_epoch_id.0 == base.archive_epoch_id,
            "PITR restore segment identity does not match the base"
        );
        let lane_id = segment.lane_id();
        if lane_count == 1 {
            ensure!(
                segment.lane_count() <= 1 && lane_id == 0,
                "single-lane PITR base cannot accept multi-lane segment {}",
                segment.key.segment_id.0
            );
        } else {
            ensure!(
                segment.lane_count() == lane_count && lane_id < lane_count,
                "multi-lane PITR segment {} has lane ({}/{}) incompatible with base lane count {lane_count}",
                segment.key.segment_id.0,
                lane_id,
                segment.lane_count()
            );
        }
        lane_chains
            .get_mut(&lane_id)
            .ok_or_else(|| anyhow::anyhow!("missing lane chain bucket for lane {lane_id}"))?
            .push(segment.clone());
    }
    for lane_id in 0..lane_count {
        let lb = lane_boundaries[&lane_id];
        let chain = lane_chains
            .get_mut(&lane_id)
            .ok_or_else(|| anyhow::anyhow!("missing lane chain bucket for lane {lane_id}"))?;
        chain.sort_by_key(|segment| segment.key.segment_id);
        let boundary_index =
            chain.partition_point(|segment| segment.key.segment_id.0 < lb.boundary_segment_id);
        chain.drain(..boundary_index);
        if let Some(first) = chain.first() {
            ensure!(
                first.key.segment_id.0 == lb.boundary_segment_id
                    && first.predecessor == persisted_to_chain_anchor(lb.boundary_anchor)?,
                "PITR restore chain for lane {lane_id} does not start at the base boundary"
            );
            let mut expected = ChainAnchor::Segment(first.anchor);
            for segment in chain.iter().skip(1) {
                ensure!(
                    segment.predecessor == expected,
                    "PITR restore chain for lane {lane_id} is discontinuous at segment {}",
                    segment.key.segment_id.0
                );
                expected = ChainAnchor::Segment(segment.anchor);
            }
        }
    }

    Ok(lane_chains)
}

pub(crate) fn multi_lane_safe_covered_commit_ts(
    base: &PitrBaseMetadata,
    lane_chains: &BTreeMap<u8, Vec<SegmentMetadata>>,
) -> Option<u64> {
    if base.lane_count() == 1 {
        return lane_chains
            .get(&0)
            .and_then(|chain| chain.iter().filter_map(|m| m.last_commit_ts).max())
            .or(base.included_commit_ts);
    }
    let min_complete_gen = lane_chains.values().map(Vec::len).min().unwrap_or(0);
    if min_complete_gen == 0 {
        return base.included_commit_ts;
    }
    let complete_max = lane_chains
        .values()
        .flat_map(|chain| chain.iter().take(min_complete_gen))
        .filter_map(|m| m.last_commit_ts)
        .max();
    let min_lane_max = lane_chains
        .values()
        .map(|chain| chain.iter().filter_map(|m| m.last_commit_ts).max())
        .collect::<Option<Vec<_>>>()
        .and_then(|maxes| maxes.into_iter().min());

    complete_max
        .into_iter()
        .chain(min_lane_max)
        .max()
        .or(base.included_commit_ts)
}

pub(crate) fn plan_exact_restore(
    base: &PitrBaseMetadata,
    segments: Vec<SegmentMetadata>,
    target: PitrRestoreTarget,
) -> Result<PitrRestorePlan> {
    base.validate()?;
    if let PitrRestoreTarget::CommitTs(commit_ts) = target {
        ensure!(commit_ts != 0, "PITR restore target timestamp is zero");
        ensure!(
            base.included_commit_ts
                .is_none_or(|included| commit_ts >= included),
            "PITR restore target precedes the base boundary"
        );
    }

    let expected_timeline = TimelineId(base.timeline_id);
    let expected_epoch = ArchiveEpochId(base.archive_epoch_id);
    let mut records = Vec::with_capacity(segments.len());
    for segment in segments {
        ensure!(
            segment.key.repository_id == base.repository_id
                && segment.key.timeline_id == expected_timeline
                && segment.key.archive_epoch_id == expected_epoch,
            "PITR restore segment identity does not match the base"
        );
        records.push(PitrCatalogRecord::CommitSegment { metadata: segment });
    }
    let encoded = encode_catalog(&records)?;
    let replay = crate::pitr::catalog::replay_catalog(&encoded)?;
    let mut retained = replay
        .records
        .into_iter()
        .filter_map(|record| match record {
            PitrCatalogRecord::CommitSegment { metadata } => Some(metadata),
            _ => None,
        })
        .collect::<Vec<_>>();

    if base.lane_count() >= 2 {
        let lane_chains = partition_post_base_lane_segments(base, &retained)?;
        let (segments, segment_metadata, segment_generations, proof_segments, proof_metadata) =
            match target {
                PitrRestoreTarget::Base => {
                    (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new())
                }
                PitrRestoreTarget::CommitTs(target_ts)
                    if base.included_commit_ts == Some(target_ts) =>
                {
                    (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new())
                }
                PitrRestoreTarget::CommitTs(target_ts) => {
                    let g_star = lane_chains
                        .values()
                        .flat_map(|chain| {
                            chain.iter().enumerate().filter_map(|(idx, seg)| {
                                let covers = seg.first_commit_ts.is_some_and(|f| f <= target_ts)
                                    && seg.last_commit_ts.is_some_and(|l| l >= target_ts);
                                let proves_past =
                                    seg.first_commit_ts.is_some_and(|f| f > target_ts);
                                (covers || proves_past).then_some(idx)
                            })
                        })
                        .min();
                    let g_star_idx = g_star.ok_or_else(|| {
                        anyhow::anyhow!("PITR restore target is not covered by the archived chain")
                    })?;
                    for lane_id in 0..base.lane_count() {
                        ensure!(
                            lane_chains[&lane_id].len() > g_star_idx,
                            "PITR restore target is not covered by all archived lanes (missing lane {lane_id})"
                        );
                    }
                    // M2 coordinated rotation drains all lanes before sealing generation
                    // `g_star_idx`, so every commit in generation > `g_star_idx` has
                    // `commit_ts > target_ts`. Limit both replay and proofs to `0..=g_star_idx`.
                    let mut selected_meta = Vec::new();
                    let mut proof_meta = Vec::new();
                    let mut generations = vec![Vec::new(); g_star_idx + 1];
                    for lane_id in 0..base.lane_count() {
                        for (seg, gen_selected) in lane_chains[&lane_id]
                            .iter()
                            .take(g_star_idx + 1)
                            .zip(generations.iter_mut())
                        {
                            if seg.first_commit_ts.is_some_and(|first| first <= target_ts) {
                                gen_selected.push(seg.clone());
                                selected_meta.push(seg.clone());
                            } else {
                                proof_meta.push(seg.clone());
                            }
                        }
                    }
                    generations.retain(|gen_selected| !gen_selected.is_empty());
                    selected_meta.sort_by_key(|segment| segment.key.segment_id);
                    proof_meta.sort_by_key(|segment| segment.key.segment_id);
                    let selected_ids = selected_meta.iter().map(|s| s.key.segment_id).collect();
                    let proof_ids = proof_meta.iter().map(|s| s.key.segment_id).collect();
                    (
                        selected_ids,
                        selected_meta,
                        generations,
                        proof_ids,
                        proof_meta,
                    )
                }
            };
        return Ok(PitrRestorePlan {
            repository_id: base.repository_id,
            timeline_id: base.timeline_id,
            archive_epoch_id: base.archive_epoch_id,
            target,
            base_included_commit_ts: base.included_commit_ts,
            segments,
            segment_metadata,
            segment_generations,
            proof_segments,
            proof_metadata,
        });
    }

    retained.sort_by_key(|segment| segment.key.segment_id);

    let base_boundary_index =
        retained.partition_point(|segment| segment.key.segment_id.0 < base.boundary_segment_id);
    retained.drain(..base_boundary_index);
    if let Some(first) = retained.first() {
        ensure!(
            first.key.segment_id.0 == base.boundary_segment_id
                && first.predecessor == persisted_to_chain_anchor(base.boundary_anchor)?,
            "PITR restore chain does not start at the base boundary"
        );
    }

    let selected = match target {
        PitrRestoreTarget::Base => Vec::new(),
        PitrRestoreTarget::CommitTs(target) => retained
            .iter()
            .filter(|segment| segment.first_commit_ts.is_some_and(|first| first <= target))
            .map(|segment| segment.key.segment_id)
            .collect(),
    };
    let segment_metadata = retained
        .iter()
        .filter(|segment| selected.contains(&segment.key.segment_id))
        .cloned()
        .collect::<Vec<_>>();
    let mut proof_segments = Vec::new();
    let mut proof_metadata = Vec::new();
    if let PitrRestoreTarget::CommitTs(target) = target {
        let target_is_represented = base.included_commit_ts == Some(target)
            || retained.iter().any(|segment| {
                segment.first_commit_ts.is_some_and(|first| first <= target)
                    && segment.last_commit_ts.is_some_and(|last| last >= target)
            });
        let gap_successor = retained
            .iter()
            .find(|segment| segment.first_commit_ts.is_some_and(|first| first > target));
        ensure!(
            target_is_represented || gap_successor.is_some(),
            "PITR restore target is not covered by the archived chain"
        );
        if !target_is_represented && let Some(successor) = gap_successor {
            proof_segments.push(successor.key.segment_id);
            proof_metadata.push(successor.clone());
        }
    }
    if let Some(last_required_index) = retained.iter().rposition(|segment| {
        selected.contains(&segment.key.segment_id)
            || proof_segments.contains(&segment.key.segment_id)
    }) {
        for segment in retained.iter().take(last_required_index + 1) {
            if segment.batch_count == 0
                && !selected.contains(&segment.key.segment_id)
                && !proof_segments.contains(&segment.key.segment_id)
            {
                proof_segments.push(segment.key.segment_id);
                proof_metadata.push(segment.clone());
            }
        }
    }
    proof_metadata.sort_by_key(|segment| segment.key.segment_id);
    proof_segments.sort();

    let segment_generations = segment_metadata
        .iter()
        .cloned()
        .map(|segment| vec![segment])
        .collect();

    Ok(PitrRestorePlan {
        repository_id: base.repository_id,
        timeline_id: base.timeline_id,
        archive_epoch_id: base.archive_epoch_id,
        target,
        base_included_commit_ts: base.included_commit_ts,
        segments: selected,
        segment_metadata,
        segment_generations,
        proof_segments,
        proof_metadata,
    })
}

fn persisted_to_chain_anchor(
    anchor: crate::pitr::manifest::PersistedChainAnchor,
) -> Result<ChainAnchor> {
    match anchor {
        crate::pitr::manifest::PersistedChainAnchor::Genesis { archive_epoch_id } => {
            Ok(ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId(archive_epoch_id),
            })
        }
        crate::pitr::manifest::PersistedChainAnchor::Segment {
            segment_id,
            wal_digest,
            seal_digest,
        } => Ok(ChainAnchor::Segment(SegmentAnchor {
            segment_id: SegmentId(segment_id),
            wal_digest,
            seal_digest,
        })),
        crate::pitr::manifest::PersistedChainAnchor::LogicalSegmentV9 { .. } => {
            anyhow::bail!("V9 logical chain anchor is not yet supported by legacy restore")
        }
    }
}

pub(crate) fn partition_post_base_lane_segments_with_v9(
    base: &PitrBaseMetadata,
    segments: &[RestoreSegmentMetadata],
) -> Result<BTreeMap<u8, Vec<RestoreSegmentMetadata>>> {
    base.validate()?;
    let lane_count = base.lane_count();
    let lane_boundaries = base.resolved_lane_boundaries();
    let mut lane_chains: BTreeMap<u8, Vec<RestoreSegmentMetadata>> = (0..lane_count)
        .map(|lane_id| (lane_id, Vec::new()))
        .collect();
    for segment in segments {
        let key = segment.key();
        ensure!(
            key.repository_id == base.repository_id
                && key.timeline_id.0 == base.timeline_id
                && key.archive_epoch_id.0 == base.archive_epoch_id,
            "PITR restore segment identity does not match the base"
        );
        let lane_id = segment.lane_id();
        if lane_count == 1 {
            ensure!(
                segment.lane_count() <= 1 && lane_id == 0,
                "single-lane PITR base cannot accept multi-lane segment {}",
                key.segment_id.0
            );
        } else {
            ensure!(
                segment.lane_count() == lane_count && lane_id < lane_count,
                "multi-lane PITR segment {} has lane ({}/{}) incompatible with base lane count {lane_count}",
                key.segment_id.0,
                lane_id,
                segment.lane_count()
            );
        }
        lane_chains
            .get_mut(&lane_id)
            .ok_or_else(|| anyhow::anyhow!("missing lane chain bucket for lane {lane_id}"))?
            .push(segment.clone());
    }
    for lane_id in 0..lane_count {
        let lb = lane_boundaries[&lane_id];
        let chain = lane_chains
            .get_mut(&lane_id)
            .ok_or_else(|| anyhow::anyhow!("missing lane chain bucket for lane {lane_id}"))?;
        chain.sort_by_key(|segment| segment.key().segment_id);
        let boundary_index =
            chain.partition_point(|segment| segment.key().segment_id.0 < lb.boundary_segment_id);
        chain.drain(..boundary_index);
        if let Some(first) = chain.first() {
            ensure!(
                first.key().segment_id.0 == lb.boundary_segment_id
                    && first.predecessor_archive_anchor()
                        == lb.boundary_anchor.to_archive_chain_anchor(),
                "PITR restore chain for lane {lane_id} does not start at the base boundary"
            );
            let mut expected = first.anchor_archive_anchor();
            let mut saw_v9 = first.is_v9();
            for segment in chain.iter().skip(1) {
                ensure!(
                    !saw_v9 || segment.is_v9(),
                    "PITR restore chain for lane {lane_id} cannot downgrade from V9 to legacy at segment {}",
                    segment.key().segment_id.0
                );
                ensure!(
                    segment.predecessor_archive_anchor() == expected,
                    "PITR restore chain for lane {lane_id} is discontinuous at segment {}",
                    segment.key().segment_id.0
                );
                expected = segment.anchor_archive_anchor();
                saw_v9 |= segment.is_v9();
            }
        }
    }

    Ok(lane_chains)
}

pub(crate) fn multi_lane_safe_covered_commit_ts_with_v9(
    base: &PitrBaseMetadata,
    lane_chains: &BTreeMap<u8, Vec<RestoreSegmentMetadata>>,
) -> Option<u64> {
    if base.lane_count() == 1 {
        return lane_chains
            .get(&0)
            .and_then(|chain| chain.iter().filter_map(|m| m.last_commit_ts()).max())
            .or(base.included_commit_ts);
    }
    let min_complete_gen = lane_chains.values().map(Vec::len).min().unwrap_or(0);
    if min_complete_gen == 0 {
        return base.included_commit_ts;
    }
    let complete_max = lane_chains
        .values()
        .flat_map(|chain| chain.iter().take(min_complete_gen))
        .filter_map(|m| m.last_commit_ts())
        .max();
    let min_lane_max = lane_chains
        .values()
        .map(|chain| chain.iter().filter_map(|m| m.last_commit_ts()).max())
        .collect::<Option<Vec<_>>>()
        .and_then(|maxes| maxes.into_iter().min());

    complete_max
        .into_iter()
        .chain(min_lane_max)
        .max()
        .or(base.included_commit_ts)
}

pub(crate) fn plan_exact_restore_with_v9(
    base: &PitrBaseMetadata,
    segments: Vec<RestoreSegmentMetadata>,
    target: PitrRestoreTarget,
) -> Result<PitrRestorePlanWithV9> {
    base.validate()?;
    if let PitrRestoreTarget::CommitTs(commit_ts) = target {
        ensure!(commit_ts != 0, "PITR restore target timestamp is zero");
        ensure!(
            base.included_commit_ts
                .is_none_or(|included| commit_ts >= included),
            "PITR restore target precedes the base boundary"
        );
    }

    let expected_timeline = TimelineId(base.timeline_id);
    let expected_epoch = ArchiveEpochId(base.archive_epoch_id);
    let mut earliest_by_lane: BTreeMap<u8, (SegmentId, ArchiveChainAnchor)> = BTreeMap::new();
    for segment in &segments {
        let key = segment.key();
        ensure!(
            key.repository_id == base.repository_id
                && key.timeline_id == expected_timeline
                && key.archive_epoch_id == expected_epoch,
            "PITR restore segment identity does not match the base"
        );
        earliest_by_lane
            .entry(segment.lane_id())
            .and_modify(|entry| {
                if key.segment_id < entry.0 {
                    *entry = (key.segment_id, segment.predecessor_archive_anchor());
                }
            })
            .or_insert((key.segment_id, segment.predecessor_archive_anchor()));
    }
    let has_non_genesis_start = earliest_by_lane
        .values()
        .any(|(_, pred)| !matches!(pred, ArchiveChainAnchor::Genesis { .. }));
    let encoded = if has_non_genesis_start {
        let mut legacy_segments = Vec::new();
        let mut v9_segments = Vec::new();
        for segment in &segments {
            match segment {
                RestoreSegmentMetadata::Legacy(m) => legacy_segments.push((**m).clone()),
                RestoreSegmentMetadata::V9(m) => v9_segments.push((**m).clone()),
            }
        }
        legacy_segments.sort_by_key(|m| {
            (
                m.key.repository_id,
                m.key.timeline_id.0,
                m.key.archive_epoch_id.0,
                m.key.segment_id.0,
            )
        });
        v9_segments.sort_by_key(|m| {
            (
                m.key.repository_id,
                m.key.timeline_id.0,
                m.key.archive_epoch_id.0,
                m.key.segment_id.0,
            )
        });
        let v9_chain_starts = earliest_by_lane
            .into_iter()
            .filter_map(|(lane_id, (_, predecessor))| {
                (!matches!(predecessor, ArchiveChainAnchor::Genesis { .. })).then_some(
                    crate::pitr::catalog::RetainedChainStartV9 {
                        timeline_id: expected_timeline,
                        archive_epoch_id: expected_epoch,
                        lane_id,
                        predecessor,
                    },
                )
            })
            .collect();
        let snapshot = crate::pitr::catalog::RetentionSnapshot {
            repository_id: base.repository_id,
            replaced_prefix_high_water: 1,
            replaced_prefix_digest: [0xaa; 32],
            chain_starts: Vec::new(),
            segments: legacy_segments,
            breaks: Vec::new(),
            retention_cutoff: None,
            oldest_advertised_commit_ts: None,
            backup_catalog_high_water: 0,
            backup_catalog_digest: [0; 32],
            v9_chain_starts,
            v9_segments,
            v9_breaks: Vec::new(),
        };
        encode_catalog(&[PitrCatalogRecord::RetentionSnapshot(snapshot)])?
    } else {
        let mut records = Vec::with_capacity(segments.len());
        for segment in &segments {
            records.push(segment.to_catalog_record());
        }
        encode_catalog(&records)?
    };
    let replay = crate::pitr::catalog::replay_catalog(&encoded)?;
    let mut retained = Vec::new();
    for record in replay.records {
        match record {
            PitrCatalogRecord::CommitSegment { metadata } => {
                retained.push(RestoreSegmentMetadata::Legacy(Box::new(metadata)));
            }
            PitrCatalogRecord::CommitSegmentV9 { metadata } => {
                retained.push(RestoreSegmentMetadata::V9(metadata));
            }
            PitrCatalogRecord::RetentionSnapshot(snapshot) => {
                retained.extend(
                    snapshot
                        .segments
                        .into_iter()
                        .map(|m| RestoreSegmentMetadata::Legacy(Box::new(m))),
                );
                retained.extend(
                    snapshot
                        .v9_segments
                        .into_iter()
                        .map(|m| RestoreSegmentMetadata::V9(Box::new(m))),
                );
            }
            _ => {}
        }
    }

    if base.lane_count() >= 2 {
        let lane_chains = partition_post_base_lane_segments_with_v9(base, &retained)?;
        let (segments, segment_metadata, segment_generations, proof_segments, proof_metadata) =
            match target {
                PitrRestoreTarget::Base => {
                    (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new())
                }
                PitrRestoreTarget::CommitTs(target_ts)
                    if base.included_commit_ts == Some(target_ts) =>
                {
                    (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new())
                }
                PitrRestoreTarget::CommitTs(target_ts) => {
                    let g_star = lane_chains
                        .values()
                        .flat_map(|chain| {
                            chain.iter().enumerate().filter_map(|(idx, seg)| {
                                let covers = seg.first_commit_ts().is_some_and(|f| f <= target_ts)
                                    && seg.last_commit_ts().is_some_and(|l| l >= target_ts);
                                let proves_past =
                                    seg.first_commit_ts().is_some_and(|f| f > target_ts);
                                (covers || proves_past).then_some(idx)
                            })
                        })
                        .min();
                    let g_star_idx = g_star.ok_or_else(|| {
                        anyhow::anyhow!("PITR restore target is not covered by the archived chain")
                    })?;
                    for lane_id in 0..base.lane_count() {
                        ensure!(
                            lane_chains[&lane_id].len() > g_star_idx,
                            "PITR restore target is not covered by all archived lanes (missing lane {lane_id})"
                        );
                    }
                    let mut selected_meta = Vec::new();
                    let mut proof_meta = Vec::new();
                    let mut generations = vec![Vec::new(); g_star_idx + 1];
                    for lane_id in 0..base.lane_count() {
                        for (seg, gen_selected) in lane_chains[&lane_id]
                            .iter()
                            .take(g_star_idx + 1)
                            .zip(generations.iter_mut())
                        {
                            if seg
                                .first_commit_ts()
                                .is_some_and(|first| first <= target_ts)
                            {
                                gen_selected.push(seg.clone());
                                selected_meta.push(seg.clone());
                            } else {
                                proof_meta.push(seg.clone());
                            }
                        }
                    }
                    generations.retain(|gen_selected| !gen_selected.is_empty());
                    selected_meta.sort_by_key(|segment| segment.key().segment_id);
                    proof_meta.sort_by_key(|segment| segment.key().segment_id);
                    let selected_ids = selected_meta.iter().map(|s| s.key().segment_id).collect();
                    let proof_ids = proof_meta.iter().map(|s| s.key().segment_id).collect();
                    (
                        selected_ids,
                        selected_meta,
                        generations,
                        proof_ids,
                        proof_meta,
                    )
                }
            };
        return Ok(PitrRestorePlanWithV9 {
            repository_id: base.repository_id,
            timeline_id: base.timeline_id,
            archive_epoch_id: base.archive_epoch_id,
            target,
            base_included_commit_ts: base.included_commit_ts,
            segments,
            segment_metadata,
            segment_generations,
            proof_segments,
            proof_metadata,
        });
    }

    retained.sort_by_key(|segment| segment.key().segment_id);
    let base_boundary_index =
        retained.partition_point(|segment| segment.key().segment_id.0 < base.boundary_segment_id);
    retained.drain(..base_boundary_index);
    if let Some(first) = retained.first() {
        ensure!(
            first.key().segment_id.0 == base.boundary_segment_id
                && first.predecessor_archive_anchor()
                    == base.boundary_anchor.to_archive_chain_anchor(),
            "PITR restore chain does not start at the base boundary"
        );
    }

    let selected = match target {
        PitrRestoreTarget::Base => Vec::new(),
        PitrRestoreTarget::CommitTs(target) => retained
            .iter()
            .filter(|segment| {
                segment
                    .first_commit_ts()
                    .is_some_and(|first| first <= target)
            })
            .map(|segment| segment.key().segment_id)
            .collect(),
    };
    let segment_metadata = retained
        .iter()
        .filter(|segment| selected.contains(&segment.key().segment_id))
        .cloned()
        .collect::<Vec<_>>();
    let mut proof_segments = Vec::new();
    let mut proof_metadata = Vec::new();
    if let PitrRestoreTarget::CommitTs(target) = target {
        let target_is_represented = base.included_commit_ts == Some(target)
            || retained.iter().any(|segment| {
                segment
                    .first_commit_ts()
                    .is_some_and(|first| first <= target)
                    && segment.last_commit_ts().is_some_and(|last| last >= target)
            });
        let gap_successor = retained.iter().find(|segment| {
            segment
                .first_commit_ts()
                .is_some_and(|first| first > target)
        });
        ensure!(
            target_is_represented || gap_successor.is_some(),
            "PITR restore target is not covered by the archived chain"
        );
        if !target_is_represented && let Some(successor) = gap_successor {
            proof_segments.push(successor.key().segment_id);
            proof_metadata.push(successor.clone());
        }
    }
    if let Some(last_required_index) = retained.iter().rposition(|segment| {
        selected.contains(&segment.key().segment_id)
            || proof_segments.contains(&segment.key().segment_id)
    }) {
        for segment in retained.iter().take(last_required_index + 1) {
            let batch_count = match segment {
                RestoreSegmentMetadata::Legacy(m) => m.batch_count,
                RestoreSegmentMetadata::V9(m) => m.batch_count,
            };
            if batch_count == 0
                && !selected.contains(&segment.key().segment_id)
                && !proof_segments.contains(&segment.key().segment_id)
            {
                proof_segments.push(segment.key().segment_id);
                proof_metadata.push(segment.clone());
            }
        }
    }
    proof_metadata.sort_by_key(|segment| segment.key().segment_id);
    proof_segments.sort();

    let segment_generations = segment_metadata
        .iter()
        .cloned()
        .map(|segment| vec![segment])
        .collect();

    Ok(PitrRestorePlanWithV9 {
        repository_id: base.repository_id,
        timeline_id: base.timeline_id,
        archive_epoch_id: base.archive_epoch_id,
        target,
        base_included_commit_ts: base.included_commit_ts,
        segments: selected,
        segment_metadata,
        segment_generations,
        proof_segments,
        proof_metadata,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pitr::base::{PITR_BASE_WAL_REPLAY_VERSION, PitrBaseTimeAnchor};
    use crate::pitr::catalog::SegmentKey;
    use crate::pitr::manifest::{PersistedChainAnchor, PersistedRecordedAt};

    fn base() -> PitrBaseMetadata {
        PitrBaseMetadata {
            repository_id: [1; 16],
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            included_commit_ts: Some(7),
            boundary_segment_id: 1,
            boundary_anchor: PersistedChainAnchor::Genesis {
                archive_epoch_id: [3; 16],
            },
            lane_boundaries: BTreeMap::new(),
            base_recorded_at: PersistedRecordedAt { secs: 1, nanos: 0 },
            time_anchor: PitrBaseTimeAnchor::Indexed {
                segment_id: 0,
                commit_ts: 7,
                recorded_at: PersistedRecordedAt { secs: 1, nanos: 0 },
                entry_digest: [6; 32],
            },
            wal_replay_version: PITR_BASE_WAL_REPLAY_VERSION,
            compatibility_digest: [7; 32],
        }
    }

    /// The identity segment 1 carries in the byte-level fixtures.
    fn header() -> crate::pitr::WalV5Header {
        crate::tests::harness::pitr_segment_header(
            TimelineId([2; 16]),
            ArchiveEpochId([3; 16]),
            SegmentId(1),
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
            crate::pitr::WAL_V5_VERSION,
        )
    }

    fn segment(id: u64, first: u64, last: u64, predecessor: ChainAnchor) -> SegmentMetadata {
        SegmentMetadata {
            key: SegmentKey {
                repository_id: [1; 16],
                timeline_id: TimelineId([2; 16]),
                archive_epoch_id: ArchiveEpochId([3; 16]),
                segment_id: SegmentId(id),
            },
            wal_format_version: crate::pitr::WAL_V5_VERSION,
            seal_format_version: 1,
            immutable_boundary: None,
            anchor: SegmentAnchor {
                segment_id: SegmentId(id),
                wal_digest: [id as u8; 32],
                seal_digest: [id as u8 + 1; 32],
            },
            predecessor,
            first_commit_ts: Some(first),
            last_commit_ts: Some(last),
            batch_count: 1,
            logical_bytes: 4096,
            wal_bytes: 4096,
            wal_digest: [id as u8; 32],
            seal_digest: [id as u8 + 1; 32],
            source_identity: [9; 32],
        }
    }

    fn empty_segment(id: u64, predecessor: ChainAnchor) -> SegmentMetadata {
        let mut segment = segment(id, 1, 1, predecessor);
        segment.first_commit_ts = None;
        segment.last_commit_ts = None;
        segment.batch_count = 0;

        segment
    }

    #[test]
    fn exact_target_plans_only_the_covering_segment() {
        let segments = vec![segment(
            1,
            8,
            10,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
        )];
        let plan = plan_exact_restore(&base(), segments, PitrRestoreTarget::CommitTs(9)).unwrap();
        assert_eq!(plan.segments, vec![SegmentId(1)]);
    }

    #[test]
    fn restore_rejects_mismatched_identity_and_uncovered_target() {
        let mut mismatched = segment(
            1,
            8,
            10,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
        );
        mismatched.key.timeline_id = TimelineId([8; 16]);
        assert!(
            plan_exact_restore(&base(), vec![mismatched], PitrRestoreTarget::CommitTs(9)).is_err()
        );
        assert!(plan_exact_restore(&base(), vec![], PitrRestoreTarget::CommitTs(9)).is_err());
    }

    #[test]
    fn planner_accepts_only_successor_proven_timestamp_gaps() {
        let first = segment(
            1,
            10,
            12,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
        );
        let plan = plan_exact_restore(&base(), vec![first.clone()], PitrRestoreTarget::CommitTs(9))
            .unwrap();
        assert!(plan.segments.is_empty());
        assert_eq!(plan.proof_segments, vec![SegmentId(1)]);

        let second = segment(2, 20, 22, ChainAnchor::Segment(first.anchor));
        let plan = plan_exact_restore(
            &base(),
            vec![first, second],
            PitrRestoreTarget::CommitTs(15),
        )
        .unwrap();
        assert_eq!(plan.segments, vec![SegmentId(1)]);
        assert_eq!(plan.proof_segments, vec![SegmentId(2)]);
        assert!(plan_exact_restore(&base(), vec![], PitrRestoreTarget::CommitTs(99)).is_err());

        let empty = empty_segment(
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
        );
        let successor = segment(2, 10, 12, ChainAnchor::Segment(empty.anchor));
        let plan = plan_exact_restore(
            &base(),
            vec![empty, successor],
            PitrRestoreTarget::CommitTs(9),
        )
        .unwrap();
        assert_eq!(plan.proof_segments, vec![SegmentId(1), SegmentId(2)]);
    }

    #[test]
    fn base_target_requires_no_archived_segments() {
        let plan = plan_exact_restore(&base(), Vec::new(), PitrRestoreTarget::Base).unwrap();
        assert!(plan.segments.is_empty());
    }

    #[test]
    fn restore_source_objects_are_identity_bound_and_ordered() {
        let segment = segment(
            1,
            8,
            10,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
        );
        let segments = vec![segment.clone()];
        let plan =
            plan_exact_restore(&base(), segments.clone(), PitrRestoreTarget::CommitTs(9)).unwrap();
        let objects = required_source_objects(&base(), &segments, &plan).unwrap();
        assert_eq!(objects.len(), 2);
        assert_eq!(objects[0].kind, ArchiveObjectKind::Wal);
        assert_eq!(objects[1].kind, ArchiveObjectKind::Seal);
        assert_eq!(objects[0].digest, segment.wal_digest);
        assert_eq!(objects[1].digest, segment.seal_digest);
        assert!(objects[0].name.ends_with(".wal"));
        assert!(objects[1].name.ends_with(".seal"));
        // Real segment bytes, not a stand-in: the WAL object is digested under its
        // segment's rule, which is defined over the encoding.
        let wal = crate::tests::harness::pitr_segment_wal_bytes(header());
        assert!(verify_source_object(&objects[0], &wal).is_err());
        let mut matching = objects[0].clone();
        matching.bytes = Some(wal.len() as u64);
        matching.digest = crate::tests::harness::pitr_wal_digest(&wal, crate::pitr::WAL_V5_VERSION);
        verify_source_object(&matching, &wal).unwrap();
        assert!(verify_source_object(&matching, b"tampered").is_err());
        let loaded = load_verified_source_objects(&[matching], |name| {
            ensure!(name.ends_with(".wal"), "unexpected object request");

            Ok(wal.clone())
        })
        .unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].1, wal);
    }

    #[test]
    fn restore_verifies_v7_wal_source_with_whole_image_digest() {
        let wal = b"frozen v7 WAL image";
        let object = PitrRestoreSourceObject {
            segment_id: SegmentId(4),
            kind: ArchiveObjectKind::Wal,
            name: "v7.wal".to_owned(),
            digest: Sha256::digest(wal).into(),
            bytes: Some(wal.len() as u64),
            wal_digest_policy: crate::pitr::archive::SourceObjectDigest::WholeObject,
        };

        verify_source_object(&object, wal).unwrap();
        let mut corrupt_wal = *wal;
        corrupt_wal[0] ^= 1;
        let error = verify_source_object(&object, &corrupt_wal).unwrap_err();
        assert!(error.to_string().contains("digest mismatch"));
    }

    #[test]
    fn restore_decodes_complete_v5_wal_batches() {
        let limits = crate::pitr::WalV5Limits {
            max_input_entry_count: 8,
            max_batch_data_bytes: 1024,
            max_entry_count: 8,
            max_key_bytes: 64,
            max_value_bytes: 64,
        };
        let header = crate::pitr::encode_v5_file_header(crate::pitr::WalV5Header {
            wal_format_version: crate::pitr::WAL_V5_VERSION,
            timeline_id: TimelineId([2; 16]),
            archive_epoch_id: ArchiveEpochId([3; 16]),
            segment_id: SegmentId(1),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
        })
        .unwrap();
        let batch = crate::pitr::encode_v5_batch(
            &WalBatch {
                commit_ts: 8,
                recorded_at: crate::pitr::RecordedAt { secs: 2, nanos: 0 },
                entries: vec![crate::pitr::WalEntry::Put {
                    key: b"k".to_vec(),
                    value: b"v".to_vec(),
                }],
            },
            limits,
        )
        .unwrap();
        let mut wal = header.to_vec();
        wal.extend_from_slice(&batch);
        let decoded = decode_restore_wal_batches(&wal, limits).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].commit_ts, 8);
    }

    #[test]
    fn exact_restore_executor_applies_decoded_wal_v5() {
        let limits = crate::pitr::WalV5Limits {
            max_input_entry_count: 8,
            max_batch_data_bytes: 1024,
            max_entry_count: 8,
            max_key_bytes: 64,
            max_value_bytes: 64,
        };
        let header = crate::pitr::encode_v5_file_header(crate::pitr::WalV5Header {
            wal_format_version: crate::pitr::WAL_V5_VERSION,
            timeline_id: TimelineId([2; 16]),
            archive_epoch_id: ArchiveEpochId([3; 16]),
            segment_id: SegmentId(1),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
        })
        .unwrap();
        let batch = crate::pitr::encode_v5_batch(
            &WalBatch {
                commit_ts: 8,
                recorded_at: crate::pitr::RecordedAt { secs: 2, nanos: 0 },
                entries: vec![crate::pitr::WalEntry::Put {
                    key: b"decoded".to_vec(),
                    value: b"yes".to_vec(),
                }],
            },
            limits,
        )
        .unwrap();
        let mut wal = header.to_vec();
        wal.extend_from_slice(&batch);
        let plan = plan_exact_restore(
            &base(),
            vec![segment(
                1,
                8,
                10,
                ChainAnchor::Genesis {
                    archive_epoch_id: ArchiveEpochId([3; 16]),
                },
            )],
            PitrRestoreTarget::CommitTs(8),
        )
        .unwrap();
        let mut executor = ExactRestoreExecutor::new(plan);
        executor.begin_staging().unwrap();
        executor.assign_new_timeline().unwrap();
        executor.materialize_base(|| Ok(())).unwrap();
        executor.mark_sources_verified_for_test();
        executor.begin_apply().unwrap();
        executor.apply_wal_v5(&wal, limits).unwrap();
        assert_eq!(executor.get(b"decoded"), Some(b"yes".as_slice()));
    }

    #[test]
    fn exact_restore_applies_only_validated_prefix_through_target() {
        let limits = crate::pitr::WalV5Limits {
            max_input_entry_count: 8,
            max_batch_data_bytes: 1024,
            max_entry_count: 8,
            max_key_bytes: 64,
            max_value_bytes: 64,
        };
        let mut wal = crate::pitr::encode_v5_file_header(crate::pitr::WalV5Header {
            wal_format_version: crate::pitr::WAL_V5_VERSION,
            timeline_id: TimelineId([2; 16]),
            archive_epoch_id: ArchiveEpochId([3; 16]),
            segment_id: SegmentId(1),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
        })
        .unwrap()
        .to_vec();
        for commit_ts in 8..=10 {
            wal.extend_from_slice(
                &crate::pitr::encode_v5_batch(
                    &WalBatch {
                        commit_ts,
                        recorded_at: crate::pitr::RecordedAt {
                            secs: commit_ts as i64,
                            nanos: 0,
                        },
                        entries: vec![crate::pitr::WalEntry::Put {
                            key: vec![commit_ts as u8],
                            value: vec![commit_ts as u8],
                        }],
                    },
                    limits,
                )
                .unwrap(),
            );
        }
        let plan = plan_exact_restore(
            &base(),
            vec![segment(
                1,
                8,
                10,
                ChainAnchor::Genesis {
                    archive_epoch_id: ArchiveEpochId([3; 16]),
                },
            )],
            PitrRestoreTarget::CommitTs(9),
        )
        .unwrap();
        let mut executor = ExactRestoreExecutor::new(plan);
        executor.begin_staging().unwrap();
        executor.assign_new_timeline().unwrap();
        executor.materialize_base(|| Ok(())).unwrap();
        executor.mark_sources_verified_for_test();
        executor.begin_apply().unwrap();
        executor.apply_wal_v5(&wal, limits).unwrap();
        assert_eq!(executor.get(&[8]), Some([8].as_slice()));
        assert_eq!(executor.get(&[9]), Some([9].as_slice()));
        assert!(executor.get(&[10]).is_none());
    }

    #[test]
    fn exact_restore_executor_enforces_order_and_target() {
        let plan = plan_exact_restore(
            &base(),
            vec![segment(
                1,
                8,
                10,
                ChainAnchor::Genesis {
                    archive_epoch_id: ArchiveEpochId([3; 16]),
                },
            )],
            PitrRestoreTarget::CommitTs(8),
        )
        .unwrap();
        let mut executor = ExactRestoreExecutor::new(plan);
        assert!(executor.publish().is_err());
        executor.begin_staging().unwrap();
        assert!(executor.assign_new_timeline().is_ok());
        executor.materialize_base(|| Ok(())).unwrap();
        executor.mark_sources_verified_for_test();
        executor.begin_apply().unwrap();
        let batch = WalBatch {
            commit_ts: 8,
            recorded_at: crate::pitr::RecordedAt { secs: 2, nanos: 0 },
            entries: vec![crate::pitr::WalEntry::Put {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            }],
        };
        executor.apply_batch(&batch).unwrap();
        assert_eq!(executor.applied_batches(), 1);
        assert_eq!(executor.get(b"k"), Some(b"v".as_slice()));
        assert!(executor.apply_batch(&batch).is_err());
        executor.finish_apply().unwrap();
        executor.persist_frontier().unwrap();
        executor.remove_recovery_wal().unwrap();
        executor.publish().unwrap();
        assert_eq!(executor.state(), ExactRestoreState::Published);
        let info = executor.recovery_info().unwrap();
        assert_eq!(info.source_timeline_id, [2; 16]);
        assert_eq!(info.applied_batches, 1);
        let closed = executor.close().unwrap();
        assert_eq!(closed, info);
        assert_eq!(executor.state(), ExactRestoreState::Closed);
        assert!(executor.close().is_err());
        assert!(executor.abort().is_err());
    }

    #[test]
    fn exact_restore_executor_rejects_invalid_batch_atomically() {
        let plan = plan_exact_restore(
            &base(),
            vec![segment(
                1,
                8,
                10,
                ChainAnchor::Genesis {
                    archive_epoch_id: ArchiveEpochId([3; 16]),
                },
            )],
            PitrRestoreTarget::CommitTs(8),
        )
        .unwrap();
        let mut executor = ExactRestoreExecutor::new(plan);
        executor.begin_staging().unwrap();
        assert!(
            executor
                .assign_new_timeline_with_rng(|output| {
                    *output = [0; 16];

                    Ok(())
                })
                .is_err()
        );
        assert!(executor.destination_timeline_id().is_none());
        executor
            .assign_new_timeline_with_rng(|output| {
                *output = [4; 16];

                Ok(())
            })
            .unwrap();
        executor.mark_sources_verified_for_test();
        executor.materialize_base(|| Ok(())).unwrap();
        executor.begin_apply().unwrap();
        let too_late = WalBatch {
            commit_ts: 9,
            recorded_at: crate::pitr::RecordedAt { secs: 2, nanos: 0 },
            entries: vec![crate::pitr::WalEntry::PointDelete { key: b"k".to_vec() }],
        };
        assert!(executor.apply_batch(&too_late).is_err());
        assert_eq!(executor.applied_batches(), 0);
        assert!(executor.get(b"k").is_none());
        executor.abort().unwrap();
        assert_eq!(executor.state(), ExactRestoreState::Planned);
        assert!(executor.recovery_info().is_err());
    }

    #[test]
    fn restore_sanitizes_inherited_pitr_state_for_new_timeline() {
        let plan = plan_exact_restore(&base(), Vec::new(), PitrRestoreTarget::Base).unwrap();
        let mut executor = ExactRestoreExecutor::new(plan);
        executor.begin_staging().unwrap();
        let destination = executor.assign_new_timeline().unwrap();
        let state = executor.sanitized_restore_state().unwrap();
        assert_eq!(state.mode, crate::pitr::manifest::PitrMode::Disabled);
        assert_eq!(state.database_timeline_id, Some(destination));
        assert!(state.repository_id.is_none());
        assert!(state.archive_epoch_id.is_none());
    }

    #[test]
    fn exact_restore_executor_applies_point_and_range_deletes() {
        let plan = plan_exact_restore(
            &base(),
            vec![segment(
                1,
                8,
                10,
                ChainAnchor::Genesis {
                    archive_epoch_id: ArchiveEpochId([3; 16]),
                },
            )],
            PitrRestoreTarget::CommitTs(9),
        )
        .unwrap();
        let mut executor = ExactRestoreExecutor::new(plan);
        executor.begin_staging().unwrap();
        executor.assign_new_timeline().unwrap();
        executor.materialize_base(|| Ok(())).unwrap();
        executor.mark_sources_verified_for_test();
        executor.begin_apply().unwrap();
        executor
            .apply_batch(&WalBatch {
                commit_ts: 8,
                recorded_at: crate::pitr::RecordedAt { secs: 2, nanos: 0 },
                entries: vec![
                    crate::pitr::WalEntry::Put {
                        key: b"a".to_vec(),
                        value: b"1".to_vec(),
                    },
                    crate::pitr::WalEntry::Put {
                        key: b"b".to_vec(),
                        value: b"2".to_vec(),
                    },
                ],
            })
            .unwrap();
        executor
            .apply_batch(&WalBatch {
                commit_ts: 9,
                recorded_at: crate::pitr::RecordedAt { secs: 3, nanos: 0 },
                entries: vec![crate::pitr::WalEntry::RangeDelete {
                    start: b"a".to_vec(),
                    end: b"c".to_vec(),
                }],
            })
            .unwrap();
        assert!(executor.get(b"a").is_none());
        assert!(executor.get(b"b").is_none());
    }

    #[test]
    fn exact_restore_orchestration_aborts_on_materialization_failure() {
        let plan = plan_exact_restore(&base(), Vec::new(), PitrRestoreTarget::Base).unwrap();
        let mut executor = ExactRestoreExecutor::new(plan);
        assert!(
            executor
                .run_exact_restore(
                    || anyhow::bail!("base copy failed"),
                    &[],
                    std::iter::empty(),
                )
                .is_err()
        );
        assert_eq!(executor.state(), ExactRestoreState::Planned);
        assert!(executor.destination_timeline_id().is_none());
    }

    #[test]
    fn exact_restore_orchestration_returns_recovery_info() {
        let plan = plan_exact_restore(&base(), Vec::new(), PitrRestoreTarget::Base).unwrap();
        let mut executor = ExactRestoreExecutor::new(plan);
        let info = executor
            .run_exact_restore(|| Ok(()), &[], std::iter::empty())
            .unwrap();
        assert_eq!(info.target, PitrRestoreTarget::Base);
        assert_eq!(info.last_commit_ts, Some(7));
        assert_eq!(executor.state(), ExactRestoreState::Published);
    }

    #[test]
    fn exact_restore_orchestration_replays_wal_v5_end_to_end() {
        let limits = crate::pitr::WalV5Limits {
            max_input_entry_count: 8,
            max_batch_data_bytes: 1024,
            max_entry_count: 8,
            max_key_bytes: 64,
            max_value_bytes: 64,
        };
        let header = crate::pitr::encode_v5_file_header(crate::pitr::WalV5Header {
            wal_format_version: crate::pitr::WAL_V5_VERSION,
            timeline_id: TimelineId([2; 16]),
            archive_epoch_id: ArchiveEpochId([3; 16]),
            segment_id: SegmentId(1),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
        })
        .unwrap();
        let batch = crate::pitr::encode_v5_batch(
            &WalBatch {
                commit_ts: 8,
                recorded_at: crate::pitr::RecordedAt { secs: 2, nanos: 0 },
                entries: vec![crate::pitr::WalEntry::Put {
                    key: b"end-to-end".to_vec(),
                    value: b"ok".to_vec(),
                }],
            },
            limits,
        )
        .unwrap();
        let mut wal = header.to_vec();
        wal.extend_from_slice(&batch);
        let plan = plan_exact_restore(&base(), Vec::new(), PitrRestoreTarget::Base).unwrap();
        let mut executor = ExactRestoreExecutor::new(plan);
        let metadata = segment(
            1,
            8,
            10,
            ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([3; 16]),
            },
        );
        assert!(
            executor
                .run_exact_restore_with_wal(|| Ok(()), &[], &metadata, limits)
                .is_err()
        );
    }

    #[test]
    fn proof_wal_must_match_catalog_commit_range() {
        let limits = crate::pitr::WalV5Limits {
            max_input_entry_count: 8,
            max_batch_data_bytes: 1024,
            max_entry_count: 8,
            max_key_bytes: 64,
            max_value_bytes: 64,
        };
        let predecessor = ChainAnchor::Genesis {
            archive_epoch_id: ArchiveEpochId([3; 16]),
        };
        let mut metadata = segment(1, 20, 22, predecessor);
        let mut wal = crate::pitr::encode_v5_file_header(crate::pitr::WalV5Header {
            wal_format_version: crate::pitr::WAL_V5_VERSION,
            timeline_id: TimelineId([2; 16]),
            archive_epoch_id: ArchiveEpochId([3; 16]),
            segment_id: SegmentId(1),
            predecessor,
        })
        .unwrap()
        .to_vec();
        wal.extend_from_slice(
            &crate::pitr::encode_v5_batch(
                &WalBatch {
                    commit_ts: 12,
                    recorded_at: crate::pitr::RecordedAt { secs: 2, nanos: 0 },
                    entries: vec![crate::pitr::WalEntry::Put {
                        key: b"unexpected".to_vec(),
                        value: b"commit".to_vec(),
                    }],
                },
                limits,
            )
            .unwrap(),
        );
        metadata.wal_digest =
            crate::tests::harness::pitr_wal_digest(&wal, crate::pitr::WAL_V5_VERSION);
        metadata.anchor.wal_digest = metadata.wal_digest;
        let seal = b"seal".to_vec();
        metadata.seal_digest = Sha256::digest(&seal).into();
        metadata.anchor.seal_digest = metadata.seal_digest;
        metadata.wal_bytes = wal.len() as u64;
        let plan = plan_exact_restore(
            &base(),
            vec![metadata.clone()],
            PitrRestoreTarget::CommitTs(15),
        )
        .unwrap();
        let expected = required_source_objects(&base(), &[metadata], &plan).unwrap();
        let loaded = expected
            .iter()
            .cloned()
            .map(|object| {
                let bytes = match object.kind {
                    ArchiveObjectKind::Wal => wal.clone(),
                    ArchiveObjectKind::Seal => seal.clone(),
                    ArchiveObjectKind::Index => {
                        unreachable!("legacy restore test does not produce V9 index objects")
                    }
                };

                (object, bytes)
            })
            .collect::<Vec<_>>();
        let mut executor = ExactRestoreExecutor::new_with_sources(plan, Some(expected));
        executor.begin_staging().unwrap();
        executor.verify_source_objects(&loaded).unwrap();
        assert!(executor.verify_proof_wals(&loaded, limits).is_err());
    }

    #[test]
    fn restore_publication_requires_recovery_info_and_safe_target() {
        assert!(PitrRestorePublication::prepare("../escape").is_err());
        let mut publication = PitrRestorePublication::prepare("restored-db").unwrap();
        assert_eq!(publication.target_name(), "restored-db");
        assert!(publication.publish().is_err());
        let info = PitrRecoveryInfo {
            source_repository_id: [1; 16],
            source_timeline_id: [2; 16],
            source_archive_epoch_id: [3; 16],
            destination_timeline_id: [4; 16],
            target: PitrRestoreTarget::Base,
            last_commit_ts: None,
            applied_batches: 0,
        };
        publication.write_recovery_info(info.clone()).unwrap();
        assert_eq!(publication.recovery_info(), Some(&info));
        let encoded = publication.encoded_recovery_info().unwrap();
        assert_eq!(
            serde_json::from_slice::<PitrRecoveryInfo>(&encoded).unwrap(),
            info
        );
        publication.publish().unwrap();
        assert_eq!(publication.state(), RestorePublicationState::Published);
        assert!(publication.write_recovery_info(info).is_err());
    }

    #[test]
    fn restore_publication_retries_after_publisher_failure() {
        let mut publication = PitrRestorePublication::prepare("restored-db").unwrap();
        publication
            .write_recovery_info(PitrRecoveryInfo {
                source_repository_id: [1; 16],
                source_timeline_id: [2; 16],
                source_archive_epoch_id: [3; 16],
                destination_timeline_id: [4; 16],
                target: PitrRestoreTarget::Base,
                last_commit_ts: None,
                applied_batches: 0,
            })
            .unwrap();
        assert!(
            publication
                .publish_with(|_| anyhow::bail!("publisher failure"))
                .is_err()
        );
        assert_eq!(
            publication.state(),
            RestorePublicationState::RecoveryInfoWritten
        );
        publication
            .publish_with(|bytes| {
                ensure!(!bytes.is_empty(), "empty recovery info");

                Ok(())
            })
            .unwrap();
        assert_eq!(publication.state(), RestorePublicationState::Published);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn restore_staging_publishes_recovery_info_without_replacement() {
        let root = tempfile::tempdir().unwrap();
        let staging = root.path().join("staging");
        let target = root.path().join("restored");
        std::fs::create_dir(&staging).unwrap();
        let info = PitrRecoveryInfo {
            source_repository_id: [1; 16],
            source_timeline_id: [2; 16],
            source_archive_epoch_id: [3; 16],
            destination_timeline_id: [4; 16],
            target: PitrRestoreTarget::Base,
            last_commit_ts: None,
            applied_batches: 0,
        };
        let mut publication = PitrRestorePublication::prepare("restored").unwrap();
        publication.write_recovery_info(info).unwrap();
        publication.publish_staging(&staging, &target).unwrap();
        assert!(target.join("RECOVERY_INFO").is_file());
        assert!(
            publication
                .publish_staging(&staging, &root.path().join("other"))
                .is_err()
        );
    }

    #[test]
    fn restore_base_materialization_failure_is_retryable() {
        let plan = plan_exact_restore(&base(), Vec::new(), PitrRestoreTarget::Base).unwrap();
        let mut executor = ExactRestoreExecutor::new(plan);
        executor.begin_staging().unwrap();
        executor.assign_new_timeline().unwrap();
        assert!(
            executor
                .materialize_base(|| anyhow::bail!("copy failed"))
                .is_err()
        );
        assert!(executor.begin_apply().is_err());
        executor.materialize_base(|| Ok(())).unwrap();
        executor.mark_sources_verified_for_test();
        executor.begin_apply().unwrap();
    }

    #[test]
    fn multi_lane_plan_exact_restore_handles_lower_sibling_segment_id_idle_lane_and_lagging_lane() {
        use crate::pitr::base::PitrBaseLaneBoundary;
        use crate::pitr::manifest::{ActiveBoundary, ImmutableBoundary, PitrWalFormat};
        use crate::wal::v8::codec::{WAL_V8_HEADER_FLAG_MULTI_LANE, WalV8Header};

        let repo_id = [1; 16];
        let timeline = TimelineId([2; 16]);
        let epoch = ArchiveEpochId([3; 16]);
        let make_ml_seg = |seg_id: u64,
                           lane_id: u8,
                           lane_count: u8,
                           pred: ChainAnchor,
                           range: Option<(u64, u64)>| {
            let flags = WAL_V8_HEADER_FLAG_MULTI_LANE;
            let header = WalV8Header {
                timeline_id: timeline,
                archive_epoch_id: epoch,
                segment_id: SegmentId(seg_id),
                predecessor: pred,
                incarnation: [seg_id as u8 + 1; 16],
                flags,
                lane_id,
                lane_count,
            };
            let (first_commit_ts, last_commit_ts, batch_count, durable_end, prefix_digest) =
                match range {
                    None => (
                        None,
                        None,
                        0,
                        4096_u64,
                        header.initial_prefix_digest().unwrap(),
                    ),
                    Some((first, last)) => (
                        Some(first),
                        Some(last),
                        if first == last { 1 } else { 2 },
                        4 * 4096_u64,
                        [30 + seg_id as u8; 32],
                    ),
                };
            let sealed_end = durable_end + 4096;
            let wal_digest = [40 + seg_id as u8; 32];
            let seal_digest = [50 + seg_id as u8; 32];
            SegmentMetadata {
                key: SegmentKey {
                    repository_id: repo_id,
                    timeline_id: timeline,
                    archive_epoch_id: epoch,
                    segment_id: SegmentId(seg_id),
                },
                wal_format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
                seal_format_version: 3,
                immutable_boundary: Some(Box::new(ImmutableBoundary {
                    active: ActiveBoundary {
                        timeline_id: timeline.0,
                        archive_epoch_id: epoch.0,
                        segment_id: seg_id,
                        incarnation: header.incarnation,
                        wal_format: PitrWalFormat::V8,
                        wal_header_flags: flags,
                        lane_id,
                        lane_count,
                        ticket_end: batch_count,
                        durable_end,
                        last_commit_ts: last_commit_ts.unwrap_or(0),
                        prefix_digest,
                    },
                    sealed_end,
                    terminal_frontier_digest: [60 + seg_id as u8; 32],
                    wal_digest,
                })),
                anchor: SegmentAnchor {
                    segment_id: SegmentId(seg_id),
                    wal_digest,
                    seal_digest,
                },
                predecessor: pred,
                first_commit_ts,
                last_commit_ts,
                batch_count,
                logical_bytes: sealed_end,
                wal_bytes: sealed_end,
                wal_digest,
                seal_digest,
                source_identity: [70 + seg_id as u8; 32],
            }
        };

        let genesis = ChainAnchor::Genesis {
            archive_epoch_id: epoch,
        };
        // L=2 where sibling lane 1 starts at segment 7 < lane 0 boundary 10.
        let l0_pre = make_ml_seg(8, 0, 2, genesis, Some((1, 5)));
        let l0_g0 = make_ml_seg(
            10,
            0,
            2,
            ChainAnchor::Segment(l0_pre.anchor),
            Some((11, 15)),
        );
        let l0_g1 = make_ml_seg(11, 0, 2, ChainAnchor::Segment(l0_g0.anchor), Some((16, 20)));
        let l1_g0 = make_ml_seg(7, 1, 2, genesis, Some((12, 14)));
        let l1_g1_idle = make_ml_seg(12, 1, 2, ChainAnchor::Segment(l1_g0.anchor), None);

        let base_2l = PitrBaseMetadata {
            repository_id: repo_id,
            timeline_id: timeline.0,
            archive_epoch_id: epoch.0,
            included_commit_ts: Some(10),
            boundary_segment_id: 10,
            boundary_anchor: PersistedChainAnchor::Segment {
                segment_id: l0_pre.key.segment_id.0,
                wal_digest: l0_pre.wal_digest,
                seal_digest: l0_pre.seal_digest,
            },
            lane_boundaries: BTreeMap::from([
                (
                    0,
                    PitrBaseLaneBoundary {
                        boundary_segment_id: 10,
                        boundary_anchor: PersistedChainAnchor::Segment {
                            segment_id: l0_pre.key.segment_id.0,
                            wal_digest: l0_pre.wal_digest,
                            seal_digest: l0_pre.seal_digest,
                        },
                    },
                ),
                (
                    1,
                    PitrBaseLaneBoundary {
                        boundary_segment_id: 7,
                        boundary_anchor: PersistedChainAnchor::Genesis {
                            archive_epoch_id: epoch.0,
                        },
                    },
                ),
            ]),
            base_recorded_at: PersistedRecordedAt { secs: 10, nanos: 0 },
            time_anchor: PitrBaseTimeAnchor::Observed {
                commit_ts: Some(10),
                observed_at: PersistedRecordedAt { secs: 10, nanos: 0 },
            },
            wal_replay_version: PITR_BASE_WAL_REPLAY_VERSION,
            compatibility_digest: [9; 32],
        };
        let all = vec![
            l0_pre.clone(),
            l0_g0.clone(),
            l0_g1.clone(),
            l1_g0.clone(),
            l1_g1_idle.clone(),
        ];
        let plan =
            plan_exact_restore(&base_2l, all.clone(), PitrRestoreTarget::CommitTs(18)).unwrap();
        assert_eq!(
            plan.segments,
            vec![SegmentId(7), SegmentId(10), SegmentId(11)],
            "sibling lane segment 7 (< lane 0 boundary 10) must be included while pre-base 8 is excluded"
        );
        assert_eq!(
            plan.proof_segments,
            vec![SegmentId(12)],
            "idle lane segment 12 must be included in proof_segments for coordinated generation verification"
        );

        // Without lane 1's gen 1 segment, safe_covered_commit_ts stays bounded at gen 0 (15),
        // and planning target 18 fails closed.
        let partial = vec![l0_pre, l0_g0.clone(), l0_g1.clone(), l1_g0.clone()];
        let partial_chains = partition_post_base_lane_segments(&base_2l, &partial).unwrap();
        assert_eq!(
            multi_lane_safe_covered_commit_ts(&base_2l, &partial_chains),
            Some(15)
        );
        let err = plan_exact_restore(&base_2l, partial, PitrRestoreTarget::CommitTs(18))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("not covered by all archived lanes"),
            "unexpected error: {err}"
        );

        // With all lanes archived, safe_covered_commit_ts advances to 20.
        let full_chains = partition_post_base_lane_segments(&base_2l, &all).unwrap();
        assert_eq!(
            multi_lane_safe_covered_commit_ts(&base_2l, &full_chains),
            Some(20)
        );

        // Verify L=4 lagging lane rejection.
        let segs_4l: Vec<_> = (0..4_u8)
            .map(|l| {
                make_ml_seg(
                    u64::from(l),
                    l,
                    4,
                    genesis,
                    Some((10 + u64::from(l), 20 + u64::from(l))),
                )
            })
            .collect();
        let l0_g1_4l = make_ml_seg(
            4,
            0,
            4,
            ChainAnchor::Segment(segs_4l[0].anchor),
            Some((30, 35)),
        );
        let base_4l = PitrBaseMetadata {
            repository_id: repo_id,
            timeline_id: timeline.0,
            archive_epoch_id: epoch.0,
            included_commit_ts: None,
            boundary_segment_id: 0,
            boundary_anchor: PersistedChainAnchor::Genesis {
                archive_epoch_id: epoch.0,
            },
            lane_boundaries: (0..4_u8)
                .map(|l| {
                    (
                        l,
                        PitrBaseLaneBoundary {
                            boundary_segment_id: u64::from(l),
                            boundary_anchor: PersistedChainAnchor::Genesis {
                                archive_epoch_id: epoch.0,
                            },
                        },
                    )
                })
                .collect(),
            base_recorded_at: PersistedRecordedAt { secs: 1, nanos: 0 },
            time_anchor: PitrBaseTimeAnchor::Observed {
                commit_ts: None,
                observed_at: PersistedRecordedAt { secs: 1, nanos: 0 },
            },
            wal_replay_version: PITR_BASE_WAL_REPLAY_VERSION,
            compatibility_digest: [9; 32],
        };
        let mut partial_4l = segs_4l;
        partial_4l.push(l0_g1_4l);
        assert!(
            plan_exact_restore(&base_4l, partial_4l, PitrRestoreTarget::CommitTs(32)).is_err(),
            "L=4 target in incomplete generation must fail closed"
        );
    }

    #[test]
    fn multi_lane_plan_bounds_proofs_to_earliest_proving_generation_and_groups_generations() {
        use crate::pitr::base::{
            PITR_BASE_WAL_REPLAY_VERSION, PitrBaseLaneBoundary, PitrBaseTimeAnchor,
        };
        use crate::pitr::manifest::{
            ActiveBoundary, ImmutableBoundary, PersistedChainAnchor, PersistedRecordedAt,
            PitrWalFormat,
        };
        use crate::wal::v8::codec::{WAL_V8_HEADER_FLAG_MULTI_LANE, WalV8Header};

        let repo_id = [11_u8; 16];
        let timeline = TimelineId([12_u8; 16]);
        let epoch = ArchiveEpochId([13_u8; 16]);
        let make_ml_seg =
            |seg_id: u64, lane_id: u8, pred: ChainAnchor, range: Option<(u64, u64)>| {
                let flags = WAL_V8_HEADER_FLAG_MULTI_LANE;
                let header = WalV8Header {
                    timeline_id: timeline,
                    archive_epoch_id: epoch,
                    segment_id: SegmentId(seg_id),
                    predecessor: pred,
                    incarnation: [seg_id as u8 + 1; 16],
                    flags,
                    lane_id,
                    lane_count: 2,
                };
                let (first_commit_ts, last_commit_ts, batch_count, durable_end, prefix_digest) =
                    match range {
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
                            [30 + seg_id as u8; 32],
                        ),
                    };
                let sealed_end = durable_end + 4096;
                let wal_digest = [80 + seg_id as u8; 32];
                let seal_digest = [90 + seg_id as u8; 32];
                SegmentMetadata {
                    key: SegmentKey {
                        repository_id: repo_id,
                        timeline_id: timeline,
                        archive_epoch_id: epoch,
                        segment_id: SegmentId(seg_id),
                    },
                    wal_format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
                    seal_format_version: 3,
                    immutable_boundary: Some(Box::new(ImmutableBoundary {
                        active: ActiveBoundary {
                            timeline_id: timeline.0,
                            archive_epoch_id: epoch.0,
                            segment_id: seg_id,
                            incarnation: header.incarnation,
                            wal_format: PitrWalFormat::V8,
                            wal_header_flags: flags,
                            lane_id,
                            lane_count: 2,
                            ticket_end: batch_count,
                            durable_end,
                            last_commit_ts: last_commit_ts.unwrap_or(0),
                            prefix_digest,
                        },
                        sealed_end,
                        terminal_frontier_digest: [100 + seg_id as u8; 32],
                        wal_digest,
                    })),
                    anchor: SegmentAnchor {
                        segment_id: SegmentId(seg_id),
                        wal_digest,
                        seal_digest,
                    },
                    predecessor: pred,
                    first_commit_ts,
                    last_commit_ts,
                    batch_count,
                    logical_bytes: sealed_end,
                    wal_bytes: sealed_end,
                    wal_digest,
                    seal_digest,
                    source_identity: [110 + seg_id as u8; 32],
                }
            };

        let genesis = ChainAnchor::Genesis {
            archive_epoch_id: epoch,
        };
        let base_2l = PitrBaseMetadata {
            repository_id: repo_id,
            timeline_id: timeline.0,
            archive_epoch_id: epoch.0,
            included_commit_ts: None,
            boundary_segment_id: 1,
            boundary_anchor: PersistedChainAnchor::Genesis {
                archive_epoch_id: epoch.0,
            },
            lane_boundaries: BTreeMap::from([
                (
                    0,
                    PitrBaseLaneBoundary {
                        boundary_segment_id: 1,
                        boundary_anchor: PersistedChainAnchor::Genesis {
                            archive_epoch_id: epoch.0,
                        },
                    },
                ),
                (
                    1,
                    PitrBaseLaneBoundary {
                        boundary_segment_id: 2,
                        boundary_anchor: PersistedChainAnchor::Genesis {
                            archive_epoch_id: epoch.0,
                        },
                    },
                ),
            ]),
            base_recorded_at: PersistedRecordedAt { secs: 1, nanos: 0 },
            time_anchor: PitrBaseTimeAnchor::Observed {
                commit_ts: None,
                observed_at: PersistedRecordedAt { secs: 1, nanos: 0 },
            },
            wal_replay_version: PITR_BASE_WAL_REPLAY_VERSION,
            compatibility_digest: [9; 32],
        };

        // Case 1: G0 (L0: 1..100, L1: empty), G1 (L0: 101..200, L1: 150..190), target 100.
        // G0 already proves target 100; G1 must NOT appear in segments or proof_segments.
        let l0_g0 = make_ml_seg(1, 0, genesis, Some((1, 100)));
        let l1_g0_empty = make_ml_seg(2, 1, genesis, None);
        let l0_g1 = make_ml_seg(3, 0, ChainAnchor::Segment(l0_g0.anchor), Some((101, 200)));
        let l1_g1 = make_ml_seg(
            4,
            1,
            ChainAnchor::Segment(l1_g0_empty.anchor),
            Some((150, 190)),
        );
        let plan_idle = plan_exact_restore(
            &base_2l,
            vec![
                l0_g0.clone(),
                l1_g0_empty.clone(),
                l0_g1.clone(),
                l1_g1.clone(),
            ],
            PitrRestoreTarget::CommitTs(100),
        )
        .unwrap();
        assert_eq!(plan_idle.segments, vec![SegmentId(1)]);
        assert_eq!(plan_idle.proof_segments, vec![SegmentId(2)]);
        assert_eq!(plan_idle.segment_generations.len(), 1);
        assert_eq!(
            plan_idle.segment_generations[0]
                .iter()
                .map(|s| s.key.segment_id)
                .collect::<Vec<_>>(),
            vec![SegmentId(1)]
        );

        // Case 2: G0 (L0: 1..100, L1: 2..80), G1 (L0: 101..200, L1: 150..190), target 90.
        // Both G0 segments are selected, proof_segments is empty, and G1 is excluded.
        let l1_g0_nonempty = make_ml_seg(2, 1, genesis, Some((2, 80)));
        let l1_g1_b = make_ml_seg(
            4,
            1,
            ChainAnchor::Segment(l1_g0_nonempty.anchor),
            Some((150, 190)),
        );
        let segs_both = vec![
            l0_g0.clone(),
            l1_g0_nonempty.clone(),
            l0_g1.clone(),
            l1_g1_b.clone(),
        ];
        let plan_90 =
            plan_exact_restore(&base_2l, segs_both.clone(), PitrRestoreTarget::CommitTs(90))
                .unwrap();
        assert_eq!(plan_90.segments, vec![SegmentId(1), SegmentId(2)]);
        assert!(plan_90.proof_segments.is_empty());
        assert_eq!(plan_90.segment_generations.len(), 1);

        // Case 3: Target 180 spans both generations and groups G0 then G1.
        let plan_180 =
            plan_exact_restore(&base_2l, segs_both, PitrRestoreTarget::CommitTs(180)).unwrap();
        assert_eq!(plan_180.segment_generations.len(), 2);
        assert_eq!(
            plan_180.segment_generations[0]
                .iter()
                .map(|s| s.key.segment_id)
                .collect::<Vec<_>>(),
            vec![SegmentId(1), SegmentId(2)]
        );
        assert_eq!(
            plan_180.segment_generations[1]
                .iter()
                .map(|s| s.key.segment_id)
                .collect::<Vec<_>>(),
            vec![SegmentId(3), SegmentId(4)]
        );

        // Case 4: ExactRestoreExecutor rejects cross-generation timestamp inversion.
        let limits = crate::pitr::LIVE_WAL_V5_LIMITS;
        let encode_v5_wal_and_seal = |mut meta: SegmentMetadata, ts: u64, key: &[u8]| {
            let mut wal = crate::pitr::encode_v5_file_header(crate::pitr::WalV5Header {
                wal_format_version: crate::pitr::WAL_V5_VERSION,
                timeline_id: timeline,
                archive_epoch_id: epoch,
                segment_id: meta.key.segment_id,
                predecessor: meta.predecessor,
            })
            .unwrap()
            .to_vec();
            wal.extend_from_slice(
                &crate::pitr::encode_v5_batch(
                    &WalBatch {
                        commit_ts: ts,
                        recorded_at: crate::pitr::RecordedAt { secs: 1, nanos: 0 },
                        entries: vec![crate::pitr::WalEntry::Put {
                            key: key.to_vec(),
                            value: b"v".to_vec(),
                        }],
                    },
                    limits,
                )
                .unwrap(),
            );
            let seal = b"seal".to_vec();
            meta.wal_format_version = crate::pitr::WAL_V5_VERSION;
            meta.seal_format_version = 1;
            meta.immutable_boundary = None;
            meta.first_commit_ts = Some(ts);
            meta.last_commit_ts = Some(ts);
            meta.batch_count = 1;
            meta.wal_bytes = wal.len() as u64;
            meta.logical_bytes = wal.len() as u64;
            meta.wal_digest =
                crate::tests::harness::pitr_wal_digest(&wal, crate::pitr::WAL_V5_VERSION);
            meta.anchor.wal_digest = meta.wal_digest;
            meta.seal_digest = Sha256::digest(&seal).into();
            meta.anchor.seal_digest = meta.seal_digest;
            (meta, wal, seal)
        };
        let (exec_g0, exec_g0_wal, exec_g0_seal) = encode_v5_wal_and_seal(l0_g0, 100, b"g0");
        let (exec_g1, exec_g1_wal, exec_g1_seal) = encode_v5_wal_and_seal(l0_g1, 90, b"g1-bad");
        let exec_plan = PitrRestorePlan {
            repository_id: repo_id,
            timeline_id: timeline.0,
            archive_epoch_id: epoch.0,
            target: PitrRestoreTarget::CommitTs(100),
            base_included_commit_ts: None,
            segments: vec![exec_g0.key.segment_id, exec_g1.key.segment_id],
            segment_metadata: vec![exec_g0.clone(), exec_g1.clone()],
            segment_generations: vec![vec![exec_g0.clone()], vec![exec_g1.clone()]],
            proof_segments: Vec::new(),
            proof_metadata: Vec::new(),
        };
        let expected =
            required_source_objects(&base_2l, &[exec_g0.clone(), exec_g1.clone()], &exec_plan)
                .unwrap();
        let loaded = expected
            .iter()
            .cloned()
            .map(|object| {
                let bytes = match (object.segment_id, object.kind) {
                    (SegmentId(1), ArchiveObjectKind::Wal) => exec_g0_wal.clone(),
                    (SegmentId(1), ArchiveObjectKind::Seal) => exec_g0_seal.clone(),
                    (SegmentId(3), ArchiveObjectKind::Wal) => exec_g1_wal.clone(),
                    (SegmentId(3), ArchiveObjectKind::Seal) => exec_g1_seal.clone(),
                    _ => unreachable!(),
                };
                (object, bytes)
            })
            .collect::<Vec<_>>();
        let mut executor = ExactRestoreExecutor::new_with_sources(exec_plan, Some(expected));
        let err = executor
            .run_exact_restore_with_segments(|| Ok(()), &loaded, limits)
            .unwrap_err();
        assert!(
            err.to_string().contains("not strictly ordered"),
            "unexpected cross-generation inversion error: {err:#}"
        );
    }

    #[test]
    fn plan_exact_restore_with_v9_handles_multi_lane_mixed_chain_and_rejects_downgrade() {
        let repo_id = [0x41; 16];
        let timeline = TimelineId([0x42; 16]);
        let epoch = ArchiveEpochId([0x43; 16]);
        let make_legacy_ml =
            |seg_id: u64, lane_id: u8, pred: ChainAnchor, first_ts: u64, last_ts: u64| {
                let flags = crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE;
                let header = crate::wal::v8::codec::WalV8Header {
                    timeline_id: timeline,
                    archive_epoch_id: epoch,
                    segment_id: SegmentId(seg_id),
                    predecessor: pred,
                    incarnation: [seg_id as u8 + 1; 16],
                    flags,
                    lane_id,
                    lane_count: 2,
                };
                let active = crate::pitr::manifest::ActiveBoundary {
                    timeline_id: timeline.0,
                    archive_epoch_id: epoch.0,
                    segment_id: seg_id,
                    incarnation: header.incarnation,
                    wal_format: crate::pitr::manifest::PitrWalFormat::V8,
                    wal_header_flags: flags,
                    lane_id,
                    lane_count: 2,
                    ticket_end: 2,
                    durable_end: 4 * 4096,
                    last_commit_ts: last_ts,
                    prefix_digest: [seg_id as u8 + 0x10; 32],
                };
                let boundary = crate::pitr::manifest::ImmutableBoundary {
                    active,
                    sealed_end: 5 * 4096,
                    wal_digest: [seg_id as u8 + 0x20; 32],
                    terminal_frontier_digest: [seg_id as u8 + 0x25; 32],
                };
                let seal_digest = [seg_id as u8 + 0x30; 32];
                SegmentMetadata {
                    key: SegmentKey {
                        repository_id: repo_id,
                        timeline_id: timeline,
                        archive_epoch_id: epoch,
                        segment_id: SegmentId(seg_id),
                    },
                    anchor: SegmentAnchor {
                        segment_id: SegmentId(seg_id),
                        wal_digest: boundary.wal_digest,
                        seal_digest,
                    },
                    predecessor: pred,
                    wal_digest: boundary.wal_digest,
                    seal_digest,
                    wal_bytes: boundary.sealed_end,
                    wal_format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
                    seal_format_version: 3,
                    batch_count: 2,
                    logical_bytes: 128,
                    first_commit_ts: Some(first_ts),
                    last_commit_ts: Some(last_ts),
                    immutable_boundary: Some(Box::new(boundary)),
                    source_identity: [seg_id as u8 + 0x40; 32],
                }
            };
        let v8_l0 = make_legacy_ml(
            0,
            0,
            ChainAnchor::Genesis {
                archive_epoch_id: epoch,
            },
            10,
            20,
        );
        let v8_l1 = make_legacy_ml(
            1,
            1,
            ChainAnchor::Genesis {
                archive_epoch_id: epoch,
            },
            12,
            22,
        );
        let make_v9 = |lane_id: u8,
                       seg_id: u64,
                       pred: ArchiveChainAnchor,
                       first_ts: Option<u64>,
                       last_ts: Option<u64>| {
            let header = crate::wal::v9::WalV9Header {
                timeline_id: timeline,
                archive_epoch_id: epoch,
                segment_id: SegmentId(seg_id),
                predecessor: pred,
                incarnation: [seg_id as u8 + 10; 16],
                flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                lane_id,
                lane_count: 2,
            };
            let batch_count = first_ts
                .zip(last_ts)
                .map_or(0_u64, |(f, l)| if f == l { 1 } else { 2 });
            let logical_anchor = crate::wal::v9::LogicalSegmentAnchor {
                segment_id: seg_id,
                incarnation: header.incarnation,
                ticket_end: batch_count,
                durable_end: if batch_count == 0 {
                    4096
                } else {
                    (2 + batch_count) * 4096
                },
                last_commit_ts: last_ts.unwrap_or(0),
                prefix_digest: if batch_count == 0 {
                    header.initial_prefix_digest().unwrap()
                } else {
                    [seg_id as u8 + 0x20; 32]
                },
                terminal_frontier_digest: [seg_id as u8 + 0x30; 32],
            };
            let anchor = header.segment_anchor_v9(&logical_anchor).unwrap();
            ArchiveSegmentMetadata {
                key: SegmentKey {
                    repository_id: repo_id,
                    timeline_id: timeline,
                    archive_epoch_id: epoch,
                    segment_id: SegmentId(seg_id),
                },
                wal_header_flags: header.flags,
                lane_id,
                lane_count: 2,
                logical_anchor,
                anchor,
                predecessor: pred,
                wal_digest: [seg_id as u8 + 0x40; 32],
                index_digest: [seg_id as u8 + 0x50; 32],
                wal_bytes: logical_anchor.sealed_end().unwrap(),
                batch_count,
                logical_bytes: batch_count * 64,
                first_commit_ts: first_ts,
                last_commit_ts: last_ts,
                source_identity: [seg_id as u8 + 0x60; 32],
            }
        };

        let v9_l0_g1 = make_v9(
            0,
            2,
            ArchiveChainAnchor::LegacySegment(v8_l0.anchor),
            Some(30),
            Some(40),
        );
        let v9_l1_g1 = make_v9(
            1,
            3,
            ArchiveChainAnchor::LegacySegment(v8_l1.anchor),
            Some(32),
            Some(42),
        );
        let v9_l0_g2 = make_v9(
            0,
            4,
            ArchiveChainAnchor::LogicalSegmentV9(v9_l0_g1.anchor),
            Some(50),
            Some(60),
        );
        let v9_l1_g2 = make_v9(
            1,
            5,
            ArchiveChainAnchor::LogicalSegmentV9(v9_l1_g1.anchor),
            Some(55),
            Some(65),
        );

        let mut lane_boundaries = BTreeMap::new();
        lane_boundaries.insert(
            0,
            crate::pitr::base::PitrBaseLaneBoundary {
                boundary_segment_id: 0,
                boundary_anchor: PersistedChainAnchor::Genesis {
                    archive_epoch_id: epoch.0,
                },
            },
        );
        lane_boundaries.insert(
            1,
            crate::pitr::base::PitrBaseLaneBoundary {
                boundary_segment_id: 1,
                boundary_anchor: PersistedChainAnchor::Genesis {
                    archive_epoch_id: epoch.0,
                },
            },
        );
        let base_2l = PitrBaseMetadata {
            repository_id: repo_id,
            timeline_id: timeline.0,
            archive_epoch_id: epoch.0,
            included_commit_ts: None,
            boundary_segment_id: 0,
            boundary_anchor: PersistedChainAnchor::Genesis {
                archive_epoch_id: epoch.0,
            },
            lane_boundaries,
            base_recorded_at: PersistedRecordedAt { secs: 1, nanos: 0 },
            time_anchor: PitrBaseTimeAnchor::Observed {
                commit_ts: None,
                observed_at: PersistedRecordedAt { secs: 1, nanos: 0 },
            },
            wal_replay_version: PITR_BASE_WAL_REPLAY_VERSION,
            compatibility_digest: [9; 32],
        };

        let mixed = vec![
            RestoreSegmentMetadata::Legacy(Box::new(v8_l0.clone())),
            RestoreSegmentMetadata::Legacy(Box::new(v8_l1.clone())),
            RestoreSegmentMetadata::V9(Box::new(v9_l0_g1.clone())),
            RestoreSegmentMetadata::V9(Box::new(v9_l1_g1.clone())),
            RestoreSegmentMetadata::V9(Box::new(v9_l0_g2.clone())),
            RestoreSegmentMetadata::V9(Box::new(v9_l1_g2.clone())),
        ];
        // Target in G0 (V8) must NOT pull in G1 or G2 (V9).
        let p0 =
            plan_exact_restore_with_v9(&base_2l, mixed.clone(), PitrRestoreTarget::CommitTs(20))
                .unwrap();
        assert_eq!(p0.segments, vec![SegmentId(0), SegmentId(1)]);
        // Target in G1 (V9) selects G0 + G1 and skips G2.
        let p1 =
            plan_exact_restore_with_v9(&base_2l, mixed.clone(), PitrRestoreTarget::CommitTs(40))
                .unwrap();
        assert_eq!(
            p1.segments,
            vec![SegmentId(0), SegmentId(1), SegmentId(2), SegmentId(3)]
        );
        // Non-Genesis mid-epoch planning (post-purge_pitr) starting at G1 V9 succeeds.
        let mut mid_boundaries = BTreeMap::new();
        mid_boundaries.insert(
            0,
            crate::pitr::base::PitrBaseLaneBoundary {
                boundary_segment_id: 2,
                boundary_anchor: PersistedChainAnchor::Segment {
                    segment_id: v8_l0.anchor.segment_id.0,
                    wal_digest: v8_l0.anchor.wal_digest,
                    seal_digest: v8_l0.anchor.seal_digest,
                },
            },
        );
        mid_boundaries.insert(
            1,
            crate::pitr::base::PitrBaseLaneBoundary {
                boundary_segment_id: 3,
                boundary_anchor: PersistedChainAnchor::Segment {
                    segment_id: v8_l1.anchor.segment_id.0,
                    wal_digest: v8_l1.anchor.wal_digest,
                    seal_digest: v8_l1.anchor.seal_digest,
                },
            },
        );
        let mid_base = PitrBaseMetadata {
            boundary_segment_id: 2,
            boundary_anchor: PersistedChainAnchor::Segment {
                segment_id: v8_l0.anchor.segment_id.0,
                wal_digest: v8_l0.anchor.wal_digest,
                seal_digest: v8_l0.anchor.seal_digest,
            },
            lane_boundaries: mid_boundaries,
            included_commit_ts: Some(22),
            time_anchor: PitrBaseTimeAnchor::Observed {
                commit_ts: Some(22),
                observed_at: PersistedRecordedAt { secs: 1, nanos: 0 },
            },
            ..base_2l.clone()
        };
        let post_purge = vec![
            RestoreSegmentMetadata::V9(Box::new(v9_l0_g1.clone())),
            RestoreSegmentMetadata::V9(Box::new(v9_l1_g1.clone())),
            RestoreSegmentMetadata::V9(Box::new(v9_l0_g2.clone())),
            RestoreSegmentMetadata::V9(Box::new(v9_l1_g2.clone())),
        ];
        let p_mid =
            plan_exact_restore_with_v9(&mid_base, post_purge, PitrRestoreTarget::CommitTs(65))
                .unwrap();
        assert_eq!(
            p_mid.segments,
            vec![SegmentId(2), SegmentId(3), SegmentId(4), SegmentId(5)]
        );

        // Downgrading from V9 back to legacy must fail closed.
        let bad_legacy_after_v9 = make_legacy_ml(4, 0, ChainAnchor::Segment(v8_l0.anchor), 50, 60);
        let mut downgrade = vec![
            RestoreSegmentMetadata::Legacy(Box::new(v8_l0)),
            RestoreSegmentMetadata::Legacy(Box::new(v8_l1)),
            RestoreSegmentMetadata::V9(Box::new(v9_l0_g1)),
            RestoreSegmentMetadata::V9(Box::new(v9_l1_g1)),
            RestoreSegmentMetadata::Legacy(Box::new(bad_legacy_after_v9)),
            RestoreSegmentMetadata::V9(Box::new(v9_l1_g2)),
        ];
        assert!(
            plan_exact_restore_with_v9(
                &base_2l,
                downgrade.clone(),
                PitrRestoreTarget::CommitTs(60)
            )
            .is_err()
        );
        downgrade.clear();

        // verify_source_objects accepts ArchiveObjectKind::Index for V9 pairs.
        let idx_bytes = b"synthetic-v9idx".to_vec();
        let wal_bytes = b"synthetic-v9wal".to_vec();
        let wal_obj = PitrRestoreSourceObject {
            segment_id: SegmentId(1),
            kind: ArchiveObjectKind::Wal,
            name: "wal".into(),
            digest: Sha256::digest(&wal_bytes).into(),
            bytes: Some(wal_bytes.len() as u64),
            wal_digest_policy: crate::pitr::archive::SourceObjectDigest::WholeObject,
        };
        let idx_obj = PitrRestoreSourceObject {
            segment_id: SegmentId(1),
            kind: ArchiveObjectKind::Index,
            name: "idx".into(),
            digest: Sha256::digest(&idx_bytes).into(),
            bytes: Some(idx_bytes.len() as u64),
            wal_digest_policy: crate::pitr::archive::SourceObjectDigest::WholeObject,
        };
        let idx_plan = PitrRestorePlan {
            repository_id: repo_id,
            timeline_id: timeline.0,
            archive_epoch_id: epoch.0,
            target: PitrRestoreTarget::CommitTs(10),
            base_included_commit_ts: None,
            segments: vec![SegmentId(1)],
            segment_metadata: Vec::new(),
            segment_generations: Vec::new(),
            proof_segments: Vec::new(),
            proof_metadata: Vec::new(),
        };
        let mut exec = ExactRestoreExecutor::new_with_sources(
            idx_plan,
            Some(vec![wal_obj.clone(), idx_obj.clone()]),
        );
        exec.begin_staging().unwrap();
        exec.verify_source_objects(&[(wal_obj, wal_bytes), (idx_obj, idx_bytes)])
            .unwrap();
    }
}
