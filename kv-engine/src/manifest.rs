use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use anyhow::{Context, Ok, Result, ensure};
use parking_lot::{Mutex, MutexGuard};
use serde::{Deserialize, Serialize};

use crate::{
    compact::CompactionTask, lsm_storage::InstalledCompactionFilter,
    pitr::manifest::PitrManifestRecord,
};

pub(crate) struct Manifest {
    file: Arc<Mutex<File>>,
    path: PathBuf,
    durability_uncertain: AtomicBool,
    v8_compatibility_guarded: AtomicBool,
    v8_compatibility_snapshot: AtomicBool,
    multi_lane_compatibility_guarded: AtomicBool,
    multi_lane_compatibility_snapshot: AtomicBool,
    v8_compatibility_generation: AtomicU64,
    v8_compatibility_snapshot_lock: Mutex<()>,
}

#[cfg(test)]
static MANIFEST_SYNC_FAILURE: std::sync::Mutex<Option<PathBuf>> = std::sync::Mutex::new(None);

#[cfg(test)]
pub(crate) fn set_manifest_sync_failure(path: &Path) {
    *MANIFEST_SYNC_FAILURE.lock().unwrap() = Some(path.to_path_buf());
}

/// Current manifest format version for MVCC-enabled databases.
/// Version numbers align with the feature phase: 2 = MVCC Phase 2
/// (format hardening), 3 = compaction filters, 4 = range tombstones,
/// 5 = TTL (native key-value time-to-live). Version 6 reserves immutable-file
/// identities for incremental backup and is published only once every immutable
/// write path maintains that metadata. Version 7 requires every snapshot to
/// carry PITR state, so manifest snapshot replacement cannot discard it.
/// Version 8 requires explicit PITR obligation WAL-format markers and retains
/// immutable v7 sealing boundaries. Version 9 requires a durable Active v7
/// boundary for every sealed v7 successor. Version 10 retains the intended empty
/// v7 successor in pending legacy migration snapshots. Snapshots before version
/// 9 select legacy Active-boundary recovery.
/// Version 0 is reserved to mean "legacy/field-absent" and must never be
/// assigned as a valid format version.
pub const MANIFEST_FORMAT_VERSION: u32 = 10;

/// The immutable file kinds that can be referenced by a physical backup.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ImmutableFileKind {
    Sst,
    Vlog,
}

/// Persisted identity for a fully published immutable file.
///
/// Phase 1 fixes the algorithm to SHA-256. This is stored in manifest
/// snapshots so normal incremental backups need not hash unchanged source
/// files merely to decide object reuse.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImmutableFileMetadata {
    pub kind: ImmutableFileKind,
    pub file_id: u64,
    pub file_size: u64,
    pub file_checksum: [u8; 32],
}

impl ImmutableFileMetadata {
    /// Returns the logical identity used to match immutable files across snapshots.
    pub fn identity(&self) -> (ImmutableFileKind, u64) {
        (self.kind, self.file_id)
    }

    /// Returns whether another metadata record describes the same immutable bytes.
    pub fn matches(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.file_id == other.file_id
            && self.file_size == other.file_size
            && self.file_checksum == other.file_checksum
    }
}

#[cfg(test)]
mod manifest_revalidation_tests {
    use super::{Manifest, ManifestRecord};
    use std::io::Write;

    #[test]
    fn revalidation_reports_whether_a_batch_is_already_appended() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = Manifest::create(dir.path().join("MANIFEST")).unwrap();
        let state_lock = parking_lot::Mutex::new(());
        let state_guard = state_lock.lock();
        let appended = [ManifestRecord::Flush(1)];

        assert!(
            !manifest.revalidate_appended_records(&appended, 0).unwrap(),
            "a batch that was never appended must not revalidate"
        );

        manifest.add_records(&state_guard, &appended).unwrap();
        assert!(
            manifest.revalidate_appended_records(&appended, 0).unwrap(),
            "an appended batch must revalidate as present"
        );
        let after_first = manifest.current_length().unwrap();
        assert!(
            !manifest
                .revalidate_appended_records(&[ManifestRecord::Flush(2)], after_first)
                .unwrap(),
            "a different batch must not match the appended suffix"
        );
    }

    #[test]
    fn revalidation_discards_a_short_write_so_recovery_can_still_read_the_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        let length_before = manifest.current_length().unwrap();
        let batch = [ManifestRecord::Flush(7)];
        let mut encoded = Vec::new();
        for record in &batch {
            serde_json::to_writer(&mut encoded, record).unwrap();
        }
        assert!(encoded.len() > 4);

        // A failing `write_all` can leave a proper prefix of the batch behind.
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        file.write_all(&encoded[..encoded.len() / 2]).unwrap();
        file.sync_all().unwrap();

        assert!(
            !manifest
                .revalidate_appended_records(&batch, length_before)
                .unwrap(),
            "a partial append is not a landed batch, so it must not read as present"
        );
        let after = std::fs::read(&path).unwrap();
        assert_eq!(
            after.len() as u64,
            length_before,
            "the partial prefix must be discarded, not stranded in the stream"
        );
        // Discarding it is what makes the answer usable: recovery parses the
        // manifest as JSON, so a torn tail would make the database refuse to open.
        let parsed = serde_json::Deserializer::from_slice(&after)
            .into_iter::<ManifestRecord>()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert!(parsed.is_empty());
    }

    /// Appends write at the manifest descriptor's current offset rather than at
    /// the end, so discarding a partial prefix from a second descriptor leaves
    /// that offset past the new end and the next record lands behind a run of
    /// zeros. Recovery parses the manifest as JSON, so that corrupts the stream
    /// in the middle instead of merely ending it.
    #[test]
    fn revalidation_keeps_the_manifest_offset_with_its_length() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        let state_lock = parking_lot::Mutex::new(());
        let state_guard = state_lock.lock();

        manifest
            .add_records(&state_guard, &[ManifestRecord::Flush(1)])
            .unwrap();
        let length_before = manifest.current_length().unwrap();
        assert!(length_before > 0);

        let mut encoded = Vec::new();
        serde_json::to_writer(&mut encoded, &ManifestRecord::Flush(7)).unwrap();
        assert!(encoded.len() > 4);
        // The partial prefix a failing `write_all` leaves, written through the
        // manifest's own descriptor so its offset moves exactly as it would.
        {
            let mut file = manifest.file.lock();
            file.write_all(&encoded[..encoded.len() / 2]).unwrap();
            file.sync_all().unwrap();
        }

        assert!(
            !manifest
                .revalidate_appended_records(&[ManifestRecord::Flush(7)], length_before)
                .unwrap(),
            "a partial append is not a landed batch"
        );
        assert_eq!(manifest.current_length().unwrap(), length_before);

        // The next append has to follow the last good record directly.
        manifest
            .add_records(&state_guard, &[ManifestRecord::Flush(8)])
            .unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let parsed = serde_json::Deserializer::from_slice(&bytes)
            .into_iter::<ManifestRecord>()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(parsed.len(), 2, "both records must be readable");
        assert!(matches!(&parsed[0], ManifestRecord::Flush(1)));
        assert!(matches!(&parsed[1], ManifestRecord::Flush(8)));
    }

    #[test]
    fn failpoint_recovery_discards_an_incomplete_segment_sealed_after_its_intent() {
        use super::ManifestRecord;
        use crate::pitr::manifest::{PersistedChainAnchor, PitrManifestRecord};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        let state_lock = parking_lot::Mutex::new(());
        let state_guard = state_lock.lock();
        let seal_started = ManifestRecord::Pitr(PitrManifestRecord::SealStarted {
            segment_id: 7,
            successor_segment_id: 8,
            logical_length: 4096,
            immutable_boundary: None,
        });
        manifest.add_records(&state_guard, &[seal_started]).unwrap();
        let valid_length = manifest.current_length().unwrap();

        let mut encoded = Vec::new();
        serde_json::to_writer(
            &mut encoded,
            &ManifestRecord::Pitr(PitrManifestRecord::SegmentSealed {
                segment_id: 7,
                segment_anchor: PersistedChainAnchor::Genesis {
                    archive_epoch_id: [1; 16],
                },
                last_recorded_at: None,
                last_commit_anchor: None,
                successor_active_boundary: None,
            }),
        )
        .unwrap();
        let partial_len = encoded.len() / 2;
        assert!(
            encoded[..partial_len].starts_with(b"{\"Pitr\":{\"SegmentSealed\":{\"segment_id\":7,")
        );
        {
            let mut file = manifest.file.lock();
            file.write_all(&encoded[..partial_len]).unwrap();
            file.sync_all().unwrap();
        }
        drop(state_guard);
        drop(manifest);

        let (recovered, records) = Manifest::recover(&path).unwrap();
        assert_eq!(records.len(), 1);
        assert!(matches!(
            records.first(),
            Some(ManifestRecord::Pitr(PitrManifestRecord::SealStarted {
                segment_id: 7,
                ..
            }))
        ));
        assert_eq!(recovered.current_length().unwrap(), valid_length);

        let recovered_bytes = std::fs::read(&path).unwrap();
        let parsed = serde_json::Deserializer::from_slice(&recovered_bytes)
            .into_iter::<ManifestRecord>()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(parsed.len(), 1);
    }

    #[test]
    fn failpoint_recovery_discards_an_incomplete_segment_sealed_after_migration_intent() {
        use super::ManifestRecord;
        use crate::pitr::manifest::{ActiveBoundary, PersistedChainAnchor, PitrManifestRecord};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        let state_lock = parking_lot::Mutex::new(());
        let state_guard = state_lock.lock();
        manifest
            .add_records(
                &state_guard,
                &[ManifestRecord::Pitr(PitrManifestRecord::MigrationStarted {
                    segment_id: 7,
                    successor_segment_id: 8,
                    logical_length: 4096,
                    successor_active_boundary: ActiveBoundary {
                        timeline_id: [1; 16],
                        archive_epoch_id: [2; 16],
                        segment_id: 8,
                        incarnation: [3; 16],
                        wal_format: crate::pitr::manifest::PitrWalFormat::V7,
                        ticket_end: 0,
                        durable_end: 4096,
                        last_commit_ts: 0,
                        prefix_digest: [4; 32],
                        wal_header_flags: 0,
                        lane_id: 0,
                        lane_count: 0,
                    },
                })],
            )
            .unwrap();
        let valid_length = manifest.current_length().unwrap();

        let mut encoded = Vec::new();
        serde_json::to_writer(
            &mut encoded,
            &ManifestRecord::Pitr(PitrManifestRecord::SegmentSealed {
                segment_id: 7,
                segment_anchor: PersistedChainAnchor::Genesis {
                    archive_epoch_id: [2; 16],
                },
                last_recorded_at: None,
                last_commit_anchor: None,
                successor_active_boundary: None,
            }),
        )
        .unwrap();
        let partial_len = encoded.len() / 2;
        assert!(
            encoded[..partial_len].starts_with(b"{\"Pitr\":{\"SegmentSealed\":{\"segment_id\":7,")
        );
        {
            let mut file = manifest.file.lock();
            file.write_all(&encoded[..partial_len]).unwrap();
            file.sync_all().unwrap();
        }
        drop(state_guard);
        drop(manifest);

        let (recovered, records) = Manifest::recover(&path).unwrap();
        assert_eq!(records.len(), 1);
        assert!(matches!(
            records.first(),
            Some(ManifestRecord::Pitr(PitrManifestRecord::MigrationStarted {
                segment_id: 7,
                successor_segment_id: 8,
                ..
            }))
        ));
        assert_eq!(recovered.current_length().unwrap(), valid_length);
    }

    #[test]
    fn failpoint_recovery_retains_sealing_intent_across_unrelated_progress() {
        use crate::pitr::manifest::{PersistedRecordedAt, PitrManifestRecord};

        for (progress, recoverable) in [
            (PitrManifestRecord::SegmentReclaimed { segment_id: 6 }, true),
            (
                PitrManifestRecord::RecordedAtAdvanced {
                    recorded_at: PersistedRecordedAt {
                        secs: 10,
                        nanos: 42,
                    },
                },
                true,
            ),
            (
                PitrManifestRecord::SegmentReclaimed { segment_id: 7 },
                false,
            ),
            (
                PitrManifestRecord::RecordedAtAdvanced {
                    recorded_at: PersistedRecordedAt {
                        secs: 10,
                        nanos: 1_000_000_000,
                    },
                },
                false,
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("MANIFEST");
            let prefix = [
                ManifestRecord::Pitr(PitrManifestRecord::SealStarted {
                    segment_id: 7,
                    successor_segment_id: 8,
                    logical_length: 4096,
                    immutable_boundary: None,
                }),
                ManifestRecord::Pitr(progress),
            ];
            let mut prefix_bytes = Vec::new();
            for record in &prefix {
                serde_json::to_writer(&mut prefix_bytes, record).unwrap();
            }
            let mut bytes = prefix_bytes.clone();
            bytes.extend_from_slice(
                b"{\"Pitr\":{\"SegmentSealed\":{\"segment_id\":7,\"segment_anchor\":",
            );
            std::fs::write(&path, &bytes).unwrap();

            let recovered = Manifest::recover(&path);
            if recoverable {
                let (manifest, records) = recovered.unwrap();
                assert_eq!(records.len(), prefix.len());
                assert_eq!(
                    manifest.current_length().unwrap(),
                    prefix_bytes.len() as u64
                );
                assert_eq!(std::fs::read(&path).unwrap(), prefix_bytes);
            } else {
                assert!(
                    recovered.is_err(),
                    "invalid time or progress on the recovered segment must not authorize salvage"
                );
                assert_eq!(std::fs::read(&path).unwrap(), bytes);
            }
        }
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn failpoint_partial_segment_sealed_skipped_crash_hit_keeps_one_record() {
        use crate::{
            chaos::failpoint::{
                PARALLEL_WAL_CRASH_MARKER_ENV, PARALLEL_WAL_CRASH_OCCURRENCE_ENV,
                PARALLEL_WAL_CRASH_POINT_ENV,
            },
            pitr::manifest::{PersistedChainAnchor, PitrManifestRecord},
        };

        const CHILD_PATH_ENV: &str = "TOY_KV_MANIFEST_SKIPPED_CRASH_CHILD_PATH";
        let sealed = ManifestRecord::Pitr(PitrManifestRecord::SegmentSealed {
            segment_id: 7,
            segment_anchor: PersistedChainAnchor::Genesis {
                archive_epoch_id: [1; 16],
            },
            last_recorded_at: None,
            last_commit_anchor: None,
            successor_active_boundary: None,
        });
        if let Some(path) = std::env::var_os(CHILD_PATH_ENV) {
            let manifest = Manifest::create(path).unwrap();
            manifest.add_record_when_init(sealed).unwrap();
            manifest
                .add_record_when_init(ManifestRecord::Flush(8))
                .unwrap();
            return;
        }

        // A child isolates the process-global crash occurrence counter and
        // selector from other library tests.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("manifest::manifest_revalidation_tests::failpoint_partial_segment_sealed_skipped_crash_hit_keeps_one_record")
            .arg("--nocapture")
            .env(CHILD_PATH_ENV, &path)
            .env(
                PARALLEL_WAL_CRASH_POINT_ENV,
                "pitr.manifest.after_segment_sealed_partial_append",
            )
            .env(PARALLEL_WAL_CRASH_OCCURRENCE_ENV, "2")
            .env(PARALLEL_WAL_CRASH_MARKER_ENV, dir.path().join("crash.marker"))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "skipped crash child failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let mut expected = serde_json::to_vec(&sealed).unwrap();
        serde_json::to_writer(&mut expected, &ManifestRecord::Flush(8)).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), expected);
        let (_, records) = Manifest::recover(&path).unwrap();
        assert_eq!(records.len(), 2);
    }

    #[test]
    fn recovery_rejects_an_incomplete_flush_v3_even_with_a_valid_prefix() {
        use super::ManifestRecord;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        let state_lock = parking_lot::Mutex::new(());
        let state_guard = state_lock.lock();
        manifest
            .add_records(
                &state_guard,
                &[ManifestRecord::FlushV3(1, Vec::new(), Vec::new())],
            )
            .unwrap();

        let mut encoded = Vec::new();
        serde_json::to_writer(
            &mut encoded,
            &ManifestRecord::FlushV3(2, Vec::new(), Vec::new()),
        )
        .unwrap();
        {
            let mut file = manifest.file.lock();
            file.write_all(&encoded[..encoded.len() / 2]).unwrap();
            file.sync_all().unwrap();
        }
        drop(state_guard);
        drop(manifest);

        assert!(
            Manifest::recover(&path).is_err(),
            "a torn FlushV3 may be acknowledged state and must remain corruption"
        );
    }

    #[test]
    fn recovery_rejects_a_non_eof_manifest_parse_error() {
        use super::ManifestRecord;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        let state_lock = parking_lot::Mutex::new(());
        let state_guard = state_lock.lock();
        manifest
            .add_records(&state_guard, &[ManifestRecord::Flush(1)])
            .unwrap();
        {
            let mut file = manifest.file.lock();
            file.write_all(b"not-json").unwrap();
            file.sync_all().unwrap();
        }
        drop(state_guard);
        drop(manifest);

        assert!(
            Manifest::recover(&path).is_err(),
            "recovery must not silently truncate a syntactically invalid suffix"
        );
    }

    #[test]
    fn recovery_rejects_an_incomplete_first_record_without_a_prefix() {
        use super::ManifestRecord;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        let mut encoded = Vec::new();
        serde_json::to_writer(&mut encoded, &ManifestRecord::FormatVersion(10)).unwrap();
        {
            let mut file = manifest.file.lock();
            file.write_all(&encoded[..encoded.len() / 2]).unwrap();
            file.sync_all().unwrap();
        }
        drop(manifest);

        assert!(
            Manifest::recover(&path).is_err(),
            "a torn initial record without a complete prefix must not open as a new database"
        );
    }

    #[test]
    fn recovery_rejects_an_incomplete_generic_tail_after_a_snapshot() {
        use super::ManifestRecord;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        manifest
            .snapshot(ManifestRecord::Snapshot {
                l0_sstables: Vec::new(),
                levels: Vec::new(),
                range_only_ssts: Vec::new(),
                next_sst_id: 0,
                vlog_references: Vec::new(),
                imm_memtable_ids: Vec::new(),
                pitr_memtable_segments: Vec::new(),
                active_compaction_filters: Vec::new(),
                next_compaction_filter_id: 0,
                format_version: super::MANIFEST_FORMAT_VERSION,
                immutable_file_metadata: Vec::new(),
                pitr_state: Some(crate::pitr::manifest::PitrState::default()),
            })
            .unwrap();

        let mut encoded = Vec::new();
        serde_json::to_writer(&mut encoded, &ManifestRecord::FormatVersion(10)).unwrap();
        {
            let mut file = manifest.file.lock();
            file.write_all(&encoded[..encoded.len() / 2]).unwrap();
            file.sync_all().unwrap();
        }
        drop(manifest);

        let original_manifest = std::fs::read(&path).unwrap();
        assert!(
            Manifest::recover(&path).is_err(),
            "a snapshot does not authorize discarding an unrelated incomplete record"
        );
        assert_eq!(std::fs::read(&path).unwrap(), original_manifest);
        assert!(
            Manifest::snapshot_path(&path).exists(),
            "failed recovery must preserve the validated snapshot"
        );
    }
}

#[cfg(test)]
mod v8_compatibility_guard_tests {
    use std::fs::File;

    use serde::Deserialize;

    use super::{MANIFEST_FORMAT_VERSION, Manifest, ManifestRecord};

    fn snapshot(next_sst_id: usize) -> ManifestRecord {
        ManifestRecord::Snapshot {
            l0_sstables: Vec::new(),
            levels: Vec::new(),
            range_only_ssts: Vec::new(),
            next_sst_id,
            vlog_references: Vec::new(),
            imm_memtable_ids: Vec::new(),
            pitr_memtable_segments: Vec::new(),
            active_compaction_filters: Vec::new(),
            next_compaction_filter_id: 0,
            format_version: MANIFEST_FORMAT_VERSION,
            immutable_file_metadata: Vec::new(),
            pitr_state: Some(crate::pitr::manifest::PitrState::default()),
        }
    }

    fn read_records(path: &std::path::Path) -> Vec<ManifestRecord> {
        let bytes = std::fs::read(path).unwrap();

        serde_json::Deserializer::from_slice(&bytes)
            .into_iter::<ManifestRecord>()
            .collect::<serde_json::Result<Vec<_>>>()
            .unwrap()
    }

    fn write_wrapped_snapshot(path: &std::path::Path, snapshot_id: u64, record: ManifestRecord) {
        let snapshot_path = Manifest::snapshot_path(path);
        let mut file = File::create(snapshot_path).unwrap();
        serde_json::to_writer(
            &mut file,
            &ManifestRecord::V8Snapshot {
                snapshot_id,
                snapshot: Box::new(record),
            },
        )
        .unwrap();
        file.sync_all().unwrap();
    }

    #[test]
    fn publishing_and_recovering_guard_keeps_unknown_snapshot_and_log_marker() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        manifest
            .publish_v8_compatibility_guard(snapshot(2))
            .unwrap();
        assert!(manifest.v8_compatibility_guard_ready());

        let wrapped: ManifestRecord =
            serde_json::from_slice(&std::fs::read(Manifest::snapshot_path(&path)).unwrap())
                .unwrap();
        assert!(matches!(
            wrapped,
            ManifestRecord::V8Snapshot {
                snapshot_id: 1,
                snapshot,
            } if matches!(*snapshot, ManifestRecord::Snapshot { next_sst_id: 2, .. })
        ));
        assert!(matches!(
            read_records(&path).as_slice(),
            [ManifestRecord::V8CompatibilityGuard {
                format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
                snapshot_id: 1,
            }]
        ));
        drop(manifest);

        let (manifest, records) = Manifest::recover(&path).unwrap();
        assert!(manifest.v8_compatibility_guard_ready());
        assert!(matches!(
            records.as_slice(),
            [ManifestRecord::Snapshot { next_sst_id: 2, .. }]
        ));

        manifest.snapshot(snapshot(3)).unwrap();
        assert!(matches!(
            read_records(&path).as_slice(),
            [ManifestRecord::V8CompatibilityGuard {
                format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
                snapshot_id: 2,
            }]
        ));
        drop(manifest);
        let (manifest, records) = Manifest::recover(&path).unwrap();
        assert!(manifest.v8_compatibility_guard_ready());
        assert!(matches!(
            records.as_slice(),
            [ManifestRecord::Snapshot { next_sst_id: 3, .. }]
        ));
    }

    #[test]
    fn recovery_cuts_old_log_at_matching_snapshot_generation_and_keeps_suffix() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        manifest
            .add_records_when_init(&[
                ManifestRecord::Flush(1),
                ManifestRecord::V8CompatibilityGuard {
                    format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
                    snapshot_id: 1,
                },
                ManifestRecord::Flush(2),
                ManifestRecord::V8CompatibilityGuard {
                    format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
                    snapshot_id: 2,
                },
                ManifestRecord::Flush(3),
            ])
            .unwrap();
        write_wrapped_snapshot(&path, 2, snapshot(3));
        drop(manifest);

        let (manifest, records) = Manifest::recover(&path).unwrap();
        assert!(manifest.v8_compatibility_guard_ready());
        assert!(matches!(
            records.as_slice(),
            [
                ManifestRecord::Snapshot { next_sst_id: 3, .. },
                ManifestRecord::Flush(3),
            ]
        ));
        assert!(matches!(
            read_records(&path).as_slice(),
            [
                ManifestRecord::V8CompatibilityGuard { snapshot_id: 2, .. },
                ManifestRecord::Flush(3),
            ]
        ));

        drop(manifest);
        let (manifest, records) = Manifest::recover(&path).unwrap();
        assert!(manifest.v8_compatibility_guard_ready());
        assert!(matches!(
            records.as_slice(),
            [
                ManifestRecord::Snapshot { next_sst_id: 3, .. },
                ManifestRecord::Flush(3),
            ]
        ));
    }

    #[test]
    fn wrapped_snapshot_recovers_when_manifest_is_missing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        write_wrapped_snapshot(&path, 7, snapshot(8));

        let (manifest, records) = Manifest::recover(&path).unwrap();
        assert!(manifest.v8_compatibility_guard_ready());
        assert!(matches!(
            records.as_slice(),
            [ManifestRecord::Snapshot { next_sst_id: 8, .. }]
        ));
        assert!(matches!(
            read_records(&path).as_slice(),
            [ManifestRecord::V8CompatibilityGuard { snapshot_id: 7, .. }]
        ));
    }

    #[test]
    fn durable_guard_without_installed_snapshot_survives_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        manifest
            .add_records_when_init(&[
                ManifestRecord::Flush(1),
                ManifestRecord::V8CompatibilityGuard {
                    format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
                    snapshot_id: 1,
                },
            ])
            .unwrap();
        drop(manifest);

        let (manifest, records) = Manifest::recover(&path).unwrap();
        assert!(!manifest.v8_compatibility_guard_ready());
        assert!(matches!(records.as_slice(), [ManifestRecord::Flush(1)]));
        assert!(matches!(
            read_records(&path).as_slice(),
            [
                ManifestRecord::Flush(1),
                ManifestRecord::V8CompatibilityGuard { snapshot_id: 1, .. },
            ]
        ));

        manifest
            .publish_v8_compatibility_guard(snapshot(2))
            .unwrap();
        assert!(manifest.v8_compatibility_guard_ready());
        assert!(matches!(
            read_records(&path).as_slice(),
            [ManifestRecord::V8CompatibilityGuard { snapshot_id: 2, .. }]
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn guard_publication_process_crashes_recover_at_each_boundary() {
        let child_path = std::env::var_os("PITR_V8_GUARD_CHILD_PATH");
        if let Some(path) = child_path {
            let path = std::path::PathBuf::from(path);
            let (manifest, _) = Manifest::recover(&path).unwrap();
            manifest
                .publish_v8_compatibility_guard(snapshot(2))
                .unwrap();
            unreachable!("child must exit at the injected v8 guard crash boundary");
        }

        for boundary in [
            "PITR_PROCESS_KILL_AFTER_V8_GUARD_APPEND",
            "PITR_PROCESS_KILL_AFTER_V8_GUARD_SNAPSHOT_RENAME",
            "PITR_PROCESS_KILL_AFTER_V8_GUARD_MANIFEST_RENAME",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("MANIFEST");
            let manifest = Manifest::create(&path).unwrap();
            manifest
                .add_record_when_init(ManifestRecord::Flush(1))
                .unwrap();
            drop(manifest);

            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg(
                    "manifest::v8_compatibility_guard_tests::guard_publication_process_crashes_recover_at_each_boundary",
                )
                .arg("--nocapture")
                .env("PITR_V8_GUARD_CHILD_PATH", &path)
                .env(boundary, "1")
                .status()
                .unwrap();
            assert_eq!(status.code(), Some(137), "boundary {boundary}");

            let (manifest, records) = Manifest::recover(&path).unwrap();
            if boundary == "PITR_PROCESS_KILL_AFTER_V8_GUARD_APPEND" {
                assert!(!manifest.v8_compatibility_guard_ready());
                assert!(matches!(records.as_slice(), [ManifestRecord::Flush(1)]));
                manifest
                    .publish_v8_compatibility_guard(snapshot(2))
                    .unwrap();
                assert!(manifest.v8_compatibility_guard_ready());
            } else {
                assert!(manifest.v8_compatibility_guard_ready());
                assert!(matches!(
                    records.as_slice(),
                    [ManifestRecord::Snapshot { next_sst_id: 2, .. }]
                ));
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        manifest.snapshot(snapshot(1)).unwrap();
        drop(manifest);
        let snapshot_path = Manifest::snapshot_path(&path);
        let original_snapshot = std::fs::read(&snapshot_path).unwrap();
        assert!(std::fs::read(&path).unwrap().is_empty());

        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(
                "manifest::v8_compatibility_guard_tests::guard_publication_process_crashes_recover_at_each_boundary",
            )
            .arg("--nocapture")
            .env("PITR_V8_GUARD_CHILD_PATH", &path)
            .env("PITR_PROCESS_KILL_AFTER_V8_GUARD_TMP_SYNC", "1")
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(137));
        assert!(Manifest::snapshot_tmp_path(&path).exists());
        assert_eq!(std::fs::read(&snapshot_path).unwrap(), original_snapshot);

        let (manifest, records) = Manifest::recover(&path).unwrap();
        assert!(!manifest.v8_compatibility_guard_ready());
        assert!(matches!(
            records.as_slice(),
            [ManifestRecord::Snapshot { next_sst_id: 1, .. }]
        ));
        assert_eq!(std::fs::read(&snapshot_path).unwrap(), original_snapshot);
        assert!(matches!(
            read_records(&path).as_slice(),
            [ManifestRecord::V8CompatibilityGuard { snapshot_id: 1, .. }]
        ));

        manifest
            .publish_v8_compatibility_guard(snapshot(2))
            .unwrap();
        assert!(manifest.v8_compatibility_guard_ready());
    }

    #[test]
    fn old_reader_enum_rejects_guard_records_and_snapshot_wrappers() {
        #[derive(Deserialize)]
        #[allow(dead_code)]
        enum PreV8Record {
            Flush(usize),
        }

        let guard = serde_json::to_vec(&ManifestRecord::V8CompatibilityGuard {
            format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
            snapshot_id: 1,
        })
        .unwrap();
        let snapshot = serde_json::to_vec(&ManifestRecord::V8Snapshot {
            snapshot_id: 1,
            snapshot: Box::new(snapshot(0)),
        })
        .unwrap();
        assert!(serde_json::from_slice::<PreV8Record>(&guard).is_err());
        assert!(serde_json::from_slice::<PreV8Record>(&snapshot).is_err());
    }

    fn multi_lane_snapshot(next_sst_id: usize) -> ManifestRecord {
        use crate::pitr::manifest::{
            ActiveBoundary, PersistedPitrConfig, PitrManifestRecord, PitrWalFormat,
            replay_pitr_records,
        };
        let lanes = (0_u8..2_u8)
            .map(|lane_id| {
                (
                    lane_id,
                    ActiveBoundary {
                        timeline_id: [2; 16],
                        archive_epoch_id: [3; 16],
                        segment_id: 1 + u64::from(lane_id),
                        incarnation: [10 + lane_id; 16],
                        wal_format: PitrWalFormat::V8,
                        wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                        lane_id,
                        lane_count: 2,
                        ticket_end: 0,
                        durable_end: 4096,
                        last_commit_ts: 0,
                        prefix_digest: [20 + lane_id; 32],
                    },
                )
            })
            .collect();
        let pitr_state = replay_pitr_records([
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
            PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: lanes,
            },
        ])
        .unwrap();
        ManifestRecord::Snapshot {
            l0_sstables: Vec::new(),
            levels: Vec::new(),
            range_only_ssts: Vec::new(),
            next_sst_id,
            vlog_references: Vec::new(),
            imm_memtable_ids: Vec::new(),
            pitr_memtable_segments: Vec::new(),
            active_compaction_filters: Vec::new(),
            next_compaction_filter_id: 0,
            format_version: MANIFEST_FORMAT_VERSION,
            immutable_file_metadata: Vec::new(),
            pitr_state: Some(pitr_state),
        }
    }

    #[test]
    fn multi_lane_compatibility_guard_persists_across_recover_and_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        assert!(!manifest.multi_lane_compatibility_guard_ready());

        manifest
            .publish_multi_lane_compatibility_guard(multi_lane_snapshot(1))
            .unwrap();
        assert!(manifest.multi_lane_compatibility_guard_ready());

        let snapshot_bytes = std::fs::read(Manifest::snapshot_path(&path)).unwrap();
        assert!(matches!(
            serde_json::from_slice::<ManifestRecord>(&snapshot_bytes).unwrap(),
            ManifestRecord::MultiLaneSnapshot { snapshot_id: 1, .. }
        ));
        let log_bytes = std::fs::read(&path).unwrap();
        assert!(matches!(
            serde_json::from_slice::<ManifestRecord>(&log_bytes).unwrap(),
            ManifestRecord::MultiLaneCompatibilityGuard { snapshot_id: 1 }
        ));

        // Recover and ensure subsequent compaction retains multi-lane guard wrapping.
        let (recovered, records) = Manifest::recover(&path).unwrap();
        assert!(recovered.multi_lane_compatibility_guard_ready());
        assert_eq!(records.len(), 1);
        assert!(matches!(records[0], ManifestRecord::Snapshot { .. }));

        recovered.snapshot(snapshot(2)).unwrap();
        let compacted_snapshot_bytes = std::fs::read(Manifest::snapshot_path(&path)).unwrap();
        assert!(matches!(
            serde_json::from_slice::<ManifestRecord>(&compacted_snapshot_bytes).unwrap(),
            ManifestRecord::MultiLaneSnapshot { snapshot_id: 2, .. }
        ));
        let compacted_log_bytes = std::fs::read(&path).unwrap();
        assert!(matches!(
            serde_json::from_slice::<ManifestRecord>(&compacted_log_bytes).unwrap(),
            ManifestRecord::MultiLaneCompatibilityGuard { snapshot_id: 2 }
        ));
    }

    #[test]
    fn pre_rfc041_reader_rejects_multi_lane_guard_but_accepts_single_lane() {
        #[derive(Deserialize)]
        #[allow(dead_code)]
        enum PreRfc041Record {
            V8CompatibilityGuard {
                format_version: u16,
                snapshot_id: u64,
            },
            V8Snapshot {
                snapshot_id: u64,
                snapshot: Box<PreRfc041Record>,
            },
            Snapshot {
                next_sst_id: usize,
            },
            Flush(usize),
        }

        let dir = tempfile::tempdir().unwrap();
        let multi_path = dir.path().join("multi").join("MANIFEST");
        std::fs::create_dir_all(multi_path.parent().unwrap()).unwrap();
        let multi_manifest = Manifest::create(&multi_path).unwrap();
        multi_manifest.snapshot(multi_lane_snapshot(1)).unwrap();
        assert!(multi_manifest.multi_lane_compatibility_guard_ready());

        let multi_snapshot_bytes = std::fs::read(Manifest::snapshot_path(&multi_path)).unwrap();
        let multi_log_bytes = std::fs::read(&multi_path).unwrap();
        assert!(serde_json::from_slice::<PreRfc041Record>(&multi_snapshot_bytes).is_err());
        assert!(serde_json::from_slice::<PreRfc041Record>(&multi_log_bytes).is_err());

        // Single-lane snapshot stays compatible with pre-RFC-041 readers.
        let single_path = dir.path().join("single").join("MANIFEST");
        std::fs::create_dir_all(single_path.parent().unwrap()).unwrap();
        let single_manifest = Manifest::create(&single_path).unwrap();
        single_manifest.snapshot(snapshot(1)).unwrap();
        assert!(!single_manifest.multi_lane_compatibility_guard_ready());
        let single_snapshot_bytes = std::fs::read(Manifest::snapshot_path(&single_path)).unwrap();
        assert!(serde_json::from_slice::<PreRfc041Record>(&single_snapshot_bytes).is_ok());
    }

    #[test]
    fn recover_rejects_unguarded_multi_lane_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let _manifest = Manifest::create(&path).unwrap();
        let raw_snapshot = serde_json::to_vec(&multi_lane_snapshot(1)).unwrap();
        std::fs::write(Manifest::snapshot_path(&path), raw_snapshot).unwrap();

        let err = Manifest::recover(&path)
            .err()
            .expect("unguarded multi-lane snapshot must fail recovery");
        assert!(
            err.to_string()
                .contains("requires a MultiLaneCompatibilityGuard")
        );
    }

    #[test]
    fn add_records_rejects_unguarded_multi_lane_pitr_records_and_recover_rejects_embedded_snapshot()
    {
        use crate::pitr::manifest::PitrManifestRecord;

        let ManifestRecord::Snapshot {
            pitr_state: Some(multi_state),
            ..
        } = multi_lane_snapshot(1)
        else {
            panic!("expected multi-lane snapshot");
        };
        let embedded_snapshot =
            ManifestRecord::Pitr(PitrManifestRecord::Snapshot(Box::new(multi_state.clone())));
        let enable_multi = ManifestRecord::Pitr(PitrManifestRecord::EnableCompleteMultiLane {
            lane_boundaries: multi_state.lane_boundaries.clone(),
        });

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        for record in [embedded_snapshot, enable_multi] {
            let err = manifest
                .add_record_when_init(record)
                .expect_err("unguarded multi-lane PITR record must be rejected");
            assert!(
                err.to_string()
                    .contains("require a durable MultiLaneCompatibilityGuard")
            );
        }

        // After publishing the multi-lane guard, appending multi-lane PITR records is allowed.
        manifest
            .publish_multi_lane_compatibility_guard(multi_lane_snapshot(1))
            .unwrap();
        let enable_multi = ManifestRecord::Pitr(PitrManifestRecord::EnableCompleteMultiLane {
            lane_boundaries: multi_state.lane_boundaries.clone(),
        });
        manifest.add_record_when_init(enable_multi).unwrap();

        // Recovery must reject an unguarded embedded PITR multi-lane Snapshot in MANIFEST.
        let raw_dir = tempfile::tempdir().unwrap();
        let raw_path = raw_dir.path().join("MANIFEST");
        let raw_bytes = serde_json::to_vec(&ManifestRecord::Pitr(PitrManifestRecord::Snapshot(
            Box::new(multi_state),
        )))
        .unwrap();
        std::fs::write(&raw_path, raw_bytes).unwrap();
        let err = Manifest::recover(&raw_path)
            .err()
            .expect("unguarded embedded multi-lane snapshot must fail recovery");
        assert!(
            err.to_string()
                .contains("requires a MultiLaneCompatibilityGuard")
        );
    }

    #[test]
    fn multi_lane_seal_records_require_multi_lane_compatibility_guard() {
        use std::collections::BTreeMap;

        use crate::pitr::manifest::{
            ActiveBoundary, ImmutableBoundary, MultiLaneSealStartEntry,
            MultiLaneSegmentSealedEntry, PersistedChainAnchor, PitrManifestRecord, PitrWalFormat,
        };

        let make_boundary = |lane_id: u8, segment_id: u64| ActiveBoundary {
            timeline_id: [2; 16],
            archive_epoch_id: [3; 16],
            segment_id,
            incarnation: [10 + lane_id; 16],
            wal_format: PitrWalFormat::V8,
            wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
            lane_id,
            lane_count: 2,
            ticket_end: 0,
            durable_end: 4096,
            last_commit_ts: 0,
            prefix_digest: [20 + lane_id; 32],
        };
        let make_records = || {
            let seal_started = ManifestRecord::Pitr(PitrManifestRecord::MultiLaneSealStarted {
                lanes: BTreeMap::from([
                    (
                        0,
                        MultiLaneSealStartEntry {
                            segment_id: 1,
                            successor_segment_id: 3,
                            immutable_boundary: ImmutableBoundary {
                                active: make_boundary(0, 1),
                                sealed_end: 8192,
                                terminal_frontier_digest: [30; 32],
                                wal_digest: [31; 32],
                            },
                        },
                    ),
                    (
                        1,
                        MultiLaneSealStartEntry {
                            segment_id: 2,
                            successor_segment_id: 4,
                            immutable_boundary: ImmutableBoundary {
                                active: make_boundary(1, 2),
                                sealed_end: 8192,
                                terminal_frontier_digest: [32; 32],
                                wal_digest: [33; 32],
                            },
                        },
                    ),
                ]),
            });
            let segment_sealed = ManifestRecord::Pitr(PitrManifestRecord::MultiLaneSegmentSealed {
                lanes: BTreeMap::from([
                    (
                        0,
                        MultiLaneSegmentSealedEntry {
                            segment_id: 1,
                            segment_anchor: PersistedChainAnchor::Segment {
                                segment_id: 1,
                                wal_digest: [31; 32],
                                seal_digest: [41; 32],
                            },
                            successor_active_boundary: make_boundary(0, 3),
                        },
                    ),
                    (
                        1,
                        MultiLaneSegmentSealedEntry {
                            segment_id: 2,
                            segment_anchor: PersistedChainAnchor::Segment {
                                segment_id: 2,
                                wal_digest: [33; 32],
                                seal_digest: [42; 32],
                            },
                            successor_active_boundary: make_boundary(1, 4),
                        },
                    ),
                ]),
                last_recorded_at: None,
                last_commit_anchor: None,
            });
            [seal_started, segment_sealed]
        };

        let [seal_started, segment_sealed] = make_records();
        assert!(seal_started.requires_multi_lane_guard());
        assert!(segment_sealed.requires_multi_lane_guard());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        for record in make_records() {
            let err = manifest
                .add_record_when_init(record)
                .expect_err("unguarded multi-lane seal record must be rejected");
            assert!(
                err.to_string()
                    .contains("require a durable MultiLaneCompatibilityGuard")
            );
        }

        manifest
            .publish_multi_lane_compatibility_guard(multi_lane_snapshot(1))
            .unwrap();
        let [seal_started, segment_sealed] = make_records();
        manifest.add_record_when_init(seal_started).unwrap();
        manifest.add_record_when_init(segment_sealed).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn multi_lane_guard_upgrade_from_v8_guard_crashes_recover_at_each_boundary() {
        if let Some(path) = std::env::var_os("PITR_MULTI_LANE_GUARD_CHILD_PATH") {
            let path = std::path::PathBuf::from(path);
            let (manifest, _) = Manifest::recover(&path).unwrap();
            manifest
                .publish_multi_lane_compatibility_guard(multi_lane_snapshot(2))
                .unwrap();
            unreachable!("child must exit at the injected guard crash boundary");
        }

        for boundary in [
            "PITR_PROCESS_KILL_AFTER_V8_GUARD_APPEND",
            "PITR_PROCESS_KILL_AFTER_V8_GUARD_TMP_SYNC",
            "PITR_PROCESS_KILL_AFTER_V8_GUARD_SNAPSHOT_RENAME",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("MANIFEST");
            let manifest = Manifest::create(&path).unwrap();
            manifest
                .publish_v8_compatibility_guard(snapshot(1))
                .unwrap();
            manifest
                .add_record_when_init(ManifestRecord::Flush(7))
                .unwrap();
            drop(manifest);

            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg(
                    "manifest::v8_compatibility_guard_tests::multi_lane_guard_upgrade_from_v8_guard_crashes_recover_at_each_boundary",
                )
                .arg("--nocapture")
                .env("PITR_MULTI_LANE_GUARD_CHILD_PATH", &path)
                .env(boundary, "1")
                .status()
                .unwrap();
            assert_eq!(status.code(), Some(137), "boundary {boundary}");

            let (recovered, records) = Manifest::recover(&path).unwrap();
            if boundary == "PITR_PROCESS_KILL_AFTER_V8_GUARD_SNAPSHOT_RENAME" {
                assert!(recovered.multi_lane_compatibility_guard_ready());
                assert!(matches!(
                    records.as_slice(),
                    [ManifestRecord::Snapshot { next_sst_id: 2, .. }]
                ));
                assert!(matches!(
                    read_records(&path).as_slice(),
                    [ManifestRecord::MultiLaneCompatibilityGuard { snapshot_id: 2 }]
                ));
            } else {
                assert!(!recovered.multi_lane_compatibility_guard_ready());
                assert!(matches!(
                    records.as_slice(),
                    [
                        ManifestRecord::Snapshot { next_sst_id: 1, .. },
                        ManifestRecord::Flush(7),
                    ]
                ));
                assert!(matches!(
                    read_records(&path).as_slice(),
                    [
                        ManifestRecord::MultiLaneCompatibilityGuard { snapshot_id: 1 },
                        ManifestRecord::Flush(7),
                        ManifestRecord::MultiLaneCompatibilityGuard { snapshot_id: 2 },
                    ]
                ));
                drop(recovered);
                let (recovered, records) = Manifest::recover(&path).unwrap();
                assert!(!recovered.multi_lane_compatibility_guard_ready());
                assert!(matches!(
                    records.as_slice(),
                    [
                        ManifestRecord::Snapshot { next_sst_id: 1, .. },
                        ManifestRecord::Flush(7),
                    ]
                ));
                recovered
                    .publish_multi_lane_compatibility_guard(multi_lane_snapshot(2))
                    .unwrap();
                assert!(recovered.multi_lane_compatibility_guard_ready());
            }
        }

        // Missing MANIFEST with only MultiLaneSnapshot in ENGINE_MANIFEST.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        manifest
            .publish_multi_lane_compatibility_guard(multi_lane_snapshot(2))
            .unwrap();
        drop(manifest);
        std::fs::remove_file(&path).unwrap();

        let (recovered, records) = Manifest::recover(&path).unwrap();
        assert!(recovered.multi_lane_compatibility_guard_ready());
        assert!(matches!(
            records.as_slice(),
            [ManifestRecord::Snapshot { next_sst_id: 2, .. }]
        ));
        assert!(matches!(
            read_records(&path).as_slice(),
            [ManifestRecord::MultiLaneCompatibilityGuard { snapshot_id: 1 }]
        ));
    }

    #[test]
    fn multi_lane_enable_torn_tail_recovery_truncates_authorized_and_rejects_unauthorized() {
        use std::io::Write as _;

        use crate::pitr::manifest::{
            ActiveBoundary, PersistedPitrConfig, PitrManifestRecord, PitrWalFormat,
        };

        let make_intent = || {
            ManifestRecord::Pitr(PitrManifestRecord::EnableIntentMultiLane {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: PersistedPitrConfig {
                    archive_interval_ms: 1000,
                    max_segment_bytes: 4096,
                    max_unarchived_bytes: 8192,
                    max_source_spool_bytes: 16384,
                },
                wal_lane_count: 2,
            })
        };
        let make_completion = || {
            let lane_boundaries = (0_u8..2_u8)
                .map(|lane_id| {
                    (
                        lane_id,
                        ActiveBoundary {
                            timeline_id: [2; 16],
                            archive_epoch_id: [3; 16],
                            segment_id: u64::from(lane_id),
                            incarnation: [10 + lane_id; 16],
                            wal_format: PitrWalFormat::V8,
                            wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                            lane_id,
                            lane_count: 2,
                            ticket_end: 0,
                            durable_end: 4096,
                            last_commit_ts: 0,
                            prefix_digest: [20 + lane_id; 32],
                        },
                    )
                })
                .collect();
            ManifestRecord::Pitr(PitrManifestRecord::EnableCompleteMultiLane { lane_boundaries })
        };
        let make_new_memtable = || ManifestRecord::NewPitrMemtable {
            id: 1,
            segment_id: 0,
        };

        let append_half = |manifest: &Manifest, record: &ManifestRecord| {
            let mut encoded = Vec::new();
            serde_json::to_writer(&mut encoded, record).unwrap();
            let mut file = manifest.file.lock();
            file.write_all(&encoded[..encoded.len() / 2]).unwrap();
            file.sync_all().unwrap();
        };

        let state_lock = parking_lot::Mutex::new(());

        // Case 1: Authorized torn EnableCompleteMultiLane after complete NewPitrMemtable.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        manifest
            .publish_multi_lane_compatibility_guard(multi_lane_snapshot(1))
            .unwrap();
        {
            let guard = state_lock.lock();
            manifest
                .add_records(&guard, &[make_intent(), make_new_memtable()])
                .unwrap();
        }
        append_half(&manifest, &make_completion());
        drop(manifest);

        let (recovered, records) = Manifest::recover(&path).unwrap();
        assert!(matches!(
            records.last(),
            Some(ManifestRecord::NewPitrMemtable {
                id: 1,
                segment_id: 0,
            })
        ));
        drop(recovered);
        let (_, records_again) = Manifest::recover(&path).unwrap();
        assert!(matches!(
            records_again.last(),
            Some(ManifestRecord::NewPitrMemtable {
                id: 1,
                segment_id: 0,
            })
        ));

        // Case 2: Authorized torn NewPitrMemtable after EnableIntentMultiLane.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        manifest
            .publish_multi_lane_compatibility_guard(multi_lane_snapshot(1))
            .unwrap();
        {
            let guard = state_lock.lock();
            manifest.add_records(&guard, &[make_intent()]).unwrap();
        }
        append_half(&manifest, &make_new_memtable());
        drop(manifest);

        let (_, records) = Manifest::recover(&path).unwrap();
        assert!(matches!(
            records.last(),
            Some(ManifestRecord::Pitr(
                PitrManifestRecord::EnableIntentMultiLane {
                    wal_lane_count: 2,
                    ..
                }
            ))
        ));

        // Case 3: Unauthorized torn FlushV3 during EnableIntentMultiLane.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        manifest
            .publish_multi_lane_compatibility_guard(multi_lane_snapshot(1))
            .unwrap();
        {
            let guard = state_lock.lock();
            manifest.add_records(&guard, &[make_intent()]).unwrap();
        }
        append_half(
            &manifest,
            &ManifestRecord::FlushV3(2, Vec::new(), Vec::new()),
        );
        drop(manifest);
        assert!(Manifest::recover(&path).is_err());

        // Case 4: Unauthorized torn EnableCompleteMultiLane after already Enabled.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        manifest
            .publish_multi_lane_compatibility_guard(multi_lane_snapshot(1))
            .unwrap();
        {
            let guard = state_lock.lock();
            manifest
                .add_records(
                    &guard,
                    &[make_intent(), make_new_memtable(), make_completion()],
                )
                .unwrap();
        }
        append_half(&manifest, &make_completion());
        drop(manifest);
        assert!(Manifest::recover(&path).is_err());

        // Case 5: Authorized repeated crash with intervening transitional NewMemtable.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        manifest
            .publish_multi_lane_compatibility_guard(multi_lane_snapshot(1))
            .unwrap();
        {
            let guard = state_lock.lock();
            manifest
                .add_records(
                    &guard,
                    &[
                        make_intent(),
                        make_new_memtable(),
                        ManifestRecord::NewMemtable(2),
                        ManifestRecord::NewPitrMemtable {
                            id: 3,
                            segment_id: 0,
                        },
                    ],
                )
                .unwrap();
        }
        append_half(&manifest, &make_completion());
        drop(manifest);
        let (_, records) = Manifest::recover(&path).unwrap();
        assert!(matches!(
            records.last(),
            Some(ManifestRecord::NewPitrMemtable {
                id: 3,
                segment_id: 0,
            })
        ));

        // Case 6: Unauthorized torn EnableCompleteMultiLane with NewMemtable after already Enabled.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        manifest
            .publish_multi_lane_compatibility_guard(multi_lane_snapshot(1))
            .unwrap();
        {
            let guard = state_lock.lock();
            manifest
                .add_records(
                    &guard,
                    &[
                        make_intent(),
                        make_new_memtable(),
                        make_completion(),
                        ManifestRecord::NewMemtable(2),
                    ],
                )
                .unwrap();
        }
        append_half(&manifest, &make_completion());
        drop(manifest);
        assert!(Manifest::recover(&path).is_err());
    }

    #[test]
    fn multi_lane_segments_reclaimed_requires_guard_and_torn_tail_recovery() {
        use std::io::Write as _;

        use crate::pitr::manifest::{
            ActiveBoundary, ImmutableBoundary, MultiLaneSealStartEntry,
            MultiLaneSegmentSealedEntry, PersistedChainAnchor, PersistedCommitAnchor,
            PersistedPitrConfig, PersistedRecordedAt, PitrManifestRecord, PitrWalFormat,
        };

        let make_reclaim = |ids: Vec<u64>| {
            ManifestRecord::Pitr(PitrManifestRecord::MultiLaneSegmentsReclaimed {
                segment_ids: ids,
            })
        };
        let state_lock = parking_lot::Mutex::new(());

        // Guard requirement: unguarded add_records must fail closed.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("MANIFEST");
        let manifest = Manifest::create(&path).unwrap();
        let err = manifest
            .add_records(&state_lock.lock(), &[make_reclaim(vec![0, 1])])
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("require a durable MultiLaneCompatibilityGuard"),
            "unexpected error: {err:#}"
        );
        drop(manifest);

        let build_fixture = |mark_lane1_reclaimable: bool, include_flush: bool| {
            let mut records = Vec::new();
            let repo_id = [1; 16];
            let timeline_id = [2; 16];
            let epoch_id = [3; 16];
            records.push(ManifestRecord::Pitr(
                PitrManifestRecord::EnableIntentMultiLane {
                    repository_id: repo_id,
                    timeline_id,
                    archive_epoch_id: epoch_id,
                    config: PersistedPitrConfig {
                        archive_interval_ms: 1000,
                        max_segment_bytes: 256 * 1024,
                        max_unarchived_bytes: 4 * 1024 * 1024,
                        max_source_spool_bytes: 8 * 1024 * 1024,
                    },
                    wal_lane_count: 2,
                },
            ));
            records.push(ManifestRecord::NewPitrMemtable {
                id: 1,
                segment_id: 0,
            });
            let lane_boundaries = (0_u8..2_u8)
                .map(|lane_id| {
                    let seg_id = u64::from(lane_id);
                    let genesis_header = crate::wal::v8::codec::WalV8Header {
                        timeline_id: crate::pitr::TimelineId(timeline_id),
                        archive_epoch_id: crate::pitr::ArchiveEpochId(epoch_id),
                        segment_id: crate::pitr::SegmentId(seg_id),
                        predecessor: crate::pitr::ChainAnchor::Genesis {
                            archive_epoch_id: crate::pitr::ArchiveEpochId(epoch_id),
                        },
                        incarnation: [10 + lane_id; 16],
                        flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                        lane_id,
                        lane_count: 2,
                    };
                    (
                        lane_id,
                        ActiveBoundary {
                            timeline_id,
                            archive_epoch_id: epoch_id,
                            segment_id: seg_id,
                            incarnation: [10 + lane_id; 16],
                            wal_format: PitrWalFormat::V8,
                            wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                            lane_id,
                            lane_count: 2,
                            ticket_end: 0,
                            durable_end: 4096,
                            last_commit_ts: 0,
                            prefix_digest: genesis_header.initial_prefix_digest().unwrap(),
                        },
                    )
                })
                .collect();
            records.push(ManifestRecord::Pitr(
                PitrManifestRecord::EnableCompleteMultiLane { lane_boundaries },
            ));
            for lane_id in 0_u8..2_u8 {
                let seg_id = u64::from(lane_id);
                records.push(ManifestRecord::Pitr(
                    PitrManifestRecord::LaneActiveBoundaryAdvanced {
                        boundary: ActiveBoundary {
                            timeline_id,
                            archive_epoch_id: epoch_id,
                            segment_id: seg_id,
                            incarnation: [10 + lane_id; 16],
                            wal_format: PitrWalFormat::V8,
                            wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                            lane_id,
                            lane_count: 2,
                            ticket_end: 1,
                            durable_end: 12288,
                            last_commit_ts: 10 + u64::from(lane_id),
                            prefix_digest: [30 + lane_id; 32],
                        },
                    },
                ));
            }
            let seal_start = (0_u8..2_u8)
                .map(|lane_id| {
                    let seg_id = u64::from(lane_id);
                    let imm = ImmutableBoundary {
                        active: ActiveBoundary {
                            timeline_id,
                            archive_epoch_id: epoch_id,
                            segment_id: seg_id,
                            incarnation: [10 + lane_id; 16],
                            wal_format: PitrWalFormat::V8,
                            wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                            lane_id,
                            lane_count: 2,
                            ticket_end: 1,
                            durable_end: 12288,
                            last_commit_ts: 10 + u64::from(lane_id),
                            prefix_digest: [30 + lane_id; 32],
                        },
                        sealed_end: 16384,
                        terminal_frontier_digest: [40 + lane_id; 32],
                        wal_digest: [50 + lane_id; 32],
                    };
                    (
                        lane_id,
                        MultiLaneSealStartEntry {
                            segment_id: seg_id,
                            successor_segment_id: 2 + u64::from(lane_id),
                            immutable_boundary: imm,
                        },
                    )
                })
                .collect();
            records.push(ManifestRecord::Pitr(
                PitrManifestRecord::MultiLaneSealStarted { lanes: seal_start },
            ));
            let sealed_lanes = (0_u8..2_u8)
                .map(|lane_id| {
                    let seg_id = u64::from(lane_id);
                    let succ_id = 2 + u64::from(lane_id);
                    let anchor = PersistedChainAnchor::Segment {
                        segment_id: seg_id,
                        wal_digest: [50 + lane_id; 32],
                        seal_digest: [60 + lane_id; 32],
                    };
                    let header = crate::wal::v8::codec::WalV8Header {
                        timeline_id: crate::pitr::TimelineId(timeline_id),
                        archive_epoch_id: crate::pitr::ArchiveEpochId(epoch_id),
                        segment_id: crate::pitr::SegmentId(succ_id),
                        predecessor: crate::pitr::ChainAnchor::Segment(
                            crate::pitr::SegmentAnchor {
                                segment_id: crate::pitr::SegmentId(seg_id),
                                wal_digest: [50 + lane_id; 32],
                                seal_digest: [60 + lane_id; 32],
                            },
                        ),
                        incarnation: [70 + lane_id; 16],
                        flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                        lane_id,
                        lane_count: 2,
                    };
                    let succ = ActiveBoundary {
                        timeline_id,
                        archive_epoch_id: epoch_id,
                        segment_id: succ_id,
                        incarnation: [70 + lane_id; 16],
                        wal_format: PitrWalFormat::V8,
                        wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                        lane_id,
                        lane_count: 2,
                        ticket_end: 0,
                        durable_end: 4096,
                        last_commit_ts: 0,
                        prefix_digest: header.initial_prefix_digest().unwrap(),
                    };
                    (
                        lane_id,
                        MultiLaneSegmentSealedEntry {
                            segment_id: seg_id,
                            segment_anchor: anchor,
                            successor_active_boundary: succ,
                        },
                    )
                })
                .collect();
            let rec_at = PersistedRecordedAt {
                secs: 100,
                nanos: 0,
            };
            let entry_digest =
                crate::pitr::commit_time_entry_digest(crate::pitr::CommitTimeHighWater {
                    archive_epoch_id: crate::pitr::ArchiveEpochId(epoch_id),
                    segment_id: crate::pitr::SegmentId(1),
                    commit_ts: 11,
                    recorded_at: crate::pitr::RecordedAt {
                        secs: 100,
                        nanos: 0,
                    },
                    entry_digest: [0; 32],
                });
            records.push(ManifestRecord::Pitr(
                PitrManifestRecord::MultiLaneSegmentSealed {
                    lanes: sealed_lanes,
                    last_recorded_at: Some(rec_at),
                    last_commit_anchor: Some(PersistedCommitAnchor {
                        segment_id: 1,
                        commit_ts: 11,
                        recorded_at: rec_at,
                        entry_digest,
                    }),
                },
            ));
            records.push(ManifestRecord::NewPitrMemtable {
                id: 2,
                segment_id: 2,
            });
            records.push(ManifestRecord::Pitr(PitrManifestRecord::SegmentArchived {
                segment_id: 0,
            }));
            records.push(ManifestRecord::Pitr(
                PitrManifestRecord::SegmentReclaimable { segment_id: 0 },
            ));
            if mark_lane1_reclaimable {
                records.push(ManifestRecord::Pitr(PitrManifestRecord::SegmentArchived {
                    segment_id: 1,
                }));
                records.push(ManifestRecord::Pitr(
                    PitrManifestRecord::SegmentReclaimable { segment_id: 1 },
                ));
            }
            if include_flush {
                records.push(ManifestRecord::FlushV3(1, vec![], vec![]));
            }
            records
        };

        let write_and_append_tail = |records: &[ManifestRecord], tail: &[u8]| {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("MANIFEST");
            let manifest = Manifest::create(&path).unwrap();
            manifest
                .publish_multi_lane_compatibility_guard(snapshot(1))
                .unwrap();
            manifest.add_records(&state_lock.lock(), records).unwrap();
            {
                let mut file = manifest.file.lock();
                file.write_all(tail).unwrap();
                file.sync_all().unwrap();
            }
            drop(manifest);
            (dir, path)
        };

        let valid_encoded = serde_json::to_vec(&make_reclaim(vec![0, 1])).unwrap();
        let authorized_records = build_fixture(true, true);
        crate::pitr::manifest::replay_pitr_records(authorized_records.iter().filter_map(
            |record| match record {
                ManifestRecord::Pitr(pitr) => Some(pitr.clone()),
                _ => None,
            },
        ))
        .unwrap();
        // Authorized cuts: right after discriminator, inside segment_ids:[, mid-number, before
        // ]}}}.
        for cut in [
            b"{\"Pitr\":{\"MultiLaneSegmentsReclaimed\"".len(),
            b"{\"Pitr\":{\"MultiLaneSegmentsReclaimed\":{\"segment_ids\":[".len(),
            b"{\"Pitr\":{\"MultiLaneSegmentsReclaimed\":{\"segment_ids\":[0,".len(),
            valid_encoded.len() - 4,
            valid_encoded.len() - 1,
        ] {
            let (_dir, path) = write_and_append_tail(&authorized_records, &valid_encoded[..cut]);
            let (_, recovered) = Manifest::recover(&path).unwrap();
            assert!(matches!(
                recovered.last(),
                Some(ManifestRecord::FlushV3(1, _, _))
            ));
        }

        // Unauthorized: sibling lane still Sealed.
        let (_dir, path) = write_and_append_tail(
            &build_fixture(false, true),
            &valid_encoded[..valid_encoded.len() - 2],
        );
        assert!(Manifest::recover(&path).is_err());

        // Unauthorized: generation still unflushed (no FlushV3).
        let (_dir, path) = write_and_append_tail(
            &build_fixture(true, false),
            &valid_encoded[..valid_encoded.len() - 2],
        );
        assert!(Manifest::recover(&path).is_err());

        // Unauthorized: foreign segment ID.
        let foreign_encoded = serde_json::to_vec(&make_reclaim(vec![0, 9])).unwrap();
        let (_dir, path) = write_and_append_tail(
            &authorized_records,
            &foreign_encoded[..foreign_encoded.len() - 2],
        );
        assert!(Manifest::recover(&path).is_err());

        // Unauthorized: ambiguous short prefixes, premature closing brackets, and non-canonical
        // segment order.
        for bad_tail in [
            b"{".as_slice(),
            b"{\"Pitr\":{\"MultiLane".as_slice(),
            b"{\"FlushV3\":[1,".as_slice(),
            b"{\"Pitr\":{\"MultiLaneSegmentsReclaimed\":{\"segment_ids\":[0]".as_slice(),
            b"{\"Pitr\":{\"MultiLaneSegmentsReclaimed\":{\"segment_ids\":[0]}".as_slice(),
            b"{\"Pitr\":{\"MultiLaneSegmentsReclaimed\":{\"segment_ids\":[0]}}".as_slice(),
            b"{\"Pitr\":{\"MultiLaneSegmentsReclaimed\":{\"segment_ids\":[1,0".as_slice(),
        ] {
            let (_dir, path) = write_and_append_tail(&authorized_records, bad_tail);
            assert!(Manifest::recover(&path).is_err());
        }
    }

    #[test]
    fn multi_lane_segment_sealed_torn_tail_recovery_truncates_authorized_and_rejects_unauthorized()
    {
        use std::io::Write as _;

        use crate::pitr::manifest::{
            ActiveBoundary, ImmutableBoundary, MultiLaneSealStartEntry,
            MultiLaneSegmentSealedEntry, PersistedChainAnchor, PersistedCommitAnchor,
            PersistedPitrConfig, PersistedRecordedAt, PitrManifestRecord, PitrWalFormat,
        };

        let state_lock = parking_lot::Mutex::new(());
        let repo_id = [11; 16];
        let timeline_id = [12; 16];
        let epoch_id = [13; 16];

        let mut base_records = vec![
            ManifestRecord::Pitr(PitrManifestRecord::EnableIntentMultiLane {
                repository_id: repo_id,
                timeline_id,
                archive_epoch_id: epoch_id,
                config: PersistedPitrConfig {
                    archive_interval_ms: 1000,
                    max_segment_bytes: 256 * 1024,
                    max_unarchived_bytes: 4 * 1024 * 1024,
                    max_source_spool_bytes: 8 * 1024 * 1024,
                },
                wal_lane_count: 2,
            }),
            ManifestRecord::NewPitrMemtable {
                id: 1,
                segment_id: 0,
            },
        ];
        let lane_boundaries = (0_u8..2_u8)
            .map(|lane_id| {
                let seg_id = u64::from(lane_id);
                let genesis_header = crate::wal::v8::codec::WalV8Header {
                    timeline_id: crate::pitr::TimelineId(timeline_id),
                    archive_epoch_id: crate::pitr::ArchiveEpochId(epoch_id),
                    segment_id: crate::pitr::SegmentId(seg_id),
                    predecessor: crate::pitr::ChainAnchor::Genesis {
                        archive_epoch_id: crate::pitr::ArchiveEpochId(epoch_id),
                    },
                    incarnation: [20 + lane_id; 16],
                    flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                    lane_id,
                    lane_count: 2,
                };
                (
                    lane_id,
                    ActiveBoundary {
                        timeline_id,
                        archive_epoch_id: epoch_id,
                        segment_id: seg_id,
                        incarnation: [20 + lane_id; 16],
                        wal_format: PitrWalFormat::V8,
                        wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                        lane_id,
                        lane_count: 2,
                        ticket_end: 0,
                        durable_end: 4096,
                        last_commit_ts: 0,
                        prefix_digest: genesis_header.initial_prefix_digest().unwrap(),
                    },
                )
            })
            .collect();
        base_records.push(ManifestRecord::Pitr(
            PitrManifestRecord::EnableCompleteMultiLane { lane_boundaries },
        ));
        for lane_id in 0_u8..2_u8 {
            let seg_id = u64::from(lane_id);
            base_records.push(ManifestRecord::Pitr(
                PitrManifestRecord::LaneActiveBoundaryAdvanced {
                    boundary: ActiveBoundary {
                        timeline_id,
                        archive_epoch_id: epoch_id,
                        segment_id: seg_id,
                        incarnation: [20 + lane_id; 16],
                        wal_format: PitrWalFormat::V8,
                        wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                        lane_id,
                        lane_count: 2,
                        ticket_end: 1,
                        durable_end: 12288,
                        last_commit_ts: 20 + u64::from(lane_id),
                        prefix_digest: [30 + lane_id; 32],
                    },
                },
            ));
        }

        let seal_start = (0_u8..2_u8)
            .map(|lane_id| {
                let seg_id = u64::from(lane_id);
                let imm = ImmutableBoundary {
                    active: ActiveBoundary {
                        timeline_id,
                        archive_epoch_id: epoch_id,
                        segment_id: seg_id,
                        incarnation: [20 + lane_id; 16],
                        wal_format: PitrWalFormat::V8,
                        wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                        lane_id,
                        lane_count: 2,
                        ticket_end: 1,
                        durable_end: 12288,
                        last_commit_ts: 20 + u64::from(lane_id),
                        prefix_digest: [30 + lane_id; 32],
                    },
                    sealed_end: 16384,
                    terminal_frontier_digest: [40 + lane_id; 32],
                    wal_digest: [50 + lane_id; 32],
                };
                (
                    lane_id,
                    MultiLaneSealStartEntry {
                        segment_id: seg_id,
                        successor_segment_id: 2 + u64::from(lane_id),
                        immutable_boundary: imm,
                    },
                )
            })
            .collect();
        let seal_start_record =
            ManifestRecord::Pitr(PitrManifestRecord::MultiLaneSealStarted { lanes: seal_start });

        let sealed_lanes = (0_u8..2_u8)
            .map(|lane_id| {
                let seg_id = u64::from(lane_id);
                let succ_id = 2 + u64::from(lane_id);
                let anchor = PersistedChainAnchor::Segment {
                    segment_id: seg_id,
                    wal_digest: [50 + lane_id; 32],
                    seal_digest: [60 + lane_id; 32],
                };
                let header = crate::wal::v8::codec::WalV8Header {
                    timeline_id: crate::pitr::TimelineId(timeline_id),
                    archive_epoch_id: crate::pitr::ArchiveEpochId(epoch_id),
                    segment_id: crate::pitr::SegmentId(succ_id),
                    predecessor: crate::pitr::ChainAnchor::Segment(crate::pitr::SegmentAnchor {
                        segment_id: crate::pitr::SegmentId(seg_id),
                        wal_digest: [50 + lane_id; 32],
                        seal_digest: [60 + lane_id; 32],
                    }),
                    incarnation: [70 + lane_id; 16],
                    flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                    lane_id,
                    lane_count: 2,
                };
                let succ = ActiveBoundary {
                    timeline_id,
                    archive_epoch_id: epoch_id,
                    segment_id: succ_id,
                    incarnation: [70 + lane_id; 16],
                    wal_format: PitrWalFormat::V8,
                    wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                    lane_id,
                    lane_count: 2,
                    ticket_end: 0,
                    durable_end: 4096,
                    last_commit_ts: 0,
                    prefix_digest: header.initial_prefix_digest().unwrap(),
                };
                (
                    lane_id,
                    MultiLaneSegmentSealedEntry {
                        segment_id: seg_id,
                        segment_anchor: anchor,
                        successor_active_boundary: succ,
                    },
                )
            })
            .collect();
        let rec_at = PersistedRecordedAt {
            secs: 200,
            nanos: 0,
        };
        let entry_digest =
            crate::pitr::commit_time_entry_digest(crate::pitr::CommitTimeHighWater {
                archive_epoch_id: crate::pitr::ArchiveEpochId(epoch_id),
                segment_id: crate::pitr::SegmentId(1),
                commit_ts: 21,
                recorded_at: crate::pitr::RecordedAt {
                    secs: 200,
                    nanos: 0,
                },
                entry_digest: [0; 32],
            });
        let sealed_record = ManifestRecord::Pitr(PitrManifestRecord::MultiLaneSegmentSealed {
            lanes: sealed_lanes,
            last_recorded_at: Some(rec_at),
            last_commit_anchor: Some(PersistedCommitAnchor {
                segment_id: 1,
                commit_ts: 21,
                recorded_at: rec_at,
                entry_digest,
            }),
        });
        let sealed_encoded = serde_json::to_vec(&sealed_record).unwrap();

        let write_and_append_tail = |records: &[ManifestRecord], tail: &[u8]| {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("MANIFEST");
            let manifest = Manifest::create(&path).unwrap();
            manifest
                .publish_multi_lane_compatibility_guard(snapshot(1))
                .unwrap();
            manifest.add_records(&state_lock.lock(), records).unwrap();
            {
                let mut file = manifest.file.lock();
                file.write_all(tail).unwrap();
                file.sync_all().unwrap();
            }
            drop(manifest);
            (dir, path)
        };

        // Unauthorized: no MultiLaneSealStarted yet.
        const DISC_LEN: usize = b"{\"Pitr\":{\"MultiLaneSegmentSealed\"".len();
        const LANES_LEN: usize = b"{\"Pitr\":{\"MultiLaneSegmentSealed\":{\"lanes\":{".len();
        let (_dir, path) = write_and_append_tail(&base_records, &sealed_encoded[..LANES_LEN]);
        assert!(Manifest::recover(&path).is_err());

        // Authorized cuts when all lanes are in Sealing: verify every single byte boundary
        // directly, plus end-to-end Manifest::recover on representative cuts.
        let mut sealing_records = base_records;
        sealing_records.push(seal_start_record);
        for cut in DISC_LEN..sealed_encoded.len() {
            assert!(
                Manifest::is_recoverable_multi_lane_segment_sealed_tail(
                    &sealing_records,
                    &sealed_encoded[..cut],
                ),
                "expected authorized cut {cut}/{} to be recoverable: {:?}",
                sealed_encoded.len(),
                String::from_utf8_lossy(&sealed_encoded[..cut])
            );
        }
        assert!(
            !Manifest::is_recoverable_multi_lane_segment_sealed_tail(
                &sealing_records,
                &sealed_encoded,
            ),
            "complete MultiLaneSegmentSealed record is not a truncated tail"
        );
        for cut in [
            DISC_LEN,
            LANES_LEN,
            sealed_encoded.len() / 2,
            sealed_encoded.len() - 1,
        ] {
            let (_dir, path) = write_and_append_tail(&sealing_records, &sealed_encoded[..cut]);
            let (_, recovered) = Manifest::recover(&path).unwrap();
            assert!(matches!(
                recovered.last(),
                Some(ManifestRecord::Pitr(
                    PitrManifestRecord::MultiLaneSealStarted { .. }
                ))
            ));
        }

        // Empty multi-lane rotation (ticket_end == 0, null commit metadata) at every byte cut.
        {
            let empty_boundaries: std::collections::BTreeMap<u8, ActiveBoundary> = (0_u8..2_u8)
                .map(|lane_id| {
                    let seg_id = u64::from(lane_id);
                    let header = crate::wal::v8::codec::WalV8Header {
                        timeline_id: crate::pitr::TimelineId(timeline_id),
                        archive_epoch_id: crate::pitr::ArchiveEpochId(epoch_id),
                        segment_id: crate::pitr::SegmentId(seg_id),
                        predecessor: crate::pitr::ChainAnchor::Genesis {
                            archive_epoch_id: crate::pitr::ArchiveEpochId(epoch_id),
                        },
                        incarnation: [20 + lane_id; 16],
                        flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                        lane_id,
                        lane_count: 2,
                    };
                    (
                        lane_id,
                        ActiveBoundary {
                            timeline_id,
                            archive_epoch_id: epoch_id,
                            segment_id: seg_id,
                            incarnation: [20 + lane_id; 16],
                            wal_format: PitrWalFormat::V8,
                            wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                            lane_id,
                            lane_count: 2,
                            ticket_end: 0,
                            durable_end: 4096,
                            last_commit_ts: 0,
                            prefix_digest: header.initial_prefix_digest().unwrap(),
                        },
                    )
                })
                .collect();
            let empty_seal_start = (0_u8..2_u8)
                .map(|lane_id| {
                    let seg_id = u64::from(lane_id);
                    let active = empty_boundaries[&lane_id];
                    let imm = ImmutableBoundary {
                        active,
                        sealed_end: 8192,
                        terminal_frontier_digest: [40 + lane_id; 32],
                        wal_digest: [50 + lane_id; 32],
                    };
                    (
                        lane_id,
                        MultiLaneSealStartEntry {
                            segment_id: seg_id,
                            successor_segment_id: 2 + u64::from(lane_id),
                            immutable_boundary: imm,
                        },
                    )
                })
                .collect();
            let empty_sealing_records = vec![
                ManifestRecord::Pitr(PitrManifestRecord::EnableIntentMultiLane {
                    repository_id: repo_id,
                    timeline_id,
                    archive_epoch_id: epoch_id,
                    config: PersistedPitrConfig {
                        archive_interval_ms: 1000,
                        max_segment_bytes: 256 * 1024,
                        max_unarchived_bytes: 4 * 1024 * 1024,
                        max_source_spool_bytes: 8 * 1024 * 1024,
                    },
                    wal_lane_count: 2,
                }),
                ManifestRecord::NewPitrMemtable {
                    id: 1,
                    segment_id: 0,
                },
                ManifestRecord::Pitr(PitrManifestRecord::EnableCompleteMultiLane {
                    lane_boundaries: empty_boundaries,
                }),
                ManifestRecord::Pitr(PitrManifestRecord::MultiLaneSealStarted {
                    lanes: empty_seal_start,
                }),
            ];
            let empty_sealed_lanes = (0_u8..2_u8)
                .map(|lane_id| {
                    let seg_id = u64::from(lane_id);
                    let succ_id = 2 + u64::from(lane_id);
                    let header = crate::wal::v8::codec::WalV8Header {
                        timeline_id: crate::pitr::TimelineId(timeline_id),
                        archive_epoch_id: crate::pitr::ArchiveEpochId(epoch_id),
                        segment_id: crate::pitr::SegmentId(succ_id),
                        predecessor: crate::pitr::ChainAnchor::Segment(
                            crate::pitr::SegmentAnchor {
                                segment_id: crate::pitr::SegmentId(seg_id),
                                wal_digest: [50 + lane_id; 32],
                                seal_digest: [60 + lane_id; 32],
                            },
                        ),
                        incarnation: [70 + lane_id; 16],
                        flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                        lane_id,
                        lane_count: 2,
                    };
                    (
                        lane_id,
                        MultiLaneSegmentSealedEntry {
                            segment_id: seg_id,
                            segment_anchor: PersistedChainAnchor::Segment {
                                segment_id: seg_id,
                                wal_digest: [50 + lane_id; 32],
                                seal_digest: [60 + lane_id; 32],
                            },
                            successor_active_boundary: ActiveBoundary {
                                timeline_id,
                                archive_epoch_id: epoch_id,
                                segment_id: succ_id,
                                incarnation: [70 + lane_id; 16],
                                wal_format: PitrWalFormat::V8,
                                wal_header_flags:
                                    crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
                                lane_id,
                                lane_count: 2,
                                ticket_end: 0,
                                durable_end: 4096,
                                last_commit_ts: 0,
                                prefix_digest: header.initial_prefix_digest().unwrap(),
                            },
                        },
                    )
                })
                .collect();
            let empty_sealed_encoded = serde_json::to_vec(&ManifestRecord::Pitr(
                PitrManifestRecord::MultiLaneSegmentSealed {
                    lanes: empty_sealed_lanes,
                    last_recorded_at: None,
                    last_commit_anchor: None,
                },
            ))
            .unwrap();
            for cut in DISC_LEN..empty_sealed_encoded.len() {
                assert!(
                    Manifest::is_recoverable_multi_lane_segment_sealed_tail(
                        &empty_sealing_records,
                        &empty_sealed_encoded[..cut],
                    ),
                    "expected empty rotation cut {cut}/{} to be recoverable",
                    empty_sealed_encoded.len()
                );
            }
            assert!(!Manifest::is_recoverable_multi_lane_segment_sealed_tail(
                &empty_sealing_records,
                &empty_sealed_encoded,
            ));
        }

        // Unauthorized: malformed keys, wrong lane/segment/digest/anchor, tampered prefix_digest,
        // trailing garbage, and ambiguous short prefixes.
        let sealed_text = String::from_utf8(sealed_encoded.clone()).unwrap();
        let wrong_wal_digest = sealed_text.replace(
            &serde_json::to_string(&[50_u8; 32]).unwrap(),
            &serde_json::to_string(&[99_u8; 32]).unwrap(),
        );
        let wrong_succ_seg = sealed_text.replacen("\"segment_id\":2,", "\"segment_id\":9,", 1);
        let wrong_anchor_seg = sealed_text.replacen(
            "\"last_commit_anchor\":{\"segment_id\":1,\"commit_ts\":21",
            "\"last_commit_anchor\":{\"segment_id\":0,\"commit_ts\":21",
            1,
        );
        let wrong_anchor_ts = sealed_text.replacen(
            "\"last_commit_anchor\":{\"segment_id\":1,\"commit_ts\":21",
            "\"last_commit_anchor\":{\"segment_id\":1,\"commit_ts\":99",
            1,
        );
        let inc_marker = "\"incarnation\":[";
        let inc_pos = sealed_text.find(inc_marker).unwrap() + inc_marker.len();
        let inc_end = sealed_text[inc_pos..].find(']').unwrap() + inc_pos;
        let zero_inc_closed = {
            let mut s = sealed_text[..inc_end].to_string();
            s.replace_range(inc_pos..inc_end, "0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0");
            s.push(']');
            s
        };
        let zero_inc_incomplete = {
            let mut s = sealed_text[..inc_end].to_string();
            s.replace_range(inc_pos..inc_end, "0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,");
            s
        };
        let flags_marker = "\"wal_header_flags\":";
        let flags_pos = sealed_text.find(flags_marker).unwrap() + flags_marker.len();
        let flags_prefix = &sealed_text[..flags_pos];
        let flags_invalid_4 = format!("{flags_prefix}4");
        let flags_invalid_1 = format!("{flags_prefix}1");
        let flags_invalid_0 = format!("{flags_prefix}0");
        let flags_valid_2 = format!("{flags_prefix}2");
        let flags_valid_3 = format!("{flags_prefix}3");
        let anchor_secs_marker =
            "\"last_commit_anchor\":{\"segment_id\":1,\"commit_ts\":21,\"recorded_at\":{\"secs\":";
        let anchor_secs_pos =
            sealed_text.find(anchor_secs_marker).unwrap() + anchor_secs_marker.len();
        let anchor_secs_prefix = &sealed_text[..anchor_secs_pos];
        let wrong_anchor_secs_full = format!("{anchor_secs_prefix}201,\"nanos\":0");
        let wrong_anchor_secs_digit = format!("{anchor_secs_prefix}9");
        let wrong_anchor_nanos = format!("{anchor_secs_prefix}200,\"nanos\":1");
        let tampered_lane0_prefix = {
            let lane0_marker = "\"prefix_digest\":[";
            let pos = sealed_text.find(lane0_marker).unwrap() + lane0_marker.len();
            let end = sealed_text[pos..].find(']').unwrap() + pos;
            let mut s = sealed_text.clone();
            s.replace_range(
                pos..end,
                "0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0",
            );
            s
        };
        let wrong_wal_len = wrong_wal_digest.len() - 4;
        let wrong_succ_len = wrong_succ_seg.len() - 4;
        let wrong_anchor_seg_len = wrong_anchor_seg.len() - 4;
        let wrong_anchor_ts_len = wrong_anchor_ts.len() - 4;
        let tampered_prefix_len = tampered_lane0_prefix.len() - 4;
        assert!(
            Manifest::is_recoverable_multi_lane_segment_sealed_tail(
                &sealing_records,
                zero_inc_incomplete.as_bytes(),
            ),
            "incomplete all-zero incarnation prefix must remain recoverable"
        );
        for valid_flag_prefix in [&flags_valid_2, &flags_valid_3] {
            assert!(
                Manifest::is_recoverable_multi_lane_segment_sealed_tail(
                    &sealing_records,
                    valid_flag_prefix.as_bytes(),
                ),
                "valid multi-lane flag prefix must remain recoverable: {valid_flag_prefix}"
            );
        }
        for bad_tail in [
            b"{\"Pitr\":{\"MultiLaneSegmentSealed\":{\"bogus\":".as_slice(),
            b"{\"Pitr\":{\"MultiLaneSegmentSealed\":{\"lanes\":{\"1\":".as_slice(),
            b"{\"Pitr\":{\"MultiLaneSegmentSealed\":{\"lanes\":{\"0\":{\"segment_id\":99,"
                .as_slice(),
            b"{\"Pitr\":{\"MultiLaneSegmentSealed\":{\"lanes\":{garbage".as_slice(),
            zero_inc_closed.as_bytes(),
            flags_invalid_4.as_bytes(),
            flags_invalid_1.as_bytes(),
            flags_invalid_0.as_bytes(),
            wrong_anchor_secs_full.as_bytes(),
            wrong_anchor_secs_digit.as_bytes(),
            wrong_anchor_nanos.as_bytes(),
            &wrong_wal_digest.as_bytes()[..wrong_wal_len],
            &wrong_succ_seg.as_bytes()[..wrong_succ_len],
            &wrong_anchor_seg.as_bytes()[..wrong_anchor_seg_len],
            &wrong_anchor_ts.as_bytes()[..wrong_anchor_ts_len],
            &tampered_lane0_prefix.as_bytes()[..tampered_prefix_len],
            b"{".as_slice(),
            b"{\"Pitr\":{\"MultiLane".as_slice(),
        ] {
            let (_dir, path) = write_and_append_tail(&sealing_records, bad_tail);
            assert!(
                Manifest::recover(&path).is_err(),
                "expected bad tail to be rejected: {:?}",
                String::from_utf8_lossy(bad_tail)
            );
        }

        // Unauthorized: already MultiLaneSegmentSealed.
        let mut already_sealed = sealing_records;
        already_sealed.push(sealed_record);
        let (_dir, path) = write_and_append_tail(&already_sealed, &sealed_encoded[..LANES_LEN]);
        assert!(Manifest::recover(&path).is_err());
    }

    #[test]
    fn v9_generation_installed_tail_recovery_every_offset_and_rejections() {
        use std::collections::BTreeMap;

        use super::{V9SwitchRecoveryAction, reconcile_v9_memtable_switch};
        use crate::pitr::manifest::{
            ActiveBoundary, LogicalFrozenBoundary, PersistedChainAnchor, PersistedCommitAnchor,
            PersistedPitrConfig, PersistedRecordedAt, PitrManifestRecord, PitrWalFormat,
            V9FreezeStartEntry, V9GenerationInstalledEntry, V9LaneSuccessorPlan,
            V9SuccessorSwitchPlan,
        };
        use crate::wal::v8::codec::{
            WAL_V8_HEADER_FLAG_MULTI_LANE, WAL_V8_HEADER_FLAG_PACKED_DATA,
        };
        use crate::wal::v9::{
            LogicalSegmentAnchor, WAL_V9_FRAME_LEN, WAL_V9_HEADER_LEN, WalV9Header,
        };

        let flags = WAL_V8_HEADER_FLAG_MULTI_LANE | WAL_V8_HEADER_FLAG_PACKED_DATA;
        let genesis = PersistedChainAnchor::Genesis {
            archive_epoch_id: [3; 16],
        };
        let make_empty = |lane_id: u8, seg: u64, inc: [u8; 16], pred: PersistedChainAnchor| {
            let hdr = WalV9Header {
                timeline_id: crate::pitr::TimelineId([2; 16]),
                archive_epoch_id: crate::pitr::ArchiveEpochId([3; 16]),
                segment_id: crate::pitr::SegmentId(seg),
                predecessor: pred.to_archive_chain_anchor(),
                incarnation: inc,
                flags,
                lane_id,
                lane_count: 2,
            };
            ActiveBoundary {
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                segment_id: seg,
                incarnation: inc,
                wal_format: PitrWalFormat::V9,
                wal_header_flags: flags,
                lane_id,
                lane_count: 2,
                ticket_end: 0,
                durable_end: WAL_V9_HEADER_LEN as u64,
                last_commit_ts: 0,
                prefix_digest: hdr.initial_prefix_digest().unwrap(),
            }
        };
        let make_frozen = |active: ActiveBoundary, pred: PersistedChainAnchor, byte: u8| {
            let hdr = WalV9Header {
                timeline_id: crate::pitr::TimelineId(active.timeline_id),
                archive_epoch_id: crate::pitr::ArchiveEpochId(active.archive_epoch_id),
                segment_id: crate::pitr::SegmentId(active.segment_id),
                predecessor: pred.to_archive_chain_anchor(),
                incarnation: active.incarnation,
                flags: active.wal_header_flags,
                lane_id: active.lane_id,
                lane_count: active.lane_count,
            };
            let terminal_frontier_digest = [byte; 32];
            let logical_anchor_digest = hdr
                .logical_anchor_digest(&LogicalSegmentAnchor {
                    segment_id: active.segment_id,
                    incarnation: active.incarnation,
                    ticket_end: active.ticket_end,
                    durable_end: active.durable_end,
                    last_commit_ts: active.last_commit_ts,
                    prefix_digest: active.prefix_digest,
                    terminal_frontier_digest,
                })
                .unwrap();
            LogicalFrozenBoundary {
                active,
                sealed_end: active.durable_end + WAL_V9_FRAME_LEN as u64,
                terminal_frontier_digest,
                logical_anchor_digest,
            }
        };
        let write_manifest_bytes = |base: &[Vec<u8>], tail: &[u8]| {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("MANIFEST");
            let mut bytes = Vec::new();
            for rec in base {
                bytes.extend_from_slice(rec);
            }
            bytes.extend_from_slice(tail);
            std::fs::write(&path, bytes).unwrap();
            (dir, path)
        };
        let encode_all = |recs: &[ManifestRecord]| -> Vec<Vec<u8>> {
            recs.iter()
                .map(|r| serde_json::to_vec(r).unwrap())
                .collect()
        };

        let l0 = make_empty(0, 0, [0x11; 16], genesis);
        let l1 = make_empty(1, 1, [0x12; 16], genesis);
        let base_enable = encode_all(&[
            ManifestRecord::MultiLaneCompatibilityGuard { snapshot_id: 1 },
            ManifestRecord::Pitr(PitrManifestRecord::EnableIntentMultiLane {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: PersistedPitrConfig {
                    archive_interval_ms: 1000,
                    max_segment_bytes: 16 * 1024 * 1024,
                    max_unarchived_bytes: 64 * 1024 * 1024,
                    max_source_spool_bytes: 128 * 1024 * 1024,
                },
                wal_lane_count: 2,
            }),
            ManifestRecord::Pitr(PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: BTreeMap::from([(0, l0), (1, l1)]),
            }),
        ]);

        // 1. All-empty V9 rotation: every byte prefix recovers cleanly.
        let plan_empty = V9SuccessorSwitchPlan {
            successor_memtable_id: 2,
            successor_base_segment_id: 2,
            lanes: BTreeMap::from([
                (
                    0,
                    V9LaneSuccessorPlan {
                        lane_id: 0,
                        frozen_segment_id: 0,
                        successor_segment_id: 2,
                        successor_incarnation: [0x21; 16],
                        successor_header_flags: flags,
                    },
                ),
                (
                    1,
                    V9LaneSuccessorPlan {
                        lane_id: 1,
                        frozen_segment_id: 1,
                        successor_segment_id: 3,
                        successor_incarnation: [0x22; 16],
                        successor_header_flags: flags,
                    },
                ),
            ]),
        };
        let f0 = make_frozen(l0, genesis, 0x31);
        let f1 = make_frozen(l1, genesis, 0x32);
        let a0 = PersistedChainAnchor::LogicalSegmentV9 {
            segment_id: 0,
            logical_anchor_digest: f0.logical_anchor_digest,
        };
        let a1 = PersistedChainAnchor::LogicalSegmentV9 {
            segment_id: 1,
            logical_anchor_digest: f1.logical_anchor_digest,
        };
        let mut empty_base = base_enable.clone();
        empty_base.push(
            serde_json::to_vec(&ManifestRecord::Pitr(PitrManifestRecord::V9FreezeStarted {
                lanes: BTreeMap::from([
                    (
                        0,
                        V9FreezeStartEntry {
                            segment_id: 0,
                            frozen_boundary: f0,
                        },
                    ),
                    (
                        1,
                        V9FreezeStartEntry {
                            segment_id: 1,
                            frozen_boundary: f1,
                        },
                    ),
                ]),
                switch_plan: plan_empty.clone(),
            }))
            .unwrap(),
        );
        let empty_install = ManifestRecord::Pitr(PitrManifestRecord::V9GenerationInstalled {
            lanes: BTreeMap::from([
                (
                    0,
                    V9GenerationInstalledEntry {
                        segment_id: 0,
                        segment_anchor: a0,
                        successor_active_boundary: make_empty(0, 2, [0x21; 16], a0),
                    },
                ),
                (
                    1,
                    V9GenerationInstalledEntry {
                        segment_id: 1,
                        segment_anchor: a1,
                        successor_active_boundary: make_empty(1, 3, [0x22; 16], a1),
                    },
                ),
            ]),
            switch_plan: plan_empty,
            last_recorded_at: None,
            last_commit_anchor: None,
        });
        const V9_GEN_DISCRIMINATOR: &[u8] = b"{\"Pitr\":{\"V9GenerationInstalled\"";
        const NEW_MEMTABLE_DISCRIMINATOR: &[u8] = b"{\"NewPitrMemtable\":{\"id\":";
        let empty_install_bytes = serde_json::to_vec(&empty_install).unwrap();
        for len in V9_GEN_DISCRIMINATOR.len()..empty_install_bytes.len() {
            let (_dir, path) = write_manifest_bytes(&empty_base, &empty_install_bytes[..len]);
            let (_, recovered) = Manifest::recover(&path).unwrap_or_else(|e| {
                panic!("empty V9GenerationInstalled len={len} failed: {e}");
            });
            assert_eq!(recovered.len(), empty_base.len() - 1);
        }
        for short_prefix in [
            b"{".as_slice(),
            b"{\"Pitr\":{\"V9".as_slice(),
            b"{\"NewPitr".as_slice(),
        ] {
            let (_dir, path) = write_manifest_bytes(&empty_base, short_prefix);
            assert!(
                Manifest::recover(&path).is_err(),
                "ambiguous short prefix must be rejected: {:?}",
                String::from_utf8_lossy(short_prefix)
            );
        }

        // 2. Non-empty V9 rotation: every byte prefix recovers cleanly; tamper/regression rejected.
        let mut l0_adv = l0;
        l0_adv.ticket_end = 1;
        l0_adv.durable_end = 3 * 4096;
        l0_adv.last_commit_ts = 10;
        l0_adv.prefix_digest = [0x51; 32];
        let mut l1_adv = l1;
        l1_adv.ticket_end = 1;
        l1_adv.durable_end = 3 * 4096;
        l1_adv.last_commit_ts = 12;
        l1_adv.prefix_digest = [0x52; 32];
        let fn0 = make_frozen(l0_adv, genesis, 0x61);
        let fn1 = make_frozen(l1_adv, genesis, 0x62);
        let an0 = PersistedChainAnchor::LogicalSegmentV9 {
            segment_id: 0,
            logical_anchor_digest: fn0.logical_anchor_digest,
        };
        let an1 = PersistedChainAnchor::LogicalSegmentV9 {
            segment_id: 1,
            logical_anchor_digest: fn1.logical_anchor_digest,
        };
        let plan_nonempty = V9SuccessorSwitchPlan {
            successor_memtable_id: 4,
            successor_base_segment_id: 2,
            lanes: BTreeMap::from([
                (
                    0,
                    V9LaneSuccessorPlan {
                        lane_id: 0,
                        frozen_segment_id: 0,
                        successor_segment_id: 2,
                        successor_incarnation: [0x41; 16],
                        successor_header_flags: flags,
                    },
                ),
                (
                    1,
                    V9LaneSuccessorPlan {
                        lane_id: 1,
                        frozen_segment_id: 1,
                        successor_segment_id: 3,
                        successor_incarnation: [0x42; 16],
                        successor_header_flags: flags,
                    },
                ),
            ]),
        };
        let mut nonempty_base = base_enable;
        for rec in [
            ManifestRecord::Pitr(PitrManifestRecord::RecordedAtAdvanced {
                recorded_at: PersistedRecordedAt {
                    secs: 100,
                    nanos: 50,
                },
            }),
            ManifestRecord::Pitr(PitrManifestRecord::LaneActiveBoundaryAdvanced {
                boundary: l0_adv,
            }),
            ManifestRecord::Pitr(PitrManifestRecord::LaneActiveBoundaryAdvanced {
                boundary: l1_adv,
            }),
            ManifestRecord::Pitr(PitrManifestRecord::V9FreezeStarted {
                lanes: BTreeMap::from([
                    (
                        0,
                        V9FreezeStartEntry {
                            segment_id: 0,
                            frozen_boundary: fn0,
                        },
                    ),
                    (
                        1,
                        V9FreezeStartEntry {
                            segment_id: 1,
                            frozen_boundary: fn1,
                        },
                    ),
                ]),
                switch_plan: plan_nonempty.clone(),
            }),
        ] {
            nonempty_base.push(serde_json::to_vec(&rec).unwrap());
        }
        let recorded_at = PersistedRecordedAt {
            secs: 100,
            nanos: 500,
        };
        let nonempty_install = ManifestRecord::Pitr(PitrManifestRecord::V9GenerationInstalled {
            lanes: BTreeMap::from([
                (
                    0,
                    V9GenerationInstalledEntry {
                        segment_id: 0,
                        segment_anchor: an0,
                        successor_active_boundary: make_empty(0, 2, [0x41; 16], an0),
                    },
                ),
                (
                    1,
                    V9GenerationInstalledEntry {
                        segment_id: 1,
                        segment_anchor: an1,
                        successor_active_boundary: make_empty(1, 3, [0x42; 16], an1),
                    },
                ),
            ]),
            switch_plan: plan_nonempty,
            last_recorded_at: Some(recorded_at),
            last_commit_anchor: Some(PersistedCommitAnchor {
                segment_id: 1,
                commit_ts: 12,
                recorded_at,
                entry_digest: [0x88; 32],
            }),
        });
        let nonempty_install_bytes = serde_json::to_vec(&nonempty_install).unwrap();
        for len in V9_GEN_DISCRIMINATOR.len()..nonempty_install_bytes.len() {
            let (_dir, path) = write_manifest_bytes(&nonempty_base, &nonempty_install_bytes[..len]);
            let (_, recovered) = Manifest::recover(&path).unwrap_or_else(|e| {
                panic!("nonempty V9GenerationInstalled len={len} failed: {e}");
            });
            assert_eq!(recovered.len(), nonempty_base.len() - 1);
        }

        // Regressing secs (99 < 100) and nanos (10 < 50 at secs=100) rejected.
        let mut regressed_secs: ManifestRecord =
            serde_json::from_slice(&nonempty_install_bytes).unwrap();
        if let ManifestRecord::Pitr(PitrManifestRecord::V9GenerationInstalled {
            last_recorded_at,
            last_commit_anchor,
            ..
        }) = &mut regressed_secs
        {
            let bad = PersistedRecordedAt {
                secs: 99,
                nanos: 500,
            };
            *last_recorded_at = Some(bad);
            last_commit_anchor.as_mut().unwrap().recorded_at = bad;
        }
        let regressed_secs_bytes = serde_json::to_vec(&regressed_secs).unwrap();
        let (_dir, path) = write_manifest_bytes(
            &nonempty_base,
            &regressed_secs_bytes[..regressed_secs_bytes.len() - 1],
        );
        assert!(Manifest::recover(&path).is_err());

        let mut regressed_nanos: ManifestRecord =
            serde_json::from_slice(&nonempty_install_bytes).unwrap();
        if let ManifestRecord::Pitr(PitrManifestRecord::V9GenerationInstalled {
            last_recorded_at,
            last_commit_anchor,
            ..
        }) = &mut regressed_nanos
        {
            let bad = PersistedRecordedAt {
                secs: 100,
                nanos: 10,
            };
            *last_recorded_at = Some(bad);
            last_commit_anchor.as_mut().unwrap().recorded_at = bad;
        }
        let regressed_nanos_bytes = serde_json::to_vec(&regressed_nanos).unwrap();
        let (_dir, path) = write_manifest_bytes(
            &nonempty_base,
            &regressed_nanos_bytes[..regressed_nanos_bytes.len() - 1],
        );
        assert!(Manifest::recover(&path).is_err());

        // Wrong incarnation and wrong digest rejected.
        let mut wrong_inc: ManifestRecord =
            serde_json::from_slice(&nonempty_install_bytes).unwrap();
        if let ManifestRecord::Pitr(PitrManifestRecord::V9GenerationInstalled { lanes, .. }) =
            &mut wrong_inc
        {
            lanes
                .get_mut(&0)
                .unwrap()
                .successor_active_boundary
                .incarnation[0] ^= 1;
        }
        let wrong_inc_bytes = serde_json::to_vec(&wrong_inc).unwrap();
        let (_dir, path) = write_manifest_bytes(
            &nonempty_base,
            &wrong_inc_bytes[..wrong_inc_bytes.len() - 1],
        );
        assert!(Manifest::recover(&path).is_err());

        // Truncated V9GenerationInstalled tail recovery must fail closed when
        // manifest memtable mappings occupy planned successor IDs or duplicate
        // a reverse segment mapping.
        for conflicting_records in [
            vec![ManifestRecord::NewPitrMemtable {
                id: 4,
                segment_id: 99,
            }],
            vec![ManifestRecord::NewPitrMemtable {
                id: 99,
                segment_id: 2,
            }],
            vec![ManifestRecord::NewPitrMemtable {
                id: 99,
                segment_id: 3,
            }],
            vec![
                ManifestRecord::NewPitrMemtable {
                    id: 101,
                    segment_id: 200,
                },
                ManifestRecord::NewPitrMemtable {
                    id: 102,
                    segment_id: 200,
                },
            ],
        ] {
            let mut conflict_base = nonempty_base.clone();
            for rec in conflicting_records {
                conflict_base.push(serde_json::to_vec(&rec).unwrap());
            }
            let (_dir, path) = write_manifest_bytes(
                &conflict_base,
                &nonempty_install_bytes[..V9_GEN_DISCRIMINATOR.len() + 10],
            );
            assert!(
                Manifest::recover(&path).is_err(),
                "expected truncated V9GenerationInstalled recovery to reject conflicting memtable mappings"
            );
        }

        // 3. Reconcile V9 MemTable switch: all 4 outcomes + truncated NewPitrMemtable tail.
        let mut installed_bytes = nonempty_base.clone();
        installed_bytes.push(nonempty_install_bytes);
        let installed_records: Vec<ManifestRecord> = installed_bytes
            .iter()
            .map(|b| serde_json::from_slice(b).unwrap())
            .collect();
        let (pitr_state, pitr_memtables) =
            Manifest::replay_pitr_state_and_memtables_for_tail(&installed_records).unwrap();
        assert!(matches!(
            reconcile_v9_memtable_switch(&pitr_state, &pitr_memtables).unwrap(),
            V9SwitchRecoveryAction::AppendMissingNewPitrMemtable {
                memtable_id: 4,
                base_segment_id: 2,
                ..
            }
        ));
        let expected_mt = ManifestRecord::NewPitrMemtable {
            id: 4,
            segment_id: 2,
        };
        let expected_mt_bytes = serde_json::to_vec(&expected_mt).unwrap();
        for len in NEW_MEMTABLE_DISCRIMINATOR.len()..expected_mt_bytes.len() {
            let (_dir, path) = write_manifest_bytes(&installed_bytes, &expected_mt_bytes[..len]);
            let (_, recovered) = Manifest::recover(&path).unwrap();
            assert_eq!(recovered.len(), installed_bytes.len() - 1);
        }
        let wrong_mt_bytes = serde_json::to_vec(&ManifestRecord::NewPitrMemtable {
            id: 4,
            segment_id: 99,
        })
        .unwrap();
        let (_dir, path) = write_manifest_bytes(
            &installed_bytes,
            &wrong_mt_bytes[..wrong_mt_bytes.len() - 1],
        );
        assert!(Manifest::recover(&path).is_err());

        // AlreadyConsistent when mapping matches.
        let mut consistent_map = BTreeMap::new();
        consistent_map.insert(4, 2);
        assert_eq!(
            reconcile_v9_memtable_switch(&pitr_state, &consistent_map).unwrap(),
            V9SwitchRecoveryAction::AlreadyConsistent {
                memtable_id: 4,
                base_segment_id: 2,
            }
        );

        // Fail closed on 1:1 violations, including duplicate reverse mappings.
        let mut wrong_seg_map = BTreeMap::new();
        wrong_seg_map.insert(4, 99);
        assert!(reconcile_v9_memtable_switch(&pitr_state, &wrong_seg_map).is_err());

        let mut wrong_mt_map = BTreeMap::new();
        wrong_mt_map.insert(99, 2);
        assert!(reconcile_v9_memtable_switch(&pitr_state, &wrong_mt_map).is_err());

        let mut duplicate_reverse_map = BTreeMap::new();
        duplicate_reverse_map.insert(4, 2);
        duplicate_reverse_map.insert(5, 2);
        assert!(
            reconcile_v9_memtable_switch(&pitr_state, &duplicate_reverse_map)
                .unwrap_err()
                .to_string()
                .contains("duplicate PITR memtable reverse mapping")
        );

        let mut duplicate_unrelated_map = BTreeMap::new();
        duplicate_unrelated_map.insert(4, 2);
        // Duplicate unrelated reverse mapping rejected.
        duplicate_unrelated_map.insert(101, 200);
        duplicate_unrelated_map.insert(102, 200);
        assert!(
            reconcile_v9_memtable_switch(&pitr_state, &duplicate_unrelated_map)
                .unwrap_err()
                .to_string()
                .contains("duplicate PITR memtable reverse mapping")
        );

        // Installed plan rejects sibling-lane successor segment conflicts ({4:2, 99:3} and {99:3}).
        let mut sibling_conflict_with_base = BTreeMap::new();
        sibling_conflict_with_base.insert(4, 2);
        sibling_conflict_with_base.insert(99, 3);
        assert!(
            reconcile_v9_memtable_switch(&pitr_state, &sibling_conflict_with_base)
                .unwrap_err()
                .to_string()
                .contains("sibling successor segment")
        );
        let mut sibling_conflict_without_base = BTreeMap::new();
        sibling_conflict_without_base.insert(99, 3);
        assert!(
            reconcile_v9_memtable_switch(&pitr_state, &sibling_conflict_without_base)
                .unwrap_err()
                .to_string()
                .contains("sibling successor segment")
        );

        // Missing mapping with mismatched active_segment_id must fail closed.
        let mut mismatched_active = pitr_state.clone();
        mismatched_active.active_segment_id = Some(99);
        assert!(
            reconcile_v9_memtable_switch(&mismatched_active, &BTreeMap::new())
                .unwrap_err()
                .to_string()
                .contains("disagrees with active segment")
        );

        // ResumeFreeze uses real freezing state and rejects occupied successor IDs.
        let freezing_records: Vec<ManifestRecord> = installed_bytes[..installed_bytes.len() - 1]
            .iter()
            .map(|b| serde_json::from_slice(b).unwrap())
            .collect();
        let (freezing_state, _) =
            Manifest::replay_pitr_state_and_memtables_for_tail(&freezing_records).unwrap();
        assert!(matches!(
            reconcile_v9_memtable_switch(&freezing_state, &BTreeMap::new()).unwrap(),
            V9SwitchRecoveryAction::ResumeFreeze { .. }
        ));
        let mut occupied_mt = BTreeMap::new();
        occupied_mt.insert(4, 99);
        assert!(
            reconcile_v9_memtable_switch(&freezing_state, &occupied_mt)
                .unwrap_err()
                .to_string()
                .contains("already occupied")
        );
        let mut occupied_lane0_seg = BTreeMap::new();
        occupied_lane0_seg.insert(99, 2);
        assert!(
            reconcile_v9_memtable_switch(&freezing_state, &occupied_lane0_seg)
                .unwrap_err()
                .to_string()
                .contains("already occupied")
        );
        let mut occupied_lane1_seg = BTreeMap::new();
        occupied_lane1_seg.insert(99, 3);
        assert!(
            reconcile_v9_memtable_switch(&freezing_state, &occupied_lane1_seg)
                .unwrap_err()
                .to_string()
                .contains("already occupied")
        );

        // None when neither plan is present.
        let mut no_plan = pitr_state;
        no_plan.v9_installed_switch_plan = None;
        assert_eq!(
            reconcile_v9_memtable_switch(&no_plan, &BTreeMap::new()).unwrap(),
            V9SwitchRecoveryAction::None
        );

        // Permissive legacy SegmentSealed matcher must NOT receive generic-JSON EOF fallback.
        let single_seal_base = encode_all(&[
            ManifestRecord::Pitr(PitrManifestRecord::EnableIntent {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: PersistedPitrConfig {
                    archive_interval_ms: 1000,
                    max_segment_bytes: 16 * 1024 * 1024,
                    max_unarchived_bytes: 64 * 1024 * 1024,
                    max_source_spool_bytes: 128 * 1024 * 1024,
                },
            }),
            ManifestRecord::Pitr(PitrManifestRecord::EnableComplete {
                active_segment_id: 1,
            }),
            ManifestRecord::Pitr(PitrManifestRecord::SealStarted {
                segment_id: 1,
                successor_segment_id: 2,
                logical_length: 4096,
                immutable_boundary: None,
            }),
        ]);
        let (_dir, path) = write_manifest_bytes(
            &single_seal_base,
            br#"{"Pitr":{"SegmentSealed":{"segment_id":1,"segment_anchor":null"#,
        );
        assert!(Manifest::recover(&path).is_err());

        // Strict V9FreezeStarted tail recovery: every byte offset from discriminator passes,
        // while bad digest, wrong sealed_end, occupied IDs, and pending plan are rejected.
        let freeze_base = &nonempty_base[..nonempty_base.len() - 1];
        let freeze_bytes = &nonempty_base[nonempty_base.len() - 1];
        const FREEZE_DISC: &[u8] = b"{\"Pitr\":{\"V9FreezeStarted\"";
        for len in FREEZE_DISC.len()..freeze_bytes.len() {
            let (_dir, path) = write_manifest_bytes(freeze_base, &freeze_bytes[..len]);
            let (_, recovered) = Manifest::recover(&path).unwrap_or_else(|e| {
                panic!("V9FreezeStarted len={len} failed: {e}");
            });
            assert_eq!(recovered.len(), freeze_base.len() - 1);
        }
        // Already-pending plan rejects another truncated V9FreezeStarted.
        let (_dir, path) = write_manifest_bytes(&nonempty_base, &freeze_bytes[..FREEZE_DISC.len()]);
        assert!(Manifest::recover(&path).is_err());

        // Bad digest, wrong sealed_end, and occupied successor IDs rejected.
        let mut bad_freeze_digest: ManifestRecord = serde_json::from_slice(freeze_bytes).unwrap();
        if let ManifestRecord::Pitr(PitrManifestRecord::V9FreezeStarted { lanes, .. }) =
            &mut bad_freeze_digest
        {
            lanes
                .get_mut(&0)
                .unwrap()
                .frozen_boundary
                .logical_anchor_digest[0] ^= 1;
        }
        let bad_bytes = serde_json::to_vec(&bad_freeze_digest).unwrap();
        let (_dir, path) = write_manifest_bytes(freeze_base, &bad_bytes[..bad_bytes.len() - 1]);
        assert!(Manifest::recover(&path).is_err());

        // Digest array complete but truncated right before `}}` or between `}` and `}`.
        const ANCHOR_KEY: &[u8] = b"\"logical_anchor_digest\":[";
        let anchor_key_pos = bad_bytes
            .windows(ANCHOR_KEY.len())
            .position(|w| w == ANCHOR_KEY)
            .expect("lane 0 logical_anchor_digest key present");
        let close_bracket = anchor_key_pos
            + ANCHOR_KEY.len()
            + bad_bytes[anchor_key_pos + ANCHOR_KEY.len()..]
                .iter()
                .position(|&b| b == b']')
                .expect("lane 0 logical_anchor_digest closing bracket present");
        assert_eq!(&bad_bytes[close_bracket + 1..close_bracket + 3], b"}}");
        let (_dir, path) = write_manifest_bytes(freeze_base, &bad_bytes[..=close_bracket]);
        assert!(
            Manifest::recover(&path).is_err(),
            "corrupted digest truncated before `}}}}` must be rejected"
        );
        let (_dir, path) = write_manifest_bytes(freeze_base, &bad_bytes[..=close_bracket + 1]);
        assert!(
            Manifest::recover(&path).is_err(),
            "corrupted digest truncated after first `}}` must be rejected"
        );

        let mut bad_sealed_end: ManifestRecord = serde_json::from_slice(freeze_bytes).unwrap();
        if let ManifestRecord::Pitr(PitrManifestRecord::V9FreezeStarted { lanes, .. }) =
            &mut bad_sealed_end
        {
            lanes.get_mut(&0).unwrap().frozen_boundary.sealed_end += 4096;
        }
        let bad_end_bytes = serde_json::to_vec(&bad_sealed_end).unwrap();
        let (_dir, path) =
            write_manifest_bytes(freeze_base, &bad_end_bytes[..bad_end_bytes.len() - 1]);
        assert!(Manifest::recover(&path).is_err());

        let mut freeze_occupied_mt = freeze_base.to_vec();
        freeze_occupied_mt.push(
            serde_json::to_vec(&ManifestRecord::NewPitrMemtable {
                id: 4,
                segment_id: 99,
            })
            .unwrap(),
        );
        let (_dir, path) =
            write_manifest_bytes(&freeze_occupied_mt, &freeze_bytes[..freeze_bytes.len() - 1]);
        assert!(Manifest::recover(&path).is_err());

        let mut freeze_occupied_seg = freeze_base.to_vec();
        freeze_occupied_seg.push(
            serde_json::to_vec(&ManifestRecord::NewPitrMemtable {
                id: 99,
                segment_id: 2,
            })
            .unwrap(),
        );
        let (_dir, path) = write_manifest_bytes(
            &freeze_occupied_seg,
            &freeze_bytes[..freeze_bytes.len() - 1],
        );
        assert!(Manifest::recover(&path).is_err());

        // Strict V9SegmentArchiving and V9SegmentArchiveFailed tail recovery.
        const ARCHIVING_DISC: &[u8] = b"{\"Pitr\":{\"V9SegmentArchiving\"";
        const ARCHIVE_FAILED_DISC: &[u8] = b"{\"Pitr\":{\"V9SegmentArchiveFailed\"";
        let archiving_rec = serde_json::to_vec(&ManifestRecord::Pitr(
            PitrManifestRecord::V9SegmentArchiving { segment_id: 0 },
        ))
        .unwrap();
        for len in ARCHIVING_DISC.len()..archiving_rec.len() {
            let (_dir, path) = write_manifest_bytes(&installed_bytes, &archiving_rec[..len]);
            let (_, recovered) = Manifest::recover(&path).unwrap();
            assert_eq!(recovered.len(), installed_bytes.len() - 1);
        }
        // Reject V9SegmentArchiveFailed when segment is still Frozen.
        let failed_rec = serde_json::to_vec(&ManifestRecord::Pitr(
            PitrManifestRecord::V9SegmentArchiveFailed { segment_id: 0 },
        ))
        .unwrap();
        let (_dir, path) = write_manifest_bytes(
            &installed_bytes,
            &failed_rec[..ARCHIVE_FAILED_DISC.len() + 5],
        );
        assert!(Manifest::recover(&path).is_err());

        // Accept V9SegmentArchiveFailed when segment is Archiving; reject V9SegmentArchiving.
        let mut archiving_base = installed_bytes.clone();
        archiving_base.push(archiving_rec.clone());
        for len in ARCHIVE_FAILED_DISC.len()..failed_rec.len() {
            let (_dir, path) = write_manifest_bytes(&archiving_base, &failed_rec[..len]);
            let (_, recovered) = Manifest::recover(&path).unwrap();
            assert_eq!(recovered.len(), archiving_base.len() - 1);
        }
        let (_dir, path) =
            write_manifest_bytes(&archiving_base, &archiving_rec[..archiving_rec.len() - 1]);
        assert!(Manifest::recover(&path).is_err());

        // Interrupted V8 -> V9 MultiLaneSegmentSealed handoff tail recovery.
        let v8_flags = WAL_V8_HEADER_FLAG_MULTI_LANE | WAL_V8_HEADER_FLAG_PACKED_DATA;
        let v8_empty = |lane_id: u8, seg: u64| {
            let hdr = crate::wal::v8::codec::WalV8Header {
                timeline_id: crate::pitr::TimelineId([2; 16]),
                archive_epoch_id: crate::pitr::ArchiveEpochId([3; 16]),
                segment_id: crate::pitr::SegmentId(seg),
                predecessor: crate::pitr::ChainAnchor::Genesis {
                    archive_epoch_id: crate::pitr::ArchiveEpochId([3; 16]),
                },
                incarnation: [0x71 + lane_id; 16],
                flags: v8_flags,
                lane_id,
                lane_count: 2,
            };
            ActiveBoundary {
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                segment_id: seg,
                incarnation: [0x71 + lane_id; 16],
                wal_format: PitrWalFormat::V8,
                wal_header_flags: v8_flags,
                lane_id,
                lane_count: 2,
                ticket_end: 0,
                durable_end: 4096,
                last_commit_ts: 0,
                prefix_digest: hdr.initial_prefix_digest().unwrap(),
            }
        };
        let v8_l0 = v8_empty(0, 0);
        let v8_l1 = v8_empty(1, 1);
        let v8_handoff_base = encode_all(&[
            ManifestRecord::MultiLaneCompatibilityGuard { snapshot_id: 1 },
            ManifestRecord::Pitr(PitrManifestRecord::EnableIntentMultiLane {
                repository_id: [1; 16],
                timeline_id: [2; 16],
                archive_epoch_id: [3; 16],
                config: PersistedPitrConfig {
                    archive_interval_ms: 1000,
                    max_segment_bytes: 16 * 1024 * 1024,
                    max_unarchived_bytes: 64 * 1024 * 1024,
                    max_source_spool_bytes: 128 * 1024 * 1024,
                },
                wal_lane_count: 2,
            }),
            ManifestRecord::Pitr(PitrManifestRecord::EnableCompleteMultiLane {
                lane_boundaries: BTreeMap::from([(0, v8_l0), (1, v8_l1)]),
            }),
            ManifestRecord::Pitr(PitrManifestRecord::MultiLaneSealStarted {
                lanes: BTreeMap::from([
                    (
                        0,
                        crate::pitr::manifest::MultiLaneSealStartEntry {
                            segment_id: 0,
                            successor_segment_id: 2,
                            immutable_boundary: crate::pitr::manifest::ImmutableBoundary {
                                active: v8_l0,
                                sealed_end: 8192,
                                terminal_frontier_digest: [0x11; 32],
                                wal_digest: [0x21; 32],
                            },
                        },
                    ),
                    (
                        1,
                        crate::pitr::manifest::MultiLaneSealStartEntry {
                            segment_id: 1,
                            successor_segment_id: 3,
                            immutable_boundary: crate::pitr::manifest::ImmutableBoundary {
                                active: v8_l1,
                                sealed_end: 8192,
                                terminal_frontier_digest: [0x12; 32],
                                wal_digest: [0x22; 32],
                            },
                        },
                    ),
                ]),
            }),
        ]);
        let v8_to_v9_entry = |lane_id: u8, seg: u64, succ_seg: u64, wal_d: [u8; 32]| {
            let anchor = PersistedChainAnchor::Segment {
                segment_id: seg,
                wal_digest: wal_d,
                seal_digest: [0x31 + lane_id; 32],
            };
            crate::pitr::manifest::MultiLaneSegmentSealedEntry {
                segment_id: seg,
                segment_anchor: anchor,
                successor_active_boundary: make_empty(
                    lane_id,
                    succ_seg,
                    [0x81 + lane_id; 16],
                    anchor,
                ),
            }
        };
        let handoff_sealed = ManifestRecord::Pitr(PitrManifestRecord::MultiLaneSegmentSealed {
            lanes: BTreeMap::from([
                (0, v8_to_v9_entry(0, 0, 2, [0x21; 32])),
                (1, v8_to_v9_entry(1, 1, 3, [0x22; 32])),
            ]),
            last_recorded_at: None,
            last_commit_anchor: None,
        });
        let handoff_bytes = serde_json::to_vec(&handoff_sealed).unwrap();
        const ML_SEALED_DISC: &[u8] = b"{\"Pitr\":{\"MultiLaneSegmentSealed\"";
        for len in ML_SEALED_DISC.len()..handoff_bytes.len() {
            let (_dir, path) = write_manifest_bytes(&v8_handoff_base, &handoff_bytes[..len]);
            let (_, recovered) = Manifest::recover(&path).unwrap_or_else(|e| {
                panic!("V8->V9 MultiLaneSegmentSealed len={len} failed: {e}");
            });
            assert_eq!(recovered.len(), v8_handoff_base.len() - 1);
        }
        // Reject tampered V9 prefix_digest on V8->V9 handoff tail.
        let mut tampered_handoff: ManifestRecord = serde_json::from_slice(&handoff_bytes).unwrap();
        if let ManifestRecord::Pitr(PitrManifestRecord::MultiLaneSegmentSealed { lanes, .. }) =
            &mut tampered_handoff
        {
            lanes
                .get_mut(&0)
                .unwrap()
                .successor_active_boundary
                .prefix_digest[0] ^= 1;
        }
        let tampered_bytes = serde_json::to_vec(&tampered_handoff).unwrap();
        let (_dir, path) = write_manifest_bytes(
            &v8_handoff_base,
            &tampered_bytes[..tampered_bytes.len() - 1],
        );
        assert!(Manifest::recover(&path).is_err());

        // Reject mixed V8/V9 lanes on MultiLaneSegmentSealed handoff tail.
        let mut mixed_handoff: ManifestRecord = serde_json::from_slice(&handoff_bytes).unwrap();
        if let ManifestRecord::Pitr(PitrManifestRecord::MultiLaneSegmentSealed { lanes, .. }) =
            &mut mixed_handoff
        {
            let entry = lanes.get_mut(&1).unwrap();
            let PersistedChainAnchor::Segment {
                segment_id,
                wal_digest,
                seal_digest,
            } = entry.segment_anchor
            else {
                unreachable!();
            };
            let v8_hdr = crate::wal::v8::codec::WalV8Header {
                timeline_id: crate::pitr::TimelineId([2; 16]),
                archive_epoch_id: crate::pitr::ArchiveEpochId([3; 16]),
                segment_id: crate::pitr::SegmentId(3),
                predecessor: crate::pitr::ChainAnchor::Segment(crate::pitr::SegmentAnchor {
                    segment_id: crate::pitr::SegmentId(segment_id),
                    wal_digest,
                    seal_digest,
                }),
                incarnation: entry.successor_active_boundary.incarnation,
                flags: v8_flags,
                lane_id: 1,
                lane_count: 2,
            };
            entry.successor_active_boundary.wal_format = PitrWalFormat::V8;
            entry.successor_active_boundary.prefix_digest = v8_hdr.initial_prefix_digest().unwrap();
        }
        let mixed_bytes = serde_json::to_vec(&mixed_handoff).unwrap();
        let (_dir, path) =
            write_manifest_bytes(&v8_handoff_base, &mixed_bytes[..mixed_bytes.len() - 1]);
        assert!(Manifest::recover(&path).is_err());
    }
}

#[cfg(test)]
mod immutable_file_metadata_tests {
    use super::{ImmutableFileKind, ImmutableFileMetadata};

    #[test]
    fn identity_key_uses_kind_and_file_id() {
        let metadata = ImmutableFileMetadata {
            kind: ImmutableFileKind::Sst,
            file_id: 42,
            file_size: 7,
            file_checksum: [0xab; 32],
        };
        assert_eq!(metadata.identity(), (ImmutableFileKind::Sst, 42));
        assert!(metadata.matches(&metadata));
        let mut changed = metadata.clone();
        changed.file_size += 1;
        assert!(!metadata.matches(&changed));
    }
}

#[derive(Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum ManifestRecord {
    /// Written as the first record in a new database to identify the format
    /// version. Version 5 = MVCC + compaction filters + range tombstones + TTL,
    /// 6 = immutable-file identities, 7 = mandatory PITR state in snapshots,
    /// 8 = explicit PITR obligation formats and immutable v7 boundaries,
    /// 9 = durable Active v7 successor boundaries, 10 = pending migration intent.
    /// Absence of this record means pre-MVCC.
    FormatVersion(u32),
    /// Unknown to v2-v7 readers. It is persisted after a v8-compatible
    /// snapshot is installed so those readers fail while replaying MANIFEST.
    V8CompatibilityGuard {
        format_version: u16,
        snapshot_id: u64,
    },
    /// Unknown to v2-v7 readers. This wrapper makes a v8 guard visible before
    /// recovery opens or creates MANIFEST, including when MANIFEST is missing.
    V8Snapshot {
        snapshot_id: u64,
        snapshot: Box<ManifestRecord>,
    },
    /// Unknown to pre-RFC-041 readers (including single-lane v8 readers).
    /// Persisted in `MANIFEST` so older binaries fail closed instead of
    /// silently recovering only lane 0.
    MultiLaneCompatibilityGuard {
        snapshot_id: u64,
    },
    /// Unknown to pre-RFC-041 readers. Wraps the canonical `Snapshot` in
    /// `ENGINE_MANIFEST` so downgrade protection survives snapshot compaction
    /// and missing-`MANIFEST` recovery.
    MultiLaneSnapshot {
        snapshot_id: u64,
        snapshot: Box<ManifestRecord>,
    },
    /// Dormant PITR v7 transition record. Replayed only when PITR is enabled.
    Pitr(PitrManifestRecord),
    Flush(usize),
    NewMemtable(usize),
    /// A new memtable whose WAL is a PITR segment. `NewMemtable` stays for the
    /// non-PITR path; a log that predates this variant carries no segment, and
    /// recovery matches those memtables to WALs positionally.
    NewPitrMemtable {
        id: usize,
        segment_id: u64,
    },
    /// (task, new_sst_ids)
    Compaction(CompactionTask, Vec<usize>),
    /// Flush with vLog references: (sst_id, vlog_file_ids)
    FlushV2(usize, Vec<u32>),
    /// Flush with vLog references and immutable-file identity metadata.
    FlushV3(usize, Vec<u32>, Vec<ImmutableFileMetadata>),
    /// Compaction with vLog references: (task, new_sst_ids, vlog_file_ids)
    CompactionV2(CompactionTask, Vec<usize>, Vec<u32>),
    /// Compaction with range-only SSTs: (task, new_sst_ids, vlog_file_ids, range_only_sst_ids)
    CompactionV3(CompactionTask, Vec<usize>, Vec<u32>, Vec<usize>),
    /// Compaction with output immutable-file metadata for recovery.
    CompactionV4(
        CompactionTask,
        Vec<usize>,
        Vec<u32>,
        Vec<usize>,
        Vec<ImmutableFileMetadata>,
    ),
    /// A new vLog file was created
    NewVlogFile(u32),
    /// A vLog file was deleted
    DeleteVlogFile(u32),
    /// GC rewrote entries: old_vlog_id, new_vlog_id, keys_rewritten
    GcCompaction(u32, u32, usize),
    /// vLog GC with immutable metadata for the newly created file.
    GcCompactionV2(u32, u32, usize, ImmutableFileMetadata),
    /// A source vLog file whose consuming SST references were durably retired.
    VlogRetire(u32),
    AddCompactionFilter(InstalledCompactionFilter),
    RemoveCompactionFilter(u64),
    /// A snapshot of the current LSM state for manifest compaction.
    /// Contains the full state needed to reconstruct the engine without
    /// replaying the entire manifest log.
    Snapshot {
        l0_sstables: Vec<usize>,
        levels: Vec<(usize, Vec<usize>)>,
        /// Range-only SSTs per level. Added in Phase 4 (SST v4 compaction GC).
        #[serde(default)]
        range_only_ssts: Vec<(usize, Vec<usize>)>,
        next_sst_id: usize,
        vlog_references: Vec<(usize, Vec<u32>)>,
        /// IDs of immutable memtables that have not yet been flushed.
        /// Preserved so WAL recovery can rebuild them on restart.
        imm_memtable_ids: Vec<usize>,
        /// The segment each listed memtable's WAL belongs to. A snapshot replaces
        /// the records that named them, so it carries the mapping itself.
        /// Snapshots written before this field existed carry none, and recovery
        /// pairs those memtables with segment WALs by mint order.
        #[serde(default)]
        pitr_memtable_segments: Vec<(usize, u64)>,
        #[serde(default)]
        active_compaction_filters: Vec<InstalledCompactionFilter>,
        #[serde(default)]
        next_compaction_filter_id: u64,
        /// Manifest format version. 0 = pre-MVCC (legacy/field-absent),
        /// 2 = MVCC, 3 = MVCC + compaction filters, 6 = immutable-file
        /// identities, 7 = mandatory PITR state, 8 = explicit PITR obligation
        /// formats and immutable v7 boundaries, 9 = durable Active v7 successor
        /// boundaries.
        /// Defaults to 0 when the field is missing from old snapshots written
        /// before this field existed. Version 0 is rejected on open — it is
        /// not a valid format version, only a sentinel for "field absent".
        #[serde(default)]
        format_version: u32,
        /// Complete metadata for currently live immutable SST/vLog files.
        #[serde(default)]
        immutable_file_metadata: Vec<ImmutableFileMetadata>,
        /// PITR lifecycle state preserved across manifest compaction.
        /// Required for version 7 and later snapshots; optional on older ones.
        #[serde(default)]
        pitr_state: Option<crate::pitr::manifest::PitrState>,
    },
}

/// RFC 042 §4 post-restart / live recovery action for a V9 MemTable switch.
#[allow(dead_code)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum V9SwitchRecoveryAction {
    None,
    ResumeFreeze {
        plan: crate::pitr::manifest::V9SuccessorSwitchPlan,
    },
    AppendMissingNewPitrMemtable {
        memtable_id: usize,
        base_segment_id: u64,
        plan: crate::pitr::manifest::V9SuccessorSwitchPlan,
    },
    AlreadyConsistent {
        memtable_id: usize,
        base_segment_id: u64,
    },
}

/// Reconcile the persisted PITR V9 switch plan against the engine manifest's
/// `pitr_memtable_segments` map to preserve a unique 1:1
/// `(memtable_id <-> generation <-> base_segment_id)` mapping across crashes.
#[allow(dead_code)]
pub(crate) fn reconcile_v9_memtable_switch(
    pitr_state: &crate::pitr::manifest::PitrState,
    pitr_memtable_segments: &std::collections::BTreeMap<usize, u64>,
) -> Result<V9SwitchRecoveryAction> {
    let mut seen_segments = std::collections::HashSet::with_capacity(pitr_memtable_segments.len());
    for (&memtable_id, &segment_id) in pitr_memtable_segments {
        ensure!(
            seen_segments.insert(segment_id),
            "duplicate PITR memtable reverse mapping for segment {segment_id} (memtable {memtable_id})"
        );
    }

    if let Some(plan) = &pitr_state.v9_pending_switch_plan {
        plan.validate(pitr_state.wal_lane_count)?;
        ensure!(
            !pitr_memtable_segments.contains_key(&plan.successor_memtable_id),
            "V9 pending switch plan memtable {} is already occupied",
            plan.successor_memtable_id
        );
        for plan_lane in plan.lanes.values() {
            ensure!(
                !seen_segments.contains(&plan_lane.successor_segment_id),
                "V9 pending switch plan lane {} successor segment {} is already occupied",
                plan_lane.lane_id,
                plan_lane.successor_segment_id
            );
        }
        return Ok(V9SwitchRecoveryAction::ResumeFreeze { plan: plan.clone() });
    }
    let Some(plan) = &pitr_state.v9_installed_switch_plan else {
        return Ok(V9SwitchRecoveryAction::None);
    };
    plan.validate(pitr_state.wal_lane_count)?;
    let memtable_id = plan.successor_memtable_id;
    let base_segment_id = plan.successor_base_segment_id;
    ensure!(
        pitr_state.active_segment_id == Some(base_segment_id),
        "V9 installed switch plan base segment {base_segment_id} disagrees with active segment {:?}",
        pitr_state.active_segment_id
    );
    for plan_lane in plan
        .lanes
        .values()
        .filter(|lane| lane.successor_segment_id != base_segment_id)
    {
        ensure!(
            !seen_segments.contains(&plan_lane.successor_segment_id),
            "V9 installed switch plan lane {} sibling successor segment {} is already mapped to another memtable",
            plan_lane.lane_id,
            plan_lane.successor_segment_id
        );
    }
    let mapped_segment = pitr_memtable_segments.get(&memtable_id).copied();
    let reverse_matches: Vec<usize> = pitr_memtable_segments
        .iter()
        .filter_map(|(&id, &seg_id)| (seg_id == base_segment_id).then_some(id))
        .collect();

    if mapped_segment == Some(base_segment_id) && reverse_matches == [memtable_id] {
        return Ok(V9SwitchRecoveryAction::AlreadyConsistent {
            memtable_id,
            base_segment_id,
        });
    }
    if mapped_segment.is_none() && reverse_matches.is_empty() {
        return Ok(V9SwitchRecoveryAction::AppendMissingNewPitrMemtable {
            memtable_id,
            base_segment_id,
            plan: plan.clone(),
        });
    }

    anyhow::bail!(
        "V9 installed switch plan ({memtable_id} -> {base_segment_id}) conflicts with manifest mappings (forward={mapped_segment:?}, reverse={reverse_matches:?})"
    );
}

impl ManifestRecord {
    pub(crate) fn requires_multi_lane_guard(&self) -> bool {
        match self {
            Self::Snapshot {
                pitr_state: Some(state),
                ..
            } => state.wal_lane_count > 1,
            Self::Pitr(PitrManifestRecord::Snapshot(state)) => state.wal_lane_count > 1,
            Self::Pitr(
                PitrManifestRecord::EnableIntentMultiLane { .. }
                | PitrManifestRecord::EnableCompleteMultiLane { .. }
                | PitrManifestRecord::LaneActiveBoundaryAdvanced { .. }
                | PitrManifestRecord::MultiLaneSealStarted { .. }
                | PitrManifestRecord::MultiLaneSegmentSealed { .. }
                | PitrManifestRecord::MultiLaneSegmentsReclaimed { .. },
            ) => true,
            Self::Pitr(PitrManifestRecord::V9FreezeStarted { lanes, .. }) => lanes.len() > 1,
            Self::Pitr(PitrManifestRecord::V9GenerationInstalled { lanes, .. }) => lanes.len() > 1,
            _ => false,
        }
    }
}

impl Manifest {
    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let f = File::create_new(&path).context("failed to create manifest")?;

        Ok(Self {
            file: Arc::new(Mutex::new(f)),
            path,
            durability_uncertain: AtomicBool::new(false),
            v8_compatibility_guarded: AtomicBool::new(false),
            v8_compatibility_snapshot: AtomicBool::new(false),
            multi_lane_compatibility_guarded: AtomicBool::new(false),
            multi_lane_compatibility_snapshot: AtomicBool::new(false),
            v8_compatibility_generation: AtomicU64::new(0),
            v8_compatibility_snapshot_lock: Mutex::new(()),
        })
    }

    /// Recover manifest from file. If a `ENGINE_MANIFEST` file exists alongside,
    /// reads the snapshot first, then replays any manifest records on top of it.
    /// The snapshot() method truncates the manifest BEFORE renaming the snapshot
    /// into place, so when the snapshot exists, any manifest records are guaranteed
    /// to be post-snapshot records (written after the snapshot completed).
    /// If no snapshot exists, returns all records (backward compatible).
    /// If MANIFEST is missing but ENGINE_MANIFEST exists, creates a new empty MANIFEST.
    /// An EOF-truncated final JSON value is discarded only when it identifies a
    /// `SegmentSealed` transition authorized by a complete sealing intent;
    /// generic incomplete records and other parse errors stay fatal.
    /// Accepted bytes are durably rewritten before replay is returned. Recovery
    /// requires exclusive database ownership with all old manifest handles closed.
    pub fn recover(path: impl AsRef<Path>) -> Result<(Self, Vec<ManifestRecord>)> {
        let path = path.as_ref();
        let snapshot = Self::read_recovery_snapshot(path)?;
        let mut v8_compatibility_snapshot_generation = None;
        let mut multi_lane_compatibility_snapshot = false;
        let mut v8_compatibility_generation = 0;
        let mut records = if let Some((_, bytes)) = &snapshot {
            let record: ManifestRecord =
                serde_json::from_slice(bytes).context("failed to deserialize manifest snapshot")?;
            match record {
                ManifestRecord::V8Snapshot {
                    snapshot_id,
                    snapshot,
                } => {
                    ensure!(
                        matches!(*snapshot, ManifestRecord::Snapshot { .. }),
                        "v8 manifest guard must wrap a Snapshot record"
                    );
                    ensure!(
                        snapshot_id > 0,
                        "v8 compatibility snapshot generation must be nonzero"
                    );
                    v8_compatibility_snapshot_generation = Some(snapshot_id);
                    v8_compatibility_generation = snapshot_id;
                    vec![*snapshot]
                }
                ManifestRecord::MultiLaneSnapshot {
                    snapshot_id,
                    snapshot,
                } => {
                    ensure!(
                        matches!(*snapshot, ManifestRecord::Snapshot { .. }),
                        "multi-lane manifest guard must wrap a Snapshot record"
                    );
                    ensure!(
                        snapshot_id > 0,
                        "multi-lane compatibility snapshot generation must be nonzero"
                    );
                    v8_compatibility_snapshot_generation = Some(snapshot_id);
                    multi_lane_compatibility_snapshot = true;
                    v8_compatibility_generation = snapshot_id;
                    vec![*snapshot]
                }
                record => vec![record],
            }
        } else {
            Vec::new()
        };
        let mut f = Self::open_recovery_manifest(path)?;
        let mut bytes = Self::recover_manifest_records(&mut f, &mut records)?;
        drop(f);
        let v8_compatibility_snapshot = v8_compatibility_snapshot_generation.is_some();
        let mut v8_compatibility_guarded = v8_compatibility_snapshot;
        let mut multi_lane_compatibility_guarded = multi_lane_compatibility_snapshot;
        let mut guard_indices = Vec::new();
        let mut previous_guard_generation = 0;
        for (index, record) in records.iter().enumerate() {
            match record {
                ManifestRecord::V8CompatibilityGuard {
                    format_version,
                    snapshot_id,
                } => {
                    ensure!(
                        *format_version == crate::wal::format::WAL_FORMAT_VERSION_V8,
                        "manifest v8 compatibility guard has an unsupported format version"
                    );
                    ensure!(
                        *snapshot_id > 0,
                        "manifest v8 guard generation must be nonzero"
                    );
                    ensure!(
                        *snapshot_id > previous_guard_generation,
                        "manifest v8 guard generations must increase"
                    );
                    previous_guard_generation = *snapshot_id;
                    v8_compatibility_generation = v8_compatibility_generation.max(*snapshot_id);
                    guard_indices.push((index, *snapshot_id));
                    v8_compatibility_guarded = true;
                }
                ManifestRecord::MultiLaneCompatibilityGuard { snapshot_id } => {
                    ensure!(
                        *snapshot_id > 0,
                        "manifest multi-lane guard generation must be nonzero"
                    );
                    ensure!(
                        *snapshot_id > previous_guard_generation,
                        "manifest compatibility guard generations must increase"
                    );
                    previous_guard_generation = *snapshot_id;
                    v8_compatibility_generation = v8_compatibility_generation.max(*snapshot_id);
                    guard_indices.push((index, *snapshot_id));
                    multi_lane_compatibility_guarded = true;
                    v8_compatibility_guarded = true;
                }
                ManifestRecord::V8Snapshot { .. } => {
                    anyhow::bail!("v8 compatibility snapshots are only valid in ENGINE_MANIFEST");
                }
                ManifestRecord::MultiLaneSnapshot { .. } => {
                    anyhow::bail!(
                        "multi-lane compatibility snapshots are only valid in ENGINE_MANIFEST"
                    );
                }
                _ => {}
            }
        }

        if let Some(snapshot_id) = v8_compatibility_snapshot_generation {
            // The wrapped image is complete. During its installation, the
            // previous manifest prefix can remain on disk beside it. The
            // guard generation embedded in the snapshot marks exactly how far
            // into that log recovery may discard records.
            let matching_guards = guard_indices
                .iter()
                .filter(|(_, guard_id)| *guard_id == snapshot_id)
                .map(|(index, _)| *index)
                .collect::<Vec<_>>();
            ensure!(
                matching_guards.len() <= 1,
                "manifest contains duplicate guards for the v8 snapshot generation"
            );
            let suffix_start = if let Some(&guard_index) = matching_guards.first() {
                guard_index + 1
            } else {
                ensure!(
                    records.len() == 1,
                    "manifest is missing the guard matching its v8 snapshot"
                );
                records.len()
            };
            ensure!(
                matches!(records.first(), Some(ManifestRecord::Snapshot { .. })),
                "v8 compatibility snapshot must be the first recovered record"
            );
            let snapshot_record = records.remove(0);
            let suffix = records
                .drain(suffix_start.saturating_sub(1)..)
                .collect::<Vec<_>>();
            records.clear();
            records.push(snapshot_record);

            let mut normalized = Vec::new();
            let head_guard = if multi_lane_compatibility_guarded {
                ManifestRecord::MultiLaneCompatibilityGuard { snapshot_id }
            } else {
                ManifestRecord::V8CompatibilityGuard {
                    format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
                    snapshot_id,
                }
            };
            serde_json::to_writer(&mut normalized, &head_guard)?;
            for record in &suffix {
                serde_json::to_writer(&mut normalized, record)?;
            }
            bytes = normalized;
            records.extend(suffix.into_iter().filter(|record| {
                !matches!(
                    record,
                    ManifestRecord::V8CompatibilityGuard { .. }
                        | ManifestRecord::MultiLaneCompatibilityGuard { .. }
                )
            }));
            v8_compatibility_guarded = true;
        } else {
            records.retain(|record| {
                !matches!(
                    record,
                    ManifestRecord::V8CompatibilityGuard { .. }
                        | ManifestRecord::MultiLaneCompatibilityGuard { .. }
                )
            });
        }
        ensure!(
            multi_lane_compatibility_guarded
                || !records
                    .iter()
                    .any(ManifestRecord::requires_multi_lane_guard),
            "multi-lane PITR state requires a MultiLaneCompatibilityGuard"
        );
        if let Some((source_path, snapshot_bytes)) = &snapshot {
            // Stabilize a pending snapshot under its pending name before making
            // MANIFEST's empty state durable. Its final rename must wait until
            // the accepted MANIFEST bytes are installed, or a failed truncate
            // could restore old suffix records alongside the new snapshot.
            drop(Self::rewrite_recovered_file(source_path, snapshot_bytes)?);
        }
        // A prior process may have observed an fsync error after appending a
        // complete record. Failed writeback can leave clean, readable cache
        // pages, and a new descriptor need not report the old error. Rewrite
        // every accepted byte on a fresh inode before exposing replayed state.
        let f = Self::rewrite_recovered_file(path, &bytes)?;
        if let Some((source_path, _)) = snapshot
            && source_path == Self::snapshot_tmp_path(path)
        {
            let snapshot_path = Self::snapshot_path(path);
            fs::rename(source_path, &snapshot_path)
                .context("failed to rename ENGINE_MANIFEST.tmp to ENGINE_MANIFEST")?;
            Self::sync_parent_directory(&snapshot_path)?;
        }

        let manifest = Self {
            file: Arc::new(Mutex::new(f)),
            path: path.to_path_buf(),
            durability_uncertain: AtomicBool::new(false),
            v8_compatibility_guarded: AtomicBool::new(v8_compatibility_guarded),
            v8_compatibility_snapshot: AtomicBool::new(v8_compatibility_snapshot),
            multi_lane_compatibility_guarded: AtomicBool::new(multi_lane_compatibility_guarded),
            multi_lane_compatibility_snapshot: AtomicBool::new(multi_lane_compatibility_snapshot),
            v8_compatibility_generation: AtomicU64::new(v8_compatibility_generation),
            v8_compatibility_snapshot_lock: Mutex::new(()),
        };

        Ok((manifest, records))
    }

    /// Take a snapshot of the current state and replace the manifest file.
    ///
    /// Crash-safe ordering:
    /// 1. Write snapshot to temp file + fsync
    /// 2. Truncate MANIFEST to empty + fsync
    /// 3. Atomic rename temp → ENGINE_MANIFEST + fsync dir
    ///
    /// By truncating the manifest BEFORE renaming the snapshot, we guarantee
    /// that at most one of {old MANIFEST, ENGINE_MANIFEST} is visible on
    /// recovery. This avoids the ambiguous "both exist" window where replaying
    /// old manifest records on top of a snapshot would create duplicates.
    ///
    /// Crash windows:
    /// - Before step 2: old MANIFEST intact, no snapshot → full replay
    /// - After step 2, before step 3 durable: MANIFEST empty, no snapshot. Old data is lost. To
    ///   prevent this, step 2+3 are performed while holding the manifest lock, so no new records
    ///   can be written between truncate and rename. If the process crashes between them, the old
    ///   MANIFEST data is lost but the snapshot tmp file exists on disk. Recovery creates a fresh
    ///   MANIFEST from the snapshot.
    /// - After step 3 durable: snapshot + empty manifest → clean recovery
    pub fn snapshot(&self, record: ManifestRecord) -> Result<()> {
        self.ensure_durability_certain()?;
        let snapshot_is_multi_lane = record.requires_multi_lane_guard();
        if self
            .multi_lane_compatibility_guarded
            .load(Ordering::Acquire)
            || snapshot_is_multi_lane
        {
            return self.snapshot_with_compatibility_guard(record, true);
        }
        if self.v8_compatibility_guarded.load(Ordering::Acquire) {
            return self.snapshot_with_compatibility_guard(record, false);
        }
        let snapshot_path = Self::snapshot_path(&self.path);
        let tmp_path = snapshot_path.with_extension("tmp");

        // Step 1: Write snapshot to temp file and fsync
        let buf = serde_json::to_vec(&record)?;
        {
            let mut tmp_file =
                File::create(&tmp_path).context("failed to create ENGINE_MANIFEST.tmp")?;
            tmp_file.write_all(&buf)?;
            tmp_file
                .sync_all()
                .context("failed to sync ENGINE_MANIFEST.tmp")?;
        }

        #[cfg(feature = "chaos-testing")]
        {
            crate::chaos::failpoint::fail_point!("manifest.after_snapshot_tmp_sync");
        }

        // Step 2+3: Truncate MANIFEST then rename snapshot, all under the
        // manifest lock to prevent new records from being written between them.
        let dir = self.path.parent().unwrap_or(Path::new("."));

        {
            let mut file = self.file.lock();
            self.ensure_durability_certain()?;
            if let Err(error) = file.set_len(0) {
                self.mark_durability_uncertain();
                return Err(error).context("failed to truncate manifest for snapshot");
            }
            if let Err(error) = file.seek(SeekFrom::Start(0)) {
                self.mark_durability_uncertain();
                return Err(error).context("failed to reposition truncated manifest");
            }
            self.sync_locked_file(&file)
                .context("failed to sync truncated manifest")?;

            #[cfg(feature = "chaos-testing")]
            {
                crate::chaos::failpoint::fail_point!("manifest.after_truncate_before_rename");
            }

            // Step 3: Atomic rename over ENGINE_MANIFEST
            if let Err(error) = fs::rename(&tmp_path, &snapshot_path) {
                self.mark_durability_uncertain();
                return Err(error).context("failed to rename ENGINE_MANIFEST");
            }

            #[cfg(test)]
            if std::env::var_os("PITR_PROCESS_KILL_AFTER_MANIFEST_SNAPSHOT_RENAME").is_some() {
                // SAFETY: this is an isolated child-process crash test at the
                // manifest snapshot rename boundary.
                unsafe { libc::_exit(137) }
            }

            #[cfg(feature = "chaos-testing")]
            {
                crate::chaos::failpoint::fail_point!("manifest.after_rename_before_dir_sync");
            }

            // Fsync parent directory to ensure rename is durable
            let dir_sync = File::open(dir)
                .context("failed to open parent dir for sync")
                .and_then(|dir| {
                    dir.sync_all()
                        .context("failed to sync dir after ENGINE_MANIFEST rename")
                });
            if let Err(error) = dir_sync {
                self.mark_durability_uncertain();
                return Err(error);
            }
        }

        Ok(())
    }

    /// Durably reject older readers before a v8 WAL can be created.
    ///
    /// The guard appears as an unknown top-level manifest record and as an
    /// unknown wrapper around the canonical snapshot. Each snapshot carries the
    /// generation of the matching log guard so recovery can find its exact cut.
    pub(crate) fn publish_v8_compatibility_guard(&self, snapshot: ManifestRecord) -> Result<()> {
        ensure!(
            matches!(snapshot, ManifestRecord::Snapshot { .. }),
            "v8 compatibility guard requires a complete Snapshot record"
        );
        self.ensure_durability_certain()?;

        self.snapshot_with_compatibility_guard(snapshot, false)?;
        ensure!(
            self.v8_compatibility_guard_ready(),
            "v8 compatibility guard publication did not reach a durable state"
        );

        Ok(())
    }

    /// Durably reject pre-RFC-041 readers (including single-lane v8 readers)
    /// before multi-lane WAL state can be written.
    #[allow(dead_code)]
    pub(crate) fn publish_multi_lane_compatibility_guard(
        &self,
        snapshot: ManifestRecord,
    ) -> Result<()> {
        ensure!(
            matches!(snapshot, ManifestRecord::Snapshot { .. }),
            "multi-lane compatibility guard requires a complete Snapshot record"
        );
        self.ensure_durability_certain()?;

        self.snapshot_with_compatibility_guard(snapshot, true)?;
        ensure!(
            self.multi_lane_compatibility_guard_ready(),
            "multi-lane compatibility guard publication did not reach a durable state"
        );

        Ok(())
    }

    pub(crate) fn v8_compatibility_guard_ready(&self) -> bool {
        self.v8_compatibility_guarded.load(Ordering::Acquire)
            && self.v8_compatibility_snapshot.load(Ordering::Acquire)
            && !self.durability_uncertain.load(Ordering::Acquire)
    }

    #[allow(dead_code)]
    pub(crate) fn multi_lane_compatibility_guard_ready(&self) -> bool {
        self.multi_lane_compatibility_guarded
            .load(Ordering::Acquire)
            && self
                .multi_lane_compatibility_snapshot
                .load(Ordering::Acquire)
            && !self.durability_uncertain.load(Ordering::Acquire)
    }

    fn snapshot_with_compatibility_guard(
        &self,
        record: ManifestRecord,
        multi_lane: bool,
    ) -> Result<()> {
        ensure!(
            matches!(record, ManifestRecord::Snapshot { .. }),
            "compatibility snapshot requires a complete Snapshot record"
        );
        let _snapshot_guard = self.v8_compatibility_snapshot_lock.lock();
        self.ensure_durability_certain()?;
        let effective_multi_lane = multi_lane
            || record.requires_multi_lane_guard()
            || self
                .multi_lane_compatibility_guarded
                .load(Ordering::Acquire);
        let generation = self
            .v8_compatibility_generation
            .load(Ordering::Acquire)
            .checked_add(1)
            .context("v8 compatibility snapshot generation overflow")?;
        let guard_record = if effective_multi_lane {
            ManifestRecord::MultiLaneCompatibilityGuard {
                snapshot_id: generation,
            }
        } else {
            ManifestRecord::V8CompatibilityGuard {
                format_version: crate::wal::format::WAL_FORMAT_VERSION_V8,
                snapshot_id: generation,
            }
        };
        let wrapped_record = if effective_multi_lane {
            ManifestRecord::MultiLaneSnapshot {
                snapshot_id: generation,
                snapshot: Box::new(record),
            }
        } else {
            ManifestRecord::V8Snapshot {
                snapshot_id: generation,
                snapshot: Box::new(record),
            }
        };
        let snapshot_path = Self::snapshot_path(&self.path);
        let snapshot_tmp_path = Self::snapshot_tmp_path(&self.path);
        let snapshot_bytes = serde_json::to_vec(&wrapped_record)?;
        let mut manifest_file = self.file.lock();
        self.ensure_durability_certain()?;

        // Publish the rejection marker before creating ENGINE_MANIFEST.tmp.
        // Recovery may consider a temporary snapshot authoritative when
        // MANIFEST is empty, so placing the temp file first could let a stale
        // pending image survive an old binary's subsequent MANIFEST rewrite.
        // If a crash leaves the previous snapshot installed, recovery uses the
        // matching older marker and replays records after it, including this
        // new generation marker.
        let guard_log_bytes = serde_json::to_vec(&guard_record)?;
        if let Err(error) = manifest_file.write_all(&guard_log_bytes) {
            self.mark_durability_uncertain();
            return Err(error).context("failed to append v8 compatibility guard");
        }
        self.sync_locked_file(&manifest_file)
            .context("failed to sync v8 compatibility guard")?;
        self.v8_compatibility_guarded.store(true, Ordering::Release);
        if effective_multi_lane {
            self.multi_lane_compatibility_guarded
                .store(true, Ordering::Release);
        }
        self.v8_compatibility_generation
            .store(generation, Ordering::Release);

        #[cfg(test)]
        if std::env::var_os("PITR_PROCESS_KILL_AFTER_V8_GUARD_APPEND").is_some() {
            // SAFETY: this is an isolated child-process crash boundary after
            // the unknown log marker is durable and before snapshot temp creation.
            unsafe { libc::_exit(137) }
        }

        {
            let mut tmp_file = File::create(&snapshot_tmp_path)
                .context("failed to create guarded ENGINE_MANIFEST.tmp")?;
            tmp_file.write_all(&snapshot_bytes)?;
            Self::sync_file(&tmp_file, &snapshot_path)
                .context("failed to sync guarded ENGINE_MANIFEST.tmp")?;
        }

        #[cfg(feature = "chaos-testing")]
        crate::chaos::failpoint::fail_point!("manifest.after_snapshot_tmp_sync");

        #[cfg(test)]
        if std::env::var_os("PITR_PROCESS_KILL_AFTER_V8_GUARD_TMP_SYNC").is_some() {
            // SAFETY: this is an isolated child-process crash boundary after
            // the guard snapshot temp is synced but before it is installed.
            unsafe { libc::_exit(137) }
        }

        // Older readers reject the durable log marker until the wrapped
        // snapshot is durable. Once it is installed, it also protects recovery
        // paths that create a missing MANIFEST before parsing it.
        if let Err(error) = fs::rename(&snapshot_tmp_path, &snapshot_path) {
            self.mark_durability_uncertain();
            return Err(error).context("failed to install guarded ENGINE_MANIFEST");
        }
        if let Err(error) = Self::sync_parent_directory(&snapshot_path) {
            self.mark_durability_uncertain();
            return Err(error);
        }
        self.v8_compatibility_snapshot
            .store(true, Ordering::Release);
        if effective_multi_lane {
            self.multi_lane_compatibility_snapshot
                .store(true, Ordering::Release);
        }

        #[cfg(test)]
        if std::env::var_os("PITR_PROCESS_KILL_AFTER_V8_GUARD_SNAPSHOT_RENAME").is_some() {
            // SAFETY: this is an isolated child-process crash boundary after
            // the rejecting snapshot wrapper is durable and before log rewrite.
            unsafe { libc::_exit(137) }
        }

        let manifest_tmp_path = Self::v8_guard_manifest_tmp_path(&self.path);
        match fs::remove_file(&manifest_tmp_path) {
            std::result::Result::Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                self.mark_durability_uncertain();
                return Err(error).context("failed to remove stale v8 guard manifest temporary");
            }
        }
        let mut guard_file = match File::create_new(&manifest_tmp_path) {
            std::result::Result::Ok(file) => file,
            Err(error) => {
                self.mark_durability_uncertain();
                return Err(error).context("failed to create v8 guard manifest temporary");
            }
        };
        if let Err(error) = (|| {
            guard_file.set_permissions(fs::metadata(&self.path)?.permissions())?;
            guard_file.write_all(&guard_log_bytes)?;
            Self::sync_file(&guard_file, &self.path)
                .context("failed to sync v8 guard manifest temporary")?;

            Ok(())
        })() {
            self.mark_durability_uncertain();
            let _ = fs::remove_file(&manifest_tmp_path);
            return Err(error);
        }
        drop(guard_file);

        if let Err(error) = fs::rename(&manifest_tmp_path, &self.path) {
            self.mark_durability_uncertain();
            let _ = fs::remove_file(&manifest_tmp_path);
            return Err(error).context("failed to install v8 guard manifest");
        }
        if let Err(error) = Self::sync_parent_directory(&self.path) {
            self.mark_durability_uncertain();
            return Err(error);
        }
        let replacement = match File::options().read(true).append(true).open(&self.path) {
            std::result::Result::Ok(file) => file,
            Err(error) => {
                self.mark_durability_uncertain();
                return Err(error).context("failed to reopen installed v8 guard manifest");
            }
        };
        *manifest_file = replacement;

        #[cfg(test)]
        if std::env::var_os("PITR_PROCESS_KILL_AFTER_V8_GUARD_MANIFEST_RENAME").is_some() {
            // SAFETY: this is an isolated child-process crash boundary after
            // the compact rejecting MANIFEST has been installed and synced.
            unsafe { libc::_exit(137) }
        }

        Ok(())
    }

    /// Return the current size of the manifest file in bytes.
    pub fn file_size(&self) -> Result<u64> {
        let file = self.file.lock();
        let metadata = file.metadata()?;

        Ok(metadata.len())
    }

    /// The path for the ENGINE_MANIFEST file (sibling of MANIFEST).
    fn snapshot_path(manifest_path: &Path) -> PathBuf {
        manifest_path
            .parent()
            .unwrap_or(Path::new("."))
            .join("ENGINE_MANIFEST")
    }

    fn v8_guard_manifest_tmp_path(manifest_path: &Path) -> PathBuf {
        manifest_path.with_extension("v8-guard.tmp")
    }

    fn snapshot_tmp_path(manifest_path: &Path) -> PathBuf {
        Self::snapshot_path(manifest_path).with_extension("tmp")
    }

    fn read_recovery_snapshot(path: &Path) -> Result<Option<(PathBuf, Vec<u8>)>> {
        let snapshot_path = Self::snapshot_path(path);
        let tmp_path = Self::snapshot_tmp_path(path);
        let manifest_empty_or_missing = match fs::metadata(path) {
            std::result::Result::Ok(meta) => meta.len() == 0,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => true,
            Err(err) => return Err(err).context("failed to stat MANIFEST"),
        };

        // Only recover the tmp snapshot after MANIFEST was truncated or is
        // missing. If MANIFEST still has data, the tmp file may have been
        // written before truncation and replaying both would duplicate or
        // stale snapshot history.
        let recover_tmp = tmp_path.exists() && manifest_empty_or_missing;
        let source_path = if recover_tmp {
            &tmp_path
        } else if snapshot_path.exists() {
            &snapshot_path
        } else {
            return Ok(None);
        };
        let buf = fs::read(source_path).context("failed to read manifest snapshot")?;

        Ok(Some((source_path.clone(), buf)))
    }

    /// Install the exact accepted bytes without overwriting the source inode.
    /// Recovery runs under exclusive database ownership. Leftover scratch is
    /// never authoritative and can be recreated after an interrupted attempt.
    fn rewrite_recovered_file(path: &Path, bytes: &[u8]) -> Result<File> {
        let tmp_path = path.with_extension("recover");
        match fs::remove_file(&tmp_path) {
            std::result::Result::Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error).context("failed to remove recovery scratch"),
        }
        let result = (|| {
            let mut file = File::options()
                .read(true)
                .append(true)
                .create_new(true)
                .open(&tmp_path)
                .context("failed to create recovered manifest image")?;
            file.set_permissions(fs::metadata(path)?.permissions())?;
            file.write_all(bytes)
                .context("failed to write recovered manifest image")?;
            Self::sync_file(&file, path).context("failed to sync recovered manifest image")?;
            #[cfg(all(test, target_os = "linux"))]
            if std::env::var_os("PITR_PROCESS_KILL_AFTER_MANIFEST_RECOVERY_SYNC").as_deref()
                == Some(path.as_os_str())
            {
                // SAFETY: this is an isolated child-process crash test after
                // the replacement image is synced, before the canonical rename.
                unsafe { libc::_exit(137) }
            }
            fs::rename(&tmp_path, path).context("failed to install recovered manifest image")?;
            #[cfg(all(test, target_os = "linux"))]
            if std::env::var_os("PITR_PROCESS_KILL_AFTER_MANIFEST_RECOVERY_RENAME").as_deref()
                == Some(path.as_os_str())
            {
                // SAFETY: this is an isolated child-process crash test after
                // replacement, before its directory entry is synced.
                unsafe { libc::_exit(137) }
            }
            Self::sync_parent_directory(path)?;

            Ok(file)
        })();
        if result.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }

        result
    }

    fn sync_parent_directory(path: &Path) -> Result<()> {
        let directory = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));

        File::open(directory)
            .context("failed to open recovered manifest directory")?
            .sync_all()
            .context("failed to sync recovered manifest directory")
    }

    fn open_recovery_manifest(path: &Path) -> Result<File> {
        // The manifest may be empty after snapshot truncation, or missing if the
        // snapshot rename completed after the old manifest was deleted.
        if path.exists() {
            return File::options()
                .read(true)
                .append(true)
                .open(path)
                .context("failed to open recover manifest");
        }

        File::options()
            .create_new(true)
            .read(true)
            .append(true)
            .open(path)
            .context("failed to create new manifest after snapshot")
    }

    fn recover_manifest_records(
        file: &mut File,
        records: &mut Vec<ManifestRecord>,
    ) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)?;

        if buf.is_empty() {
            return Ok(buf);
        }

        let mut manifest_records =
            serde_json::Deserializer::from_slice(&buf).into_iter::<ManifestRecord>();

        loop {
            match manifest_records.next() {
                Some(std::result::Result::Ok(record)) => records.push(record),
                Some(Err(error)) => {
                    let valid_len = manifest_records.byte_offset();
                    let tail = &buf[valid_len..];
                    let generic_json_eof = !error.is_eof()
                        && matches!(
                            serde_json::from_slice::<serde_json::Value>(tail),
                            Err(val_err) if val_err.is_eof()
                        );
                    if !error.is_eof() && !generic_json_eof {
                        return Err(error).context("failed to deserialize manifest record");
                    }
                    ensure!(
                        valid_len > 0 || !records.is_empty(),
                        "manifest ends in an incomplete record without a complete recovery prefix"
                    );
                    let strict_match =
                        Self::is_recoverable_multi_lane_segment_sealed_tail(records, tail)
                            || Self::is_recoverable_v9_generation_installed_tail(records, tail)
                            || Self::is_recoverable_v9_lifecycle_tail(records, tail)
                            || Self::is_recoverable_multi_lane_reclaimed_tail(records, tail);
                    let legacy_match = error.is_eof()
                        && (Self::is_recoverable_segment_sealed_tail(records, tail)
                            || Self::is_recoverable_multi_lane_enable_tail(records, tail));
                    ensure!(
                        strict_match || legacy_match,
                        "manifest ends in an incomplete record outside an authorized SegmentSealed, multi-lane enable, multi-lane seal, V9 lifecycle, V9 generation install, or multi-lane reclamation transition"
                    );
                    // SegmentSealed is reconstructible from its preceding
                    // durable sealing intent and the frozen source/seal files.
                    // Other incomplete records may be acknowledged state, so
                    // they remain corruption instead of being silently
                    // discarded.
                    buf.truncate(valid_len);
                    break;
                }
                None => break,
            }
        }

        Ok(buf)
    }

    fn is_recoverable_segment_sealed_tail(records: &[ManifestRecord], tail: &[u8]) -> bool {
        const SEGMENT_SEALED_PREFIX: &[u8] = b"{\"Pitr\":{\"SegmentSealed\":{\"segment_id\":";

        let Some(segment_id_bytes) = tail.strip_prefix(SEGMENT_SEALED_PREFIX) else {
            return false;
        };
        let Some(separator) = segment_id_bytes.iter().position(|byte| *byte == b',') else {
            return false;
        };
        let id_bytes = &segment_id_bytes[..separator];
        if id_bytes.is_empty() || !id_bytes.iter().all(|byte| byte.is_ascii_digit()) {
            return false;
        }
        let Some(segment_id_text) = std::str::from_utf8(id_bytes).ok() else {
            return false;
        };
        let Some(segment_id) = segment_id_text.parse::<u64>().ok() else {
            return false;
        };

        for record in records.iter().rev() {
            match record {
                // Older segments may make archive/reclamation progress while
                // this Active segment still has an unfinished sealing intent.
                // These transitions do not alter the intent for this segment.
                ManifestRecord::Pitr(
                    PitrManifestRecord::SegmentArchived {
                        segment_id: other_segment_id,
                    }
                    | PitrManifestRecord::ArchivePublicationUnknown {
                        segment_id: other_segment_id,
                    }
                    | PitrManifestRecord::ArchivePublicationResolved {
                        segment_id: other_segment_id,
                        ..
                    }
                    | PitrManifestRecord::SegmentReclaimable {
                        segment_id: other_segment_id,
                    }
                    | PitrManifestRecord::SegmentReclaimed {
                        segment_id: other_segment_id,
                    }
                    | PitrManifestRecord::SegmentAbandoned {
                        segment_id: other_segment_id,
                    },
                ) if *other_segment_id != segment_id => {}
                // Advancing the recorded-time watermark preserves every
                // pending segment obligation. Invalid timestamps stay fatal.
                ManifestRecord::Pitr(PitrManifestRecord::RecordedAtAdvanced { recorded_at })
                    if recorded_at.nanos < 1_000_000_000 => {}
                ManifestRecord::Pitr(PitrManifestRecord::SealStarted {
                    segment_id: started_segment_id,
                    ..
                }) => return *started_segment_id == segment_id,
                ManifestRecord::Pitr(PitrManifestRecord::MigrationStarted {
                    segment_id: started_segment_id,
                    successor_segment_id,
                    logical_length,
                    successor_active_boundary,
                }) => {
                    return *started_segment_id == segment_id
                        && *logical_length >= 4096
                        && (*logical_length).is_multiple_of(4096)
                        && successor_active_boundary.validate().is_ok()
                        && successor_active_boundary.segment_id == *successor_segment_id
                        && successor_active_boundary.ticket_end == 0
                        && successor_active_boundary.durable_end == 4096
                        && successor_active_boundary.last_commit_ts == 0;
                }
                ManifestRecord::Pitr(PitrManifestRecord::Snapshot(state)) => {
                    return state.active_segment_id == Some(segment_id)
                        && state
                            .obligations
                            .get(&segment_id)
                            .is_some_and(|obligation| {
                                obligation.state == crate::pitr::manifest::ObligationState::Sealing
                            });
                }
                ManifestRecord::Pitr(_) => return false,
                ManifestRecord::Snapshot {
                    pitr_state: Some(state),
                    ..
                } => {
                    return state.active_segment_id == Some(segment_id)
                        && state
                            .obligations
                            .get(&segment_id)
                            .is_some_and(|obligation| {
                                obligation.state == crate::pitr::manifest::ObligationState::Sealing
                            });
                }
                ManifestRecord::Snapshot {
                    pitr_state: None, ..
                } => return false,
                _ => {}
            }
        }

        false
    }

    fn is_recoverable_multi_lane_enable_tail(records: &[ManifestRecord], tail: &[u8]) -> bool {
        const NEW_PITR_MEMTABLE_PREFIX: &[u8] = b"{\"NewPitrMemtable\":{\"id\":";
        const ENABLE_COMPLETE_MULTI_LANE_PREFIX: &[u8] =
            b"{\"Pitr\":{\"EnableCompleteMultiLane\":{\"lane_boundaries\":{";

        fn is_prefix_compatible(tail: &[u8], expected: &[u8]) -> bool {
            !tail.is_empty() && (tail.starts_with(expected) || expected.starts_with(tail))
        }

        let tail = tail.trim_ascii_start();
        if !is_prefix_compatible(tail, NEW_PITR_MEMTABLE_PREFIX)
            && !is_prefix_compatible(tail, ENABLE_COMPLETE_MULTI_LANE_PREFIX)
        {
            return false;
        }

        let mut newer_memtable_id: Option<usize> = None;
        for record in records.iter().rev() {
            match record {
                ManifestRecord::NewPitrMemtable { id, .. } | ManifestRecord::NewMemtable(id) => {
                    if newer_memtable_id.is_some_and(|newer| *id >= newer) {
                        return false;
                    }
                    newer_memtable_id = Some(*id);
                }
                ManifestRecord::MultiLaneCompatibilityGuard { .. }
                | ManifestRecord::V8CompatibilityGuard { .. } => {}
                ManifestRecord::Pitr(PitrManifestRecord::EnableIntentMultiLane {
                    wal_lane_count,
                    ..
                }) => return *wal_lane_count > 1,
                ManifestRecord::Pitr(PitrManifestRecord::Snapshot(state)) => {
                    return state.mode == crate::pitr::manifest::PitrMode::Enabling
                        && state.wal_lane_count > 1;
                }
                ManifestRecord::Snapshot {
                    pitr_state: Some(state),
                    ..
                } => {
                    return state.mode == crate::pitr::manifest::PitrMode::Enabling
                        && state.wal_lane_count > 1;
                }
                _ => return false,
            }
        }

        false
    }

    fn replay_pitr_state_and_memtables_for_tail(
        records: &[ManifestRecord],
    ) -> Option<(
        crate::pitr::manifest::PitrState,
        std::collections::BTreeMap<usize, u64>,
    )> {
        use std::collections::BTreeMap;

        use crate::pitr::manifest::{PitrState, replay_pitr_records_for_engine_recovery};

        let start_idx = records
            .iter()
            .rposition(|record| {
                matches!(
                    record,
                    ManifestRecord::Snapshot { .. }
                        | ManifestRecord::V8Snapshot { .. }
                        | ManifestRecord::MultiLaneSnapshot { .. }
                )
            })
            .unwrap_or(0);
        let mut pitr_state = PitrState::default();
        let mut pitr_memtable_segments: BTreeMap<usize, u64> = BTreeMap::new();
        for record in &records[start_idx..] {
            let mut current = record;
            while let ManifestRecord::V8Snapshot { snapshot, .. }
            | ManifestRecord::MultiLaneSnapshot { snapshot, .. } = current
            {
                current = snapshot.as_ref();
            }
            match current {
                ManifestRecord::Snapshot {
                    pitr_state: snap_pitr,
                    pitr_memtable_segments: snap_segs,
                    ..
                } => {
                    pitr_memtable_segments.clear();
                    for &(id, seg_id) in snap_segs {
                        pitr_memtable_segments.insert(id, seg_id);
                    }
                    if let Some(state) = snap_pitr {
                        pitr_state = state.clone();
                        pitr_state.normalize_legacy_lane_boundaries();
                    }
                }
                ManifestRecord::NewPitrMemtable { id, segment_id } => {
                    pitr_memtable_segments.insert(*id, *segment_id);
                }
                ManifestRecord::Flush(id)
                | ManifestRecord::FlushV2(id, _)
                | ManifestRecord::FlushV3(id, _, _) => {
                    pitr_memtable_segments.remove(id);
                }
                ManifestRecord::Pitr(pitr_record) => {
                    let is_snapshot = matches!(pitr_record, PitrManifestRecord::Snapshot(_));
                    let replay_iter = if is_snapshot {
                        vec![pitr_record.clone()]
                    } else {
                        vec![
                            PitrManifestRecord::Snapshot(Box::new(pitr_state.clone())),
                            pitr_record.clone(),
                        ]
                    };
                    let std::result::Result::Ok(next_state) =
                        replay_pitr_records_for_engine_recovery(replay_iter)
                    else {
                        return None;
                    };
                    pitr_state = next_state;
                }
                _ => {}
            }
        }

        Some((pitr_state, pitr_memtable_segments))
    }

    fn is_recoverable_multi_lane_segment_sealed_tail(
        records: &[ManifestRecord],
        tail: &[u8],
    ) -> bool {
        use crate::pitr::manifest::{
            MultiLaneSegmentSealedEntry, ObligationState, PersistedChainAnchor, PitrMode,
            PitrWalFormat,
        };
        use crate::wal::v8::codec::{
            WAL_V8_HEADER_FLAG_MULTI_LANE, WAL_V8_HEADER_KNOWN_FLAGS, WalV8Header,
        };

        #[derive(Clone, Copy, Eq, PartialEq)]
        enum PrefixStep {
            Matched,
            Truncated,
            Mismatch,
        }

        fn match_literal(rest: &mut &[u8], expected: &[u8]) -> PrefixStep {
            if rest.is_empty() {
                return PrefixStep::Truncated;
            }
            if let Some(next) = rest.strip_prefix(expected) {
                *rest = next;
                PrefixStep::Matched
            } else if expected.starts_with(rest) {
                *rest = &[];
                PrefixStep::Truncated
            } else {
                PrefixStep::Mismatch
            }
        }

        fn match_u64_decimal(rest: &mut &[u8], allow_negative: bool) -> (PrefixStep, Option<i128>) {
            let bytes = *rest;
            if bytes.is_empty() {
                return (PrefixStep::Truncated, None);
            }
            let mut idx = 0_usize;
            if allow_negative && bytes[idx] == b'-' {
                idx += 1;
                if idx == bytes.len() {
                    *rest = &[];
                    return (PrefixStep::Truncated, None);
                }
            }
            let digit_start = idx;
            while idx < bytes.len() && bytes[idx].is_ascii_digit() {
                idx += 1;
            }
            if idx == digit_start {
                return (PrefixStep::Mismatch, None);
            }
            let digits = &bytes[digit_start..idx];
            if digits.len() > 1 && digits[0] == b'0' {
                return (PrefixStep::Mismatch, None);
            }
            if allow_negative && bytes[0] == b'-' && digits == b"0" {
                return (PrefixStep::Mismatch, None);
            }
            let std::result::Result::Ok(text) = std::str::from_utf8(&bytes[..idx]) else {
                return (PrefixStep::Mismatch, None);
            };
            let std::result::Result::Ok(value) = text.parse::<i128>() else {
                return (PrefixStep::Mismatch, None);
            };
            *rest = &bytes[idx..];
            if rest.is_empty() {
                (PrefixStep::Truncated, Some(value))
            } else {
                (PrefixStep::Matched, Some(value))
            }
        }

        fn match_u8_array(rest: &mut &[u8], count: usize) -> PrefixStep {
            match match_literal(rest, b"[") {
                PrefixStep::Matched => {}
                other => return other,
            }
            for i in 0..count {
                if i > 0 {
                    match match_literal(rest, b",") {
                        PrefixStep::Matched => {}
                        other => return other,
                    }
                }
                let (step, val) = match_u64_decimal(rest, false);
                if val.is_none_or(|v| !(0..=255).contains(&v)) {
                    return if step == PrefixStep::Truncated && val.is_none() {
                        PrefixStep::Truncated
                    } else {
                        PrefixStep::Mismatch
                    };
                }
                if step == PrefixStep::Truncated {
                    return PrefixStep::Truncated;
                }
            }
            match_literal(rest, b"]")
        }

        macro_rules! step_or_return {
            ($expr:expr) => {
                match $expr {
                    PrefixStep::Matched => {}
                    PrefixStep::Truncated => return true,
                    PrefixStep::Mismatch => return false,
                }
            };
        }

        const DISCRIMINATOR: &[u8] = b"{\"Pitr\":{\"MultiLaneSegmentSealed\"";
        const LANES_PREFIX: &[u8] = b"{\"Pitr\":{\"MultiLaneSegmentSealed\":{\"lanes\":{";

        let tail = tail.trim_ascii_start();
        if !tail.starts_with(DISCRIMINATOR) {
            return false;
        }

        let Some((pitr_state, _)) = Self::replay_pitr_state_and_memtables_for_tail(records) else {
            return false;
        };
        let lane_count = pitr_state.wal_lane_count;
        if lane_count < 2
            || pitr_state.lane_boundaries.len() != usize::from(lane_count)
            || !matches!(
                pitr_state.mode,
                PitrMode::Enabled | PitrMode::ReconciliationRequired
            )
        {
            return false;
        }

        let mut sealing_lanes = Vec::with_capacity(usize::from(lane_count));
        let mut max_sealed_commit: Option<(u64, u64)> = None;
        let mut expected_successor_format: Option<PitrWalFormat> = None;
        for lane_id in 0..lane_count {
            let Some(boundary) = pitr_state.lane_boundaries.get(&lane_id) else {
                return false;
            };
            let Some(ob) = pitr_state.obligations.get(&boundary.segment_id) else {
                return false;
            };
            if ob.state != ObligationState::Sealing
                || ob.lane_id != lane_id
                || ob.wal_format != PitrWalFormat::V8
            {
                return false;
            }
            let Some(immutable) = ob.immutable_boundary else {
                return false;
            };
            if immutable.active.ticket_end != 0 {
                let ts = immutable.active.last_commit_ts;
                if max_sealed_commit.is_none_or(|(_, max_ts)| ts > max_ts) {
                    max_sealed_commit = Some((boundary.segment_id, ts));
                }
            }
            sealing_lanes.push((
                lane_id,
                boundary.segment_id,
                ob.successor_segment_id,
                immutable,
            ));
        }
        let Some(timeline_id) = pitr_state.timeline_id else {
            return false;
        };
        let Some(archive_epoch_id) = pitr_state.archive_epoch_id else {
            return false;
        };
        let std::result::Result::Ok(timeline_json) = serde_json::to_string(&timeline_id) else {
            return false;
        };
        let std::result::Result::Ok(epoch_json) = serde_json::to_string(&archive_epoch_id) else {
            return false;
        };

        let mut rest = tail;
        step_or_return!(match_literal(&mut rest, LANES_PREFIX));

        for &(lane_id, seg_id, succ_id, immutable) in &sealing_lanes {
            if lane_id > 0 {
                step_or_return!(match_literal(&mut rest, b","));
            }
            let lane_key = format!("\"{lane_id}\":");
            step_or_return!(match_literal(&mut rest, lane_key.as_bytes()));
            let entry_start = rest;

            let std::result::Result::Ok(wal_digest_json) =
                serde_json::to_string(&immutable.wal_digest)
            else {
                return false;
            };
            let entry_prefix = format!(
                "{{\"segment_id\":{seg_id},\"segment_anchor\":{{\"Segment\":{{\"segment_id\":{seg_id},\"wal_digest\":{wal_digest_json},\"seal_digest\":"
            );
            step_or_return!(match_literal(&mut rest, entry_prefix.as_bytes()));
            step_or_return!(match_u8_array(&mut rest, 32));

            let succ_prefix = format!(
                "}}}},\"successor_active_boundary\":{{\"timeline_id\":{timeline_json},\"archive_epoch_id\":{epoch_json},\"segment_id\":{succ_id},\"incarnation\":"
            );
            step_or_return!(match_literal(&mut rest, succ_prefix.as_bytes()));
            let incarnation_start = rest;
            step_or_return!(match_u8_array(&mut rest, 16));
            let incarnation_bytes = &incarnation_start[..incarnation_start.len() - rest.len()];
            let std::result::Result::Ok(incarnation) =
                serde_json::from_slice::<[u8; 16]>(incarnation_bytes)
            else {
                return false;
            };
            if incarnation == [0; 16] {
                return false;
            }

            step_or_return!(match_literal(&mut rest, b",\"wal_format\":\""));
            let fmt_start = rest;
            let succ_format = match match_literal(&mut rest, b"V8") {
                PrefixStep::Matched => PitrWalFormat::V8,
                PrefixStep::Truncated => return true,
                PrefixStep::Mismatch => {
                    rest = fmt_start;
                    match match_literal(&mut rest, b"V9") {
                        PrefixStep::Matched => PitrWalFormat::V9,
                        PrefixStep::Truncated => return true,
                        PrefixStep::Mismatch => return false,
                    }
                }
            };
            if let Some(expected_fmt) = expected_successor_format {
                if succ_format != expected_fmt {
                    return false;
                }
            } else {
                expected_successor_format = Some(succ_format);
            }
            let known_flags = match succ_format {
                PitrWalFormat::V8 => WAL_V8_HEADER_KNOWN_FLAGS,
                PitrWalFormat::V9 => crate::wal::v9::WAL_V9_HEADER_KNOWN_FLAGS,
                _ => return false,
            };
            step_or_return!(match_literal(&mut rest, b"\",\"wal_header_flags\":"));
            let flags_start = rest;
            let (flags_step, flags_val) = match_u64_decimal(&mut rest, false);
            match flags_step {
                PrefixStep::Truncated => {
                    let std::result::Result::Ok(prefix_str) = std::str::from_utf8(flags_start)
                    else {
                        return false;
                    };
                    return (0..=known_flags).any(|f| {
                        f & WAL_V8_HEADER_FLAG_MULTI_LANE != 0
                            && f & !known_flags == 0
                            && f.to_string().starts_with(prefix_str)
                    });
                }
                PrefixStep::Mismatch => return false,
                PrefixStep::Matched => {
                    let Some(v) = flags_val.and_then(|v| u16::try_from(v).ok()) else {
                        return false;
                    };
                    if v & WAL_V8_HEADER_FLAG_MULTI_LANE == 0 || v & !known_flags != 0 {
                        return false;
                    }
                }
            }
            if lane_id > 0 {
                let lane_id_field = format!(",\"lane_id\":{lane_id}");
                step_or_return!(match_literal(&mut rest, lane_id_field.as_bytes()));
            }
            let fixed_tail = format!(
                ",\"lane_count\":{lane_count},\"ticket_end\":0,\"durable_end\":4096,\"last_commit_ts\":0,\"prefix_digest\":"
            );
            step_or_return!(match_literal(&mut rest, fixed_tail.as_bytes()));
            step_or_return!(match_u8_array(&mut rest, 32));
            step_or_return!(match_literal(&mut rest, b"}}"));

            let entry_bytes = &entry_start[..entry_start.len() - rest.len()];
            let std::result::Result::Ok(entry) =
                serde_json::from_slice::<MultiLaneSegmentSealedEntry>(entry_bytes)
            else {
                return false;
            };
            if entry.successor_active_boundary.validate().is_err() {
                return false;
            }
            let PersistedChainAnchor::Segment {
                segment_id: anchor_seg,
                wal_digest,
                seal_digest,
            } = entry.segment_anchor
            else {
                return false;
            };
            if anchor_seg != seg_id || wal_digest != immutable.wal_digest {
                return false;
            }
            let succ = entry.successor_active_boundary;
            let prefix_matches = match succ_format {
                PitrWalFormat::V8 => {
                    let header = WalV8Header {
                        timeline_id: crate::pitr::TimelineId(succ.timeline_id),
                        archive_epoch_id: crate::pitr::ArchiveEpochId(succ.archive_epoch_id),
                        segment_id: crate::pitr::SegmentId(succ.segment_id),
                        predecessor: crate::pitr::ChainAnchor::Segment(
                            crate::pitr::SegmentAnchor {
                                segment_id: crate::pitr::SegmentId(anchor_seg),
                                wal_digest,
                                seal_digest,
                            },
                        ),
                        incarnation: succ.incarnation,
                        flags: succ.wal_header_flags,
                        lane_id: succ.lane_id,
                        lane_count: succ.lane_count,
                    };
                    header.initial_prefix_digest().ok() == Some(succ.prefix_digest)
                }
                PitrWalFormat::V9 => {
                    let header = crate::wal::v9::WalV9Header {
                        timeline_id: crate::pitr::TimelineId(succ.timeline_id),
                        archive_epoch_id: crate::pitr::ArchiveEpochId(succ.archive_epoch_id),
                        segment_id: crate::pitr::SegmentId(succ.segment_id),
                        predecessor: crate::pitr::ArchiveChainAnchor::LegacySegment(
                            crate::pitr::SegmentAnchor {
                                segment_id: crate::pitr::SegmentId(anchor_seg),
                                wal_digest,
                                seal_digest,
                            },
                        ),
                        incarnation: succ.incarnation,
                        flags: succ.wal_header_flags,
                        lane_id: succ.lane_id,
                        lane_count: succ.lane_count,
                    };
                    header.initial_prefix_digest().ok() == Some(succ.prefix_digest)
                }
                _ => false,
            };
            if !prefix_matches {
                return false;
            }
        }

        step_or_return!(match_literal(&mut rest, b"},\"last_recorded_at\":"));
        match max_sealed_commit {
            None => {
                step_or_return!(match_literal(
                    &mut rest,
                    b"null,\"last_commit_anchor\":null"
                ));
            }
            Some((max_seg_id, max_ts)) => {
                step_or_return!(match_literal(&mut rest, b"{\"secs\":"));
                let (secs_step, secs_val) = match_u64_decimal(&mut rest, true);
                let high_water_secs = match secs_step {
                    PrefixStep::Truncated => {
                        if let Some(v) = secs_val
                            && i64::try_from(v).is_err()
                        {
                            return false;
                        }
                        return true;
                    }
                    PrefixStep::Mismatch => return false,
                    PrefixStep::Matched => {
                        let Some(v) = secs_val.and_then(|v| i64::try_from(v).ok()) else {
                            return false;
                        };
                        v
                    }
                };
                step_or_return!(match_literal(&mut rest, b",\"nanos\":"));
                let (nanos_step, nanos_val) = match_u64_decimal(&mut rest, false);
                let high_water_nanos = match nanos_step {
                    PrefixStep::Truncated => {
                        if let Some(v) = nanos_val
                            && !(0..1_000_000_000).contains(&v)
                        {
                            return false;
                        }
                        return true;
                    }
                    PrefixStep::Mismatch => return false,
                    PrefixStep::Matched => {
                        let Some(v) = nanos_val.filter(|v| (0..1_000_000_000).contains(v)) else {
                            return false;
                        };
                        v
                    }
                };
                let anchor_prefix = format!(
                    "}},\"last_commit_anchor\":{{\"segment_id\":{max_seg_id},\"commit_ts\":{max_ts},\"recorded_at\":{{\"secs\":{high_water_secs},\"nanos\":{high_water_nanos}}},\"entry_digest\":"
                );
                step_or_return!(match_literal(&mut rest, anchor_prefix.as_bytes()));
                step_or_return!(match_u8_array(&mut rest, 32));
                step_or_return!(match_literal(&mut rest, b"}"));
            }
        }

        rest.len() < 3 && b"}}}".starts_with(rest)
    }

    fn is_recoverable_v9_lifecycle_tail(records: &[ManifestRecord], tail: &[u8]) -> bool {
        use std::collections::HashSet;

        use crate::pitr::manifest::{
            LogicalFrozenBoundary, ObligationState, PitrMode, PitrWalFormat,
        };
        use crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE;
        use crate::wal::v9::{WAL_V9_FRAME_LEN, WAL_V9_HEADER_KNOWN_FLAGS};

        #[derive(Clone, Copy, Eq, PartialEq)]
        enum PrefixStep {
            Matched,
            Truncated,
            Mismatch,
        }

        fn match_literal(rest: &mut &[u8], expected: &[u8]) -> PrefixStep {
            if rest.is_empty() {
                return PrefixStep::Truncated;
            }
            if let Some(next) = rest.strip_prefix(expected) {
                *rest = next;
                PrefixStep::Matched
            } else if expected.starts_with(rest) {
                *rest = &[];
                PrefixStep::Truncated
            } else {
                PrefixStep::Mismatch
            }
        }

        fn match_u64_decimal(rest: &mut &[u8]) -> (PrefixStep, Option<u64>) {
            let bytes = *rest;
            if bytes.is_empty() {
                return (PrefixStep::Truncated, None);
            }
            let mut idx = 0_usize;
            while idx < bytes.len() && bytes[idx].is_ascii_digit() {
                idx += 1;
            }
            if idx == 0 {
                return (PrefixStep::Mismatch, None);
            }
            let digits = &bytes[..idx];
            if digits.len() > 1 && digits[0] == b'0' {
                return (PrefixStep::Mismatch, None);
            }
            let std::result::Result::Ok(text) = std::str::from_utf8(digits) else {
                return (PrefixStep::Mismatch, None);
            };
            let std::result::Result::Ok(value) = text.parse::<u64>() else {
                return (PrefixStep::Mismatch, None);
            };
            *rest = &bytes[idx..];
            if rest.is_empty() {
                (PrefixStep::Truncated, Some(value))
            } else {
                (PrefixStep::Matched, Some(value))
            }
        }

        fn match_u8_array(rest: &mut &[u8], count: usize) -> PrefixStep {
            match match_literal(rest, b"[") {
                PrefixStep::Matched => {}
                other => return other,
            }
            for i in 0..count {
                if i > 0 {
                    match match_literal(rest, b",") {
                        PrefixStep::Matched => {}
                        other => return other,
                    }
                }
                let (step, val) = match_u64_decimal(rest);
                if val.is_none_or(|v| v > 255) {
                    return if step == PrefixStep::Truncated && val.is_none() {
                        PrefixStep::Truncated
                    } else {
                        PrefixStep::Mismatch
                    };
                }
                if step == PrefixStep::Truncated {
                    return PrefixStep::Truncated;
                }
            }
            match_literal(rest, b"]")
        }

        macro_rules! step_or_return {
            ($expr:expr) => {
                match $expr {
                    PrefixStep::Matched => {}
                    PrefixStep::Truncated => return true,
                    PrefixStep::Mismatch => return false,
                }
            };
        }

        const ARCHIVING_DISC: &[u8] = b"{\"Pitr\":{\"V9SegmentArchiving\"";
        const ARCHIVE_FAILED_DISC: &[u8] = b"{\"Pitr\":{\"V9SegmentArchiveFailed\"";
        const FREEZE_STARTED_DISC: &[u8] = b"{\"Pitr\":{\"V9FreezeStarted\"";

        let tail = tail.trim_ascii_start();
        if tail.starts_with(ARCHIVING_DISC) {
            let Some((pitr_state, _)) = Self::replay_pitr_state_and_memtables_for_tail(records)
            else {
                return false;
            };
            if pitr_state.mode != PitrMode::Enabled {
                return false;
            }
            return pitr_state.obligations.iter().any(|(&seg_id, ob)| {
                if ob.wal_format != PitrWalFormat::V9 || ob.state != ObligationState::Frozen {
                    return false;
                }
                let expected = ManifestRecord::Pitr(PitrManifestRecord::V9SegmentArchiving {
                    segment_id: seg_id,
                });
                let std::result::Result::Ok(expected_bytes) = serde_json::to_vec(&expected) else {
                    return false;
                };
                tail.len() < expected_bytes.len() && expected_bytes.starts_with(tail)
            });
        }
        if tail.starts_with(ARCHIVE_FAILED_DISC) {
            let Some((pitr_state, _)) = Self::replay_pitr_state_and_memtables_for_tail(records)
            else {
                return false;
            };
            if pitr_state.mode != PitrMode::Enabled {
                return false;
            }
            return pitr_state.obligations.iter().any(|(&seg_id, ob)| {
                if ob.wal_format != PitrWalFormat::V9 || ob.state != ObligationState::Archiving {
                    return false;
                }
                let expected = ManifestRecord::Pitr(PitrManifestRecord::V9SegmentArchiveFailed {
                    segment_id: seg_id,
                });
                let std::result::Result::Ok(expected_bytes) = serde_json::to_vec(&expected) else {
                    return false;
                };
                tail.len() < expected_bytes.len() && expected_bytes.starts_with(tail)
            });
        }
        if !tail.starts_with(FREEZE_STARTED_DISC) {
            return false;
        }

        let Some((pitr_state, pitr_memtable_segments)) =
            Self::replay_pitr_state_and_memtables_for_tail(records)
        else {
            return false;
        };
        if pitr_state.mode != PitrMode::Enabled
            || pitr_state.v9_pending_switch_plan.is_some()
            || pitr_state.obligations.values().any(|ob| {
                matches!(
                    ob.state,
                    ObligationState::Sealing | ObligationState::Freezing
                )
            })
        {
            return false;
        }
        let mut occupied_segments = HashSet::with_capacity(pitr_memtable_segments.len());
        for &seg_id in pitr_memtable_segments.values() {
            if !occupied_segments.insert(seg_id) {
                return false;
            }
        }
        let lane_count = pitr_state.wal_lane_count;
        if lane_count == 0 {
            return false;
        }
        let mut lane_active = Vec::with_capacity(usize::from(lane_count));
        for lane_id in 0..lane_count {
            let active = if lane_count > 1 {
                pitr_state.lane_boundaries.get(&lane_id).copied()
            } else {
                pitr_state.active_boundary
            };
            let predecessor = if lane_count > 1 {
                pitr_state.lane_predecessor_anchors.get(&lane_id).copied()
            } else {
                pitr_state.predecessor_anchor
            };
            let (Some(active), Some(predecessor)) = (active, predecessor) else {
                return false;
            };
            if active.wal_format != PitrWalFormat::V9
                || active.lane_id != lane_id
                || pitr_state.obligations.contains_key(&active.segment_id)
            {
                return false;
            }
            if active
                .durable_end
                .checked_add(WAL_V9_FRAME_LEN as u64)
                .is_none()
            {
                return false;
            }
            lane_active.push((lane_id, active, predecessor));
        }

        let mut rest = tail;
        step_or_return!(match_literal(
            &mut rest,
            b"{\"Pitr\":{\"V9FreezeStarted\":{\"lanes\":{"
        ));
        for &(lane_id, active, predecessor) in &lane_active {
            if lane_id > 0 {
                step_or_return!(match_literal(&mut rest, b","));
            }
            let lane_key = format!("\"{lane_id}\":");
            step_or_return!(match_literal(&mut rest, lane_key.as_bytes()));
            let std::result::Result::Ok(active_json) = serde_json::to_string(&active) else {
                return false;
            };
            let sealed_end = active.durable_end + WAL_V9_FRAME_LEN as u64;
            let entry_prefix = format!(
                "{{\"segment_id\":{},\"frozen_boundary\":{{\"active\":{active_json},\"sealed_end\":{sealed_end},\"terminal_frontier_digest\":",
                active.segment_id
            );
            step_or_return!(match_literal(&mut rest, entry_prefix.as_bytes()));
            let frontier_start = rest;
            step_or_return!(match_u8_array(&mut rest, 32));
            let frontier_bytes = &frontier_start[..frontier_start.len() - rest.len()];
            step_or_return!(match_literal(&mut rest, b",\"logical_anchor_digest\":"));
            let anchor_start = rest;
            step_or_return!(match_u8_array(&mut rest, 32));
            let anchor_bytes = &anchor_start[..anchor_start.len() - rest.len()];
            let (
                std::result::Result::Ok(terminal_frontier_digest),
                std::result::Result::Ok(logical_anchor_digest),
            ) = (
                serde_json::from_slice::<[u8; 32]>(frontier_bytes),
                serde_json::from_slice::<[u8; 32]>(anchor_bytes),
            )
            else {
                return false;
            };
            let frozen_boundary = LogicalFrozenBoundary {
                active,
                sealed_end,
                terminal_frontier_digest,
                logical_anchor_digest,
            };
            if frozen_boundary.verify_digest(predecessor).is_err() {
                return false;
            }
            step_or_return!(match_literal(&mut rest, b"}}"));
        }

        step_or_return!(match_literal(
            &mut rest,
            b"},\"switch_plan\":{\"successor_memtable_id\":"
        ));
        let (mt_step, mt_val) = match_u64_decimal(&mut rest);
        match mt_step {
            PrefixStep::Truncated => return true,
            PrefixStep::Mismatch => return false,
            PrefixStep::Matched => {
                let Some(mt_id) = mt_val.and_then(|v| usize::try_from(v).ok()) else {
                    return false;
                };
                if pitr_memtable_segments.contains_key(&mt_id) {
                    return false;
                }
            }
        }
        step_or_return!(match_literal(&mut rest, b",\"successor_base_segment_id\":"));
        let (base_step, base_val) = match_u64_decimal(&mut rest);
        let base_segment_id = match base_step {
            PrefixStep::Truncated => return true,
            PrefixStep::Mismatch => return false,
            PrefixStep::Matched => {
                let Some(seg) = base_val else {
                    return false;
                };
                if seg < pitr_state.next_segment_id || occupied_segments.contains(&seg) {
                    return false;
                }
                seg
            }
        };
        step_or_return!(match_literal(&mut rest, b",\"lanes\":{"));
        let expect_multi_lane = lane_count >= 2;
        let mut seen_successors = HashSet::with_capacity(usize::from(lane_count));
        for &(lane_id, active, _) in &lane_active {
            if lane_id > 0 {
                step_or_return!(match_literal(&mut rest, b","));
            }
            let lane_prefix = format!(
                "\"{lane_id}\":{{\"lane_id\":{lane_id},\"frozen_segment_id\":{},\"successor_segment_id\":",
                active.segment_id
            );
            step_or_return!(match_literal(&mut rest, lane_prefix.as_bytes()));
            let (succ_step, succ_val) = match_u64_decimal(&mut rest);
            match succ_step {
                PrefixStep::Truncated => {
                    if let Some(v) = succ_val
                        && lane_id == 0
                        && !base_segment_id.to_string().starts_with(&v.to_string())
                    {
                        return false;
                    }
                    return true;
                }
                PrefixStep::Mismatch => return false,
                PrefixStep::Matched => {
                    let Some(succ_seg) = succ_val else {
                        return false;
                    };
                    if succ_seg < pitr_state.next_segment_id
                        || succ_seg <= active.segment_id
                        || occupied_segments.contains(&succ_seg)
                        || !seen_successors.insert(succ_seg)
                        || (lane_id == 0 && succ_seg != base_segment_id)
                    {
                        return false;
                    }
                }
            }
            step_or_return!(match_literal(&mut rest, b",\"successor_incarnation\":"));
            let inc_start = rest;
            step_or_return!(match_u8_array(&mut rest, 16));
            let inc_bytes = &inc_start[..inc_start.len() - rest.len()];
            let std::result::Result::Ok(incarnation) =
                serde_json::from_slice::<[u8; 16]>(inc_bytes)
            else {
                return false;
            };
            if incarnation == [0; 16] {
                return false;
            }
            step_or_return!(match_literal(&mut rest, b",\"successor_header_flags\":"));
            let flags_start = rest;
            let (flags_step, flags_val) = match_u64_decimal(&mut rest);
            match flags_step {
                PrefixStep::Truncated => {
                    let std::result::Result::Ok(prefix_str) = std::str::from_utf8(flags_start)
                    else {
                        return false;
                    };
                    return (0..=WAL_V9_HEADER_KNOWN_FLAGS).any(|f| {
                        let has_ml = f & WAL_V8_HEADER_FLAG_MULTI_LANE != 0;
                        has_ml == expect_multi_lane
                            && f & !WAL_V9_HEADER_KNOWN_FLAGS == 0
                            && f.to_string().starts_with(prefix_str)
                    });
                }
                PrefixStep::Mismatch => return false,
                PrefixStep::Matched => {
                    let Some(v) = flags_val.and_then(|v| u16::try_from(v).ok()) else {
                        return false;
                    };
                    let has_ml = v & WAL_V8_HEADER_FLAG_MULTI_LANE != 0;
                    if has_ml != expect_multi_lane || v & !WAL_V9_HEADER_KNOWN_FLAGS != 0 {
                        return false;
                    }
                }
            }
            step_or_return!(match_literal(&mut rest, b"}"));
        }

        rest.len() < 5 && b"}}}}}".starts_with(rest)
    }

    fn is_recoverable_v9_generation_installed_tail(
        records: &[ManifestRecord],
        tail: &[u8],
    ) -> bool {
        use std::collections::BTreeMap;

        use crate::pitr::manifest::{
            ActiveBoundary, ObligationState, PersistedChainAnchor, PitrMode, PitrWalFormat,
            V9GenerationInstalledEntry,
        };
        use crate::wal::v9::WalV9Header;

        #[derive(Clone, Copy, Eq, PartialEq)]
        enum PrefixStep {
            Matched,
            Truncated,
            Mismatch,
        }

        fn match_literal(rest: &mut &[u8], expected: &[u8]) -> PrefixStep {
            if rest.is_empty() {
                return PrefixStep::Truncated;
            }
            if let Some(next) = rest.strip_prefix(expected) {
                *rest = next;
                PrefixStep::Matched
            } else if expected.starts_with(rest) {
                *rest = &[];
                PrefixStep::Truncated
            } else {
                PrefixStep::Mismatch
            }
        }

        fn match_u64_decimal(rest: &mut &[u8], allow_negative: bool) -> (PrefixStep, Option<i128>) {
            let bytes = *rest;
            if bytes.is_empty() {
                return (PrefixStep::Truncated, None);
            }
            let mut idx = 0_usize;
            if allow_negative && bytes[idx] == b'-' {
                idx += 1;
                if idx == bytes.len() {
                    *rest = &[];
                    return (PrefixStep::Truncated, None);
                }
            }
            let digit_start = idx;
            while idx < bytes.len() && bytes[idx].is_ascii_digit() {
                idx += 1;
            }
            if idx == digit_start {
                return (PrefixStep::Mismatch, None);
            }
            let digits = &bytes[digit_start..idx];
            if digits.len() > 1 && digits[0] == b'0' {
                return (PrefixStep::Mismatch, None);
            }
            if allow_negative && bytes[0] == b'-' && digits == b"0" {
                return (PrefixStep::Mismatch, None);
            }
            let std::result::Result::Ok(text) = std::str::from_utf8(&bytes[..idx]) else {
                return (PrefixStep::Mismatch, None);
            };
            let std::result::Result::Ok(value) = text.parse::<i128>() else {
                return (PrefixStep::Mismatch, None);
            };
            *rest = &bytes[idx..];
            if rest.is_empty() {
                (PrefixStep::Truncated, Some(value))
            } else {
                (PrefixStep::Matched, Some(value))
            }
        }

        fn match_u8_array(rest: &mut &[u8], count: usize) -> PrefixStep {
            match match_literal(rest, b"[") {
                PrefixStep::Matched => {}
                other => return other,
            }
            for i in 0..count {
                if i > 0 {
                    match match_literal(rest, b",") {
                        PrefixStep::Matched => {}
                        other => return other,
                    }
                }
                let (step, val) = match_u64_decimal(rest, false);
                if val.is_none_or(|v| !(0..=255).contains(&v)) {
                    return if step == PrefixStep::Truncated && val.is_none() {
                        PrefixStep::Truncated
                    } else {
                        PrefixStep::Mismatch
                    };
                }
                if step == PrefixStep::Truncated {
                    return PrefixStep::Truncated;
                }
            }
            match_literal(rest, b"]")
        }

        macro_rules! step_or_return {
            ($expr:expr) => {
                match $expr {
                    PrefixStep::Matched => {}
                    PrefixStep::Truncated => return true,
                    PrefixStep::Mismatch => return false,
                }
            };
        }

        const V9_GEN_DISCRIMINATOR: &[u8] = b"{\"Pitr\":{\"V9GenerationInstalled\"";
        const NEW_MEMTABLE_DISCRIMINATOR: &[u8] = b"{\"NewPitrMemtable\":{\"id\":";

        let tail = tail.trim_ascii_start();
        if tail.is_empty() {
            return false;
        }

        // Case 1: truncated NewPitrMemtable following a durable V9GenerationInstalled.
        if tail.starts_with(NEW_MEMTABLE_DISCRIMINATOR) {
            let Some((pitr_state, pitr_memtable_segments)) =
                Self::replay_pitr_state_and_memtables_for_tail(records)
            else {
                return false;
            };
            let std::result::Result::Ok(V9SwitchRecoveryAction::AppendMissingNewPitrMemtable {
                memtable_id,
                base_segment_id,
                ..
            }) = reconcile_v9_memtable_switch(&pitr_state, &pitr_memtable_segments)
            else {
                return false;
            };
            let expected = ManifestRecord::NewPitrMemtable {
                id: memtable_id,
                segment_id: base_segment_id,
            };
            let std::result::Result::Ok(expected_bytes) = serde_json::to_vec(&expected) else {
                return false;
            };
            return tail.len() < expected_bytes.len() && expected_bytes.starts_with(tail);
        }

        // Case 2: truncated V9GenerationInstalled following a durable V9FreezeStarted.
        if !tail.starts_with(V9_GEN_DISCRIMINATOR) {
            return false;
        }

        let Some((pitr_state, pitr_memtable_segments)) =
            Self::replay_pitr_state_and_memtables_for_tail(records)
        else {
            return false;
        };
        if !matches!(
            pitr_state.mode,
            PitrMode::Enabled | PitrMode::ReconciliationRequired
        ) {
            return false;
        }
        let std::result::Result::Ok(V9SwitchRecoveryAction::ResumeFreeze { plan }) =
            reconcile_v9_memtable_switch(&pitr_state, &pitr_memtable_segments)
        else {
            return false;
        };
        let Some(timeline_id) = pitr_state.timeline_id else {
            return false;
        };
        let Some(archive_epoch_id) = pitr_state.archive_epoch_id else {
            return false;
        };
        let mut entries = BTreeMap::new();
        let mut max_frozen_commit: Option<(u64, u64)> = None;
        let expected_lane_count = if pitr_state.wal_lane_count > 1 {
            pitr_state.wal_lane_count
        } else {
            0
        };
        for lane_id in 0..pitr_state.wal_lane_count {
            let Some(plan_lane) = plan.lanes.get(&lane_id) else {
                return false;
            };
            let Some(ob) = pitr_state.obligations.get(&plan_lane.frozen_segment_id) else {
                return false;
            };
            if ob.state != ObligationState::Freezing
                || ob.wal_format != PitrWalFormat::V9
                || ob.lane_id != lane_id
                || ob.successor_segment_id != plan_lane.successor_segment_id
            {
                return false;
            }
            let Some(frozen) = ob.v9_frozen_boundary else {
                return false;
            };
            let segment_anchor = PersistedChainAnchor::LogicalSegmentV9 {
                segment_id: plan_lane.frozen_segment_id,
                logical_anchor_digest: frozen.logical_anchor_digest,
            };
            let header = WalV9Header {
                timeline_id: crate::pitr::TimelineId(timeline_id),
                archive_epoch_id: crate::pitr::ArchiveEpochId(archive_epoch_id),
                segment_id: crate::pitr::SegmentId(plan_lane.successor_segment_id),
                predecessor: segment_anchor.to_archive_chain_anchor(),
                incarnation: plan_lane.successor_incarnation,
                flags: plan_lane.successor_header_flags,
                lane_id,
                lane_count: expected_lane_count,
            };
            let std::result::Result::Ok(prefix_digest) = header.initial_prefix_digest() else {
                return false;
            };
            let successor_active_boundary = ActiveBoundary {
                timeline_id,
                archive_epoch_id,
                segment_id: plan_lane.successor_segment_id,
                incarnation: plan_lane.successor_incarnation,
                wal_format: PitrWalFormat::V9,
                wal_header_flags: plan_lane.successor_header_flags,
                lane_id,
                lane_count: expected_lane_count,
                ticket_end: 0,
                durable_end: crate::wal::v9::WAL_V9_HEADER_LEN as u64,
                last_commit_ts: 0,
                prefix_digest,
            };
            if frozen.active.ticket_end != 0 {
                let ts = frozen.active.last_commit_ts;
                if max_frozen_commit.is_none_or(|(_, max_ts)| ts > max_ts) {
                    max_frozen_commit = Some((plan_lane.frozen_segment_id, ts));
                }
            }
            entries.insert(
                lane_id,
                V9GenerationInstalledEntry {
                    segment_id: plan_lane.frozen_segment_id,
                    segment_anchor,
                    successor_active_boundary,
                },
            );
        }

        // All-empty V9 rotation is 100% deterministic.
        if max_frozen_commit.is_none() {
            let expected = ManifestRecord::Pitr(PitrManifestRecord::V9GenerationInstalled {
                lanes: entries,
                switch_plan: plan,
                last_recorded_at: None,
                last_commit_anchor: None,
            });
            let std::result::Result::Ok(expected_bytes) = serde_json::to_vec(&expected) else {
                return false;
            };
            return tail.len() < expected_bytes.len() && expected_bytes.starts_with(tail);
        }

        // Non-empty V9 rotation: exact deterministic prefix up to last_recorded_at.
        let (max_seg_id, max_ts) = max_frozen_commit.expect("checked Some");
        let placeholder = ManifestRecord::Pitr(PitrManifestRecord::V9GenerationInstalled {
            lanes: entries,
            switch_plan: plan,
            last_recorded_at: None,
            last_commit_anchor: None,
        });
        let std::result::Result::Ok(placeholder_bytes) = serde_json::to_vec(&placeholder) else {
            return false;
        };
        const MARKER: &[u8] = b",\"last_recorded_at\":null,\"last_commit_anchor\":null}}}";
        let Some(deterministic_prefix) = placeholder_bytes.strip_suffix(MARKER) else {
            return false;
        };

        let mut rest = tail;
        step_or_return!(match_literal(&mut rest, deterministic_prefix));
        step_or_return!(match_literal(
            &mut rest,
            b",\"last_recorded_at\":{\"secs\":"
        ));
        let (secs_step, secs_val) = match_u64_decimal(&mut rest, true);
        let high_water_secs = match secs_step {
            PrefixStep::Truncated => {
                if let Some(v) = secs_val
                    && i64::try_from(v).is_err()
                {
                    return false;
                }
                return true;
            }
            PrefixStep::Mismatch => return false,
            PrefixStep::Matched => {
                let Some(v) = secs_val.and_then(|v| i64::try_from(v).ok()) else {
                    return false;
                };
                if let Some(prev) = pitr_state.last_recorded_at
                    && v < prev.secs
                {
                    return false;
                }
                v
            }
        };
        step_or_return!(match_literal(&mut rest, b",\"nanos\":"));
        let (nanos_step, nanos_val) = match_u64_decimal(&mut rest, false);
        let high_water_nanos = match nanos_step {
            PrefixStep::Truncated => {
                if let Some(v) = nanos_val
                    && !(0..1_000_000_000).contains(&v)
                {
                    return false;
                }
                return true;
            }
            PrefixStep::Mismatch => return false,
            PrefixStep::Matched => {
                let Some(v) = nanos_val.filter(|v| (0..1_000_000_000).contains(v)) else {
                    return false;
                };
                if let Some(prev) = pitr_state.last_recorded_at
                    && (high_water_secs, v as u32) < (prev.secs, prev.nanos)
                {
                    return false;
                }
                v
            }
        };
        let anchor_prefix = format!(
            "}},\"last_commit_anchor\":{{\"segment_id\":{max_seg_id},\"commit_ts\":{max_ts},\"recorded_at\":{{\"secs\":{high_water_secs},\"nanos\":{high_water_nanos}}},\"entry_digest\":"
        );
        step_or_return!(match_literal(&mut rest, anchor_prefix.as_bytes()));
        step_or_return!(match_u8_array(&mut rest, 32));
        step_or_return!(match_literal(&mut rest, b"}"));

        rest.len() < 3 && b"}}}".starts_with(rest)
    }

    fn is_recoverable_multi_lane_reclaimed_tail(records: &[ManifestRecord], tail: &[u8]) -> bool {
        use std::collections::BTreeSet;

        use crate::pitr::manifest::ObligationState;

        const DISCRIMINATOR: &[u8] = b"{\"Pitr\":{\"MultiLaneSegmentsReclaimed\"";

        let tail = tail.trim_ascii_start();
        if !tail.starts_with(DISCRIMINATOR) {
            return false;
        }

        let Some((pitr_state, pitr_memtable_segments)) =
            Self::replay_pitr_state_and_memtables_for_tail(records)
        else {
            return false;
        };

        let lane_count = pitr_state.wal_lane_count;
        if lane_count < 2
            || pitr_state.lane_boundaries.len() != usize::from(lane_count)
            || pitr_state.obligations.values().any(|ob| {
                matches!(
                    ob.state,
                    ObligationState::Sealing | ObligationState::Freezing
                )
            })
        {
            return false;
        }

        let mut expected_chain_len: Option<usize> = None;
        let mut oldest_segs: Vec<u64> = Vec::with_capacity(usize::from(lane_count));
        let mut visited_all = BTreeSet::new();
        for lane_id in 0..lane_count {
            let Some(boundary) = pitr_state.lane_boundaries.get(&lane_id) else {
                return false;
            };
            let mut cur_seg = boundary.segment_id;
            let mut chain_len = 0_usize;
            let mut oldest = None;
            while let Some((&prev_seg, _)) = pitr_state
                .obligations
                .iter()
                .find(|(_, ob)| ob.lane_id == lane_id && ob.successor_segment_id == cur_seg)
            {
                if !visited_all.insert(prev_seg) {
                    return false;
                }
                oldest = Some(prev_seg);
                cur_seg = prev_seg;
                chain_len += 1;
            }
            if chain_len == 0 {
                return false;
            }
            if let Some(expected) = expected_chain_len {
                if chain_len != expected {
                    return false;
                }
            } else {
                expected_chain_len = Some(chain_len);
            }
            let Some(oldest_seg) = oldest else {
                return false;
            };
            oldest_segs.push(oldest_seg);
        }
        if visited_all.len() != pitr_state.obligations.len() {
            return false;
        }
        if !oldest_segs.iter().all(|seg_id| {
            pitr_state
                .obligations
                .get(seg_id)
                .is_some_and(|ob| ob.state == ObligationState::Reclaimable)
        }) {
            return false;
        }

        let fixed_v8_bytes =
            (crate::wal::v8::WAL_V8_HEADER_LEN + crate::wal::v8::codec::WAL_V8_FRAME_LEN) as u64;
        let lane0_oldest = oldest_segs[0];
        let lane0_still_unflushed = pitr_memtable_segments
            .values()
            .any(|&mapped| mapped == lane0_oldest);
        if lane0_still_unflushed
            && !oldest_segs
                .iter()
                .all(|seg_id| pitr_state.obligations[seg_id].logical_length == fixed_v8_bytes)
        {
            return false;
        }

        let expected_record =
            ManifestRecord::Pitr(PitrManifestRecord::MultiLaneSegmentsReclaimed {
                segment_ids: oldest_segs,
            });
        let std::result::Result::Ok(expected_bytes) = serde_json::to_vec(&expected_record) else {
            return false;
        };

        tail.len() < expected_bytes.len() && expected_bytes.starts_with(tail)
    }

    /// take a record of the changes in the LsmStorageState
    pub fn add_record(
        &self,
        _state_lock_observer: &MutexGuard<()>,
        record: ManifestRecord,
    ) -> Result<()> {
        self.add_record_when_init(record)
    }

    /// Batch multiple manifest records with a single fsync.
    pub fn add_records(
        &self,
        _state_lock_observer: &MutexGuard<()>,
        records: &[ManifestRecord],
    ) -> Result<()> {
        self.add_records_when_init(records)
    }

    /// Establish durability for previously appended records without changing the
    /// manifest stream or its append position. If the sync itself fails, this
    /// instance is poisoned and must be reopened before it can be mutated again.
    pub(crate) fn sync(&self, _state_lock_observer: &MutexGuard<()>) -> Result<()> {
        self.sync_locked_file(&self.file.lock())
    }

    pub fn add_record_when_init(&self, record: ManifestRecord) -> Result<()> {
        self.add_records_when_init(std::slice::from_ref(&record))
    }

    /// Batch multiple manifest records into a single fsync.
    /// Records are serialized into a buffer before acquiring the lock
    /// to reduce contention and ensure atomic write.
    pub fn add_records_when_init(&self, records: &[ManifestRecord]) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        if records
            .iter()
            .any(ManifestRecord::requires_multi_lane_guard)
        {
            ensure!(
                self.multi_lane_compatibility_guard_ready(),
                "multi-lane PITR manifest records require a durable MultiLaneCompatibilityGuard"
            );
        }
        let mut buf = Vec::new();
        for record in records {
            serde_json::to_writer(&mut buf, record)?;
        }
        let mut file = self.file.lock();
        self.ensure_durability_certain()?;
        let append_bytes = buf.as_slice();

        #[cfg(feature = "chaos-testing")]
        let segment_sealed_batch = records.iter().any(|record| {
            matches!(
                record,
                ManifestRecord::Pitr(
                    crate::pitr::manifest::PitrManifestRecord::SegmentSealed { .. }
                )
            )
        });

        #[cfg(feature = "chaos-testing")]
        let multi_lane_reclaimed_batch = records.iter().any(|record| {
            matches!(
                record,
                ManifestRecord::Pitr(
                    crate::pitr::manifest::PitrManifestRecord::MultiLaneSegmentsReclaimed { .. }
                )
            )
        });

        #[cfg(feature = "chaos-testing")]
        let multi_lane_segment_sealed_batch = records.iter().any(|record| {
            matches!(
                record,
                ManifestRecord::Pitr(
                    crate::pitr::manifest::PitrManifestRecord::MultiLaneSegmentSealed { .. }
                )
            )
        });

        #[cfg(feature = "chaos-testing")]
        let append_bytes = if segment_sealed_batch
            && std::env::var(crate::chaos::failpoint::PARALLEL_WAL_CRASH_POINT_ENV).is_ok_and(
                |configured| configured == "pitr.manifest.after_segment_sealed_partial_append",
            ) {
            // Leave a real torn JSON suffix for the process-level recovery test.
            let partial_len = (append_bytes.len() / 2).max(1);
            file.write_all(&append_bytes[..partial_len])?;
            crate::chaos::failpoint::wal_crash_point(
                "pitr.manifest.after_segment_sealed_partial_append",
            );
            // Earlier occurrences return normally. Complete their suffix
            // without appending the already-written prefix a second time.
            &append_bytes[partial_len..]
        } else if multi_lane_segment_sealed_batch
            && std::env::var(crate::chaos::failpoint::PARALLEL_WAL_CRASH_POINT_ENV).is_ok_and(
                |configured| {
                    configured == "pitr.manifest.after_multi_lane_segment_sealed_partial_append"
                },
            )
        {
            const SEALED_DISC: usize = b"{\"Pitr\":{\"MultiLaneSegmentSealed\"".len();
            let partial_len = (append_bytes.len() / 2)
                .max(SEALED_DISC)
                .min(append_bytes.len().saturating_sub(1));
            file.write_all(&append_bytes[..partial_len])?;
            file.sync_all()?;
            crate::chaos::failpoint::wal_crash_point(
                "pitr.manifest.after_multi_lane_segment_sealed_partial_append",
            );
            &append_bytes[partial_len..]
        } else if multi_lane_reclaimed_batch
            && std::env::var(crate::chaos::failpoint::PARALLEL_WAL_CRASH_POINT_ENV).is_ok_and(
                |configured| {
                    configured == "pitr.manifest.after_multi_lane_reclaimed_partial_append"
                },
            )
        {
            let partial_len = append_bytes.len().saturating_sub(4).max(1);
            file.write_all(&append_bytes[..partial_len])?;
            file.sync_all()?;
            crate::chaos::failpoint::wal_crash_point(
                "pitr.manifest.after_multi_lane_reclaimed_partial_append",
            );
            &append_bytes[partial_len..]
        } else {
            append_bytes
        };

        #[cfg(feature = "chaos-testing")]
        crate::chaos::failpoint::fail_point!(
            "pitr.manifest.segment_sealed_partial_append_failure",
            segment_sealed_batch,
            |_| {
                // Model write_all returning after persisting a proper prefix.
                // The lifecycle caller must revalidate and truncate this suffix
                // before returning control or allowing a reopen to parse it.
                let partial_len = (append_bytes.len() / 2).max(1);
                file.write_all(&append_bytes[..partial_len])?;
                Err(anyhow::anyhow!(
                    "injected SegmentSealed manifest partial append failure"
                ))
            }
        );

        #[cfg(feature = "chaos-testing")]
        {
            let archive_pub_unknown_batch = records.iter().any(|record| {
                matches!(
                    record,
                    ManifestRecord::Pitr(
                        crate::pitr::manifest::PitrManifestRecord::ArchivePublicationUnknown { .. }
                    )
                )
            });
            crate::chaos::failpoint::fail_point!(
                "pitr.manifest.archive_publication_unknown_append_failure",
                archive_pub_unknown_batch,
                |_| Err(anyhow::anyhow!(
                    "injected ArchivePublicationUnknown manifest append failure"
                ))
            );
        }

        file.write_all(append_bytes)?;

        #[cfg(feature = "chaos-testing")]
        if segment_sealed_batch {
            crate::chaos::failpoint::wal_crash_point(
                "pitr.manifest.after_segment_sealed_append_before_sync",
            );
        }

        #[cfg(feature = "chaos-testing")]
        crate::chaos::failpoint::fail_point!(
            "pitr.manifest.segment_sealed_sync_failure",
            segment_sealed_batch,
            |_| {
                // Match the poisoned-handle state left by a failed sync. The
                // complete append is still visible and must be reconciled on
                // reopen rather than retried through this manifest handle.
                self.mark_durability_uncertain();
                Err(anyhow::anyhow!(
                    "injected SegmentSealed manifest sync failure"
                ))
            }
        );

        #[cfg(test)]
        if std::env::var_os("PITR_PROCESS_KILL_AFTER_MANIFEST_APPEND").is_some() {
            // SAFETY: this is an isolated child-process crash test at the
            // manifest append-before-sync boundary.
            unsafe { libc::_exit(137) }
        }

        #[cfg(feature = "chaos-testing")]
        {
            let retirement_batch = records
                .iter()
                .all(|record| matches!(record, ManifestRecord::VlogRetire(_)));
            crate::chaos::failpoint::fail_point!(
                "manifest.before_vlog_retirement_sync",
                retirement_batch,
                |_| Err(anyhow::anyhow!("injected vLog retirement manifest failure"))
            );
        }

        #[cfg(feature = "chaos-testing")]
        {
            // The closure gives tests a `return(<reason>)` action. The records are
            // already in the file at this point, so a returned failure is exactly the
            // published-but-not-durable case a caller has to revalidate instead of
            // assuming the append was lost.
            crate::chaos::failpoint::fail_point!("manifest.after_append_before_sync", |_| Err(
                anyhow::anyhow!("injected manifest sync failure")
            ));
        }

        self.sync_locked_file(&file)
    }

    fn sync_locked_file(&self, file: &File) -> Result<()> {
        self.ensure_durability_certain()?;
        let result = Self::sync_file(file, &self.path);
        if result.is_err() {
            // A later sync cannot prove that the old writeback error was cleared.
            // Recovery must rewrite accepted bytes before mutations resume.
            self.mark_durability_uncertain();
        }

        result
    }

    fn sync_file(file: &File, path: &Path) -> Result<()> {
        #[cfg(test)]
        {
            let mut configured = MANIFEST_SYNC_FAILURE.lock().unwrap();
            if configured
                .as_ref()
                .is_some_and(|configured| configured == path)
            {
                configured.take();
                return Err(std::io::Error::other("injected manifest sync failure").into());
            }
        }
        #[cfg(not(test))]
        let _ = path;

        file.sync_all().context("failed to sync manifest")
    }

    pub(crate) fn ensure_durability_certain(&self) -> Result<()> {
        ensure!(
            !self.durability_uncertain.load(Ordering::Acquire),
            "manifest durability is uncertain; reopen required"
        );

        Ok(())
    }

    pub(crate) fn mark_durability_uncertain(&self) {
        self.durability_uncertain.store(true, Ordering::Release);
    }

    /// Decide whether a failed append actually landed.
    ///
    /// `add_records` writes before it syncs, so an fsync error returns `Err`
    /// while the records may already be durable. Callers that must not repeat a
    /// durable transition re-check the file instead of assuming the append was
    /// lost. `length_before` is the length observed immediately before the failed
    /// append, read under the same state lock that serializes appenders.
    ///
    /// `Ok(true)` means the exact byte suffix the records would have appended is
    /// present. `Ok(false)` means the batch is known not to be there: either the
    /// file is byte-for-byte unchanged, or it grew by a proper prefix that is not
    /// a whole batch, which this call truncates away before saying so. Discarding
    /// that prefix is what makes the answer true - a torn record left in the
    /// stream parses as JSON to nobody, so `recover_manifest_records` would fail
    /// on it and the database would refuse to open, and that is the one outcome a
    /// caller cannot settle by reopening.
    pub(crate) fn revalidate_appended_records(
        &self,
        records: &[ManifestRecord],
        length_before: u64,
    ) -> Result<bool> {
        let mut expected = Vec::new();
        for record in records {
            serde_json::to_writer(&mut expected, record)?;
        }
        let bytes = fs::read(&self.path).context("failed to revalidate manifest append")?;
        if bytes.ends_with(&expected) {
            return Ok(true);
        }
        if bytes.len() as u64 == length_before {
            return Ok(false);
        }
        ensure!(
            bytes.len() as u64 > length_before,
            "the manifest shrank below the length it had before the failed append, so its \
             contents are unknown"
        );
        self.ensure_durability_certain()?;
        // A short write left a proper prefix of the batch behind. Cut it back to
        // the last known-good boundary so the append really is absent, which is
        // what `Ok(false)` reports and what the caller acts on.
        //
        // This has to go through the manifest's own descriptor and move its offset
        // with it. Appends write at the current offset rather than at the end, so
        // truncating from a second descriptor would leave that offset past the new
        // end and make the next record land behind a run of zeros, which recovery
        // cannot parse either - it reads the manifest as a stream of records and
        // refuses to open on any parse error, so a hole in the middle is no more
        // survivable than a tear at the end.
        let mut file = self.file.lock();
        self.ensure_durability_certain()?;
        if let Err(error) = file.set_len(length_before) {
            self.mark_durability_uncertain();
            return Err(error).context("failed to discard a partial manifest append");
        }
        if let Err(error) = file.seek(SeekFrom::Start(length_before)) {
            self.mark_durability_uncertain();
            return Err(error)
                .context("failed to reposition the manifest after discarding a partial append");
        }
        self.sync_locked_file(&file)
            .context("failed to sync the manifest after discarding a partial append")?;

        Ok(false)
    }

    /// Current manifest length. Read under the caller's state lock so it cannot
    /// race an append.
    pub(crate) fn current_length(&self) -> Result<u64> {
        Ok(fs::metadata(&self.path)
            .context("failed to read manifest length")?
            .len())
    }
}
