//! Crash-safe fresh-inode installation for Active and Sealing v7 recovery boundaries.
//!
//! The caller must hold exclusive recovery ownership: all descriptors and
//! workers for the previous WAL image must be drained, and no writer may
//! mutate the source between candidate selection and installation.

use std::{
    ffi::OsStr,
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    os::unix::fs::MetadataExt,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};

use super::{
    admission::{WalV7Reservation, WalV7ResourceCharge, WalV7ResourceLedger},
    allocator::WalV7FrontierCursor,
    codec::{
        WAL_V7_FRAME_LEN, WAL_V7_HEADER_LEN, WAL_V7_LOGICAL_BATCH_HEADER_LEN,
        WalV7DataFragmentHeader, WalV7FrameKind, WalV7Frontier, WalV7Header,
        WalV7LogicalBatchHeader, decode_frame_structural, decode_frontier_successor,
        encode_frontier_successor, encode_generation_zero_frontier, frame_record_digest,
    },
    recovery::{
        WalV7RecoveryAuthority, WalV7RecoveryKind, WalV7RecoverySelection,
        discover_frontier_candidates, select_recovery_candidate,
    },
};
use crate::{
    pitr::{
        LIVE_WAL_V5_LIMITS, RecordedAt, WalBatch, decode_wal_entry_stream, manifest::ActiveBoundary,
    },
    wal::{
        MAX_WAL_FILE_SIZE,
        format::{WAL_FORMAT_VERSION_V7, WalFormatDescriptor, WalFraming},
    },
};

const FRAME_LEN_U64: u64 = WAL_V7_FRAME_LEN as u64;
const HEADER_LEN_U64: u64 = WAL_V7_HEADER_LEN as u64;
const COPY_BUFFER_LEN: usize = 64 * 1024;

static TEMP_FILE_SEQUENCE: AtomicU64 = AtomicU64::new(1);

/// Installed Active boundary and the state required to resume v7 appends.
///
/// `logical_hasher` and `physical_hasher` are live hash states positioned at
/// the accepted logical prefix and the normalized physical image respectively.
pub(crate) struct WalV7InstalledRecovery {
    pub(crate) active_boundary: ActiveBoundary,
    pub(crate) header_digest: [u8; 32],
    pub(crate) frontier: WalV7Frontier,
    pub(crate) frontier_offset: u64,
    pub(crate) frontier_digest: [u8; 32],
    pub(crate) image_len: u64,
    pub(crate) append_offset: u64,
    pub(crate) next_ticket: u64,
    pub(crate) installed_dev: u64,
    pub(crate) installed_ino: u64,
    pub(crate) last_recorded_at: Option<RecordedAt>,
    pub(crate) batches: Vec<WalBatch>,
    pub(crate) seal_index: Vec<u64>,
    pub(crate) logical_hasher: Sha256,
    pub(crate) physical_hasher: Sha256,
}

/// Incremental metadata state positioned at an installed v7 Active image.
/// The seal index remains owned by the recovered WAL lifecycle so seeding the
/// runtime does not duplicate a potentially large vector.
pub(crate) struct WalV7RuntimeMetadata {
    pub(crate) logical_hasher: Sha256,
    pub(crate) physical_hasher: Sha256,
    pub(crate) physical_hashed_end: u64,
    pub(crate) last_recorded_at: Option<RecordedAt>,
}

impl WalV7RuntimeMetadata {
    pub(crate) fn validate_frontier(
        &self,
        frontier: WalV7Frontier,
        append_offset: u64,
    ) -> Result<()> {
        let logical_digest: [u8; 32] = self.logical_hasher.clone().finalize().into();
        ensure!(
            logical_digest == frontier.prefix_digest,
            "v7 runtime logical hash does not match its recovered FRONTIER"
        );
        ensure!(
            self.physical_hashed_end == append_offset,
            "v7 runtime physical hash cursor does not reach the installed image end"
        );
        ensure!(
            self.last_recorded_at.is_some() == (frontier.ticket_end > 0),
            "v7 runtime recorded-time cursor disagrees with its recovered ticket frontier"
        );

        Ok(())
    }
}

/// The append cursor, verified FRONTIER predecessor, and ordered metadata
/// needed to initialize a v7 WAL runtime after recovery has durably installed
/// its normalized image. Manifest authority remains owned by recovery.
pub(crate) struct WalV7RuntimeSeed {
    pub(crate) data_start: u64,
    pub(crate) append_offset: u64,
    pub(crate) next_ticket: u64,
    pub(crate) header_digest: [u8; 32],
    pub(crate) installed_dev: u64,
    pub(crate) installed_ino: u64,
    pub(crate) frontier_cursor: WalV7FrontierCursor,
    pub(crate) metadata: WalV7RuntimeMetadata,
}

/// Active recovery result after authoritative selection and durable installation.
pub(crate) struct WalV7ActiveRecovery {
    pub(crate) selection: WalV7RecoverySelection,
    pub(crate) installed: WalV7InstalledRecovery,
}

impl WalV7InstalledRecovery {
    pub(crate) fn image_digest(&self) -> [u8; 32] {
        self.physical_hasher.clone().finalize().into()
    }

    /// Return the persistent resource charge represented by this normalized
    /// image. The immutable header and generation-zero frame are startup
    /// headroom; retained WAL usage begins at `data_start` and includes every
    /// retained DATA and nonzero FRONTIER frame. Recovery workspace and live
    /// buffers are separate transient reservations.
    pub(crate) fn recovered_resource_charge(&self) -> Result<WalV7ResourceCharge> {
        let seed = self.runtime_seed()?;
        ensure!(
            self.image_len >= seed.data_start && self.image_len.is_multiple_of(FRAME_LEN_U64),
            "installed v7 image length is not a valid frame boundary"
        );
        let retained_wal_bytes = self
            .image_len
            .checked_sub(seed.data_start)
            .context("installed v7 image is shorter than its DATA start")?;
        let seal_index_bytes = u64::try_from(self.seal_index.len())?
            .checked_mul(std::mem::size_of::<u64>() as u64)
            .context("installed v7 seal-index size overflows")?;

        Ok(WalV7ResourceCharge {
            logical_wal_bytes: retained_wal_bytes,
            source_spool_bytes: retained_wal_bytes,
            seal_index_bytes,
            ..WalV7ResourceCharge::default()
        })
    }

    /// Rebuild the installed image's persistent ledger charge before runtime
    /// admission opens. Empty v7 images have no post-generation-zero charge.
    pub(crate) fn reserve_recovered_resources(
        &self,
        ledger: &WalV7ResourceLedger,
    ) -> Result<Option<WalV7Reservation>> {
        let charge = self.recovered_resource_charge()?;
        if charge == WalV7ResourceCharge::default() {
            return Ok(None);
        }

        Ok(Some(ledger.reserve(charge)?))
    }

    /// Build the runtime cursor only from a self-consistent, installed Active
    /// image. In particular, never reset the segment ticket sequence to zero
    /// or derive its append offset from the pre-normalization source tail.
    /// This installed snapshot is valid for writer startup only before any
    /// subsequent DATA admission on the installed inode. Further startup must
    /// use the latest healthy writer state, or a newly installed recovery image
    /// after an uncertain write or sync.
    pub(crate) fn runtime_seed(&self) -> Result<WalV7RuntimeSeed> {
        let descriptor = WalFormatDescriptor::for_version(WAL_FORMAT_VERSION_V7)
            .context("v7 WAL format descriptor is missing")?;
        ensure!(
            descriptor.framing == WalFraming::EmbeddedFrontier
                && descriptor.alignment == WAL_V7_FRAME_LEN,
            "v7 WAL format descriptor disagrees with its runtime framing"
        );
        let data_start =
            u64::try_from(descriptor.data_start).context("v7 DATA start exceeds u64")?;

        self.active_boundary.validate()?;
        ensure!(
            self.image_len == self.append_offset
                && self.image_len <= MAX_WAL_FILE_SIZE
                && self.image_len >= data_start
                && self.image_len.is_multiple_of(WAL_V7_FRAME_LEN as u64),
            "installed v7 image has an invalid append offset"
        );
        let expected_image_len = self
            .frontier_offset
            .checked_add(WAL_V7_FRAME_LEN as u64)
            .context("installed v7 frontier end overflows")?;
        ensure!(
            self.frontier_offset == self.active_boundary.durable_end
                && expected_image_len == self.image_len,
            "installed v7 recovery frontier is not the final image frame"
        );
        ensure!(
            self.frontier.ticket_end == self.next_ticket
                && self.active_boundary.ticket_end == self.next_ticket
                && self.frontier.durable_end == self.active_boundary.durable_end
                && self.frontier.last_commit_ts == self.active_boundary.last_commit_ts
                && self.frontier.prefix_digest == self.active_boundary.prefix_digest,
            "installed v7 frontier disagrees with its logical boundary"
        );

        if self.next_ticket == 0 {
            ensure!(
                self.frontier.generation == 0
                    && self.frontier_offset == WAL_V7_HEADER_LEN as u64
                    && self.frontier.last_commit_ts == 0
                    && self.batches.is_empty()
                    && self.seal_index.is_empty(),
                "empty installed v7 image has noncanonical runtime state"
            );
        } else {
            let previous_frontier_end = self
                .frontier
                .previous_frontier_offset
                .checked_add(WAL_V7_FRAME_LEN as u64)
                .context("installed v7 predecessor end overflows")?;
            ensure!(
                self.frontier.generation > 0
                    && self.frontier_offset >= data_start
                    && previous_frontier_end <= self.frontier_offset
                    && u64::try_from(self.batches.len()).ok() == Some(self.next_ticket)
                    && u64::try_from(self.seal_index.len()).ok() == Some(self.next_ticket)
                    && self.batches.last().map(|batch| batch.commit_ts)
                        == Some(self.frontier.last_commit_ts),
                "nonempty installed v7 image has inconsistent runtime cursors"
            );
        }

        let logical_digest: [u8; 32] = self.logical_hasher.clone().finalize().into();
        ensure!(
            logical_digest == self.active_boundary.prefix_digest,
            "installed v7 logical hash does not match its Active boundary"
        );
        ensure!(
            self.last_recorded_at == self.batches.last().map(|batch| batch.recorded_at),
            "installed v7 recorded-time cursor disagrees with its final batch"
        );
        ensure!(
            self.seal_index.iter().all(|offset| {
                *offset >= data_start
                    && *offset < self.frontier_offset
                    && offset.is_multiple_of(WAL_V7_FRAME_LEN as u64)
            }) && self.seal_index.windows(2).all(|pair| pair[0] < pair[1]),
            "installed v7 seal index is not strictly ordered within its DATA prefix"
        );

        let metadata = WalV7RuntimeMetadata {
            logical_hasher: self.logical_hasher.clone(),
            physical_hasher: self.physical_hasher.clone(),
            physical_hashed_end: self.image_len,
            last_recorded_at: self.last_recorded_at,
        };
        metadata.validate_frontier(self.frontier, self.append_offset)?;

        Ok(WalV7RuntimeSeed {
            data_start,
            append_offset: self.append_offset,
            next_ticket: self.next_ticket,
            header_digest: self.header_digest,
            installed_dev: self.installed_dev,
            installed_ino: self.installed_ino,
            frontier_cursor: WalV7FrontierCursor {
                frontier: self.frontier,
                frame_offset: self.frontier_offset,
                frame_digest: self.frontier_digest,
            },
            metadata,
        })
    }
}

/// Durably create and describe the canonical empty Active image for a new v7
/// segment. This is a creation path, not recovery: the caller must have a
/// durable manifest transition authorizing the segment identity and
/// predecessor before publishing the returned image to writers.
#[cfg(target_os = "linux")]
pub(crate) fn create_empty_active_image(
    path: impl AsRef<Path>,
    header: WalV7Header,
) -> Result<WalV7InstalledRecovery> {
    let path = path.as_ref();
    let header_bytes = header.encode()?;
    let header_digest = header.digest()?;
    let generation_zero = encode_generation_zero_frontier(header_digest)?;
    let mut image = [0_u8; WAL_V7_HEADER_LEN + WAL_V7_FRAME_LEN];
    image[..WAL_V7_HEADER_LEN].copy_from_slice(&header_bytes);
    image[WAL_V7_HEADER_LEN..].copy_from_slice(&generation_zero);

    crate::pitr::segment::install_pitr_file_no_replace_with_faults(
        path,
        &image,
        crate::pitr::segment::PitrFileInstallFaults {
            after_header_write_before_remainder: Some(
                "wal_v7.active_image.after_temp_header_write_before_frontier_write",
            ),
            after_file_write_before_sync: Some("wal_v7.active_image.after_temp_write_before_sync"),
            after_file_sync_before_rename: Some(
                "wal_v7.active_image.after_temp_sync_before_rename",
            ),
            after_rename_before_directory_sync: Some(
                "wal_v7.active_image.after_rename_before_directory_sync",
            ),
            inject_empty_active_image_failures: true,
        },
    )?;

    let mut file = File::open(path).context("open newly installed empty v7 Active WAL")?;
    let metadata = file.metadata().context("inspect empty v7 Active WAL")?;
    ensure!(
        metadata.len() == image.len() as u64,
        "new empty v7 Active WAL has an unexpected length"
    );
    let mut installed_bytes = [0_u8; WAL_V7_HEADER_LEN + WAL_V7_FRAME_LEN];
    file.read_exact(&mut installed_bytes)
        .context("verify newly installed empty v7 Active WAL")?;
    ensure!(
        installed_bytes == image,
        "new empty v7 Active WAL differs from its canonical image"
    );

    let frame_offset = WAL_V7_HEADER_LEN as u64;
    let decoded = decode_frame_structural(&generation_zero, frame_offset, &header_digest)?;
    ensure!(
        decoded.kind == WalV7FrameKind::Frontier,
        "new empty v7 Active WAL does not begin with generation-zero FRONTIER"
    );
    let frontier = WalV7Frontier::decode_body(&decoded.body)?;
    frontier.validate_generation_zero(&header_digest, frame_offset)?;

    let mut logical_hasher = Sha256::new();
    logical_hasher.update(header_bytes);
    let mut physical_hasher = Sha256::new();
    physical_hasher.update(header_bytes);
    physical_hasher.update(generation_zero);
    let frontier_digest = frame_record_digest(&generation_zero)?;
    let active_boundary = ActiveBoundary {
        timeline_id: header.timeline_id.0,
        archive_epoch_id: header.archive_epoch_id.0,
        segment_id: header.segment_id.0,
        incarnation: header.incarnation,
        wal_format: crate::pitr::manifest::PitrWalFormat::V7,
        ticket_end: 0,
        durable_end: frame_offset,
        last_commit_ts: 0,
        prefix_digest: header_digest,
        wal_header_flags: 0,
        lane_id: 0,
        lane_count: 0,
    };

    Ok(WalV7InstalledRecovery {
        active_boundary,
        header_digest,
        frontier,
        frontier_offset: frame_offset,
        frontier_digest,
        image_len: image.len() as u64,
        append_offset: image.len() as u64,
        next_ticket: 0,
        installed_dev: metadata.dev(),
        installed_ino: metadata.ino(),
        last_recorded_at: None,
        batches: Vec::new(),
        seal_index: Vec::new(),
        logical_hasher,
        physical_hasher,
    })
}

/// Discover, select, and install an Active v7 WAL using caller-supplied
/// manifest authority.
///
/// The caller must hold exclusive recovery ownership from before reading the
/// authority through successful installation. This function never derives
/// durable anchors or chain authority from the WAL file itself. It returns
/// only after fresh-inode installation and its directory sync have completed.
///
/// # Errors
/// Returns an error if the supplied authority is not Active, the header or
/// candidate prefixes fail validation, selection cannot satisfy every durable
/// anchor, or fresh-inode installation fails.
pub(crate) fn recover_and_install_active(
    path: impl AsRef<Path>,
    authority: WalV7RecoveryAuthority,
) -> Result<WalV7ActiveRecovery> {
    recover_and_install_active_with_limits(path, authority, MAX_WAL_FILE_SIZE, u64::MAX)
}

/// Select and install an Active v7 recovery image only when its normalized
/// image and rebuilt in-memory seal index fit the caller's configured limits.
/// These bounds are checked after authoritative selection but before the
/// replacement inode is created or renamed into place.
pub(crate) fn recover_and_install_active_with_limits(
    path: impl AsRef<Path>,
    authority: WalV7RecoveryAuthority,
    max_image_len: u64,
    max_seal_index_bytes: u64,
) -> Result<WalV7ActiveRecovery> {
    let WalV7RecoveryAuthority::Active {
        predecessor,
        durable_anchors,
    } = authority
    else {
        anyhow::bail!("immutable v7 recovery images cannot use Active installation")
    };

    let path = path.as_ref();
    let path_metadata = fs::symlink_metadata(path).context("inspect Active v7 WAL path")?;
    ensure!(
        path_metadata.file_type().is_file(),
        "Active v7 WAL path is not a regular file"
    );

    let mut source = File::open(path).context("open Active v7 WAL for recovery")?;
    let file_len = source
        .metadata()
        .context("read Active v7 WAL metadata")?
        .len();
    let mut header_bytes = [0_u8; WAL_V7_HEADER_LEN];
    source
        .seek(SeekFrom::Start(0))
        .context("seek Active v7 WAL header")?;
    source
        .read_exact(&mut header_bytes)
        .context("read Active v7 WAL header")?;
    let header = WalV7Header::decode(&header_bytes)?;
    ensure!(
        header.encode()? == header_bytes,
        "Active v7 WAL header is not canonical"
    );
    let header_digest = header.digest()?;
    let discovery = discover_frontier_candidates(&mut source, file_len, &header_digest)?;
    let selection = select_recovery_candidate(
        &mut source,
        file_len,
        &discovery,
        WalV7RecoveryAuthority::Active {
            predecessor,
            durable_anchors,
        },
    )?;

    let normalized_image_len = if selection.active_boundary.ticket_end == 0 {
        HEADER_LEN_U64 + FRAME_LEN_U64
    } else {
        selection
            .active_boundary
            .durable_end
            .checked_add(FRAME_LEN_U64)
            .ok_or_else(|| anyhow::anyhow!("normalized Active v7 image length overflows"))?
    };
    ensure!(
        normalized_image_len <= max_image_len,
        "normalized Active v7 WAL exceeds the configured segment limit"
    );
    let seal_index_bytes = selection
        .active_boundary
        .ticket_end
        .checked_mul(std::mem::size_of::<u64>() as u64)
        .ok_or_else(|| anyhow::anyhow!("normalized Active v7 seal-index size overflows"))?;
    ensure!(
        seal_index_bytes <= max_seal_index_bytes,
        "normalized Active v7 seal index exceeds its configured limit"
    );
    drop(source);

    let installed = install_active_recovery(path, &selection)?;

    Ok(WalV7ActiveRecovery {
        selection,
        installed,
    })
}

/// Recover an Active v7 WAL whose durable manifest already has a Sealing
/// obligation. The immutable boundary is strict authority: recovery verifies
/// the complete sealed image and never falls back to an earlier frontier or
/// changes any accepted bytes while installing the image on a fresh inode.
///
/// A crash may leave bytes after the durable `sealed_end` (for example, an
/// interrupted source trim). They are ignored during strict verification and
/// omitted from the replacement only after the complete immutable prefix has
/// been checked.
#[cfg(target_os = "linux")]
pub(crate) fn recover_sealing_active_with_limits(
    path: impl AsRef<Path>,
    predecessor: crate::pitr::ChainAnchor,
    boundary: crate::pitr::manifest::ImmutableBoundary,
    max_image_len: u64,
    max_seal_index_bytes: u64,
) -> Result<WalV7ActiveRecovery> {
    let path = path.as_ref();
    boundary.validate()?;
    ensure!(
        boundary.sealed_end <= max_image_len,
        "immutable v7 WAL exceeds its configured segment limit"
    );

    let path_metadata = fs::symlink_metadata(path).context("inspect Sealing v7 WAL path")?;
    ensure!(
        path_metadata.file_type().is_file(),
        "Sealing v7 WAL path is not a regular file"
    );
    let mut source = OpenOptions::new()
        .read(true)
        .open(path)
        .context("open Sealing v7 WAL for strict recovery")?;
    let source_len = source.metadata()?.len();
    ensure!(
        source_len >= boundary.sealed_end && source_len <= max_image_len,
        "Sealing v7 WAL length is outside its durable boundary and configured limit"
    );

    let mut header_bytes = [0_u8; WAL_V7_HEADER_LEN];
    source
        .seek(SeekFrom::Start(0))
        .context("seek Sealing v7 WAL header")?;
    source
        .read_exact(&mut header_bytes)
        .context("read Sealing v7 WAL header")?;
    let header = WalV7Header::decode(&header_bytes)?;
    ensure!(
        header.encode()? == header_bytes && header.predecessor == predecessor,
        "Sealing v7 WAL header is noncanonical or has the wrong predecessor"
    );
    validate_boundary_identity(boundary.active, header)?;
    let header_digest = header.digest()?;
    let discovery = discover_frontier_candidates(&mut source, boundary.sealed_end, &header_digest)?;
    let selection = select_recovery_candidate(
        &mut source,
        boundary.sealed_end,
        &discovery,
        WalV7RecoveryAuthority::Sealing {
            predecessor,
            boundary,
        },
    )?;
    ensure!(
        selection.kind == WalV7RecoveryKind::Immutable
            && selection.active_boundary == boundary.active,
        "strict Sealing recovery selected the wrong v7 authority"
    );

    let terminal_offset = boundary
        .sealed_end
        .checked_sub(FRAME_LEN_U64)
        .context("Sealing v7 terminal frontier offset underflows")?;
    let mut physical_hasher = Sha256::new();
    physical_hasher.update(header_bytes);
    let mut logical_hasher = Sha256::new();
    logical_hasher.update(header_bytes);
    let mut prefix = PrefixRebuilder::new(header_digest, logical_hasher)?;
    let mut offset = HEADER_LEN_U64;
    let mut terminal_frontier = None;
    while offset < boundary.sealed_end {
        let mut encoded = [0_u8; WAL_V7_FRAME_LEN];
        source
            .seek(SeekFrom::Start(offset))
            .with_context(|| format!("seek Sealing v7 frame at {offset}"))?;
        source
            .read_exact(&mut encoded)
            .with_context(|| format!("read Sealing v7 frame at {offset}"))?;
        physical_hasher.update(encoded);

        if offset == terminal_offset {
            let (frontier, digest) = if boundary.active.ticket_end == 0 {
                let decoded = decode_frame_structural(&encoded, offset, &header_digest)?;
                ensure!(
                    decoded.kind == WalV7FrameKind::Frontier,
                    "empty Sealing v7 image does not end in generation-zero FRONTIER"
                );
                let frontier = WalV7Frontier::decode_body(&decoded.body)?;
                frontier.validate_generation_zero(&header_digest, offset)?;
                ensure!(
                    encoded == encode_generation_zero_frontier(header_digest)?,
                    "empty Sealing v7 generation-zero FRONTIER is not canonical"
                );
                (frontier, frame_record_digest(&encoded)?)
            } else {
                let previous = prefix
                    .last_frontier
                    .context("Sealing v7 image has no predecessor frontier")?;
                decode_frontier_successor(
                    &encoded,
                    offset,
                    &header_digest,
                    previous.frontier,
                    previous.offset,
                    &previous.digest,
                )?
            };
            ensure!(
                frontier == selection.candidate.frontier
                    && digest == selection.candidate.frame_digest,
                "Sealing v7 terminal frontier changed after verification"
            );
            terminal_frontier = Some((frontier, digest));
        } else {
            prefix.accept_frame(&encoded, offset)?;
        }
        offset = offset
            .checked_add(FRAME_LEN_U64)
            .context("Sealing v7 frame offset overflows")?;
    }
    let (next_ticket, last_recorded_at, batches, seal_index, logical_hasher) =
        if boundary.active.ticket_end == 0 {
            ensure!(
                terminal_offset == HEADER_LEN_U64 && boundary.active.prefix_digest == header_digest,
                "empty Sealing v7 image has an invalid logical boundary"
            );
            (0, None, Vec::new(), Vec::new(), prefix.logical_hasher)
        } else {
            let rebuilt = prefix.finish(boundary.active)?;
            (
                rebuilt.next_ticket,
                rebuilt.last_recorded_at,
                rebuilt.batches,
                rebuilt.seal_index,
                rebuilt.logical_hasher,
            )
        };
    ensure!(
        terminal_offset == boundary.active.durable_end,
        "Sealing v7 terminal frontier does not immediately follow its durable prefix"
    );
    let (frontier, frontier_digest) =
        terminal_frontier.context("Sealing v7 image has no terminal frontier")?;
    let image_digest: [u8; 32] = physical_hasher.clone().finalize().into();
    ensure!(
        image_digest == boundary.wal_digest,
        "Sealing v7 WAL digest differs from its immutable boundary"
    );
    let seal_index_bytes = u64::try_from(seal_index.len())?
        .checked_mul(std::mem::size_of::<u64>() as u64)
        .context("Sealing v7 index size overflows")?;
    ensure!(
        seal_index_bytes <= max_seal_index_bytes,
        "Sealing v7 index exceeds its configured limit"
    );

    // Validate all runtime cursors before installation. The canonical pathname
    // remains bound to the old image until the exact replacement is synced and
    // atomically installed below.
    let source_metadata = source.metadata()?;
    let mut installed = WalV7InstalledRecovery {
        active_boundary: boundary.active,
        header_digest,
        frontier,
        frontier_offset: terminal_offset,
        frontier_digest,
        image_len: boundary.sealed_end,
        append_offset: boundary.sealed_end,
        next_ticket,
        installed_dev: source_metadata.dev(),
        installed_ino: source_metadata.ino(),
        last_recorded_at,
        batches,
        seal_index,
        logical_hasher,
        physical_hasher,
    };
    installed.runtime_seed()?;
    validate_existing_sealing_sidecar(path, header, boundary, &installed, max_image_len)?;

    let metadata = install_exact_v7_recovery_image(
        path,
        &mut source,
        source_len,
        boundary.sealed_end,
        boundary.wal_digest,
    )?;
    installed.installed_dev = metadata.dev();
    installed.installed_ino = metadata.ino();
    installed.runtime_seed()?;

    Ok(WalV7ActiveRecovery {
        selection,
        installed,
    })
}

/// A canonical sidecar may have been installed before the crash. Its contents
/// remain strict authority alongside the Sealing intent; only absence is
/// permitted when the crash preceded sidecar installation.
fn validate_existing_sealing_sidecar(
    wal_path: &Path,
    header: WalV7Header,
    boundary: crate::pitr::manifest::ImmutableBoundary,
    installed: &WalV7InstalledRecovery,
    max_image_len: u64,
) -> Result<()> {
    let seal_path = wal_path.with_extension("seal");
    match fs::symlink_metadata(&seal_path) {
        Ok(metadata) => ensure!(
            metadata.file_type().is_file(),
            "Sealing v7 seal sidecar is not a regular file"
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error).context("inspect Sealing v7 seal sidecar"),
    }
    let (format, bytes) = crate::pitr::seal::read_seal_sidecar(&seal_path, Some(max_image_len))?;
    ensure!(
        format == crate::pitr::seal::SealSidecarFormat::V7,
        "Sealing v7 sidecar has the wrong seal format"
    );
    let seal = crate::pitr::seal::V7Seal::decode(&bytes, max_image_len)?;
    ensure!(
        seal.header == header && seal.boundary == boundary,
        "Sealing v7 sidecar differs from its immutable WAL authority"
    );
    ensure!(
        seal.entries.len() == installed.batches.len()
            && seal.entries.len() == installed.seal_index.len(),
        "Sealing v7 sidecar index count differs from its recovered WAL"
    );
    for ((entry, batch), &first_data_offset) in seal
        .entries
        .iter()
        .zip(&installed.batches)
        .zip(&installed.seal_index)
    {
        ensure!(
            entry.first_data_offset == first_data_offset
                && entry.commit_ts == batch.commit_ts
                && entry.recorded_at == batch.recorded_at,
            "Sealing v7 sidecar index differs from its recovered WAL"
        );
    }

    Ok(())
}

#[derive(Clone, Copy)]
struct RetainedFrontier {
    offset: u64,
    frontier: WalV7Frontier,
    digest: [u8; 32],
}

struct BatchAssembly {
    ticket: u64,
    fragment_count: u32,
    next_fragment: u32,
    batch_len: usize,
    first_data_offset: u64,
    bytes: Vec<u8>,
}

struct RebuiltPrefix {
    last_frontier: RetainedFrontier,
    next_ticket: u64,
    last_commit_ts: u64,
    last_recorded_at: Option<RecordedAt>,
    batches: Vec<WalBatch>,
    seal_index: Vec<u64>,
    logical_hasher: Sha256,
    physical_hasher: Sha256,
}

/// Normalize an Active v7 WAL into a fresh inode and durably install it.
///
/// The selected candidate is revalidated against the source header and retained
/// frontier chain while its covered prefix is copied. Speculative bytes and the
/// old candidate frame are omitted. A replacement certificate is appended at
/// `durable_end`; the empty boundary retains its canonical generation-zero
/// frame without adding another marker.
///
/// # Errors
/// Returns an error on any validation, read, write, file-sync, rename, or
/// directory-sync failure. A failure after rename still fails recovery; callers
/// must not publish or serve state from this invocation.
pub(crate) fn install_active_recovery(
    path: impl AsRef<Path>,
    selection: &WalV7RecoverySelection,
) -> Result<WalV7InstalledRecovery> {
    ensure!(
        selection.kind == WalV7RecoveryKind::Active,
        "immutable v7 recovery images cannot be normalized"
    );

    let path = path.as_ref();
    let file_name = path
        .file_name()
        .filter(|name| !name.is_empty())
        .context("Active v7 WAL path has no file name")?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let source_path = path.to_path_buf();
    let path_metadata = fs::symlink_metadata(path).context("inspect Active v7 WAL path")?;
    ensure!(
        path_metadata.file_type().is_file(),
        "Active v7 WAL path is not a regular file"
    );
    let mut source = File::open(path).context("open Active v7 WAL for normalization")?;
    let source_metadata = source.metadata().context("read Active v7 WAL metadata")?;
    ensure!(
        source_metadata.is_file(),
        "Active v7 WAL is not a regular file"
    );
    let source_len = source_metadata.len();
    ensure!(
        (HEADER_LEN_U64 + FRAME_LEN_U64..=MAX_WAL_FILE_SIZE).contains(&source_len),
        "Active v7 WAL length is outside the supported range"
    );

    let mut header_bytes = [0_u8; WAL_V7_HEADER_LEN];
    source
        .seek(SeekFrom::Start(0))
        .context("seek Active v7 WAL header")?;
    source
        .read_exact(&mut header_bytes)
        .context("read Active v7 WAL header")?;
    let header = WalV7Header::decode(&header_bytes)?;
    ensure!(
        header.encode()? == header_bytes,
        "Active v7 WAL header is not canonical"
    );
    validate_boundary_identity(selection.active_boundary, header)?;
    validate_selected_frontier(selection)?;
    let header_digest: [u8; 32] = Sha256::digest(header_bytes).into();

    let parent_dir = File::open(parent).context("open Active v7 WAL directory")?;
    let temp_prefix = recovery_temp_prefix(file_name);
    cleanup_stale_recovery_images(parent, &parent_dir, &temp_prefix)?;
    let temp_path = parent.join(format!(
        "{temp_prefix}{}-{}",
        std::process::id(),
        TEMP_FILE_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));

    let mut temp_created = false;
    let result = (|| -> Result<WalV7InstalledRecovery> {
        let mut temp = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)
            .context("create Active v7 recovery image")?;
        temp_created = true;
        fs::set_permissions(&temp_path, source_metadata.permissions())
            .context("preserve Active v7 WAL permissions")?;

        let mut rebuilt = copy_and_rebuild_prefix(
            &mut source,
            &mut temp,
            source_len,
            header_bytes,
            header_digest,
            selection,
        )?;

        let (frontier, frontier_offset, frontier_digest, image_len) =
            if selection.active_boundary.ticket_end == 0 {
                let frame = encode_generation_zero_frontier(header_digest)?;
                let digest = frame_record_digest(&frame)?;
                ensure!(
                    rebuilt.last_frontier.offset == HEADER_LEN_U64
                        && rebuilt.last_frontier.frontier == selection.candidate.frontier
                        && rebuilt.last_frontier.digest == digest,
                    "empty Active recovery did not retain canonical generation zero"
                );
                ensure!(
                    selection.candidate.frame_digest == digest,
                    "selected empty Active FRONTIER digest changed after verification"
                );
                (
                    rebuilt.last_frontier.frontier,
                    HEADER_LEN_U64,
                    digest,
                    HEADER_LEN_U64 + FRAME_LEN_U64,
                )
            } else {
                let frontier_offset = selection.active_boundary.durable_end;
                let frontier = selection.candidate.frontier;
                let frame = encode_frontier_successor(
                    frontier,
                    rebuilt.last_frontier.frontier,
                    rebuilt.last_frontier.offset,
                    &rebuilt.last_frontier.digest,
                    frontier_offset,
                    header_digest,
                )?;
                validate_selected_candidate_frame(
                    &mut source,
                    source_len,
                    selection,
                    header_digest,
                    rebuilt.last_frontier,
                )?;
                temp.write_all(&frame)
                    .context("append normalized Active v7 recovery frontier")?;
                rebuilt.physical_hasher.update(frame);
                let image_len = frontier_offset
                    .checked_add(FRAME_LEN_U64)
                    .context("normalized Active v7 image length overflows")?;
                ensure!(
                    image_len <= MAX_WAL_FILE_SIZE,
                    "normalized Active v7 image exceeds the 1 GiB limit"
                );
                (
                    frontier,
                    frontier_offset,
                    frame_record_digest(&frame)?,
                    image_len,
                )
            };

        ensure!(
            temp.metadata()?.len() == image_len,
            "normalized Active v7 WAL has an unexpected length"
        );
        ensure!(
            source.metadata()?.len() == source_len,
            "Active v7 WAL changed during exclusive recovery"
        );
        #[cfg(feature = "chaos-testing")]
        crate::chaos::failpoint::fail_point!("wal_v7.recovery.before_temp_sync", |_| Err(
            anyhow::anyhow!("injected Active v7 recovery image sync failure")
        ));
        temp.sync_all()
            .context("sync normalized Active v7 recovery image")?;
        #[cfg(feature = "chaos-testing")]
        crate::chaos::failpoint::wal_crash_point("wal_v7.recovery.after_temp_sync");
        drop(temp);

        #[cfg(feature = "chaos-testing")]
        crate::chaos::failpoint::fail_point!("wal_v7.recovery.before_rename", |_| Err(
            anyhow::anyhow!("injected Active v7 recovery rename failure")
        ));
        fs::rename(&temp_path, &source_path)
            .context("atomically replace Active v7 WAL with normalized image")?;
        #[cfg(feature = "chaos-testing")]
        crate::chaos::failpoint::wal_crash_point(
            "wal_v7.recovery.after_rename_before_directory_sync",
        );
        #[cfg(feature = "chaos-testing")]
        crate::chaos::failpoint::fail_point!("wal_v7.recovery.before_directory_sync", |_| Err(
            anyhow::anyhow!("injected Active v7 recovery directory sync failure")
        ));
        parent_dir
            .sync_all()
            .context("sync Active v7 WAL directory after replacement")?;
        let installed_metadata =
            fs::symlink_metadata(&source_path).context("inspect installed Active v7 WAL inode")?;
        ensure!(
            installed_metadata.file_type().is_file() && installed_metadata.len() == image_len,
            "installed Active v7 WAL has an unexpected file type or length"
        );

        Ok(WalV7InstalledRecovery {
            active_boundary: selection.active_boundary,
            header_digest,
            frontier,
            frontier_offset,
            frontier_digest,
            image_len,
            append_offset: image_len,
            next_ticket: rebuilt.next_ticket,
            installed_dev: installed_metadata.dev(),
            installed_ino: installed_metadata.ino(),
            last_recorded_at: rebuilt.last_recorded_at,
            batches: rebuilt.batches,
            seal_index: rebuilt.seal_index,
            logical_hasher: rebuilt.logical_hasher,
            physical_hasher: rebuilt.physical_hasher,
        })
    })();

    match result {
        Err(operation_error) if temp_created => {
            match cleanup_failed_recovery_image(&temp_path, &parent_dir) {
                Ok(()) => Err(operation_error),
                Err(cleanup_error) => Err(anyhow::anyhow!(
                    "{operation_error:#}; additionally, failed to durably clean the temporary Active v7 recovery image: {cleanup_error:#}"
                )),
            }
        }
        other => other,
    }
}

pub(crate) fn recovery_temp_prefix(file_name: &OsStr) -> String {
    let digest = Sha256::digest(file_name.as_encoded_bytes());
    let mut encoded_digest = String::with_capacity(digest.len() * 2);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in digest {
        encoded_digest.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded_digest.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }

    format!(".toy-kv-v7-recovery-{encoded_digest}.tmp-")
}

/// Remove same-WAL recovery images left by a process that crashed before
/// replacement. Callers must already hold exclusive recovery ownership and a
/// selection produced by validating the canonical WAL. Sync the containing
/// directory before allocating the replacement image so reclaimed space is
/// durable before it is reused.
fn cleanup_stale_recovery_images(parent: &Path, parent_dir: &File, prefix: &str) -> Result<()> {
    for entry in fs::read_dir(parent).context("scan for stale v7 recovery images")? {
        let entry = entry.context("read v7 recovery directory entry")?;
        let name = entry.file_name();
        if !name.as_encoded_bytes().starts_with(prefix.as_bytes()) || !is_recovery_temp_name(&name)
        {
            continue;
        }
        let file_type = entry
            .file_type()
            .context("inspect stale v7 recovery image")?;
        if !file_type.is_file() {
            continue;
        }
        match fs::remove_file(entry.path()) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error).context("remove stale v7 recovery image"),
        }
    }

    // A prior attempt may have unlinked every image before its directory sync
    // failed. An empty scan does not establish durable absence on retry.
    parent_dir
        .sync_all()
        .context("sync directory after checking stale v7 recovery images")
}

fn cleanup_failed_recovery_image(temp_path: &Path, parent_dir: &File) -> Result<()> {
    match fs::remove_file(temp_path) {
        Ok(()) => parent_dir
            .sync_all()
            .context("sync directory after removing failed v7 recovery image"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => parent_dir
            .sync_all()
            .context("sync directory after confirming failed v7 recovery image is absent"),
        Err(error) => Err(error).context("remove failed v7 recovery image"),
    }
}

/// Copy a previously validated immutable image to a fresh inode and durably
/// replace its canonical pathname without changing any image bytes.
fn install_exact_v7_recovery_image(
    source_path: &Path,
    source: &mut File,
    source_len: u64,
    image_len: u64,
    expected_digest: [u8; 32],
) -> Result<fs::Metadata> {
    ensure!(
        image_len <= source_len,
        "immutable v7 image exceeds its source length"
    );

    let file_name = source_path
        .file_name()
        .filter(|name| !name.is_empty())
        .context("immutable v7 WAL path has no file name")?;
    let parent = source_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let source_metadata = source
        .metadata()
        .context("read immutable v7 WAL metadata")?;
    ensure!(
        source_metadata.is_file(),
        "immutable v7 WAL is not a regular file"
    );

    let parent_dir = File::open(parent).context("open immutable v7 WAL directory")?;
    let temp_prefix = recovery_temp_prefix(file_name);
    cleanup_stale_recovery_images(parent, &parent_dir, &temp_prefix)?;
    let temp_path = parent.join(format!(
        "{temp_prefix}{}-{}",
        std::process::id(),
        TEMP_FILE_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));

    let mut temp_created = false;
    let result = (|| -> Result<fs::Metadata> {
        let mut temp = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)
            .context("create immutable v7 recovery image")?;
        temp_created = true;
        fs::set_permissions(&temp_path, source_metadata.permissions())
            .context("preserve immutable v7 WAL permissions")?;

        source
            .seek(SeekFrom::Start(0))
            .context("seek immutable v7 WAL for copy")?;
        let mut copied_hasher = Sha256::new();
        let mut remaining = image_len;
        let mut buffer = [0_u8; COPY_BUFFER_LEN];
        while remaining > 0 {
            let chunk_len = usize::try_from(remaining.min(COPY_BUFFER_LEN as u64))?;
            source
                .read_exact(&mut buffer[..chunk_len])
                .context("read immutable v7 WAL for copy")?;
            temp.write_all(&buffer[..chunk_len])
                .context("write immutable v7 recovery image")?;
            copied_hasher.update(&buffer[..chunk_len]);
            remaining -= u64::try_from(chunk_len)?;
        }
        let copied_digest: [u8; 32] = copied_hasher.finalize().into();
        ensure!(
            copied_digest == expected_digest,
            "copied immutable v7 image differs from its Sealing digest"
        );
        ensure!(
            source.metadata()?.len() == source_len,
            "immutable v7 WAL changed during exclusive recovery"
        );
        let temp_metadata = temp.metadata()?;
        ensure!(
            temp_metadata.len() == image_len && temp_metadata.dev() == source_metadata.dev(),
            "immutable v7 recovery image has an unexpected size or device"
        );
        temp.sync_all()
            .context("sync exact immutable v7 recovery image")?;
        drop(temp);

        fs::rename(&temp_path, source_path)
            .context("atomically replace immutable v7 WAL with recovery image")?;
        parent_dir
            .sync_all()
            .context("sync immutable v7 WAL directory after replacement")?;

        let installed_metadata = fs::symlink_metadata(source_path)
            .context("inspect installed immutable v7 WAL inode")?;
        ensure!(
            installed_metadata.file_type().is_file()
                && installed_metadata.len() == image_len
                && installed_metadata.dev() == source_metadata.dev(),
            "installed immutable v7 WAL has an unexpected file type, size, or device"
        );

        Ok(installed_metadata)
    })();

    match result {
        Err(operation_error) if temp_created => {
            match cleanup_failed_recovery_image(&temp_path, &parent_dir) {
                Ok(()) => Err(operation_error),
                Err(cleanup_error) => Err(anyhow::anyhow!(
                    "{operation_error:#}; additionally, failed to durably clean the temporary immutable v7 recovery image: {cleanup_error:#}"
                )),
            }
        }
        other => other,
    }
}

/// Recognize recovery images for any WAL basename, including orphaned images
/// whose original WAL is no longer present.
pub(crate) fn is_recovery_temp_name(name: &OsStr) -> bool {
    let Some(rest) = name
        .as_encoded_bytes()
        .strip_prefix(b".toy-kv-v7-recovery-")
    else {
        return false;
    };
    let Some((digest, suffix)) = rest.split_at_checked(64) else {
        return false;
    };
    if !digest
        .iter()
        .all(|byte| byte.is_ascii_digit() || matches!(*byte, b'a'..=b'f'))
    {
        return false;
    }
    let Some(suffix) = suffix.strip_prefix(b".tmp-") else {
        return false;
    };
    let Some(separator) = suffix.iter().position(|byte| *byte == b'-') else {
        return false;
    };
    let (pid, sequence_with_separator) = suffix.split_at(separator);
    let sequence = &sequence_with_separator[1..];

    !pid.is_empty()
        && pid.iter().all(u8::is_ascii_digit)
        && !sequence.is_empty()
        && sequence.iter().all(u8::is_ascii_digit)
}

fn validate_boundary_identity(boundary: ActiveBoundary, header: WalV7Header) -> Result<()> {
    boundary.validate()?;
    ensure!(
        boundary.timeline_id == header.timeline_id.0
            && boundary.archive_epoch_id == header.archive_epoch_id.0
            && boundary.segment_id == header.segment_id.0
            && boundary.incarnation == header.incarnation,
        "Active v7 recovery boundary identifies a different WAL"
    );

    Ok(())
}

fn validate_selected_frontier(selection: &WalV7RecoverySelection) -> Result<()> {
    let boundary = selection.active_boundary;
    let frontier = selection.candidate.frontier;
    ensure!(
        frontier.ticket_end == boundary.ticket_end
            && frontier.durable_end == boundary.durable_end
            && frontier.last_commit_ts == boundary.last_commit_ts
            && frontier.prefix_digest == boundary.prefix_digest,
        "selected v7 FRONTIER differs from its Active recovery boundary"
    );
    if boundary.ticket_end == 0 {
        ensure!(
            selection.candidate.frame_offset == HEADER_LEN_U64,
            "empty Active recovery must select generation zero"
        );
    } else {
        ensure!(
            frontier.generation > 0
                && frontier.durable_end >= HEADER_LEN_U64 + 2 * FRAME_LEN_U64
                && frontier.durable_end <= selection.candidate.frame_offset,
            "selected Active v7 FRONTIER has invalid physical bounds"
        );
    }

    Ok(())
}

fn copy_and_rebuild_prefix(
    source: &mut File,
    destination: &mut File,
    source_len: u64,
    header_bytes: [u8; WAL_V7_HEADER_LEN],
    header_digest: [u8; 32],
    selection: &WalV7RecoverySelection,
) -> Result<RebuiltPrefix> {
    let boundary = selection.active_boundary;
    let prefix_end = if boundary.ticket_end == 0 {
        HEADER_LEN_U64 + FRAME_LEN_U64
    } else {
        boundary.durable_end
    };
    ensure!(
        prefix_end <= source_len && prefix_end <= MAX_WAL_FILE_SIZE,
        "Active v7 retained prefix exceeds the source image"
    );
    source
        .seek(SeekFrom::Start(HEADER_LEN_U64))
        .context("seek Active v7 retained prefix")?;

    destination
        .write_all(&header_bytes)
        .context("copy Active v7 immutable header")?;
    #[cfg(feature = "chaos-testing")]
    crate::chaos::failpoint::fail_point!("wal_v7.recovery.after_temp_header_write", |_| Err(
        anyhow::anyhow!("injected Active v7 recovery temporary image write failure")
    ));
    let mut physical_hasher = Sha256::new();
    physical_hasher.update(header_bytes);
    let mut logical_hasher = Sha256::new();
    logical_hasher.update(header_bytes);

    let mut prefix_state = PrefixRebuilder::new(header_digest, logical_hasher)?;
    let mut copied = HEADER_LEN_U64;
    let mut buffer = vec![0_u8; COPY_BUFFER_LEN];
    while copied < prefix_end {
        let remaining = usize::try_from(prefix_end - copied)?;
        let count = remaining.min(buffer.len());
        ensure!(
            count.is_multiple_of(WAL_V7_FRAME_LEN),
            "Active v7 retained prefix is not frame aligned"
        );
        source
            .read_exact(&mut buffer[..count])
            .with_context(|| format!("read Active v7 prefix at {copied}"))?;
        destination
            .write_all(&buffer[..count])
            .with_context(|| format!("copy Active v7 prefix at {copied}"))?;
        physical_hasher.update(&buffer[..count]);

        let (frames, remainder) = buffer[..count].as_chunks::<WAL_V7_FRAME_LEN>();
        ensure!(
            remainder.is_empty(),
            "Active v7 retained prefix has a partial frame"
        );
        for (frame_index, frame) in frames.iter().enumerate() {
            let frame_offset = copied
                .checked_add(
                    u64::try_from(frame_index)?
                        .checked_mul(FRAME_LEN_U64)
                        .context("Active v7 frame offset overflows")?,
                )
                .context("Active v7 frame offset overflows")?;
            prefix_state.accept_frame(frame, frame_offset)?;
        }
        copied = copied
            .checked_add(u64::try_from(count)?)
            .context("Active v7 copied-prefix length overflows")?;
    }

    let mut rebuilt = prefix_state.finish(boundary)?;
    ensure!(
        rebuilt.last_frontier.offset + FRAME_LEN_U64 <= boundary.durable_end
            || boundary.ticket_end == 0,
        "Active v7 retained prefix does not contain the selected predecessor"
    );
    ensure!(
        rebuilt.logical_hasher.clone().finalize().as_slice() == boundary.prefix_digest,
        "rebuilt Active v7 logical digest differs from selected boundary"
    );
    rebuilt.physical_hasher = physical_hasher;

    if boundary.ticket_end > 0 {
        ensure!(
            rebuilt.last_frontier.offset == selection.candidate.frontier.previous_frontier_offset
                && rebuilt.last_frontier.digest
                    == selection.candidate.frontier.previous_frontier_digest
                && rebuilt.last_frontier.frontier.generation.checked_add(1)
                    == Some(selection.candidate.frontier.generation),
            "selected v7 FRONTIER does not extend the retained control chain"
        );
    }

    Ok(rebuilt)
}

struct PrefixRebuilder {
    header_digest: [u8; 32],
    logical_hasher: Sha256,
    last_frontier: Option<RetainedFrontier>,
    assembly: Option<BatchAssembly>,
    next_ticket: u64,
    last_commit_ts: u64,
    last_recorded_at: Option<RecordedAt>,
    batches: Vec<WalBatch>,
    seal_index: Vec<u64>,
}

impl PrefixRebuilder {
    fn new(header_digest: [u8; 32], logical_hasher: Sha256) -> Result<Self> {
        let mut batches = Vec::new();
        batches
            .try_reserve(1)
            .context("reserve recovered v7 batch metadata")?;
        let mut seal_index = Vec::new();
        seal_index
            .try_reserve(1)
            .context("reserve recovered v7 seal index")?;

        Ok(Self {
            header_digest,
            logical_hasher,
            last_frontier: None,
            assembly: None,
            next_ticket: 0,
            last_commit_ts: 0,
            last_recorded_at: None,
            batches,
            seal_index,
        })
    }

    fn accept_frame(&mut self, encoded: &[u8], frame_offset: u64) -> Result<()> {
        ensure!(
            encoded.len() == WAL_V7_FRAME_LEN,
            "invalid frame length in Active v7 retained prefix"
        );
        let decoded = decode_frame_structural(encoded, frame_offset, &self.header_digest)?;
        match decoded.kind {
            WalV7FrameKind::Frontier => self.accept_frontier(encoded, frame_offset),
            WalV7FrameKind::Data => self.accept_data_frame(&decoded.body, frame_offset),
        }?;

        Ok(())
    }

    fn accept_frontier(&mut self, encoded: &[u8], frame_offset: u64) -> Result<()> {
        ensure!(
            self.assembly.is_none(),
            "FRONTIER interrupts a v7 DATA batch"
        );
        let (frontier, digest) = if let Some(previous) = self.last_frontier {
            decode_frontier_successor(
                encoded,
                frame_offset,
                &self.header_digest,
                previous.frontier,
                previous.offset,
                &previous.digest,
            )?
        } else {
            let decoded = decode_frame_structural(encoded, frame_offset, &self.header_digest)?;
            ensure!(
                frame_offset == HEADER_LEN_U64 && decoded.kind == WalV7FrameKind::Frontier,
                "Active v7 retained prefix is missing generation zero"
            );
            let frontier = WalV7Frontier::decode_body(&decoded.body)?;
            frontier.validate_generation_zero(&self.header_digest, frame_offset)?;
            let canonical = encode_generation_zero_frontier(self.header_digest)?;
            ensure!(
                encoded == canonical,
                "Active v7 generation-zero FRONTIER is not canonical"
            );
            (frontier, frame_record_digest(encoded)?)
        };
        self.last_frontier = Some(RetainedFrontier {
            offset: frame_offset,
            frontier,
            digest,
        });

        Ok(())
    }

    fn accept_data_frame(&mut self, body: &[u8], frame_offset: u64) -> Result<()> {
        let (fragment, payload) = WalV7DataFragmentHeader::decode_body(body)?;
        if self.assembly.is_none() {
            ensure!(
                fragment.fragment_index == 0 && fragment.segment_ticket == self.next_ticket,
                "v7 DATA ticket or first fragment index is invalid during installation"
            );
            let batch_len = usize::try_from(fragment.batch_bytes)?;
            let maximum_batch_len = WAL_V7_LOGICAL_BATCH_HEADER_LEN
                .checked_add(LIVE_WAL_V5_LIMITS.max_batch_data_bytes)
                .context("v7 logical batch limit overflows")?;
            ensure!(
                batch_len <= maximum_batch_len,
                "v7 DATA batch exceeds configured installation limit"
            );
            let mut bytes = Vec::new();
            bytes
                .try_reserve_exact(batch_len)
                .context("reserve v7 batch while rebuilding Active recovery")?;
            bytes.extend_from_slice(payload);
            self.assembly = Some(BatchAssembly {
                ticket: fragment.segment_ticket,
                fragment_count: fragment.fragment_count,
                next_fragment: 1,
                batch_len,
                first_data_offset: frame_offset,
                bytes,
            });
        } else {
            let assembly = self
                .assembly
                .as_mut()
                .context("v7 batch assembly disappeared")?;
            ensure!(
                fragment.segment_ticket == assembly.ticket
                    && fragment.fragment_count == assembly.fragment_count
                    && fragment.batch_bytes == u64::try_from(assembly.batch_len)?
                    && fragment.fragment_index == assembly.next_fragment,
                "v7 DATA fragments disagree during installation"
            );
            assembly.bytes.extend_from_slice(payload);
            assembly.next_fragment = assembly
                .next_fragment
                .checked_add(1)
                .context("v7 DATA fragment index overflows")?;
        }

        let complete = self
            .assembly
            .as_ref()
            .is_some_and(|assembly| assembly.next_fragment == assembly.fragment_count);
        if complete {
            self.finish_batch()?;
        }

        Ok(())
    }

    fn finish_batch(&mut self) -> Result<()> {
        let assembly = self
            .assembly
            .take()
            .context("v7 complete batch has no assembly")?;
        ensure!(
            assembly.bytes.len() == assembly.batch_len
                && assembly.bytes.len() >= WAL_V7_LOGICAL_BATCH_HEADER_LEN,
            "v7 DATA fragments have an invalid total length during installation"
        );
        let data = &assembly.bytes[WAL_V7_LOGICAL_BATCH_HEADER_LEN..];
        let header = WalV7LogicalBatchHeader::decode(
            &assembly.bytes[..WAL_V7_LOGICAL_BATCH_HEADER_LEN],
            data,
            assembly.ticket,
            u64::try_from(assembly.batch_len)?,
            LIVE_WAL_V5_LIMITS,
        )?;
        let recorded_at = RecordedAt {
            secs: header.recorded_at_secs,
            nanos: header.recorded_at_nanos,
        };
        let batch = decode_wal_entry_stream(
            header.commit_ts,
            recorded_at,
            header.entry_count,
            data,
            LIVE_WAL_V5_LIMITS,
        )?;
        ensure!(
            batch.commit_ts > self.last_commit_ts
                && self
                    .last_recorded_at
                    .is_none_or(|previous| batch.recorded_at >= previous),
            "v7 commit timestamps or recorded times are out of order during installation"
        );
        self.logical_hasher.update(&assembly.bytes);
        self.seal_index
            .try_reserve(1)
            .context("grow recovered v7 seal index")?;
        self.seal_index.push(assembly.first_data_offset);
        self.batches
            .try_reserve(1)
            .context("grow recovered v7 batch list")?;
        self.last_commit_ts = batch.commit_ts;
        self.last_recorded_at = Some(batch.recorded_at);
        self.next_ticket = self
            .next_ticket
            .checked_add(1)
            .context("v7 recovered ticket counter overflows")?;
        self.batches.push(batch);

        Ok(())
    }

    fn finish(self, boundary: ActiveBoundary) -> Result<RebuiltPrefix> {
        ensure!(
            self.assembly.is_none(),
            "Active v7 retained prefix ends inside a DATA batch"
        );
        ensure!(
            self.next_ticket == boundary.ticket_end
                && self.last_commit_ts == boundary.last_commit_ts,
            "rebuilt Active v7 ticket or timestamp boundary mismatch"
        );
        let last_frontier = self
            .last_frontier
            .context("Active v7 retained prefix has no generation-zero FRONTIER")?;

        Ok(RebuiltPrefix {
            last_frontier,
            next_ticket: self.next_ticket,
            last_commit_ts: self.last_commit_ts,
            last_recorded_at: self.last_recorded_at,
            batches: self.batches,
            seal_index: self.seal_index,
            logical_hasher: self.logical_hasher,
            physical_hasher: Sha256::new(),
        })
    }
}

fn validate_selected_candidate_frame(
    source: &mut File,
    source_len: u64,
    selection: &WalV7RecoverySelection,
    header_digest: [u8; 32],
    predecessor: RetainedFrontier,
) -> Result<()> {
    let end = selection
        .candidate
        .frame_offset
        .checked_add(FRAME_LEN_U64)
        .context("selected v7 FRONTIER end overflows")?;
    ensure!(
        end <= source_len,
        "selected v7 FRONTIER extends past the source image"
    );
    source
        .seek(SeekFrom::Start(selection.candidate.frame_offset))
        .context("seek selected Active v7 FRONTIER")?;
    let mut encoded = [0_u8; WAL_V7_FRAME_LEN];
    source
        .read_exact(&mut encoded)
        .context("read selected Active v7 FRONTIER")?;
    let (frontier, digest) = decode_frontier_successor(
        &encoded,
        selection.candidate.frame_offset,
        &header_digest,
        predecessor.frontier,
        predecessor.offset,
        &predecessor.digest,
    )?;
    ensure!(
        frontier == selection.candidate.frontier && digest == selection.candidate.frame_digest,
        "selected Active v7 FRONTIER changed after verification"
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        io::{Read, Seek, SeekFrom},
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };

    use anyhow::Result;
    use sha2::{Digest, Sha256};

    use super::*;
    use crate::{
        pitr::{
            ArchiveEpochId, ChainAnchor, LIVE_WAL_V5_LIMITS, SegmentId, TimelineId, WalEntry,
            encode_v5_batch,
        },
        wal::v7::{
            admission::WalV7ResourceLimits,
            codec::{
                WAL_V7_DATA_FRAGMENT_PAYLOAD_CAPACITY, WalV7DataFragmentHeader,
                WalV7LogicalBatchHeader, encode_data_frame, encode_generation_zero_frontier,
                encode_logical_batch,
            },
            recovery::{
                WalV7RecoveryAuthority, discover_frontier_candidates, select_recovery_candidate,
            },
        },
    };

    static TEMP_DIRECTORY_SEQUENCE: AtomicU64 = AtomicU64::new(1);

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new() -> Result<Self> {
            let path = std::env::temp_dir().join(format!(
                "toy-kv-v7-install-{}-{}",
                std::process::id(),
                TEMP_DIRECTORY_SEQUENCE.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path)?;

            Ok(Self(path))
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn test_header() -> WalV7Header {
        WalV7Header {
            timeline_id: TimelineId([1; 16]),
            archive_epoch_id: ArchiveEpochId([2; 16]),
            segment_id: SegmentId(7),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: ArchiveEpochId([2; 16]),
            },
            incarnation: [3; 16],
        }
    }

    fn data_frames(
        header_digest: [u8; 32],
        frame_offset: u64,
        ticket: u64,
        batch: &WalBatch,
    ) -> Result<(Vec<[u8; WAL_V7_FRAME_LEN]>, [u8; 32])> {
        let encoded_v5 = encode_v5_batch(batch, LIVE_WAL_V5_LIMITS)?;
        let data_len = usize::try_from(u32::from_be_bytes(encoded_v5[24..28].try_into()?))?;
        let data = &encoded_v5
            [crate::pitr::WAL_V5_BATCH_HEADER_LEN..crate::pitr::WAL_V5_BATCH_HEADER_LEN + data_len];
        let batch_header = WalV7LogicalBatchHeader {
            segment_ticket: ticket,
            commit_ts: batch.commit_ts,
            recorded_at_secs: batch.recorded_at.secs,
            recorded_at_nanos: batch.recorded_at.nanos,
            entry_count: u32::try_from(batch.entries.len())?,
        }
        .encode(data, LIVE_WAL_V5_LIMITS)?;
        let mut logical_batch = Vec::with_capacity(batch_header.len() + data.len());
        logical_batch.extend_from_slice(&batch_header);
        logical_batch.extend_from_slice(data);

        let fragment_count = logical_batch
            .len()
            .div_ceil(WAL_V7_DATA_FRAGMENT_PAYLOAD_CAPACITY);
        let mut frames = Vec::new();
        frames.try_reserve_exact(fragment_count)?;
        for fragment_index in 0..fragment_count {
            let start = fragment_index * WAL_V7_DATA_FRAGMENT_PAYLOAD_CAPACITY;
            let end = logical_batch
                .len()
                .min(start + WAL_V7_DATA_FRAGMENT_PAYLOAD_CAPACITY);
            let fragment = WalV7DataFragmentHeader {
                segment_ticket: ticket,
                fragment_index: u32::try_from(fragment_index)?,
                fragment_count: u32::try_from(fragment_count)?,
                batch_bytes: u64::try_from(logical_batch.len())?,
            };
            let body = fragment.encode_body(&logical_batch[start..end])?;
            let offset = frame_offset
                .checked_add(
                    u64::try_from(fragment_index)?
                        .checked_mul(FRAME_LEN_U64)
                        .context("test DATA frame offset overflows")?,
                )
                .context("test DATA frame offset overflows")?;
            frames.push(encode_data_frame(header_digest, offset, &body)?);
        }
        let mut hash = Sha256::new();
        hash.update(test_header().encode()?);
        hash.update(logical_batch);

        Ok((frames, hash.finalize().into()))
    }

    fn active_selection(path: &Path, anchor: ActiveBoundary) -> Result<WalV7RecoverySelection> {
        let mut file = File::open(path)?;
        let file_len = file.metadata()?.len();
        let header = WalV7Header::decode(&read_header(&mut file)?)?;
        let header_digest = header.digest()?;
        let discovery = discover_frontier_candidates(&mut file, file_len, &header_digest)?;

        select_recovery_candidate(
            &mut file,
            file_len,
            &discovery,
            WalV7RecoveryAuthority::Active {
                predecessor: header.predecessor,
                durable_anchors: vec![anchor],
            },
        )
    }

    fn read_header(file: &mut File) -> Result<[u8; WAL_V7_HEADER_LEN]> {
        file.seek(SeekFrom::Start(0))?;
        let mut bytes = [0; WAL_V7_HEADER_LEN];
        file.read_exact(&mut bytes)?;

        Ok(bytes)
    }

    fn create_nonempty_image(path: &Path) -> Result<(WalV7Header, ActiveBoundary)> {
        let batch = WalBatch {
            commit_ts: 10,
            recorded_at: RecordedAt {
                secs: 100,
                nanos: 5,
            },
            entries: vec![WalEntry::Put {
                key: b"key".to_vec(),
                value: b"value".to_vec(),
            }],
        };

        create_nonempty_image_for_batch(path, batch)
    }

    fn create_nonempty_image_for_batch(
        path: &Path,
        batch: WalBatch,
    ) -> Result<(WalV7Header, ActiveBoundary)> {
        let header = test_header();
        let header_bytes = header.encode()?;
        let header_digest = header.digest()?;
        let mut image = header_bytes.to_vec();
        let generation_zero = encode_generation_zero_frontier(header_digest)?;
        let generation_zero_digest = frame_record_digest(&generation_zero)?;
        image.extend_from_slice(&generation_zero);

        let data_offset = HEADER_LEN_U64 + FRAME_LEN_U64;
        let (first_data_frames, prefix_digest) =
            data_frames(header_digest, data_offset, 0, &batch)?;
        for frame in &first_data_frames {
            image.extend_from_slice(frame);
        }
        let data_end = data_offset
            .checked_add(
                u64::try_from(first_data_frames.len())?
                    .checked_mul(FRAME_LEN_U64)
                    .context("test DATA prefix length overflows")?,
            )
            .context("test DATA prefix end overflows")?;

        // A speculative DATA slot separates the accepted prefix from the
        // candidate certificate, so installation must relocate the marker.
        let speculative_batch = WalBatch {
            commit_ts: 20,
            recorded_at: RecordedAt {
                secs: 101,
                nanos: 0,
            },
            entries: vec![WalEntry::Put {
                key: b"later".to_vec(),
                value: b"speculative".to_vec(),
            }],
        };
        let (speculative, _) = data_frames(header_digest, data_end, 1, &speculative_batch)?;
        for frame in &speculative {
            image.extend_from_slice(frame);
        }
        let frontier = WalV7Frontier {
            generation: 1,
            ticket_end: 1,
            durable_end: data_end,
            last_commit_ts: batch.commit_ts,
            prefix_digest,
            previous_frontier_offset: HEADER_LEN_U64,
            previous_frontier_digest: generation_zero_digest,
        };
        let marker_offset = data_end
            .checked_add(
                u64::try_from(speculative.len())?
                    .checked_mul(FRAME_LEN_U64)
                    .context("test speculative suffix length overflows")?,
            )
            .context("test frontier offset overflows")?;
        let marker = encode_frontier_successor(
            frontier,
            WalV7Frontier::decode_body(
                &decode_frame_structural(&generation_zero, HEADER_LEN_U64, &header_digest)?.body,
            )?,
            HEADER_LEN_U64,
            &generation_zero_digest,
            marker_offset,
            header_digest,
        )?;
        image.extend_from_slice(&marker);
        fs::write(path, image)?;

        Ok((
            header,
            ActiveBoundary {
                timeline_id: header.timeline_id.0,
                archive_epoch_id: header.archive_epoch_id.0,
                segment_id: header.segment_id.0,
                incarnation: header.incarnation,
                wal_format: crate::pitr::manifest::PitrWalFormat::V7,
                ticket_end: 1,
                durable_end: data_end,
                last_commit_ts: batch.commit_ts,
                prefix_digest,
                wal_header_flags: 0,
                lane_id: 0,
                lane_count: 0,
            },
        ))
    }

    #[cfg(feature = "chaos-testing")]
    fn assert_active_recovery_failure_preserves_source_and_recovers_on_retry(
        failpoint: &'static str,
        expected_error: &'static str,
    ) -> Result<()> {
        let scenario = crate::chaos::failpoint::FailScenario::setup();
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let (header, anchor) = create_nonempty_image(&path)?;
        let original = fs::read(&path)?;
        let selection = active_selection(&path, anchor)?;

        crate::chaos::failpoint::cfg(failpoint, "return").map_err(anyhow::Error::msg)?;
        let attempt = install_active_recovery(&path, &selection);
        crate::chaos::failpoint::cfg(failpoint, "off").map_err(anyhow::Error::msg)?;
        let error = attempt
            .err()
            .context("Active recovery succeeded despite an injected installation failure")?;
        assert!(
            error.to_string().contains(expected_error),
            "unexpected recovery installation error: {error:#}"
        );
        assert_eq!(
            fs::read(&path)?,
            original,
            "a pre-rename installation failure must preserve the source WAL"
        );
        let temp_prefix = recovery_temp_prefix(path.file_name().context("test WAL has no name")?);
        assert!(
            fs::read_dir(&directory.0)?.all(|entry| {
                entry.is_ok_and(|entry| {
                    !entry
                        .file_name()
                        .as_encoded_bytes()
                        .starts_with(temp_prefix.as_bytes())
                })
            }),
            "failed installation cleanup must not leave a recovery image"
        );

        let recovered = recover_and_install_active(
            &path,
            WalV7RecoveryAuthority::Active {
                predecessor: header.predecessor,
                durable_anchors: vec![anchor],
            },
        )?;
        assert_eq!(recovered.installed.active_boundary, anchor);
        assert_eq!(recovered.installed.batches.len(), 1);
        assert_eq!(
            recovered.installed.batches[0].entries,
            [WalEntry::Put {
                key: b"key".to_vec(),
                value: b"value".to_vec(),
            }]
        );
        scenario.teardown();

        Ok(())
    }

    #[test]
    fn active_normalization_relocates_marker_and_is_idempotent() -> Result<()> {
        // Arrange
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let (_header, anchor) = create_nonempty_image(&path)?;
        let selection = active_selection(&path, anchor)?;
        assert_eq!(selection.candidate.frame_offset, 4 * FRAME_LEN_U64);

        // Act
        let installed = install_active_recovery(&path, &selection)?;

        // Assert
        assert_eq!(installed.active_boundary, anchor);
        assert_eq!(installed.next_ticket, 1);
        assert_eq!(installed.append_offset, 4 * FRAME_LEN_U64);
        assert_eq!(installed.frontier_offset, 3 * FRAME_LEN_U64);
        assert_eq!(installed.batches.len(), 1);
        assert_eq!(installed.seal_index, [2 * FRAME_LEN_U64]);
        assert_eq!(
            installed.last_recorded_at,
            Some(RecordedAt {
                secs: 100,
                nanos: 5
            })
        );
        assert_eq!(fs::metadata(&path)?.len(), installed.image_len);
        let expected_image_digest: [u8; 32] = Sha256::digest(fs::read(&path)?).into();
        assert_eq!(installed.image_digest(), expected_image_digest);

        let normalized = fs::read(&path)?;
        let selected_again = active_selection(&path, anchor)?;
        let second_install = install_active_recovery(&path, &selected_again)?;
        assert_eq!(fs::read(&path)?, normalized);
        assert_eq!(second_install.image_digest(), installed.image_digest());

        Ok(())
    }

    #[test]
    fn active_recovery_limit_preflight_preserves_the_source_inode() -> Result<()> {
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let (header, anchor) = create_nonempty_image(&path)?;
        let original = fs::read(&path)?;
        let original_inode = fs::metadata(&path)?.ino();
        let normalized_image_len = anchor.durable_end + FRAME_LEN_U64;

        for (max_image_len, max_seal_index_bytes, expected_error) in [
            (
                normalized_image_len - 1,
                u64::MAX,
                "normalized Active v7 WAL exceeds the configured segment limit",
            ),
            (
                MAX_WAL_FILE_SIZE,
                0,
                "normalized Active v7 seal index exceeds its configured limit",
            ),
        ] {
            let error = recover_and_install_active_with_limits(
                &path,
                WalV7RecoveryAuthority::Active {
                    predecessor: header.predecessor,
                    durable_anchors: vec![anchor],
                },
                max_image_len,
                max_seal_index_bytes,
            )
            .err()
            .context("recovery must reject limits before replacing the Active WAL")?;

            assert!(
                error.to_string().contains(expected_error),
                "recovery failed for an unexpected reason: {error:#}"
            );
            assert_eq!(fs::read(&path)?, original);
            assert_eq!(fs::metadata(&path)?.ino(), original_inode);
            assert_eq!(fs::read_dir(&directory.0)?.count(), 1);
        }

        Ok(())
    }

    #[test]
    fn active_recovery_round_trips_frontier_shaped_value_without_discovering_it() -> Result<()> {
        let directory = TestDirectory::new()?;
        let path = directory.0.join("frontier-shaped-value.wal");
        let header = test_header();
        let header_digest = header.digest()?;
        let generation_zero = encode_generation_zero_frontier(header_digest)?;
        let generation_zero_frame =
            decode_frame_structural(&generation_zero, HEADER_LEN_U64, &header_digest)?;
        let previous = WalV7Frontier::decode_body(&generation_zero_frame.body)?;
        let previous_digest = frame_record_digest(&generation_zero)?;
        let marker_shaped_value = encode_frontier_successor(
            WalV7Frontier {
                generation: 1,
                ticket_end: 1,
                durable_end: 3 * FRAME_LEN_U64,
                last_commit_ts: 10,
                prefix_digest: [0x77; 32],
                previous_frontier_offset: HEADER_LEN_U64,
                previous_frontier_digest: previous_digest,
            },
            previous,
            HEADER_LEN_U64,
            &previous_digest,
            4 * FRAME_LEN_U64,
            header_digest,
        )?;
        let batch = WalBatch {
            commit_ts: 10,
            recorded_at: RecordedAt {
                secs: 100,
                nanos: 5,
            },
            entries: vec![WalEntry::Put {
                key: b"frontier-shaped-value".to_vec(),
                value: marker_shaped_value.to_vec(),
            }],
        };
        let (header, anchor) = create_nonempty_image_for_batch(&path, batch.clone())?;

        let mut source = File::open(&path)?;
        let file_len = source.metadata()?.len();
        let discovery = discover_frontier_candidates(&mut source, file_len, &header.digest()?)?;

        assert_eq!(discovery.candidates.len(), 2);
        assert_eq!(discovery.rejected_frontier_count, 0);
        assert_eq!(
            discovery
                .candidates
                .iter()
                .map(|candidate| candidate.frame_offset)
                .collect::<Vec<_>>(),
            [file_len - FRAME_LEN_U64, HEADER_LEN_U64],
            "only the physical tail FRONTIER and codec-owned generation-zero frame are discovered"
        );

        let recovered = recover_and_install_active(
            &path,
            WalV7RecoveryAuthority::Active {
                predecessor: header.predecessor,
                durable_anchors: vec![anchor],
            },
        )?;

        assert_eq!(recovered.installed.batches, [batch]);
        assert_eq!(
            recovered.installed.batches[0].entries,
            [WalEntry::Put {
                key: b"frontier-shaped-value".to_vec(),
                value: marker_shaped_value.to_vec(),
            }]
        );

        Ok(())
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn failpoint_active_recovery_directory_sync_failure_recovers_on_retry() -> Result<()> {
        let scenario = crate::chaos::failpoint::FailScenario::setup();
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let (header, anchor) = create_nonempty_image(&path)?;
        let original = fs::read(&path)?;
        let selection = active_selection(&path, anchor)?;

        crate::chaos::failpoint::cfg("wal_v7.recovery.before_directory_sync", "return")
            .map_err(anyhow::Error::msg)?;
        let error = install_active_recovery(&path, &selection)
            .err()
            .context("Active recovery succeeded despite an injected directory-sync failure")?;
        crate::chaos::failpoint::cfg("wal_v7.recovery.before_directory_sync", "off")
            .map_err(anyhow::Error::msg)?;

        assert!(
            error
                .to_string()
                .contains("injected Active v7 recovery directory sync failure"),
            "unexpected recovery installation error: {error:#}"
        );
        let replaced = fs::read(&path)?;
        assert_ne!(
            replaced, original,
            "rename should have installed the normalized image"
        );
        let temp_prefix = recovery_temp_prefix(path.file_name().context("test WAL has no name")?);
        assert!(
            fs::read_dir(&directory.0)?.all(|entry| {
                entry.is_ok_and(|entry| {
                    !entry
                        .file_name()
                        .as_encoded_bytes()
                        .starts_with(temp_prefix.as_bytes())
                })
            }),
            "failed installation cleanup must not leave a recovery image"
        );

        let recovered = recover_and_install_active(
            &path,
            WalV7RecoveryAuthority::Active {
                predecessor: header.predecessor,
                durable_anchors: vec![anchor],
            },
        )?;
        assert_eq!(recovered.installed.active_boundary, anchor);
        assert_eq!(recovered.installed.batches.len(), 1);
        assert_eq!(
            recovered.installed.batches[0].entries,
            [WalEntry::Put {
                key: b"key".to_vec(),
                value: b"value".to_vec(),
            }]
        );
        scenario.teardown();

        Ok(())
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn failpoint_active_recovery_temp_sync_failure_recovers_on_retry() -> Result<()> {
        let scenario = crate::chaos::failpoint::FailScenario::setup();
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let (header, anchor) = create_nonempty_image(&path)?;
        let original = fs::read(&path)?;
        let selection = active_selection(&path, anchor)?;

        crate::chaos::failpoint::cfg("wal_v7.recovery.before_temp_sync", "return")
            .map_err(anyhow::Error::msg)?;
        let error = install_active_recovery(&path, &selection)
            .err()
            .context("Active recovery succeeded despite an injected image-sync failure")?;
        crate::chaos::failpoint::cfg("wal_v7.recovery.before_temp_sync", "off")
            .map_err(anyhow::Error::msg)?;

        assert!(
            error
                .to_string()
                .contains("injected Active v7 recovery image sync failure"),
            "unexpected recovery installation error: {error:#}"
        );
        assert_eq!(
            fs::read(&path)?,
            original,
            "failure before syncing the temporary image must preserve the source WAL"
        );
        let temp_prefix = recovery_temp_prefix(path.file_name().context("test WAL has no name")?);
        assert!(
            fs::read_dir(&directory.0)?.all(|entry| {
                entry.is_ok_and(|entry| {
                    !entry
                        .file_name()
                        .as_encoded_bytes()
                        .starts_with(temp_prefix.as_bytes())
                })
            }),
            "failed installation cleanup must not leave a recovery image"
        );

        let recovered = recover_and_install_active(
            &path,
            WalV7RecoveryAuthority::Active {
                predecessor: header.predecessor,
                durable_anchors: vec![anchor],
            },
        )?;
        assert_eq!(recovered.installed.active_boundary, anchor);
        assert_eq!(recovered.installed.batches.len(), 1);
        assert_eq!(
            recovered.installed.batches[0].entries,
            [WalEntry::Put {
                key: b"key".to_vec(),
                value: b"value".to_vec(),
            }]
        );
        scenario.teardown();

        Ok(())
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn failpoint_active_recovery_partial_temp_image_failure_recovers_on_retry() -> Result<()> {
        assert_active_recovery_failure_preserves_source_and_recovers_on_retry(
            "wal_v7.recovery.after_temp_header_write",
            "injected Active v7 recovery temporary image write failure",
        )
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn failpoint_active_recovery_rename_failure_recovers_on_retry() -> Result<()> {
        assert_active_recovery_failure_preserves_source_and_recovers_on_retry(
            "wal_v7.recovery.before_rename",
            "injected Active v7 recovery rename failure",
        )
    }

    #[test]
    fn active_recovery_coordinator_selects_and_installs_from_manifest_authority() -> Result<()> {
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let (header, anchor) = create_nonempty_image(&path)?;

        let mut recovered = recover_and_install_active(
            &path,
            WalV7RecoveryAuthority::Active {
                predecessor: header.predecessor,
                durable_anchors: vec![anchor],
            },
        )?;

        assert_eq!(recovered.selection.kind, WalV7RecoveryKind::Active);
        assert_eq!(recovered.selection.active_boundary, anchor);
        assert_eq!(recovered.installed.active_boundary, anchor);
        assert_eq!(recovered.installed.next_ticket, 1);
        assert_eq!(recovered.installed.batches.len(), 1);
        assert_eq!(
            recovered.installed.batches[0].entries,
            [WalEntry::Put {
                key: b"key".to_vec(),
                value: b"value".to_vec(),
            }]
        );
        assert_eq!(fs::metadata(&path)?.len(), recovered.installed.image_len);

        let seed = recovered.installed.runtime_seed()?;
        assert_eq!(seed.data_start, 2 * FRAME_LEN_U64);
        assert_eq!(seed.append_offset, recovered.installed.image_len);
        assert_eq!(seed.next_ticket, 1);
        assert_eq!(seed.frontier_cursor.frontier, recovered.installed.frontier);
        assert_eq!(
            seed.frontier_cursor.frame_offset,
            recovered.installed.frontier_offset
        );
        assert_eq!(
            seed.frontier_cursor.frame_digest,
            recovered.installed.frontier_digest
        );
        recovered.installed.append_offset += FRAME_LEN_U64;
        assert!(recovered.installed.runtime_seed().is_err());

        Ok(())
    }

    fn create_sealing_image(
        path: &Path,
    ) -> Result<(WalV7Header, crate::pitr::manifest::ImmutableBoundary)> {
        let (header, active_boundary) = create_nonempty_image(path)?;
        let active = recover_and_install_active(
            path,
            WalV7RecoveryAuthority::Active {
                predecessor: header.predecessor,
                durable_anchors: vec![active_boundary],
            },
        )?;
        let boundary = crate::pitr::manifest::ImmutableBoundary {
            active: active_boundary,
            sealed_end: active.installed.image_len,
            terminal_frontier_digest: active.installed.frontier_digest,
            wal_digest: active.installed.image_digest(),
        };

        Ok((header, boundary))
    }

    #[test]
    fn sealing_recovery_preserves_the_exact_immutable_image() -> Result<()> {
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let (header, boundary) = create_sealing_image(&path)?;
        let original = fs::read(&path)?;
        let original_inode = fs::metadata(&path)?.ino();

        let recovered = recover_sealing_active_with_limits(
            &path,
            header.predecessor,
            boundary,
            MAX_WAL_FILE_SIZE,
            u64::MAX,
        )?;

        assert_eq!(recovered.selection.kind, WalV7RecoveryKind::Immutable);
        assert_eq!(recovered.installed.active_boundary, boundary.active);
        assert_eq!(recovered.installed.image_len, boundary.sealed_end);
        assert_eq!(recovered.installed.image_digest(), boundary.wal_digest);
        assert_eq!(
            recovered.installed.frontier_digest,
            boundary.terminal_frontier_digest
        );
        assert_ne!(
            recovered.installed.installed_ino, original_inode,
            "strict Sealing recovery must install a fresh inode even at exact length"
        );
        assert_eq!(fs::read(&path)?, original);
        recovered.installed.runtime_seed()?;

        Ok(())
    }

    #[test]
    fn sealing_recovery_accepts_the_canonical_empty_image() -> Result<()> {
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let header = test_header();
        let empty = create_empty_active_image(&path, header)?;
        let boundary = crate::pitr::manifest::ImmutableBoundary {
            active: empty.active_boundary,
            sealed_end: empty.image_len,
            terminal_frontier_digest: empty.frontier_digest,
            wal_digest: empty.image_digest(),
        };
        let original = fs::read(&path)?;

        let recovered = recover_sealing_active_with_limits(
            &path,
            header.predecessor,
            boundary,
            MAX_WAL_FILE_SIZE,
            u64::MAX,
        )?;

        assert!(recovered.installed.batches.is_empty());
        assert_eq!(recovered.installed.next_ticket, 0);
        assert_eq!(recovered.installed.image_digest(), boundary.wal_digest);
        assert_eq!(fs::read(&path)?, original);

        Ok(())
    }

    #[test]
    fn sealing_recovery_discards_only_a_suffix_after_full_validation() -> Result<()> {
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let (header, boundary) = create_sealing_image(&path)?;
        let original = fs::read(&path)?;
        let original_inode = fs::metadata(&path)?.ino();
        let mut with_suffix = original.clone();
        with_suffix.extend_from_slice(&[0xA5; 37]);
        fs::write(&path, &with_suffix)?;

        let recovered = recover_sealing_active_with_limits(
            &path,
            header.predecessor,
            boundary,
            MAX_WAL_FILE_SIZE,
            u64::MAX,
        )?;

        assert_eq!(fs::read(&path)?, original);
        assert_ne!(recovered.installed.installed_ino, original_inode);

        Ok(())
    }

    #[test]
    fn sealing_recovery_accepts_a_matching_existing_sidecar() -> Result<()> {
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let (header, boundary) = create_sealing_image(&path)?;
        let mut source = File::open(&path)?;
        let (_, bytes) = crate::pitr::seal::build_v7_seal_from_reader(
            &mut source,
            boundary.sealed_end,
            boundary.active,
            header.predecessor,
        )?;
        let seal_path = path.with_extension("seal");
        fs::write(&seal_path, &bytes)?;
        let original_inode = source.metadata()?.ino();
        drop(source);

        let recovered = recover_sealing_active_with_limits(
            &path,
            header.predecessor,
            boundary,
            MAX_WAL_FILE_SIZE,
            u64::MAX,
        )?;

        assert_eq!(recovered.installed.image_digest(), boundary.wal_digest);
        assert_ne!(recovered.installed.installed_ino, original_inode);
        assert_eq!(fs::read(&seal_path)?, bytes);

        Ok(())
    }

    #[test]
    fn sealing_recovery_rejects_conflicting_sidecars_before_replacing_wal() -> Result<()> {
        for case in ["magic", "crc", "format", "header", "boundary", "index"] {
            let directory = TestDirectory::new()?;
            let path = directory.0.join("active.wal");
            let (header, boundary) = create_sealing_image(&path)?;
            let original = fs::read(&path)?;
            let original_inode = fs::metadata(&path)?.ino();
            let mut source = File::open(&path)?;
            let (mut seal, mut bytes) = crate::pitr::seal::build_v7_seal_from_reader(
                &mut source,
                boundary.sealed_end,
                boundary.active,
                header.predecessor,
            )?;
            drop(source);
            match case {
                "magic" => bytes[0] ^= 1,
                "crc" => bytes[316] ^= 1,
                "format" => bytes = b"TKVSEAL1".to_vec(),
                "header" => {
                    seal.header.predecessor = ChainAnchor::Segment(crate::pitr::SegmentAnchor {
                        segment_id: SegmentId(0),
                        wal_digest: [4; 32],
                        seal_digest: [5; 32],
                    });
                    bytes = seal.encode()?;
                }
                "boundary" => {
                    seal.boundary.wal_digest[0] ^= 1;
                    bytes = seal.encode()?;
                }
                "index" => {
                    seal.entries[0].recorded_at.secs += 1;
                    bytes = seal.encode()?;
                }
                _ => unreachable!(),
            }
            let seal_path = path.with_extension("seal");
            fs::write(&seal_path, &bytes)?;

            assert!(
                recover_sealing_active_with_limits(
                    &path,
                    header.predecessor,
                    boundary,
                    MAX_WAL_FILE_SIZE,
                    u64::MAX,
                )
                .is_err(),
                "Sealing recovery accepted the {case} sidecar conflict"
            );
            assert_eq!(fs::read(&path)?, original, "case={case}");
            assert_eq!(fs::metadata(&path)?.ino(), original_inode, "case={case}");
            assert_eq!(fs::read(&seal_path)?, bytes, "case={case}");
            assert_eq!(fs::read_dir(&directory.0)?.count(), 2, "case={case}");
        }

        Ok(())
    }

    #[test]
    fn failed_immutable_image_install_keeps_the_canonical_inode() -> Result<()> {
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        create_nonempty_image(&path)?;
        let original = fs::read(&path)?;
        let original_inode = fs::metadata(&path)?.ino();
        let mut source = OpenOptions::new().read(true).open(&path)?;
        let source_len = source.metadata()?.len();

        let error =
            install_exact_v7_recovery_image(&path, &mut source, source_len, source_len, [0; 32])
                .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("differs from its Sealing digest")
        );
        assert_eq!(fs::read(&path)?, original);
        assert_eq!(fs::metadata(&path)?.ino(), original_inode);
        assert_eq!(fs::read_dir(&directory.0)?.count(), 1);

        Ok(())
    }

    #[test]
    fn sealing_recovery_rejects_corruption_without_mutating_the_source() -> Result<()> {
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let (header, mut boundary) = create_sealing_image(&path)?;
        let mut corrupted = fs::read(&path)?;
        corrupted[2 * WAL_V7_FRAME_LEN + 64] ^= 1;
        boundary.wal_digest = Sha256::digest(&corrupted).into();
        let original_inode = fs::metadata(&path)?.ino();
        fs::write(&path, &corrupted)?;

        assert!(
            recover_sealing_active_with_limits(
                &path,
                header.predecessor,
                boundary,
                MAX_WAL_FILE_SIZE,
                u64::MAX,
            )
            .is_err()
        );
        assert_eq!(fs::read(&path)?, corrupted);
        assert_eq!(fs::metadata(&path)?.ino(), original_inode);
        assert_eq!(fs::read_dir(&directory.0)?.count(), 1);

        Ok(())
    }

    #[test]
    fn runtime_seed_resumes_hashes_from_the_normalized_image() -> Result<()> {
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let (header, anchor) = create_nonempty_image(&path)?;
        let source_image = fs::read(&path)?;
        let selection = active_selection(&path, anchor)?;
        let installed = install_active_recovery(&path, &selection)?;
        let normalized_image = fs::read(&path)?;
        assert!(normalized_image.len() < source_image.len());

        let mut seed = installed.runtime_seed()?;
        assert_eq!(seed.metadata.physical_hashed_end, installed.image_len);
        assert_eq!(seed.metadata.last_recorded_at, installed.last_recorded_at);
        let next_batch = WalBatch {
            commit_ts: 20,
            recorded_at: RecordedAt {
                secs: 101,
                nanos: 0,
            },
            entries: vec![WalEntry::Put {
                key: b"next".to_vec(),
                value: b"accepted".to_vec(),
            }],
        };
        let next_logical = encode_logical_batch(seed.next_ticket, &next_batch, LIVE_WAL_V5_LIMITS)?;
        seed.metadata.logical_hasher.update(&next_logical);
        let mut expected_logical = Sha256::new();
        expected_logical.update(header.encode()?);
        expected_logical.update(encode_logical_batch(
            0,
            &installed.batches[0],
            LIVE_WAL_V5_LIMITS,
        )?);
        expected_logical.update(next_logical);
        assert_eq!(
            seed.metadata.logical_hasher.finalize(),
            expected_logical.finalize()
        );

        let (next_frames, _) = data_frames(
            header.digest()?,
            seed.append_offset,
            seed.next_ticket,
            &next_batch,
        )?;
        let mut expected_physical = normalized_image;
        for frame in next_frames {
            seed.metadata.physical_hasher.update(frame);
            expected_physical.extend_from_slice(&frame);
        }
        assert_eq!(
            seed.metadata.physical_hasher.finalize(),
            Sha256::digest(expected_physical)
        );

        Ok(())
    }

    #[test]
    fn runtime_seed_rejects_inconsistent_installed_metadata() -> Result<()> {
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let (_header, anchor) = create_nonempty_image(&path)?;
        let selection = active_selection(&path, anchor)?;
        let mut installed = install_active_recovery(&path, &selection)?;
        let normalized_image = fs::read(&path)?;

        let recovered_logical_hasher = installed.logical_hasher.clone();
        installed.logical_hasher.update(b"unaccepted suffix");
        assert!(installed.runtime_seed().is_err());
        installed.logical_hasher = recovered_logical_hasher;

        let last_recorded_at = installed.last_recorded_at;
        for invalid_recorded_at in [None, Some(RecordedAt { secs: 99, nanos: 0 })] {
            installed.last_recorded_at = invalid_recorded_at;
            assert!(installed.runtime_seed().is_err());
        }
        installed.last_recorded_at = last_recorded_at;

        let first_data_offset = installed.seal_index[0];
        for invalid_data_offset in [
            HEADER_LEN_U64,
            first_data_offset + 1,
            installed.frontier_offset,
            installed.append_offset,
        ] {
            installed.seal_index[0] = invalid_data_offset;
            assert!(installed.runtime_seed().is_err());
        }
        installed.seal_index[0] = first_data_offset;
        assert!(installed.runtime_seed().is_ok());
        assert_eq!(fs::read(&path)?, normalized_image);

        Ok(())
    }

    #[test]
    fn active_recovery_coordinator_rejects_wrong_manifest_predecessor_without_mutation()
    -> Result<()> {
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let (header, anchor) = create_nonempty_image(&path)?;
        let original = fs::read(&path)?;
        let wrong_predecessor = ChainAnchor::Genesis {
            archive_epoch_id: ArchiveEpochId([9; 16]),
        };
        assert_ne!(wrong_predecessor, header.predecessor);

        let error = recover_and_install_active(
            &path,
            WalV7RecoveryAuthority::Active {
                predecessor: wrong_predecessor,
                durable_anchors: vec![anchor],
            },
        )
        .err()
        .context("Active recovery accepted the wrong manifest predecessor")?;

        assert!(error.to_string().contains("authoritative segment identity"));
        assert_eq!(fs::read(&path)?, original);

        Ok(())
    }

    #[test]
    fn active_normalization_cleans_only_its_stale_recovery_images() -> Result<()> {
        // Arrange
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let (_header, anchor) = create_nonempty_image(&path)?;
        let selection = active_selection(&path, anchor)?;
        let prefix = recovery_temp_prefix(path.file_name().context("test WAL has no name")?);
        let stale_image = directory.0.join(format!("{prefix}123-456"));
        fs::write(&stale_image, [0; 4096])?;

        let other_prefix = recovery_temp_prefix(OsStr::new("other.wal"));
        let other_image = directory.0.join(format!("{other_prefix}123-456"));
        fs::write(&other_image, [0; 4096])?;

        // Act
        install_active_recovery(&path, &selection)?;

        // Assert
        assert!(!stale_image.exists());
        assert!(other_image.exists());

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn stale_recovery_cleanup_requires_sync_on_empty_retry() -> Result<()> {
        let directory = TestDirectory::new()?;
        let prefix = recovery_temp_prefix(OsStr::new("active.wal"));
        let stale_image = directory.0.join(format!("{prefix}123-456"));
        fs::write(&stale_image, b"partial")?;
        // Linux rejects fsync on this descriptor, allowing the unlink to
        // succeed while the required directory barrier fails.
        let unsyncable = File::open("/dev/null")?;

        let first_error =
            cleanup_stale_recovery_images(&directory.0, &unsyncable, &prefix).unwrap_err();
        assert!(!stale_image.exists());
        assert!(first_error.to_string().contains("sync directory"));

        let retry_error =
            cleanup_stale_recovery_images(&directory.0, &unsyncable, &prefix).unwrap_err();
        assert!(retry_error.to_string().contains("sync directory"));

        let parent_dir = File::open(&directory.0)?;
        cleanup_stale_recovery_images(&directory.0, &parent_dir, &prefix)?;

        Ok(())
    }

    #[test]
    fn failed_recovery_image_cleanup_is_idempotent() -> Result<()> {
        let directory = TestDirectory::new()?;
        let parent_dir = File::open(&directory.0)?;
        let temp_path = directory.0.join("partial-recovery-image");
        fs::write(&temp_path, b"partial")?;

        cleanup_failed_recovery_image(&temp_path, &parent_dir)?;
        cleanup_failed_recovery_image(&temp_path, &parent_dir)?;

        assert!(!temp_path.exists());

        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn active_normalization_supports_non_utf8_paths() -> Result<()> {
        use std::{ffi::OsString, os::unix::ffi::OsStringExt};

        // Arrange
        let directory = TestDirectory::new()?;
        let path = directory
            .0
            .join(OsString::from_vec(b"active-\xff.wal".to_vec()));
        let (_header, anchor) = create_nonempty_image(&path)?;
        let selection = active_selection(&path, anchor)?;

        // Act
        let installed = install_active_recovery(&path, &selection)?;

        // Assert
        assert!(path.file_name().is_some_and(|name| name.to_str().is_none()));
        assert_eq!(fs::metadata(&path)?.len(), installed.image_len);

        Ok(())
    }

    #[test]
    fn active_normalization_rebuilds_fragmented_batches() -> Result<()> {
        // Arrange
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let value = vec![b'x'; 8 * 1024];
        let batch = WalBatch {
            commit_ts: 10,
            recorded_at: RecordedAt {
                secs: 100,
                nanos: 5,
            },
            entries: vec![WalEntry::Put {
                key: b"large".to_vec(),
                value: value.clone(),
            }],
        };
        let (_header, anchor) = create_nonempty_image_for_batch(&path, batch)?;
        let selection = active_selection(&path, anchor)?;

        // Act
        let installed = install_active_recovery(&path, &selection)?;

        // Assert
        assert_eq!(installed.next_ticket, 1);
        assert_eq!(installed.batches.len(), 1);
        assert_eq!(
            installed.batches[0].entries,
            [WalEntry::Put {
                key: b"large".to_vec(),
                value,
            }]
        );
        assert_eq!(installed.seal_index, [2 * FRAME_LEN_U64]);
        let logical_digest: [u8; 32] = installed.logical_hasher.clone().finalize().into();
        assert_eq!(logical_digest, anchor.prefix_digest);
        let retained_wal_bytes = installed.image_len - 2 * FRAME_LEN_U64;
        let recovered_charge = installed.recovered_resource_charge()?;
        assert_eq!(
            recovered_charge,
            WalV7ResourceCharge {
                logical_wal_bytes: retained_wal_bytes,
                source_spool_bytes: retained_wal_bytes,
                seal_index_bytes: std::mem::size_of::<u64>() as u64,
                ..WalV7ResourceCharge::default()
            }
        );
        let ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: retained_wal_bytes,
            max_source_spool_bytes: retained_wal_bytes,
            max_recovery_workspace_bytes: 0,
            max_buffer_memory_bytes: 0,
            max_seal_index_bytes: std::mem::size_of::<u64>() as u64,
        })?;
        let reservation = installed
            .reserve_recovered_resources(&ledger)?
            .context("nonempty installed WAL returned no resource reservation")?;
        assert_eq!(ledger.snapshot(), recovered_charge);
        drop(reservation);
        assert_eq!(ledger.snapshot(), WalV7ResourceCharge::default());
        for limits in [
            WalV7ResourceLimits {
                max_logical_wal_bytes: retained_wal_bytes - 1,
                max_source_spool_bytes: retained_wal_bytes,
                max_recovery_workspace_bytes: 0,
                max_buffer_memory_bytes: 0,
                max_seal_index_bytes: std::mem::size_of::<u64>() as u64,
            },
            WalV7ResourceLimits {
                max_logical_wal_bytes: retained_wal_bytes,
                max_source_spool_bytes: retained_wal_bytes - 1,
                max_recovery_workspace_bytes: 0,
                max_buffer_memory_bytes: 0,
                max_seal_index_bytes: std::mem::size_of::<u64>() as u64,
            },
        ] {
            let undersized_ledger = WalV7ResourceLedger::new(limits)?;
            assert!(
                installed
                    .reserve_recovered_resources(&undersized_ledger)
                    .is_err()
            );
            assert_eq!(undersized_ledger.snapshot(), WalV7ResourceCharge::default());
        }

        Ok(())
    }

    #[test]
    fn empty_active_normalization_preserves_generation_zero_only() -> Result<()> {
        // Arrange
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let header = test_header();
        let header_bytes = header.encode()?;
        let header_digest = header.digest()?;
        let mut image = header_bytes.to_vec();
        image.extend_from_slice(&encode_generation_zero_frontier(header_digest)?);
        image.extend_from_slice(&[0; WAL_V7_FRAME_LEN]);
        fs::write(&path, image)?;
        let anchor = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V7,
            ticket_end: 0,
            durable_end: HEADER_LEN_U64,
            last_commit_ts: 0,
            prefix_digest: header_digest,
            wal_header_flags: 0,
            lane_id: 0,
            lane_count: 0,
        };
        let selection = active_selection(&path, anchor)?;

        // Act
        let installed = install_active_recovery(&path, &selection)?;

        // Assert
        assert_eq!(installed.image_len, HEADER_LEN_U64 + FRAME_LEN_U64);
        assert_eq!(installed.frontier_offset, HEADER_LEN_U64);
        assert_eq!(installed.next_ticket, 0);
        assert!(installed.batches.is_empty());
        assert!(installed.seal_index.is_empty());
        assert_eq!(fs::read(&path)?.len(), installed.image_len as usize);
        let seed = installed.runtime_seed()?;
        assert_eq!(seed.data_start, 2 * FRAME_LEN_U64);
        assert_eq!(seed.append_offset, 2 * FRAME_LEN_U64);
        assert_eq!(seed.next_ticket, 0);
        assert_eq!(seed.frontier_cursor.frontier, installed.frontier);
        assert_eq!(seed.frontier_cursor.frame_offset, HEADER_LEN_U64);
        assert_eq!(seed.frontier_cursor.frame_digest, installed.frontier_digest);
        let logical_digest: [u8; 32] = seed.metadata.logical_hasher.clone().finalize().into();
        let physical_digest: [u8; 32] = seed.metadata.physical_hasher.clone().finalize().into();
        assert_eq!(logical_digest, header_digest);
        assert_eq!(physical_digest, installed.image_digest());
        assert_eq!(seed.metadata.physical_hashed_end, installed.image_len);
        assert_eq!(seed.metadata.last_recorded_at, None);
        assert_eq!(
            installed.recovered_resource_charge()?,
            WalV7ResourceCharge::default()
        );
        let empty_ledger = WalV7ResourceLedger::new(WalV7ResourceLimits {
            max_logical_wal_bytes: 1,
            max_source_spool_bytes: 1,
            max_recovery_workspace_bytes: 0,
            max_buffer_memory_bytes: 0,
            max_seal_index_bytes: 0,
        })?;
        assert!(
            installed
                .reserve_recovered_resources(&empty_ledger)?
                .is_none()
        );
        assert_eq!(empty_ledger.snapshot(), WalV7ResourceCharge::default());

        Ok(())
    }

    #[test]
    fn immutable_selection_cannot_be_normalized() -> Result<()> {
        let directory = TestDirectory::new()?;
        let path = directory.0.join("active.wal");
        let (_header, anchor) = create_nonempty_image(&path)?;
        let original = fs::read(&path)?;
        let mut selection = active_selection(&path, anchor)?;
        selection.kind = WalV7RecoveryKind::Immutable;
        let error = install_active_recovery(&path, &selection)
            .err()
            .context("Immutable selection was normalized")?;
        assert!(error.to_string().contains("cannot be normalized"));
        assert_eq!(fs::read(&path)?, original);

        Ok(())
    }
}
