//! Active v8 FRONTIER discovery and logical-prefix verification.
//!
//! Candidate discovery walks aligned physical frame slots without depending on
//! DATA parsing. Verification then scans the covered prefix in physical order,
//! validates every retained FRONTIER as one chain, and independently folds the
//! canonical logical batch digests.

use std::io::{Read, Seek, SeekFrom};

use anyhow::{Context, Result, ensure};

use crate::pitr::{
    RecordedAt, WalBatch, WalV5Limits, decode_wal_entry_stream, manifest::ActiveBoundary,
};

use super::{
    WAL_V8_HEADER_LEN as HEADER_LEN,
    codec::{
        WAL_V8_LOGICAL_BATCH_HEADER_LEN, WalV8DataFragmentHeader, WalV8FrameKind, WalV8Frontier,
        WalV8Header, WalV8LogicalBatchHeader, WalV8PackedDataHeader, decode_frame_structural,
        decode_frontier_successor, encode_generation_zero_frontier, frame_record_digest,
        is_frontier_frame_header,
    },
    digest::{self, WalV8Digest, WalV8EntryHasher},
};

use super::codec::WAL_V8_FRAME_LEN as FRAME_LEN;

use crate::wal::MAX_WAL_FILE_SIZE;

const FRAME_LEN_U64: u64 = FRAME_LEN as u64;
const HEADER_LEN_U64: u64 = HEADER_LEN as u64;
const DISCOVERY_BATCH_FRAMES: usize = 64;
const MAX_REJECTED_CANDIDATE_DIAGNOSTICS: usize = 64;
const MAX_REJECTION_REASON_CHARS: usize = 192;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct WalV8FrontierCandidate {
    pub(crate) frame_offset: u64,
    pub(crate) frontier: WalV8Frontier,
    pub(crate) frame_digest: [u8; 32],
}

/// A frame whose header claims FRONTIER but whose envelope is invalid or torn.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct WalV8RejectedFrontier {
    pub(crate) frame_offset: u64,
    /// End of the available frame bytes, which may be before a full frame end.
    pub(crate) frame_end: u64,
    pub(crate) reason: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct WalV8FrontierDiscovery {
    /// Structural candidates in descending physical-offset order.
    pub(crate) candidates: Vec<WalV8FrontierCandidate>,
    /// A bounded sample in descending physical-offset order.
    pub(crate) rejected_frontiers: Vec<WalV8RejectedFrontier>,
    pub(crate) rejected_frontier_count: u64,
    pub(crate) scanned_frame_count: u64,
    pub(crate) incomplete_tail_bytes: u64,
}

impl WalV8FrontierDiscovery {
    fn reject(
        &mut self,
        frame_offset: u64,
        frame_end: u64,
        reason: impl std::fmt::Display,
    ) -> Result<()> {
        self.rejected_frontier_count = self
            .rejected_frontier_count
            .checked_add(1)
            .context("v8 rejected FRONTIER count overflows")?;
        if self.rejected_frontiers.len() < MAX_REJECTED_CANDIDATE_DIAGNOSTICS {
            self.rejected_frontiers
                .try_reserve(1)
                .context("reserve v8 rejected FRONTIER diagnostic")?;
            self.rejected_frontiers.push(WalV8RejectedFrontier {
                frame_offset,
                frame_end,
                reason: reason
                    .to_string()
                    .chars()
                    .take(MAX_REJECTION_REASON_CHARS)
                    .collect(),
            });
        }

        Ok(())
    }
}

/// A structurally valid newer marker that failed prefix or chain validation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct WalV8RejectedCandidate {
    pub(crate) frame_offset: u64,
    pub(crate) durable_end: u64,
    pub(crate) ticket_end: u64,
    pub(crate) reason: String,
}

/// Bounded diagnostics for a fallback from rejected newer markers.
///
/// Structurally rejected marker-shaped frames are separate from verified
/// candidates; they do not prove that a durability boundary existed.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct WalV8RecoveryDiagnostics {
    pub(crate) rejected_newer_candidate_count: u64,
    pub(crate) rejected_newer_candidates: Vec<WalV8RejectedCandidate>,
    /// Bounded sample of later aligned frames whose headers claim FRONTIER.
    pub(crate) rejected_newer_frontiers: Vec<WalV8RejectedFrontier>,
    /// The bounded sample might omit additional later rejected frames.
    pub(crate) rejected_newer_frontiers_may_be_truncated: bool,
    /// Original byte range replaced during normalization, when fallback was
    /// required. The accepted marker itself may lie inside this range.
    pub(crate) discarded_physical_tail: Option<(u64, u64)>,
}

pub(crate) const WAL_V8_PREFIX_CHECKPOINT_BYTES: usize = std::mem::size_of::<PrefixCheckpoint>();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct PrefixCheckpoint {
    data_start: u64,
    data_end: u64,
    packed_record_index: Option<u16>,
    last_commit_ts: u64,
    recorded_at: Option<RecordedAt>,
    prefix_digest: WalV8Digest,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct PrefixFrontier {
    frame_offset: u64,
    frontier: WalV8Frontier,
    frame_digest: [u8; 32],
}

/// An Active candidate validated against its entire covered prefix and all
/// supplied hard anchors. `batches` is truncated to the accepted ticket end
/// when materialized replay is requested. Installed Active recovery instead
/// retains a compact ticket index and streams decoded batches into the
/// memtable.
pub(crate) struct WalV8RecoverySelection {
    pub(crate) header: crate::wal::v9::WalEmbeddedHeader,
    pub(crate) header_bytes: [u8; HEADER_LEN],
    pub(crate) physical_header_digest: [u8; 32],
    pub(crate) initial_prefix_digest: WalV8Digest,
    pub(crate) candidate: WalV8FrontierCandidate,
    pub(crate) active_boundary: ActiveBoundary,
    pub(crate) diagnostics: WalV8RecoveryDiagnostics,
    pub(crate) hard_anchors: Vec<ActiveBoundary>,
    pub(crate) batches: Vec<WalBatch>,
    pub(crate) last_frontier: WalV8Frontier,
    pub(crate) last_frontier_offset: u64,
    pub(crate) last_frontier_digest: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WalV8SealTicket {
    pub(crate) first_data_offset: u64,
    pub(crate) data_end: u64,
    pub(crate) packed_record_index: Option<u16>,
    pub(crate) commit_ts: u64,
    pub(crate) recorded_at: RecordedAt,
}

/// Strictly verified terminal boundary plus compact metadata for seal indexing.
/// It intentionally does not retain decoded key/value batches.
pub(crate) struct WalV8SealSelection {
    pub(crate) header: WalV8Header,
    pub(crate) candidate: WalV8FrontierCandidate,
    pub(crate) active_boundary: ActiveBoundary,
    pub(crate) tickets: Vec<WalV8SealTicket>,
}

#[derive(Clone, Copy)]
enum SelectionPayload {
    RecoveryBatches,
    RecoveryIndex,
    ValidationOnly,
    SealIndex,
}

/// Find structurally valid FRONTIER frames by scanning every aligned slot from
/// the physical tail. Corrupt DATA, holes, and zero-filled frames do not stop
/// discovery because FRONTIER candidates are independent recovery certificates.
pub(crate) fn discover_frontier_candidates<R: Read + Seek>(
    reader: &mut R,
    file_len: u64,
    physical_header_digest: &[u8; 32],
    initial_prefix_digest: &WalV8Digest,
) -> Result<WalV8FrontierDiscovery> {
    ensure!(
        file_len >= HEADER_LEN_U64,
        "v8 WAL is shorter than its immutable header"
    );
    ensure!(
        file_len <= MAX_WAL_FILE_SIZE,
        "v8 WAL exceeds the maximum recovery size"
    );

    let complete_end = file_len - file_len % FRAME_LEN_U64;
    let mut discovery = WalV8FrontierDiscovery {
        incomplete_tail_bytes: file_len - complete_end,
        ..WalV8FrontierDiscovery::default()
    };
    // The final partial frame is not an acceptable candidate. If its complete
    // magic and kind still claim FRONTIER, retain that evidence separately.
    const FRONTIER_CLAIM_LEN: u64 = 12;
    if complete_end >= HEADER_LEN_U64 && discovery.incomplete_tail_bytes >= FRONTIER_CLAIM_LEN {
        let mut header = [0; FRONTIER_CLAIM_LEN as usize];
        reader
            .seek(SeekFrom::Start(complete_end))
            .context("seek partial v8 WAL frame during discovery")?;
        reader
            .read_exact(&mut header)
            .context("read partial v8 WAL frame header during discovery")?;
        if is_frontier_frame_header(&header) {
            discovery.reject(
                complete_end,
                file_len,
                format!(
                    "truncated v8 FRONTIER frame: {} of {FRAME_LEN_U64} bytes",
                    discovery.incomplete_tail_bytes
                ),
            )?;
        }
    }
    let Some(mut last_offset) = complete_end.checked_sub(FRAME_LEN_U64) else {
        return Ok(discovery);
    };
    if last_offset < HEADER_LEN_U64 {
        return Ok(discovery);
    }

    loop {
        let available = (last_offset - HEADER_LEN_U64) / FRAME_LEN_U64 + 1;
        let count = available.min(DISCOVERY_BATCH_FRAMES as u64);
        let bytes_len = usize::try_from(
            count
                .checked_mul(FRAME_LEN_U64)
                .context("v8 discovery batch length overflows")?,
        )?;
        let first_offset = last_offset
            .checked_add(FRAME_LEN_U64)
            .and_then(|end| end.checked_sub(bytes_len as u64))
            .context("v8 discovery batch offset overflows")?;
        let mut bytes = vec![0; bytes_len];
        reader
            .seek(SeekFrom::Start(first_offset))
            .with_context(|| format!("seek v8 WAL to {first_offset} during discovery"))?;
        reader
            .read_exact(&mut bytes)
            .with_context(|| format!("read v8 WAL discovery frames at {first_offset}"))?;

        for frame_index in (0..usize::try_from(count)?).rev() {
            discovery.scanned_frame_count = discovery
                .scanned_frame_count
                .checked_add(1)
                .context("v8 discovery frame count overflows")?;
            let start = frame_index
                .checked_mul(FRAME_LEN)
                .context("v8 discovery frame index overflows")?;
            let frame_bytes = &bytes[start..start + FRAME_LEN];
            if !is_frontier_frame_header(frame_bytes) {
                continue;
            }

            let frame_offset = first_offset
                .checked_add(u64::try_from(start)?)
                .context("v8 discovered frame offset overflows")?;
            match decode_frame_structural(
                frame_bytes,
                frame_offset,
                physical_header_digest,
                initial_prefix_digest,
            ) {
                Ok(frame) if frame.kind == WalV8FrameKind::Frontier => {
                    let frontier = WalV8Frontier::decode_body(&frame.body)?;
                    discovery
                        .candidates
                        .try_reserve(1)
                        .context("reserve v8 FRONTIER candidate")?;
                    discovery.candidates.push(WalV8FrontierCandidate {
                        frame_offset,
                        frontier,
                        frame_digest: frame_record_digest(frame_bytes)?,
                    });
                }
                Ok(_) => discovery.reject(
                    frame_offset,
                    frame_offset + FRAME_LEN_U64,
                    "v8 FRONTIER header decoded as DATA",
                )?,
                Err(error) => {
                    discovery.reject(frame_offset, frame_offset + FRAME_LEN_U64, error)?
                }
            }
        }

        if first_offset == HEADER_LEN_U64 {
            break;
        }
        last_offset = first_offset
            .checked_sub(FRAME_LEN_U64)
            .context("v8 discovery offset underflows")?;
    }

    Ok(discovery)
}

/// Verify discovered candidates and select the newest Active boundary that
/// preserves every hard anchor. The caller must keep the source image stable
/// across discovery and verification.
pub(crate) fn select_active_candidate<R: Read + Seek>(
    reader: &mut R,
    file_len: u64,
    discovery: &WalV8FrontierDiscovery,
    anchors: &[ActiveBoundary],
    expected_predecessor: crate::pitr::ChainAnchor,
    limits: WalV5Limits,
) -> Result<WalV8RecoverySelection> {
    let (selection, _) = select_active_candidate_inner(
        reader,
        file_len,
        discovery,
        anchors,
        expected_predecessor,
        limits,
        SelectionPayload::RecoveryBatches,
        None,
    )?;

    Ok(selection)
}

/// Verify an Active boundary while retaining only the compact per-ticket
/// replay index. The decoded key/value batches are streamed into the memtable
/// after the normalized image is durably installed.
pub(crate) fn select_active_candidate_for_replay<R: Read + Seek>(
    reader: &mut R,
    file_len: u64,
    discovery: &WalV8FrontierDiscovery,
    anchors: &[ActiveBoundary],
    expected_predecessor: crate::pitr::ChainAnchor,
    limits: WalV5Limits,
) -> Result<(WalV8RecoverySelection, Vec<WalV8SealTicket>)> {
    select_active_candidate_inner(
        reader,
        file_len,
        discovery,
        anchors,
        expected_predecessor,
        limits,
        SelectionPayload::RecoveryIndex,
        None,
    )
}

/// Verify an already normalized Active image without retaining replay batches
/// or building a ticket index.
pub(crate) fn select_active_candidate_for_validation<R: Read + Seek>(
    reader: &mut R,
    file_len: u64,
    discovery: &WalV8FrontierDiscovery,
    anchors: &[ActiveBoundary],
    expected_predecessor: crate::pitr::ChainAnchor,
    limits: WalV5Limits,
) -> Result<WalV8RecoverySelection> {
    let (selection, _) = select_active_candidate_inner(
        reader,
        file_len,
        discovery,
        anchors,
        expected_predecessor,
        limits,
        SelectionPayload::ValidationOnly,
        None,
    )?;

    Ok(selection)
}

/// Verify an Active v9 boundary while retaining only the compact per-ticket
/// replay index. The decoded key/value batches are streamed into the memtable
/// after the normalized image is durably installed.
pub(crate) fn select_active_candidate_v9_for_replay<R: Read + Seek>(
    reader: &mut R,
    file_len: u64,
    discovery: &WalV8FrontierDiscovery,
    anchors: &[ActiveBoundary],
    expected_predecessor: crate::pitr::ArchiveChainAnchor,
    limits: WalV5Limits,
) -> Result<(WalV8RecoverySelection, Vec<WalV8SealTicket>)> {
    select_active_candidate_embedded_inner(
        reader,
        file_len,
        discovery,
        anchors,
        expected_predecessor,
        crate::pitr::manifest::PitrWalFormat::V9,
        limits,
        SelectionPayload::RecoveryIndex,
        None,
    )
}

/// Verify an already normalized Active v9 image without retaining replay
/// batches or building a ticket index.
pub(crate) fn select_active_candidate_v9_for_validation<R: Read + Seek>(
    reader: &mut R,
    file_len: u64,
    discovery: &WalV8FrontierDiscovery,
    anchors: &[ActiveBoundary],
    expected_predecessor: crate::pitr::ArchiveChainAnchor,
    limits: WalV5Limits,
) -> Result<WalV8RecoverySelection> {
    let (selection, _) = select_active_candidate_embedded_inner(
        reader,
        file_len,
        discovery,
        anchors,
        expected_predecessor,
        crate::pitr::manifest::PitrWalFormat::V9,
        limits,
        SelectionPayload::ValidationOnly,
        None,
    )?;

    Ok(selection)
}

/// Verify a frozen v8 boundary and return only its compact ticket index.
pub(crate) fn select_active_candidate_for_seal<R: Read + Seek>(
    reader: &mut R,
    file_len: u64,
    discovery: &WalV8FrontierDiscovery,
    anchors: &[ActiveBoundary],
    expected_predecessor: crate::pitr::ChainAnchor,
    limits: WalV5Limits,
) -> Result<WalV8SealSelection> {
    let max_verified_tickets = anchors.iter().map(|anchor| anchor.ticket_end).max();
    let (selection, tickets) = select_active_candidate_inner(
        reader,
        file_len,
        discovery,
        anchors,
        expected_predecessor,
        limits,
        SelectionPayload::SealIndex,
        max_verified_tickets,
    )?;

    Ok(WalV8SealSelection {
        header: selection
            .header
            .as_v8()
            .ok_or_else(|| anyhow::anyhow!("v8 seal selection received a non-v8 WAL header"))?,
        candidate: selection.candidate,
        active_boundary: selection.active_boundary,
        tickets,
    })
}

/// Strictly select a frozen v8 boundary and return only its compact replay
/// index. Batch decoding happens later, one ticket at a time.
pub(crate) fn select_sealed_candidate_for_index<R: Read + Seek>(
    reader: &mut R,
    file_len: u64,
    discovery: &WalV8FrontierDiscovery,
    anchors: &[ActiveBoundary],
    expected_predecessor: crate::pitr::ChainAnchor,
    limits: WalV5Limits,
) -> Result<(WalV8RecoverySelection, Vec<WalV8SealTicket>)> {
    let max_verified_tickets = anchors.iter().map(|anchor| anchor.ticket_end).max();
    select_active_candidate_inner(
        reader,
        file_len,
        discovery,
        anchors,
        expected_predecessor,
        limits,
        SelectionPayload::SealIndex,
        max_verified_tickets,
    )
}

#[allow(clippy::too_many_arguments)]
fn select_active_candidate_inner<R: Read + Seek>(
    reader: &mut R,
    file_len: u64,
    discovery: &WalV8FrontierDiscovery,
    anchors: &[ActiveBoundary],
    expected_predecessor: crate::pitr::ChainAnchor,
    limits: WalV5Limits,
    payload: SelectionPayload,
    max_verified_tickets: Option<u64>,
) -> Result<(WalV8RecoverySelection, Vec<WalV8SealTicket>)> {
    let expected_predecessor = match expected_predecessor {
        crate::pitr::ChainAnchor::Genesis { archive_epoch_id } => {
            crate::pitr::ArchiveChainAnchor::Genesis { archive_epoch_id }
        }
        crate::pitr::ChainAnchor::Segment(anchor) => {
            crate::pitr::ArchiveChainAnchor::LegacySegment(anchor)
        }
    };
    select_active_candidate_embedded_inner(
        reader,
        file_len,
        discovery,
        anchors,
        expected_predecessor,
        crate::pitr::manifest::PitrWalFormat::V8,
        limits,
        payload,
        max_verified_tickets,
    )
}

#[allow(clippy::too_many_arguments)]
fn select_active_candidate_embedded_inner<R: Read + Seek>(
    reader: &mut R,
    file_len: u64,
    discovery: &WalV8FrontierDiscovery,
    anchors: &[ActiveBoundary],
    expected_predecessor: crate::pitr::ArchiveChainAnchor,
    expected_format: crate::pitr::manifest::PitrWalFormat,
    limits: WalV5Limits,
    payload: SelectionPayload,
    max_verified_tickets: Option<u64>,
) -> Result<(WalV8RecoverySelection, Vec<WalV8SealTicket>)> {
    ensure!(
        !anchors.is_empty(),
        "v8 Active recovery requires a durable anchor"
    );
    ensure!(
        file_len >= HEADER_LEN_U64 + FRAME_LEN_U64,
        "v8 Active WAL is missing generation-zero FRONTIER"
    );
    let limits = limits.validate()?;

    reader
        .seek(SeekFrom::Start(0))
        .context("seek v8 Active WAL header")?;
    let mut header_bytes = [0; HEADER_LEN];
    reader
        .read_exact(&mut header_bytes)
        .context("read v8 Active WAL header")?;
    let header = match expected_format {
        crate::pitr::manifest::PitrWalFormat::V8 => {
            crate::wal::v9::WalEmbeddedHeader::V8(WalV8Header::decode(&header_bytes)?)
        }
        crate::pitr::manifest::PitrWalFormat::V9 => crate::wal::v9::WalEmbeddedHeader::V9(
            crate::wal::v9::WalV9Header::decode(&header_bytes)?,
        ),
        other => anyhow::bail!("unsupported embedded WAL format {other:?}"),
    };
    ensure!(
        header.encode()? == header_bytes,
        "v8 Active WAL header is not canonical"
    );
    ensure!(
        header.predecessor_archive_anchor() == expected_predecessor,
        "v8 WAL predecessor differs from authoritative segment identity"
    );
    for anchor in anchors {
        anchor.validate()?;
        ensure!(
            anchor.matches_embedded_header_identity(&header),
            "v8 Active durable anchor identifies a different segment"
        );
        ensure!(
            anchor.durable_end <= file_len,
            "v8 Active anchor exceeds the WAL image"
        );
    }

    let physical_header_digest = header.physical_digest()?;
    let initial_prefix_digest = header.initial_prefix_digest()?;
    let generation_zero_bytes = read_frame(reader, HEADER_LEN_U64)?;
    let generation_zero_frame = decode_frame_structural(
        &generation_zero_bytes,
        HEADER_LEN_U64,
        &physical_header_digest,
        &initial_prefix_digest,
    )?;
    ensure!(
        generation_zero_frame.kind == WalV8FrameKind::Frontier,
        "v8 initial slot is not a FRONTIER"
    );
    let generation_zero = WalV8Frontier::decode_body(&generation_zero_frame.body)?;
    generation_zero.validate_generation_zero(&initial_prefix_digest, HEADER_LEN_U64)?;
    let generation_zero_canonical =
        encode_generation_zero_frontier(physical_header_digest, initial_prefix_digest)?;
    ensure!(
        generation_zero_bytes == generation_zero_canonical,
        "v8 generation-zero FRONTIER is not canonical"
    );
    let generation_zero_digest = frame_record_digest(&generation_zero_bytes)?;

    let max_prefix_end = discovery
        .candidates
        .iter()
        .map(|candidate| candidate.frontier.durable_end)
        .chain(anchors.iter().map(|anchor| anchor.durable_end))
        .max()
        .unwrap_or(HEADER_LEN_U64);
    ensure!(
        max_prefix_end <= file_len && max_prefix_end.is_multiple_of(FRAME_LEN_U64),
        "v8 candidate prefix boundary exceeds the aligned WAL image"
    );

    let mut checkpoints = Vec::new();
    checkpoints
        .try_reserve(1)
        .context("reserve v8 initial checkpoint")?;
    checkpoints.push(PrefixCheckpoint {
        data_start: HEADER_LEN_U64,
        data_end: HEADER_LEN_U64,
        packed_record_index: None,
        last_commit_ts: 0,
        recorded_at: None,
        prefix_digest: initial_prefix_digest,
    });
    let mut frontiers = Vec::new();
    frontiers
        .try_reserve(1)
        .context("reserve v8 generation-zero metadata")?;
    frontiers.push(PrefixFrontier {
        frame_offset: HEADER_LEN_U64,
        frontier: generation_zero,
        frame_digest: generation_zero_digest,
    });
    let mut cursor = HEADER_LEN_U64 + FRAME_LEN_U64;
    let mut last_recorded_at = None;
    let mut stopped_at: Option<(u64, String)> = None;

    while cursor < max_prefix_end {
        let frame_offset = cursor;
        // A failed read cannot authorize fallback to an older candidate.
        // Only successfully read, invalid bytes are treated as corruption.
        let frame_bytes = read_frame(reader, frame_offset)?;
        let frame = match decode_frame_structural(
            &frame_bytes,
            frame_offset,
            &physical_header_digest,
            &initial_prefix_digest,
        ) {
            Ok(frame) => frame,
            Err(error) => {
                stopped_at = Some((frame_offset, format!("{error:#}")));
                break;
            }
        };

        match frame.kind {
            WalV8FrameKind::Data => {
                let (first_fragment, first_payload) =
                    match WalV8DataFragmentHeader::decode_body(&frame.body) {
                        Ok(decoded) => decoded,
                        Err(error) => {
                            stopped_at = Some((frame_offset, format!("{error:#}")));
                            break;
                        }
                    };
                let expected_ticket = u64::try_from(checkpoints.len() - 1)?;
                if let Some(max_tickets) = max_verified_tickets {
                    ensure!(
                        expected_ticket < max_tickets,
                        "v8 strict recovery DATA ticket {expected_ticket} exceeds expected ticket_end {max_tickets}"
                    );
                }
                if first_fragment.segment_ticket != expected_ticket
                    || first_fragment.fragment_index != 0
                {
                    stopped_at = Some((
                        frame_offset,
                        "v8 DATA ticket order or first fragment is invalid".into(),
                    ));
                    break;
                }
                let batch_len = match usize::try_from(first_fragment.batch_bytes) {
                    Ok(length) => length,
                    Err(error) => {
                        stopped_at = Some((frame_offset, error.to_string()));
                        break;
                    }
                };
                let max_batch_len = WAL_V8_LOGICAL_BATCH_HEADER_LEN
                    .checked_add(limits.max_batch_data_bytes)
                    .context("v8 maximum logical batch length overflows")?;
                if batch_len > max_batch_len {
                    stopped_at = Some((
                        frame_offset,
                        "v8 DATA batch exceeds configured byte limit".into(),
                    ));
                    break;
                }
                let frame_count = u64::from(first_fragment.fragment_count);
                let batch_end = match frame_count
                    .checked_mul(FRAME_LEN_U64)
                    .and_then(|span| frame_offset.checked_add(span))
                {
                    Some(end) if end <= max_prefix_end => end,
                    _ => {
                        stopped_at = Some((
                            frame_offset,
                            "v8 DATA batch extends beyond verified prefix".into(),
                        ));
                        break;
                    }
                };
                let mut logical_bytes = Vec::new();
                if let Err(error) = logical_bytes.try_reserve_exact(batch_len) {
                    return Err(error).context("reserve v8 logical batch recovery buffer");
                }
                logical_bytes.extend_from_slice(first_payload);
                let mut fragment_error = None;
                for fragment_index in 1..usize::try_from(first_fragment.fragment_count)? {
                    let fragment_offset = frame_offset
                        .checked_add(
                            u64::try_from(fragment_index)?
                                .checked_mul(FRAME_LEN_U64)
                                .context("v8 fragment offset overflows")?,
                        )
                        .context("v8 fragment offset overflows")?;
                    // Fragment I/O failures are fatal too; malformed bytes
                    // below may reject the candidate and permit fallback.
                    let bytes = read_frame(reader, fragment_offset)?;
                    let decoded = match decode_frame_structural(
                        &bytes,
                        fragment_offset,
                        &physical_header_digest,
                        &initial_prefix_digest,
                    ) {
                        Ok(decoded) => decoded,
                        Err(error) => {
                            fragment_error = Some(error);
                            break;
                        }
                    };
                    if decoded.kind != WalV8FrameKind::Data {
                        fragment_error = Some(anyhow::anyhow!("v8 DATA batch is interleaved"));
                        break;
                    }
                    let (fragment, payload) =
                        match WalV8DataFragmentHeader::decode_body(&decoded.body) {
                            Ok(value) => value,
                            Err(error) => {
                                fragment_error = Some(error);
                                break;
                            }
                        };
                    if fragment.segment_ticket != first_fragment.segment_ticket
                        || fragment.fragment_index != u32::try_from(fragment_index)?
                        || fragment.fragment_count != first_fragment.fragment_count
                        || fragment.batch_bytes != first_fragment.batch_bytes
                    {
                        fragment_error = Some(anyhow::anyhow!("v8 DATA fragments disagree"));
                        break;
                    }
                    logical_bytes.extend_from_slice(payload);
                }
                if let Some(error) = fragment_error {
                    stopped_at = Some((frame_offset, format!("{error:#}")));
                    break;
                }
                if logical_bytes.len() != batch_len || batch_len < WAL_V8_LOGICAL_BATCH_HEADER_LEN {
                    stopped_at = Some((
                        frame_offset,
                        "v8 DATA fragments have an invalid total length".into(),
                    ));
                    break;
                }

                let entry_bytes = &logical_bytes[WAL_V8_LOGICAL_BATCH_HEADER_LEN..];
                let logical_header = match WalV8LogicalBatchHeader::decode(
                    &logical_bytes[..WAL_V8_LOGICAL_BATCH_HEADER_LEN],
                    entry_bytes,
                    first_fragment.segment_ticket,
                    first_fragment.batch_bytes,
                    limits,
                ) {
                    Ok(header) => header,
                    Err(error) => {
                        stopped_at = Some((frame_offset, format!("{error:#}")));
                        break;
                    }
                };
                let recorded_at = RecordedAt {
                    secs: logical_header.recorded_at_secs,
                    nanos: logical_header.recorded_at_nanos,
                };
                let batch = match decode_wal_entry_stream(
                    logical_header.commit_ts,
                    recorded_at,
                    logical_header.entry_count,
                    entry_bytes,
                    limits,
                ) {
                    Ok(batch) => batch,
                    Err(error) => {
                        stopped_at = Some((frame_offset, format!("{error:#}")));
                        break;
                    }
                };
                let previous_checkpoint = *checkpoints.last().expect("initial checkpoint exists");
                if batch.commit_ts <= previous_checkpoint.last_commit_ts
                    || last_recorded_at.is_some_and(|previous| batch.recorded_at < previous)
                {
                    stopped_at = Some((
                        frame_offset,
                        "v8 commit timestamps or recorded times are out of order".into(),
                    ));
                    break;
                }
                let mut entry_hasher = WalV8EntryHasher::new(u64::try_from(entry_bytes.len())?);
                if let Err(error) = entry_hasher.update(entry_bytes) {
                    stopped_at = Some((frame_offset, format!("{error:#}")));
                    break;
                }
                let entry_digest = entry_hasher.finish()?;
                let logical_header_bytes: &[u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN] =
                    logical_bytes[..WAL_V8_LOGICAL_BATCH_HEADER_LEN].try_into()?;
                let batch_digest = digest::batch_digest(logical_header_bytes, &entry_digest);
                let prefix_digest = digest::advance_prefix(
                    &previous_checkpoint.prefix_digest,
                    expected_ticket,
                    u64::try_from(batch_len)?,
                    &batch_digest,
                );
                checkpoints
                    .try_reserve(1)
                    .context("grow v8 prefix checkpoints")?;
                checkpoints.push(PrefixCheckpoint {
                    data_start: frame_offset,
                    data_end: batch_end,
                    packed_record_index: None,
                    last_commit_ts: batch.commit_ts,
                    recorded_at: Some(batch.recorded_at),
                    prefix_digest,
                });
                last_recorded_at = Some(batch.recorded_at);
                cursor = batch_end;
            }
            WalV8FrameKind::PackedData => {
                ensure!(
                    header.supports_packed_data(),
                    "v8 PACKED_DATA frame requires PACKED_DATA header flag"
                );
                let page_end = match frame_offset.checked_add(FRAME_LEN_U64) {
                    Some(end) if end <= max_prefix_end => end,
                    _ => {
                        stopped_at = Some((
                            frame_offset,
                            "v8 PACKED_DATA page extends beyond verified prefix".into(),
                        ));
                        break;
                    }
                };
                let view = match WalV8PackedDataHeader::decode_body(&frame.body) {
                    Ok(view) => view,
                    Err(error) => {
                        stopped_at = Some((frame_offset, format!("{error:#}")));
                        break;
                    }
                };
                let expected_ticket = u64::try_from(checkpoints.len() - 1)?;
                if view.header().first_segment_ticket != expected_ticket {
                    stopped_at = Some((
                        frame_offset,
                        "v8 PACKED_DATA ticket order is invalid".into(),
                    ));
                    break;
                }
                let max_batch_len = WAL_V8_LOGICAL_BATCH_HEADER_LEN
                    .checked_add(limits.max_batch_data_bytes)
                    .context("v8 maximum logical batch length overflows")?;
                let record_count = view.record_count();
                if let Some(max_tickets) = max_verified_tickets {
                    let page_ticket_end = expected_ticket
                        .checked_add(u64::try_from(record_count)?)
                        .context("v8 PACKED_DATA ticket end overflows")?;
                    ensure!(
                        page_ticket_end <= max_tickets,
                        "v8 strict recovery PACKED_DATA ticket end {page_ticket_end} exceeds expected ticket_end {max_tickets}"
                    );
                }
                let mut page_checkpoints = Vec::with_capacity(record_count);
                let mut prev_checkpoint = *checkpoints.last().expect("initial checkpoint exists");
                let mut prev_recorded_at = last_recorded_at;
                let mut page_error: Option<String> = None;

                for idx in 0..record_count {
                    let record = match view.record(idx) {
                        Ok(record) => record,
                        Err(error) => {
                            page_error = Some(format!("{error:#}"));
                            break;
                        }
                    };
                    if record.len() > max_batch_len
                        || record.len() < WAL_V8_LOGICAL_BATCH_HEADER_LEN
                    {
                        page_error = Some("v8 PACKED_DATA record exceeds byte limit".into());
                        break;
                    }
                    let ticket = expected_ticket
                        .checked_add(u64::try_from(idx)?)
                        .context("v8 PACKED_DATA ticket overflows")?;
                    let entry_bytes = &record[WAL_V8_LOGICAL_BATCH_HEADER_LEN..];
                    let logical_header = match WalV8LogicalBatchHeader::decode(
                        &record[..WAL_V8_LOGICAL_BATCH_HEADER_LEN],
                        entry_bytes,
                        ticket,
                        u64::try_from(record.len())?,
                        limits,
                    ) {
                        Ok(header) => header,
                        Err(error) => {
                            page_error = Some(format!("{error:#}"));
                            break;
                        }
                    };
                    let recorded_at = RecordedAt {
                        secs: logical_header.recorded_at_secs,
                        nanos: logical_header.recorded_at_nanos,
                    };
                    let batch = match decode_wal_entry_stream(
                        logical_header.commit_ts,
                        recorded_at,
                        logical_header.entry_count,
                        entry_bytes,
                        limits,
                    ) {
                        Ok(batch) => batch,
                        Err(error) => {
                            page_error = Some(format!("{error:#}"));
                            break;
                        }
                    };
                    if batch.commit_ts <= prev_checkpoint.last_commit_ts
                        || prev_recorded_at.is_some_and(|previous| batch.recorded_at < previous)
                    {
                        page_error =
                            Some("v8 commit timestamps or recorded times are out of order".into());
                        break;
                    }
                    let mut entry_hasher = WalV8EntryHasher::new(u64::try_from(entry_bytes.len())?);
                    if let Err(error) = entry_hasher.update(entry_bytes) {
                        page_error = Some(format!("{error:#}"));
                        break;
                    }
                    let entry_digest = entry_hasher.finish()?;
                    let logical_header_bytes: &[u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN] =
                        record[..WAL_V8_LOGICAL_BATCH_HEADER_LEN].try_into()?;
                    let batch_digest = digest::batch_digest(logical_header_bytes, &entry_digest);
                    let prefix_digest = digest::advance_prefix(
                        &prev_checkpoint.prefix_digest,
                        ticket,
                        u64::try_from(record.len())?,
                        &batch_digest,
                    );
                    let checkpoint = PrefixCheckpoint {
                        data_start: frame_offset,
                        data_end: page_end,
                        packed_record_index: Some(u16::try_from(idx)?),
                        last_commit_ts: batch.commit_ts,
                        recorded_at: Some(batch.recorded_at),
                        prefix_digest,
                    };
                    prev_checkpoint = checkpoint;
                    prev_recorded_at = Some(batch.recorded_at);
                    page_checkpoints.push(checkpoint);
                }

                if let Some(reason) = page_error {
                    stopped_at = Some((frame_offset, reason));
                    break;
                }
                // Commit all records in the PackedData page atomically.
                checkpoints
                    .try_reserve(page_checkpoints.len())
                    .context("grow v8 prefix checkpoints for packed page")?;
                checkpoints.extend(page_checkpoints);
                last_recorded_at = prev_recorded_at;
                cursor = page_end;
            }
            WalV8FrameKind::Frontier => {
                let frontier = match WalV8Frontier::decode_body(&frame.body) {
                    Ok(frontier) => frontier,
                    Err(error) => {
                        stopped_at = Some((frame_offset, format!("{error:#}")));
                        break;
                    }
                };
                let predecessor = *frontiers.last().expect("generation zero frontier exists");
                let frontier_digest = frame_record_digest(&frame_bytes)?;
                if let Err(error) =
                    validate_frontier_prefix(frontier, frame_offset, predecessor, &checkpoints)
                {
                    stopped_at = Some((frame_offset, format!("{error:#}")));
                    break;
                }
                if let Err(error) = decode_frontier_successor(
                    &frame_bytes,
                    frame_offset,
                    &physical_header_digest,
                    &initial_prefix_digest,
                    predecessor.frontier,
                    predecessor.frame_offset,
                    &predecessor.frame_digest,
                ) {
                    stopped_at = Some((frame_offset, format!("{error:#}")));
                    break;
                }
                frontiers.try_reserve(1).context("grow v8 FRONTIER chain")?;
                frontiers.push(PrefixFrontier {
                    frame_offset,
                    frontier,
                    frame_digest: frontier_digest,
                });
                cursor = cursor
                    .checked_add(FRAME_LEN_U64)
                    .context("v8 FRONTIER offset overflows")?;
            }
        }
    }

    for anchor in anchors {
        if anchor.durable_end > cursor {
            anyhow::bail!(
                "v8 hard anchor at ticket {} extends beyond verified prefix{}",
                anchor.ticket_end,
                stopped_at
                    .as_ref()
                    .map_or_else(String::new, |(offset, reason)| format!(
                        " stopped at {offset}: {reason}"
                    ))
            );
        }
        validate_anchor_prefix(*anchor, &checkpoints, &frontiers)?;
    }

    let candidate = discovery
        .candidates
        .iter()
        .filter(|candidate| {
            candidate.frontier.durable_end <= cursor
                && validate_candidate(
                    candidate,
                    &physical_header_digest,
                    &initial_prefix_digest,
                    &frontiers,
                    &checkpoints,
                )
                .is_ok()
                && anchors
                    .iter()
                    .all(|anchor| candidate_covers_anchor(candidate, anchor))
        })
        .max_by_key(|candidate| candidate.frame_offset)
        .cloned()
        .context("no fully verified v8 FRONTIER satisfies all durable anchors")?;

    let mut diagnostics = WalV8RecoveryDiagnostics::default();
    let newer_frontier_sample_len = discovery
        .rejected_frontiers
        .iter()
        .take_while(|rejected| rejected.frame_offset > candidate.frame_offset)
        .count();
    diagnostics
        .rejected_newer_frontiers
        .try_reserve_exact(newer_frontier_sample_len)
        .context("reserve v8 rejected FRONTIER diagnostics")?;
    diagnostics.rejected_newer_frontiers.extend(
        discovery
            .rejected_frontiers
            .iter()
            .take(newer_frontier_sample_len)
            .cloned(),
    );
    diagnostics.rejected_newer_frontiers_may_be_truncated = newer_frontier_sample_len > 0
        && newer_frontier_sample_len == discovery.rejected_frontiers.len()
        && discovery.rejected_frontier_count > u64::try_from(discovery.rejected_frontiers.len())?;

    for rejected in &discovery.candidates {
        // Do not warn about malformed bytes outside a retained prefix, or a
        // stray marker that claims no progress beyond the selected ticket.
        if rejected.frame_offset <= candidate.frame_offset
            || rejected.frontier.ticket_end <= candidate.frontier.ticket_end
        {
            continue;
        }
        let reason = if rejected.frontier.durable_end > cursor {
            Some(stopped_at.as_ref().map_or_else(
                || "candidate prefix was not fully verified".to_owned(),
                |(offset, reason)| format!("prefix stopped at {offset}: {reason}"),
            ))
        } else {
            validate_candidate(
                rejected,
                &physical_header_digest,
                &initial_prefix_digest,
                &frontiers,
                &checkpoints,
            )
            .err()
            .map(|error| format!("{error:#}"))
        };
        let Some(reason) = reason else {
            // A valid marker that cannot satisfy the hard anchors is not a
            // failed prefix; it may describe a speculative older boundary.
            continue;
        };
        diagnostics.rejected_newer_candidate_count = diagnostics
            .rejected_newer_candidate_count
            .checked_add(1)
            .context("v8 rejected candidate count overflows")?;
        if diagnostics.rejected_newer_candidates.len() < MAX_REJECTED_CANDIDATE_DIAGNOSTICS {
            diagnostics
                .rejected_newer_candidates
                .try_reserve(1)
                .context("reserve v8 rejected candidate diagnostic")?;
            diagnostics
                .rejected_newer_candidates
                .push(WalV8RejectedCandidate {
                    frame_offset: rejected.frame_offset,
                    durable_end: rejected.frontier.durable_end,
                    ticket_end: rejected.frontier.ticket_end,
                    reason: reason.chars().take(MAX_REJECTION_REASON_CHARS).collect(),
                });
        }
    }
    if diagnostics.rejected_newer_candidate_count > 0
        || !diagnostics.rejected_newer_frontiers.is_empty()
    {
        let discarded_start = if candidate.frontier.ticket_end == 0 {
            HEADER_LEN_U64 + FRAME_LEN_U64
        } else {
            candidate.frontier.durable_end
        };
        diagnostics.discarded_physical_tail = Some((discarded_start, file_len));
    }

    let mut hard_anchors = Vec::new();
    hard_anchors
        .try_reserve_exact(anchors.len())
        .context("reserve v8 Active recovery anchors")?;
    hard_anchors.extend_from_slice(anchors);

    let ticket_end = usize::try_from(candidate.frontier.ticket_end)?;
    ensure!(
        ticket_end < checkpoints.len(),
        "v8 candidate ticket end exceeds verified DATA"
    );
    let mut seal_tickets = Vec::new();
    if matches!(
        payload,
        SelectionPayload::RecoveryIndex | SelectionPayload::SealIndex
    ) {
        seal_tickets
            .try_reserve_exact(ticket_end)
            .context("reserve v8 seal ticket index")?;
        for checkpoint in checkpoints.iter().skip(1).take(ticket_end) {
            seal_tickets.push(WalV8SealTicket {
                first_data_offset: checkpoint.data_start,
                data_end: checkpoint.data_end,
                packed_record_index: checkpoint.packed_record_index,
                commit_ts: checkpoint.last_commit_ts,
                recorded_at: checkpoint
                    .recorded_at
                    .context("selected v8 batch has no recorded time")?,
            });
        }
    }
    let batches = if matches!(payload, SelectionPayload::RecoveryBatches) {
        decode_selected_batches(
            reader,
            &checkpoints,
            ticket_end,
            candidate.frontier,
            &physical_header_digest,
            &initial_prefix_digest,
            limits,
        )?
    } else {
        Vec::new()
    };
    let active_boundary = ActiveBoundary {
        timeline_id: header.timeline_id().0,
        archive_epoch_id: header.archive_epoch_id().0,
        segment_id: header.segment_id().0,
        incarnation: header.incarnation(),
        wal_format: header.wal_format(),
        wal_header_flags: header.flags(),
        lane_id: header.lane_id(),
        lane_count: header.lane_count(),
        ticket_end: candidate.frontier.ticket_end,
        durable_end: candidate.frontier.durable_end,
        last_commit_ts: candidate.frontier.last_commit_ts,
        prefix_digest: candidate.frontier.prefix_digest,
    };
    active_boundary.validate()?;

    let predecessor = if candidate.frontier.ticket_end == 0 {
        frontiers[0]
    } else {
        retained_frontier(&frontiers, candidate.frontier.durable_end)?
    };

    Ok((
        WalV8RecoverySelection {
            header,
            header_bytes,
            physical_header_digest,
            initial_prefix_digest,
            candidate,
            active_boundary,
            diagnostics,
            hard_anchors,
            batches,
            last_frontier: predecessor.frontier,
            last_frontier_offset: predecessor.frame_offset,
            last_frontier_digest: predecessor.frame_digest,
        },
        seal_tickets,
    ))
}

struct CachedPackedPage {
    frame_offset: u64,
    first_segment_ticket: u64,
    record_count: u16,
    body: Vec<u8>,
}

/// Decode only batches covered by the selected frontier. The verification scan
/// above retains compact prefix checkpoints rather than every decoded batch,
/// so valid speculative tails rejected by Active fallback do not accumulate
/// as a second full WAL-sized in-memory copy.
fn decode_selected_batches<R: Read + Seek>(
    reader: &mut R,
    checkpoints: &[PrefixCheckpoint],
    ticket_end: usize,
    frontier: WalV8Frontier,
    physical_header_digest: &[u8; 32],
    initial_prefix_digest: &WalV8Digest,
    limits: WalV5Limits,
) -> Result<Vec<WalBatch>> {
    let mut batches = Vec::new();
    batches
        .try_reserve_exact(ticket_end)
        .context("reserve selected v8 recovery batches")?;
    let mut prefix_digest = *initial_prefix_digest;
    let mut packed_page_cache = None;

    for ticket in 0..ticket_end {
        let checkpoint = checkpoints
            .get(ticket + 1)
            .context("selected v8 ticket has no verified checkpoint")?;
        let (logical_bytes, batch) = decode_batch_at(
            reader,
            checkpoint.data_start,
            checkpoint.data_end,
            checkpoint.packed_record_index,
            u64::try_from(ticket)?,
            physical_header_digest,
            initial_prefix_digest,
            limits,
            &mut packed_page_cache,
        )?;
        ensure!(
            batch.commit_ts == checkpoint.last_commit_ts,
            "selected v8 batch commit timestamp changed after validation"
        );
        let entry_bytes = &logical_bytes[WAL_V8_LOGICAL_BATCH_HEADER_LEN..];
        let mut entry_hasher = WalV8EntryHasher::new(u64::try_from(entry_bytes.len())?);
        entry_hasher.update(entry_bytes)?;
        let entry_digest = entry_hasher.finish()?;
        let logical_header: &[u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN] =
            logical_bytes[..WAL_V8_LOGICAL_BATCH_HEADER_LEN].try_into()?;
        let batch_digest = digest::batch_digest(logical_header, &entry_digest);
        prefix_digest = digest::advance_prefix(
            &prefix_digest,
            u64::try_from(ticket)?,
            u64::try_from(logical_bytes.len())?,
            &batch_digest,
        );
        ensure!(
            prefix_digest == checkpoint.prefix_digest,
            "selected v8 batch prefix digest changed after validation"
        );
        batches.push(batch);
    }

    let last_checkpoint = checkpoints
        .get(ticket_end)
        .context("selected v8 frontier has no matching checkpoint")?;
    ensure!(
        prefix_digest == frontier.prefix_digest
            && last_checkpoint.prefix_digest == frontier.prefix_digest
            && last_checkpoint.last_commit_ts == frontier.last_commit_ts,
        "selected v8 batches do not reproduce the accepted FRONTIER"
    );

    Ok(batches)
}

/// Decode and verify accepted Active batches one at a time. This avoids
/// retaining a second WAL-sized collection of owned keys and values during
/// LSM startup recovery.
pub(crate) fn replay_selected_batches<R: Read + Seek>(
    reader: &mut R,
    selection: &WalV8RecoverySelection,
    tickets: &[WalV8SealTicket],
    limits: WalV5Limits,
    mut apply: impl FnMut(WalBatch) -> Result<()>,
) -> Result<()> {
    ensure!(
        u64::try_from(tickets.len())? == selection.active_boundary.ticket_end,
        "v8 replay index does not match the accepted ticket boundary"
    );
    let mut prefix_digest = selection.initial_prefix_digest;
    let mut packed_page_cache = None;
    for (ticket_number, ticket) in tickets.iter().enumerate() {
        ensure!(
            ticket.first_data_offset < ticket.data_end
                && ticket.data_end <= selection.active_boundary.durable_end,
            "v8 replay ticket range is outside the accepted durable prefix"
        );
        let ticket_number = u64::try_from(ticket_number)?;
        let (logical_bytes, batch) = decode_batch_at(
            reader,
            ticket.first_data_offset,
            ticket.data_end,
            ticket.packed_record_index,
            ticket_number,
            &selection.physical_header_digest,
            &selection.initial_prefix_digest,
            limits,
            &mut packed_page_cache,
        )?;
        ensure!(
            batch.commit_ts == ticket.commit_ts && batch.recorded_at == ticket.recorded_at,
            "v8 replay batch metadata differs from its verified ticket index"
        );
        let entry_bytes = &logical_bytes[WAL_V8_LOGICAL_BATCH_HEADER_LEN..];
        let mut entry_hasher = WalV8EntryHasher::new(u64::try_from(entry_bytes.len())?);
        entry_hasher.update(entry_bytes)?;
        let entry_digest = entry_hasher.finish()?;
        let logical_header: &[u8; WAL_V8_LOGICAL_BATCH_HEADER_LEN] =
            logical_bytes[..WAL_V8_LOGICAL_BATCH_HEADER_LEN].try_into()?;
        let batch_digest = digest::batch_digest(logical_header, &entry_digest);
        prefix_digest = digest::advance_prefix(
            &prefix_digest,
            ticket_number,
            u64::try_from(logical_bytes.len())?,
            &batch_digest,
        );
        apply(batch)?;
    }
    ensure!(
        prefix_digest == selection.active_boundary.prefix_digest,
        "streamed v8 batches do not reproduce the accepted FRONTIER"
    );

    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn decode_batch_at<R: Read + Seek>(
    reader: &mut R,
    frame_offset: u64,
    expected_end: u64,
    packed_record_index: Option<u16>,
    expected_ticket: u64,
    physical_header_digest: &[u8; 32],
    initial_prefix_digest: &WalV8Digest,
    limits: WalV5Limits,
    packed_page_cache: &mut Option<CachedPackedPage>,
) -> Result<(Vec<u8>, WalBatch)> {
    if let Some(record_index) = packed_record_index {
        let actual_end = frame_offset
            .checked_add(FRAME_LEN_U64)
            .context("selected v8 PACKED_DATA frame end overflows")?;
        ensure!(
            actual_end == expected_end,
            "selected v8 PACKED_DATA frame range changed after validation"
        );
        let cache_hit = packed_page_cache
            .as_ref()
            .is_some_and(|cached| cached.frame_offset == frame_offset);
        if !cache_hit {
            let bytes = read_frame(reader, frame_offset)?;
            let frame = decode_frame_structural(
                &bytes,
                frame_offset,
                physical_header_digest,
                initial_prefix_digest,
            )?;
            ensure!(
                frame.kind == WalV8FrameKind::PackedData,
                "selected v8 packed ticket is not PACKED_DATA"
            );
            let view = WalV8PackedDataHeader::decode_body(&frame.body)?;
            let packed_header = view.header();
            *packed_page_cache = Some(CachedPackedPage {
                frame_offset,
                first_segment_ticket: packed_header.first_segment_ticket,
                record_count: packed_header.record_count,
                body: frame.body,
            });
        }
        let cached = packed_page_cache
            .as_ref()
            .expect("single-page cache populated");
        let expected_first = cached
            .first_segment_ticket
            .checked_add(u64::from(record_index))
            .context("selected v8 PACKED_DATA ticket overflows")?;
        ensure!(
            expected_first == expected_ticket && record_index < cached.record_count,
            "selected v8 PACKED_DATA ticket order changed after validation"
        );
        let dir_offset = crate::wal::v8::codec::WAL_V8_PACKED_HEADER_LEN
            + usize::from(record_index) * crate::wal::v8::codec::WAL_V8_PACKED_OFFSET_ENTRY_LEN;
        let rec_start = usize::from(u16::from_be_bytes(
            cached.body[dir_offset..dir_offset + 2].try_into()?,
        ));
        let rec_end = usize::from(u16::from_be_bytes(
            cached.body[dir_offset + 2..dir_offset + 4].try_into()?,
        ));
        let record = &cached.body[rec_start..rec_end];
        let max_batch_len = WAL_V8_LOGICAL_BATCH_HEADER_LEN
            .checked_add(limits.max_batch_data_bytes)
            .context("v8 maximum logical batch length overflows")?;
        ensure!(
            record.len() >= WAL_V8_LOGICAL_BATCH_HEADER_LEN && record.len() <= max_batch_len,
            "selected v8 PACKED_DATA record length is outside configured limits"
        );
        let entry_bytes = &record[WAL_V8_LOGICAL_BATCH_HEADER_LEN..];
        let logical_header = WalV8LogicalBatchHeader::decode(
            &record[..WAL_V8_LOGICAL_BATCH_HEADER_LEN],
            entry_bytes,
            expected_ticket,
            u64::try_from(record.len())?,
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
            entry_bytes,
            limits,
        )?;
        let mut logical_bytes = Vec::new();
        logical_bytes
            .try_reserve_exact(record.len())
            .context("reserve selected v8 packed logical batch")?;
        logical_bytes.extend_from_slice(record);
        return Ok((logical_bytes, batch));
    }

    let first_bytes = read_frame(reader, frame_offset)?;
    let first = decode_frame_structural(
        &first_bytes,
        frame_offset,
        physical_header_digest,
        initial_prefix_digest,
    )?;
    ensure!(
        first.kind == WalV8FrameKind::Data,
        "selected v8 ticket is not DATA"
    );
    let (first_fragment, first_payload) = WalV8DataFragmentHeader::decode_body(&first.body)?;
    ensure!(
        first_fragment.segment_ticket == expected_ticket && first_fragment.fragment_index == 0,
        "selected v8 DATA ticket order or first fragment changed after validation"
    );

    let batch_len = usize::try_from(first_fragment.batch_bytes)?;
    let max_batch_len = WAL_V8_LOGICAL_BATCH_HEADER_LEN
        .checked_add(limits.max_batch_data_bytes)
        .context("v8 maximum logical batch length overflows")?;
    ensure!(
        batch_len >= WAL_V8_LOGICAL_BATCH_HEADER_LEN && batch_len <= max_batch_len,
        "selected v8 DATA batch length is outside configured limits"
    );
    let frame_count = u64::from(first_fragment.fragment_count);
    let actual_end = frame_count
        .checked_mul(FRAME_LEN_U64)
        .and_then(|span| frame_offset.checked_add(span))
        .context("selected v8 DATA batch end overflows")?;
    ensure!(
        actual_end == expected_end,
        "selected v8 DATA batch range changed after validation"
    );

    let mut logical_bytes = Vec::new();
    logical_bytes
        .try_reserve_exact(batch_len)
        .context("reserve selected v8 logical batch")?;
    logical_bytes.extend_from_slice(first_payload);
    for fragment_index in 1..usize::try_from(first_fragment.fragment_count)? {
        let fragment_offset = frame_offset
            .checked_add(
                u64::try_from(fragment_index)?
                    .checked_mul(FRAME_LEN_U64)
                    .context("selected v8 fragment offset overflows")?,
            )
            .context("selected v8 fragment offset overflows")?;
        let bytes = read_frame(reader, fragment_offset)?;
        let frame = decode_frame_structural(
            &bytes,
            fragment_offset,
            physical_header_digest,
            initial_prefix_digest,
        )?;
        ensure!(
            frame.kind == WalV8FrameKind::Data,
            "selected v8 DATA batch is interleaved"
        );
        let (fragment, payload) = WalV8DataFragmentHeader::decode_body(&frame.body)?;
        ensure!(
            fragment.segment_ticket == first_fragment.segment_ticket
                && fragment.fragment_index == u32::try_from(fragment_index)?
                && fragment.fragment_count == first_fragment.fragment_count
                && fragment.batch_bytes == first_fragment.batch_bytes,
            "selected v8 DATA fragments disagree after validation"
        );
        logical_bytes.extend_from_slice(payload);
    }
    ensure!(
        logical_bytes.len() == batch_len,
        "selected v8 DATA fragments have an invalid total length"
    );

    let entry_bytes = &logical_bytes[WAL_V8_LOGICAL_BATCH_HEADER_LEN..];
    let logical_header = WalV8LogicalBatchHeader::decode(
        &logical_bytes[..WAL_V8_LOGICAL_BATCH_HEADER_LEN],
        entry_bytes,
        expected_ticket,
        first_fragment.batch_bytes,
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
        entry_bytes,
        limits,
    )?;

    Ok((logical_bytes, batch))
}

fn validate_frontier_prefix(
    frontier: WalV8Frontier,
    frame_offset: u64,
    predecessor: PrefixFrontier,
    checkpoints: &[PrefixCheckpoint],
) -> Result<()> {
    let ticket_end = usize::try_from(frontier.ticket_end)?;
    let checkpoint = checkpoints
        .get(ticket_end)
        .context("v8 FRONTIER ticket end exceeds verified DATA")?;
    ensure!(
        frontier.last_commit_ts == checkpoint.last_commit_ts
            && frontier.prefix_digest == checkpoint.prefix_digest,
        "v8 FRONTIER timestamp or logical prefix digest mismatch"
    );
    let predecessor_end = predecessor
        .frame_offset
        .checked_add(FRAME_LEN_U64)
        .context("v8 predecessor frame end overflows")?;
    let expected_durable_end = checkpoint.data_end.max(predecessor_end);
    if let Some(next_batch) = checkpoints.get(ticket_end + 1) {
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
        predecessor_end <= frontier.durable_end && frontier.durable_end <= frame_offset,
        "v8 FRONTIER has invalid physical prefix bounds"
    );

    Ok(())
}

fn validate_candidate(
    candidate: &WalV8FrontierCandidate,
    physical_header_digest: &[u8; 32],
    initial_prefix_digest: &WalV8Digest,
    frontiers: &[PrefixFrontier],
    checkpoints: &[PrefixCheckpoint],
) -> Result<()> {
    if candidate.frontier.generation == 0 {
        ensure!(
            candidate.frame_offset == HEADER_LEN_U64
                && candidate.frontier.ticket_end == 0
                && candidate.frontier.durable_end == HEADER_LEN_U64
                && candidate.frontier.prefix_digest == *initial_prefix_digest,
            "invalid v8 generation-zero candidate"
        );
        return Ok(());
    }
    let predecessor = retained_frontier(frontiers, candidate.frontier.durable_end)?;
    validate_frontier_prefix(
        candidate.frontier,
        candidate.frame_offset,
        predecessor,
        checkpoints,
    )?;
    let encoded = super::codec::encode_frontier_successor(
        candidate.frontier,
        predecessor.frontier,
        predecessor.frame_offset,
        &predecessor.frame_digest,
        candidate.frame_offset,
        *physical_header_digest,
        *initial_prefix_digest,
    )?;
    ensure!(
        frame_record_digest(&encoded)? == candidate.frame_digest,
        "v8 candidate FRONTIER differs from its canonical predecessor chain"
    );

    Ok(())
}

fn validate_anchor_prefix(
    anchor: ActiveBoundary,
    checkpoints: &[PrefixCheckpoint],
    frontiers: &[PrefixFrontier],
) -> Result<()> {
    let ticket_end = usize::try_from(anchor.ticket_end)?;
    let checkpoint = checkpoints
        .get(ticket_end)
        .context("v8 Active anchor ticket end exceeds verified DATA")?;
    ensure!(
        checkpoint.last_commit_ts == anchor.last_commit_ts
            && checkpoint.prefix_digest == anchor.prefix_digest,
        "v8 Active anchor timestamp or logical prefix digest mismatch"
    );
    if ticket_end == 0 {
        ensure!(
            anchor.durable_end == HEADER_LEN_U64,
            "empty v8 Active anchor has a noncanonical durable boundary"
        );
        return Ok(());
    }

    let predecessor = retained_frontier(frontiers, anchor.durable_end)?;
    let predecessor_end = predecessor
        .frame_offset
        .checked_add(FRAME_LEN_U64)
        .context("v8 Active anchor predecessor end overflows")?;
    if let Some(next_batch) = checkpoints.get(ticket_end + 1) {
        ensure!(
            next_batch.data_start >= anchor.durable_end,
            "v8 Active anchor splits a later DATA ticket"
        );
    }
    ensure!(
        anchor.durable_end == checkpoint.data_end.max(predecessor_end),
        "v8 Active anchor does not match its exact physical prefix"
    );

    Ok(())
}

fn candidate_covers_anchor(candidate: &WalV8FrontierCandidate, anchor: &ActiveBoundary) -> bool {
    let frontier = candidate.frontier;
    if frontier.ticket_end < anchor.ticket_end
        || frontier.durable_end < anchor.durable_end
        || frontier.last_commit_ts < anchor.last_commit_ts
    {
        return false;
    }

    if frontier.ticket_end == anchor.ticket_end {
        frontier.durable_end == anchor.durable_end
            && frontier.last_commit_ts == anchor.last_commit_ts
            && frontier.prefix_digest == anchor.prefix_digest
    } else {
        frontier.durable_end > anchor.durable_end && frontier.last_commit_ts > anchor.last_commit_ts
    }
}

fn retained_frontier(frontiers: &[PrefixFrontier], durable_end: u64) -> Result<PrefixFrontier> {
    let count = frontiers.partition_point(|frontier| {
        frontier
            .frame_offset
            .checked_add(FRAME_LEN_U64)
            .is_some_and(|end| end <= durable_end)
    });
    ensure!(count > 0, "v8 retained prefix omits generation zero");

    Ok(frontiers[count - 1])
}

fn read_frame<R: Read + Seek>(reader: &mut R, offset: u64) -> Result<[u8; FRAME_LEN]> {
    let mut bytes = [0; FRAME_LEN];
    reader
        .seek(SeekFrom::Start(offset))
        .with_context(|| format!("seek v8 WAL frame at {offset}"))?;
    reader
        .read_exact(&mut bytes)
        .with_context(|| format!("read v8 WAL frame at {offset}"))?;

    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use std::{
        fs::File,
        io::{self, Cursor, Read, Seek, SeekFrom, Write},
        os::unix::fs::MetadataExt,
    };

    #[cfg(feature = "chaos-testing")]
    use std::{
        os::unix::process::ExitStatusExt,
        process::{Command, Stdio},
        time::{Duration, Instant},
    };

    use anyhow::Result;
    use sha2::{Digest, Sha256};

    use super::*;
    use crate::pitr::{
        ArchiveEpochId, LIVE_WAL_V5_LIMITS, SegmentId, TimelineId, WalBatch, WalEntry,
        encode_v5_batch,
    };
    use crate::wal::v8::codec::{
        WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY, WalV8DataFragmentHeader, data_fragment_count,
        encode_data_frame, encode_frontier_successor, encode_generation_zero_frontier,
    };

    type EmptyImage = (Vec<u8>, [u8; 32], WalV8Frontier, [u8; 32]);

    fn test_header() -> WalV8Header {
        let archive_epoch_id = ArchiveEpochId([0x22; 16]);

        WalV8Header {
            timeline_id: TimelineId([0x11; 16]),
            archive_epoch_id,
            segment_id: SegmentId(7),
            predecessor: crate::pitr::ChainAnchor::Genesis { archive_epoch_id },
            incarnation: [0x44; 16],
            flags: 0,
            lane_id: 0,
            lane_count: 0,
        }
    }

    fn install_frame(image: &mut Vec<u8>, frame_offset: u64, frame: &[u8]) -> Result<()> {
        let start = usize::try_from(frame_offset)?;
        let end = start
            .checked_add(frame.len())
            .context("test frame end overflows")?;
        if image.len() < end {
            image.resize(end, 0);
        }
        image[start..end].copy_from_slice(frame);

        Ok(())
    }

    fn empty_image() -> Result<EmptyImage> {
        let header = test_header();
        let header_bytes = header.encode()?;
        let physical_header_digest: [u8; 32] = Sha256::digest(header_bytes).into();
        let initial_prefix_digest = header.initial_prefix_digest()?;
        let generation_zero_frame =
            encode_generation_zero_frontier(physical_header_digest, initial_prefix_digest)?;
        let generation_zero = WalV8Frontier::decode_body(
            &decode_frame_structural(
                &generation_zero_frame,
                HEADER_LEN_U64,
                &physical_header_digest,
                &initial_prefix_digest,
            )?
            .body,
        )?;
        let generation_zero_digest = frame_record_digest(&generation_zero_frame)?;
        let mut image = header_bytes.to_vec();
        install_frame(&mut image, HEADER_LEN_U64, &generation_zero_frame)?;

        Ok((
            image,
            physical_header_digest,
            generation_zero,
            generation_zero_digest,
        ))
    }

    fn append_batch(
        image: &mut Vec<u8>,
        physical_header_digest: [u8; 32],
        frame_offset: u64,
        ticket: u64,
        commit_ts: u64,
    ) -> Result<(u64, WalBatch, WalV8Digest, u64)> {
        let batch = WalBatch {
            commit_ts,
            recorded_at: RecordedAt {
                secs: 100 + i64::try_from(ticket)?,
                nanos: 123,
            },
            entries: vec![WalEntry::Put {
                key: format!("key-{ticket}").into_bytes(),
                value: format!("value-{ticket}").into_bytes(),
            }],
        };
        let encoded_v5 = encode_v5_batch(&batch, LIVE_WAL_V5_LIMITS)?;
        let data_len = usize::try_from(u32::from_be_bytes(
            encoded_v5[24..28]
                .try_into()
                .expect("v5 data length is four bytes"),
        ))?;
        let entries = &encoded_v5
            [crate::pitr::WAL_V5_BATCH_HEADER_LEN..crate::pitr::WAL_V5_BATCH_HEADER_LEN + data_len];
        let logical_header = WalV8LogicalBatchHeader {
            segment_ticket: ticket,
            commit_ts,
            recorded_at_secs: batch.recorded_at.secs,
            recorded_at_nanos: batch.recorded_at.nanos,
            entry_count: u32::try_from(batch.entries.len())?,
        }
        .encode(entries, LIVE_WAL_V5_LIMITS)?;
        let mut logical_bytes = Vec::with_capacity(logical_header.len() + entries.len());
        logical_bytes.extend_from_slice(&logical_header);
        logical_bytes.extend_from_slice(entries);

        let entry_digest = {
            let mut hasher = WalV8EntryHasher::new(u64::try_from(entries.len())?);
            hasher.update(entries)?;
            hasher.finish()?
        };
        let batch_digest = digest::batch_digest(&logical_header, &entry_digest);
        let logical_batch_len = u64::try_from(logical_bytes.len())?;

        let fragment_count = data_fragment_count(u64::try_from(logical_bytes.len())?)
            .context("test batch has no valid v8 fragment count")?;
        let fragment_count_usize = usize::try_from(fragment_count)?;
        for (fragment_index, payload) in logical_bytes
            .chunks(WAL_V8_DATA_FRAGMENT_PAYLOAD_CAPACITY)
            .enumerate()
        {
            let frame_offset = frame_offset
                .checked_add(
                    u64::try_from(fragment_index)?
                        .checked_mul(FRAME_LEN_U64)
                        .context("test fragment offset overflows")?,
                )
                .context("test fragment offset overflows")?;
            let fragment = WalV8DataFragmentHeader {
                segment_ticket: ticket,
                fragment_index: u32::try_from(fragment_index)?,
                fragment_count,
                batch_bytes: u64::try_from(logical_bytes.len())?,
            };
            let body = fragment.encode_body(payload)?;
            let frame = encode_data_frame(
                physical_header_digest,
                test_header().initial_prefix_digest()?,
                frame_offset,
                &body,
            )?;
            install_frame(image, frame_offset, &frame)?;
        }
        let end = frame_offset
            .checked_add(
                u64::try_from(fragment_count_usize)?
                    .checked_mul(FRAME_LEN_U64)
                    .context("test DATA end overflows")?,
            )
            .context("test DATA end overflows")?;

        Ok((end, batch, batch_digest, logical_batch_len))
    }

    struct FrontierAppend {
        previous: WalV8Frontier,
        previous_offset: u64,
        previous_digest: [u8; 32],
        frame_offset: u64,
        ticket_end: u64,
        durable_end: u64,
        last_commit_ts: u64,
        prefix_digest: WalV8Digest,
    }

    fn append_frontier(
        image: &mut Vec<u8>,
        physical_header_digest: [u8; 32],
        append: FrontierAppend,
    ) -> Result<(WalV8Frontier, [u8; 32])> {
        let FrontierAppend {
            previous,
            previous_offset,
            previous_digest,
            frame_offset,
            ticket_end,
            durable_end,
            last_commit_ts,
            prefix_digest,
        } = append;
        let frontier = WalV8Frontier {
            generation: previous.generation + 1,
            ticket_end,
            durable_end,
            last_commit_ts,
            prefix_digest,
            previous_frontier_offset: previous_offset,
            previous_frontier_digest: previous_digest,
        };
        let frame = encode_frontier_successor(
            frontier,
            previous,
            previous_offset,
            &previous_digest,
            frame_offset,
            physical_header_digest,
            test_header().initial_prefix_digest()?,
        )?;
        let frame_digest = frame_record_digest(&frame)?;
        install_frame(image, frame_offset, &frame)?;

        Ok((frontier, frame_digest))
    }

    fn active_boundary(frontier: WalV8Frontier) -> ActiveBoundary {
        let header = test_header();

        ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            ticket_end: frontier.ticket_end,
            durable_end: frontier.durable_end,
            last_commit_ts: frontier.last_commit_ts,
            prefix_digest: frontier.prefix_digest,
            wal_header_flags: 0,
            lane_id: 0,
            lane_count: 0,
        }
    }

    struct TwoBatchImage {
        bytes: Vec<u8>,
        physical_header_digest: [u8; 32],
        first_frontier: WalV8Frontier,
        first_frontier_digest: [u8; 32],
        last_frontier: WalV8Frontier,
        final_prefix: WalV8Digest,
    }

    fn two_batch_image() -> Result<TwoBatchImage> {
        let (mut bytes, physical_header_digest, generation_zero, generation_zero_digest) =
            empty_image()?;
        let initial_prefix = test_header().initial_prefix_digest()?;
        let (first_data_end, first_batch, first_batch_digest, first_batch_len) =
            append_batch(&mut bytes, physical_header_digest, 8192, 0, 10)?;
        let first_prefix =
            digest::advance_prefix(&initial_prefix, 0, first_batch_len, &first_batch_digest);
        let (first_frontier, first_frontier_digest) = append_frontier(
            &mut bytes,
            physical_header_digest,
            FrontierAppend {
                previous: generation_zero,
                previous_offset: HEADER_LEN_U64,
                previous_digest: generation_zero_digest,
                frame_offset: first_data_end,
                ticket_end: 1,
                durable_end: first_data_end,
                last_commit_ts: first_batch.commit_ts,
                prefix_digest: first_prefix,
            },
        )?;

        let (second_data_end, second_batch, second_batch_digest, second_batch_len) = append_batch(
            &mut bytes,
            physical_header_digest,
            first_data_end + FRAME_LEN_U64,
            1,
            20,
        )?;
        let final_prefix =
            digest::advance_prefix(&first_prefix, 1, second_batch_len, &second_batch_digest);
        let (last_frontier, _) = append_frontier(
            &mut bytes,
            physical_header_digest,
            FrontierAppend {
                previous: first_frontier,
                previous_offset: first_data_end,
                previous_digest: first_frontier_digest,
                frame_offset: second_data_end,
                ticket_end: 2,
                durable_end: second_data_end,
                last_commit_ts: second_batch.commit_ts,
                prefix_digest: final_prefix,
            },
        )?;

        Ok(TwoBatchImage {
            bytes,
            physical_header_digest,
            first_frontier,
            first_frontier_digest,
            last_frontier,
            final_prefix,
        })
    }

    fn discovery(
        image: &[u8],
        physical_header_digest: &[u8; 32],
    ) -> Result<WalV8FrontierDiscovery> {
        let mut reader = Cursor::new(image);

        discover_frontier_candidates(
            &mut reader,
            u64::try_from(image.len())?,
            physical_header_digest,
            &test_header().initial_prefix_digest()?,
        )
    }

    fn select(
        image: &[u8],
        physical_header_digest: &[u8; 32],
        anchors: &[ActiveBoundary],
    ) -> Result<WalV8RecoverySelection> {
        let mut reader = Cursor::new(image);
        let discovered = discovery(image, physical_header_digest)?;

        select_active_candidate(
            &mut reader,
            u64::try_from(image.len())?,
            &discovered,
            anchors,
            test_header().predecessor,
            LIVE_WAL_V5_LIMITS,
        )
    }

    fn installed_batches(
        path: impl AsRef<std::path::Path>,
        installed: &crate::wal::v8::install::WalV8InstalledRecovery,
    ) -> Result<Vec<WalBatch>> {
        let mut batches = Vec::new();
        crate::wal::v8::install::replay_installed_active_batches(
            path,
            installed,
            LIVE_WAL_V5_LIMITS,
            |batch| {
                batches.push(batch.clone());

                Ok(())
            },
        )?;

        Ok(batches)
    }

    struct FailingReader {
        cursor: Cursor<Vec<u8>>,
        fail_at: u64,
    }

    impl Read for FailingReader {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            if self.cursor.position() == self.fail_at {
                return Err(io::Error::other("injected recovery read failure"));
            }

            self.cursor.read(buffer)
        }
    }

    impl Seek for FailingReader {
        fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
            self.cursor.seek(position)
        }
    }

    #[test]
    fn active_recovery_selects_latest_frontier_and_checks_intermediate_anchor() -> Result<()> {
        let image = two_batch_image()?;
        let anchor = active_boundary(image.first_frontier);
        let selected = select(&image.bytes, &image.physical_header_digest, &[anchor])?;

        assert_eq!(selected.candidate.frontier, image.last_frontier);
        assert_eq!(
            selected.candidate.frontier.prefix_digest,
            image.final_prefix
        );
        assert_eq!(selected.batches.len(), 2);
        assert_eq!(selected.batches[0].commit_ts, 10);
        assert_eq!(selected.batches[1].commit_ts, 20);
        assert_eq!(selected.last_frontier, image.first_frontier);
        assert_eq!(selected.diagnostics, WalV8RecoveryDiagnostics::default());
        assert_eq!(
            selected.last_frontier_offset,
            image.first_frontier.durable_end
        );
        assert_eq!(selected.last_frontier_digest, image.first_frontier_digest);

        let mut bad_anchor = anchor;
        bad_anchor.prefix_digest[0] ^= 1;
        assert!(select(&image.bytes, &image.physical_header_digest, &[bad_anchor],).is_err());

        Ok(())
    }

    #[test]
    fn sealed_candidate_keeps_compact_index_and_streams_batches() -> Result<()> {
        let image = two_batch_image()?;
        let boundary = active_boundary(image.last_frontier);
        let discovered = discovery(&image.bytes, &image.physical_header_digest)?;
        let mut reader = Cursor::new(image.bytes.clone());
        let (selection, tickets) = select_sealed_candidate_for_index(
            &mut reader,
            u64::try_from(image.bytes.len())?,
            &discovered,
            &[boundary],
            test_header().predecessor,
            LIVE_WAL_V5_LIMITS,
        )?;

        assert!(selection.batches.is_empty());
        assert_eq!(tickets.len(), 2);
        let mut replayed = Vec::new();
        replay_selected_batches(
            &mut reader,
            &selection,
            &tickets,
            LIVE_WAL_V5_LIMITS,
            |batch| {
                replayed.push(batch);

                Ok(())
            },
        )?;
        assert_eq!(
            replayed
                .iter()
                .map(|batch| batch.commit_ts)
                .collect::<Vec<_>>(),
            [10, 20]
        );

        Ok(())
    }

    #[test]
    fn active_recovery_falls_back_to_older_candidate_above_hard_anchor() -> Result<()> {
        let mut image = two_batch_image()?;
        let data_offset = usize::try_from(image.first_frontier.durable_end + FRAME_LEN_U64)?;
        image.bytes[data_offset + 64] ^= 0x80;
        let anchor = active_boundary(image.first_frontier);
        let selected = select(&image.bytes, &image.physical_header_digest, &[anchor])?;

        assert_eq!(selected.candidate.frontier, image.first_frontier);
        assert_eq!(selected.batches.len(), 1);
        assert_eq!(selected.batches[0].commit_ts, 10);
        let diagnostics = &selected.diagnostics;
        assert_eq!(diagnostics.rejected_newer_candidate_count, 1);
        assert_eq!(diagnostics.rejected_newer_candidates.len(), 1);
        let rejected = &diagnostics.rejected_newer_candidates[0];
        assert_eq!(rejected.frame_offset, image.last_frontier.durable_end);
        assert_eq!(rejected.durable_end, image.last_frontier.durable_end);
        assert_eq!(rejected.ticket_end, 2);
        assert!(rejected.reason.contains("CRC mismatch"));
        assert!(rejected.reason.contains(&data_offset.to_string()));
        assert_eq!(
            diagnostics.discarded_physical_tail,
            Some((
                image.first_frontier.durable_end,
                u64::try_from(image.bytes.len())?
            ))
        );
        assert!(
            select(
                &image.bytes,
                &image.physical_header_digest,
                &[active_boundary(image.last_frontier)],
            )
            .is_err(),
            "fallback must still reject a damaged hard anchor"
        );

        Ok(())
    }

    #[test]
    fn active_recovery_does_not_report_only_speculative_tail_damage() -> Result<()> {
        let mut image = two_batch_image()?;
        let marker_offset = usize::try_from(image.last_frontier.durable_end)?;
        image.bytes.truncate(marker_offset);
        let speculative_data = usize::try_from(image.first_frontier.durable_end + FRAME_LEN_U64)?;
        image.bytes[speculative_data + 64] ^= 1;
        image.bytes.extend_from_slice(b"partial tail");
        let anchor = active_boundary(image.first_frontier);

        let selected = select(&image.bytes, &image.physical_header_digest, &[anchor])?;

        assert_eq!(selected.candidate.frontier, image.first_frontier);
        assert_eq!(selected.diagnostics, WalV8RecoveryDiagnostics::default());

        Ok(())
    }

    #[test]
    fn active_recovery_discards_a_completed_successor_behind_a_missing_head() -> Result<()> {
        let (mut image, physical_header_digest, generation_zero, _) = empty_image()?;
        let normalized_len = u64::try_from(image.len())?;
        let first_data_offset = normalized_len;
        let (first_data_end, _, _, _) =
            append_batch(&mut image, physical_header_digest, first_data_offset, 0, 10)?;
        append_batch(&mut image, physical_header_digest, first_data_end, 1, 20)?;

        let first_data_start = usize::try_from(first_data_offset)?;
        let first_data_end = usize::try_from(first_data_end)?;
        image[first_data_start..first_data_end].fill(0);

        let directory = tempfile::tempdir()?;
        let path = directory.path().join("active-v8.wal");
        std::fs::write(&path, image)?;
        let original = std::fs::metadata(&path)?;
        let installed = crate::wal::v8::install::recover_and_install_active(
            &path,
            &[active_boundary(generation_zero)],
            test_header().predecessor,
            LIVE_WAL_V5_LIMITS,
            crate::wal::MAX_WAL_FILE_SIZE,
        )?;

        let normalized = std::fs::metadata(&path)?;
        assert_ne!(original.ino(), normalized.ino());
        assert_eq!(installed.next_ticket, 0);
        assert_eq!(installed.image_len, normalized_len);
        assert!(installed_batches(&path, &installed)?.is_empty());

        Ok(())
    }

    #[test]
    fn active_recovery_reports_newer_structurally_invalid_frontiers() -> Result<()> {
        for (byte_offset, expected_reason) in [
            (60, "frame CRC mismatch"),
            (48, "frame offset mismatch"),
            (16, "frame header digest mismatch"),
        ] {
            let mut image = two_batch_image()?;
            let marker_offset = usize::try_from(image.last_frontier.durable_end)?;
            image.bytes[marker_offset + byte_offset] ^= 1;

            let selected = select(
                &image.bytes,
                &image.physical_header_digest,
                &[active_boundary(image.first_frontier)],
            )?;

            assert_eq!(selected.candidate.frontier, image.first_frontier);
            let diagnostics = &selected.diagnostics;
            assert_eq!(diagnostics.rejected_newer_candidate_count, 0);
            assert_eq!(diagnostics.rejected_newer_frontiers.len(), 1);
            let rejected = &diagnostics.rejected_newer_frontiers[0];
            assert_eq!(rejected.frame_offset, image.last_frontier.durable_end);
            assert_eq!(rejected.frame_end, u64::try_from(image.bytes.len())?);
            assert!(
                rejected.reason.contains(expected_reason),
                "{}",
                rejected.reason
            );
            assert!(!diagnostics.rejected_newer_frontiers_may_be_truncated);
            assert_eq!(
                diagnostics.discarded_physical_tail,
                Some((
                    image.first_frontier.durable_end,
                    u64::try_from(image.bytes.len())?
                ))
            );
        }

        Ok(())
    }

    #[test]
    fn active_recovery_reports_partial_frontier_header_and_propagates_read_failure() -> Result<()> {
        let mut image = two_batch_image()?;
        let marker_offset = usize::try_from(image.last_frontier.durable_end)?;
        image.bytes.truncate(marker_offset + 128);
        let selected = select(
            &image.bytes,
            &image.physical_header_digest,
            &[active_boundary(image.first_frontier)],
        )?;
        let rejected = &selected.diagnostics.rejected_newer_frontiers;
        assert_eq!(rejected.len(), 1);
        assert_eq!(rejected[0].frame_offset, u64::try_from(marker_offset)?);
        assert_eq!(rejected[0].frame_end, u64::try_from(image.bytes.len())?);
        assert!(rejected[0].reason.contains("truncated v8 FRONTIER frame"));

        let mut reader = FailingReader {
            cursor: Cursor::new(image.bytes.clone()),
            fail_at: u64::try_from(marker_offset)?,
        };
        let error = discover_frontier_candidates(
            &mut reader,
            u64::try_from(image.bytes.len())?,
            &image.physical_header_digest,
            &test_header().initial_prefix_digest()?,
        )
        .expect_err("a partial-frame header read failure must remain fatal");
        assert!(format!("{error:#}").contains("injected recovery read failure"));

        Ok(())
    }

    #[test]
    fn active_recovery_ignores_invalid_markers_in_the_selected_speculative_gap() -> Result<()> {
        let mut image = two_batch_image()?;
        let marker_offset = usize::try_from(image.last_frontier.durable_end)?;
        image.bytes[marker_offset + 60] ^= 1;
        let (_, _, generation_zero, generation_zero_digest) = empty_image()?;
        let relocated_offset = u64::try_from(image.bytes.len())?;
        let relocated = encode_frontier_successor(
            image.first_frontier,
            generation_zero,
            HEADER_LEN_U64,
            &generation_zero_digest,
            relocated_offset,
            image.physical_header_digest,
            test_header().initial_prefix_digest()?,
        )?;
        install_frame(&mut image.bytes, relocated_offset, &relocated)?;

        let selected = select(
            &image.bytes,
            &image.physical_header_digest,
            &[active_boundary(image.first_frontier)],
        )?;
        assert_eq!(selected.candidate.frame_offset, relocated_offset);
        assert_eq!(selected.diagnostics, WalV8RecoveryDiagnostics::default());

        Ok(())
    }

    #[test]
    fn active_recovery_bounds_structurally_invalid_frontier_diagnostics() -> Result<()> {
        let mut image = two_batch_image()?;
        let marker_offset = usize::try_from(image.last_frontier.durable_end)?;
        let mut invalid_marker = image.bytes[marker_offset..].to_vec();
        invalid_marker[60] ^= 1;
        image.bytes[marker_offset..].copy_from_slice(&invalid_marker);
        for _ in 0..MAX_REJECTED_CANDIDATE_DIAGNOSTICS + 6 {
            image.bytes.extend_from_slice(&invalid_marker);
        }

        let selected = select(
            &image.bytes,
            &image.physical_header_digest,
            &[active_boundary(image.first_frontier)],
        )?;
        assert_eq!(selected.candidate.frontier, image.first_frontier);
        assert_eq!(
            selected.diagnostics.rejected_newer_frontiers.len(),
            MAX_REJECTED_CANDIDATE_DIAGNOSTICS
        );
        assert!(
            selected
                .diagnostics
                .rejected_newer_frontiers_may_be_truncated
        );

        Ok(())
    }

    #[test]
    fn active_recovery_bounds_rejected_marker_diagnostics() -> Result<()> {
        let mut image = two_batch_image()?;
        let mut bad_prefix = image.final_prefix;
        bad_prefix[0] ^= 1;
        let count = MAX_REJECTED_CANDIDATE_DIAGNOSTICS + 6;
        for index in 0..count {
            append_frontier(
                &mut image.bytes,
                image.physical_header_digest,
                FrontierAppend {
                    previous: image.first_frontier,
                    previous_offset: image.first_frontier.durable_end,
                    previous_digest: image.first_frontier_digest,
                    frame_offset: image.last_frontier.durable_end
                        + u64::try_from(index)? * FRAME_LEN_U64,
                    ticket_end: image.last_frontier.ticket_end,
                    durable_end: image.last_frontier.durable_end,
                    last_commit_ts: image.last_frontier.last_commit_ts,
                    prefix_digest: bad_prefix,
                },
            )?;
        }
        let selected = select(
            &image.bytes,
            &image.physical_header_digest,
            &[active_boundary(image.first_frontier)],
        )?;

        assert_eq!(selected.candidate.frontier, image.first_frontier);
        assert_eq!(
            selected.diagnostics.rejected_newer_candidate_count,
            u64::try_from(count)?
        );
        assert_eq!(
            selected.diagnostics.rejected_newer_candidates.len(),
            MAX_REJECTED_CANDIDATE_DIAGNOSTICS
        );
        assert!(
            selected
                .diagnostics
                .rejected_newer_candidates
                .iter()
                .all(|candidate| candidate.reason.contains("logical prefix digest mismatch"))
        );

        Ok(())
    }

    #[test]
    fn active_recovery_does_not_fallback_after_a_prefix_read_error() -> Result<()> {
        let image = two_batch_image()?;
        let discovered = discovery(&image.bytes, &image.physical_header_digest)?;
        let mut reader = FailingReader {
            cursor: Cursor::new(image.bytes.clone()),
            fail_at: image.first_frontier.durable_end + FRAME_LEN_U64,
        };
        let error = match select_active_candidate(
            &mut reader,
            u64::try_from(image.bytes.len())?,
            &discovered,
            &[active_boundary(image.first_frontier)],
            test_header().predecessor,
            LIVE_WAL_V5_LIMITS,
        ) {
            Err(error) => error,
            Ok(_) => anyhow::bail!("an I/O failure in the candidate prefix was ignored"),
        };

        assert!(format!("{error:#}").contains("injected recovery read failure"));

        Ok(())
    }

    #[test]
    fn active_recovery_normalizes_fallback_into_a_fresh_inode() -> Result<()> {
        let fixture = two_batch_image()?;
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("active-v8.wal");
        let mut damaged = fixture.bytes.clone();
        let second_data_offset =
            usize::try_from(fixture.first_frontier.durable_end + FRAME_LEN_U64)?;
        damaged[second_data_offset + 64] ^= 0x80;
        std::fs::write(&path, damaged)?;
        let original = std::fs::metadata(&path)?;
        let anchor = active_boundary(fixture.first_frontier);
        let header = test_header();
        let installed = crate::wal::v8::install::recover_and_install_active(
            &path,
            &[anchor],
            header.predecessor,
            LIVE_WAL_V5_LIMITS,
            crate::wal::MAX_WAL_FILE_SIZE,
        )?;

        let installed_metadata = std::fs::metadata(&path)?;
        assert_ne!(original.ino(), installed_metadata.ino());
        assert_eq!(installed.next_ticket, 1);
        assert_eq!(installed.frontier.ticket_end, 1);
        assert_eq!(
            installed
                .selection
                .diagnostics
                .rejected_newer_candidate_count,
            1
        );
        assert!(
            installed.selection.diagnostics.rejected_newer_candidates[0]
                .reason
                .contains("CRC mismatch")
        );
        assert_eq!(
            installed.image_len,
            fixture.first_frontier.durable_end + FRAME_LEN_U64
        );
        assert_eq!(installed_batches(&path, &installed)?.len(), 1);
        assert_eq!(installed_metadata.len(), installed.image_len);

        let mut installed_file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)?;
        let mut magic = [0; 1];
        installed_file.read_exact(&mut magic)?;
        installed_file.seek(SeekFrom::Start(0))?;
        installed_file.write_all(&[magic[0] ^ 0xff])?;
        installed_file.sync_all()?;
        assert!(installed_batches(&path, &installed).is_err());
        installed_file.seek(SeekFrom::Start(0))?;
        installed_file.write_all(&magic)?;
        installed_file.sync_all()?;
        drop(installed_file);

        let mut installed_file = File::open(&path)?;
        let initial_prefix_digest = header.initial_prefix_digest()?;
        let discovered = discover_frontier_candidates(
            &mut installed_file,
            installed.image_len,
            &installed.header_digest,
            &initial_prefix_digest,
        )?;
        let reopened = select_active_candidate(
            &mut installed_file,
            installed.image_len,
            &discovered,
            &installed.selection.hard_anchors,
            header.predecessor,
            LIVE_WAL_V5_LIMITS,
        )?;
        assert_eq!(reopened.active_boundary, installed.active_boundary);
        assert_eq!(reopened.candidate.frontier, installed.frontier);
        assert_eq!(reopened.batches.len(), 1);
        assert_eq!(reopened.diagnostics, WalV8RecoveryDiagnostics::default());

        Ok(())
    }

    #[test]
    fn sealing_recovery_is_strict_and_installs_the_exact_immutable_image() -> Result<()> {
        let fixture = two_batch_image()?;
        let active = active_boundary(fixture.last_frontier);
        let sealed_end = u64::try_from(fixture.bytes.len())?;
        let mut image = Cursor::new(fixture.bytes.clone());
        let (seal, seal_bytes) = crate::pitr::seal::build_v8_seal_from_reader(
            &mut image,
            sealed_end,
            active,
            test_header().predecessor,
        )?;
        let boundary = seal.boundary;

        let directory = tempfile::tempdir()?;
        let path = directory.path().join("active-v8.wal");
        let mut source_with_tail = fixture.bytes.clone();
        source_with_tail.extend_from_slice(&[0xa5; FRAME_LEN]);
        std::fs::write(&path, source_with_tail)?;
        let seal_path = path.with_extension("seal");
        std::fs::write(&seal_path, &seal_bytes)?;
        let original_metadata = std::fs::metadata(&path)?;

        let recovered = crate::wal::v8::install::recover_sealing_active(
            &path,
            boundary,
            test_header().predecessor,
            crate::wal::MAX_WAL_FILE_SIZE,
        )?;

        assert_eq!(recovered.seal, seal);
        assert_eq!(recovered.seal_bytes, seal_bytes);
        assert_eq!(recovered.image_len, sealed_end);
        assert_eq!(recovered.installed_dev, std::fs::metadata(&path)?.dev());
        assert_eq!(recovered.installed_ino, std::fs::metadata(&path)?.ino());
        assert_ne!(original_metadata.ino(), recovered.installed_ino);
        assert_eq!(std::fs::read(&path)?, fixture.bytes);
        assert_eq!(std::fs::read(&seal_path)?, seal_bytes);

        let corrupt_sidecar_path = directory.path().join("bad-sidecar.wal");
        std::fs::write(&corrupt_sidecar_path, &fixture.bytes)?;
        let mut corrupt_sidecar = seal_bytes.clone();
        let last = corrupt_sidecar.len() - 1;
        corrupt_sidecar[last] ^= 1;
        std::fs::write(corrupt_sidecar_path.with_extension("seal"), corrupt_sidecar)?;
        assert!(
            crate::wal::v8::install::recover_sealing_active(
                &corrupt_sidecar_path,
                boundary,
                test_header().predecessor,
                crate::wal::MAX_WAL_FILE_SIZE,
            )
            .is_err()
        );
        assert_eq!(std::fs::read(&corrupt_sidecar_path)?, fixture.bytes);

        let mismatched_sidecar_path = directory.path().join("mismatched-sidecar.wal");
        std::fs::write(&mismatched_sidecar_path, &fixture.bytes)?;
        let mismatched_seal_path = mismatched_sidecar_path.with_extension("seal");
        let original_mismatched_inode = std::fs::metadata(&mismatched_sidecar_path)?.ino();
        let mut mismatched_seal = seal.clone();
        mismatched_seal.entries[0].commit_ts += 1;
        let mismatched_seal_bytes = mismatched_seal.encode()?;
        crate::pitr::seal::V8Seal::decode(&mismatched_seal_bytes, boundary.sealed_end)?;
        std::fs::write(&mismatched_seal_path, mismatched_seal_bytes)?;
        assert!(
            crate::wal::v8::install::recover_sealing_active(
                &mismatched_sidecar_path,
                boundary,
                test_header().predecessor,
                crate::wal::MAX_WAL_FILE_SIZE,
            )
            .is_err()
        );
        assert_eq!(std::fs::read(&mismatched_sidecar_path)?, fixture.bytes);
        assert_eq!(
            std::fs::metadata(&mismatched_sidecar_path)?.ino(),
            original_mismatched_inode,
            "a valid but mismatched seal sidecar must be rejected before WAL replacement"
        );

        let corrupt_wal_path = directory.path().join("bad-wal.wal");
        let mut corrupt_wal = fixture.bytes.clone();
        corrupt_wal[8192 + 64 + 10] ^= 1;
        std::fs::write(&corrupt_wal_path, &corrupt_wal)?;
        assert!(
            crate::wal::v8::install::recover_sealing_active(
                &corrupt_wal_path,
                boundary,
                test_header().predecessor,
                crate::wal::MAX_WAL_FILE_SIZE,
            )
            .is_err()
        );
        assert_eq!(std::fs::read(&corrupt_wal_path)?, corrupt_wal);

        Ok(())
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn failpoint_sealing_recovery_crashes_at_install_boundaries_and_retries() -> Result<()> {
        const CHILD_WAL_ENV: &str = "TOY_KV_V8_SEALING_RECOVERY_CHILD_WAL";
        const CRASH_POINTS: [&str; 4] = [
            "wal_v8.sealing_recovery.after_temp_write_before_sync",
            "wal_v8.sealing_recovery.after_temp_sync_before_rename",
            "wal_v8.sealing_recovery.after_rename_before_directory_sync",
            "wal_v8.sealing_recovery.after_directory_sync",
        ];
        const TEST_NAME: &str = "wal::v8::recovery::tests::failpoint_sealing_recovery_crashes_at_install_boundaries_and_retries";

        if let Some(wal_path) = std::env::var_os(CHILD_WAL_ENV) {
            let fixture = two_batch_image()?;
            let active = active_boundary(fixture.last_frontier);
            let mut image = Cursor::new(fixture.bytes.clone());
            let (seal, _) = crate::pitr::seal::build_v8_seal_from_reader(
                &mut image,
                u64::try_from(fixture.bytes.len())?,
                active,
                test_header().predecessor,
            )?;
            crate::wal::v8::install::recover_sealing_active(
                wal_path,
                seal.boundary,
                test_header().predecessor,
                crate::wal::MAX_WAL_FILE_SIZE,
            )?;
            anyhow::bail!("configured Sealing v8 recovery crash point did not stop the child")
        }

        let fixture = two_batch_image()?;
        let active = active_boundary(fixture.last_frontier);
        let mut image = Cursor::new(fixture.bytes.clone());
        let (seal, seal_bytes) = crate::pitr::seal::build_v8_seal_from_reader(
            &mut image,
            u64::try_from(fixture.bytes.len())?,
            active,
            test_header().predecessor,
        )?;
        let boundary = seal.boundary;

        for crash_point in CRASH_POINTS {
            let directory = tempfile::tempdir()?;
            let wal_path = directory.path().join("active-v8.wal");
            let marker_path = directory.path().join("crash.marker");
            let mut source_with_tail = fixture.bytes.clone();
            source_with_tail.extend_from_slice(&[0xa5; FRAME_LEN]);
            std::fs::write(&wal_path, source_with_tail)?;
            std::fs::write(wal_path.with_extension("seal"), &seal_bytes)?;

            // Repeat interruption at each boundary to verify retry cleanup of
            // both pre-rename temporary images and post-rename directory state.
            for _ in 0..2 {
                let _ = std::fs::remove_file(&marker_path);
                let mut child = Command::new(std::env::current_exe()?);
                child
                    .arg("--exact")
                    .arg(TEST_NAME)
                    .arg("--nocapture")
                    .env(CHILD_WAL_ENV, &wal_path)
                    .env(
                        crate::chaos::failpoint::PARALLEL_WAL_CRASH_POINT_ENV,
                        crash_point,
                    )
                    .env(
                        crate::chaos::failpoint::PARALLEL_WAL_CRASH_OCCURRENCE_ENV,
                        "1",
                    )
                    .env(
                        crate::chaos::failpoint::PARALLEL_WAL_CRASH_MARKER_ENV,
                        &marker_path,
                    )
                    .stdout(Stdio::null())
                    .stderr(Stdio::null());
                let mut child = child.spawn()?;
                let deadline = Instant::now() + Duration::from_secs(30);
                loop {
                    if marker_path.is_file() {
                        break;
                    }
                    if let Some(status) = child.try_wait()? {
                        anyhow::bail!(
                            "Sealing v8 recovery child exited before reaching {crash_point}: {status}"
                        );
                    }
                    if Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        anyhow::bail!("Sealing v8 recovery child did not reach {crash_point}");
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }

                child.kill()?;
                let status = child.wait()?;
                ensure!(
                    status.signal() == Some(libc::SIGKILL),
                    "Sealing v8 recovery child was not killed at {crash_point}: {status}"
                );
                ensure!(
                    std::fs::read_to_string(&marker_path)?.trim() == crash_point,
                    "Sealing v8 recovery child reached an unexpected crash point"
                );
            }

            let recovered = crate::wal::v8::install::recover_sealing_active(
                &wal_path,
                boundary,
                test_header().predecessor,
                crate::wal::MAX_WAL_FILE_SIZE,
            )?;
            assert_eq!(recovered.seal, seal);
            assert_eq!(recovered.seal_bytes, seal_bytes);
            assert_eq!(std::fs::read(&wal_path)?, fixture.bytes);
            assert_eq!(std::fs::read(wal_path.with_extension("seal"))?, seal_bytes);
            for entry in std::fs::read_dir(directory.path())? {
                let entry = entry?;
                ensure!(
                    !entry
                        .file_name()
                        .as_encoded_bytes()
                        .starts_with(b".toy-kv-v8-recovery-"),
                    "successful Sealing recovery retry left a stale v8 recovery image"
                );
            }
        }

        Ok(())
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn failpoint_sealing_recovery_install_errors_preserve_or_install_the_immutable_image()
    -> Result<()> {
        const FAILURES: [(&str, &str, bool); 3] = [
            (
                "wal_v8.sealing_recovery.before_temp_sync",
                "injected immutable v8 recovery image sync failure",
                false,
            ),
            (
                "wal_v8.sealing_recovery.before_rename",
                "injected immutable v8 recovery rename failure",
                false,
            ),
            (
                "wal_v8.sealing_recovery.before_directory_sync",
                "injected immutable v8 recovery directory sync failure",
                true,
            ),
        ];

        let fixture = two_batch_image()?;
        let active = active_boundary(fixture.last_frontier);
        let mut image = Cursor::new(fixture.bytes.clone());
        let (seal, seal_bytes) = crate::pitr::seal::build_v8_seal_from_reader(
            &mut image,
            u64::try_from(fixture.bytes.len())?,
            active,
            test_header().predecessor,
        )?;
        let boundary = seal.boundary;
        let mut source_with_tail = fixture.bytes.clone();
        source_with_tail.extend_from_slice(&[0xa5; FRAME_LEN]);

        for (failpoint, expected_error, rename_completed) in FAILURES {
            let directory = tempfile::tempdir()?;
            let wal_path = directory.path().join("active-v8.wal");
            std::fs::write(&wal_path, &source_with_tail)?;
            std::fs::write(wal_path.with_extension("seal"), &seal_bytes)?;
            let original = std::fs::read(&wal_path)?;
            let scenario = crate::chaos::failpoint::FailScenario::setup();
            crate::chaos::failpoint::cfg(failpoint, "return").map_err(anyhow::Error::msg)?;
            let operation = crate::wal::v8::install::recover_sealing_active(
                &wal_path,
                boundary,
                test_header().predecessor,
                crate::wal::MAX_WAL_FILE_SIZE,
            );
            crate::chaos::failpoint::cfg(failpoint, "off").map_err(anyhow::Error::msg)?;
            scenario.teardown();

            let error = operation
                .err()
                .context("Sealing v8 recovery succeeded despite an injected install failure")?;
            ensure!(
                format!("{error:#}").contains(expected_error),
                "unexpected Sealing v8 recovery error: {error:#}"
            );
            let image_after_failure = std::fs::read(&wal_path)?;
            if rename_completed {
                ensure!(
                    image_after_failure == fixture.bytes,
                    "directory-sync failure must leave the exact immutable WAL installed"
                );
            } else {
                ensure!(
                    image_after_failure == original,
                    "pre-rename failure must preserve the source WAL"
                );
            }

            let recovered = crate::wal::v8::install::recover_sealing_active(
                &wal_path,
                boundary,
                test_header().predecessor,
                crate::wal::MAX_WAL_FILE_SIZE,
            )?;
            assert_eq!(recovered.seal, seal);
            assert_eq!(recovered.seal_bytes, seal_bytes);
            assert_eq!(std::fs::read(&wal_path)?, fixture.bytes);
        }

        Ok(())
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn failpoint_active_recovery_crashes_at_install_boundaries_and_retries() -> Result<()> {
        const CHILD_WAL_ENV: &str = "TOY_KV_V8_RECOVERY_CHILD_WAL";
        const CRASH_POINTS: [&str; 4] = [
            "wal_v8.recovery.after_temp_write_before_sync",
            "wal_v8.recovery.after_temp_sync_before_rename",
            "wal_v8.recovery.after_rename_before_directory_sync",
            "wal_v8.recovery.after_directory_sync",
        ];
        const TEST_NAME: &str = "wal::v8::recovery::tests::failpoint_active_recovery_crashes_at_install_boundaries_and_retries";

        if let Some(wal_path) = std::env::var_os(CHILD_WAL_ENV) {
            let fixture = two_batch_image()?;
            crate::wal::v8::install::recover_and_install_active(
                wal_path,
                &[active_boundary(fixture.first_frontier)],
                test_header().predecessor,
                LIVE_WAL_V5_LIMITS,
                crate::wal::MAX_WAL_FILE_SIZE,
            )?;
            anyhow::bail!("configured V8 recovery crash point did not stop the child")
        }

        let fixture = two_batch_image()?;
        let anchor = active_boundary(fixture.first_frontier);
        for crash_point in CRASH_POINTS {
            let directory = tempfile::tempdir()?;
            let wal_path = directory.path().join("active-v8.wal");
            let marker_path = directory.path().join("crash.marker");
            let mut damaged = fixture.bytes.clone();
            let second_data_offset =
                usize::try_from(fixture.first_frontier.durable_end + FRAME_LEN_U64)?;
            damaged[second_data_offset + 64] ^= 0x80;
            std::fs::write(&wal_path, damaged)?;

            // Repeated interruption also verifies that a retry removes any
            // stale temporary image from the previous attempt.
            for _ in 0..2 {
                let _ = std::fs::remove_file(&marker_path);
                let mut child = Command::new(std::env::current_exe()?);
                child
                    .arg("--exact")
                    .arg(TEST_NAME)
                    .arg("--nocapture")
                    .env(CHILD_WAL_ENV, &wal_path)
                    .env(
                        crate::chaos::failpoint::PARALLEL_WAL_CRASH_POINT_ENV,
                        crash_point,
                    )
                    .env(
                        crate::chaos::failpoint::PARALLEL_WAL_CRASH_OCCURRENCE_ENV,
                        "1",
                    )
                    .env(
                        crate::chaos::failpoint::PARALLEL_WAL_CRASH_MARKER_ENV,
                        &marker_path,
                    )
                    .stdout(Stdio::null())
                    .stderr(Stdio::null());
                let mut child = child.spawn()?;
                let deadline = Instant::now() + Duration::from_secs(30);
                loop {
                    if marker_path.is_file() {
                        break;
                    }
                    if let Some(status) = child.try_wait()? {
                        anyhow::bail!(
                            "V8 recovery child exited before reaching {crash_point}: {status}"
                        );
                    }
                    if Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        anyhow::bail!("V8 recovery child did not reach {crash_point}");
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }

                child.kill()?;
                let status = child.wait()?;
                ensure!(
                    status.signal() == Some(libc::SIGKILL),
                    "V8 recovery child was not killed at {crash_point}: {status}"
                );
                ensure!(
                    std::fs::read_to_string(&marker_path)?.trim() == crash_point,
                    "V8 recovery child reached an unexpected crash point"
                );
            }

            let recovered = crate::wal::v8::install::recover_and_install_active(
                &wal_path,
                &[anchor],
                test_header().predecessor,
                LIVE_WAL_V5_LIMITS,
                crate::wal::MAX_WAL_FILE_SIZE,
            )?;
            assert_eq!(recovered.active_boundary, anchor);
            assert_eq!(recovered.frontier.ticket_end, 1);
            let recovered_batches = installed_batches(&wal_path, &recovered)?;
            assert_eq!(recovered_batches[0].commit_ts, 10);
            for entry in std::fs::read_dir(directory.path())? {
                let entry = entry?;
                ensure!(
                    !entry
                        .file_name()
                        .as_encoded_bytes()
                        .starts_with(b".toy-kv-v8-recovery-"),
                    "successful retry left a stale v8 recovery image"
                );
            }

            let reopened = crate::wal::v8::install::recover_and_install_active(
                &wal_path,
                &[anchor],
                test_header().predecessor,
                LIVE_WAL_V5_LIMITS,
                crate::wal::MAX_WAL_FILE_SIZE,
            )?;
            assert_eq!(reopened.active_boundary, anchor);
            assert_eq!(reopened.frontier, recovered.frontier);
            assert_eq!(installed_batches(&wal_path, &reopened)?, recovered_batches);
        }

        Ok(())
    }

    #[cfg(feature = "chaos-testing")]
    #[test]
    fn failpoint_active_recovery_install_errors_preserve_or_recover_the_anchor() -> Result<()> {
        const FAILURES: [(&str, &str, bool); 3] = [
            (
                "wal_v8.recovery.before_temp_sync",
                "injected Active v8 recovery image sync failure",
                false,
            ),
            (
                "wal_v8.recovery.before_rename",
                "injected Active v8 recovery rename failure",
                false,
            ),
            (
                "wal_v8.recovery.before_directory_sync",
                "injected Active v8 recovery directory sync failure",
                true,
            ),
        ];
        // The directory-sync error is injected before the first sync syscall;
        // recovery cleanup retries that sync after the renamed image is found.

        let fixture = two_batch_image()?;
        let anchor = active_boundary(fixture.first_frontier);
        let mut damaged = fixture.bytes.clone();
        let second_data_offset =
            usize::try_from(fixture.first_frontier.durable_end + FRAME_LEN_U64)?;
        damaged[second_data_offset + 64] ^= 0x80;

        for (failpoint, expected_error, rename_completed) in FAILURES {
            let directory = tempfile::tempdir()?;
            let wal_path = directory.path().join("active-v8.wal");
            std::fs::write(&wal_path, &damaged)?;
            let original = std::fs::read(&wal_path)?;
            let scenario = crate::chaos::failpoint::FailScenario::setup();
            crate::chaos::failpoint::cfg(failpoint, "return").map_err(anyhow::Error::msg)?;
            let operation = crate::wal::v8::install::recover_and_install_active(
                &wal_path,
                &[anchor],
                test_header().predecessor,
                LIVE_WAL_V5_LIMITS,
                crate::wal::MAX_WAL_FILE_SIZE,
            );
            crate::chaos::failpoint::cfg(failpoint, "off").map_err(anyhow::Error::msg)?;
            scenario.teardown();

            let error = operation
                .err()
                .context("Active v8 recovery succeeded despite an injected install failure")?;
            ensure!(
                format!("{error:#}").contains(expected_error),
                "unexpected Active v8 recovery error: {error:#}"
            );
            let image_after_failure = std::fs::read(&wal_path)?;
            if rename_completed {
                ensure!(
                    image_after_failure != original,
                    "directory-sync failure should happen after WAL replacement"
                );
            } else {
                ensure!(
                    image_after_failure == original,
                    "pre-rename failure must preserve the source WAL"
                );
            }

            let recovered = crate::wal::v8::install::recover_and_install_active(
                &wal_path,
                &[anchor],
                test_header().predecessor,
                LIVE_WAL_V5_LIMITS,
                crate::wal::MAX_WAL_FILE_SIZE,
            )?;
            assert_eq!(recovered.active_boundary, anchor);
            assert_eq!(recovered.frontier.ticket_end, 1);
            assert_eq!(installed_batches(&wal_path, &recovered)?[0].commit_ts, 10);
        }

        Ok(())
    }

    #[test]
    fn active_recovery_rejects_an_intermediate_frontier_fork() -> Result<()> {
        let (mut bytes, physical_header_digest, generation_zero, generation_zero_digest) =
            empty_image()?;
        let initial_prefix = test_header().initial_prefix_digest()?;
        let (first_data_end, first_batch, first_batch_digest, first_batch_len) =
            append_batch(&mut bytes, physical_header_digest, 8192, 0, 10)?;
        let second_data_start = first_data_end + FRAME_LEN_U64;
        let first_prefix =
            digest::advance_prefix(&initial_prefix, 0, first_batch_len, &first_batch_digest);
        let (first_frontier, _first_digest) = append_frontier(
            &mut bytes,
            physical_header_digest,
            FrontierAppend {
                previous: generation_zero,
                previous_offset: HEADER_LEN_U64,
                previous_digest: generation_zero_digest,
                frame_offset: first_data_end,
                ticket_end: 1,
                durable_end: first_data_end,
                last_commit_ts: first_batch.commit_ts,
                prefix_digest: first_prefix,
            },
        )?;
        let (second_data_end, second_batch, second_batch_digest, second_batch_len) =
            append_batch(&mut bytes, physical_header_digest, second_data_start, 1, 20)?;
        let sibling_offset = second_data_end;
        let sibling = WalV8Frontier {
            generation: 1,
            ticket_end: 2,
            durable_end: second_data_end,
            last_commit_ts: 20,
            prefix_digest: digest::advance_prefix(
                &first_prefix,
                1,
                second_batch_len,
                &second_batch_digest,
            ),
            previous_frontier_offset: HEADER_LEN_U64,
            previous_frontier_digest: generation_zero_digest,
        };
        let sibling_frame = encode_frontier_successor(
            sibling,
            generation_zero,
            HEADER_LEN_U64,
            &generation_zero_digest,
            sibling_offset,
            physical_header_digest,
            initial_prefix,
        )?;
        install_frame(&mut bytes, sibling_offset, &sibling_frame)?;

        let anchor = ActiveBoundary {
            ticket_end: 2,
            durable_end: second_data_end,
            last_commit_ts: second_batch.commit_ts,
            prefix_digest: sibling.prefix_digest,
            ..active_boundary(first_frontier)
        };
        assert!(select(&bytes, &physical_header_digest, &[anchor]).is_err());

        Ok(())
    }

    struct ThreeCycleImage {
        bytes: Vec<u8>,
        first_frontier: WalV8Frontier,
        second_frontier: WalV8Frontier,
        third_frontier: WalV8Frontier,
        second_frontier_offset: u64,
        third_frontier_offset: u64,
    }

    fn three_cycle_image() -> Result<ThreeCycleImage> {
        let two = two_batch_image()?;
        let mut bytes = two.bytes;
        let second_frontier = two.last_frontier;
        let second_frontier_offset = second_frontier.durable_end;
        let second_frontier_digest = frame_record_digest(
            &bytes[usize::try_from(second_frontier_offset)?
                ..usize::try_from(second_frontier_offset + FRAME_LEN_U64)?],
        )?;

        let third_data_start = second_frontier_offset + FRAME_LEN_U64;
        let (third_data_end, third_batch, third_batch_digest, third_batch_len) = append_batch(
            &mut bytes,
            two.physical_header_digest,
            third_data_start,
            2,
            30,
        )?;
        let third_prefix =
            digest::advance_prefix(&two.final_prefix, 2, third_batch_len, &third_batch_digest);
        let third_frontier_offset = third_data_end;
        let (third_frontier, _) = append_frontier(
            &mut bytes,
            two.physical_header_digest,
            FrontierAppend {
                previous: second_frontier,
                previous_offset: second_frontier_offset,
                previous_digest: second_frontier_digest,
                frame_offset: third_frontier_offset,
                ticket_end: 3,
                durable_end: third_data_end,
                last_commit_ts: third_batch.commit_ts,
                prefix_digest: third_prefix,
            },
        )?;

        Ok(ThreeCycleImage {
            bytes,
            first_frontier: two.first_frontier,
            second_frontier,
            third_frontier,
            second_frontier_offset,
            third_frontier_offset,
        })
    }

    #[test]
    fn multi_cycle_crash_image_torn_frontier_n_rejects_valid_frontier_n_plus_1() -> Result<()> {
        let fixture = three_cycle_image()?;
        let dir = tempfile::tempdir()?;
        let wal_path = dir.path().join("torn_n_valid_n1.wal");

        // Tear FRONTIER gen 2 (zero its body) while leaving DATA/FRONTIER gen 3 intact.
        let mut damaged = fixture.bytes.clone();
        let off = usize::try_from(fixture.second_frontier_offset)?;
        damaged[off..off + usize::try_from(FRAME_LEN_U64)?].fill(0);
        std::fs::write(&wal_path, damaged)?;

        let recovered = crate::wal::v8::install::recover_and_install_active(
            &wal_path,
            &[active_boundary(fixture.first_frontier)],
            test_header().predecessor,
            LIVE_WAL_V5_LIMITS,
            crate::wal::MAX_WAL_FILE_SIZE,
        )?;
        assert_eq!(recovered.frontier.generation, 1);
        assert_eq!(recovered.frontier.ticket_end, 1);
        let batches = installed_batches(&wal_path, &recovered)?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].commit_ts, 10);
        Ok(())
    }

    #[test]
    fn multi_cycle_crash_image_valid_n_with_torn_n_plus_1_stops_at_n() -> Result<()> {
        let fixture = three_cycle_image()?;
        let dir = tempfile::tempdir()?;
        let wal_path = dir.path().join("valid_n_torn_n1.wal");

        // Tear FRONTIER gen 3 while leaving gen 1 and gen 2 intact.
        let mut damaged = fixture.bytes.clone();
        let off = usize::try_from(fixture.third_frontier_offset)?;
        damaged[off..off + usize::try_from(FRAME_LEN_U64)?].fill(0);
        std::fs::write(&wal_path, damaged)?;

        let recovered = crate::wal::v8::install::recover_and_install_active(
            &wal_path,
            &[active_boundary(fixture.first_frontier)],
            test_header().predecessor,
            LIVE_WAL_V5_LIMITS,
            crate::wal::MAX_WAL_FILE_SIZE,
        )?;
        assert_eq!(recovered.frontier.generation, 2);
        assert_eq!(recovered.frontier.ticket_end, 2);
        let batches = installed_batches(&wal_path, &recovered)?;
        assert_eq!(
            batches.iter().map(|b| b.commit_ts).collect::<Vec<_>>(),
            vec![10, 20]
        );
        Ok(())
    }

    #[test]
    fn multi_cycle_crash_image_with_pitr_hard_anchor_honors_anchor_and_chain() -> Result<()> {
        let fixture = three_cycle_image()?;
        let anchor = active_boundary(fixture.first_frontier);
        let dir = tempfile::tempdir()?;

        // (a) gen 2 torn / gen 3 intact -> stops at PITR hard anchor gen 1.
        let path_a = dir.path().join("pitr_anchor_torn_n.wal");
        let mut img_a = fixture.bytes.clone();
        let off2 = usize::try_from(fixture.second_frontier_offset)?;
        img_a[off2..off2 + usize::try_from(FRAME_LEN_U64)?].fill(0);
        std::fs::write(&path_a, img_a)?;
        let rec_a = crate::wal::v8::install::recover_and_install_active(
            &path_a,
            &[anchor],
            test_header().predecessor,
            LIVE_WAL_V5_LIMITS,
            crate::wal::MAX_WAL_FILE_SIZE,
        )?;
        assert_eq!(rec_a.active_boundary, anchor);
        assert_eq!(rec_a.frontier.generation, 1);
        assert_eq!(rec_a.frontier.ticket_end, 1);
        assert_eq!(
            installed_batches(&path_a, &rec_a)?
                .iter()
                .map(|b| b.commit_ts)
                .collect::<Vec<_>>(),
            vec![10]
        );

        // (b) gen 2 intact / gen 3 torn -> recovers through gen 2.
        let path_b = dir.path().join("pitr_anchor_torn_n1.wal");
        let mut img_b = fixture.bytes.clone();
        let off3 = usize::try_from(fixture.third_frontier_offset)?;
        img_b[off3..off3 + usize::try_from(FRAME_LEN_U64)?].fill(0);
        std::fs::write(&path_b, img_b)?;
        let rec_b = crate::wal::v8::install::recover_and_install_active(
            &path_b,
            &[anchor],
            test_header().predecessor,
            LIVE_WAL_V5_LIMITS,
            crate::wal::MAX_WAL_FILE_SIZE,
        )?;
        assert_eq!(
            rec_b.active_boundary,
            active_boundary(fixture.second_frontier)
        );
        assert_eq!(rec_b.frontier, fixture.second_frontier);
        assert_eq!(
            installed_batches(&path_b, &rec_b)?
                .iter()
                .map(|b| b.commit_ts)
                .collect::<Vec<_>>(),
            vec![10, 20]
        );

        // (c) all intact -> recovers through gen 3 with exact batch sequence.
        let path_c = dir.path().join("pitr_anchor_all_intact.wal");
        std::fs::write(&path_c, &fixture.bytes)?;
        let rec_c = crate::wal::v8::install::recover_and_install_active(
            &path_c,
            &[anchor],
            test_header().predecessor,
            LIVE_WAL_V5_LIMITS,
            crate::wal::MAX_WAL_FILE_SIZE,
        )?;
        assert_eq!(
            rec_c.active_boundary,
            active_boundary(fixture.third_frontier)
        );
        assert_eq!(rec_c.frontier, fixture.third_frontier);
        assert_eq!(
            installed_batches(&path_c, &rec_c)?
                .iter()
                .map(|b| b.commit_ts)
                .collect::<Vec<_>>(),
            vec![10, 20, 30]
        );
        Ok(())
    }

    struct OverlappedFloorTwoCycleImage {
        bytes: Vec<u8>,
        generation_zero: WalV8Frontier,
        first_frontier: WalV8Frontier,
        second_frontier: WalV8Frontier,
        first_frontier_offset: u64,
        second_frontier_offset: u64,
    }

    fn overlapped_floor_two_cycle_image() -> Result<OverlappedFloorTwoCycleImage> {
        let (mut bytes, physical_header_digest, generation_zero, generation_zero_digest) =
            empty_image()?;
        let initial_prefix = test_header().initial_prefix_digest()?;

        // Physical layout:
        // HEADER (0..4096) | F0 (4096..8192) | DATA 0 (8192..d0_end) | DATA 1 (d0_end..d1_end)
        // | F1 (d1_end..d1_end+4096) | DATA 2 (d1_end+4096..d2_end) | F2 (d2_end..d2_end+4096)
        let (d0_end, b0, b0_digest, b0_len) =
            append_batch(&mut bytes, physical_header_digest, 8192, 0, 10)?;
        let prefix_0 = digest::advance_prefix(&initial_prefix, 0, b0_len, &b0_digest);

        let (d1_end, b1, b1_digest, b1_len) =
            append_batch(&mut bytes, physical_header_digest, d0_end, 1, 20)?;
        let prefix_1 = digest::advance_prefix(&prefix_0, 1, b1_len, &b1_digest);

        let first_frontier_offset = d1_end;
        let (first_frontier, first_frontier_digest) = append_frontier(
            &mut bytes,
            physical_header_digest,
            FrontierAppend {
                previous: generation_zero,
                previous_offset: HEADER_LEN_U64,
                previous_digest: generation_zero_digest,
                frame_offset: first_frontier_offset,
                ticket_end: 1,
                durable_end: d0_end,
                last_commit_ts: b0.commit_ts,
                prefix_digest: prefix_0,
            },
        )?;

        let d2_start = first_frontier_offset + FRAME_LEN_U64;
        let (d2_end, b2, b2_digest, b2_len) =
            append_batch(&mut bytes, physical_header_digest, d2_start, 2, 30)?;
        let prefix_2 = digest::advance_prefix(&prefix_1, 2, b2_len, &b2_digest);
        let _ = b1;

        let second_frontier_offset = d2_end;
        let (second_frontier, _) = append_frontier(
            &mut bytes,
            physical_header_digest,
            FrontierAppend {
                previous: first_frontier,
                previous_offset: first_frontier_offset,
                previous_digest: first_frontier_digest,
                frame_offset: second_frontier_offset,
                ticket_end: 3,
                durable_end: d2_end,
                last_commit_ts: b2.commit_ts,
                prefix_digest: prefix_2,
            },
        )?;

        Ok(OverlappedFloorTwoCycleImage {
            bytes,
            generation_zero,
            first_frontier,
            second_frontier,
            first_frontier_offset,
            second_frontier_offset,
        })
    }

    #[test]
    fn overlapped_floor_multi_cycle_recovery_validates_floor_and_frontier_chain() -> Result<()> {
        let fixture = overlapped_floor_two_cycle_image()?;
        let dir = tempfile::tempdir()?;

        // (a) Intact image with anchor at F1 -> recovers through F2 (tickets 0..3).
        let path_a = dir.path().join("overlapped_intact.wal");
        std::fs::write(&path_a, &fixture.bytes)?;
        let rec_a = crate::wal::v8::install::recover_and_install_active(
            &path_a,
            &[active_boundary(fixture.first_frontier)],
            test_header().predecessor,
            LIVE_WAL_V5_LIMITS,
            crate::wal::MAX_WAL_FILE_SIZE,
        )?;
        assert_eq!(rec_a.frontier.generation, 2);
        assert_eq!(rec_a.frontier.ticket_end, 3);
        assert_eq!(
            installed_batches(&path_a, &rec_a)?
                .iter()
                .map(|b| b.commit_ts)
                .collect::<Vec<_>>(),
            vec![10, 20, 30]
        );

        // (b) F2 torn with anchor at F1 -> stops at F1 (generation 1, ticket_end 1, [10]).
        let path_b = dir.path().join("overlapped_torn_f2.wal");
        let mut img_b = fixture.bytes.clone();
        let off_f2 = usize::try_from(fixture.second_frontier_offset)?;
        img_b[off_f2..off_f2 + usize::try_from(FRAME_LEN_U64)?].fill(0);
        std::fs::write(&path_b, img_b)?;
        let rec_b = crate::wal::v8::install::recover_and_install_active(
            &path_b,
            &[active_boundary(fixture.first_frontier)],
            test_header().predecessor,
            LIVE_WAL_V5_LIMITS,
            crate::wal::MAX_WAL_FILE_SIZE,
        )?;
        assert_eq!(rec_b.frontier.generation, 1);
        assert_eq!(rec_b.frontier.ticket_end, 1);
        assert_eq!(
            installed_batches(&path_b, &rec_b)?
                .iter()
                .map(|b| b.commit_ts)
                .collect::<Vec<_>>(),
            vec![10]
        );

        // (c) F1 torn while F2 is intact, with anchor at F0 -> rejects F2 and stops at F0.
        let path_c = dir.path().join("overlapped_torn_f1.wal");
        let mut img_c = fixture.bytes.clone();
        let off_f1 = usize::try_from(fixture.first_frontier_offset)?;
        img_c[off_f1..off_f1 + usize::try_from(FRAME_LEN_U64)?].fill(0);
        std::fs::write(&path_c, img_c)?;
        let rec_c = crate::wal::v8::install::recover_and_install_active(
            &path_c,
            &[active_boundary(fixture.generation_zero)],
            test_header().predecessor,
            LIVE_WAL_V5_LIMITS,
            crate::wal::MAX_WAL_FILE_SIZE,
        )?;
        assert_eq!(rec_c.frontier.generation, 0);
        assert_eq!(rec_c.frontier.ticket_end, 0);
        assert!(installed_batches(&path_c, &rec_c)?.is_empty());
        Ok(())
    }

    #[test]
    fn overlapped_floor_multi_cycle_hard_anchor_covering_torn_f2_errors() -> Result<()> {
        let fixture = overlapped_floor_two_cycle_image()?;
        let dir = tempfile::tempdir()?;
        let wal_path = dir.path().join("overlapped_hard_anchor_torn_f2.wal");

        let mut damaged = fixture.bytes.clone();
        let off_f2 = usize::try_from(fixture.second_frontier_offset)?;
        damaged[off_f2..off_f2 + usize::try_from(FRAME_LEN_U64)?].fill(0);
        std::fs::write(&wal_path, damaged)?;

        let result = crate::wal::v8::install::recover_and_install_active(
            &wal_path,
            &[active_boundary(fixture.second_frontier)],
            test_header().predecessor,
            LIVE_WAL_V5_LIMITS,
            crate::wal::MAX_WAL_FILE_SIZE,
        );
        assert!(
            result.is_err(),
            "recovery must fail when PITR hard anchor covers torn F2 rather than falling back to F1"
        );
        Ok(())
    }

    #[test]
    fn u3c_2_out_of_order_persistence_missing_predecessor_frontier_stops_before_successor()
    -> Result<()> {
        let fixture = overlapped_floor_two_cycle_image()?;
        let dir = tempfile::tempdir()?;
        let wal_path = dir.path().join("u3c2_ooo_missing_f1.wal");

        // Simulate Fsync 2 completing before Cycle 1's FRONTIER F1 reached disk:
        // F2 is intact, F1 is zeroed, and the hard anchor is at F0.
        let mut img = fixture.bytes.clone();
        let off_f1 = usize::try_from(fixture.first_frontier_offset)?;
        img[off_f1..off_f1 + usize::try_from(FRAME_LEN_U64)?].fill(0);
        std::fs::write(&wal_path, img)?;

        let rec = crate::wal::v8::install::recover_and_install_active(
            &wal_path,
            &[active_boundary(fixture.generation_zero)],
            test_header().predecessor,
            LIVE_WAL_V5_LIMITS,
            crate::wal::MAX_WAL_FILE_SIZE,
        )?;
        assert_eq!(rec.frontier.generation, 0);
        assert_eq!(rec.frontier.ticket_end, 0);
        assert!(installed_batches(&wal_path, &rec)?.is_empty());
        Ok(())
    }

    fn encode_logical_record(
        ticket: u64,
        commit_ts: u64,
    ) -> Result<(Vec<u8>, WalBatch, WalV8Digest)> {
        let batch = WalBatch {
            commit_ts,
            recorded_at: RecordedAt {
                secs: 1_700_000_000 + i64::try_from(commit_ts)?,
                nanos: 123_456,
            },
            entries: vec![WalEntry::Put {
                key: format!("k-{commit_ts}").into_bytes(),
                value: format!("v-{commit_ts}-{}", "x".repeat(64)).into_bytes(),
            }],
        };
        let encoded_v5 = encode_v5_batch(&batch, LIVE_WAL_V5_LIMITS)?;
        let data_len = usize::try_from(u32::from_be_bytes(
            encoded_v5[24..28]
                .try_into()
                .expect("v5 data length is four bytes"),
        ))?;
        let entries = &encoded_v5
            [crate::pitr::WAL_V5_BATCH_HEADER_LEN..crate::pitr::WAL_V5_BATCH_HEADER_LEN + data_len];
        let logical_header = WalV8LogicalBatchHeader {
            segment_ticket: ticket,
            commit_ts,
            recorded_at_secs: batch.recorded_at.secs,
            recorded_at_nanos: batch.recorded_at.nanos,
            entry_count: u32::try_from(batch.entries.len())?,
        }
        .encode(entries, LIVE_WAL_V5_LIMITS)?;
        let mut logical_bytes = Vec::with_capacity(logical_header.len() + entries.len());
        logical_bytes.extend_from_slice(&logical_header);
        logical_bytes.extend_from_slice(entries);
        let entry_digest = {
            let mut hasher = WalV8EntryHasher::new(u64::try_from(entries.len())?);
            hasher.update(entries)?;
            hasher.finish()?
        };
        let batch_digest = digest::batch_digest(&logical_header, &entry_digest);
        Ok((logical_bytes, batch, batch_digest))
    }

    fn append_packed_records(
        image: &mut Vec<u8>,
        header: WalV8Header,
        frame_offset: u64,
        first_ticket: u64,
        records: &[Vec<u8>],
    ) -> Result<u64> {
        let refs: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
        let frame = crate::wal::v8::codec::encode_packed_data_frame(
            header.physical_digest()?,
            header.initial_prefix_digest()?,
            frame_offset,
            first_ticket,
            &refs,
        )?;
        install_frame(image, frame_offset, &frame)?;
        Ok(frame_offset + FRAME_LEN_U64)
    }

    fn append_data_record_with_header(
        image: &mut Vec<u8>,
        header: WalV8Header,
        frame_offset: u64,
        ticket: u64,
        logical_bytes: &[u8],
    ) -> Result<u64> {
        let fragment = WalV8DataFragmentHeader {
            segment_ticket: ticket,
            fragment_index: 0,
            fragment_count: 1,
            batch_bytes: u64::try_from(logical_bytes.len())?,
        };
        let body = fragment.encode_body(logical_bytes)?;
        let frame = encode_data_frame(
            header.physical_digest()?,
            header.initial_prefix_digest()?,
            frame_offset,
            &body,
        )?;
        install_frame(image, frame_offset, &frame)?;
        Ok(frame_offset + FRAME_LEN_U64)
    }

    fn append_frontier_with_header(
        image: &mut Vec<u8>,
        header: WalV8Header,
        append: FrontierAppend,
    ) -> Result<(WalV8Frontier, [u8; 32])> {
        let frontier = WalV8Frontier {
            generation: append.previous.generation + 1,
            ticket_end: append.ticket_end,
            durable_end: append.durable_end,
            last_commit_ts: append.last_commit_ts,
            prefix_digest: append.prefix_digest,
            previous_frontier_offset: append.previous_offset,
            previous_frontier_digest: append.previous_digest,
        };
        let frame = crate::wal::v8::codec::encode_frontier_successor(
            frontier,
            append.previous,
            append.previous_offset,
            &append.previous_digest,
            append.frame_offset,
            header.physical_digest()?,
            header.initial_prefix_digest()?,
        )?;
        install_frame(image, append.frame_offset, &frame)?;
        Ok((frontier, frame_record_digest(&frame)?))
    }

    fn init_v8_image(header: WalV8Header) -> Result<(Vec<u8>, WalV8Frontier, [u8; 32], u64)> {
        let phys = header.physical_digest()?;
        let p0 = header.initial_prefix_digest()?;
        let f0_bytes = encode_generation_zero_frontier(phys, p0)?;
        let f0 = WalV8Frontier::decode_body(
            &decode_frame_structural(&f0_bytes, HEADER_LEN_U64, &phys, &p0)?.body,
        )?;
        let f0_digest = frame_record_digest(&f0_bytes)?;
        let mut image = Vec::new();
        image.extend_from_slice(&header.encode()?);
        image.extend_from_slice(&f0_bytes);
        Ok((image, f0, f0_digest, HEADER_LEN_U64 + FRAME_LEN_U64))
    }

    #[test]
    fn plain_data_wal_rejects_mismatched_anchor_header_flags() -> Result<()> {
        use std::os::unix::fs::MetadataExt;

        let header = test_header();
        let (mut img, f0, f0_digest, off) = init_v8_image(header)?;
        let (r0, _, d0) = encode_logical_record(0, 1)?;
        let p1 = digest::advance_prefix(
            &header.initial_prefix_digest()?,
            0,
            u64::try_from(r0.len())?,
            &d0,
        );
        let data_end = append_data_record_with_header(&mut img, header, off, 0, &r0)?;
        let _ = append_frontier_with_header(
            &mut img,
            header,
            FrontierAppend {
                previous: f0,
                previous_offset: HEADER_LEN_U64,
                previous_digest: f0_digest,
                frame_offset: data_end,
                ticket_end: 1,
                durable_end: data_end,
                last_commit_ts: 1,
                prefix_digest: p1,
            },
        )?;

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("plain-flags-mismatch.wal");
        std::fs::write(&path, &img)?;
        let ino = std::fs::metadata(&path)?.ino();

        let bad_anchor = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA,
            ticket_end: 0,
            durable_end: HEADER_LEN_U64,
            last_commit_ts: 0,
            prefix_digest: header.initial_prefix_digest()?,
            lane_id: 0,
            lane_count: 0,
        };
        assert!(
            crate::wal::v8::install::recover_and_install_active(
                &path,
                &[bad_anchor],
                header.predecessor,
                LIVE_WAL_V5_LIMITS,
                crate::wal::MAX_WAL_FILE_SIZE,
            )
            .is_err()
        );
        assert_eq!(std::fs::metadata(&path)?.ino(), ino);
        assert_eq!(std::fs::read(&path)?, img);
        Ok(())
    }

    #[test]
    fn unflagged_segment_rejects_packed_data_frame() -> Result<()> {
        let header = test_header();
        let p0 = header.initial_prefix_digest()?;
        let (mut img, f0, f0_digest, off) = init_v8_image(header)?;
        let (r0, _, d0) = encode_logical_record(0, 1)?;
        let (r1, _, d1) = encode_logical_record(1, 2)?;
        let p1 = digest::advance_prefix(&p0, 0, u64::try_from(r0.len())?, &d0);
        let p2 = digest::advance_prefix(&p1, 1, u64::try_from(r1.len())?, &d1);
        let packed_end = append_packed_records(&mut img, header, off, 0, &[r0, r1])?;
        let _ = append_frontier_with_header(
            &mut img,
            header,
            FrontierAppend {
                previous: f0,
                previous_offset: HEADER_LEN_U64,
                previous_digest: f0_digest,
                frame_offset: packed_end,
                ticket_end: 2,
                durable_end: packed_end,
                last_commit_ts: 2,
                prefix_digest: p2,
            },
        )?;

        use std::os::unix::fs::MetadataExt;

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("unflagged-packed.wal");
        std::fs::write(&path, &img)?;
        let ino = std::fs::metadata(&path)?.ino();
        let anchor = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: 0,
            ticket_end: 0,
            durable_end: HEADER_LEN_U64,
            last_commit_ts: 0,
            prefix_digest: p0,
            lane_id: 0,
            lane_count: 0,
        };
        // Format contract violation: must fail closed without rewriting the WAL.
        assert!(
            crate::wal::v8::install::recover_and_install_active(
                &path,
                &[anchor],
                header.predecessor,
                LIVE_WAL_V5_LIMITS,
                crate::wal::MAX_WAL_FILE_SIZE,
            )
            .is_err()
        );
        assert_eq!(std::fs::metadata(&path)?.ino(), ino);
        assert_eq!(std::fs::read(&path)?, img);
        Ok(())
    }

    #[test]
    fn mixed_data_and_packed_data_recovers_and_replays_all_batches() -> Result<()> {
        let header = WalV8Header {
            flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA,
            ..test_header()
        };
        let p0 = header.initial_prefix_digest()?;
        let (mut img, f0, f0_digest, off) = init_v8_image(header)?;

        let (r0, b0, d0) = encode_logical_record(0, 10)?;
        let (r1, b1, d1) = encode_logical_record(1, 20)?;
        let (r2, b2, d2) = encode_logical_record(2, 30)?;
        let (r3, b3, d3) = encode_logical_record(3, 40)?;
        let (r4, b4, d4) = encode_logical_record(4, 50)?;
        let (r5, b5, d5) = encode_logical_record(5, 60)?;

        let mut p = p0;
        p = digest::advance_prefix(&p, 0, u64::try_from(r0.len())?, &d0);
        p = digest::advance_prefix(&p, 1, u64::try_from(r1.len())?, &d1);
        p = digest::advance_prefix(&p, 2, u64::try_from(r2.len())?, &d2);
        p = digest::advance_prefix(&p, 3, u64::try_from(r3.len())?, &d3);
        let p_after_f1 = p;
        p = digest::advance_prefix(&p, 4, u64::try_from(r4.len())?, &d4);
        p = digest::advance_prefix(&p, 5, u64::try_from(r5.len())?, &d5);
        let p_after_f2 = p;

        let off = append_data_record_with_header(&mut img, header, off, 0, &r0)?;
        let off = append_packed_records(&mut img, header, off, 1, &[r1, r2, r3])?;
        let (f1, f1_digest) = append_frontier_with_header(
            &mut img,
            header,
            FrontierAppend {
                previous: f0,
                previous_offset: HEADER_LEN_U64,
                previous_digest: f0_digest,
                frame_offset: off,
                ticket_end: 4,
                durable_end: off,
                last_commit_ts: 40,
                prefix_digest: p_after_f1,
            },
        )?;
        let f1_off = off;
        let off = append_packed_records(&mut img, header, f1_off + FRAME_LEN_U64, 4, &[r4, r5])?;
        let _ = append_frontier_with_header(
            &mut img,
            header,
            FrontierAppend {
                previous: f1,
                previous_offset: f1_off,
                previous_digest: f1_digest,
                frame_offset: off,
                ticket_end: 6,
                durable_end: off,
                last_commit_ts: 60,
                prefix_digest: p_after_f2,
            },
        )?;

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("mixed-packed.wal");
        std::fs::write(&path, &img)?;
        let anchor = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: header.flags,
            ticket_end: 0,
            durable_end: HEADER_LEN_U64,
            last_commit_ts: 0,
            prefix_digest: p0,
            lane_id: 0,
            lane_count: 0,
        };
        let rec = crate::wal::v8::install::recover_and_install_active(
            &path,
            &[anchor],
            header.predecessor,
            LIVE_WAL_V5_LIMITS,
            crate::wal::MAX_WAL_FILE_SIZE,
        )?;
        assert_eq!(rec.frontier.generation, 2);
        assert_eq!(rec.frontier.ticket_end, 6);
        assert_eq!(rec.frontier.last_commit_ts, 60);
        assert_eq!(
            rec.active_boundary.wal_header_flags,
            crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA
        );
        assert_eq!(
            installed_batches(&path, &rec)?,
            vec![b0, b1, b2, b3, b4, b5]
        );
        Ok(())
    }

    #[test]
    fn packed_data_page_atomicity_rejects_corrupt_record_and_interior_boundaries() -> Result<()> {
        let header = WalV8Header {
            flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA,
            ..test_header()
        };
        let p0 = header.initial_prefix_digest()?;
        let (r0, b0, d0) = encode_logical_record(0, 10)?;
        let (r1, _, d1) = encode_logical_record(1, 20)?;
        let (r2, _, d2) = encode_logical_record(2, 30)?;
        let (mut bad_r3, _, d3) = encode_logical_record(3, 40)?;
        let p1 = digest::advance_prefix(&p0, 0, u64::try_from(r0.len())?, &d0);
        let p2 = digest::advance_prefix(&p1, 1, u64::try_from(r1.len())?, &d1);
        let p3 = digest::advance_prefix(&p2, 2, u64::try_from(r2.len())?, &d2);
        let p4 = digest::advance_prefix(&p3, 3, u64::try_from(bad_r3.len())?, &d3);

        // (a) Corrupt 3rd record entry CRC inside a 3-ticket PackedData page after F1.
        // Active recovery must reject the entire page and fall back to F1 (only b0).
        let (mut corrupt_img, f0, f0_digest, off) = init_v8_image(header)?;
        let off = append_data_record_with_header(&mut corrupt_img, header, off, 0, &r0)?;
        let (f1, f1_digest) = append_frontier_with_header(
            &mut corrupt_img,
            header,
            FrontierAppend {
                previous: f0,
                previous_offset: HEADER_LEN_U64,
                previous_digest: f0_digest,
                frame_offset: off,
                ticket_end: 1,
                durable_end: off,
                last_commit_ts: 10,
                prefix_digest: p1,
            },
        )?;
        let f1_off = off;
        let last_idx = bad_r3.len() - 1;
        bad_r3[last_idx] ^= 0xFF;
        let off = append_packed_records(
            &mut corrupt_img,
            header,
            f1_off + FRAME_LEN_U64,
            1,
            &[r1.clone(), r2.clone(), bad_r3],
        )?;
        let _ = append_frontier_with_header(
            &mut corrupt_img,
            header,
            FrontierAppend {
                previous: f1,
                previous_offset: f1_off,
                previous_digest: f1_digest,
                frame_offset: off,
                ticket_end: 4,
                durable_end: off,
                last_commit_ts: 40,
                prefix_digest: p4,
            },
        )?;

        let dir = tempfile::tempdir()?;
        let corrupt_path = dir.path().join("packed-corrupt-record.wal");
        std::fs::write(&corrupt_path, &corrupt_img)?;
        let anchor_f0 = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: header.flags,
            ticket_end: 0,
            durable_end: HEADER_LEN_U64,
            last_commit_ts: 0,
            prefix_digest: p0,
            lane_id: 0,
            lane_count: 0,
        };
        let rec = crate::wal::v8::install::recover_and_install_active(
            &corrupt_path,
            &[anchor_f0],
            header.predecessor,
            LIVE_WAL_V5_LIMITS,
            crate::wal::MAX_WAL_FILE_SIZE,
        )?;
        assert_eq!(rec.frontier.generation, 1);
        assert_eq!(rec.frontier.ticket_end, 1);
        assert_eq!(installed_batches(&corrupt_path, &rec)?, vec![b0]);

        // (b) Interior FRONTIER and Hard Anchor (ticket_end = 1 inside 2-ticket page [0, 1]).
        let (mut interior_img, f0, f0_digest, off) = init_v8_image(header)?;
        let packed_end =
            append_packed_records(&mut interior_img, header, off, 0, &[r0.clone(), r1.clone()])?;
        let p_t1 = digest::advance_prefix(&p0, 0, u64::try_from(r0.len())?, &d0);
        let p_t2 = digest::advance_prefix(&p_t1, 1, u64::try_from(r1.len())?, &d1);
        let _ = append_frontier_with_header(
            &mut interior_img,
            header,
            FrontierAppend {
                previous: f0,
                previous_offset: HEADER_LEN_U64,
                previous_digest: f0_digest,
                frame_offset: packed_end,
                ticket_end: 1, // splits page [0, 1]!
                durable_end: packed_end,
                last_commit_ts: 10,
                prefix_digest: p_t1,
            },
        )?;
        let interior_path = dir.path().join("packed-interior-frontier.wal");
        std::fs::write(&interior_path, &interior_img)?;
        let rec_interior = crate::wal::v8::install::recover_and_install_active(
            &interior_path,
            &[anchor_f0],
            header.predecessor,
            LIVE_WAL_V5_LIMITS,
            crate::wal::MAX_WAL_FILE_SIZE,
        )?;
        assert_eq!(rec_interior.frontier.generation, 0);
        assert_eq!(rec_interior.frontier.ticket_end, 0);

        // Hard Anchor splitting a valid 2-ticket PackedData page must error.
        let (mut anchor_img, f0, f0_digest, off) = init_v8_image(header)?;
        let packed_end = append_packed_records(&mut anchor_img, header, off, 0, &[r0, r1])?;
        let _ = append_frontier_with_header(
            &mut anchor_img,
            header,
            FrontierAppend {
                previous: f0,
                previous_offset: HEADER_LEN_U64,
                previous_digest: f0_digest,
                frame_offset: packed_end,
                ticket_end: 2,
                durable_end: packed_end,
                last_commit_ts: 20,
                prefix_digest: p_t2,
            },
        )?;
        let anchor_path = dir.path().join("packed-interior-anchor.wal");
        std::fs::write(&anchor_path, &anchor_img)?;
        let interior_anchor = ActiveBoundary {
            ticket_end: 1,
            durable_end: packed_end,
            last_commit_ts: 10,
            prefix_digest: p_t1,
            ..anchor_f0
        };
        assert!(
            crate::wal::v8::install::recover_and_install_active(
                &anchor_path,
                &[interior_anchor],
                header.predecessor,
                LIVE_WAL_V5_LIMITS,
                crate::wal::MAX_WAL_FILE_SIZE,
            )
            .is_err()
        );

        Ok(())
    }

    #[test]
    fn packed_data_replay_reads_each_page_only_once() -> Result<()> {
        struct CountingCursor {
            inner: std::io::Cursor<Vec<u8>>,
            read_calls: usize,
            bytes_read: usize,
        }
        impl Read for CountingCursor {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                self.read_calls += 1;
                let n = self.inner.read(buf)?;
                self.bytes_read += n;
                Ok(n)
            }
        }
        impl Seek for CountingCursor {
            fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
                self.inner.seek(pos)
            }
        }

        let header = WalV8Header {
            flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_PACKED_DATA,
            ..test_header()
        };
        let p0 = header.initial_prefix_digest()?;
        let (mut img, f0, f0_digest, off) = init_v8_image(header)?;
        let (r0, b0, d0) = encode_logical_record(0, 10)?;
        let (r1, b1, d1) = encode_logical_record(1, 20)?;
        let (r2, b2, d2) = encode_logical_record(2, 30)?;
        let p1 = digest::advance_prefix(&p0, 0, u64::try_from(r0.len())?, &d0);
        let p2 = digest::advance_prefix(&p1, 1, u64::try_from(r1.len())?, &d1);
        let p3 = digest::advance_prefix(&p2, 2, u64::try_from(r2.len())?, &d2);
        let packed_off = off;
        let packed_end = append_packed_records(&mut img, header, packed_off, 0, &[r0, r1, r2])?;
        let _ = append_frontier_with_header(
            &mut img,
            header,
            FrontierAppend {
                previous: f0,
                previous_offset: HEADER_LEN_U64,
                previous_digest: f0_digest,
                frame_offset: packed_end,
                ticket_end: 3,
                durable_end: packed_end,
                last_commit_ts: 30,
                prefix_digest: p3,
            },
        )?;
        let file_len = u64::try_from(img.len())?;
        let discovery = discover_frontier_candidates(
            &mut std::io::Cursor::new(&img),
            file_len,
            &header.physical_digest()?,
            &p0,
        )?;
        let anchor = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: header.flags,
            ticket_end: 0,
            durable_end: HEADER_LEN_U64,
            last_commit_ts: 0,
            prefix_digest: p0,
            lane_id: 0,
            lane_count: 0,
        };
        let (selection, tickets) = select_active_candidate_for_replay(
            &mut std::io::Cursor::new(&img),
            file_len,
            &discovery,
            &[anchor],
            header.predecessor,
            LIVE_WAL_V5_LIMITS,
        )?;
        assert_eq!(tickets.len(), 3);

        let mut reader = CountingCursor {
            inner: std::io::Cursor::new(img),
            read_calls: 0,
            bytes_read: 0,
        };
        let mut replayed = Vec::new();
        replay_selected_batches(
            &mut reader,
            &selection,
            &tickets,
            LIVE_WAL_V5_LIMITS,
            |batch| {
                replayed.push(batch);
                Ok(())
            },
        )?;
        assert_eq!(replayed, vec![b0, b1, b2]);
        assert_eq!(reader.bytes_read, FRAME_LEN);
        Ok(())
    }

    #[test]
    fn active_recovery_rejects_anchor_with_mismatched_lane_identity() -> Result<()> {
        let header = WalV8Header {
            flags: crate::wal::v8::codec::WAL_V8_HEADER_FLAG_MULTI_LANE,
            lane_id: 0,
            lane_count: 2,
            ..test_header()
        };
        let phys = header.physical_digest()?;
        let p0 = header.initial_prefix_digest()?;
        let f0 = encode_generation_zero_frontier(phys, p0)?;
        let mut img = Vec::new();
        img.extend_from_slice(&header.encode()?);
        img.extend_from_slice(&f0);
        let file_len = img.len() as u64;
        let discovery =
            discover_frontier_candidates(&mut std::io::Cursor::new(&img), file_len, &phys, &p0)?;
        let valid_anchor = ActiveBoundary {
            timeline_id: header.timeline_id.0,
            archive_epoch_id: header.archive_epoch_id.0,
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            wal_format: crate::pitr::manifest::PitrWalFormat::V8,
            wal_header_flags: header.flags,
            lane_id: 0,
            lane_count: 2,
            ticket_end: 0,
            durable_end: HEADER_LEN_U64,
            last_commit_ts: 0,
            prefix_digest: p0,
        };
        // Sanity check: matching anchor succeeds.
        select_active_candidate_for_replay(
            &mut std::io::Cursor::new(&img),
            file_len,
            &discovery,
            &[valid_anchor],
            header.predecessor,
            LIVE_WAL_V5_LIMITS,
        )?;

        // Same flags (MULTI_LANE) but wrong lane_id must fail closed.
        let wrong_lane_id = ActiveBoundary {
            lane_id: 1,
            ..valid_anchor
        };
        assert!(
            select_active_candidate_for_replay(
                &mut std::io::Cursor::new(&img),
                file_len,
                &discovery,
                &[wrong_lane_id],
                header.predecessor,
                LIVE_WAL_V5_LIMITS,
            )
            .err()
            .expect("wrong lane_id must fail closed")
            .to_string()
            .contains("different segment")
        );

        // Same flags (MULTI_LANE) but wrong lane_count must fail closed.
        let wrong_lane_count = ActiveBoundary {
            lane_count: 4,
            ..valid_anchor
        };
        assert!(
            select_active_candidate_for_replay(
                &mut std::io::Cursor::new(&img),
                file_len,
                &discovery,
                &[wrong_lane_count],
                header.predecessor,
                LIVE_WAL_V5_LIMITS,
            )
            .err()
            .expect("wrong lane_count must fail closed")
            .to_string()
            .contains("different segment")
        );

        Ok(())
    }
}
