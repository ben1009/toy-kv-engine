//! RFC 042 V9 WAL header and logical segment anchor primitives.
//!
//! V9 reuses V8's in-segment framing, `FRONTIER`, and RFC 026 BLAKE3 prefix
//! digest rules while replacing the freeze-time physical predecessor anchor
//! with a compact logical anchor digest (`SegmentAnchorV9`). Reading and
//! writing remain gated behind `WalFormatDescriptor` until subsequent RFC 042
//! milestones land.
#![allow(dead_code)]

use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    pitr::{
        ArchiveChainAnchor, ArchiveEpochId, SegmentAnchor, SegmentAnchorV9, SegmentId, TimelineId,
        WAL_V5_MAGIC,
    },
    wal::{
        format::WAL_FORMAT_VERSION_V9,
        v8::{
            codec::{
                WAL_V8_HEADER_FLAG_MULTI_LANE, WAL_V8_HEADER_FLAG_PACKED_DATA,
                validate_wal_v8_lane_identity,
            },
            digest::{self, WalV8Digest},
        },
    },
};

pub(crate) const WAL_V9_HEADER_LEN: usize = 4096;
pub(crate) const WAL_V9_FRAME_LEN: usize = 4096;
pub(crate) const WAL_V9_HEADER_KNOWN_FLAGS: u16 =
    WAL_V8_HEADER_FLAG_PACKED_DATA | WAL_V8_HEADER_FLAG_MULTI_LANE;

const WAL_V9_LOGICAL_ANCHOR_DOMAIN: &[u8] = b"toy-kv-engine/pitr/v9/logical-anchor/v1\0";
const PREDECESSOR_KIND_GENESIS: u8 = 0;
const PREDECESSOR_KIND_LEGACY_SEGMENT: u8 = 1;
const PREDECESSOR_KIND_LOGICAL_V9: u8 = 2;

/// Canonical logical boundary produced at V9 freeze time from durable
/// `FRONTIER` state without scanning the WAL file or computing SHA-256.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct LogicalSegmentAnchor {
    pub(crate) segment_id: u64,
    pub(crate) incarnation: [u8; 16],
    pub(crate) ticket_end: u64,
    pub(crate) durable_end: u64,
    pub(crate) last_commit_ts: u64,
    pub(crate) prefix_digest: [u8; 32],
    pub(crate) terminal_frontier_digest: [u8; 32],
}

impl LogicalSegmentAnchor {
    /// Return the frame-aligned physical end immediately after the terminal
    /// `FRONTIER`.
    pub(crate) fn sealed_end(&self) -> Result<u64> {
        let sealed_end = self
            .durable_end
            .checked_add(WAL_V9_FRAME_LEN as u64)
            .ok_or_else(|| anyhow::anyhow!("v9 sealed end overflows"))?;
        ensure!(
            sealed_end <= crate::wal::MAX_WAL_FILE_SIZE,
            "v9 sealed end exceeds maximum WAL file size"
        );

        Ok(sealed_end)
    }

    /// Validate structural invariants for a frozen V9 logical anchor.
    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(self.incarnation != [0; 16], "v9 WAL incarnation is empty");
        ensure!(
            self.durable_end.is_multiple_of(WAL_V9_FRAME_LEN as u64),
            "v9 durable boundary is not frame aligned"
        );
        let _ = self.sealed_end()?;
        ensure!(
            self.prefix_digest != [0; 32],
            "v9 logical anchor prefix digest is empty"
        );
        ensure!(
            self.terminal_frontier_digest != [0; 32],
            "v9 logical anchor terminal frontier digest is empty"
        );
        match self.ticket_end {
            0 => ensure!(
                self.durable_end == WAL_V9_HEADER_LEN as u64 && self.last_commit_ts == 0,
                "empty v9 logical anchor is inconsistent"
            ),
            _ => ensure!(
                self.durable_end >= 3 * WAL_V9_FRAME_LEN as u64 && self.last_commit_ts != 0,
                "nonempty v9 logical anchor is inconsistent"
            ),
        }

        Ok(())
    }
}

/// Immutable V9 segment identity and predecessor binding stored in the 4 KiB
/// WAL header.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WalV9Header {
    pub(crate) timeline_id: TimelineId,
    pub(crate) archive_epoch_id: ArchiveEpochId,
    pub(crate) segment_id: SegmentId,
    pub(crate) predecessor: ArchiveChainAnchor,
    pub(crate) incarnation: [u8; 16],
    pub(crate) flags: u16,
    pub(crate) lane_id: u8,
    pub(crate) lane_count: u8,
}

impl WalV9Header {
    pub(crate) const fn supports_packed_data(self) -> bool {
        self.flags & WAL_V8_HEADER_FLAG_PACKED_DATA != 0
    }

    pub(crate) const fn is_multi_lane(self) -> bool {
        self.flags & WAL_V8_HEADER_FLAG_MULTI_LANE != 0
    }

    /// Validate header identity, feature flags, lane identity, and predecessor
    /// anchor invariants.
    pub(crate) fn validate(self) -> Result<()> {
        ensure!(self.timeline_id.0 != [0; 16], "v9 WAL timeline id is empty");
        ensure!(
            self.archive_epoch_id.0 != [0; 16],
            "v9 WAL archive epoch id is empty"
        );
        ensure!(self.incarnation != [0; 16], "v9 WAL incarnation is empty");
        ensure!(
            self.flags & !WAL_V9_HEADER_KNOWN_FLAGS == 0,
            "unknown v9 WAL flags"
        );
        validate_wal_v8_lane_identity(self.flags, self.lane_id, self.lane_count)?;
        match self.predecessor {
            ArchiveChainAnchor::Genesis { archive_epoch_id } => ensure!(
                archive_epoch_id == self.archive_epoch_id,
                "v9 genesis anchor epoch does not match WAL header epoch"
            ),
            ArchiveChainAnchor::LegacySegment(anchor) => ensure!(
                anchor.wal_digest != [0; 32] && anchor.seal_digest != [0; 32],
                "v9 legacy predecessor digest is empty"
            ),
            ArchiveChainAnchor::LogicalSegmentV9(anchor) => ensure!(
                anchor.logical_anchor_digest != [0; 32],
                "v9 logical predecessor digest is empty"
            ),
        }

        Ok(())
    }

    /// Encode the complete canonical 4 KiB V9 WAL header.
    pub(crate) fn encode(self) -> Result<[u8; WAL_V9_HEADER_LEN]> {
        self.validate()?;

        let mut output = [0_u8; WAL_V9_HEADER_LEN];
        output[0..4].copy_from_slice(&WAL_V5_MAGIC);
        output[4..6].copy_from_slice(&WAL_FORMAT_VERSION_V9.to_be_bytes());
        output[6..8].copy_from_slice(&self.flags.to_be_bytes());
        output[8..10].copy_from_slice(&(WAL_V9_HEADER_LEN as u16).to_be_bytes());
        output[10] = self.lane_id;
        output[11] = self.lane_count;
        output[12..28].copy_from_slice(&self.timeline_id.0);
        output[28..44].copy_from_slice(&self.archive_epoch_id.0);
        output[44..52].copy_from_slice(&self.segment_id.0.to_be_bytes());
        match self.predecessor {
            ArchiveChainAnchor::Genesis { .. } => {
                output[52] = PREDECESSOR_KIND_GENESIS;
            }
            ArchiveChainAnchor::LegacySegment(anchor) => {
                output[52] = PREDECESSOR_KIND_LEGACY_SEGMENT;
                output[56..64].copy_from_slice(&anchor.segment_id.0.to_be_bytes());
                output[64..96].copy_from_slice(&anchor.wal_digest);
                output[96..128].copy_from_slice(&anchor.seal_digest);
            }
            ArchiveChainAnchor::LogicalSegmentV9(anchor) => {
                output[52] = PREDECESSOR_KIND_LOGICAL_V9;
                output[56..64].copy_from_slice(&anchor.segment_id.0.to_be_bytes());
                output[64..96].copy_from_slice(&anchor.logical_anchor_digest);
            }
        }
        output[128..144].copy_from_slice(&self.incarnation);
        let header_crc = crc32fast::hash(&output[..144]);
        output[144..148].copy_from_slice(&header_crc.to_be_bytes());

        Ok(output)
    }

    /// Decode and strictly validate a canonical 4 KiB V9 WAL header.
    pub(crate) fn decode(input: &[u8]) -> Result<Self> {
        ensure!(input.len() >= WAL_V9_HEADER_LEN, "truncated v9 WAL header");
        let input = &input[..WAL_V9_HEADER_LEN];
        ensure!(input[..4] == WAL_V5_MAGIC, "invalid v9 WAL magic");
        ensure!(
            u16::from_be_bytes(input[4..6].try_into()?) == WAL_FORMAT_VERSION_V9,
            "invalid v9 WAL version"
        );
        let flags = u16::from_be_bytes(input[6..8].try_into()?);
        ensure!(
            flags & !WAL_V9_HEADER_KNOWN_FLAGS == 0,
            "unknown v9 WAL flags"
        );
        ensure!(
            usize::from(u16::from_be_bytes(input[8..10].try_into()?)) == WAL_V9_HEADER_LEN,
            "invalid v9 WAL header length"
        );
        let lane_id = input[10];
        let lane_count = input[11];
        validate_wal_v8_lane_identity(flags, lane_id, lane_count)?;
        ensure!(
            input[53..56].iter().all(|byte| *byte == 0),
            "nonzero v9 WAL predecessor padding bytes"
        );
        ensure!(
            input[148..].iter().all(|byte| *byte == 0),
            "nonzero v9 WAL reserved bytes"
        );
        ensure!(
            crc32fast::hash(&input[..144]) == u32::from_be_bytes(input[144..148].try_into()?),
            "v9 WAL header CRC mismatch"
        );

        let timeline_id = TimelineId(input[12..28].try_into()?);
        let archive_epoch_id = ArchiveEpochId(input[28..44].try_into()?);
        let segment_id = SegmentId(u64::from_be_bytes(input[44..52].try_into()?));
        let predecessor = match input[52] {
            PREDECESSOR_KIND_GENESIS => {
                ensure!(
                    input[56..128].iter().all(|byte| *byte == 0),
                    "nonzero v9 genesis predecessor bytes"
                );
                ArchiveChainAnchor::Genesis { archive_epoch_id }
            }
            PREDECESSOR_KIND_LEGACY_SEGMENT => {
                let pred_segment_id = SegmentId(u64::from_be_bytes(input[56..64].try_into()?));
                let wal_digest: [u8; 32] = input[64..96].try_into()?;
                let seal_digest: [u8; 32] = input[96..128].try_into()?;
                ArchiveChainAnchor::LegacySegment(SegmentAnchor {
                    segment_id: pred_segment_id,
                    wal_digest,
                    seal_digest,
                })
            }
            PREDECESSOR_KIND_LOGICAL_V9 => {
                ensure!(
                    input[96..128].iter().all(|byte| *byte == 0),
                    "nonzero v9 logical predecessor reserved bytes"
                );
                let pred_segment_id = SegmentId(u64::from_be_bytes(input[56..64].try_into()?));
                let logical_anchor_digest: [u8; 32] = input[64..96].try_into()?;
                ArchiveChainAnchor::LogicalSegmentV9(SegmentAnchorV9 {
                    segment_id: pred_segment_id,
                    logical_anchor_digest,
                })
            }
            other => bail!("invalid v9 WAL predecessor kind {other}"),
        };
        let incarnation: [u8; 16] = input[128..144].try_into()?;

        let header = Self {
            timeline_id,
            archive_epoch_id,
            segment_id,
            predecessor,
            incarnation,
            flags,
            lane_id,
            lane_count,
        };
        header.validate()?;

        Ok(header)
    }

    /// Return SHA-256(W), the physical digest bound into every frame header.
    pub(crate) fn physical_digest(self) -> Result<[u8; 32]> {
        Ok(Sha256::digest(self.encode()?).into())
    }

    /// Return the distinct logical header seed `H = BLAKE3(HEADER || W)`.
    pub(crate) fn logical_header_seed(self) -> Result<WalV8Digest> {
        Ok(digest::header_digest(&self.encode()?))
    }

    /// Return the V9 generation-zero prefix digest `P_0`.
    pub(crate) fn initial_prefix_digest(self) -> Result<WalV8Digest> {
        Ok(digest::initial_prefix_digest(&self.logical_header_seed()?))
    }

    /// Compute the canonical domain-separated BLAKE3 digest binding this
    /// segment's header lineage and frozen [`LogicalSegmentAnchor`].
    pub(crate) fn logical_anchor_digest(self, anchor: &LogicalSegmentAnchor) -> Result<[u8; 32]> {
        self.validate()?;
        anchor.validate()?;
        ensure!(
            anchor.segment_id == self.segment_id.0,
            "v9 logical anchor segment id does not match header"
        );
        ensure!(
            anchor.incarnation == self.incarnation,
            "v9 logical anchor incarnation does not match header"
        );
        if anchor.ticket_end == 0 {
            ensure!(
                anchor.prefix_digest == self.initial_prefix_digest()?,
                "empty v9 logical anchor prefix digest does not match header"
            );
        }
        let sealed_end = anchor.sealed_end()?;

        let mut hasher = blake3::Hasher::new();
        hasher.update(WAL_V9_LOGICAL_ANCHOR_DOMAIN);
        hasher.update(&WAL_FORMAT_VERSION_V9.to_be_bytes());
        hasher.update(&self.flags.to_be_bytes());
        hasher.update(&self.timeline_id.0);
        hasher.update(&self.archive_epoch_id.0);
        hasher.update(&[self.lane_id, self.lane_count]);
        match self.predecessor {
            ArchiveChainAnchor::Genesis { archive_epoch_id } => {
                hasher.update(&[PREDECESSOR_KIND_GENESIS]);
                hasher.update(&archive_epoch_id.0);
            }
            ArchiveChainAnchor::LegacySegment(predecessor) => {
                hasher.update(&[PREDECESSOR_KIND_LEGACY_SEGMENT]);
                hasher.update(&predecessor.segment_id.0.to_be_bytes());
                hasher.update(&predecessor.wal_digest);
                hasher.update(&predecessor.seal_digest);
            }
            ArchiveChainAnchor::LogicalSegmentV9(predecessor) => {
                hasher.update(&[PREDECESSOR_KIND_LOGICAL_V9]);
                hasher.update(&predecessor.segment_id.0.to_be_bytes());
                hasher.update(&predecessor.logical_anchor_digest);
            }
        }
        hasher.update(&anchor.segment_id.to_be_bytes());
        hasher.update(&anchor.incarnation);
        hasher.update(&anchor.ticket_end.to_be_bytes());
        hasher.update(&anchor.durable_end.to_be_bytes());
        hasher.update(&sealed_end.to_be_bytes());
        hasher.update(&anchor.last_commit_ts.to_be_bytes());
        hasher.update(&anchor.prefix_digest);
        hasher.update(&anchor.terminal_frontier_digest);

        Ok(*hasher.finalize().as_bytes())
    }

    /// Derive the compact predecessor reference stored in the successor V9 WAL
    /// header.
    pub(crate) fn segment_anchor_v9(
        self,
        anchor: &LogicalSegmentAnchor,
    ) -> Result<SegmentAnchorV9> {
        let logical_anchor_digest = self.logical_anchor_digest(anchor)?;

        Ok(SegmentAnchorV9 {
            segment_id: self.segment_id,
            logical_anchor_digest,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        pitr::{ChainAnchor, decode_v5_file_header},
        wal::v8::codec::WalV8Header,
    };

    fn genesis_header(flags: u16, lane_id: u8, lane_count: u8) -> WalV9Header {
        let epoch = ArchiveEpochId([0x22; 16]);
        WalV9Header {
            timeline_id: TimelineId([0x11; 16]),
            archive_epoch_id: epoch,
            segment_id: SegmentId(7),
            predecessor: ArchiveChainAnchor::Genesis {
                archive_epoch_id: epoch,
            },
            incarnation: [0x33; 16],
            flags,
            lane_id,
            lane_count,
        }
    }

    fn nonempty_anchor(header: WalV9Header) -> LogicalSegmentAnchor {
        LogicalSegmentAnchor {
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            ticket_end: 5,
            durable_end: 5 * WAL_V9_FRAME_LEN as u64,
            last_commit_ts: 42,
            prefix_digest: [0x44; 32],
            terminal_frontier_digest: [0x55; 32],
        }
    }

    fn empty_anchor(header: WalV9Header) -> LogicalSegmentAnchor {
        LogicalSegmentAnchor {
            segment_id: header.segment_id.0,
            incarnation: header.incarnation,
            ticket_end: 0,
            durable_end: WAL_V9_HEADER_LEN as u64,
            last_commit_ts: 0,
            prefix_digest: header.initial_prefix_digest().unwrap(),
            terminal_frontier_digest: [0x66; 32],
        }
    }

    #[test]
    fn encodes_and_decodes_genesis_legacy_and_logical_predecessors() {
        let epoch = ArchiveEpochId([0x22; 16]);
        let headers = [
            genesis_header(0, 0, 0),
            genesis_header(WAL_V8_HEADER_FLAG_PACKED_DATA, 0, 0),
            WalV9Header {
                timeline_id: TimelineId([0x11; 16]),
                archive_epoch_id: epoch,
                segment_id: SegmentId(8),
                predecessor: ArchiveChainAnchor::LegacySegment(SegmentAnchor {
                    segment_id: SegmentId(7),
                    wal_digest: [0x77; 32],
                    seal_digest: [0x88; 32],
                }),
                incarnation: [0x34; 16],
                flags: WAL_V8_HEADER_FLAG_PACKED_DATA | WAL_V8_HEADER_FLAG_MULTI_LANE,
                lane_id: 2,
                lane_count: 4,
            },
            WalV9Header {
                timeline_id: TimelineId([0x11; 16]),
                archive_epoch_id: epoch,
                segment_id: SegmentId(9),
                predecessor: ArchiveChainAnchor::LogicalSegmentV9(SegmentAnchorV9 {
                    segment_id: SegmentId(8),
                    logical_anchor_digest: [0x99; 32],
                }),
                incarnation: [0x35; 16],
                flags: WAL_V8_HEADER_FLAG_PACKED_DATA | WAL_V8_HEADER_FLAG_MULTI_LANE,
                lane_id: 2,
                lane_count: 4,
            },
        ];

        for header in headers {
            let encoded = header.encode().unwrap();
            assert_eq!(encoded.len(), WAL_V9_HEADER_LEN);
            assert_eq!(WalV9Header::decode(&encoded).unwrap(), header);
            // Cross-format decoders must fail closed on V9 headers.
            assert!(WalV8Header::decode(&encoded).is_err());
            assert!(decode_v5_file_header(&encoded).is_err());
        }

        // V9 decoder must fail closed on V8 headers.
        let v8_bytes = WalV8Header {
            timeline_id: TimelineId([0x11; 16]),
            archive_epoch_id: epoch,
            segment_id: SegmentId(7),
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: epoch,
            },
            incarnation: [0x33; 16],
            flags: 0,
            lane_id: 0,
            lane_count: 0,
        }
        .encode()
        .unwrap();
        assert!(WalV9Header::decode(&v8_bytes).is_err());
    }

    #[test]
    fn rejects_invalid_wire_fields_and_reserved_bytes() {
        let base = WalV9Header {
            segment_id: SegmentId(9),
            predecessor: ArchiveChainAnchor::LogicalSegmentV9(SegmentAnchorV9 {
                segment_id: SegmentId(8),
                logical_anchor_digest: [0x99; 32],
            }),
            ..genesis_header(
                WAL_V8_HEADER_FLAG_PACKED_DATA | WAL_V8_HEADER_FLAG_MULTI_LANE,
                1,
                4,
            )
        };
        let encoded = base.encode().unwrap();

        let recrc = |bytes: &mut [u8; WAL_V9_HEADER_LEN]| {
            let crc = crc32fast::hash(&bytes[..144]);
            bytes[144..148].copy_from_slice(&crc.to_be_bytes());
        };

        // Unknown flag bit.
        let mut unknown_flag = encoded;
        unknown_flag[6..8].copy_from_slice(&0x0004_u16.to_be_bytes());
        recrc(&mut unknown_flag);
        assert!(WalV9Header::decode(&unknown_flag).is_err());

        // Nonzero predecessor padding bytes 53..56.
        let mut bad_pad = encoded;
        bad_pad[53] = 1;
        recrc(&mut bad_pad);
        assert!(WalV9Header::decode(&bad_pad).is_err());

        // Nonzero reserved slot 96..128 for LogicalSegmentV9.
        let mut bad_logical_tail = encoded;
        bad_logical_tail[96] = 1;
        recrc(&mut bad_logical_tail);
        assert!(WalV9Header::decode(&bad_logical_tail).is_err());

        // Invalid predecessor kind.
        let mut bad_kind = encoded;
        bad_kind[52] = 3;
        recrc(&mut bad_kind);
        assert!(WalV9Header::decode(&bad_kind).is_err());

        // Nonzero trailing reserved bytes 148..4096.
        let mut bad_tail = encoded;
        bad_tail[200] = 1;
        assert!(WalV9Header::decode(&bad_tail).is_err());

        // Bad header CRC.
        let mut bad_crc = encoded;
        bad_crc[144] ^= 0xff;
        assert!(WalV9Header::decode(&bad_crc).is_err());

        // Zero logical predecessor digest.
        let zero_pred = WalV9Header {
            predecessor: ArchiveChainAnchor::LogicalSegmentV9(SegmentAnchorV9 {
                segment_id: SegmentId(8),
                logical_anchor_digest: [0; 32],
            }),
            ..base
        };
        assert!(zero_pred.encode().is_err());

        // Zero incarnation.
        let zero_inc = WalV9Header {
            incarnation: [0; 16],
            ..base
        };
        assert!(zero_inc.encode().is_err());

        // Invalid lane identities.
        assert!(genesis_header(0, 1, 0).encode().is_err());
        assert!(
            genesis_header(WAL_V8_HEADER_FLAG_MULTI_LANE, 0, 1)
                .encode()
                .is_err()
        );
        assert!(
            genesis_header(WAL_V8_HEADER_FLAG_MULTI_LANE, 2, 2)
                .encode()
                .is_err()
        );

        // Nonzero genesis predecessor bytes.
        let mut bad_genesis = genesis_header(0, 0, 0).encode().unwrap();
        bad_genesis[64] = 1;
        recrc(&mut bad_genesis);
        assert!(WalV9Header::decode(&bad_genesis).is_err());
    }

    #[test]
    fn logical_anchor_digest_binds_every_lineage_and_boundary_field() {
        let header = genesis_header(
            WAL_V8_HEADER_FLAG_PACKED_DATA | WAL_V8_HEADER_FLAG_MULTI_LANE,
            1,
            4,
        );
        let anchor = nonempty_anchor(header);
        let base_digest = header.logical_anchor_digest(&anchor).unwrap();
        assert_eq!(base_digest, header.logical_anchor_digest(&anchor).unwrap());
        assert_eq!(
            header.segment_anchor_v9(&anchor).unwrap(),
            SegmentAnchorV9 {
                segment_id: header.segment_id,
                logical_anchor_digest: base_digest,
            }
        );

        // Domain separation between V8 and V9 initial prefix digest.
        let single_v9 = genesis_header(0, 0, 0);
        let single_v8 = WalV8Header {
            timeline_id: single_v9.timeline_id,
            archive_epoch_id: single_v9.archive_epoch_id,
            segment_id: single_v9.segment_id,
            predecessor: ChainAnchor::Genesis {
                archive_epoch_id: single_v9.archive_epoch_id,
            },
            incarnation: single_v9.incarnation,
            flags: single_v9.flags,
            lane_id: single_v9.lane_id,
            lane_count: single_v9.lane_count,
        };
        assert_ne!(
            single_v9.initial_prefix_digest().unwrap(),
            single_v8.initial_prefix_digest().unwrap()
        );

        // Empty anchor works and binds header initial_prefix_digest.
        let empty = empty_anchor(header);
        assert_ne!(header.logical_anchor_digest(&empty).unwrap(), base_digest);
        let mut wrong_empty = empty;
        wrong_empty.prefix_digest[0] ^= 1;
        assert!(header.logical_anchor_digest(&wrong_empty).is_err());

        // Mutating each header field changes the digest.
        let mut h_timeline = header;
        h_timeline.timeline_id.0[0] ^= 1;
        assert_ne!(
            h_timeline.logical_anchor_digest(&anchor).unwrap(),
            base_digest
        );

        let mut h_epoch = header;
        h_epoch.archive_epoch_id.0[0] ^= 1;
        h_epoch.predecessor = ArchiveChainAnchor::Genesis {
            archive_epoch_id: h_epoch.archive_epoch_id,
        };
        assert_ne!(h_epoch.logical_anchor_digest(&anchor).unwrap(), base_digest);

        let mut h_lane = header;
        h_lane.lane_id = 2;
        assert_ne!(h_lane.logical_anchor_digest(&anchor).unwrap(), base_digest);

        let mut h_lane_count = header;
        h_lane_count.lane_count = 3;
        assert_ne!(
            h_lane_count.logical_anchor_digest(&anchor).unwrap(),
            base_digest
        );

        let mut h_flags = header;
        h_flags.flags = WAL_V8_HEADER_FLAG_MULTI_LANE;
        assert_ne!(h_flags.logical_anchor_digest(&anchor).unwrap(), base_digest);

        let mut h_pred = header;
        h_pred.predecessor = ArchiveChainAnchor::LegacySegment(SegmentAnchor {
            segment_id: SegmentId(6),
            wal_digest: [0xaa; 32],
            seal_digest: [0xbb; 32],
        });
        assert_ne!(h_pred.logical_anchor_digest(&anchor).unwrap(), base_digest);

        // Mutating anchor identity mismatch fails closed.
        let mut a_seg = anchor;
        a_seg.segment_id += 1;
        assert!(header.logical_anchor_digest(&a_seg).is_err());

        let mut a_inc = anchor;
        a_inc.incarnation[0] ^= 1;
        assert!(header.logical_anchor_digest(&a_inc).is_err());

        // Mutating each boundary field changes the digest.
        let mut a_ticket = anchor;
        a_ticket.ticket_end += 1;
        assert_ne!(
            header.logical_anchor_digest(&a_ticket).unwrap(),
            base_digest
        );

        let mut a_durable = anchor;
        a_durable.durable_end += WAL_V9_FRAME_LEN as u64;
        assert_ne!(
            header.logical_anchor_digest(&a_durable).unwrap(),
            base_digest
        );

        let mut a_ts = anchor;
        a_ts.last_commit_ts += 1;
        assert_ne!(header.logical_anchor_digest(&a_ts).unwrap(), base_digest);

        let mut a_prefix = anchor;
        a_prefix.prefix_digest[0] ^= 1;
        assert_ne!(
            header.logical_anchor_digest(&a_prefix).unwrap(),
            base_digest
        );

        let mut a_frontier = anchor;
        a_frontier.terminal_frontier_digest[0] ^= 1;
        assert_ne!(
            header.logical_anchor_digest(&a_frontier).unwrap(),
            base_digest
        );
    }
}
