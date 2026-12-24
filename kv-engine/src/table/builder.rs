use std::{collections::HashMap, mem, path::Path, sync::Arc};

use anyhow::{Context, Result, bail};
use bytes::BufMut;

use super::{
    BlockMeta, FileObject, SsTable, SsTableTtlMetadata,
    bloom::{self, Bloom},
};
use crate::{
    block::{Block, BlockBuilder},
    key::{KeyBytes, KeySlice, TS_ENABLED},
    lsm_storage::{BlockCache, PrefixBloomOptions},
    range_tombstone::RangeTombstoneFragment,
    vlog::{
        KvKind, TtlMetadata, ValueLogBuilder, ValuePointer, ValueSeparationOptions,
        encode_ttl_value, index::VlogIndexEntry,
    },
};

type BuiltSstWithOptionalChecksum = (SsTable, Vec<Arc<Block>>, Option<[u8; 32]>);

/// Builds an SSTable from key-value pairs.
pub struct SsTableBuilder {
    builder: BlockBuilder,
    data: Vec<u8>,
    key_hashes: Vec<u32>,
    pub(crate) meta: Vec<BlockMeta>,
    block_size: usize,
    vlog_builder: Option<ValueLogBuilder>,
    vlog_options: ValueSeparationOptions,
    referenced_vlog_ids: Vec<u32>,
    /// Whether any entry has been added. Used by `is_empty()` and `build()`
    /// to guard against calling `key_at()` on an empty builder.
    has_data: bool,
    /// Collected blocks for cache backfill. Only populated when
    /// `collect_blocks` is true (e.g., during flush and compaction).
    collected_blocks: Vec<Arc<Block>>,
    /// Whether to collect blocks during build for cache backfill.
    collect_blocks: bool,
    /// Maximum timestamp seen across all keys added to this SST.
    max_ts: u64,
    /// Reusable buffer for decoding user keys (bloom hash computation).
    user_key_buf: Vec<u8>,
    /// Prefix bloom filter options. When `Some` and enabled, prefix hashes
    /// are collected during key insertion for building prefix bloom filters.
    prefix_bloom_options: Option<PrefixBloomOptions>,
    /// Per-prefix-length hash collections for prefix bloom filters.
    /// Key is the prefix length, value is the collected prefix hashes.
    /// Duplicates are tolerated and deduped at build time (same approach
    /// as the full-key bloom filter) to avoid false negatives from
    /// hash collisions in a HashSet.
    prefix_hash_sets: HashMap<usize, Vec<u32>>,
    /// Range-tombstone fragments to write into the SST v4 range-tombstone block.
    range_tombstones: Vec<RangeTombstoneFragment>,
    /// Minimum expiration timestamp among all TTL entries added.
    min_ttl_expire_ts: u64,
    /// Maximum expiration timestamp among all TTL entries added.
    max_ttl_expire_ts: u64,
    /// Whether any non-TTL entries have been added to this SST.
    has_non_ttl_entries: bool,
    /// Number of TTL entries added to this SST.
    ttl_entry_count: u64,
    /// Total number of entries added to this SST.
    total_entry_count: u64,
}

impl SsTableBuilder {
    /// Create a builder based on target block size.
    pub fn new(block_size: usize) -> Self {
        Self {
            builder: BlockBuilder::new(block_size),
            data: Vec::new(),
            meta: Vec::new(),
            block_size,
            key_hashes: Vec::new(),
            vlog_builder: None,
            vlog_options: ValueSeparationOptions::default(),
            referenced_vlog_ids: Vec::new(),
            has_data: false,
            collected_blocks: Vec::new(),
            collect_blocks: false,
            max_ts: 0,
            user_key_buf: Vec::new(),
            prefix_bloom_options: None,
            prefix_hash_sets: HashMap::new(),
            range_tombstones: Vec::new(),
            min_ttl_expire_ts: u64::MAX,
            max_ttl_expire_ts: 0,
            has_non_ttl_entries: false,
            ttl_entry_count: 0,
            total_entry_count: 0,
        }
    }

    /// Create a builder with vLog support for value separation.
    pub fn new_with_vlog(
        block_size: usize,
        vlog_builder: ValueLogBuilder,
        vlog_options: ValueSeparationOptions,
    ) -> Self {
        let file_id = vlog_builder.file_id();

        Self {
            builder: BlockBuilder::new(block_size),
            data: Vec::new(),
            meta: Vec::new(),
            block_size,
            key_hashes: Vec::new(),
            vlog_builder: Some(vlog_builder),
            vlog_options,
            referenced_vlog_ids: vec![file_id],
            has_data: false,
            collected_blocks: Vec::new(),
            collect_blocks: false,
            max_ts: 0,
            user_key_buf: Vec::new(),
            prefix_bloom_options: None,
            prefix_hash_sets: HashMap::new(),
            range_tombstones: Vec::new(),
            min_ttl_expire_ts: u64::MAX,
            max_ttl_expire_ts: 0,
            has_non_ttl_entries: false,
            ttl_entry_count: 0,
            total_entry_count: 0,
        }
    }

    /// Enable or disable block collection for cache backfill.
    /// When enabled, `build_with_backfill()` will return the collected blocks.
    pub fn set_collect_blocks(&mut self, collect: bool) {
        self.collect_blocks = collect;
    }

    /// Set prefix bloom filter options. When enabled, prefix hashes are
    /// collected during key insertion for building prefix bloom filters.
    pub fn set_prefix_bloom_options(&mut self, options: Option<PrefixBloomOptions>) {
        if let Some(ref opts) = options
            && opts.enabled
        {
            for &len in &opts.prefix_lengths {
                self.prefix_hash_sets.entry(len).or_default();
            }
        }
        self.prefix_bloom_options = options;
    }

    pub fn is_empty(&self) -> bool {
        !self.has_data && self.range_tombstones.is_empty()
    }

    /// Add pre-fragmented range-tombstone spans to the SST.
    ///
    /// Call after all point entries have been added. The fragments are written
    /// into the SST v4 range-tombstone block during `build_with_backfill()`.
    pub fn add_range_tombstones(&mut self, fragments: Vec<RangeTombstoneFragment>) {
        for frag in &fragments {
            for &ts in &frag.covering_ts {
                if ts > self.max_ts {
                    self.max_ts = ts;
                }
            }
        }
        self.range_tombstones = fragments;
    }

    /// Adds a key-value pair to SSTable.
    ///
    /// The value is prefixed with a 1-byte `KvKind` tag. If a vLog builder is set
    /// and the value is large enough, the value is written to the vLog and a
    /// `ValuePointer` is stored instead.
    ///
    /// Note: You should split a new block when the current block is full.(`std::mem::replace` may
    /// be helpful here)
    pub fn add(&mut self, key: KeySlice, value: &[u8]) -> Result<()> {
        // Tombstone marker — pass through as-is (no KvKind::Inline prefix)
        if value.len() == 1 && value[0] == KvKind::Tombstone as u8 {
            return self.add_inner(key, value);
        }
        if self.vlog_options.enabled
            && value.len() >= self.vlog_options.min_value_size
            && !value.is_empty()
        {
            // Write value to vLog and store a pointer.
            // With MVCC, the key is the full encoded internal key (user key + ts)
            // so GC can perform version-specific liveness checks.
            let vlog = self.vlog_builder.as_mut().expect("vLog builder required");
            let ptr = vlog.add(key.raw_ref(), value)?;
            let mut buf = [0u8; 1 + ValuePointer::encoded_size()];
            buf[0] = KvKind::ValuePointer as u8;
            ptr.encode(&mut &mut buf[1..]);
            self.add_inner(key, &buf)?;
        } else {
            // Store inline: [KvKind::Inline][value]
            let total_len = 1 + value.len();
            if total_len <= 256 {
                let mut buf = [0u8; 256];
                buf[0] = KvKind::Inline as u8;
                buf[1..total_len].copy_from_slice(value);
                self.add_inner(key, &buf[..total_len])?;
            } else {
                let mut buf = Vec::with_capacity(total_len);
                buf.push(KvKind::Inline as u8);
                buf.extend_from_slice(value);
                self.add_inner(key, &buf)?;
            }
        }

        Ok(())
    }

    /// Adds a key-value pair with a raw (already kind-prefixed) value to SSTable.
    /// Used during compaction to preserve existing ValuePointers.
    pub fn add_raw(&mut self, key: KeySlice, raw_value: &[u8]) -> Result<()> {
        // Track vLog file IDs referenced by ValuePointer entries
        if raw_value.len() > 1
            && raw_value[0] == KvKind::ValuePointer as u8
            && let Some(ptr) = ValuePointer::try_decode(&raw_value[1..])
            && !self.referenced_vlog_ids.contains(&ptr.file_id)
        {
            self.referenced_vlog_ids.push(ptr.file_id);
        }
        // Track vLog file IDs referenced by TtlValuePointer entries
        if raw_value.len() > 9
            && raw_value[0] == KvKind::TtlValuePointer as u8
            && let Some(ptr) = ValuePointer::try_decode(&raw_value[9..])
            && !self.referenced_vlog_ids.contains(&ptr.file_id)
        {
            self.referenced_vlog_ids.push(ptr.file_id);
        }

        self.add_inner(key, raw_value)
    }

    /// Adds a TTL key-value pair with pre-encoded TTL prefix.
    /// `ttl_prefixed` is a `[KvKind::TtlInline][expire_at_secs: 8][user_value]`
    /// value from the memtable. If value separation is active and the user
    /// value exceeds `min_value_size`, converts to `TtlValuePointer`.
    pub fn add_with_ttl(&mut self, key: KeySlice, ttl_prefixed: &[u8]) -> Result<()> {
        if ttl_prefixed.len() < 9 || ttl_prefixed[0] != KvKind::TtlInline as u8 {
            // Not a valid TTL inline value — fall back to add_raw
            return self.add_raw(key, ttl_prefixed);
        }
        let (ttl_meta, user_value) = TtlMetadata::parse(ttl_prefixed)
            .ok_or_else(|| anyhow::anyhow!("add_with_ttl: invalid TTL prefix"))?;

        if self.vlog_options.enabled
            && user_value.len() >= self.vlog_options.min_value_size
            && !user_value.is_empty()
        {
            let vlog = self.vlog_builder.as_mut().expect("vLog builder required");
            let ptr = vlog.add(key.raw_ref(), user_value)?;
            let mut ptr_buf = [0u8; 16];
            ptr.encode(&mut &mut ptr_buf[..]);
            let encoded =
                encode_ttl_value(KvKind::TtlValuePointer, ttl_meta.expire_at_secs, &ptr_buf);
            self.add_raw(key, &encoded)
        } else {
            // Keep as TtlInline — pass through as-is
            self.add_inner(key, ttl_prefixed)
        }
    }

    fn add_inner(&mut self, key: KeySlice, value: &[u8]) -> Result<()> {
        // Track the maximum timestamp for SST metadata.
        if TS_ENABLED {
            let ts = key.ts();
            if ts > self.max_ts {
                self.max_ts = ts;
            }
        }
        // Track TTL metadata for per-SST aggregation.
        self.total_entry_count += 1;

        if !value.is_empty() {
            match KvKind::from_u8(value[0]) {
                Some(KvKind::TtlInline) | Some(KvKind::TtlValuePointer) if value.len() >= 9 => {
                    self.ttl_entry_count += 1;
                    let expire_at = u64::from_be_bytes(
                        value[1..9]
                            .try_into()
                            .expect("TTL value length checked >= 9"),
                    );
                    if expire_at < self.min_ttl_expire_ts {
                        self.min_ttl_expire_ts = expire_at;
                    }
                    if expire_at > self.max_ttl_expire_ts {
                        self.max_ttl_expire_ts = expire_at;
                    }
                }
                // Malformed TTL entry (<9 bytes): treat as non-TTL.
                Some(KvKind::TtlInline) | Some(KvKind::TtlValuePointer) => {
                    self.has_non_ttl_entries = true;
                }
                _ => {
                    self.has_non_ttl_entries = true;
                }
            }
        } else {
            // Empty values are non-TTL (e.g. tombstones without kind prefix,
            // or zero-length Inline values).
            self.has_non_ttl_entries = true;
        }
        if self.builder.add(key, value)? {
            // Set on success (both first-add and post-seal re-add paths).
            self.has_data = true;
        } else {
            let old_builder = mem::replace(&mut self.builder, BlockBuilder::new(self.block_size));
            let first_key = KeyBytes::from_bytes(old_builder.key_at(0));
            let last_idx = old_builder.num_entries().saturating_sub(1);
            let last_key = KeyBytes::from_bytes(old_builder.key_at(last_idx));
            let block = old_builder.build();
            let data = if self.collect_blocks {
                let data = block.encode_ref()?;
                self.collected_blocks.push(Arc::new(block));
                data
            } else {
                block.encode()?
            };

            let meta = BlockMeta {
                offset: self.data.len(),
                first_key,
                last_key,
            };
            self.meta.push(meta);

            self.data.extend(data);
            if !self.builder.add(key, value)? {
                bail!(
                    "key-value entry exceeds maximum block size and cannot be stored: \
                     key_len={}, value_len={}, block_size={}",
                    key.len(),
                    value.len(),
                    self.block_size
                );
            }
            // Set here too: this is the post-seal re-add success path.
            self.has_data = true;
        }

        if TS_ENABLED {
            self.user_key_buf.clear();
            key.decode_user_key_into(&mut self.user_key_buf);
            self.key_hashes
                .push(super::bloom::hash_key(&self.user_key_buf));
            // Collect prefix bloom hashes from decoded user key.
            if let Some(ref opts) = self.prefix_bloom_options
                && opts.enabled
            {
                for &len in &opts.prefix_lengths {
                    if self.user_key_buf.len() >= len {
                        let h = super::bloom::hash_key(&self.user_key_buf[..len]);
                        self.prefix_hash_sets
                            .get_mut(&len)
                            .expect("prefix_hash_sets pre-populated in set_prefix_bloom_options")
                            .push(h);
                    }
                }
            }
        } else {
            self.key_hashes.push(super::bloom::hash_key(key.raw_ref()));
            // Collect prefix bloom hashes from raw key (non-MVCC).
            if let Some(ref opts) = self.prefix_bloom_options
                && opts.enabled
            {
                let raw = key.raw_ref();
                for &len in &opts.prefix_lengths {
                    if raw.len() >= len {
                        let h = super::bloom::hash_key(&raw[..len]);
                        self.prefix_hash_sets
                            .get_mut(&len)
                            .expect("prefix_hash_sets pre-populated in set_prefix_bloom_options")
                            .push(h);
                    }
                }
            }
        }

        Ok(())
    }

    /// Get the estimated size of the SSTable.
    ///
    /// Since the data blocks contain much more data than meta blocks, just return the size of data
    /// blocks here.
    pub fn estimated_size(&self) -> usize {
        self.data.len()
    }

    /// Returns the vLog file IDs referenced by entries in this SST.
    pub fn vlog_file_ids(&self) -> &[u32] {
        &self.referenced_vlog_ids
    }

    /// Take the collected vLog index entries from the vLog builder.
    /// Must be called before `build()` which consumes the builder.
    pub fn take_vlog_entries(&mut self) -> Vec<VlogIndexEntry> {
        self.vlog_builder
            .as_mut()
            .map(|b| b.take_entries())
            .unwrap_or_default()
    }

    /// Build prefix bloom filters from collected prefix hashes.
    ///
    /// Returns `Some(PrefixBloomSet)` if prefix bloom is enabled and at least
    /// one prefix length has non-empty hash set. Returns `None` otherwise.
    fn build_prefix_blooms(&mut self) -> Option<super::PrefixBloomSet> {
        let opts = self.prefix_bloom_options.as_ref()?;
        if !opts.enabled {
            return None;
        }

        let mut filters = Vec::new();
        for &len in &opts.prefix_lengths {
            if let Some(hashes) = self.prefix_hash_sets.get_mut(&len)
                && !hashes.is_empty()
            {
                hashes.sort_unstable();
                hashes.dedup();
                let bpk = Bloom::bloom_bits_per_key(hashes.len(), opts.false_positive_rate);
                let bloom = Bloom::build_from_key_hashes(hashes, bpk);
                filters.push(super::PrefixBloom {
                    prefix_len: len,
                    bloom,
                });
            }
        }

        if filters.is_empty() {
            None
        } else {
            Some(super::PrefixBloomSet { filters })
        }
    }

    /// Encode the prefix bloom section into the buffer.
    ///
    /// Format:
    /// ```text
    /// u16 filter_count
    /// repeated filter_count times:
    ///     u16 prefix_len
    ///     u32 filter_offset
    ///     u32 filter_len
    /// filter bytes...
    /// ```
    fn encode_prefix_bloom_section(
        prefix_set: &super::PrefixBloomSet,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        let section_start = buf.len();
        // Placeholder for filter_count — filled in below.
        buf.put_u16(0);
        let filter_count =
            u16::try_from(prefix_set.filters.len()).context("too many prefix bloom filters")?;
        let mut current_offset = 0u32;
        // Write filter table entries and collect encoded filter bytes.
        let mut filter_bytes = Vec::new();
        let mut encoded = Vec::new();
        for filter in &prefix_set.filters {
            encoded.clear();
            filter.bloom.encode(&mut encoded);
            let filter_offset = current_offset;
            let filter_len =
                u32::try_from(encoded.len()).context("prefix bloom filter exceeds 4 GiB")?;
            buf.put_u16(u16::try_from(filter.prefix_len).context("prefix_len exceeds u16::MAX")?);
            buf.put_u32(filter_offset);
            buf.put_u32(filter_len);
            filter_bytes.extend_from_slice(&encoded);
            current_offset += filter_len;
        }
        // Patch filter_count.
        (&mut buf[section_start..section_start + 2]).put_u16(filter_count);
        // Append filter bytes.
        buf.extend_from_slice(&filter_bytes);

        Ok(())
    }

    /// Builds the SSTable and writes it to the given path. Use the `FileObject` structure to
    /// manipulate the disk objects.
    ///
    /// Delegates to [`Self::build_with_backfill`] and discards the collected blocks.
    pub fn build(
        self,
        id: usize,
        block_cache: Option<Arc<BlockCache>>,
        path: impl AsRef<Path>,
    ) -> Result<SsTable> {
        let (sst, _blocks) = self.build_with_backfill(id, block_cache, path)?;

        Ok(sst)
    }

    /// Builds the SSTable, writes it to the given path, and returns both the
    /// SST and the collected blocks (if `collect_blocks` was enabled).
    ///
    /// The returned blocks can be inserted into the block cache via
    /// [`BlockCache::backfill`] to warm the cache after flush or compaction.
    pub fn build_with_backfill(
        self,
        id: usize,
        block_cache: Option<Arc<BlockCache>>,
        path: impl AsRef<Path>,
    ) -> Result<(SsTable, Vec<Arc<Block>>)> {
        let (sst, blocks, _) = self.build_with_backfill_inner(
            id,
            block_cache,
            path,
            false,
            #[cfg(feature = "bench")]
            None,
        )?;

        Ok((sst, blocks))
    }

    /// Builds the SSTable, computes its SHA-256 checksum in memory while the
    /// encoded buffer is still hot (avoiding a post-write 512 MiB re-read),
    /// writes it to `path`, and returns `(sst, backfill_blocks, sha256)`.
    pub fn build_with_backfill_and_checksum(
        self,
        id: usize,
        block_cache: Option<Arc<BlockCache>>,
        path: impl AsRef<Path>,
    ) -> Result<(SsTable, Vec<Arc<Block>>, [u8; 32])> {
        let (sst, blocks, checksum) = self.build_with_backfill_inner(
            id,
            block_cache,
            path,
            true,
            #[cfg(feature = "bench")]
            None,
        )?;

        Ok((
            sst,
            blocks,
            checksum.expect("checksum requested in build_with_backfill_and_checksum"),
        ))
    }

    pub(crate) fn build_with_backfill_and_checksum_profiled(
        self,
        id: usize,
        block_cache: Option<Arc<BlockCache>>,
        path: impl AsRef<Path>,
        #[cfg(feature = "bench")] stall_profile: Option<
            &crate::rotation_flush_stall::RotationFlushStallProfile,
        >,
    ) -> Result<(SsTable, Vec<Arc<Block>>, [u8; 32])> {
        let (sst, blocks, checksum) = self.build_with_backfill_inner(
            id,
            block_cache,
            path,
            true,
            #[cfg(feature = "bench")]
            stall_profile,
        )?;

        Ok((
            sst,
            blocks,
            checksum.expect("checksum requested in build_with_backfill_and_checksum_profiled"),
        ))
    }

    fn build_with_backfill_inner(
        mut self,
        id: usize,
        block_cache: Option<Arc<BlockCache>>,
        path: impl AsRef<Path>,
        compute_checksum: bool,
        #[cfg(feature = "bench")] stall_profile: Option<
            &crate::rotation_flush_stall::RotationFlushStallProfile,
        >,
    ) -> Result<BuiltSstWithOptionalChecksum> {
        anyhow::ensure!(
            self.has_data || !self.range_tombstones.is_empty(),
            "cannot build an SST with no point data or range tombstones"
        );

        // Close the vLog builder (fsync) before writing the SST.
        if let Some(vlog) = self.vlog_builder.take() {
            vlog.close()?;
        }

        // Build prefix bloom filters before consuming self.builder.
        let prefix_bloom_set = self.build_prefix_blooms();

        let mut buf = self.data;
        if self.has_data {
            let last_idx = self.builder.num_entries().saturating_sub(1);
            let meta = BlockMeta {
                offset: buf.len(),
                first_key: KeyBytes::from_bytes(self.builder.key_at(0)),
                last_key: KeyBytes::from_bytes(self.builder.key_at(last_idx)),
            };
            self.meta.push(meta);

            let final_block = self.builder.build();
            let data = if self.collect_blocks {
                let data = final_block.encode_ref()?;
                self.collected_blocks.push(Arc::new(final_block));
                data
            } else {
                final_block.encode()?
            };
            buf.extend(data);
        }

        let meta_offset = u32::try_from(buf.len()).context("meta offset exceeds u32::MAX")?;
        if self.has_data {
            BlockMeta::encode_block_meta(&self.meta, &mut buf);
        }
        buf.put_u32(meta_offset);

        let bloom_offset = buf.len();
        let b: usize = bloom::Bloom::bloom_bits_per_key(self.key_hashes.len(), 0.01);
        let bloom = Bloom::build_from_key_hashes(self.key_hashes.as_slice(), b);
        bloom.encode(&mut buf);
        buf.put_u32(u32::try_from(bloom_offset).context("bloom offset exceeds u32::MAX")?);

        // Write prefix bloom section if present (v3+).
        let prefix_bloom_offset = if let Some(ref prefix_set) = prefix_bloom_set {
            let off = buf.len();
            Self::encode_prefix_bloom_section(prefix_set, &mut buf)?;
            Some(u32::try_from(off).context("prefix bloom offset exceeds u32::MAX")?)
        } else {
            None
        };

        // Write range-tombstone block if present (v4).
        let has_range_tombstones = !self.range_tombstones.is_empty();
        let range_tombstone_offset = if has_range_tombstones {
            let off =
                u32::try_from(buf.len()).context("range tombstone offset exceeds u32::MAX")?;
            RangeTombstoneFragment::encode_block(&self.range_tombstones, &mut buf);
            Some(off)
        } else {
            None
        };

        let has_ttl = self.ttl_entry_count > 0;
        if has_range_tombstones || has_ttl {
            // Write v9 footer if TTL entries exist, v7 otherwise.
            // v7 (25 bytes): bloom:4 | prefix_bloom:4 | rt:4 | max_ts:8 | magic:4 | version:1
            // v9 (58 bytes): bloom:4 | prefix_bloom:4 | rt:4 | min_ttl:8 | max_ttl:8
            //                | has_non_ttl:1 | ttl_entry_count:8 | total_entry_count:8
            //                | max_ts:8 | magic:4 | version:1
            let version = if has_ttl {
                super::SST_FOOTER_VERSION_V9
            } else {
                super::SST_FOOTER_VERSION_V7
            };
            buf.put_u32(u32::try_from(bloom_offset).context("bloom offset exceeds u32::MAX")?);
            buf.put_u32(prefix_bloom_offset.unwrap_or(0));
            buf.put_u32(range_tombstone_offset.unwrap_or(0));
            if has_ttl {
                buf.put_u64(self.min_ttl_expire_ts);
                buf.put_u64(self.max_ttl_expire_ts);
                buf.put_u8(if self.has_non_ttl_entries || has_range_tombstones {
                    1
                } else {
                    0
                });
                buf.put_u64(self.ttl_entry_count);
                buf.put_u64(self.total_entry_count);
            }
            buf.put_u64(self.max_ts);
            buf.put_u32(super::SST_MVCC_MAGIC);
            buf.put_u8(version);
        } else if prefix_bloom_offset.is_some() {
            // Write v6 footer with prefix bloom section.
            buf.put_u32(prefix_bloom_offset.unwrap());
            buf.put_u64(self.max_ts);
            buf.put_u32(super::SST_MVCC_MAGIC);
            buf.put_u8(super::SST_FOOTER_VERSION_V6);
        } else {
            // Write v5 footer (stable whole-key bloom, no prefix bloom, no range tombstones).
            buf.put_u64(self.max_ts);
            buf.put_u32(super::SST_MVCC_MAGIC);
            buf.put_u8(super::SST_FOOTER_VERSION_V5);
        }

        let checksum = if compute_checksum {
            use sha2::Digest;
            #[cfg(feature = "bench")]
            let _hash_guard = stall_profile.map(|profile| {
                profile.start_phase(crate::rotation_flush_stall::StallPhaseId::FlushHashSst)
            });
            Some(sha2::Sha256::digest(&buf).into())
        } else {
            None
        };
        let file = FileObject::create(path.as_ref(), buf)?;

        if self.collect_blocks && self.has_data {
            debug_assert_eq!(
                self.collected_blocks.len(),
                self.meta.len(),
                "backfill block count mismatch: collected {} but SST has {} meta entries",
                self.collected_blocks.len(),
                self.meta.len()
            );
        }

        let meta = mem::take(&mut self.meta);
        // For range-only SSTs (no point entries), first_key/last_key are None.
        let (first_key, last_key) = if self.has_data {
            (
                Some(meta[0].first_key.clone()),
                Some(meta[meta.len() - 1].last_key.clone()),
            )
        } else {
            (None, None)
        };

        let range_tombstones = if self.range_tombstones.is_empty() {
            None
        } else {
            Some(Arc::from(self.range_tombstones))
        };

        let ttl_metadata = SsTableTtlMetadata {
            min_ttl_expire_ts: self.min_ttl_expire_ts,
            max_ttl_expire_ts: self.max_ttl_expire_ts,
            has_non_ttl_entries: self.has_non_ttl_entries || has_range_tombstones,
            ttl_entry_count: self.ttl_entry_count,
            total_entry_count: self.total_entry_count,
        };

        let sst = SsTable {
            file,
            block_meta: meta,
            block_meta_offset: meta_offset as usize,
            id,
            block_cache,
            first_key,
            last_key,
            bloom: Some(bloom),
            stable_bloom_hash: true,
            max_ts: self.max_ts,
            prefix_blooms: prefix_bloom_set,
            range_tombstones,
            ttl_metadata,
            last_block_hint: std::sync::atomic::AtomicUsize::new(0),
            mvcc_gc_stats_cache: std::sync::OnceLock::new(),
        };

        Ok((sst, self.collected_blocks, checksum))
    }

    #[cfg(test)]
    pub(crate) fn build_for_test(self, path: impl AsRef<Path>) -> Result<SsTable> {
        self.build(0, None, path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::KeySlice;

    #[test]
    fn build_with_backfill_and_checksum_matches_file_sha256() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("00001.sst");
        let mut builder = SsTableBuilder::new(4096);
        for i in 0..32_u32 {
            let key = format!("k-{i:04}");
            let val = format!("v-{i:04}-payload");
            builder.add(
                KeySlice::for_testing_from_slice_no_ts(key.as_bytes()),
                val.as_bytes(),
            )?;
        }
        let (sst, _, checksum) = builder.build_with_backfill_and_checksum(1, None, &path)?;
        let on_disk = crate::checkpoint::hash_immutable_file(
            crate::manifest::ImmutableFileKind::Sst,
            1,
            &path,
        )?;
        assert_eq!(sst.file.size(), on_disk.file_size);
        assert_eq!(checksum, on_disk.file_checksum);
        Ok(())
    }
}
