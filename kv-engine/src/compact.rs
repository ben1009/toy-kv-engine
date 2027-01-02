mod leveled;
mod simple_leveled;
mod tiered;

use std::{collections::HashSet, sync::Arc};

use anyhow::Result;
pub use leveled::{LeveledCompactionController, LeveledCompactionOptions, LeveledCompactionTask};
use serde::{Deserialize, Serialize};
pub use simple_leveled::{
    SimpleLeveledCompactionController, SimpleLeveledCompactionOptions, SimpleLeveledCompactionTask,
};
pub use tiered::{TieredCompactionController, TieredCompactionOptions, TieredCompactionTask};

use crate::{
    cache::CacheAdmission,
    iterators::{
        StorageIterator, concat_iterator::SstConcatIterator, merge_iterator::MergeIterator,
        two_merge_iterator::TwoMergeIterator,
    },
    key::KeySlice,
    lsm_storage::{LsmStorageInner, LsmStorageState},
    manifest::ManifestRecord,
    table::{SsTable, SsTableBuilder, SsTableIterator},
    vlog::gc::GarbageCollector,
};

/// Return type for `compact_from_iter` and friends:
/// (point_ssts, vlog_ids, applied_filters, output_point_ranges)
/// (point_ssts, vlog_ids, filter_deletion, output_ranges, gc_dropped_fragments)
type CompactIterResult = Result<(
    Vec<Arc<SsTable>>,
    Vec<u32>,
    bool,
    Vec<(Vec<u8>, Vec<u8>)>,
    u64,
)>;

/// Return type for `compact`:
/// (point_ssts, range_only_ssts, vlog_ids, applied_filters)
type CompactResult = Result<(Vec<Arc<SsTable>>, Vec<Arc<SsTable>>, Vec<u32>, bool)>;

struct CompactionOutputState<'a> {
    current_first_key: &'a mut Option<Vec<u8>>,
    current_last_key: &'a mut Option<Vec<u8>>,
    output_point_ranges: &'a mut Vec<(Vec<u8>, Vec<u8>)>,
    ret: &'a mut Vec<Arc<SsTable>>,
    all_vlog_ids: &'a mut Vec<u32>,
}

struct CompactionEntryState<'a> {
    seen_below_watermark: &'a mut bool,
    prev_user_key: &'a mut Vec<u8>,
}

struct CompactionEntryDecision<'a> {
    watermark: Option<u64>,
    compact_to_bottom_level: bool,
    fragments_for_drop_check: &'a [crate::range_tombstone::RangeTombstoneFragment],
    decoded_user_key: &'a [u8],
    key_ts: u64,
    is_tombstone: bool,
}

#[cfg(feature = "compaction-setsum")]
#[derive(Clone, Debug, Default)]
struct CompactionSetsumVerifier {
    input: setsum::Setsum,
    output: setsum::Setsum,
    allowed_drops: setsum::Setsum,
    input_entries: u64,
    output_entries: u64,
    allowed_drop_entries: u64,
}

#[cfg(feature = "compaction-setsum")]
impl CompactionSetsumVerifier {
    fn enabled() -> bool {
        static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();

        *ENABLED.get_or_init(|| {
            std::env::var_os("TOYKV_COMPACTION_SETSUM").is_some_and(|value| value != "0")
        })
    }

    fn add_input(&mut self, key: KeySlice<'_>, value: &[u8]) {
        Self::insert_entry(&mut self.input, key, value);
        self.input_entries += 1;
    }

    fn add_allowed_drop(&mut self, key: KeySlice<'_>, value: &[u8]) {
        Self::insert_entry(&mut self.allowed_drops, key, value);
        self.allowed_drop_entries += 1;
    }

    fn add_output(&mut self, key: KeySlice<'_>, value: &[u8]) {
        Self::insert_entry(&mut self.output, key, value);
        self.output_entries += 1;
    }

    fn verify(&self) -> Result<()> {
        let accounted = self.output + self.allowed_drops;
        anyhow::ensure!(
            self.input == accounted,
            "compaction setsum mismatch: input={} output={} allowed_drops={} \
             input_entries={} output_entries={} allowed_drop_entries={}",
            self.input.hexdigest(),
            self.output.hexdigest(),
            self.allowed_drops.hexdigest(),
            self.input_entries,
            self.output_entries,
            self.allowed_drop_entries
        );

        Ok(())
    }

    fn insert_entry(sum: &mut setsum::Setsum, key: KeySlice<'_>, value: &[u8]) {
        let key_len = key.raw_ref().len().to_be_bytes();
        let value_len = value.len().to_be_bytes();
        sum.insert_vectored(&[
            b"toykv.compaction.point.v1",
            &key_len,
            key.raw_ref(),
            &value_len,
            value,
        ]);
    }
}

struct ReservedSsts<'a> {
    inner: &'a LsmStorageInner,
    ids: Vec<usize>,
}

impl Drop for ReservedSsts<'_> {
    fn drop(&mut self) {
        self.inner.release_reserved_ssts(&self.ids);
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum CompactionTask {
    Leveled(LeveledCompactionTask),
    Tiered(TieredCompactionTask),
    Simple(SimpleLeveledCompactionTask),
    /// Compacts L0 and L1 into L1. Treated as a bottom-level compaction only
    /// when no lower levels/tiers hold SSTs or range-only SSTs.
    ForceFullCompaction {
        l0_sstables: Vec<usize>,
        l1_sstables: Vec<usize>,
    },
}

/// Outcome of a periodic compaction trigger attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactionTriggerOutcome {
    /// No compaction work was available.
    Idle,
    /// Work existed but could not reserve the required SST inputs.
    Deferred,
    /// A compaction attempt ran to completion without returning an error.
    ///
    /// The late publish path may still discard freshly built outputs during
    /// safety revalidation under `state_lock`.
    Submitted,
}

impl CompactionTask {
    fn compact_to_bottom_level(&self) -> bool {
        match self {
            CompactionTask::ForceFullCompaction { .. } => true,
            CompactionTask::Leveled(task) => task.is_lower_level_bottom_level,
            CompactionTask::Simple(task) => task.is_lower_level_bottom_level,
            CompactionTask::Tiered(task) => task.bottom_tier_included,
        }
    }

    /// Returns `true` if the compaction target is within the upper levels
    /// (L0, L1, L2). Data in these levels is recently flushed or recently
    /// compacted — likely hot and safe to backfill.
    fn is_upper_level_compaction(&self) -> bool {
        match self {
            CompactionTask::ForceFullCompaction { .. } => false,
            CompactionTask::Leveled(task) => task.lower_level <= 2,
            CompactionTask::Simple(task) => task.lower_level <= 2,
            // Tiered: tier_id is SST ID (not level), so check via
            // bottom_tier_included. Minor compactions (not including
            // the cold bottom tier) are safe to backfill.
            CompactionTask::Tiered(task) => !task.bottom_tier_included,
        }
    }
}

pub(crate) enum CompactionController {
    Leveled(LeveledCompactionController),
    Tiered(TieredCompactionController),
    Simple(SimpleLeveledCompactionController),
    NoCompaction,
}

impl CompactionController {
    pub fn generate_compaction_task(&self, snapshot: &LsmStorageState) -> Option<CompactionTask> {
        match self {
            CompactionController::Leveled(ctrl) => ctrl
                .generate_compaction_task(snapshot)
                .map(CompactionTask::Leveled),
            CompactionController::Simple(ctrl) => ctrl
                .generate_compaction_task(snapshot)
                .map(CompactionTask::Simple),
            CompactionController::Tiered(ctrl) => ctrl
                .generate_compaction_task(snapshot)
                .map(CompactionTask::Tiered),
            CompactionController::NoCompaction => unreachable!(),
        }
    }

    pub fn apply_compaction_result(
        &self,
        snapshot: &LsmStorageState,
        task: &CompactionTask,
        new_sst_ids: &[usize],
    ) -> (LsmStorageState, Vec<usize>) {
        self.apply_compaction_result_inner(snapshot, task, new_sst_ids, false)
    }

    pub fn apply_compaction_result_recovery(
        &self,
        snapshot: &LsmStorageState,
        task: &CompactionTask,
        new_sst_ids: &[usize],
    ) -> (LsmStorageState, Vec<usize>) {
        self.apply_compaction_result_inner(snapshot, task, new_sst_ids, true)
    }

    fn apply_compaction_result_inner(
        &self,
        snapshot: &LsmStorageState,
        task: &CompactionTask,
        new_sst_ids: &[usize],
        in_recovery: bool,
    ) -> (LsmStorageState, Vec<usize>) {
        match (self, task) {
            (CompactionController::Leveled(ctrl), CompactionTask::Leveled(task)) => {
                ctrl.apply_compaction_result(snapshot, task, new_sst_ids, in_recovery)
            }
            (CompactionController::Simple(ctrl), CompactionTask::Simple(task)) => {
                ctrl.apply_compaction_result(snapshot, task, new_sst_ids)
            }
            (CompactionController::Tiered(ctrl), CompactionTask::Tiered(task)) => {
                ctrl.apply_compaction_result(snapshot, task, new_sst_ids)
            }
            // ForceFullCompaction: move all SSTs to level 1. This can be
            // replayed during manifest recovery regardless of controller type.
            (
                _,
                CompactionTask::ForceFullCompaction {
                    l0_sstables,
                    l1_sstables,
                },
            ) => {
                let mut snapshot = snapshot.clone();
                // Remove L0 SSTs that were in the input
                snapshot.l0_sstables.retain(|x| !l0_sstables.contains(x));
                // Remove old L1 SSTs and replace with new ones
                snapshot.levels[0].1.retain(|x| !l1_sstables.contains(x));
                snapshot.levels[0].1.extend(new_sst_ids);
                snapshot.levels[0].1.sort_by(|a, b| {
                    let a_key = snapshot.sstables.get(a).and_then(|sst| sst.first_key());
                    let b_key = snapshot.sstables.get(b).and_then(|sst| sst.first_key());

                    match (a_key, b_key) {
                        (Some(ak), Some(bk)) => ak.cmp(bk),
                        _ => a.cmp(b),
                    }
                });
                let mut rm_ids = Vec::with_capacity(l0_sstables.len() + l1_sstables.len());
                rm_ids.extend_from_slice(l0_sstables);
                rm_ids.extend_from_slice(l1_sstables);
                (snapshot, rm_ids)
            }
            // Mismatched controller/task (should not happen in practice)
            _ => {
                panic!("mismatched compaction controller and task")
            }
        }
    }
}

impl CompactionController {
    pub fn flush_to_l0(&self) -> bool {
        matches!(
            self,
            Self::Leveled(_) | Self::Simple(_) | Self::NoCompaction
        )
    }
}

#[derive(Debug, Clone)]
pub enum CompactionOptions {
    /// Leveled compaction with partial compaction + dynamic level support (= RocksDB's Leveled
    /// Compaction)
    Leveled(LeveledCompactionOptions),
    /// Tiered compaction (= RocksDB's universal compaction)
    Tiered(TieredCompactionOptions),
    /// Simple leveled compaction
    Simple(SimpleLeveledCompactionOptions),
    /// In no compaction mode (week 1), always flush to L0
    NoCompaction,
}

impl LsmStorageInner {
    fn compact_from_iter(
        &self,
        mut iter: impl for<'a> StorageIterator<KeyType<'a> = KeySlice<'a>> + 'static,
        compact_to_bottom_level: bool,
        is_upper_level_compaction: bool,
        merged_fragments: Vec<crate::range_tombstone::RangeTombstoneFragment>,
    ) -> CompactIterResult {
        use crate::range_tombstone::gc_range_fragments;

        // Only backfill upper-level (L0/L1/L2) compactions. Data in these
        // levels is recently flushed or recently compacted — likely hot.
        // Deeper compactions operate on cold data — backfilling them would
        // evict hotter blocks via force_put.
        let should_backfill = self.options.enable_cache_backfill && is_upper_level_compaction;
        let mut ret = vec![];
        let mut all_vlog_ids: Vec<u32> = vec![];
        let mut builder = self.new_compaction_builder(should_backfill);
        #[cfg(feature = "compaction-setsum")]
        let mut setsum_verifier =
            CompactionSetsumVerifier::enabled().then(CompactionSetsumVerifier::default);

        // Snapshot the watermark once before the loop. When no active readers
        // exist, watermark() returns latest_commit_ts so everything below it
        // is eligible for GC.
        let watermark = self.mvcc.as_ref().map(|m| m.watermark());
        let compaction_filters = self.snapshot_compaction_filters();
        let can_publish_filter_deletion = compact_to_bottom_level
            && !compaction_filters.is_empty()
            && self
                .mvcc
                .as_ref()
                .is_some_and(|m| m.can_publish_filter_deletion());

        // TTL deletion gate: bottom-level compaction + no active readers.
        // Does NOT require installed compaction filters.
        let can_publish_ttl_deletion = compact_to_bottom_level
            && self
                .mvcc
                .as_ref()
                .is_none_or(|m| m.can_publish_filter_deletion());

        // Capture wall-clock time once for all TTL checks in this compaction.
        let now_secs = crate::vlog::wall_clock_secs();

        // At bottommost compactions, GC range tombstone fragments: remove
        // covering timestamps at or below the watermark. These tombstones
        // are permanently visible to all readers and their covered point
        // entries can be safely dropped.
        //
        // Keep the original fragments for covered-value dropping (the GC'd
        // fragments may have lost the covering_ts needed to determine that
        // a point entry is hidden). Use the GC'd fragments only for writing
        // to output SSTs.
        let fragments_for_drop_check = if compact_to_bottom_level {
            merged_fragments.clone()
        } else {
            Vec::new()
        };
        let (merged_fragments, gc_dropped_fragments) = if compact_to_bottom_level {
            if let Some(wm) = watermark {
                let before = merged_fragments.len();
                let after = gc_range_fragments(merged_fragments, wm);
                let dropped = before.saturating_sub(after.len()) as u64;
                (after, dropped)
            } else {
                (merged_fragments, 0)
            }
        } else {
            (merged_fragments, 0)
        };

        // Track state for watermark-aware version dropping. Keys iterate
        // newest-first within each user key (inverted ts encoding), so we
        // keep all versions above the watermark and only the newest version
        // at or below the watermark per user key.
        let mut prev_user_key: Vec<u8> = Vec::new();
        let mut seen_below_watermark = false;
        let mut decoded_user_key = Vec::new();

        // Track the first and last user key per output SST for range-tombstone
        // truncation. Keys are decoded (raw) user keys.
        let mut current_first_key: Option<Vec<u8>> = None;
        let mut current_last_key: Option<Vec<u8>> = None;
        let mut output_point_ranges: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut output_state = CompactionOutputState {
            current_first_key: &mut current_first_key,
            current_last_key: &mut current_last_key,
            output_point_ranges: &mut output_point_ranges,
            ret: &mut ret,
            all_vlog_ids: &mut all_vlog_ids,
        };
        let mut entry_state = CompactionEntryState {
            seen_below_watermark: &mut seen_below_watermark,
            prev_user_key: &mut prev_user_key,
        };

        while iter.is_valid() {
            if builder.estimated_size() >= self.options.target_sst_size {
                builder = self.finalize_compaction_output_sst(
                    builder,
                    &mut output_state,
                    &merged_fragments,
                    should_backfill,
                )?;
            }

            // Detect tombstones: single KvKind::Tombstone byte.
            let raw = iter.raw_value();
            let is_tombstone = crate::vlog::KvKind::is_tombstone_value(raw);

            // Decode user key once into the reused buffer to avoid heap
            // allocations. Reused for watermark logic, drop-check, and
            // output SST key range tracking.
            let key = iter.key();
            let ts = key.ts();
            decoded_user_key.clear();
            key.decode_user_key_into(&mut decoded_user_key);
            let user_key: &[u8] = &decoded_user_key;
            #[cfg(feature = "compaction-setsum")]
            if let Some(verifier) = setsum_verifier.as_mut() {
                verifier.add_input(key, raw);
            }

            let should_keep = self.should_keep_compaction_entry(
                CompactionEntryDecision {
                    watermark,
                    compact_to_bottom_level,
                    fragments_for_drop_check: &fragments_for_drop_check,
                    decoded_user_key: user_key,
                    key_ts: ts,
                    is_tombstone,
                },
                &mut entry_state,
            );

            let should_drop_for_filter =
                should_keep && can_publish_filter_deletion && !is_tombstone && {
                    // decoded_user_key already populated above
                    self.record_compaction_filter_check();
                    compaction_filters
                        .iter()
                        .any(|filter| filter.matches(&decoded_user_key, key.ts()))
                };

            // TTL cleanup: drop expired entries when safe.
            let should_drop_for_ttl =
                should_keep && !should_drop_for_filter && can_publish_ttl_deletion && {
                    crate::vlog::TtlMetadata::parse(raw)
                        .is_some_and(|(meta, _)| now_secs >= meta.expire_at_secs)
                };

            if should_keep && !should_drop_for_filter && !should_drop_for_ttl {
                // Track output SST key range using decoded (raw) user keys,
                // since range-tombstone fragment boundaries are raw user keys.
                // Reuses user_key decoded above.
                if output_state.current_first_key.is_none() {
                    *output_state.current_first_key = Some(user_key.to_vec());
                }
                if let Some(last_key) = output_state.current_last_key {
                    last_key.clear();
                    last_key.extend_from_slice(user_key);
                } else {
                    *output_state.current_last_key = Some(user_key.to_vec());
                }
                builder.add_raw(iter.key(), iter.raw_value())?;
                #[cfg(feature = "compaction-setsum")]
                if let Some(verifier) = setsum_verifier.as_mut() {
                    verifier.add_output(key, raw);
                }
            } else if should_drop_for_filter {
                let dropped_bytes = (iter.key().raw_ref().len() + iter.raw_value().len()) as u64;
                self.record_compaction_filter_drop(dropped_bytes);
            }
            #[cfg(feature = "compaction-setsum")]
            if !(should_keep && !should_drop_for_filter && !should_drop_for_ttl)
                && let Some(verifier) = setsum_verifier.as_mut()
            {
                verifier.add_allowed_drop(key, raw);
            }
            iter.next()?;
        }

        // Finalize last SST: attach truncated range tombstones
        if !builder.is_empty() {
            self.finalize_compaction_output_sst(
                builder,
                &mut output_state,
                &merged_fragments,
                should_backfill,
            )?;
        }

        all_vlog_ids.sort_unstable();

        all_vlog_ids.dedup();
        #[cfg(feature = "compaction-setsum")]
        if let Some(verifier) = setsum_verifier.as_ref() {
            verifier.verify()?;
        }

        Ok((
            ret,
            all_vlog_ids,
            can_publish_filter_deletion,
            output_point_ranges,
            gc_dropped_fragments,
        ))
    }

    fn new_compaction_builder(&self, should_backfill: bool) -> SsTableBuilder {
        let mut builder = SsTableBuilder::new(self.options.block_size);
        if should_backfill {
            builder.set_collect_blocks_limit(
                usize::try_from(self.options.block_cache_capacity)
                    .unwrap_or(usize::MAX)
                    .max(1),
            );
        }

        builder.set_prefix_bloom_options(Some(self.options.prefix_bloom.clone()));

        builder
    }

    fn finalize_compaction_output_sst(
        &self,
        mut builder: SsTableBuilder,
        output_state: &mut CompactionOutputState<'_>,
        merged_fragments: &[crate::range_tombstone::RangeTombstoneFragment],
        should_backfill: bool,
    ) -> Result<SsTableBuilder> {
        if builder.is_empty() {
            return Ok(builder);
        }

        if let (Some(first), Some(last)) = (
            output_state.current_first_key.as_ref(),
            output_state.current_last_key.as_ref(),
        ) {
            let succ_last = {
                let mut v = last.clone();
                v.push(0x00);
                v
            };
            let truncated =
                crate::range_tombstone::truncate_fragments(merged_fragments, first, &succ_last);
            if !truncated.is_empty() {
                builder.add_range_tombstones(truncated);
            }
            output_state
                .output_point_ranges
                .push((first.clone(), succ_last));
        }

        output_state
            .all_vlog_ids
            .extend_from_slice(builder.vlog_file_ids());
        let sst_id = self.next_sst_id();
        let (sst, blocks) = builder.build_with_backfill(
            sst_id,
            Some(self.block_cache.clone()),
            self.path_of_sst(sst_id),
        )?;
        if should_backfill {
            self.block_cache.backfill(sst_id, blocks);
        }
        output_state.ret.push(Arc::new(sst));
        *output_state.current_first_key = None;
        *output_state.current_last_key = None;

        Ok(self.new_compaction_builder(should_backfill))
    }

    fn should_keep_compaction_entry(
        &self,
        decision: CompactionEntryDecision<'_>,
        entry_state: &mut CompactionEntryState<'_>,
    ) -> bool {
        let CompactionEntryDecision {
            watermark,
            compact_to_bottom_level,
            fragments_for_drop_check,
            decoded_user_key,
            key_ts,
            is_tombstone,
        } = decision;

        match watermark {
            Some(wm) => {
                if decoded_user_key != entry_state.prev_user_key.as_slice() {
                    entry_state.prev_user_key.clear();
                    entry_state
                        .prev_user_key
                        .extend_from_slice(decoded_user_key);
                    *entry_state.seen_below_watermark = false;
                }

                if key_ts > wm {
                    true
                } else if !*entry_state.seen_below_watermark {
                    *entry_state.seen_below_watermark = true;
                    if is_tombstone && compact_to_bottom_level {
                        false
                    } else if compact_to_bottom_level
                        && !fragments_for_drop_check.is_empty()
                        && crate::range_tombstone::find_newest_covering_ts(
                            fragments_for_drop_check,
                            decoded_user_key,
                            wm,
                        )
                        .is_some_and(|rt_ts| key_ts <= rt_ts)
                    {
                        self.rt_stats.note_covered_drop();
                        false
                    } else {
                        true
                    }
                } else {
                    false
                }
            }
            None => !is_tombstone || !compact_to_bottom_level,
        }
    }

    fn compact_from_iters(
        &self,
        upper_level_iter: impl for<'a> StorageIterator<KeyType<'a> = KeySlice<'a>> + 'static,
        lower_level_iter: impl for<'a> StorageIterator<KeyType<'a> = KeySlice<'a>> + 'static,
        compact_to_bottom_level: bool,
        is_upper_level_compaction: bool,
        merged_fragments: Vec<crate::range_tombstone::RangeTombstoneFragment>,
    ) -> CompactIterResult {
        let s_it = TwoMergeIterator::create(upper_level_iter, lower_level_iter)?;

        self.compact_from_iter(
            s_it,
            compact_to_bottom_level,
            is_upper_level_compaction,
            merged_fragments,
        )
    }

    fn compact_from_l0_l1(
        &self,
        l0_sst_ids: &[usize],
        l1_sst_ids: &[usize],
        compact_to_bottom_level: bool,
        is_upper_level_compaction: bool,
        merged_fragments: Vec<crate::range_tombstone::RangeTombstoneFragment>,
    ) -> CompactIterResult {
        let state = self.state.load_full();
        let mut m_it = vec![];
        for i in l0_sst_ids {
            let t = state.sstables[i].clone();
            // Skip range-only SSTs — they have no point data to iterate.
            if t.is_range_only() {
                continue;
            }
            let s = SsTableIterator::create_and_seek_to_first(t, CacheAdmission::Force)?;
            m_it.push(Box::new(s));
        }
        let upper_level_iter = MergeIterator::create(m_it);

        let mut s_lower = vec![];
        for i in l1_sst_ids {
            let t = state.sstables[i].clone();
            s_lower.push(t);
        }
        let lower_level_iter =
            SstConcatIterator::create_and_seek_to_first(s_lower, CacheAdmission::Force)?;

        self.compact_from_iters(
            upper_level_iter,
            lower_level_iter,
            compact_to_bottom_level,
            is_upper_level_compaction,
            merged_fragments,
        )
    }

    /// Build range-only SSTs for gap ranges not covered by any point output SST.
    fn build_range_only_ssts(
        &self,
        merged_fragments: &[crate::range_tombstone::RangeTombstoneFragment],
        output_point_ranges: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<Vec<Arc<SsTable>>> {
        use crate::range_tombstone::{compute_gap_ranges, truncate_fragments};

        if merged_fragments.is_empty() {
            return Ok(Vec::new());
        }

        let tombstone_start = merged_fragments[0].start.as_ref();
        let tombstone_end = merged_fragments[merged_fragments.len() - 1].end.as_ref();

        let gaps = compute_gap_ranges(tombstone_start, tombstone_end, output_point_ranges);
        let mut result = Vec::new();

        for (gap_start, gap_end) in gaps {
            let truncated = truncate_fragments(merged_fragments, &gap_start, &gap_end);
            if truncated.is_empty() {
                continue;
            }

            let sst_id = self.next_sst_id();
            let mut builder = SsTableBuilder::new(self.options.block_size);
            builder.add_range_tombstones(truncated);
            let (sst, _blocks) = builder.build_with_backfill(
                sst_id,
                Some(self.block_cache.clone()),
                self.path_of_sst(sst_id),
            )?;
            result.push(Arc::new(sst));
        }

        Ok(result)
    }

    /// Collect and merge range-tombstone fragments from all input SSTs.
    fn collect_merged_fragments(
        &self,
        state: &LsmStorageState,
        upper_sst_ids: &[usize],
        lower_sst_ids: &[usize],
        lower_level: Option<usize>,
    ) -> Vec<crate::range_tombstone::RangeTombstoneFragment> {
        let ro_ids_len = lower_level
            .and_then(|level| state.range_only_ssts.iter().find(|(lvl, _)| *lvl == level))
            .map(|(_, ro_ids)| ro_ids.len())
            .unwrap_or(0);
        let mut fragment_lists: Vec<&[crate::range_tombstone::RangeTombstoneFragment]> =
            Vec::with_capacity(upper_sst_ids.len() + lower_sst_ids.len() + ro_ids_len);

        // Collect from all input SSTs
        for id in upper_sst_ids.iter().chain(lower_sst_ids.iter()) {
            if let Some(sst) = state.sstables.get(id)
                && let Some(frags) = sst.range_tombstone_fragments()
                && !frags.is_empty()
            {
                fragment_lists.push(frags);
            }
        }

        // Also collect from range-only SSTs in the lower level. Point SST
        // IDs (in levels) and range-only SST IDs (in range_only_ssts) are
        // disjoint, so no dedup is needed. Active for force-full and Simple
        // compaction; Leveled passes None since find_overlapping_ssts already
        // includes overlapping range-only SSTs in lower_level_sst_ids.
        if let Some(level) = lower_level
            && let Some((_, ro_ids)) = state.range_only_ssts.iter().find(|(lvl, _)| *lvl == level)
        {
            for sst_id in ro_ids {
                if let Some(sst) = state.sstables.get(sst_id)
                    && let Some(frags) = sst.range_tombstone_fragments()
                    && !frags.is_empty()
                {
                    fragment_lists.push(frags);
                }
            }
        }

        if fragment_lists.is_empty() {
            Vec::new()
        } else {
            crate::range_tombstone::merge_fragment_lists(&fragment_lists)
        }
    }

    fn compact_to_bottom_level_for_state(state: &LsmStorageState, task: &CompactionTask) -> bool {
        match task {
            CompactionTask::ForceFullCompaction { .. } => {
                let target_level = state.levels.first().map(|(lvl, _)| *lvl).unwrap_or(1);
                let lower_levels_empty = state.levels.iter().skip(1).all(|(_, ids)| ids.is_empty());
                let lower_range_only_empty = state
                    .range_only_ssts
                    .iter()
                    .all(|(lvl, ids)| *lvl == target_level || ids.is_empty());

                lower_levels_empty && lower_range_only_empty
            }
            _ => task.compact_to_bottom_level(),
        }
    }

    fn compact(&self, task: &CompactionTask) -> CompactResult {
        let state = self.state.load_full();
        let (merged_fragments, lower_level) = self.collect_compaction_fragments(&state, task);
        let (point_ssts, vlog_ids, apply_filters, output_ranges, gc_dropped_fragments) =
            self.run_compaction_task(&state, task, &merged_fragments)?;

        // Build range-only SSTs for gap ranges not covered by point output SSTs.
        // Note: merged_fragments retain full timestamps even at bottommost
        // compactions (GC is applied only to point SSTs in compact_from_iter).
        // This is intentional — range-only SSTs preserve tombstone coverage
        // semantics and GC of their timestamps would require returning the
        // filtered fragments from compact_from_iter (deferred to follow-up).
        let range_only_ssts = if lower_level.is_none() || merged_fragments.is_empty() {
            Vec::new()
        } else if output_ranges.is_empty() {
            // All point entries were dropped — entire tombstone range is a gap.
            // Build a single range-only SST with all fragments.
            let sst_id = self.next_sst_id();
            let mut builder = SsTableBuilder::new(self.options.block_size);
            builder.add_range_tombstones(merged_fragments);
            let (sst, _) = builder.build_with_backfill(
                sst_id,
                Some(self.block_cache.clone()),
                self.path_of_sst(sst_id),
            )?;
            vec![Arc::new(sst)]
        } else {
            self.build_range_only_ssts(&merged_fragments, &output_ranges)?
        };

        // Only count tombstone drops when fragments are truly removed (no
        // range-only SSTs written). When range-only SSTs are produced the
        // GC'd fragments are re-persisted there, so they are not reclaimed.
        if gc_dropped_fragments > 0 && range_only_ssts.is_empty() {
            self.rt_stats.note_tombstone_drops_n(gc_dropped_fragments);
        }

        Ok((point_ssts, range_only_ssts, vlog_ids, apply_filters))
    }

    fn collect_compaction_fragments(
        &self,
        state: &LsmStorageState,
        task: &CompactionTask,
    ) -> (
        Vec<crate::range_tombstone::RangeTombstoneFragment>,
        Option<usize>,
    ) {
        match task {
            CompactionTask::Leveled(LeveledCompactionTask {
                upper_level: _,
                upper_level_sst_ids,
                lower_level,
                lower_level_sst_ids,
                ..
            }) => {
                let frags = self.collect_merged_fragments(
                    state,
                    upper_level_sst_ids,
                    lower_level_sst_ids,
                    None,
                );
                (frags, Some(*lower_level))
            }
            CompactionTask::Simple(SimpleLeveledCompactionTask {
                upper_level: _,
                upper_level_sst_ids,
                lower_level,
                lower_level_sst_ids,
                ..
            }) => {
                let frags = self.collect_merged_fragments(
                    state,
                    upper_level_sst_ids,
                    lower_level_sst_ids,
                    Some(*lower_level),
                );
                (frags, Some(*lower_level))
            }
            CompactionTask::ForceFullCompaction {
                l0_sstables,
                l1_sstables,
            } => {
                let frags = self.collect_merged_fragments(state, l0_sstables, l1_sstables, Some(1));
                (frags, Some(1))
            }
            CompactionTask::Tiered(t) => {
                let mut fragment_lists: Vec<&[crate::range_tombstone::RangeTombstoneFragment]> =
                    Vec::new();
                for (tier_id, sst_ids) in &t.tiers {
                    for id in sst_ids {
                        if let Some(sst) = state.sstables.get(id)
                            && let Some(frags) = sst.range_tombstone_fragments()
                            && !frags.is_empty()
                        {
                            fragment_lists.push(frags);
                        }
                    }
                    if let Some((_, ro_ids)) = state
                        .range_only_ssts
                        .iter()
                        .find(|(lvl, _)| *lvl == *tier_id)
                    {
                        for id in ro_ids {
                            if let Some(sst) = state.sstables.get(id)
                                && let Some(frags) = sst.range_tombstone_fragments()
                                && !frags.is_empty()
                            {
                                fragment_lists.push(frags);
                            }
                        }
                    }
                }
                let frags = if fragment_lists.is_empty() {
                    Vec::new()
                } else {
                    crate::range_tombstone::merge_fragment_lists(&fragment_lists)
                };
                (frags, t.tiers.last().map(|(tier_id, _)| *tier_id))
            }
        }
    }

    fn run_compaction_task(
        &self,
        state: &LsmStorageState,
        task: &CompactionTask,
        merged_fragments: &[crate::range_tombstone::RangeTombstoneFragment],
    ) -> CompactIterResult {
        let (point_ssts, vlog_ids, apply_filters, output_ranges, gc_dropped_fragments) = match task
        {
            CompactionTask::Simple(SimpleLeveledCompactionTask {
                upper_level,
                upper_level_sst_ids,
                lower_level: _,
                lower_level_sst_ids,
                ..
            })
            | CompactionTask::Leveled(LeveledCompactionTask {
                upper_level,
                upper_level_sst_ids,
                lower_level: _,
                lower_level_sst_ids,
                ..
            }) => {
                if upper_level.is_none() {
                    self.compact_from_l0_l1(
                        upper_level_sst_ids,
                        lower_level_sst_ids,
                        task.compact_to_bottom_level(),
                        task.is_upper_level_compaction(),
                        merged_fragments.to_vec(),
                    )?
                } else {
                    let mut s_upper = vec![];
                    for i in upper_level_sst_ids.iter() {
                        let t = state.sstables[i].clone();
                        s_upper.push(t);
                    }
                    let upper_level_iter = SstConcatIterator::create_and_seek_to_first(
                        s_upper,
                        CacheAdmission::Force,
                    )?;

                    let mut s_lower = vec![];
                    for i in lower_level_sst_ids.iter() {
                        let t = state.sstables[i].clone();
                        s_lower.push(t);
                    }
                    let lower_level_iter = SstConcatIterator::create_and_seek_to_first(
                        s_lower,
                        CacheAdmission::Force,
                    )?;

                    self.compact_from_iters(
                        upper_level_iter,
                        lower_level_iter,
                        task.compact_to_bottom_level(),
                        task.is_upper_level_compaction(),
                        merged_fragments.to_vec(),
                    )?
                }
            }
            CompactionTask::ForceFullCompaction {
                l0_sstables,
                l1_sstables,
            } => self.compact_from_l0_l1(
                l0_sstables,
                l1_sstables,
                Self::compact_to_bottom_level_for_state(state, task),
                task.is_upper_level_compaction(),
                merged_fragments.to_vec(),
            )?,
            CompactionTask::Tiered(t) => {
                let mut s_iters = vec![];
                for tier in &t.tiers {
                    let mut sstables = vec![];
                    for i in tier.1.iter() {
                        let t = state.sstables[i].clone();
                        sstables.push(t);
                    }
                    s_iters.push(Box::new(SstConcatIterator::create_and_seek_to_first(
                        sstables,
                        CacheAdmission::Force,
                    )?));
                }
                let m_iter = MergeIterator::create(s_iters);
                self.compact_from_iter(
                    m_iter,
                    task.compact_to_bottom_level(),
                    task.is_upper_level_compaction(),
                    merged_fragments.to_vec(),
                )?
            }
        };

        Ok((
            point_ssts,
            vlog_ids,
            apply_filters,
            output_ranges,
            gc_dropped_fragments,
        ))
    }

    pub fn force_full_compaction(&self) -> Result<()> {
        // Serialize against background `trigger_compaction` and other
        // `force_full_compaction` calls before loading state so L1 SSTs,
        // level-1 range-only SSTs, and the bottom-level check cannot drift.
        let _compaction_guard = self.compaction_lock.lock();
        let state = self.state.load_full();
        let ssts_to_compact = (&state.l0_sstables, &state.levels[0].1);
        let input_range_only_ids = state
            .range_only_ssts
            .iter()
            .find(|(lvl, _)| *lvl == 1)
            .map(|(_, ids)| ids.clone())
            .unwrap_or_default();
        let task = CompactionTask::ForceFullCompaction {
            l0_sstables: ssts_to_compact.0.clone(),
            l1_sstables: ssts_to_compact.1.clone(),
        };
        let Some(_reservation) = self.reserve_task_inputs(&task) else {
            return Ok(());
        };

        let (new_ssts, new_range_only_ssts, compact_vlog_ids, apply_filters) =
            self.compact(&task)?;

        // Collect vLog IDs from input SSTs before unregistering (for GC)
        let input_sst_ids = ssts_to_compact
            .0
            .iter()
            .chain(ssts_to_compact.1.iter())
            .copied()
            .collect::<Vec<_>>();
        let input_vlog_ids = self.collect_compaction_input_vlog_ids(&input_sst_ids);

        let Some(old_range_only_ids) = self.publish_force_full_compaction_result(
            (ssts_to_compact.0.as_slice(), ssts_to_compact.1.as_slice()),
            &input_range_only_ids,
            task,
            &new_ssts,
            &new_range_only_ssts,
            &compact_vlog_ids,
            apply_filters,
        )?
        else {
            return Ok(());
        };

        let removed_ids: HashSet<usize> = ssts_to_compact
            .0
            .iter()
            .chain(ssts_to_compact.1)
            .chain(old_range_only_ids.iter())
            .copied()
            .collect();
        self.remove_sst_files(removed_ids.iter().copied())?;
        // Invalidate cached blocks from deleted SSTs via the reverse index.
        self.block_cache.invalidate_ssts(&removed_ids);

        // Run GC on vLog files that may have stale entries
        if !input_vlog_ids.is_empty() {
            self.post_compaction_gc(&input_vlog_ids);
        }

        Ok(())
    }

    fn record_gc_compaction(
        inner: &LsmStorageInner,
        manifest: Option<&crate::manifest::Manifest>,
        state_lock: &parking_lot::Mutex<()>,
        result: &crate::vlog::gc::GcResult,
    ) -> bool {
        if let Some(manifest) = manifest {
            let record = match Self::gc_manifest_record(inner, result) {
                Ok(record) => record,
                Err(error) => {
                    log::error!("failed to build vLog GC manifest record: {error}");
                    return false;
                }
            };
            #[cfg(feature = "bench")]
            let (_state_trace, _state_guard) = inner.rotation_flush_stall.lock_tracked(
                state_lock,
                crate::rotation_flush_stall::TrackedLockId::State,
                crate::rotation_flush_stall::LockHolderId::VlogGc,
                None,
            );
            #[cfg(not(feature = "bench"))]
            let _state_guard = state_lock.lock();
            if let Err(error) = manifest.add_record(&_state_guard, record) {
                log::error!(
                    "failed to persist vLog GC manifest record for old file {}: {}",
                    result.old_file_id,
                    error
                );
                return false;
            }
        }

        true
    }

    fn gc_manifest_record(
        inner: &LsmStorageInner,
        result: &crate::vlog::gc::GcResult,
    ) -> anyhow::Result<ManifestRecord> {
        if result.new_file_id != u32::MAX && result.keys_rewritten > 0 {
            let mut metadata = inner.hash_immutable_file_metadata(&[], &[result.new_file_id])?;
            let metadata = metadata.pop().ok_or_else(|| {
                anyhow::anyhow!("missing metadata for vLog file {}", result.new_file_id)
            })?;
            return Ok(ManifestRecord::GcCompactionV2(
                result.old_file_id,
                result.new_file_id,
                result.keys_rewritten,
                metadata,
            ));
        }

        Ok(ManifestRecord::GcCompaction(
            result.old_file_id,
            result.new_file_id,
            result.keys_rewritten,
        ))
    }

    pub(crate) fn gc_single_vlog_file(
        vlog: &Arc<crate::vlog::ValueLog>,
        inner: &LsmStorageInner,
        file_id: u32,
    ) {
        let gc = GarbageCollector::new(vlog, inner, vlog.options.gc_threshold_ratio);

        match gc.gc_file(file_id) {
            std::result::Result::Ok(Some(result)) => {
                let persisted = Self::record_gc_compaction(
                    inner,
                    inner.manifest.as_ref(),
                    &inner.state_lock,
                    &result,
                );
                if persisted {
                    #[cfg(feature = "bench")]
                    let (_state_trace, _state_lock) = inner.rotation_flush_stall.lock_tracked(
                        &inner.state_lock,
                        crate::rotation_flush_stall::TrackedLockId::State,
                        crate::rotation_flush_stall::LockHolderId::VlogGc,
                        None,
                    );
                    #[cfg(not(feature = "bench"))]
                    let _state_lock = inner.state_lock.lock();
                    let mut state = inner.state.load().as_ref().clone();
                    state.immutable_file_metadata.retain(|entry| {
                        !(entry.kind == crate::manifest::ImmutableFileKind::Vlog
                            && entry.file_id == result.old_file_id as u64
                            && vlog.get_ssts_referencing(result.old_file_id).is_none())
                    });
                    if result.new_file_id != u32::MAX
                        && result.keys_rewritten > 0
                        && let Ok(mut metadata) =
                            inner.hash_immutable_file_metadata(&[], &[result.new_file_id])
                        && let Some(metadata) = metadata.pop()
                    {
                        state.immutable_file_metadata.retain(|entry| {
                            !(entry.kind == crate::manifest::ImmutableFileKind::Vlog
                                && entry.file_id == result.new_file_id as u64)
                        });
                        state.immutable_file_metadata.push(metadata);
                    }
                    if let Err(error) =
                        state.set_immutable_file_metadata(state.immutable_file_metadata.clone())
                    {
                        log::error!("vLog GC metadata update failed: {error}");
                    } else {
                        inner.state.store(Arc::new(state));
                    }
                }
            }
            std::result::Result::Ok(None) => {}
            std::result::Result::Err(e) => {
                log::error!("GC error for vlog file {}: {}", file_id, e);
            }
        }
    }

    /// Run GC on vLog files that were referenced by compacted SSTs.
    /// Schedules GC on the engine-owned background runtime so compaction is
    /// not blocked by GC I/O. Falls back to synchronous GC if the runtime is
    /// unavailable (for example, inner-only tests or shutdown).
    fn post_compaction_gc(&self, input_vlog_ids: &[u32]) {
        let Some(ref vlog) = self.vlog else { return };
        let vlog = vlog.clone();
        let mut ids: Vec<u32> = input_vlog_ids.to_vec();
        ids.sort_unstable();

        let weak = self.weak_self.get().cloned();
        let vlog2 = vlog.clone();

        let submitter = self.background_tasks.lock().clone();
        if let Some(weak) = weak
            && let Some(submitter) = submitter
            && submitter
                .spawn_post_compaction_gc(weak, vlog, ids.clone(), self.blocking.clone())
                .is_ok()
        {
            return;
        }

        // Fallback to synchronous GC if weak_self is not set, the engine was
        // opened without background workers, or shutdown has already started.
        for &file_id in &ids {
            Self::gc_single_vlog_file(&vlog2, self, file_id);
        }
    }

    fn collect_compaction_input_sst_ids(task: &CompactionTask) -> Vec<usize> {
        match task {
            CompactionTask::ForceFullCompaction {
                l0_sstables,
                l1_sstables,
            } => l0_sstables
                .iter()
                .chain(l1_sstables.iter())
                .copied()
                .collect(),
            CompactionTask::Leveled(LeveledCompactionTask {
                upper_level_sst_ids,
                lower_level_sst_ids,
                ..
            }) => upper_level_sst_ids
                .iter()
                .chain(lower_level_sst_ids.iter())
                .copied()
                .collect(),
            CompactionTask::Simple(SimpleLeveledCompactionTask {
                upper_level_sst_ids,
                lower_level_sst_ids,
                ..
            }) => upper_level_sst_ids
                .iter()
                .chain(lower_level_sst_ids.iter())
                .copied()
                .collect(),
            CompactionTask::Tiered(TieredCompactionTask { tiers, .. }) => tiers
                .iter()
                .flat_map(|(_, ids)| ids.iter().copied())
                .collect(),
        }
    }

    fn collect_compaction_input_vlog_ids(&self, input_sst_ids: &[usize]) -> Vec<u32> {
        let Some(ref vlog) = self.vlog else {
            return vec![];
        };

        let mut ids = Vec::with_capacity(input_sst_ids.len());
        for &sst_id in input_sst_ids {
            if let Some(refs) = vlog.get_sst_references(sst_id) {
                ids.extend(refs);
            }
        }
        ids.sort_unstable();

        ids.dedup();

        ids
    }

    fn compaction_target_level(task: &CompactionTask) -> Option<usize> {
        match task {
            CompactionTask::Leveled(LeveledCompactionTask { lower_level, .. })
            | CompactionTask::Simple(SimpleLeveledCompactionTask { lower_level, .. }) => {
                Some(*lower_level)
            }
            CompactionTask::ForceFullCompaction { .. } => Some(1),
            CompactionTask::Tiered(_) => None,
        }
    }

    fn sst_has_expired_ttl_entries(sst: &SsTable, now_secs: u64) -> bool {
        let ttl_meta = &sst.ttl_metadata;

        ttl_meta.ttl_entry_count > 0 && ttl_meta.min_ttl_expire_ts <= now_secs
    }

    fn bottom_level_has_overlapping_user_ranges(
        snapshot: &LsmStorageState,
        sst_ids: &[usize],
    ) -> bool {
        let mut ranges = sst_ids
            .iter()
            .filter_map(|id| {
                let sst = snapshot.sstables.get(id)?;
                let first = sst.first_key()?;
                let last = sst.last_key()?;
                let first_user = first.encoded_user_key();
                let last_user = last.encoded_user_key();

                Some((first_user, last_user))
            })
            .collect::<Vec<_>>();

        if ranges.len() < 2 {
            return false;
        }

        ranges.sort_unstable_by(|a, b| a.0.cmp(b.0));

        let mut current_end = ranges[0].1;
        for (start, end) in ranges.into_iter().skip(1) {
            if start <= current_end {
                return true;
            }
            if end > current_end {
                current_end = end;
            }
        }

        false
    }

    fn collect_input_range_only_ids(
        &self,
        task: &CompactionTask,
        target_level: Option<usize>,
        input_sst_ids: &[usize],
    ) -> Vec<usize> {
        let state = self.state.load();

        match task {
            CompactionTask::Simple(_) | CompactionTask::ForceFullCompaction { .. } => {
                let Some(level) = target_level else {
                    return Vec::new();
                };
                let Some((_, ro_ids)) = state.range_only_ssts.iter().find(|(lvl, _)| *lvl == level)
                else {
                    return Vec::new();
                };
                // Simple and ForceFull compactions compact the whole target level,
                // so every range-only SST at that level is part of the input set.
                ro_ids.clone()
            }
            CompactionTask::Tiered(t) => t
                .tiers
                .iter()
                .flat_map(|(tier_id, _)| {
                    state
                        .range_only_ssts
                        .iter()
                        .find(|(lvl, _)| *lvl == *tier_id)
                        .into_iter()
                        .flat_map(|(_, ids)| ids.iter().copied())
                })
                .collect(),
            _ => {
                let Some(level) = target_level else {
                    return Vec::new();
                };
                let Some((_, ro_ids)) = state.range_only_ssts.iter().find(|(lvl, _)| *lvl == level)
                else {
                    return Vec::new();
                };
                ro_ids
                    .iter()
                    .filter(|id| input_sst_ids.contains(id))
                    .copied()
                    .collect()
            }
        }
    }

    fn reserve_ssts(&self, mut sst_ids: Vec<usize>) -> Option<ReservedSsts<'_>> {
        sst_ids.sort_unstable();

        sst_ids.dedup();

        if self.try_reserve_ssts(&sst_ids) {
            Some(ReservedSsts {
                inner: self,
                ids: sst_ids,
            })
        } else {
            None
        }
    }

    fn reserve_task_inputs(&self, task: &CompactionTask) -> Option<ReservedSsts<'_>> {
        let input_sst_ids = Self::collect_compaction_input_sst_ids(task);
        let target_level = Self::compaction_target_level(task);
        let mut reserved_ids = input_sst_ids.clone();

        reserved_ids.extend(self.collect_input_range_only_ids(task, target_level, &input_sst_ids));

        self.reserve_ssts(reserved_ids)
    }

    fn generate_mvcc_gc_task(&self, snapshot: &LsmStorageState) -> Option<CompactionTask> {
        let cutoff = self.mvcc.as_ref().map(|mvcc| mvcc.watermark())?;
        let reserved = self.snapshot_reserved_ssts();
        let now_secs = crate::vlog::wall_clock_secs();
        let bottom_level_num = snapshot
            .levels
            .iter()
            .rev()
            .find(|(_, ids)| !ids.is_empty())
            .map(|(level, _)| *level)
            .into_iter()
            .chain(
                snapshot
                    .range_only_ssts
                    .iter()
                    .rev()
                    .find(|(_, ids)| !ids.is_empty())
                    .map(|(level, _)| *level),
            )
            .max()?;
        let bottom_level_ids = snapshot
            .levels
            .iter()
            .find(|(level, _)| *level == bottom_level_num)
            .map(|(_, ids)| ids.as_slice())
            .unwrap_or(&[]);
        let bottom_range_only_ids = snapshot
            .range_only_ssts
            .iter()
            .find(|(level, _)| *level == bottom_level_num)
            .map(|(_, ids)| ids.as_slice())
            .unwrap_or(&[]);

        self.pick_mvcc_gc_task(
            snapshot,
            cutoff,
            &reserved,
            now_secs,
            bottom_level_num,
            bottom_level_ids,
            bottom_range_only_ids,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn pick_mvcc_gc_task(
        &self,
        snapshot: &LsmStorageState,
        cutoff: u64,
        reserved: &HashSet<usize>,
        now_secs: u64,
        bottom_level_num: usize,
        bottom_level_ids: &[usize],
        bottom_range_only_ids: &[usize],
    ) -> Option<CompactionTask> {
        match &self.options.compaction_options {
            crate::compact::CompactionOptions::Leveled(_) => Self::pick_leveled_mvcc_gc_task(
                snapshot,
                cutoff,
                reserved,
                now_secs,
                bottom_level_num,
                bottom_level_ids,
                bottom_range_only_ids,
            ),
            crate::compact::CompactionOptions::Simple(_) => Self::pick_simple_mvcc_gc_task(
                snapshot,
                cutoff,
                reserved,
                now_secs,
                bottom_level_num,
                bottom_level_ids,
                bottom_range_only_ids,
            ),
            crate::compact::CompactionOptions::Tiered(_) => Self::pick_tiered_mvcc_gc_task(
                snapshot,
                cutoff,
                reserved,
                now_secs,
                bottom_level_num,
                bottom_level_ids,
                bottom_range_only_ids,
            ),
            crate::compact::CompactionOptions::NoCompaction => None,
        }
    }

    fn pick_leveled_mvcc_gc_task(
        snapshot: &LsmStorageState,
        cutoff: u64,
        reserved: &HashSet<usize>,
        now_secs: u64,
        bottom_level_num: usize,
        bottom_level_ids: &[usize],
        bottom_range_only_ids: &[usize],
    ) -> Option<CompactionTask> {
        let best = bottom_level_ids
            .iter()
            .map(|id| (*id, false))
            .chain(bottom_range_only_ids.iter().map(|id| (*id, true)))
            .filter(|(id, _)| !reserved.contains(id))
            .filter_map(|(id, is_range_only)| {
                let sst = snapshot.sstables.get(&id)?;
                let fully_old = sst.max_ts() <= cutoff;
                let ttl_candidate = Self::sst_has_expired_ttl_entries(sst, now_secs);
                if !fully_old && !ttl_candidate {
                    return None;
                }
                let stats = Arc::clone(sst).mvcc_gc_stats().ok()?;
                if fully_old
                    && !ttl_candidate
                    && stats.point_tombstone_count == 0
                    && stats.range_tombstone_fragment_count == 0
                    && stats.redundant_version_count == 0
                {
                    return None;
                }

                Some((
                    id,
                    is_range_only,
                    (
                        fully_old,
                        ttl_candidate,
                        stats.redundant_version_count,
                        stats.point_tombstone_count,
                        stats.range_tombstone_fragment_count,
                        stats.ttl_entry_count,
                        sst.table_size(),
                    ),
                ))
            })
            .max_by(|a, b| a.2.cmp(&b.2))?;

        Some(CompactionTask::Leveled(if best.1 {
            LeveledCompactionTask {
                upper_level: Some(bottom_level_num),
                upper_level_sst_ids: Vec::new(),
                lower_level: bottom_level_num,
                lower_level_sst_ids: vec![best.0],
                is_lower_level_bottom_level: true,
            }
        } else {
            LeveledCompactionTask {
                upper_level: Some(bottom_level_num),
                upper_level_sst_ids: vec![best.0],
                lower_level: bottom_level_num,
                lower_level_sst_ids: Vec::new(),
                is_lower_level_bottom_level: true,
            }
        }))
    }

    fn pick_simple_mvcc_gc_task(
        snapshot: &LsmStorageState,
        cutoff: u64,
        reserved: &HashSet<usize>,
        now_secs: u64,
        bottom_level_num: usize,
        bottom_level_ids: &[usize],
        bottom_range_only_ids: &[usize],
    ) -> Option<CompactionTask> {
        if bottom_level_ids
            .iter()
            .chain(bottom_range_only_ids.iter())
            .any(|id| reserved.contains(id))
        {
            return None;
        }
        let has_expired_ttl = bottom_level_ids
            .iter()
            .chain(bottom_range_only_ids.iter())
            .any(|id| {
                snapshot
                    .sstables
                    .get(id)
                    .is_some_and(|sst| Self::sst_has_expired_ttl_entries(sst, now_secs))
            });
        let has_old_versions = bottom_level_ids
            .iter()
            .chain(bottom_range_only_ids.iter())
            .any(|id| {
                snapshot
                    .sstables
                    .get(id)
                    .is_some_and(|sst| sst.max_ts() <= cutoff)
            });
        let has_overlap =
            Self::bottom_level_has_overlapping_user_ranges(snapshot, bottom_level_ids);
        if !has_expired_ttl && !(has_old_versions && (has_overlap || bottom_level_ids.is_empty())) {
            return None;
        }

        Some(CompactionTask::Simple(SimpleLeveledCompactionTask {
            upper_level: Some(bottom_level_num),
            upper_level_sst_ids: bottom_level_ids.to_vec(),
            lower_level: bottom_level_num,
            lower_level_sst_ids: Vec::new(),
            is_lower_level_bottom_level: true,
        }))
    }

    fn pick_tiered_mvcc_gc_task(
        snapshot: &LsmStorageState,
        cutoff: u64,
        reserved: &HashSet<usize>,
        now_secs: u64,
        bottom_level_num: usize,
        bottom_level_ids: &[usize],
        bottom_range_only_ids: &[usize],
    ) -> Option<CompactionTask> {
        if bottom_level_ids
            .iter()
            .chain(bottom_range_only_ids.iter())
            .any(|id| reserved.contains(id))
        {
            return None;
        }
        let has_expired_ttl = bottom_level_ids
            .iter()
            .chain(bottom_range_only_ids.iter())
            .any(|id| {
                snapshot
                    .sstables
                    .get(id)
                    .is_some_and(|sst| Self::sst_has_expired_ttl_entries(sst, now_secs))
            });
        let has_old_versions = bottom_level_ids
            .iter()
            .chain(bottom_range_only_ids.iter())
            .any(|id| {
                snapshot
                    .sstables
                    .get(id)
                    .is_some_and(|sst| sst.max_ts() <= cutoff)
            });
        let has_overlap =
            Self::bottom_level_has_overlapping_user_ranges(snapshot, bottom_level_ids);
        if !has_expired_ttl && !(has_old_versions && (has_overlap || bottom_level_ids.is_empty())) {
            return None;
        }

        Some(CompactionTask::Tiered(TieredCompactionTask {
            tiers: vec![(bottom_level_num, bottom_level_ids.to_vec())],
            bottom_tier_included: true,
        }))
    }

    fn remove_sst_files<I>(&self, sst_ids: I) -> Result<()>
    where
        I: IntoIterator<Item = usize>,
    {
        for id in sst_ids {
            if self
                .checkpoint_file_pins
                .lock()
                .mark_sst_delete_if_pinned(id)
            {
                continue;
            }
            let path = self.path_of_sst(id);
            // Ignore NotFound errors — the background flush thread may have
            // already removed the file during a concurrent operation.
            match std::fs::remove_file(&path) {
                std::result::Result::Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }

        Ok(())
    }

    fn remove_orphan_compaction_outputs(
        &self,
        new_ssts: &[Arc<SsTable>],
        new_range_only_ssts: &[Arc<SsTable>],
    ) {
        let mut removed_ids = HashSet::with_capacity(new_ssts.len() + new_range_only_ssts.len());
        for sst in new_ssts.iter().chain(new_range_only_ssts.iter()) {
            let sst_id = sst.sst_id();
            removed_ids.insert(sst_id);
            let _ = std::fs::remove_file(self.path_of_sst(sst_id));
        }
        if !removed_ids.is_empty() {
            self.block_cache.invalidate_ssts(&removed_ids);
        }
    }

    fn prepare_compaction_outputs_for_publish(
        &self,
        new_ssts: &[Arc<SsTable>],
        new_range_only_ssts: &[Arc<SsTable>],
        compact_vlog_ids: &[u32],
        apply_filters: bool,
    ) -> Result<Option<Vec<crate::manifest::ImmutableFileMetadata>>> {
        if apply_filters
            && self
                .mvcc
                .as_ref()
                .is_some_and(|m| !m.can_publish_filter_deletion())
        {
            self.remove_orphan_compaction_outputs(new_ssts, new_range_only_ssts);
            return Ok(None);
        }

        let all_output_sst_ids: Vec<usize> = new_ssts
            .iter()
            .chain(new_range_only_ssts.iter())
            .map(|sst| sst.sst_id())
            .collect();

        let prepared = (|| -> Result<Vec<crate::manifest::ImmutableFileMetadata>> {
            self.sync_dir()?;
            self.hash_immutable_file_metadata(&all_output_sst_ids, compact_vlog_ids)
        })();

        let output_metadata = match prepared {
            Ok(metadata) => metadata,
            Err(error) => {
                self.remove_orphan_compaction_outputs(new_ssts, new_range_only_ssts);
                return Err(error);
            }
        };

        #[cfg(test)]
        if let Some(hook) = self.compaction_pre_publish_hash_hook.lock().clone() {
            hook();
        }

        Ok(Some(output_metadata))
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_force_full_compaction_result(
        &self,
        ssts_to_compact: (&[usize], &[usize]),
        input_range_only_ids: &[usize],
        task: CompactionTask,
        new_ssts: &[Arc<SsTable>],
        new_range_only_ssts: &[Arc<SsTable>],
        compact_vlog_ids: &[u32],
        apply_filters: bool,
    ) -> Result<Option<Vec<usize>>> {
        // Sync the data directory and hash immutable outputs before acquiring
        // `state_lock`, matching the flush Phase 2/3 publication pattern.
        let Some(new_metadata) = self.prepare_compaction_outputs_for_publish(
            new_ssts,
            new_range_only_ssts,
            compact_vlog_ids,
            apply_filters,
        )?
        else {
            return Ok(None);
        };

        #[cfg(feature = "bench")]
        let (_state_trace, _state_lock) = self.rotation_flush_stall.lock_tracked(
            &self.state_lock,
            crate::rotation_flush_stall::TrackedLockId::State,
            crate::rotation_flush_stall::LockHolderId::ForceFullCompactionPublish,
            None,
        );
        #[cfg(not(feature = "bench"))]
        let _state_lock = self.state_lock.lock();

        // Re-check filter safety under state_lock. Between the initial
        // check in compact_from_iter and this publication point, a new
        // ReadGuard may have been created. Filters are optional cleanup,
        // so if new readers appeared, skip publishing the filtered result.
        if apply_filters
            && self
                .mvcc
                .as_ref()
                .is_some_and(|m| !m.can_publish_filter_deletion())
        {
            // Clean up orphan SST files that were built but will not be
            // published to the LSM state.
            self.remove_orphan_compaction_outputs(new_ssts, new_range_only_ssts);
            return Ok(None);
        }

        let mut snapshot = self.state.load().as_ref().clone();

        ssts_to_compact
            .0
            .iter()
            .chain(ssts_to_compact.1)
            .for_each(|id| {
                snapshot.sstables.remove(id);
            });
        // Remove only the level-1 range-only SSTs that were actually captured as inputs.
        let ro_rm: HashSet<usize> = input_range_only_ids.iter().copied().collect();
        if let Some((_, ro_ids)) = snapshot
            .range_only_ssts
            .iter_mut()
            .find(|(lvl, _)| *lvl == 1)
        {
            ro_ids.retain(|id| !ro_rm.contains(id));
        }
        snapshot.range_only_ssts.retain(|(_, ids)| !ids.is_empty());
        for id in input_range_only_ids {
            snapshot.sstables.remove(id);
        }
        let old_range_only_ids = input_range_only_ids.to_vec();

        // Remove only the L1 SSTs that were actually compacted, then insert and sort outputs.
        let l1_rm: HashSet<usize> = ssts_to_compact.1.iter().copied().collect();
        let new_sst_ids: Vec<_> = new_ssts.iter().map(|t| t.sst_id()).collect();
        for sst in new_ssts.iter().chain(new_range_only_ssts.iter()) {
            snapshot.sstables.insert(sst.sst_id(), sst.clone());
        }
        snapshot.levels[0].1.retain(|id| !l1_rm.contains(id));
        snapshot.levels[0].1.extend(new_sst_ids.iter().copied());
        snapshot.levels[0].1.sort_by(|a, b| {
            let a_key = snapshot.sstables.get(a).and_then(|sst| sst.first_key());
            let b_key = snapshot.sstables.get(b).and_then(|sst| sst.first_key());

            match (a_key, b_key) {
                (Some(ak), Some(bk)) => ak.cmp(bk),
                _ => a.cmp(b),
            }
        });
        // Add range-only SSTs to level 1 (create entry if missing).
        let new_ro_ids: Vec<usize> = new_range_only_ssts.iter().map(|t| t.sst_id()).collect();
        if !new_ro_ids.is_empty() {
            if let Some((_, ro_ids)) = snapshot
                .range_only_ssts
                .iter_mut()
                .find(|(lvl, _)| *lvl == 1)
            {
                ro_ids.extend(new_ro_ids.iter().copied());
            } else {
                snapshot.range_only_ssts.push((1, new_ro_ids.clone()));
            }
        }
        let removed_ids = ssts_to_compact
            .0
            .iter()
            .chain(ssts_to_compact.1.iter())
            .chain(old_range_only_ids.iter())
            .copied()
            .collect::<HashSet<_>>();
        snapshot.immutable_file_metadata.retain(|metadata| {
            !(metadata.kind == crate::manifest::ImmutableFileKind::Sst
                && removed_ids.contains(&(metadata.file_id as usize)))
        });
        if let Some(vlog) = &self.vlog {
            let live_vlog_ids = snapshot
                .sstables
                .keys()
                .filter(|id| !removed_ids.contains(id))
                .filter_map(|id| vlog.get_sst_references(*id))
                .flatten()
                .collect::<HashSet<_>>();
            let live_vlog_ids = live_vlog_ids
                .into_iter()
                .chain(compact_vlog_ids.iter().copied())
                .collect::<HashSet<_>>();
            snapshot.immutable_file_metadata.retain(|metadata| {
                metadata.kind != crate::manifest::ImmutableFileKind::Vlog
                    || (metadata.file_id <= u32::MAX as u64
                        && live_vlog_ids.contains(&(metadata.file_id as u32)))
            });
        }
        snapshot.merge_immutable_file_metadata(new_metadata.clone())?;
        let l0_rm = ssts_to_compact.0.iter().collect::<HashSet<_>>();
        // might have new l0 insert into snapshot.l0_sstables during compact
        snapshot.l0_sstables.retain(|id| !l0_rm.contains(id));
        snapshot.refresh_sst_stats();

        #[cfg(feature = "chaos-testing")]
        {
            crate::chaos::failpoint::fail_point!("compaction.after_output_sync_before_manifest");
        }

        let manifest_record = ManifestRecord::CompactionV4(
            task,
            new_sst_ids,
            compact_vlog_ids.to_vec(),
            new_range_only_ssts.iter().map(|t| t.sst_id()).collect(),
            new_metadata,
        );
        self.manifest
            .as_ref()
            .expect("manifest initialized")
            .add_record(&_state_lock, manifest_record)?;
        self.state.store(Arc::new(snapshot));
        if let Some(ref vlog) = self.vlog {
            for sst in new_ssts {
                vlog.register_sst_references(sst.sst_id(), compact_vlog_ids);
            }
            let mut retired_vlog_ids = HashSet::new();
            for id in ssts_to_compact
                .0
                .iter()
                .chain(ssts_to_compact.1.iter())
                .chain(old_range_only_ids.iter())
            {
                retired_vlog_ids.extend(vlog.get_sst_references(*id).unwrap_or_default());
            }
            if !retired_vlog_ids.is_empty() {
                let records = retired_vlog_ids
                    .into_iter()
                    .map(ManifestRecord::VlogRetire)
                    .collect::<Vec<_>>();
                if let Err(error) = self
                    .manifest
                    .as_ref()
                    .expect("manifest initialized")
                    .add_records(&_state_lock, &records)
                {
                    log::error!("failed to persist vLog retirement records: {error}");
                    for id in ssts_to_compact
                        .0
                        .iter()
                        .chain(ssts_to_compact.1.iter())
                        .chain(old_range_only_ids.iter())
                    {
                        for file_id in vlog.unregister_sst_references(*id) {
                            vlog.schedule_retirement_retry(file_id);
                        }
                    }
                    return Ok(Some(old_range_only_ids));
                }
            }
            for id in ssts_to_compact
                .0
                .iter()
                .chain(ssts_to_compact.1.iter())
                .chain(old_range_only_ids.iter())
            {
                vlog.retire_sst_references(*id);
            }
            let _ = vlog.reclaim_pending_deletions(|| self.memtable_vlog_file_ids());
        }
        self.maybe_snapshot_manifest(&_state_lock)?;

        Ok(Some(old_range_only_ids))
    }

    /// Scan all SSTs for fully-expired TTL data and drop them wholesale.
    ///
    /// An SST qualifies when:
    /// - It has a v8/v9 footer with TTL metadata (`has_non_ttl_entries == false`)
    /// - All TTL entries have expired (`max_ttl_expire_ts < now_secs`)
    /// - No active readers prevent physical deletion
    ///
    /// This avoids reading any data blocks — only the 42-byte footer is checked.
    /// Returns the number of SSTs dropped.
    fn try_ttl_wholesale_drop(&self) -> Result<usize> {
        // MVCC safety gate: don't physically delete while readers exist.
        if self
            .mvcc
            .as_ref()
            .is_some_and(|m| !m.can_publish_filter_deletion())
        {
            return Ok(0);
        }
        let now_secs = crate::vlog::wall_clock_secs();

        // Phase 1: scan SST footers for fully-expired TTL-only candidates
        // without holding the state_lock (cheap metadata scan, no mutation).
        let snapshot = self.state.load_full();
        let mut candidates: Vec<usize> = Vec::new();
        for (&id, sst) in snapshot.sstables.iter() {
            let meta = &sst.ttl_metadata;
            if meta.has_non_ttl_entries {
                continue;
            }
            if meta.max_ttl_expire_ts > 0 && meta.max_ttl_expire_ts <= now_secs {
                candidates.push(id);
            }
        }
        if candidates.is_empty() {
            return Ok(0);
        }

        // Phase 2: under state_lock, re-compute bottom level and filter
        // candidates to avoid TOCTOU race with concurrent compactions.
        #[cfg(feature = "bench")]
        let (_state_trace, _state_lock) = self.rotation_flush_stall.lock_tracked(
            &self.state_lock,
            crate::rotation_flush_stall::TrackedLockId::State,
            crate::rotation_flush_stall::LockHolderId::TtlWholesaleDrop,
            None,
        );
        #[cfg(not(feature = "bench"))]
        let _state_lock = self.state_lock.lock();
        // Re-check MVCC safety under lock, and keep the reader-registration
        // barrier held until the new state is published and old files are
        // deleted. This prevents a new reader from slipping in between the
        // safety check and the wholesale-drop state transition.
        let _reader_barrier = match self.mvcc.as_ref() {
            Some(mvcc) => match mvcc.begin_filter_deletion_barrier() {
                Some(guard) => Some(guard),
                None => return Ok(0),
            },
            None => None,
        };
        let snapshot = self.state.load().as_ref().clone();
        // Only bottommost-level SSTs are safe to drop wholesale.
        // Filter empty levels so the effective bottom is the highest
        // non-empty level (a configured max level may have no SSTs).
        let bottom_level = snapshot
            .levels
            .iter()
            .filter(|(_, ids)| !ids.is_empty())
            .map(|(lvl, _)| *lvl)
            .max()
            .unwrap_or(0);
        let bottom_ids: std::collections::HashSet<usize> = snapshot
            .levels
            .iter()
            .filter(|(lvl, _)| *lvl == bottom_level)
            .flat_map(|(_, ids)| ids.iter().copied())
            .collect();
        let expired_ids: Vec<usize> = candidates
            .into_iter()
            .filter(|id| bottom_ids.contains(id))
            .collect();
        if expired_ids.is_empty() {
            return Ok(0);
        }
        let _reservation = match self.reserve_ssts(expired_ids.clone()) {
            Some(reservation) => reservation,
            None => return Ok(0),
        };
        let count = expired_ids.len();
        let mut snapshot = snapshot;
        for &id in &expired_ids {
            snapshot.sstables.remove(&id);
            snapshot.l0_sstables.retain(|x| *x != id);
            for (_, ids) in snapshot.levels.iter_mut() {
                ids.retain(|x| *x != id);
            }
        }
        snapshot.immutable_file_metadata.retain(|metadata| {
            !(metadata.kind == crate::manifest::ImmutableFileKind::Sst
                && expired_ids.contains(&(metadata.file_id as usize)))
        });
        // Persist the new state via a full snapshot so that after a crash
        // the manifest does not reference deleted SST files.
        // Rebuild vLog references from the remaining SSTs.
        // sstables is a BTreeMap — keys are already sorted.
        let mut vlog_refs = Vec::new();
        if let Some(ref vlog) = self.vlog {
            for &id in snapshot.sstables.keys() {
                if let Some(refs) = vlog.get_sst_references(id)
                    && !refs.is_empty()
                {
                    vlog_refs.push((id, refs));
                }
            }
            let live_vlog_ids = vlog_refs
                .iter()
                .flat_map(|(_, ids)| ids)
                .copied()
                .collect::<HashSet<_>>();
            snapshot.immutable_file_metadata.retain(|metadata| {
                metadata.kind != crate::manifest::ImmutableFileKind::Vlog
                    || (metadata.file_id <= u32::MAX as u64
                        && live_vlog_ids.contains(&(metadata.file_id as u32)))
            });
        }
        // A memtable created without a WAL is not recoverable, so recording it
        // would leave ids that a later WAL-enabled open would look for a WAL
        // for. A WAL-disabled session therefore records no memtable ids at all.
        let mut imm_memtable_ids: Vec<_> = if self.options.enable_wal {
            let mut ids: Vec<_> = snapshot.imm_memtables.iter().map(|m| m.id()).collect();
            ids.push(snapshot.memtable.id());
            ids
        } else {
            Vec::new()
        };
        imm_memtable_ids.sort_unstable();
        imm_memtable_ids.dedup();
        let pitr_memtable_segments = LsmStorageInner::snapshot_pitr_memtable_segments(
            snapshot
                .imm_memtables
                .iter()
                .map(|memtable| memtable.as_ref())
                .chain(self.options.enable_wal.then(|| snapshot.memtable.as_ref())),
        );
        let snapshot_record = ManifestRecord::Snapshot {
            l0_sstables: snapshot.l0_sstables.clone(),
            levels: snapshot.levels.clone(),
            range_only_ssts: snapshot.range_only_ssts.clone(),
            next_sst_id: self.current_sst_id(),
            vlog_references: vlog_refs,
            imm_memtable_ids,
            pitr_memtable_segments,
            active_compaction_filters: self.snapshot_compaction_filters(),
            next_compaction_filter_id: self.snapshot_compaction_filter_next_id(),
            format_version: crate::manifest::MANIFEST_FORMAT_VERSION,
            immutable_file_metadata: snapshot.immutable_file_metadata.clone(),
            pitr_state: Some(self.pitr_state.lock().clone()),
        };
        if let Some(ref manifest) = self.manifest {
            manifest.snapshot(snapshot_record)?;
        }
        snapshot.refresh_sst_stats();
        self.state.store(Arc::new(snapshot));
        // Unregister vLog references only after the new state is durably
        // persisted, so a manifest failure doesn not leave dangling refs.
        if let Some(ref vlog) = self.vlog {
            let mut retired = HashSet::new();
            for &id in &expired_ids {
                retired.extend(vlog.retire_sst_references(id));
            }
            if let Some(manifest) = &self.manifest
                && !retired.is_empty()
            {
                let records = retired
                    .into_iter()
                    .map(ManifestRecord::VlogRetire)
                    .collect::<Vec<_>>();
                manifest.add_records(&_state_lock, &records)?;
                let _ = vlog.reclaim_pending_deletions(|| self.memtable_vlog_file_ids());
            }
        }
        // Delete SST files from disk.
        let removed: std::collections::HashSet<usize> = expired_ids.iter().copied().collect();
        self.remove_sst_files(expired_ids)?;
        // Invalidate cached blocks from deleted SSTs.
        self.block_cache.invalidate_ssts(&removed);

        Ok(count)
    }

    fn publish_compaction_task(&self, task: &CompactionTask) -> Result<()> {
        let t = task;
        let (new_ssts, new_range_only_ssts, compact_vlog_ids, apply_filters) = self.compact(t)?;
        let new_sst_ids = new_ssts.iter().map(|x| x.sst_id()).collect::<Vec<_>>();
        let new_range_only_sst_ids: Vec<usize> =
            new_range_only_ssts.iter().map(|x| x.sst_id()).collect();
        let controller_output_ids = if matches!(t, CompactionTask::Tiered(_)) {
            new_sst_ids
                .iter()
                .copied()
                .chain(new_range_only_sst_ids.iter().copied())
                .collect::<Vec<_>>()
        } else {
            new_sst_ids.clone()
        };

        // Collect input SST IDs for post-compaction GC
        let input_sst_ids = Self::collect_compaction_input_sst_ids(t);
        let input_vlog_ids = self.collect_compaction_input_vlog_ids(&input_sst_ids);
        let target_level = Self::compaction_target_level(t);

        // Determine range-only SST IDs that were in the input (to remove them)
        let input_range_only_ids =
            self.collect_input_range_only_ids(t, target_level, &input_sst_ids);

        // Sync the data directory and hash immutable outputs before acquiring
        // `state_lock`, matching the flush Phase 2/3 publication pattern.
        let Some(output_metadata) = self.prepare_compaction_outputs_for_publish(
            &new_ssts,
            &new_range_only_ssts,
            &compact_vlog_ids,
            apply_filters,
        )?
        else {
            return Ok(());
        };

        let rm_sst_ids = {
            #[cfg(feature = "bench")]
            let (_state_trace, _state_lock) = self.rotation_flush_stall.lock_tracked(
                &self.state_lock,
                crate::rotation_flush_stall::TrackedLockId::State,
                crate::rotation_flush_stall::LockHolderId::CompactionPublish,
                None,
            );
            #[cfg(not(feature = "bench"))]
            let _state_lock = self.state_lock.lock();

            // Re-check filter safety under state_lock — same rationale as
            // force_full_compaction. If new readers appeared since the initial
            // check, skip publishing the filtered compaction result.
            if apply_filters
                && self
                    .mvcc
                    .as_ref()
                    .is_some_and(|m| !m.can_publish_filter_deletion())
            {
                self.remove_orphan_compaction_outputs(&new_ssts, &new_range_only_ssts);
                return Ok(());
            }

            let mut snapshot = self.state.load().as_ref().clone();
            // Insert both point and range-only SSTs into the snapshot
            for s in new_ssts.iter().chain(new_range_only_ssts.iter()) {
                snapshot.sstables.insert(s.sst_id(), s.clone());
            }
            let (snapshot_partial, rm_sst_ids) = self
                .compaction_controller
                .apply_compaction_result(&snapshot, t, controller_output_ids.as_slice());

            let mut snapshot = self.state.load().as_ref().clone();
            // specific for leveled compaction
            snapshot.sstables = snapshot_partial.sstables;
            for s in &rm_sst_ids {
                snapshot.sstables.remove(s);
            }
            // Remove consumed range-only SSTs from sstables map
            for id in &input_range_only_ids {
                snapshot.sstables.remove(id);
            }
            snapshot.l0_sstables = snapshot_partial.l0_sstables;
            snapshot.levels = snapshot_partial.levels;

            // Add new range-only SSTs to the target level and remove old ones
            let range_only_target = target_level.or_else(|| {
                if matches!(t, CompactionTask::Tiered(_)) {
                    controller_output_ids.first().copied()
                } else {
                    None
                }
            });
            for (_, ro_ids) in snapshot.range_only_ssts.iter_mut() {
                ro_ids.retain(|id| !input_range_only_ids.contains(id));
            }
            snapshot.range_only_ssts.retain(|(_, ids)| !ids.is_empty());
            if let Some(level) = range_only_target {
                if let Some((_, ro_ids)) = snapshot
                    .range_only_ssts
                    .iter_mut()
                    .find(|(lvl, _)| *lvl == level)
                {
                    // Add new range-only SSTs
                    for &id in &new_range_only_sst_ids {
                        ro_ids.push(id);
                    }
                    ro_ids.sort_unstable();
                    ro_ids.dedup();
                } else {
                    snapshot
                        .range_only_ssts
                        .push((level, new_range_only_sst_ids.clone()));
                }
            }

            let removed_ids = input_sst_ids
                .iter()
                .chain(input_range_only_ids.iter())
                .copied()
                .collect::<HashSet<_>>();
            snapshot.immutable_file_metadata.retain(|metadata| {
                !(metadata.kind == crate::manifest::ImmutableFileKind::Sst
                    && removed_ids.contains(&(metadata.file_id as usize)))
            });
            if let Some(vlog) = &self.vlog {
                let live_vlog_ids = snapshot
                    .sstables
                    .keys()
                    .filter(|id| !removed_ids.contains(id))
                    .filter_map(|id| vlog.get_sst_references(*id))
                    .flatten()
                    .collect::<HashSet<_>>();
                let live_vlog_ids = live_vlog_ids
                    .into_iter()
                    .chain(compact_vlog_ids.iter().copied())
                    .collect::<HashSet<_>>();
                snapshot.immutable_file_metadata.retain(|metadata| {
                    metadata.kind != crate::manifest::ImmutableFileKind::Vlog
                        || (metadata.file_id <= u32::MAX as u64
                            && live_vlog_ids.contains(&(metadata.file_id as u32)))
                });
            }
            snapshot.merge_immutable_file_metadata(output_metadata.clone())?;

            snapshot.refresh_sst_stats();

            #[cfg(feature = "chaos-testing")]
            {
                crate::chaos::failpoint::fail_point!(
                    "compaction.after_output_sync_before_manifest"
                );
            }

            #[cfg(test)]
            if let Some(hook) = self.compaction_entered_hook.lock().clone() {
                hook();
            }

            let manifest_record = ManifestRecord::CompactionV4(
                task.clone(),
                new_sst_ids,
                compact_vlog_ids.clone(),
                new_range_only_sst_ids,
                output_metadata,
            );
            self.manifest
                .as_ref()
                .expect("manifest initialized")
                .add_record(&_state_lock, manifest_record)?;
            self.state.store(Arc::new(snapshot));
            if let Some(ref vlog) = self.vlog {
                for sst in new_ssts.iter() {
                    vlog.register_sst_references(sst.sst_id(), &compact_vlog_ids);
                }
            }
            self.maybe_snapshot_manifest(&_state_lock)?;

            // Unregister the old vLog references only after the new LSM state
            // and manifest update are durably published.
            if let Some(ref vlog) = self.vlog {
                let mut retired_vlog_ids = HashSet::new();
                for id in rm_sst_ids.iter().chain(input_range_only_ids.iter()) {
                    retired_vlog_ids.extend(vlog.get_sst_references(*id).unwrap_or_default());
                }
                let retirement_persisted = if !retired_vlog_ids.is_empty() {
                    let records = retired_vlog_ids
                        .into_iter()
                        .map(ManifestRecord::VlogRetire)
                        .collect::<Vec<_>>();
                    if let Err(error) = self
                        .manifest
                        .as_ref()
                        .expect("manifest initialized")
                        .add_records(&_state_lock, &records)
                    {
                        log::error!("failed to persist vLog retirement records: {error}");
                        false
                    } else {
                        true
                    }
                } else {
                    true
                };
                if retirement_persisted {
                    for id in rm_sst_ids.iter().chain(input_range_only_ids.iter()) {
                        vlog.retire_sst_references(*id);
                    }
                    let _ = vlog.reclaim_pending_deletions(|| self.memtable_vlog_file_ids());
                } else {
                    for id in rm_sst_ids.iter().chain(input_range_only_ids.iter()) {
                        for file_id in vlog.unregister_sst_references(*id) {
                            vlog.schedule_retirement_retry(file_id);
                        }
                    }
                }
            }

            rm_sst_ids
        };

        let removed_ids: HashSet<usize> = rm_sst_ids
            .iter()
            .copied()
            .chain(input_range_only_ids.iter().copied())
            .collect();
        self.remove_sst_files(removed_ids.iter().copied())?;
        // Invalidate cached blocks from deleted SSTs via the reverse index.
        self.block_cache.invalidate_ssts(&removed_ids);

        // Run GC on vLog files that may have stale entries
        if !input_vlog_ids.is_empty() {
            self.post_compaction_gc(&input_vlog_ids);
        }

        Ok(())
    }

    /// Check whether any mixed SSTs have a high enough proportion of
    /// expired TTL entries to justify compaction.
    pub(crate) fn trigger_compaction(&self) -> Result<CompactionTriggerOutcome> {
        // Defer immediately when another compaction (e.g., `force_full_compaction`)
        // holds `compaction_lock` so background shutdown never blocks on it.
        let Some(_compaction_guard) = self.compaction_lock.try_lock() else {
            return Ok(CompactionTriggerOutcome::Deferred);
        };

        // TTL background scan: drop fully-expired TTL-only SSTs at the
        // bottommost level. Mixed SSTs with expired entries are prioritized
        // by the compaction controller's generate_compaction_task.
        self.try_ttl_wholesale_drop()?;

        let snapshot = self.state.load_full();

        let mut deferred = false;
        if let Some(task) = self
            .compaction_controller
            .generate_compaction_task(snapshot.as_ref())
        {
            if let Some(_reservation) = self.reserve_task_inputs(&task) {
                self.publish_compaction_task(&task)?;
                return Ok(CompactionTriggerOutcome::Submitted);
            }
            deferred = true;
        }

        if let Some(task) = self.generate_mvcc_gc_task(snapshot.as_ref()) {
            if let Some(_reservation) = self.reserve_task_inputs(&task) {
                self.publish_compaction_task(&task)?;
                return Ok(CompactionTriggerOutcome::Submitted);
            }
            deferred = true;
        }

        Ok(if deferred {
            CompactionTriggerOutcome::Deferred
        } else {
            CompactionTriggerOutcome::Idle
        })
    }

    pub(crate) fn trigger_flush_checked(&self) -> Result<bool> {
        let state = self.state.load_full();
        if state.imm_memtables.len() + 1 > self.options.num_memtable_limit
            || self.should_proactively_flush_for_pitr_source_spool(&state)
        {
            return self.force_flush_next_imm_memtable_checked();
        }

        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use tempfile::tempdir;

    use crate::{
        key::KeySlice,
        lsm_storage::{LsmStorageInner, LsmStorageOptions},
        table::SsTableBuilder,
        vlog::{KvKind, encode_ttl_value},
    };

    fn build_test_sst(
        storage: &LsmStorageInner,
        sst_id: usize,
        key: &[u8],
        ts: u64,
    ) -> Arc<SsTable> {
        let mut builder = SsTableBuilder::new(storage.options.block_size);
        let encoded = KeySlice::for_testing_from_slice_with_ts(key, ts);

        builder.add(encoded.as_key_slice(), b"v").unwrap();

        Arc::new(
            builder
                .build(sst_id, None, storage.path_of_sst(sst_id))
                .unwrap(),
        )
    }

    fn build_test_ttl_sst(
        storage: &LsmStorageInner,
        sst_id: usize,
        key: &[u8],
        ts: u64,
        expire_at_secs: u64,
    ) -> Arc<SsTable> {
        let mut builder = SsTableBuilder::new(storage.options.block_size);
        let encoded = KeySlice::for_testing_from_slice_with_ts(key, ts);
        let value = encode_ttl_value(KvKind::TtlInline, expire_at_secs, b"v");
        builder
            .add_with_ttl(encoded.as_key_slice(), &value)
            .unwrap();

        Arc::new(
            builder
                .build(sst_id, None, storage.path_of_sst(sst_id))
                .unwrap(),
        )
    }

    fn build_test_multi_version_sst(
        storage: &LsmStorageInner,
        sst_id: usize,
        key: &[u8],
        tses: &[u64],
    ) -> Arc<SsTable> {
        let mut builder = SsTableBuilder::new(storage.options.block_size);
        for &ts in tses {
            let encoded = KeySlice::for_testing_from_slice_with_ts(key, ts);
            builder.add(encoded.as_key_slice(), b"v").unwrap();
        }

        Arc::new(
            builder
                .build(sst_id, None, storage.path_of_sst(sst_id))
                .unwrap(),
        )
    }

    fn build_test_multi_ttl_sst(
        storage: &LsmStorageInner,
        sst_id: usize,
        key: &[u8],
        tses_and_expire_secs: &[(u64, u64)],
    ) -> Arc<SsTable> {
        let mut builder = SsTableBuilder::new(storage.options.block_size);
        for &(ts, expire_at_secs) in tses_and_expire_secs {
            let encoded = KeySlice::for_testing_from_slice_with_ts(key, ts);
            let value = encode_ttl_value(KvKind::TtlInline, expire_at_secs, b"v");
            builder
                .add_with_ttl(encoded.as_key_slice(), &value)
                .unwrap();
        }

        Arc::new(
            builder
                .build(sst_id, None, storage.path_of_sst(sst_id))
                .unwrap(),
        )
    }

    #[test]
    fn test_compact_to_bottom_level() {
        let force = CompactionTask::ForceFullCompaction {
            l0_sstables: vec![],
            l1_sstables: vec![],
        };
        assert!(force.compact_to_bottom_level());

        let leveled = CompactionTask::Leveled(LeveledCompactionTask {
            upper_level: Some(1),
            upper_level_sst_ids: vec![],
            lower_level: 2,
            lower_level_sst_ids: vec![],
            is_lower_level_bottom_level: true,
        });
        assert!(leveled.compact_to_bottom_level());

        let leveled_no = CompactionTask::Leveled(LeveledCompactionTask {
            upper_level: Some(1),
            upper_level_sst_ids: vec![],
            lower_level: 2,
            lower_level_sst_ids: vec![],
            is_lower_level_bottom_level: false,
        });
        assert!(!leveled_no.compact_to_bottom_level());

        let simple = CompactionTask::Simple(SimpleLeveledCompactionTask {
            upper_level: None,
            upper_level_sst_ids: vec![],
            lower_level: 1,
            lower_level_sst_ids: vec![],
            is_lower_level_bottom_level: true,
        });
        assert!(simple.compact_to_bottom_level());

        let tiered = CompactionTask::Tiered(TieredCompactionTask {
            tiers: vec![],
            bottom_tier_included: true,
        });
        assert!(tiered.compact_to_bottom_level());

        let tiered_no = CompactionTask::Tiered(TieredCompactionTask {
            tiers: vec![],
            bottom_tier_included: false,
        });
        assert!(!tiered_no.compact_to_bottom_level());
    }

    #[test]
    fn test_is_upper_level_compaction() {
        let force = CompactionTask::ForceFullCompaction {
            l0_sstables: vec![],
            l1_sstables: vec![],
        };
        assert!(!force.is_upper_level_compaction());

        // Leveled: lower_level=1 → upper
        let lev1 = CompactionTask::Leveled(LeveledCompactionTask {
            upper_level: None,
            upper_level_sst_ids: vec![],
            lower_level: 1,
            lower_level_sst_ids: vec![],
            is_lower_level_bottom_level: false,
        });
        assert!(lev1.is_upper_level_compaction());

        // Leveled: lower_level=2 → upper
        let lev2 = CompactionTask::Leveled(LeveledCompactionTask {
            upper_level: Some(1),
            upper_level_sst_ids: vec![],
            lower_level: 2,
            lower_level_sst_ids: vec![],
            is_lower_level_bottom_level: false,
        });
        assert!(lev2.is_upper_level_compaction());

        // Leveled: lower_level=3 → NOT upper
        let lev3 = CompactionTask::Leveled(LeveledCompactionTask {
            upper_level: Some(2),
            upper_level_sst_ids: vec![],
            lower_level: 3,
            lower_level_sst_ids: vec![],
            is_lower_level_bottom_level: true,
        });
        assert!(!lev3.is_upper_level_compaction());

        // Simple: lower_level=2 → upper
        let simp = CompactionTask::Simple(SimpleLeveledCompactionTask {
            upper_level: None,
            upper_level_sst_ids: vec![],
            lower_level: 2,
            lower_level_sst_ids: vec![],
            is_lower_level_bottom_level: false,
        });
        assert!(simp.is_upper_level_compaction());

        // Simple: lower_level=5 → NOT upper
        let simp5 = CompactionTask::Simple(SimpleLeveledCompactionTask {
            upper_level: Some(4),
            upper_level_sst_ids: vec![],
            lower_level: 5,
            lower_level_sst_ids: vec![],
            is_lower_level_bottom_level: true,
        });
        assert!(!simp5.is_upper_level_compaction());

        // Tiered: bottom_tier_included=false → upper (minor compaction)
        let tiered_minor = CompactionTask::Tiered(TieredCompactionTask {
            tiers: vec![],
            bottom_tier_included: false,
        });
        assert!(tiered_minor.is_upper_level_compaction());

        // Tiered: bottom_tier_included=true → NOT upper
        let tiered_major = CompactionTask::Tiered(TieredCompactionTask {
            tiers: vec![],
            bottom_tier_included: true,
        });
        assert!(!tiered_major.is_upper_level_compaction());
    }

    #[test]
    fn test_generate_mvcc_gc_task_uses_effective_bottommost_level() {
        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Leveled(LeveledCompactionOptions {
                level_size_multiplier: 2,
                level0_file_num_compaction_trigger: 8,
                max_levels: 3,
                base_level_size_mb: 128,
            }),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        storage.mvcc.as_ref().unwrap().update_commit_ts(10);

        let sst_id = storage.next_sst_id();
        let mut builder = SsTableBuilder::new(storage.options.block_size);
        builder
            .add(
                KeySlice::for_testing_from_slice_with_ts(b"a", 3).as_key_slice(),
                b"v3",
            )
            .unwrap();
        builder
            .add(
                KeySlice::for_testing_from_slice_with_ts(b"a", 2).as_key_slice(),
                b"v2",
            )
            .unwrap();
        let sst = Arc::new(
            builder
                .build(sst_id, None, storage.path_of_sst(sst_id))
                .unwrap(),
        );
        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.levels[0].1.push(sst_id);
        snapshot.sstables.insert(sst_id, sst);
        storage.state.store(Arc::new(snapshot));

        let task = storage
            .generate_mvcc_gc_task(storage.state.load().as_ref())
            .expect("expected GC task");

        match task {
            CompactionTask::Leveled(task) => {
                assert_eq!(task.upper_level, Some(1));
                assert_eq!(task.lower_level, 1);
                assert_eq!(task.upper_level_sst_ids, vec![sst_id]);
            }
            other => panic!("expected leveled task, got {other:?}"),
        }
    }

    #[test]
    fn test_generate_mvcc_gc_task_skips_noop_leveled_bottom_sst() {
        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Leveled(LeveledCompactionOptions {
                level_size_multiplier: 2,
                level0_file_num_compaction_trigger: 8,
                max_levels: 3,
                base_level_size_mb: 128,
            }),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        storage.mvcc.as_ref().unwrap().update_commit_ts(10);

        let sst_id = storage.next_sst_id();
        let sst = build_test_sst(&storage, sst_id, b"a", 3);
        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.levels[0].1.push(sst_id);
        snapshot.sstables.insert(sst_id, sst);
        storage.state.store(Arc::new(snapshot));

        assert!(
            storage
                .generate_mvcc_gc_task(storage.state.load().as_ref())
                .is_none(),
            "fully-old leveled SSTs without reclaimable MVCC entries should be skipped"
        );
    }

    #[test]
    fn test_generate_mvcc_gc_task_leveled_prefers_redundant_versions_over_plain_sst() {
        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Leveled(LeveledCompactionOptions {
                level_size_multiplier: 2,
                level0_file_num_compaction_trigger: 8,
                max_levels: 3,
                base_level_size_mb: 128,
            }),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        storage.mvcc.as_ref().unwrap().update_commit_ts(10);

        let sst_with_redundancy = storage.next_sst_id();
        let plain_sst = storage.next_sst_id();
        let redundant_obj =
            build_test_multi_version_sst(&storage, sst_with_redundancy, b"a", &[4, 3]);
        let plain_obj = build_test_sst(&storage, plain_sst, b"b", 4);

        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.levels[0]
            .1
            .extend([sst_with_redundancy, plain_sst]);
        snapshot.sstables.insert(sst_with_redundancy, redundant_obj);
        snapshot.sstables.insert(plain_sst, plain_obj);
        storage.state.store(Arc::new(snapshot));

        let task = storage
            .generate_mvcc_gc_task(storage.state.load().as_ref())
            .expect("expected GC task");

        match task {
            CompactionTask::Leveled(task) => {
                assert_eq!(task.upper_level, Some(1));
                assert_eq!(task.lower_level, 1);
                assert_eq!(task.upper_level_sst_ids, vec![sst_with_redundancy]);
            }
            other => panic!("expected leveled task, got {other:?}"),
        }
    }

    #[test]
    fn test_generate_mvcc_gc_task_leveled_prefers_larger_sst_on_equal_score() {
        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Leveled(LeveledCompactionOptions {
                level_size_multiplier: 2,
                level0_file_num_compaction_trigger: 8,
                max_levels: 3,
                base_level_size_mb: 128,
            }),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        storage.mvcc.as_ref().unwrap().update_commit_ts(10);

        let small_sst = storage.next_sst_id();
        let large_sst = storage.next_sst_id();
        let small_obj = build_test_multi_version_sst(&storage, small_sst, b"a", &[4, 3]);
        let large_obj = build_test_multi_version_sst(
            &storage,
            large_sst,
            b"this-key-is-deliberately-long",
            &[4, 3],
        );

        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.levels[0].1.extend([small_sst, large_sst]);
        snapshot.sstables.insert(small_sst, small_obj);
        snapshot.sstables.insert(large_sst, large_obj);
        storage.state.store(Arc::new(snapshot));

        let task = storage
            .generate_mvcc_gc_task(storage.state.load().as_ref())
            .expect("expected GC task");

        match task {
            CompactionTask::Leveled(task) => {
                assert_eq!(task.upper_level, Some(1));
                assert_eq!(task.lower_level, 1);
                assert_eq!(task.upper_level_sst_ids, vec![large_sst]);
            }
            other => panic!("expected leveled task, got {other:?}"),
        }
    }

    #[test]
    fn test_generate_mvcc_gc_task_leveled_prefers_expired_ttl_sst_without_size_pressure() {
        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Leveled(LeveledCompactionOptions {
                level_size_multiplier: 2,
                level0_file_num_compaction_trigger: 8,
                max_levels: 3,
                base_level_size_mb: 128,
            }),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        storage.mvcc.as_ref().unwrap().update_commit_ts(10);
        let expire_at_secs = crate::vlog::wall_clock_secs().saturating_sub(1);

        let ttl_sst = storage.next_sst_id();
        let plain_sst = storage.next_sst_id();
        let ttl_obj = build_test_multi_ttl_sst(
            &storage,
            ttl_sst,
            b"a",
            &[(5, expire_at_secs), (4, expire_at_secs)],
        );
        let plain_obj = build_test_sst(&storage, plain_sst, b"b", 4);

        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.levels[0].1.extend([ttl_sst, plain_sst]);
        snapshot.sstables.insert(ttl_sst, ttl_obj);
        snapshot.sstables.insert(plain_sst, plain_obj);
        storage.state.store(Arc::new(snapshot));

        let task = storage
            .generate_mvcc_gc_task(storage.state.load().as_ref())
            .expect("expected GC task");

        match task {
            CompactionTask::Leveled(task) => {
                assert_eq!(task.upper_level, Some(1));
                assert_eq!(task.lower_level, 1);
                assert_eq!(task.upper_level_sst_ids, vec![ttl_sst]);
            }
            other => panic!("expected leveled task, got {other:?}"),
        }
    }

    #[test]
    fn test_generate_mvcc_gc_task_leveled_accepts_partially_expired_ttl_sst() {
        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Leveled(LeveledCompactionOptions {
                level_size_multiplier: 2,
                level0_file_num_compaction_trigger: 8,
                max_levels: 3,
                base_level_size_mb: 128,
            }),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        storage.mvcc.as_ref().unwrap().update_commit_ts(10);
        let expired_at_secs = crate::vlog::wall_clock_secs().saturating_sub(1);
        let future_at_secs = crate::vlog::wall_clock_secs().saturating_add(60);

        let ttl_sst = storage.next_sst_id();
        let plain_sst = storage.next_sst_id();
        let mut ttl_builder = SsTableBuilder::new(storage.options.block_size);
        ttl_builder
            .add_with_ttl(
                KeySlice::for_testing_from_slice_with_ts(b"a", 5).as_key_slice(),
                &encode_ttl_value(KvKind::TtlInline, expired_at_secs, b"va"),
            )
            .unwrap();
        ttl_builder
            .add_with_ttl(
                KeySlice::for_testing_from_slice_with_ts(b"b", 4).as_key_slice(),
                &encode_ttl_value(KvKind::TtlInline, future_at_secs, b"vb"),
            )
            .unwrap();
        let ttl_obj = Arc::new(
            ttl_builder
                .build(ttl_sst, None, storage.path_of_sst(ttl_sst))
                .unwrap(),
        );
        let plain_obj = build_test_sst(&storage, plain_sst, b"c", 4);

        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.levels[0].1.extend([ttl_sst, plain_sst]);
        snapshot.sstables.insert(ttl_sst, ttl_obj);
        snapshot.sstables.insert(plain_sst, plain_obj);
        storage.state.store(Arc::new(snapshot));

        let task = storage
            .generate_mvcc_gc_task(storage.state.load().as_ref())
            .expect("expected GC task");

        match task {
            CompactionTask::Leveled(task) => {
                assert_eq!(task.upper_level, Some(1));
                assert_eq!(task.lower_level, 1);
                assert_eq!(task.upper_level_sst_ids, vec![ttl_sst]);
            }
            other => panic!("expected leveled task, got {other:?}"),
        }
    }

    #[test]
    fn test_generate_mvcc_gc_task_leveled_accepts_range_only_bottom_level() {
        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Leveled(LeveledCompactionOptions {
                level_size_multiplier: 2,
                level0_file_num_compaction_trigger: 8,
                max_levels: 3,
                base_level_size_mb: 128,
            }),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        storage.mvcc.as_ref().unwrap().update_commit_ts(10);

        let sst_id = storage.next_sst_id();
        let mut builder = SsTableBuilder::new(storage.options.block_size);
        builder.add_range_tombstones(vec![crate::range_tombstone::RangeTombstoneFragment {
            start: bytes::Bytes::from_static(b"a"),
            end: bytes::Bytes::from_static(b"z"),
            covering_ts: vec![3],
        }]);
        let sst = Arc::new(
            builder
                .build(sst_id, None, storage.path_of_sst(sst_id))
                .unwrap(),
        );

        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.range_only_ssts = vec![(1, vec![sst_id])];
        snapshot.sstables.insert(sst_id, sst);
        storage.state.store(Arc::new(snapshot));

        let task = storage
            .generate_mvcc_gc_task(storage.state.load().as_ref())
            .expect("expected GC task");

        match task {
            CompactionTask::Leveled(task) => {
                assert_eq!(task.upper_level, Some(1));
                assert_eq!(task.upper_level_sst_ids, Vec::<usize>::new());
                assert_eq!(task.lower_level, 1);
                assert_eq!(task.lower_level_sst_ids, vec![sst_id]);
            }
            other => panic!("expected leveled task, got {other:?}"),
        }
    }

    #[test]
    fn test_tiered_compaction_tracks_generated_range_only_ssts() {
        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Tiered(TieredCompactionOptions {
                num_tiers: 3,
                max_size_amplification_percent: 200,
                size_ratio: 1,
                min_merge_width: 2,
                max_merge_width: None,
            }),
            manifest_snapshot_threshold_bytes: 1,
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        storage.mvcc.as_ref().unwrap().update_commit_ts(10);

        let point_sst_id = storage.next_sst_id();
        let range_only_sst_id = storage.next_sst_id();
        let point_sst = build_test_sst(&storage, point_sst_id, b"m", 3);
        let mut ro_builder = SsTableBuilder::new(storage.options.block_size);
        ro_builder.add_range_tombstones(vec![crate::range_tombstone::RangeTombstoneFragment {
            start: bytes::Bytes::from_static(b"a"),
            end: bytes::Bytes::from_static(b"z"),
            covering_ts: vec![5],
        }]);
        let range_only_sst = Arc::new(
            ro_builder
                .build(
                    range_only_sst_id,
                    None,
                    storage.path_of_sst(range_only_sst_id),
                )
                .unwrap(),
        );

        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.levels = vec![(7, vec![point_sst_id])];
        snapshot.range_only_ssts = vec![(7, vec![range_only_sst_id])];
        snapshot.sstables.insert(point_sst_id, point_sst);
        snapshot.sstables.insert(range_only_sst_id, range_only_sst);
        storage.state.store(Arc::new(snapshot));
        let state = storage.state.load();
        storage
            .manifest
            .as_ref()
            .expect("manifest initialized")
            .snapshot(crate::manifest::ManifestRecord::Snapshot {
                l0_sstables: state.l0_sstables.clone(),
                levels: state.levels.clone(),
                range_only_ssts: state.range_only_ssts.clone(),
                next_sst_id: storage.current_sst_id(),
                vlog_references: vec![],
                imm_memtable_ids: state.imm_memtables.iter().map(|m| m.id()).collect(),
                pitr_memtable_segments: LsmStorageInner::snapshot_pitr_memtable_segments(
                    state.imm_memtables.iter().map(|memtable| memtable.as_ref()),
                ),
                active_compaction_filters: storage.snapshot_compaction_filters(),
                next_compaction_filter_id: storage.snapshot_compaction_filter_next_id(),
                format_version: crate::manifest::MANIFEST_FORMAT_VERSION,
                immutable_file_metadata: state.immutable_file_metadata.clone(),
                pitr_state: Some(storage.pitr_state.lock().clone()),
            })
            .unwrap();
        drop(state);

        let task = CompactionTask::Tiered(TieredCompactionTask {
            tiers: vec![(7, vec![point_sst_id])],
            bottom_tier_included: true,
        });
        storage.publish_compaction_task(&task).unwrap();

        let state = storage.state.load();
        assert_eq!(state.levels.len(), 1);
        let new_tier_id = state.levels[0].0;
        assert!(
            state.levels[0].1.is_empty(),
            "all point entries should have been dropped under the covering range tombstone"
        );
        let ro_ids = state
            .range_only_ssts
            .iter()
            .find(|(tier_id, _)| *tier_id == new_tier_id)
            .map(|(_, ids)| ids.clone())
            .expect("expected replacement range-only SSTs");
        assert_eq!(ro_ids.len(), 1);
        assert_ne!(ro_ids[0], range_only_sst_id);
        assert!(state.sstables.contains_key(&ro_ids[0]));
        assert!(!state.sstables.contains_key(&point_sst_id));
        assert!(!state.sstables.contains_key(&range_only_sst_id));
    }

    #[test]
    fn test_reopen_recovers_tiered_range_only_compaction_v3() {
        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Tiered(TieredCompactionOptions {
                num_tiers: 3,
                max_size_amplification_percent: 200,
                size_ratio: 1,
                min_merge_width: 2,
                max_merge_width: None,
            }),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options.clone()).unwrap();
        storage.mvcc.as_ref().unwrap().update_commit_ts(10);

        let point_sst_id = storage.next_sst_id();
        let range_only_sst_id = storage.next_sst_id();
        let point_sst = build_test_sst(&storage, point_sst_id, b"m", 3);
        let mut ro_builder = SsTableBuilder::new(storage.options.block_size);
        ro_builder.add_range_tombstones(vec![crate::range_tombstone::RangeTombstoneFragment {
            start: bytes::Bytes::from_static(b"a"),
            end: bytes::Bytes::from_static(b"z"),
            covering_ts: vec![5],
        }]);
        let range_only_sst = Arc::new(
            ro_builder
                .build(
                    range_only_sst_id,
                    None,
                    storage.path_of_sst(range_only_sst_id),
                )
                .unwrap(),
        );

        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.levels = vec![(7, vec![point_sst_id])];
        snapshot.range_only_ssts = vec![(7, vec![range_only_sst_id])];
        snapshot.sstables.insert(point_sst_id, point_sst);
        snapshot.sstables.insert(range_only_sst_id, range_only_sst);
        storage.state.store(Arc::new(snapshot));

        let task = CompactionTask::Tiered(TieredCompactionTask {
            tiers: vec![(7, vec![point_sst_id])],
            bottom_tier_included: true,
        });
        storage.publish_compaction_task(&task).unwrap();
        let expected = storage.state.load().as_ref().clone();
        drop(storage);

        let reopened = LsmStorageInner::open(&dir, options).unwrap();
        let state = reopened.state.load();
        assert_eq!(state.levels, expected.levels);
        assert_eq!(state.range_only_ssts, expected.range_only_ssts);
        assert_eq!(state.sstables.len(), expected.sstables.len());
    }

    #[test]
    fn test_generate_mvcc_gc_task_tiered_accepts_range_only_bottom_tier() {
        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Tiered(TieredCompactionOptions {
                num_tiers: 3,
                max_size_amplification_percent: 200,
                size_ratio: 1,
                min_merge_width: 2,
                max_merge_width: None,
            }),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        storage.mvcc.as_ref().unwrap().update_commit_ts(10);

        let sst_id = storage.next_sst_id();
        let mut builder = SsTableBuilder::new(storage.options.block_size);
        builder.add_range_tombstones(vec![crate::range_tombstone::RangeTombstoneFragment {
            start: bytes::Bytes::from_static(b"a"),
            end: bytes::Bytes::from_static(b"z"),
            covering_ts: vec![3],
        }]);
        let sst = Arc::new(
            builder
                .build(sst_id, None, storage.path_of_sst(sst_id))
                .unwrap(),
        );

        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.levels = vec![(7, vec![])];
        snapshot.range_only_ssts = vec![(7, vec![sst_id])];
        snapshot.sstables.insert(sst_id, sst);
        storage.state.store(Arc::new(snapshot));

        let task = storage
            .generate_mvcc_gc_task(storage.state.load().as_ref())
            .expect("expected GC task");

        match task {
            CompactionTask::Tiered(task) => {
                assert_eq!(task.tiers, vec![(7, vec![])]);
                assert!(task.bottom_tier_included);
            }
            other => panic!("expected tiered task, got {other:?}"),
        }
    }

    #[test]
    fn test_trigger_compaction_prefers_ordinary_over_gc_when_both_exist() {
        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Leveled(LeveledCompactionOptions {
                level_size_multiplier: 2,
                level0_file_num_compaction_trigger: 1,
                max_levels: 3,
                base_level_size_mb: 128,
            }),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        storage.mvcc.as_ref().unwrap().update_commit_ts(10);

        let ordinary_sst = storage.next_sst_id();
        let gc_sst = storage.next_sst_id();
        let ordinary_obj = build_test_sst(&storage, ordinary_sst, b"l0", 5);
        let gc_obj = build_test_multi_version_sst(&storage, gc_sst, b"gc", &[4, 3]);

        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.l0_sstables.push(ordinary_sst);
        snapshot.levels[0].1.push(gc_sst);
        snapshot.sstables.insert(ordinary_sst, ordinary_obj);
        snapshot.sstables.insert(gc_sst, gc_obj);
        storage.state.store(Arc::new(snapshot));

        let snapshot = storage.state.load();
        assert!(
            storage
                .compaction_controller
                .generate_compaction_task(snapshot.as_ref())
                .is_some(),
            "ordinary compaction candidate should exist"
        );
        assert!(
            storage.generate_mvcc_gc_task(snapshot.as_ref()).is_some(),
            "MVCC GC candidate should coexist with ordinary compaction"
        );

        assert!(storage.try_reserve_ssts(&[ordinary_sst]));
        assert_eq!(
            storage.trigger_compaction().unwrap(),
            CompactionTriggerOutcome::Submitted
        );
        assert_eq!(storage.state.load().l0_sstables, vec![ordinary_sst]);

        assert_eq!(
            storage.get(b"gc").unwrap(),
            Some(bytes::Bytes::from_static(b"v"))
        );
        assert_eq!(
            storage.get(b"l0").unwrap(),
            Some(bytes::Bytes::from_static(b"v"))
        );

        storage.release_reserved_ssts(&[ordinary_sst]);
        assert_eq!(
            storage.trigger_compaction().unwrap(),
            CompactionTriggerOutcome::Submitted
        );
        assert!(storage.state.load().l0_sstables.is_empty());
    }

    #[test]
    fn test_generate_mvcc_gc_task_simple_rewrites_entire_bottom_level() {
        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Simple(SimpleLeveledCompactionOptions {
                size_ratio_percent: 200,
                level0_file_num_compaction_trigger: 8,
                max_levels: 3,
            }),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        storage.mvcc.as_ref().unwrap().update_commit_ts(10);

        let sst_a = storage.next_sst_id();
        let sst_b = storage.next_sst_id();
        let sst_a_obj = build_test_sst(&storage, sst_a, b"a", 3);
        let sst_b_obj = build_test_sst(&storage, sst_b, b"a", 4);
        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.levels[0].1.extend([sst_a, sst_b]);
        snapshot.sstables.insert(sst_a, sst_a_obj);
        snapshot.sstables.insert(sst_b, sst_b_obj);
        storage.state.store(Arc::new(snapshot));

        let task = storage
            .generate_mvcc_gc_task(storage.state.load().as_ref())
            .expect("expected GC task");

        match task {
            CompactionTask::Simple(task) => {
                assert_eq!(task.upper_level, Some(1));
                assert_eq!(task.lower_level, 1);
                assert_eq!(task.upper_level_sst_ids, vec![sst_a, sst_b]);
            }
            other => panic!("expected simple task, got {other:?}"),
        }
    }

    #[test]
    fn test_generate_mvcc_gc_task_simple_skips_disjoint_bottom_level() {
        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Simple(SimpleLeveledCompactionOptions {
                size_ratio_percent: 200,
                level0_file_num_compaction_trigger: 8,
                max_levels: 3,
            }),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        storage.mvcc.as_ref().unwrap().update_commit_ts(10);

        let sst_a = storage.next_sst_id();
        let sst_b = storage.next_sst_id();
        let sst_a_obj = build_test_sst(&storage, sst_a, b"a", 3);
        let sst_b_obj = build_test_sst(&storage, sst_b, b"b", 4);
        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.levels[0].1.extend([sst_a, sst_b]);
        snapshot.sstables.insert(sst_a, sst_a_obj);
        snapshot.sstables.insert(sst_b, sst_b_obj);
        storage.state.store(Arc::new(snapshot));

        assert!(
            storage
                .generate_mvcc_gc_task(storage.state.load().as_ref())
                .is_none(),
            "disjoint bottom-level SSTs should not trigger standalone MVCC GC"
        );
    }

    #[test]
    fn test_generate_mvcc_gc_task_tiered_accepts_expired_ttl_sst() {
        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Tiered(TieredCompactionOptions {
                num_tiers: 3,
                max_size_amplification_percent: 200,
                size_ratio: 1,
                min_merge_width: 2,
                max_merge_width: None,
            }),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        storage.mvcc.as_ref().unwrap().update_commit_ts(1);

        let sst_id = storage.next_sst_id();
        let expire_at_secs = crate::vlog::wall_clock_secs().saturating_sub(1);
        let sst = build_test_ttl_sst(&storage, sst_id, b"a", 10, expire_at_secs);
        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.levels = vec![(1, vec![sst_id])];
        snapshot.sstables.insert(sst_id, sst);
        storage.state.store(Arc::new(snapshot));

        let task = storage
            .generate_mvcc_gc_task(storage.state.load().as_ref())
            .expect("expected GC task");

        match task {
            CompactionTask::Tiered(task) => {
                assert_eq!(task.tiers, vec![(1, vec![sst_id])]);
                assert!(task.bottom_tier_included);
            }
            other => panic!("expected tiered task, got {other:?}"),
        }
    }

    #[test]
    fn test_generate_mvcc_gc_task_tiered_skips_disjoint_bottom_level() {
        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Tiered(TieredCompactionOptions {
                num_tiers: 3,
                max_size_amplification_percent: 200,
                size_ratio: 1,
                min_merge_width: 2,
                max_merge_width: None,
            }),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        storage.mvcc.as_ref().unwrap().update_commit_ts(10);

        let sst_a = storage.next_sst_id();
        let sst_b = storage.next_sst_id();
        let sst_a_obj = build_test_sst(&storage, sst_a, b"a", 3);
        let sst_b_obj = build_test_sst(&storage, sst_b, b"b", 4);
        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.levels = vec![(1, vec![sst_a, sst_b])];
        snapshot.sstables.insert(sst_a, sst_a_obj);
        snapshot.sstables.insert(sst_b, sst_b_obj);
        storage.state.store(Arc::new(snapshot));

        assert!(
            storage
                .generate_mvcc_gc_task(storage.state.load().as_ref())
                .is_none(),
            "disjoint bottom-tier SSTs should not trigger standalone MVCC GC"
        );
    }

    #[test]
    fn test_compaction_controller_flush_to_l0() {
        assert!(CompactionController::NoCompaction.flush_to_l0());
    }

    fn flush_memtable_for_test(storage: &LsmStorageInner) {
        let state_lock = storage.state_lock.lock();
        storage.force_freeze_memtable(&state_lock).unwrap();
        drop(state_lock);
        storage.force_flush_next_imm_memtable().unwrap();
    }

    fn list_sst_files(dir: &std::path::Path) -> std::collections::BTreeSet<String> {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|entry| {
                let name = entry.ok()?.file_name().into_string().ok()?;
                name.ends_with(".sst").then_some(name)
            })
            .collect()
    }

    fn leveled_test_options() -> LsmStorageOptions {
        LsmStorageOptions {
            compaction_options: CompactionOptions::Leveled(LeveledCompactionOptions {
                level_size_multiplier: 2,
                level0_file_num_compaction_trigger: 2,
                max_levels: 3,
                base_level_size_mb: 1,
            }),
            ..LsmStorageOptions::default_for_test()
        }
    }

    #[test]
    fn publish_compaction_task_prepares_metadata_outside_state_lock() {
        use std::{sync::mpsc, time::Duration};

        let dir = tempdir().unwrap();
        let storage = Arc::new(LsmStorageInner::open(&dir, leveled_test_options()).unwrap());

        storage.put(b"k1", b"v1").unwrap();
        flush_memtable_for_test(&storage);
        storage.put(b"k2", b"v2").unwrap();
        flush_memtable_for_test(&storage);

        let task = storage
            .compaction_controller
            .generate_compaction_task(storage.state.load().as_ref())
            .expect("expected leveled compaction task");

        let (hashed_tx, hashed_rx) = mpsc::channel();
        let hashed_tx = Arc::new(parking_lot::Mutex::new(Some(hashed_tx)));
        *storage.compaction_pre_publish_hash_hook.lock() = Some(Arc::new(move || {
            if let Some(tx) = hashed_tx.lock().take() {
                let _ = tx.send(());
            }
        }));

        // Hold `state_lock` across the worker's directory sync and metadata
        // hashing phase to prove neither step acquires `state_lock`.
        let state_guard = storage.state_lock.lock();
        let worker_storage = Arc::clone(&storage);
        let worker = std::thread::spawn(move || worker_storage.publish_compaction_task(&task));

        hashed_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("compaction must sync and hash outputs without holding state_lock");
        drop(state_guard);

        worker.join().unwrap().unwrap();
        *storage.compaction_pre_publish_hash_hook.lock() = None;

        let state = storage.state.load();
        let output_sst_ids: Vec<usize> = state
            .levels
            .iter()
            .flat_map(|(_, ids)| ids.iter().copied())
            .collect();
        assert!(!output_sst_ids.is_empty());
        for sst_id in output_sst_ids {
            assert!(
                state.immutable_file_metadata.iter().any(|meta| {
                    meta.kind == crate::manifest::ImmutableFileKind::Sst
                        && meta.file_id == sst_id as u64
                }),
                "missing immutable metadata for compacted SST {sst_id}"
            );
        }
        drop(state);
        drop(storage);

        let reopened = LsmStorageInner::open(&dir, leveled_test_options()).unwrap();
        assert_eq!(
            reopened.get(b"k1").unwrap(),
            Some(Bytes::from_static(b"v1"))
        );
        assert_eq!(
            reopened.get(b"k2").unwrap(),
            Some(Bytes::from_static(b"v2"))
        );
    }

    #[test]
    fn force_full_compaction_prepares_metadata_outside_state_lock() {
        use std::{sync::mpsc, time::Duration};

        let dir = tempdir().unwrap();
        let storage = Arc::new(LsmStorageInner::open(&dir, leveled_test_options()).unwrap());

        storage.put(b"a1", b"va1").unwrap();
        flush_memtable_for_test(&storage);
        storage.put(b"a2", b"va2").unwrap();
        flush_memtable_for_test(&storage);

        let (hashed_tx, hashed_rx) = mpsc::channel();
        let hashed_tx = Arc::new(parking_lot::Mutex::new(Some(hashed_tx)));
        *storage.compaction_pre_publish_hash_hook.lock() = Some(Arc::new(move || {
            if let Some(tx) = hashed_tx.lock().take() {
                let _ = tx.send(());
            }
        }));

        let state_guard = storage.state_lock.lock();
        let worker_storage = Arc::clone(&storage);
        let worker = std::thread::spawn(move || worker_storage.force_full_compaction());

        hashed_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("force_full_compaction must sync and hash outputs without holding state_lock");
        drop(state_guard);

        worker.join().unwrap().unwrap();
        *storage.compaction_pre_publish_hash_hook.lock() = None;

        let state = storage.state.load();
        assert!(!state.levels[0].1.is_empty());
        for &sst_id in &state.levels[0].1 {
            assert!(
                state.immutable_file_metadata.iter().any(|meta| {
                    meta.kind == crate::manifest::ImmutableFileKind::Sst
                        && meta.file_id == sst_id as u64
                }),
                "missing immutable metadata for force-full compacted SST {sst_id}"
            );
        }
        drop(state);
        drop(storage);

        let reopened = LsmStorageInner::open(&dir, leveled_test_options()).unwrap();
        assert_eq!(
            reopened.get(b"a1").unwrap(),
            Some(Bytes::from_static(b"va1"))
        );
        assert_eq!(
            reopened.get(b"a2").unwrap(),
            Some(Bytes::from_static(b"va2"))
        );
    }

    #[test]
    fn publish_compaction_task_aborts_on_post_hash_reader_without_leaking_orphans() {
        use std::{sync::mpsc, time::Duration};

        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Leveled(LeveledCompactionOptions {
                level_size_multiplier: 2,
                level0_file_num_compaction_trigger: 2,
                max_levels: 1,
                base_level_size_mb: 1,
            }),
            enable_cache_backfill: true,
            ..LsmStorageOptions::default_for_test()
        };
        let storage = Arc::new(LsmStorageInner::open(&dir, options).unwrap());

        storage.put(b"old:drop", b"v1").unwrap();
        flush_memtable_for_test(&storage);
        storage
            .add_compaction_filter(crate::lsm_storage::CompactionFilterRequest::prefix(
                Bytes::from_static(b"old:"),
            ))
            .unwrap();
        storage.put(b"live:keep", b"v2").unwrap();
        flush_memtable_for_test(&storage);

        let sst_files_before = list_sst_files(dir.path());
        let l0_before = storage.state.load().l0_sstables.clone();
        let cache_entries_before = storage.block_cache.entry_count();
        let task = storage
            .compaction_controller
            .generate_compaction_task(storage.state.load().as_ref())
            .expect("expected leveled compaction task");
        assert!(
            task.compact_to_bottom_level(),
            "test task must target the bottom level so apply_filters is enabled"
        );

        let (hashed_tx, hashed_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let hashed_tx = Arc::new(parking_lot::Mutex::new(Some(hashed_tx)));
        let resume_rx = Arc::new(parking_lot::Mutex::new(Some(resume_rx)));
        let hook_storage = Arc::clone(&storage);
        *storage.compaction_pre_publish_hash_hook.lock() = Some(Arc::new(move || {
            assert!(
                hook_storage.block_cache.entry_count() > cache_entries_before,
                "compaction output blocks must be backfilled before aborting publication"
            );
            if let Some(tx) = hashed_tx.lock().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = resume_rx.lock().take() {
                rx.recv_timeout(Duration::from_secs(5))
                    .expect("timed out waiting to resume publish after hash");
            }
        }));

        let worker_storage = Arc::clone(&storage);
        let worker = std::thread::spawn(move || worker_storage.publish_compaction_task(&task));

        hashed_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("timed out waiting for pre-publish hash hook");
        // Register an active reader after pre-lock hashing completes so the
        // authoritative in-lock filter-safety check must abort publication.
        let reader = storage.new_txn().unwrap();
        resume_tx.send(()).unwrap();

        worker.join().unwrap().unwrap();
        *storage.compaction_pre_publish_hash_hook.lock() = None;

        assert_eq!(storage.state.load().l0_sstables, l0_before);
        assert_eq!(list_sst_files(dir.path()), sst_files_before);
        assert_eq!(storage.block_cache.entry_count(), cache_entries_before);
        assert_eq!(
            reader.get(b"old:drop").unwrap(),
            Some(Bytes::from_static(b"v1"))
        );
        assert_eq!(
            storage.get(b"old:drop").unwrap(),
            Some(Bytes::from_static(b"v1"))
        );
    }

    #[test]
    fn force_full_compaction_defers_concurrent_trigger_compaction_and_preserves_new_l0_keys() {
        use crate::lsm_storage::WriteBatchRecord;
        use std::{sync::mpsc, time::Duration};

        let dir = tempdir().unwrap();
        let storage = Arc::new(LsmStorageInner::open(&dir, leveled_test_options()).unwrap());

        storage.put(b"k1", b"v1").unwrap();
        flush_memtable_for_test(&storage);
        storage.put(b"k2", b"v2").unwrap();
        flush_memtable_for_test(&storage);

        let (hashed_tx, hashed_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let hashed_tx = Arc::new(parking_lot::Mutex::new(Some(hashed_tx)));
        let resume_rx = Arc::new(parking_lot::Mutex::new(Some(resume_rx)));
        *storage.compaction_pre_publish_hash_hook.lock() = Some(Arc::new(move || {
            if let Some(tx) = hashed_tx.lock().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = resume_rx.lock().take() {
                rx.recv_timeout(Duration::from_secs(5))
                    .expect("timed out waiting to resume force_full_compaction");
            }
        }));

        let worker_storage = Arc::clone(&storage);
        let worker = std::thread::spawn(move || worker_storage.force_full_compaction());

        hashed_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("force_full_compaction must enter pre-publish hash hook");

        // Flush new L0 SSTs and a range delete while force_full_compaction is paused.
        storage.put(b"k3", b"v3").unwrap();
        flush_memtable_for_test(&storage);
        storage.put(b"k4", b"v4").unwrap();
        storage
            .write_batch(&[WriteBatchRecord::DelRange(b"k1", b"k2")])
            .unwrap();
        flush_memtable_for_test(&storage);

        assert_eq!(
            storage.trigger_compaction().unwrap(),
            CompactionTriggerOutcome::Deferred,
            "trigger_compaction must defer while force_full_compaction holds compaction_lock"
        );

        resume_tx.send(()).unwrap();
        worker.join().unwrap().unwrap();
        *storage.compaction_pre_publish_hash_hook.lock() = None;

        assert_eq!(
            storage.trigger_compaction().unwrap(),
            CompactionTriggerOutcome::Submitted
        );

        let verify = |s: &LsmStorageInner| {
            assert_eq!(s.get(b"k1").unwrap(), None);
            assert_eq!(s.get(b"k2").unwrap(), Some(Bytes::from_static(b"v2")));
            assert_eq!(s.get(b"k3").unwrap(), Some(Bytes::from_static(b"v3")));
            assert_eq!(s.get(b"k4").unwrap(), Some(Bytes::from_static(b"v4")));
        };
        verify(&storage);
        drop(storage);

        let reopened = LsmStorageInner::open(&dir, leveled_test_options()).unwrap();
        verify(&reopened);
    }

    #[test]
    fn force_full_compaction_waits_for_in_flight_trigger_compaction() {
        use std::{sync::mpsc, time::Duration};

        let dir = tempdir().unwrap();
        let storage = Arc::new(LsmStorageInner::open(&dir, leveled_test_options()).unwrap());

        storage.put(b"a1", b"v1").unwrap();
        flush_memtable_for_test(&storage);
        storage.put(b"a2", b"v2").unwrap();
        flush_memtable_for_test(&storage);

        let (trig_tx, trig_rx) = mpsc::channel();
        let (trig_resume_tx, trig_resume_rx) = mpsc::channel();
        let (full_tx, full_rx) = mpsc::channel();
        let trig_tx = Arc::new(parking_lot::Mutex::new(Some(trig_tx)));
        let trig_resume_rx = Arc::new(parking_lot::Mutex::new(Some(trig_resume_rx)));
        let full_tx = Arc::new(parking_lot::Mutex::new(Some(full_tx)));
        let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
        *storage.compaction_pre_publish_hash_hook.lock() = Some(Arc::new(move || {
            if first.swap(false, std::sync::atomic::Ordering::AcqRel) {
                if let Some(tx) = trig_tx.lock().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = trig_resume_rx.lock().take() {
                    rx.recv_timeout(Duration::from_secs(5))
                        .expect("timed out waiting to resume trigger_compaction");
                }
            } else if let Some(tx) = full_tx.lock().take() {
                let _ = tx.send(());
            }
        }));

        let trig_storage = Arc::clone(&storage);
        let trig_worker = std::thread::spawn(move || trig_storage.trigger_compaction());

        trig_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("trigger_compaction must enter pre-publish hash hook");

        let full_storage = Arc::clone(&storage);
        let full_worker = std::thread::spawn(move || full_storage.force_full_compaction());

        assert!(
            matches!(
                full_rx.recv_timeout(Duration::from_millis(100)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ),
            "force_full_compaction must wait for in-flight trigger_compaction to release compaction_lock"
        );

        trig_resume_tx.send(()).unwrap();
        assert_eq!(
            trig_worker.join().unwrap().unwrap(),
            CompactionTriggerOutcome::Submitted
        );
        full_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("force_full_compaction should run once trigger_compaction completes");
        full_worker.join().unwrap().unwrap();
        *storage.compaction_pre_publish_hash_hook.lock() = None;

        assert_eq!(storage.get(b"a1").unwrap(), Some(Bytes::from_static(b"v1")));
        assert_eq!(storage.get(b"a2").unwrap(), Some(Bytes::from_static(b"v2")));
        drop(storage);

        let reopened = LsmStorageInner::open(&dir, leveled_test_options()).unwrap();
        assert_eq!(
            reopened.get(b"a1").unwrap(),
            Some(Bytes::from_static(b"v1"))
        );
        assert_eq!(
            reopened.get(b"a2").unwrap(),
            Some(Bytes::from_static(b"v2"))
        );
    }

    #[test]
    fn force_full_compaction_reserves_level1_range_only_ssts() {
        use crate::lsm_storage::WriteBatchRecord;

        let dir = tempdir().unwrap();
        let storage = Arc::new(LsmStorageInner::open(&dir, leveled_test_options()).unwrap());

        storage.put(b"a", b"1").unwrap();
        flush_memtable_for_test(&storage);
        storage
            .write_batch(&[WriteBatchRecord::DelRange(b"m", b"z")])
            .unwrap();
        flush_memtable_for_test(&storage);
        storage.force_full_compaction().unwrap();

        let ro_id = storage
            .state
            .load()
            .range_only_ssts
            .iter()
            .find(|(lvl, _)| *lvl == 1)
            .and_then(|(_, ids)| ids.first().copied())
            .expect("expected level-1 range-only SST after force_full_compaction");

        assert!(storage.try_reserve_ssts(&[ro_id]));
        // Even with a new L0 SST present, force_full_compaction must defer while
        // the level-1 range-only SST is reserved.
        storage.put(b"b", b"2").unwrap();
        flush_memtable_for_test(&storage);
        storage.force_full_compaction().unwrap();

        {
            let state = storage.state.load();
            assert!(
                state
                    .range_only_ssts
                    .iter()
                    .find(|(lvl, _)| *lvl == 1)
                    .is_some_and(|(_, ids)| ids.contains(&ro_id)),
                "reserved level-1 range-only SST {ro_id} must be preserved"
            );
            assert!(state.sstables.contains_key(&ro_id));
            assert!(
                !state.l0_sstables.is_empty(),
                "force_full_compaction should not have compacted while range-only SST was reserved"
            );
        }

        storage.release_reserved_ssts(&[ro_id]);
        storage.force_full_compaction().unwrap();

        let state = storage.state.load();
        assert!(
            state.l0_sstables.is_empty(),
            "force_full_compaction should succeed once range-only SST is released"
        );
        drop(state);
        assert_eq!(storage.get(b"a").unwrap(), Some(Bytes::from_static(b"1")));
        assert_eq!(storage.get(b"b").unwrap(), Some(Bytes::from_static(b"2")));
    }

    #[test]
    fn leveled_l0_compaction_never_skips_nonempty_upper_levels() {
        let dir = tempdir().unwrap();
        let leveled_opts = LeveledCompactionOptions {
            level_size_multiplier: 2,
            level0_file_num_compaction_trigger: 2,
            max_levels: 4,
            base_level_size_mb: 1,
        };
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Leveled(leveled_opts.clone()),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        let controller = LeveledCompactionController::new(leveled_opts);

        let make_point_sst = |key: &[u8]| {
            let id = storage.next_sst_id();
            let mut builder = SsTableBuilder::new(storage.options.block_size);
            builder
                .add(
                    KeySlice::for_testing_from_slice_with_ts(key, 1).as_key_slice(),
                    b"v",
                )
                .unwrap();
            let sst = Arc::new(builder.build(id, None, storage.path_of_sst(id)).unwrap());
            (id, sst)
        };
        let make_range_only_sst = |start: &[u8], end: &[u8]| {
            let id = storage.next_sst_id();
            let mut builder = SsTableBuilder::new(storage.options.block_size);
            builder.add_range_tombstones(vec![crate::range_tombstone::RangeTombstoneFragment {
                start: Bytes::copy_from_slice(start),
                end: Bytes::copy_from_slice(end),
                covering_ts: vec![1],
            }]);
            let sst = Arc::new(builder.build(id, None, storage.path_of_sst(id)).unwrap());
            (id, sst)
        };

        let (l0_a, l0_a_sst) = make_point_sst(b"a");
        let (l0_b, l0_b_sst) = make_point_sst(b"b");
        let (l1_id, l1_sst) = make_point_sst(b"c");
        let (l2_id, l2_sst) = make_point_sst(b"d");
        let (l2_ro_id, l2_ro_sst) = make_range_only_sst(b"a", b"z");
        let (l4_id, l4_sst) = make_point_sst(b"e");

        let mut base = storage.state.load().as_ref().clone();
        base.l0_sstables = vec![l0_a, l0_b];
        base.levels[3].1 = vec![l4_id];
        for (id, sst) in [
            (l0_a, l0_a_sst),
            (l0_b, l0_b_sst),
            (l1_id, l1_sst),
            (l2_id, l2_sst),
            (l2_ro_id, l2_ro_sst),
            (l4_id, l4_sst),
        ] {
            base.sstables.insert(id, sst);
        }

        // Case 1: L1 non-empty (point SST) with L4 < base_level_size_mb.
        let mut s1 = base.clone();
        s1.levels[0].1 = vec![l1_id];
        let t1 = controller
            .generate_compaction_task(&s1)
            .expect("expected L0 compaction task for case 1");
        assert_eq!(t1.lower_level, 1);
        assert!(!t1.is_lower_level_bottom_level);

        // Case 2: L1 empty, L2 non-empty (point SST).
        let mut s2 = base.clone();
        s2.levels[1].1 = vec![l2_id];
        let t2 = controller
            .generate_compaction_task(&s2)
            .expect("expected L0 compaction task for case 2");
        assert_eq!(t2.lower_level, 2);
        assert!(!t2.is_lower_level_bottom_level);

        // Case 3: L1 empty, L2 holds only a range-only SST.
        let mut s3 = base.clone();
        s3.range_only_ssts = vec![(2, vec![l2_ro_id])];
        let t3 = controller
            .generate_compaction_task(&s3)
            .expect("expected L0 compaction task for case 3");
        assert_eq!(t3.lower_level, 2);
        assert!(!t3.is_lower_level_bottom_level);

        // Case 4: L1..L3 empty, only L4 non-empty.
        let t4 = controller
            .generate_compaction_task(&base)
            .expect("expected L0 compaction task for case 4");
        assert_eq!(t4.lower_level, 4);
        assert!(t4.is_lower_level_bottom_level);
    }

    #[test]
    fn leveled_l0_compaction_preserves_tombstone_and_overwrite_above_l1_when_bottom_level_populated()
     {
        use crate::iterators::StorageIterator;

        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Leveled(LeveledCompactionOptions {
                level_size_multiplier: 2,
                level0_file_num_compaction_trigger: 2,
                max_levels: 4,
                base_level_size_mb: 1,
            }),
            target_sst_size: 4096,
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();

        // Populate older SSTs via normal puts/flushes so MVCC timestamps stay
        // strictly ordered, then place them at L1 and L4 (< 1 MiB bottom).
        storage.put(b"k_del", b"v1").unwrap();
        storage.put(b"k_upd", b"old").unwrap();
        flush_memtable_for_test(&storage);
        storage.put(b"k_bot", b"bot").unwrap();
        flush_memtable_for_test(&storage);

        {
            let mut snapshot = storage.state.load().as_ref().clone();
            assert_eq!(snapshot.l0_sstables.len(), 2);
            let bot_sst_id = snapshot.l0_sstables.remove(0); // newest: k_bot
            let l1_sst_id = snapshot.l0_sstables.remove(0); // oldest: k_del, k_upd
            snapshot.levels[0].1 = vec![l1_sst_id];
            snapshot.levels[3].1 = vec![bot_sst_id];
            storage.state.store(Arc::new(snapshot));
        }

        // Flush two newer L0 SSTs: a tombstone for k_del and an overwrite for k_upd.
        storage.delete(b"k_del").unwrap();
        flush_memtable_for_test(&storage);
        storage.put(b"k_upd", b"new").unwrap();
        flush_memtable_for_test(&storage);

        let task = storage
            .compaction_controller
            .generate_compaction_task(storage.state.load().as_ref())
            .expect("expected leveled L0 compaction task");
        match &task {
            CompactionTask::Leveled(t) => {
                assert_eq!(t.upper_level, None);
                assert_eq!(t.lower_level, 1);
                assert!(!t.is_lower_level_bottom_level);
            }
            other => panic!("expected Leveled compaction task, got {other:?}"),
        }

        let dump_all = || {
            let mut items = Vec::new();
            let mut iter = storage
                .scan(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded)
                .unwrap();
            while iter.is_valid() {
                items.push((iter.key().to_vec(), iter.value().to_vec()));
                iter.next().unwrap();
            }
            items
        };
        let expected = vec![
            (b"k_bot".to_vec(), b"bot".to_vec()),
            (b"k_upd".to_vec(), b"new".to_vec()),
        ];

        assert!(matches!(
            storage.trigger_compaction().unwrap(),
            CompactionTriggerOutcome::Submitted
        ));
        assert_eq!(storage.get(b"k_del").unwrap(), None);
        assert_eq!(
            storage.get(b"k_upd").unwrap(),
            Some(Bytes::from_static(b"new"))
        );
        assert_eq!(
            storage.get(b"k_bot").unwrap(),
            Some(Bytes::from_static(b"bot"))
        );
        assert_eq!(dump_all(), expected);

        for _ in 0..16 {
            if !matches!(
                storage.trigger_compaction().unwrap(),
                CompactionTriggerOutcome::Submitted
            ) {
                break;
            }
        }
        storage.force_full_compaction().unwrap();
        assert_eq!(storage.get(b"k_del").unwrap(), None);
        assert_eq!(
            storage.get(b"k_upd").unwrap(),
            Some(Bytes::from_static(b"new"))
        );
        assert_eq!(
            storage.get(b"k_bot").unwrap(),
            Some(Bytes::from_static(b"bot"))
        );
        assert_eq!(dump_all(), expected);
    }

    #[test]
    fn leveled_overlap_matches_single_key_ssts_with_different_timestamps() {
        let dir = tempdir().unwrap();
        let leveled_opts = LeveledCompactionOptions {
            level_size_multiplier: 2,
            level0_file_num_compaction_trigger: 1,
            max_levels: 4,
            base_level_size_mb: 1,
        };
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Leveled(leveled_opts.clone()),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        let controller = LeveledCompactionController::new(leveled_opts);

        let make_single_sst = |key: &[u8], ts: u64, val: &[u8]| {
            let id = storage.next_sst_id();
            let mut builder = SsTableBuilder::new(storage.options.block_size);
            builder
                .add(
                    KeySlice::for_testing_from_slice_with_ts(key, ts).as_key_slice(),
                    val,
                )
                .unwrap();
            let sst = Arc::new(builder.build(id, None, storage.path_of_sst(id)).unwrap());
            (id, sst)
        };

        // Internal key `k@200` sorts strictly BEFORE `k@100` because of `!ts`.
        let (l0_id, l0_sst) = make_single_sst(b"k", 200, b"");
        let (l4_id, l4_sst) = make_single_sst(b"k", 100, b"old");
        assert!(l0_sst.last_key().unwrap() < l4_sst.first_key().unwrap());

        let mut snapshot = storage.state.load().as_ref().clone();
        snapshot.l0_sstables = vec![l0_id];
        snapshot.levels[3].1 = vec![l4_id];
        snapshot.sstables.insert(l0_id, l0_sst);
        snapshot.sstables.insert(l4_id, l4_sst);

        let task = controller
            .generate_compaction_task(&snapshot)
            .expect("expected leveled L0 compaction task");
        assert_eq!(task.lower_level, 4);
        assert!(task.is_lower_level_bottom_level);
        assert_eq!(task.lower_level_sst_ids, vec![l4_id]);
    }

    #[test]
    fn leveled_overlap_matches_shared_boundary_user_key_across_timestamps() {
        let dir = tempdir().unwrap();
        let leveled_opts = LeveledCompactionOptions {
            level_size_multiplier: 2,
            level0_file_num_compaction_trigger: 1,
            max_levels: 4,
            base_level_size_mb: 1,
        };
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::Leveled(leveled_opts.clone()),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options).unwrap();
        let controller = LeveledCompactionController::new(leveled_opts);

        let make_range_sst = |first: &[u8], last: &[u8], ts: u64| {
            let id = storage.next_sst_id();
            let mut builder = SsTableBuilder::new(storage.options.block_size);
            builder
                .add(
                    KeySlice::for_testing_from_slice_with_ts(first, ts).as_key_slice(),
                    b"v1",
                )
                .unwrap();
            builder
                .add(
                    KeySlice::for_testing_from_slice_with_ts(last, ts).as_key_slice(),
                    b"v2",
                )
                .unwrap();
            let sst = Arc::new(builder.build(id, None, storage.path_of_sst(id)).unwrap());
            (id, sst)
        };

        // Case 1: upper ["a"@200, "m"@200] shares upper boundary "m" with lower ["m"@100, "y"@100].
        let (u1_id, u1_sst) = make_range_sst(b"a", b"m", 200);
        let (l1_lo, l1_lo_sst) = make_range_sst(b"0", b"0z", 100);
        let (l1_hit, l1_hit_sst) = make_range_sst(b"m", b"y", 100);
        let (l1_hi, l1_hi_sst) = make_range_sst(b"z", b"zz", 100);
        assert!(u1_sst.last_key().unwrap() < l1_hit_sst.first_key().unwrap());

        let mut s1 = storage.state.load().as_ref().clone();
        s1.l0_sstables = vec![u1_id];
        s1.levels[3].1 = vec![l1_lo, l1_hit, l1_hi];
        for (id, sst) in [
            (u1_id, u1_sst),
            (l1_lo, l1_lo_sst),
            (l1_hit, l1_hit_sst),
            (l1_hi, l1_hi_sst),
        ] {
            s1.sstables.insert(id, sst);
        }
        let t1 = controller
            .generate_compaction_task(&s1)
            .expect("expected compaction task for upper-boundary overlap");
        assert_eq!(t1.lower_level, 4);
        assert_eq!(t1.lower_level_sst_ids, vec![l1_hit]);

        // Case 2: upper ["m"@100, "y"@100] shares lower boundary "m" with lower ["a"@200, "m"@200].
        let (u2_id, u2_sst) = make_range_sst(b"m", b"y", 100);
        let (l2_lo, l2_lo_sst) = make_range_sst(b"0", b"0z", 200);
        let (l2_hit, l2_hit_sst) = make_range_sst(b"a", b"m", 200);
        let (l2_hi, l2_hi_sst) = make_range_sst(b"z", b"zz", 200);
        assert!(l2_hit_sst.last_key().unwrap() < u2_sst.first_key().unwrap());

        let mut s2 = storage.state.load().as_ref().clone();
        s2.l0_sstables = vec![u2_id];
        s2.levels[3].1 = vec![l2_lo, l2_hit, l2_hi];
        for (id, sst) in [
            (u2_id, u2_sst),
            (l2_lo, l2_lo_sst),
            (l2_hit, l2_hit_sst),
            (l2_hi, l2_hi_sst),
        ] {
            s2.sstables.insert(id, sst);
        }
        let t2 = controller
            .generate_compaction_task(&s2)
            .expect("expected compaction task for lower-boundary overlap");
        assert_eq!(t2.lower_level, 4);
        assert_eq!(t2.lower_level_sst_ids, vec![l2_hit]);
    }

    #[test]
    fn leveled_bottom_level_delete_same_user_key_does_not_resurrect_across_get_scan_and_reopen() {
        use crate::iterators::StorageIterator;

        let dir = tempdir().unwrap();
        let options = LsmStorageOptions {
            enable_wal: true,
            compaction_options: CompactionOptions::Leveled(LeveledCompactionOptions {
                level_size_multiplier: 2,
                level0_file_num_compaction_trigger: 1,
                max_levels: 4,
                base_level_size_mb: 1,
            }),
            ..LsmStorageOptions::default_for_test()
        };
        let storage = LsmStorageInner::open(&dir, options.clone()).unwrap();

        storage.put(b"k", b"old_value").unwrap();
        flush_memtable_for_test(&storage);
        for _ in 0..8 {
            if storage.state.load().levels[3].1.len() == 1
                && storage.state.load().l0_sstables.is_empty()
                && storage.state.load().levels[..3]
                    .iter()
                    .all(|(_, ids)| ids.is_empty())
            {
                break;
            }
            storage.trigger_compaction().unwrap();
        }
        let l4_id = {
            let state = storage.state.load();
            assert!(state.l0_sstables.is_empty());
            assert!(state.levels[..3].iter().all(|(_, ids)| ids.is_empty()));
            assert_eq!(state.levels[3].1.len(), 1);
            state.levels[3].1[0]
        };

        // Write a newer single-key tombstone in L0 for the exact same user key.
        storage.delete(b"k").unwrap();
        flush_memtable_for_test(&storage);
        let task = storage
            .compaction_controller
            .generate_compaction_task(storage.state.load().as_ref())
            .expect("expected leveled bottom-level compaction task");
        match &task {
            CompactionTask::Leveled(t) => {
                assert_eq!(t.lower_level, 4);
                assert!(t.is_lower_level_bottom_level);
                assert_eq!(t.lower_level_sst_ids, vec![l4_id]);
            }
            other => panic!("expected Leveled compaction task, got {other:?}"),
        }

        assert!(matches!(
            storage.trigger_compaction().unwrap(),
            CompactionTriggerOutcome::Submitted
        ));

        let assert_empty = |s: &LsmStorageInner| {
            assert_eq!(s.get(b"k").unwrap(), None);
            let mut iter = s
                .scan(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded)
                .unwrap();
            assert!(!iter.is_valid(), "deleted key must not resurrect in scan");
            iter.next().unwrap();
            assert!(!iter.is_valid());
        };
        assert_empty(&storage);
        drop(storage);

        let reopened = LsmStorageInner::open(&dir, options).unwrap();
        assert_empty(&reopened);
    }
}
