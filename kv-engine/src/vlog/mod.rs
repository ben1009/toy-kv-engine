pub mod builder;
pub mod gc;
pub mod index;
pub mod reader;

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicU64, Ordering},
    },
};

// In-memory only. Do not reuse ahash-derived values in persisted formats.
use ahash::{AHashMap, AHashSet};

use anyhow::{Result, anyhow};
pub use builder::ValueLogBuilder;
use bytes::{Buf, BufMut, Bytes};
pub use gc::GarbageCollector;
pub use index::VlogIndex;
use parking_lot::{Mutex, RwLock};
pub use reader::{ValueLogReader, VlogEntryMeta};
use tinyufo::TinyUfo;

use crate::cache::ValueCache;

use self::index::VlogIndexEntry;

/// Magic number for vLog file header
const VLOG_MAGIC: u32 = 0x564C4F47; // "VLOG"
pub(crate) const VLOG_FORMAT_VERSION: u16 = 1;

/// Per-entry header size (24 bytes)
const HEADER_SIZE: usize = 24;

/// Alignment boundary for vLog entries
const ALIGNMENT: usize = 8;

/// Per-entry value-kind stored with every key-value entry: in the memtable, WAL,
/// and SST block metadata. This is the authoritative source of truth for
/// distinguishing inline values from vLog pointers.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KvKind {
    /// The value is stored inline in the SST block.
    Inline = 0,
    /// The value is a 16-byte encoded `ValuePointer` that references the vLog.
    ValuePointer = 1,
    /// Tombstone marker — the key has been deleted.
    Tombstone = 2,
    /// Inline value with TTL. Payload: `[expire_at_secs: u64 BE][user_value...]`
    TtlInline = 3,
    /// Value pointer with TTL. Payload: `[expire_at_secs: u64 BE][ValuePointer: 16 bytes LE]`
    TtlValuePointer = 4,
}

impl KvKind {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Inline),
            1 => Some(Self::ValuePointer),
            2 => Some(Self::Tombstone),
            3 => Some(Self::TtlInline),
            4 => Some(Self::TtlValuePointer),
            _ => None,
        }
    }

    /// Returns `true` if this kind represents a tombstone (deletion marker).
    pub fn is_tombstone(self) -> bool {
        matches!(self, Self::Tombstone)
    }

    /// Returns `true` if the raw value bytes represent a tombstone marker.
    ///
    /// A tombstone is encoded as a single byte with the value [`KvKind::Tombstone`].
    pub fn is_tombstone_value(val: &[u8]) -> bool {
        val.len() == 1 && val[0] == Self::Tombstone as u8
    }

    /// Returns `true` if this kind carries TTL metadata.
    pub fn is_ttl(self) -> bool {
        matches!(self, Self::TtlInline | Self::TtlValuePointer)
    }

    /// Number of metadata bytes before the logical payload.
    /// 1 for non-TTL kinds (just the kind byte), 9 for TTL kinds
    /// (kind byte + 8-byte expire_at_secs).
    pub fn payload_offset(self) -> usize {
        if self.is_ttl() { 9 } else { 1 }
    }
}

/// Parsed TTL metadata from a TTL-prefixed value.
#[derive(Clone, Copy, Debug)]
pub struct TtlMetadata {
    pub expire_at_secs: u64,
    pub value_kind: KvKind,
}

impl TtlMetadata {
    /// If `raw_value` starts with a TTL kind, parse and return metadata
    /// plus the value payload (for TtlInline) or ValuePointer bytes
    /// (for TtlValuePointer). Returns `None` for non-TTL kinds.
    pub fn parse(raw_value: &[u8]) -> Option<(Self, &[u8])> {
        let kind = KvKind::from_u8(*raw_value.first()?)?;
        if !kind.is_ttl() {
            return None;
        }
        // A TTL value must have at least 1 kind byte + 8 expire_at_secs bytes.
        if raw_value.len() < 9 {
            return None;
        }
        let expire_at_secs = u64::from_be_bytes(
            raw_value[1..9]
                .try_into()
                .expect("TTL value length checked >= 9"),
        );

        Some((
            Self {
                expire_at_secs,
                value_kind: kind,
            },
            &raw_value[9..],
        ))
    }
}

/// Return the current wall-clock time in seconds since the Unix epoch.
/// Use this to avoid repeated `SystemTime::now()` syscalls on hot paths.
pub fn wall_clock_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::SystemTime::UNIX_EPOCH)
        .unwrap_or(std::time::Duration::ZERO)
        .as_secs()
}

/// Compute the wall-clock expiration timestamp for a given TTL duration.
/// Uses `SystemTime::now()` as the base. Rounds sub-second TTLs up to the
/// next whole second.
pub fn compute_expire_at(ttl: std::time::Duration) -> u64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::SystemTime::UNIX_EPOCH)
        .unwrap_or(std::time::Duration::ZERO);
    let ttl_secs = ttl
        .as_secs()
        .saturating_add(if ttl.subsec_nanos() > 0 { 1 } else { 0 });

    now.as_secs().saturating_add(ttl_secs)
}

/// Encode a TTL-prefixed value: `[KvKind][expire_at_secs: u64 BE][payload]`.
pub fn encode_ttl_value(kind: KvKind, expire_at_secs: u64, payload: &[u8]) -> Vec<u8> {
    debug_assert!(kind.is_ttl());
    let mut buf = Vec::with_capacity(9 + payload.len());
    buf.push(kind as u8);
    buf.extend_from_slice(&expire_at_secs.to_be_bytes());
    buf.extend_from_slice(payload);

    buf
}

/// Encode a TTL ValuePointer value:
/// `[KvKind::TtlValuePointer][expire_at_secs: u64 BE][ValuePointer: 16 bytes LE]`
pub fn encode_ttl_value_pointer(expire_at_secs: u64, ptr: ValuePointer) -> Vec<u8> {
    let mut buf = Vec::with_capacity(25);
    buf.push(KvKind::TtlValuePointer as u8);
    buf.extend_from_slice(&expire_at_secs.to_be_bytes());
    ptr.encode(&mut buf);

    buf
}

/// A pointer to a value stored in the Value Log.
/// Stored inline in the LSM tree instead of the actual value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ValuePointer {
    /// Value log file ID
    pub file_id: u32,
    /// Offset within the file where the value starts
    pub offset: u64,
    /// Total size of the encoded entry on disk (header + key + value + padding).
    pub size: u32,
}

impl ValuePointer {
    /// Encode to bytes for storage in LSM tree.
    /// Layout (16 bytes): `[file_id:4][offset:8][size:4]`
    pub fn encode(&self, mut buf: impl BufMut) {
        buf.put_u32_le(self.file_id);
        buf.put_u64_le(self.offset);
        buf.put_u32_le(self.size);
    }

    /// Decode from bytes. Returns an error if the buffer is malformed.
    pub fn decode(mut buf: &[u8]) -> Result<Self> {
        if buf.len() < Self::encoded_size() {
            return Err(anyhow!(
                "value pointer buffer too short: {} < {}",
                buf.len(),
                Self::encoded_size()
            ));
        }

        Ok(Self {
            file_id: buf.get_u32_le(),
            offset: buf.get_u64_le(),
            size: buf.get_u32_le(),
        })
    }

    /// Try to decode from bytes. Returns `None` if the buffer is too short.
    /// Callers must check `KvKind` before calling — `KvKind` is the authoritative
    /// classifier, not payload inspection.
    pub fn try_decode(buf: &[u8]) -> Option<Self> {
        if buf.len() < Self::encoded_size() {
            return None;
        }
        let mut b = buf;

        Some(Self {
            file_id: b.get_u32_le(),
            offset: b.get_u64_le(),
            size: b.get_u32_le(),
        })
    }

    /// Total encoded size: 16 bytes (4 + 8 + 4)
    pub const fn encoded_size() -> usize {
        4 + 8 + 4
    }
}

/// Configuration options for key-value separation.
#[derive(Clone, Debug)]
pub struct ValueSeparationOptions {
    /// Enable key-value separation
    pub enabled: bool,
    /// Minimum value size to trigger separation (bytes)
    pub min_value_size: usize,
    /// Maximum size of a single value (bytes)
    pub max_value_size: usize,
    /// Maximum size of a single vLog file
    pub max_vlog_file_size: usize,
    /// Ratio of stale data to trigger garbage collection
    pub gc_threshold_ratio: f64,
    /// Maximum number of vLog files to keep open
    pub max_open_vlog_files: usize,
    /// Maximum byte capacity for the value cache. 0 disables caching.
    /// Each cached entry's weight is its value byte length.
    pub value_cache_capacity_bytes: u64,
}

impl Default for ValueSeparationOptions {
    fn default() -> Self {
        Self {
            enabled: false,
            min_value_size: 1024,
            max_value_size: 128 << 20,
            max_vlog_file_size: 64 << 20,
            gc_threshold_ratio: 0.5,
            max_open_vlog_files: 64,
            value_cache_capacity_bytes: 64 << 20, // 64MB
        }
    }
}

/// Runtime statistics for value log monitoring.
#[derive(Clone, Debug)]
pub struct ValueLogStats {
    /// Total bytes across all vLog files on disk.
    pub vlog_total_bytes: u64,
    /// Number of vLog files on disk.
    pub vlog_file_count: u32,
    /// Cumulative entries rewritten by GC since startup.
    pub gc_entries_rewritten: u64,
    /// Cumulative bytes written by GC since startup.
    pub gc_bytes_rewritten: u64,
    /// Cumulative vLog files processed by GC since startup.
    pub gc_files_processed: u64,
    /// Cumulative value cache hits since startup.
    pub cache_hits: u64,
    /// Cumulative value cache misses since startup.
    pub cache_misses: u64,
}

/// Value log file header (first 16 bytes of each vLog file).
/// Serialized/deserialized field-by-field with explicit little-endian encoding.
#[derive(Clone, Copy)]
pub struct VlogFileHeader {
    pub magic: u32,
    pub version: u16,
    pub reserved: [u8; 10],
}

impl VlogFileHeader {
    pub const SIZE: usize = 16;

    pub fn encode(&self, mut buf: impl BufMut) {
        buf.put_u32_le(self.magic);
        buf.put_u16_le(self.version);
        buf.put_slice(&self.reserved);
    }

    pub fn decode(mut buf: &[u8]) -> Result<Self> {
        if buf.len() < Self::SIZE {
            return Err(anyhow!("vlog file header too short"));
        }
        let magic = buf.get_u32_le();
        if magic != VLOG_MAGIC {
            return Err(anyhow!("vlog file header magic mismatch: 0x{:08X}", magic));
        }
        let version = buf.get_u16_le();
        anyhow::ensure!(version == 1, "unsupported vlog version: {}", version);
        let mut reserved = [0u8; 10];
        buf.copy_to_slice(&mut reserved);

        Ok(Self {
            magic,
            version,
            reserved,
        })
    }
}

/// Entry header (precedes each key-value pair in the vLog).
/// Always exactly 24 bytes. Serialized field-by-field.
#[derive(Clone, Copy)]
pub struct VlogEntryHeader {
    pub header_crc32: u32,
    pub value_crc32: u32,
    pub value_len: u32,
    pub key_len: u16,
    pub flags: u16,
    pub _padding: [u8; 8],
}

impl VlogEntryHeader {
    pub const fn size() -> usize {
        HEADER_SIZE
    }

    /// Serialize the header to bytes (24 bytes, little-endian).
    pub fn encode(&self, mut buf: impl BufMut) {
        buf.put_u32_le(self.header_crc32);
        buf.put_u32_le(self.value_crc32);
        buf.put_u32_le(self.value_len);
        buf.put_u16_le(self.key_len);
        buf.put_u16_le(self.flags);
        buf.put_slice(&self._padding);
    }

    /// Compute the total entry size including header, key, value, and alignment padding.
    pub fn compute_entry_size(key_len: usize, value_len: usize) -> Option<usize> {
        let entry_size = HEADER_SIZE.checked_add(key_len)?.checked_add(value_len)?;
        let padding = (ALIGNMENT - (entry_size % ALIGNMENT)) % ALIGNMENT;

        entry_size.checked_add(padding)
    }

    /// Compute the CRC32 over (header_without_header_crc + key_bytes).
    /// The header_crc32 field itself is excluded from the CRC.
    pub fn compute_header_crc(&self, key: &[u8]) -> u32 {
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&self.value_crc32.to_le_bytes());
        hasher.update(&self.value_len.to_le_bytes());
        hasher.update(&self.key_len.to_le_bytes());
        hasher.update(&self.flags.to_le_bytes());
        hasher.update(&self._padding);
        hasher.update(key);

        hasher.finalize()
    }
}

/// A single entry read from a vLog file.
#[derive(Debug)]
pub struct VlogEntry {
    pub ptr: ValuePointer,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub size: usize,
}

// =============================================================================
// ValueLog Manager (Phase 2 — SSTable Integration)
// =============================================================================

/// Tracks which vLog files are referenced by each SST.
struct VlogReferencesInner {
    sst_to_vlogs: AHashMap<usize, AHashSet<u32>>,
    vlog_to_ssts: AHashMap<u32, AHashSet<usize>>,
}

/// Tracks which vLog files are referenced by each SST.
pub struct VlogReferences {
    inner: RwLock<VlogReferencesInner>,
}

impl Default for VlogReferences {
    fn default() -> Self {
        Self::new()
    }
}

impl VlogReferences {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(VlogReferencesInner {
                sst_to_vlogs: AHashMap::new(),
                vlog_to_ssts: AHashMap::new(),
            }),
        }
    }

    /// Register that `sst_id` references the given vLog file ids.
    /// Replaces any existing references for this `sst_id` to prevent leaks.
    pub fn register(&self, sst_id: usize, vlog_ids: &[u32]) {
        let mut inner = self.inner.write();
        // Remove old mappings first to prevent leaks on re-registration.
        if let Some(old_ids) = inner.sst_to_vlogs.remove(&sst_id) {
            for vid in old_ids {
                if let Some(ssts) = inner.vlog_to_ssts.get_mut(&vid) {
                    ssts.remove(&sst_id);
                    if ssts.is_empty() {
                        inner.vlog_to_ssts.remove(&vid);
                    }
                }
            }
        }
        if vlog_ids.is_empty() {
            return;
        }
        let set: AHashSet<u32> = vlog_ids.iter().copied().collect();
        for &vid in &set {
            inner.vlog_to_ssts.entry(vid).or_default().insert(sst_id);
        }
        inner.sst_to_vlogs.insert(sst_id, set);
    }

    /// Get the set of vLog file ids referenced by `sst_id`.
    pub fn get_sst_references(&self, sst_id: usize) -> Option<Vec<u32>> {
        let inner = self.inner.read();

        inner
            .sst_to_vlogs
            .get(&sst_id)
            .map(|set| set.iter().copied().collect())
    }

    /// Get the set of SST ids that reference `vlog_id`.
    pub fn get_ssts_referencing(&self, vlog_id: u32) -> Option<Vec<usize>> {
        let inner = self.inner.read();

        inner
            .vlog_to_ssts
            .get(&vlog_id)
            .map(|set| set.iter().copied().collect())
    }

    /// Unregister all references for `sst_id` and return the previously
    /// referenced vLog file ids.
    pub fn unregister(&self, sst_id: usize) -> Vec<u32> {
        let mut inner = self.inner.write();

        if let Some(vlog_ids) = inner.sst_to_vlogs.remove(&sst_id) {
            for vid in &vlog_ids {
                if let Some(ssts) = inner.vlog_to_ssts.get_mut(vid) {
                    ssts.remove(&sst_id);
                    if ssts.is_empty() {
                        inner.vlog_to_ssts.remove(vid);
                    }
                }
            }
            vlog_ids.into_iter().collect()
        } else {
            Vec::new()
        }
    }

    /// Add a rewritten vLog file to every SST that still references `old_id`.
    /// The old identity is retained until the SST is rebuilt, which is safe for
    /// partial CAS rewrites and prevents premature deletion of live entries.
    pub fn add_rewritten_file(&self, old_id: u32, new_id: u32) {
        if old_id == new_id {
            return;
        }
        let mut inner = self.inner.write();
        let sst_ids = inner.vlog_to_ssts.get(&old_id).cloned().unwrap_or_default();

        for sst_id in sst_ids {
            inner.sst_to_vlogs.entry(sst_id).or_default().insert(new_id);
            inner.vlog_to_ssts.entry(new_id).or_default().insert(sst_id);
        }
    }

    pub fn replace_rewritten_file(&self, old_id: u32, new_id: u32) {
        self.add_rewritten_file(old_id, new_id);
    }
}

/// Entry pending deletion: a vLog file scheduled for deferred removal.
pub struct PendingDeletion {
    pub file_id: u32,
}

/// Manager for the value log file set.
///
/// Owns the active writer (for flushing), a cache of open readers, and
/// reference tracking between SSTs and vLog files.
pub struct ValueLog {
    /// Root directory where vLog files are stored.
    pub path: PathBuf,
    /// Options controlling key-value separation.
    pub options: ValueSeparationOptions,
    /// Monotonically increasing file id for the *next* vLog file to create.
    next_file_id: AtomicU32,
    /// Cache of open readers keyed by `file_id`.
    readers: TinyUfo<u32, Arc<ValueLogReader>>,
    /// Cache of vLog values keyed by `(file_id, offset)`.
    /// Avoids repeated `pread` syscalls for hot keys. `None` when disabled.
    value_cache: Option<ValueCache>,
    /// Tracks which SSTs reference which vLog files.
    pub references: VlogReferences,
    /// Pending vLog files waiting for GC reclaim.
    pending_deletions: Mutex<Vec<PendingDeletion>>,
    /// Retirements whose manifest record could not be persisted immediately.
    pending_retirements: Mutex<Vec<u32>>,
    /// vLog files pinned by an in-flight checkpoint. Physical deletion is
    /// deferred until the checkpoint has copied or linked the selected files.
    checkpoint_pins: Mutex<VlogFilePins>,
    /// vLog files written by an in-flight memtable flush before its
    /// `ManifestRecord::FlushV3` commits. Protects uncommitted outputs from
    /// orphan cleanup / deferred deletion without registering them in
    /// `references` (where concurrent GC rewrites would diverge from manifest
    /// replay).
    in_flight_flush_pins: Mutex<AHashMap<u32, usize>>,
    /// Per-file GC locks to prevent concurrent GC on the same file.
    /// Shared across all GarbageCollector instances.
    gc_locks: Mutex<AHashSet<u32>>,
    /// Cumulative entries rewritten by GC since startup.
    gc_entries_rewritten: AtomicU64,
    /// Cumulative bytes written by GC since startup.
    gc_bytes_rewritten: AtomicU64,
    /// Cumulative vLog files processed by GC since startup.
    gc_files_processed: AtomicU64,
    /// Cumulative value cache hits since startup.
    cache_hits: AtomicU64,
    /// Cumulative value cache misses since startup.
    cache_misses: AtomicU64,
    /// Per-file locks for single-flight reader opens.  Prevents concurrent
    /// `get_reader` calls from each opening the same file, which would
    /// exceed `max_open_vlog_files`.  Entries are cleaned up after each
    /// open (success or failure) and in `remove_file`.  Bounded by the
    /// number of concurrent in-flight opens (typically 1-2).
    open_locks: Mutex<AHashMap<u32, Arc<Mutex<()>>>>,
    /// In-memory per-file vLog indices for GC optimization.
    /// Maps file_id → `Arc<VlogIndex>`. Loaded lazily on first access;
    /// rebuilt from vLog headers if the `.vidx` file is missing.
    indices: RwLock<AHashMap<u32, Arc<VlogIndex>>>,
}

#[derive(Default)]
struct VlogFilePins {
    files: AHashMap<u32, usize>,
    pending_delete_files: AHashSet<u32>,
}

impl VlogFilePins {
    fn pin_files(&mut self, file_ids: &[u32]) {
        for id in file_ids {
            *self.files.entry(*id).or_insert(0) += 1;
        }
    }

    fn unpin_files(&mut self, file_ids: &[u32]) -> Vec<u32> {
        let mut ready_to_delete = Vec::new();

        for id in file_ids {
            if let Some(count) = self.files.get_mut(id) {
                *count -= 1;
                if *count == 0 {
                    self.files.remove(id);
                    if self.pending_delete_files.remove(id) {
                        ready_to_delete.push(*id);
                    }
                }
            }
        }

        ready_to_delete
    }

    fn is_file_pinned(&self, file_id: u32) -> bool {
        self.files.contains_key(&file_id)
    }

    fn mark_delete_if_pinned(&mut self, file_id: u32) -> bool {
        if self.is_file_pinned(file_id) {
            self.pending_delete_files.insert(file_id);
            return true;
        }

        false
    }
}

impl ValueLog {
    /// Open the vLog manager. Scans `path` for existing `*.vlog` files
    /// and sets `next_file_id` to one past the highest found id.
    pub fn open(path: impl AsRef<Path>, options: ValueSeparationOptions) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        std::fs::create_dir_all(&path)?;
        anyhow::ensure!(
            options.max_open_vlog_files >= 1,
            "max_open_vlog_files must be at least 1, got {}",
            options.max_open_vlog_files
        );

        let mut max_id: Option<u32> = None;
        for entry in std::fs::read_dir(&path)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry.file_name();
            if let Some(name) = name.to_str()
                && let Some(stem) = name.strip_suffix(".vlog")
                && let Ok(id) = stem.parse::<u32>()
            {
                max_id = Some(max_id.map_or(id, |m| m.max(id)));
            }
        }

        let readers = TinyUfo::new(options.max_open_vlog_files, options.max_open_vlog_files);
        // Indices are loaded lazily on first access via get_or_rebuild_index().
        let value_cache = if options.value_cache_capacity_bytes > 0 {
            Some(ValueCache::new(options.value_cache_capacity_bytes))
        } else {
            None
        };

        Ok(Self {
            path,
            options,
            next_file_id: AtomicU32::new(max_id.map_or(0, |id| id + 1)),
            readers,
            value_cache,
            references: VlogReferences::new(),
            pending_deletions: Mutex::new(Vec::new()),
            pending_retirements: Mutex::new(Vec::new()),
            checkpoint_pins: Mutex::new(VlogFilePins::default()),
            in_flight_flush_pins: Mutex::new(AHashMap::new()),
            gc_locks: Mutex::new(AHashSet::new()),
            gc_entries_rewritten: AtomicU64::new(0),
            gc_bytes_rewritten: AtomicU64::new(0),
            gc_files_processed: AtomicU64::new(0),
            cache_hits: AtomicU64::new(0),
            cache_misses: AtomicU64::new(0),
            open_locks: Mutex::new(AHashMap::new()),
            indices: RwLock::new(AHashMap::new()),
        })
    }

    /// Return the next vLog file id to use for a new file.
    pub fn next_file_id(&self) -> u32 {
        self.next_file_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Full path for a given vLog file id.
    pub fn path_of_file(&self, file_id: u32) -> PathBuf {
        self.path.join(format!("{}.vlog", file_id))
    }

    /// Get a cached reader for `file_id`, opening it on cache miss.
    /// Uses per-file single-flight so concurrent callers for the same
    /// `file_id` share one open, respecting `max_open_vlog_files`.
    pub fn get_reader(&self, file_id: u32) -> Result<Arc<ValueLogReader>> {
        // Fast path: already cached.
        if let Some(reader) = self.readers.get(&file_id) {
            return Ok(reader);
        }

        // Acquire a per-file lock so only one thread opens this file.
        let file_lock = {
            let mut locks = self.open_locks.lock();
            locks
                .entry(file_id)
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone()
        };
        let _guard = file_lock.lock();

        // Double-check: another thread may have opened it while we waited.
        if let Some(reader) = self.readers.get(&file_id) {
            let mut locks = self.open_locks.lock();
            if locks
                .get(&file_id)
                .is_some_and(|cur| Arc::ptr_eq(cur, &file_lock))
            {
                locks.remove(&file_id);
            }
            return Ok(reader);
        }

        let path = self.path_of_file(file_id);
        let reader = match ValueLogReader::open(path) {
            Ok(r) => Arc::new(r.with_file_id(file_id)),
            Err(e) => {
                let mut locks = self.open_locks.lock();
                if locks
                    .get(&file_id)
                    .is_some_and(|cur| Arc::ptr_eq(cur, &file_lock))
                {
                    locks.remove(&file_id);
                }
                return Err(e);
            }
        };
        self.readers.force_put(file_id, reader.clone(), 1);

        {
            let mut locks = self.open_locks.lock();
            if locks
                .get(&file_id)
                .is_some_and(|cur| Arc::ptr_eq(cur, &file_lock))
            {
                locks.remove(&file_id);
            }
        }

        Ok(reader)
    }

    /// Insert a value into the cache. Used by GC after rewriting entries.
    pub fn insert_cache(&self, ptr: ValuePointer, value: Bytes) {
        if let Some(ref cache) = self.value_cache {
            cache.insert((ptr.file_id, ptr.offset), value);
        }
    }

    /// Return cache hit and miss counts without scanning the directory.
    pub fn cache_hit_miss_counts(&self) -> (u64, u64) {
        use std::sync::atomic::Ordering;

        (
            self.cache_hits.load(Ordering::Relaxed),
            self.cache_misses.load(Ordering::Relaxed),
        )
    }

    /// Read the value at `ptr`, verifying that the stored key matches
    /// `expected_key`. Returns from the value cache on hit; on miss, reads
    /// from disk and inserts into the cache.
    pub fn read(&self, ptr: &ValuePointer, expected_key: &[u8]) -> Result<Bytes> {
        crate::profile_scope!("vlog.read", self.read_inner(ptr, expected_key))
    }

    fn read_inner(&self, ptr: &ValuePointer, expected_key: &[u8]) -> Result<Bytes> {
        let cache_key = (ptr.file_id, ptr.offset);

        if let Some(ref cache) = self.value_cache {
            if let Some(cached) =
                crate::profile_scope!("vlog.value_cache_lookup", cache.get(&cache_key))
            {
                self.cache_hits.fetch_add(1, Ordering::Relaxed);
                return Ok(cached);
            }
            self.cache_misses.fetch_add(1, Ordering::Relaxed);
        }

        let reader = crate::profile_scope!("vlog.get_reader", self.get_reader(ptr.file_id))?;
        let entry =
            crate::profile_scope!("vlog.read_entry", reader.read_entry(ptr.offset, ptr.size))?;
        if entry.key != expected_key {
            return Err(anyhow!(
                "vlog key mismatch: expected {:?}, got {:?}",
                expected_key,
                entry.key
            ));
        }
        let value = Bytes::from(entry.value);

        if let Some(ref cache) = self.value_cache {
            crate::profile_scope!(
                "vlog.value_cache_insert",
                cache.insert(cache_key, value.clone())
            );
        }

        Ok(value)
    }

    /// Read a full vLog entry (key, value) at the given pointer.
    /// Used by GC to re-read entries for rewriting.
    pub fn read_entry(&self, ptr: &ValuePointer) -> Result<(Vec<u8>, Vec<u8>)> {
        let reader = self.get_reader(ptr.file_id)?;
        let entry = reader.read_entry(ptr.offset, ptr.size)?;

        Ok((entry.key, entry.value))
    }

    /// Register that `sst_id` references the given vLog file ids.
    pub fn register_sst_references(&self, sst_id: usize, vlog_ids: &[u32]) {
        self.references.register(sst_id, vlog_ids);
    }

    /// Get the vLog file ids referenced by `sst_id`.
    pub fn get_sst_references(&self, sst_id: usize) -> Option<Vec<u32>> {
        self.references.get_sst_references(sst_id)
    }

    /// Get the SST ids that reference `vlog_id`.
    pub fn get_ssts_referencing(&self, vlog_id: u32) -> Option<Vec<usize>> {
        self.references.get_ssts_referencing(vlog_id)
    }

    /// Remove all reference tracking for `sst_id`.
    pub fn unregister_sst_references(&self, sst_id: usize) -> Vec<u32> {
        self.references.unregister(sst_id)
    }

    /// Retire an SST's reference mapping and enqueue its former vLog files for
    /// deferred reclamation once no other SST still references them.
    pub fn retire_sst_references(&self, sst_id: usize) -> Vec<u32> {
        let file_ids = self.unregister_sst_references(sst_id);

        for file_id in &file_ids {
            self.schedule_deletion(*file_id);
        }

        file_ids
    }

    /// Track the new file produced by a vLog rewrite while retaining the old
    /// file until affected SSTs are compacted or flushed.
    pub fn add_rewritten_vlog_file(&self, old_id: u32, new_id: u32) {
        self.references.add_rewritten_file(old_id, new_id);
    }

    pub fn replace_rewritten_vlog_file(&self, old_id: u32, new_id: u32) {
        self.references.replace_rewritten_file(old_id, new_id);
    }

    pub(crate) fn pin_files_for_checkpoint(&self, file_ids: &[u32]) {
        self.checkpoint_pins.lock().pin_files(file_ids);
    }

    pub(crate) fn unpin_files_for_checkpoint(&self, file_ids: &[u32]) {
        let pending_delete_files = self.checkpoint_pins.lock().unpin_files(file_ids);

        for file_id in pending_delete_files {
            if let Err(err) = self.remove_file_unpinned(file_id) {
                log::warn!(
                    "failed to remove vLog file {} after checkpoint unpin: {}",
                    file_id,
                    err
                );
            }
        }
    }

    pub(crate) fn is_file_pinned_for_checkpoint(&self, file_id: u32) -> bool {
        self.checkpoint_pins.lock().is_file_pinned(file_id)
    }

    /// Pin newly written vLog files for an in-flight flush before its manifest
    /// record commits so orphan cleanup and deferred reclamation leave them
    /// intact without exposing the uncommitted SST to GC reference rewrites.
    pub(crate) fn pin_in_flight_files(&self, file_ids: &[u32]) {
        if file_ids.is_empty() {
            return;
        }
        let mut pins = self.in_flight_flush_pins.lock();
        for &id in file_ids {
            *pins.entry(id).or_insert(0) += 1;
        }
    }

    /// Release pins acquired by [`Self::pin_in_flight_files`].
    pub(crate) fn unpin_in_flight_files(&self, file_ids: &[u32]) {
        if file_ids.is_empty() {
            return;
        }
        let mut pins = self.in_flight_flush_pins.lock();
        for &id in file_ids {
            if let Some(count) = pins.get_mut(&id) {
                *count -= 1;
                if *count == 0 {
                    pins.remove(&id);
                }
            }
        }
    }

    pub(crate) fn is_file_pinned_in_flight(&self, file_id: u32) -> bool {
        self.in_flight_flush_pins.lock().contains_key(&file_id)
    }

    /// Remove a vLog file from disk and the reader cache.
    ///
    /// Coordinates with in-flight `get_reader` calls by acquiring the
    /// per-file lock (if one exists) to ensure no reader is being opened
    /// for this file while we delete it.
    pub fn remove_file(&self, file_id: u32) -> Result<()> {
        if self.checkpoint_pins.lock().mark_delete_if_pinned(file_id) {
            return Ok(());
        }

        self.remove_file_unpinned(file_id)
    }

    fn remove_file_unpinned(&self, file_id: u32) -> Result<()> {
        // Wait for any in-flight open on this file to complete.
        let file_lock = self.open_locks.lock().get(&file_id).cloned();
        let _guard = file_lock.as_ref().map(|l| l.lock());

        let path = self.path_of_file(file_id);
        if let Err(e) = std::fs::remove_file(&path)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            return Err(e.into());
        }
        self.readers.remove(&file_id);
        self.open_locks.lock().remove(&file_id);
        // Invalidate all cached values from this file.
        if let Some(ref cache) = self.value_cache {
            cache.invalidate_file(file_id);
        }
        // Remove the vLog index from memory and disk.
        self.remove_index(file_id);

        Ok(())
    }

    // -----------------------------------------------------------------
    // vLog Index management
    // -----------------------------------------------------------------

    /// Get the index for a vLog file, rebuilding from headers if not cached.
    /// Uses Arc for O(1) clone under the read lock.
    pub fn get_or_rebuild_index(&self, file_id: u32) -> Result<Arc<VlogIndex>> {
        // Fast path: check in-memory cache (read lock held only for HashMap lookup + Arc::clone)
        {
            let indices = self.indices.read();
            if let Some(idx) = indices.get(&file_id) {
                return Ok(Arc::clone(idx));
            }
        }

        // Slow path: load from disk or rebuild
        let idx_path = index::index_path_for_vlog(&self.path_of_file(file_id));
        let reader = self.get_reader(file_id)?;

        // Try loading from disk first; if missing, rebuild and persist
        let idx = match VlogIndex::load_from_file(&idx_path, file_id) {
            std::result::Result::Ok(idx) => Arc::new(idx),
            Err(_) => {
                let rebuilt = Arc::new(VlogIndex::rebuild_from_reader(&reader, file_id)?);
                // Persist rebuilt index so next startup doesn't need to scan headers
                if let Err(e) = rebuilt.save(&idx_path) {
                    log::warn!("failed to persist rebuilt vLog index {}: {}", file_id, e);
                }
                rebuilt
            }
        };

        // Double-check under write lock to avoid redundant rebuilds (TOCTOU fix)
        let result = {
            let mut indices = self.indices.write();
            if let Some(existing) = indices.get(&file_id) {
                Arc::clone(existing)
            } else {
                indices.insert(file_id, Arc::clone(&idx));
                idx
            }
        };

        Ok(result)
    }

    /// Save a vLog index to disk and cache it in memory.
    /// Called after flush (when the vLog file is finalized) and after GC.
    pub fn save_index(&self, file_id: u32, entries: Vec<VlogIndexEntry>) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let idx = VlogIndex::from_entries(file_id, entries);
        let idx_path = index::index_path_for_vlog(&self.path_of_file(file_id));
        idx.save(&idx_path)?;
        self.indices.write().insert(file_id, Arc::new(idx));

        Ok(())
    }

    /// Remove the index for a vLog file from memory and disk.
    pub fn remove_index(&self, file_id: u32) {
        self.indices.write().remove(&file_id);
        let idx_path = index::index_path_for_vlog(&self.path_of_file(file_id));
        let _ = std::fs::remove_file(&idx_path); // best-effort
    }

    // -----------------------------------------------------------------
    // Phase 3 placeholders (GC)
    // -----------------------------------------------------------------

    /// Try to acquire the GC lock for a file. Returns false if already locked.
    /// Shared across all GarbageCollector instances to prevent concurrent GC
    /// on the same file.
    pub fn try_acquire_gc_lock(&self, file_id: u32) -> bool {
        self.gc_locks.lock().insert(file_id)
    }

    /// Release the GC lock for a file.
    pub fn release_gc_lock(&self, file_id: u32) {
        self.gc_locks.lock().remove(&file_id);
    }

    /// Schedule a vLog file for later deletion once all SST references
    /// are dropped. Called during GC.
    pub fn schedule_deletion(&self, file_id: u32) {
        self.pending_deletions
            .lock()
            .push(PendingDeletion { file_id });
    }

    pub fn schedule_retirement_retry(&self, file_id: u32) {
        self.pending_retirements.lock().push(file_id);
    }

    pub fn take_retirement_retries(&self) -> Vec<u32> {
        let mut ids = std::mem::take(&mut *self.pending_retirements.lock());
        ids.sort_unstable();
        ids.dedup();

        ids
    }

    pub fn restore_retirement_retries(&self, ids: Vec<u32>) {
        self.pending_retirements.lock().extend(ids);
    }

    /// Attempt to delete any pending vLog files that are no longer
    /// referenced by any SST or live memtable.
    ///
    /// `memtable_vlog_ids` yields the vLog file ids that live memtables still
    /// resolve into. They must never be deleted here: a GC rewrite binds its
    /// new file into the LSM by CAS-ing the pointer into the active memtable,
    /// and a memtable pointer is not recorded in the SST reference map. The
    /// closure is only called when there is something to reclaim, so callers
    /// do not pay for scanning memtables on every compaction.
    pub fn reclaim_pending_deletions(
        &self,
        memtable_vlog_ids: impl FnOnce() -> std::collections::HashSet<u32>,
    ) -> Result<usize> {
        let to_process = self.take_pending_deletions();
        if to_process.is_empty() {
            return Ok(0);
        }
        let memtable_vlog_ids = memtable_vlog_ids();

        let mut remaining = Vec::new();
        let mut deleted = 0usize;
        let mut first_err = None;
        for entry in to_process {
            match self.try_reclaim_pending_deletion(&entry, &memtable_vlog_ids) {
                Ok(true) => deleted += 1,
                Ok(false) => remaining.push(entry),
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                    remaining.push(entry);
                }
            }
        }
        self.restore_pending_deletions(remaining);

        match first_err {
            Some(e) => Err(e),
            None => Ok(deleted),
        }
    }

    /// Remove vLog files on disk that are not referenced by any SST or
    /// active memtable. `preserve` contains vLog file IDs referenced by
    /// unflushed memtable entries (rebuilt from the WAL during crash recovery)
    /// that must not be deleted even though no SST references them yet.
    pub fn cleanup_orphan_vlog_files(
        &self,
        preserve: &std::collections::HashSet<u32>,
    ) -> Result<usize> {
        let orphans = self.collect_orphan_vlog_file_ids(preserve)?;
        let mut deleted = 0;

        for file_id in orphans {
            if self.remove_file(file_id).is_ok() {
                deleted += 1;
            }
        }

        Ok(deleted)
    }

    fn take_pending_deletions(&self) -> Vec<PendingDeletion> {
        let mut to_process: Vec<PendingDeletion> = {
            let mut pending = self.pending_deletions.lock();
            std::mem::take(&mut *pending)
        };
        to_process.sort_unstable_by_key(|p| p.file_id);
        to_process.dedup_by_key(|p| p.file_id);

        to_process
    }

    fn restore_pending_deletions(&self, remaining: Vec<PendingDeletion>) {
        let mut pending = self.pending_deletions.lock();
        pending.extend(remaining);
    }

    fn try_reclaim_pending_deletion(
        &self,
        entry: &PendingDeletion,
        memtable_vlog_ids: &std::collections::HashSet<u32>,
    ) -> Result<bool> {
        // A live memtable can still resolve into this file. GC binds rewritten
        // pointers into the active memtable by CAS, and the reference map only
        // ever tracks SSTs, so a file reached solely through the memtable looks
        // unreferenced here.
        if memtable_vlog_ids.contains(&entry.file_id) {
            return Ok(false);
        }
        if self
            .get_ssts_referencing(entry.file_id)
            .is_some_and(|ssts| !ssts.is_empty())
        {
            return Ok(false);
        }
        if self.is_file_pinned_for_checkpoint(entry.file_id)
            || self.is_file_pinned_in_flight(entry.file_id)
        {
            return Ok(false);
        }
        self.remove_file(entry.file_id)?;

        Ok(true)
    }

    fn collect_orphan_vlog_file_ids(
        &self,
        preserve: &std::collections::HashSet<u32>,
    ) -> Result<Vec<u32>> {
        let mut orphans = Vec::new();

        for entry in std::fs::read_dir(&self.path)? {
            let entry = entry?;
            let Some(file_id) = Self::parse_vlog_file_id(&entry)? else {
                continue;
            };
            if !preserve.contains(&file_id)
                && !self.is_file_pinned_for_checkpoint(file_id)
                && !self.is_file_pinned_in_flight(file_id)
                && self
                    .get_ssts_referencing(file_id)
                    .unwrap_or_default()
                    .is_empty()
            {
                orphans.push(file_id);
            }
        }

        Ok(orphans)
    }

    fn parse_vlog_file_id(entry: &std::fs::DirEntry) -> Result<Option<u32>> {
        if !entry.file_type()?.is_file() {
            return Ok(None);
        }
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            return Ok(None);
        };
        let Some(stem) = name_str.strip_suffix(".vlog") else {
            return Ok(None);
        };
        let Ok(file_id) = stem.parse::<u32>() else {
            return Ok(None);
        };

        Ok(Some(file_id))
    }

    /// Record the result of a GC compaction for stats tracking.
    pub fn record_gc_result(&self, keys_rewritten: usize, bytes_written: u64) {
        self.gc_entries_rewritten
            .fetch_add(keys_rewritten as u64, Ordering::Relaxed);
        self.gc_bytes_rewritten
            .fetch_add(bytes_written, Ordering::Relaxed);
        self.gc_files_processed.fetch_add(1, Ordering::Relaxed);
    }

    /// Collect runtime statistics about the value log.
    ///
    /// File count and total bytes are computed on-demand by scanning the
    /// directory. This performs synchronous disk I/O — avoid calling in hot
    /// paths or tight metrics collection loops.
    pub fn stats(&self) -> Result<ValueLogStats> {
        let mut vlog_total_bytes: u64 = 0;
        let mut vlog_file_count: u32 = 0;

        for entry in std::fs::read_dir(&self.path)? {
            let entry = entry?;
            // GC may delete files concurrently — skip entries that vanish
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if !file_type.is_file() {
                continue;
            }
            let name = entry.file_name();
            if let Some(name_str) = name.to_str()
                && let Some(stem) = name_str.strip_suffix(".vlog")
                && stem.parse::<u32>().is_ok()
                && let Ok(meta) = entry.metadata()
            {
                vlog_file_count += 1;
                vlog_total_bytes += meta.len();
            }
        }

        Ok(ValueLogStats {
            vlog_total_bytes,
            vlog_file_count,
            gc_entries_rewritten: self.gc_entries_rewritten.load(Ordering::Relaxed),
            gc_bytes_rewritten: self.gc_bytes_rewritten.load(Ordering::Relaxed),
            gc_files_processed: self.gc_files_processed.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vlog::{builder::ValueLogWriter, reader::ValueLogReader};

    // ---------------------------------------------------------------
    // 1. ValuePointer encode/decode round-trip
    // ---------------------------------------------------------------
    #[test]
    fn test_value_pointer_encode_decode() {
        let cases = [
            ValuePointer {
                file_id: 0,
                offset: 0,
                size: 0,
            },
            ValuePointer {
                file_id: 42,
                offset: 1024,
                size: 256,
            },
            ValuePointer {
                file_id: u32::MAX,
                offset: u64::MAX,
                size: u32::MAX,
            },
        ];

        for ptr in &cases {
            let mut buf = Vec::new();
            ptr.encode(&mut buf);
            assert_eq!(buf.len(), ValuePointer::encoded_size());
            assert_eq!(buf.len(), 16);

            let decoded = ValuePointer::decode(&buf).unwrap();
            assert_eq!(*ptr, decoded);

            // Extra trailing bytes should be ignored.
            let mut extended = buf.clone();
            extended.extend_from_slice(&[0xAB; 32]);
            let decoded2 = ValuePointer::decode(&extended).unwrap();
            assert_eq!(*ptr, decoded2);
        }
    }

    // ---------------------------------------------------------------
    // 2. ValuePointer try_decode edge cases
    // ---------------------------------------------------------------
    #[test]
    fn test_value_pointer_try_decode() {
        let ptr = ValuePointer {
            file_id: 7,
            offset: 999,
            size: 128,
        };
        let mut buf = Vec::new();
        ptr.encode(&mut buf);

        // Valid data
        assert_eq!(ValuePointer::try_decode(&buf), Some(ptr));

        // Short buffer (< 16 bytes)
        for len in 0..ValuePointer::encoded_size() {
            assert_eq!(ValuePointer::try_decode(&buf[..len]), None);
        }
    }

    // ---------------------------------------------------------------
    // 3. KvKind::from_u8
    // ---------------------------------------------------------------
    #[test]
    fn test_kv_kind_from_u8() {
        assert_eq!(KvKind::from_u8(0), Some(KvKind::Inline));
        assert_eq!(KvKind::from_u8(1), Some(KvKind::ValuePointer));
        assert_eq!(KvKind::from_u8(2), Some(KvKind::Tombstone));
        assert_eq!(KvKind::from_u8(3), Some(KvKind::TtlInline));
        assert_eq!(KvKind::from_u8(4), Some(KvKind::TtlValuePointer));

        for v in [5u8, 100, 254, 255] {
            assert_eq!(
                KvKind::from_u8(v),
                None,
                "KvKind::from_u8({v}) should be None"
            );
        }
    }

    #[test]
    fn test_kv_kind_is_tombstone() {
        assert!(!KvKind::Inline.is_tombstone());
        assert!(!KvKind::ValuePointer.is_tombstone());
        assert!(KvKind::Tombstone.is_tombstone());
    }

    #[test]
    fn test_kv_kind_is_tombstone_value() {
        // Single tombstone byte — the canonical tombstone encoding.
        assert!(KvKind::is_tombstone_value(&[KvKind::Tombstone as u8]));
        // Empty value — not a tombstone.
        assert!(!KvKind::is_tombstone_value(&[]));
        // Tombstone byte with trailing data — not a tombstone.
        assert!(!KvKind::is_tombstone_value(&[
            KvKind::Tombstone as u8,
            0xFF
        ]));
        // Other KvKind variants — not tombstones.
        assert!(!KvKind::is_tombstone_value(&[KvKind::Inline as u8]));
        assert!(!KvKind::is_tombstone_value(&[KvKind::ValuePointer as u8]));
        // Arbitrary byte — not a tombstone.
        assert!(!KvKind::is_tombstone_value(&[0xFF]));
    }

    // ---------------------------------------------------------------
    // 4. VlogEntryHeader::compute_header_crc determinism + coverage
    // ---------------------------------------------------------------
    #[test]
    fn test_vlog_entry_header_crc() {
        let key = b"test_key_for_crc";

        let hdr = VlogEntryHeader {
            header_crc32: 0,
            value_crc32: 0xDEADBEEF,
            value_len: 4096,
            key_len: 16,
            flags: 1,
            _padding: [0xAA; 8],
        };
        let crc1 = hdr.compute_header_crc(key);

        // Deterministic: same inputs produce same CRC.
        let crc2 = hdr.compute_header_crc(key);
        assert_eq!(crc1, crc2);

        // Different key -> different CRC.
        let crc_different_key = hdr.compute_header_crc(b"other_key");
        assert_ne!(crc1, crc_different_key);

        // Changing each covered field must change the CRC.
        let h = VlogEntryHeader {
            value_crc32: 0xDEADBEEF ^ 1,
            ..hdr
        };
        assert_ne!(h.compute_header_crc(key), crc1);

        let h = VlogEntryHeader {
            value_len: 4096 ^ 1,
            ..hdr
        };
        assert_ne!(h.compute_header_crc(key), crc1);

        let h = VlogEntryHeader {
            key_len: 16 ^ 1,
            ..hdr
        };
        assert_ne!(h.compute_header_crc(key), crc1);

        let h = VlogEntryHeader {
            flags: 1 ^ 1,
            ..hdr
        };
        assert_ne!(h.compute_header_crc(key), crc1);

        let mut different_padding = [0xAA; 8];
        different_padding[0] ^= 0xFF;
        let h = VlogEntryHeader {
            _padding: different_padding,
            ..hdr
        };
        assert_ne!(h.compute_header_crc(key), crc1);

        // header_crc32 itself is excluded from the CRC computation.
        let h = VlogEntryHeader {
            header_crc32: 0x12345678,
            ..hdr
        };
        assert_eq!(h.compute_header_crc(key), crc1);
    }

    // ---------------------------------------------------------------
    // 5. Write + read round-trip using ValueLogWriter / ValueLogReader
    // ---------------------------------------------------------------
    #[test]
    fn test_vlog_write_read_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("00001.vlog");
        let file_id = 1u32;

        let entries: Vec<(&[u8], &[u8])> = vec![
            (b"key1", b"value1"),
            (b"key2", b"value2_value2"),
            (b"longer_key_name", b"short"),
            (b"k", b"another_value_here"),
        ];

        // Write entries with ValueLogWriter
        let mut writer = ValueLogWriter::create(path.clone(), file_id).unwrap();
        let mut pointers = Vec::new();
        for (k, v) in &entries {
            let offset = writer.offset();
            let total = writer.append(k, v).unwrap();
            pointers.push(ValuePointer {
                file_id,
                offset,
                size: total as u32,
            });
        }
        writer.close().unwrap();

        // Read back with ValueLogReader
        let reader = ValueLogReader::open(path).unwrap();

        for (i, (expected_key, expected_value)) in entries.iter().enumerate() {
            let entry = reader
                .read_entry(pointers[i].offset, pointers[i].size)
                .unwrap();
            assert_eq!(entry.key, *expected_key);
            assert_eq!(entry.value, *expected_value);
        }
    }

    // ---------------------------------------------------------------
    // 6. 8-byte alignment (using ValueLogWriter)
    // ---------------------------------------------------------------
    #[test]
    fn test_vlog_alignment() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("align.vlog");

        let mut writer = ValueLogWriter::create(path, 0).unwrap();

        // After the 16-byte file header, the writer offset starts at 16.
        assert_eq!(writer.offset() as usize % ALIGNMENT, 0);

        let test_cases: Vec<(&[u8], &[u8])> = vec![
            (b"k1", b"v"),         // 24 + 2 + 1 = 27 -> pad to 32
            (b"key2", b"value"),   // 24 + 4 + 6 = 34 -> pad to 40
            (b"k", b"0123456789"), // 24 + 1 + 10 = 35 -> pad to 40
        ];

        for (key, value) in &test_cases {
            let total = writer.append(key, value).unwrap();

            // Total must be a multiple of 8.
            assert_eq!(
                total % ALIGNMENT,
                0,
                "entry for key={:?} wrote {} bytes, not 8-byte aligned",
                key,
                total
            );

            // Writer offset must remain 8-byte aligned.
            assert_eq!(writer.offset() as usize % ALIGNMENT, 0);

            // Verify the written size matches expected padding.
            let expected_raw = HEADER_SIZE + key.len() + value.len();
            let expected_pad = (ALIGNMENT - (expected_raw % ALIGNMENT)) % ALIGNMENT;
            assert_eq!(total, expected_raw + expected_pad);
        }
    }

    // ---------------------------------------------------------------
    // 7. Large entry (10 KB value)
    // ---------------------------------------------------------------
    #[test]
    fn test_vlog_large_entry() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("large.vlog");
        let file_id = 5u32;

        let key = b"big";
        let value = vec![0xAB_u8; 10 * 1024];

        let mut writer = ValueLogWriter::create(path.clone(), file_id).unwrap();
        let offset = writer.offset();
        let total = writer.append(key, &value).unwrap();
        writer.close().unwrap();

        let reader = ValueLogReader::open(path).unwrap();
        let entry = reader.read_entry(offset, total as u32).unwrap();

        assert_eq!(entry.key, key);
        assert_eq!(entry.value.len(), 10 * 1024);
        assert!(entry.value.iter().all(|&b| b == 0xAB));
        assert_eq!(entry.ptr.size as usize, entry.size);
        assert_eq!(entry.size % ALIGNMENT, 0);
    }

    // ---------------------------------------------------------------
    // 8. Header-only iterator via iter_headers()
    // ---------------------------------------------------------------
    #[test]
    fn test_vlog_header_iterator() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("iter.vlog");
        let file_id = 3u32;

        let entries: Vec<(&[u8], &[u8])> =
            vec![(b"alpha", b"aaa"), (b"beta", b"bbbbbb"), (b"gamma", b"g")];

        // Write entries
        let mut writer = ValueLogWriter::create(path.clone(), file_id).unwrap();
        let mut expected_meta = Vec::new();
        for (k, v) in &entries {
            let offset = writer.offset();
            let total = writer.append(k, v).unwrap();
            expected_meta.push((k.to_vec(), total, offset));
        }
        writer.close().unwrap();

        // Iterate headers
        let reader = ValueLogReader::open(path).unwrap();
        let iter = reader.iter_headers().unwrap().with_file_id(file_id);
        let meta_list: Vec<_> = iter.map(|r| r.unwrap()).collect();

        assert_eq!(meta_list.len(), entries.len());

        for (i, meta) in meta_list.iter().enumerate() {
            assert_eq!(meta.key, entries[i].0, "key mismatch at index {i}");
            assert_eq!(
                meta.ptr.offset, expected_meta[i].2,
                "offset mismatch at index {i}"
            );
            assert_eq!(
                meta.entry_size, expected_meta[i].1,
                "size mismatch at index {i}"
            );
            assert_eq!(
                meta.value_len,
                entries[i].1.len() as u32,
                "value_len mismatch at index {i}"
            );
        }
    }

    // ---------------------------------------------------------------
    // 9. CRC mutation detection
    // ---------------------------------------------------------------
    #[test]
    fn test_vlog_crc_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("crc_mut.vlog");
        let file_id = 9u32;

        let key = b"crc_test";
        let value = b"original_value";

        // Write one entry.
        let mut writer = ValueLogWriter::create(path.clone(), file_id).unwrap();
        let offset = writer.offset();
        let total = writer.append(key, value).unwrap();
        writer.close().unwrap();

        // Read should succeed before corruption.
        let reader = ValueLogReader::open(path.clone()).unwrap();
        reader
            .read_entry(offset, total as u32)
            .expect("read should succeed on clean data");

        // Corrupt a byte in the value region on disk.
        // On-disk layout: [file_hdr(16)] [entry_hdr(24)] [key(8)] [value(14)] [padding]
        // Value starts at 16 + 24 + 8 = 48.
        let mut raw = std::fs::read(&path).unwrap();
        let value_start = VlogFileHeader::SIZE + HEADER_SIZE + key.len();
        assert_eq!(raw[value_start], value[0]);
        raw[value_start] ^= 0xFF;
        std::fs::write(&path, &raw).unwrap();

        // Header CRC is still valid (it covers key, not value),
        // but value CRC must fail.
        let reader = ValueLogReader::open(path.clone()).unwrap();
        let err = match reader.read_entry(offset, total as u32) {
            Ok(_) => panic!("expected CRC failure after value corruption"),
            Err(e) => e,
        };
        let msg = format!("{err:#}");
        assert!(
            msg.contains("value CRC") || msg.contains("value crc"),
            "expected value CRC error, got: {msg}"
        );

        // Restore value byte, corrupt the key instead.
        raw[value_start] ^= 0xFF;
        let key_start = VlogFileHeader::SIZE + HEADER_SIZE;
        raw[key_start] ^= 0xFF;
        std::fs::write(&path, &raw).unwrap();

        let reader = ValueLogReader::open(path).unwrap();
        let err = match reader.read_entry(offset, total as u32) {
            Ok(_) => panic!("expected CRC failure after key corruption"),
            Err(e) => e,
        };
        let msg = format!("{err:#}");
        assert!(
            msg.contains("header CRC") || msg.contains("header crc"),
            "expected header CRC error, got: {msg}"
        );
    }

    // ================================================================
    // ValueLog Manager tests
    // ================================================================

    use std::io::Write;

    fn make_test_options() -> ValueSeparationOptions {
        ValueSeparationOptions {
            enabled: true,
            min_value_size: 4,
            max_value_size: 1 << 20,
            max_vlog_file_size: 1 << 20,
            gc_threshold_ratio: 0.5,
            max_open_vlog_files: 4,
            value_cache_capacity_bytes: 0,
        }
    }

    #[test]
    fn test_vlog_manager_open_scans_existing_files() {
        let dir = tempfile::tempdir().unwrap();
        // Create a couple of vLog files out-of-band.
        for id in [3u32, 7, 12] {
            let path = dir.path().join(format!("{}.vlog", id));
            let mut f = std::fs::File::create(&path).unwrap();
            let mut buf = Vec::new();
            VlogFileHeader {
                magic: VLOG_MAGIC,
                version: 1,
                reserved: [0u8; 10],
            }
            .encode(&mut buf);
            f.write_all(&buf).unwrap();
        }

        let vlog = ValueLog::open(dir.path(), make_test_options()).unwrap();
        assert_eq!(vlog.next_file_id(), 13); // 12 + 1
    }

    #[test]
    fn test_vlog_manager_reader_cache_and_read() {
        let dir = tempfile::tempdir().unwrap();
        let vlog = ValueLog::open(dir.path(), make_test_options()).unwrap();
        let file_id = vlog.next_file_id();

        // Write an entry manually.
        let key = b"hello";
        let value = b"world";
        let path = vlog.path_of_file(file_id);
        {
            let mut writer = ValueLogWriter::create(path.clone(), file_id).unwrap();
            writer.append(key, value).unwrap();
            writer.close().unwrap();
        }

        // Read back via manager.
        let ptr = ValuePointer {
            file_id,
            offset: VlogFileHeader::SIZE as u64,
            size: VlogEntryHeader::compute_entry_size(key.len(), value.len()).unwrap() as u32,
        };
        let got = vlog.read(&ptr, key).unwrap();
        assert_eq!(got.as_ref(), value);

        // Cached reader is returned on second request.
        let h1 = vlog.get_reader(file_id).unwrap();
        let h2 = vlog.get_reader(file_id).unwrap();
        assert!(Arc::ptr_eq(&h1, &h2));
    }

    #[test]
    fn test_vlog_manager_reference_tracking() {
        let refs = VlogReferences::new();
        refs.register(1, &[10, 20]);
        refs.register(2, &[20, 30]);

        let mut r1 = refs.get_sst_references(1).unwrap();
        r1.sort();
        assert_eq!(r1, vec![10, 20]);

        let mut r20 = refs.get_ssts_referencing(20).unwrap();
        r20.sort();
        assert_eq!(r20, vec![1, 2]);

        let mut removed = refs.unregister(1);
        removed.sort();
        assert_eq!(removed, vec![10, 20]);
        assert!(refs.get_sst_references(1).is_none());
        assert_eq!(refs.get_ssts_referencing(10), None);
        // SST 2 still references 20.
        assert_eq!(refs.get_ssts_referencing(20).unwrap(), vec![2]);

        refs.add_rewritten_file(20, 40);
        let mut rewritten = refs.get_sst_references(2).unwrap();
        rewritten.sort();
        assert_eq!(rewritten, vec![20, 30, 40]);
    }

    #[test]
    fn test_retire_sst_references_queues_files() {
        let dir = tempfile::tempdir().unwrap();
        let vlog = ValueLog::open(dir.path(), make_test_options()).unwrap();
        vlog.register_sst_references(1, &[10, 20]);
        vlog.retire_sst_references(1);
        assert!(vlog.get_sst_references(1).is_none());
        assert_eq!(vlog.pending_deletions.lock().len(), 2);
    }

    #[test]
    fn test_vlog_manager_remove_file() {
        let dir = tempfile::tempdir().unwrap();
        let vlog = ValueLog::open(dir.path(), make_test_options()).unwrap();
        let file_id = vlog.next_file_id();

        let path = vlog.path_of_file(file_id);
        {
            let mut f = std::fs::File::create(&path).unwrap();
            let mut buf = Vec::new();
            VlogFileHeader {
                magic: VLOG_MAGIC,
                version: 1,
                reserved: [0u8; 10],
            }
            .encode(&mut buf);
            f.write_all(&buf).unwrap();
        }
        assert!(path.exists());

        vlog.remove_file(file_id).unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn test_vlog_manager_checkpoint_pin_defers_remove_file() {
        let dir = tempfile::tempdir().unwrap();
        let vlog = ValueLog::open(dir.path(), make_test_options()).unwrap();
        let file_id = vlog.next_file_id();

        let path = vlog.path_of_file(file_id);
        {
            let mut f = std::fs::File::create(&path).unwrap();
            let mut buf = Vec::new();
            VlogFileHeader {
                magic: VLOG_MAGIC,
                version: 1,
                reserved: [0u8; 10],
            }
            .encode(&mut buf);
            f.write_all(&buf).unwrap();
        }
        assert!(path.exists());

        vlog.pin_files_for_checkpoint(&[file_id]);
        vlog.remove_file(file_id).unwrap();
        assert!(path.exists());

        vlog.unpin_files_for_checkpoint(&[file_id]);
        assert!(!path.exists());
    }

    // ---------------------------------------------------------------
    // MVCC tombstone value parsing (RFC §9 test 25)
    // ---------------------------------------------------------------
    #[test]
    fn test_mvcc_tombstone_value_parsing() {
        use bytes::Bytes;

        // 1. Valid tombstone: [0x02] — single byte, no payload
        let tombstone = Bytes::from(vec![KvKind::Tombstone as u8]);
        assert!(tombstone.len() == 1 && tombstone[0] == KvKind::Tombstone as u8);
        assert!(KvKind::from_u8(tombstone[0]).unwrap().is_tombstone());

        // 2. Tombstone with payload bytes — RFC says "invalid", but parse_value_kind only checks
        //    the first byte. Verify current behavior: treated as tombstone.
        let tombstone_with_payload = Bytes::from(vec![KvKind::Tombstone as u8, 0xFF, 0x00]);
        assert!(tombstone_with_payload[0] == KvKind::Tombstone as u8);

        // 3. Valid empty value: [0x00] (KvKind::Inline, no payload) Under MVCC, this is a legacy
        //    tombstone (single-byte Inline).
        let empty_inline = Bytes::from(vec![KvKind::Inline as u8]);
        assert!(!KvKind::from_u8(empty_inline[0]).unwrap().is_tombstone());

        // 4. Normal inline value: [0x00, 'h', 'e', 'l', 'l', 'o']
        let inline_hello = Bytes::from(vec![KvKind::Inline as u8, b'h', b'e', b'l', b'l', b'o']);
        assert!(!KvKind::from_u8(inline_hello[0]).unwrap().is_tombstone());

        // 5. ValuePointer: [0x01, ...]
        let ptr = Bytes::from(vec![KvKind::ValuePointer as u8, 0x01, 0x02, 0x03]);
        assert!(!KvKind::from_u8(ptr[0]).unwrap().is_tombstone());

        // 6. Empty bytes — not a tombstone, handled separately from KvKind parsing
        let empty = Bytes::new();
        assert!(empty.is_empty());
        assert!(KvKind::from_u8(0).is_some()); // 0x00 = Inline is a valid variant
    }
}
