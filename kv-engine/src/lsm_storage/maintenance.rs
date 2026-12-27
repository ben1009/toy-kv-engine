//! Cache only a negative maintenance decision. The three inputs share a revision
//! so the slow path can sample them without acquiring multiple locks together.
use super::LsmStorageState;
use parking_lot::{Mutex, MutexGuard};
use std::ops::{Deref, DerefMut};
use std::sync::{
    Arc, Weak,
    atomic::{AtomicU64, Ordering},
};
use std::time::Instant;

#[derive(Default)]
pub(super) struct MaintenanceCache {
    revision: AtomicU64,
    hint: arc_swap::ArcSwapOption<Hint>,
}

struct Hint {
    revision: u64,
    storage: Weak<LsmStorageState>,
    deadline: Instant,
    max_bytes: u64,
}

impl MaintenanceCache {
    pub(super) fn revision(&self) -> u64 {
        self.revision.load(Ordering::Acquire)
    }

    pub(super) fn remember(
        &self,
        revision: u64,
        storage: &Arc<LsmStorageState>,
        deadline: Instant,
        max_bytes: u64,
    ) {
        // A late store racing invalidation is harmless because readers recheck
        // the revision. Saturation permanently disables caching.
        if revision != u64::MAX && revision == self.revision() {
            self.hint.store(Some(Arc::new(Hint {
                revision,
                storage: Arc::downgrade(storage),
                deadline,
                max_bytes,
            })));
        }
    }

    pub(super) fn can_skip(&self, storage: &Arc<LsmStorageState>) -> bool {
        self.hint.load().as_ref().is_some_and(|hint| {
            // Match the snapshot that proved every source was live. Flush can
            // remove a source without changing the active memtable or revision.
            // Weak prevents address reuse without retaining retired tables.
            hint.storage.as_ptr() == Arc::as_ptr(storage)
                && storage
                    .memtable
                    .wal_logical_length()
                    .is_some_and(|length| length < hint.max_bytes)
                && !storage.memtable.pitr_rotation_needed()
                && Instant::now() < hint.deadline
                && self.revision() == hint.revision
        })
    }
}

pub(crate) struct MaintenanceInput<T> {
    value: Mutex<T>,
    pub(super) cache: Arc<MaintenanceCache>,
}

impl<T> MaintenanceInput<T> {
    pub(super) fn new(value: T, cache: &Arc<MaintenanceCache>) -> Self {
        Self {
            value: Mutex::new(value),
            cache: Arc::clone(cache),
        }
    }

    pub(crate) fn lock(&self) -> InputGuard<'_, T> {
        InputGuard {
            guard: self.value.lock(),
            cache: &self.cache,
            dirty: false,
        }
    }
}

pub(crate) struct InputGuard<'a, T> {
    guard: MutexGuard<'a, T>,
    cache: &'a MaintenanceCache,
    dirty: bool,
}

impl<T> Deref for InputGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.guard
    }
}
impl<T> DerefMut for InputGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        // Invalidate before exposing mutable access. Any slow check that
        // observes the new revision must then acquire this mutex before it
        // can publish a hint, so it will see the completed change.
        if !self.dirty {
            let _ = self
                .cache
                .revision
                .try_update(Ordering::AcqRel, Ordering::Relaxed, |r| r.checked_add(1));
            self.dirty = true;
        }
        &mut self.guard
    }
}
