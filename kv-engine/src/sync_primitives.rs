//! Instrument only the V8 credit protocol during dedicated Loom library tests.
#[cfg(all(test, loom))]
pub(crate) use loom::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize};
#[cfg(not(all(test, loom)))]
pub(crate) use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize};

/// Loom 0.7 weakens SeqCst accesses to AcqRel. Model the SC order between
/// release -> pending load and registration -> capacity recheck. Both pairs
/// use SeqCst in production, so both loads cannot observe the old values.
/// Revisit these model fences if any of the four production orderings change.
#[cfg(all(test, loom))]
pub(crate) fn model_sc_pair() {
    loom::sync::atomic::fence(loom::sync::atomic::Ordering::SeqCst);
}
