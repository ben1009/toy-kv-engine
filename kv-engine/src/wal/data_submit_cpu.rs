//! Thread-local CPU measurement for sampled synchronous DATA submissions.
#[cfg(feature = "bench")]
mod bench {
    use std::cell::Cell;

    use crate::mem_table::WriteProfile;
    use crate::wal::v8::digest::thread_cpu_time_ns;

    #[derive(Clone, Copy)]
    pub(crate) enum Phase {
        ExtentRequest,
        SubmissionWait,
        SubmissionHold,
        ExtentEnsure,
        CreditConsume,
        GroupBuild,
        GroupSlotsWait,
        GroupSlotsCapacityWait,
        SubmissionCondvarWait,
        ChannelSend,
        WorkerSignal,
        CursorUpdate,
    }

    pub(crate) const PHASES: usize = Phase::CursorUpdate as usize + 1;
    pub(crate) const NAMES: [&str; PHASES] = [
        "extent_request",
        "submission_lock_wait",
        "submission_lock_hold",
        "extent_ensure",
        "credit_consume",
        "group_build",
        "group_slots_lock_wait",
        "group_slots_capacity_wait",
        "submission_condvar_wait",
        "channel_send",
        "worker_signal",
        "cursor_update",
    ];

    thread_local! {
        static ACTIVE: Cell<Option<[u64; PHASES]>> = const { Cell::new(None) };
    }

    pub(crate) struct Sample<'a> {
        profile: &'a WriteProfile,
        pub ordered: bool,
    }

    impl<'a> Sample<'a> {
        pub fn begin(profile: &'a WriteProfile) -> Option<Self> {
            ACTIVE.with(|active| {
                if active.get().is_some() || !profile.select_wal_data_submit_sample() {
                    return None;
                }
                active.set(Some([0; PHASES]));
                Some(Self {
                    profile,
                    ordered: false,
                })
            })
        }
    }

    impl Drop for Sample<'_> {
        fn drop(&mut self) {
            if let Some(values) = ACTIVE.with(|active| active.take()) {
                self.profile
                    .record_wal_data_submit_sample(self.ordered, values);
            }
        }
    }

    pub(crate) struct Timer(Phase, Option<u64>);

    impl Timer {
        pub fn new(phase: Phase) -> Self {
            Self(
                phase,
                ACTIVE.with(Cell::get).is_some().then(thread_cpu_time_ns),
            )
        }
    }

    impl Drop for Timer {
        fn drop(&mut self) {
            if let Some(started) = self.1 {
                let elapsed = thread_cpu_time_ns().saturating_sub(started);
                ACTIVE.with(|active| {
                    if let Some(mut values) = active.get() {
                        values[self.0 as usize] += elapsed;
                        active.set(Some(values));
                    }
                });
            }
        }
    }
}
#[cfg(feature = "bench")]
pub(crate) use bench::*;

macro_rules! measure {
    ($phase:ident, $body:expr) => {{
        #[cfg(feature = "bench")]
        let _timer =
            $crate::wal::data_submit_cpu::Timer::new($crate::wal::data_submit_cpu::Phase::$phase);
        $body
    }};
}

pub(crate) use measure;
