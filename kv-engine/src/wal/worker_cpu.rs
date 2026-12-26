//! Exclusive thread CPU samples over whole worker iterations.
use super::v8::digest::{thread_cpu_time_ns, thread_cpu_time_ns_raw};
use parking_lot::Mutex;
use std::{
    cell::RefCell,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Work {
    pub sampled_loops: u64,
    pub incoming_tickets: u64,
    pub placed_tickets: u64,
    pub placed_frames: u64,
    pub groups_built: u64,
    pub groups_enqueued: u64,
    pub data_sqes: u64,
    pub cqes: u64,
    pub durability_groups: u64,
    pub retired_tickets: u64,
    pub buffer_recycles: u64,
    pub wakeups: u64,
    pub empty_cq_polls: u64,
    pub sampler_clock_reads: u64,
    pub auxiliary_clock_reads: u64,
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Stage {
    pub cpu_ns: u64,
    pub calls: u64,
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Stages {
    pub command_drain: Stage,
    pub incoming_reorder: Stage,
    pub placement: Stage,
    pub encode: Stage,
    pub stamp: Stage,
    pub extent: Stage,
    pub group_build: Stage,
    pub group_enqueue: Stage,
    pub sqe_stage: Stage,
    pub ring_submit: Stage,
    pub cq_reap: Stage,
    pub completion: Stage,
    pub digest: Stage,
    pub durability: Stage,
    pub retirement: Stage,
    pub buffer_recycle: Stage,
    pub wakeup: Stage,
    pub poll: Stage,
    pub deferred_poll_glue: Stage,
    pub loop_glue: Stage,
    pub other: Stage,
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Snapshot {
    pub worker_id: u64,
    pub sample_every: u64,
    pub loop_iterations: u64,
    pub clock_errors: u64,
    pub clock_read_ns_calibrated: u64,
    pub cpu_ns: u64,
    pub wall_ns: u64,
    pub work: Work,
    pub stages: Stages,
}

/// Total sampled worker CPU divided by each matching sampled work count.
/// These ratios are alternative denominators, not additive costs.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct CpuPerUnit {
    pub ticket: Option<f64>,
    pub frame: Option<f64>,
    pub write_group: Option<f64>,
    pub data_sqe: Option<f64>,
    pub cqe: Option<f64>,
    pub durability_group: Option<f64>,
    pub worker_loop: Option<f64>,
}

impl Snapshot {
    pub fn cpu_ns_per(&self, start: &Self) -> Option<CpuPerUnit> {
        if self.worker_id != start.worker_id
            || self.sample_every != start.sample_every
            || self.clock_errors != start.clock_errors
            || self.work.sampled_loops <= start.work.sampled_loops
        {
            return None;
        }
        let cpu = self.cpu_ns.checked_sub(start.cpu_ns)?;
        let ratio = |end: u64, base: u64| (end > base).then(|| cpu as f64 / (end - base) as f64);
        let (e, b) = (&self.work, &start.work);
        Some(CpuPerUnit {
            ticket: ratio(e.retired_tickets, b.retired_tickets),
            frame: ratio(e.placed_frames, b.placed_frames),
            write_group: ratio(e.groups_built, b.groups_built),
            data_sqe: ratio(e.data_sqes, b.data_sqes),
            cqe: ratio(e.cqes, b.cqes),
            durability_group: ratio(e.durability_groups, b.durability_groups),
            worker_loop: ratio(e.sampled_loops, b.sampled_loops),
        })
    }
}

pub(crate) type Sink = Arc<Mutex<Option<Snapshot>>>;
type Select = fn(&mut Stages) -> &mut Stage;

struct Sample {
    start: u64,
    last: u64,
    stage: Select,
    total: Snapshot,
    valid: bool,
}

impl Sample {
    fn switch(&mut self, next: Select, now: u64) -> Select {
        self.valid &= now >= self.last && now != 0;
        if self.valid {
            (self.stage)(&mut self.total.stages).cpu_ns += now - self.last;
        }
        self.last = now;
        std::mem::replace(&mut self.stage, next)
    }

    fn finish(mut self, now: u64) -> Option<Snapshot> {
        self.total.work.sampler_clock_reads += 1;
        self.switch(|s| &mut s.other, now);
        if !self.valid {
            return None;
        }
        self.total.cpu_ns += now - self.start;
        self.total.work.sampled_loops += 1;
        Some(self.total)
    }
}
thread_local! {static ACTIVE:RefCell<Option<Sample>>=const {RefCell::new(None)};}

pub(crate) fn record_auxiliary_clock_read() {
    ACTIVE.with_borrow_mut(|slot| {
        if let Some(s) = slot {
            s.total.work.auxiliary_clock_reads += 1;
        }
    });
}

// A nested scope pauses its parent until drop, including early returns.
pub(crate) struct Scope(Option<Select>);
pub(crate) fn enter(stage: Select) -> Scope {
    Scope(ACTIVE.with_borrow_mut(|slot| {
        slot.as_mut().map(|s| {
            stage(&mut s.total.stages).calls += 1;
            s.total.work.sampler_clock_reads += 1;
            s.switch(stage, thread_cpu_time_ns_raw())
        })
    }))
}

impl Scope {
    pub(crate) fn transition(&mut self, next: Select) {
        if self.0.is_some() {
            ACTIVE.with_borrow_mut(|slot| {
                if let Some(s) = slot {
                    next(&mut s.total.stages).calls += 1;
                    s.total.work.sampler_clock_reads += 1;
                    s.switch(next, thread_cpu_time_ns_raw());
                }
            });
        }
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        if let Some(stage) = self.0 {
            ACTIVE.with_borrow_mut(|slot| {
                if let Some(s) = slot {
                    s.total.work.sampler_clock_reads += 1;
                    s.switch(stage, thread_cpu_time_ns_raw());
                }
            });
        }
    }
}

// Reuse the two existing codec clock reads. Split the enclosing placement
// interval at those timestamps so codec time never appears in both stages.
pub(crate) fn codec_elapsed(stage: Select, start: u64) -> u64 {
    codec_interval(stage, start, thread_cpu_time_ns())
}
fn codec_interval(stage: Select, start: u64, end: u64) -> u64 {
    ACTIVE.with_borrow_mut(|slot| {
        if let Some(s) = slot {
            stage(&mut s.total.stages).calls += 1;
            let parent = s.switch(stage, start);
            s.switch(parent, end);
        }
    });
    end.saturating_sub(start)
}

fn calibrate_clock_read_ns() -> u64 {
    const WARMUP: usize = 16;
    const SAMPLES: u64 = 256;
    for _ in 0..WARMUP {
        std::hint::black_box(thread_cpu_time_ns_raw());
    }
    let start = thread_cpu_time_ns_raw();
    if start == 0 {
        return 0;
    }
    for _ in 0..SAMPLES {
        std::hint::black_box(thread_cpu_time_ns_raw());
    }
    let end = thread_cpu_time_ns_raw();
    end.saturating_sub(start) / (SAMPLES + 1)
}

pub(crate) fn count(f: impl FnOnce(&mut Work)) {
    ACTIVE.with_borrow_mut(|slot| {
        if let Some(s) = slot {
            f(&mut s.total.work)
        }
    });
}

pub(crate) struct Sampler {
    sink: Sink,
    total: Snapshot,
    random: u64,
}

impl Sampler {
    pub(crate) fn new(sink: Sink) -> Option<Self> {
        let sample_every = std::env::var("TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY")
            .ok()?
            .parse::<u64>()
            .ok()?;
        if sample_every == 0 {
            return None;
        }
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let total = Snapshot {
            worker_id: NEXT.fetch_add(1, Ordering::Relaxed),
            sample_every,
            clock_read_ns_calibrated: calibrate_clock_read_ns(),
            ..Snapshot::default()
        };
        *sink.lock() = Some(total);
        Some(Self {
            sink,
            total,
            random: 0x91ab_41d7_34ac_fedf,
        })
    }

    fn select_loop(&mut self) -> bool {
        self.total.loop_iterations += 1;
        // Avoid locking the sampling period to a durability cycle.
        self.random ^= self.random << 13;
        self.random ^= self.random >> 7;
        self.random ^= self.random << 17;
        self.random.is_multiple_of(self.total.sample_every)
    }

    pub(crate) fn begin(&mut self) -> Option<Iteration<'_>> {
        if !self.select_loop() {
            return None;
        }
        let wall = Instant::now();
        let start = thread_cpu_time_ns_raw();
        let mut total = self.total;
        total.work.sampler_clock_reads += 1;
        ACTIVE.set(Some(Sample {
            start,
            last: start,
            stage: |s| &mut s.other,
            total,
            valid: start != 0,
        }));
        Some(Iteration { owner: self, wall })
    }
}

pub(crate) struct Iteration<'a> {
    owner: &'a mut Sampler,
    wall: Instant,
}

impl Drop for Iteration<'_> {
    fn drop(&mut self) {
        let end = thread_cpu_time_ns_raw();
        if let Some(mut total) = ACTIVE.take().and_then(|s| s.finish(end)) {
            total.wall_ns += self.wall.elapsed().as_nanos() as u64;
            self.owner.total = total;
        } else {
            self.owner.total.clock_errors += 1;
        }
        *self.owner.sink.lock() = Some(self.owner.total);
    }
}

#[cfg(all(test, target_os = "linux"))]
pub(crate) fn capture_for_test(f: impl FnOnce()) -> Snapshot {
    let mut sampler = Sampler {
        sink: Sink::default(),
        total: Snapshot {
            sample_every: 1,
            ..Snapshot::default()
        },
        random: 1,
    };
    {
        let _iteration = sampler.begin().unwrap();
        f();
    }
    sampler.total
}

#[cfg(test)]
mod tests {
    use super::*;
    fn sample() -> Sample {
        Sample {
            start: 10,
            last: 10,
            stage: |s| &mut s.other,
            total: Snapshot::default(),
            valid: true,
        }
    }
    #[test]
    fn exclusive_nested_intervals() {
        let mut s = sample();
        s.switch(|s| &mut s.placement, 12);
        let parent = s.switch(|s| &mut s.encode, 15);
        s.switch(parent, 22);
        let t = s.finish(26).unwrap();
        assert_eq!(
            (
                t.cpu_ns,
                t.stages.other.cpu_ns,
                t.stages.placement.cpu_ns,
                t.stages.encode.cpu_ns
            ),
            (16, 2, 7, 7)
        );
    }
    #[test]
    fn clock_failure_discards_whole_sample() {
        let mut s = sample();
        s.switch(|s| &mut s.poll, 0);
        assert!(s.finish(32).is_none());
    }

    #[test]
    fn ratios_require_same_worker_and_matching_work() {
        let mut start = Snapshot {
            worker_id: 1,
            sample_every: 16,
            cpu_ns: 30,
            ..Snapshot::default()
        };
        start.work.retired_tickets = 5;
        let mut end = start;
        assert!(end.cpu_ns_per(&start).is_none());
        end.work.sampled_loops = 2;
        end.work.retired_tickets += 4;
        end.cpu_ns += 100;
        let ratios = end.cpu_ns_per(&start).unwrap();
        assert_eq!(ratios.ticket, Some(25.0));
        assert_eq!(ratios.worker_loop, Some(50.0));
        assert_eq!(ratios.frame, None);
        end.worker_id += 1;
        assert!(end.cpu_ns_per(&start).is_none());
        end.worker_id = start.worker_id;
        end.clock_errors += 1;
        assert!(end.cpu_ns_per(&start).is_none());
    }

    #[test]
    fn codec_reuses_parent_and_counts_only_sampled_work() {
        count(|_| panic!("inactive counter"));
        ACTIVE.set(Some(sample()));
        ACTIVE.with_borrow_mut(|slot| {
            let s = slot.as_mut().unwrap();
            s.switch(|s| &mut s.placement, 12);
        });
        count(|w| w.placed_frames += 2);
        let elapsed = codec_interval(|s| &mut s.encode, 15, 20);
        let total = ACTIVE.take().unwrap().finish(22).unwrap();
        assert_eq!(elapsed, 5);
        assert_eq!(total.stages.encode.calls, 1);
        assert_eq!(total.stages.placement.cpu_ns, 5);
        assert_eq!(total.work.placed_frames, 2);
    }

    #[test]
    fn selection_tracks_unsampled_loops() {
        let mut sampler = Sampler {
            sink: Sink::default(),
            total: Snapshot {
                sample_every: 1,
                ..Snapshot::default()
            },
            random: 1,
        };
        assert!(sampler.select_loop());
        sampler.total.sample_every = 2;
        let picked = (0..64).filter(|_| sampler.select_loop()).count();
        assert!((1..64).contains(&picked));
        assert_eq!(sampler.total.loop_iterations, 65);
        assert!(sampler.sink.lock().is_none());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn transition_preserves_parent_and_uses_single_clock_read() {
        let snapshot = capture_for_test(|| {
            let _loop_glue = enter(|s| &mut s.loop_glue);
            let mut cq = enter(|s| &mut s.cq_reap);
            cq.transition(|s| &mut s.completion);
        });
        let st = &snapshot.stages;
        let stage_sum = st.command_drain.cpu_ns
            + st.incoming_reorder.cpu_ns
            + st.placement.cpu_ns
            + st.encode.cpu_ns
            + st.stamp.cpu_ns
            + st.extent.cpu_ns
            + st.group_build.cpu_ns
            + st.group_enqueue.cpu_ns
            + st.sqe_stage.cpu_ns
            + st.ring_submit.cpu_ns
            + st.cq_reap.cpu_ns
            + st.completion.cpu_ns
            + st.digest.cpu_ns
            + st.durability.cpu_ns
            + st.retirement.cpu_ns
            + st.buffer_recycle.cpu_ns
            + st.wakeup.cpu_ns
            + st.poll.cpu_ns
            + st.deferred_poll_glue.cpu_ns
            + st.loop_glue.cpu_ns
            + st.other.cpu_ns;
        assert_eq!(snapshot.clock_errors, 0);
        assert_eq!(stage_sum, snapshot.cpu_ns);
        assert_eq!(
            (st.loop_glue.calls, st.cq_reap.calls, st.completion.calls),
            (1, 1, 1)
        );
        // begin (1) + enter(loop_glue) (2) + enter(cq_reap) (3) + transition(completion) (4)
        // + drop(cq) (5) + drop(loop_glue) (6) + finish (7)
        assert_eq!(snapshot.work.sampler_clock_reads, 7);
        assert_eq!(snapshot.work.auxiliary_clock_reads, 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn auxiliary_clock_reads_tracks_direct_and_codec_reads() {
        let snapshot = capture_for_test(|| {
            let _placement = enter(|s| &mut s.placement);
            let start = thread_cpu_time_ns();
            codec_elapsed(|s| &mut s.encode, start);
        });
        assert_eq!(snapshot.clock_errors, 0);
        // begin (1) + enter(placement) (2) + drop(placement) (3) + finish (4)
        assert_eq!(snapshot.work.sampler_clock_reads, 4);
        // direct start read (1) + codec_elapsed end read (2)
        assert_eq!(snapshot.work.auxiliary_clock_reads, 2);
    }

    #[test]
    fn transition_is_noop_when_inactive() {
        let mut scope = enter(|s| &mut s.cq_reap);
        scope.transition(|s| &mut s.completion);
        drop(scope);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn calibrate_clock_read_ns_is_bounded() {
        let ns = calibrate_clock_read_ns();
        assert!(ns > 0 && ns < 1_000_000, "unexpected calibration: {ns} ns");
    }
}
