use super::*;
use io_uring::{IoUring, opcode, squeue, types};
use std::collections::VecDeque;

struct Slot {
    buffer: Buffer,
    pending: Option<Pending>,
}

struct Pending {
    lane: usize,
    id: usize,
    scheduled: Instant,
    start: Instant,
    write_done: Option<Instant>,
}

impl Pending {
    // Each group has distinct write and sync tokens for the lifetime of a run.
    fn token(&self) -> u64 {
        (self.id as u64) * 2 + u64::from(self.write_done.is_some())
    }

    fn complete(
        &mut self,
        arm: Arm,
        token: u64,
        result: i32,
        size: usize,
        now: Instant,
    ) -> Result<Option<Sample>> {
        ensure!(self.token() == token, "stale CQE {token}");
        if result < 0 {
            return Err(io::Error::from_raw_os_error(-result))
                .with_context(|| format!("CQE {token}"));
        }
        if let Some(write_done) = self.write_done {
            ensure!(result == 0, "bad sync CQE {token}");
            return Ok(Some(Sample {
                id: self.id,
                lane: self.lane,
                scheduled: self.scheduled,
                start: self.start,
                write_done,
                end: now,
            }));
        }
        ensure!(result as usize == size, "short write CQE {token}: {result}");
        if arm == Arm::B {
            self.write_done = Some(now);
            Ok(None)
        } else {
            Ok(Some(Sample {
                id: self.id,
                lane: self.lane,
                scheduled: self.scheduled,
                start: self.start,
                write_done: now,
                end: now,
            }))
        }
    }
}

// Consume a slot exactly once. A B write retains its slot until the matching
// sync completes. A terminal success immediately frees just that lane.
fn reap(
    slots: &mut [Slot],
    arm: Arm,
    token: u64,
    result: i32,
    now: Instant,
) -> Result<Option<Sample>> {
    let slot = slots
        .iter_mut()
        .find(|s| s.pending.as_ref().is_some_and(|p| p.token() == token))
        .with_context(|| format!("unknown or duplicate CQE {token}"))?;
    let mut pending = slot.pending.take().context("empty slot")?;
    let sample = pending.complete(arm, token, result, slot.buffer.bytes().len(), now)?;
    if sample.is_none() {
        slot.pending = Some(pending);
    }
    Ok(sample)
}

fn enqueue(ring: &mut IoUring, entry: squeue::Entry) -> Result<()> {
    // SAFETY: the only callers use a live file and slot-owned storage. The
    // engine retains buffers through completion, including on submit errors.
    unsafe { ring.submission().push(&entry) }.context("submission queue full")
}

trait RingBackend {
    fn enqueue_write(
        &mut self,
        fd: types::Fd,
        ptr: *const u8,
        len: u32,
        offset: u64,
        rw_flags: i32,
        token: u64,
    ) -> Result<()>;
    fn enqueue_fsync(&mut self, fd: types::Fd, token: u64) -> Result<()>;
    fn submit(&mut self) -> io::Result<usize>;
    fn next_cqe(&mut self) -> Option<(u64, i32)>;
    fn wait_cqe(&mut self, timeout: Duration) -> io::Result<bool>;
    fn cq_is_empty(&mut self) -> bool;
    fn cancel_all(&mut self) -> io::Result<()>;
}

impl RingBackend for IoUring {
    fn enqueue_write(
        &mut self,
        fd: types::Fd,
        ptr: *const u8,
        len: u32,
        offset: u64,
        rw_flags: i32,
        token: u64,
    ) -> Result<()> {
        let entry = opcode::Write::new(fd, ptr, len)
            .offset(offset)
            .rw_flags(rw_flags)
            .build()
            .user_data(token);
        enqueue(self, entry)
    }

    fn enqueue_fsync(&mut self, fd: types::Fd, token: u64) -> Result<()> {
        let entry = opcode::Fsync::new(fd)
            .flags(types::FsyncFlags::DATASYNC)
            .build()
            .user_data(token);
        enqueue(self, entry)
    }

    fn submit(&mut self) -> io::Result<usize> {
        IoUring::submit(self)
    }

    fn next_cqe(&mut self) -> Option<(u64, i32)> {
        self.completion()
            .next()
            .map(|e| (e.user_data(), e.result()))
    }

    fn wait_cqe(&mut self, timeout: Duration) -> io::Result<bool> {
        let ts = types::Timespec::new()
            .sec(timeout.as_secs())
            .nsec(timeout.subsec_nanos());
        let args = types::SubmitArgs::new().timespec(&ts);
        match self.submitter().submit_with_args(1, &args) {
            Ok(_) => Ok(true),
            Err(e) if e.raw_os_error() == Some(libc::ETIME) => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn cq_is_empty(&mut self) -> bool {
        self.completion().is_empty()
    }

    fn cancel_all(&mut self) -> io::Result<()> {
        self.submitter()
            .register_sync_cancel(None, types::CancelBuilder::any().all())
            .map(|_| ())
    }
}

struct Engine<B: RingBackend> {
    ring: B,
    slots: Vec<Slot>,
}

impl<B: RingBackend> Drop for Engine<B> {
    fn drop(&mut self) {
        if self.slots.iter().any(|s| s.pending.is_some()) {
            // A fatal submission failure can leave ownership ambiguous. On
            // kernels without synchronous cancellation quarantine outstanding
            // allocations until this single-cell process exits.
            if self.ring.cancel_all().is_err() {
                for slot in &mut self.slots {
                    if slot.pending.is_some() {
                        std::mem::forget(std::mem::replace(&mut slot.buffer, Buffer::new(0)));
                    }
                }
            }
        }
    }
}

// Only the initial fill issues more than one write before observing a CQE.
// Each subsequent transition returns the next operation for that exact slot.
#[derive(Debug, PartialEq, Eq)]
enum Action {
    Write { lane: usize, id: usize },
    Sync { token: u64 },
    None,
}

#[derive(Debug, PartialEq, Eq)]
enum Completion {
    Freed { lane: usize },
    Sync { token: u64 },
    None,
}

struct Window {
    arm: Arm,
    range: Range,
    next: usize,
    samples: Vec<Sample>,
    failure: Option<anyhow::Error>,
}

impl Window {
    fn new(arm: Arm, range: Range) -> Self {
        Self {
            arm,
            range,
            next: 0,
            samples: Vec::with_capacity(range.groups),
            failure: None,
        }
    }

    fn has_next(&self) -> bool {
        self.next < self.range.groups
    }

    fn refill(&mut self, lane: usize) -> Action {
        if self.failure.is_some() || self.next == self.range.groups {
            return Action::None;
        }
        let id = self.next;
        self.next += 1;
        Action::Write { lane, id }
    }

    fn complete(
        &mut self,
        slots: &mut [Slot],
        token: u64,
        result: i32,
        now: Instant,
    ) -> Result<Completion> {
        if self.failure.is_some() {
            // Drain ownership only. Do not issue syncs or replacements after failure.
            let slot = slots
                .iter_mut()
                .find(|s| s.pending.as_ref().is_some_and(|p| p.token() == token))
                .context("unexpected drain CQE")?;
            slot.pending = None;
            return Ok(Completion::None);
        }
        match reap(slots, self.arm, token, result, now) {
            Ok(Some(sample)) => {
                let lane = sample.lane;
                self.samples.push(sample);
                Ok(Completion::Freed { lane })
            }
            Ok(None) => Ok(Completion::Sync { token: token + 1 }),
            Err(e) => {
                self.failure = Some(e);
                Ok(Completion::None)
            }
        }
    }
}

fn prepare(
    slot: &mut Slot,
    lane: usize,
    id: usize,
    range: Range,
    scheduled: Instant,
) -> Result<u64> {
    ensure!(slot.pending.is_none(), "reuse of active slot");
    slot.buffer.prepare(range.offset(id));
    let pending = Pending {
        lane,
        id,
        scheduled,
        start: Instant::now(),
        write_done: None,
    };
    let token = pending.token();
    slot.pending = Some(pending);
    Ok(token)
}

const IO_WATCHDOG_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Default)]
struct SubmitStats {
    peak_submitted: usize,
    submit_syscalls: u64,
    wait_syscalls: u64,
    submitted_sqes: u64,
    pacer: PacerStats,
    retries: u64,
}

impl<B: RingBackend> Engine<B> {
    fn stage(
        &mut self,
        action: Action,
        window: &Window,
        fd: types::Fd,
        scheduled: Instant,
    ) -> Result<usize> {
        match action {
            Action::None => Ok(0),
            Action::Sync { token } => {
                self.ring.enqueue_fsync(fd, token)?;
                Ok(1)
            }
            Action::Write { lane, id } => {
                let slot = &mut self.slots[lane];
                let token = prepare(slot, lane, id, window.range, scheduled)?;
                let rw_flags = if window.arm == Arm::C {
                    libc::RWF_DSYNC
                } else {
                    0
                };
                self.ring.enqueue_write(
                    fd,
                    slot.buffer.bytes().as_ptr(),
                    window.range.size as u32,
                    window.range.offset(id),
                    rw_flags,
                    token,
                )?;
                Ok(1)
            }
        }
    }

    fn flush_staged(&mut self, state: &mut DriveState) -> Result<()> {
        while state.staged > 0 {
            state.stats.submit_syscalls += 1;
            match self.ring.submit() {
                Ok(0) => anyhow::bail!(
                    "io_uring submit made no progress with {} staged SQEs",
                    state.staged
                ),
                Ok(n) => {
                    ensure!(
                        n <= state.staged,
                        "expected at most {} submitted SQEs, got {n}",
                        state.staged
                    );
                    state.stats.submitted_sqes += n as u64;
                    state.inflight += n;
                    state.staged -= n;
                    state.stats.peak_submitted = state.stats.peak_submitted.max(state.inflight);
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => state.stats.retries += 1,
                Err(e) => return Err(e).context("submit SQE"),
            }
        }
        Ok(())
    }

    fn wait_for_cqe(&mut self, deadline: Instant, stats: &mut SubmitStats) -> Result<bool> {
        while self.ring.cq_is_empty() {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                return Ok(false);
            };
            stats.wait_syscalls += 1;
            match self.ring.wait_cqe(rem) {
                Ok(true) => (),
                Ok(false) => return Ok(!self.ring.cq_is_empty()),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => stats.retries += 1,
                Err(e) => return Err(e).context("wait for CQE"),
            }
        }
        Ok(true)
    }

    fn admit_due(&mut self, fd: types::Fd, state: &mut DriveState) -> Result<Option<Instant>> {
        let mut next_due = None;
        while state.window.failure.is_none() && state.window.has_next() {
            let Some(&lane) = state.free_lanes.front() else {
                break;
            };
            let scheduled = state.pacer.map(|p| p.scheduled(state.window.next));
            if let Some(due) = scheduled
                && Instant::now() < due
            {
                next_due = Some(due);
                break;
            }
            state.free_lanes.pop_front();
            let action = state.window.refill(lane);
            state.staged += self.stage(
                action,
                &state.window,
                fd,
                scheduled.unwrap_or_else(Instant::now),
            )?;
            if state.mode == SubmitMode::Immediate {
                self.flush_staged(state)?;
            }
        }
        Ok(next_due)
    }
}

struct DriveState {
    window: Window,
    free_lanes: VecDeque<usize>,
    pacer: Option<Pacer>,
    mode: SubmitMode,
    staged: usize,
    inflight: usize,
    stats: SubmitStats,
}

fn drive<B: RingBackend>(
    engine: &mut Engine<B>,
    fd: types::Fd,
    range: Range,
    qd: usize,
    arm: Arm,
    mode: SubmitMode,
    target_mib_per_sec: Option<f64>,
) -> Result<(Vec<Sample>, SubmitStats)> {
    drive_with_watchdog(
        engine,
        fd,
        range,
        qd,
        arm,
        mode,
        target_mib_per_sec,
        IO_WATCHDOG_TIMEOUT,
    )
}

#[allow(clippy::too_many_arguments)]
fn drive_with_watchdog<B: RingBackend>(
    engine: &mut Engine<B>,
    fd: types::Fd,
    range: Range,
    qd: usize,
    arm: Arm,
    mode: SubmitMode,
    target_mib_per_sec: Option<f64>,
    io_watchdog: Duration,
) -> Result<(Vec<Sample>, SubmitStats)> {
    let mut state = DriveState {
        window: Window::new(arm, range),
        free_lanes: (0..qd).collect(),
        pacer: target_mib_per_sec.map(|rate| Pacer::new(range, rate)),
        mode,
        staged: 0,
        inflight: 0,
        stats: SubmitStats::default(),
    };
    let mut ready = Vec::with_capacity(qd);
    let mut completions = Vec::with_capacity(qd);
    let mut last_progress = Instant::now();

    loop {
        let next_due = engine.admit_due(fd, &mut state)?;
        if mode == SubmitMode::CqBatch && state.staged > 0 {
            engine.flush_staged(&mut state)?;
        }
        if state.inflight == 0 {
            if let Some(due) = next_due {
                Pacer::wait_until(due, &mut state.stats.pacer);
                last_progress = Instant::now();
                continue;
            }
            break;
        }

        let io_deadline = last_progress + io_watchdog;
        let (wake_deadline, is_pacer_wake) = match next_due {
            Some(due) if due < io_deadline => (due, true),
            _ => (io_deadline, false),
        };
        if is_pacer_wake && Instant::now() >= wake_deadline && engine.ring.cq_is_empty() {
            state.stats.pacer.timeout_count += 1;
            continue;
        }
        match engine.wait_for_cqe(wake_deadline, &mut state.stats) {
            Ok(true) => (),
            Ok(false) => {
                if is_pacer_wake && Instant::now() < io_deadline {
                    state.stats.pacer.timeout_count += 1;
                    continue;
                }
                let timeout_err = anyhow::anyhow!(
                    "I/O watchdog timeout after {:?} with {} inflight SQEs",
                    io_watchdog,
                    state.inflight
                );
                if let Some(first) = state.window.failure.take() {
                    return Err(first.context(format!("drain failed: {timeout_err:#}")));
                }
                return Err(timeout_err);
            }
            Err(wait_err) => {
                if let Some(first) = state.window.failure.take() {
                    return Err(
                        first.context(format!("drain failed after CQE error: {wait_err:#}"))
                    );
                }
                return Err(wait_err);
            }
        }
        last_progress = Instant::now();

        match mode {
            SubmitMode::Immediate => {
                let (token, result) = engine.ring.next_cqe().context("missing CQE after wait")?;
                let now = Instant::now();
                state.inflight = state
                    .inflight
                    .checked_sub(1)
                    .context("CQE count exceeds inflight")?;
                match state
                    .window
                    .complete(&mut engine.slots, token, result, now)?
                {
                    Completion::Sync { token } => {
                        state.staged +=
                            engine.stage(Action::Sync { token }, &state.window, fd, now)?;
                        engine.flush_staged(&mut state)?;
                    }
                    Completion::Freed { lane } => state.free_lanes.push_back(lane),
                    Completion::None => (),
                }
            }
            SubmitMode::CqBatch => {
                ready.clear();
                while let Some((token, result)) = engine.ring.next_cqe() {
                    ready.push((token, result, Instant::now()));
                }
                ensure!(!ready.is_empty(), "missing CQE after wait");
                state.inflight = state
                    .inflight
                    .checked_sub(ready.len())
                    .context("CQE count exceeds inflight")?;
                completions.clear();
                for (token, result, now) in ready.drain(..) {
                    let comp = state
                        .window
                        .complete(&mut engine.slots, token, result, now)?;
                    if comp != Completion::None {
                        completions.push(comp);
                    }
                }
                if state.window.failure.is_some() {
                    // Stop issuing: drop unsubmitted actions and clear any
                    // pending Fsync slot ownership before draining inflight CQEs.
                    for comp in completions.drain(..) {
                        if let Completion::Sync { token } = comp
                            && let Some(slot) = engine
                                .slots
                                .iter_mut()
                                .find(|s| s.pending.as_ref().is_some_and(|p| p.token() == token))
                        {
                            slot.pending = None;
                        }
                    }
                } else {
                    let now = Instant::now();
                    for comp in completions.drain(..) {
                        match comp {
                            Completion::Sync { token } => {
                                state.staged +=
                                    engine.stage(Action::Sync { token }, &state.window, fd, now)?;
                            }
                            Completion::Freed { lane } => state.free_lanes.push_back(lane),
                            Completion::None => (),
                        }
                    }
                    // Admit any due replacement writes in the same batch before flushing.
                    let _ = engine.admit_due(fd, &mut state)?;
                    engine.flush_staged(&mut state)?;
                }
            }
        }
    }
    if let Some(e) = state.window.failure {
        return Err(e);
    }
    ensure!(
        state.window.samples.len() == range.groups
            && engine.slots.iter().all(|s| s.pending.is_none())
            && engine.ring.cq_is_empty(),
        "incomplete drain or extra CQE"
    );
    Ok((state.window.samples, state.stats))
}

pub(super) fn run(
    file: &File,
    range: Range,
    qd: usize,
    arm: Arm,
    mode: SubmitMode,
    target_mib_per_sec: Option<f64>,
    devices: &[String],
) -> Result<Measurement> {
    let mut engine = Engine {
        ring: IoUring::new(32).context("create io_uring")?,
        slots: (0..qd)
            .map(|_| Slot {
                buffer: Buffer::new(range.size),
                pending: None,
            })
            .collect(),
    };
    let fd = types::Fd(file.as_raw_fd());
    let before = Counters::read(devices)?;
    let (samples, stats) = drive(&mut engine, fd, range, qd, arm, mode, target_mib_per_sec)?;
    let after = Counters::read(devices)?;
    Ok(Measurement {
        samples,
        before,
        after,
        peak_submitted: Some(stats.peak_submitted),
        submit_syscalls: Some(stats.submit_syscalls),
        wait_syscalls: Some(stats.wait_syscalls),
        submitted_sqes: Some(stats.submitted_sqes),
        pacer: stats.pacer,
        retries: stats.retries,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum MockOp {
        Write { rw_flags: i32, len: u32 },
        Fsync,
    }

    struct MockRing {
        staged: VecDeque<(u64, MockOp)>,
        inflight: VecDeque<(u64, MockOp)>,
        ready_cqes: VecDeque<(u64, i32)>,
        max_submit_per_call: Option<usize>,
        submit_results: VecDeque<io::Result<usize>>,
        wait_results: VecDeque<io::Result<bool>>,
        wait_delay: Option<Duration>,
        /// How many inflight ops to complete per `wait_cqe` call (front or back).
        complete_per_wait: usize,
        complete_reverse: bool,
        fail_token: Option<(u64, i32)>,
        cancelled: bool,
        observed_ops: Vec<(u64, MockOp)>,
    }

    impl MockRing {
        fn new() -> Self {
            Self {
                staged: VecDeque::new(),
                inflight: VecDeque::new(),
                ready_cqes: VecDeque::new(),
                max_submit_per_call: None,
                submit_results: VecDeque::new(),
                wait_results: VecDeque::new(),
                wait_delay: None,
                complete_per_wait: 1,
                complete_reverse: false,
                fail_token: None,
                cancelled: false,
                observed_ops: Vec::new(),
            }
        }

        fn complete_one(&mut self) {
            let item = if self.complete_reverse {
                self.inflight.pop_back()
            } else {
                self.inflight.pop_front()
            };
            if let Some((token, op)) = item {
                let res = match self.fail_token {
                    Some((ft, err)) if ft == token => err,
                    _ => match op {
                        MockOp::Write { len, .. } => len as i32,
                        MockOp::Fsync => 0,
                    },
                };
                self.ready_cqes.push_back((token, res));
            }
        }
    }

    impl RingBackend for MockRing {
        fn enqueue_write(
            &mut self,
            _fd: types::Fd,
            _ptr: *const u8,
            len: u32,
            _offset: u64,
            rw_flags: i32,
            token: u64,
        ) -> Result<()> {
            let op = MockOp::Write { rw_flags, len };
            self.observed_ops.push((token, op));
            self.staged.push_back((token, op));
            Ok(())
        }

        fn enqueue_fsync(&mut self, _fd: types::Fd, token: u64) -> Result<()> {
            let op = MockOp::Fsync;
            self.observed_ops.push((token, op));
            self.staged.push_back((token, op));
            Ok(())
        }

        fn submit(&mut self) -> io::Result<usize> {
            if let Some(res) = self.submit_results.pop_front() {
                let n = res?;
                for _ in 0..n {
                    let entry = self.staged.pop_front().expect("mock staged underflow");
                    self.inflight.push_back(entry);
                }
                return Ok(n);
            }
            let n = match self.max_submit_per_call {
                Some(cap) => self.staged.len().min(cap),
                None => self.staged.len(),
            };
            for _ in 0..n {
                let entry = self.staged.pop_front().expect("mock staged underflow");
                self.inflight.push_back(entry);
            }
            Ok(n)
        }

        fn next_cqe(&mut self) -> Option<(u64, i32)> {
            self.ready_cqes.pop_front()
        }

        fn wait_cqe(&mut self, timeout: Duration) -> io::Result<bool> {
            if let Some(res) = self.wait_results.pop_front() {
                let ok = res?;
                if !ok {
                    return Ok(false);
                }
            }
            if let Some(delay) = self.wait_delay {
                if timeout < delay {
                    thread::sleep(timeout);
                    return Ok(false);
                }
                thread::sleep(delay);
            }
            let count = self.complete_per_wait.min(self.inflight.len());
            for _ in 0..count {
                self.complete_one();
            }
            Ok(!self.ready_cqes.is_empty())
        }

        fn cq_is_empty(&mut self) -> bool {
            self.ready_cqes.is_empty()
        }

        fn cancel_all(&mut self) -> io::Result<()> {
            self.cancelled = true;
            Ok(())
        }
    }

    fn mock_engine(ring: MockRing, qd: usize, size: usize) -> Engine<MockRing> {
        Engine {
            ring,
            slots: (0..qd)
                .map(|_| Slot {
                    buffer: Buffer::new(size),
                    pending: None,
                })
                .collect(),
        }
    }

    #[test]
    fn immediate_vs_cq_batch_syscall_accounting() -> Result<()> {
        let range = Range {
            base: 0,
            groups: 6,
            size: 4096,
        };
        let qd = 4;

        for arm in [Arm::B, Arm::C] {
            let expected_sqes = if arm == Arm::B { 12 } else { 6 };

            // Immediate: 1 submit syscall per SQE.
            let mut imm = mock_engine(MockRing::new(), qd, range.size);
            let (samples, stats) = drive(
                &mut imm,
                types::Fd(0),
                range,
                qd,
                arm,
                SubmitMode::Immediate,
                None,
            )?;
            assert_eq!(samples.len(), range.groups);
            assert_eq!(stats.submitted_sqes, expected_sqes);
            assert_eq!(stats.submit_syscalls, expected_sqes);
            assert_eq!(stats.peak_submitted, qd);

            // CqBatch with 1 CQE ready per wait: no batch barrier, submits initial fill in 1
            // syscall.
            let mut batch_single = mock_engine(MockRing::new(), qd, range.size);
            let (samples, stats) = drive(
                &mut batch_single,
                types::Fd(0),
                range,
                qd,
                arm,
                SubmitMode::CqBatch,
                None,
            )?;
            assert_eq!(samples.len(), range.groups);
            assert_eq!(stats.submitted_sqes, expected_sqes);
            assert_eq!(stats.submit_syscalls, 1 + (expected_sqes - qd as u64));

            // CqBatch with multiple CQEs ready at once: batches their generated SQEs in 1 syscall.
            let mut ring = MockRing::new();
            ring.complete_per_wait = 4;
            let mut batch_multi = mock_engine(ring, qd, range.size);
            let (samples, stats) = drive(
                &mut batch_multi,
                types::Fd(0),
                range,
                qd,
                arm,
                SubmitMode::CqBatch,
                None,
            )?;
            assert_eq!(samples.len(), range.groups);
            assert_eq!(stats.submitted_sqes, expected_sqes);
            assert!(stats.submit_syscalls < 1 + (expected_sqes - qd as u64));

            // Verify Write flags and Fsync presence.
            let expected_flags = if arm == Arm::C { libc::RWF_DSYNC } else { 0 };
            let writes = batch_multi
                .ring
                .observed_ops
                .iter()
                .filter(|(_, op)| matches!(op, MockOp::Write { rw_flags, .. } if *rw_flags == expected_flags))
                .count();
            let fsyncs = batch_multi
                .ring
                .observed_ops
                .iter()
                .filter(|(_, op)| matches!(op, MockOp::Fsync))
                .count();
            assert_eq!(writes, range.groups);
            assert_eq!(fsyncs, if arm == Arm::B { range.groups } else { 0 });
        }
        Ok(())
    }

    #[test]
    fn partial_submission_and_eintr_retries() -> Result<()> {
        let range = Range {
            base: 0,
            groups: 4,
            size: 4096,
        };
        let qd = 4;
        let mut ring = MockRing::new();
        ring.max_submit_per_call = Some(2);
        ring.submit_results
            .push_back(Err(io::Error::from_raw_os_error(libc::EINTR)));
        ring.wait_results
            .push_back(Err(io::Error::from_raw_os_error(libc::EINTR)));
        let mut engine = mock_engine(ring, qd, range.size);

        let (samples, stats) = drive(
            &mut engine,
            types::Fd(0),
            range,
            qd,
            Arm::C,
            SubmitMode::CqBatch,
            None,
        )?;
        assert_eq!(samples.len(), 4);
        assert_eq!(stats.submitted_sqes, 4);
        // Initial fill of 4 with cap 2 => 2 submit syscalls + 1 EINTR retry = 3.
        assert_eq!(stats.submit_syscalls, 3);
        // 4 waits + 1 EINTR retry = 5.
        assert_eq!(stats.wait_syscalls, 5);
        assert_eq!(stats.retries, 2);
        assert_eq!(stats.peak_submitted, 4);

        // Zero-progress submit must fail cleanly.
        let mut zero_ring = MockRing::new();
        zero_ring.submit_results.push_back(Ok(0));
        let mut zero_engine = mock_engine(zero_ring, qd, range.size);
        let err = drive(
            &mut zero_engine,
            types::Fd(0),
            range,
            qd,
            Arm::C,
            SubmitMode::Immediate,
            None,
        )
        .unwrap_err();
        assert!(err.to_string().contains("no progress"));
        Ok(())
    }

    #[test]
    fn cq_batch_ooo_refill_and_error_drain() -> Result<()> {
        let range = Range {
            base: 0,
            groups: 6,
            size: 4096,
        };
        let qd = 4;

        // Out-of-order completion in CqBatch mode with independent slot reuse.
        let mut ooo_ring = MockRing::new();
        ooo_ring.complete_per_wait = 2;
        ooo_ring.complete_reverse = true;
        let mut ooo_engine = mock_engine(ooo_ring, qd, range.size);
        let (samples, stats) = drive(
            &mut ooo_engine,
            types::Fd(0),
            range,
            qd,
            Arm::B,
            SubmitMode::CqBatch,
            None,
        )?;
        assert_eq!(samples.len(), 6);
        assert_eq!(stats.submitted_sqes, 12);
        assert!(ooo_engine.slots.iter().all(|s| s.pending.is_none()));

        // Mid-batch -EIO stops further refills and aborts unsubmitted actions
        // from earlier in the same batch for both Arm B (Fsync) and Arm C (Write).
        for arm in [Arm::B, Arm::C] {
            let mut err_ring = MockRing::new();
            err_ring.complete_per_wait = 4;
            err_ring.fail_token = Some((2, -libc::EIO));
            let mut err_engine = mock_engine(err_ring, qd, range.size);
            let err = drive(
                &mut err_engine,
                types::Fd(0),
                range,
                qd,
                arm,
                SubmitMode::CqBatch,
                None,
            )
            .unwrap_err();
            assert!(err.to_string().contains("CQE 2"));
            assert!(err_engine.slots.iter().all(|s| s.pending.is_none()));
            assert!(err_engine.ring.cq_is_empty());
            // Only the initial 4 writes should have been submitted: no Fsync for
            // pre-error CQE 0 (Arm B) and no replacement writes for id >= 4 (Arm C).
            assert_eq!(err_engine.ring.observed_ops.len(), 4);
            assert!(
                err_engine
                    .ring
                    .observed_ops
                    .iter()
                    .all(|(token, op)| *token < 8 && matches!(op, MockOp::Write { .. }))
            );
        }
        Ok(())
    }

    #[test]
    fn drain_wait_failure_preserves_first_cqe_error() {
        let range = Range {
            base: 0,
            groups: 2,
            size: 4096,
        };
        let mut ring = MockRing::new();
        ring.complete_per_wait = 1;
        ring.fail_token = Some((0, -libc::EIO));
        ring.wait_results.push_back(Ok(true));
        ring.wait_results
            .push_back(Err(io::Error::from_raw_os_error(libc::ETIMEDOUT)));
        let mut engine = mock_engine(ring, 2, range.size);
        let err = drive(
            &mut engine,
            types::Fd(0),
            range,
            2,
            Arm::C,
            SubmitMode::Immediate,
            None,
        )
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("CQE 0"), "{msg}");
        assert!(msg.contains("drain failed"), "{msg}");
    }

    #[test]
    fn extra_cqe_rejects_inflight_underflow() {
        let range = Range {
            base: 0,
            groups: 2,
            size: 4096,
        };
        let mut ring = MockRing::new();
        ring.ready_cqes.extend([(0, 4096), (2, 4096), (999, 4096)]);
        let mut engine = mock_engine(ring, 2, range.size);
        let err = drive(
            &mut engine,
            types::Fd(0),
            range,
            2,
            Arm::C,
            SubmitMode::CqBatch,
            None,
        )
        .unwrap_err();
        assert!(err.to_string().contains("CQE count exceeds inflight"));
    }

    #[test]
    fn paced_admission_tracks_queueing_and_preserves_ooo() -> Result<()> {
        let range = Range {
            base: 0,
            groups: 6,
            size: 16384,
        };
        let mut ring = MockRing::new();
        ring.complete_reverse = true;
        // Target ~10 MiB/s -> ~1.56 ms per 16 KiB group; 3 ms I/O delay forces
        // subsequent groups to queue while freeing slots out of order.
        ring.wait_delay = Some(Duration::from_millis(3));
        let mut engine = mock_engine(ring, 2, range.size);
        let (samples, stats) = drive(
            &mut engine,
            types::Fd(0),
            range,
            2,
            Arm::C,
            SubmitMode::Immediate,
            Some(10.0),
        )?;
        assert_eq!(samples.len(), 6);
        assert!(samples.iter().any(|s| s.start > s.scheduled));
        assert!(samples.windows(2).any(|w| w[0].id > w[1].id));
        assert!(
            samples
                .iter()
                .all(|s| s.end.saturating_duration_since(s.scheduled) >= (s.end - s.start))
        );
        assert!(stats.pacer.timeout_count > 0 || stats.pacer.spin_ns + stats.pacer.sleep_ns > 0);
        Ok(())
    }

    #[test]
    fn io_watchdog_times_out_stalled_io_and_preserves_first_cqe_error() {
        let range = Range {
            base: 0,
            groups: 2,
            size: 4096,
        };
        let mut ring = MockRing::new();
        ring.wait_results
            .push_back(Err(io::Error::from_raw_os_error(libc::EINTR)));
        ring.wait_results.push_back(Ok(false));
        let mut engine = mock_engine(ring, 2, range.size);
        let err = drive_with_watchdog(
            &mut engine,
            types::Fd(0),
            range,
            2,
            Arm::C,
            SubmitMode::Immediate,
            None,
            Duration::from_millis(20),
        )
        .unwrap_err();
        assert!(err.to_string().contains("I/O watchdog timeout"), "{err:#}");

        // When CQE 0 fails with -EIO and CQE 1 stalls, watchdog fires and preserves CQE 0.
        let mut err_ring = MockRing::new();
        err_ring.complete_per_wait = 1;
        err_ring.fail_token = Some((0, -libc::EIO));
        err_ring.wait_results.push_back(Ok(true));
        err_ring.wait_results.push_back(Ok(false));
        let mut err_engine = mock_engine(err_ring, 2, range.size);
        let err = drive_with_watchdog(
            &mut err_engine,
            types::Fd(0),
            range,
            2,
            Arm::C,
            SubmitMode::Immediate,
            None,
            Duration::from_millis(20),
        )
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("CQE 0"), "{msg}");
        assert!(msg.contains("I/O watchdog timeout"), "{msg}");
    }

    #[test]
    fn ticket_three_refills_before_one_and_two() -> Result<()> {
        for arm in [Arm::B, Arm::C] {
            let range = Range {
                base: 0,
                groups: 19,
                size: 4096,
            };
            let mut window = Window::new(arm, range);
            let mut slots: Vec<_> = (0..16)
                .map(|_| Slot {
                    buffer: Buffer::new(range.size),
                    pending: None,
                })
                .collect();
            for (lane, slot) in slots.iter_mut().enumerate() {
                assert_eq!(window.refill(lane), Action::Write { lane, id: lane });
                prepare(slot, lane, lane, range, Instant::now())?;
            }
            // IDs are zero-based. Reuse lane 2 twice with both predecessors stalled.
            for (id, next) in [(2, 16), (16, 17)] {
                let mut comp = window.complete(&mut slots, id * 2, 4096, Instant::now())?;
                if arm == Arm::B {
                    assert_eq!(comp, Completion::Sync { token: id * 2 + 1 });
                    assert_eq!(window.next, next);
                    comp = window.complete(&mut slots, id * 2 + 1, 0, Instant::now())?;
                }
                assert_eq!(comp, Completion::Freed { lane: 2 });
                assert_eq!(window.refill(2), Action::Write { lane: 2, id: next });
                prepare(&mut slots[2], 2, next, range, Instant::now())?;
                assert_eq!(slots[0].pending.as_ref().unwrap().token(), 0);
                assert_eq!(slots[1].pending.as_ref().unwrap().token(), 2);
                assert!(slots.iter().all(|s| s.pending.is_some()));
            }
            assert_eq!(
                window.complete(&mut slots, 0, -libc::EIO, Instant::now())?,
                Completion::None
            );
            assert!(window.failure.is_some());
            assert_eq!(
                window.complete(&mut slots, 2, 4096, Instant::now())?,
                Completion::None
            );
            assert_eq!(window.next, 18);
        }
        Ok(())
    }

    #[test]
    fn out_of_order_and_duplicate_cqes() -> Result<()> {
        let now = Instant::now();
        let mut slots = [0, 1].map(|id| Slot {
            buffer: Buffer::new(4096),
            pending: Some(Pending {
                lane: id,
                id,
                scheduled: now,
                start: now,
                write_done: None,
            }),
        });
        assert!(reap(&mut slots, Arm::B, 2, 4096, now)?.is_none());
        assert!(reap(&mut slots, Arm::B, 2, 4096, now).is_err());
        assert!(reap(&mut slots, Arm::B, 3, 0, now)?.is_some());
        assert!(reap(&mut slots, Arm::B, 3, 0, now).is_err());
        assert!(reap(&mut slots, Arm::B, 0, -libc::EIO, now).is_err());
        assert!(slots.iter().all(|s| s.pending.is_none()));
        Ok(())
    }

    #[test]
    fn primitive_boundaries_and_stale_tokens() -> Result<()> {
        let now = Instant::now();
        let mut p = Pending {
            lane: 0,
            id: 3,
            scheduled: now,
            start: now,
            write_done: None,
        };
        assert!(p.complete(Arm::B, 7, 0, 4096, now).is_err());
        assert!(p.complete(Arm::B, 6, 4095, 4096, now).is_err());
        assert!(p.complete(Arm::C, 6, -libc::EINVAL, 4096, now).is_err());
        assert!(p.complete(Arm::C, 6, 4096, 4096, now)?.is_some());
        assert!(p.complete(Arm::B, 6, 4096, 4096, now)?.is_none());
        assert!(p.complete(Arm::B, 6, 4096, 4096, now).is_err());
        assert!(p.complete(Arm::B, 7, -libc::EIO, 4096, now).is_err());
        assert!(p.complete(Arm::B, 7, 0, 4096, now)?.is_some());
        Ok(())
    }
}
