use super::*;
use io_uring::{IoUring, opcode, squeue, types};

struct Slot {
    buffer: Buffer,
    pending: Option<Pending>,
}

struct Pending {
    lane: usize,
    id: usize,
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
    fn wait_cqe(&mut self) -> io::Result<()>;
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

    fn wait_cqe(&mut self) -> io::Result<()> {
        let timeout = types::Timespec::new().sec(30);
        let args = types::SubmitArgs::new().timespec(&timeout);
        self.submitter().submit_with_args(1, &args).map(|_| ())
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
    ) -> Result<Action> {
        if self.failure.is_some() {
            // Drain ownership only. Do not issue syncs or replacements after failure.
            let slot = slots
                .iter_mut()
                .find(|s| s.pending.as_ref().is_some_and(|p| p.token() == token))
                .context("unexpected drain CQE")?;
            slot.pending = None;
            return Ok(Action::None);
        }
        match reap(slots, self.arm, token, result, now) {
            Ok(Some(sample)) => {
                let lane = sample.lane;
                self.samples.push(sample);
                Ok(self.refill(lane))
            }
            Ok(None) => Ok(Action::Sync { token: token + 1 }),
            Err(e) => {
                self.failure = Some(e);
                Ok(Action::None)
            }
        }
    }
}

fn prepare(slot: &mut Slot, lane: usize, id: usize, range: Range) -> Result<u64> {
    ensure!(slot.pending.is_none(), "reuse of active slot");
    slot.buffer.prepare(range.offset(id));
    let pending = Pending {
        lane,
        id,
        start: Instant::now(),
        write_done: None,
    };
    let token = pending.token();
    slot.pending = Some(pending);
    Ok(token)
}

#[derive(Debug, Default)]
struct SubmitStats {
    peak_submitted: usize,
    submit_syscalls: u64,
    wait_syscalls: u64,
    submitted_sqes: u64,
    retries: u64,
}

impl<B: RingBackend> Engine<B> {
    fn stage(&mut self, action: Action, window: &Window, fd: types::Fd) -> Result<usize> {
        match action {
            Action::None => Ok(0),
            Action::Sync { token } => {
                self.ring.enqueue_fsync(fd, token)?;
                Ok(1)
            }
            Action::Write { lane, id } => {
                let slot = &mut self.slots[lane];
                let token = prepare(slot, lane, id, window.range)?;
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

    fn flush_staged(
        &mut self,
        staged: &mut usize,
        inflight: &mut usize,
        stats: &mut SubmitStats,
    ) -> Result<()> {
        while *staged > 0 {
            stats.submit_syscalls += 1;
            match self.ring.submit() {
                Ok(0) => anyhow::bail!(
                    "io_uring submit made no progress with {} staged SQEs",
                    *staged
                ),
                Ok(n) => {
                    ensure!(
                        n <= *staged,
                        "expected at most {} submitted SQEs, got {n}",
                        *staged
                    );
                    stats.submitted_sqes += n as u64;
                    *inflight += n;
                    *staged -= n;
                    stats.peak_submitted = stats.peak_submitted.max(*inflight);
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => stats.retries += 1,
                Err(e) => return Err(e).context("submit SQE"),
            }
        }
        Ok(())
    }

    fn wait_for_cqe(&mut self, stats: &mut SubmitStats) -> Result<()> {
        while self.ring.cq_is_empty() {
            stats.wait_syscalls += 1;
            match self.ring.wait_cqe() {
                Ok(()) => (),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => stats.retries += 1,
                Err(e) => return Err(e).context("wait for CQE"),
            }
        }
        Ok(())
    }
}

fn drive<B: RingBackend>(
    engine: &mut Engine<B>,
    fd: types::Fd,
    range: Range,
    qd: usize,
    arm: Arm,
    mode: SubmitMode,
) -> Result<(Vec<Sample>, SubmitStats)> {
    let mut window = Window::new(arm, range);
    let mut staged = 0;
    let mut inflight = 0usize;
    let mut stats = SubmitStats::default();
    for lane in 0..qd {
        let action = window.refill(lane);
        staged += engine.stage(action, &window, fd)?;
        if mode == SubmitMode::Immediate {
            engine.flush_staged(&mut staged, &mut inflight, &mut stats)?;
        }
    }
    if mode == SubmitMode::CqBatch {
        engine.flush_staged(&mut staged, &mut inflight, &mut stats)?;
    }

    let mut ready = Vec::with_capacity(qd);
    let mut actions = Vec::with_capacity(qd);
    while inflight > 0 {
        if let Err(wait_err) = engine.wait_for_cqe(&mut stats) {
            if let Some(first) = window.failure.take() {
                return Err(first.context(format!("drain failed after CQE error: {wait_err:#}")));
            }
            return Err(wait_err);
        }
        match mode {
            SubmitMode::Immediate => {
                let (token, result) = engine.ring.next_cqe().context("missing CQE after wait")?;
                let now = Instant::now();
                inflight = inflight
                    .checked_sub(1)
                    .context("CQE count exceeds inflight")?;
                let action = window.complete(&mut engine.slots, token, result, now)?;
                // Never reap another CQE before submitting the replacement or sync.
                staged += engine.stage(action, &window, fd)?;
                engine.flush_staged(&mut staged, &mut inflight, &mut stats)?;
            }
            SubmitMode::CqBatch => {
                ready.clear();
                while let Some((token, result)) = engine.ring.next_cqe() {
                    ready.push((token, result, Instant::now()));
                }
                ensure!(!ready.is_empty(), "missing CQE after wait");
                inflight = inflight
                    .checked_sub(ready.len())
                    .context("CQE count exceeds inflight")?;
                actions.clear();
                for (token, result, now) in ready.drain(..) {
                    let action = window.complete(&mut engine.slots, token, result, now)?;
                    if action != Action::None {
                        actions.push(action);
                    }
                }
                if window.failure.is_some() {
                    // Stop issuing: drop unsubmitted actions and clear any
                    // pending Fsync slot ownership before draining inflight CQEs.
                    for action in actions.drain(..) {
                        if let Action::Sync { token } = action
                            && let Some(slot) = engine
                                .slots
                                .iter_mut()
                                .find(|s| s.pending.as_ref().is_some_and(|p| p.token() == token))
                        {
                            slot.pending = None;
                        }
                    }
                } else {
                    for action in actions.drain(..) {
                        staged += engine.stage(action, &window, fd)?;
                    }
                    engine.flush_staged(&mut staged, &mut inflight, &mut stats)?;
                }
            }
        }
    }
    if let Some(e) = window.failure {
        return Err(e);
    }
    ensure!(
        window.samples.len() == range.groups
            && engine.slots.iter().all(|s| s.pending.is_none())
            && engine.ring.cq_is_empty(),
        "incomplete drain or extra CQE"
    );
    Ok((window.samples, stats))
}

pub(super) fn run(
    file: &File,
    range: Range,
    qd: usize,
    arm: Arm,
    mode: SubmitMode,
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
    let (samples, stats) = drive(&mut engine, fd, range, qd, arm, mode)?;
    let after = Counters::read(devices)?;
    Ok(Measurement {
        samples,
        before,
        after,
        peak_submitted: Some(stats.peak_submitted),
        submit_syscalls: Some(stats.submit_syscalls),
        wait_syscalls: Some(stats.wait_syscalls),
        submitted_sqes: Some(stats.submitted_sqes),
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
        wait_results: VecDeque<io::Result<()>>,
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

        fn wait_cqe(&mut self) -> io::Result<()> {
            if let Some(res) = self.wait_results.pop_front() {
                res?;
            }
            let count = self.complete_per_wait.min(self.inflight.len());
            for _ in 0..count {
                self.complete_one();
            }
            Ok(())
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
        ring.wait_results.push_back(Ok(()));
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
        )
        .unwrap_err();
        assert!(err.to_string().contains("CQE count exceeds inflight"));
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
                prepare(slot, lane, lane, range)?;
            }
            // IDs are zero-based. Reuse lane 2 twice with both predecessors stalled.
            for (id, next) in [(2, 16), (16, 17)] {
                let mut action = window.complete(&mut slots, id * 2, 4096, Instant::now())?;
                if arm == Arm::B {
                    assert_eq!(action, Action::Sync { token: id * 2 + 1 });
                    assert_eq!(window.next, next);
                    action = window.complete(&mut slots, id * 2 + 1, 0, Instant::now())?;
                }
                assert_eq!(action, Action::Write { lane: 2, id: next });
                prepare(&mut slots[2], 2, next, range)?;
                assert_eq!(slots[0].pending.as_ref().unwrap().token(), 0);
                assert_eq!(slots[1].pending.as_ref().unwrap().token(), 2);
                assert!(slots.iter().all(|s| s.pending.is_some()));
            }
            assert_eq!(
                window.complete(&mut slots, 0, -libc::EIO, Instant::now())?,
                Action::None
            );
            assert!(window.failure.is_some());
            assert_eq!(
                window.complete(&mut slots, 2, 4096, Instant::now())?,
                Action::None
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
