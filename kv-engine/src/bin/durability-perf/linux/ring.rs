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

struct Engine {
    ring: IoUring,
    slots: Vec<Slot>,
}

impl Drop for Engine {
    fn drop(&mut self) {
        if self.slots.iter().any(|s| s.pending.is_some()) {
            // A fatal submission failure can leave ownership ambiguous. On
            // kernels without synchronous cancellation quarantine outstanding
            // allocations until this single-cell process exits.
            if self
                .ring
                .submitter()
                .register_sync_cancel(None, types::CancelBuilder::any().all())
                .is_err()
            {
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

impl Engine {
    fn issue(
        &mut self,
        action: Action,
        window: &Window,
        fd: types::Fd,
        retries: &mut u64,
    ) -> Result<usize> {
        let entry = match action {
            Action::None => return Ok(0),
            Action::Sync { token } => opcode::Fsync::new(fd)
                .flags(types::FsyncFlags::DATASYNC)
                .build()
                .user_data(token),
            Action::Write { lane, id } => {
                let slot = &mut self.slots[lane];
                let token = prepare(slot, lane, id, window.range)?;
                opcode::Write::new(fd, slot.buffer.bytes().as_ptr(), window.range.size as u32)
                    .offset(window.range.offset(id))
                    .rw_flags(if window.arm == Arm::C {
                        libc::RWF_DSYNC
                    } else {
                        0
                    })
                    .build()
                    .user_data(token)
            }
        };
        enqueue(&mut self.ring, entry)?;
        // One SQE per transition. No staged tail may survive into a CQ wait.
        loop {
            match self.ring.submit() {
                Ok(1) => return Ok(1),
                Ok(n) => anyhow::bail!("expected one submitted SQE, got {n}"),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => *retries += 1,
                Err(e) => return Err(e).context("submit SQE"),
            }
        }
    }

    fn observe(&mut self, retries: &mut u64) -> Result<(u64, i32, Instant)> {
        let timeout = types::Timespec::new().sec(30);
        let args = types::SubmitArgs::new().timespec(&timeout);
        loop {
            if let Some(e) = self.ring.completion().next() {
                return Ok((e.user_data(), e.result(), Instant::now()));
            }
            match self.ring.submitter().submit_with_args(1, &args) {
                Ok(_) => (),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => *retries += 1,
                Err(e) => return Err(e).context("wait for CQE"),
            }
        }
    }
}

pub(super) fn run(
    file: &File,
    range: Range,
    qd: usize,
    arm: Arm,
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
    let mut window = Window::new(arm, range);
    let mut submitted = 0;
    let mut retries = 0;
    let before = Counters::read(devices)?;
    for lane in 0..qd {
        let action = window.refill(lane);
        submitted += engine.issue(action, &window, fd, &mut retries)?;
    }
    let peak = submitted;
    while submitted > 0 {
        let (token, result, now) = engine.observe(&mut retries)?;
        submitted -= 1;
        let action = window.complete(&mut engine.slots, token, result, now)?;
        // Never reap another CQE before submitting the replacement or sync.
        submitted += engine.issue(action, &window, fd, &mut retries)?;
    }
    let after = Counters::read(devices)?;
    if let Some(e) = window.failure {
        return Err(e);
    }
    ensure!(
        window.samples.len() == range.groups
            && engine.slots.iter().all(|s| s.pending.is_none())
            && engine.ring.completion().is_empty(),
        "incomplete drain or extra CQE"
    );
    Ok(Measurement {
        samples: window.samples,
        before,
        after,
        peak_submitted: Some(peak),
        retries,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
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
